//! The copilot-sdk translator against a Copilot CLI server played here ([`Played`]) with the shapes Copilot CLI 1.0.114
//! sends and a 1.0.124 background-shell capture: the definition's command is a relay script passing its stdio through
//! two FIFOs, so the SDK speaks to the played server as to `copilot --server --stdio`.

use std::assert_matches;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol::v1::schema::{EnvVariable, McpServer, McpServerStdio, SessionId};
use ants_proto::{LimitKind, StatusUpdate, ThreadId};
use ants_test_support::{eventually_within, scratch_dir};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::unix::pipe;
use tokio::sync::{mpsc, oneshot};

use super::*;
use crate::harness::native::Protocol;
use crate::harness::native::tests::{define, launch, run};
use crate::harness::{
    Harnesses, Launch, McpSignIn, ModelSettings, Prompt, Readiness, Session, SignedOut, Spend, Steer, Steering, fork,
    handshake, parse_definitions,
};
use crate::limits::ratelimit::Limited;
use crate::permission::{Allowlist, PermissionPolicy};

mod ants_mcp;
mod gate;
mod mcp_startup;
mod sign_in;

/// How the played server answers a request: its result or error message (none when `silent`, a CLI hanging on it), the
/// delay before answering, the notifications it sends next or after a gate, and whether it then closes its output.
struct Answer {
    result: Result<Value, String>,
    error_code: i32,
    delay: Option<Duration>,
    then: Vec<Value>,
    after: Option<(PathBuf, Vec<Value>)>,
    close: bool,
    wait_for: Option<PathBuf>,
    silent: bool,
}

impl Answer {
    fn ok(result: Value) -> Self {
        Self {
            result: Ok(result),
            error_code: -32603,
            delay: None,
            then: Vec::new(),
            after: None,
            close: false,
            wait_for: None,
            silent: false,
        }
    }

    /// No answer at all.
    fn silent() -> Self {
        Self { silent: true, ..Self::ok(Value::Null) }
    }

    fn after(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    fn then(mut self, notifications: Vec<Value>) -> Self {
        self.then = notifications;
        self
    }
}

/// What a test plays beyond the defaults ([`default_answer`]): an answer to a request, by method and params.
type Script = Box<dyn FnMut(&str, &Value) -> Option<Answer> + Send>;

/// The requests the played server read, as method and params, over every run of the CLI.
type Requests = Arc<Mutex<Vec<(String, Value)>>>;

/// The answer of Copilot CLI 1.0.114, signed in, to the requests a test does not script.
fn default_answer(method: &str, params: &Value) -> Answer {
    Answer::ok(match method {
        "connect" => json!({ "ok": true, "protocolVersion": 4, "version": "1.0.114" }),
        "status.get" => json!({ "version": "1.0.114", "protocolVersion": 4 }),
        "auth.getStatus" => json!({ "isAuthenticated": true, "authType": "user", "login": "ant" }),
        "session.create" | "session.resume" => json!({ "sessionId": params["sessionId"], "mode": "interactive" }),
        "session.skills.reload" => json!({ "warnings": [], "errors": [] }),
        "sessions.fork" => json!({ "sessionId": "forked", "name": "go (fork)" }),
        "session.send" => json!({ "messageId": "u1" }),
        "session.detach" => json!({ "success": true }),
        _ => json!({}),
    })
}

/// A `session.event` notification of session `id`, with `fields` (`agentId`, `ephemeral`) added to the event.
fn event_of(id: &Value, kind: &str, data: Value, fields: &Value) -> Value {
    let mut event =
        json!({ "type": kind, "data": data, "id": kind, "timestamp": "2026-11-16T07:00:00Z", "parentId": null });
    if let (Some(event), Some(fields)) = (event.as_object_mut(), fields.as_object()) {
        event.extend(fields.clone());
    }
    json!({ "jsonrpc": "2.0", "method": "session.event", "params": { "sessionId": id, "event": event } })
}

fn event(id: &Value, kind: &str, data: Value) -> Value {
    event_of(id, kind, data, &json!({}))
}

/// The events ending a turn.
fn idle(id: &Value, aborted: bool) -> Vec<Value> {
    let data = if aborted { json!({ "aborted": true }) } else { json!({}) };
    vec![event(id, "assistant.idle", data.clone()), event(id, "session.idle", data)]
}

/// Read a `Content-Length` framed message; None at the end of the input.
async fn read_frame(reader: &mut BufReader<pipe::Receiver>) -> Option<Value> {
    let mut length = None;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        match line.trim().strip_prefix("Content-Length:") {
            Some(n) => length = n.trim().parse::<usize>().ok(),
            None if line.trim().is_empty() => break,
            None => {}
        }
    }
    let mut body = vec![0; length?];
    reader.read_exact(&mut body).await.ok()?;
    serde_json::from_slice(&body).ok()
}

async fn write_frame(writer: &mut pipe::Sender, message: &Value) {
    let body = message.to_string();
    let _ = writer.write_all(format!("Content-Length: {}\r\n\r\n{body}", body.len()).as_bytes()).await;
}

/// Serve run `run` of the CLI, until its input ends or an answer closes it.
async fn serve(dir: PathBuf, run: usize, script: Arc<Mutex<Script>>, requests: Requests) {
    let receiver = pipe::OpenOptions::new().open_receiver(dir.join(format!("in.{run}"))).unwrap();
    // The relay reads its output once it opened its input: nothing it writes is lost.
    // Opening a pipe for writing fails until the relay opens it for reading: a path, with no event to wait on.
    let mut sender = loop {
        match pipe::OpenOptions::new().open_sender(dir.join(format!("out.{run}"))) {
            Ok(sender) => break sender,
            Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
        }
    };
    let mut reader = BufReader::new(receiver);
    while let Some(message) = read_frame(&mut reader).await {
        let Some(id) = message.get("id") else { continue };
        let Some(method) = message["method"].as_str() else {
            requests.lock().unwrap().push(("rpc.response".to_owned(), message));
            continue;
        };
        let params = message.get("params").cloned().unwrap_or_default();
        requests.lock().unwrap().push((method.to_owned(), params.clone()));
        let answer = (script.lock().unwrap())(method, &params).unwrap_or_else(|| default_answer(method, &params));
        if answer.silent {
            continue;
        }
        if let Some(delay) = answer.delay {
            tokio::time::sleep(delay).await;
        }
        let response = match answer.result {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err(message) => {
                json!({ "jsonrpc": "2.0", "id": id, "error": { "code": answer.error_code, "message": message } })
            }
        };
        write_frame(&mut sender, &response).await;
        if let Some(gate) = answer.wait_for {
            while !gate.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        for notification in &answer.then {
            write_frame(&mut sender, notification).await;
        }
        if let Some((gate, notifications)) = answer.after {
            while !gate.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for notification in &notifications {
                write_frame(&mut sender, notification).await;
            }
        }
        if answer.close {
            return;
        }
    }
}

/// A harness of protocol copilot-sdk whose command relays its stdio to a Copilot CLI server played here, in a scratch
/// directory removed on drop.
struct Played {
    dir: PathBuf,
    harness: Arc<Harness>,
    requests: Requests,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Played {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Played {
    /// `[harnesses.native]` of protocol copilot-sdk with `table` added, its CLI answering as `script` says.
    fn new(name: &str, table: &str, script: impl FnMut(&str, &Value) -> Option<Answer> + Send + 'static) -> Self {
        Self::with_prelude(name, table, "", script)
    }

    fn with_prelude(
        name: &str,
        table: &str,
        prelude: &str,
        script: impl FnMut(&str, &Value) -> Option<Answer> + Send + 'static,
    ) -> Self {
        let dir = scratch_dir(name).canonicalize().unwrap();
        let relay = dir.join("copilot");
        let text = format!(
            "#!/bin/sh\nd='{}'\nn=$(($(cat \"$d/runs\" 2>/dev/null || echo 0) + 1))\necho $n > \"$d/runs\"\n\
             printf '%s\\n' \"$@\" > \"$d/args.$n\"\n[ -f \"$d/stderr\" ] && cat \"$d/stderr\" >&2 && exit 1\n\
             {prelude}\nmkfifo \"$d/in.$n\" \"$d/out.$n\"\n\
             exec 3>\"$d/in.$n\"\ncat \"$d/out.$n\" 3>&- &\nexec cat >&3\n",
            dir.display()
        );
        ants_test_support::executable(&relay, &text);
        let definition = format!("command = {relay:?}\nsign_in = \"copilot login\"\n{table}");
        let harness = define("native", Protocol::CopilotSdk, &definition).unwrap();
        let requests = Requests::default();
        let script: Arc<Mutex<Script>> = Arc::new(Mutex::new(Box::new(script)));
        let (served, read) = (dir.clone(), requests.clone());
        let server = tokio::spawn(async move {
            let mut runs = tokio::task::JoinSet::new();
            let mut run = 0;
            loop {
                run += 1;
                // The relay makes the pipes of its next run as it starts, a path with no event to wait on; the test
                // aborts the server.
                while !served.join(format!("out.{run}")).exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                runs.spawn(serve(served.clone(), run, script.clone(), read.clone()));
            }
        });
        Self { dir, harness, requests, server }
    }

    /// A launch of the harness working in the scratch directory, with the ant's `settings`.
    fn launch(&self, settings: ModelSettings) -> Launch {
        launch(&self.harness, &self.dir, &[], settings)
    }

    /// The params of the requests of `method` read so far.
    fn requests(&self, method: &str) -> Vec<Value> {
        let requests = self.requests.lock().unwrap();
        requests.iter().filter(|(m, _)| m == method).map(|(_, params)| params.clone()).collect()
    }

    /// The arguments of run `run` of the CLI.
    fn args(&self, run: usize) -> Vec<String> {
        let args = std::fs::read_to_string(self.dir.join(format!("args.{run}"))).unwrap();
        args.lines().map(str::to_owned).collect()
    }
}

/// The events of a turn reading a file, the shapes of Copilot CLI 1.0.114: reasoning and a message streamed and then
/// sent whole, a tool call, a sub-agent's message, a message sent only whole, an event of a type the SDK does not know,
/// token use and cost.
fn reading(id: &Value) -> Vec<Value> {
    let ephemeral = json!({ "ephemeral": true });
    let mut events = vec![
        event_of(id, "session.usage_info", json!({ "tokenLimit": 136_000, "currentTokens": 12_710 }), &ephemeral),
        event(id, "assistant.reasoning_delta", json!({ "reasoningId": "r1", "deltaContent": "Reading" })),
        event(id, "assistant.reasoning", json!({ "reasoningId": "r1", "content": "Reading" })),
        event(id, "model.turn_started", json!({ "kind": "turn_started" })),
        event(id, "assistant.message_delta", json!({ "messageId": "a1", "deltaContent": "Let me look." })),
        event(id, "assistant.message", json!({ "messageId": "a1", "content": "Let me look.", "toolRequests": [] })),
        event(
            id,
            "tool.execution_start",
            json!({
                "toolCallId": "t1", "toolName": "view", "toolTitle": "View file", "arguments": { "path": "/w/a.md" }
            }),
        ),
        event(
            id,
            "tool.execution_complete",
            json!({ "toolCallId": "t1", "success": true, "result": { "content": "#" } }),
        ),
        event_of(
            id,
            "assistant.message_delta",
            json!({ "messageId": "s1", "deltaContent": "noise" }),
            &json!({ "agentId": "x" }),
        ),
        event(id, "assistant.message", json!({ "messageId": "a2", "content": "It is a heading." })),
        event(
            id,
            "assistant.usage",
            json!({
                "inputTokens": 13_930, "outputTokens": 71, "cacheReadTokens": 100, "reasoningTokens": 49, "cost": 0.33
            }),
        ),
        event(
            id,
            "session.usage_checkpoint",
            json!({ "totalNanoAiu": 1_776_500_000_u64, "totalPremiumRequests": 0.33 }),
        ),
    ];
    events.extend(idle(id, false));
    events
}

#[tokio::test]
async fn copilot_turns_stream_through_the_translator() {
    let extra = r#"'{"mcpServers": {"github": {"type": "http", "url": "https://api.example/mcp"}, "ants": {"command": "/old"}}}'"#;
    let table = format!(
        "entra_client_id = \"00000000-1111-2222-3333-444444444444\"\n\
         args = [\"--log-level\", \"debug\", \"--excluded-tools\", \"bash\", \"read_bash,write_bash\", \
         \"--additional-mcp-config\", {extra}]\n[harnesses.native.context]\nlong = {{ args = [\"--context=long_context\"] }}"
    );
    let played = Played::new("copilot-prompt", &table, |method, params| {
        (method == "session.send").then(|| Answer::ok(json!({ "messageId": "u1" })).then(reading(&params["sessionId"])))
    });
    let stdio = McpServerStdio::new("ants", "/bin/ants")
        .args(vec!["mcp".to_owned()])
        .env(vec![EnvVariable::new("ANTS_MCP_TOKEN", "secret")]);
    let servers = vec![McpServer::Stdio(stdio)];
    let settings = ModelSettings {
        model: Some("claude-haiku-4.5".to_owned()),
        reasoning_effort: Some("low".to_owned()),
        context: Some("long".to_owned()),
        ..Default::default()
    };
    let thread: ThreadId = "t1".parse().unwrap();
    let launch = played
        .launch(settings)
        .with_mcp(Arc::new(move |_: &crate::harness::McpSession<'_>| servers.clone()))
        .for_thread(&thread);

    let session = Session::start(&launch, None).await.unwrap();
    let agent = session.agent().unwrap();
    assert_eq!((agent.name.as_str(), agent.version.as_str()), ("GitHub Copilot CLI", "1.0.114"));
    let (reply, updates, spends) = run(&session, Prompt::new("What is this?")).await;
    assert_eq!(reply.unwrap(), "Let me look.\n\nIt is a heading.");
    let id = session.id();
    session.close().await;

    assert_eq!(updates.iter().filter(|u| matches!(u, StatusUpdate::Thought { .. })).count(), 1, "{updates:?}");
    let viewed = |u: &StatusUpdate| {
        matches!(u, StatusUpdate::Tool { id, title, paths: Some(paths), .. }
            if id == "t1" && title.as_deref() == Some("View file") && paths == &["/w/a.md"])
    };
    assert!(updates.iter().any(viewed), "{updates:?}");
    let cost = 1_776_500_000.0 * USD_PER_NANO_AIU;
    assert_eq!(spends, [Spend::Cost { session: id.clone(), total: cost }, Spend::Tokens(14_001)]);

    assert_eq!(played.args(1), [&SERVER_ARGS[..], &["--log-level", "debug"]].concat(), "no session settings or MCP");
    let entra = json!({ "clientId": "00000000-1111-2222-3333-444444444444" });
    assert_eq!(played.requests("connect")[0]["entra"], entra, "no MATS telemetry");
    assert!(played.requests("models.list").is_empty());
    let created = &played.requests("session.create")[0];
    assert_eq!(created["sessionId"], json!(*id.0));
    let keys = [
        "/model",
        "/inference/reasoningEffort",
        "/inference/contextTier",
        "/tools/excludedTools",
        "/events/streaming",
        "/github/telemetryEnabled",
    ];
    let tools = json!(["bash", "read_bash", "write_bash"]);
    let expected = [json!("claude-haiku-4.5"), json!("low"), json!("long_context"), tools, json!(true), json!(false)];
    assert_eq!(keys.map(|key| created.pointer(key).cloned()), expected.map(Some));
    let permission = created.pointer("/permissions/request");
    assert_eq!((&created["workingDirectory"], permission), (&json!(played.dir), Some(&json!(true))));
    let mcp = json!({
        "github": { "type": "http", "url": "https://api.example/mcp" },
        "ants": { "type": "stdio", "command": "/bin/ants", "args": ["mcp"], "env": { "ANTS_MCP_TOKEN": "secret" } }
    });
    assert_eq!(created.pointer("/mcp/servers"), Some(&mcp));
    assert_eq!(played.requests("session.send")[0]["prompt"], "What is this?");

    let checked = handshake(&launch).await;
    assert_eq!(checked.readiness, Readiness::Ready { agent: "GitHub Copilot CLI 1.0.114".to_owned() });
}

#[tokio::test]
async fn copilot_sessions_resume_and_fork_by_id_counting_only_their_own_cost() {
    // The fork's accounting starts at its parent's 0.5 AI credits; it spends 0.25 more.
    let played = Played::new("copilot-sessions", "", |method, params| match method {
        "session.usage.getMetrics" if params["sessionId"] == "forked" => {
            Some(Answer::ok(json!({ "totalNanoAiu": 500_000_000_u64, "aiCreditsStatus": "complete" })))
        }
        "session.send" => {
            let id = &params["sessionId"];
            let checkpoint = json!({ "totalNanoAiu": 750_000_000_u64 });
            let mut events = vec![
                event(id, "assistant.message", json!({ "messageId": "a1", "content": "Forked" })),
                event(id, "session.usage_checkpoint", checkpoint),
            ];
            events.extend(idle(id, false));
            Some(default_answer(method, params).then(events))
        }
        _ => None,
    });
    let launch = played.launch(ModelSettings::default());
    let resumed = Session::start(&launch, Some(SessionId::new("s1"))).await.unwrap();
    assert_eq!(resumed.id(), SessionId::new("s1"));
    resumed.close().await;
    assert_eq!(played.requests("connect")[0].get("entra"), None, "no Entra app registration");
    assert_eq!(played.requests("session.mcp.oauth.login"), [] as [Value; 0], "no MCP server to sign in to");
    let forked = fork(&launch, &SessionId::new("s1")).await.unwrap().expect("the CLI forks");
    assert_eq!(forked, SessionId::new("forked~5000"), "the parent's cost carried in the id");
    assert_eq!(played.requests("sessions.fork"), [json!({ "sessionId": "s1" })]);

    // As a daemon started afresh would, from the stored id alone.
    let clone = Session::start(&launch, Some(forked.clone())).await.unwrap();
    let (spend, mut spent) = mpsc::unbounded_channel();
    let reply = clone.run(Prompt { spend: Some(spend), ..Prompt::new("go") }).await.unwrap();
    assert_eq!(reply.text, "Forked");
    clone.close().await;
    let cost = spent.try_recv().unwrap();
    let Spend::Cost { session, total } = cost else { panic!("a cost: {cost:?}") };
    assert_eq!(session, forked);
    assert!((total - 0.0025).abs() < 1e-12, "not the parent's cost again: {total}");
    let resumed: Vec<_> = played.requests("session.resume").iter().map(|r| r["sessionId"].clone()).collect();
    assert_eq!(resumed, [json!("s1"), json!("forked"), json!("forked")]);
}

/// The Fusion entries advertised by Copilot CLI 1.0.128.
fn fusion_catalog(high: bool, max: bool) -> Value {
    json!({
        "models": [],
        "auto": {
            "defaultTier": "balance",
            "tiers": [
                { "id": "balance", "displayName": "Standard", "description": "", "type": "auto",
                  "fusionTier": "standard", "status": { "enabled": true } },
                { "id": "hydrafusion", "displayName": "High", "description": "", "type": "fusion",
                  "fusionTier": "high", "status": { "enabled": high, "message": "Account requires an upgrade" } },
                { "id": "hydrafusion-max", "displayName": "Max", "description": "", "type": "fusion",
                  "fusionTier": "max", "status": { "enabled": max } }
            ]
        }
    })
}

#[tokio::test]
async fn copilot_fusion_tier_reaches_create_resume_fork_and_model_switches() {
    for (tier, name) in [(FusionTier::High, "high"), (FusionTier::Max, "max")] {
        let played = Played::new("copilot-fusion", "", |method, _| {
            (method == "models.list").then(|| Answer::ok(fusion_catalog(true, true)))
        });
        let settings = ModelSettings { fusion_tier: Some(tier), ..Default::default() };
        let cli = Cli::new(&played.harness, &[], &settings);
        let copilot = Copilot::start(cli).await.unwrap();
        let open =
            Open { cwd: played.dir.clone(), mcp_servers: Vec::new(), sign_ins: None, own_turns: None, skills: None };
        let session = copilot.new_session(open.clone()).await.unwrap();
        let id = session.id();
        session.configure(Setting::Model, "claude-haiku-4.5").await.unwrap();
        session.configure(Setting::Model, "auto").await.unwrap();
        session.configure(Setting::Model, "fusion").await.unwrap();
        session.close().await;
        copilot.load_session(&id, open.clone()).await.unwrap().close().await;
        copilot.fork_session(&id, open).await.unwrap().close().await;

        let created = played.requests("session.create");
        assert_eq!(created.len(), 1);
        assert_eq!(created[0]["model"], "auto");
        assert_eq!(created[0].pointer("/github/capi/fusionTier"), Some(&json!(name)));
        let resumed = played.requests("session.resume");
        assert_eq!(resumed.len(), 2);
        for request in resumed {
            assert_eq!(request["model"], "auto");
            assert_eq!(request.pointer("/github/capi/fusionTier"), Some(&json!(name)));
        }
        assert_eq!(played.requests("sessions.fork").len(), 1);
        let switched = played.requests("session.model.switchTo");
        assert_eq!(switched.len(), 3);
        assert_eq!(switched[0]["modelId"], "claude-haiku-4.5");
        assert!(switched[0].get("fusionTier").is_none());
        for (request, model) in switched[1..].iter().zip(["auto", "fusion"]) {
            assert_eq!(request["modelId"], model);
            assert_eq!(request["fusionTier"], name);
        }
    }
}

#[tokio::test]
async fn template_approved_fusion_reaches_the_sdk_without_changing_named_models() {
    for (name, model, explicit_tier, empty, tier) in [
        ("lead-a", Some("auto"), false, false, Some("high")),
        ("lead-a", Some("gpt-5"), false, false, None),
        ("lead-b", Some("gpt-5"), false, false, None),
        ("lead-a", None, true, true, None),
    ] {
        let played = Played::new("copilot-template-fusion", "", |method, _| {
            (method == "models.list").then(|| Answer::ok(fusion_catalog(true, true)))
        });
        let models = if empty { "" } else { r#"models = { "gpt-5" = "high" }"# };
        let model_field = model.map_or_else(String::new, |model| format!("model = \"{model}\""));
        let tier_field = if explicit_tier { r#"fusion_tier = "high""# } else { "" };
        let text = format!(
            r#"
                harness = "sdk"
                human = "human"
                [harnesses.sdk]
                protocol = "copilot-sdk"
                command = "copilot"
                [[ant_template]]
                name = "worker"
                managers = ["lead"]
                max_ants = 2
                workdirs = ["."]
                harnesses = ["sdk"]
                {models}
                fusion_tiers = {{ "lead-a" = "high" }}
                [[ant]]
                name = "lead"
                workdir = "."
                [[ant]]
                name = "{name}"
                template = "worker"
                added_by = "lead"
                {model_field}
                {tier_field}
            "#
        );
        let loaded = crate::config::parse(&text, &played.dir.join("config.toml"), &played.dir).unwrap();
        let ant = loaded.ants.iter().find(|a| a.name.as_str() == name).unwrap().clone();
        let config = ant.into_config("nats://unused", &loaded.harnesses).unwrap();
        let settings = config.harness.model_settings;
        assert_eq!(settings.model.as_deref(), model);
        let cli = Cli::new(&played.harness, &[], &settings);
        let copilot = Copilot::start(cli).await.unwrap();
        let open =
            Open { cwd: played.dir.clone(), mcp_servers: Vec::new(), sign_ins: None, own_turns: None, skills: None };
        let session = copilot.new_session(open).await.unwrap();
        if model == Some("gpt-5") {
            session.configure(Setting::Model, "auto").await.unwrap();
        }
        session.close().await;
        let created = played.requests("session.create");
        assert_eq!(created[0].get("model").and_then(Value::as_str), model);
        assert_eq!(created[0].pointer("/github/capi/fusionTier").and_then(Value::as_str), tier);
        if model == Some("gpt-5") {
            let switched = played.requests("session.model.switchTo");
            assert_eq!(switched[0]["modelId"], "auto");
            assert_eq!(switched[0]["fusionTier"].as_str(), (name == "lead-a").then_some("high"));
        }
        assert_eq!(
            played.requests("models.list").len(),
            usize::from(tier.is_some() || model == Some("gpt-5") && name == "lead-a")
        );
    }
}

#[tokio::test]
async fn copilot_refuses_a_fusion_tier_disabled_or_missing_in_the_catalog() {
    for (catalog, detail) in [
        (fusion_catalog(false, false), "Account requires an upgrade"),
        (json!({ "models": [] }), "unavailable in the account's routing catalog"),
    ] {
        let played = Played::new("copilot-fusion-unavailable", "", move |method, _| {
            (method == "models.list").then(|| Answer::ok(catalog.clone()))
        });
        let settings =
            ModelSettings { model: Some("auto".to_owned()), fusion_tier: Some(FusionTier::High), ..Default::default() };
        let launch = played.launch(settings);
        let Err(error) = Session::start(&launch, None).await else { panic!("unavailable tier accepted") };
        let message = format!("{error:#}");
        assert!(message.contains(r#"fusion_tier "high""#) && message.contains(detail), "{message}");
        assert!(played.requests("session.create").is_empty());
    }
}

#[tokio::test]
async fn copilot_sessions_get_the_ants_skills_as_a_skill_directory() {
    let played = Played::new("copilot-skills", "", |_, _| None);
    let skills = played.dir.join(".sense/skills");
    std::fs::create_dir_all(skills.join("deploy")).unwrap();
    std::fs::write(skills.join("deploy/SKILL.md"), "---\nname: deploy\ndescription: Deploy.\n---\n").unwrap();
    let offered = crate::harness::Skills { dir: skills.clone(), plugin: played.dir.join(".sense") };
    let launch = played.launch(ModelSettings::default()).with_skills(offered);
    Session::start(&launch, Some(SessionId::new("s1"))).await.unwrap().close().await;
    assert_eq!(played.requests("session.resume")[0].pointer("/skills/directories"), Some(&json!([skills])));
}

/// Wait for `done`, for at most 10 seconds.
async fn until(mut done: impl FnMut() -> bool) {
    eventually_within(Duration::from_secs(10), "not done", async || done()).await;
}

#[tokio::test]
async fn a_cancelled_copilot_turn_is_aborted() {
    let played = Played::new("copilot-cancel", "", |method, params| {
        let id = &params["sessionId"];
        match method {
            "session.send" => Some(default_answer(method, params).then(vec![event(
                id,
                "assistant.message_delta",
                json!({ "messageId": "a1", "deltaContent": "Working" }),
            )])),
            "session.abort" => {
                let mut events = vec![event(id, "abort", json!({ "reason": "user_initiated" }))];
                events.extend(idle(id, true));
                Some(Answer::ok(json!({})).then(events))
            }
            _ => None,
        }
    });
    let session = Session::start(&played.launch(ModelSettings::default()), None).await.unwrap();
    let (stop, stopped) = oneshot::channel();
    let (progress, mut status) = mpsc::channel(16);
    let prompt = Prompt { stop: Some(stopped), progress: Some(progress), ..Prompt::new("go") };
    let cancel = async {
        status.recv().await;
        stop.send("Stopped by a human".to_owned()).unwrap();
    };
    let (reply, ()) = tokio::join!(session.run(prompt), cancel);
    let reply = reply.unwrap();
    assert_eq!((reply.text.as_str(), reply.cut.as_deref()), ("Working", Some("Stopped by a human")));
    assert!(session.is_alive(), "the CLI ended the turn itself");
    session.close().await;
    assert_eq!(played.requests("session.abort").len(), 1);
}

#[tokio::test]
async fn a_copilot_prompt_takes_steers_and_ends_at_the_idle_after_the_last() {
    let played = Played::new("copilot-steer", "", |method, params| {
        let id = &params["sessionId"];
        let said = |message: &str, text: &str| {
            event(id, "assistant.message_delta", json!({ "messageId": message, "deltaContent": text }))
        };
        let user = |message: &str| event(id, "user.message", json!({ "messageId": message, "content": "" }));
        match (method, params["mode"].as_str()) {
            ("session.send", Some("immediate")) => {
                // The steer comes as the first turn ends and runs as a turn of its own.
                let mut events = vec![event(id, "assistant.idle", json!({}))];
                events.extend([user("u2"), said("a2", "On both")]);
                events.extend(idle(id, false));
                Some(Answer::ok(json!({ "messageId": "u2" })).then(events))
            }
            ("session.send", _) => Some(default_answer(method, params).then(vec![user("u1"), said("a1", "Working")])),
            _ => None,
        }
    });
    let session = Session::start(&played.launch(ModelSettings::default()), None).await.unwrap();
    let (ready, started) = oneshot::channel();
    let (steer_tx, steers) = mpsc::channel(1);
    let (progress, mut status) = mpsc::channel(16);
    let prompt = Prompt { progress: Some(progress), steering: Some(Steering { ready, steers }), ..Prompt::new("go") };
    let steer = async {
        started.await.expect("the Copilot CLI takes steers");
        status.recv().await;
        let (accepted, took) = oneshot::channel();
        steer_tx.send(Steer { text: "and this".to_owned(), accepted }).await.unwrap();
        took.await.unwrap()
    };
    let (reply, took) = tokio::join!(session.run(prompt), steer);
    let reply = reply.unwrap();
    assert_eq!((reply.text.as_str(), reply.cut, took), ("Working\n\nOn both", None, true));
    session.close().await;
    assert_eq!(played.requests("session.send")[1]["prompt"], "and this");
}

#[tokio::test]
async fn copilot_keeps_a_pending_steer_when_a_shell_completes_between_idles() {
    let gate = scratch_dir("copilot-steer-shell").join("done");
    let release = gate.clone();
    let (tx, mut reported) = mpsc::unbounded_channel();
    let played = Played::new("copilot-steer-shell", "", move |method, params| {
        let id = &params["sessionId"];
        let said = |message: &str, text: &str| {
            event(id, "assistant.message_delta", json!({ "messageId": message, "deltaContent": text }))
        };
        let user = |message: &str| event(id, "user.message", json!({ "messageId": message, "content": "" }));
        match (method, params["mode"].as_str()) {
            ("session.send", Some("immediate")) => {
                let shell = backgrounding(id);
                let completion = at(&shell, |event| event["type"] == "system.notification");
                let events = vec![
                    event(id, "assistant.idle", json!({})),
                    shell[completion].clone(),
                    event(
                        id,
                        "assistant.reasoning_delta",
                        json!({ "reasoningId": "waiting", "deltaContent": "shell completion seen" }),
                    ),
                ];
                let mut answer = Answer::ok(json!({ "messageId": "u2" })).then(events);
                let mut follow = vec![user("u2"), said("a2", "On both")];
                follow.extend(idle(id, false));
                answer.after = Some((release.clone(), follow));
                Some(answer)
            }
            ("session.send", _) => Some(default_answer(method, params).then(vec![user("u1"), said("a1", "Working")])),
            _ => None,
        }
    });
    let launch = played
        .launch(ModelSettings::default())
        .with_own_turns(Arc::new(move |_: &ThreadId, turn: crate::harness::OwnTurn| tx.send(turn).is_ok()))
        .for_thread(&"t1".parse().unwrap());
    let session = Session::start(&launch, None).await.unwrap();
    let (ready, started) = oneshot::channel();
    let (steer_tx, steers) = mpsc::channel(1);
    let (progress, mut status) = mpsc::channel(16);
    let prompt = Prompt { progress: Some(progress), steering: Some(Steering { ready, steers }), ..Prompt::new("go") };
    let steer = async {
        started.await.unwrap();
        status.recv().await;
        let (accepted, took) = oneshot::channel();
        steer_tx.send(Steer { text: "and this".to_owned(), accepted }).await.unwrap();
        assert!(took.await.unwrap());
        tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(update) = status.recv().await {
                if matches!(update, StatusUpdate::Thought { text } if text == "shell completion seen") {
                    break;
                }
            }
        })
        .await
        .expect("the current prompt receives events after the shell completion");
        assert!(
            reported.try_recv().is_err(),
            "a shell completion before the steer is taken does not start an own turn"
        );
        std::fs::write(&gate, "").unwrap();
    };
    let (reply, ()) = tokio::join!(tokio::time::timeout(Duration::from_secs(5), session.run(prompt)), steer);
    let reply = reply.expect("the pending steer ends at its own idle").unwrap();
    assert_eq!((reply.text.as_str(), reply.cut), ("Working\n\nOn both", None));
    assert!(reported.try_recv().is_err());
    session.close().await;
    std::fs::remove_dir_all(gate.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn copilot_permission_requests_are_answered_without_asking_ants() {
    let mut answered = 0;
    let played = Played::new("copilot-permissions", "", move |method, params| {
        let id = &params["sessionId"];
        let asked = |request: &str, managed: bool| {
            let ask = json!({
                "kind": "shell", "toolCallId": request, "fullCommandText": "rm -rf build",
                "managedApprovalRequired": managed
            });
            event(id, "permission.requested", json!({ "requestId": request, "permissionRequest": ask }))
        };
        match method {
            "session.send" => Some(default_answer(method, params).then(vec![asked("p1", false), asked("p2", true)])),
            "session.permissions.handlePendingPermissionRequest" => {
                answered += 1;
                let then = if answered == 2 { idle(id, false) } else { Vec::new() };
                Some(Answer::ok(json!({ "success": true })).then(then))
            }
            _ => None,
        }
    });
    // Every tool is allowed, were the requests to reach ants.
    let session = Session::start(&played.launch(ModelSettings::default()), None).await.unwrap();
    assert_eq!(session.prompt("clean up").await.unwrap(), "");
    session.close().await;
    let mut decisions: Vec<_> = played
        .requests("session.permissions.handlePendingPermissionRequest")
        .iter()
        .map(|a| (a["requestId"].clone(), a["result"]["kind"].clone()))
        .collect();
    decisions.sort_by_key(|(request, _)| request.to_string());
    assert_eq!(decisions, [(json!("p1"), json!("approve-once")), (json!("p2"), json!("reject"))]);
}

#[tokio::test]
async fn copilot_permission_requests_go_to_ants_when_the_ant_asks() {
    let mut answered = 0;
    let played = Played::new("copilot-asking", "tools = \"ask\"", move |method, params| {
        let id = &params["sessionId"];
        let asked = |request: &str, ask: Value| {
            event(id, "permission.requested", json!({ "requestId": request, "permissionRequest": ask }))
        };
        let shell =
            json!({ "kind": "shell", "toolCallId": "t1", "fullCommandText": "cargo test", "intention": "test" });
        let write =
            json!({ "kind": "write", "toolCallId": "t2", "fileName": "/w/a.rs", "diff": "", "intention": "edit" });
        match method {
            "session.send" => Some(default_answer(method, params).then(vec![asked("p1", shell), asked("p2", write)])),
            "session.permissions.handlePendingPermissionRequest" => {
                answered += 1;
                let then = if answered == 2 { idle(id, false) } else { Vec::new() };
                Some(Answer::ok(json!({ "success": true })).then(then))
            }
            _ => None,
        }
    });
    let policy = PermissionPolicy::new(Allowlist::parse(&["execute"]).unwrap(), None);
    let session = Session::start(&played.launch(ModelSettings::default()).with_policy(policy), None).await.unwrap();
    assert_eq!(session.prompt("test it").await.unwrap(), "");
    session.close().await;
    let mut decisions: Vec<_> = played
        .requests("session.permissions.handlePendingPermissionRequest")
        .iter()
        .map(|a| (a["requestId"].clone(), a["result"]["kind"].clone()))
        .collect();
    decisions.sort_by_key(|(request, _)| request.to_string());
    assert_eq!(
        decisions,
        [(json!("p1"), json!("approve-once")), (json!("p2"), json!("reject"))],
        "the command allowed by the allow rules, the edit with no approver to ask"
    );
}

#[tokio::test]
async fn copilot_asking_runs_the_ants_tools_unasked_and_matches_other_mcp_tools_by_name() {
    let mut answered = 0;
    let played = Played::new("copilot-asking-mcp", "tools = \"ask\"", move |method, params| {
        let id = &params["sessionId"];
        let asked = |request: &str, server: &str, tool: &str| {
            let ask = json!({
                "kind": "mcp", "toolCallId": request, "serverName": server, "toolName": tool,
                "toolTitle": tool, "args": {}, "readOnly": false
            });
            event(id, "permission.requested", json!({ "requestId": request, "permissionRequest": ask }))
        };
        let asks =
            vec![asked("p1", "ants", "send_message"), asked("p2", "github", "search"), asked("p3", "github", "merge")];
        match method {
            "session.send" => Some(default_answer(method, params).then(asks)),
            "session.permissions.handlePendingPermissionRequest" => {
                answered += 1;
                let then = if answered == 3 { idle(id, false) } else { Vec::new() };
                Some(Answer::ok(json!({ "success": true })).then(then))
            }
            _ => None,
        }
    });
    let servers = vec![McpServer::Stdio(McpServerStdio::new("ants", "/bin/ants").args(vec!["mcp".to_owned()]))];
    let policy = PermissionPolicy::new(Allowlist::parse(&["other:search"]).unwrap(), None);
    let launch = played
        .launch(ModelSettings::default())
        .with_mcp(Arc::new(move |_: &crate::harness::McpSession<'_>| servers.clone()))
        .with_policy(policy)
        .for_thread(&"t1".parse().unwrap());
    let session = Session::start(&launch, None).await.unwrap();
    assert_eq!(session.prompt("tell dev-b").await.unwrap(), "");
    session.close().await;
    let mut decisions: Vec<_> = played
        .requests("session.permissions.handlePendingPermissionRequest")
        .iter()
        .map(|a| (a["requestId"].clone(), a["result"]["kind"].clone()))
        .collect();
    decisions.sort_by_key(|(request, _)| request.to_string());
    assert_eq!(
        decisions,
        [(json!("p1"), json!("approve-once")), (json!("p2"), json!("approve-once")), (json!("p3"), json!("reject"))],
        "send_message of the ants server unasked, github/search by other:search, github/merge with no approver"
    );
}

#[tokio::test]
async fn a_copilot_prompt_is_cancelled_at_once_when_the_cli_refuses_a_permission_decision() {
    let played = Played::new("copilot-undelivered", "", |method, params| {
        let id = &params["sessionId"];
        let ask = json!({ "kind": "shell", "toolCallId": "t1", "fullCommandText": "cargo test" });
        match method {
            "session.send" => Some(default_answer(method, params).then(vec![event(
                id,
                "permission.requested",
                json!({ "requestId": "p1", "permissionRequest": ask }),
            )])),
            "session.permissions.handlePendingPermissionRequest" => Some(Answer {
                result: Err("ENOSPC: no space left on device, append events.jsonl".into()),
                ..Answer::ok(Value::Null)
            }),
            "session.abort" => {
                let mut events = vec![event(id, "abort", json!({ "reason": "user_initiated" }))];
                events.extend(idle(id, true));
                Some(Answer::ok(json!({})).then(events))
            }
            _ => None,
        }
    });
    let session = Session::start(&played.launch(ModelSettings::default()), None).await.unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(5), session.prompt("test it"))
        .await
        .expect("the prompt does not wait for a decision the CLI never took")
        .unwrap();
    assert!(
        reply.starts_with("\n\n[ants] ") && reply.contains("refused a permission decision") && reply.contains("ENOSPC"),
        "{reply:?}"
    );
    assert!(session.is_alive(), "the CLI ended the turn itself");
    session.close().await;
    assert_eq!(played.requests("session.abort").len(), 1, "the tool call waiting is aborted");
}

#[tokio::test]
async fn a_copilot_prompt_fails_when_the_cli_refuses_a_permission_decision_and_the_abort() {
    let refuse = || Answer { result: Err("ENOSPC: no space left on device".into()), ..Answer::ok(Value::Null) };
    let played = Played::new("copilot-undelivered-abort", "", move |method, params| {
        let id = &params["sessionId"];
        let ask = json!({ "kind": "shell", "toolCallId": "t1", "fullCommandText": "cargo test" });
        match method {
            "session.send" => Some(default_answer(method, params).then(vec![event(
                id,
                "permission.requested",
                json!({ "requestId": "p1", "permissionRequest": ask }),
            )])),
            "session.permissions.handlePendingPermissionRequest" | "session.abort" => Some(refuse()),
            _ => None,
        }
    });
    let session = Session::start(&played.launch(ModelSettings::default()), None).await.unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), session.prompt("test it"))
        .await
        .expect("the prompt does not wait for a decision the CLI never took")
        .unwrap_err()
        .to_string();
    assert!(error.contains("refused a permission decision") && error.contains("ENOSPC"), "{error}");
    session.close().await;
}

/// The real CLI emits this after an append to `events.jsonl` fails, without an idle or a message id in the event.
fn persistence(id: &Value) -> Value {
    event(
        id,
        "session.error",
        json!({
            "errorType": "persistence",
            "message": "Failed to persist session events: GenericFailure, Failed to append to JSONL file events.jsonl: I/O error: No space left on device (os error 28) (io_kind=StorageFull os_error=28)"
        }),
    )
}

#[tokio::test]
async fn a_resumed_copilot_prompt_fails_at_once_if_its_session_cannot_write_events() {
    let played = Played::new("copilot-persistence", "", |method, params| {
        (method == "session.send").then(|| default_answer(method, params).then(vec![persistence(&params["sessionId"])]))
    });
    let session =
        Session::start(&played.launch(ModelSettings::default()), Some(SessionId::new("existing"))).await.unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), session.prompt("go"))
        .await
        .expect("a persistence error is terminal without waiting for an idle")
        .unwrap_err();
    let detail = format!("{error:#}");
    assert!(
        detail.contains("Failed to persist session events") && detail.contains("No space left on device"),
        "{detail}"
    );
    assert!(played.requests("session.send").len() == 1);
    assert!(played.requests("session.abort").is_empty(), "the failure itself ends the prompt");
    session.close().await;
}

#[tokio::test]
async fn a_copilot_persistence_failure_during_resume_reaches_the_next_prompt() {
    let played = Played::new("copilot-resume-persistence", "", |method, params| {
        (method == "session.resume")
            .then(|| default_answer(method, params).then(vec![persistence(&params["sessionId"])]))
    });
    let session =
        Session::start(&played.launch(ModelSettings::default()), Some(SessionId::new("existing"))).await.unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), session.prompt("go"))
        .await
        .expect("a failure during resume is not dropped")
        .unwrap_err();
    assert!(format!("{error:#}").contains("No space left on device"), "{error:#}");
    session.close().await;
}

#[tokio::test]
async fn copilot_persistence_failure_just_after_idle_is_not_lost() {
    let dir = scratch_dir("copilot-persistence-idle");
    let release = dir.join("release");
    let gate = release.clone();
    let played = Played::new("copilot-persistence-idle-server", "", move |method, params| {
        if method != "session.send" {
            return None;
        }
        let id = &params["sessionId"];
        let mut answer = default_answer(method, params).then(idle(id, false));
        answer.after = Some((gate.clone(), vec![persistence(id)]));
        Some(answer)
    });
    let session = Session::start(&played.launch(ModelSettings::default()), None).await.unwrap();
    let requests = played.requests.clone();
    let delayed = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let received = requests.lock().unwrap().iter().any(|(method, _)| method == "session.send");
                if received {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("session.send");
        tokio::time::sleep(Duration::from_millis(100)).await;
        std::fs::write(&release, "").unwrap();
    });
    let error = tokio::time::timeout(Duration::from_secs(5), session.prompt("go"))
        .await
        .expect("an asynchronous persistence error is not lost after idle")
        .unwrap_err();
    assert!(format!("{error:#}").contains("No space left on device"), "{error:#}");
    delayed.await.unwrap();
    session.close().await;
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn a_copilot_prompt_that_never_starts_fails_with_the_session_instead_of_holding_the_harness() {
    for (name, silent) in [("copilot-send-hung", true), ("copilot-send-queued", false)] {
        let played = Played::new(name, "", move |method, _| (method == "session.send" && silent).then(Answer::silent));
        let session =
            Session::start(&played.launch(ModelSettings::default()), Some(SessionId::new("existing"))).await.unwrap();
        let error = tokio::time::timeout(Duration::from_secs(5), session.prompt("go"))
            .await
            .expect("neither a hanging RPC nor a queued message holds a harness")
            .unwrap_err();
        let detail = format!("{error:#}");
        assert!(detail.contains("did not start the prompt in session existing"), "{detail}");
        assert!(detail.contains("session event store"), "{detail}");
        assert!(detail.contains(if silent { "session.send did not answer" } else { "no user.message" }), "{detail}");
        session.close().await;
    }
}

/// A `session.error` ending a turn.
fn failing(params: &Value, error: Value) -> Answer {
    let id = &params["sessionId"];
    let mut events = vec![event(id, "session.error", error)];
    events.extend(idle(id, false));
    default_answer("session.send", params).then(events)
}

/// A `session.error` of type `kind` and code `code`.
fn error(kind: &str, code: &str, status: u16, message: &str) -> Value {
    json!({ "errorType": kind, "errorCode": code, "statusCode": status, "message": message })
}

#[tokio::test]
async fn copilot_turn_errors_are_classified() {
    let errors = [
        (error("rate_limit", "user_model_rate_limited", 429, "Please wait 1 minute"), LimitKind::RateLimit),
        (error("rate_limit", "user_weekly_rate_limited", 429, "You've reached your weekly limit"), LimitKind::Quota),
        (error("quota", "quota_exceeded", 402, "You have no AI credits left"), LimitKind::Quota),
        (json!({ "errorType": "model_call", "statusCode": 429, "message": "Too many requests" }), LimitKind::RateLimit),
    ];
    let mut sent = errors.clone().into_iter().map(|(error, _)| error);
    let played = Played::new("copilot-limits", "", move |method, params| {
        (method == "session.send").then(|| failing(params, sent.next().unwrap()))
    });
    let launch = played.launch(ModelSettings::default());
    for (error, kind) in errors {
        let session = Session::start(&launch, None).await.unwrap();
        let err = session.prompt("go").await.unwrap_err();
        let limited = err.downcast_ref::<Limited>().unwrap_or_else(|| panic!("{error}: {err:#}"));
        assert_eq!(limited.kind, kind, "{error}: {err:#}");
        session.close().await;
    }
}

#[tokio::test]
async fn a_copilot_turn_outgrowing_the_context_runs_again_in_a_new_session() {
    let mut sends = 0;
    let played = Played::new("copilot-overflow", "", move |method, params| {
        if method != "session.send" {
            return None;
        }
        sends += 1;
        let message = "prompt token count of 140000 exceeds the limit of 136000";
        let overflow = json!({ "errorType": "context_limit", "message": message });
        if sends == 1 {
            return Some(failing(params, overflow));
        }
        let id = &params["sessionId"];
        let mut events = vec![event(id, "assistant.message", json!({ "messageId": "a1", "content": "Fine" }))];
        events.extend(idle(id, false));
        Some(default_answer(method, params).then(events))
    });
    let session = Session::start(&played.launch(ModelSettings::default()), None).await.unwrap();
    let first = session.id();
    assert_eq!(session.prompt("go").await.unwrap(), "Fine");
    assert_ne!(session.id(), first, "a new session");
    assert_eq!(played.requests("session.detach"), [json!({ "sessionId": *first.0 })], "the abandoned one detached");
    session.close().await;
    assert_eq!(played.requests("session.create").len(), 2);
}

#[tokio::test]
async fn a_signed_out_or_mismatched_copilot_cli_fails_to_start() {
    let mut runs = 0;
    let played = Played::new("copilot-start", "", move |method, _| match method {
        "connect" => {
            runs += 1;
            let protocol = if runs <= 2 { 4 } else { 5 };
            Some(Answer::ok(json!({ "ok": true, "protocolVersion": protocol, "version": "1.0.200" })))
        }
        "status.get" => Some(Answer::ok(json!({ "version": "1.0.200", "protocolVersion": 5 }))),
        "auth.getStatus" => Some(Answer::ok(json!({ "isAuthenticated": false, "statusMessage": "Not authenticated" }))),
        _ => None,
    });
    let launch = played.launch(ModelSettings::default());
    let checked = handshake(&launch).await;
    assert_matches!(checked.readiness, Readiness::SignedOut { .. });
    assert_eq!(checked.sign_in.as_deref(), Some("copilot login"));
    let err = Session::start(&launch, None).await.err().expect("a signed-out session");
    let signed_out = err.downcast_ref::<SignedOut>().expect("a sign-in error");
    assert_eq!(signed_out.sign_in.as_deref(), Some("copilot login"));

    let Readiness::Failed { detail } = handshake(&launch).await.readiness else { panic!("a CLI of another protocol") };
    assert!(detail.contains("Copilot CLI 1.0.200 speaks SDK protocol 5, copilot-sdk 2.0.8"), "{detail}");
}

#[tokio::test]
async fn a_copilot_cli_exiting_fails_with_its_stderr() {
    let played = Played::new("copilot-exit", "", |method, params| {
        let message =
            event(&params["sessionId"], "assistant.message_delta", json!({ "messageId": "a1", "deltaContent": "Wor" }));
        (method == "session.send").then(|| Answer { close: true, ..default_answer(method, params).then(vec![message]) })
    });
    let launch = played.launch(ModelSettings::default());
    let session = Session::start(&launch, None).await.unwrap();
    let err = session.prompt("go").await.unwrap_err();
    assert!(format!("{err:#}").contains("native closed its output"), "{err:#}");
    session.close().await;

    std::fs::write(played.dir.join("stderr"), "Error: Not logged in\n").unwrap();
    let err = Session::start(&launch, None).await.err().expect("an exit saying it is not logged in");
    assert!(err.downcast_ref::<SignedOut>().is_some(), "{err:#}");
}

#[test]
fn copilot_definitions_choose_tools_and_no_mode() {
    let define = |table: &str| {
        let text = format!("[harnesses.native]\ncommand = \"copilot\"\nprotocol = \"copilot-sdk\"\n{table}");
        parse_definitions(&text).and_then(|defs| Harnesses::builtin().define(defs)).map(|h| h.get("native").unwrap())
    };
    let refused = |table: &str| format!("{:#}", define(table).unwrap_err());
    assert!(refused("mode = \"autopilot\"").contains("protocol copilot-sdk takes no mode"));
    assert!(refused("args = [\"--acp\"]").contains("runs the CLI's server, which --acp"));
    assert!(refused("args = [\"--deny-tool\", \"shell(git push)\"]").contains("the CLI's server ignores --deny-tool"));
    assert!(refused("args = [\"--available-tools=*\"]").contains("takes builtin:*, mcp:* or custom:* rather than *"));
    assert!(
        refused("[harnesses.native.context]\nlong = { args = [\"--context\"] }").contains("context long: --context")
    );
    assert!(define("args = [\"--excluded-tools\", \"bash\"]").unwrap().bypasses_permissions());

    let mut args: Vec<String> = [
        "--available-tools",
        "view,mcp:*",
        "grep",
        "--log-level",
        "warn",
        "--context",
        "default",
        "--excluded-tools=bash",
        "--additional-mcp-config",
        r#"{"mcpServers": {"a": {"command": "a"}, "b": {"command": "b"}}}"#,
        "--additional-mcp-config=@servers.json",
    ]
    .map(str::to_owned)
    .into();
    let taken = SessionArgs::take(&mut args).unwrap();
    assert_eq!(args, ["--log-level", "warn"], "the CLI's own");
    let tools = |names: &[&str]| Some(names.iter().map(|&n| n.to_owned()).collect::<Vec<_>>());
    let expected = SessionArgs {
        available: tools(&["view", "mcp:*", "grep"]),
        excluded: tools(&["bash"]),
        context: Some("default".to_owned()),
        mcp: vec![
            r#"{"mcpServers": {"a": {"command": "a"}, "b": {"command": "b"}}}"#.to_owned(),
            "@servers.json".to_owned(),
        ],
    };
    assert_eq!(taken, expected);
    let dir = scratch_dir("copilot-mcp-config");
    let file = dir.join("servers.json");
    std::fs::write(&file, r#"{"mcpServers": {"b": {"command": "file"}}}"#).unwrap();
    let file_arg = format!("@{}", file.display());
    let taken = SessionArgs { mcp: vec![expected.mcp[0].clone(), file_arg.clone()], ..expected };
    let servers = taken.mcp_servers().unwrap();
    let expected = json!({ "a": { "type": "stdio", "command": "a" }, "b": { "type": "stdio", "command": "file" } });
    assert_eq!(Value::Object(servers), expected, "the later");
    std::fs::remove_dir_all(&dir).unwrap();
    for wrong in ["{", r#"{"servers": {}}"#, r#"{"mcpServers": {"a": 1}}"#] {
        let mut args = vec!["--additional-mcp-config".to_owned(), wrong.to_owned()];
        assert!(SessionArgs::take(&mut args).is_err(), "{wrong}");
    }
    let missing = SessionArgs { mcp: vec![file_arg], ..SessionArgs::default() };
    assert!(missing.mcp_servers().unwrap_err().contains("servers.json"));
}

/// The events of a turn starting a shell command in the background, then of the turn the CLI runs as it completes,
/// the shapes of Copilot CLI 1.0.124: the loop's `assistant.idle` between them, and the `session.idle` deferred until
/// the command and that turn ended. The persistent shell completion and follow-up tool order were captured from a real
/// 1.0.124 session; `assistant.idle` is ephemeral and is captured separately by the SDK subscription.
fn backgrounding(id: &Value) -> Vec<Value> {
    let fixture: Vec<Value> = serde_json::from_str(include_str!("tests/background.json")).unwrap();
    fixture
        .into_iter()
        .map(|event| {
            event_of(
                id,
                event["type"].as_str().unwrap(),
                event["data"].clone(),
                &json!({ "ephemeral": event["ephemeral"] }),
            )
        })
        .collect()
}

fn at(events: &[Value], matches: impl Fn(&Value) -> bool) -> usize {
    events.iter().position(|event| matches(&event["params"]["event"])).unwrap()
}

const BACKGROUND_TOOL: &str = "toolu_01CM9VHQ8rNuwLNPLPkqosTn";
const FOLLOWUP_TOOL: &str = "ff4e5fd4-d3f5-40d0-b13d-82131b0e2a7a";

/// Plays Copilot's async Bash notifications and leaves a gated detached job from each holder's harness.
pub(crate) struct ParkedCopilot(Played);

/// A quiet Copilot turn that starts an attached shell and, on abort, signals it just as the CLI does.
pub(crate) struct StallCopilot(Played);

impl StallCopilot {
    pub(crate) fn new(gates: &std::path::Path, kill: bool) -> Self {
        let at = gates.display();
        let prelude = format!(
            r#"(
  while [ ! -f "{at}/start" ]; do sleep .05; done
  perl -MPOSIX -e '
    defined(my $job = fork) or die $!;
    exit 0 if $job;
    POSIX::setsid() or die $!;
    exec "/bin/bash", "-c", $ARGV[1], "ants-fixture", $ARGV[0];
  ' "{at}" '
    cd "$1" || exit 1
    trap '\''echo TERM > "$1/signal"; exit 143'\'' TERM
    echo "$$" > "$1/pid"
    for (( ticks=0; ticks<1200; ticks++ )); do
      if [ -f "$1/finish" ]; then echo finished > "$1/finished"; exit 0; fi
      sleep .05
    done
  ' </dev/null >/dev/null 2>&1
) &"#
        );
        let gates = gates.to_owned();
        Self(Played::with_prelude("copilot-stall", "", &prelude, move |method, params| {
            let id = &params["sessionId"];
            match method {
                "session.send" => {
                    let events =
                        vec![event(id, "assistant.message", json!({ "messageId": "start", "content": "Started" }))];
                    Some(default_answer(method, params).then(events))
                }
                "session.abort" => {
                    if kill {
                        let pid = std::fs::read_to_string(gates.join("pid")).unwrap();
                        let pid = pid.trim().parse::<i32>().unwrap();
                        let status =
                            std::process::Command::new("kill").args(["-TERM", &pid.to_string()]).status().unwrap();
                        assert!(status.success());
                    }
                    Some(default_answer(method, params).then(idle(id, true)))
                }
                _ => None,
            }
        }))
    }

    pub(crate) fn launch(&self, home: &std::path::Path) -> Launch {
        launch(&self.0.harness, home, &[], ModelSettings::default())
    }

    pub(crate) fn prompts(&self) -> Vec<String> {
        self.0
            .requests("session.send")
            .iter()
            .filter_map(|params| params["prompt"].as_str().map(str::to_owned))
            .collect()
    }
}

impl ParkedCopilot {
    pub(crate) fn new(gates: &std::path::Path) -> Self {
        // Both holders leave a same-shaped detached Bash job with report.out open. The timer has no useful output.
        // The control produces a result when released. Neither job is ended by the fixture's process inspection.
        let prelude = format!(
            r#"if [ "$n" -le 2 ]; then
  (
    while [ ! -f "{}/start.$n" ]; do sleep .05; done
    perl -MPOSIX -e '
    open my $launcher, ">", "$ARGV[0]/launcher.$ARGV[1]" or die $!;
    print $launcher "$$\n";
    close $launcher;
    defined(my $job = fork) or die $!;
    exit 0 if $job;
    POSIX::setsid() or die $!;
    exec "/bin/bash", "-c", $ARGV[2], "ants-fixture", @ARGV[0,1];
  ' "{}" "$n" '
    cd "$1" || exit 1
    exec 9>>report.out
    echo "$$" > "pid.$2"
    for (( ticks=0; ticks<1200; ticks++ )); do
      if [ -f "release.$2" ]; then
        if [ "$2" = 2 ]; then echo "legitimate result" >&9; fi
        echo finished > "completed.$2"
        exit
      fi
      sleep .05
    done
  ' </dev/null >/dev/null 2>&1
  ) &
fi"#,
            gates.display(),
            gates.display()
        );
        let gates = gates.to_owned();
        Self(Played::with_prelude("copilot-parked", "", &prelude, move |method, params| {
            if method != "session.send" {
                return None;
            }
            let id = &params["sessionId"];
            let prompt = params["prompt"].as_str().unwrap_or_default();
            if let Some(holder) = ["1", "2"].into_iter().find(|holder| prompt.contains(&format!("run holder {holder}")))
            {
                let mut answer = default_answer(method, params).then(backgrounding(id));
                answer.wait_for = Some(gates.join(format!("idle.{holder}")));
                Some(answer)
            } else {
                let mut events =
                    vec![event(id, "assistant.message", json!({ "messageId": "answer", "content": "Picked up." }))];
                events.extend(idle(id, false));
                let mut answer = default_answer(method, params).then(events);
                if prompt.contains("resume the review") {
                    answer.wait_for = Some(gates.join("review-output"));
                }
                Some(answer)
            }
        }))
    }

    pub(crate) fn launch(&self, home: &std::path::Path) -> Launch {
        launch(&self.0.harness, home, &[], ModelSettings::default())
    }

    pub(crate) fn prompts(&self) -> Vec<String> {
        self.0
            .requests("session.send")
            .iter()
            .filter_map(|params| params["prompt"].as_str().map(str::to_owned))
            .collect()
    }
}

#[tokio::test]
async fn copilot_ends_at_assistant_idle_and_keeps_the_shells_own_turn_for_its_prompt() {
    let gate = scratch_dir("copilot-background-gate").join("done");
    let release = gate.clone();
    let mut sends = 0;
    let played = Played::new("copilot-background", "", move |method, params| {
        if method != "session.send" {
            return None;
        }
        sends += 1;
        let id = &params["sessionId"];
        if sends == 1 {
            let events = backgrounding(id);
            let split = at(&events, |event| event["type"] == "assistant.idle") + 1;
            let mut answer = default_answer(method, params).then(events[..split].to_vec());
            answer.after = Some((release.clone(), events[split..].to_vec()));
            Some(answer)
        } else {
            let mut events = vec![event(id, "assistant.message", json!({ "messageId": "next", "content": "Next" }))];
            events.extend(idle(id, false));
            Some(default_answer(method, params).then(events))
        }
    });
    let (tx, mut reported) = mpsc::unbounded_channel();
    let launch = played
        .launch(ModelSettings::default())
        .with_own_turns(Arc::new(move |_: &ThreadId, turn: crate::harness::OwnTurn| tx.send(turn).is_ok()))
        .for_thread(&"t1".parse().unwrap());
    let session = Session::start(&launch, None).await.unwrap();

    let (reply, updates, spends) =
        tokio::time::timeout(Duration::from_secs(5), run(&session, Prompt::new("sleep in the background")))
            .await
            .expect("the prompt ends while the shell still runs");
    assert_eq!(reply.unwrap(), "Started");
    assert_eq!(spends, [Spend::Cost { session: session.id(), total: 904_895_000.0 * USD_PER_NANO_AIU }]);
    assert!(updates.iter().any(|u| matches!(u, StatusUpdate::Tool { id, .. } if id == BACKGROUND_TOOL)), "{updates:?}");
    assert!(updates.iter().all(|u| !matches!(u, StatusUpdate::Tool { id, .. } if id == FOLLOWUP_TOOL)), "{updates:?}");
    assert!(reported.try_recv().is_err(), "the prompt's turn is not the CLI's own");

    std::fs::write(&gate, "").unwrap();
    let own = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await.unwrap().unwrap();
    assert_eq!(
        own.text,
        "[ants] Background command \"Sleep for 8 seconds then print capture complete\" completed (exit code 0)."
    );
    let (reply, updates, spends) =
        run(&session, Prompt { own_turn: Some(own.id.clone()), ..Prompt::new(own.text.clone()) }).await;
    assert_eq!(reply.unwrap(), "Finished", "the CLI's own text is not lost");
    assert_eq!(
        spends,
        [
            Spend::Cost { session: session.id(), total: 904_895_000.0 * USD_PER_NANO_AIU },
            Spend::Cost { session: session.id(), total: 1_056_765_000.0 * USD_PER_NANO_AIU }
        ],
        "the previous total is reported first, then the follow-up's checkpoint"
    );
    assert!(updates.iter().any(|u| matches!(u, StatusUpdate::Tool { id, .. } if id == FOLLOWUP_TOOL)), "{updates:?}");
    assert_eq!(played.requests("session.send").len(), 1, "taking the turn does not prompt the CLI again");

    let (reply, _, _) = run(&session, Prompt { own_turn: Some(own.id), ..Prompt::new("not known") }).await;
    assert_eq!(reply.unwrap(), "Next", "an already taken turn prompts normally");
    assert_eq!(played.requests("session.send").len(), 2);
    session.close().await;
    assert!(reported.try_recv().is_err(), "no second own turn");
    std::fs::remove_dir_all(gate.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn copilot_keeps_an_ordinary_prompt_behind_a_running_own_turn_without_losing_its_text() {
    let gate = scratch_dir("copilot-background-running").join("done");
    let release = gate.clone();
    let mut sends = 0;
    let played = Played::new("copilot-background-running", "", move |method, params| {
        if method != "session.send" {
            return None;
        }
        sends += 1;
        let id = &params["sessionId"];
        if sends == 1 {
            let events = backgrounding(id);
            let split = at(&events, |event| event["data"]["toolName"] == "read_bash") + 1;
            let mut answer = default_answer(method, params).then(events[..split].to_vec());
            answer.after = Some((release.clone(), events[split..].to_vec()));
            Some(answer)
        } else {
            let mut events = vec![event(id, "assistant.message", json!({ "messageId": "next", "content": "Next" }))];
            events.extend(idle(id, false));
            Some(default_answer(method, params).then(events))
        }
    });
    let (tx, mut reported) = mpsc::unbounded_channel();
    let launch = played
        .launch(ModelSettings::default())
        .with_own_turns(Arc::new(move |_: &ThreadId, turn: crate::harness::OwnTurn| tx.send(turn).is_ok()))
        .for_thread(&"t1".parse().unwrap());
    let session = Session::start(&launch, None).await.unwrap();
    assert_eq!(session.prompt("sleep").await.unwrap(), "Started");
    let own = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await.unwrap().unwrap();
    {
        let next = session.prompt("ordinary");
        tokio::pin!(next);
        assert!(tokio::time::timeout(Duration::from_millis(150), &mut next).await.is_err());
        assert_eq!(played.requests("session.send").len(), 1, "the ordinary prompt would steer the CLI's own turn");
        std::fs::write(&gate, "").unwrap();
        assert_eq!(tokio::time::timeout(Duration::from_secs(5), &mut next).await.unwrap().unwrap(), "Next");
    }

    let (reply, updates, _) = run(&session, Prompt { own_turn: Some(own.id), ..Prompt::new(own.text) }).await;
    assert_eq!(reply.unwrap(), "Finished", "its events stayed for the prompt taking it");
    assert!(updates.iter().any(|u| matches!(u, StatusUpdate::Tool { id, .. } if id == FOLLOWUP_TOOL)), "{updates:?}");
    assert_eq!(played.requests("session.send").len(), 2);
    session.close().await;
    std::fs::remove_dir_all(gate.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn copilot_persistence_failure_releases_an_ordinary_prompt_waiting_on_a_running_own_turn() {
    let dir = scratch_dir("copilot-persistence-own");
    let gate = dir.join("failure");
    let release = gate.clone();
    let played = Played::new("copilot-persistence-own-server", "", move |method, params| {
        if method != "session.send" {
            return None;
        }
        let id = &params["sessionId"];
        let events = backgrounding(id);
        let split = at(&events, |event| event["data"]["toolName"] == "read_bash") + 1;
        let mut answer = default_answer(method, params).then(events[..split].to_vec());
        answer.after = Some((release.clone(), vec![persistence(id)]));
        Some(answer)
    });
    let (tx, mut reported) = mpsc::unbounded_channel();
    let launch = played
        .launch(ModelSettings::default())
        .with_own_turns(Arc::new(move |_: &ThreadId, turn: crate::harness::OwnTurn| tx.send(turn).is_ok()))
        .for_thread(&"t1".parse().unwrap());
    let session = Session::start(&launch, None).await.unwrap();
    assert_eq!(session.prompt("sleep").await.unwrap(), "Started");
    let own = tokio::time::timeout(Duration::from_secs(5), reported.recv()).await.unwrap().unwrap();
    assert!(!own.id.is_empty());
    {
        let next = session.prompt("ordinary");
        tokio::pin!(next);
        assert!(tokio::time::timeout(Duration::from_millis(150), &mut next).await.is_err());
        assert_eq!(played.requests("session.send").len(), 1);
        std::fs::write(&gate, "").unwrap();
        let result = tokio::time::timeout(Duration::from_secs(1), &mut next).await;
        assert!(result.is_ok(), "the waiting prompt must fail without an own-turn idle");
        let error = format!("{:#}", result.unwrap().unwrap_err());
        assert!(error.contains("No space left on device"), "{error}");
        assert_eq!(played.requests("session.send").len(), 1, "a failed session must not send the ordinary prompt");
    }
    eventually_within(Duration::from_secs(2), "the failed prompt ends the session", async || !session.is_alive()).await;
    session.close().await;
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn copilot_still_ends_at_session_idle_when_no_assistant_idle_was_sent() {
    let played = Played::new("copilot-session-idle", "", |method, params| {
        if method != "session.send" {
            return None;
        }
        let id = &params["sessionId"];
        let events = vec![
            event(id, "assistant.message", json!({ "messageId": "a1", "content": "Done" })),
            event(id, "session.idle", json!({ "mode": "interactive" })),
        ];
        Some(default_answer(method, params).then(events))
    });
    let session = Session::start(&played.launch(ModelSettings::default()), None).await.unwrap();
    assert_eq!(session.prompt("go").await.unwrap(), "Done");
    session.close().await;
}
