//! The trail gate of an agy session serving a task attempt that needs a trail before development: its `PreToolUse`
//! hook is written only for such a session, with the token in a file; the daemon denies each call but those reading,
//! searching or calling ants' own tools while the attempt lacks its trail; and the hook denies by itself whenever the
//! daemon gives it no answer, as agy lets a call through when its hook fails.

use ants_proto::{Envelope, UserId};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::Command;

use super::*;
use crate::harness::native::antigravity::gate::{PATH, answer};
use crate::tasks::attempts::tests::Fixture as Tasks;
use crate::tasks::gate::AttemptGate;

/// agy's input to its `PreToolUse` hook for a call of `tool` with `args`.
fn call(tool: &str, args: Value) -> Vec<u8> {
    let input = json!({ "hookEventName": "PreToolUse", "conversationId": "c1", "stepIdx": 4,
        "toolCall": { "id": "call_1", "name": tool, "args": args } });
    input.to_string().into_bytes()
}

#[tokio::test]
async fn the_daemon_denies_every_call_but_reads_and_ants_tools_while_the_attempt_lacks_its_trail() {
    let calls = [
        ("read_file", json!({ "Path": "/w/a.txt" }), true),
        ("view_file", json!({}), true),
        ("grep_search", json!({}), true),
        ("list_dir", json!({}), true),
        ("find_by_name", json!({}), true),
        ("list_resources", json!({}), true),
        ("read_resource", json!({}), true),
        ("exit_plan_mode", json!({}), true),
        ("call_mcp_tool", json!({ "ServerName": "ants", "ToolName": "run_trail", "Arguments": {} }), true),
        ("call_mcp_tool", json!({ "ServerName": "ants", "ToolName": "task", "Arguments": {} }), true),
        ("call_mcp_tool", json!({ "ServerName": "elsewhere", "ToolName": "run_trail" }), false),
        ("call_mcp_tool", json!({ "ServerName": "ants", "ToolName": "run_command" }), false),
        ("write_file", json!({ "Path": "/w/b.txt", "Content": "x" }), false),
        ("edit_file", json!({}), false),
        ("run_command", json!({ "CommandLine": "touch x" }), false),
        ("run_workflow", json!({}), false),
        ("invoke_subagent", json!({}), false),
        ("manage_task", json!({}), false),
        ("a_tool_agy_adds", json!({}), false),
    ];
    let refused = async || Some("Task t-1: development is blocked by the trail gate: no trail.".to_owned());
    let open = async || None;
    for (tool, args, before) in calls {
        let held = answer(&call(tool, args.clone()), refused).await;
        assert_eq!(held["decision"], if before { "allow" } else { "deny" }, "{tool} {args}: {held}");
        if !before {
            let reason = held["reason"].as_str().unwrap();
            assert!(reason.contains("blocked by the trail gate") && reason.contains("call_mcp_tool"), "{reason}");
        }
        assert_eq!(answer(&call(tool, args), open).await, json!({ "decision": "allow" }), "{tool}: the gate is open");
    }
    let subagent = json!({ "conversationId": "sub", "rootConversationId": "c1",
        "toolCall": { "id": "call_2", "name": "write_file", "args": {} } });
    let held = answer(subagent.to_string().as_bytes(), refused).await;
    assert_eq!(held["decision"], "deny", "a subagent's call is held by its parent's attempt: {held}");
    for unread in [&b"not json"[..], b"{}", br#"{"toolCall": "run_command"}"#, b""] {
        let denied = answer(unread, open).await;
        assert_eq!(denied["decision"], "deny", "{}: {denied}", String::from_utf8_lossy(unread));
    }
}

/// A server answering one request with `status` and `body`: its URL, as an MCP server's, and the request it got.
async fn answering(status: u16, body: &str) -> (String, tokio::task::JoinHandle<String>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let body = body.to_owned();
    let served = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let (mut got, mut buf) = (Vec::new(), [0u8; 4096]);
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            got.extend_from_slice(&buf[..n]);
            let text = String::from_utf8_lossy(&got);
            let Some((head, rest)) = text.split_once("\r\n\r\n") else { continue };
            let length = head.lines().find_map(|line| {
                let line = line.to_ascii_lowercase();
                line.strip_prefix("content-length:")?.trim().parse::<usize>().ok()
            });
            if n == 0 || rest.len() >= length.unwrap_or(0) {
                break;
            }
        }
        let reply = format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
        stream.write_all(reply.as_bytes()).await.unwrap();
        String::from_utf8_lossy(&got).into_owned()
    });
    (url, served)
}

/// What agy gets from the hook command `command` given `input` on stdin: its output.
async fn hooked(command: &str, input: &[u8]) -> String {
    let mut hook = Command::new("sh")
        .args(["-c", command])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = hook.stdin.take().unwrap();
    stdin.write_all(input).await.unwrap();
    drop(stdin);
    let output = hook.wait_with_output().await.unwrap();
    String::from_utf8(output.stdout).unwrap()
}

#[tokio::test]
async fn the_hook_posts_the_call_with_the_token_and_denies_when_the_daemon_does_not_answer() {
    let dir = ants_test_support::scratch_dir("agy-gate-hook");
    let auth = dir.join("gate-auth");
    std::fs::write(&auth, "Authorization: Bearer secret-token").unwrap();
    let input = call("write_file", json!({ "Path": "/it's/a file", "Content": "x" }));
    let allowed = r#"{"decision":"allow"}"#;

    let (url, served) = answering(200, allowed).await;
    let command = gate_hook(&format!("{url}/{}", PATH), &auth);
    assert_eq!(hooked(&command, &input).await, allowed, "the daemon's answer, untouched");
    let request = served.await.unwrap();
    assert!(request.starts_with("POST /mcp/gate HTTP/1.1\r\n"), "{request}");
    assert!(request.to_ascii_lowercase().contains("authorization: bearer secret-token\r\n"), "{request}");
    assert!(request.ends_with(&String::from_utf8(input.clone()).unwrap()), "{request}");
    assert!(!command.contains("secret-token"), "the token is in no argument: {command}");

    let (url, served) = answering(200, r#"{"decision":"deny","reason":"no trail"}"#).await;
    let command = gate_hook(&format!("{url}/{}", PATH), &auth);
    let denied: Value = serde_json::from_str(&hooked(&command, &input).await).unwrap();
    assert_eq!(denied, json!({ "decision": "deny", "reason": "no trail" }));
    served.await.unwrap();

    let silent = async |status: u16, body: &str| {
        let (url, served) = answering(status, body).await;
        let command = gate_hook(&format!("{url}/{}", PATH), &auth);
        let out: Value = serde_json::from_str(&hooked(&command, &input).await).expect("an answer agy reads");
        served.await.unwrap();
        out
    };
    for (status, body) in [(500, "boom"), (401, "unknown or missing bearer token"), (200, "")] {
        let out = silent(status, body).await;
        assert_eq!(out["decision"], "deny", "{status} {body:?}: {out}");
        assert!(out["reason"].as_str().unwrap().contains("trail gate could not be asked"), "{out}");
    }

    let (url, served) = answering(200, allowed).await;
    served.abort();
    let command = gate_hook(&format!("{url}/{}", PATH), &auth);
    let out: Value = serde_json::from_str(&hooked(&command, &input).await).unwrap();
    assert_eq!(out["decision"], "deny", "nothing listens: {out}");

    let missing = gate_hook("http://127.0.0.1:1/mcp/gate", &dir.join("no-such-file"));
    let out: Value = serde_json::from_str(&hooked(&missing, &input).await).unwrap();
    assert_eq!(out["decision"], "deny", "no token to send: {out}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn only_a_session_of_a_required_attempt_gets_the_hook_and_needs_ants_tools_over_http_for_it() {
    let Some(tasks) = Tasks::start().await else { return };
    let (_task, _fence, thread) = tasks.started("Read the fixture", "m1").await;
    let ant: UserId = "dev-b".parse().unwrap();
    let envelope = Envelope::on_thread(thread.clone(), ants_test_support::human(), ant.clone(), "go");
    let gate = AttemptGate::of(Some(&tasks.stores), &ant, &envelope).await.unwrap().unwrap();

    let agy = Agy::new("agy-gate", "");
    agy.version(1, "1.5.27");
    agy.session(2, &[vec![init("c1")]]);
    agy.version(3, "1.5.27");
    agy.session(4, &[vec![init("c2")]]);
    agy.version(5, "1.5.27");
    agy.session(6, &[vec![init("c3")]]);
    agy.version(7, "1.5.27");
    let ants = McpServerHttp::new("ants", "http://127.0.0.1:1/mcp")
        .headers(vec![HttpHeader::new("Authorization", "Bearer secret-token")]);
    let servers = vec![McpServer::Http(ants)];
    let with_ants = |launch: Launch| {
        let servers = servers.clone();
        launch.with_mcp(Arc::new(move |_: &crate::harness::McpSession<'_>| servers.clone())).for_thread(&thread)
    };
    let hooks = |run: usize| -> Value {
        let file = agy.private(run).join(".agents/hooks.json");
        serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap()
    };

    let gated = with_ants(agy.launch(ModelSettings::default())).with_trail_gate(Some(gate.clone()));
    let session = Session::start(&gated, None).await.unwrap();
    let written = hooks(2);
    let keys = |hooks: &Value| -> Vec<String> {
        hooks.as_object().unwrap().keys().filter(|key| key.starts_with("ants-trail-gate-")).cloned().collect()
    };
    let [key] = &keys(&written)[..] else { panic!("one gate group: {written}") };
    assert!(key.len() > "ants-trail-gate-".len() + 16, "a key no workspace can guess: {key}");
    let group = &written[key]["PreToolUse"][0];
    assert_eq!(group["matcher"], "*", "{written}");
    let hook = &group["hooks"][0];
    assert_eq!((&hook["type"], &hook["timeout"]), (&json!("command"), &json!(25)), "{written}");
    let command = hook["command"].as_str().unwrap();
    assert!(command.contains("'http://127.0.0.1:1/mcp/gate'"), "{command}");
    assert!(command.contains("--noproxy '*'") && command.contains("-H 'Expect:'"), "{command}");
    assert!(!written.to_string().contains("secret-token"), "the token is in a file of the private directory");
    let auth = agy.private(2).join("gate-auth");
    assert_eq!(std::fs::read_to_string(&auth).unwrap(), "Authorization: Bearer secret-token");
    let mode = std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(auth).unwrap().permissions());
    assert_eq!(mode & 0o777, 0o600, "the token is for the owner alone");
    assert_eq!(written["ants"]["PreInvocation"][0]["timeout"], 5, "the steer hook stays");
    session.close().await;
    let second = Session::start(&gated, None).await.unwrap();
    let again = hooks(4);
    assert_ne!(keys(&again), keys(&written), "each session names its gate group anew");
    second.close().await;

    let ungated = with_ants(agy.launch(ModelSettings::default()));
    let session = Session::start(&ungated, None).await.unwrap();
    assert!(keys(&hooks(6)).is_empty(), "{}", hooks(6));
    session.close().await;

    let blind = agy.launch(ModelSettings::default()).for_thread(&thread).with_trail_gate(Some(gate));
    let err = Session::start(&blind, None).await.err().expect("no way to ask the gate");
    assert!(format!("{err:#}").contains("trail gate needs ants' MCP server over HTTP"), "{err:#}");
}
