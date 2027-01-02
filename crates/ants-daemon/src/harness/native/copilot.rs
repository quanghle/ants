//! Copilot CLI through the GitHub Copilot SDK (`protocol = "copilot-sdk"`): `copilot --server --stdio`, one CLI per ACP
//! connection, driven by the SDK's client over the CLI's stdio.
//!
//! The SDK is linked without its features, so it neither downloads nor starts a CLI: the translator starts the
//! definition's command itself and hands the SDK its stdio. Sessions are the CLI's own, created with an id chosen here,
//! resumed and forked by id; a fork's totals start at its parent's, so its ACP id carries that base ([`based_id`]). Each
//! carries the ant's model and reasoning effort, the ants MCP server and a permission
//! handler approving whatever the CLI asks about the tools the definition leaves it, so nothing waits on a human, or,
//! when the ant asks ants about its tools, sending it to ants ([`super::approve`]).
//! Events are read by their type name and JSON data rather than as the SDK's typed enum, which lacks the types of
//! newer CLIs.

use std::collections::{HashSet, VecDeque};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use agent_client_protocol::Error;
use agent_client_protocol::v1::schema::{
    ContentBlock, PromptResponse, TextContent, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields,
};
use ants_proto::{McpServerState, McpStatus};
use anyhow::bail;
use copilot_sdk as sdk;
use sdk::session::Session;
use sdk::subscription::{EventSubscription, RecvErrorKind};
use sdk::{
    CreateSessionOptions, DeliveryMode, ErrorKind, ProtocolErrorKind, ResumeSessionOptions, SessionEvent, SessionId,
    SetModelOptions,
};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::{mpsc, watch};

use self::args::SessionArgs;
use self::own::Routing;
use self::permissions::{Asking, Permissions};
use self::turn::{Turn, message, text, tokens, tool_call};
use super::turn::Spent;
use super::{
    Cli, Harness, Info, Native, NativeSession, Open, Process, Setting, Updates, ants_unreachable, based_id, cost_base,
    failed, is_flag, mcp_servers_json, signed_out, unsupported,
};
use crate::harness::FusionTier;
use crate::harness::mcp_sign_in::Report;
use crate::sync::MutexExt as _;

mod args;
mod gate;
mod mcp_sign_in;
mod mcp_startup;
mod own;
mod permissions;
mod turn;

/// The release of copilot-sdk linked, as pinned in ants-daemon's Cargo.toml: the CLI must speak its protocol.
const SDK_VERSION: &str = "2.0.8";

/// The CLI's own arguments, before the definition's: its JSON-RPC server on stdio, neither updating itself nor sending
/// its client telemetry.
const SERVER_ARGS: [&str; 4] = ["--server", "--stdio", "--no-auto-update", "--disable-client-telemetry"];

/// Arguments making the CLI run something other than its server.
const FOREIGN_ARGS: [&str; 9] =
    ["--acp", "-p", "--prompt", "-i", "--interactive", "--resume", "-r", "--continue", "--connect"];

/// US dollars of a nano AI credit, the unit the CLI counts a session's cost in: an AI credit is US$0.01.
const USD_PER_NANO_AIU: f64 = 1e-11;

/// What the daemon's `initialize` names the CLI, as `copilot --version` does.
const NAME: &str = "GitHub Copilot CLI";

pub(crate) struct Copilot {
    shared: Arc<Shared>,
    version: String,
}

/// One CLI and the SDK's client of it, shared by its sessions.
struct Shared {
    cli: Cli,
    args: SessionArgs,
    /// The servers `--additional-mcp-config` adds to every session.
    mcp: Map<String, Value>,
    client: sdk::Client,
    process: tokio::sync::Mutex<Process>,
    /// True once the CLI's output ended.
    closed: watch::Receiver<bool>,
}

impl Shared {
    /// The error answering a failed SDK call: how the CLI exited once its output ended, else the SDK's error.
    async fn error(&self, e: &sdk::Error) -> Error {
        if e.is_transport_failure() || *self.closed.borrow() { self.exited().await } else { failed(e) }
    }

    /// The error of the CLI's output ending.
    async fn exited(&self) -> Error {
        self.process.lock().await.exited().await
    }

    /// Wait for the CLI's output to end.
    async fn ended(&self) {
        let mut closed = self.closed.clone();
        // Fails only once the reader is gone, which ends the output too.
        let _ = closed.wait_for(|closed| *closed).await;
    }

    /// Check the CLI speaks the SDK's protocol and is signed in; its version.
    async fn handshake(&self) -> Result<String, Error> {
        if let Err(e) = self.client.verify_protocol_version().await {
            if let ErrorKind::Protocol(ProtocolErrorKind::VersionMismatch { server, min, max, .. }) = e.kind() {
                let cli = self.client.get_status().await.map_or_else(|_| "copilot".to_owned(), |s| s.version);
                return Err(failed(format!(
                    "Copilot CLI {cli} speaks SDK protocol {server}, copilot-sdk {SDK_VERSION} linked into ants \
                     speaks {min} to {max}: run a Copilot CLI speaking protocol {max}"
                )));
            }
            return Err(self.error(&e).await);
        }
        let status = match self.client.get_status().await {
            Ok(status) => status,
            Err(e) => return Err(self.error(&e).await),
        };
        let auth = match self.client.get_auth_status().await {
            Ok(auth) => auth,
            Err(e) => return Err(self.error(&e).await),
        };
        if !auth.is_authenticated {
            let detail = auth.status_message.unwrap_or_else(|| "Not authenticated".to_owned());
            return Err(signed_out(format!("Copilot CLI {}: {detail}", status.version)));
        }
        Ok(status.version)
    }

    /// Resolve the requested Fusion preference against the signed-in account's current catalog.
    async fn fusion_tier(&self, model: Option<&str>) -> Result<Option<sdk::FusionTier>, Error> {
        let Some(tier) = self.cli.fusion_tier().filter(|_| matches!(model, Some("auto" | "fusion"))) else {
            return Ok(None);
        };
        let name = tier.as_str();
        let catalog = match self.client.rpc().models().list().await {
            Ok(catalog) => catalog,
            Err(error) => {
                let error = self.error(&error).await;
                return Err(failed(format!("checking Copilot fusion_tier {name:?}: {error}")));
            }
        };
        let descriptor = catalog
            .auto
            .and_then(|auto| auto.tiers.into_iter().find(|entry| entry.fusion_tier.as_deref() == Some(name)));
        match descriptor {
            Some(entry) if entry.status.enabled => Ok(Some(match tier {
                FusionTier::Standard => sdk::FusionTier::Standard,
                FusionTier::High => sdk::FusionTier::High,
                FusionTier::Max => sdk::FusionTier::Max,
            })),
            Some(entry) => {
                let detail = entry.status.message.or(entry.status.reason).unwrap_or_else(|| "disabled".to_owned());
                Err(failed(format!("Copilot fusion_tier {name:?} is unavailable: {detail}")))
            }
            None => {
                Err(failed(format!("Copilot fusion_tier {name:?} is unavailable in the account's routing catalog")))
            }
        }
    }

    /// The handler answering the CLI's permission requests of a session whose prompt running sends them to `asking`
    /// and whose ants MCP servers are `ants` ([`Permissions`]).
    fn permissions(&self, asking: Asking, ants: &Map<String, Value>) -> Arc<dyn sdk::handler::PermissionHandler> {
        Arc::new(Permissions {
            cli: self.cli.clone(),
            client: self.client.clone(),
            asking,
            ants: ants.keys().cloned().collect(),
        })
    }
}

/// The settings every session opens with, whether new, resumed or forked: streamed replies, the session's working
/// directory, MCP servers and skills, the ant's model and reasoning effort, no session telemetry, and the permission
/// handler.
macro_rules! settings {
    ($config:expr, $shared:expr, $open:expr, $asking:expr, $tier:expr, $ants:expr, $servers:expr) => {{
        let shared: &Shared = $shared;
        let open: &Open = $open;
        let ants: &Map<String, Value> = $ants;
        let (model, effort, args) = (shared.cli.model(), shared.cli.effort(), &shared.args);
        let mut config = $config
            .with_working_directory(open.cwd.clone())
            .with_events(|events| events.with_streaming(true))
            .with_github(|github| {
                let github = github.with_telemetry_enabled(false);
                match &$tier {
                    Some(tier) => github.with_capi(sdk::CapiSessionOptions::new().with_fusion_tier(tier.clone())),
                    None => github,
                }
            })
            .with_permissions(|permissions| permissions.with_on_request(shared.permissions($asking, ants)))
            .with_inference(|mut inference| {
                if let Some(effort) = effort {
                    inference = inference.with_reasoning_effort(effort);
                }
                if let Some(tier) = &args.context {
                    inference = inference.with_context_tier(tier.clone());
                }
                inference
            })
            .with_tools(|mut tools| {
                if let Some(available) = &args.available {
                    tools = tools.with_available_tools(available.clone());
                }
                if let Some(excluded) = &args.excluded {
                    tools = tools.with_excluded_tools(excluded.clone());
                }
                tools
            });
        if let Some(model) = model {
            config = config.with_model(model);
        }
        if let Some(attempt) = shared.cli.trail_gate() {
            let gate = gate::Gate::new(attempt.clone(), ants.keys().cloned().collect());
            config = config.with_hooks(|hooks| hooks.with_enable_repository_hooks(false).with_handlers(Arc::new(gate)));
        }
        if let Some(skills) = &open.skills {
            config = config.with_skills(|own| own.with_directories([skills.dir.clone()]));
        }
        if let Some(servers) = $servers {
            config = config.with_mcp(|mcp| mcp.with_servers(servers));
        }
        config
    }};
}

impl Native for Copilot {
    type Session = CopilotSession;

    fn validate(harness: &Harness) -> anyhow::Result<()> {
        if let Some(mode) = &harness.mode {
            bail!(
                "protocol copilot-sdk takes no mode, not {mode}: the definition's args choose Copilot's tools \
                 (--available-tools, --excluded-tools)"
            );
        }
        let foreign = |arg: &&String| FOREIGN_ARGS.iter().any(|flag| is_flag(arg, flag));
        if let Some(arg) = harness.args.iter().find(foreign) {
            bail!("protocol copilot-sdk runs the CLI's server, which {arg} in args would replace");
        }
        SessionArgs::take(&mut harness.args.clone()).map_err(anyhow::Error::msg)?;
        for (name, value) in &harness.context {
            SessionArgs::take(&mut value.args.clone()).map_err(|e| anyhow::anyhow!("context {name}: {e}"))?;
        }
        Ok(())
    }

    async fn start(cli: Cli) -> Result<Self, Error> {
        let mut own = cli.args().to_vec();
        let args = SessionArgs::take(&mut own).map_err(failed)?;
        let cli = cli.with_args(own).with_loopback_unproxied();
        let mcp = args.mcp_servers().map_err(failed)?;
        let (process, stdin, stdout) = cli.spawn(SERVER_ARGS, None).await?;
        let (closing, closed) = watch::channel(false);
        let cwd = std::env::current_dir().unwrap_or_default();
        let entra = cli.entra_client_id().map(|id| sdk::EntraAuthConfig {
            client_id: id.to_owned(),
            mats_app_name: None,
            one_auth_application_id: None,
        });
        let client = sdk::Client::from_streams_with_entra(
            sdk::ClientMode::CodingAgent,
            Output { inner: stdout, closing },
            stdin,
            cwd,
            entra,
        )
        .map_err(|e| failed(format!("{}: {e}", cli.name())))?;
        let shared = Arc::new(Shared { cli, args, mcp, client, process: tokio::sync::Mutex::new(process), closed });
        let version = shared.handshake().await?;
        Ok(Self { shared, version })
    }

    fn info(&self) -> Info {
        Info {
            name: NAME.to_owned(),
            version: self.version.clone(),
            load: true,
            fork: true,
            images: true,
            http_mcp: true,
            steer: true,
        }
    }

    const MCP: bool = true;

    const ASKS: bool = true;

    async fn new_session(&self, open: Open) -> Result<CopilotSession, Error> {
        let tier = self.shared.fusion_tier(self.shared.cli.model()).await?;
        self.open_session(None, open, 0.0, tier).await
    }

    async fn load_session(&self, id: &str, open: Open) -> Result<CopilotSession, Error> {
        let (id, base) = cost_base(id);
        let tier = self.shared.fusion_tier(self.shared.cli.model()).await?;
        self.open_session(Some(id), open, base, tier).await
    }

    async fn fork_session(&self, id: &str, open: Open) -> Result<CopilotSession, Error> {
        let tier = self.shared.fusion_tier(self.shared.cli.model()).await?;
        let parent = SessionId::from(cost_base(id).0);
        let request = sdk::rpc::SessionsForkRequest { session_id: parent, ..Default::default() };
        let forked = match self.shared.client.rpc().sessions().fork(request).await {
            Ok(forked) => forked.session_id,
            Err(e) => return Err(self.shared.error(&e).await),
        };
        // The fork's accounting starts at its parent's, which the parent's thread already counted.
        let metrics = json!({ "sessionId": forked });
        let base = match self.shared.client.call("session.usage.getMetrics", Some(metrics)).await {
            Ok(metrics) => metrics["totalNanoAiu"].as_f64().unwrap_or_default() * USD_PER_NANO_AIU,
            Err(e) => return Err(self.shared.error(&e).await),
        };
        self.open_session(Some(&forked), open, base, tier).await
    }
}

impl Copilot {
    /// Open or resume a CLI session, whose totals start at `base` US dollars.
    async fn open_session(
        &self,
        resume: Option<&str>,
        open: Open,
        base: f64,
        tier: Option<sdk::FusionTier>,
    ) -> Result<CopilotSession, Error> {
        let shared = &self.shared;
        let ants = ants_servers(&open);
        let asking = Asking::default();
        let start = |servers: Map<String, Value>| {
            let servers = if servers.is_empty() {
                None
            } else {
                Some(
                    serde_json::from_value(Value::Object(servers))
                        .map_err(|e| failed(format!("the session's MCP servers: {e}")))?,
                )
            };
            let prepared = if let Some(id) = resume {
                let config = ResumeSessionOptions::new(SessionId::from(id));
                shared.client.prepare_resume_session(settings!(
                    config,
                    shared,
                    &open,
                    asking.clone(),
                    tier,
                    &ants,
                    servers
                ))
            } else {
                let config = CreateSessionOptions::default().with_session_id(uuid::Uuid::new_v4().to_string());
                shared.client.prepare_session(settings!(config, shared, &open, asking.clone(), tier, &ants, servers))
            }
            .map_err(failed)?;
            let events = prepared.subscribe();
            Ok::<_, Error>((prepared, events))
        };
        let mut servers = shared.mcp.clone();
        servers.extend(ants.clone());
        let (prepared, events) = start(servers)?;
        let mut mcp =
            SessionMcp { startup: mcp_startup::Failures::new(ants.keys().cloned().collect()), ants: ants.clone() };
        let (session, events) = match prepared.start().await {
            Ok(session) => (session, events),
            Err(error) => {
                let omitted: Vec<_> = shared.mcp.keys().filter(|name| !mcp.ants.contains_key(*name)).collect();
                if omitted.is_empty() || *shared.closed.borrow() || !mcp_startup::rejected(&error) {
                    return Err(shared.error(&error).await);
                }
                let (retry, events) = start(mcp.ants.clone())?;
                let session = match retry.start().await {
                    Ok(session) => session,
                    Err(error) => return Err(shared.error(&error).await),
                };
                for name in omitted {
                    mcp.startup.failed(shared.cli.name(), name);
                }
                (session, events)
            }
        };
        Ok(CopilotSession::open(shared.clone(), session, events, base, (open.sign_ins, open.own_turns), asking, mcp)
            .await)
    }
}

/// The CLI's stdout, saying when it ends.
struct Output<R> {
    inner: R,
    closing: watch::Sender<bool>,
}

impl<R: AsyncRead + Unpin> AsyncRead for Output<R> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let (before, room) = (buf.filled().len(), buf.remaining() > 0);
        let read = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(result) = &read
            && (result.is_err() || (room && buf.filled().len() == before))
        {
            self.closing.send_replace(true);
        }
        read
    }
}

/// The ants MCP servers of a session opening with `open`, by name, as the CLI is given them.
fn ants_servers(open: &Open) -> Map<String, Value> {
    match mcp_servers_json(&open.mcp_servers) {
        Value::Object(ants) => ants,
        _ => Map::new(),
    }
}

/// How long a prompt waits for the session's ants MCP servers to connect before it goes without them
/// ([`CopilotSession::reach_ants`]).
const ANTS_CONNECTING: std::time::Duration = std::time::Duration::from_secs(if cfg!(test) { 2 } else { 15 });

/// Back off once before repeating a timed-out MCP listing in the same session; a busy CLI may still be starting MCP.
const ANTS_LIST_RETRY: std::time::Duration = std::time::Duration::from_millis(if cfg!(test) { 500 } else { 5_000 });

/// The CLI must take a prompt, not just return a message id while its session cannot start (for example, when its
/// event store cannot be written). Once it reports work, the daemon's prompt and stall limits take over.
const PROMPT_START: std::time::Duration = std::time::Duration::from_secs(if cfg!(test) { 2 } else { 30 });

/// The CLI can report failed persistence just after idle, as it flushes the events asynchronously.
const PERSISTENCE_GRACE: std::time::Duration = std::time::Duration::from_millis(if cfg!(test) { 250 } else { 1_000 });

/// An MCP server as the CLI's `session.mcp.list` reports it.
fn mcp_server(server: &Value) -> McpServerState {
    let status = match server["status"].as_str() {
        Some("stopped" | "not_configured") => McpStatus::Disabled,
        word => super::mcp_status(word),
    };
    super::mcp_server_state(server, status, server["error"].as_str(), server["source"].as_str(), None)
}

/// A session event store failure is terminal, even without an idle, and can arrive between prompts or during resume.
type Persistence = Arc<Mutex<Option<String>>>;

/// The session's required MCP servers and the failures observed while setting it up or running it.
struct SessionMcp {
    ants: Map<String, Value>,
    startup: mcp_startup::Failures,
}

pub(crate) struct CopilotSession {
    shared: Arc<Shared>,
    session: Session,
    routing: Arc<Routing>,
    persistence: Persistence,
    mcp_startup: Arc<Mutex<mcp_startup::Failures>>,
    asking: Asking,
    router: tokio::task::JoinHandle<()>,
    /// The model and reasoning effort it runs, if set.
    model: Mutex<Option<String>>,
    effort: Mutex<Option<String>>,
    /// The context window's use and the session's cost, as last reported.
    spent: Mutex<Spent>,
    steers: Arc<Steers>,
    /// The session, for sign-ins to MCP servers.
    opened: Arc<mcp_sign_in::Opened>,
    /// Its ants MCP servers, by name, as the CLI was given them.
    ants: Map<String, Value>,
    /// Signs it in to the definition's `mcp_sign_in` servers as they need it, if it serves a thread.
    watcher: Option<tokio::task::JoinHandle<()>>,
}

/// The messages steering the prompt running ([`NativeSession::steer`]), sent with immediate delivery. The prompt ends
/// at an idle only once the CLI took each into its loop, as its `user.message` tells: one sent as a turn ended
/// starts another, whose answer is the prompt's.
#[derive(Default)]
struct Steers {
    state: Mutex<SteerState>,
    /// Wakes the prompt when a send is answered or fails, which may leave an idle nothing more to wait for.
    settled: tokio::sync::Notify,
}

#[derive(Default)]
struct SteerState {
    /// Whether a prompt runs that takes steers: until it ends.
    open: bool,
    /// Sends not yet answered.
    sending: usize,
    /// Messages sent whose `user.message` has not come.
    pending: HashSet<String>,
    /// Messages whose `user.message` came before their send was answered.
    delivered: HashSet<String>,
}

impl Steers {
    fn open(&self) {
        *self.state.locked() = SteerState { open: true, ..SteerState::default() };
    }

    /// Note the `user.message` of message `id`.
    fn delivered(&self, id: &str) {
        let mut state = self.state.locked();
        if !state.pending.remove(id) {
            state.delivered.insert(id.to_owned());
        }
    }

    /// Whether an immediate steer was sent but the CLI has not taken it yet.
    fn waiting(&self) -> bool {
        let state = self.state.locked();
        state.sending > 0 || !state.pending.is_empty()
    }

    /// At an idle, whether the prompt ends, taking no more steers; else a steer is yet to come.
    fn close(&self) -> bool {
        let mut state = self.state.locked();
        state.open = state.sending > 0 || !state.pending.is_empty();
        !state.open
    }
}

impl Drop for CopilotSession {
    fn drop(&mut self) {
        self.asking.closing.send_replace(true);
        self.router.abort();
        if let Some(watcher) = &self.watcher {
            watcher.abort();
        }
    }
}

impl CopilotSession {
    /// Call `method` of the session with `params`.
    async fn call(&self, method: &str, mut params: Value) -> Result<Value, Error> {
        params["sessionId"] = json!(self.session.id());
        match self.shared.client.call(method, Some(params)).await {
            Ok(result) => Ok(result),
            Err(e) => Err(self.shared.error(&e).await),
        }
    }

    /// The session started, once signed in to the definition's `mcp_sign_in` servers needing it if it reports its
    /// sign-ins to `sign_ins` ([`mcp_sign_in`]).
    async fn open(
        shared: Arc<Shared>,
        session: Session,
        events: EventSubscription,
        base: f64,
        reports: (Option<Report>, Option<crate::harness::own_turn::OwnTurnReport>),
        asking: Asking,
        mcp: SessionMcp,
    ) -> Self {
        let SessionMcp { ants, startup } = mcp;
        let (sign_ins, own_turns) = reports;
        let steers = Arc::new(Steers::default());
        let routing = Arc::new(Routing::new(own_turns, steers.clone()));
        let opened = Arc::new(mcp_sign_in::Opened { shared: shared.clone(), session: session.id().clone() });
        let servers = shared.cli.mcp_sign_in().to_vec();
        let (watched, watching) = mpsc::unbounded_channel();
        let watched = sign_ins.as_ref().filter(|_| !servers.is_empty()).map(|_| watched);
        let mcp_startup = Arc::new(Mutex::new(startup));
        let persistence = Persistence::default();
        let router = tokio::spawn(route(
            events,
            routing.clone(),
            persistence.clone(),
            Arc::downgrade(&opened),
            watched,
            mcp_startup.clone(),
        ));
        let (watcher, ready) = match sign_ins.filter(|_| !servers.is_empty()) {
            Some(report) => {
                let (ready, opening) = tokio::sync::oneshot::channel();
                let watch = mcp_sign_in::watch(opened.clone(), servers, report, watching, ready);
                (Some(tokio::spawn(watch)), Some(opening))
            }
            None => (None, None),
        };
        let (model, effort) = (shared.cli.model().map(str::to_owned), shared.cli.effort().map(str::to_owned));
        let opened = Self {
            shared,
            session,
            routing,
            persistence,
            mcp_startup,
            asking,
            router,
            model: Mutex::new(model),
            effort: Mutex::new(effort),
            spent: Mutex::new(Spent::from(base)),
            steers,
            opened,
            ants,
            watcher,
        };
        if let Some(ready) = ready {
            let _ = ready.await;
        }
        opened
    }

    /// Have the session's ants MCP servers connected before a prompt, so the turn has their tools. The CLI never
    /// retries a server whose connection failed, leaving its tools out for the rest of the session: one it reports
    /// failed, or does not list, is restarted once with its configuration. One still connecting is waited for. All of
    /// it within [`ANTS_CONNECTING`], calls included. A listing that times out is retried once in the same session
    /// after [`ANTS_LIST_RETRY`], with a fresh connection window; if it still times out, or servers do not connect,
    /// the prompt is not sent ([`ants_unreachable`]), and the daemon retries once in a new session. An error answer
    /// to the listing, such as an unsupported method, lets the prompt go on.
    async fn reach_ants(&self) -> Result<(), Error> {
        if self.ants.is_empty() {
            return Ok(());
        }
        let harness = self.shared.cli.name();
        let mut deadline = tokio::time::Instant::now() + ANTS_CONNECTING;
        let poll = std::time::Duration::from_millis(100);
        let within = async |method: &str, params: Value, deadline| {
            tokio::time::timeout_at(deadline, self.call(method, params))
                .await
                .map_err(|_| failed(format!("{method} did not answer within {}s", ANTS_CONNECTING.as_secs())))
        };
        let mut restarted = HashSet::new();
        let mut retried = false;
        loop {
            let list = match within("session.mcp.list", json!({}), deadline).await {
                Ok(Ok(list)) => list,
                Ok(Err(e)) => {
                    tracing::warn!(harness, error = %e, "listing the Copilot CLI's MCP servers before a prompt");
                    return Ok(());
                }
                Err(_) if !retried => {
                    retried = true;
                    tracing::warn!(harness, session = %self.session.id(), backoff = ?ANTS_LIST_RETRY, "retrying the timed-out Copilot MCP listing in the same session");
                    tokio::time::sleep(ANTS_LIST_RETRY).await;
                    deadline = tokio::time::Instant::now() + ANTS_CONNECTING;
                    continue;
                }
                Err(e) => {
                    tracing::warn!(
                        harness,
                        error = %e,
                        session = %self.session.id(),
                        "the session's ants MCP servers did not connect: the prompt is not sent"
                    );
                    return Err(ants_unreachable(e));
                }
            };
            // A CLI listing no servers at all says nothing of them.
            let Some(servers) = list["servers"].as_array() else { return Ok(()) };
            let (mut connecting, mut lost) = (Vec::new(), Vec::new());
            for (name, config) in &self.ants {
                let server = servers.iter().find(|server| server["name"] == name.as_str());
                let status = server.and_then(|server| server["status"].as_str()).unwrap_or("absent");
                let error = server.and_then(|server| server["error"].as_str()).unwrap_or_default();
                match status {
                    "connected" => {}
                    "pending" => connecting.push(name),
                    _ if restarted.insert(name.clone()) => {
                        tracing::warn!(
                            harness,
                            server = %name,
                            status,
                            error,
                            session = %self.session.id(),
                            "restarting the session's ants MCP server before a prompt"
                        );
                        let restart = json!({ "serverName": name, "config": config });
                        match within("session.mcp.restartServer", restart, deadline).await.unwrap_or_else(Err) {
                            Ok(_) => connecting.push(name),
                            Err(e) => lost.push(format!("{name}: restart failed: {e}")),
                        }
                    }
                    _ => lost.push(format!("{name}: {status} {error}").trim_end().to_owned()),
                }
            }
            if lost.is_empty() && connecting.is_empty() {
                return Ok(());
            }
            if lost.is_empty() {
                let now = tokio::time::Instant::now();
                if now < deadline {
                    tokio::time::sleep_until(deadline.min(now + poll)).await;
                    let now = tokio::time::Instant::now();
                    if now < deadline {
                        // A pending listing is more useful than one with less than a poll left to answer.
                        if deadline.saturating_duration_since(now) >= poll {
                            continue;
                        }
                        tokio::time::sleep_until(deadline).await;
                    }
                }
            }
            lost.extend(
                connecting
                    .into_iter()
                    .map(|name| format!("{name}: still connecting after {}s", ANTS_CONNECTING.as_secs())),
            );
            let lost = lost.join("; ");
            tracing::warn!(
                harness,
                servers = %lost,
                session = %self.session.id(),
                "the session's ants MCP servers did not connect: the prompt is not sent"
            );
            return Err(ants_unreachable(lost));
        }
    }

    /// Report the context window's use and the session's cost, as `change` updates them.
    fn spent(&self, updates: &Updates, change: impl FnOnce(&mut Spent)) {
        let spent = {
            let mut spent = self.spent.locked();
            change(&mut spent);
            *spent
        };
        spent.report(updates);
    }

    /// The CLI did not start the prompt; a returned message id alone is not acknowledgement that it took it.
    fn unstarted(&self, sent: bool) -> Error {
        if let Some(error) = self.persistence.locked().clone() {
            return failed(error);
        }
        let detail = if sent {
            "session.send returned a message id but no user.message, model or tool progress followed"
        } else {
            "session.send did not answer"
        };
        failed(format!(
            "Copilot CLI did not start the prompt in session {} within {}s: {detail}; check the session event store",
            self.session.id(),
            PROMPT_START.as_secs()
        ))
    }

    /// Translate an event of the prompt running; whether the session is idle with no steers left.
    fn translate(&self, turn: &mut Turn, event: &SessionEvent, updates: &Updates) -> Option<()> {
        let data = &event.data;
        // Sub-agents run tools for the main agent, which answers with what they found.
        let main = event.agent_id.is_none();
        match event.event_type.as_str() {
            "assistant.message_delta" if main => {
                turn.reply.delta(updates, text(data, "messageId"), text(data, "deltaContent"));
            }
            "assistant.message" if main => turn.reply.whole(updates, text(data, "messageId"), text(data, "content")),
            "assistant.reasoning_delta" if main => {
                turn.reply.thought_delta(updates, text(data, "reasoningId"), text(data, "deltaContent"));
            }
            "assistant.reasoning" if main => {
                turn.reply.whole_thought(updates, text(data, "reasoningId"), text(data, "content"));
            }
            "tool.execution_start" => updates.tool_call(tool_call(data)),
            "tool.execution_complete" => {
                let status = if data["success"] == true { ToolCallStatus::Completed } else { ToolCallStatus::Failed };
                let fields = ToolCallUpdateFields::new().status(status);
                updates.tool_update(ToolCallUpdate::new(text(data, "toolCallId").to_owned(), fields));
            }
            "assistant.usage" => {
                turn.calls += 1;
                turn.tokens.add(tokens(data));
            }
            "session.usage_info" => self.spent(updates, |spent| {
                spent.used = data["currentTokens"].as_u64().unwrap_or(spent.used);
                spent.size = data["tokenLimit"].as_u64().unwrap_or(spent.size);
            }),
            "session.usage_checkpoint" => {
                if let Some(nano) = data["totalNanoAiu"].as_f64() {
                    self.spent(updates, |spent| spent.cost = Some((nano * USD_PER_NANO_AIU - spent.base).max(0.0)));
                }
            }
            "user.message" if main => {
                // The CLI works on: an idle before it ended an earlier turn.
                turn.idle = None;
                self.steers.delivered(text(data, "messageId"));
            }
            "session.error" => turn.failed(data),
            "assistant.idle" | "session.idle" if event.agent_id.is_none() => {
                turn.idle = Some(data["aborted"] == true);
                return self.steers.close().then_some(());
            }
            _ => {}
        }
        None
    }
}

/// The CLI's asynchronous event-store failure: unlike a model error, it never needs an idle to fail the prompt.
fn persistence(event: &SessionEvent) -> Option<&str> {
    if event.event_type == "session.error" && event.data["errorType"] == "persistence" {
        Some(
            event.data["message"]
                .as_str()
                .filter(|message| !message.is_empty())
                .unwrap_or("Copilot CLI could not persist session events"),
        )
    } else {
        None
    }
}

/// An event saying the CLI took the prompt, rather than just queued it. Other session errors still go through turn
/// handling, but a model retry or an ended assistant are progress for this startup deadline.
fn started(event: &SessionEvent) -> bool {
    matches!(
        event.event_type.as_str(),
        "user.message"
            | "assistant.message"
            | "assistant.message_delta"
            | "assistant.reasoning"
            | "assistant.reasoning_delta"
            | "tool.execution_start"
            | "tool.execution_complete"
            | "assistant.turn_start"
            | "assistant.usage"
            | "assistant.idle"
            | "session.error"
    )
}

/// Route the session's events to the prompt running or the CLI's own turn, if any. Those of its MCP servers also go to
/// `watched`, the watcher signing it in, if any, and may end a sign-in waiting for a browser ([`mcp_sign_in::observe`]).
async fn route(
    mut events: EventSubscription,
    routing: Arc<Routing>,
    persistence: Persistence,
    opened: std::sync::Weak<mcp_sign_in::Opened>,
    watched: Option<mpsc::UnboundedSender<SessionEvent>>,
    startup: Arc<Mutex<mcp_startup::Failures>>,
) {
    loop {
        match events.recv().await {
            Ok(event) => {
                if let Some(error) = self::persistence(&event) {
                    *persistence.locked() = Some(error.to_owned());
                }
                if event.event_type.starts_with("session.mcp_") {
                    if let Some(opened) = opened.upgrade() {
                        let prompting = routing.prompting();
                        startup.locked().observe(opened.shared.cli.name(), &event, prompting);
                        mcp_sign_in::observe(&opened, &event);
                    }
                    if let Some(watched) = &watched {
                        let _ = watched.send(event.clone());
                    }
                }
                routing.event(event);
            }
            Err(e) if matches!(e.kind(), RecvErrorKind::Lagged(_)) => {
                tracing::warn!(error = %e, "fell behind the Copilot CLI's session events");
            }
            Err(_) => break,
        }
    }
}

/// How long a turn cancelled for a refused permission decision has to end before the prompt fails.
const REFUSAL_GRACE: std::time::Duration = std::time::Duration::from_secs(10);

/// Clears a slot of the prompt running when it ends, however it does.
struct Running<'a, T>(&'a Mutex<Option<T>>);

impl<T> Drop for Running<'_, T> {
    fn drop(&mut self) {
        self.0.locked().take();
    }
}

impl NativeSession for CopilotSession {
    fn id(&self) -> String {
        based_id(self.session.id(), self.spent.locked().base)
    }

    async fn mcp_servers(&self) -> Result<Vec<McpServerState>, Error> {
        let list = self.call("session.mcp.list", json!({})).await?;
        Ok(list["servers"].as_array().into_iter().flatten().map(mcp_server).collect())
    }

    async fn mcp_sign_in(&self, server: &str) -> Result<Option<String>, Error> {
        let login = self.call("session.mcp.oauth.login", json!({ "serverName": server })).await?;
        let url = mcp_sign_in::browser_url(&login);
        if let Some(url) = &url {
            mcp_sign_in::waiting(&self.opened, server, url);
        }
        Ok(url)
    }

    async fn discard(&self) {
        self.close().await;
        if let Err(e) = self.shared.client.delete_session(self.session.id()).await {
            tracing::warn!(harness = self.shared.cli.name(), error = %e, "deleting the Copilot CLI's session");
        }
    }

    async fn prompt(&self, prompt: Vec<ContentBlock>, updates: Updates) -> Result<PromptResponse, Error> {
        self.reach_ants().await?;
        if let Some(error) = self.persistence.locked().clone() {
            return Err(failed(error));
        }
        self.mcp_startup.locked().reset_required();
        self.run(None, prompt, updates).await
    }

    async fn take_own_turn(
        &self,
        id: &str,
        prompt: Vec<ContentBlock>,
        updates: Updates,
    ) -> Result<PromptResponse, Error> {
        if let Some(error) = self.persistence.locked().clone() {
            return Err(failed(error));
        }
        self.run(Some(id), prompt, updates).await
    }

    async fn steer(&self, prompt: Vec<ContentBlock>) -> Result<bool, Error> {
        {
            let mut state = self.steers.state.locked();
            if !state.open {
                return Ok(false);
            }
            state.sending += 1;
        }
        let sent = self.session.send(message(prompt).with_mode(DeliveryMode::Immediate)).await;
        let sent = {
            let mut state = self.steers.state.locked();
            state.sending -= 1;
            sent.map(|id| {
                if !state.delivered.remove(&id) {
                    state.pending.insert(id);
                }
            })
        };
        self.steers.settled.notify_one();
        match sent {
            Ok(()) => Ok(true),
            Err(e) => Err(self.shared.error(&e).await),
        }
    }

    async fn cancel(&self) {
        if let Err(e) = self.session.abort().await {
            tracing::warn!(harness = self.shared.cli.name(), error = %e, "aborting the Copilot CLI's turn");
        }
    }

    async fn close(&self) {
        self.asking.closing.send_replace(true);
        if let Err(e) = self.session.disconnect().await {
            tracing::warn!(harness = self.shared.cli.name(), error = %e, "detaching the Copilot CLI's session");
        }
    }

    async fn configure(&self, setting: Setting, value: &str) -> Result<(), Error> {
        let (mut model, mut effort) = (self.model.locked().clone(), self.effort.locked().clone());
        match setting {
            Setting::Model => model = Some(value.to_owned()),
            Setting::ReasoningEffort => effort = Some(value.to_owned()),
        }
        let Some(model) = model else { return Err(unsupported("a reasoning effort without a model")) };
        let tier = self.shared.fusion_tier(Some(&model)).await?;
        let mut options = SetModelOptions { reasoning_effort: effort.clone(), ..Default::default() };
        if let Some(tier) = tier {
            options = options.with_fusion_tier(tier);
        }
        if let Err(e) = self.session.set_model(&model, Some(options)).await {
            return Err(self.shared.error(&e).await);
        }
        *self.model.locked() = Some(model);
        *self.effort.locked() = effort;
        Ok(())
    }
}

impl CopilotSession {
    /// Wait for the send RPC while retaining events that arrived before its answer.
    async fn send_prompt(
        &self,
        prompt: Vec<ContentBlock>,
        events: &mut mpsc::UnboundedReceiver<SessionEvent>,
        queued: &mut VecDeque<SessionEvent>,
        deadline: tokio::time::Instant,
    ) -> Result<(), Error> {
        let sending = self.session.send(message(prompt));
        tokio::pin!(sending);
        loop {
            tokio::select! {
                biased;
                Some(event) = events.recv() => {
                    if let Some(error) = persistence(&event) {
                        self.steers.state.locked().open = false;
                        return Err(failed(error));
                    }
                    queued.push_back(event);
                }
                sent = &mut sending => {
                    if let Err(e) = sent {
                        self.steers.state.locked().open = false;
                        return Err(self.shared.error(&e).await);
                    }
                    return Ok(());
                }
                () = tokio::time::sleep_until(deadline) => {
                    self.steers.state.locked().open = false;
                    return Err(self.unstarted(false));
                }
            }
        }
    }

    /// Send `prompt`, or take the events of `own`, if the session knows that turn the CLI ran itself.
    async fn run(
        &self,
        own: Option<&str>,
        mut prompt: Vec<ContentBlock>,
        updates: Updates,
    ) -> Result<PromptResponse, Error> {
        let (sender, mut events) = mpsc::unbounded_channel();
        let mut taken = self.routing.attach(sender, own).await;
        let _running = own::Attached(&self.routing);
        if let Some(error) = self.persistence.locked().clone() {
            return Err(failed(error));
        }
        *self.asking.updates.locked() = Some(updates.clone());
        let _asking = Running(&self.asking.updates);
        let (undelivered, mut refused) = mpsc::unbounded_channel();
        *self.asking.undelivered.locked() = Some(undelivered);
        let _undelivered = Running(&self.asking.undelivered);
        let notice = {
            let mut startup = self.mcp_startup.locked();
            startup.check_required()?;
            startup.notice()
        };
        if let Some(notice) = notice {
            prompt.insert(0, ContentBlock::Text(TextContent::new(notice)));
        }
        self.steers.open();
        let start_deadline = tokio::time::Instant::now() + PROMPT_START;
        let mut queued = VecDeque::new();
        let mut started = taken.is_some();
        if !started {
            self.send_prompt(prompt, &mut events, &mut queued, start_deadline).await?;
        }
        let mut turn = Turn::default();
        let (mut refusal, mut deadline): (Option<Error>, Option<tokio::time::Instant>) = (None, None);
        let mut idle_deadline = None;
        loop {
            let event = tokio::select! {
                biased;
                Some(event) = async { queued.pop_front() }, if !queued.is_empty() => Some(event),
                Some(event) = async { taken.as_mut()?.pop_front() }, if taken.as_ref().is_some_and(|taken| !taken.is_empty()) => Some(event),
                event = events.recv() => event,
                () = self.steers.settled.notified() => {
                    if turn.idle.is_some() && self.steers.close() {
                        idle_deadline.get_or_insert_with(|| tokio::time::Instant::now() + PERSISTENCE_GRACE);
                    }
                    continue;
                }
                Some(error) = refused.recv(), if refusal.is_none() => {
                    // Its tool call waits for a decision it will never get: cancel the turn, which ends with an
                    // idle, and tell the thread why. Without one soon, the prompt fails with the error.
                    updates.message(format!(
                        "\n\n[ants] {error}, so its tool call would wait for it forever; the prompt was cancelled."
                    ));
                    let error = failed(error);
                    if self.session.abort().await.is_err() {
                        return Err(error);
                    }
                    refusal = Some(error);
                    deadline = Some(tokio::time::Instant::now() + REFUSAL_GRACE);
                    continue;
                }
                () = tokio::time::sleep_until(deadline.unwrap_or_else(tokio::time::Instant::now)), if deadline.is_some() => {
                    return Err(refusal.take().unwrap_or_else(|| failed("a permission decision was refused")));
                }
                () = tokio::time::sleep_until(start_deadline), if !started => {
                    self.steers.state.locked().open = false;
                    return Err(self.unstarted(true));
                }
                () = tokio::time::sleep_until(idle_deadline.unwrap_or_else(tokio::time::Instant::now)), if idle_deadline.is_some() => {
                    return turn.end();
                }
                () = self.shared.ended() => None,
            };
            let Some(event) = event else { return Err(self.shared.exited().await) };
            if let Some(error) = persistence(&event) {
                self.steers.state.locked().open = false;
                return Err(failed(error));
            }
            started |= self::started(&event);
            if event.event_type == "user.message" && event.agent_id.is_none() {
                idle_deadline = None;
            }
            let required = self.mcp_startup.locked().check_required();
            if let Err(error) = required {
                self.steers.state.locked().open = false;
                let _ = self.session.abort().await;
                return Err(error);
            }
            if self.translate(&mut turn, &event, &updates).is_some() {
                idle_deadline.get_or_insert_with(|| tokio::time::Instant::now() + PERSISTENCE_GRACE);
            }
        }
    }
}

#[cfg(all(test, unix))]
pub(crate) use tests::{ParkedCopilot, StallCopilot};

#[cfg(all(test, unix))]
mod tests;
