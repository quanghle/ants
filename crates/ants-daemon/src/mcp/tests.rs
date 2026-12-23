//! Tests of the MCP tools of harness sessions: the fixtures serving them to a fake session over HTTP, and the tools,
//! one submodule each.

use std::path::PathBuf;
use std::sync::Mutex as StdMutex;
use std::time::Duration;

use agent_client_protocol::v1::schema::{
    AgentCapabilities, ContentBlock as AcpContent, ContentChunk, InitializeRequest, InitializeResponse,
    LoadSessionRequest, LoadSessionResponse, McpCapabilities, NewSessionRequest, NewSessionResponse, PromptRequest,
    PromptResponse, SessionNotification, SessionUpdate, StopReason, TextContent,
};
use agent_client_protocol::{Agent, DynConnectTo};
use rmcp::RoleClient;
use rmcp::model::{CallToolRequestParams, ClientConfig};
use rmcp::service::RunningService;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use tokio::io::AsyncWriteExt as _;
use tokio::sync::mpsc;

use ants_proto::{
    Attachment, ChannelAdminOutcome, ChannelAdminReply, ChannelAdminRequest, ChannelEntry, ChannelPost, ColonyEntry,
    EscalationReason, MAX_TITLE, NotesPost, Question, Reaction, Role, ThreadTitle, Verdict,
};

use super::managers::DEFAULT_REQUEST_WAIT;
use super::messages::shown;
use super::routing::{describe, why_unserved};
use super::*;
use crate::harness::Launch;
use crate::pool::{Pool, SessionStore};
use ants_test_support::user;

mod assistant;
mod attachments;
mod channels;
mod escalation;
mod messages;
mod provider;
mod replies;
mod routing;
mod saving;
mod serving;
mod tasks;
mod teams;

type Client = RunningService<RoleClient, ClientConfig>;

/// A temporary daemon home, removed on drop. Unique to this process and call, so concurrent test processes keep
/// apart, and short enough for a socket path.
struct Home(PathBuf);

impl std::ops::Deref for Home {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn home(name: &str) -> Home {
    static HOMES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = HOMES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    // The checkout and TMPDIR can be too long for a Unix socket. Windows uses a named pipe instead.
    let temp = if cfg!(unix) { PathBuf::from("/tmp") } else { std::env::temp_dir() };
    let dir = temp.join(format!("mcp-t-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    Home(dir)
}

/// An MCP server for `dev-a` whose sent envelopes come out of the receiver.
async fn start(home: &Path) -> (Mcp, mpsc::UnboundedReceiver<Envelope>) {
    start_with_colony(home, Vec::new()).await
}

/// Like [`start`], with `colony` as the colony.
async fn start_with_colony(home: &Path, colony: Vec<ColonyEntry>) -> (Mcp, mpsc::UnboundedReceiver<Envelope>) {
    start_with(home, colony, Arc::default(), Registry::new(ants_test_support::human())).await
}

/// Thread notes in memory; a post's sequence is its place in the notes of its thread.
#[derive(Default)]
struct MemoryNotes(StdMutex<HashMap<ThreadId, Vec<NotesPost>>>);

impl NotesStore for MemoryNotes {
    fn read<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, Result<crate::stream::notes::Notes>> {
        let posts = self.0.locked().get(thread).cloned().unwrap_or_default();
        Box::pin(async move { Ok(crate::stream::notes::Notes { last_seq: posts.len() as u64, posts }) })
    }

    fn post<'a>(&'a self, post: &'a NotesPost, last_seq: u64) -> BoxFuture<'a, Result<bool>> {
        let mut all = self.0.locked();
        let notes = all.entry(post.thread_id.clone()).or_default();
        let stored = notes.len() as u64 == last_seq;
        if stored {
            notes.push(post.clone());
        }
        Box::pin(async move { Ok(stored) })
    }
}

/// Like [`start_with_colony`], with `notes` as the thread notes and `humans` as the humans.
async fn start_with(
    home: &Path,
    colony: Vec<ColonyEntry>,
    notes: Arc<MemoryNotes>,
    humans: Registry,
) -> (Mcp, mpsc::UnboundedReceiver<Envelope>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let outbox: Outbox = Arc::new(move |envelope| {
        let _ = tx.send(envelope);
        Box::pin(async { Ok(()) })
    });
    let colony: Colony = Arc::new(move || {
        let colony = colony.clone();
        Box::pin(async move { Ok(colony) })
    });
    (Mcp::start(user("dev-a"), home, outbox, colony, notes, humans, None).await.unwrap(), rx)
}

fn listed(name: &str, capabilities: &[&str]) -> ColonyEntry {
    ColonyEntry {
        capabilities: capabilities.iter().map(|c| (*c).to_owned()).collect(),
        ..ants_test_support::colony_entry(name, "m1")
    }
}

/// The human's message `dev-a` is handling on a fresh thread.
fn from_human() -> Envelope {
    Envelope::new(ants_test_support::human(), user("dev-a"), "go")
}

async fn http_client(url: &str, token: &str) -> Client {
    let config = StreamableHttpClientTransportConfig::with_uri(url).auth_header(token);
    crate::test_support::mcp_client(StreamableHttpClientTransport::from_config(config)).await.unwrap()
}

/// The URL and token the sessions of `thread` get over HTTP.
fn http_server(mcp: &Mcp, thread: &ThreadId) -> (String, String) {
    let [McpServer::Http(server)] = &mcp.servers()(&crate::harness::McpSession::test(thread, Path::new("/"), true))[..]
    else {
        panic!("one HTTP server")
    };
    let token = server.headers[0].value.strip_prefix("Bearer ").unwrap().to_owned();
    (server.url.clone(), token)
}

async fn call(client: &Client, tool: &'static str, args: serde_json::Value) -> (bool, String) {
    let serde_json::Value::Object(args) = args else { panic!("arguments are an object") };
    let result = client.call_tool(CallToolRequestParams::new(tool).with_arguments(args)).await.unwrap();
    let text = result.content.iter().filter_map(|c| c.as_text()).map(|t| t.text.as_str()).collect();
    (result.is_error != Some(true), text)
}

/// Declare a wait through the same thread-scoped tool endpoint used by a harness.
#[cfg(unix)]
pub(crate) async fn wait_on_command(mcp: &Mcp, thread: &ThreadId, command: &str) {
    let (url, token) = http_server(mcp, thread);
    let client = http_client(&url, &token).await;
    let (ok, text) = call(&client, "task_wait", serde_json::json!({"kind": "command", "on": command})).await;
    assert!(ok, "{text}");
}

/// The refusal of a named command through the harness's thread-scoped tool endpoint.
#[cfg(unix)]
pub(crate) async fn refused_command_wait(mcp: &Mcp, thread: &ThreadId, command: &str) -> String {
    let (url, token) = http_server(mcp, thread);
    let client = http_client(&url, &token).await;
    let (ok, text) = call(&client, "task_wait", serde_json::json!({"kind": "command", "on": command})).await;
    assert!(!ok, "{text}");
    text
}

fn channels(entries: Vec<ChannelEntry>, posted: Arc<StdMutex<Vec<ChannelPost>>>) -> ChannelAccess {
    ChannelAccess {
        entry: Arc::new(move |channel| {
            let entry = entries.iter().find(|e| e.channel == channel).cloned();
            Box::pin(async move { Ok(entry) })
        }),
        post: Arc::new(move |post, _| {
            posted.locked().push(post);
            Box::pin(async { Ok(()) })
        }),
    }
}
