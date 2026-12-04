//! Shared test helpers for git repositories, MCP clients and the JetStream API requests of a piece of work.

use std::path::{Path, PathBuf};
use std::process::Command;

use async_nats::jetstream;
use futures::StreamExt as _;
use rmcp::RoleClient;
use rmcp::model::ClientConfig;
use rmcp::service::{ClientLifecycleMode, RunningService, serve_client_with_lifecycle};
use rmcp::transport::IntoTransport;

pub(crate) async fn mcp_client<T, E, A>(transport: T) -> anyhow::Result<RunningService<RoleClient, ClientConfig>>
where
    T: IntoTransport<RoleClient, E, A>,
    E: std::error::Error + Send + Sync + 'static,
{
    let lifecycle = ClientLifecycleMode::Discover { preferred_versions: vec![crate::mcp::MCP_VERSION] };
    Ok(serve_client_with_lifecycle(ClientConfig::default(), transport, lifecycle).await?)
}

/// What `work` returns, and the JetStream API requests answered with an error meanwhile, each its subject: what a server
/// counts as API errors, told by its advisories. `js` must be of a server without accounts, which tells anyone.
pub(crate) async fn failing_requests<T>(js: &jetstream::Context, work: impl Future<Output = T>) -> (T, Vec<String>) {
    const LAST: &str = "LAST_REQUEST";
    let client = js.client();
    let mut advisories = client.subscribe("$JS.EVENT.ADVISORY.API").await.unwrap();
    client.flush().await.unwrap();
    let out = work.await;
    assert!(js.get_stream(LAST).await.is_err(), "a request whose advisory follows those of `work`");
    let mut failing = Vec::new();
    loop {
        let advisory = tokio::time::timeout(std::time::Duration::from_secs(20), advisories.next()).await;
        let advisory: serde_json::Value = serde_json::from_slice(&advisory.unwrap().unwrap().payload).unwrap();
        let subject = advisory["subject"].as_str().unwrap();
        if subject.ends_with(LAST) {
            return (out, failing);
        }
        let response: serde_json::Value = serde_json::from_str(advisory["response"].as_str().unwrap()).unwrap();
        if response.get("error").is_some() {
            failing.push(subject.to_owned());
        }
    }
}

/// A repository with one commit and a `sub` directory, or None when git is missing.
pub(crate) fn repo(name: &str) -> Option<PathBuf> {
    if !ants_test_support::have("git") {
        return None;
    }
    let dir = ants_test_support::scratch_dir(name).canonicalize().unwrap();
    let repo = dir.join("repo");
    std::fs::create_dir_all(repo.join("sub")).unwrap();
    std::fs::write(repo.join("sub/file"), "one").unwrap();
    run(&repo, &["init", "--quiet", "--initial-branch=main"]);
    run(&repo, &["add", "."]);
    commit(&repo, "first");
    Some(repo)
}

pub(crate) fn run(dir: &Path, args: &[&str]) -> String {
    let output = Command::new("git").args(args).current_dir(dir).output().unwrap();
    assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap()
}

pub(crate) fn commit(dir: &Path, message: &str) {
    run(dir, &["-c", "user.name=t", "-c", "user.email=t@t", "commit", "--quiet", "--allow-empty", "-am", message]);
}
