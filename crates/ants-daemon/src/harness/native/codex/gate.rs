//! A private loopback endpoint per gated app server. The process and its threads share the attempt fence.
//! Only the fixed command is trusted, never a hash supplied by the workspace.

use std::sync::Arc;

use http_body_util::{BodyExt as _, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::{Cli, Error, failed};
use crate::tasks::gate::AttemptGate;

const COMMAND: &str = include_str!("gate.sh");
const KEY: &str = "/<session-flags>/config.toml:pre_tool_use:0:0";
// currentHash from hooks/list on 0.177.4, including timeout, async and onFailure.
const HASH: &str = "sha256:9c013818ab2e553eac477ca146e2405ec20b29378abe375a974e181390088a17";

pub(super) struct Listener(tokio::task::JoinHandle<()>);

impl Drop for Listener {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(super) async fn install(cli: &mut Cli) -> Result<Option<Listener>, Error> {
    let Some(attempt) = cli.trail_gate().cloned() else { return Ok(None) };
    if !cfg!(unix) {
        return Err(failed("the Codex trail gate requires Unix".to_owned()));
    }
    let socket =
        TcpListener::bind("127.0.0.1:0").await.map_err(|e| failed(format!("binding Codex trail gate: {e}")))?;
    let addr = socket.local_addr().map_err(|e| failed(format!("locating Codex trail gate: {e}")))?;
    let path = format!("/{}", uuid::Uuid::new_v4());
    cli.set_gate_url(format!("http://{addr}{path}"));
    add_settings(&mut cli.args);
    Ok(Some(Listener(tokio::spawn(serve(socket, path, attempt)))))
}

const DISABLED: &[&str] =
    &["unified_exec", "multi_agent", "multi_agent_v2", "code_mode", "code_mode_only", "non_prefixed_mcp_tool_names"];

pub(super) fn restricted(config: &Value) -> bool {
    DISABLED.iter().all(|&feature| config["config"]["features"][feature] == false)
}

fn add_settings(args: &mut Vec<String>) {
    // --enable overrides -c. Keep write_stdin and delegation unavailable and preserve MCP names.
    for &feature in DISABLED {
        args.extend(["--disable".into(), feature.into()]);
    }
    for setting in [
        "features.hooks=true".to_owned(),
        format!(
            r#"hooks.PreToolUse=[{{hooks=[{{type="command",timeout=20,command={},onFailure="block",async=false}}]}}]"#,
            json!(COMMAND)
        ),
        format!(r#"hooks.state={{"{KEY}"={{enabled=true,trusted_hash="{HASH}"}}}}"#),
    ] {
        args.extend(["-c".into(), setting]);
    }
}

async fn serve(socket: TcpListener, path: String, attempt: Arc<AttemptGate>) {
    loop {
        let stream = match socket.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                tracing::warn!(%error, "accepting a Codex trail gate connection");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        let attempt = attempt.clone();
        let path = path.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                let valid = req.method() == hyper::Method::POST && req.uri().path() == path;
                let attempt = attempt.clone();
                async move {
                    let mut result = "deny:Cannot check the task trail gate.".to_owned();
                    if valid && let Ok(body) = Limited::new(req.into_body(), 8 * 1024 * 1024).collect().await {
                        result = answer(&body.to_bytes(), async || attempt.refusal(true).await).await;
                    }
                    Ok::<_, std::convert::Infallible>(Response::new(Full::new(Bytes::from(result))))
                }
            });
            let connection = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), service);
            let _ = tokio::time::timeout(std::time::Duration::from_secs(20), connection).await;
        });
    }
}

async fn answer(payload: &[u8], refusal: impl AsyncFnOnce() -> Option<String>) -> String {
    let input = serde_json::from_slice::<Value>(payload).unwrap_or_default();
    let Some(name) = input["tool_name"].as_str().filter(|n| !n.is_empty()) else {
        return "deny:Invalid Codex tool call.".into();
    };
    // The ants server checks the actual arguments, including task actions and attachment writes.
    let inspection = matches!(
        name,
        "view_image"
            | "read_file"
            | "list_dir"
            | "grep_files"
            | "tool_search"
            | "list_mcp_resources"
            | "list_mcp_resource_templates"
            | "read_mcp_resource"
    ) || name
        .strip_prefix("mcp__")
        .and_then(|s| s.split_once("__"))
        .is_some_and(|(server, tool)| server == crate::mcp::SERVER_NAME && crate::mcp::own_names().contains(tool));
    if !inspection && let Some(reason) = refusal().await {
        tracing::info!(tool = name, "tool refused by the trail gate");
        return format!("deny:{reason}");
    }
    "allow".into()
}

pub(super) fn registered(list: &Value) -> bool {
    list["data"].as_array().is_some_and(|groups| {
        !groups.is_empty()
            && groups.iter().all(|group| {
                group["errors"] == json!([])
                    && group["hooks"].as_array().is_some_and(|hooks| {
                        hooks.iter().any(|hook| {
                            hook["key"] == KEY
                                && hook["source"] == "sessionFlags"
                                && hook["eventName"] == "preToolUse"
                                && hook["handlerType"] == "command"
                                && hook["command"] == COMMAND
                                && hook["async"] == false
                                && hook["enabled"] == true
                                && hook["matcher"].is_null()
                                && hook["currentHash"] == HASH
                                && hook["trustStatus"] == "trusted"
                        })
                    })
            })
    })
}

#[cfg(test)]
mod tests;
