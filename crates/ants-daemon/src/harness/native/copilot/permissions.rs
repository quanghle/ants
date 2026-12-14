//! The handler answering the permission requests of a Copilot CLI session.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use agent_client_protocol::v1::schema::{ToolCallLocation, ToolCallUpdate, ToolCallUpdateFields, ToolKind};
use copilot_sdk as sdk;
use sdk::handler::PermissionResult;
use sdk::rpc::PermissionDecisionRequest;
use sdk::types::{PermissionRequestKind, RequestId};
use sdk::{PermissionRequestData, SessionId};
use serde_json::json;
use tokio::sync::{mpsc, watch};

use crate::harness::native::{Cli, Updates, approve, deny_approval};
use crate::sync::MutexExt as _;

/// Where the permission requests of a session go, and where a decision the CLI refused is reported: the prompt
/// running, if any.
pub(super) type Asking = Arc<Prompting>;

#[derive(Default)]
pub(super) struct Prompting {
    pub(super) closing: watch::Sender<bool>,
    pub(super) updates: Mutex<Option<Updates>>,
    /// The refusals of the prompt running, which cancel it.
    pub(super) undelivered: Mutex<Option<mpsc::UnboundedSender<String>>>,
}

impl Prompting {
    async fn while_open<T>(&self, delivery: impl Future<Output = T>) -> Option<T> {
        let mut closing = self.closing.subscribe();
        tokio::select! {
            biased;
            _ = closing.wait_for(|closing| *closing) => None,
            result = delivery => Some(result),
        }
    }
}

/// The CLI's method taking the decision on a permission request.
const PENDING_PERMISSION: &str = "session.permissions.handlePendingPermissionRequest";

/// The handler answering a session's permission requests: one that managed policy says a human must decide is
/// denied; else every one is approved, as the tools left to the model are the ones the definition enables, unless the
/// ant asks ants about its tools, when ants decide ([`approve`]) all but those of the ants MCP servers, which run
/// unasked as on the other native protocols.
///
/// It sends the decision itself rather than leaving it to the SDK, which only logs a CLI refusing it: the tool call
/// would wait for it forever, so the prompt running is cancelled instead.
pub(super) struct Permissions {
    pub(super) cli: Cli,
    pub(super) client: sdk::Client,
    pub(super) asking: Asking,
    /// The names of the session's ants MCP servers.
    pub(super) ants: Vec<String>,
}

impl sdk::handler::PermissionHandler for Permissions {
    fn handle<'a, 'b>(
        &'a self,
        session: SessionId,
        request: RequestId,
        data: PermissionRequestData,
    ) -> Pin<Box<dyn Future<Output = PermissionResult> + Send + 'b>>
    where
        'a: 'b,
        Self: 'b,
    {
        Box::pin(async move {
            // A late refusal belongs only to this prompt. Once it ends, the warning is enough.
            let prompt = self.asking.undelivered.locked().clone();
            let result = self.decide(&data).await;
            self.deliver(&session, &request, result, prompt).await;
            PermissionResult::NoResult
        })
    }
}

impl Permissions {
    /// What to answer a permission request.
    async fn decide(&self, data: &PermissionRequestData) -> PermissionResult {
        let described = data.extra.get("permissionRequest").unwrap_or(&data.extra).to_string();
        if data.managed_approval_required == Some(true) {
            deny_approval(&self.cli, &described);
            return PermissionResult::reject(None);
        }
        let ants_tool = self.ants_tool(data);
        if !ants_tool
            && data.kind != Some(PermissionRequestKind::Read)
            && let Some(gate) = self.cli.trail_gate()
            && let Some(why) = gate.refusal(true).await
        {
            return PermissionResult::reject(Some(why));
        }
        if !self.cli.asks() || ants_tool {
            tracing::debug!(harness = self.cli.name(), request = described, "approved a tool request of the harness");
            return PermissionResult::approve_once();
        }
        let updates = self.asking.updates.locked().clone();
        if approve(&self.cli, updates, asked_call(data), &described).await {
            PermissionResult::approve_once()
        } else {
            PermissionResult::reject(Some("The ant's tool permissions did not allow it.".to_owned()))
        }
    }

    /// Send `result`, the decision on request `request` of `session`, to the CLI; a refusal cancels the prompt running.
    async fn deliver(
        &self,
        session: &SessionId,
        request: &RequestId,
        result: PermissionResult,
        prompt: Option<mpsc::UnboundedSender<String>>,
    ) {
        let PermissionResult::Decision { decision, context } = result else { return };
        let decision =
            PermissionDecisionRequest { decision_context: context, request_id: request.clone(), result: decision };
        let sent = match serde_json::to_value(decision) {
            Ok(mut params) => {
                params["sessionId"] = json!(session);
                let call = self.client.call(PENDING_PERMISSION, Some(params));
                let Some(reply) = self.asking.while_open(call).await else { return };
                reply.map(drop)
            }
            Err(e) => Err(sdk::Error::from(e)),
        };
        let Err(e) = sent else { return };
        tracing::warn!(harness = self.cli.name(), %session, %request, error = %e, "delivering a permission decision");
        if let Some(prompt) = prompt {
            let _ = prompt.send(format!("{} refused a permission decision: {e}", self.cli.name()));
        }
    }

    /// Whether `data` asks to run a tool of one of the session's ants MCP servers.
    fn ants_tool(&self, data: &PermissionRequestData) -> bool {
        let request = data.extra.get("permissionRequest").unwrap_or(&data.extra);
        data.kind == Some(PermissionRequestKind::Mcp)
            && request["serverName"].as_str().is_some_and(|server| self.ants.iter().any(|ants| ants == server))
    }
}

/// The tool call a permission request of the CLI asks to run, by the id of the one it reported.
fn asked_call(data: &PermissionRequestData) -> ToolCallUpdate {
    let request = data.extra.get("permissionRequest").unwrap_or(&data.extra);
    let text = |key: &str| request[key].as_str().unwrap_or_default().to_owned();
    let (kind, title, path) = match data.kind {
        Some(PermissionRequestKind::Shell) => (ToolKind::Execute, text("fullCommandText"), None),
        Some(PermissionRequestKind::Write) => {
            (ToolKind::Edit, format!("Write {}", text("fileName")), Some(text("fileName")))
        }
        Some(PermissionRequestKind::Read) => (ToolKind::Read, format!("Read {}", text("path")), Some(text("path"))),
        Some(PermissionRequestKind::Url) => (ToolKind::Fetch, format!("Fetch {}", text("url")), None),
        Some(PermissionRequestKind::Mcp) => {
            (ToolKind::Other, format!("{}/{}", text("serverName"), text("toolName")), None)
        }
        _ => (ToolKind::Other, text("intention"), None),
    };
    let id = data.tool_call_id.clone().or_else(|| request["toolCallId"].as_str().map(str::to_owned));
    let fields = ToolCallUpdateFields::new()
        .kind(kind)
        .title(title)
        .raw_input(request.clone())
        .locations(path.filter(|path| !path.is_empty()).map(|path| vec![ToolCallLocation::new(path)]));
    ToolCallUpdate::new(id.unwrap_or_else(|| "permission".to_owned()), fields)
}

#[cfg(test)]
mod tests {
    //! Session shutdown cuts short pending and late permission deliveries.
    use super::*;

    #[tokio::test]
    async fn shutdown_stops_permission_delivery() {
        let asking = Prompting::default();
        let delivery = asking.while_open(std::future::pending::<()>());
        tokio::pin!(delivery);
        tokio::select! {
            biased;
            _ = &mut delivery => panic!("delivery ended before shutdown"),
            _ = std::future::ready(()) => {}
        }
        asking.closing.send_replace(true);
        assert_eq!(tokio::time::timeout(std::time::Duration::from_secs(1), delivery).await.unwrap(), None);
        assert_eq!(asking.while_open(std::future::ready(())).await, None);
    }
}
