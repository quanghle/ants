//! The trail gate of an agy session serving a task attempt that needs a trail before development. agy runs a
//! `PreToolUse` command hook before each tool call, its JSON on stdin, and takes `{"decision": "allow" | "deny",
//! "reason": …}` from stdout; a deny goes back to the model as the tool's error, the turn going on. The hook posts the
//! call to the daemon's MCP server ([`PATH`]), which answers it ([`answer`]); it denies whenever it gets no answer, as
//! agy lets a call through when a hook fails, times out or prints what it cannot read. The token the hook sends names the
//! session's thread, so a subagent's calls, which agy sends through the same hook with their own `conversationId` and the
//! parent's `rootConversationId`, are held by the attempt of the thread that started them.

use serde_json::{Value, json};

/// The path, under the MCP server's, that answers agy's hook.
pub(crate) const PATH: &str = "gate";

/// agy's tools that may run before a task attempt's trail: those reading or searching files, listing and reading MCP
/// resources, and leaving plan mode. Any other tool, by this or another name, is held: tool names differ by model.
const BEFORE_TRAIL: &[&str] = &[
    "read_file",
    "view_file",
    "list_dir",
    "find_by_name",
    "grep_search",
    "list_resources",
    "read_resource",
    "exit_plan_mode",
];

/// Whether `call`, the `toolCall` of agy's hook input, may run before a task attempt's trail: a tool of
/// [`BEFORE_TRAIL`], or a tool of ants' own MCP server, which agy loads and calls through `call_mcp_tool` and which
/// checks its calls itself.
fn before_trail(call: &Value) -> bool {
    let name = call["name"].as_str().unwrap_or_default();
    let args = &call["args"];
    BEFORE_TRAIL.contains(&name)
        || (name == "call_mcp_tool"
            && args["ServerName"].as_str() == Some(crate::mcp::SERVER_NAME)
            && args["ToolName"].as_str().is_some_and(|tool| crate::mcp::own_names().contains(tool)))
}

fn deny(reason: &str) -> Value {
    json!({ "decision": "deny", "reason": reason })
}

/// The answer to the hook input `payload`: a denial with the gate's reason while `refusal` has one, unless the call may
/// run before the attempt's trail ([`before_trail`]); else an allowance, which leaves agy's own permissions to decide
/// as they would without the hook.
pub(crate) async fn answer(payload: &[u8], refusal: impl AsyncFnOnce() -> Option<String>) -> Value {
    let Ok(input) = serde_json::from_slice::<Value>(payload) else {
        return deny("the trail gate could not read the tool call");
    };
    let call = &input["toolCall"];
    if !call.is_object() {
        return deny("the trail gate could not read the tool call");
    }
    if before_trail(call) {
        return json!({ "decision": "allow" });
    }
    match refusal().await {
        Some(why) => {
            let server = crate::mcp::SERVER_NAME;
            tracing::info!(tool = call["name"].as_str(), "tool refused by the trail gate");
            // agy loads the tools of an MCP server on demand and calls them through `call_mcp_tool`.
            deny(&format!(
                "{why} Here those are the tools find_trails, run_trail and task of the MCP server {server}, called \
                 through call_mcp_tool; reading and searching files stay open."
            ))
        }
        None => json!({ "decision": "allow" }),
    }
}
