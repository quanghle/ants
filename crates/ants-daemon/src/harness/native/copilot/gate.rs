//! The SDK's pre-tool hook, independent of whether the CLI would ask permission.

use std::sync::Arc;

use copilot_sdk::hooks::{HookContext, PreToolUseInput, PreToolUseOutput, SessionHooks};
use futures::future::BoxFuture;

use crate::tasks::gate::AttemptGate;

/// Copilot's native tools that may run before a task attempt's trail: they read, search files or find deferred tools,
/// such as the ants MCP server's, which an ant needs to reach its trail at all.
pub(super) const BEFORE_TRAIL: &[&str] = &["view", "glob", "grep", "tool_search_tool"];

pub(super) struct Gate {
    attempt: Arc<AttemptGate>,
    ants: Vec<String>,
}

impl Gate {
    pub(super) fn new(attempt: Arc<AttemptGate>, ants: Vec<String>) -> Self {
        Self { attempt, ants }
    }

    fn inspect(&self, name: &str) -> bool {
        BEFORE_TRAIL.contains(&name)
            || self.ants.iter().any(|server| {
                // Copilot qualifies MCP tools as SERVER-TOOL. The ants server checks the action and its arguments.
                name.strip_prefix(server)
                    .and_then(|tool| tool.strip_prefix('-'))
                    .is_some_and(|tool| crate::mcp::own_names().contains(tool))
            })
    }
}

impl SessionHooks for Gate {
    fn on_pre_tool_use<'a, 'b>(
        &'a self,
        input: PreToolUseInput,
        _ctx: HookContext,
    ) -> BoxFuture<'b, Option<PreToolUseOutput>>
    where
        'a: 'b,
        Self: 'b,
    {
        Box::pin(async move {
            if self.inspect(&input.tool_name) {
                return None;
            }
            let why = self.attempt.refusal(true).await?;
            Some(PreToolUseOutput {
                permission_decision: Some("deny".to_owned()),
                permission_decision_reason: Some(why),
                ..Default::default()
            })
        })
    }
}
