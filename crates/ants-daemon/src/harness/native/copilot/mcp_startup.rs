//! Session-local MCP failures, from Copilot's setup RPC and its per-server events.

use std::collections::{BTreeMap, HashSet, btree_map::Entry};

use agent_client_protocol::{Error, ErrorCode};
use copilot_sdk::SessionEvent;
use serde_json::Value;

use crate::harness::native::failed;

/// Retry only a CLI setup rejection that points to MCP. The SDK has no typed per-server setup error.
pub(super) fn rejected(error: &copilot_sdk::Error) -> bool {
    error
        .rpc_code()
        .is_some_and(|code| [ErrorCode::INVALID_PARAMS, ErrorCode::INTERNAL_ERROR].map(i32::from).contains(&code))
        && error.message().is_some_and(|message| message.to_ascii_lowercase().contains("mcp"))
}

pub(super) struct Failures {
    required: HashSet<String>,
    required_failed: bool,
    /// Whether each failed optional server was mentioned in a prompt.
    optional: BTreeMap<String, bool>,
}

impl Failures {
    pub(super) fn new(required: HashSet<String>) -> Self {
        Self { required, required_failed: false, optional: BTreeMap::new() }
    }

    pub(super) fn failed(&mut self, harness: &str, server: &str) {
        if self.required.contains(server) {
            self.required_failed = true;
        } else if let Entry::Vacant(entry) = self.optional.entry(server.to_owned()) {
            tracing::warn!(harness, server, "Copilot optional MCP server unavailable for this session");
            entry.insert(false);
        }
    }

    pub(super) fn observe(&mut self, harness: &str, event: &SessionEvent, prompting: bool) {
        let data = &event.data;
        let mut observe = |server: &Value, key: &str| {
            if server["status"] == "failed"
                && let Some(name) = server[key].as_str().filter(|name| !name.is_empty())
                // Before a prompt, reach_ants checks and can restart required servers itself.
                && (prompting || !self.required.contains(name))
            {
                self.failed(harness, name);
            }
        };
        match event.event_type.as_str() {
            "session.mcp_servers_loaded" => {
                for server in data["servers"].as_array().into_iter().flatten() {
                    observe(server, "name");
                }
            }
            "session.mcp_server_status_changed" => observe(data, "serverName"),
            _ => {}
        }
    }

    pub(super) fn check_required(&self) -> Result<(), Error> {
        if self.required_failed { Err(failed("Copilot's required ants MCP server failed")) } else { Ok(()) }
    }

    pub(super) fn reset_required(&mut self) {
        self.required_failed = false;
    }

    pub(super) fn notice(&mut self) -> Option<String> {
        let names = self
            .optional
            .iter_mut()
            .filter(|(_, told)| !**told)
            .map(|(name, told)| {
                *told = true;
                format!("{name:?}")
            })
            .collect::<Vec<_>>();
        (!names.is_empty())
            .then(|| format!("[ants] Optional MCP servers unavailable for this session: {}.", names.join(", ")))
    }
}

#[cfg(test)]
mod tests {
    //! A session warns once per failed optional server and reports it to the ant once.

    use std::sync::Arc;

    use super::*;

    #[test]
    fn an_optional_failure_warns_and_is_reported_once() {
        let dir = ants_test_support::scratch_dir("copilot-mcp-warning");
        let log = dir.join("warnings.log");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(Arc::new(std::fs::File::create(&log).unwrap()))
            .with_ansi(false)
            .without_time()
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let mut failures = Failures::new(HashSet::from(["ants".to_owned()]));
            failures.failed("copilot", "optional");
            failures.failed("copilot", "optional");
            assert!(failures.check_required().is_ok());
            assert_eq!(
                failures.notice().as_deref(),
                Some("[ants] Optional MCP servers unavailable for this session: \"optional\".")
            );
            assert_eq!(failures.notice(), None);
        });
        let log = std::fs::read_to_string(log).unwrap();
        ants_test_support::remove_scratch(&dir);
        let warnings = log.lines().collect::<Vec<_>>();
        assert_eq!(warnings.len(), 1, "{log}");
        assert!(warnings[0].contains("WARN") && warnings[0].contains(" server=\"optional\""), "{log}");
    }

    #[test]
    fn required_event_failures_before_a_prompt_leave_recovery_to_the_ants_check() {
        let mut failures = Failures::new(HashSet::from(["ants".to_owned()]));
        let event = |server: &str| {
            serde_json::from_value(serde_json::json!({
                "type": "session.mcp_server_status_changed",
                "id": "e1",
                "timestamp": "2026-11-16T07:00:00Z",
                "data": { "serverName": server, "status": "failed" }
            }))
            .unwrap()
        };
        failures.observe("copilot", &event("ants"), false);
        assert!(failures.check_required().is_ok());
        failures.observe("copilot", &event("optional"), false);
        assert!(failures.notice().unwrap().contains("optional"));
        failures.observe("copilot", &event("ants"), true);
        assert!(failures.check_required().is_err());
        failures.reset_required();
        assert!(failures.check_required().is_ok());
    }
}
