//! What a harness left running in the background as its turn ended, such as a long check or a watcher Claude Code
//! runs as a background command: ants' `ants/background` key of a prompt response's `_meta`, listing those processes,
//! which a native protocol's translator sets ([`super::native`]), as does the transport of an ACP harness, and the
//! pool keeps the harness for while one of them runs (`crate::pool`), reading them again before one stops ([`Work`]).

use std::sync::{Arc, Mutex};

use agent_client_protocol::v1::schema::PromptResponse;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::native::Runs;
use crate::sync::MutexExt as _;

/// The key of a prompt response's `_meta` listing the processes the turn left running in the background.
const META_KEY: &str = "ants/background";

/// A process a harness's turn left running in the background.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Background {
    pub pid: i32,
    /// When it started, in the platform's unit: with the pid, which process it is.
    pub start: u64,
    /// Its command line, shortened.
    pub command: String,
    /// Parent and process group in the snapshot that reported this Unix process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) lineage: Option<(i32, i32)>,
}

impl Background {
    /// Whether it still runs.
    pub fn runs(&self) -> bool {
        super::native::runs(self.pid, self.start)
    }

    /// Its whole command line while it runs, empty where it is not read.
    pub(crate) fn command_line(&self) -> String {
        if self.runs() { super::native::command_line(self.pid) } else { String::new() }
    }
}

/// What a session's harness runs in the background, shared by its clones: what its last turn's end told, and what was
/// read since.
#[derive(Clone, Default)]
pub(crate) struct Work {
    left: Arc<Mutex<Vec<Background>>>,
    /// The runs of the harness's processes, where what runs is read again; None for a harness serving no thread.
    runs: Option<Runs>,
}

impl Work {
    pub(super) fn of(runs: Option<Runs>) -> Self {
        Self { left: Arc::default(), runs }
    }

    /// The last turn left `left` running.
    pub(super) fn turn_ended(&self, left: Vec<Background>) {
        *self.left.locked() = left;
    }

    /// What still runs of what is known.
    pub(crate) fn running(&self) -> Vec<Background> {
        let mut left = self.left.locked();
        left.retain(Background::runs);
        left.clone()
    }

    /// Whether the last listing or refresh found background work, without checking the processes again.
    pub(super) fn has_known(&self) -> bool {
        !self.left.locked().is_empty()
    }

    /// The harness's own processes, never what it started for a turn.
    pub(crate) async fn harnesses(&self) -> Option<Vec<(i32, u64)>> {
        let Some(runs) = self.runs.clone() else { return Some(Vec::new()) };
        match tokio::task::spawn_blocking(move || runs.harnesses()).await {
            Ok(found) => Some(found),
            Err(e) => {
                tracing::warn!(error = %e, "reading the harness's own processes");
                None
            }
        }
    }

    /// Read what runs now, the harness between turns ([`Runs::reread`]).
    pub(crate) async fn reread(&self) {
        let Some(runs) = &self.runs else { return };
        let found = runs.reread().await;
        let mut left = self.left.locked();
        for process in found {
            if !left.iter().any(|known| (known.pid, known.start) == (process.pid, process.start)) {
                left.push(process);
            }
        }
    }

    /// What runs now, including a native CLI's current turn; the prompt's end still records its own snapshot.
    pub(crate) async fn current(&self) -> Vec<Background> {
        let Some(runs) = &self.runs else { return Vec::new() };
        runs.current().await
    }
}

/// `response` listing `background`, unless that is empty.
pub(crate) fn with(response: PromptResponse, background: &[Background]) -> PromptResponse {
    if background.is_empty() {
        return response;
    }
    let Ok(listed) = serde_json::to_value(background) else { return response };
    let mut meta = response.meta.clone().unwrap_or_default();
    meta.insert(META_KEY.to_owned(), listed);
    response.meta(meta)
}

/// What `response` lists left running in the background; nothing when it lists nothing or not in this form.
pub(crate) fn of(response: &PromptResponse) -> Vec<Background> {
    let listed = response.meta.as_ref().and_then(|meta| meta.get(META_KEY)).cloned().unwrap_or(Value::Null);
    serde_json::from_value(listed).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::v1::schema::StopReason;

    use super::*;

    #[test]
    fn a_prompt_response_lists_what_its_turn_left_running() {
        let none = PromptResponse::new(StopReason::EndTurn);
        assert_eq!(with(none.clone(), &[]), none, "nothing listed leaves the response as it was");
        assert_eq!(of(&none), Vec::new());
        let left = vec![Background {
            pid: 812,
            start: 1_764_000_000_123_456,
            command: "sh scripts/check.sh".into(),
            lineage: None,
        }];
        let listed = with(none, &left);
        assert_eq!(of(&listed), left);
        let mut odd = PromptResponse::new(StopReason::EndTurn);
        odd.meta = Some([(META_KEY.to_owned(), Value::from("812"))].into_iter().collect());
        assert_eq!(of(&odd), Vec::new(), "a listing not in this form is none");
    }
}
