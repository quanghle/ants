//! The CLI's own turns after a background shell completes: reported and kept for their prompts, rather than holding
//! the prompt that started the shell until `session.idle`.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use copilot_sdk::SessionEvent;
use tokio::sync::{Notify, mpsc};

use super::super::io::forward;
use super::Steers;
use crate::harness::OwnTurn;
use crate::harness::own_turn::OwnTurnReport;
use crate::sync::MutexExt as _;

/// The latest turns kept for a prompt to take.
const STASHED: usize = 8;

pub(super) struct Routing {
    state: Mutex<State>,
    changed: Notify,
    report: Option<OwnTurnReport>,
    steers: Arc<Steers>,
}

#[derive(Default)]
struct State {
    current: Option<mpsc::UnboundedSender<SessionEvent>>,
    /// The current prompt's assistant went idle; its shell completion, if any, is no longer part of that prompt.
    idle: bool,
    /// The last main `assistant.idle` has not yet had its `session.idle`; that event is not another turn end.
    session_idle: bool,
    /// The CLI's own turn currently running, if any, including a refused one whose events are dropped.
    running: Option<String>,
    /// The turns a report accepted, oldest first, and their events no prompt has taken yet.
    turns: VecDeque<(String, VecDeque<SessionEvent>)>,
}

/// A prompt takes the CLI's own turn if known, otherwise it writes its prompt. An ordinary prompt waits for an own
/// turn to end so it does not steer it.
impl Routing {
    pub(super) fn new(report: Option<OwnTurnReport>, steers: Arc<Steers>) -> Self {
        Self { state: Mutex::default(), changed: Notify::new(), report, steers }
    }

    pub(super) async fn attach(
        &self,
        sender: mpsc::UnboundedSender<SessionEvent>,
        own: Option<&str>,
    ) -> Option<VecDeque<SessionEvent>> {
        loop {
            let changed = self.changed.notified();
            {
                let mut state = self.state.locked();
                if !state.running.as_deref().is_some_and(|running| Some(running) != own) {
                    let taken = own.and_then(|id| {
                        let at = state.turns.iter().position(|(stashed, _)| stashed == id)?;
                        if state.running.as_deref() == Some(id) {
                            state.running = None;
                        }
                        state.turns.remove(at).map(|(_, events)| events)
                    });
                    state.current = Some(sender);
                    state.idle = false;
                    return taken;
                }
            }
            changed.await;
        }
    }

    pub(super) fn detach(&self) {
        self.state.locked().current = None;
    }

    pub(super) fn prompting(&self) -> bool {
        self.state.locked().current.is_some()
    }

    /// Route `event`: the first shell completion after a prompt's assistant idle starts the CLI's own turn, and a
    /// second shell completion during it stays in that same turn. The SDK subscription forwards these in order.
    pub(super) fn event(&self, event: SessionEvent) {
        let mut state = self.state.locked();
        let main = event.agent_id.is_none();
        let kind = event.event_type.as_str();
        if kind == "session.error" && event.data["errorType"] == "persistence" {
            if state.running.take().is_some() {
                self.changed.notify_waiters();
            }
            if let Some(current) = &state.current {
                forward(current, event);
            }
            return;
        }
        if main && kind == "user.message" {
            state.idle = false;
            state.session_idle = false;
        }
        if main && kind == "assistant.idle" {
            state.idle = true;
            state.session_idle = true;
        } else if main && kind == "session.idle" && std::mem::take(&mut state.session_idle) {
            return;
        }
        if kind == "system.notification"
            && event.data["kind"]["type"] == "shell_completed"
            && (state.current.is_none() || state.idle)
        {
            if state.current.is_some() && self.steers.waiting() {
                // The prompt still owns the CLI: this idle preceded an immediate steer not yet taken.
                state.idle = false;
            } else if state.running.is_none() && self.report.is_some() {
                let id = uuid::Uuid::new_v4().to_string();
                let text = notice(&event);
                state.running = Some(id.clone());
                if self.report.as_ref().is_some_and(|report| report.send(OwnTurn { id: id.clone(), text })) {
                    if state.turns.len() >= STASHED {
                        state.turns.pop_front();
                    }
                    state.turns.push_back((id, VecDeque::new()));
                }
            }
            state.session_idle = false;
        }
        if let Some(current) = state
            .current
            .as_ref()
            .filter(|_| !state.idle || main && kind == "assistant.idle" && state.running.is_none())
        {
            forward(current, event);
            return;
        }
        if let Some(running) = state.running.clone() {
            if let Some((_, events)) = state.turns.iter_mut().find(|(id, _)| id == &running) {
                events.push_back(event.clone());
            }
            if main && matches!(kind, "assistant.idle" | "session.idle") {
                state.running = None;
                self.changed.notify_one();
            }
        }
    }
}

/// Clears where a prompt's events go when it ends.
pub(super) struct Attached<'a>(pub(super) &'a Routing);

impl Drop for Attached<'_> {
    fn drop(&mut self) {
        self.0.detach();
    }
}

/// The CLI's shell completion, as it names it; its own follow-up turn streams the output and any final answer.
fn notice(event: &SessionEvent) -> String {
    let kind = &event.data["kind"];
    let description = kind["description"].as_str().unwrap_or("shell");
    let code = kind["exitCode"].as_i64().map_or_else(String::new, |code| format!(" (exit code {code})"));
    let status = match kind["exitCode"].as_i64() {
        Some(0) => "completed",
        Some(_) => "exited",
        None => "ended",
    };
    format!("[ants] Background command \"{description}\" {status}{code}.")
}
