//! The trail prerequisite of a turn, bound to the task log's live attempt rather than the prompt's text.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use ants_proto::{AttemptTrails, Envelope, Task, TaskId, ThreadId, UserId};
use anyhow::{Context as _, Result};

use super::{Stores, dispatch};

const READ_TIMEOUT: Duration = crate::teams::READ_TIMEOUT;
const READ_TRIES: usize = 2;
const READ_RETRY: Duration = Duration::from_millis(100);

/// The task board could not answer the lookup in time; the inbox retries without spending a delivery attempt.
#[derive(Debug)]
pub(crate) struct ReadTimedOut(pub(crate) &'static str);

impl fmt::Display for ReadTimedOut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} took too long", self.0)
    }
}

impl std::error::Error for ReadTimedOut {}

async fn read_within<T, F: Future<Output = Result<T>>>(
    mut read: impl FnMut() -> F,
    what: &'static str,
    timeout: Duration,
    tries: usize,
) -> Result<T> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match tokio::time::timeout(timeout, read()).await {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) if attempt < tries && super::transient(&error) => {
                tracing::debug!(%what, attempt, error = format!("{error:#}"), "task attempt lookup failed transiently; reading again");
                tokio::time::sleep(READ_RETRY).await;
            }
            Ok(Err(error)) => return Err(error),
            Err(_) if attempt < tries => {
                tracing::debug!(%what, attempt, ?timeout, "task attempt lookup timed out; reading again");
                tokio::time::sleep(READ_RETRY).await;
            }
            Err(_) => return Err(ReadTimedOut(what).into()),
        }
    }
}

/// The attempt a turn took up. A fresh read before a development tool lets neither an earlier attempt's evidence
/// nor an ended attempt authorize more work.
pub(crate) struct AttemptGate {
    stores: Stores,
    pub(crate) task: TaskId,
    pub(crate) fence: u64,
    thread: ThreadId,
    ant: UserId,
    pub(crate) required: bool,
    pub(crate) untrusted_by: Option<UserId>,
}

impl fmt::Debug for AttemptGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AttemptGate").field("task", &self.task).field("fence", &self.fence).finish_non_exhaustive()
    }
}

impl AttemptGate {
    /// Resolve a task wake by the fence it names, and any other prompt (including a person's answer) by its thread.
    pub(crate) async fn of(stores: Option<&Stores>, ant: &UserId, envelope: &Envelope) -> Result<Option<Arc<Self>>> {
        let thread = &envelope.thread_id;
        let wake = envelope.wake_id().filter(|_| envelope.wake_provider() == Some(crate::provider::ANTS));
        match (wake.and_then(dispatch::wake_attempt), stores) {
            (Some((task, fence, _)), stores) => {
                let stores =
                    stores.context("cannot read the task attempt of this wake: task stores are unavailable")?;
                Self::bind(stores, ant, thread, task, fence).await.map(Some)
            }
            (None, Some(stores)) => Self::on_thread(stores, ant, thread).await,
            (None, None) => Ok(None),
        }
    }

    pub(crate) async fn on_thread(stores: &Stores, ant: &UserId, thread: &ThreadId) -> Result<Option<Arc<Self>>> {
        // The queue keeps earlier writes of each key, but only its latest snapshot can identify an attempt. Reading
        // from sequence 1 scans unrelated history too, and can time out before this thread is even filtered.
        let due =
            read_within(|| stores.due_checked(ant), "reading this ant's live task attempts", READ_TIMEOUT, READ_TRIES)
                .await?;
        let mut held =
            due.into_iter().filter(|d| d.thread.as_ref() == Some(thread)).filter_map(|d| Some((d.task, d.fence?)));
        let Some((task, fence)) = held.next() else {
            return Ok(None);
        };
        anyhow::ensure!(held.next().is_none(), "more than one live task attempt is held on this thread");
        Self::bind(stores, ant, thread, task, fence).await.map(Some)
    }

    async fn bind(stores: &Stores, ant: &UserId, thread: &ThreadId, task: TaskId, fence: u64) -> Result<Arc<Self>> {
        let mut gate = Self {
            stores: stores.clone(),
            task,
            fence,
            thread: thread.clone(),
            ant: ant.clone(),
            required: true,
            untrusted_by: None,
        };
        let task = gate.read().await?;
        let attempt = task.live_attempt().context("the task attempt is no longer live")?;
        gate.required = attempt.trails == AttemptTrails::Required;
        gate.untrusted_by = task.untrusted.then_some(task.created_by);
        Ok(Arc::new(gate))
    }

    async fn read(&self) -> Result<Task> {
        let task = read_within(|| self.stores.last(&self.task), "reading the task", READ_TIMEOUT, READ_TRIES)
            .await?
            .context("the task is missing")?;
        anyhow::ensure!(
            task.attempt
                .as_ref()
                .is_some_and(|a| a.fence == self.fence && a.thread == self.thread && a.ant == self.ant),
            "the task attempt has changed"
        );
        Ok(task)
    }

    /// Development tools need the same live attempt. Publishing the turn's branch after it ended only needs its
    /// recorded evidence.
    pub(crate) async fn refusal(&self, live: bool) -> Option<String> {
        if !self.required {
            return None;
        }
        let closed = |why: &str| format!("Task {}: development is blocked by the trail gate: {why}.", self.task);
        match self.read().await {
            Ok(task) => match task.attempt.as_ref() {
                Some(attempt) if !live || attempt.is_live() => attempt
                    .lacks_trail()
                    .then(|| ants_proto::TaskRefusal::TrailNeeded { task: self.task.clone() }.to_string()),
                _ => Some(closed("the task attempt is no longer live")),
            },
            Err(e) => Some(closed(&format!("{e:#}"))),
        }
    }
}

/// MCP calls that can run before development; `read_attachment` checks separately before it writes a file.
pub(crate) fn before_trail(name: &str, action: Option<&str>) -> bool {
    match name {
        "task" => matches!(action.map(str::trim), Some("show" | "list" | "why" | "no_trail")),
        "milestone" => action.is_some_and(|a| crate::mcp::MILESTONE_READS.contains(&a.trim())),
        "ask_human" | "find_trails" | "run_trail" | "save_trail" | "trail_status" | "trail_tips" | "task_wait"
        | "task_done" | "task_release" | "read_attachment" | "read_notes" | "list_ants" | "list_teams"
        | "list_reactions" => true,
        _ => false,
    }
}

/// Why a required attempt cannot be served on the selected harness.
#[derive(Debug)]
pub(crate) struct UnsupportedGate {
    pub(crate) harness: String,
    pub(crate) task: TaskId,
    /// What to change for the harness to serve the attempt ([`crate::harness::Harness::gate_fix`]).
    pub(crate) fix: String,
}

impl fmt::Display for UnsupportedGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Harness {} cannot enforce the trail gate for task {}: {}, or reassign the task to an ant on such a \
             harness.",
            self.harness, self.task, self.fix
        )
    }
}

impl std::error::Error for UnsupportedGate {}

#[cfg(test)]
mod tests;
