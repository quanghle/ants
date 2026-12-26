//! The task in hand: the entry of the queue ([`Stores::due`]) whose live attempt a declaration acts on, the branch
//! that attempt works on, and the trail run linked to it.
//!
//! [`Stores::due`]: crate::tasks::Stores::due

use ants_proto::{Requester, RunId, TaskChange, TaskDue, TaskOp, TaskOutcome, TaskRefusal, TaskRequest, ThreadId};

use super::task_id;
use crate::mcp::Hub;
use crate::tasks::gate::AttemptGate;

impl Hub {
    /// The entry of the task the ant holds that a declaration acts on: `task` when named, else the one whose live
    /// attempt works on `thread`.
    pub(super) async fn in_hand(&self, thread: &ThreadId, task: Option<&str>) -> Result<TaskDue, String> {
        let attempt = self.task_attempt(thread);
        let held = match task {
            None => self.held_on(thread).await?.ok_or_else(|| {
                "no task is in hand on this thread: no live attempt of this ant works here, so there is nothing to \
                 declare; `task` names one this ant holds on another thread (`task list` lists them)"
                    .to_owned()
            })?,
            Some(id) => {
                let id = task_id(id)?;
                self.held(|d| d.task == id).await?.ok_or_else(|| {
                    format!(
                        "{} holds no live attempt at task {id}, so there is nothing to declare for it: `task list` lists \
                         what this ant holds",
                        self.ant
                    )
                })?
            }
        };
        if let Some(attempt) = attempt
            && (held.thread.as_ref() == Some(thread) || held.task == attempt.task)
            && (held.task != attempt.task || held.fence != Some(attempt.fence))
        {
            return Err(format!("the attempt at task {} has ended meanwhile; nothing to retry", attempt.task));
        }
        Ok(held)
    }

    /// The entry of the task whose live attempt works on `thread`, if this ant holds one.
    pub(super) async fn held_on(&self, thread: &ThreadId) -> Result<Option<TaskDue>, String> {
        self.held(|d| d.thread.as_ref() == Some(thread)).await
    }

    /// The first entry of a live attempt this ant holds that `wanted` picks.
    async fn held(&self, wanted: impl Fn(&TaskDue) -> bool) -> Result<Option<TaskDue>, String> {
        let access = self.task_access()?;
        let due = crate::tasks::read_again("this ant's held tasks", || access.stores.due_checked(&self.ant))
            .await
            .map_err(|e| format!("cannot read this ant's tasks: {e:#}"))?;
        Ok(due.into_iter().find(|d| d.fence.is_some() && wanted(d)))
    }

    /// Record the branch of the thread `held`'s attempt works on, and whether it holds commits its remote lacks,
    /// before a declaration ends or parks the attempt (requirement ants-r0ilb.23); a failure only logs, refusing no
    /// declaration.
    pub(super) async fn record_branch(&self, held: &TaskDue) {
        let (Some(worktrees), Some(thread)) = (self.worktrees.get(), held.thread.as_ref()) else { return };
        let Some(branch) = worktrees.attempt_branch(thread).await else { return };
        let op = TaskOp::Change { task: held.task.clone(), change: TaskChange::AttemptBranch { branch } };
        if let Err(e) = self.ask_task(thread, op, held.fence).await {
            tracing::debug!(task = %held.task, %thread, error = e, "recording the branch of the attempt");
        }
    }

    /// Link to the attempt the turn started under, not an attempt that took over the thread while the run started.
    pub(in crate::mcp) async fn link_trail_run(
        &self,
        thread: &ThreadId,
        attempt: Option<&AttemptGate>,
        run: &RunId,
    ) -> String {
        let Some(attempt) = attempt else { return String::new() };
        let change = TaskChange::AttemptTrailRun { run: run.clone() };
        let op = TaskOp::Change { task: attempt.task.clone(), change };
        let mut request = TaskRequest::new(&Requester::Ant(self.ant.clone()), op);
        request.fence = Some(attempt.fence);
        request.thread_id = Some(thread.clone());
        let outcome = self.ask_task_outcome(&request).await;
        let recovery = match &outcome {
            Ok(Some(TaskOutcome::Refused { refusal: TaskRefusal::Stale { live: Some(live), .. } })) => format!(
                "Run run_trail again from the live attempt. The live attempt of fence {live} needs a fresh run. \
                 Let this turn finish, then call run_trail from a fresh turn on this thread."
            ),
            _ => "Run run_trail again from the live attempt.".to_owned(),
        };
        match outcome.and_then(|outcome| self.settled(&request, outcome, false)) {
            Ok((task, _)) => format!(" It is linked to the live attempt at task {task} on this thread, as its trail."),
            Err(e) => {
                tracing::warn!(task = %attempt.task, %thread, %run, error = e, "linking a trail run to its attempt");
                format!(" The run is not linked to the attempt at task {}: {e}. {recovery}", attempt.task)
            }
        }
    }
}
