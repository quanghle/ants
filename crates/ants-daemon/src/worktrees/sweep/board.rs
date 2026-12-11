//! What the sweeper reads of the task board: the queue once per sweep, a task by a point lookup, and, once, the tasks of
//! an ant whose worktrees were never looked up among them.

use std::collections::HashSet;

use ants_proto::{Assignee, DueReason, Task, TaskDue, TaskId, TaskKind, ThreadId, UserId, WaitKind};
use anyhow::{Result, bail};
use futures::future::BoxFuture;

use crate::tasks::Stores;

/// The task board, as the sweeper reads it.
pub trait Board: Send + Sync {
    /// Every entry of the queue: what is due to whom and what each ant holds.
    fn queue(&self) -> BoxFuture<'_, Result<Vec<TaskDue>>>;

    /// The task, as its last record holds it; None when the log holds none.
    fn task<'a>(&'a self, id: &'a TaskId) -> BoxFuture<'a, Result<Option<Task>>>;

    /// The thread of each task `ant` was assigned, which the ant's worktrees were made for.
    fn threads_of<'a>(&'a self, ant: &'a UserId) -> BoxFuture<'a, Result<Vec<(ThreadId, TaskId)>>>;
}

impl Board for Stores {
    fn queue(&self) -> BoxFuture<'_, Result<Vec<TaskDue>>> {
        Box::pin(async {
            let mut entries = Vec::new();
            let mut unreadable = 0;
            self.queue
                .scan(">", |_, value| match serde_json::from_slice::<TaskDue>(value) {
                    Ok(due) => entries.push(due),
                    Err(_) => unreadable += 1,
                })
                .await?;
            if unreadable > 0 {
                bail!("{unreadable} entries of the queue could not be read");
            }
            Ok(entries)
        })
    }

    fn task<'a>(&'a self, id: &'a TaskId) -> BoxFuture<'a, Result<Option<Task>>> {
        Box::pin(self.last(id))
    }

    fn threads_of<'a>(&'a self, ant: &'a UserId) -> BoxFuture<'a, Result<Vec<(ThreadId, TaskId)>>> {
        Box::pin(async move {
            let lasts = self.tasks.lasts(">").await?;
            let read = ants_client::tasks::board_tasks_of(lasts.messages);
            if let Some(refusal) = read.unreadable.first() {
                bail!("reading the tasks: {refusal}");
            }
            let holder = Assignee::Ant { ant: ant.clone() };
            Ok(read
                .tasks
                .into_iter()
                .flat_map(|stored| {
                    let task = stored.task;
                    let id = task.id.clone();
                    task.threads
                        .into_iter()
                        .filter(|t| t.assignee == holder)
                        .map(move |t| (t.thread, id.clone()))
                        .collect::<Vec<_>>()
                })
                .collect())
        })
    }
}

/// What the queue says of the threads and tasks whose worktrees must stay, indexed once per sweep.
#[derive(Debug, Default, Clone)]
pub struct Queue {
    /// The `(ant, thread)` of each live attempt: running, parked or its wait fired.
    pub attempts: HashSet<(UserId, ThreadId)>,
    /// The tasks another attempt's wait is on, as a task closing.
    pub waited_on: HashSet<TaskId>,
    /// The tasks whose attempt waits on its reviews, whose review tasks must stay.
    pub reviewed: HashSet<TaskId>,
}

impl Queue {
    pub fn of(entries: &[TaskDue]) -> Self {
        let mut queue = Self::default();
        for entry in entries {
            let live = matches!(entry.reason, DueReason::Running | DueReason::Parked | DueReason::WaitFired);
            if let (true, Assignee::Ant { ant }, Some(thread)) = (live, &entry.holder, &entry.thread) {
                queue.attempts.insert((ant.clone(), thread.clone()));
            }
            let Some(wait) = entry.wait.as_ref().filter(|_| entry.reason == DueReason::Parked) else { continue };
            match wait.kind {
                WaitKind::Task => queue.waited_on.extend(wait.on.as_deref().and_then(|on| on.parse().ok())),
                WaitKind::Review => {
                    queue.reviewed.insert(entry.task.clone());
                }
                _ => {}
            }
        }
        queue
    }

    /// Whether another live wait is on `task`: a wait on it closing, or, for a review, its parent's wait on reviews.
    pub fn is_waited_on(&self, task: &Task) -> bool {
        self.waited_on.contains(&task.id)
            || (task.kind == TaskKind::Review && task.id.parent().is_some_and(|parent| self.reviewed.contains(&parent)))
    }
}
