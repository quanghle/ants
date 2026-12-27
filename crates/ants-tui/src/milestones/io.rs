//! The milestones' reads, through the shared client ([`ants_client::client::Client`]): the list every [`READ_EVERY`], and while the
//! view shows one, the milestone drilled into and why the task shown is not ready, at once and every while after, so
//! the panes follow the keeper as it changes. A read the credentials may not ask makes none at all.

use std::time::Duration;

use ants_client::client::Client;
use ants_proto::{
    ListMilestonesQuery, MilestoneId, MilestoneTaskScope, ShowMilestoneQuery, TaskId, TaskReadOp, TaskReadOutcome,
};
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;

use crate::live::maybe;

/// How often the milestones are read again.
pub const READ_EVERY: Duration = Duration::from_secs(10);

/// How long a read waits in all, subscribing included, before it counts as failed.
pub const READ_WAIT: Duration = ants_client::client::milestones::TASKREAD_WAIT;

/// What the view wants read besides the list: the milestone of the pane shown, and the task whose why it shows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Wanted {
    pub milestone: Option<MilestoneId>,
    pub task: Option<TaskId>,
}

/// A read and the keeper's answer, or why none came.
#[derive(Debug)]
pub struct Event(pub TaskReadOp, pub Result<TaskReadOutcome, String>);

type Reading = Option<LocalBoxFuture<'static, Event>>;

pub struct Io {
    client: Option<Client>,
    wanted: Wanted,
    every: tokio::time::Interval,
    list: Reading,
    detail: Reading,
    why: Reading,
}

impl Io {
    /// The reads through `client`; with none, nothing is read.
    pub fn new(client: Option<Client>) -> Self {
        let every = tokio::time::interval(READ_EVERY);
        Self { client, wanted: Wanted::default(), every, list: None, detail: None, why: None }
    }

    /// The next answer. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Event {
        if self.client.is_none() {
            return std::future::pending().await;
        }
        loop {
            tokio::select! {
                _ = self.every.tick() => self.start(false),
                event = maybe(&mut self.list) => {
                    self.list = None;
                    return event;
                }
                event = maybe(&mut self.detail) => {
                    self.detail = None;
                    return event;
                }
                event = maybe(&mut self.why) => {
                    self.why = None;
                    return event;
                }
            }
        }
    }

    /// Read what the view shows, `wanted`, now and every while; what it no longer shows, no more.
    pub fn watch(&mut self, wanted: Wanted) {
        if self.wanted.milestone != wanted.milestone {
            self.detail = wanted.milestone.clone().and_then(|milestone| self.read(show(milestone)));
        }
        if self.wanted.task != wanted.task {
            self.why = wanted.task.clone().and_then(|task| self.read(TaskReadOp::TaskWhy { task }));
        }
        self.wanted = wanted;
    }

    /// Read everything wanted again now, as after the connection came back.
    pub fn refresh(&mut self) {
        self.start(true);
    }

    /// Start the reads wanted not in flight; those in flight over again when `again`.
    fn start(&mut self, again: bool) {
        if again || self.list.is_none() {
            self.list = self.read(list());
        }
        if again || self.detail.is_none() {
            self.detail = self.wanted.milestone.clone().and_then(|milestone| self.read(show(milestone)));
        }
        if again || self.why.is_none() {
            self.why = self.wanted.task.clone().and_then(|task| self.read(TaskReadOp::TaskWhy { task }));
        }
    }

    /// `op` read through the client, if there is one.
    fn read(&self, op: TaskReadOp) -> Reading {
        let client = self.client.clone()?;
        let read = async move {
            // The client's deadline starts once its subscription is made: a transport waiting on a connection down
            // would hold the read past it, so the whole read is bounded.
            let read = tokio::time::timeout(READ_WAIT, client.read_tasks(op.clone())).await;
            let outcome = match read {
                Ok(read) => read.map_err(|e| e.to_string()),
                Err(_) => Err(format!("no answer in {} s", READ_WAIT.as_secs())),
            };
            Event(op, outcome)
        };
        Some(read.boxed_local())
    }
}

/// The first page of the milestones not complete, with every board's focus.
pub fn list() -> TaskReadOp {
    TaskReadOp::ListMilestones(ListMilestonesQuery::default())
}

/// Milestone `milestone` in detail: every board's part, a first page of its tasks not closed.
pub fn show(milestone: MilestoneId) -> TaskReadOp {
    let query =
        ShowMilestoneQuery { milestone, board: None, task_scope: MilestoneTaskScope::Open, cursor: None, limit: None };
    TaskReadOp::ShowMilestone(query)
}
