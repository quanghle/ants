//! What the keeper computes of the tasks, read through it rather than from the buckets: the milestones
//! ([`Client::milestones`], [`Client::milestone`]), what removing tasks from one would do ([`Client::removal_preview`])
//! and why a task waits ([`Client::task_why`]), each a [`ReadOutcome`] (`docs/design/milestones.md` §5.1, §7.2).
//!
//! A read goes on the subject of the session's route, a web device's or the human CLI's ([`Session::web`]): the client
//! subscribes to its reply subject before publishing, and takes the one answer echoing its request's id, as every tab
//! and device of a human on the same route hears the others' answers. A milestone write is a [`ants_proto::TaskOp`]
//! asked like any other ([`Client::task_request`], [`Client::ask_task`]).

use std::time::Duration;

use ants_proto::{
    ListMilestonesQuery, MilestoneId, MilestoneListSnapshot, MilestoneSnapshot, RemovalPreview, ShowMilestoneQuery,
    TaskId, TaskReadDenial, TaskReadOp, TaskReadOutcome, TaskReadReply, TaskReadRequest, TaskReadRoute,
    TaskWhySnapshot, Uuid,
};
use chrono::{TimeDelta, Utc};
use serde::{Deserialize, Serialize};

use super::Client;
#[cfg(doc)]
use super::Session;
use crate::api::{ApiError, Bus, Message};
use crate::error::{Error, ErrorKind};

/// How long a read waits for the keeper's answer in all, however many answers to other requests of the same human
/// arrive meanwhile; its request expires then.
pub const TASKREAD_WAIT: Duration = Duration::from_secs(10);

/// What the keeper answers a read: what was asked for, or its definitive denial, on which a client drops what it
/// cached of the resource. A transient failure, or a read the credentials do not allow, is an [`Error`] instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ReadOutcome<T> {
    Ok(T),
    Denied(TaskReadDenial),
}

impl Client {
    /// The milestones `query` lists, a page of them.
    pub async fn milestones(&self, query: ListMilestonesQuery) -> Result<ReadOutcome<MilestoneListSnapshot>, Error> {
        let outcome = self.read_tasks(TaskReadOp::ListMilestones(query)).await?;
        typed(outcome, |outcome| match outcome {
            TaskReadOutcome::Milestones(list) => Ok(*list),
            other => Err(other),
        })
    }

    /// One milestone in detail, with a page of each board's task rows.
    pub async fn milestone(&self, query: ShowMilestoneQuery) -> Result<ReadOutcome<MilestoneSnapshot>, Error> {
        let outcome = self.read_tasks(TaskReadOp::ShowMilestone(query)).await?;
        typed(outcome, |outcome| match outcome {
            TaskReadOutcome::Milestone(snapshot) => Ok(*snapshot),
            other => Err(other),
        })
    }

    /// What removing `tasks` from milestone `milestone` would do, excluding their work from a release candidate when
    /// `request_exclusion`, with the digest an apply binds.
    pub async fn removal_preview(
        &self,
        milestone: &MilestoneId,
        tasks: &[TaskId],
        request_exclusion: bool,
    ) -> Result<ReadOutcome<RemovalPreview>, Error> {
        let op = TaskReadOp::RemovalPreview { milestone: milestone.clone(), tasks: tasks.to_vec(), request_exclusion };
        typed(self.read_tasks(op).await?, |outcome| match outcome {
            TaskReadOutcome::RemovalPreview(preview) => Ok(*preview),
            other => Err(other),
        })
    }

    /// Why task `task` is not ready or not due.
    pub async fn task_why(&self, task: &TaskId) -> Result<ReadOutcome<TaskWhySnapshot>, Error> {
        typed(self.read_tasks(TaskReadOp::TaskWhy { task: task.clone() }).await?, |outcome| match outcome {
            TaskReadOutcome::TaskWhy(why) => Ok(*why),
            other => Err(other),
        })
    }

    /// Public missing first-approval evidence for a task, a board, or all boards; never private forge data.
    pub async fn review_blockers(
        &self,
        board: Option<&ants_proto::BoardPrefix>,
        task: Option<&TaskId>,
    ) -> Result<ReadOutcome<Vec<ants_proto::ReviewBlocker>>, Error> {
        let op = TaskReadOp::ReviewBlockers { board: board.cloned(), task: task.cloned() };
        typed(self.read_tasks(op).await?, |outcome| match outcome {
            TaskReadOutcome::ReviewBlockers { reviews } => Ok(reviews),
            other => Err(other),
        })
    }

    /// A read of `op` by the client's human on the session's route, expiring [`TASKREAD_WAIT`] from now.
    pub fn read_request(&self, op: TaskReadOp) -> TaskReadRequest {
        let requested_at = Utc::now();
        TaskReadRequest {
            id: Uuid::now_v7(),
            by: self.session.human.clone(),
            route: if self.session.web { TaskReadRoute::Web } else { TaskReadRoute::Person },
            op,
            requested_at,
            expires_at: requested_at + wait(),
        }
    }

    /// Ask the keeper for `op`, answered within [`TASKREAD_WAIT`] or failed as [`ApiError::TimedOut`]. Refused
    /// before anything is sent when the credentials do not allow it ([`ErrorKind::CapabilityMissing`]) or `op` is
    /// malformed ([`TaskReadOp::check`]). Keeper-only reads without a public HTTP route are refused in HTTP mode.
    pub async fn read_tasks(&self, op: TaskReadOp) -> Result<TaskReadOutcome, Error> {
        if !self.session.capabilities.taskread {
            let missing = ErrorKind::CapabilityMissing { capability: "taskread".to_owned() };
            return Err(Error::new(READING, missing));
        }
        op.check().map_err(|denial| Error::invalid(READING, denial))?;
        if self.http() {
            let (method, tail) = match &op {
                TaskReadOp::ListMilestones(q) => {
                    let mut tail = "milestones".to_owned();
                    let mut query = Vec::new();
                    if let Some(board) = &q.board {
                        query.push(format!("board={}", ants_proto::api::encode_query(board.as_str())));
                    }
                    if let Some(phase) = &q.phase {
                        query.push(format!("phase={}", ants_proto::api::encode_query(phase.as_str())));
                    }
                    if q.include_completed {
                        query.push("all=true".into());
                    }
                    if let Some(cursor) = &q.cursor {
                        query.push(format!("cursor={}", ants_proto::api::encode_query(cursor.as_str())));
                    }
                    if let Some(limit) = q.limit {
                        query.push(format!("limit={limit}"));
                    }
                    if !query.is_empty() {
                        tail = format!("{tail}?{}", query.join("&"));
                    }
                    ("GET", tail)
                }
                TaskReadOp::ShowMilestone(q) => {
                    let mut tail = format!("milestones/{}", ants_proto::api::encode_query(q.milestone.as_str()));
                    let mut query = Vec::new();
                    if let Some(board) = &q.board {
                        query.push(format!("board={}", ants_proto::api::encode_query(board.as_str())));
                    }
                    if q.task_scope != ants_proto::MilestoneTaskScope::Open {
                        query.push("all=true".into());
                    }
                    if let Some(cursor) = &q.cursor {
                        query.push(format!("cursor={}", ants_proto::api::encode_query(cursor)));
                    }
                    if let Some(limit) = q.limit {
                        query.push(format!("limit={limit}"));
                    }
                    if !query.is_empty() {
                        tail = format!("{tail}?{}", query.join("&"));
                    }
                    ("GET", tail)
                }
                TaskReadOp::TaskWhy { task } => {
                    ("GET", format!("tasks/{}/why", ants_proto::api::encode_query(task.as_str())))
                }
                TaskReadOp::RemovalPreview { .. } => ("POST", "milestones/removal-preview".to_owned()),
                TaskReadOp::ReviewBlockers { board, task } => {
                    let board = board.as_ref().map(|board| ("board", board.as_str()));
                    let task = task.as_ref().map(|task| ("task", task.as_str()));
                    let query: Vec<_> = (board.into_iter().chain(task))
                        .map(|(name, value)| format!("{name}={}", ants_proto::api::encode_query(value)))
                        .collect();
                    let mark = if query.is_empty() { "" } else { "?" };
                    ("GET", format!("review-blockers{mark}{}", query.join("&")))
                }
                TaskReadOp::ResultStacks { .. } => {
                    return Err(Error::invalid(READING, "result stacks are not available over HTTP"));
                }
            };
            let body = (method == "POST").then(|| self.read_request(op));
            if tail.starts_with("milestones?") || tail == "milestones" {
                let reply: Option<MilestoneListSnapshot> =
                    self.public(READING, method, &tail, None::<&()>, None).await?;
                return reply
                    .map(|v| TaskReadOutcome::Milestones(Box::new(v)))
                    .ok_or_else(|| Error::invalid(READING, "no milestone list"));
            }
            if tail.starts_with("milestones/") && method == "GET" {
                let reply: Option<MilestoneSnapshot> = self.public(READING, method, &tail, None::<&()>, None).await?;
                return reply
                    .map(|v| TaskReadOutcome::Milestone(Box::new(v)))
                    .ok_or_else(|| Error::invalid(READING, "no milestone"));
            }
            let key = body.as_ref().map(|request| request.id.to_string());
            let reply: Option<TaskReadReply> =
                self.public(READING, method, &tail, body.as_ref(), key.as_deref()).await?;
            return reply.map(|r| r.outcome).ok_or_else(|| Error::invalid(READING, "no task read result"));
        }
        self.ask_read(&self.read_request(op)).await
    }

    /// Send `request` and take the answer echoing its id that arrived on its reply subject, past answers to other
    /// requests and those a stream relayed, until [`TASKREAD_WAIT`] in all has passed.
    async fn ask_read(&self, request: &TaskReadRequest) -> Result<TaskReadOutcome, Error> {
        let mut answers = self.subscribe(READING, request.reply_subject()).await?;
        let payload = serde_json::to_vec(request).map_err(|e| Error::invalid(READING, e))?;
        let deadline = Utc::now() + wait();
        Bus(&*self.transport)
            .publish(Message::new(request.subject(), payload))
            .await
            .map_err(|e| Error::api(READING, e))?;
        loop {
            let left = (deadline - Utc::now()).to_std().unwrap_or_default();
            if left.is_zero() {
                return Err(Error::api(READING, ApiError::TimedOut));
            }
            let answer = answers.next(Some(left)).await.map_err(|e| Error::api(READING, e))?;
            if crate::relayed::heard_relayed(answer.reply.as_deref(), answer.header_names()) {
                continue;
            }
            let Ok(reply) = serde_json::from_slice::<TaskReadReply>(&answer.payload) else { continue };
            if reply.request_id == request.id && reply.check_subject(&answer.subject).is_ok() {
                return Ok(reply.outcome);
            }
        }
    }
}

const READING: &str = "reading the tasks";

fn wait() -> TimeDelta {
    TimeDelta::from_std(TASKREAD_WAIT).unwrap_or_default()
}

/// `outcome` as the read's [`ReadOutcome`], `pick` taking what was asked for out of it; an answer of another kind is
/// malformed.
fn typed<T>(
    outcome: TaskReadOutcome,
    pick: impl FnOnce(TaskReadOutcome) -> Result<T, TaskReadOutcome>,
) -> Result<ReadOutcome<T>, Error> {
    match outcome {
        TaskReadOutcome::Denied(denial) => Ok(ReadOutcome::Denied(denial)),
        outcome => pick(outcome).map(ReadOutcome::Ok).map_err(|other| {
            let kind = serde_json::to_value(&other).ok().and_then(|v| v["outcome"].as_str().map(str::to_owned));
            Error::malformed(READING, format!("answered {} to another read", kind.unwrap_or_default()))
        }),
    }
}

#[cfg(test)]
mod tests;
