//! The keeper's answers to reads of the tasks ([`TaskReadRequest`], `docs/design/milestones.md` §5.1): each is
//! computed from the keeper's view of the log, caught up first, and answered on the reply subject the request's
//! `by` and `route` name, echoing its id. A read the keeper cannot make now (the log unreachable) gets no answer,
//! for the reader to fail it as transient; one naming what is not there, or malformed, gets a definitive
//! [`TaskReadDenial`].
//!
//! The keeper stores no milestone yet (milestone ops are [`TaskRefusal::NotYetEnabled`]): a list holds none, and a
//! milestone's detail or removal preview names one not found.
//!
//! [`TaskRefusal::NotYetEnabled`]: ants_proto::TaskRefusal::NotYetEnabled

use ants_proto::{
    BoardFocusEntry, ListMilestonesFilter, ListMilestonesQuery, MilestoneListSnapshot, ProjectedNotReady,
    TASKREAD_SCHEMA_VERSION, TaskId, TaskReadDenial, TaskReadOp, TaskReadOutcome, TaskReadReply, TaskReadRequest,
    TaskReadRoute, TaskWhySnapshot, Viewer,
};
use anyhow::{Context as _, Result};
use chrono::{DateTime, Utc};

use super::Keeper;
use crate::bus::relayed;

impl Keeper {
    /// The answer to `request`, whose subject was checked ([`TaskReadRequest::check_subject`]), as the log stands
    /// once caught up; None for a request expired, whose reader stopped waiting. Fails only when a store is
    /// unreachable, for the reader to ask again.
    pub async fn answer_read(&self, request: &TaskReadRequest) -> Result<Option<TaskReadOutcome>> {
        let now = Utc::now();
        if request.is_expired(now) {
            return Ok(None);
        }
        if let Err(denial) = request.op.check() {
            return Ok(Some(TaskReadOutcome::Denied(denial)));
        }
        let mut state = self.state.lock().await;
        if let Err(refusal) = self.catch_up(&mut state.view).await? {
            anyhow::bail!("{refusal}");
        }
        let log_seq = state.view.upto;
        let outcome = match &request.op {
            TaskReadOp::ListMilestones(query) => {
                drop(state);
                self.list_milestones(request, query, log_seq, now).await?
            }
            TaskReadOp::ShowMilestone(query) => not_found(format!("milestone {}", query.milestone)),
            TaskReadOp::RemovalPreview { milestone, .. } => not_found(format!("milestone {milestone}")),
            TaskReadOp::TaskWhy { task } => why(&state.view.set, task, log_seq, now),
        };
        Ok(Some(outcome))
    }

    async fn list_milestones(
        &self,
        request: &TaskReadRequest,
        query: &ListMilestonesQuery,
        log_seq: u64,
        now: DateTime<Utc>,
    ) -> Result<TaskReadOutcome> {
        let mut boards = self.stores.boards().await?;
        if let Some(board) = &query.board {
            boards.retain(|b| b.prefix == *board);
            if boards.is_empty() {
                return Ok(not_found(format!("board {board}")));
            }
        }
        let board_focuses = boards
            .into_iter()
            .map(|b| BoardFocusEntry {
                board: b.prefix,
                readable: true,
                active_focus: None,
                active_focus_name: None,
                spillover: false,
                backlog: false,
            })
            .collect();
        Ok(TaskReadOutcome::Milestones(Box::new(MilestoneListSnapshot {
            schema_version: TASKREAD_SCHEMA_VERSION,
            log_seq,
            as_of: now,
            viewer: viewer(request),
            filter: ListMilestonesFilter {
                board: query.board.clone(),
                phase: query.phase,
                include_completed: query.include_completed,
            },
            board_focuses,
            milestones: Vec::new(),
            total: 0,
            truncated: false,
            next_cursor: None,
        })))
    }
}

fn viewer(request: &TaskReadRequest) -> Viewer {
    Viewer { by: request.by.clone(), web: request.route == TaskReadRoute::Web }
}

fn not_found(what: String) -> TaskReadOutcome {
    TaskReadOutcome::Denied(TaskReadDenial::NotFound { what })
}

/// Why `task` is not ready at `now`, as `set` holds it at `log_seq`: no milestone holds or ranks it yet.
fn why(set: &ants_proto::TaskSet, task: &TaskId, log_seq: u64, now: DateTime<Utc>) -> TaskReadOutcome {
    let Some(found) = set.get(task) else { return not_found(format!("task {task}")) };
    TaskReadOutcome::TaskWhy(Box::new(TaskWhySnapshot {
        schema_version: TASKREAD_SCHEMA_VERSION,
        log_seq,
        as_of: now,
        task: task.clone(),
        board: task.board(),
        ready_reasons: set.why(found, now).iter().map(ProjectedNotReady::from).collect(),
        focus_hold: None,
        dispatch_rank: None,
        waiting_on_prereqs: Vec::new(),
    }))
}

/// Answer the read `msg` carries on its reply subject, derived from its `by` and `route` and never from the
/// message's own reply; a read relayed by a stream, malformed or on another's subject goes unanswered.
pub(super) async fn respond(client: &async_nats::Client, keeper: &Keeper, msg: async_nats::Message) {
    if relayed::heard_relayed(&msg) {
        tracing::warn!(subject = %msg.subject, "dropping a task read a stream relayed");
        return;
    }
    let request = serde_json::from_slice::<TaskReadRequest>(&msg.payload)
        .map_err(|e| e.to_string())
        .and_then(|r| r.check_subject(&msg.subject).map(|()| r).map_err(|e| e.to_string()));
    let request = match request {
        Ok(request) => request,
        Err(error) => {
            tracing::warn!(subject = %msg.subject, error, "dropping a task read");
            return;
        }
    };
    let outcome = match keeper.answer_read(&request).await {
        Ok(Some(outcome)) => outcome,
        Ok(None) => {
            tracing::debug!(by = %request.by, "dropping an expired task read");
            return;
        }
        Err(e) => {
            // No answer: the reader fails the read as transient, and may ask again.
            tracing::warn!(by = %request.by, error = format!("{e:#}"), "reading the tasks");
            return;
        }
    };
    let reply = TaskReadReply { request_id: request.id, by: request.by, route: request.route, outcome };
    if let Err(e) = publish(client, &reply).await {
        tracing::warn!(error = format!("{e:#}"), "answering a task read");
    }
}

async fn publish(client: &async_nats::Client, reply: &TaskReadReply) -> Result<()> {
    let payload = serde_json::to_vec(reply).context("encoding a task read's answer")?;
    client.publish(reply.subject(), payload.into()).await.context("publishing a task read's answer")
}
