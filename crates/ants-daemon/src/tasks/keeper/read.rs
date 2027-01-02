//! The keeper's answers to reads of the tasks ([`TaskReadRequest`], `docs/design/milestones.md` §5.1): each is
//! computed from the keeper's view of the log, caught up first, and answered on the reply subject the request's
//! `by` and `route` name, echoing its id. A read the keeper cannot make now (the log unreachable) gets no answer,
//! for the reader to fail it as transient; one naming what is not there, or malformed, gets a definitive
//! [`TaskReadDenial`].
//!
//! Milestones are projected from the view alone ([`milestones`]); a removal preview also from the forge evidence
//! the keeper holds ([`preview`]), whose input the keeper keeps for an apply it no longer matches to be refused with
//! what moved since.

use ants_proto::{
    BoardPrefix, MilestonePolicy, ProjectedNotReady, TASKREAD_SCHEMA_VERSION, TaskId, TaskReadDenial, TaskReadOp,
    TaskReadOutcome, TaskReadReply, TaskReadRequest, TaskReadRoute, TaskWhySnapshot, Viewer,
};
use anyhow::{Context as _, Result};
use chrono::{DateTime, Utc};

use super::Keeper;
use super::forge::BusForge;
use super::milestones::{Humans, World};
use crate::bus::relayed;
use crate::tasks::view::View;

mod milestones;
mod preview;

use milestones::Projection;

/// An ordered milestone view seeded once and advanced through subsequent task-log revisions.
pub struct MilestoneReplay {
    view: View,
    by: ants_proto::UserId,
    route: TaskReadRoute,
    id: Option<ants_proto::MilestoneId>,
}

impl MilestoneReplay {
    /// The projected milestones at the current revision.
    pub fn snapshots(&self) -> Result<Vec<ants_proto::MilestoneSnapshot>> {
        let projection = Projection::new(
            &self.view,
            Viewer { by: self.by.clone(), web: self.route == TaskReadRoute::Web },
            Utc::now(),
        );
        let ids = if let Some(id) = &self.id {
            if !self.view.milestones.contains_key(id) {
                return Ok(Vec::new());
            }
            vec![id.clone()]
        } else {
            self.view
                .milestones
                .values()
                .filter(|record| record.milestone.phase != ants_proto::MilestonePhase::Complete)
                .map(|record| record.milestone.id.clone())
                .collect()
        };
        ids.into_iter()
            .map(|id| {
                let query = ants_proto::ShowMilestoneQuery {
                    milestone: id,
                    board: None,
                    task_scope: ants_proto::MilestoneTaskScope::Open,
                    cursor: None,
                    limit: None,
                };
                projection.show(&query).map_err(|error| anyhow::anyhow!("{error}"))
            })
            .collect()
    }

    /// Fold one stored record in log order; unrelated rows only advance the revision.
    pub fn take(&mut self, row: &ants_client::requests::Stored) {
        self.view.upto = self.view.upto.max(row.seq);
        if let Some(key) = ants_proto::subject::kv_key(ants_proto::TASKS_BUCKET, &row.subject)
            && !row.headers.iter().any(|(name, value)| {
                name.eq_ignore_ascii_case("KV-Operation") && matches!(value.as_str(), "DEL" | "PURGE")
            })
        {
            self.view.record_at(&ants_client::tasks::KeyMessage {
                seq: row.seq,
                key: key.to_owned(),
                value: Some(row.payload.clone()),
            });
        }
    }
}

impl Keeper {
    /// Seed a milestone replay once at the cursor's prior revision.
    pub async fn milestone_replay(
        &self,
        by: &ants_proto::UserId,
        route: TaskReadRoute,
        id: Option<ants_proto::MilestoneId>,
        at: u64,
    ) -> Result<MilestoneReplay> {
        let mut replay = MilestoneReplay { view: View::default(), by: by.clone(), route, id };
        if at > 0 {
            self.stores
                .tasks
                .each_through(">", ants_client::requests::Position::from_seq(1), Some(at), |entry| {
                    if let crate::records::direct_kv::Entry::Put { seq, key, value, .. } = entry
                        && seq <= at
                    {
                        replay.view.upto = seq;
                        replay.view.record_at(&ants_client::tasks::KeyMessage { seq, key, value });
                    }
                })
                .await?;
        }
        replay.view.upto = at;
        Ok(replay)
    }

    /// One consistent projection of the milestone scope, with every detail from the same task-log head.
    pub async fn milestone_scope(
        &self,
        by: &ants_proto::UserId,
        route: TaskReadRoute,
        id: Option<ants_proto::MilestoneId>,
    ) -> Result<(u64, Vec<ants_proto::MilestoneSnapshot>)> {
        let mut state = self.state.lock().await;
        if let Err(refusal) = self.catch_up(&mut state.view).await? {
            anyhow::bail!("{refusal}");
        }
        let view = &state.view;
        let projection = Projection::new(view, Viewer { by: by.clone(), web: route == TaskReadRoute::Web }, Utc::now());
        let ids = if let Some(id) = id {
            if !view.milestones.contains_key(&id) {
                return Ok((view.upto, Vec::new()));
            }
            vec![id]
        } else {
            view.milestones
                .values()
                .filter(|record| record.milestone.phase != ants_proto::MilestonePhase::Complete)
                .map(|record| record.milestone.id.clone())
                .collect()
        };
        let mut snapshots = Vec::new();
        for id in ids {
            let query = ants_proto::ShowMilestoneQuery {
                milestone: id,
                board: None,
                task_scope: ants_proto::MilestoneTaskScope::Open,
                cursor: None,
                limit: None,
            };
            snapshots.push(projection.show(&query).map_err(|error| anyhow::anyhow!("{error}"))?);
        }
        Ok((view.upto, snapshots))
    }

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
        // The stores a read needs besides the log, read before the view is locked, for writes not to wait on them.
        let boards = match &request.op {
            TaskReadOp::ListMilestones(_) | TaskReadOp::RemovalPreview { .. } => self.stores.boards().await?,
            _ => Vec::new(),
        };
        let world = match &request.op {
            TaskReadOp::RemovalPreview { .. } => {
                Some((self.directory().await?, BusForge::read(&self.forge_cache, &self.stores.tasks).await?))
            }
            _ => None,
        };
        let stacks = match &request.op {
            TaskReadOp::ResultStacks { urls } => {
                Some(super::forge::stacks::read_cached(&self.forge_cache, &self.stores.tasks, urls).await?)
            }
            _ => None,
        };
        if let TaskReadOp::ReviewBlockers { board: Some(board), .. } = &request.op
            && self.stores.board(board).await?.is_none()
        {
            return Ok(Some(not_found(format!("board {board}"))));
        }
        let mut state = self.state.lock().await;
        if let Err(refusal) = self.catch_up(&mut state.view).await? {
            anyhow::bail!("{refusal}");
        }
        let view = &state.view;
        let outcome = match &request.op {
            TaskReadOp::ReviewBlockers { board, task } => {
                if let Some(task) = task
                    && view.set.get(task).is_none()
                {
                    return Ok(Some(not_found(format!("task {task}"))));
                }
                TaskReadOutcome::ReviewBlockers {
                    reviews: super::forge::first_review::store::projections(
                        &self.stores,
                        board.as_ref(),
                        task.as_ref(),
                    )
                    .await?,
                }
            }
            TaskReadOp::ListMilestones(query) => {
                let mut boards: Vec<BoardPrefix> = boards.into_iter().map(|b| b.prefix).collect();
                if let Some(board) = &query.board {
                    boards.retain(|b| b == board);
                    if boards.is_empty() {
                        return Ok(Some(not_found(format!("board {board}"))));
                    }
                }
                let list = Projection::new(view, viewer(request), now).list(query, boards);
                TaskReadOutcome::Milestones(Box::new(list))
            }
            TaskReadOp::ShowMilestone(query) => match Projection::new(view, viewer(request), now).show(query) {
                Ok(shown) => TaskReadOutcome::Milestone(Box::new(shown)),
                Err(denial) => TaskReadOutcome::Denied(denial),
            },
            TaskReadOp::RemovalPreview { milestone, tasks, request_exclusion } => {
                let boards = boards.into_iter().map(|b| (b.prefix.clone(), b)).collect();
                let (directory, forge) = world.expect("read for a preview");
                // The humans a preview asks of are looked up by key under the lock: a few direct gets, each once.
                let mut humans = Humans::default();
                let previewed = loop {
                    let world = World {
                        view,
                        boards: &boards,
                        directory: &directory,
                        humans: &humans,
                        forge: forge.view(now),
                        previews: None,
                    };
                    let previewed = preview::preview(&world, milestone, tasks, *request_exclusion, now);
                    if !humans.learn(&self.stores).await? {
                        break previewed;
                    }
                };
                match previewed {
                    Ok((preview, input)) => {
                        self.previews.keep(preview.preview_digest.clone(), input);
                        TaskReadOutcome::RemovalPreview(Box::new(preview))
                    }
                    Err(denial) => TaskReadOutcome::Denied(denial),
                }
            }
            TaskReadOp::TaskWhy { task } => why(view, task, now),
            TaskReadOp::ResultStacks { .. } => {
                TaskReadOutcome::ResultStacks(Box::new(stacks.expect("read for stacks")))
            }
        };
        Ok(Some(outcome))
    }
}

fn viewer(request: &TaskReadRequest) -> Viewer {
    Viewer { by: request.by.clone(), web: request.route == TaskReadRoute::Web }
}

fn not_found(what: String) -> TaskReadOutcome {
    TaskReadOutcome::Denied(TaskReadDenial::NotFound { what })
}

/// Why `task` is not ready at `now`, as `view` holds it: what the set and the milestones' focus hold it on, its rank
/// among the tasks dispatch starts when it is ready, and the open tasks it waits on.
fn why(view: &View, task: &TaskId, now: DateTime<Utc>) -> TaskReadOutcome {
    let Some(found) = view.set.get(task) else { return not_found(format!("task {task}")) };
    let schedule = MilestonePolicy::new(&view.set, view.milestones.values().map(|r| &r.milestone), &view.focus)
        .schedule(found, now);
    TaskReadOutcome::TaskWhy(Box::new(TaskWhySnapshot {
        schema_version: TASKREAD_SCHEMA_VERSION,
        log_seq: view.upto,
        as_of: now,
        task: task.clone(),
        board: task.board(),
        ready_reasons: view.set.why(found, now).iter().map(ProjectedNotReady::from).collect(),
        focus_hold: schedule.focus_hold,
        dispatch_rank: schedule.dispatch_rank,
        waiting_on_prereqs: milestones::waiting_on(&view.set, task),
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
