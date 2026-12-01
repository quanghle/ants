//! The leads' loop for one ant: every [`super::TICK`] it reads the team directory, and while its ant leads a board's
//! team or a team above one, the boards it leads, their tasks, the queue's entries of their holders and the colony, so
//! it keeps nothing the stores cannot give again but what it told; it plans ([`super::plan`]), asks the keeper for
//! the stalls, wakes its ant with the digest, and sends the notices to humans. An ant that leads no team reads only the
//! directory.

use std::collections::BTreeSet;
use std::time::Duration;

use ants_proto::{Envelope, Requester, TaskChange, TaskDue, TaskId, TaskOp, TaskOutcome, TaskRequest, UserId, Uuid};
use async_nats::jetstream;

use super::{Clocks, Concern, Look, Plan, Watched, chain, digest_thread, plan};
use crate::mcp::Colony;
use crate::provider::wake::OwnWakes;
use crate::tasks::Stores;
use crate::tasks::keeper::Keeping;

/// The most notice ids remembered as sent, past which the memory starts again: the stream's duplicate window then
/// keeps a notice sent again once.
const SENT_KEPT: usize = 512;

/// The leads' loop of one ant, as its daemon serves it.
pub struct Leads<'a> {
    pub me: &'a UserId,
    /// The connection the notices to humans are published on.
    pub js: &'a jetstream::Context,
    pub stores: Stores,
    /// How stalls are asked of the keeper, shared with the task tools.
    pub keeping: Keeping,
    pub wakes: OwnWakes,
    pub colony: Colony,
    pub clocks: Clocks,
    /// The ant's `escalate_after`.
    pub escalate_after: Option<Duration>,
    /// How often it looks ([`super::TICK`]).
    pub tick: Duration,
}

/// What the loop keeps between two looks: what it told.
#[derive(Default)]
struct Memory {
    /// What the last digest sent held, less what has since gone.
    told: BTreeSet<(Concern, TaskId)>,
    /// The wake id of the last digest sent, which the next replaces while unread.
    digest: Option<String>,
    /// The notices to humans sent.
    sent: BTreeSet<Uuid>,
}

impl Leads<'_> {
    /// Look every tick, for good.
    pub async fn run(&self) {
        let mut memory = Memory::default();
        loop {
            tokio::time::sleep(self.tick).await;
            if let Some(plan) = self.look().await {
                self.act(plan, &mut memory).await;
            }
        }
    }

    /// What the stores say now, planned; None while the ant leads no board, or the directory cannot be read.
    async fn look(&self) -> Option<Plan> {
        let directory = crate::teams::read_quickly(&self.stores.teams).await?;
        if !directory.teams.iter().any(|t| t.lead.as_ref() == Some(self.me)) {
            return None;
        }
        let boards = match self.stores.boards().await {
            Ok(boards) => boards,
            Err(e) => {
                tracing::debug!(error = format!("{e:#}"), "reading the boards for the leads' clocks");
                return None;
            }
        };
        let mut watched = Vec::new();
        for board in boards.into_iter().filter(|b| chain(&directory, &b.team).contains(self.me)) {
            match self.stores.board_tasks(&board.prefix).await {
                Ok(tasks) => watched.push(Watched { board, tasks: tasks.tasks }),
                Err(e) => tracing::debug!(board = %board.prefix, error = format!("{e:#}"), "reading a board's tasks"),
            }
        }
        if watched.is_empty() {
            return None;
        }
        let entries = self.entries(&watched).await;
        let colony = (self.colony)().await.unwrap_or_else(|e| {
            tracing::debug!(error = format!("{e:#}"), "reading the colony for the leads' clocks");
            Vec::new()
        });
        let look = Look {
            me: self.me,
            directory: &directory,
            boards: &watched,
            entries: &entries,
            colony: &colony,
            clocks: &self.clocks,
            escalate_after: self.escalate_after,
            now: chrono::Utc::now(),
        };
        Some(plan(&look))
    }

    /// The queue's entries of the holders of the tasks of `watched`: their boards' teams, the assignees of their open
    /// tasks and the ants of their live attempts.
    async fn entries(&self, watched: &[Watched]) -> Vec<TaskDue> {
        let mut holders = BTreeSet::new();
        for w in watched {
            holders.insert(w.board.team.clone());
            for stored in w.tasks.iter().filter(|s| !s.task.state.is_closed()) {
                holders.extend(stored.task.assignee.as_ref().map(|a| a.user().clone()));
                holders.extend(stored.task.live_attempt().map(|a| a.ant.clone()));
            }
        }
        let prefixes: Vec<_> = watched.iter().map(|w| &w.board.prefix).collect();
        let mut entries: Vec<TaskDue> = Vec::new();
        for holder in holders {
            match self.stores.due(&holder).await {
                Ok(due) => entries.extend(due.into_iter().filter(|d| prefixes.contains(&&d.task.board()))),
                Err(e) => tracing::debug!(%holder, error = format!("{e:#}"), "reading the queue for the leads' clocks"),
            }
        }
        entries.sort_by_key(TaskDue::key);
        entries.dedup_by(|a, b| a.key() == b.key());
        entries
    }

    async fn act(&self, plan: Plan, memory: &mut Memory) {
        for stall in plan.stalls {
            let change = TaskChange::Stalled { reason: stall.reason };
            let op = TaskOp::Change { task: stall.task.clone(), change };
            let request =
                TaskRequest { last: Some(stall.last), ..TaskRequest::new(&Requester::Ant(self.me.clone()), op) };
            match self.keeping.ask(&request).await {
                Ok(Some(TaskOutcome::Applied { .. })) => tracing::info!(task = %stall.task, "stalled past its clock"),
                Ok(Some(TaskOutcome::Changed { .. }) | None) => {}
                Ok(Some(TaskOutcome::Refused { refusal })) => {
                    tracing::debug!(task = %stall.task, %refusal, "stalling a task past its clock");
                }
                Err(e) => {
                    tracing::warn!(task = %stall.task, error = format!("{e:#}"), "stalling a task past its clock");
                }
            }
        }
        let keys = plan.digest.keys();
        if keys.is_subset(&memory.told) {
            memory.told = keys;
        } else if self.wakes.has_room() {
            let id = plan.digest.wake_id(self.me);
            let text = plan.digest.text();
            match self.wakes.wake_replacing(&id, digest_thread(self.me), &text, memory.digest.as_deref()).await {
                Ok(_) => {
                    memory.told = keys;
                    memory.digest = Some(id);
                }
                Err(e) => tracing::warn!(error = %e, "waking a lead with the task boards' digest"),
            }
        }
        if memory.sent.len() > SENT_KEPT {
            memory.sent.clear();
        }
        for tell in plan.tells {
            if memory.sent.contains(&tell.id) {
                continue;
            }
            let envelope =
                Envelope { id: tell.id, ..Envelope::on_thread(tell.thread, self.me.clone(), tell.human, tell.text) }
                    .as_notice(tell.kind);
            let msg_id = tell.id.to_string();
            match crate::bus::publish_json(self.js, envelope.subject(), &envelope, Some(&msg_id)).await {
                Ok(_) => {
                    memory.sent.insert(tell.id);
                }
                Err(e) => {
                    tracing::warn!(kind = tell.kind.as_str(), error = format!("{e:#}"), "telling a human of a task");
                }
            }
        }
    }
}
