//! The keeper's closes as a duplicate (`docs/design/milestones.md` §2.3, close as duplicate): the close is planned by
//! the shared rules ([`plan_duplicate_close`]) against the log as the keeper's view holds it, refused whole when any
//! change it makes would be, and stored with the changes it leaves on other keys ([`PendingDuplicate`]): the
//! duplicate's dependents and open parents moved onto the original, its milestone's scope and blocker mark moved or the
//! duplicate removed. [`super::Keeper::reconcile_pending`] makes those, each checked first so a retry makes none twice,
//! then records them settled on the duplicate ([`TaskChange::DuplicateSettled`]), with the ones the log refused.
//!
//! The close is appended expecting the whole log's last message, so a change of the original or of anything the plan
//! read, stored first, makes the close lose the race and be planned again.

use std::collections::BTreeMap;

use ants_proto::{
    Board, BoardPrefix, CloseDuplicate, DepKind, Dependency, DuplicateMilestoneMove, DuplicateMove, DuplicateWorld,
    MilestoneChange, MovedKey, PendingDuplicate, PreviewInvalidationReason, Requester, SkippedMove, Task, TaskChange,
    TaskEvent, TaskId, TaskOp, TaskRecord, TaskRefusal, TaskRequest, TaskSet, TeamDirectory, UserId,
    plan_duplicate_close,
};
use anyhow::Result;
use chrono::Utc;

use super::forge::BusForge;
use super::milestones::{Humans, Put, World, keeper_event, milestone_record, to_json};
use super::{Keeper, Write};
use crate::tasks::view::View;

impl DuplicateWorld for World<'_> {
    fn graph(&self) -> &TaskSet {
        &self.view.set
    }

    /// Every member of the bus reads the whole task log, every board's tasks alike.
    fn can_read(&self, _: &Requester, _: &BoardPrefix) -> bool {
        true
    }
}

/// What planning a close as a duplicate reads beside the keeper's view, read once per request.
pub(super) struct Reads {
    boards: BTreeMap<BoardPrefix, Board>,
    directory: TeamDirectory,
    humans: Humans,
    forge: BusForge,
}

impl Reads {
    /// Look up the users the last plan asked of and had not looked up ([`Humans::learn`]): whether there were any,
    /// for the close to be planned again.
    pub(super) async fn learn(&mut self, stores: &crate::tasks::Stores) -> Result<bool> {
        self.humans.learn(stores).await
    }
}

impl Keeper {
    /// What planning `request` reads, when it closes a task as a duplicate.
    pub(super) async fn duplicate_reads(&self, request: &TaskRequest) -> Result<Option<Reads>> {
        let TaskOp::Change { change: TaskChange::Closed { duplicate, .. }, .. } = &request.op else { return Ok(None) };
        if duplicate.duplicate_of.is_none() {
            return Ok(None);
        }
        Ok(Some(Reads {
            boards: self.stores.boards().await?.into_iter().map(|b| (b.prefix.clone(), b)).collect(),
            directory: self.directory().await?,
            humans: Humans::default(),
            forge: BusForge::read(&self.forge_cache, &self.stores.tasks).await?,
        }))
    }
}

/// Plan the close as a duplicate `write` makes for `request`, on the log as `view` holds it: refused whole when any
/// change it makes would be, else `write` closes the duplicate of the original past any chain, with the changes the
/// close leaves on other keys.
pub(super) fn plan(view: &View, reads: &Reads, request: &TaskRequest, write: &mut Write) -> Result<(), TaskRefusal> {
    let event = &write.record.event;
    let TaskChange::Closed { reason, duplicate, .. } = &event.change else { return Ok(()) };
    let world = World {
        view,
        boards: &reads.boards,
        directory: &reads.directory,
        humans: &reads.humans,
        forge: reads.forge.view(event.at),
        previews: None,
    };
    let plan = plan_duplicate_close(&event.task, reason, duplicate, &request.requester(), event.at, &world)?;
    let TaskChange::Closed { duplicate: planned, .. } = plan.close else {
        unreachable!("a duplicate's plan closes it")
    };
    let milestone = plan.milestone.map(|(milestone, change)| {
        let read_seq = view.milestones.get(&milestone).map_or(0, |r| r.milestone.last_seq);
        DuplicateMilestoneMove { milestone, read_seq, change }
    });
    let pending = (!plan.moves.is_empty() || milestone.is_some()).then(|| {
        Box::new(PendingDuplicate {
            original: plan.original,
            close_seq: view.upto + 1,
            moves: plan.moves.into_iter().map(|(task, change)| DuplicateMove { task, change }).collect(),
            milestone,
        })
    });
    let TaskChange::Closed { duplicate, .. } = &mut write.record.event.change else { unreachable!("matched above") };
    *duplicate = CloseDuplicate { pending, ..planned };
    let prior = view.task(&write.record.event.task)?;
    write.record.task = Task::apply(Some(prior), &write.record.event)?;
    Ok(())
}

/// The next write settling what the close of duplicate `id` left pending: the first change not made yet, checked on
/// the log as `view` holds it, else the record that they are settled, with the changes the log refused.
pub(super) fn next_write(view: &View, id: &TaskId) -> Put {
    let duplicate = &view.set.get(id).expect("a pending duplicate is in the view");
    let pending = duplicate.pending_duplicate.as_deref().expect("a pending duplicate");
    let now = Utc::now();
    let mut skipped = Vec::new();
    for DuplicateMove { task, change } in &pending.moves {
        let Some(current) = view.set.get(task) else {
            skipped.push(SkippedMove {
                of: MovedKey::Task(task.clone()),
                refusal: TaskRefusal::NoSuchTask { task: task.clone() },
            });
            continue;
        };
        if made(current, change) {
            continue;
        }
        let event = keeper_task_event(task, now, change.clone());
        match Task::apply(Some(current), &event).and_then(|t| view.set.check_write(&t).map(|()| t)) {
            Ok(changed) => return task_put(view, event, changed),
            Err(refusal) => {
                tracing::warn!(%task, %refusal, duplicate = %id, "a change a close as a duplicate left is refused");
                skipped.push(SkippedMove { of: MovedKey::Task(task.clone()), refusal });
            }
        }
    }
    if let Some(DuplicateMilestoneMove { milestone, read_seq, change }) = &pending.milestone {
        let of = MovedKey::Milestone(milestone.clone());
        match view.milestones.get(milestone) {
            None => {
                let refusal = TaskRefusal::Invalid { why: format!("no milestone {milestone}") };
                skipped.push(SkippedMove { of, refusal });
            }
            Some(record) if !record.milestone.scope.contains_key(id) => {}
            Some(record) if record.milestone.last_seq != *read_seq => {
                let refusal = match change {
                    MilestoneChange::TasksRemoved { .. } => TaskRefusal::RemovalPreviewInvalidated {
                        milestone: milestone.clone(),
                        reasons: vec![PreviewInvalidationReason::MilestoneChanged],
                    },
                    _ => TaskRefusal::Invalid { why: format!("milestone {milestone} changed after the close") },
                };
                skipped.push(SkippedMove { of, refusal });
            }
            Some(record) => {
                let event = keeper_event(milestone, now, change.clone());
                match milestone_record(Some(&record.milestone), event, view.upto + 1, record.pending.clone()) {
                    Ok(changed) => {
                        let key = milestone.key();
                        return Put { key_last: view.last_of(&key), key, payload: to_json(&changed) };
                    }
                    Err(refusal) => {
                        tracing::warn!(%milestone, %refusal, duplicate = %id, "a milestone change a close as a duplicate left is refused");
                        skipped.push(SkippedMove { of, refusal });
                    }
                }
            }
        }
    }
    let event = keeper_task_event(id, now, TaskChange::DuplicateSettled { skipped });
    let settled = Task::apply(Some(duplicate), &event).expect("a pending duplicate settles");
    task_put(view, event, settled)
}

/// Whether `task` already holds what `change` makes of it.
fn made(task: &Task, change: &TaskChange) -> bool {
    match change {
        TaskChange::DuplicateDepReplaced { from, .. } => {
            !task.deps.contains(&Dependency { kind: DepKind::Blocks, on: from.clone() })
        }
        TaskChange::DependencyRemoved { dep } => !task.deps.contains(dep),
        TaskChange::DependencyAdded { dep } => task.deps.contains(dep),
        _ => false,
    }
}

fn keeper_task_event(task: &TaskId, at: chrono::DateTime<Utc>, change: TaskChange) -> TaskEvent {
    TaskEvent { task: task.clone(), by: UserId::keeper(), at, fence: None, request: None, change }
}

fn task_put(view: &View, event: TaskEvent, task: Task) -> Put {
    let key = task.id.key();
    Put { key_last: view.last_of(&key), key, payload: to_json(&TaskRecord { event, task }) }
}

/// What reconciling writes next: oldest first, a milestone's pending changes or a duplicate's.
pub(super) fn next_of(view: &View) -> Option<MovedKey> {
    let milestone =
        view.milestones.values().filter_map(|r| r.pending.first().map(|p| (p.origin_seq, &r.milestone.id))).min();
    let duplicate = view.duplicates.first().map(|(seq, id)| (*seq, id));
    match (milestone, duplicate) {
        (Some((m, _)), Some((d, id))) if d < m => Some(MovedKey::Task(id.clone())),
        (Some((_, id)), _) => Some(MovedKey::Milestone(id.clone())),
        (None, Some((_, id))) => Some(MovedKey::Task(id.clone())),
        (None, None) => None,
    }
}
