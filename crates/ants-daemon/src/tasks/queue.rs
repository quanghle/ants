//! What is due to whom, and what each ant holds ([`TASK_QUEUE_BUCKET`]), as the keeper keeps it from the task log: for
//! each task, the entry it should have ([`due`]), put where it lacks it and deleted where it should have none, for the
//! tasks a change touched ([`sync`]) or for every task, on start and when repairing ([`rebuild`]).
//!
//! A task has one entry at most. A task with a live attempt is under the attempt's ant: due to it when the attempt's
//! wait fired, else held by it, parked while a wait of the attempt is armed and running otherwise. A task with none is
//! due, when it is ready ([`TaskSet::why`]), to the ant or human assigned, or to the pool of the team assigned, or of
//! its board's team when it is assigned to none.

use std::collections::{BTreeMap, BTreeSet, HashMap};

#[cfg(doc)]
use ants_proto::TASK_QUEUE_BUCKET;
use ants_proto::{Assignee, BoardPrefix, DueReason, Task, TaskDue, TaskId, TaskSet, UserId, WaitSpec};
use anyhow::Result;
use chrono::{DateTime, Utc};

use super::Stores;

/// The entry `task` should have in the queue at `now`, with the tasks of `set`, its board's team `team` (None for a
/// board not found): None when it is due to no one and held by none. Its `since` is `now`.
pub(super) fn due(set: &TaskSet, task: &Task, team: Option<&UserId>, now: DateTime<Utc>) -> Option<TaskDue> {
    let entry = |holder: Assignee, reason: DueReason| TaskDue {
        task: task.id.clone(),
        thread: task.thread_for(&holder).cloned(),
        holder,
        reason,
        priority: task.priority,
        created_at: task.created_at,
        area: task.area.clone(),
        since: now,
        fence: None,
        wait: None,
    };
    if let Some(attempt) = task.live_attempt() {
        let wait = task.wait.as_ref().filter(|w| w.fence == attempt.fence);
        let reason = match wait {
            Some(w) if w.is_armed() => DueReason::Parked,
            Some(_) => DueReason::WaitFired,
            None => DueReason::Running,
        };
        let spec = wait.map(|w| WaitSpec { kind: w.kind, on: w.on.clone(), deadline: w.deadline });
        let held = entry(Assignee::Ant { ant: attempt.ant.clone() }, reason);
        return Some(TaskDue { thread: Some(attempt.thread.clone()), fence: Some(attempt.fence), wait: spec, ..held });
    }
    if !set.is_ready(task, now) {
        return None;
    }
    Some(match &task.assignee {
        Some(holder @ (Assignee::Ant { .. } | Assignee::Human { .. })) => entry(holder.clone(), DueReason::Ready),
        Some(team @ Assignee::Team { .. }) => entry(team.clone(), DueReason::Pool),
        None => entry(Assignee::Team { team: team?.clone() }, DueReason::Pool),
    })
}

/// The teams of the boards, read once each.
#[derive(Default)]
struct Teams(HashMap<BoardPrefix, Option<UserId>>);

impl Teams {
    async fn of(&mut self, stores: &Stores, board: BoardPrefix) -> Result<Option<UserId>> {
        if let Some(team) = self.0.get(&board) {
            return Ok(team.clone());
        }
        let team = stores.board(&board).await?.map(|b| b.team);
        if team.is_none() {
            tracing::warn!(%board, "no board for tasks on it: their pool entries wait for it");
        }
        self.0.insert(board, team.clone());
        Ok(team)
    }
}

/// Put and delete the entries of the queue of the tasks `touched` so that each has the one it should have at `now`:
/// how many entries were put or deleted.
pub(super) async fn sync(
    stores: &Stores,
    set: &TaskSet,
    touched: &BTreeSet<TaskId>,
    now: DateTime<Utc>,
) -> Result<usize> {
    let mut teams = Teams::default();
    let mut written = 0;
    for id in touched {
        let mut have = BTreeMap::new();
        stores
            .queue
            .scan(&format!("*.{}", id.key()), |key, value| {
                have.insert(key.to_owned(), serde_json::from_slice::<TaskDue>(value).ok());
            })
            .await?;
        let should = match set.get(id) {
            Some(task) => due(set, task, teams.of(stores, id.board()).await?.as_ref(), now),
            None => None,
        };
        written += write(stores, have, should.into_iter().collect()).await?;
    }
    Ok(written)
}

/// Put and delete the entries of the whole queue so that every task of `set` has the one it should have at `now`, and
/// no entry is left of a task it does not hold: how many entries were put or deleted.
pub(super) async fn rebuild(stores: &Stores, set: &TaskSet, now: DateTime<Utc>) -> Result<usize> {
    let mut have = BTreeMap::new();
    stores
        .queue
        .scan(">", |key, value| {
            have.insert(key.to_owned(), serde_json::from_slice::<TaskDue>(value).ok());
        })
        .await?;
    let mut teams = Teams::default();
    let mut should = Vec::new();
    for task in set.tasks() {
        should.extend(due(set, task, teams.of(stores, task.id.board()).await?.as_ref(), now));
    }
    write(stores, have, should).await
}

/// Make the queue hold `should` where it holds `have`, each entry by its key: an entry left as it is when it holds the
/// same but for `since`, which an entry due for the same reason keeps; every other entry of `have` deleted.
async fn write(stores: &Stores, mut have: BTreeMap<String, Option<TaskDue>>, should: Vec<TaskDue>) -> Result<usize> {
    let mut written = 0;
    for mut entry in should {
        let key = entry.key();
        if let Some(Some(old)) = have.remove(&key)
            && old.check_key(&key).is_ok()
            && old.reason == entry.reason
        {
            entry.since = old.since;
            if old == entry {
                continue;
            }
        }
        stores.queue.put(&key, serde_json::to_vec(&entry)?).await?;
        written += 1;
    }
    for key in have.into_keys() {
        stores.queue.delete(&key).await?;
        written += 1;
    }
    Ok(written)
}
