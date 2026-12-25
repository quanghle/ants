//! What is due to whom, and what each ant holds ([`TASK_QUEUE_BUCKET`]), as the keeper keeps it from the task log: for
//! each task, the entry it should have ([`due`]), put where it lacks it and deleted where it should have none, for the
//! tasks a change touched ([`sync`]) or for every task, on start and when repairing ([`rebuild`]).
//!
//! A task has one entry at most. A task with a live attempt is under the attempt's ant: due to it when the attempt's
//! wait fired, else held by it, parked while a wait of the attempt is armed and running otherwise, a paused board
//! changing none of it, as attempts already live go on, and no focus or milestone changing any of it either. A task
//! with none is due, when it is ready ([`TaskSet::why`], so out of triage), its board not paused and the milestone
//! policy holds it not ([`MilestonePolicy::evaluate`]), to the ant or human assigned, or to the pool of the team
//! assigned, or of its board's team when it is assigned to none, at the rank the policy gives it
//! ([`TaskDue::dispatch_rank`]). A task the policy holds has no entry, so its clocks do not run; each entry names the
//! sequence of the last record that could have changed the policy's answer for it ([`TaskDue::focus_seq`],
//! [`MilestonePolicy::policy_seq`]), and an entry found at another keeps no clock, so a hold lifted restarts them,
//! even when the entry was left in place while held (`docs/spec/tasks.md`, A hold is no stall).

use std::collections::{BTreeMap, BTreeSet, HashMap};

#[cfg(doc)]
use ants_proto::TASK_QUEUE_BUCKET;
use ants_proto::{
    Assignee, BoardPrefix, DueReason, MilestonePolicy, ScheduleDecision, Task, TaskDue, TaskId, TaskSet, UserId,
    WaitSpec, due_order,
};
use anyhow::Result;
use chrono::{DateTime, Utc};

use super::Stores;

/// What the queue takes of a task's board: its team, whose pool gets its unassigned tasks, and whether it is paused.
#[derive(Debug, Clone, Default)]
pub(super) struct OfBoard {
    /// None for a board not found.
    pub team: Option<UserId>,
    pub paused: bool,
}

/// The entry `task` should have in the queue at `now`, with the tasks of `set`, the milestone policy `policy` over them,
/// and its board as `board` says: None when it is due to no one and held by none. Its `since` is `now`.
pub(super) fn due(
    set: &TaskSet,
    policy: &MilestonePolicy<'_>,
    task: &Task,
    board: &OfBoard,
    now: DateTime<Utc>,
) -> Option<TaskDue> {
    if task.live_attempt().is_some() {
        return candidate(task, board, now);
    }
    if !set.is_ready(task, now) {
        return None;
    }
    let entry = candidate(task, board, now)?;
    match policy.evaluate(task) {
        ScheduleDecision::Held(_) => None,
        ScheduleDecision::Eligible { rank } => {
            Some(TaskDue { dispatch_rank: rank.as_u8(), focus_seq: policy.policy_seq(task), ..entry })
        }
    }
}

/// The shape of a row that can represent this task. Dependencies are checked by the keeper before publishing it.
pub(super) fn candidate(task: &Task, board: &OfBoard, now: DateTime<Utc>) -> Option<TaskDue> {
    let entry = |holder: Assignee, reason: DueReason| TaskDue {
        task: task.id.clone(),
        thread: task.thread_for(&holder).cloned(),
        holder,
        reason,
        priority: task.priority,
        created_at: task.created_at,
        kind: task.kind,
        area: task.area.clone(),
        since: now,
        fence: None,
        wait: None,
        dispatch_rank: 0,
        focus_seq: 0,
    };
    if let Some(attempt) = task.live_attempt() {
        let wait = task.wait.as_ref().filter(|w| w.fence == attempt.fence);
        let reason = match wait {
            Some(w) if w.is_armed() => DueReason::Parked,
            Some(_) => DueReason::WaitFired,
            None => DueReason::Running,
        };
        let spec = wait.map(|w| WaitSpec {
            kind: w.kind,
            on: w.on.clone(),
            deadline: w.deadline,
            review_target: w.review_target.clone(),
        });
        let held = entry(Assignee::Ant { ant: attempt.ant.clone() }, reason);
        return Some(TaskDue { thread: Some(attempt.thread.clone()), fence: Some(attempt.fence), wait: spec, ..held });
    }
    let open = task.state == ants_proto::TaskState::Open
        || (task.state == ants_proto::TaskState::Deferred && task.defer_until.is_none_or(|until| until <= now));
    if board.paused || !open || task.in_triage() {
        return None;
    }
    Some(match &task.assignee {
        Some(holder @ (Assignee::Ant { .. } | Assignee::Human { .. })) => entry(holder.clone(), DueReason::Ready),
        Some(team @ Assignee::Team { .. }) => entry(team.clone(), DueReason::Pool),
        None => entry(Assignee::Team { team: board.team.clone()? }, DueReason::Pool),
    })
}

/// The boards of the tasks, read once each per write of the queue.
#[derive(Default)]
struct Boards(HashMap<BoardPrefix, OfBoard>);

impl Boards {
    async fn of(&mut self, stores: &Stores, prefix: BoardPrefix) -> Result<OfBoard> {
        if let Some(board) = self.0.get(&prefix) {
            return Ok(board.clone());
        }
        let board = stores.board(&prefix).await?;
        if board.is_none() {
            tracing::warn!(board = %prefix, "no board for tasks on it: their pool entries wait for it");
        }
        let board =
            OfBoard { team: board.as_ref().map(|b| b.team.clone()), paused: board.is_some_and(|b| b.paused.is_some()) };
        self.0.insert(prefix, board.clone());
        Ok(board)
    }
}

/// Put and delete the entries of the queue of the tasks `touched` so that each has the one it should have at `now`:
/// how many entries were put or deleted. Every entry is read and decided before the first is written, so the change's
/// entries are written together, in the order [`write()`] puts them.
pub(super) async fn sync(
    stores: &Stores,
    set: &TaskSet,
    policy: &MilestonePolicy<'_>,
    touched: &BTreeSet<TaskId>,
    now: DateTime<Utc>,
) -> Result<usize> {
    let mut boards = Boards::default();
    let mut have = BTreeMap::new();
    let mut should = Vec::new();
    for id in touched {
        stores
            .queue
            .scan(&format!("*.{}", id.key()), |key, value| {
                have.insert(key.to_owned(), serde_json::from_slice::<TaskDue>(value).ok());
            })
            .await?;
        if let Some(task) = set.get(id) {
            should.extend(due(set, policy, task, &boards.of(stores, id.board()).await?, now));
        }
    }
    write(stores, have, should).await
}

/// Put and delete the entries of the whole queue so that every task of `set` has the one it should have at `now`, and
/// no entry is left of a task it does not hold: how many entries were put or deleted.
pub(super) async fn rebuild(
    stores: &Stores,
    set: &TaskSet,
    policy: &MilestonePolicy<'_>,
    now: DateTime<Utc>,
) -> Result<usize> {
    let mut have = BTreeMap::new();
    stores
        .queue
        .scan(">", |key, value| {
            have.insert(key.to_owned(), serde_json::from_slice::<TaskDue>(value).ok());
        })
        .await?;
    let mut boards = Boards::default();
    let mut should = Vec::new();
    for task in set.tasks() {
        should.extend(due(set, policy, task, &boards.of(stores, task.id.board()).await?, now));
    }
    write(stores, have, should).await
}

/// Make the queue hold `should` where it holds `have`, each entry by its key: an entry left as it is when it holds the
/// same but for `since`, which an entry due for the same reason, projected at the same policy sequence, keeps; every
/// other entry of `have` deleted. Each write signals the dispatchers following its holder, so the writes go in an order
/// where one reading the queue between two of them starts none ranked below one not written yet (`docs/spec/tasks.md`,
/// Starting work with a focus): first the deletes of entries waiting to start (ready or pool), which free no slot, then
/// the puts in the order a dispatcher takes entries up ([`plan_order`]), and last the deletes of the other entries,
/// which may free a slot.
async fn write(
    stores: &Stores,
    mut have: BTreeMap<String, Option<TaskDue>>,
    mut should: Vec<TaskDue>,
) -> Result<usize> {
    let mut puts = Vec::new();
    for entry in &mut should {
        let key = entry.key();
        if let Some(Some(old)) = have.remove(&key)
            && old.check_key(&key).is_ok()
            && old.reason == entry.reason
            && old.focus_seq == entry.focus_seq
        {
            entry.since = old.since;
            if old == *entry {
                continue;
            }
        }
        puts.push(&*entry);
    }
    puts.sort_by(|a, b| plan_order(a, b));
    let (waiting, holding): (Vec<_>, Vec<_>) = have
        .into_iter()
        .partition(|(_, old)| old.as_ref().is_some_and(|d| matches!(d.reason, DueReason::Ready | DueReason::Pool)));
    let mut written = 0;
    for (key, _) in waiting {
        stores.queue.delete(&key).await?;
        written += 1;
    }
    for entry in puts {
        stores.queue.put(&entry.key(), serde_json::to_vec(entry)?).await?;
        written += 1;
    }
    for (key, _) in holding {
        stores.queue.delete(&key).await?;
        written += 1;
    }
    Ok(written)
}

/// The order a dispatcher takes entries up ([`super::dispatch::next`]): fired waits, then reviews ready for an ant,
/// then the rest, each in [`due_order`].
fn plan_order(a: &TaskDue, b: &TaskDue) -> std::cmp::Ordering {
    let review = |d: &TaskDue| !(d.reason == DueReason::Ready && d.is_review());
    let fired = |d: &TaskDue| d.reason != DueReason::WaitFired;
    (fired(a), review(a)).cmp(&(fired(b), review(b))).then_with(|| due_order(a, b))
}
