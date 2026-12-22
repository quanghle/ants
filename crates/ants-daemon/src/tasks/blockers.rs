//! The blocked work of the boards read from the stores, derived as every client derives it
//! ([`ants_client::blockers`]), for the CLI's views and the MCP `task` tool: the histories of the tasks in a wait
//! cycle, the queue entries of the ants holding the tasks and the team directory read here, a read that fails an
//! unknown detector. Focused on one task, only the reads that could name it are made: the histories of the cycles
//! through it and the queues of the ants holding it.

use std::collections::{BTreeMap, BTreeSet};

use ants_client::blockers::{
    self, BlockerKind, Blockers, Clock, FocusPolicy, Forge, Sources, UnknownDetector, UnknownReason,
};
use ants_client::tasks::StoredTask;
use ants_proto::{
    Assignee, Board, ColonyEntry, FOCUS_KEY, FocusRecord, MilestoneId, MilestoneRecord, ReviewBlocker, TaskId,
    TaskReadOp, TaskReadOutcome, TaskRefusal, TaskSet, TeamDirectory, UserId,
};
use anyhow::{Context as _, Result};
use chrono::Utc;

use super::Stores;
use super::keeper::{Keeping, read_of};

/// How many holders' queues are read at once.
const HOLDER_READS: usize = 8;

/// The latest linked result URLs, bounded as the signer's read accepts them.
pub(crate) fn result_urls(set: &TaskSet) -> Vec<String> {
    set.result_urls()
}

/// The forge evidence read directly by a human's CLI, which may read the bus state.
pub async fn forge(stores: &Stores, urls: &[String]) -> Forge {
    match super::keeper::forge::stacks::read(&stores.tasks, urls).await {
        Ok(evidence) => Forge::State(evidence),
        Err(error) => Forge::Unreadable(format!("{error:#}")),
    }
}

/// An ant asks the signer for just the safe parent/conflict fields, never reading the forge state itself.
pub(crate) async fn stacks(keeping: &Keeping, by: &UserId, urls: Vec<String>) -> Forge {
    if urls.is_empty() {
        return Forge::None;
    }
    let truncated = urls.len() > 256;
    let urls = urls.into_iter().take(256).collect();
    match keeping.read(&read_of(by, TaskReadOp::ResultStacks { urls })).await {
        Ok(Some(TaskReadOutcome::ResultStacks(mut evidence))) => {
            if truncated {
                evidence.unknown = Some("more than 256 result pull requests; stack evidence is incomplete".to_owned());
            }
            Forge::State(*evidence)
        }
        Ok(Some(TaskReadOutcome::Denied(denial))) => Forge::Unreadable(denial.to_string()),
        Ok(Some(_)) => Forge::Unreadable("the keeper returned another read".to_owned()),
        Ok(None) => Forge::Unreadable("no keeper answered the stack read".to_owned()),
        Err(error) => Forge::Unreadable(format!("{error:#}")),
    }
}

/// What was read of the boards, and the colony's entries and forge state read by the caller.
pub struct Read<'a> {
    pub boards: &'a [Board],
    /// Every task read, of every board, with the stream sequence of its last record.
    pub tasks: &'a [StoredTask],
    pub set: &'a TaskSet,
    /// Why the last records of other keys could not be read.
    pub unreadable: &'a [TaskRefusal],
    /// None when the colony could not be read.
    pub colony: Option<&'a [ColonyEntry]>,
    pub forge: Forge,
    pub reviews: Option<Vec<ReviewBlocker>>,
}

/// The blocked work `read` shows, every blocker with no `focus`, else at least those naming task `focus`. Elapsed times
/// are by the server's clock, else by this machine's.
pub async fn derive(stores: &Stores, read: Read<'_>, focus: Option<&TaskId>) -> Blockers {
    let (now, clock) = match stores.server_now().await {
        Ok(now) => (now, Clock::Server),
        Err(_) => (Utc::now(), Clock::Local),
    };
    let mut unreadable_boards = Vec::new();
    for refusal in read.unreadable {
        if let TaskRefusal::Unreadable { key, .. } = refusal
            && let Some(Ok(board)) = key.split('.').next().map(str::parse)
        {
            unreadable_boards.push((board, refusal.to_string()));
        }
    }
    let cycle_tasks: BTreeSet<TaskId> = match focus {
        None => blockers::cycle_tasks(read.set, now),
        Some(focus) => read.set.wait_cycles(now).into_iter().filter(|c| c.contains(focus)).flatten().collect(),
    };
    let mut histories = BTreeMap::new();
    for id in cycle_tasks {
        let Some(stored) = read.tasks.iter().find(|s| s.task.id == id) else { continue };
        if let Ok(Some(history)) = stores.cycle_history(stored).await {
            histories.insert(id, history.events);
        }
    }
    let directory = directory(stores).await;
    let holders = match focus {
        None => blockers::holders(read.set),
        Some(focus) => holders_of(read.set, focus),
    };
    let (queue, failed_holders) = queues(stores, holders).await;
    let policy = policy(stores).await;
    blockers::derive(&Sources {
        boards: read.boards,
        set: read.set,
        unreadable_boards: &unreadable_boards,
        histories: &histories,
        directory: directory.as_ref(),
        colony: read.colony,
        queue: &queue,
        failed_holders: &failed_holders,
        policy: policy.as_ref().ok(),
        policy_error: policy.as_ref().err().map(String::as_str),
        forge: read.forge,
        reviews: read.reviews.as_deref(),
        now,
        clock,
    })
}

/// The keeper's public assessment, never private forge rights on the caller.
pub async fn reviews(
    keeping: &super::keeper::Keeping,
    by: &UserId,
    board: Option<&ants_proto::BoardPrefix>,
    task: Option<&TaskId>,
) -> Result<Vec<ReviewBlocker>> {
    let op = ants_proto::TaskReadOp::ReviewBlockers { board: board.cloned(), task: task.cloned() };
    let request = super::keeper::read_of(by, op);
    match keeping.read(&request).await? {
        Some(ants_proto::TaskReadOutcome::ReviewBlockers { reviews }) => Ok(reviews),
        Some(ants_proto::TaskReadOutcome::Denied(denial)) => anyhow::bail!("{denial}"),
        Some(_) => anyhow::bail!("the keeper answered another read"),
        None => anyhow::bail!("no keeper answered in time"),
    }
}

/// A failed public projection is unknown, not an empty result.
pub fn review_unknown(board: Option<&ants_proto::BoardPrefix>, error: &str) -> UnknownDetector {
    UnknownDetector {
        kind: BlockerKind::MissingReview,
        reason: UnknownReason::SourceReadFailed,
        board: board.cloned(),
        detail: format!("the keeper's missing-review evidence could not be read: {error}"),
    }
}

/// The milestones and focus from their latest records, as dispatch reads them.
pub async fn policy(stores: &Stores) -> Result<FocusPolicy, String> {
    let read = stores.tasks.lasts("_m.>").await.map_err(|e| format!("{e:#}"))?;
    let mut policy = FocusPolicy::default();
    for message in read.messages {
        let Some(value) = message.value else { return Err(format!("{} was deleted", message.key)) };
        if message.key == FOCUS_KEY {
            policy.focus = FocusRecord::read(&value, message.seq).map_err(|e| format!("{}: {e}", message.key))?.table;
        } else {
            let id = MilestoneId::from_key(&message.key).map_err(|e| format!("{}: {e}", message.key))?;
            let record =
                MilestoneRecord::read(&value, &id, message.seq).map_err(|e| format!("{}: {e}", message.key))?;
            policy.milestones.push(record.milestone);
        }
    }
    Ok(policy)
}

/// The tasks of every board for cross-board focus relationships; failures are never treated as empty.
pub async fn all_tasks(stores: &Stores) -> Result<TaskSet, String> {
    let read =
        stores.tasks.lasts(">").await.context("reading all tasks for focus holds").map_err(|e| format!("{e:#}"))?;
    let read = ants_client::tasks::board_tasks_of(read.messages);
    if let Some(refusal) = read.unreadable.first() {
        return Err(refusal.to_string());
    }
    Ok(TaskSet::new(read.tasks.into_iter().map(|s| s.task)))
}

/// The team directory, an empty one where none was made; None when it could not be read.
async fn directory(stores: &Stores) -> Option<TeamDirectory> {
    match crate::teams::read(&stores.teams).await {
        Ok(None) => Some(TeamDirectory::default()),
        Ok(Some(read)) => read.directory.ok(),
        Err(_) => None,
    }
}

/// The ants holding open task `id`: its assignee and the ant of its live attempt.
fn holders_of(set: &TaskSet, id: &TaskId) -> BTreeSet<UserId> {
    let mut ants = BTreeSet::new();
    let Some(task) = set.get(id).filter(|t| !t.state.is_closed()) else { return ants };
    if let Some(Assignee::Ant { ant }) = &task.assignee {
        ants.insert(ant.clone());
    }
    ants.extend(task.live_attempt().map(|a| a.ant.clone()));
    ants
}

/// The queue entries of `holders`, and the holders whose entries could not be read.
async fn queues(stores: &Stores, holders: BTreeSet<UserId>) -> (Vec<ants_proto::TaskDue>, BTreeSet<UserId>) {
    use futures::StreamExt as _;
    let read: Vec<_> = futures::stream::iter(holders)
        .map(|holder| async move {
            let due = stores.due_checked(&holder).await;
            (holder, due)
        })
        .buffered(HOLDER_READS)
        .collect()
        .await;
    let (mut queue, mut failed) = (Vec::new(), BTreeSet::new());
    for (holder, due) in read {
        match due {
            Ok(due) => queue.extend(due),
            Err(_) => {
                failed.insert(holder);
            }
        }
    }
    (queue, failed)
}

#[cfg(test)]
mod tests;
