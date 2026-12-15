//! The blocked work of the boards read from the stores, derived as every client derives it
//! ([`ants_client::blockers`]), for the CLI's views and the MCP `task` tool: the histories of the tasks in a wait
//! cycle, the queue entries of the ants holding the tasks and the team directory read here, a read that fails an
//! unknown detector. Focused on one task, only the reads that could name it are made: the histories of the cycles
//! through it and the queues of the ants holding it.

use std::collections::{BTreeMap, BTreeSet};

use ants_client::blockers::{self, Blockers, Clock, Forge, Sources};
use ants_client::tasks::StoredTask;
use ants_proto::{Assignee, Board, ColonyEntry, TaskId, TaskRefusal, TaskSet, TeamDirectory, UserId};
use chrono::Utc;

use super::Stores;

/// How many holders' queues are read at once.
const HOLDER_READS: usize = 8;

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
    blockers::derive(&Sources {
        boards: read.boards,
        set: read.set,
        unreadable_boards: &unreadable_boards,
        histories: &histories,
        directory: directory.as_ref(),
        colony: read.colony,
        queue: &queue,
        failed_holders: &failed_holders,
        forge: read.forge,
        now,
        clock,
    })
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
