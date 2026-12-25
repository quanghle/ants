//! Chat's task-board cursor: a full snapshot once and after reconnect, otherwise the changed task, board and queue
//! records alone. The revisions are the streams' info, not their subjects or their latest payloads.

use std::collections::{BTreeMap, BTreeSet};
use std::time::SystemTime;

use ants_client::requests::Position;
use ants_client::tasks::{self, KeyMessage};
use ants_daemon::records::direct_kv::{DirectKv, Entry};
use ants_daemon::tasks::Stores;
use ants_proto::{BOARDS_BUCKET, Board, BoardPrefix, JsDomain, TASK_QUEUE_BUCKET, TASKS_BUCKET, Task, TaskDue, TaskId};
use anyhow::{Context as _, Result};
use async_nats::jetstream::{self, ErrorCode, context::GetStreamError, context::GetStreamErrorKind};

use super::Read;
use crate::tui::board::Boards;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Revision {
    created: SystemTime,
    first: u64,
    last: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Revisions {
    tasks: Revision,
    boards: Revision,
    queue: Revision,
}

#[derive(Clone, Debug)]
pub(super) struct Cursor {
    revisions: Revisions,
    boards: BTreeSet<BoardPrefix>,
}

/// The cursor for the next poll and a snapshot or only the changed records; unchanged polls return no model read.
pub struct BoardRead {
    pub(super) cursor: Cursor,
    pub(super) change: Option<Read>,
}

/// Changed task, board and queue keys. A key with no value was deleted or cannot be read as its own entry.
#[derive(Debug, Default)]
pub struct BoardChanges {
    tasks: Vec<(String, Option<Task>)>,
    boards: Vec<(String, Option<Board>)>,
    queue: Vec<(String, Option<TaskDue>)>,
    queue_reset: bool,
}

impl BoardChanges {
    fn empty(&self) -> bool {
        self.tasks.is_empty() && self.boards.is_empty() && self.queue.is_empty() && !self.queue_reset
    }

    pub fn apply(self, boards: &mut Boards) {
        for (key, board) in self.boards {
            boards.boards.retain(|old| old.prefix.as_str() != key);
            if let Some(board) = board {
                boards.boards.push(board);
            } else if let Ok(prefix) = key.parse::<BoardPrefix>() {
                boards.set =
                    ants_proto::TaskSet::new(boards.set.tasks().filter(|task| task.id.board() != prefix).cloned());
            }
        }
        boards.boards.sort_by(|a, b| a.prefix.cmp(&b.prefix));
        for (key, task) in self.tasks {
            let Ok(id) = TaskId::from_key(&key) else { continue };
            if let Some(task) = task {
                boards.set.insert(task);
            } else if boards.set.get(&id).is_some() {
                boards.set = ants_proto::TaskSet::new(boards.set.tasks().filter(|task| task.id != id).cloned());
            }
        }
        if self.queue_reset {
            boards.queue.clear();
        }
        for (key, due) in self.queue {
            boards.queue.retain(|old| old.key() != key);
            if let Some(due) = due {
                boards.queue.push(due);
            }
        }
        boards.queue.sort_by(ants_proto::due_order);
    }
}

/// Whether `e` reports that one of the buckets does not exist; the legacy bus can have no task boards.
pub(super) fn missing(e: &anyhow::Error) -> bool {
    e.downcast_ref::<GetStreamError>().is_some_and(
        |e| matches!(e.kind(), GetStreamErrorKind::JetStream(e) if e.error_code() == ErrorCode::STREAM_NOT_FOUND),
    )
}

/// The three streams' revisions, in parallel, without asking for their subjects or values.
async fn revisions(js: &jetstream::Context) -> Result<Revisions> {
    let (tasks, boards, queue) =
        futures::try_join!(revision(js, TASKS_BUCKET), revision(js, BOARDS_BUCKET), revision(js, TASK_QUEUE_BUCKET))?;
    Ok(Revisions { tasks, boards, queue })
}

async fn revision(js: &jetstream::Context, bucket: &str) -> Result<Revision> {
    let stream = js.get_stream(ants_proto::subject::kv_stream(bucket)).await?;
    let info = stream.cached_info();
    Ok(Revision { created: info.created.into(), first: info.state.first_sequence, last: info.state.last_sequence })
}

/// The full snapshot or just the records stored since `cursor`. A recreated stream or a reconnect starts over.
pub(super) async fn read(
    js: jetstream::Context,
    domain: Option<JsDomain>,
    cursor: Option<Cursor>,
) -> Result<BoardRead> {
    let current = revisions(&js).await?;
    let stores = Stores::open(&js, domain.as_ref()).await?;
    let Some(old) = cursor.filter(|old| same_streams(&old.revisions, &current)) else {
        let (boards, read) = crate::tasks::read_all_with_queue(&stores).await?;
        let known = boards.iter().map(|board| board.prefix.clone()).collect();
        let cursor = Cursor { revisions: current, boards: known };
        let boards = Boards::new(boards, read.set, read.queue);
        return Ok(BoardRead { cursor, change: Some(Read::Boards(boards)) });
    };
    if old.revisions == current {
        return Ok(BoardRead { cursor: old, change: None });
    }
    let mut changes = BoardChanges::default();
    let mut new_board_tasks = Vec::new();
    let mut known = old.boards;
    if old.revisions.boards.last != current.boards.last {
        let records = entries(&stores.boards, old.revisions.boards, current.boards).await?;
        for (key, message) in latest(records) {
            let board = tasks::board_of(&key, message.value.as_deref());
            if let Some(board) = &board {
                if known.insert(board.prefix.clone()) {
                    let read = stores.board_tasks(&board.prefix).await?;
                    new_board_tasks.extend(read.tasks.into_iter().map(|s| (s.task.id.key(), Some(s.task))));
                }
            } else if let Ok(prefix) = key.parse::<BoardPrefix>() {
                known.remove(&prefix);
            }
            changes.boards.push((key, board));
        }
    }
    if old.revisions.tasks.last != current.tasks.last {
        let records = entries(&stores.tasks, old.revisions.tasks, current.tasks).await?;
        for (key, message) in latest(records) {
            let Ok(id) = TaskId::from_key(&key) else {
                if !tasks::is_milestone_key(&key) {
                    tracing::warn!(key, "reading a changed task key that is not a task id");
                }
                continue;
            };
            if !known.contains(&id.board()) {
                continue;
            }
            let task = match tasks::read_record(&message) {
                Ok(record) => Some(record.task),
                Err(e) => {
                    tracing::warn!(key, error = %e, "reading a changed task");
                    None
                }
            };
            changes.tasks.push((key, task));
        }
    }
    // The per-board snapshot may have seen a record newer than the bounded global read's revision.
    changes.tasks.extend(new_board_tasks);
    if old.revisions.queue.last != current.queue.last {
        if current.queue.first > old.revisions.queue.last.saturating_add(1) {
            // A bounded queue history can discard earlier entries; its current latest keys still form a full snapshot.
            let queue = stores.all_due().await?;
            changes.queue = queue.into_iter().map(|due| (due.key(), Some(due))).collect();
            changes.queue_reset = true;
        } else {
            let records = entries(&stores.queue, old.revisions.queue, current.queue).await?;
            let mut changed = BTreeMap::new();
            let mut puts = Vec::new();
            for (key, message) in latest(records) {
                if message.value.is_some() {
                    puts.push(message);
                } else {
                    changed.insert(key, None);
                }
            }
            let (due, unreadable) = tasks::due_snapshot(puts);
            anyhow::ensure!(unreadable.is_empty(), "unreadable changed task queue records: {}", unreadable.join(", "));
            for due in due {
                changed.insert(due.key(), Some(due));
            }
            changes.queue.extend(changed);
        }
    }
    let cursor = Cursor { revisions: current, boards: known };
    let change = (!changes.empty()).then_some(Read::BoardChanges(changes));
    Ok(BoardRead { cursor, change })
}

fn same_streams(old: &Revisions, current: &Revisions) -> bool {
    old.tasks.created == current.tasks.created
        && old.boards.created == current.boards.created
        && old.queue.created == current.queue.created
        && old.tasks.last <= current.tasks.last
        && old.boards.last <= current.boards.last
        && old.queue.last <= current.queue.last
        && current.tasks.first <= old.tasks.last.saturating_add(1)
        && current.boards.first <= old.boards.last.saturating_add(1)
}

/// The writer's records in a bounded window, past relays, oldest first.
async fn entries(kv: &DirectKv, old: Revision, current: Revision) -> Result<Vec<KeyMessage>> {
    let mut messages = Vec::new();
    kv.each_through(">", Position::from_seq(old.last.saturating_add(1)), Some(current.last), |entry| {
        if let Entry::Put { seq, key, value, .. } = entry {
            messages.push(KeyMessage { seq, key, value });
        }
    })
    .await
    .context("reading changed task-board records")?;
    Ok(messages)
}

fn latest(messages: Vec<KeyMessage>) -> BTreeMap<String, KeyMessage> {
    messages.into_iter().map(|message| (message.key.clone(), message)).collect()
}

#[cfg(test)]
mod tests;
