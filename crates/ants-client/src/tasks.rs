//! The tasks as every reader takes them from the stores, with no I/O: a task's record and history from the messages of
//! its key in [`TASKS_BUCKET`] ([`history_of`]), a board's tasks from the last message of each key
//! ([`board_tasks_of`]), the boards of [`BOARDS_BUCKET`] ([`boards_of`]) and what is due to a holder in
//! [`TASK_QUEUE_BUCKET`], with what each ant holds ([`due_of`]); and how a task stands with the trail rule, as every
//! client says it ([`trail_text`], [`trail_mark`], [`trail_gate`]). The reads themselves are [`crate::client::Client`]'s for a human, and the
//! daemon's (`ants_daemon::tasks`) for an ant, the CLI and `ants signer`, both by batched direct gets naming no
//! subject, skipping the messages a stream relayed.

use ants_proto::{
    Attempt, AttemptTrails, Board, Task, TaskDue, TaskEvent, TaskId, TaskRecord, TaskRefusal, TrailExemption, due_order,
};
#[cfg(doc)]
use ants_proto::{BOARDS_BUCKET, TASK_QUEUE_BUCKET, TASKS_BUCKET};
use serde::{Deserialize, Serialize};

/// A message a writer put under a key of a bucket, read back: its stream sequence, its key, and its value, None for a
/// delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyMessage {
    pub seq: u64,
    pub key: String,
    pub value: Option<Vec<u8>>,
}

/// A task as its key's last record holds it, with the stream sequence of that record, which a change asked for
/// expects ([`ants_proto::TaskRequest::last`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredTask {
    pub task: ants_proto::Task,
    pub last: u64,
}

/// A task with every event of its log, each with the stream sequence of its record, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskHistory {
    pub task: ants_proto::Task,
    pub last: u64,
    pub events: Vec<(u64, TaskEvent)>,
}

/// The tasks of a board, by id, and why the last record of any other key under it cannot be read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardTasks {
    pub tasks: Vec<StoredTask>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreadable: Vec<TaskRefusal>,
}

/// The history of the task whose key's messages are `messages`, oldest first: None when it has none. Refused as
/// [`TaskRefusal::Unreadable`] when its last record cannot be read; an earlier record that cannot be read is left out
/// of the history.
pub fn history_of(
    id: &TaskId,
    messages: impl IntoIterator<Item = KeyMessage>,
) -> Result<Option<TaskHistory>, TaskRefusal> {
    read_history(id, messages, false)
}

/// Read an evidence source from all records of the key, oldest first. Return None if the source moved past the
/// snapshot, is missing, or cannot be replayed to it. The first unreadable record takes precedence over any
/// replay or snapshot mismatch.
pub fn cycle_history_of(
    snapshot: &StoredTask,
    messages: impl IntoIterator<Item = KeyMessage>,
) -> Result<Option<TaskHistory>, TaskRefusal> {
    Ok(read_history(&snapshot.task.id, messages, true)?
        .filter(|history| history.last == snapshot.last && history.task == snapshot.task))
}

fn read_history(
    id: &TaskId,
    messages: impl IntoIterator<Item = KeyMessage>,
    require_all: bool,
) -> Result<Option<TaskHistory>, TaskRefusal> {
    let key = id.key();
    let mut events = Vec::new();
    let mut last: Option<Result<StoredTask, TaskRefusal>> = None;
    let mut replay_matches = true;
    for message in messages.into_iter().filter(|m| m.key == key) {
        last = Some(match read_record(&message) {
            Ok(record) => {
                if require_all && replay_matches {
                    let prev = last.as_ref().and_then(|read| read.as_ref().ok());
                    replay_matches = prev.is_none_or(|prev| prev.last < message.seq)
                        && record.matches_replay(message.seq, prev.map(|prev| &prev.task));
                }
                if replay_matches {
                    events.push((message.seq, record.event));
                }
                Ok(StoredTask { task: record.task, last: message.seq })
            }
            Err(refusal) if require_all => return Err(refusal),
            Err(refusal) => Err(refusal),
        });
    }
    if !replay_matches {
        return Ok(None);
    }
    let Some(last) = last else { return Ok(None) };
    let StoredTask { task, last } = last?;
    Ok(Some(TaskHistory { task, last, events }))
}

/// The tasks the last messages of their keys hold, `messages` holding at least those, oldest first, in the id order.
pub fn board_tasks_of(messages: impl IntoIterator<Item = KeyMessage>) -> BoardTasks {
    let mut last = std::collections::BTreeMap::new();
    for message in messages {
        last.insert(message.key.clone(), message);
    }
    let mut read = BoardTasks::default();
    for message in last.values() {
        match read_record(message) {
            Ok(record) => read.tasks.push(StoredTask { task: record.task, last: message.seq }),
            Err(refusal) => read.unreadable.push(refusal),
        }
    }
    read.tasks.sort_by(|a, b| a.task.id.cmp(&b.task.id));
    read
}

/// The record `message` holds, settled ([`TaskRecord::read`]).
pub fn read_record(message: &KeyMessage) -> Result<TaskRecord, TaskRefusal> {
    let Some(value) = &message.value else {
        return Err(TaskRefusal::Unreadable { key: message.key.clone(), why: "deleted".to_owned() });
    };
    TaskRecord::read(value, &message.key, message.seq)
}

/// The boards the last messages of their keys hold, by prefix: a board deleted, or breaking the rules, left out.
pub fn boards_of(messages: impl IntoIterator<Item = KeyMessage>) -> Vec<Board> {
    let mut last = std::collections::BTreeMap::new();
    for message in messages {
        last.insert(message.key.clone(), message.value);
    }
    last.into_iter().filter_map(|(key, value)| board_of(&key, value.as_deref())).collect()
}

/// The board `value`, the entry of key `key`: None for none, or one breaking the rules.
pub fn board_of(key: &str, value: Option<&[u8]>) -> Option<Board> {
    let board = serde_json::from_slice::<Board>(value?).ok()?;
    board.check(key).is_ok().then_some(board)
}

/// What is due and what is held, as the last messages of the keys of [`TASK_QUEUE_BUCKET`] in `messages` hold it, in
/// the order a daemon takes it up ([`due_order`]): what is due first, what is held ([`TaskDue::is_due`] false) after;
/// an entry deleted, or not of its own key, left out.
pub fn due_of(messages: impl IntoIterator<Item = KeyMessage>) -> Vec<TaskDue> {
    due_snapshot(messages).0
}

/// The queue's entries and the keys whose latest live values could not be read.
pub fn due_snapshot(messages: impl IntoIterator<Item = KeyMessage>) -> (Vec<TaskDue>, Vec<String>) {
    let mut last = std::collections::BTreeMap::new();
    for message in messages {
        last.insert(message.key.clone(), message.value);
    }
    let mut due = Vec::new();
    let mut unreadable = Vec::new();
    for (key, value) in last {
        let Some(value) = value else { continue };
        match serde_json::from_slice::<TaskDue>(&value) {
            Ok(entry) if entry.check_key(&key).is_ok() => due.push(entry),
            _ => unreadable.push(key),
        }
    }
    due.sort_by(due_order);
    (due, unreadable)
}

/// How `attempt` stands with the trail rule, as `task show` says it: `trail required; trail runs: RUN, …`, `trail
/// optional (exempt by the colony); no trail run yet`, or the reason it gave for none, `no trail (untrusted task):
/// REASON` when the task was of untrusted origin.
pub fn trail_text(attempt: &Attempt) -> String {
    let runs = attempt.trail_runs.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
    let rule = match attempt.trails {
        AttemptTrails::Required => "trail required".to_owned(),
        AttemptTrails::Exempt { by } => format!("trail optional (exempt by the {})", by.as_str()),
    };
    match (&attempt.no_trail, runs.is_empty()) {
        (_, false) => format!("{rule}; trail runs: {runs}"),
        (Some(skip), true) if skip.untrusted => format!("{rule}; no trail (untrusted task): {}", skip.reason),
        (Some(skip), true) => format!("{rule}; no trail: {}", skip.reason),
        (None, true) if attempt.is_live() && attempt.lacks_trail() => format!("{rule}; trail gate blocked"),
        (None, true) => format!("{rule}; no trail run yet"),
    }
}

/// Why development on a live attempt is blocked, and what opens the gate.
pub fn trail_gate(task: &Task) -> Option<String> {
    task.live_attempt().filter(|attempt| attempt.lacks_trail())?;
    let mut why = TaskRefusal::TrailNeeded { task: task.id.clone() }.to_string();
    if task.untrusted {
        why.push_str("; only saved trails can run from a task of untrusted origin");
    }
    Some(why)
}

/// What a board's line marks of a task and the trail rule ([`trail_mark`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrailMark {
    /// The live attempt needs a linked run or a recorded reason before development.
    Blocked,
    /// The task's `no_trail` flag exempts its attempts.
    NoTrail,
    /// The latest attempt recorded why it used no trail.
    Skipped,
    /// Its live attempt is exempt by the colony's settings or its ant's config.
    Optional,
}

impl TrailMark {
    /// The marker a line shows.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blocked => "[trail gate]",
            Self::NoTrail => "[no trail]",
            Self::Skipped => "[trail skipped]",
            Self::Optional => "[trail optional]",
        }
    }
}

/// A blocked trail gate takes precedence over the task's `no_trail` flag, then a recorded skip or a live exemption by
/// the colony or its ant. A decision or an attempt using a trail needs no marker.
pub fn trail_mark(task: &Task) -> Option<TrailMark> {
    if task.live_attempt().is_some_and(Attempt::lacks_trail) {
        return Some(TrailMark::Blocked);
    }
    if task.no_trail {
        return Some(TrailMark::NoTrail);
    }
    let attempt = task.attempt.as_ref()?;
    if attempt.no_trail.is_some() {
        return Some(TrailMark::Skipped);
    }
    let exempt = matches!(attempt.trails, AttemptTrails::Exempt { by: TrailExemption::Colony | TrailExemption::Ant });
    (attempt.is_live() && exempt).then_some(TrailMark::Optional)
}

#[cfg(test)]
mod tests;
