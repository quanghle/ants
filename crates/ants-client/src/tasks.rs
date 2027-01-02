//! The tasks as every reader takes them from the stores, with no I/O: a task's record and history from the messages of
//! its key in [`TASKS_BUCKET`] ([`history_of`]), a board's tasks from the last message of each key
//! ([`board_tasks_of`]), the boards of [`BOARDS_BUCKET`] ([`boards_of`]) and what is due to a holder in
//! [`TASK_QUEUE_BUCKET`], with what each ant holds ([`due_of`]); and how a task stands with the trail rule, as every
//! client says it ([`trail_text`], [`trail_mark`], [`trail_gate`]). The reads themselves are [`crate::client::Client`]'s for a human, and the
//! daemon's (`ants_daemon::tasks`) for an ant, the CLI and `ants keeper`, both by batched direct gets naming no
//! subject, skipping the messages a stream relayed.

use std::fmt::Write as _;

use ants_proto::{
    Attempt, AttemptTrails, Board, ColonyEntry, Task, TaskChange, TaskDue, TaskEvent, TaskId, TaskRecord, TaskRefusal,
    TaskState, TrailExemption, Wait, WaitFiring, WaitKind, WaitOutcome, WakeCapacityHold, due_order,
};
#[cfg(doc)]
use ants_proto::{BOARDS_BUCKET, TASK_QUEUE_BUCKET, TASKS_BUCKET};
use chrono::{DateTime, Utc};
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
    /// An unavailable history is not an empty log.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub history_unavailable: bool,
}

/// Render a task's stored events in order, as `ants task history` prints them, or as one `{seq, event}` JSON line each.
pub fn history_lines(history: &TaskHistory, json: bool) -> Result<Vec<String>, serde_json::Error> {
    let mut answers = ants_proto::AnsweredFor::default();
    history
        .events
        .iter()
        .map(|(seq, event)| {
            let answered = answers.next(event);
            if json {
                serde_json::to_string(&ants_proto::api::TaskHistoryItem::from((*seq, event.clone())))
            } else {
                let answered = answered.map_or_default(|(on, by)| format!(" (answered for {on} by {by})"));
                Ok(format!("{}{answered}", event_line(*seq, event)))
            }
        })
        .collect()
}

/// What a wait waits on, as a task and a board show it.
pub fn waits_on(kind: WaitKind, on: Option<&str>) -> String {
    match on {
        Some(on) if kind == WaitKind::Input => format!("input from {on}, a board lead or the board's owner"),
        Some(on) => format!("{} {on}", kind.as_str()),
        None => kind.as_str().to_owned(),
    }
}

/// The marker for a pull request wait parked on blockers the ant alone clears.
pub fn told_pull_blockers(wait: &Wait) -> Option<String> {
    if !wait.is_armed() || wait.kind != WaitKind::PullRequest || wait.told_blockers.is_empty() {
        return None;
    }
    Some(format!("told blocker: only the ant clears: {}", wait.told_blockers.join("; ")))
}

/// A task's link as its history and task detail show it.
pub fn link_text(link: &ants_proto::Link) -> String {
    match link {
        ants_proto::Link::Branch { name } => format!("branch {name}"),
        ants_proto::Link::PullRequest { url, .. } => format!("pull request {url}"),
        ants_proto::Link::External { system, id, url } => {
            format!("{system} {id}{}", url.as_ref().map_or_default(|u| format!(" {u}")))
        }
        ants_proto::Link::Reference { label, url } => format!("reference {label}: {url}"),
    }
}

/// An event of a task's log, at stream sequence `seq`, as `ants task history` prints it.
pub fn event_line(seq: u64, event: &TaskEvent) -> String {
    const REASON_WIDTH: usize = 200;
    let what = match &event.change {
        TaskChange::Created { draft } => format!("created: {}", draft.title),
        TaskChange::Assigned { to, recoverable } => format!(
            "assigned to {}{}",
            to.as_ref().map_or_else(|| "none".to_owned(), ToString::to_string),
            if *recoverable { ", recoverable" } else { "" }
        ),
        TaskChange::Recovered { reason } => format!("back to the pool: {}", ants_proto::one_line(reason, REASON_WIDTH)),
        TaskChange::Released { reason, to } => format!(
            "released to {}: {}",
            to.as_ref().map_or_else(|| "none".to_owned(), ToString::to_string),
            ants_proto::one_line(reason, REASON_WIDTH)
        ),
        TaskChange::Deferred { until } => format!("deferred until {}", until.to_rfc3339()),
        TaskChange::Prioritized { priority } => format!("prioritized P{priority}"),
        TaskChange::AreaSet { area } => format!("area set to {}", area.as_deref().unwrap_or("none")),
        TaskChange::DependencyAdded { dep } => format!("dependency added: {} {}", dep.kind.as_str(), dep.on),
        TaskChange::DependencyRemoved { dep } => format!("dependency removed: {} {}", dep.kind.as_str(), dep.on),
        TaskChange::AttemptStarted { ant, thread, machine, trails, channel, .. } => {
            let rule = match trails {
                AttemptTrails::Required => "trail required".to_owned(),
                AttemptTrails::Exempt { by } => format!("trail optional, exempt by the {}", by.as_str()),
            };
            let place = channel.as_ref().map_or_default(|channel| format!(" in #{channel}"));
            format!("attempt started by {ant} on {thread}{place} from {machine} ({rule})")
        }
        TaskChange::AttemptBranch { branch } => format!("attempt on branch {}", branch.name),
        TaskChange::WaitSet { wait } => {
            format!("waits on {} until {}", waits_on(wait.kind, wait.on.as_deref()), wait.deadline.to_rfc3339())
        }
        TaskChange::WaitFired { outcome, .. } => format!("wait fired ({outcome:?})"),
        TaskChange::WaitMarked { blockers } if blockers.is_empty() => "wait blocker mark cleared".to_owned(),
        TaskChange::WaitMarked { blockers } => format!("wait blockers: {}", blockers.join("; ")),
        TaskChange::InputSupplied { input, .. } => format!("input supplied: {input:?}"),
        TaskChange::Stalled { reason, .. } => format!("stalled: {}", ants_proto::one_line(reason, REASON_WIDTH)),
        TaskChange::Closed { resolution, reason, verdict, .. } => format!(
            "closed {}{}: {}",
            resolution.as_str(),
            verdict.map_or_default(|v| format!(" ({})", v.as_str())),
            ants_proto::one_line(reason, REASON_WIDTH),
        ),
        TaskChange::AttemptTrailRun { run } => format!("attempt ran trail run {run}"),
        TaskChange::AttemptNoTrail { reason } => {
            format!("attempt skipped the trail: {}", ants_proto::one_line(reason, REASON_WIDTH))
        }
        TaskChange::Reopened { reason } => match reason {
            Some(reason) => format!("reopened: {}", ants_proto::one_line(reason, REASON_WIDTH)),
            None => "reopened".to_owned(),
        },
        TaskChange::Linked { link } => format!("linked {}", link_text(link)),
        TaskChange::Unlinked { link } => format!("unlinked {}", link_text(link)),
        TaskChange::LinkReplaced { from, to } => format!("replaced {} by {}", link_text(from), link_text(to)),
        TaskChange::ReferenceRemoved { url } => format!("removed link {url}"),
        TaskChange::Noted { note, .. } => format!("note: {}", ants_proto::one_line(note, REASON_WIDTH)),
        TaskChange::ResultResponsibility { url, action } => format!("result {url}: {action}"),
        TaskChange::Edited { no_trail: Some(true), .. } => "edited: no_trail set".to_owned(),
        TaskChange::Edited { no_trail: Some(false), .. } => "edited: no_trail cleared".to_owned(),
        TaskChange::DuplicateSettled { skipped } if !skipped.is_empty() => {
            let keys: Vec<String> = skipped.iter().map(|s| moved_key(&s.of)).collect();
            format!("duplicate settled, skipped {}", keys.join(", "))
        }
        change => change.name().replace('_', " "),
    };
    let fence = event.fence.map_or_default(|f| format!(" (attempt {f})"));
    format!("{seq:>6}  {}  {}{fence}: {what}", event.at.to_rfc3339(), event.by)
}

fn moved_key(key: &ants_proto::MovedKey) -> String {
    match key {
        ants_proto::MovedKey::Task(task) => task.to_string(),
        ants_proto::MovedKey::Milestone(milestone) => milestone.to_string(),
    }
}

/// The tasks of a board, by id, and why the last record of any other key under it cannot be read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardTasks {
    pub tasks: Vec<StoredTask>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreadable: Vec<TaskRefusal>,
}

/// Execution evidence of the live attempt's fired wait, shared by board readers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Resume {
    pub state: ResumeState,
    pub attempt_fence: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wake_id: Option<String>,
    pub fired_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivered_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admitted_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_started_at: Option<DateTime<Utc>>,
    pub kind: WaitKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on: Option<String>,
    pub outcome: WaitOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capacity_hold: Option<WakeCapacityHold>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeState {
    Queued,
    Delivered,
    Admitted,
    Started,
    Unknown,
}

impl Resume {
    /// Whether reading the worker's colony entry can contribute evidence for this task.
    pub fn needs_evidence(task: &Task) -> bool {
        Self::firing(task).is_some_and(|(_, _, fired)| fired.outcome != WaitOutcome::Answered)
    }

    fn firing(task: &Task) -> Option<(&Attempt, &Wait, &WaitFiring)> {
        let attempt = task.live_attempt()?;
        let wait = task.wait.as_ref().filter(|w| w.fence == attempt.fence && task.state == TaskState::Active)?;
        Some((attempt, wait, wait.fired.as_ref()?))
    }

    /// Project the most advanced observed milestone of the live attempt's current fired wait.
    ///
    /// A current firing without matching evidence is unknown. Ownership and readiness are unchanged.
    pub fn of(task: &Task, colony: &[ColonyEntry], now: DateTime<Utc>) -> Option<Self> {
        let (attempt, wait, fired) = Self::firing(task)?;
        let wake_id = (fired.outcome != WaitOutcome::Answered).then(|| wait.wake_id(&task.id));
        let observation = wake_id.as_ref().and_then(|id| {
            let worker = colony
                .iter()
                .filter(|entry| entry.ant == attempt.ant && crate::teams::is_live(entry, now))
                .max_by_key(|entry| entry.heartbeat_at)?;
            let telemetry = worker.wake_telemetry.as_ref().filter(|evidence| evidence.version == 1)?;
            telemetry
                .wakes
                .iter()
                .find(|record| record.task == task.id && record.fence == attempt.fence && record.wake_id == *id)
        });
        let queued_at = observation.and_then(|record| record.queued_at);
        let delivered_at = observation.and_then(|record| record.delivered_at);
        let admitted_at = observation.and_then(|record| record.admitted_at);
        let turn_started_at = observation.and_then(|record| record.started_at);
        let state = match (turn_started_at, admitted_at, delivered_at, queued_at) {
            (Some(_), _, _, _) => ResumeState::Started,
            (_, Some(_), _, _) => ResumeState::Admitted,
            (_, _, Some(_), _) => ResumeState::Delivered,
            (_, _, _, Some(_)) => ResumeState::Queued,
            _ => ResumeState::Unknown,
        };
        Some(Self {
            state,
            attempt_fence: wait.fence,
            wake_id: observation.map(|record| record.wake_id.clone()),
            fired_at: fired.at,
            queued_at,
            delivered_at,
            admitted_at,
            turn_started_at,
            kind: wait.kind,
            on: wait.on.clone(),
            outcome: fired.outcome,
            capacity_hold: observation
                .filter(|_| admitted_at.is_none() && turn_started_at.is_none())
                .and_then(|record| record.capacity_hold),
        })
    }

    /// A compact description for a task row, including the age of the current pending stage.
    pub fn label(&self, now: DateTime<Utc>) -> String {
        let reason = match self.outcome {
            WaitOutcome::Fired => "finished",
            WaitOutcome::Answered => "answered",
            WaitOutcome::Supplied => "supplied",
            WaitOutcome::Deadline => "deadline reached",
            WaitOutcome::CannotFire => "unable to fire",
        };
        let status = match self.state {
            ResumeState::Queued => format!("queued for {}", age(self.queued_at, now)),
            ResumeState::Delivered => format!("delivered {} ago", age(self.delivered_at, now)),
            ResumeState::Admitted => format!("admitted {} ago", age(self.admitted_at, now)),
            ResumeState::Started => "started".to_owned(),
            ResumeState::Unknown => "status unknown".to_owned(),
        };
        let hold = match self.capacity_hold {
            Some(WakeCapacityHold::PoolAtCapacity) => ", held for harness capacity",
            Some(WakeCapacityHold::WatchedBackground) => ", held for watched background work",
            Some(WakeCapacityHold::SpendCap) => ", held for the daily spend cap (resets at 00:00 UTC)",
            None => "",
        };
        format!("resume {status}{hold} ({} {reason})", self.kind.as_str().replace('_', " "))
    }

    /// The execution label and elapsed intervals for stages with observations at both ends.
    pub fn detail(&self, now: DateTime<Utc>) -> String {
        let mut label = self.label(now);
        if let Some(at) = self.turn_started_at {
            let _ = write!(label, " at {}", at.to_rfc3339());
        } else if matches!(self.state, ResumeState::Delivered | ResumeState::Admitted)
            && let Some(at) = self.queued_at
        {
            let _ = write!(label, ", queued {} ago", age(Some(at), now));
        }
        for (stage, from, until) in [
            ("queue to delivery", self.queued_at, self.delivered_at),
            ("delivery to admission", self.delivered_at, self.admitted_at),
            ("admission to observed start", self.admitted_at, self.turn_started_at),
            ("queue to observed start", self.queued_at, self.turn_started_at),
        ] {
            if let (Some(from), Some(until)) = (from, until)
                && until >= from
            {
                let _ = write!(label, ", {stage} {}", short_delay(until - from));
            }
        }
        label
    }
}

fn age(at: Option<DateTime<Utc>>, now: DateTime<Utc>) -> String {
    short_delay(at.map_or_else(chrono::TimeDelta::zero, |at| (now - at).max(chrono::TimeDelta::zero())))
}

fn short_delay(elapsed: chrono::TimeDelta) -> String {
    let seconds = elapsed.num_seconds();
    match seconds {
        0 if elapsed.num_milliseconds() > 0 => format!("{}ms", elapsed.num_milliseconds()),
        0..60 => format!("{seconds}s"),
        60..3600 => format!("{}m", seconds / 60),
        3600..86400 => format!("{}h", seconds / 3600),
        _ => format!("{}d", seconds / 86400),
    }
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
    Ok(Some(TaskHistory { task, last, events, history_unavailable: false }))
}

/// The tasks the last messages of their keys hold, `messages` holding at least those, oldest first, in the id order.
/// The keys of milestones and focus (`_m.`), which no task id begins with, are no tasks.
pub fn board_tasks_of(messages: impl IntoIterator<Item = KeyMessage>) -> BoardTasks {
    let mut last = std::collections::BTreeMap::new();
    for message in messages.into_iter().filter(|m| !is_milestone_key(&m.key)) {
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

/// Whether `key` of [`TASKS_BUCKET`] holds milestones or focus rather than a task: a task id begins with its board's
/// prefix, a lowercase letter.
pub fn is_milestone_key(key: &str) -> bool {
    key.starts_with('_')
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
