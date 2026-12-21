//! The keeper's view of the task log ([`View`]): every task as its key's last record holds it, the stream sequence of
//! each key's last message and of the whole stream's, the keys whose last record cannot be read, and the requests the
//! log holds records for. It catches up on what the log stored since ([`View::catch_up`]) before each decision, so a
//! change is decided, and appended expecting [`View::upto`], on every task as the log holds it.
//!
//! The log keeps every record, so the view starts from the last record of each key alone, every one as of one stream
//! sequence, and the records of the requests a repeat may still name, read from when they were stored
//! ([`View::start`]); it catches up from that sequence on.
//!
//! The milestones and the boards' focus share the log (`docs/design/milestones.md` §2.2): each milestone's key
//! (`_m.id.<id>`) and the focus key (`_m.focus`) are taken as their last records hold them, beside the tasks.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use ants_client::requests::Position;
use ants_client::tasks::{KeyMessage, is_milestone_key, read_record};
use ants_proto::{
    BoardPrefix, FOCUS_KEY, FocusRecord, FocusTable, MilestoneId, MilestonePolicy, MilestoneRecord, TASKADM_TTL, Task,
    TaskId, TaskKind, TaskRecord, TaskRefusal, TaskSet, UserId, Uuid,
};
use anyhow::Result;
use chrono::{DateTime, Utc};

use crate::records::direct_kv::{DirectKv, Entry};

/// How long the record of a request is remembered for a repeat of it: twice as long as a request lives.
const REMEMBERED: std::time::Duration = TASKADM_TTL.saturating_mul(2);
/// How far apart the clocks of a keeper and of the server may be: the view starts with the records stored this much
/// before [`REMEMBERED`] too, which [`View::forget`] forgets by the keeper's clock.
const SKEW: std::time::Duration = std::time::Duration::from_secs(60);

/// The record the log holds for a request: what it changed, at which stream sequence, for whom.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Stored {
    pub by: UserId,
    pub of: StoredOf,
    pub seq: u64,
    /// The follow-up tasks a milestone change created, once settled.
    pub created: Vec<TaskId>,
    /// The follow-up tasks a milestone change asked for that could not be created, once settled.
    pub skipped: Vec<ants_proto::SkippedFollowUp>,
}

/// What a request's record changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum StoredOf {
    Task(TaskId),
    Milestone(MilestoneId),
    Focus(BoardPrefix),
}

/// A record of the log, of a task, a milestone or the focus key.
enum AnyRecord {
    Task(Box<TaskRecord>),
    Milestone(Box<MilestoneRecord>),
    Focus(FocusRecord),
}

impl AnyRecord {
    /// What the request it was stored for, if any, by whom, at what time, changed.
    fn request(&self) -> Option<(Uuid, &UserId, DateTime<Utc>, StoredOf)> {
        match self {
            Self::Task(r) => Some((r.event.request?, &r.event.by, r.event.at, StoredOf::Task(r.task.id.clone()))),
            Self::Milestone(r) => {
                Some((r.event.request?, &r.event.by, r.event.at, StoredOf::Milestone(r.milestone.id.clone())))
            }
            Self::Focus(r) => {
                let board = match &r.event.change {
                    ants_proto::FocusChange::FocusSet { board, .. }
                    | ants_proto::FocusChange::PolicySet { board, .. } => board.clone(),
                    _ => return None,
                };
                Some((r.event.request?, &r.event.by, r.event.at, StoredOf::Focus(board)))
            }
        }
    }
}

/// The record of `message`, read by its key's kind.
fn read_any(message: &KeyMessage) -> Result<AnyRecord, TaskRefusal> {
    if !is_milestone_key(&message.key) {
        return read_record(message).map(|r| AnyRecord::Task(Box::new(r)));
    }
    let unreadable = |why: String| TaskRefusal::Unreadable { key: message.key.clone(), why };
    let Some(value) = &message.value else { return Err(unreadable("deleted".to_owned())) };
    if message.key == FOCUS_KEY {
        return FocusRecord::read(value, message.seq).map(AnyRecord::Focus).map_err(unreadable);
    }
    let id = MilestoneId::from_key(&message.key).map_err(|e| unreadable(e.to_string()))?;
    MilestoneRecord::read(value, &id, message.seq).map(|r| AnyRecord::Milestone(Box::new(r))).map_err(unreadable)
}

/// A task the log changed since the view last caught up, with the parents it had before.
#[derive(Debug, Clone)]
pub(super) struct Moved {
    pub task: TaskId,
    pub parents_before: Vec<TaskId>,
}

#[derive(Debug, Default)]
pub(super) struct View {
    pub set: TaskSet,
    /// Every milestone, as its key's last record holds it, with what it left pending.
    pub milestones: BTreeMap<MilestoneId, MilestoneRecord>,
    /// Every board's focus, as the focus key's last record holds it.
    pub focus: FocusTable,
    /// The tasks closed as duplicates whose closes left changes pending ([`Task::pending_duplicate`]), by the
    /// sequence of the close.
    pub duplicates: BTreeSet<(u64, TaskId)>,
    /// The stream sequence of each key's last message.
    last: HashMap<String, u64>,
    /// Why each key whose last message is no record of its task cannot be read.
    unreadable: BTreeMap<String, String>,
    /// The stream sequence of the last message of the whole log the view took.
    pub upto: u64,
    requests: HashMap<Uuid, Stored>,
    /// The requests in [`View::requests`], oldest first, by when their records were made.
    recent: VecDeque<(DateTime<Utc>, Uuid)>,
    /// Whether the view took the log once ([`View::start`]).
    started: bool,
    /// Whether it took a record of the focus, or of a milestone that can move the policy
    /// ([`ants_proto::MilestoneChange::moves_policy`]), since the queue was last written whole ([`View::policy_moved`]).
    policy_moved: bool,
    /// The prerequisites of each live milestone, each with the record it has been one since, as the queue was last
    /// written ([`View::prereqs_moved`]).
    prereqs: BTreeMap<MilestoneId, BTreeMap<TaskId, u64>>,
}

impl View {
    pub(super) fn record_at(&mut self, message: &KeyMessage) {
        if message.seq > self.upto {
            self.upto = message.seq;
        }
        self.take_task(message);
    }

    /// Take every message the log stored after [`View::upto`]: the tasks it changed. The first time, start the view
    /// from the log as it stands ([`View::start`]).
    pub async fn catch_up(&mut self, tasks: &DirectKv) -> Result<Vec<Moved>> {
        let mut moved = Vec::new();
        if !self.started {
            moved = self.start(tasks).await?;
        }
        let entries = tasks.entries_after(">", self.upto).await?;
        for entry in entries {
            self.upto = self.upto.max(entry.seq());
            if let Entry::Put { seq, key, value, .. } = entry {
                moved.extend(self.take(&KeyMessage { seq, key, value }));
            }
        }
        self.forget(Utc::now());
        Ok(moved)
    }

    /// Start the view from the log as it stands, without reading every record it keeps: the last record of each key,
    /// every one as of one stream sequence, which [`View::upto`] becomes ([`DirectKv::lasts`]), and the requests
    /// named by the records stored up to it in the last [`REMEMBERED`], read from when they were stored. The tasks
    /// taken.
    pub async fn start(&mut self, tasks: &DirectKv) -> Result<Vec<Moved>> {
        let since = Utc::now() - chrono::TimeDelta::from_std(REMEMBERED + SKEW).expect("a short duration");
        self.start_since(tasks, since).await
    }

    /// [`View::start`], reading the records stored from `since` on for the requests they name.
    pub(super) async fn start_since(&mut self, tasks: &DirectKv, since: DateTime<Utc>) -> Result<Vec<Moved>> {
        let now = Utc::now();
        let lasts = tasks.lasts(">").await?;
        let mut moved = Vec::new();
        for message in &lasts.messages {
            moved.extend(self.take_task(message));
        }
        self.upto = lasts.upto;
        // A key whose last record cannot be read stays as its last record that can, as when every record is taken.
        let unreadable: Vec<String> = self.unreadable.keys().cloned().collect();
        for key in unreadable {
            let mut earlier = tasks.entries_after(&key, 0).await?.into_iter().filter_map(|entry| match entry {
                Entry::Put { seq, key, value, .. } if seq <= self.upto => {
                    read_any(&KeyMessage { seq, key, value }).ok()
                }
                _ => None,
            });
            if let Some(record) = earlier.next_back() {
                moved.extend(self.take_of(record));
            }
        }
        for entry in tasks.entries_from(">", Position::since(since)).await? {
            // What was stored after the last records were read is taken by catching up.
            if entry.seq() > self.upto {
                break;
            }
            if let Entry::Put { seq, key, value, .. } = entry
                && let Ok(record) = read_any(&KeyMessage { seq, key, value })
            {
                self.remember(&record, seq);
            }
        }
        self.forget(now);
        self.started = true;
        Ok(moved)
    }

    /// Take `message`, a message of the log, as its key's last, remembering the request its record names.
    fn take(&mut self, message: &KeyMessage) -> Option<Moved> {
        let record = self.take_record(message)?;
        self.remember(&record, message.seq);
        self.take_of(record)
    }

    /// [`View::take`], leaving the request its record names to be remembered otherwise.
    fn take_task(&mut self, message: &KeyMessage) -> Option<Moved> {
        let record = self.take_record(message)?;
        self.take_of(record)
    }

    /// Take `record` as its key's last: the task it moved, none for a milestone's or the focus key's.
    fn take_of(&mut self, record: AnyRecord) -> Option<Moved> {
        match record {
            AnyRecord::Task(record) => Some(self.take_task_of(*record)),
            AnyRecord::Milestone(record) => {
                if record.event.change.moves_policy() {
                    self.policy_moved = true;
                }
                self.milestones.insert(record.milestone.id.clone(), *record);
                None
            }
            AnyRecord::Focus(record) => {
                self.focus = record.table;
                self.policy_moved = true;
                None
            }
        }
    }

    /// The record of `message`, taken as its key's last message: None, the key unreadable, when it cannot be read.
    fn take_record(&mut self, message: &KeyMessage) -> Option<AnyRecord> {
        self.last.insert(message.key.clone(), message.seq);
        let record = match read_any(message) {
            Ok(record) => record,
            Err(refusal) => {
                let why = match refusal {
                    TaskRefusal::Unreadable { why, .. } => why,
                    other => other.to_string(),
                };
                tracing::warn!(key = message.key, why, "an unreadable record in the task log");
                self.unreadable.insert(message.key.clone(), why);
                return None;
            }
        };
        self.unreadable.remove(&message.key);
        Some(record)
    }

    /// Take the task of `record` as its record holds it.
    fn take_task_of(&mut self, record: TaskRecord) -> Moved {
        let task = record.task.id.clone();
        let pending = record.task.pending_duplicate.as_ref().map(|p| p.close_seq);
        let old = self.set.insert(record.task);
        if let Some(seq) = old.as_ref().and_then(|old| old.pending_duplicate.as_ref()).map(|p| p.close_seq) {
            self.duplicates.remove(&(seq, task.clone()));
        }
        if let Some(seq) = pending {
            self.duplicates.insert((seq, task.clone()));
        }
        let parents_before = old.map_or_default(|old| old.parents());
        Moved { task, parents_before }
    }

    /// Remember the request `record`, stored at `seq`, names, for a repeat of it.
    fn remember(&mut self, record: &AnyRecord, seq: u64) {
        if let Some((request, by, at, of)) = record.request() {
            self.requests.insert(request, Stored { by: by.clone(), of, seq, created: Vec::new(), skipped: Vec::new() });
            self.recent.push_back((at, request));
        }
        if let AnyRecord::Milestone(record) = record
            && let ants_proto::MilestoneChange::Settled { origin_seq, created_tasks, skipped, .. } =
                &record.event.change
            && !(created_tasks.is_empty() && skipped.is_empty())
        {
            let of = StoredOf::Milestone(record.milestone.id.clone());
            if let Some(stored) = self.requests.values_mut().find(|s| s.seq == *origin_seq && s.of == of) {
                stored.created.clone_from(created_tasks);
                stored.skipped.clone_from(skipped);
            }
        }
    }

    /// Forget the requests whose records are older than [`REMEMBERED`] at `now`: a repeat of them is expired.
    fn forget(&mut self, now: DateTime<Utc>) {
        let limit = now - chrono::TimeDelta::from_std(REMEMBERED).expect("a short duration");
        while let Some((at, request)) = self.recent.front().copied() {
            if at >= limit {
                break;
            }
            self.recent.pop_front();
            self.requests.remove(&request);
        }
    }

    /// The record the log holds for `request` of `by`, if any.
    pub fn stored(&self, request: &Uuid, by: &UserId) -> Option<&Stored> {
        self.requests.get(request).filter(|stored| stored.by == *by)
    }

    /// Task `id`, or why the log holds none that can be read.
    pub fn task(&self, id: &TaskId) -> Result<&Task, TaskRefusal> {
        let key = id.key();
        if let Some(why) = self.unreadable.get(&key) {
            return Err(TaskRefusal::Unreadable { key, why: why.clone() });
        }
        self.set.get(id).ok_or_else(|| TaskRefusal::NoSuchTask { task: id.clone() })
    }

    /// The stream sequence of the last message of `id`'s key, 0 for none.
    pub fn last(&self, id: &TaskId) -> u64 {
        self.last.get(&id.key()).copied().unwrap_or_default()
    }

    /// The stream sequence of the last message of `key`, 0 for none.
    pub fn last_of(&self, key: &str) -> u64 {
        self.last.get(key).copied().unwrap_or_default()
    }

    /// Why the last record of `key` cannot be read, if it cannot.
    pub fn unreadable(&self, key: &str) -> Option<&str> {
        self.unreadable.get(key).map(String::as_str)
    }

    /// The milestone whose scope holds `task`, if any.
    pub fn milestone_of(&self, task: &TaskId) -> Option<&MilestoneId> {
        self.milestones.values().find(|r| r.milestone.scope.contains_key(task)).map(|r| &r.milestone.id)
    }

    /// Whether the key of `id` holds any message, a record that cannot be read too.
    pub fn holds(&self, id: &TaskId) -> bool {
        self.last.contains_key(&id.key())
    }

    /// Whether `id` is taken: its key holds a message, or a milestone change left it allotted to a follow-up task not
    /// created yet.
    pub fn taken(&self, id: &TaskId) -> bool {
        self.holds(id)
            || self.milestones.values().flat_map(|r| &r.pending).flat_map(|p| &p.ops).any(|op| {
                matches!(op, ants_proto::PendingOp::CreateFollowUps { follow_ups, .. } if follow_ups.iter().any(|f| f.id == *id))
            })
    }

    /// The highest child number among the keys under `parent`'s, 0 for none.
    pub fn last_child(&self, parent: &TaskId) -> u32 {
        let prefix = format!("{}.", parent.key());
        let children = self.last.keys().filter_map(|key| key.strip_prefix(&prefix)).filter(|rest| !rest.contains('.'));
        children.filter_map(|n| n.parse::<u32>().ok()).max().unwrap_or_default()
    }

    /// The milestone policy over the view's tasks, milestones and focus.
    pub fn policy(&self) -> MilestonePolicy<'_> {
        MilestonePolicy::new(&self.set, self.milestones.values().map(|r| &r.milestone), &self.focus)
    }

    /// Whether a record of the focus, or of a milestone that can move the policy, was taken since the last
    /// [`View::take_policy_moved`].
    pub fn policy_moved(&self) -> bool {
        self.policy_moved
    }

    /// Whether a record of the focus, or of a milestone that can move the policy, was taken since the last call: one
    /// may change the due state of any task, which only writing the queue whole covers.
    pub fn take_policy_moved(&mut self) -> bool {
        std::mem::take(&mut self.policy_moved)
    }

    /// Have the next queue write write it whole: one failed after [`Self::take_policy_moved`] and
    /// [`Self::prereqs_moved`] had cleared what it was to write.
    pub fn rewrite_whole(&mut self) {
        self.policy_moved = true;
    }

    /// The tasks whose standing as a prerequisite of a live milestone changed since the last call, and their reviews,
    /// which rank as they do: each one gained or lost, the paths an edit opened and those it ended alike, and each
    /// whose record it has been one since ([`MilestonePolicy::prereqs`]) moved. One whose paths changed elsewhere is
    /// not.
    pub fn prereqs_moved(&mut self) -> BTreeSet<TaskId> {
        let policy = MilestonePolicy::new(&self.set, self.milestones.values().map(|r| &r.milestone), &self.focus);
        let now: BTreeMap<_, _> =
            self.milestones.keys().filter_map(|id| Some((id.clone(), policy.prereqs(id)?.clone()))).collect();
        let empty = BTreeMap::new();
        let mut touched = BTreeSet::new();
        for id in self.prereqs.keys().chain(now.keys()) {
            let (before, after) = (self.prereqs.get(id).unwrap_or(&empty), now.get(id).unwrap_or(&empty));
            for task in before.keys().chain(after.keys()) {
                if before.get(task) != after.get(task) {
                    touched.insert(task.clone());
                }
            }
        }
        let reviews: Vec<TaskId> = touched
            .iter()
            .flat_map(|t| self.set.children(t))
            .filter(|c| self.set.get(c).is_some_and(|c| c.kind == TaskKind::Review))
            .cloned()
            .collect();
        touched.extend(reviews);
        self.prereqs = now;
        touched
    }

    /// The tasks a change of the tasks of `moved` may change the due state of: each task itself, the parents it has
    /// and had, which wait for it, the tasks it blocks, and its reviews, which rank and hold as the task they review.
    pub fn touched(&self, moved: &[Moved]) -> BTreeSet<TaskId> {
        let mut touched = BTreeSet::new();
        for Moved { task, parents_before } in moved {
            touched.insert(task.clone());
            touched.extend(parents_before.iter().cloned());
            if let Some(now) = self.set.get(task) {
                touched.extend(now.parents());
            }
            let reviews =
                self.set.children(task).filter(|c| self.set.get(c).is_some_and(|c| c.kind == TaskKind::Review));
            touched.extend(reviews.cloned());
        }
        let changed: BTreeSet<&TaskId> = moved.iter().map(|m| &m.task).collect();
        for task in self.set.tasks() {
            if task.blockers().any(|b| changed.contains(b)) {
                touched.insert(task.id.clone());
            }
        }
        touched
    }
}

#[cfg(test)]
mod tests;
