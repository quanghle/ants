//! The keeper's view of the task log ([`View`]): every task as its key's last record holds it, the stream sequence of
//! each key's last message and of the whole stream's, the keys whose last record cannot be read, and the requests the
//! log holds records for. It catches up on what the log stored since ([`View::catch_up`]) before each decision, so a
//! change is decided, and appended expecting [`View::upto`], on every task as the log holds it.
//!
//! The log keeps every record, so the view starts from the last record of each key alone, every one as of one stream
//! sequence, and the records of the requests a repeat may still name, read from when they were stored
//! ([`View::start`]); it catches up from that sequence on.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use ants_client::requests::Position;
use ants_client::tasks::{KeyMessage, read_record};
use ants_proto::{TASKADM_TTL, Task, TaskId, TaskRecord, TaskRefusal, TaskSet, UserId, Uuid};
use anyhow::Result;
use chrono::{DateTime, Utc};

use crate::records::direct_kv::{DirectKv, Entry};

/// How long the record of a request is remembered for a repeat of it: twice as long as a request lives.
const REMEMBERED: std::time::Duration = TASKADM_TTL.saturating_mul(2);
/// How far apart the clocks of a keeper and of the server may be: the view starts with the records stored this much
/// before [`REMEMBERED`] too, which [`View::forget`] forgets by the keeper's clock.
const SKEW: std::time::Duration = std::time::Duration::from_secs(60);

/// The record the log holds for a request: the task it changed, at which stream sequence, for whom.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Stored {
    pub by: UserId,
    pub task: TaskId,
    pub seq: u64,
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
}

impl View {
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
        // A task whose last record cannot be read stays as its last record that can, as when every record is taken.
        let unreadable: Vec<String> = self.unreadable.keys().cloned().collect();
        for key in unreadable {
            let mut earlier = tasks.entries_after(&key, 0).await?.into_iter().filter_map(|entry| match entry {
                Entry::Put { seq, key, value, .. } if seq <= self.upto => {
                    read_record(&KeyMessage { seq, key, value }).ok()
                }
                _ => None,
            });
            if let Some(record) = earlier.next_back() {
                moved.push(self.take_task_of(record));
            }
        }
        for entry in tasks.entries_from(">", Position::since(since)).await? {
            // What was stored after the last records were read is taken by catching up.
            if entry.seq() > self.upto {
                break;
            }
            if let Entry::Put { seq, key, value, .. } = entry
                && let Ok(record) = read_record(&KeyMessage { seq, key, value })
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
        Some(self.take_task_of(record))
    }

    /// [`View::take`], leaving the request its record names to be remembered otherwise.
    fn take_task(&mut self, message: &KeyMessage) -> Option<Moved> {
        let record = self.take_record(message)?;
        Some(self.take_task_of(record))
    }

    /// The record of `message`, taken as its key's last message: None, the key unreadable, when it cannot be read.
    fn take_record(&mut self, message: &KeyMessage) -> Option<TaskRecord> {
        self.last.insert(message.key.clone(), message.seq);
        let record = match read_record(message) {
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
        let parents_before = self.set.insert(record.task).map_or_default(|old| old.parents());
        Moved { task, parents_before }
    }

    /// Remember the request `record`, stored at `seq`, names, for a repeat of it.
    fn remember(&mut self, record: &TaskRecord, seq: u64) {
        if let Some(request) = record.event.request {
            let stored = Stored { by: record.event.by.clone(), task: record.task.id.clone(), seq };
            self.requests.insert(request, stored);
            self.recent.push_back((record.event.at, request));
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

    /// Whether the key of `id` holds any message, a record that cannot be read too.
    pub fn holds(&self, id: &TaskId) -> bool {
        self.last.contains_key(&id.key())
    }

    /// The highest child number among the keys under `parent`'s, 0 for none.
    pub fn last_child(&self, parent: &TaskId) -> u32 {
        let prefix = format!("{}.", parent.key());
        let children = self.last.keys().filter_map(|key| key.strip_prefix(&prefix)).filter(|rest| !rest.contains('.'));
        children.filter_map(|n| n.parse::<u32>().ok()).max().unwrap_or_default()
    }

    /// The tasks a change of the tasks of `moved` may change the due state of: each task itself, the parents it has
    /// and had, which wait for it, and the tasks it blocks.
    pub fn touched(&self, moved: &[Moved]) -> BTreeSet<TaskId> {
        let mut touched = BTreeSet::new();
        for Moved { task, parents_before } in moved {
            touched.insert(task.clone());
            touched.extend(parents_before.iter().cloned());
            if let Some(now) = self.set.get(task) {
                touched.extend(now.parents());
            }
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
