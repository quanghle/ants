//! Which tasks are ready, in which order, and why the others are not ([`TaskSet`]): one pure rule, the same for every
//! reader, of the tasks as the log holds them. And the dependency cycles a change would make, refused at write time.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{DepKind, Task, TaskId, TaskRefusal, TaskState};

/// One reason a task is not ready.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum NotReady {
    /// The task is not open: active, waiting or closed.
    State { state: TaskState },
    /// The task is stalled, as `why` says (such as [`crate::MAX_MISSES`] attempts ending lost or stalled), after
    /// `misses` of them: a human or the board's lead reopens or assigns it.
    Stalled {
        misses: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        why: Option<String>,
    },
    /// The task is of untrusted origin and waits in the board lead's triage, until a human or the lead accepts it.
    Triage,
    /// The task is deferred until `until`, which has not come.
    Deferred { until: DateTime<Utc> },
    /// The open task `task` blocks it.
    BlockedBy { task: TaskId, state: TaskState },
    /// The task `task` it is blocked by is not in the log: it waits until that task exists and closes.
    MissingBlocker { task: TaskId },
    /// Its child `task` is open: a parent waits for its children.
    OpenChild { task: TaskId, state: TaskState },
}

impl fmt::Display for NotReady {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::State { state } => write!(f, "it is {}", state.as_str()),
            Self::Stalled { misses, why } => {
                write!(f, "it is stalled")?;
                match why {
                    Some(why) => write!(f, " ({})", crate::text::one_line(why, 120))?,
                    None if *misses > 0 => write!(f, " ({misses} attempts ended lost or stalled)")?,
                    None => {}
                }
                write!(f, ": a human or the board's lead reopens or assigns it")
            }
            Self::Triage => write!(
                f,
                "it is of untrusted origin and waits in the board lead's triage: a human or the lead accepts or \
                 assigns it"
            ),
            Self::Deferred { until } => write!(f, "it is deferred until {}", until.to_rfc3339()),
            Self::BlockedBy { task, state } => write!(f, "{task} blocks it ({})", state.as_str()),
            Self::MissingBlocker { task } => write!(f, "{task}, which blocks it, is no task"),
            Self::OpenChild { task, state } => write!(f, "its child {task} is {}", state.as_str()),
        }
    }
}

/// The ready order: priority (0 first), then age (the oldest first), then id.
pub fn ready_order(a: &Task, b: &Task) -> Ordering {
    (a.priority, a.created_at, &a.id).cmp(&(b.priority, b.created_at, &b.id))
}

/// The tasks a reader holds, by id, with each task's children: the tasks naming it as their parent, by a dotted id or
/// a parent-child dependency.
#[derive(Debug, Clone, Default)]
pub struct TaskSet {
    tasks: BTreeMap<TaskId, Task>,
    children: BTreeMap<TaskId, BTreeSet<TaskId>>,
}

impl TaskSet {
    pub fn new(tasks: impl IntoIterator<Item = Task>) -> Self {
        let mut set = Self::default();
        for task in tasks {
            set.insert(task);
        }
        set
    }

    pub fn get(&self, id: &TaskId) -> Option<&Task> {
        self.tasks.get(id)
    }

    /// Every task, by id.
    pub fn tasks(&self) -> impl Iterator<Item = &Task> {
        self.tasks.values()
    }

    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Hold `task` in place of the task of its id, which is returned.
    pub fn insert(&mut self, task: Task) -> Option<Task> {
        let old = self.tasks.remove(&task.id);
        if let Some(old) = &old {
            for parent in old.parents() {
                if let Some(children) = self.children.get_mut(&parent) {
                    children.remove(&old.id);
                }
            }
        }
        for parent in task.parents() {
            self.children.entry(parent).or_default().insert(task.id.clone());
        }
        self.tasks.insert(task.id.clone(), task);
        old
    }

    /// The ids of the children of `id`.
    pub fn children(&self, id: &TaskId) -> impl Iterator<Item = &TaskId> {
        self.children.get(id).into_iter().flatten()
    }

    /// The tasks whose dependency of `kind` names `id`, on whichever board they are, by id: those `id` blocks for
    /// [`DepKind::Blocks`].
    pub fn dependents(&self, id: &TaskId, kind: DepKind) -> Vec<&Task> {
        self.tasks.values().filter(|t| t.deps.iter().any(|d| d.kind == kind && d.on == *id)).collect()
    }

    /// Every reason `task` is not ready at `now`, none when it is: it is open (or deferred to a time that came), out of
    /// triage ([`Task::in_triage`]), no task it is blocked by is open or missing, and none of its children is open. Only blocks and parent-child
    /// dependencies count; a closed task, done or failed, blocks nothing.
    pub fn why(&self, task: &Task, now: DateTime<Utc>) -> Vec<NotReady> {
        let mut reasons = Vec::new();
        match (task.state, task.defer_until) {
            (TaskState::Open, _) | (TaskState::Deferred, None) => {}
            (TaskState::Deferred, Some(until)) if until <= now => {}
            (TaskState::Deferred, Some(until)) => reasons.push(NotReady::Deferred { until }),
            (TaskState::Stalled, _) => {
                reasons.push(NotReady::Stalled { misses: task.misses, why: task.reason.clone() });
            }
            (state, _) => reasons.push(NotReady::State { state }),
        }
        if task.in_triage() {
            reasons.push(NotReady::Triage);
        }
        for blocker in task.blockers() {
            match self.tasks.get(blocker) {
                None => reasons.push(NotReady::MissingBlocker { task: blocker.clone() }),
                Some(other) if !other.state.is_closed() => {
                    reasons.push(NotReady::BlockedBy { task: blocker.clone(), state: other.state });
                }
                Some(_) => {}
            }
        }
        for child in self.children(&task.id).filter_map(|id| self.tasks.get(id)) {
            if !child.state.is_closed() {
                reasons.push(NotReady::OpenChild { task: child.id.clone(), state: child.state });
            }
        }
        reasons
    }

    pub fn is_ready(&self, task: &Task, now: DateTime<Utc>) -> bool {
        self.why(task, now).is_empty()
    }

    /// The tasks ready at `now`, in the ready order ([`ready_order`]).
    pub fn ready(&self, now: DateTime<Utc>) -> Vec<&Task> {
        let mut ready: Vec<&Task> = self.tasks.values().filter(|t| self.is_ready(t, now)).collect();
        ready.sort_by(|a, b| ready_order(a, b));
        ready
    }

    /// Check `task`, a task as a change would leave it, against the others: every task it depends on exists, a dotted
    /// id's parent too, and no cycle of blocks and parent-child dependencies runs through it.
    pub fn check_write(&self, task: &Task) -> Result<(), TaskRefusal> {
        if let Some(parent) = task.id.parent()
            && !self.tasks.contains_key(&parent)
        {
            return Err(TaskRefusal::NoSuchTask { task: parent });
        }
        for dep in &task.deps {
            if !self.tasks.contains_key(&dep.on) {
                return Err(TaskRefusal::NoSuchTask { task: dep.on.clone() });
            }
        }
        match self.cycle_through(task) {
            Some(path) => Err(TaskRefusal::Cycle { path }),
            None => Ok(()),
        }
    }

    /// A cycle of waits running through `task`, in place of the task of its id, if any: `[task, …, task]`. A task
    /// waits for the tasks it is blocked by and for its children; nothing could ever be ready on such a cycle.
    pub fn cycle_through(&self, task: &Task) -> Option<Vec<TaskId>> {
        let parents = task.parents();
        let waits_for = |id: &TaskId| -> Vec<TaskId> {
            let node = if *id == task.id { Some(task) } else { self.tasks.get(id) };
            let mut next: Vec<TaskId> = node.into_iter().flat_map(|t| t.blockers().cloned()).collect();
            next.extend(self.children(id).filter(|child| **child != task.id).cloned());
            if parents.contains(id) {
                next.push(task.id.clone());
            }
            next
        };
        // Depth first from the task, back to it, each task visited once, keeping the way taken.
        let mut came_from: BTreeMap<TaskId, TaskId> = BTreeMap::new();
        let mut seen = BTreeSet::from([task.id.clone()]);
        let mut stack = vec![task.id.clone()];
        while let Some(at) = stack.pop() {
            for next in waits_for(&at) {
                if next == task.id {
                    let mut path = vec![task.id.clone(), at.clone()];
                    let mut back = &at;
                    while let Some(prev) = came_from.get(back) {
                        path.push(prev.clone());
                        back = prev;
                    }
                    path.reverse();
                    return Some(path);
                }
                if seen.insert(next.clone()) {
                    came_from.insert(next.clone(), at.clone());
                    stack.push(next);
                }
            }
        }
        None
    }
}
