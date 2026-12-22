//! Which tasks are ready, in which order, and why the others are not ([`TaskSet`]): one pure rule, the same for every
//! reader, of the tasks as the log holds them. And the dependency cycles a change would make, refused at write time.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{DepKind, Link, ReviewOf, Task, TaskId, TaskRefusal, TaskState, Wait, WaitKind};

mod evidence;

pub use evidence::{WaitCycle, WaitCycleEvidence, WaitEdgeEvidence, WaitEdgeKind};

/// One reason a task is not ready.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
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

struct Edge {
    from: TaskId,
    to: TaskId,
    kind: WaitEdgeKind,
}

impl Edge {
    fn path(edges: Vec<Self>) -> Vec<TaskId> {
        let start = edges[0].from.clone();
        std::iter::once(start).chain(edges.into_iter().map(|edge| edge.to)).collect()
    }
}

/// The tasks a reader holds, by id, with each task's children: the tasks naming it as their parent, by a dotted id or
/// a parent-child dependency.
#[derive(Debug, Clone, Default)]
pub struct TaskSet {
    tasks: BTreeMap<TaskId, Task>,
    forge: Option<String>,
    results: BTreeMap<String, BTreeSet<TaskId>>,
    children: BTreeMap<TaskId, BTreeSet<TaskId>>,
}

/// The task references and handoff edges used by a single result-stack derivation.
#[derive(Debug, Default)]
pub struct ResultIndex {
    pub urls: BTreeSet<String>,
    pub tasks: BTreeMap<String, BTreeSet<TaskId>>,
    pub incoming: BTreeMap<TaskId, BTreeSet<String>>,
    predecessors: BTreeMap<(TaskId, String), BTreeSet<TaskId>>,
}

impl ResultIndex {
    /// Whether this URL is an open inherited obligation of `task`.
    pub fn has_incoming(&self, task: &TaskId, url: &str) -> bool {
        self.incoming.get(task).is_some_and(|urls| urls.contains(url))
    }

    /// The current owner's hold, or the earliest applicable hold across closed predecessor paths.
    pub fn hold<'a>(&self, set: &'a TaskSet, owner: &TaskId, url: &str) -> Option<&'a super::ResultHold> {
        let mut frontier = BTreeSet::from([owner.clone()]);
        let mut seen = BTreeSet::new();
        let mut holds = Vec::new();
        while !frontier.is_empty() {
            let mut next = BTreeSet::new();
            for id in frontier {
                if !seen.insert(id.clone()) {
                    continue;
                }
                let Some(task) = set.get(&id) else { continue };
                if let Some(result) = task.result_for(url) {
                    if result.abandoned.is_some() || result.resumed {
                        if &id == owner {
                            return None;
                        }
                        continue;
                    }
                    if let Some(hold) = &result.hold {
                        if &id == owner {
                            return Some(hold);
                        }
                        holds.push(hold);
                        continue;
                    }
                }
                if let Some(previous) = self.predecessors.get(&(id, url.to_owned())) {
                    next.extend(
                        previous
                            .iter()
                            .filter(|previous| set.get(previous).is_some_and(|source| source.state.is_closed()))
                            .cloned(),
                    );
                }
            }
            frontier = next;
        }
        holds.into_iter().min_by_key(|h| (h.until, &h.reason))
    }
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

    /// The open, tracked handoff obligations for `task`, even when a newer result was linked.
    pub fn result_incoming(&self, task: &TaskId) -> Vec<String> {
        self.result_index().incoming.get(task).cloned().unwrap_or_default().into_iter().collect()
    }

    /// Result URLs with explicit responsibility as well as the latest unlanded result of every task.
    pub fn result_urls(&self) -> Vec<String> {
        self.result_index().urls.into_iter().collect()
    }

    /// Build the tracked results and handoff edges once for a reader deriving many blockers.
    pub fn result_index(&self) -> ResultIndex {
        let mut index = ResultIndex::default();
        for task in self.tasks.values() {
            if let Some(url) = task.unlanded_result() {
                index.tasks.entry(url.to_owned()).or_default().insert(task.id.clone());
            }
            for result in task.result_records() {
                if task.result_landed(&result.url) {
                    continue;
                }
                if result.handoff.is_some() || result.hold.is_some() || result.abandoned.is_some() || result.resumed {
                    index.tasks.entry(result.url.clone()).or_default().insert(task.id.clone());
                }
                if let Some(target) = &result.handoff
                    && result.abandoned.is_none()
                    && self.get(target).is_some_and(|t| !t.result_landed(&result.url))
                {
                    index.incoming.entry(target.clone()).or_default().insert(result.url.clone());
                    index.predecessors.entry((target.clone(), result.url.clone())).or_default().insert(task.id.clone());
                    index.tasks.entry(result.url.clone()).or_default().insert(target.clone());
                }
            }
        }
        index.urls = index.tasks.keys().cloned().collect();
        index
    }

    /// A live owner inherited a hold from a previous task unless a downstream record explicitly resumed it.
    pub fn result_hold(&self, task: &TaskId, url: &str) -> Option<&super::ResultHold> {
        self.result_index().hold(self, task, url)
    }

    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Reindex links from before an announcement without rewriting any task in the log.
    pub fn set_forge(&mut self, origin: Option<&str>) {
        if self.forge.as_deref() == origin {
            return;
        }
        self.forge = origin.map(str::to_owned);
        self.results.clear();
        for task in self.tasks.values().filter(|t| !t.state.is_closed()) {
            if let Some(url) = task.unlanded_result() {
                self.results.entry(self.pull_key(url)).or_default().insert(task.id.clone());
            }
        }
    }

    fn pull_key(&self, url: &str) -> String {
        let url = url.trim();
        self.forge
            .as_deref()
            .and_then(|origin| crate::forge::canonical_pull(url, origin).ok().flatten())
            .or_else(|| {
                crate::forge::PullPage::parse(url).map(|page| {
                    let kind = if page.github { "pull" } else { "pulls" };
                    format!("{}/{}/{kind}/{}", page.origin, page.repo, page.number)
                })
            })
            .or_else(|| crate::forge::ForgePullUrl::parse(url).map(|pull| pull.to_string()))
            .unwrap_or_else(|| url.to_owned())
    }

    /// Hold `task` in place of the task of its id, which is returned.
    pub fn insert(&mut self, task: Task) -> Option<Task> {
        let old = self.tasks.remove(&task.id);
        if let Some(old) = &old {
            if let Some(key) = old.unlanded_result().map(|url| self.pull_key(url))
                && let Some(ids) = self.results.get_mut(&key)
            {
                ids.remove(&old.id);
                if ids.is_empty() {
                    self.results.remove(&key);
                }
            }
            for parent in old.parents() {
                if let Some(children) = self.children.get_mut(&parent) {
                    children.remove(&old.id);
                }
            }
        }
        if !task.state.is_closed()
            && let Some(url) = task.unlanded_result()
        {
            self.results.entry(self.pull_key(url)).or_default().insert(task.id.clone());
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
    /// id's parent too, and no dependency or wait cycle runs through it.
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

    /// Keep the structural prohibition even across closed tasks. A mixed cycle needs live edges throughout.
    pub fn cycle_through(&self, task: &Task) -> Option<Vec<TaskId>> {
        self.path_back(task, None, &[]).map(Edge::path).or_else(|| self.live_cycle_through(task, task.updated_at))
    }

    /// Representative live cycles in task order, each starting and ending at its smallest [`TaskId`].
    pub fn wait_cycles(&self, now: DateTime<Utc>) -> Vec<Vec<TaskId>> {
        self.wait_cycle_edges(now)
            .into_iter()
            .map(|mut edges| {
                // Keeper notes use this root and path to recognize a previously reported cycle.
                let first = edges.iter().enumerate().min_by_key(|(_, edge)| &edge.from).unwrap().0;
                edges.rotate_left(first);
                Edge::path(edges)
            })
            .collect()
    }

    /// The open task a live, armed task wait of `task` names at `now`, as the cycle graph reads it.
    pub fn live_task_wait(&self, task: &Task, now: DateTime<Utc>) -> Option<&Task> {
        let wait = live_wait(task, now)?;
        if wait.kind != WaitKind::Task {
            return None;
        }
        let id = wait.on.as_deref()?.parse::<TaskId>().ok()?;
        self.tasks.get(&id).filter(|target| target.id != task.id && !target.state.is_closed())
    }

    fn wait_cycle_edges(&self, now: DateTime<Utc>) -> Vec<Vec<Edge>> {
        let mut seen = BTreeSet::new();
        let mut cycles = Vec::new();
        for task in self.tasks().filter(|t| t.state == TaskState::Waiting) {
            if seen.contains(&task.id) {
                continue;
            }
            let Some(edges) = self.path_back(task, Some(now), &[]) else { continue };
            seen.extend(edges.iter().map(|edge| edge.from.clone()));
            cycles.push(edges);
        }
        cycles
    }

    /// A live cycle through a task at a given log or repair time, excluding expired waits.
    pub fn live_cycle_through(&self, task: &Task, now: DateTime<Utc>) -> Option<Vec<TaskId>> {
        self.path_back(task, Some(now), &[]).map(Edge::path)
    }

    /// Check a parent's proposed wait with the existing reviews as the policy will renew them.
    pub fn check_review_round(&self, task: &Task, renewed: &[Task]) -> Result<(), TaskRefusal> {
        if renewed.is_empty() {
            return Ok(());
        }
        // Reopening a review can restore a path through its blockers that never visits the parent.
        let projected: Vec<_> = std::iter::once(task).chain(renewed).collect();
        for start in &projected {
            if let Some(path) = self.path_back(start, Some(task.updated_at), &projected).map(Edge::path) {
                return Err(TaskRefusal::Cycle { path });
            }
        }
        Ok(())
    }

    fn path_back(&self, task: &Task, live: Option<DateTime<Utc>>, projected: &[&Task]) -> Option<Vec<Edge>> {
        let get = |id: &TaskId| {
            if *id == task.id {
                Some(task)
            } else {
                projected.iter().copied().find(|r| &r.id == id).or_else(|| self.tasks.get(id))
            }
        };
        let parents = task.parents();
        let waits_for = |id: &TaskId| -> Vec<(TaskId, WaitEdgeKind)> {
            let Some(node) = get(id) else { return Vec::new() };
            let mut next: Vec<_> = node.blockers().cloned().map(|id| (id, WaitEdgeKind::Blocks)).collect();
            next.extend(
                self.children(id).filter(|child| **child != task.id).cloned().map(|id| (id, WaitEdgeKind::Child)),
            );
            next.extend(projected_children(id, projected, &task.id).map(|r| (r.id.clone(), WaitEdgeKind::Child)));
            if parents.contains(id) {
                next.push((task.id.clone(), WaitEdgeKind::Child));
            }
            let Some(now) = live else { return next };
            if node.state.is_closed() {
                return Vec::new();
            }
            let wait = live_wait(node, now);
            next.retain_mut(|(target, kind)| {
                let Some(other) = get(target).filter(|t| !t.state.is_closed()) else { return false };
                if *kind == WaitEdgeKind::Blocks {
                    return true;
                }
                if let Some(review) = other
                    .review
                    .as_ref()
                    .filter(|_| needs_review_wait(node, other) && !node.blockers().any(|b| b == target))
                {
                    *kind = WaitEdgeKind::ReviewWait;
                    let children = self
                        .children(id)
                        .chain(projected_children(id, projected, id).map(|r| &r.id))
                        .filter_map(&get)
                        .chain((task.id.parent().as_ref() == Some(id) && task.id != *id).then_some(task));
                    return review_wait_matches(wait, review, node, children);
                }
                true
            });
            let Some(w) = wait else { return next };
            match (w.kind, w.on.as_deref()) {
                (WaitKind::Task, Some(on)) => {
                    // The checker fires a self-watch as cannot_fire.
                    if let Ok(target) = on.parse::<TaskId>()
                        && target != *id
                    {
                        next.push((target, WaitEdgeKind::TaskWait));
                    }
                }
                (WaitKind::PullRequest, Some(url)) => {
                    let key = self.pull_key(url);
                    if node.unlanded_result().is_some_and(|own| self.pull_key(own) == key) {
                        return next;
                    }
                    // Watching one's own result is a wait on the forge, even when several tasks share it.
                    next.extend(
                        self.results
                            .get(&key)
                            .into_iter()
                            .flatten()
                            .filter(|t| **t != task.id)
                            .cloned()
                            .map(|id| (id, WaitEdgeKind::ResultPull)),
                    );
                    if !task.state.is_closed() && task.unlanded_result().is_some_and(|own| self.pull_key(own) == key) {
                        next.push((task.id.clone(), WaitEdgeKind::ResultPull));
                    }
                }
                _ => {}
            }
            next
        };
        // Depth first from the task, back to it, each task visited once, keeping the way taken.
        let mut came_from = BTreeMap::<TaskId, (TaskId, WaitEdgeKind)>::new();
        let mut seen = BTreeSet::from([task.id.clone()]);
        let mut stack = vec![task.id.clone()];
        while let Some(at) = stack.pop() {
            for (next, kind) in waits_for(&at) {
                if next == task.id {
                    let mut edges = vec![Edge { from: at.clone(), to: next, kind }];
                    let mut back = &at;
                    while let Some((prev, kind)) = came_from.get(back) {
                        edges.push(Edge { from: prev.clone(), to: back.clone(), kind: *kind });
                        back = prev;
                    }
                    edges.reverse();
                    return Some(edges);
                }
                if seen.insert(next.clone()) {
                    came_from.insert(next.clone(), (at.clone(), kind));
                    stack.push(next);
                }
            }
        }
        None
    }
}

fn live_wait(task: &Task, now: DateTime<Utc>) -> Option<&Wait> {
    task.wait.as_ref().filter(|w| {
        task.state == TaskState::Waiting
            && w.is_armed()
            && w.deadline > now
            && task.live_attempt().is_some_and(|a| a.fence == w.fence)
    })
}

// Without a live attempt, a parent's readiness requires every open child to close.
fn needs_review_wait(parent: &Task, child: &Task) -> bool {
    parent.live_attempt().is_some() && child.id.parent().as_ref() == Some(&parent.id)
}

fn projected_children<'a>(
    id: &'a TaskId,
    projected: &'a [&'a Task],
    except: &'a TaskId,
) -> impl Iterator<Item = &'a Task> {
    projected.iter().copied().filter(move |r| r.id.parent().as_ref() == Some(id) && &r.id != except)
}

fn review_wait_matches<'a>(
    wait: Option<&Wait>,
    review: &ReviewOf,
    parent: &Task,
    children: impl Iterator<Item = &'a Task>,
) -> bool {
    wait.is_some_and(|w| {
        w.kind == WaitKind::Review
            && if let Some(head) = &w.on {
                review.head.as_ref().is_some_and(|current| current.eq_ignore_ascii_case(head)) && {
                    let mut links = parent.links.iter().rev().filter_map(|link| match link {
                        Link::PullRequest { url, .. } => Some(url.as_str()),
                        _ => None,
                    });
                    // A later probe may have been skipped; the latest link named by a review at this head
                    // is the one the keeper selected, without requiring forge state in this pure reader.
                    let targets: Vec<_> = children
                        .filter_map(|child| child.review.as_ref())
                        .filter(|of| of.head.as_ref().is_some_and(|current| current.eq_ignore_ascii_case(head)))
                        .filter_map(|of| of.pull_request.as_deref())
                        .collect();
                    let selected = links.find(|url| targets.iter().any(|target| super::same_review_pull(target, url)));
                    if let Some(selected) = selected {
                        review.pull_request.as_deref().is_some_and(|target| super::same_review_pull(target, selected))
                    } else {
                        !parent.links.iter().any(|link| matches!(link, Link::PullRequest { .. }))
                    }
                }
            } else {
                w.set_at == review.round && w.on == review.head
            }
    })
}
