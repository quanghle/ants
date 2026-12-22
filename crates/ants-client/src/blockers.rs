//! Blocked work as every client shows it, with no I/O: the wait cycles across boards ([`BlockerKind::WaitCycle`]) and
//! the workers holding tasks they cannot take up ([`BlockerKind::UnservedWorker`]), each a [`Blocker`] naming its task,
//! owner, cause, elapsed time and next safe action, derived on demand from what a reader reads ([`Sources`]). A read
//! that failed is an [`UnknownDetector`], never a blocker. Boards with no lead get their blockers too.
//!
//! Wait cycles come from [`TaskSet::wait_cycle_evidence`], the cycle finder every reader shares; a cycle whose
//! histories cannot be attributed keeps its path with no episode or elapsed time. Holds come from
//! [`crate::readiness::hold_of`] and [`crate::readiness::at_cap`], as the leads' digests read them. A task of untrusted
//! origin is named by id alone.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use ants_proto::{
    Assignee, Board, BoardPrefix, ColonyEntry, DueReason, FocusTable, Milestone, TaskDue, TaskEvent, TaskId, TaskSet,
    TaskState, TeamDirectory, UserId, WaitCycle, WaitEdgeKind,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::readiness::{Drain, Hold, at_cap, hold_of};

pub mod focus;

/// The most related tasks a blocker lists.
pub const MAX_RELATED: usize = 10;
/// The most characters of a blocker's cause.
pub const MAX_CAUSE: usize = 240;
/// The most characters of a blocker's next safe action.
pub const MAX_ACTION: usize = 200;

/// What kind of blocked work a blocker is, or a detector could not judge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockerKind {
    /// Tasks waiting on each other in a circle, across boards.
    WaitCycle,
    /// A worker that holds or is due tasks and cannot take them up.
    UnservedWorker,
    /// A focus holds work that a focused task needs or a manual review was discovered from.
    FocusHold,
    /// A forge's pull request eligible to merge and idle: not judged by this version of ants.
    IdleEligiblePullRequest,
    /// A forge's CI failing again outside a change: not judged by this version of ants.
    RecurringCiFailure,
}

impl BlockerKind {
    /// The kind as a line names it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WaitCycle => "wait cycle",
            Self::UnservedWorker => "unserved worker",
            Self::FocusHold => "focus hold",
            Self::IdleEligiblePullRequest => "idle eligible pull request",
            Self::RecurringCiFailure => "recurring CI failure",
        }
    }
}

/// Why a detector could not judge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownReason {
    /// A source it reads could not be read, or not completely.
    SourceReadFailed,
    /// The colony has a source this version of ants does not judge.
    UnsupportedContract,
}

/// A task a blocker names: its board and state, and its title unless it is of untrusted origin or on a board outside
/// the view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRef {
    pub task: TaskId,
    pub board: BoardPrefix,
    pub state: TaskState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub untrusted: bool,
}

/// Who answers for a blocker: the primary task's board, its team, the task's assignee and the board's lead, none on a
/// board with no lead in its team or above.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Owner {
    pub board: BoardPrefix,
    pub team: UserId,
    /// The board's human owner.
    pub board_owner: UserId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<Assignee>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead: Option<UserId>,
}

/// One piece of blocked work.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blocker {
    pub kind: BlockerKind,
    /// The same for the same blocked work across reads.
    pub incident_id: String,
    /// Changes when the blocked work starts again; None while a cycle's histories cannot be attributed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub episode_id: Option<String>,
    /// The primary task.
    pub task: TaskRef,
    /// The other tasks, in cycle order or by priority, at most [`MAX_RELATED`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub related_tasks: Vec<TaskRef>,
    pub owner: Owner,
    /// A stable machine-readable sub-cause.
    pub cause_code: String,
    /// One line, at most [`MAX_CAUSE`] characters, naming tasks by id alone.
    pub cause: String,
    /// Since when the work is blocked; None when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_secs: Option<u64>,
    /// What to do within a lead's or a board owner's authority, at most [`MAX_ACTION`] characters.
    pub next_safe_action: String,
}

impl Blocker {
    /// Whether it names `task`, as its primary task or a related one.
    pub fn names(&self, task: &TaskId) -> bool {
        self.task.task == *task || self.related_tasks.iter().any(|r| r.task == *task)
    }

    /// Whether it names a task of `board`.
    pub fn touches(&self, board: &BoardPrefix) -> bool {
        self.task.board == *board || self.related_tasks.iter().any(|r| r.board == *board)
    }
}

/// A detector that could not judge, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnknownDetector {
    pub kind: BlockerKind,
    pub reason: UnknownReason,
    /// The board it concerns, None for the whole colony.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub board: Option<BoardPrefix>,
    pub detail: String,
}

/// Where `now` came from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Clock {
    /// The server's clock, as every reader shares it.
    #[default]
    Server,
    /// The reader's own clock, the server's unread.
    Local,
}

/// The blocked work found, and the detectors that could not judge.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blockers {
    pub blockers: Vec<Blocker>,
    pub unknown_detectors: Vec<UnknownDetector>,
    pub clock: Clock,
}

impl Blockers {
    /// Those naming a task of `board`, with the colony's unknown detectors and the board's; a related task of another
    /// board keeps its id, board and state alone.
    #[must_use]
    pub fn of_board(&self, board: &BoardPrefix) -> Self {
        let blockers = self
            .blockers
            .iter()
            .filter(|b| b.touches(board))
            .cloned()
            .map(|mut blocker| {
                for related in &mut blocker.related_tasks {
                    if related.board != *board {
                        related.title = None;
                    }
                }
                if blocker.task.board != *board {
                    blocker.task.title = None;
                }
                blocker
            })
            .collect();
        let unknown_detectors =
            self.unknown_detectors.iter().filter(|u| u.board.as_ref().is_none_or(|b| b == board)).cloned().collect();
        Self { blockers, unknown_detectors, clock: self.clock }
    }

    /// Those naming `task`.
    pub fn naming(&self, task: &TaskId) -> Vec<&Blocker> {
        self.blockers.iter().filter(|b| b.names(task)).collect()
    }
}

/// The colony's forge, as the forge's state shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Forge {
    /// No forge announced: its detectors do not apply.
    None,
    /// A forge announced itself.
    Announced,
    /// Its state could not be read.
    Unreadable(String),
}

/// The milestones and board focus that dispatch reads, independently of the tasks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FocusPolicy {
    pub milestones: Vec<Milestone>,
    pub focus: FocusTable,
}

/// What blockers are derived from.
pub struct Sources<'a> {
    /// The boards read.
    pub boards: &'a [Board],
    /// Every task read, of every board.
    pub set: &'a TaskSet,
    /// Boards whose tasks could not be read completely, with why.
    pub unreadable_boards: &'a [(BoardPrefix, String)],
    /// The complete, revision-matched histories of the tasks [`cycle_tasks`] names, oldest event first; a task left out
    /// leaves its cycle unattributed.
    pub histories: &'a BTreeMap<TaskId, Vec<(u64, TaskEvent)>>,
    /// The team directory, naming each board's lead; None when it could not be read, which names no lead and calls no
    /// board leadless.
    pub directory: Option<&'a TeamDirectory>,
    /// The colony's entries; None when they could not be read.
    pub colony: Option<&'a [ColonyEntry]>,
    /// The queue's entries of the ants holding the tasks.
    pub queue: &'a [TaskDue],
    /// The holders whose queue entries could not be read.
    pub failed_holders: &'a BTreeSet<UserId>,
    pub policy: Option<&'a FocusPolicy>,
    pub policy_error: Option<&'a str>,
    pub forge: Forge,
    pub now: DateTime<Utc>,
    pub clock: Clock,
}

/// The tasks in a live wait cycle of `set` at `now`, whose histories [`Sources::histories`] wants.
pub fn cycle_tasks(set: &TaskSet, now: DateTime<Utc>) -> BTreeSet<TaskId> {
    set.wait_cycles(now).into_iter().flatten().collect()
}

/// The ants whose queue entries [`Sources::queue`] wants: those assigned an open task of `set` or holding its live
/// attempt.
pub fn holders(set: &TaskSet) -> BTreeSet<UserId> {
    let mut ants = BTreeSet::new();
    for task in set.tasks().filter(|t| !t.state.is_closed()) {
        if let Some(Assignee::Ant { ant }) = &task.assignee {
            ants.insert(ant.clone());
        }
        ants.extend(task.live_attempt().map(|a| a.ant.clone()));
    }
    ants
}

/// The blocked work `sources` show.
pub fn derive(sources: &Sources<'_>) -> Blockers {
    let mut found = Blockers { clock: sources.clock, ..Blockers::default() };
    for (board, why) in sources.unreadable_boards {
        found.unknown_detectors.push(UnknownDetector {
            kind: BlockerKind::WaitCycle,
            reason: UnknownReason::SourceReadFailed,
            board: Some(board.clone()),
            detail: format!(
                "tasks of board {board} could not all be read, so a cycle through them may be missed: {why}"
            ),
        });
    }
    if sources.directory.is_none() {
        for kind in [BlockerKind::WaitCycle, BlockerKind::UnservedWorker] {
            found.unknown_detectors.push(UnknownDetector {
                kind,
                reason: UnknownReason::SourceReadFailed,
                board: None,
                detail: "the team directory could not be read, so no lead is named and no board called leadless"
                    .to_owned(),
            });
        }
    }
    if let Some(why) = sources.policy_error {
        found.unknown_detectors.push(UnknownDetector {
            kind: BlockerKind::FocusHold,
            reason: UnknownReason::SourceReadFailed,
            board: None,
            detail: format!("milestones and board focus could not be read: {why}"),
        });
    } else if let Some(policy) = sources.policy {
        focus::of(
            sources.set,
            policy,
            sources.now,
            &mut found.blockers,
            &Context { sources, boards: sources.boards.iter().map(|b| (&b.prefix, b)).collect() },
        );
    }
    wait_cycles(sources, &mut found);
    unserved_workers(sources, &mut found);
    match &sources.forge {
        Forge::None => {}
        Forge::Announced | Forge::Unreadable(_) => {
            for kind in [BlockerKind::IdleEligiblePullRequest, BlockerKind::RecurringCiFailure] {
                let (reason, detail) = match &sources.forge {
                    Forge::Unreadable(why) => (UnknownReason::SourceReadFailed, format!("the forge state: {why}")),
                    _ => (UnknownReason::UnsupportedContract, "not judged by this version of ants".to_owned()),
                };
                found.unknown_detectors.push(UnknownDetector { kind, reason, board: None, detail });
            }
        }
    }
    found
}

struct Context<'a> {
    sources: &'a Sources<'a>,
    boards: BTreeMap<&'a BoardPrefix, &'a Board>,
}

impl Context<'_> {
    fn task_ref(&self, id: &TaskId) -> TaskRef {
        let task = self.sources.set.get(id);
        TaskRef {
            task: id.clone(),
            board: id.board(),
            state: task.map_or(TaskState::Open, |t| t.state),
            title: task.filter(|t| !t.untrusted).map(|t| t.title.clone()),
            untrusted: task.is_some_and(|t| t.untrusted),
        }
    }

    fn lead(&self, board: &BoardPrefix) -> Option<UserId> {
        let board = self.boards.get(board)?;
        self.sources.directory?.lead_of(&board.team).ok().cloned()
    }

    /// Whether `board`'s team is known to have no lead: never when the team directory could not be read.
    fn leadless(&self, board: &BoardPrefix) -> bool {
        self.sources.directory.is_some() && self.lead(board).is_none()
    }

    fn owner(&self, id: &TaskId) -> Option<Owner> {
        let board = self.boards.get(&id.board())?;
        Some(Owner {
            board: board.prefix.clone(),
            team: board.team.clone(),
            board_owner: board.owner.clone(),
            assignee: self.sources.set.get(id).and_then(|t| t.assignee.clone()),
            lead: self.lead(&board.prefix),
        })
    }

    fn elapsed(&self, since: Option<DateTime<Utc>>) -> Option<u64> {
        since.map(|since| (self.sources.now - since).to_std().unwrap_or_default().as_secs())
    }
}

fn wait_cycles(sources: &Sources<'_>, found: &mut Blockers) {
    let context = Context { sources, boards: sources.boards.iter().map(|b| (&b.prefix, b)).collect() };
    let cycles = sources.set.wait_cycle_evidence(sources.now, |id| sources.histories.get(id).map(Vec::as_slice));
    for cycle in cycles {
        let WaitCycle { path, evidence } = cycle;
        let tasks = &path[..path.len().saturating_sub(1)];
        let Some(first) = tasks.first() else { continue };
        let Some(owner) = context.owner(first) else { continue };
        let chain = path.iter().map(TaskId::as_str).collect::<Vec<_>>().join(" -> ");
        let leadless: BTreeSet<BoardPrefix> = tasks.iter().map(TaskId::board).filter(|b| context.leadless(b)).collect();
        let mut cause = format!("circular wait over {} tasks: {chain}", tasks.len());
        if !leadless.is_empty() {
            let boards = leadless.iter().map(BoardPrefix::as_str).collect::<Vec<_>>().join(", ");
            let _ = write!(cause, "; no lead on board {boards}");
        }
        let since = evidence.as_ref().map(|e| e.event_at);
        if evidence.is_none() {
            cause.push_str("; since unknown: a history could not be attributed");
        }
        let edge = evidence.as_ref().and_then(|e| {
            e.edges.iter().find(|edge| edge.kind == WaitEdgeKind::Blocks).or_else(|| {
                e.edges.iter().find(|edge| matches!(edge.kind, WaitEdgeKind::TaskWait | WaitEdgeKind::ResultPull))
            })
        });
        let mut action = match edge {
            Some(edge) if edge.kind == WaitEdgeKind::Blocks => {
                format!("`ants task remove-dependency {} {}` breaks it", edge.from, edge.to)
            }
            Some(edge) => format!("Have {}'s attempt replace its wait on {} with a timed wait", edge.from, edge.to),
            None => "`ants task why` on each task names its edges: remove a dependency or replace a wait with a timed \
                     wait"
                .to_owned(),
        };
        action.push_str("; keep required reviews");
        if let Some(edge) = edge
            && context.leadless(&edge.from.board())
            && let Some(board) = context.boards.get(&edge.from.board())
        {
            let _ = write!(action, " (board {} has no lead: {} or an admin acts)", board.prefix, board.owner);
        }
        let cause_code = match (&evidence, leadless.is_empty()) {
            (None, _) => "circular_wait_unattributed",
            (Some(_), true) => "circular_wait",
            (Some(_), false) => "circular_wait_leadless",
        };
        found.blockers.push(Blocker {
            kind: BlockerKind::WaitCycle,
            incident_id: format!("wait_cycle:{}", path.iter().map(TaskId::as_str).collect::<Vec<_>>().join("->")),
            episode_id: evidence.as_ref().map(|e| e.episode_id.clone()),
            task: context.task_ref(first),
            related_tasks: tasks[1..].iter().take(MAX_RELATED).map(|id| context.task_ref(id)).collect(),
            owner,
            cause_code: cause_code.to_owned(),
            cause: bound(&cause, MAX_CAUSE),
            since,
            elapsed_secs: context.elapsed(since),
            next_safe_action: bound(&action, MAX_ACTION),
        });
    }
}

fn unserved_workers(sources: &Sources<'_>, found: &mut Blockers) {
    let context = Context { sources, boards: sources.boards.iter().map(|b| (&b.prefix, b)).collect() };
    let mut by_worker: BTreeMap<(BoardPrefix, &UserId), Vec<&TaskDue>> = BTreeMap::new();
    for due in sources.queue {
        let Assignee::Ant { ant } = &due.holder else { continue };
        let Some(task) = sources.set.get(&due.task) else { continue };
        if task.state.is_closed() || task.state == TaskState::Stalled || !context.boards.contains_key(&due.task.board())
        {
            continue;
        }
        by_worker.entry((due.task.board(), ant)).or_default().push(due);
    }
    let Some(colony) = sources.colony else {
        if !by_worker.is_empty() {
            found.unknown_detectors.push(UnknownDetector {
                kind: BlockerKind::UnservedWorker,
                reason: UnknownReason::SourceReadFailed,
                board: None,
                detail: "the colony's entries could not be read".to_owned(),
            });
        }
        return;
    };
    for ant in sources.failed_holders {
        found.unknown_detectors.push(UnknownDetector {
            kind: BlockerKind::UnservedWorker,
            reason: UnknownReason::SourceReadFailed,
            board: None,
            detail: format!("what is due to {ant} could not be read"),
        });
    }
    for ((board, ant), entries) in by_worker {
        if sources.failed_holders.contains(ant) {
            continue;
        }
        let hold = hold_of(ant, colony, sources.now).filter(|h| h.told());
        let (code, text, hold_since, affected): (&str, String, Option<DateTime<Utc>>, Vec<&TaskDue>) = match hold {
            Some(hold) => (hold.code(), hold.text().to_owned(), hold.since(), entries),
            None => {
                let ready: Vec<&TaskDue> =
                    entries.into_iter().filter(|d| d.reason == DueReason::Ready && !d.is_review()).collect();
                if ready.is_empty() {
                    continue;
                }
                let Some((held, max)) = at_cap(ant, colony, sources.queue, sources.now) else { continue };
                ("at_cap", format!("at its cap, holding {held} of {max} tasks"), None, ready)
            }
        };
        let mut affected = affected;
        affected.sort_by(|a, b| (a.priority, a.since, &a.task).cmp(&(b.priority, b.since, &b.task)));
        affected.dedup_by(|a, b| a.task == b.task);
        let first = affected[0];
        let Some(owner) = context.owner(&first.task) else { continue };
        let waiting = affected.iter().map(|d| d.since).min();
        let since = match (hold_since, waiting) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        let reasons: BTreeSet<&str> = affected.iter().map(|d| d.reason.as_str()).collect();
        let mut cause = format!(
            "{ant} is {text}; {} {} of board {board} {} on it ({})",
            affected.len(),
            if affected.len() == 1 { "task" } else { "tasks" },
            if affected.len() == 1 { "waits" } else { "wait" },
            reasons.into_iter().collect::<Vec<_>>().join(", ")
        );
        if context.leadless(&board) {
            let _ = write!(cause, "; no lead on board {board}");
        }
        let task = &first.task;
        let fix = fix_of(hold, ant);
        let action = format!("{fix}, or `ants task assign {task} PEER` for a task not started");
        found.blockers.push(Blocker {
            kind: BlockerKind::UnservedWorker,
            incident_id: format!("unserved_worker:{board}:{ant}"),
            episode_id: None,
            task: context.task_ref(task),
            related_tasks: affected[1..].iter().take(MAX_RELATED).map(|d| context.task_ref(&d.task)).collect(),
            owner,
            cause_code: code.to_owned(),
            cause: bound(&cause, MAX_CAUSE),
            since,
            elapsed_secs: context.elapsed(since),
            next_safe_action: bound(&action, MAX_ACTION),
        });
    }
}

/// The step that lifts `hold` off `ant`, or with none, its cap.
fn fix_of(hold: Option<Hold>, ant: &UserId) -> String {
    match hold {
        Some(Hold::Offline { .. }) => format!("Start the daemon serving {ant} (`ants colony` lists its machines)"),
        Some(Hold::Paused { .. }) => format!("`ants ant resume {ant}` once the pause's reason is dealt with"),
        Some(Hold::SignedOut { .. }) => format!("Sign {ant}'s harness in on its machine"),
        Some(Hold::Limited { .. }) => format!("Wait for {ant}'s provider limit to clear"),
        Some(Hold::Failing { .. }) => format!("Check {ant}'s harness startup error (`ants colony`)"),
        Some(Hold::Unserved { drain: Some(Drain::ReloadOverdue | Drain::Reloading), .. }) => {
            format!(
                "`ants queue {ant}` shows the prompts holding the drain, `ants ant restart {ant} --now` cancels them"
            )
        }
        Some(Hold::Unserved { drain: Some(Drain::Removal), .. }) => format!("Serve {ant} on another machine"),
        Some(Hold::Unserved { drain: None, .. }) => {
            format!("Check the daemon serving {ant} (`ants doctor`, its logs)")
        }
        Some(Hold::Stopping { .. }) => format!("Wait for {ant}'s daemon to stop and start again"),
        Some(Hold::Silent { .. }) => {
            format!("`ants queue {ant}` shows the silent prompt, `ants cancel {ant} THREAD` cancels it")
        }
        Some(Hold::NotAccepting { .. }) => format!("`ants ant show {ant}` shows its readiness, its daemon's logs why"),
        None => format!("Wait for {ant} to finish a task in hand"),
    }
}

/// `text` on one line, at most `max` characters, cut with an ellipsis.
fn bound(text: &str, max: usize) -> String {
    let line: String = text.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    if line.chars().count() <= max {
        return line;
    }
    let mut cut: String = line.chars().take(max - 1).collect();
    cut.push('…');
    cut
}

#[cfg(test)]
mod tests;
