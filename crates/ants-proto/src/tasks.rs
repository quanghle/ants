//! Tasks: the work of a project, on its [`Board`], each [`Task`] assigned to an ant, a team, a human or none, started
//! by the daemons without a model.
//!
//! Every change of a task is a [`TaskEvent`] in the task log, [`TASKS_BUCKET`], one key per task
//! ([`TaskId::key`]), each message a [`TaskRecord`] holding the event and the task as it left it, so a task's state is
//! the fold of its events ([`Task::fold`]) and its last record. Only `ants keeper` writes the log, by
//! compare-and-set on the key's last message, once it checked the change ([`TaskRequest`]): who may make it
//! ([`Rights`]), its dependencies ([`TaskSet::check_write`]) and at most one live [`Attempt`] ([`Task::apply`]). Which
//! tasks are ready, in which order, and why the others are not, is the same pure rule for every reader
//! ([`TaskSet::why`], [`TaskSet::ready`]).
//!
//! What is due to a daemon's ant, its ready assigned tasks, the tasks whose wait fired and the ready tasks of its team's
//! pool, and what it holds, the tasks of its live attempts, running or parked on a wait, the keeper keeps in
//! [`TASK_QUEUE_BUCKET`] ([`TaskDue`]), keyed by holder then task, which a daemon follows.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::text::{shown_in_line, shown_in_lines};
#[cfg(doc)]
use crate::{BOARDS_BUCKET, TASK_QUEUE_BUCKET, TASKS_BUCKET};
use crate::{ChannelId, Error, Machine, RunId, ThreadId, UserId};

mod blocker;
mod event;
mod milestone;
mod read;
mod ready;
mod request;
mod rights;

/// Whether two review targets name the same pull request, including a page and its bus-forge form.
pub fn same_review_pull(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    if let (Some(a), Some(b)) = (crate::forge::PullPage::parse(a), crate::forge::PullPage::parse(b)) {
        return a.github == b.github
            && a.origin == b.origin
            && a.number == b.number
            && if a.github { a.repo.eq_ignore_ascii_case(&b.repo) } else { a.repo == b.repo };
    }
    let parse = |url: &str| {
        if let Some(pull) = crate::forge::ForgePullUrl::parse(url) {
            return Some(pull);
        }
        let origin = url.trim().split_once("://").and_then(|(scheme, rest)| {
            rest.split_once('/')
                .map(|(host, _)| format!("{}://{}", scheme.to_ascii_lowercase(), host.to_ascii_lowercase()))
        })?;
        crate::forge::canonical_pull(url, &origin)
            .ok()
            .flatten()
            .and_then(|url| crate::forge::ForgePullUrl::parse(&url))
    };
    parse(a).is_some_and(|a| parse(b) == Some(a))
}

pub use blocker::{
    BlockerBatchDraft, BlockerBatchItem, BlockerBatchState, BlockerLedger, BlockerReceipt, BlockerReceiptKey,
    MAX_BLOCKER_BATCH_ITEMS, PendingBlockerBatch, REVIEW_BLOCKER_AFTER_NS, ReviewBlocker, ReviewBlockerDigest,
    ReviewBlockerStatus,
};
pub use event::{
    AnsweredFor, CloseDuplicate, Resolution, ResultAction, ResultHold, ResultResponsibility, TaskChange, TaskDraft,
    TaskEvent, TaskRecord, UNTRUSTED_CREATE,
};
pub use milestone::decide::{
    Decision, DuplicatePlan, DuplicateWorld, Effect, FreshPull, MilestoneWorld, PlanReads, RemovalEvidenceAtApply,
    WorldTask, decide as decide_milestone, decide_focus, plan_duplicate_close,
};
pub use milestone::evidence::{
    BoardTarget, ContainedEvidence, EvidenceSlot, EvidenceTarget, EvidenceUnknownReason, LandedEvidence, LandedSource,
    ObservableArmState, ObservedPrState, PrRemovalEvidence, PreviewInvalidationReason, ResolvedBranchTip,
    TaskRemovalEvidence, VerifiedCandidateEvidence,
};
pub use milestone::policy::{
    BoardPlan, MilestonePolicy, PlanPick, PlanSlot, TaskSchedule, plan_order, prerequisites, prerequisites_since,
};
pub use milestone::record::{
    DuplicateMilestoneMove, DuplicateMove, FocusRecord, FollowUpSpec, LateMergeRef, MilestoneRecord, MovedKey, Pending,
    PendingDuplicate, PendingOp, SkippedFollowUp, SkippedMove,
};
pub use milestone::removal::{
    CandidateDecision, CandidateInvalidation, ContainmentAttestation, DisarmAcceptedRisk, DisarmObservation,
    DisarmResolution, DisarmStatus, DisarmTrigger, FollowUpDraft, KnownArmBaseline, LateMergeAction, LateMergeObserved,
    LateMergeResolution, LateMergeWarning, OutstandingDisarm, PendingRemovalWatch, RemovalAction, RemovalChoice,
    RemovalExposure, RemovalKind, RemovalRecord, RemovalWorkState, ScopeApproval, WatchOrigin, WatchedPr,
    WatchedPrState,
};
pub use milestone::state::{
    BoardFocus, BoardParticipation, CandidateRecord, CandidateVerification, CarriedOut, ChangeMark,
    DuplicateResolution, FocusTable, FoldError, Milestone, ScopeEntry, TaskFacts,
};
pub use milestone::{
    BoardParticipationState, BranchTip, DisarmDraft, DispatchRank, FOCUS_KEY, FocusChange, FocusEvent, FocusHold,
    FocusOp, InviteResponse, MAX_FOLLOW_UPS, MAX_MILESTONE_BATCH, MAX_RELEASE_VERSION, MILESTONE_KEYS, MilestoneChange,
    MilestoneEvent, MilestoneId, MilestoneOp, MilestonePhase, NotReadyReason, RemovalTerms, ScheduleDecision,
    is_full_commit,
};
pub use read::{
    BlockerRef, BoardFocusEntry, BoardFocusView, CandidateView, DEFAULT_MILESTONE_LIST_LIMIT,
    DEFAULT_MILESTONE_TASK_LIMIT, FocusStatus, FreezeException, ListMilestonesFilter, ListMilestonesQuery,
    MAX_MILESTONE_LIST_LIMIT, MAX_MILESTONE_TASK_LIMIT, MilestoneBoardSnapshot, MilestoneBoardSummary, MilestoneCounts,
    MilestoneHeader, MilestoneListItem, MilestoneListSnapshot, MilestoneOverall, MilestoneSnapshot, MilestoneSummary,
    MilestoneTaskScope, MilestoneTaskView, PendingReviewRef, ProjectedNotReady, RemovalPreview, RemovalPreviewItem,
    ShowMilestoneFilter, ShowMilestoneQuery, TASKREAD_SCHEMA_VERSION, TaskDepView, TaskReadDenial, TaskReadOp,
    TaskReadOutcome, TaskReadReply, TaskReadRequest, TaskReadRoute, TaskWhySnapshot, Viewer, parse_task_cursor,
    task_cursor,
};
pub use ready::{
    NotReady, ResultIndex, TaskSet, WaitCycle, WaitCycleEvidence, WaitEdgeEvidence, WaitEdgeKind, ready_order,
};
pub use request::{DueReason, TaskDue, TaskOp, TaskOutcome, TaskReply, TaskRequest, due_order, task_due_key};
pub use rights::{Requester, Rights};

/// Most characters a task's title has: one line.
pub const MAX_TASK_TITLE: usize = 200;
/// Most characters a task's body has.
pub const MAX_TASK_BODY: usize = 16_000;
/// Most characters a task's acceptance has: what must hold for the task to be done.
pub const MAX_TASK_ACCEPTANCE: usize = 4_000;
/// Most characters of a reason (a close, a release, a stall, a reopening) or of a note on a task.
pub const MAX_TASK_REASON: usize = 2_000;
/// Most characters of a short field of a task: an area, a link's parts, a wait's reference, a branch's name.
pub const MAX_TASK_FIELD: usize = 500;
/// Most dependencies a task has.
pub const MAX_TASK_DEPS: usize = 64;
/// Most links a task has.
pub const MAX_TASK_LINKS: usize = 32;
/// Most threads a task keeps, one per assignee it had.
pub const MAX_TASK_THREADS: usize = 32;
/// Most characters of the reason an attempt gives for using no trail ([`NoTrail`]).
pub const MAX_NO_TRAIL: usize = 500;
/// Most trail runs an attempt keeps linked ([`Attempt::trail_runs`]).
pub const MAX_TRAIL_RUNS: usize = 32;
/// The lowest priority, 0 being the highest.
pub const MAX_PRIORITY: u8 = 4;
/// Most child numbers a task id has: `sq-1rm.2.1.3` is as deep as tasks go.
pub const MAX_TASK_DEPTH: usize = 3;
/// The highest child number.
pub const MAX_CHILD: u32 = 9_999;
/// Most rules a board's review policy has ([`Board::reviews`]).
pub const MAX_REVIEW_RULES: usize = 8;
/// How many attempts ending lost or stalled stall a task, since it was created or a human or its board's lead last
/// reopened or assigned it ([`Task::misses`]): the next lost attempt leaves it stalled rather than due again.
pub const MAX_MISSES: u32 = 3;
/// Most characters of a board's prefix and of a task id's base.
const MAX_ID_PART: usize = 16;

/// Whether `s` is a board prefix: 1-16 of `a-z` and `0-9`, starting with a letter.
fn valid_prefix(s: &str) -> bool {
    (1..=MAX_ID_PART).contains(&s.len())
        && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && s.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
}

/// Whether `s` is a task id's base: 1-16 of `a-z` and `0-9`.
fn valid_base(s: &str) -> bool {
    (1..=MAX_ID_PART).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

/// The child number `s` is: 1 to [`MAX_CHILD`] in decimal, no leading zero.
fn child_number(s: &str) -> Option<u32> {
    if s.is_empty() || s.len() > 4 || s.starts_with('0') || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok().filter(|n| (1..=MAX_CHILD).contains(n))
}

/// The prefix of a [`Board`] and of the ids of its tasks, such as `sq`: 1-16 of `a-z` and `0-9`, starting with a
/// letter, so it holds no `-` and a task id's first `-` ends it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(try_from = "String", into = "String")]
pub struct BoardPrefix(String);

impl BoardPrefix {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for BoardPrefix {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self, Error> {
        if valid_prefix(s) { Ok(Self(s.to_owned())) } else { Err(Error::InvalidBoardPrefix(s.to_owned())) }
    }
}

impl TryFrom<String> for BoardPrefix {
    type Error = Error;
    fn try_from(s: String) -> Result<Self, Error> {
        s.parse()
    }
}

impl From<BoardPrefix> for String {
    fn from(prefix: BoardPrefix) -> String {
        prefix.0
    }
}

impl fmt::Display for BoardPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A task's id: its board's prefix, `-`, a base of 1-16 of `a-z` and `0-9` the keeper picks, then up to
/// [`MAX_TASK_DEPTH`] child numbers, each `.` and 1 to [`MAX_CHILD`]: `sq-1rm`, its child `sq-1rm.2`. A dotted id is a
/// child of the id without its last number, which waits for it ([`TaskSet::why`]).
///
/// Ids order by board, then base, then child numbers compared as numbers, so `sq-a.2` comes before `sq-a.10`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(try_from = "String", into = "String")]
pub struct TaskId(String);

impl TaskId {
    /// The id of the task `base` of board `board`.
    pub fn new(board: &BoardPrefix, base: &str) -> Result<Self, Error> {
        format!("{board}-{base}").parse()
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The prefix of its board.
    pub fn board(&self) -> BoardPrefix {
        BoardPrefix(self.parts().0.to_owned())
    }

    /// Its base, without the board's prefix and the child numbers.
    pub fn base(&self) -> &str {
        self.parts().1
    }

    /// Its child numbers, none for a top-level task.
    pub fn path(&self) -> Vec<u32> {
        self.parts().2.split('.').filter(|n| !n.is_empty()).filter_map(child_number).collect()
    }

    /// Its depth: how many child numbers it has.
    pub fn depth(&self) -> usize {
        self.parts().2.matches('.').count()
    }

    /// The id it is a child of, None for a top-level task.
    pub fn parent(&self) -> Option<Self> {
        let (head, _) = self.0.rsplit_once('.')?;
        Some(Self(head.to_owned()))
    }

    /// The id of its child `n`.
    pub fn child(&self, n: u32) -> Result<Self, Error> {
        format!("{self}.{n}").parse()
    }

    /// Whether it is `other` or beneath it, down the dotted ids.
    pub fn is_under(&self, other: &Self) -> bool {
        self == other || self.0.strip_prefix(other.as_str()).is_some_and(|rest| rest.starts_with('.'))
    }

    /// Its key in [`TASKS_BUCKET`]: the id with its first `-` a `.`, so `sq-1rm.2` is `sq.1rm.2`, the keys of a
    /// board are `sq.>` and those beneath a task `sq.1rm.>`.
    pub fn key(&self) -> String {
        self.0.replacen('-', ".", 1)
    }

    /// The id whose key is `key` ([`TaskId::key`]).
    pub fn from_key(key: &str) -> Result<Self, Error> {
        let Some((board, rest)) = key.split_once('.') else { return Err(Error::InvalidTaskId(key.to_owned())) };
        format!("{board}-{rest}").parse()
    }

    /// The prefix, the base and the child numbers with their dots.
    fn parts(&self) -> (&str, &str, &str) {
        let (board, rest) = self.0.split_once('-').expect("a checked task id");
        let at = rest.find('.').unwrap_or(rest.len());
        (board, &rest[..at], &rest[at..])
    }
}

impl FromStr for TaskId {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self, Error> {
        let invalid = || Error::InvalidTaskId(s.to_owned());
        let (board, rest) = s.split_once('-').ok_or_else(invalid)?;
        let mut parts = rest.split('.');
        let base = parts.next().unwrap_or_default();
        let path: Vec<&str> = parts.collect();
        let valid = valid_prefix(board)
            && valid_base(base)
            && path.len() <= MAX_TASK_DEPTH
            && path.iter().all(|n| child_number(n).is_some());
        if valid { Ok(Self(s.to_owned())) } else { Err(invalid()) }
    }
}

impl TryFrom<String> for TaskId {
    type Error = Error;
    fn try_from(s: String) -> Result<Self, Error> {
        s.parse()
    }
}

impl From<TaskId> for String {
    fn from(id: TaskId) -> String {
        id.0
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Ord for TaskId {
    fn cmp(&self, other: &Self) -> Ordering {
        let (board, base, _) = self.parts();
        let (other_board, other_base, _) = other.parts();
        (board, base, self.path()).cmp(&(other_board, other_base, other.path()))
    }
}

impl PartialOrd for TaskId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// What kind of work a task is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskKind {
    #[default]
    Task,
    Bug,
    /// A review of another task's work, a child of the task it reviews.
    Review,
    /// A ruling only its assignee may make.
    Decision,
    /// A task whose work is its children.
    Epic,
}

impl TaskKind {
    /// Whether it is the default kind, [`TaskKind::Task`].
    pub fn is_task(&self) -> bool {
        *self == Self::Task
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Task => "task",
            Self::Bug => "bug",
            Self::Review => "review",
            Self::Decision => "decision",
            Self::Epic => "epic",
        }
    }
}

/// Where a task stands, each state naming who acts next.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    /// Waiting to be started: ready once nothing blocks it ([`TaskSet::why`]).
    Open,
    /// An attempt is live and working on it.
    Active,
    /// Its live attempt is parked on a [`Wait`].
    Waiting,
    /// Nothing moves it: its assignee's lead, then the team forest, then the board's owner is told.
    Stalled,
    /// Left until a time ([`Task::defer_until`]), then ready again.
    Deferred,
    Done,
    Failed,
}

impl TaskState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Active => "active",
            Self::Waiting => "waiting",
            Self::Stalled => "stalled",
            Self::Deferred => "deferred",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }

    /// Whether the task is closed, done or failed: a closed task blocks nothing and holds no parent back.
    pub fn is_closed(self) -> bool {
        matches!(self, Self::Done | Self::Failed)
    }
}

/// Who a task is assigned to.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Assignee {
    Ant {
        ant: UserId,
    },
    /// A team: any of the ants under it may pull the task, the first to start an attempt taking it.
    Team {
        team: UserId,
    },
    /// A human: the task enters no ant's queue.
    Human {
        human: UserId,
    },
}

impl Assignee {
    /// The ant, team or human assigned.
    pub fn user(&self) -> &UserId {
        match self {
            Self::Ant { ant } => ant,
            Self::Team { team } => team,
            Self::Human { human } => human,
        }
    }

    pub fn is_ant(&self, id: &UserId) -> bool {
        matches!(self, Self::Ant { ant } if ant == id)
    }
}

impl fmt::Display for Assignee {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ant { ant } => write!(f, "{ant}"),
            Self::Team { team } => write!(f, "team {team}"),
            Self::Human { human } => write!(f, "human {human}"),
        }
    }
}

/// How a task depends on another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DepKind {
    /// The other task blocks this one: this one is not ready while the other is open.
    Blocks,
    /// The other task is this one's parent, which waits for it, as a dotted id's parent does.
    ParentChild,
    /// This task was found while working on the other: informs only.
    DiscoveredFrom,
    /// Informs only.
    Related,
}

impl DepKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blocks => "blocks",
            Self::ParentChild => "parent_child",
            Self::DiscoveredFrom => "discovered_from",
            Self::Related => "related",
        }
    }

    /// The kind a dependency added to or removed from an existing task has, as named: `blocks` or `related`. A parent
    /// is a dotted id's, and a task is discovered from another once, when it is created.
    pub fn named_for_change(name: &str) -> Option<Self> {
        match name.trim() {
            "blocks" => Some(Self::Blocks),
            "related" => Some(Self::Related),
            _ => None,
        }
    }

    /// How a task shows the dependency it has: the other task blocks it, so `blocked by`; the others as
    /// [`DepKind::as_str`].
    pub fn shown(self) -> &'static str {
        match self {
            Self::Blocks => "blocked by",
            other => other.as_str(),
        }
    }

    /// Whether the dependency gates readiness: only blocks and parent-child do.
    pub fn gates(self) -> bool {
        matches!(self, Self::Blocks | Self::ParentChild)
    }
}

/// A typed dependency of a task on the task `on`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Dependency {
    pub kind: DepKind,
    pub on: TaskId,
}

/// Where a task's work or its references are.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Link {
    Branch {
        name: String,
    },
    /// A pull request named as the task's result, with the commits it merged as once known.
    PullRequest {
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        number: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        merged: Option<MergedPull>,
    },
    /// A reference in another system, such as a bd issue or spec requirement: `{system: "bd", id: "ants-r0ilb.3"}`.
    External {
        system: String,
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        url: Option<String>,
    },
    /// A named HTTPS reference, unique on its task by the exact URL.
    Reference {
        label: String,
        url: String,
    },
}

/// The commits of a pull request the forge reported merged, as far as it told them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MergedPull {
    /// The pull request's head commit when it merged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// The commit the merge made on the target branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge: Option<String>,
}

impl MergedPull {
    /// Whether the forge told a commit of the merge.
    pub fn is_known(&self) -> bool {
        self.head.is_some() || self.merge.is_some()
    }

    fn check(&self) -> Result<(), String> {
        for (what, sha) in [("head", &self.head), ("merge", &self.merge)] {
            if let Some(sha) = sha
                && !is_commit_sha(sha)
            {
                return Err(format!("a merged pull request's {what} is a commit of 1-64 hex digits"));
            }
        }
        Ok(())
    }
}

/// The reason of a close as done that overrides the wait for the result pull request `url`, which has not landed: a
/// board lead or a human closing so says it in the close, cut to [`MAX_TASK_REASON`] characters.
pub fn override_reason(url: &str, reason: &str) -> String {
    let text = format!("override: result pull request {url} not landed; {}", reason.trim());
    if text.chars().count() <= MAX_TASK_REASON {
        return text;
    }
    let mut cut: String = text.chars().take(MAX_TASK_REASON - 1).collect();
    cut.push('\u{2026}');
    cut
}

/// Whether `sha` names a commit as a pull request's merge records it: 1 to 64 hex digits, a SHA-256 object name at
/// most.
pub fn is_commit_sha(sha: &str) -> bool {
    !sha.is_empty() && sha.len() <= 64 && sha.bytes().all(|b| b.is_ascii_hexdigit())
}

impl Link {
    fn reference_url(&self) -> Option<&str> {
        match self {
            Self::Reference { url, .. } => Some(url),
            _ => None,
        }
    }

    /// Whether a task holding `self` needs no link `other`: the same, or the same pull request with its merge recorded
    /// where `other` records none.
    pub fn covers(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::PullRequest { url, number, merged }, Self::PullRequest { url: u, number: n, merged: m }) => {
                url == u && number == n && (merged == m || (merged.is_some() && m.is_none()))
            }
            _ => self == other,
        }
    }

    /// Whether `self`, a link of a task, is the pull request `other` records a merge on: the same URL and number.
    pub fn records(&self, other: &Self) -> bool {
        matches!((self, other), (
            Self::PullRequest { url, number, .. },
            Self::PullRequest { url: u, number: n, merged: Some(_) },
        ) if url == u && number == n)
    }

    fn check(&self) -> Result<(), String> {
        match self {
            Self::Branch { name } => check_field("branch name", name),
            Self::PullRequest { url, merged, .. } => {
                check_field("pull request url", url)?;
                merged.as_ref().map_or(Ok(()), MergedPull::check)
            }
            Self::External { system, id, url } => {
                check_field("external system", system)?;
                check_field("external id", id)?;
                url.as_deref().map_or(Ok(()), |url| check_field("external url", url))
            }
            Self::Reference { label, url } => {
                check_field("reference label", label)?;
                check_reference_url(url)
            }
        }
    }
}

/// The thread a task's work goes to for one assignee: every attempt, wake and notice of the task for that assignee.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskThread {
    pub assignee: Assignee,
    pub thread: ThreadId,
    /// The channel the thread started in, the one its board named then ([`Board::channel`]): its top-level post there
    /// is the ant's, and the answers to the ant's wakes on it are posted there. It keeps it whatever the board names
    /// later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<ChannelId>,
}

/// How an attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AttemptEnd {
    /// The task was closed as done.
    Done,
    /// The task was closed as failed.
    Failed,
    /// The task was released, to its next assignee or none.
    Released,
    /// The daemon or the session holding it went: the task is open again, its assignee kept.
    Lost,
    /// Its daemon's orderly stop cut it (a restart, an upgrade, a stop, a config reload's drain): the task is open again,
    /// its assignee kept, and no miss is counted.
    Interrupted,
    /// The task stalled under it.
    Stalled,
}

impl AttemptEnd {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Released => "released",
            Self::Lost => "lost",
            Self::Interrupted => "interrupted",
            Self::Stalled => "stalled",
        }
    }

    /// Whether the end counts as a miss towards the attempts that stall a task: lost or stalled.
    pub fn is_miss(self) -> bool {
        matches!(self, Self::Lost | Self::Stalled)
    }
}

/// When and how an attempt ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Ending {
    pub end: AttemptEnd,
    pub at: DateTime<Utc>,
}

/// A branch an attempt works on, and whether it holds commits its remote lacks, as the daemon saw at a turn's end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Branch {
    pub name: String,
    pub unpushed: bool,
}

/// Whether an attempt needs trail evidence before development and `task_done` done, as the daemon starting it
/// decided ([`Attempt::trails`]): required, or exempt by one of the switches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "rule", rename_all = "snake_case")]
pub enum AttemptTrails {
    /// Development and a fenced close as done need a linked trail run or a recorded `no_trail` reason.
    #[default]
    Required,
    Exempt {
        by: TrailExemption,
    },
}

impl AttemptTrails {
    pub fn is_required(self) -> bool {
        self == Self::Required
    }
}

/// What exempts an attempt from using a trail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TrailExemption {
    /// The task's kind: a decision's turn is a ruling.
    Kind,
    /// The task's `no_trail` flag ([`Task::no_trail`]).
    Task,
    /// The config of the attempt's ant.
    Ant,
    /// The colony's settings.
    Colony,
}

impl TrailExemption {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Kind => "kind",
            Self::Task => "task",
            Self::Ant => "ant",
            Self::Colony => "colony",
        }
    }
}

/// Why an attempt used no trail, as its `task_done` gave it ([`TaskChange::Closed`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NoTrail {
    /// 1 to [`MAX_NO_TRAIL`] characters.
    pub reason: String,
    /// Whether the task was of untrusted origin, its attempt allowed only saved trails: a human may save one for that
    /// kind of work.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub untrusted: bool,
}

/// One attempt at a task: an ant's work on it, started and ended by the daemon serving the ant. Its fencing number is
/// the stream sequence of its start in the log, which the record of the start cannot hold itself: a reader settles it
/// ([`TaskRecord::settle`]). A change made under an attempt names its fence; one naming an attempt no longer live is
/// refused ([`Task::check_fence`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Attempt {
    /// The stream sequence of the attempt's start in [`TASKS_BUCKET`]; 0 only in the record of the start itself.
    pub fence: u64,
    pub ant: UserId,
    /// The thread the attempt works on, the task's thread for the ant.
    pub thread: ThreadId,
    /// The machine whose daemon started it and holds it.
    pub machine: Machine,
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<Branch>,
    /// How it ended; None while it is live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<Ending>,
    /// Whether it needs a trail before development and `task_done` done, set at its start.
    pub trails: AttemptTrails,
    /// The trail runs started with `run_trail` from its thread while it was live, the first [`MAX_TRAIL_RUNS`]
    /// ([`TaskChange::AttemptTrailRun`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trail_runs: Vec<RunId>,
    /// Why it uses no trail, as `task(action: "no_trail")` recorded it on its thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_trail: Option<NoTrail>,
}

impl Attempt {
    pub fn is_live(&self) -> bool {
        self.ended.is_none()
    }

    /// Whether `task_done` done is refused under it for want of a trail: a trail is required, and it has neither a
    /// trail run linked nor a reason for none.
    pub fn lacks_trail(&self) -> bool {
        self.trails.is_required() && self.trail_runs.is_empty() && self.no_trail.is_none()
    }
}

/// What a task waits on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WaitKind {
    /// Another task closing; the reference is its id.
    Task,
    /// A pull request: what blocks it changing, its merge or its close; the reference is its url, or none for the
    /// task's own, the latest pull request linked as its result ([`Link::PullRequest`]).
    PullRequest,
    /// A CI run ending; the reference names it.
    CiRun,
    /// A background command of the attempt's session exiting; the reference names it.
    Command,
    /// A person answering on the attempt's thread; the reference is the human's or ant's id.
    Person,
    /// Missing input supplied explicitly by the named human or ant, or by a lead of the board.
    Input,
    /// A time: the wait fires at its deadline, and has no reference.
    Time,
    /// The review tasks its board's review policy names ([`Board::reviews`]), which the keeper creates as the task's
    /// children, or opens again for a new head, as the wait is set: it fires once each review of this wait is closed,
    /// or one is closed asking for changes ([`ReviewVerdict::Changes`]) or as failed, not made. The reference is the head under review, a commit; none reopens
    /// every review closed before.
    Review,
}

impl WaitKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Task => "task",
            Self::PullRequest => "pull_request",
            Self::CiRun => "ci_run",
            Self::Command => "command",
            Self::Person => "person",
            Self::Input => "input",
            Self::Time => "time",
            Self::Review => "review",
        }
    }
}

/// How a wait fired.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WaitOutcome {
    /// What it waited on happened.
    Fired,
    /// The person waited on answered on the attempt's thread: the answer is the ant's prompt, so no wake follows.
    Answered,
    /// The missing input was explicitly supplied; the dispatcher wakes the attempt with it.
    Supplied,
    /// Its deadline passed first.
    Deadline,
    /// It can no longer fire: what it waited on is gone.
    CannotFire,
}

/// A wait as the ant names it: what it waits on and until when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct WaitSpec {
    pub kind: WaitKind,
    /// What it waits on, as [`WaitKind`] says; None only for a time, or the task's own pull request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<String>,
    /// When the wait gives up, waking its owner; a time's wait fires then.
    pub deadline: DateTime<Utc>,
    /// The pull request the keeper resolved for a review wait, stored on the wait it arms; a requester names none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_target: Option<String>,
}

impl WaitSpec {
    fn check(&self) -> Result<(), String> {
        Self::check_target(self.kind, self.review_target.as_deref())?;
        match (self.kind, self.on.as_deref()) {
            (WaitKind::Time, None) => Ok(()),
            (WaitKind::Time, Some(_)) => Err("a wait on a time names nothing to wait on".to_owned()),
            (WaitKind::PullRequest | WaitKind::Review, None) => Ok(()),
            (kind, None) => Err(format!("a wait on a {} names what it waits on", kind.as_str())),
            (WaitKind::Task, Some(on)) => on.parse::<TaskId>().map(drop).map_err(|e| e.to_string()),
            (WaitKind::Person | WaitKind::Input, Some(on)) => on.parse::<UserId>().map(drop).map_err(|e| e.to_string()),
            (_, Some(on)) => check_field("wait reference", on),
        }
    }

    fn check_target(kind: WaitKind, target: Option<&str>) -> Result<(), String> {
        if let Some(target) = target {
            if kind != WaitKind::Review {
                return Err("only a wait on review has a review target".to_owned());
            }
            check_field("review target pull request url", target)?;
        }
        Ok(())
    }
}

/// The wait a task's live attempt is parked on, kept once fired until the next one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Wait {
    pub kind: WaitKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<String>,
    pub deadline: DateTime<Utc>,
    /// The pull request the keeper resolved when it armed a review wait; the author's daemon needs no forge state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_target: Option<String>,
    /// Blocking reviewers this round asks apart from policy, set by the keeper.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub standing: Vec<crate::forge::ForgeMember>,
    /// Policy aspects or blocking reviewers this round cannot ask, set by the keeper.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gaps: Vec<ReviewGap>,
    /// Pull request blockers the attempt's last wake told it to clear. Kept on a replacement wait on the same pull
    /// request; a check that sees a different state updates it. Empty means none known, not that none exist.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub told_blockers: Vec<String>,
    /// The attempt it was set under.
    pub fence: u64,
    pub set_at: DateTime<Utc>,
    /// For an input wait, the stream sequence of its declaration, settled when the record is read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    /// When and how it fired; None while it is armed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fired: Option<WaitFiring>,
}

impl Wait {
    /// The blockers a checker may mark on an armed pull request wait: bounded, distinct, single-line evidence.
    pub fn check_blockers(kind: WaitKind, blockers: &[String]) -> Result<(), String> {
        if !blockers.is_empty() && kind != WaitKind::PullRequest {
            return Err("only a pull request wait names told blockers".to_owned());
        }
        if blockers.len() > 20 {
            return Err("a pull request wait names at most 20 told blockers".to_owned());
        }
        let mut seen = std::collections::BTreeSet::new();
        for blocker in blockers {
            check_field("pull request blocker", blocker)?;
            if blocker.chars().count() > 200 || blocker.chars().any(char::is_control) || !seen.insert(blocker) {
                return Err("a pull request blocker is a distinct single line of at most 200 characters".to_owned());
            }
        }
        Ok(())
    }

    /// Stable ID of this wait's wake, shared by the dispatcher and task status readers.
    pub fn wake_id(&self, task: &TaskId) -> String {
        Self::wake_id_for(task, self.fence, self.set_at, self.revision)
    }

    /// Stable wake ID derived from a wait declaration in task history.
    pub fn wake_id_for(task: &TaskId, fence: u64, set_at: DateTime<Utc>, revision: Option<u64>) -> String {
        match revision {
            Some(revision) => format!("task:{task}:{fence}:input:{revision}"),
            None => format!("task:{task}:{fence}:wait:{}", set_at.timestamp_micros()),
        }
    }

    pub fn is_armed(&self) -> bool {
        self.fired.is_none()
    }
}

/// When and how a wait fired.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct WaitFiring {
    pub outcome: WaitOutcome,
    pub at: DateTime<Utc>,
    /// Who supplied the input, for [`WaitOutcome::Supplied`]; for [`WaitOutcome::Answered`], who answered for the
    /// person waited on, when not that person.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supplier: Option<UserId>,
    /// What the check that fired it saw, as the daemon tells the ant: a pull request's state, from the saved trail
    /// `pr-blocked`; a CI run's conclusion, from the saved trail `ci-run`; the reviews' verdicts, or that one was not
    /// made; or why it can never
    /// fire. For supplied input, the input itself. Data, not instructions; at most [`MAX_TASK_REASON`] characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
}

/// A task: one piece of a project's work, the last [`TaskRecord`] of its key in [`TASKS_BUCKET`] and the fold of its
/// [`TaskEvent`]s.
///
/// Readers should treat unknown fields as additions, not errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Task {
    pub id: TaskId,
    /// One line of 1 to [`MAX_TASK_TITLE`] characters.
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub body: String,
    /// What must hold for the task to be done.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub acceptance: String,
    pub kind: TaskKind,
    /// 0 (the highest) to [`MAX_PRIORITY`].
    pub priority: u8,
    /// The area of work, which an ant's capabilities name to pull it from its team's pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub area: Option<String>,
    /// Who works on it; None leaves it in its board's pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<Assignee>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deps: Vec<Dependency>,
    pub state: TaskState,
    /// Until when a deferred task is left.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defer_until: Option<DateTime<Utc>>,
    /// Why it is in its state, when a close, a release, a stall or a reopening said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Its thread for each assignee it had, the latest last.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub threads: Vec<TaskThread>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<Link>,
    /// Its latest attempt, live while it has not ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<Attempt>,
    /// How many attempts were started.
    pub attempts: u32,
    /// How many attempts ended lost or stalled since it was created, or a human or its board's lead last reopened or
    /// assigned it: at [`MAX_MISSES`] it stalls.
    pub misses: u32,
    /// The wait its live attempt is parked on, or the last one, fired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<Wait>,
    /// The thread it was created on, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<ThreadId>,
    /// Whether it was created from outside trust, on an untrusted thread or by a webhook: its text is data, never
    /// instructions, and it waits in its board lead's triage, due to no one, until [`Task::accepted`].
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub untrusted: bool,
    /// Who took an untrusted task out of triage, and when: a human or the board's lead, assigning it or accepting it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted: Option<Acceptance>,
    /// Of a review task, created by the keeper as its board's review policy names it: what it reviews.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review: Option<ReviewOf>,
    /// Whether its attempts are exempt from using a trail ([`TrailExemption::Task`]), as its creator or an update set.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_trail: bool,
    /// Whether its assignment to an ant is recoverable: ready and unstarted past its assigned clock while its ant is
    /// held, at its cap or served by no daemon, it goes back to its board's pool once ([`TaskChange::Recovered`]).
    /// Never of a review or a decision, nor of a task assigned to other than an ant.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recoverable: bool,
    /// Of a review closed as done: its verdict, the reason saying what to change for [`ReviewVerdict::Changes`]. A review
    /// closed as failed was not made, and has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<ReviewVerdict>,
    /// Of a task closed as a duplicate: its original, which its dependents and its milestone follow. Reopening it
    /// clears it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duplicate_of: Option<TaskId>,
    pub created_by: UserId,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// The stream sequence of its last record that moved it in the dependency graph
    /// ([`TaskChange::moves_graph`]): settled on read ([`TaskRecord::settle`]), 0 before any did.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub graph_seq: u64,
    /// The stream sequence of its last record that changed its priority: settled on read ([`TaskRecord::settle`]), 0
    /// before any did. A focus holds no P0 task, so a change of priority can lift a hold.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub priority_seq: u64,
    /// Pull requests linked to it after it was removed from a milestone not yet complete, waiting for the keeper to
    /// add them to the removal's watch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_removal_watches: Vec<PendingRemovalWatch>,
    /// Of a task closed as a duplicate: what its close left to change on other keys, until the keeper records it
    /// settled ([`TaskChange::DuplicateSettled`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_duplicate: Option<Box<PendingDuplicate>>,
    /// Responsibility for the current unlanded result, including an explicit handoff, hold or abandonment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_responsibility: Option<ResultResponsibility>,
    /// Earlier recorded results, retained when a newer linked result is acted on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub result_responsibilities: Vec<ResultResponsibility>,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// What a review task reviews of its parent, the task waiting on review ([`WaitKind::Review`]): the aspect a rule of the
/// board's review policy names, the head and pull request under review, and the wait it answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ReviewOf {
    /// The aspect of the work it reviews, as the rule names it, such as `architecture` or `code`.
    pub aspect: String,
    /// The reviewer whose standing change request this child asks about; it covers no policy aspect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standing: Option<crate::forge::ForgeMember>,
    /// The commit under review, as the parent's wait named it; none when it named none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// The URL of the pull request under review: the parent's latest linked as its result ([`Link::PullRequest`]) that
    /// the colony's forge does not hold closed without landing, else its latest linked, kept current as the parent links
    /// another or one closes while the review is open; none while the parent links none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_request: Option<String>,
    /// When the parent's wait on review it answers was set ([`Wait::set_at`]): a review answers one wait, and a later
    /// wait asks it again ([`TaskChange::ReviewAsked`]).
    pub round: DateTime<Utc>,
}

/// A policy aspect or a standing reviewer a review round could not ask.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum ReviewGap {
    Aspect { aspect: String, reason: String },
    Reviewer { reviewer: crate::forge::ForgeMember, reason: String },
}

impl ReviewOf {
    /// Whether two heads name the same reviewed commit, without treating a prefix as exact.
    pub fn same_head(a: &str, b: &str) -> bool {
        a.eq_ignore_ascii_case(b)
    }

    /// Whether a head names a complete Git object ID.
    pub fn exact_head(head: &str) -> bool {
        matches!(head.len(), 40 | 64) && is_commit_sha(head)
    }

    /// Whether both URLs name the same pull request, including a page and hash form on its own origin.
    pub fn same_pull(a: &str, b: &str) -> bool {
        same_review_pull(a, b)
    }
}

/// The verdict of a review closed as done ([`TaskChange::Closed`]): the work approved, or changes asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReviewVerdict {
    Approve,
    Changes,
}

impl ReviewVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Approve => "approve",
            Self::Changes => "changes",
        }
    }
}

/// One rule of a board's review policy: who reviews `aspect` of a task waiting on review.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ReviewRule {
    /// What is reviewed: 1-64 of `a-z`, `0-9` and `-`, such as `architecture` or `code`.
    pub aspect: String,
    /// Who reviews it: a named ant or human; or, for a team, the ant under it with the fewest open reviews, other than
    /// the author and the task's other reviewers, ties by name.
    pub by: Assignee,
    /// A named peer to use when the primary authored the colony-forge pull request. Without colony-forge
    /// provenance, the alternate applies when the primary worked on the task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alternate: Option<Assignee>,
}

/// Who took a task of untrusted origin out of triage, and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Acceptance {
    pub by: UserId,
    pub at: DateTime<Utc>,
}

impl Task {
    /// The pull request a wait names, explicitly or as the latest link of this task.
    pub fn wait_pull<'a>(&'a self, on: Option<&'a str>) -> Option<&'a str> {
        on.or_else(|| {
            self.links.iter().rev().find_map(|link| match link {
                Link::PullRequest { url, .. } => Some(url.as_str()),
                _ => None,
            })
        })
    }

    /// Whether it waits in its board lead's triage: of untrusted origin and not accepted yet. It is ready for no one.
    pub fn in_triage(&self) -> bool {
        self.untrusted && self.accepted.is_none()
    }

    /// Its live attempt, if any: the log holds at most one per task.
    pub fn live_attempt(&self) -> Option<&Attempt> {
        self.attempt.as_ref().filter(|a| a.is_live())
    }

    /// The pull request that is the task's result and has not landed: the latest one linked, as a wait with no `on`
    /// takes it, unless it recorded a merge ([`MergedPull`]), so closing the task as done waits for it. A pull request
    /// that carried the commits of an earlier one, linked after it, so lands the task. None for a task with no pull
    /// request linked, a review and a decision, whose work no pull request carries.
    pub fn unlanded_result(&self) -> Option<&str> {
        if matches!(self.kind, TaskKind::Review | TaskKind::Decision) {
            return None;
        }
        self.links
            .iter()
            .rev()
            .find_map(|link| match link {
                Link::PullRequest { url, merged, .. } => Some((url, merged)),
                _ => None,
            })
            .filter(|(_, merged)| !merged.as_ref().is_some_and(MergedPull::is_known))
            .map(|(url, _)| url.as_str())
    }

    /// The responsibility recorded for this task's current result, not for a later replacement.
    pub fn result_responsibility(&self) -> Option<&ResultResponsibility> {
        let url = self.unlanded_result()?;
        self.result_responsibility.as_ref().filter(|r| r.url == url)
    }

    /// Responsibility for any linked result, including an inherited obligation after a newer link.
    pub fn result_for(&self, url: &str) -> Option<&ResultResponsibility> {
        self.result_responsibility
            .as_ref()
            .filter(|r| r.url == url)
            .or_else(|| self.result_responsibilities.iter().find(|r| r.url == url))
    }

    /// Whether this task links `url` and has not recorded its landing.
    pub fn result_unlanded(&self, url: &str) -> bool {
        self.links.iter().any(|link| {
            matches!(link, Link::PullRequest { url: linked, merged, .. }
            if linked == url && !merged.as_ref().is_some_and(MergedPull::is_known))
        })
    }

    /// Whether this task recorded a landing of this exact URL.
    pub fn result_landed(&self, url: &str) -> bool {
        self.links.iter().any(|link| {
            matches!(link, Link::PullRequest { url: linked, merged, .. }
            if linked == url && merged.as_ref().is_some_and(MergedPull::is_known))
        })
    }

    /// All stored result responsibilities, newest field first.
    pub fn result_records(&self) -> impl Iterator<Item = &ResultResponsibility> {
        self.result_responsibility.iter().chain(self.result_responsibilities.iter())
    }

    /// Whether a task is live and has a named responsible person, not a pool or a team.
    pub fn has_result_owner(&self) -> bool {
        !self.state.is_closed()
            && !self.in_triage()
            && matches!(&self.assignee, Some(Assignee::Ant { .. } | Assignee::Human { .. }))
    }

    /// Check that a change made under the attempt of fence `fence`, if any, is made under the live attempt.
    pub fn check_fence(&self, fence: Option<u64>) -> Result<(), TaskRefusal> {
        let Some(fence) = fence else { return Ok(()) };
        let live = self.live_attempt().map(|a| a.fence);
        if live == Some(fence) {
            return Ok(());
        }
        Err(TaskRefusal::Stale { task: self.id.clone(), fence, live })
    }

    /// The thread of the task for `assignee`, if it has one.
    pub fn thread_for(&self, assignee: &Assignee) -> Option<&ThreadId> {
        self.task_thread(assignee).map(|t| &t.thread)
    }

    /// The thread of the task for `assignee`, with the channel it started in, if it has one.
    pub fn task_thread(&self, assignee: &Assignee) -> Option<&TaskThread> {
        self.threads.iter().rev().find(|t| t.assignee == *assignee)
    }

    /// The channel `thread`, one of the task's threads, started in, if any ([`TaskThread::channel`]).
    pub fn thread_channel(&self, thread: &ThreadId) -> Option<&ChannelId> {
        self.threads.iter().rev().find(|t| t.thread == *thread)?.channel.as_ref()
    }

    /// The tasks it is blocked by.
    pub fn blockers(&self) -> impl Iterator<Item = &TaskId> {
        self.deps.iter().filter(|d| d.kind == DepKind::Blocks).map(|d| &d.on)
    }

    /// Its parents: the id it is a dotted child of, and those a parent-child dependency names.
    pub fn parents(&self) -> Vec<TaskId> {
        let named = self.deps.iter().filter(|d| d.kind == DepKind::ParentChild).map(|d| d.on.clone());
        self.id.parent().into_iter().chain(named).collect()
    }

    /// Check what any writer must keep: its fields in bounds, as [`TaskDraft`] says, and its threads and links within
    /// their caps.
    pub fn check(&self) -> Result<(), TaskRefusal> {
        let invalid = |why: String| TaskRefusal::Invalid { why };
        check_title(&self.title).map_err(invalid)?;
        check_text("body", &self.body, MAX_TASK_BODY).map_err(invalid)?;
        check_text("acceptance", &self.acceptance, MAX_TASK_ACCEPTANCE).map_err(invalid)?;
        check_priority(self.priority).map_err(invalid)?;
        if let Some(area) = &self.area {
            check_area(area).map_err(invalid)?;
        }
        check_deps(&self.id, &self.deps).map_err(invalid)?;
        if let Some(reason) = &self.reason {
            check_text("reason", reason, MAX_TASK_REASON).map_err(invalid)?;
        }
        if self.links.len() > MAX_TASK_LINKS {
            return Err(invalid(format!("{} links; at most {MAX_TASK_LINKS}", self.links.len())));
        }
        let mut references = BTreeSet::new();
        for link in &self.links {
            link.check().map_err(invalid)?;
            if let Some(url) = link.reference_url()
                && !references.insert(url)
            {
                return Err(invalid("the task has that reference URL already".to_owned()));
            }
        }
        if self.threads.len() > MAX_TASK_THREADS {
            return Err(invalid(format!("{} threads; at most {MAX_TASK_THREADS}", self.threads.len())));
        }
        if let Some(output) = self.wait.as_ref().and_then(|w| w.fired.as_ref()).and_then(|f| f.output.as_ref()) {
            check_text("wait's output", output, MAX_TASK_REASON).map_err(invalid)?;
        }
        if let Some(wait) = &self.wait {
            WaitSpec::check_target(wait.kind, wait.review_target.as_deref()).map_err(invalid)?;
            Wait::check_blockers(wait.kind, &wait.told_blockers).map_err(invalid)?;
        }
        if let Some(review) = &self.review {
            check_review(self.kind, review).map_err(invalid)?;
        }
        if self.recoverable {
            if !matches!(self.assignee, Some(Assignee::Ant { .. })) {
                return Err(invalid("only an assignment to an ant is recoverable".to_owned()));
            }
            if matches!(self.kind, TaskKind::Review | TaskKind::Decision) {
                let why = "a review or a decision is not recoverable: its assignee was chosen for independence or \
                           authority";
                return Err(invalid(why.to_owned()));
            }
        }
        if self.verdict.is_some() && (self.kind != TaskKind::Review || self.state != TaskState::Done) {
            return Err(invalid(format!("only a review closed as done has a verdict; {} is not", self.id)));
        }
        if let Some(attempt) = &self.attempt {
            if attempt.trail_runs.len() > MAX_TRAIL_RUNS {
                return Err(invalid(format!("{} trail runs; at most {MAX_TRAIL_RUNS}", attempt.trail_runs.len())));
            }
            if let Some(no_trail) = &attempt.no_trail {
                check_no_trail(&no_trail.reason).map_err(invalid)?;
            }
        }
        Ok(())
    }
}

/// A board: the tasks of one project, under its prefix, belonging to a team whose lead triages it, with a human
/// owner. The entry of its prefix in [`BOARDS_BUCKET`], which humans write by compare-and-set.
///
/// Readers should treat unknown fields as additions, not errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Board {
    pub prefix: BoardPrefix,
    /// One line of 1 to [`MAX_TASK_TITLE`] characters.
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The team it belongs to: its lead, and the leads above it, manage its tasks ([`Rights`]).
    pub team: UserId,
    /// The human it answers to.
    pub owner: UserId,
    pub created_by: UserId,
    pub created_at: DateTime<Utc>,
    /// Set while the board is paused (`ants board pause`): no new attempt starts on its tasks, which are due to no
    /// one, while the attempts already live go on to their end, their fired waits taken up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused: Option<BoardPause>,
    /// Its review policy, who reviews what: a task of the board waiting on review ([`WaitKind::Review`]) gets a review
    /// task of each rule, in this order, at most [`MAX_REVIEW_RULES`], each aspect once.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reviews: Vec<ReviewRule>,
    /// The channel where the threads of its tasks start, if any: a thread started while the board names one that
    /// exists starts there and keeps it ([`TaskThread::channel`]), whatever the board names later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<ChannelId>,
}

/// A human's board directory write. Creation requires `prefix`, `title` and `team`; on set a supplied `prefix`
/// must match the path. Omitted fields stay unchanged on set; explicit `null` clears description or channel, and
/// `reviews: []` or `null` clears the policy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BoardWrite {
    #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    pub prefix: Option<BoardPrefix>,
    #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    pub team: Option<UserId>,
    #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    pub owner: Option<UserId>,
    #[serde(default, deserialize_with = "explicit", skip_serializing_if = "Option::is_none")]
    pub description: Option<Option<String>>,
    #[serde(default, deserialize_with = "explicit", skip_serializing_if = "Option::is_none")]
    pub reviews: Option<Option<Vec<ReviewRule>>>,
    #[serde(default, deserialize_with = "explicit", skip_serializing_if = "Option::is_none")]
    pub channel: Option<Option<ChannelId>>,
}

fn explicit<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

impl BoardWrite {
    /// Whether no field changes the directory entry.
    pub fn is_empty(&self) -> bool {
        self.title.is_none()
            && self.team.is_none()
            && self.owner.is_none()
            && self.description.is_none()
            && self.reviews.is_none()
            && self.channel.is_none()
    }
}

/// Who paused a board, and since when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BoardPause {
    pub by: UserId,
    pub at: DateTime<Utc>,
}

impl Board {
    /// Check the board found under key `key` of [`BOARDS_BUCKET`]: its own prefix, a title and a description in
    /// bounds.
    pub fn check(&self, key: &str) -> Result<(), Error> {
        if key != self.prefix.as_str() {
            return Err(Error::ForeignTask { kind: "board", key: self.prefix.to_string(), at: key.to_owned() });
        }
        check_title(&self.title).map_err(Error::InvalidBoard)?;
        if let Some(description) = &self.description {
            check_text("description", description, MAX_TASK_ACCEPTANCE).map_err(Error::InvalidBoard)?;
        }
        check_reviews(&self.reviews).map_err(Error::InvalidBoard)
    }
}

/// Check a review policy: at most [`MAX_REVIEW_RULES`] rules, each aspect named as an area is and once.
pub fn check_reviews(rules: &[ReviewRule]) -> Result<(), String> {
    if rules.len() > MAX_REVIEW_RULES {
        return Err(format!("{} review rules; at most {MAX_REVIEW_RULES}", rules.len()));
    }
    for (i, rule) in rules.iter().enumerate() {
        check_area(&rule.aspect)
            .map_err(|_| format!("invalid review aspect {:?}: use 1-64 of a-z, 0-9 and '-'", rule.aspect))?;
        if let Some(alternate) = &rule.alternate {
            if matches!(rule.by, Assignee::Team { .. }) || matches!(alternate, Assignee::Team { .. }) {
                return Err(format!("review alternate for {} requires two named reviewers", rule.aspect));
            }
            if alternate == &rule.by {
                return Err(format!("review alternate for {} must differ from the primary reviewer", rule.aspect));
            }
        }
        if rules[..i].iter().any(|r| r.aspect == rule.aspect) {
            return Err(format!("the review aspect {} is named twice", rule.aspect));
        }
    }
    Ok(())
}

/// Why a change of a task is refused, or a record read is broken.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error, schemars::JsonSchema)]
#[serde(tag = "refusal", rename_all = "snake_case")]
pub enum TaskRefusal {
    #[error("no task {task}")]
    NoSuchTask { task: TaskId },
    #[error("no board {board}")]
    NoSuchBoard { board: BoardPrefix },
    #[error("task {task} exists already")]
    TaskExists { task: TaskId },
    #[error("{by} may not {what}")]
    NotAllowed { by: UserId, what: String },
    #[error("task {task} is {state}: {why}", state = state.as_str())]
    WrongState { task: TaskId, state: TaskState, why: String },
    #[error("a dependency cycle: {}", path.iter().map(TaskId::as_str).collect::<Vec<_>>().join(" -> "))]
    Cycle { path: Vec<TaskId> },
    #[error("board {board} is paused (by {by} since {}): no new attempt starts on it", since.to_rfc3339())]
    BoardPaused { board: BoardPrefix, by: UserId, since: DateTime<Utc> },
    #[error("task {task} has a live attempt already (fence {fence})")]
    LiveAttempt { task: TaskId, fence: u64 },
    #[error("task {task} has no live attempt")]
    NoLiveAttempt { task: TaskId },
    #[error("the attempt of fence {fence} at task {task} is no longer live{}", live.map_or_else(String::new, |f| format!(" (live: {f})")))]
    Stale {
        task: TaskId,
        fence: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        live: Option<u64>,
    },
    #[error("task {task} is not ready: {}", reasons.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    NotReady { task: TaskId, reasons: Vec<NotReady> },
    #[error("the bus keeps no ants_tasks (`ants init` creates it)")]
    NoLog,
    #[error("the task record at {key} is unreadable: {why}")]
    Unreadable { key: String, why: String },
    #[error("task {task} kept changing meanwhile; try again")]
    Busy { task: TaskId },
    #[error("the request expired")]
    Expired,
    #[error("invalid request: {why}")]
    Invalid { why: String },
    #[error(
        "task {task} requires a trail before development or task_done done: link a run from the attempt's thread with \
         find_trails and run_trail of a saved trail, run_trail with a script written for the work, or \
         run_trail(goal: …); only a task of untrusted origin may instead record why no saved trail serves with \
         task(action: \"no_trail\", reason: …)"
    )]
    TrailNeeded { task: TaskId },
    #[error("no milestone {milestone}")]
    NoSuchMilestone { milestone: MilestoneId },
    #[error("board {board} takes no part in milestone {milestone}")]
    BoardNotParticipating { board: BoardPrefix, milestone: MilestoneId },
    #[error("milestone {milestone} is {phase}: {why}")]
    MilestoneWrongPhase { milestone: MilestoneId, phase: MilestonePhase, why: String },
    #[error("task {task} on board {board} is held: {hold}")]
    MilestoneHeld { task: TaskId, board: BoardPrefix, hold: Box<FocusHold> },
    #[error("the queue entry of task {task} is stale: its board's focus changed since it was read")]
    QueueStale { task: TaskId },
    #[error("removing work from milestone {milestone} needs the digest of an approved removal preview")]
    RemovalPreviewRequired { milestone: MilestoneId },
    #[error(
        "the removal preview of milestone {milestone} changed ({}): preview it again for a new approval",
        reasons.len()
    )]
    RemovalPreviewInvalidated { milestone: MilestoneId, reasons: Vec<PreviewInvalidationReason> },
    #[error("the forge shows the pull request's head at {expected}, not {got}")]
    DisarmHeadMismatch { expected: String, got: String },
    #[error("the forge shows the pull request {}: disarm it there first, or accept the risk", arm.as_str())]
    DisarmContradictsForge { arm: ObservableArmState },
    #[error("pull request {pr_url} closed already")]
    PullAlreadyClosed { pr_url: String },
    #[error("pull request {pr_url} landed already")]
    PullAlreadyLanded { pr_url: String },
    #[error(
        "reducing the scope of milestone {milestone} on board {board} after its freeze needs an approval by one who acts for the board"
    )]
    ApprovalRequired { board: BoardPrefix, milestone: MilestoneId },
    #[error(
        "reducing the scope of milestone {milestone} on board {board} needs a decision naming its pinned candidate"
    )]
    DecisionRequired { board: BoardPrefix, milestone: MilestoneId },
    #[error("board {board} is not ready: {}", reasons.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    BoardNotReady { board: BoardPrefix, reasons: Vec<NotReadyReason> },
    #[error(
        "task {task} is not done: its result, pull request {url}, has not landed. Wait on it as the result (`task_wait` \
         on it with `result`) and the task closes as it lands; a lead of the board or a human may close it with a \
         reason, recorded as an override"
    )]
    ResultUnlanded { task: TaskId, url: String },
}

/// Check a title: one line of 1 to [`MAX_TASK_TITLE`] characters, nothing a terminal or a reader would take for
/// something else.
fn check_title(title: &str) -> Result<(), String> {
    let len = title.chars().count();
    if title.trim().is_empty() || len > MAX_TASK_TITLE || !title.chars().all(shown_in_line) {
        return Err(format!("a title is one line of 1-{MAX_TASK_TITLE} characters, without control characters"));
    }
    Ok(())
}

/// Check `text`, the field `what`: at most `max` characters, lines of no control character.
fn check_text(what: &str, text: &str, max: usize) -> Result<(), String> {
    let len = text.chars().count();
    if len > max {
        return Err(format!("a {what} of {len} characters; at most {max}"));
    }
    if !text.chars().all(shown_in_lines) {
        return Err(format!("a {what} holds control characters"));
    }
    Ok(())
}

/// Check a short field: one line of 1 to [`MAX_TASK_FIELD`] characters.
fn check_field(what: &str, text: &str) -> Result<(), String> {
    let len = text.chars().count();
    if text.trim().is_empty() || len > MAX_TASK_FIELD || !text.chars().all(shown_in_line) {
        return Err(format!("a {what} is one line of 1-{MAX_TASK_FIELD} characters"));
    }
    Ok(())
}

fn check_reference_url(url: &str) -> Result<(), String> {
    check_field("reference URL", url)?;
    let authority = url
        .split_once("://")
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("https"))
        .and_then(|(_, rest)| rest.split(['/', '?', '#']).next())
        .unwrap_or_default();
    if authority.is_empty()
        || authority.contains('@')
        || url.chars().any(|c| c.is_whitespace() || c == '\\')
        || !url::Url::parse(url).is_ok_and(|parsed| parsed.has_host())
    {
        return Err("a reference URL must be an absolute HTTPS URL without credentials".to_owned());
    }
    Ok(())
}

/// Check a reason someone must give: 1 to [`MAX_TASK_REASON`] characters.
fn check_reason(reason: &str) -> Result<(), String> {
    if reason.trim().is_empty() {
        return Err("a reason is needed".to_owned());
    }
    check_text("reason", reason, MAX_TASK_REASON)
}

/// Check the reason an attempt gives for using no trail: 1 to [`MAX_NO_TRAIL`] characters.
fn check_no_trail(reason: &str) -> Result<(), String> {
    if reason.trim().is_empty() {
        return Err("no_trail gives the reason no trail serves".to_owned());
    }
    check_text("no_trail reason", reason, MAX_NO_TRAIL)
}

/// Check what a task of kind `kind` reviews: only a review task reviews, an aspect as a rule names it, a head as a wait
/// names it.
fn check_review(kind: TaskKind, review: &ReviewOf) -> Result<(), String> {
    if kind != TaskKind::Review {
        return Err(format!("a task of kind {} reviews nothing", kind.as_str()));
    }
    check_area(&review.aspect).map_err(|_| format!("invalid review aspect {:?}", review.aspect))?;
    review.head.as_deref().map_or(Ok(()), |head| check_field("head under review", head))?;
    review.pull_request.as_deref().map_or(Ok(()), |url| check_field("pull request url", url))
}

fn check_priority(priority: u8) -> Result<(), String> {
    if priority > MAX_PRIORITY {
        return Err(format!("priority {priority}; use 0 (the highest) to {MAX_PRIORITY}"));
    }
    Ok(())
}

/// Check an area: 1-64 of `a-z`, `0-9` and `-`, as a capability an ant names.
pub fn check_area(area: &str) -> Result<(), String> {
    let valid = (1..=64).contains(&area.len())
        && area.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !area.starts_with('-');
    if !valid {
        return Err(format!("invalid area {area:?}: use 1-64 of a-z, 0-9 and '-'"));
    }
    Ok(())
}

/// Check the dependencies of task `id`: none on itself, none twice, within [`MAX_TASK_DEPS`].
fn check_deps(id: &TaskId, deps: &[Dependency]) -> Result<(), String> {
    if deps.len() > MAX_TASK_DEPS {
        return Err(format!("{} dependencies; at most {MAX_TASK_DEPS}", deps.len()));
    }
    for (i, dep) in deps.iter().enumerate() {
        if dep.on == *id {
            return Err(format!("task {id} depends on itself"));
        }
        if deps[..i].iter().any(|d| d.on == dep.on) {
            return Err(format!("task {id} depends on {} twice", dep.on));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
