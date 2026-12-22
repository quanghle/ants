//! What a reader asks the keeper to compute of the tasks ([`TaskReadRequest`], on [`subject::taskread`] and its kin)
//! and what it answers ([`TaskReadReply`]): milestones, removal previews and why a task waits
//! (`docs/design/milestones.md` §5.1, §7.1). Every board is readable to every reader in v1 (§5.2): nothing here is
//! redacted. Boards, tasks and the queue are read from their buckets as before.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::milestone::evidence::{EvidenceTarget, TaskRemovalEvidence};
use super::milestone::removal::{
    CandidateInvalidation, LateMergeWarning, RemovalChoice, RemovalExposure, RemovalRecord, RemovalWorkState,
};
use super::milestone::{BoardParticipationState, DispatchRank, FocusHold, MilestoneId, MilestonePhase, NotReadyReason};
use super::{Assignee, BoardPrefix, DepKind, NotReady, TaskId, TaskKind, TaskState};
use crate::{Error, UserId, subject};

/// The version of the read replies' shape: every snapshot carries it.
pub const TASKREAD_SCHEMA_VERSION: u32 = 1;
/// How many task rows of a board a milestone's detail shows by default, and at most.
pub const DEFAULT_MILESTONE_TASK_LIMIT: u32 = 200;
pub const MAX_MILESTONE_TASK_LIMIT: u32 = 500;
/// How many milestones a list shows by default, and at most.
pub const DEFAULT_MILESTONE_LIST_LIMIT: u32 = 100;
pub const MAX_MILESTONE_LIST_LIMIT: u32 = 200;

/// Which credentials a read comes from, which sets its subjects: an ant's (an assistant asks as its ant), a human's
/// CLI or `ants chat`, or a human's web device. A web device never hears a human CLI's replies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskReadRoute {
    Ant,
    Person,
    Web,
}

/// A read of the tasks the keeper computes, on [`TaskReadRequest::subject`]: core NATS, not stored. The keeper answers
/// on [`TaskReadRequest::reply_subject`], which it derives from `by` and `route` alone, echoing `id`: a reader
/// subscribes there before publishing, and takes the reply echoing its own id, as several tabs of one human share the
/// subject.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskReadRequest {
    pub id: Uuid,
    pub by: UserId,
    pub route: TaskReadRoute,
    pub op: TaskReadOp,
    pub requested_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl TaskReadRequest {
    pub fn subject(&self) -> String {
        match self.route {
            TaskReadRoute::Ant => subject::taskread(&self.by),
            TaskReadRoute::Person => subject::taskread_human(&self.by),
            TaskReadRoute::Web => subject::taskread_web(&self.by),
        }
    }

    pub fn reply_subject(&self) -> String {
        reply_subject(&self.by, self.route)
    }

    /// Check that the request arrived on its own [`TaskReadRequest::subject`]: credentials pin each user to its own,
    /// while the body is whatever the publisher wrote.
    pub fn check_subject(&self, subject: &str) -> Result<(), Error> {
        if subject == self.subject() {
            return Ok(());
        }
        Err(Error::ForeignUser { kind: "task read", user: self.by.clone(), at: subject.to_owned() })
    }

    pub fn is_expired(&self, now: DateTime<Utc>) -> bool {
        now >= self.expires_at
    }
}

fn reply_subject(by: &UserId, route: TaskReadRoute) -> String {
    match route {
        TaskReadRoute::Ant => subject::taskread_reply(by),
        TaskReadRoute::Person => subject::taskread_human_reply(by),
        TaskReadRoute::Web => subject::taskread_web_reply(by),
    }
}

/// The keeper's answer to a [`TaskReadRequest`], on its reply subject.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskReadReply {
    pub request_id: Uuid,
    pub by: UserId,
    pub route: TaskReadRoute,
    #[serde(flatten)]
    pub outcome: TaskReadOutcome,
}

impl TaskReadReply {
    pub fn subject(&self) -> String {
        reply_subject(&self.by, self.route)
    }

    /// Check that the answer arrived on its own [`TaskReadReply::subject`].
    pub fn check_subject(&self, subject: &str) -> Result<(), Error> {
        if subject == self.subject() {
            return Ok(());
        }
        Err(Error::ForeignUser { kind: "task read answer", user: self.by.clone(), at: subject.to_owned() })
    }
}

/// What a [`TaskReadRequest`] asks for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TaskReadOp {
    ListMilestones(ListMilestonesQuery),
    ShowMilestone(ShowMilestoneQuery),
    /// What removing `tasks` from `milestone` would do, and its digest an apply binds.
    RemovalPreview {
        milestone: MilestoneId,
        tasks: Vec<TaskId>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        request_exclusion: bool,
    },
    /// Why `task` is not ready or not due.
    TaskWhy {
        task: TaskId,
    },
    /// Missing first-approval evidence for a task, a board, or all boards; never the private forge state.
    ReviewBlockers {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        board: Option<BoardPrefix>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task: Option<TaskId>,
    },
    /// The required parent chain of linked result pull requests, from the forge state the signer may read.
    ResultStacks {
        urls: Vec<String>,
    },
}

impl TaskReadOp {
    /// Why the read is malformed, if it is: a limit out of bounds, a cursor with no board or not of the board it pages.
    pub fn check(&self) -> Result<(), TaskReadDenial> {
        let invalid = |why: String| Err(TaskReadDenial::Invalid { why });
        match self {
            Self::ListMilestones(query) => match query.limit {
                Some(limit) if limit == 0 || limit > MAX_MILESTONE_LIST_LIMIT => {
                    invalid(format!("a list shows 1-{MAX_MILESTONE_LIST_LIMIT} milestones"))
                }
                _ => Ok(()),
            },
            Self::ShowMilestone(query) => {
                if let Some(limit) = query.limit
                    && (limit == 0 || limit > MAX_MILESTONE_TASK_LIMIT)
                {
                    return invalid(format!("a milestone shows 1-{MAX_MILESTONE_TASK_LIMIT} tasks of a board"));
                }
                match &query.cursor {
                    Some(cursor) => match parse_task_cursor(cursor) {
                        Some((board, _)) if query.board.as_ref() == Some(&board) => Ok(()),
                        _ => invalid(format!("invalid cursor {cursor:?}")),
                    },
                    None => Ok(()),
                }
            }
            Self::RemovalPreview { tasks, .. } => {
                super::milestone::check_batch("removal preview", tasks).or_else(invalid)
            }
            Self::TaskWhy { .. } => Ok(()),
            Self::ReviewBlockers { board, task } => {
                if let (Some(board), Some(task)) = (board, task)
                    && task.board() != *board
                {
                    return invalid(format!("task {task} is not on board {board}"));
                }
                Ok(())
            }
            Self::ResultStacks { urls } if urls.len() > 256 => invalid("at most 256 result pull requests".to_owned()),
            Self::ResultStacks { .. } => Ok(()),
        }
    }
}

/// The milestones taking part on a board, or on any, by phase ([`TaskReadOp::ListMilestones`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ListMilestonesQuery {
    /// Only those board `board` accepted or is invited to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub board: Option<BoardPrefix>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<MilestonePhase>,
    /// Whether complete ones are listed when no phase is named.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub include_completed: bool,
    /// The last milestone of the previous page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<MilestoneId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// Which tasks of a milestone's boards a detail shows as rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MilestoneTaskScope {
    /// Those not closed: open, active, waiting, stalled or deferred.
    #[default]
    Open,
    /// Every scoped task, done and failed ones too.
    All,
}

/// One milestone in detail ([`TaskReadOp::ShowMilestone`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ShowMilestoneQuery {
    pub milestone: MilestoneId,
    /// Only board `board`'s entry; the overall counts stay the whole milestone's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub board: Option<BoardPrefix>,
    #[serde(default)]
    pub task_scope: MilestoneTaskScope,
    /// Where the previous page of a board's rows ended: `<board>:<task>` ([`MilestoneBoardSnapshot::next_cursor`]),
    /// with `board` naming that board.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// The cursor of a page of board `board`'s task rows that ended at `task`.
pub fn task_cursor(task: &TaskId) -> String {
    format!("{}:{task}", task.board())
}

/// The board and the task of a cursor ([`task_cursor`]).
pub fn parse_task_cursor(cursor: &str) -> Option<(BoardPrefix, TaskId)> {
    let (board, task) = cursor.split_once(':')?;
    let (board, task): (BoardPrefix, TaskId) = (board.parse().ok()?, task.parse().ok()?);
    (task.board() == board).then_some((board, task))
}

/// What the keeper answers a read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum TaskReadOutcome {
    Milestones(Box<MilestoneListSnapshot>),
    Milestone(Box<MilestoneSnapshot>),
    RemovalPreview(Box<RemovalPreview>),
    TaskWhy(Box<TaskWhySnapshot>),
    ReviewBlockers {
        reviews: Vec<super::ReviewBlocker>,
    },
    ResultStacks(Box<crate::forge::ResultStackEvidence>),
    /// The keeper's definitive answer: a reader drops what it cached of the resource, never a transient failure.
    Denied(TaskReadDenial),
}

/// Why the keeper answers a read with nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error, schemars::JsonSchema)]
#[serde(tag = "denial", rename_all = "snake_case")]
pub enum TaskReadDenial {
    /// The milestone, task or board named is not found, or the board takes no part in the milestone.
    #[error("{what} not found")]
    NotFound { what: String },
    /// A malformed read, such as a limit out of bounds or a cursor of another board.
    #[error("invalid read: {why}")]
    Invalid { why: String },
}

/// Who a snapshot was projected for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Viewer {
    pub by: UserId,
    /// Whether it reads from a web device.
    pub web: bool,
}

/// A milestone as a list or a detail heads it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneSummary {
    pub id: MilestoneId,
    pub name: String,
    pub owner_board: BoardPrefix,
    pub phase: MilestonePhase,
    /// Whether some board names a release version: its lifecycle has a freeze and candidates.
    pub release_path: bool,
    pub frozen_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_seq: Option<u64>,
}

/// A milestone as its detail heads it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneHeader {
    #[serde(flatten)]
    pub summary: MilestoneSummary,
    /// Whether a removed task's pull request landed after it completed: the milestone-wide flag, naming nothing.
    pub post_completion_exposure: bool,
}

/// What a milestone's scope holds and became, on a board or overall, the original commitment apart from what was added.
/// The overall counts are the boards' added.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneCounts {
    pub original_committed: u32,
    pub added_after_activation: u32,
    pub completed_from_original: u32,
    pub completed_total: u32,
    pub failed_not_delivered: u32,
    pub removed_from_original: u32,
    pub removed_added: u32,
    pub carried_over_from_original: u32,
    pub carried_over_added: u32,
    pub remaining_open: u32,
    pub blockers_total: u32,
    pub blockers_done: u32,
    pub blockers_failed: u32,
    pub blockers_unlanded_or_review: u32,
    pub pending_reviews: u32,
}

/// A whole milestone's readiness and counts, across every board that accepted it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneOverall {
    pub ready: bool,
    pub not_ready_boards: Vec<BoardPrefix>,
    /// Disarms left to do on pull requests still watched.
    pub pending_disarms: u32,
    /// Late landings of removed tasks' pull requests not resolved, before or after completion.
    pub late_merge_warnings: u32,
    pub counts: MilestoneCounts,
}

/// A board's focus as a milestone sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BoardFocusView {
    #[serde(flatten)]
    pub status: FocusStatus,
    pub spillover: bool,
    pub backlog: bool,
}

/// Whether a board focuses on the milestone viewed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum FocusStatus {
    /// It focuses on it.
    Focused,
    /// It focuses on `active_focus`, keeping it, and shows this one pending until it switches.
    Pending { active_focus: MilestoneId },
    /// It focuses on none.
    Unfocused,
}

/// A board's candidate, as views show it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CandidateView {
    pub version: String,
    pub commit: String,
    pub verified: bool,
    pub signed_off: bool,
    pub invalidated: Option<CandidateInvalidation>,
}

/// A board's part in a milestone, as a list shows it and a detail heads it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneBoardSummary {
    pub board: BoardPrefix,
    /// Whether the viewer reads the board: always in v1, which restricts none.
    pub readable: bool,
    pub participation: BoardParticipationState,
    pub local_owner: Option<UserId>,
    pub release_version: Option<String>,
    /// The board's active target: its candidate, else its branch target, else unset.
    pub target: EvidenceTarget,
    pub focus: BoardFocusView,
    pub candidate: Option<CandidateView>,
    pub ready: bool,
    pub not_ready_reasons: Vec<NotReadyReason>,
    pub counts: MilestoneCounts,
}

/// A board's part in a milestone in detail: its task rows, one page of them, and its removals whole on every page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneBoardSnapshot {
    #[serde(flatten)]
    pub summary: MilestoneBoardSummary,
    pub tasks_scope: MilestoneTaskScope,
    /// How many of its scoped tasks the scope matches, on every page.
    pub tasks_total: u32,
    pub tasks_truncated: bool,
    /// Where the next page starts ([`ShowMilestoneQuery::cursor`]), when truncated.
    pub next_cursor: Option<String>,
    pub tasks: Vec<MilestoneTaskView>,
    /// One record per removal of a task homed on the board, frozen at its apply.
    pub removal_records: Vec<RemovalRecord>,
    /// The live exposure of each removed task, joined to its record by `(removal_seq, task)`.
    pub removal_exposures: Vec<RemovalExposure>,
}

/// A freeze exception granted to a task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct FreezeException {
    pub by: UserId,
    pub at: DateTime<Utc>,
    pub reason: String,
}

/// Another task a milestone's view names: a blocker, a prerequisite, a dependency or a dependent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BlockerRef {
    Visible { task: TaskId, board: BoardPrefix, state: TaskState },
}

impl BlockerRef {
    pub fn visible(task: &TaskId, state: TaskState) -> Self {
        Self::Visible { task: task.clone(), board: task.board(), state }
    }
}

/// A direct dependency of a task row: blocked by, or a parent-child edge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskDepView {
    pub kind: DepKind,
    pub target: BlockerRef,
}

/// An open review of a task row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PendingReviewRef {
    pub id: TaskId,
    pub title: String,
    pub state: TaskState,
    pub assignee: Option<Assignee>,
}

/// A scoped task, as a milestone's detail shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneTaskView {
    pub id: TaskId,
    pub title: String,
    pub state: TaskState,
    pub kind: TaskKind,
    pub priority: u8,
    pub assignee: Option<Assignee>,
    pub is_blocker: bool,
    pub in_original_commitment: bool,
    pub freeze_exception: Option<FreezeException>,
    /// Its rank, only while it is open, ready and eligible: none when live, closed, blocked or held.
    pub dispatch_rank: Option<DispatchRank>,
    pub focus_hold: Option<FocusHold>,
    /// Its result pull request, not landed yet.
    pub unlanded_result_pr: Option<String>,
    pub pending_reviews: Vec<PendingReviewRef>,
    /// The open prerequisites it waits on.
    pub waiting_on_prereqs: Vec<BlockerRef>,
    pub dependencies: Vec<TaskDepView>,
}

/// The filter a milestone's detail answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ShowMilestoneFilter {
    pub board: Option<BoardPrefix>,
    pub task_scope: MilestoneTaskScope,
}

/// One milestone in detail, at `log_seq` of [`crate::TASKS_BUCKET`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneSnapshot {
    pub schema_version: u32,
    pub log_seq: u64,
    pub as_of: DateTime<Utc>,
    pub viewer: Viewer,
    pub filter: ShowMilestoneFilter,
    pub milestone: MilestoneHeader,
    pub overall: MilestoneOverall,
    /// Late landings after completion, on the boards shown.
    pub post_completion_warnings: Vec<LateMergeWarning>,
    pub boards: Vec<MilestoneBoardSnapshot>,
}

/// The filter a list answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ListMilestonesFilter {
    pub board: Option<BoardPrefix>,
    pub phase: Option<MilestonePhase>,
    pub include_completed: bool,
}

/// A board's focus and settings, as a list heads them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BoardFocusEntry {
    pub board: BoardPrefix,
    pub readable: bool,
    pub active_focus: Option<MilestoneId>,
    pub active_focus_name: Option<String>,
    pub spillover: bool,
    pub backlog: bool,
}

/// One milestone of a list: each board's entry equals its entry in the milestone's detail at the same `log_seq`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneListItem {
    pub milestone: MilestoneSummary,
    pub overall: MilestoneOverall,
    pub boards: Vec<MilestoneBoardSummary>,
}

/// Milestones, one page of them ([`TaskReadOp::ListMilestones`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneListSnapshot {
    pub schema_version: u32,
    pub log_seq: u64,
    pub as_of: DateTime<Utc>,
    pub viewer: Viewer,
    pub filter: ListMilestonesFilter,
    pub board_focuses: Vec<BoardFocusEntry>,
    pub milestones: Vec<MilestoneListItem>,
    /// How many milestones the filter matches.
    pub total: u32,
    pub truncated: bool,
    pub next_cursor: Option<MilestoneId>,
}

/// What removing one task would do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RemovalPreviewItem {
    pub task: TaskId,
    pub board: BoardPrefix,
    pub work_state: RemovalWorkState,
    pub was_blocker: bool,
    /// Its dependents, on any board, whose readiness the removal counts again.
    pub affected_dependents: Vec<BlockerRef>,
    pub evidence: TaskRemovalEvidence,
    /// Its open pull requests whose automatic merge a removal asking for exclusion leaves to disarm on the forge.
    pub disarm_required_prs: Vec<String>,
    /// Whether its code may still ship: merged, or in a candidate.
    pub may_still_ship_warning: bool,
    pub allowed_actions: Vec<RemovalChoice>,
}

/// What removing `tasks` from a milestone would do ([`TaskReadOp::RemovalPreview`]): an apply names its
/// `preview_digest`, and is refused when anything bound to it changed meanwhile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RemovalPreview {
    pub schema_version: u32,
    pub log_seq: u64,
    /// The stream sequence of the milestone's last record.
    pub milestone_seq: u64,
    pub as_of: DateTime<Utc>,
    pub milestone: MilestoneId,
    pub phase: MilestonePhase,
    pub request_exclusion: bool,
    pub preview_digest: String,
    /// Whether the removal needs an approval by one who acts for each board: after the freeze.
    pub approval_required: bool,
    /// The boards whose pinned candidate needs a recorded decision.
    pub candidate_decision_required_boards: Vec<BoardPrefix>,
    /// The boards whose candidate the removal voids.
    pub candidate_invalidation_boards: Vec<BoardPrefix>,
    pub board_targets: BTreeMap<BoardPrefix, EvidenceTarget>,
    pub items: Vec<RemovalPreviewItem>,
}

/// Why a task is not ready, naming the other tasks by [`BlockerRef`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum ProjectedNotReady {
    State {
        state: TaskState,
    },
    Stalled {
        misses: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        why: Option<String>,
    },
    Triage,
    Deferred {
        until: DateTime<Utc>,
    },
    BlockedBy {
        blocker: BlockerRef,
    },
    MissingBlocker {
        task: TaskId,
    },
    OpenChild {
        child: BlockerRef,
    },
}

impl From<&NotReady> for ProjectedNotReady {
    fn from(reason: &NotReady) -> Self {
        match reason {
            NotReady::State { state } => Self::State { state: *state },
            NotReady::Stalled { misses, why } => Self::Stalled { misses: *misses, why: why.clone() },
            NotReady::Triage => Self::Triage,
            NotReady::Deferred { until } => Self::Deferred { until: *until },
            NotReady::BlockedBy { task, state } => Self::BlockedBy { blocker: BlockerRef::visible(task, *state) },
            NotReady::MissingBlocker { task } => Self::MissingBlocker { task: task.clone() },
            NotReady::OpenChild { task, state } => Self::OpenChild { child: BlockerRef::visible(task, *state) },
        }
    }
}

/// Why a task is not ready, or ready and held, or where it ranks ([`TaskReadOp::TaskWhy`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskWhySnapshot {
    pub schema_version: u32,
    pub log_seq: u64,
    pub as_of: DateTime<Utc>,
    pub task: TaskId,
    pub board: BoardPrefix,
    pub ready_reasons: Vec<ProjectedNotReady>,
    pub focus_hold: Option<FocusHold>,
    pub dispatch_rank: Option<DispatchRank>,
    pub waiting_on_prereqs: Vec<BlockerRef>,
}
