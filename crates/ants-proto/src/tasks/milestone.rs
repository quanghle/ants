//! Milestones: planning goals that one board or several share, each with one stable identity ([`MilestoneId`]), a
//! scope of tasks and a lifecycle ([`MilestonePhase`]), and each board's focus on one of them at a time
//! (`docs/design/milestones.md`).
//!
//! This module holds the wire contract only: the identity, what a lead or a human asks the keeper ([`MilestoneOp`],
//! [`FocusOp`], carried by [`TaskOp`]), what the keeper records of it ([`MilestoneEvent`], [`FocusEvent`]), the
//! scheduling vocabulary every reader shares ([`DispatchRank`], [`FocusHold`]) and the removal evidence, disarm and
//! watch records ([`evidence`], [`removal`]), the scheduling policy a board's focus sets over ready work
//! ([`policy`]), the state a milestone's and the focus key's records fold to ([`state`]) and the pure rules deciding
//! each operation ([`decide`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg(doc)]
use super::TaskOp;
use super::{
    BoardPrefix, MAX_TASK_FIELD, MAX_TASK_REASON, MergedPull, TaskDraft, TaskId, check_reason, check_text, check_title,
};
use crate::text::shown_in_line;
use crate::{Error, UserId};

pub(super) mod decide;
pub(super) mod evidence;
pub(super) mod policy;
pub(super) mod record;
pub(super) mod removal;
pub(super) mod state;

use evidence::{EvidenceTarget, ObservableArmState, ResolvedBranchTip};
use removal::{
    CandidateDecision, ContainmentAttestation, DisarmResolution, DisarmTrigger, LateMergeAction, LateMergeResolution,
    RemovalAction, RemovalRecord, ScopeApproval, WatchOrigin,
};

/// Most characters of a board's release version for a milestone ([`MilestoneOp::Respond`]).
pub const MAX_RELEASE_VERSION: usize = 64;
/// Most tasks one milestone operation names: a scope addition, a removal, a carryover, a candidate's verification.
pub const MAX_MILESTONE_BATCH: usize = 200;
/// Most follow-up tasks a removal or a late merge's resolution creates ([`removal::FollowUpDraft`]).
pub const MAX_FOLLOW_UPS: usize = 16;
/// The prefix of every milestone id.
const MILESTONE_PREFIX: &str = "ms-";

/// A milestone's stable colony-wide identity: `ms-` and a base of 3-16 of `a-z` and `0-9`, which the keeper allots
/// from the creating request's id as it does a task's base. It never names a board or a release version, so a
/// single-board milestone can invite other boards later and release versions can change under it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(try_from = "String", into = "String")]
pub struct MilestoneId(String);

impl MilestoneId {
    /// The milestone of base `base`.
    pub fn new(base: &str) -> Result<Self, Error> {
        format!("{MILESTONE_PREFIX}{base}").parse()
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Its base, without `ms-`.
    pub fn base(&self) -> &str {
        &self.0[MILESTONE_PREFIX.len()..]
    }

    /// Its key in [`crate::TASKS_BUCKET`]: `_m.id.<id>`, which no task's key can be, a board's prefix starting with a
    /// letter.
    pub fn key(&self) -> String {
        format!("{MILESTONE_KEYS}{}", self.0)
    }

    /// The milestone whose key is `key` ([`MilestoneId::key`]).
    pub fn from_key(key: &str) -> Result<Self, Error> {
        key.strip_prefix(MILESTONE_KEYS).ok_or_else(|| Error::InvalidMilestoneId(key.to_owned()))?.parse()
    }
}

/// Where the milestones' keys start in [`crate::TASKS_BUCKET`] ([`MilestoneId::key`]).
pub const MILESTONE_KEYS: &str = "_m.id.";
/// The key in [`crate::TASKS_BUCKET`] of every board's focus and its spillover and backlog settings ([`FocusEvent`]).
pub const FOCUS_KEY: &str = "_m.focus";

impl FromStr for MilestoneId {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self, Error> {
        let valid = s.strip_prefix(MILESTONE_PREFIX).is_some_and(|base| {
            (3..=16).contains(&base.len()) && base.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        });
        if valid { Ok(Self(s.to_owned())) } else { Err(Error::InvalidMilestoneId(s.to_owned())) }
    }
}

impl TryFrom<String> for MilestoneId {
    type Error = Error;
    fn try_from(s: String) -> Result<Self, Error> {
        s.parse()
    }
}

impl From<MilestoneId> for String {
    fn from(id: MilestoneId) -> String {
        id.0
    }
}

impl fmt::Display for MilestoneId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Where a milestone is in its lifecycle. A milestone some board of which names a release version takes the release
/// path, planning to active, feature freeze, release candidate and complete; one naming none goes from active to
/// complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MilestonePhase {
    Planning,
    Active,
    FeatureFreeze,
    ReleaseCandidate,
    Complete,
}

impl MilestonePhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Planning => "planning",
            Self::Active => "active",
            Self::FeatureFreeze => "feature_freeze",
            Self::ReleaseCandidate => "release_candidate",
            Self::Complete => "complete",
        }
    }

    /// Whether the freeze's rules hold: feature freeze, or release candidate.
    pub fn is_frozen(self) -> bool {
        matches!(self, Self::FeatureFreeze | Self::ReleaseCandidate)
    }

    /// Whether it orders dispatch: active, frozen or in candidate.
    pub fn is_live(self) -> bool {
        matches!(self, Self::Active | Self::FeatureFreeze | Self::ReleaseCandidate)
    }
}

impl fmt::Display for MilestonePhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Where a board stands in a milestone it was asked to take part in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BoardParticipationState {
    Invited,
    Accepted,
    Declined,
    Left,
}

impl BoardParticipationState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Invited => "invited",
            Self::Accepted => "accepted",
            Self::Declined => "declined",
            Self::Left => "left",
        }
    }
}

/// A board's answer to an invitation ([`MilestoneOp::Respond`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum InviteResponse {
    Accept,
    Decline,
}

/// Where a ready task that is not live ranks among what is due on its board, lower first: on JSON read surfaces as
/// snake_case (`"p0"`, `"blocker_or_prereq"`, ...), in [`crate::TaskDue::dispatch_rank`] as [`DispatchRank::as_u8`]. A
/// board with no active focus ranks every task [`DispatchRank::P0`] or [`DispatchRank::Unfocused`], keeping its order
/// by priority, age and id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum DispatchRank {
    /// Priority 0 work, in any milestone or none, active, frozen or in candidate.
    P0 = 0,
    /// A blocker of the board's focused milestone, or an open prerequisite of one.
    BlockerOrPrereq = 1,
    /// Another task in the scope of the board's focused milestone.
    FocusedScope = 2,
    /// A task on a board with no active focus.
    Unfocused = 3,
    /// A task of another milestone, including a bug even when the board's spillover is off.
    Spillover = 4,
    /// A task in no milestone, including a bug even when the board's backlog is off.
    Backlog = 5,
}

impl DispatchRank {
    /// The compact order key written to [`crate::TaskDue::dispatch_rank`].
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Why a ready task is held rather than due: `why` names the focus and what holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "hold", rename_all = "snake_case")]
pub enum FocusHold {
    /// Milestone `milestone` is in feature freeze or release candidate.
    Frozen { milestone: MilestoneId, milestone_name: String, phase: MilestonePhase },
    /// Board `board` focuses on `focus` and its spillover is off; the task is in `task_milestone`.
    SpilloverOff { board: BoardPrefix, focus: MilestoneId, focus_name: String, task_milestone: MilestoneId },
    /// Board `board` focuses on `focus` and its backlog is off; the task is in no milestone.
    BacklogOff { board: BoardPrefix, focus: MilestoneId, focus_name: String },
}

impl fmt::Display for FocusHold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = |name: &str| crate::text::one_line(name, 80);
        match self {
            Self::Frozen { milestone, milestone_name, phase } => {
                write!(f, "frozen: milestone {milestone} ({}) is in {phase}", name(milestone_name))
            }
            Self::SpilloverOff { board, focus, focus_name, task_milestone } => write!(
                f,
                "spillover off: board {board} focuses on {focus} ({}), and the task is in {task_milestone}",
                name(focus_name)
            ),
            Self::BacklogOff { board, focus, focus_name } => {
                write!(
                    f,
                    "backlog off: board {board} focuses on {focus} ({}), and the task is in no milestone",
                    name(focus_name)
                )
            }
        }
    }
}

/// What the scheduling policy makes of a ready task that is not live.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleDecision {
    Eligible { rank: DispatchRank },
    Held(FocusHold),
}

/// One reason a board is not ready for a milestone (`docs/spec/tasks.md`, Readiness).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum NotReadyReason {
    /// `count` of its blockers are open.
    BlockerOpen { count: u32 },
    /// `count` of its blockers closed failed.
    BlockerFailed { count: u32 },
    /// `count` of its blockers are done but wait on reviews or on a result pull request not landed.
    BlockerUnlandedOrReview { count: u32 },
    /// A board with a release version has recorded no candidate.
    CandidateMissing,
    /// Its candidate `version` is not verified.
    CandidateUnverified { version: String },
    /// Its candidate `version` is not signed off.
    CandidateNotSignedOff { version: String },
    /// A removal, carryover or other change recorded after its candidate `version` voided it.
    CandidateInvalidated { version: String },
}

impl fmt::Display for NotReadyReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let version = |v: &str| crate::text::one_line(v, MAX_RELEASE_VERSION);
        match self {
            Self::BlockerOpen { count } => write!(f, "{count} blocker(s) open"),
            Self::BlockerFailed { count } => write!(f, "{count} blocker(s) closed failed"),
            Self::BlockerUnlandedOrReview { count } => {
                write!(f, "{count} blocker(s) wait on reviews or a result pull request not landed")
            }
            Self::CandidateMissing => write!(f, "no candidate recorded"),
            Self::CandidateUnverified { version: v } => write!(f, "candidate {} not verified", version(v)),
            Self::CandidateNotSignedOff { version: v } => write!(f, "candidate {} not signed off", version(v)),
            Self::CandidateInvalidated { version: v } => write!(f, "candidate {} voided by a later change", version(v)),
        }
    }
}

/// What a lead or a human asks the keeper of a milestone, inside [`TaskOp::Milestone`]. Who acts for a board is the
/// keeper's to check (`docs/design/milestones.md` §3.2); [`MilestoneOp::check`] checks only the request's own shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum MilestoneOp {
    /// Create a milestone named `name` on board `board`, which takes part in it from the start, accepted, under
    /// `local_owner` (the board's lead when not named) and `release_version` if any. Its id is allotted from the
    /// request's.
    Create {
        name: String,
        board: BoardPrefix,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        release_version: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        local_owner: Option<UserId>,
    },
    /// Invite board `board` to take part: by the milestone's owner.
    Invite {
        milestone: MilestoneId,
        board: BoardPrefix,
    },
    /// Accept or decline an invitation, for board `board`: on accepting, with the board's local owner and release
    /// version if any.
    Respond {
        milestone: MilestoneId,
        board: BoardPrefix,
        response: InviteResponse,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        release_version: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        local_owner: Option<UserId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Board `board` leaves the milestone it accepted. Its tasks still in scope leave it by the removal rules, under
    /// `removal`'s terms; a board with none names no terms.
    Leave {
        milestone: MilestoneId,
        board: BoardPrefix,
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        removal: Option<RemovalTerms>,
    },
    /// Set board `board`'s target: its repository and branch, with the branch's tip if resolved.
    SetBoardTarget {
        milestone: MilestoneId,
        board: BoardPrefix,
        repo: String,
        branch: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tip: Option<BranchTip>,
    },
    /// Record the tip of board `board`'s target branch, as observed outside ants.
    RecordBranchTip {
        milestone: MilestoneId,
        board: BoardPrefix,
        tip: BranchTip,
    },
    /// Add `tasks` to the scope, marked blockers when `blocker`.
    ScopeAdd {
        milestone: MilestoneId,
        tasks: Vec<TaskId>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        blocker: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Mark scoped task `task` a blocker of the milestone, or unmark it.
    SetBlocker {
        milestone: MilestoneId,
        task: TaskId,
        blocker: bool,
        reason: String,
    },
    /// Attest that `landing_commit`, the commit pull request `pr_url` of task `task` landed, is in the history of
    /// `target`, board `board`'s current target, as observed at `observed_at`: history only, never contents.
    AttestContainment {
        milestone: MilestoneId,
        board: BoardPrefix,
        task: TaskId,
        pr_url: String,
        landing_commit: String,
        target: EvidenceTarget,
        observed_at: DateTime<Utc>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    /// Remove `tasks` from the scope under `removal`'s terms.
    RemoveTasks {
        milestone: MilestoneId,
        tasks: Vec<TaskId>,
        removal: RemovalTerms,
    },
    /// Resolve the disarm left to do on pull request `pr_url` of removed task `task`, of the removal at
    /// `removal_seq` (its latest removal when not named).
    ResolveDisarm {
        milestone: MilestoneId,
        task: TaskId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        removal_seq: Option<u64>,
        pr_url: String,
        resolution: DisarmDraft,
    },
    /// Decide what to do of the late merge of removed task `task`'s pull request `pr_url`.
    ResolveLateMerge {
        milestone: MilestoneId,
        task: TaskId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        removal_seq: Option<u64>,
        pr_url: String,
        action: LateMergeAction,
        reason: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        follow_ups: Vec<removal::FollowUpDraft>,
    },
    /// Activate the milestone: its scope becomes the original commitment at the first activation.
    Activate {
        milestone: MilestoneId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Freeze the milestone's features.
    Freeze {
        milestone: MilestoneId,
        reason: String,
    },
    /// Let scoped task `task` start under the freeze.
    GrantException {
        milestone: MilestoneId,
        task: TaskId,
        reason: String,
    },
    RevokeException {
        milestone: MilestoneId,
        task: TaskId,
        reason: String,
    },
    /// Record board `board`'s release candidate: `version` at the full commit `commit`.
    RecordCandidate {
        milestone: MilestoneId,
        board: BoardPrefix,
        version: String,
        commit: String,
    },
    /// Record that board `board`'s candidate `version` at `commit` holds the work of `verified_tasks`, as verified
    /// at `observed_at`.
    VerifyCandidate {
        milestone: MilestoneId,
        board: BoardPrefix,
        version: String,
        commit: String,
        verified_tasks: BTreeSet<TaskId>,
        observed_at: DateTime<Utc>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    /// Sign off board `board`'s candidate `version` at `commit`.
    SignOffCandidate {
        milestone: MilestoneId,
        board: BoardPrefix,
        version: String,
        commit: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Carry `tasks` over to the planned milestone `to`, or to the backlog when `to` is none: none is marked done.
    /// After the freeze, a reduction of scope as any other, it carries each board's approval, and on a board with a
    /// pinned candidate a decision naming it.
    CarryOver {
        milestone: MilestoneId,
        tasks: Vec<TaskId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to: Option<MilestoneId>,
        reason: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        approvals: BTreeMap<BoardPrefix, ScopeApproval>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        candidate_decisions: BTreeMap<BoardPrefix, CandidateDecision>,
    },
    /// Complete the milestone.
    Complete {
        milestone: MilestoneId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

/// A branch tip observed outside ants ([`MilestoneOp::RecordBranchTip`]): the keeper records who and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BranchTip {
    /// The full commit, 40 lowercase hex ([`is_full_commit`]).
    pub sha: String,
    pub as_of: DateTime<Utc>,
}

/// How a disarm left to do is resolved ([`MilestoneOp::ResolveDisarm`]): the keeper records who and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DisarmDraft {
    /// The pull request at full commit `head` was seen disarmed on the forge at `observed_at`.
    ObservedDisarmed { head: String, observed_at: DateTime<Utc>, reason: String },
    /// The risk is accepted without an observed disarm.
    AcceptedRisk { reason: String },
}

/// What a removal of scoped tasks carries, at each entry point (`RemoveTasks`, `Leave` with scoped tasks): the
/// approval and the candidate decision of each board that needs them, keyed by board, and the preview it applies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RemovalTerms {
    pub reason: String,
    /// The digest of the removal preview approved ([`crate::RemovalPreview::preview_digest`]): `sha256:` and 64
    /// lowercase hex.
    pub preview_digest: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub request_exclusion: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub approvals: BTreeMap<BoardPrefix, ScopeApproval>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub candidate_decisions: BTreeMap<BoardPrefix, CandidateDecision>,
    /// What to do of merged work: [`RemovalAction::ScopeOnly`] unless a follow-up is asked for.
    #[serde(default)]
    pub action: RemovalAction,
    /// The follow-up tasks of [`RemovalAction::CreateRevertTasks`] or [`RemovalAction::CreateFeatureDisableTask`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub follow_ups: Vec<removal::FollowUpDraft>,
}

impl RemovalTerms {
    fn check(&self) -> Result<(), String> {
        check_reason(&self.reason)?;
        check_preview_digest(&self.preview_digest)?;
        for (board, decision) in &self.candidate_decisions {
            decision.check().map_err(|why| format!("the candidate decision for board {board}: {why}"))?;
        }
        removal::check_follow_ups(self.action.follow_ups(), &self.follow_ups)
    }
}

impl MilestoneOp {
    /// The milestone it acts on; none for a creation, whose id the keeper allots.
    pub fn milestone(&self) -> Option<&MilestoneId> {
        match self {
            Self::Create { .. } => None,
            Self::Invite { milestone, .. }
            | Self::Respond { milestone, .. }
            | Self::Leave { milestone, .. }
            | Self::SetBoardTarget { milestone, .. }
            | Self::RecordBranchTip { milestone, .. }
            | Self::ScopeAdd { milestone, .. }
            | Self::SetBlocker { milestone, .. }
            | Self::AttestContainment { milestone, .. }
            | Self::RemoveTasks { milestone, .. }
            | Self::ResolveDisarm { milestone, .. }
            | Self::ResolveLateMerge { milestone, .. }
            | Self::Activate { milestone, .. }
            | Self::Freeze { milestone, .. }
            | Self::GrantException { milestone, .. }
            | Self::RevokeException { milestone, .. }
            | Self::RecordCandidate { milestone, .. }
            | Self::VerifyCandidate { milestone, .. }
            | Self::SignOffCandidate { milestone, .. }
            | Self::CarryOver { milestone, .. }
            | Self::Complete { milestone, .. } => Some(milestone),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Create { .. } => "create",
            Self::Invite { .. } => "invite",
            Self::Respond { .. } => "respond",
            Self::Leave { .. } => "leave",
            Self::SetBoardTarget { .. } => "set_board_target",
            Self::RecordBranchTip { .. } => "record_branch_tip",
            Self::ScopeAdd { .. } => "scope_add",
            Self::SetBlocker { .. } => "set_blocker",
            Self::AttestContainment { .. } => "attest_containment",
            Self::RemoveTasks { .. } => "remove_tasks",
            Self::ResolveDisarm { .. } => "resolve_disarm",
            Self::ResolveLateMerge { .. } => "resolve_late_merge",
            Self::Activate { .. } => "activate",
            Self::Freeze { .. } => "freeze",
            Self::GrantException { .. } => "grant_exception",
            Self::RevokeException { .. } => "revoke_exception",
            Self::RecordCandidate { .. } => "record_candidate",
            Self::VerifyCandidate { .. } => "verify_candidate",
            Self::SignOffCandidate { .. } => "sign_off_candidate",
            Self::CarryOver { .. } => "carry_over",
            Self::Complete { .. } => "complete",
        }
    }

    /// Why the operation is malformed, if it is: its text, versions, commits, URLs and lists out of bounds. Who may
    /// make it, and whether the milestone's state allows it, is the keeper's to check.
    pub fn check(&self) -> Result<(), String> {
        let optional =
            |text: &Option<String>, check: fn(&str) -> Result<(), String>| text.as_deref().map_or(Ok(()), check);
        match self {
            Self::Create { name, release_version, .. } => {
                check_title(name)?;
                optional(release_version, check_release_version)
            }
            Self::Invite { .. } => Ok(()),
            Self::Respond { response, release_version, local_owner, reason, .. } => {
                if *response == InviteResponse::Decline && (release_version.is_some() || local_owner.is_some()) {
                    return Err("a board declining names no release version and no local owner".to_owned());
                }
                optional(release_version, check_release_version)?;
                optional(reason, check_reason)
            }
            Self::Leave { reason, removal, .. } => {
                check_reason(reason)?;
                removal.as_ref().map_or(Ok(()), RemovalTerms::check)
            }
            Self::SetBoardTarget { repo, branch, tip, .. } => {
                check_repo(repo)?;
                check_branch(branch)?;
                tip.as_ref().map_or(Ok(()), |tip| check_full_commit("branch tip", &tip.sha))
            }
            Self::RecordBranchTip { tip, .. } => check_full_commit("branch tip", &tip.sha),
            Self::ScopeAdd { tasks, reason, .. } => {
                check_batch("scope addition", tasks)?;
                optional(reason, check_reason)
            }
            Self::SetBlocker { reason, .. }
            | Self::Freeze { reason, .. }
            | Self::GrantException { reason, .. }
            | Self::RevokeException { reason, .. } => check_reason(reason),
            Self::AttestContainment { task, board, pr_url, landing_commit, target, note, .. } => {
                if task.board() != *board {
                    return Err(format!("task {task} is not on board {board}"));
                }
                check_pr_url(pr_url)?;
                check_full_commit("landing commit", landing_commit)?;
                target.check_attestable()?;
                optional(note, check_note)
            }
            Self::RemoveTasks { tasks, removal, .. } => {
                check_batch("removal", tasks)?;
                removal.check()
            }
            Self::ResolveDisarm { pr_url, resolution, .. } => {
                check_pr_url(pr_url)?;
                match resolution {
                    DisarmDraft::ObservedDisarmed { head, reason, .. } => {
                        check_full_commit("observed head", head)?;
                        check_reason(reason)
                    }
                    DisarmDraft::AcceptedRisk { reason } => check_reason(reason),
                }
            }
            Self::ResolveLateMerge { pr_url, action, reason, follow_ups, .. } => {
                check_pr_url(pr_url)?;
                check_reason(reason)?;
                removal::check_follow_ups(action.follow_ups(), follow_ups)
            }
            Self::Activate { reason, .. } | Self::Complete { reason, .. } => optional(reason, check_reason),
            Self::RecordCandidate { version, commit, .. } => {
                check_release_version(version)?;
                check_full_commit("candidate commit", commit)
            }
            Self::VerifyCandidate { version, commit, verified_tasks, note, .. } => {
                check_release_version(version)?;
                check_full_commit("candidate commit", commit)?;
                if verified_tasks.len() > MAX_MILESTONE_BATCH {
                    return Err(format!("a verification names at most {MAX_MILESTONE_BATCH} tasks"));
                }
                optional(note, check_note)
            }
            Self::SignOffCandidate { version, commit, reason, .. } => {
                check_release_version(version)?;
                check_full_commit("candidate commit", commit)?;
                optional(reason, check_reason)
            }
            Self::CarryOver { milestone, tasks, to, reason, candidate_decisions, .. } => {
                if to.as_ref() == Some(milestone) {
                    return Err(format!("milestone {milestone} carries nothing over to itself"));
                }
                check_batch("carryover", tasks)?;
                check_reason(reason)?;
                for (board, decision) in candidate_decisions {
                    decision.check().map_err(|why| format!("the candidate decision for board {board}: {why}"))?;
                }
                Ok(())
            }
        }
    }
}

/// What a lead or a human asks the keeper of a board's focus, inside [`TaskOp::BoardFocus`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum FocusOp {
    /// Focus board `board` on `milestone`, or on none.
    SetFocus {
        board: BoardPrefix,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        milestone: Option<MilestoneId>,
        reason: String,
    },
    /// Set board `board`'s spillover and backlog.
    SetPolicy { board: BoardPrefix, spillover: bool, backlog: bool },
}

impl FocusOp {
    /// The board it acts on.
    pub fn board(&self) -> &BoardPrefix {
        match self {
            Self::SetFocus { board, .. } | Self::SetPolicy { board, .. } => board,
        }
    }

    pub fn check(&self) -> Result<(), String> {
        match self {
            Self::SetFocus { reason, .. } => check_reason(reason),
            Self::SetPolicy { .. } => Ok(()),
        }
    }
}

/// One change of milestone `milestone`, made by `by` at `at` (the NATS server's clock): a message of its key
/// ([`MilestoneId::key`]) in [`crate::TASKS_BUCKET`], beside the milestone as it left it. Its log never expires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneEvent {
    pub milestone: MilestoneId,
    pub by: UserId,
    pub at: DateTime<Utc>,
    /// The request the keeper stored it for: a repeat of the request is answered with this record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<Uuid>,
    pub change: MilestoneChange,
}

/// What a [`MilestoneEvent`] records. A change the keeper makes on its own, observing a forge or settling what a
/// request left pending, is by [`UserId::keeper`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MilestoneChange {
    Created {
        name: String,
        owner_board: BoardPrefix,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        release_version: Option<String>,
        local_owner: UserId,
    },
    Invited {
        board: BoardPrefix,
    },
    Accepted {
        board: BoardPrefix,
        local_owner: UserId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        release_version: Option<String>,
    },
    Declined {
        board: BoardPrefix,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Board `board` left: its tasks still in scope left with it, each recorded in `removals`.
    Left {
        board: BoardPrefix,
        reason: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        removals: Vec<RemovalRecord>,
    },
    BoardTargetSet {
        board: BoardPrefix,
        repo: String,
        branch: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tip: Option<ResolvedBranchTip>,
    },
    BranchTipRecorded {
        board: BoardPrefix,
        tip: ResolvedBranchTip,
    },
    ScopeAdded {
        tasks: Vec<TaskId>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        blocker: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    BlockerSet {
        task: TaskId,
        blocker: bool,
        reason: String,
    },
    /// Task `duplicate` closed as a duplicate of `original`, which takes its place: the duplicate leaves the scope,
    /// and the original, joining it unless in it already, takes the blocker mark the duplicate's scope entry held.
    DuplicateResolved {
        duplicate: TaskId,
        original: TaskId,
    },
    ContainmentAttested {
        attestation: ContainmentAttestation,
    },
    /// Tasks left the scope, each recorded with the evidence of its apply; their exposures open at this event.
    TasksRemoved {
        removals: Vec<RemovalRecord>,
    },
    /// Pull request `pr_url`, linked to removed task `task` at `link_seq`, before the milestone completed, joined the
    /// watch of the removal at `removal_seq`.
    RemovalPrWatchAdded {
        removal_seq: u64,
        task: TaskId,
        pr_url: String,
        origin: WatchOrigin,
        link_seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        merged: Option<MergedPull>,
        at: DateTime<Utc>,
    },
    /// A watched pull request was seen open at `head` with `arm`: the observation baseline moved.
    RemovalPrObserved {
        removal_seq: u64,
        task: TaskId,
        pr_url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        head: Option<String>,
        arm: ObservableArmState,
        at: DateTime<Utc>,
    },
    RemovalDisarmResolved {
        removal_seq: u64,
        task: TaskId,
        pr_url: String,
        resolution: DisarmResolution,
    },
    /// A resolved disarm is left to do again: the pull request was re-armed, or has a new head.
    RemovalDisarmReopened {
        removal_seq: u64,
        task: TaskId,
        pr_url: String,
        trigger: DisarmTrigger,
        at: DateTime<Utc>,
    },
    RemovalPrClosed {
        removal_seq: u64,
        task: TaskId,
        pr_url: String,
        at: DateTime<Utc>,
    },
    RemovalLateMergeObserved {
        removal_seq: u64,
        task: TaskId,
        pr_url: String,
        repo: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        head: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        merge_sha: Option<String>,
        at: DateTime<Utc>,
        post_completion: bool,
    },
    /// The commit a late landing made, first seen without it.
    RemovalLandingCommitLearned {
        removal_seq: u64,
        task: TaskId,
        pr_url: String,
        merge_sha: String,
        at: DateTime<Utc>,
    },
    LateMergeResolved {
        removal_seq: u64,
        task: TaskId,
        pr_url: String,
        resolution: LateMergeResolution,
    },
    Activated {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Frozen {
        reason: String,
    },
    ExceptionGranted {
        task: TaskId,
        reason: String,
    },
    ExceptionRevoked {
        task: TaskId,
        reason: String,
    },
    CandidateRecorded {
        board: BoardPrefix,
        version: String,
        commit: String,
    },
    CandidateVerified {
        board: BoardPrefix,
        version: String,
        commit: String,
        verified_tasks: BTreeSet<TaskId>,
        observed_at: DateTime<Utc>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    CandidateSignedOff {
        board: BoardPrefix,
        version: String,
        commit: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// `tasks` left for milestone `to`, or the backlog, with the approvals and candidate decisions a frozen
    /// milestone's carryover carries.
    CarriedOver {
        tasks: Vec<TaskId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to: Option<MilestoneId>,
        reason: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        approvals: BTreeMap<BoardPrefix, ScopeApproval>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        candidate_decisions: BTreeMap<BoardPrefix, CandidateDecision>,
    },
    /// `tasks` arrived from milestone `from`, carried over by its record at `origin_seq`.
    CarriedOverIn {
        from: MilestoneId,
        origin_seq: u64,
        tasks: Vec<TaskId>,
    },
    Completed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// What the record at `origin_seq` left to do on other keys is done, by the keeper: with the follow-up tasks it
    /// created, of a removal or of the late merge `late_merge`, and those it could not create (`skipped`).
    Settled {
        origin_seq: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        created_tasks: Vec<TaskId>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        skipped: Vec<record::SkippedFollowUp>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        late_merge: Option<record::LateMergeRef>,
    },
}

impl MilestoneChange {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Created { .. } => "created",
            Self::Invited { .. } => "invited",
            Self::Accepted { .. } => "accepted",
            Self::Declined { .. } => "declined",
            Self::Left { .. } => "left",
            Self::BoardTargetSet { .. } => "board_target_set",
            Self::BranchTipRecorded { .. } => "branch_tip_recorded",
            Self::ScopeAdded { .. } => "scope_added",
            Self::BlockerSet { .. } => "blocker_set",
            Self::DuplicateResolved { .. } => "duplicate_resolved",
            Self::ContainmentAttested { .. } => "containment_attested",
            Self::TasksRemoved { .. } => "tasks_removed",
            Self::RemovalPrWatchAdded { .. } => "removal_pr_watch_added",
            Self::RemovalPrObserved { .. } => "removal_pr_observed",
            Self::RemovalDisarmResolved { .. } => "removal_disarm_resolved",
            Self::RemovalDisarmReopened { .. } => "removal_disarm_reopened",
            Self::RemovalPrClosed { .. } => "removal_pr_closed",
            Self::RemovalLateMergeObserved { .. } => "removal_late_merge_observed",
            Self::RemovalLandingCommitLearned { .. } => "removal_landing_commit_learned",
            Self::LateMergeResolved { .. } => "late_merge_resolved",
            Self::Activated { .. } => "activated",
            Self::Frozen { .. } => "frozen",
            Self::ExceptionGranted { .. } => "exception_granted",
            Self::ExceptionRevoked { .. } => "exception_revoked",
            Self::CandidateRecorded { .. } => "candidate_recorded",
            Self::CandidateVerified { .. } => "candidate_verified",
            Self::CandidateSignedOff { .. } => "candidate_signed_off",
            Self::CarriedOver { .. } => "carried_over",
            Self::CarriedOverIn { .. } => "carried_over_in",
            Self::Completed { .. } => "completed",
            Self::Settled { .. } => "settled",
        }
    }

    /// Whether it can change what [`crate::MilestonePolicy`] makes of a task: the milestone's phase, its scope,
    /// blockers or exceptions, or a board's part in it. A recorded candidate moves a frozen milestone to its release
    /// candidate; a forge observation, a target, a candidate's verification or sign-off, an attestation or a
    /// settlement changes none of them.
    pub fn moves_policy(&self) -> bool {
        match self {
            Self::Created { .. }
            | Self::Invited { .. }
            | Self::Accepted { .. }
            | Self::Declined { .. }
            | Self::Left { .. }
            | Self::ScopeAdded { .. }
            | Self::BlockerSet { .. }
            | Self::DuplicateResolved { .. }
            | Self::TasksRemoved { .. }
            | Self::Activated { .. }
            | Self::Frozen { .. }
            | Self::ExceptionGranted { .. }
            | Self::ExceptionRevoked { .. }
            | Self::CarriedOver { .. }
            | Self::CarriedOverIn { .. }
            | Self::CandidateRecorded { .. }
            | Self::Completed { .. } => true,
            Self::BoardTargetSet { .. }
            | Self::BranchTipRecorded { .. }
            | Self::ContainmentAttested { .. }
            | Self::RemovalPrWatchAdded { .. }
            | Self::RemovalPrObserved { .. }
            | Self::RemovalDisarmResolved { .. }
            | Self::RemovalDisarmReopened { .. }
            | Self::RemovalPrClosed { .. }
            | Self::RemovalLateMergeObserved { .. }
            | Self::RemovalLandingCommitLearned { .. }
            | Self::LateMergeResolved { .. }
            | Self::CandidateVerified { .. }
            | Self::CandidateSignedOff { .. }
            | Self::Settled { .. } => false,
        }
    }
}

/// One change of the boards' focus, made by `by` at `at`: a message of [`FOCUS_KEY`] in [`crate::TASKS_BUCKET`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct FocusEvent {
    pub by: UserId,
    pub at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<Uuid>,
    pub change: FocusChange,
}

/// What a [`FocusEvent`] records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FocusChange {
    /// Board `board` focuses on `milestone`, or on none.
    FocusSet {
        board: BoardPrefix,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        milestone: Option<MilestoneId>,
        reason: String,
    },
    PolicySet {
        board: BoardPrefix,
        spillover: bool,
        backlog: bool,
    },
    /// Milestone `milestone` activated, and became the focus of `boards`, each of which focused on none.
    AutoFocused {
        milestone: MilestoneId,
        boards: Vec<BoardPrefix>,
    },
    /// Milestone `milestone` completed, or `boards` left it: those focused on it focus on none.
    FocusCleared {
        milestone: MilestoneId,
        boards: Vec<BoardPrefix>,
    },
}

/// Whether `sha` is a full commit: 40 lowercase hex.
pub fn is_full_commit(sha: &str) -> bool {
    sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(crate) fn check_full_commit(what: &str, sha: &str) -> Result<(), String> {
    if is_full_commit(sha) { Ok(()) } else { Err(format!("a {what} is a full commit: 40 lowercase hex")) }
}

/// Check a release version: 1 to [`MAX_RELEASE_VERSION`] printable characters, no whitespace.
pub(crate) fn check_release_version(version: &str) -> Result<(), String> {
    let len = version.chars().count();
    if len == 0 || len > MAX_RELEASE_VERSION || version.chars().any(|c| c.is_whitespace() || !shown_in_line(c)) {
        return Err(format!("a release version is 1-{MAX_RELEASE_VERSION} printable characters, no whitespace"));
    }
    Ok(())
}

/// Check a repository: its canonical URL, `https://<host>/<path>` with scheme and host lowercase, no `.git`, no
/// trailing slash, no credentials, query or fragment.
pub(crate) fn check_repo(repo: &str) -> Result<(), String> {
    let invalid =
        || Err(format!("a repository is its canonical HTTPS URL, such as https://host/account/repo: {repo:?}"));
    let Some(rest) = repo.strip_prefix("https://") else { return invalid() };
    let Some((host, path)) = rest.split_once('/') else { return invalid() };
    let canonical = repo.len() <= MAX_TASK_FIELD
        && !host.is_empty()
        && host.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-.:".contains(&b))
        && !path.is_empty()
        && !path.ends_with('/')
        && !path.ends_with(".git")
        && !path.split('/').any(|part| part.is_empty() || part == "." || part == "..")
        && path.chars().all(|c| c.is_ascii_graphic() && !"?#@\\".contains(c))
        && url::Url::parse(repo).is_ok();
    if canonical { Ok(()) } else { invalid() }
}

/// Check a branch: 1 to [`MAX_TASK_FIELD`] characters, no whitespace, control character or `..`.
pub(crate) fn check_branch(branch: &str) -> Result<(), String> {
    let len = branch.chars().count();
    if len == 0
        || len > MAX_TASK_FIELD
        || branch.contains("..")
        || branch.chars().any(|c| c.is_whitespace() || !shown_in_line(c))
    {
        return Err(format!("a branch is 1-{MAX_TASK_FIELD} characters, without whitespace or \"..\""));
    }
    Ok(())
}

/// Check a pull request's URL: an absolute HTTPS URL of one line.
pub(crate) fn check_pr_url(url: &str) -> Result<(), String> {
    super::check_reference_url(url).map_err(|_| format!("a pull request is named by its HTTPS URL: {url:?}"))
}

/// Check a note: at most [`MAX_TASK_REASON`] characters, lines of no control character.
pub(crate) fn check_note(note: &str) -> Result<(), String> {
    check_text("note", note, MAX_TASK_REASON)
}

/// Check a removal preview's digest: `sha256:` and 64 lowercase hex.
pub(crate) fn check_preview_digest(digest: &str) -> Result<(), String> {
    let valid = digest
        .strip_prefix("sha256:")
        .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
    if valid { Ok(()) } else { Err("a preview digest is sha256: and 64 lowercase hex".to_owned()) }
}

/// Check the tasks an operation names: 1 to [`MAX_MILESTONE_BATCH`], none twice.
pub(super) fn check_batch(what: &str, tasks: &[TaskId]) -> Result<(), String> {
    if tasks.is_empty() || tasks.len() > MAX_MILESTONE_BATCH {
        return Err(format!("a {what} names 1-{MAX_MILESTONE_BATCH} tasks"));
    }
    let mut seen = BTreeSet::new();
    match tasks.iter().find(|t| !seen.insert(*t)) {
        Some(task) => Err(format!("a {what} names task {task} twice")),
        None => Ok(()),
    }
}

/// Check a follow-up's draft as a creation would.
fn check_draft(draft: &TaskDraft) -> Result<(), String> {
    check_title(&draft.title)?;
    super::check_priority(draft.priority)
}

#[cfg(test)]
mod tests;
