//! Removing work from a milestone: the approval and the candidate decision it carries, the record kept of each removal
//! with the evidence of its apply, and the exposure watched after it, its disarms and late merges
//! (`docs/design/milestones.md` §6.2-§6.4, §7.1).

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::evidence::{EvidenceTarget, ObservableArmState, TaskRemovalEvidence};
use super::{MAX_FOLLOW_UPS, MilestoneId, check_draft, check_full_commit, check_release_version};
use crate::{BoardPrefix, MergedPull, TaskDraft, TaskId, UserId};

/// The explicit after-freeze approval of a scope reduction on a board, by one who acts for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ScopeApproval {
    pub by: UserId,
    pub at: DateTime<Utc>,
}

/// The decision recorded for a scope reduction on a board with a pinned candidate: it names that candidate, which the
/// removal voids until one is recorded and verified again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CandidateDecision {
    pub version: String,
    pub commit: String,
    pub by: UserId,
    pub at: DateTime<Utc>,
    pub reason: String,
}

impl CandidateDecision {
    pub(crate) fn check(&self) -> Result<(), String> {
        check_release_version(&self.version)?;
        check_full_commit("candidate commit", &self.commit)?;
        crate::tasks::check_reason(&self.reason)
    }
}

/// What a removal does of merged work, beside leaving the scope. Nothing reverts by itself, and disabling a feature is
/// never said to remove its code.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RemovalAction {
    /// Remove from the scope only.
    #[default]
    ScopeOnly,
    CreateRevertTasks,
    CreateFeatureDisableTask,
}

impl RemovalAction {
    pub(super) fn follow_ups(self) -> FollowUps {
        match self {
            Self::ScopeOnly => FollowUps::None,
            Self::CreateRevertTasks => FollowUps::Some,
            Self::CreateFeatureDisableTask => FollowUps::One,
        }
    }
}

/// What a removal preview offers for a task: a [`RemovalAction`], or cancelling the removal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RemovalChoice {
    ScopeOnly,
    CreateRevertTasks,
    CreateFeatureDisableTask,
    Cancel,
}

/// What a resolution of a late merge does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LateMergeAction {
    /// Acknowledge it, leaving the scope as it is.
    ScopeOnlyAck,
    CreateRevertTasks,
    CreateFeatureDisableTask,
}

impl LateMergeAction {
    pub(super) fn follow_ups(self) -> FollowUps {
        match self {
            Self::ScopeOnlyAck => FollowUps::None,
            Self::CreateRevertTasks => FollowUps::Some,
            Self::CreateFeatureDisableTask => FollowUps::One,
        }
    }
}

/// How many follow-up tasks an action creates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FollowUps {
    None,
    One,
    Some,
}

/// A follow-up task a removal or a late merge's resolution creates, a revert or a feature's disabling, on any board.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct FollowUpDraft {
    pub board: BoardPrefix,
    pub draft: TaskDraft,
}

pub(super) fn check_follow_ups(wanted: FollowUps, follow_ups: &[FollowUpDraft]) -> Result<(), String> {
    match (wanted, follow_ups.len()) {
        (FollowUps::None, 0) | (FollowUps::One, 1) => {}
        (FollowUps::Some, 1..=MAX_FOLLOW_UPS) => {}
        (FollowUps::None, _) => return Err("only a revert or a disabling creates follow-up tasks".to_owned()),
        (FollowUps::One, _) => return Err("disabling a feature creates one follow-up task".to_owned()),
        (FollowUps::Some, _) => return Err(format!("reverting creates 1-{MAX_FOLLOW_UPS} follow-up tasks")),
    }
    for follow_up in follow_ups {
        if follow_up.draft.untrusted || follow_up.draft.review.is_some() {
            return Err("a follow-up task is neither untrusted nor a review".to_owned());
        }
        check_draft(&follow_up.draft)?;
    }
    Ok(())
}

/// That the landing commit of pull request `pr_url` of task `task` is in the history of `target`, board `board`'s
/// target, as `attested_by` observed at `observed_at`: history only, never contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ContainmentAttestation {
    pub board: BoardPrefix,
    pub task: TaskId,
    pub pr_url: String,
    pub landing_commit: String,
    pub target: EvidenceTarget,
    pub attested_by: UserId,
    pub observed_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// What voided a board's candidate: a removal, carryover, scope addition or late merge recorded after it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CandidateInvalidation {
    pub at: DateTime<Utc>,
    pub by: UserId,
    pub reason: String,
    /// The stream sequence of the milestone's record that voided it.
    pub event_seq: u64,
}

/// What made a disarm left to do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DisarmTrigger {
    /// The removal asked for exclusion.
    RemovalRequestedExclusion,
    /// The pull request was linked to the removed task after the removal, before the milestone completed.
    LateLinkedPr,
    /// It was seen armed again after a resolution.
    ReArmedOnForge { arm: ObservableArmState },
    /// It has a new head since a resolution.
    HeadChanged {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        old_head: Option<String>,
        new_head: String,
    },
}

/// The pull request at `head` was seen disarmed on the forge: no proof of exclusion, and no hold on the forge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct DisarmObservation {
    pub pr_url: String,
    pub head: String,
    pub by: UserId,
    pub observed_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    pub reason: String,
}

/// The disarm's risk accepted without an observed disarm: shown apart from an observation, no proof of exclusion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct DisarmAcceptedRisk {
    pub pr_url: String,
    /// Its head when decided, if known: a later head makes the disarm left to do again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_at_decision: Option<String>,
    pub arm_at_decision: ObservableArmState,
    pub by: UserId,
    pub decided_at: DateTime<Utc>,
    pub reason: String,
}

/// The arm state last known since a disarm's resolution, unknown and stale observations leaving it be: an edge from
/// unarmed to armed reopens the disarm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum KnownArmBaseline {
    Unarmed,
    ArmedOrQueued,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DisarmResolution {
    ObservedDisarmed(DisarmObservation),
    AcceptedRisk(DisarmAcceptedRisk),
}

/// A disarm: left to do since `since`, or resolved; never merged into one done state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum DisarmStatus {
    Pending { since: DateTime<Utc>, trigger: DisarmTrigger },
    Resolved { resolution: DisarmResolution },
}

/// A disarm a removal left, as an apply answers it ([`crate::TaskOutcome::MilestoneApplied`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct OutstandingDisarm {
    pub removal_seq: u64,
    pub task: TaskId,
    pub board: BoardPrefix,
    pub pr_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_head: Option<String>,
    pub observable_arm: ObservableArmState,
    pub status: DisarmStatus,
    /// Resolutions a re-arm or a new head superseded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<DisarmResolution>,
}

/// How a pull request joined a removal's watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WatchOrigin {
    /// Linked to the task when it was removed.
    AtRemoval,
    /// Linked to it later, before the milestone completed.
    LinkedBeforeComplete,
}

/// Whether a watched pull request is still watched: until it closes or lands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WatchedPrState {
    Active,
    ClosedWithoutLanding {
        at: DateTime<Utc>,
    },
    Landed {
        at: DateTime<Utc>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        head: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        merge_sha: Option<String>,
    },
}

/// A pull request of a removed task, watched until it closes or lands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct WatchedPr {
    pub pr_url: String,
    pub origin: WatchOrigin,
    /// The stream sequence of the milestone's record it joined at.
    pub joined_seq: u64,
    pub watch_state: WatchedPrState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_head: Option<String>,
    pub last_arm: ObservableArmState,
    /// The arm state known since the current resolution: none while the disarm is left to do, or after a risk accepted
    /// with the arm unknown and nothing observed since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arm_since_resolution: Option<KnownArmBaseline>,
    /// Its disarm, when the removal asked for exclusion; kept on a closed or landed watch for the record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disarm: Option<DisarmStatus>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disarm_history: Vec<DisarmResolution>,
}

/// A pull request linked to a removed task before its milestone completed, waiting to join the removal's watch: kept
/// on the task ([`crate::Task::pending_removal_watches`]) until the keeper records it on the milestone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PendingRemovalWatch {
    pub milestone: MilestoneId,
    pub removal_seq: u64,
    pub pr_url: String,
    /// The stream sequence of the task's record that linked it.
    pub link_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged: Option<MergedPull>,
}

/// A watched pull request that landed after its removal applied, before or after the milestone completed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct LateMergeObserved {
    pub pr_url: String,
    pub repo: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_sha: Option<String>,
    pub observed_at: DateTime<Utc>,
    /// Whether it landed after the milestone completed: it warns without reopening it.
    pub post_completion: bool,
}

/// What one who acts for the board decided of a late merge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct LateMergeResolution {
    pub by: UserId,
    pub at: DateTime<Utc>,
    pub action: LateMergeAction,
    pub reason: String,
    /// The follow-up tasks it created, on any board.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_tasks: Vec<TaskId>,
}

/// How a task left a milestone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RemovalKind {
    RemoveTasks,
    /// Its board left the milestone.
    Leave,
    /// It was closed as a duplicate of `duplicate_of`, which is in another milestone or on a board not taking part.
    DuplicateClose {
        duplicate_of: TaskId,
    },
}

/// Where a task's work stood when removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RemovalWorkState {
    NotStarted,
    /// Under way: an attempt is live.
    Active,
    OpenPr,
    Merged,
    /// In the board's recorded candidate.
    Candidate,
}

/// The record of one task's removal, kept with the evidence the keeper evaluated for the preview it applied: later
/// forge or attestation changes never rewrite it, and show in the task's [`RemovalExposure`] instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RemovalRecord {
    /// The stream sequence of the milestone's record of the removal: 0 in the event that records it, until settled.
    pub removal_seq: u64,
    pub task: TaskId,
    pub board: BoardPrefix,
    pub kind: RemovalKind,
    pub by: UserId,
    pub at: DateTime<Utc>,
    pub reason: String,
    pub request_exclusion: bool,
    pub preview_digest: String,
    pub was_blocker: bool,
    pub work_state_at_apply: RemovalWorkState,
    pub evidence_at_apply: TaskRemovalEvidence,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval: Option<ScopeApproval>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_decision: Option<CandidateDecision>,
    /// The follow-up tasks it created, on any board.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_tasks: Vec<TaskId>,
}

/// What a removed task still exposes: its pull requests watched until each closes or lands, its disarms and late merges.
/// A task removed before any pull request is tracked all the same.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RemovalExposure {
    pub removal_seq: u64,
    pub task: TaskId,
    pub board: BoardPrefix,
    pub request_exclusion: bool,
    pub removed_at_seq: u64,
    /// By pull request URL.
    pub watched_prs: BTreeMap<String, WatchedPr>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub late_merges: Vec<LateMergeObserved>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_merge_decision: Option<LateMergeResolution>,
}

/// A late landing of a removed task's pull request, as a milestone's views show it, before or after it completed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct LateMergeWarning {
    pub board: BoardPrefix,
    pub removal_seq: u64,
    pub task: TaskId,
    pub pr_url: String,
    pub repo: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_sha: Option<String>,
    pub observed_at: DateTime<Utc>,
    /// Whether it landed after the milestone completed, which it does not reopen.
    pub post_completion: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution: Option<LateMergeResolution>,
    pub allowed_actions: Vec<LateMergeAction>,
}
