//! A board's target and the three kinds of release-inclusion evidence a removal shows apart: landed, contained and
//! verified in the candidate (`docs/design/milestones.md` §6.1). Nothing here shows code left out: there is no
//! `NotMerged`, `NotContained` or `Excluded` anywhere.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{check_full_commit, check_release_version, check_repo};
use crate::forge::ForgeUnarmedReason;
use crate::{BoardPrefix, TaskId, UserId};

/// A board's repository and branch target, set by one who acts for the board.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BoardTarget {
    /// The repository's canonical URL, `https://<host>/<account>/<repo>`: the same branch name in two repositories
    /// never collides.
    pub repo: String,
    pub branch: String,
    /// The branch's tip, as resolved outside ants.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tip: Option<ResolvedBranchTip>,
    pub set_by: UserId,
    pub set_at: DateTime<Utc>,
    /// The stream sequence of the milestone's record that last changed the repository, the branch or the tip.
    pub set_seq: u64,
}

/// A target branch's tip, resolved outside ants and recorded by one who acts for the board.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ResolvedBranchTip {
    /// The full commit ([`super::is_full_commit`]).
    pub sha: String,
    /// When it was observed, outside ants.
    pub as_of: DateTime<Utc>,
    pub recorded_by: UserId,
    /// When the keeper recorded it, by the NATS server's clock.
    pub recorded_at: DateTime<Utc>,
}

/// The target evidence is evaluated against on a board: its candidate once one is recorded, else its branch target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EvidenceTarget {
    /// The board's recorded candidate, matched on version and commit exactly.
    Candidate { version: String, commit: String },
    /// The board's branch target, with its tip when resolved.
    Branch {
        repo: String,
        branch: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tip_sha: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tip_as_of: Option<DateTime<Utc>>,
    },
    /// Neither a candidate nor a target is set.
    Unset,
}

impl EvidenceTarget {
    /// The target a board's candidate or branch target makes, a candidate first.
    pub fn of(candidate: Option<(&str, &str)>, target: Option<&BoardTarget>) -> Self {
        match (candidate, target) {
            (Some((version, commit)), _) => Self::Candidate { version: version.to_owned(), commit: commit.to_owned() },
            (None, Some(t)) => Self::Branch {
                repo: t.repo.clone(),
                branch: t.branch.clone(),
                tip_sha: t.tip.as_ref().map(|tip| tip.sha.clone()),
                tip_as_of: t.tip.as_ref().map(|tip| tip.as_of),
            },
            (None, None) => Self::Unset,
        }
    }

    /// Check that it is a target a containment attestation can name: a candidate, or a branch with its tip resolved.
    pub fn check_attestable(&self) -> Result<(), String> {
        match self {
            Self::Candidate { version, commit } => {
                check_release_version(version)?;
                check_full_commit("candidate commit", commit)
            }
            Self::Branch { repo, branch, tip_sha: Some(sha), tip_as_of: Some(_) } => {
                check_repo(repo)?;
                super::check_branch(branch)?;
                check_full_commit("branch tip", sha)
            }
            Self::Branch { .. } => Err("containment is attested against a branch's resolved tip".to_owned()),
            Self::Unset => Err("containment is attested against a target".to_owned()),
        }
    }
}

/// One piece of evidence: known, or unknown with why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum EvidenceSlot<T> {
    Known(T),
    Unknown {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<EvidenceUnknownReason>,
    },
}

impl<T> EvidenceSlot<T> {
    pub fn unknown(reason: EvidenceUnknownReason) -> Self {
        Self::Unknown { reason: Some(reason) }
    }

    pub fn known(&self) -> Option<&T> {
        match self {
            Self::Known(value) => Some(value),
            Self::Unknown { .. } => None,
        }
    }
}

/// Why a piece of evidence is unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceUnknownReason {
    NoForgeOnBus,
    ForgeStale,
    ExternalForgeHost,
    PullMissingFromForgeState,
    TargetUnset,
    BranchTipUnresolved,
    LandingCommitUnknown,
    AttestationMissing,
    TargetMismatch,
    EvidenceStale,
    AttestationUnauthorized,
    CandidateNotPinned,
    CandidateUnverified,
    /// The candidate's verification was recorded by one who does not act for the board.
    VerificationUnauthorized,
    CandidateInvalidated,
    NotNamedInVerification,
}

/// A pull request's state as observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ObservedPrState {
    Open,
    Closed,
    Landed,
    Unknown,
}

/// Where a landing was learned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LandedSource {
    /// Fresh forge state on the bus.
    ForgeBusState,
    /// The task's pull request link, recorded merged.
    TaskLogLink,
}

/// Whether an open pull request's automatic merge is armed, as the forge's fresh bus state tells it
/// ([`crate::forge::ForgePull::readiness`]). What cannot be observed is unknown: never left to do, never unarmed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ObservableArmState {
    Unknown,
    Unarmed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<ForgeUnarmedReason>,
    },
    Armed,
    Queued,
}

impl ObservableArmState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Unarmed { .. } => "unarmed",
            Self::Armed => "armed",
            Self::Queued => "queued",
        }
    }

    /// Whether it is armed or queued: the forge would merge it.
    pub fn is_armed(&self) -> bool {
        matches!(self, Self::Armed | Self::Queued)
    }
}

/// Evidence 1: the pull request landed, making `landing_commit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct LandedEvidence {
    pub pr_url: String,
    /// The canonical URL of the repository it landed in.
    pub repo: String,
    /// The branch it landed on, only when fresh forge state gives it: unknown otherwise, never the board target's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// The commit its landing made: for a squash the merge commit, never the head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landing_commit: Option<String>,
    /// Its head when it landed, apart from the landing commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// When it was observed, by the NATS server's clock.
    pub observed_at: DateTime<Utc>,
    pub source: LandedSource,
}

/// Evidence 2: the landing commit is in the history of the board's current target, as one who acts for the board
/// attested. History only: a later revert can undo it, a cherry-pick carry code without it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ContainedEvidence {
    pub landing_commit: String,
    pub target: EvidenceTarget,
    pub attested_by: UserId,
    pub observed_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Evidence 3: the board's current candidate's verification names the task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct VerifiedCandidateEvidence {
    /// Always [`EvidenceTarget::Candidate`].
    pub target: EvidenceTarget,
    pub verified_by: UserId,
    pub observed_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// What is known of one pull request of a task being removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PrRemovalEvidence {
    pub pr_url: String,
    pub pr_state: ObservedPrState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    pub observable_arm: ObservableArmState,
    /// Known once it landed, unknown when its state cannot be observed, absent when freshly seen open or closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed: Option<EvidenceSlot<LandedEvidence>>,
    pub contained: EvidenceSlot<ContainedEvidence>,
}

/// The evidence on a task being removed, against its board's target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TaskRemovalEvidence {
    pub board_target: EvidenceTarget,
    /// By pull request URL; empty while the task has none linked.
    pub prs: Vec<PrRemovalEvidence>,
    pub verified_in_candidate: EvidenceSlot<VerifiedCandidateEvidence>,
}

/// What changed since a removal's preview, refusing its apply ([`crate::TaskRefusal::RemovalPreviewInvalidated`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum PreviewInvalidationReason {
    MilestoneChanged,
    ExclusionModeChanged,
    BoardTargetChanged { board: BoardPrefix },
    CandidateChanged { board: BoardPrefix },
    TaskChanged { task: TaskId },
    DependenciesChanged { task: TaskId },
    PullRequestChanged { task: TaskId, pr_url: String },
    ContainmentEvidenceChanged { task: TaskId, pr_url: String },
    CandidateVerificationChanged { task: TaskId },
}
