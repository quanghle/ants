//! A milestone's state and the boards' focus, as their keys' records leave them: [`Milestone`] folds the
//! [`MilestoneEvent`]s of `_m.id.<id>`, [`FocusTable`] the [`FocusEvent`]s of [`super::FOCUS_KEY`]. Folding a key's
//! every message gives the state its last record holds, so replay yields the same membership and history
//! (`docs/design/milestones.md` §2.2, §3.1).

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::evidence::{BoardTarget, EvidenceTarget, ObservableArmState, ObservedPrState};
use super::removal::{
    CandidateInvalidation, ContainmentAttestation, DisarmResolution, DisarmStatus, DisarmTrigger, KnownArmBaseline,
    LateMergeObserved, RemovalExposure, RemovalRecord, WatchOrigin, WatchedPr, WatchedPrState,
};
use super::{
    BoardParticipationState, FocusChange, FocusEvent, MilestoneChange, MilestoneEvent, MilestoneId, MilestonePhase,
    NotReadyReason,
};
use crate::{BoardPrefix, FreezeException, TaskId, TaskState, UserId};

/// Who made a change, when, at which stream sequence of the milestone's key, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ChangeMark {
    pub seq: u64,
    pub by: UserId,
    pub at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A board's part in a milestone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BoardParticipation {
    pub state: BoardParticipationState,
    /// The board's local owner, once it accepted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_owner: Option<UserId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<BoardTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate: Option<CandidateRecord>,
    /// The latest change of its participation: invited, accepted, declined or left.
    pub changed: ChangeMark,
}

impl BoardParticipation {
    pub fn is_accepted(&self) -> bool {
        self.state == BoardParticipationState::Accepted
    }

    /// The target evidence is evaluated against: its candidate once recorded, else its branch target.
    pub fn evidence_target(&self) -> EvidenceTarget {
        EvidenceTarget::of(
            self.candidate.as_ref().map(|c| (c.version.as_str(), c.commit.as_str())),
            self.target.as_ref(),
        )
    }
}

/// A board's release candidate, with its verification and sign-off, which name it exactly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CandidateRecord {
    pub version: String,
    pub commit: String,
    pub recorded: ChangeMark,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified: Option<CandidateVerification>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_off: Option<ChangeMark>,
    /// A change of the board's scope recorded after it, which voids it until another is recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invalidated: Option<CandidateInvalidation>,
}

impl CandidateRecord {
    /// Whether it names `version` at `commit`.
    pub fn is(&self, version: &str, commit: &str) -> bool {
        self.version == version && self.commit == commit
    }
}

/// That a candidate holds the work of `tasks`, as verified at `observed_at`: contents, apart from history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CandidateVerification {
    pub tasks: BTreeSet<TaskId>,
    pub observed_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub recorded: ChangeMark,
}

/// A task in a milestone's scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ScopeEntry {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_blocker: bool,
    /// When it joined the scope.
    pub added: ChangeMark,
    /// The milestone it was carried over from, and that milestone's record of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carried_from: Option<(MilestoneId, u64)>,
}

/// A task carried out of a milestone, to another or to the backlog: it stays open and on its board.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CarriedOut {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<MilestoneId>,
    pub was_blocker: bool,
    pub mark: ChangeMark,
}

/// A task that left the scope closed as a duplicate of `original`, which took its place.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct DuplicateResolution {
    pub original: TaskId,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub was_blocker: bool,
    /// Whether the original joined the scope by it, rather than being in it already.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub original_joined: bool,
    pub mark: ChangeMark,
}

/// A milestone as its key's records leave it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Milestone {
    pub id: MilestoneId,
    pub name: String,
    pub owner_board: BoardPrefix,
    pub phase: MilestonePhase,
    pub created: ChangeMark,
    pub boards: BTreeMap<BoardPrefix, BoardParticipation>,
    /// Its scope, the only record of which milestone a task is in.
    pub scope: BTreeMap<TaskId, ScopeEntry>,
    /// The scope at the first activation, by board: never changed after.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub original_commitment: BTreeMap<BoardPrefix, BTreeSet<TaskId>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activated: Option<ChangeMark>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen: Option<ChangeMark>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed: Option<ChangeMark>,
    /// Freeze exceptions, by task.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub exceptions: BTreeMap<TaskId, FreezeException>,
    /// The tasks carried out of it, each its latest.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub carried_out: BTreeMap<TaskId, CarriedOut>,
    /// One record per removal of a task, frozen at its apply.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removals: Vec<RemovalRecord>,
    /// The exposure of each removal, by `(removal_seq, task)`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exposures: Vec<RemovalExposure>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attestations: Vec<ContainmentAttestation>,
    /// The tasks that left the scope as duplicates, each its latest: counted through their originals. History: a
    /// duplicate reopened stays out of the scope and keeps its entry, so views of the original commitment follow the
    /// entry, not the task's current state.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub duplicates: BTreeMap<TaskId, DuplicateResolution>,
    /// The carryovers into it applied, by their origin `(from, origin_seq)`: one applies once.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub applied_origins: BTreeSet<(MilestoneId, u64)>,
    /// The stream sequence of its key's last record.
    pub last_seq: u64,
    /// The stream sequence of the record that last changed its phase: its creation's while planning.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub phase_seq: u64,
    /// The stream sequence of the record that last changed where each task stands in it: added to or removed from its
    /// scope, marked a blocker or not, excepted from its freeze, carried over or resolved as a duplicate. Kept once the
    /// task leaves, so what a task's schedule was read at never goes back ([`crate::MilestonePolicy::policy_seq`]).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub task_seq: BTreeMap<TaskId, u64>,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// Why a milestone's records do not fold.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FoldError {
    #[error("milestone {milestone}: its first record is {kind}, not its creation")]
    NotCreated { milestone: MilestoneId, kind: &'static str },
    #[error("milestone {milestone}: a record of {got} on its key")]
    WrongMilestone { milestone: MilestoneId, got: MilestoneId },
    #[error("milestone {milestone}: created again at {seq}")]
    CreatedTwice { milestone: MilestoneId, seq: u64 },
    #[error("milestone {milestone}: record {seq} does not follow {last}")]
    OutOfOrder { milestone: MilestoneId, seq: u64, last: u64 },
}

impl Milestone {
    /// The milestone its creation record at `seq` makes.
    pub fn created(event: &MilestoneEvent, seq: u64) -> Result<Self, FoldError> {
        let MilestoneChange::Created { name, owner_board, release_version, local_owner } = &event.change else {
            return Err(FoldError::NotCreated { milestone: event.milestone.clone(), kind: event.change.as_str() });
        };
        let mark = ChangeMark { seq, by: event.by.clone(), at: event.at, reason: None };
        let owner = BoardParticipation {
            state: BoardParticipationState::Accepted,
            local_owner: Some(local_owner.clone()),
            release_version: release_version.clone(),
            target: None,
            candidate: None,
            changed: mark.clone(),
        };
        Ok(Self {
            id: event.milestone.clone(),
            name: name.clone(),
            owner_board: owner_board.clone(),
            phase: MilestonePhase::Planning,
            created: mark,
            boards: BTreeMap::from([(owner_board.clone(), owner)]),
            scope: BTreeMap::new(),
            original_commitment: BTreeMap::new(),
            activated: None,
            frozen: None,
            completed: None,
            exceptions: BTreeMap::new(),
            carried_out: BTreeMap::new(),
            removals: Vec::new(),
            exposures: Vec::new(),
            attestations: Vec::new(),
            duplicates: BTreeMap::new(),
            applied_origins: BTreeSet::new(),
            last_seq: seq,
            phase_seq: seq,
            task_seq: BTreeMap::new(),
        })
    }

    /// The milestone a key's records fold to, each with its stream sequence, oldest first.
    pub fn fold<'a>(records: impl IntoIterator<Item = (u64, &'a MilestoneEvent)>) -> Result<Option<Self>, FoldError> {
        let mut milestone: Option<Self> = None;
        for (seq, event) in records {
            match &mut milestone {
                None => milestone = Some(Self::created(event, seq)?),
                Some(m) => m.apply(event, seq)?,
            }
        }
        Ok(milestone)
    }

    /// Whether some board taking part names a release version: its lifecycle has a freeze and candidates.
    pub fn release_path(&self) -> bool {
        self.boards.values().any(|b| b.is_accepted() && b.release_version.is_some())
    }

    /// The boards that accepted it.
    pub fn accepted_boards(&self) -> impl Iterator<Item = &BoardPrefix> {
        self.boards.iter().filter(|(_, p)| p.is_accepted()).map(|(b, _)| b)
    }

    /// The tasks it keeps, in its scope, carried out, excepted or resolved as duplicates, that no record of its own
    /// sequenced in [`Self::task_seq`]: kept by a record stored before it did ([`Self::task_seq_of`]).
    pub fn unsequenced_tasks(&self) -> impl Iterator<Item = &TaskId> {
        let kept = self.scope.keys().chain(self.carried_out.keys()).chain(self.exceptions.keys());
        kept.chain(self.duplicates.keys()).filter(|t| !self.task_seq.contains_key(*t))
    }

    /// The record that last moved `task` in it ([`Self::task_seq`]), or for a task kept by a record stored before
    /// `task_seq` existed, its creation: such a record came before any focus or activation, and its creation, unlike
    /// its last record, is a value no later record moves.
    pub fn task_seq_of(&self, task: &TaskId) -> u64 {
        self.task_seq.get(task).copied().unwrap_or(self.created.seq)
    }

    pub fn accepted(&self, board: &BoardPrefix) -> Option<&BoardParticipation> {
        self.boards.get(board).filter(|p| p.is_accepted())
    }

    /// Its scoped tasks homed on `board`.
    pub fn scope_on<'a>(&'a self, board: &'a BoardPrefix) -> impl Iterator<Item = (&'a TaskId, &'a ScopeEntry)> + 'a {
        self.scope.iter().filter(move |(task, _)| task.board() == *board)
    }

    /// Whether `task` was in the original commitment.
    pub fn in_original(&self, task: &TaskId) -> bool {
        self.original_commitment.get(&task.board()).is_some_and(|tasks| tasks.contains(task))
    }

    /// The exposure of `task`'s removal at `removal_seq`, its latest when none is named.
    pub fn exposure(&self, task: &TaskId, removal_seq: Option<u64>) -> Option<&RemovalExposure> {
        self.exposures
            .iter()
            .filter(|e| e.task == *task && removal_seq.is_none_or(|seq| e.removal_seq == seq))
            .max_by_key(|e| e.removal_seq)
    }

    fn exposure_mut(&mut self, task: &TaskId, removal_seq: u64) -> Option<&mut RemovalExposure> {
        self.exposures.iter_mut().find(|e| e.task == *task && e.removal_seq == removal_seq)
    }

    fn watched_mut(&mut self, task: &TaskId, removal_seq: u64, pr_url: &str) -> Option<&mut WatchedPr> {
        self.exposure_mut(task, removal_seq)?.watched_prs.get_mut(pr_url)
    }

    /// Whether board `board` is ready, and why not: its blockers, as `state` tells each task's, and its candidate on a
    /// board with a release version (`docs/spec/tasks.md`, Readiness).
    pub fn not_ready_reasons(&self, board: &BoardPrefix, state: &impl Fn(&TaskId) -> TaskFacts) -> Vec<NotReadyReason> {
        let (mut open, mut failed, mut unlanded) = (0, 0, 0);
        for (task, _) in self.scope_on(board).filter(|(_, entry)| entry.is_blocker) {
            let facts = state(task);
            match facts.state {
                TaskState::Done if facts.open_reviews || facts.unlanded_result => unlanded += 1,
                TaskState::Done => {}
                TaskState::Failed => failed += 1,
                _ => open += 1,
            }
        }
        let mut reasons = Vec::new();
        if open > 0 {
            reasons.push(NotReadyReason::BlockerOpen { count: open });
        }
        if failed > 0 {
            reasons.push(NotReadyReason::BlockerFailed { count: failed });
        }
        if unlanded > 0 {
            reasons.push(NotReadyReason::BlockerUnlandedOrReview { count: unlanded });
        }
        let Some(part) = self.boards.get(board) else { return reasons };
        if part.release_version.is_some() {
            match &part.candidate {
                None => reasons.push(NotReadyReason::CandidateMissing),
                Some(c) if c.invalidated.is_some() => {
                    reasons.push(NotReadyReason::CandidateInvalidated { version: c.version.clone() });
                }
                Some(c) => {
                    if c.verified.is_none() {
                        reasons.push(NotReadyReason::CandidateUnverified { version: c.version.clone() });
                    }
                    if c.signed_off.is_none() {
                        reasons.push(NotReadyReason::CandidateNotSignedOff { version: c.version.clone() });
                    }
                }
            }
        }
        reasons
    }

    /// Apply the record `event`, at stream sequence `seq`, to the milestone.
    pub fn apply(&mut self, event: &MilestoneEvent, seq: u64) -> Result<(), FoldError> {
        if event.milestone != self.id {
            return Err(FoldError::WrongMilestone { milestone: self.id.clone(), got: event.milestone.clone() });
        }
        if seq <= self.last_seq {
            return Err(FoldError::OutOfOrder { milestone: self.id.clone(), seq, last: self.last_seq });
        }
        let phase = self.phase;
        match &event.change {
            MilestoneChange::Created { .. } => {
                return Err(FoldError::CreatedTwice { milestone: self.id.clone(), seq });
            }
            MilestoneChange::Invited { .. }
            | MilestoneChange::Accepted { .. }
            | MilestoneChange::Declined { .. }
            | MilestoneChange::Left { .. }
            | MilestoneChange::BoardTargetSet { .. }
            | MilestoneChange::BranchTipRecorded { .. }
            | MilestoneChange::CandidateRecorded { .. }
            | MilestoneChange::CandidateVerified { .. }
            | MilestoneChange::CandidateSignedOff { .. } => self.apply_board(event, seq),
            MilestoneChange::RemovalPrWatchAdded { .. }
            | MilestoneChange::RemovalPrObserved { .. }
            | MilestoneChange::RemovalDisarmResolved { .. }
            | MilestoneChange::RemovalDisarmReopened { .. }
            | MilestoneChange::RemovalPrClosed { .. }
            | MilestoneChange::RemovalLandingCommitLearned { .. }
            | MilestoneChange::LateMergeResolved { .. } => self.apply_watch(event, seq),
            MilestoneChange::RemovalLateMergeObserved { .. } => self.apply_late_merge(event, seq),
            _ => self.apply_scope(event, seq),
        }
        for task in scope_tasks(&event.change) {
            self.task_seq.insert(task.clone(), seq);
        }
        if self.phase != phase {
            self.phase_seq = seq;
        }
        self.last_seq = seq;
        Ok(())
    }

    /// Apply a change of a board's participation, target or candidate.
    fn apply_board(&mut self, event: &MilestoneEvent, seq: u64) {
        let mark =
            |reason: Option<&String>| ChangeMark { seq, by: event.by.clone(), at: event.at, reason: reason.cloned() };
        match &event.change {
            MilestoneChange::Invited { board } => {
                let changed = mark(None);
                self.boards
                    .entry(board.clone())
                    .and_modify(|p| {
                        p.state = BoardParticipationState::Invited;
                        p.changed = changed.clone();
                    })
                    .or_insert_with(|| BoardParticipation {
                        state: BoardParticipationState::Invited,
                        local_owner: None,
                        release_version: None,
                        target: None,
                        candidate: None,
                        changed,
                    });
            }
            MilestoneChange::Accepted { board, local_owner, release_version } => {
                if let Some(p) = self.boards.get_mut(board) {
                    p.state = BoardParticipationState::Accepted;
                    p.local_owner = Some(local_owner.clone());
                    p.release_version.clone_from(release_version);
                    p.changed = mark(None);
                }
            }
            MilestoneChange::Declined { board, reason } => {
                if let Some(p) = self.boards.get_mut(board) {
                    p.state = BoardParticipationState::Declined;
                    p.changed = mark(reason.as_ref());
                }
            }
            MilestoneChange::Left { board, reason, removals } => {
                self.remove(removals, seq, event);
                if let Some(p) = self.boards.get_mut(board) {
                    p.state = BoardParticipationState::Left;
                    p.changed = mark(Some(reason));
                }
            }
            MilestoneChange::BoardTargetSet { board, repo, branch, tip } => {
                if let Some(p) = self.boards.get_mut(board) {
                    p.target = Some(BoardTarget {
                        repo: repo.clone(),
                        branch: branch.clone(),
                        tip: tip.clone(),
                        set_by: event.by.clone(),
                        set_at: event.at,
                        set_seq: seq,
                    });
                }
            }
            MilestoneChange::BranchTipRecorded { board, tip } => {
                if let Some(target) = self.boards.get_mut(board).and_then(|p| p.target.as_mut()) {
                    target.tip = Some(tip.clone());
                    target.set_seq = seq;
                }
            }
            MilestoneChange::CandidateRecorded { board, version, commit } => {
                if let Some(p) = self.boards.get_mut(board) {
                    p.candidate = Some(CandidateRecord {
                        version: version.clone(),
                        commit: commit.clone(),
                        recorded: mark(None),
                        verified: None,
                        signed_off: None,
                        invalidated: None,
                    });
                }
                if self.phase == MilestonePhase::FeatureFreeze {
                    self.phase = MilestonePhase::ReleaseCandidate;
                }
            }
            MilestoneChange::CandidateVerified { board, version, commit, verified_tasks, observed_at, note } => {
                if let Some(c) = self.candidate_mut(board, version, commit) {
                    c.verified = Some(CandidateVerification {
                        tasks: verified_tasks.clone(),
                        observed_at: *observed_at,
                        note: note.clone(),
                        recorded: mark(None),
                    });
                }
            }
            MilestoneChange::CandidateSignedOff { board, version, commit, reason } => {
                if let Some(c) = self.candidate_mut(board, version, commit) {
                    c.signed_off = Some(mark(reason.as_ref()));
                }
            }
            _ => {}
        }
    }

    /// Apply a change of a removal's exposure: its watched pull requests, disarms and late merges.
    fn apply_watch(&mut self, event: &MilestoneEvent, seq: u64) {
        match &event.change {
            MilestoneChange::RemovalPrWatchAdded { removal_seq, task, pr_url, origin, merged, at, .. } => {
                if let Some(exposure) = self.exposure_mut(task, *removal_seq) {
                    let disarm = (exposure.request_exclusion && merged.is_none())
                        .then_some(DisarmStatus::Pending { since: *at, trigger: DisarmTrigger::LateLinkedPr });
                    exposure.watched_prs.entry(pr_url.clone()).or_insert_with(|| WatchedPr {
                        pr_url: pr_url.clone(),
                        origin: *origin,
                        joined_seq: seq,
                        watch_state: WatchedPrState::Active,
                        last_head: merged.as_ref().and_then(|m| m.head.clone()),
                        last_arm: ObservableArmState::Unknown,
                        arm_since_resolution: None,
                        disarm,
                        disarm_history: Vec::new(),
                    });
                }
            }
            MilestoneChange::RemovalPrObserved { removal_seq, task, pr_url, head, arm, at } => {
                let Some(exposure) = self.exposure_mut(task, *removal_seq) else { return };
                let request_exclusion = exposure.request_exclusion;
                if let Some(watched) = exposure.watched_prs.get_mut(pr_url) {
                    if head.is_some() {
                        watched.last_head.clone_from(head);
                        // Seen open again: a pull request closed without landing was reopened, and is watched again,
                        // its disarm to do if the removal asked for exclusion and it had none, closed at the removal.
                        if matches!(watched.watch_state, WatchedPrState::ClosedWithoutLanding { .. }) {
                            watched.watch_state = WatchedPrState::Active;
                            if request_exclusion && watched.disarm.is_none() {
                                watched.disarm = Some(DisarmStatus::Pending {
                                    since: *at,
                                    trigger: DisarmTrigger::RemovalRequestedExclusion,
                                });
                            }
                        }
                    }
                    watched.last_arm = arm.clone();
                    if matches!(watched.disarm, Some(DisarmStatus::Resolved { .. }))
                        && let Some(known) = known_arm(arm)
                    {
                        watched.arm_since_resolution = Some(known);
                    }
                }
            }
            MilestoneChange::RemovalDisarmResolved { removal_seq, task, pr_url, resolution } => {
                if let Some(watched) = self.watched_mut(task, *removal_seq, pr_url) {
                    // The head it was resolved at is the baseline: the next observation at it reopens nothing.
                    let (head, baseline) = match resolution {
                        DisarmResolution::ObservedDisarmed(seen) => (Some(&seen.head), Some(KnownArmBaseline::Unarmed)),
                        DisarmResolution::AcceptedRisk(risk) => {
                            (risk.head_at_decision.as_ref(), known_arm(&risk.arm_at_decision))
                        }
                    };
                    if let Some(head) = head {
                        watched.last_head = Some(head.clone());
                    }
                    watched.arm_since_resolution = baseline;
                    watched.disarm = Some(DisarmStatus::Resolved { resolution: resolution.clone() });
                }
            }
            MilestoneChange::RemovalDisarmReopened { removal_seq, task, pr_url, trigger, at } => {
                if let Some(watched) = self.watched_mut(task, *removal_seq, pr_url) {
                    if let Some(DisarmStatus::Resolved { resolution }) = watched.disarm.take() {
                        watched.disarm_history.push(resolution);
                    }
                    watched.disarm = Some(DisarmStatus::Pending { since: *at, trigger: trigger.clone() });
                    watched.arm_since_resolution = None;
                }
            }
            MilestoneChange::RemovalPrClosed { removal_seq, task, pr_url, at } => {
                if let Some(watched) = self.watched_mut(task, *removal_seq, pr_url) {
                    watched.watch_state = WatchedPrState::ClosedWithoutLanding { at: *at };
                    // A closed pull request cannot merge: armed again once reopened is a re-arm.
                    if matches!(watched.disarm, Some(DisarmStatus::Resolved { .. })) {
                        watched.arm_since_resolution = Some(KnownArmBaseline::Unarmed);
                    }
                }
            }
            MilestoneChange::RemovalLandingCommitLearned { removal_seq, task, pr_url, merge_sha, .. } => {
                if let Some(exposure) = self.exposure_mut(task, *removal_seq) {
                    for late in exposure.late_merges.iter_mut().filter(|l| l.pr_url == *pr_url) {
                        late.merge_sha.get_or_insert_with(|| merge_sha.clone());
                    }
                    if let Some(WatchedPrState::Landed { merge_sha: known, .. }) =
                        exposure.watched_prs.get_mut(pr_url).map(|w| &mut w.watch_state)
                    {
                        known.get_or_insert_with(|| merge_sha.clone());
                    }
                }
            }
            MilestoneChange::LateMergeResolved { removal_seq, task, resolution, .. } => {
                if let Some(exposure) = self.exposure_mut(task, *removal_seq) {
                    exposure.late_merge_decision = Some(resolution.clone());
                }
            }
            _ => {}
        }
    }

    /// Apply a late landing of a removed task's pull request: before completion, it voids its board's candidate.
    fn apply_late_merge(&mut self, event: &MilestoneEvent, seq: u64) {
        if let MilestoneChange::RemovalLateMergeObserved {
            removal_seq,
            task,
            pr_url,
            repo,
            branch,
            head,
            merge_sha,
            at,
            post_completion,
        } = &event.change
        {
            let Some(exposure) = self.exposure_mut(task, *removal_seq) else { return };
            let board = exposure.board.clone();
            exposure.late_merges.push(LateMergeObserved {
                pr_url: pr_url.clone(),
                repo: repo.clone(),
                branch: branch.clone(),
                head: head.clone(),
                merge_sha: merge_sha.clone(),
                observed_at: *at,
                post_completion: *post_completion,
            });
            if let Some(watched) = exposure.watched_prs.get_mut(pr_url) {
                watched.watch_state =
                    WatchedPrState::Landed { at: *at, head: head.clone(), merge_sha: merge_sha.clone() };
                if head.is_some() {
                    watched.last_head.clone_from(head);
                }
            }
            if !*post_completion {
                self.invalidate_board(&board, seq, event, "a removed task's pull request landed late");
            }
        }
    }

    /// Apply a change of the scope or the lifecycle.
    fn apply_scope(&mut self, event: &MilestoneEvent, seq: u64) {
        let mark =
            |reason: Option<&String>| ChangeMark { seq, by: event.by.clone(), at: event.at, reason: reason.cloned() };
        match &event.change {
            MilestoneChange::ScopeAdded { tasks, blocker, reason } => {
                for task in tasks {
                    self.scope.insert(
                        task.clone(),
                        ScopeEntry { is_blocker: *blocker, added: mark(reason.as_ref()), carried_from: None },
                    );
                    self.carried_out.remove(task);
                }
                self.invalidate_candidates(tasks.iter(), seq, event, "scope added after the candidate");
            }
            MilestoneChange::BlockerSet { task, blocker, .. } => {
                if let Some(entry) = self.scope.get_mut(task) {
                    entry.is_blocker = *blocker;
                }
            }
            MilestoneChange::DuplicateResolved { duplicate, original } => {
                let Some(was) = self.scope.remove(duplicate) else { return };
                self.exceptions.remove(duplicate);
                let original_joined = !self.scope.contains_key(original);
                let entry = self.scope.entry(original.clone()).or_insert_with(|| ScopeEntry {
                    is_blocker: false,
                    added: mark(None),
                    carried_from: None,
                });
                entry.is_blocker |= was.is_blocker;
                self.carried_out.remove(original);
                self.duplicates.insert(
                    duplicate.clone(),
                    DuplicateResolution {
                        original: original.clone(),
                        was_blocker: was.is_blocker,
                        original_joined,
                        mark: mark(None),
                    },
                );
                let tasks = [duplicate.clone(), original.clone()];
                self.invalidate_candidates(tasks.iter(), seq, event, "a duplicate resolved after the candidate");
            }
            MilestoneChange::ContainmentAttested { attestation } => self.attestations.push(attestation.clone()),
            MilestoneChange::TasksRemoved { removals } => self.remove(removals, seq, event),
            MilestoneChange::Activated { reason } => {
                if self.activated.is_none() {
                    self.activated = Some(mark(reason.as_ref()));
                    for task in self.scope.keys() {
                        self.original_commitment.entry(task.board()).or_default().insert(task.clone());
                    }
                }
                self.phase = MilestonePhase::Active;
            }
            MilestoneChange::Frozen { reason } => {
                self.frozen = Some(mark(Some(reason)));
                self.phase = MilestonePhase::FeatureFreeze;
            }
            MilestoneChange::ExceptionGranted { task, reason } => {
                self.exceptions.insert(
                    task.clone(),
                    FreezeException { by: event.by.clone(), at: event.at, reason: reason.clone() },
                );
            }
            MilestoneChange::ExceptionRevoked { task, .. } => {
                self.exceptions.remove(task);
            }
            MilestoneChange::CarriedOver { tasks, to, reason, .. } => {
                for task in tasks {
                    let was_blocker = self.scope.remove(task).is_some_and(|e| e.is_blocker);
                    self.exceptions.remove(task);
                    self.carried_out
                        .insert(task.clone(), CarriedOut { to: to.clone(), was_blocker, mark: mark(Some(reason)) });
                }
                self.invalidate_candidates(tasks.iter(), seq, event, "work carried over after the candidate");
            }
            MilestoneChange::CarriedOverIn { from, origin_seq, tasks } => {
                if self.applied_origins.insert((from.clone(), *origin_seq)) {
                    for task in tasks {
                        self.scope.insert(
                            task.clone(),
                            ScopeEntry {
                                is_blocker: false,
                                added: mark(None),
                                carried_from: Some((from.clone(), *origin_seq)),
                            },
                        );
                        self.carried_out.remove(task);
                    }
                    self.invalidate_candidates(tasks.iter(), seq, event, "work carried in after the candidate");
                }
            }
            MilestoneChange::Completed { reason } => {
                self.completed = Some(mark(reason.as_ref()));
                self.phase = MilestonePhase::Complete;
            }
            MilestoneChange::Settled { origin_seq, created_tasks, late_merge, .. } => {
                self.apply_settled(*origin_seq, created_tasks, late_merge.as_ref());
            }
            _ => {}
        }
    }

    /// Record the follow-up tasks the record at `origin_seq` created, of its removal or of the late merge `late_merge`.
    fn apply_settled(
        &mut self,
        origin_seq: u64,
        created_tasks: &[TaskId],
        late_merge: Option<&super::record::LateMergeRef>,
    ) {
        if created_tasks.is_empty() {
            return;
        }
        match late_merge {
            Some(late) => {
                if let Some(decision) =
                    self.exposure_mut(&late.task, late.removal_seq).and_then(|e| e.late_merge_decision.as_mut())
                {
                    decision.created_tasks = created_tasks.to_vec();
                }
            }
            None => {
                for record in self.removals.iter_mut().filter(|r| r.removal_seq == origin_seq) {
                    record.created_tasks = created_tasks.to_vec();
                }
            }
        }
    }

    fn candidate_mut(&mut self, board: &BoardPrefix, version: &str, commit: &str) -> Option<&mut CandidateRecord> {
        self.boards.get_mut(board)?.candidate.as_mut().filter(|c| c.is(version, commit))
    }

    /// Take `removals` out of the scope, recording each with its exposure opening at `seq`.
    fn remove(&mut self, removals: &[RemovalRecord], seq: u64, event: &MilestoneEvent) {
        for record in removals {
            let mut record = record.clone();
            record.removal_seq = seq;
            self.scope.remove(&record.task);
            self.exceptions.remove(&record.task);
            self.exposures.push(exposure_of(&record, seq, event.at));
            self.removals.push(record);
        }
        let tasks: Vec<_> = removals.iter().map(|r| r.task.clone()).collect();
        self.invalidate_candidates(tasks.iter(), seq, event, "work removed after the candidate");
    }

    /// Void the candidate of each board of `tasks`, as a change of its scope recorded after it.
    fn invalidate_candidates<'a>(
        &mut self,
        tasks: impl Iterator<Item = &'a TaskId>,
        seq: u64,
        event: &MilestoneEvent,
        reason: &str,
    ) {
        let boards: BTreeSet<_> = tasks.map(TaskId::board).collect();
        for board in boards {
            self.invalidate_board(&board, seq, event, reason);
        }
    }

    fn invalidate_board(&mut self, board: &BoardPrefix, seq: u64, event: &MilestoneEvent, reason: &str) {
        if let Some(candidate) = self.boards.get_mut(board).and_then(|p| p.candidate.as_mut())
            && candidate.invalidated.is_none()
        {
            candidate.invalidated = Some(CandidateInvalidation {
                at: event.at,
                by: event.by.clone(),
                reason: reason.to_owned(),
                event_seq: seq,
            });
        }
    }
}

/// The exposure a removal opens: every pull request the evidence at its apply names, watched until it closes or lands,
/// its disarm left to do when exclusion was asked for and it is still open. A task with none is tracked all the same.
fn exposure_of(record: &RemovalRecord, seq: u64, at: DateTime<Utc>) -> RemovalExposure {
    let watched_prs = record
        .evidence_at_apply
        .prs
        .iter()
        .map(|pr| {
            let landed = pr.landed.as_ref().and_then(|slot| slot.known());
            let watch_state = match pr.pr_state {
                ObservedPrState::Open | ObservedPrState::Unknown => WatchedPrState::Active,
                ObservedPrState::Closed => WatchedPrState::ClosedWithoutLanding { at },
                ObservedPrState::Landed => WatchedPrState::Landed {
                    at: landed.map_or(at, |l| l.observed_at),
                    head: landed.and_then(|l| l.head.clone()).or_else(|| pr.head.clone()),
                    merge_sha: landed.and_then(|l| l.landing_commit.clone()),
                },
            };
            let disarm = (record.request_exclusion && watch_state == WatchedPrState::Active)
                .then_some(DisarmStatus::Pending { since: at, trigger: DisarmTrigger::RemovalRequestedExclusion });
            let watched = WatchedPr {
                pr_url: pr.pr_url.clone(),
                origin: WatchOrigin::AtRemoval,
                joined_seq: seq,
                watch_state,
                last_head: pr.head.clone(),
                last_arm: pr.observable_arm.clone(),
                arm_since_resolution: None,
                disarm,
                disarm_history: Vec::new(),
            };
            (pr.pr_url.clone(), watched)
        })
        .collect();
    RemovalExposure {
        removal_seq: seq,
        task: record.task.clone(),
        board: record.board.clone(),
        request_exclusion: record.request_exclusion,
        removed_at_seq: seq,
        watched_prs,
        late_merges: Vec::new(),
        late_merge_decision: None,
    }
}

/// The arm state an observation makes known, unknown leaving the baseline be.
fn known_arm(arm: &ObservableArmState) -> Option<KnownArmBaseline> {
    match arm {
        ObservableArmState::Unknown => None,
        ObservableArmState::Unarmed { .. } => Some(KnownArmBaseline::Unarmed),
        ObservableArmState::Armed | ObservableArmState::Queued => Some(KnownArmBaseline::ArmedOrQueued),
    }
}

/// The tasks a change of a milestone's scope moves in it, as [`Milestone::task_seq`] records them.
fn scope_tasks(change: &MilestoneChange) -> Vec<&TaskId> {
    match change {
        MilestoneChange::ScopeAdded { tasks, .. }
        | MilestoneChange::CarriedOver { tasks, .. }
        | MilestoneChange::CarriedOverIn { tasks, .. } => tasks.iter().collect(),
        MilestoneChange::BlockerSet { task, .. }
        | MilestoneChange::ExceptionGranted { task, .. }
        | MilestoneChange::ExceptionRevoked { task, .. } => vec![task],
        MilestoneChange::DuplicateResolved { duplicate, original } => vec![duplicate, original],
        MilestoneChange::TasksRemoved { removals } | MilestoneChange::Left { removals, .. } => {
            removals.iter().map(|r| &r.task).collect()
        }
        _ => Vec::new(),
    }
}

/// What the milestone rules need of a task, as the keeper's view of the task log tells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskFacts {
    pub state: TaskState,
    /// Whether a review of it is open.
    pub open_reviews: bool,
    /// Whether its result pull request has not landed.
    pub unlanded_result: bool,
}

/// One board's focus and its settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BoardFocus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_focus: Option<MilestoneId>,
    /// Whether tasks of other milestones start while it focuses: off until the board opts in.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub spillover: bool,
    /// Whether tasks in no milestone start while it focuses: off until the board opts in.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub backlog: bool,
}

/// Every board's focus, as [`super::FOCUS_KEY`]'s records leave it: a board not named focuses on none, spillover and
/// backlog off.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct FocusTable {
    pub boards: BTreeMap<BoardPrefix, BoardFocus>,
    /// The stream sequence of the record that last changed each board's focus, or its spillover or backlog while it
    /// focuses on a milestone, kept once the board focuses on none again.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub changed: BTreeMap<BoardPrefix, u64>,
    /// The stream sequence of the key's last record.
    pub last_seq: u64,
}

impl FocusTable {
    /// The table the key's records fold to, each with its stream sequence, oldest first.
    pub fn fold<'a>(records: impl IntoIterator<Item = (u64, &'a FocusEvent)>) -> Self {
        let mut table = Self::default();
        for (seq, event) in records {
            table.apply(event, seq);
        }
        table
    }

    pub fn board(&self, board: &BoardPrefix) -> BoardFocus {
        self.boards.get(board).cloned().unwrap_or_default()
    }

    pub fn focus(&self, board: &BoardPrefix) -> Option<&MilestoneId> {
        self.boards.get(board).and_then(|f| f.active_focus.as_ref())
    }

    /// The change focusing `boards` on `milestone`, those of them focusing on none: a focus never changes silently.
    pub fn auto_focus(&self, milestone: &MilestoneId, boards: &[BoardPrefix]) -> Option<FocusChange> {
        let boards: Vec<_> = boards.iter().filter(|b| self.focus(b).is_none()).cloned().collect();
        (!boards.is_empty()).then(|| FocusChange::AutoFocused { milestone: milestone.clone(), boards })
    }

    /// The change leaving `boards` focused on none, those of them focusing on `milestone`.
    pub fn clear_focus(&self, milestone: &MilestoneId, boards: &[BoardPrefix]) -> Option<FocusChange> {
        let boards: Vec<_> = boards.iter().filter(|b| self.focus(b) == Some(milestone)).cloned().collect();
        (!boards.is_empty()).then(|| FocusChange::FocusCleared { milestone: milestone.clone(), boards })
    }

    pub fn apply(&mut self, event: &FocusEvent, seq: u64) {
        let before = self.boards.clone();
        match &event.change {
            FocusChange::FocusSet { board, milestone, .. } => {
                self.boards.entry(board.clone()).or_default().active_focus.clone_from(milestone);
            }
            FocusChange::PolicySet { board, spillover, backlog } => {
                let focus = self.boards.entry(board.clone()).or_default();
                focus.spillover = *spillover;
                focus.backlog = *backlog;
            }
            FocusChange::AutoFocused { milestone, boards } => {
                for board in boards {
                    let focus = self.boards.entry(board.clone()).or_default();
                    focus.active_focus.get_or_insert_with(|| milestone.clone());
                }
            }
            FocusChange::FocusCleared { milestone, boards } => {
                for board in boards {
                    if let Some(focus) = self.boards.get_mut(board)
                        && focus.active_focus.as_ref() == Some(milestone)
                    {
                        focus.active_focus = None;
                    }
                }
            }
        }
        self.boards.retain(|_, focus| *focus != BoardFocus::default());
        let boards: BTreeSet<&BoardPrefix> = before.keys().chain(self.boards.keys()).collect();
        for board in boards {
            let (was, is) = (before.get(board), self.boards.get(board));
            // Spillover and backlog change nothing the policy answers on a board focusing on none, before or after.
            let focused = [was, is].into_iter().flatten().any(|f| f.active_focus.is_some());
            if was != is && focused {
                self.changed.insert(board.clone(), seq);
            }
        }
        self.last_seq = seq;
    }
}

#[cfg(test)]
mod tests {
    //! The fold of a removal's watch: a pull request closed without landing waits, as it may be reopened, and its
    //! reopening is watched again (§6.4 T4); and what a settled change created is recorded where it belongs.

    use super::*;
    use crate::tasks::milestone::evidence::{EvidenceSlot, PrRemovalEvidence, TaskRemovalEvidence};
    use crate::tasks::milestone::record::LateMergeRef;
    use crate::tasks::milestone::removal::{
        DisarmObservation, LateMergeAction, LateMergeResolution, RemovalKind, RemovalWorkState,
    };

    const PR: &str = "https://hub.example/quang/ants#7";
    const H1: &str = "1111111111111111111111111111111111111111";

    fn at() -> DateTime<Utc> {
        "2026-12-16T12:00:00Z".parse().unwrap()
    }

    fn task() -> TaskId {
        "ants-a1".parse().unwrap()
    }

    fn event(m: &MilestoneId, change: MilestoneChange) -> MilestoneEvent {
        MilestoneEvent { milestone: m.clone(), by: "quang".parse().unwrap(), at: at(), request: None, change }
    }

    /// A milestone of board ants with `ants-a1` removed at sequence 3 while its pull request was `pr_state`.
    fn removed(pr_state: ObservedPrState, request_exclusion: bool) -> Milestone {
        let id: MilestoneId = "ms-k4p".parse().unwrap();
        let created = MilestoneChange::Created {
            name: "Sign-up".into(),
            owner_board: "ants".parse().unwrap(),
            release_version: None,
            local_owner: "quang".parse().unwrap(),
        };
        let mut m = Milestone::created(&event(&id, created), 1).unwrap();
        let scope = MilestoneChange::ScopeAdded { tasks: vec![task()], blocker: false, reason: None };
        m.apply(&event(&id, scope), 2).unwrap();
        let record = removal(pr_state, request_exclusion);
        m.apply(&event(&id, MilestoneChange::TasksRemoved { removals: vec![record] }), 3).unwrap();
        m
    }

    /// The removal of `ants-a1` from board ants while its pull request was `pr_state`.
    fn removal(pr_state: ObservedPrState, request_exclusion: bool) -> RemovalRecord {
        let pr = PrRemovalEvidence {
            pr_url: PR.to_owned(),
            pr_state,
            head: Some(H1.to_owned()),
            observable_arm: ObservableArmState::Unknown,
            landed: None,
            contained: EvidenceSlot::Unknown { reason: None },
        };
        RemovalRecord {
            removal_seq: 0,
            task: task(),
            board: "ants".parse().unwrap(),
            kind: RemovalKind::RemoveTasks,
            by: "quang".parse().unwrap(),
            at: at(),
            reason: "later".into(),
            request_exclusion,
            preview_digest: format!("sha256:{}", "0".repeat(64)),
            was_blocker: false,
            work_state_at_apply: RemovalWorkState::OpenPr,
            evidence_at_apply: TaskRemovalEvidence {
                board_target: EvidenceTarget::Unset,
                prs: vec![pr],
                verified_in_candidate: EvidenceSlot::Unknown { reason: None },
            },
            approval: None,
            candidate_decision: None,
            created_tasks: Vec::new(),
        }
    }

    #[test]
    fn a_board_leaving_sequences_the_tasks_it_removes_and_a_forge_observation_moves_no_policy() {
        let mut m = removed(ObservedPrState::Open, false);
        let id = m.id.clone();
        assert_eq!(m.task_seq[&task()], 3);
        let observe = observed(Some(H1), ObservableArmState::Unknown);
        assert!(!observe.moves_policy());
        m.apply(&event(&id, observe), 4).unwrap();
        assert_eq!((m.task_seq[&task()], m.phase_seq, m.last_seq), (3, 1, 4), "a forge observation moves no input");
        let scope = MilestoneChange::ScopeAdded { tasks: vec![task()], blocker: false, reason: None };
        m.apply(&event(&id, scope), 5).unwrap();
        let left = MilestoneChange::Left {
            board: "ants".parse().unwrap(),
            reason: "out".into(),
            removals: vec![removal(ObservedPrState::Open, false)],
        };
        assert!(left.moves_policy());
        m.apply(&event(&id, left), 6).unwrap();
        assert!(!m.scope.contains_key(&task()));
        assert_eq!(m.task_seq[&task()], 6, "the board leaving moved the task out");
    }

    fn watched(m: &Milestone) -> &WatchedPr {
        &m.exposure(&task(), Some(3)).unwrap().watched_prs[PR]
    }

    fn observed(head: Option<&str>, arm: ObservableArmState) -> MilestoneChange {
        MilestoneChange::RemovalPrObserved {
            removal_seq: 3,
            task: task(),
            pr_url: PR.to_owned(),
            head: head.map(str::to_owned),
            arm,
            at: at(),
        }
    }

    #[test]
    fn a_pull_request_closed_at_the_removal_is_watched_again_once_seen_open() {
        for request_exclusion in [true, false] {
            let mut m = removed(ObservedPrState::Closed, request_exclusion);
            let id = m.id.clone();
            assert!(matches!(watched(&m).watch_state, WatchedPrState::ClosedWithoutLanding { .. }));
            assert_eq!(watched(&m).disarm, None, "no disarm on a pull request that cannot merge");

            // Seen with no head, as when the forge cannot be read: still closed, nothing left to do.
            m.apply(&event(&id, observed(None, ObservableArmState::Unknown)), 4).unwrap();
            assert!(matches!(watched(&m).watch_state, WatchedPrState::ClosedWithoutLanding { .. }));
            assert_eq!(watched(&m).disarm, None);

            m.apply(&event(&id, observed(Some(H1), ObservableArmState::Armed)), 5).unwrap();
            let w = watched(&m);
            assert_eq!(w.watch_state, WatchedPrState::Active);
            assert_eq!(w.last_arm, ObservableArmState::Armed);
            let trigger = match &w.disarm {
                Some(DisarmStatus::Pending { trigger, .. }) => Some(trigger.clone()),
                _ => None,
            };
            assert_eq!(trigger, request_exclusion.then_some(DisarmTrigger::RemovalRequestedExclusion));
        }
    }

    #[test]
    fn closing_a_resolved_watch_makes_unarmed_the_baseline_a_reopen_armed_is_measured_from() {
        let mut m = removed(ObservedPrState::Open, true);
        let id = m.id.clone();
        assert!(matches!(watched(&m).disarm, Some(DisarmStatus::Pending { .. })));
        let resolution = DisarmResolution::ObservedDisarmed(DisarmObservation {
            pr_url: PR.to_owned(),
            head: H1.to_owned(),
            by: "quang".parse().unwrap(),
            observed_at: at(),
            recorded_at: at(),
            reason: "cancelled".into(),
        });
        let resolved =
            MilestoneChange::RemovalDisarmResolved { removal_seq: 3, task: task(), pr_url: PR.to_owned(), resolution };
        m.apply(&event(&id, resolved), 4).unwrap();
        m.apply(&event(&id, observed(Some(H1), ObservableArmState::Armed)), 5).unwrap();
        assert_eq!(watched(&m).arm_since_resolution, Some(KnownArmBaseline::ArmedOrQueued));

        let closed = MilestoneChange::RemovalPrClosed { removal_seq: 3, task: task(), pr_url: PR.to_owned(), at: at() };
        m.apply(&event(&id, closed), 6).unwrap();
        let w = watched(&m);
        assert!(matches!(w.watch_state, WatchedPrState::ClosedWithoutLanding { .. }));
        assert_eq!(w.arm_since_resolution, Some(KnownArmBaseline::Unarmed), "a closed pull request cannot merge");
        assert!(
            matches!(w.disarm, Some(DisarmStatus::Resolved { .. })),
            "a close resolves nothing and reopens nothing"
        );

        // Reopened unknown: the baseline stays; the reopen itself is a record of its own.
        m.apply(&event(&id, observed(Some(H1), ObservableArmState::Unknown)), 7).unwrap();
        let w = watched(&m);
        assert_eq!(w.watch_state, WatchedPrState::Active);
        assert_eq!(w.arm_since_resolution, Some(KnownArmBaseline::Unarmed));
        assert!(matches!(w.disarm, Some(DisarmStatus::Resolved { .. })));
    }

    #[test]
    fn a_settled_change_records_the_tasks_it_created_on_its_removal_or_late_merge() {
        let mut m = removed(ObservedPrState::Open, false);
        let id = m.id.clone();
        let revert: TaskId = "ants-r1".parse().unwrap();
        let settled = MilestoneChange::Settled {
            origin_seq: 3,
            created_tasks: vec![revert.clone()],
            skipped: Vec::new(),
            late_merge: None,
        };
        m.apply(&event(&id, settled), 4).unwrap();
        assert_eq!(m.removals[0].created_tasks, vec![revert.clone()]);

        let late = MilestoneChange::RemovalLateMergeObserved {
            removal_seq: 3,
            task: task(),
            pr_url: PR.to_owned(),
            repo: "https://hub.example/quang/ants".into(),
            branch: None,
            head: Some(H1.to_owned()),
            merge_sha: None,
            at: at(),
            post_completion: false,
        };
        m.apply(&event(&id, late), 5).unwrap();
        let decided = MilestoneChange::LateMergeResolved {
            removal_seq: 3,
            task: task(),
            pr_url: PR.to_owned(),
            resolution: LateMergeResolution {
                by: "quang".parse().unwrap(),
                at: at(),
                action: LateMergeAction::CreateRevertTasks,
                reason: "revert".into(),
                created_tasks: Vec::new(),
            },
        };
        m.apply(&event(&id, decided), 6).unwrap();
        let disable: TaskId = "ants-r2".parse().unwrap();
        let settled = MilestoneChange::Settled {
            origin_seq: 6,
            created_tasks: vec![disable.clone()],
            skipped: Vec::new(),
            late_merge: Some(LateMergeRef { task: task(), removal_seq: 3 }),
        };
        m.apply(&event(&id, settled), 7).unwrap();
        let decision = m.exposure(&task(), Some(3)).unwrap().late_merge_decision.as_ref().unwrap();
        assert_eq!(decision.created_tasks, vec![disable]);
        assert_eq!(m.removals[0].created_tasks, vec![revert], "the removal's own stay");
    }
}
