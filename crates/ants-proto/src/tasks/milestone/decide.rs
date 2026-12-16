//! What the keeper makes of a milestone or focus operation: who may make it (`docs/design/milestones.md` §3.2), whether
//! the milestone's state allows it (§3.1), and the one change it records, with the changes of other keys it leaves to
//! make ([`Effect`]). Pure: what the rules need of boards, tasks, teams and forge evidence comes from a
//! [`MilestoneWorld`], and nothing here closes, starts or moves a task.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};

use super::evidence::{ObservableArmState, TaskRemovalEvidence};
use super::removal::{
    CandidateDecision, ContainmentAttestation, DisarmAcceptedRisk, DisarmObservation, DisarmResolution, DisarmStatus,
    FollowUpDraft, LateMergeResolution, RemovalAction, RemovalKind, RemovalRecord, RemovalWorkState, ScopeApproval,
    WatchedPrState,
};
use super::state::{FocusTable, Milestone, TaskFacts};
use super::{
    BoardParticipationState, DisarmDraft, FocusChange, FocusOp, InviteResponse, MilestoneChange, MilestoneId,
    MilestoneOp, MilestonePhase, RemovalTerms,
};
use crate::{BoardPrefix, Requester, TaskId, TaskKind, TaskRefusal, UserId};

/// What the milestone rules read of the colony beside the milestone itself: boards, teams, tasks, the other milestones
/// and the removal evidence, as the keeper's view holds them.
pub trait MilestoneWorld {
    /// Whether `by` acts for board `board`: a human, or the lead of its team or of a team above.
    fn manages(&self, by: &Requester, board: &BoardPrefix) -> bool;
    /// Whether user `user`, named by an approval, a decision or as a local owner, acts for board `board`.
    fn acts_for(&self, user: &UserId, board: &BoardPrefix) -> bool;
    fn board_exists(&self, board: &BoardPrefix) -> bool;
    fn task(&self, task: &TaskId) -> Option<WorldTask>;
    /// The milestone whose scope holds `task`, if any.
    fn milestone_of(&self, task: &TaskId) -> Option<MilestoneId>;
    fn milestone(&self, milestone: &MilestoneId) -> Option<&Milestone>;
    /// The open prerequisites of `task`, transitively and on any board: its open blockers and open children
    /// (`docs/spec/tasks.md`, Blockers).
    fn prerequisites(&self, task: &TaskId) -> BTreeSet<TaskId>;
    /// The evidence of each of `tasks` at the apply of a removal from `milestone` under `terms`, or the refusal of a
    /// preview digest that no longer matches ([`TaskRefusal::RemovalPreviewInvalidated`]).
    fn removal_evidence(
        &self,
        milestone: &Milestone,
        tasks: &[TaskId],
        terms: &RemovalTerms,
    ) -> Result<BTreeMap<TaskId, RemovalEvidenceAtApply>, TaskRefusal>;
    /// Pull request `pr_url` as a fresh read of the bus forge shows it open (`docs/design/milestones.md` §6.1 rule 4),
    /// or `None` when no fresh read shows it open: no forge, stale meta, an external host or a pull missing from the
    /// forge state.
    fn fresh_pull(&self, pr_url: &str) -> Option<FreshPull>;
}

/// An open pull request as a fresh read of the bus forge shows it: what `ResolveDisarm` is checked against (§6.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreshPull {
    pub head: String,
    pub arm: ObservableArmState,
}

/// A task as the rules see it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorldTask {
    pub kind: TaskKind,
    pub facts: TaskFacts,
}

/// Where a task's work stood, and the evidence on it, when its removal applies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovalEvidenceAtApply {
    pub work_state: RemovalWorkState,
    pub evidence: TaskRemovalEvidence,
}

/// A change of another key an applied operation leaves to make, which the keeper records durably with the milestone's
/// change and settles before answering (`docs/design/milestones.md` §2.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Focus these accepted boards on the milestone, each that focuses on none ([`FocusTable::auto_focus`]).
    AutoFocus { boards: Vec<BoardPrefix> },
    /// Leave these boards focused on none, each that focuses on the milestone ([`FocusTable::clear_focus`]).
    ClearFocus { boards: Vec<BoardPrefix> },
    /// Record `tasks` arriving in milestone `to` ([`MilestoneChange::CarriedOverIn`], at the carryover's sequence).
    CarryIn { to: MilestoneId, tasks: Vec<TaskId> },
    /// Create these follow-up tasks, a revert or a feature's disabling: none reverts or disables anything itself.
    CreateFollowUps { follow_ups: Vec<FollowUpDraft> },
}

/// What an operation records on the milestone's key, and what it leaves to do on others.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub change: MilestoneChange,
    pub effects: Vec<Effect>,
}

impl Decision {
    fn only(change: MilestoneChange) -> Self {
        Self { change, effects: Vec::new() }
    }
}

/// Decide `op`, asked by `by` at `at` (the NATS server's clock), of `milestone`, none for a creation.
pub fn decide(
    milestone: Option<&Milestone>,
    op: &MilestoneOp,
    by: &Requester,
    at: DateTime<Utc>,
    world: &impl MilestoneWorld,
) -> Result<Decision, TaskRefusal> {
    op.check().map_err(|why| TaskRefusal::Invalid { why })?;
    let m = match (op, milestone) {
        (MilestoneOp::Create { name, board, release_version, local_owner }, None) => {
            if !world.board_exists(board) {
                return Err(TaskRefusal::NoSuchBoard { board: board.clone() });
            }
            for_board(by, board, world, "create a milestone on board")?;
            let local_owner = owner_for(local_owner.as_ref(), by, board, world)?;
            return Ok(Decision::only(MilestoneChange::Created {
                name: name.clone(),
                owner_board: board.clone(),
                release_version: release_version.clone(),
                local_owner,
            }));
        }
        (MilestoneOp::Create { .. }, Some(m)) => {
            return Err(TaskRefusal::Invalid { why: format!("milestone {} exists already", m.id) });
        }
        (_, Some(m)) if Some(&m.id) == op.milestone() => m,
        (_, _) => {
            let milestone =
                op.milestone().cloned().ok_or_else(|| TaskRefusal::Invalid { why: "no milestone".into() })?;
            return Err(TaskRefusal::NoSuchMilestone { milestone });
        }
    };
    let rules = Rules { m, by, at, world };
    match op {
        MilestoneOp::Create { .. } => unreachable!("decided above"),
        MilestoneOp::SetBoardTarget { .. }
        | MilestoneOp::RecordBranchTip { .. }
        | MilestoneOp::AttestContainment { .. }
        | MilestoneOp::RecordCandidate { .. }
        | MilestoneOp::VerifyCandidate { .. }
        | MilestoneOp::SignOffCandidate { .. } => rules.board_op(op),
        MilestoneOp::Invite { board, .. } => rules.invite(board),
        MilestoneOp::Respond { board, response, release_version, local_owner, reason, .. } => {
            rules.respond(board, *response, release_version.as_ref(), local_owner.as_ref(), reason.as_ref())
        }
        MilestoneOp::Leave { board, reason, removal, .. } => rules.leave(board, reason, removal.as_ref()),
        MilestoneOp::ScopeAdd { tasks, blocker, reason, .. } => rules.scope_add(tasks, *blocker, reason.as_ref()),
        MilestoneOp::SetBlocker { task, blocker, reason, .. } => rules.set_blocker(task, *blocker, reason),
        MilestoneOp::RemoveTasks { tasks, removal, .. } => rules.remove_tasks(tasks, removal),
        MilestoneOp::ResolveLateMerge { .. } => rules.resolve_late_merge(op),
        MilestoneOp::ResolveDisarm { task, removal_seq, pr_url, resolution, .. } => {
            rules.resolve_disarm(task, *removal_seq, pr_url, resolution)
        }
        MilestoneOp::Activate { reason, .. } => {
            rules.owner("activate")?;
            rules.phase(&[MilestonePhase::Planning], "only a milestone in planning activates")?;
            let boards: Vec<_> = m.accepted_boards().cloned().collect();
            Ok(Decision {
                change: MilestoneChange::Activated { reason: reason.clone() },
                effects: vec![Effect::AutoFocus { boards }],
            })
        }
        MilestoneOp::Freeze { reason, .. } => {
            rules.owner("freeze")?;
            rules.phase(&[MilestonePhase::Active], "only an active milestone freezes")?;
            if !m.release_path() {
                return Err(rules.wrong_phase("a milestone naming no release version has no freeze"));
            }
            Ok(Decision::only(MilestoneChange::Frozen { reason: reason.clone() }))
        }
        MilestoneOp::GrantException { task, reason, .. } => {
            rules.task_board(task, "grant a freeze exception to")?;
            rules.not_complete()?;
            rules.exceptable(task)?;
            Ok(Decision::only(MilestoneChange::ExceptionGranted { task: task.clone(), reason: reason.clone() }))
        }
        MilestoneOp::RevokeException { task, reason, .. } => {
            rules.task_board(task, "revoke the freeze exception of")?;
            rules.not_complete()?;
            if !m.exceptions.contains_key(task) {
                return Err(TaskRefusal::Invalid { why: format!("task {task} has no freeze exception") });
            }
            Ok(Decision::only(MilestoneChange::ExceptionRevoked { task: task.clone(), reason: reason.clone() }))
        }
        MilestoneOp::CarryOver { tasks, to, reason, approvals, candidate_decisions, .. } => {
            rules.carry_over(tasks, to.as_ref(), reason, approvals, candidate_decisions)
        }
        MilestoneOp::Complete { reason, .. } => rules.complete(reason.as_ref()),
    }
}

/// Decide `op` of the boards' focus `table`, asked by `by`.
pub fn decide_focus(
    table: &FocusTable,
    op: &FocusOp,
    by: &Requester,
    world: &impl MilestoneWorld,
) -> Result<FocusChange, TaskRefusal> {
    op.check().map_err(|why| TaskRefusal::Invalid { why })?;
    let board = op.board();
    if !world.board_exists(board) {
        return Err(TaskRefusal::NoSuchBoard { board: board.clone() });
    }
    match op {
        FocusOp::SetFocus { board, milestone, reason } => {
            for_board(by, board, world, "set the focus of board")?;
            if let Some(id) = milestone {
                let m = world.milestone(id).ok_or_else(|| TaskRefusal::NoSuchMilestone { milestone: id.clone() })?;
                if m.accepted(board).is_none() {
                    return Err(TaskRefusal::BoardNotParticipating { board: board.clone(), milestone: id.clone() });
                }
                if !m.phase.is_live() {
                    return Err(TaskRefusal::MilestoneWrongPhase {
                        milestone: id.clone(),
                        phase: m.phase,
                        why: "a board focuses on an active milestone".to_owned(),
                    });
                }
            }
            if table.focus(board) == milestone.as_ref() {
                return Err(TaskRefusal::Invalid { why: format!("board {board} focuses on that already") });
            }
            Ok(FocusChange::FocusSet { board: board.clone(), milestone: milestone.clone(), reason: reason.clone() })
        }
        FocusOp::SetPolicy { board, spillover, backlog } => {
            for_board(by, board, world, "set the spillover and backlog of board")?;
            Ok(FocusChange::PolicySet { board: board.clone(), spillover: *spillover, backlog: *backlog })
        }
    }
}

struct Rules<'a, W> {
    m: &'a Milestone,
    by: &'a Requester,
    at: DateTime<Utc>,
    world: &'a W,
}

impl<W: MilestoneWorld> Rules<'_, W> {
    fn wrong_phase(&self, why: &str) -> TaskRefusal {
        TaskRefusal::MilestoneWrongPhase { milestone: self.m.id.clone(), phase: self.m.phase, why: why.to_owned() }
    }

    fn phase(&self, allowed: &[MilestonePhase], why: &str) -> Result<(), TaskRefusal> {
        if allowed.contains(&self.m.phase) { Ok(()) } else { Err(self.wrong_phase(why)) }
    }

    fn not_complete(&self) -> Result<(), TaskRefusal> {
        if self.m.phase == MilestonePhase::Complete {
            return Err(self.wrong_phase("a completed milestone changes no more"));
        }
        Ok(())
    }

    /// That `by` acts for the board that owns the milestone.
    fn owner(&self, what: &str) -> Result<(), TaskRefusal> {
        if self.world.manages(self.by, &self.m.owner_board) {
            return Ok(());
        }
        Err(not_allowed(
            self.by,
            &format!(
                "{what} milestone {}: only one who acts for its owner board {} does",
                self.m.id, self.m.owner_board
            ),
        ))
    }

    /// That `by` acts for `board`, which accepted the milestone, not complete: the board it returns.
    fn live_board(&self, board: &BoardPrefix, what: &str) -> Result<&super::state::BoardParticipation, TaskRefusal> {
        for_board(self.by, board, self.world, what)?;
        self.not_complete()?;
        self.m.accepted(board).ok_or_else(|| not_participating(self.m, board))
    }

    /// That `by` acts for `task`'s board: an ant never scopes its own tasks, a lead of another board none.
    fn task_board(&self, task: &TaskId, what: &str) -> Result<(), TaskRefusal> {
        let board = task.board();
        if self.world.manages(self.by, &board) {
            return Ok(());
        }
        Err(not_allowed(self.by, &format!("{what} task {task}: only one who acts for its board {board} does")))
    }

    fn scoped(&self, task: &TaskId) -> Result<&super::state::ScopeEntry, TaskRefusal> {
        self.m.scope.get(task).ok_or_else(|| TaskRefusal::Invalid {
            why: format!("task {task} is not in the scope of milestone {}", self.m.id),
        })
    }

    fn tip(&self, tip: &super::BranchTip) -> super::evidence::ResolvedBranchTip {
        super::evidence::ResolvedBranchTip {
            sha: tip.sha.clone(),
            as_of: tip.as_of,
            recorded_by: self.by.id().clone(),
            recorded_at: self.at,
        }
    }

    fn current_candidate(
        &self,
        board: &BoardPrefix,
        version: &str,
        commit: &str,
        what: &str,
    ) -> Result<&super::state::CandidateRecord, TaskRefusal> {
        let part = self.live_board(board, what)?;
        let candidate = part.candidate.as_ref().filter(|c| c.is(version, commit)).ok_or_else(|| {
            TaskRefusal::Invalid { why: format!("{version} at {commit} is not board {board}'s current candidate") }
        })?;
        if candidate.invalidated.is_some() {
            return Err(TaskRefusal::Invalid {
                why: format!("candidate {version} was voided by a later change: record a rebuilt one"),
            });
        }
        Ok(candidate)
    }

    /// Decide an operation of a board's target, containment, late merges or candidate.
    fn board_op(&self, op: &MilestoneOp) -> Result<Decision, TaskRefusal> {
        match op {
            MilestoneOp::SetBoardTarget { board, repo, branch, tip, .. } => {
                self.live_board(board, "set the target of board")?;
                Ok(Decision::only(MilestoneChange::BoardTargetSet {
                    board: board.clone(),
                    repo: repo.clone(),
                    branch: branch.clone(),
                    tip: tip.as_ref().map(|tip| self.tip(tip)),
                }))
            }
            MilestoneOp::RecordBranchTip { board, tip, .. } => {
                let part = self.live_board(board, "record the branch tip of board")?;
                if part.target.is_none() {
                    return Err(TaskRefusal::Invalid {
                        why: format!("board {board} has no target to record a tip of"),
                    });
                }
                Ok(Decision::only(MilestoneChange::BranchTipRecorded { board: board.clone(), tip: self.tip(tip) }))
            }
            MilestoneOp::AttestContainment {
                board, task, pr_url, landing_commit, target, observed_at, note, ..
            } => {
                let part = self.live_board(board, "attest containment for board")?;
                if *target != part.evidence_target() {
                    return Err(TaskRefusal::Invalid {
                        why: format!("containment is attested against board {board}'s current target"),
                    });
                }
                Ok(Decision::only(MilestoneChange::ContainmentAttested {
                    attestation: ContainmentAttestation {
                        board: board.clone(),
                        task: task.clone(),
                        pr_url: pr_url.clone(),
                        landing_commit: landing_commit.clone(),
                        target: target.clone(),
                        attested_by: self.by.id().clone(),
                        observed_at: *observed_at,
                        recorded_at: self.at,
                        note: note.clone(),
                    },
                }))
            }
            MilestoneOp::RecordCandidate { board, version, commit, .. } => {
                let part = self.live_board(board, "record a candidate for board")?;
                self.phase(
                    &[MilestonePhase::FeatureFreeze, MilestonePhase::ReleaseCandidate],
                    "a candidate is recorded after the freeze",
                )?;
                if part.release_version.is_none() {
                    return Err(TaskRefusal::Invalid { why: format!("board {board} names no release version") });
                }
                Ok(Decision::only(MilestoneChange::CandidateRecorded {
                    board: board.clone(),
                    version: version.clone(),
                    commit: commit.clone(),
                }))
            }
            MilestoneOp::VerifyCandidate { board, version, commit, verified_tasks, observed_at, note, .. } => {
                self.current_candidate(board, version, commit, "verify the candidate of board")?;
                if let Some(task) = verified_tasks.iter().find(|t| t.board() != *board) {
                    return Err(TaskRefusal::Invalid { why: format!("task {task} is not on board {board}") });
                }
                Ok(Decision::only(MilestoneChange::CandidateVerified {
                    board: board.clone(),
                    version: version.clone(),
                    commit: commit.clone(),
                    verified_tasks: verified_tasks.clone(),
                    observed_at: *observed_at,
                    note: note.clone(),
                }))
            }
            MilestoneOp::SignOffCandidate { board, version, commit, reason, .. } => {
                let candidate = self.current_candidate(board, version, commit, "sign off the candidate of board")?;
                if candidate.verified.is_none() {
                    return Err(TaskRefusal::Invalid { why: format!("candidate {version} is not verified") });
                }
                Ok(Decision::only(MilestoneChange::CandidateSignedOff {
                    board: board.clone(),
                    version: version.clone(),
                    commit: commit.clone(),
                    reason: reason.clone(),
                }))
            }
            _ => unreachable!("only board operations come here"),
        }
    }

    /// Decide a resolution of a removed task's late merge.
    fn resolve_late_merge(&self, op: &MilestoneOp) -> Result<Decision, TaskRefusal> {
        match op {
            MilestoneOp::ResolveLateMerge { task, removal_seq, pr_url, action, reason, follow_ups, .. } => {
                self.task_board(task, "resolve the late merge of")?;
                let exposure = self.m.exposure(task, *removal_seq).ok_or_else(|| no_removal(self.m, task))?;
                if !exposure.late_merges.iter().any(|l| l.pr_url == *pr_url) {
                    return Err(TaskRefusal::Invalid {
                        why: format!("no late merge of {pr_url} is recorded for {task}"),
                    });
                }
                if exposure.late_merge_decision.is_some() {
                    return Err(TaskRefusal::Invalid { why: format!("the late merge of {task} is decided already") });
                }
                let change = MilestoneChange::LateMergeResolved {
                    removal_seq: exposure.removal_seq,
                    task: task.clone(),
                    pr_url: pr_url.clone(),
                    resolution: LateMergeResolution {
                        by: self.by.id().clone(),
                        at: self.at,
                        action: *action,
                        reason: reason.clone(),
                        created_tasks: Vec::new(),
                    },
                };
                Ok(Decision { change, effects: follow_up_effect(follow_ups) })
            }
            _ => unreachable!("only a late merge's resolution comes here"),
        }
    }

    fn invite(&self, board: &BoardPrefix) -> Result<Decision, TaskRefusal> {
        self.owner("invite boards to")?;
        self.not_complete()?;
        if !self.world.board_exists(board) {
            return Err(TaskRefusal::NoSuchBoard { board: board.clone() });
        }
        if let Some(part) = self.m.boards.get(board)
            && matches!(part.state, BoardParticipationState::Invited | BoardParticipationState::Accepted)
        {
            return Err(TaskRefusal::Invalid { why: format!("board {board} is {} already", part.state.as_str()) });
        }
        Ok(Decision::only(MilestoneChange::Invited { board: board.clone() }))
    }

    fn respond(
        &self,
        board: &BoardPrefix,
        response: InviteResponse,
        release_version: Option<&String>,
        local_owner: Option<&UserId>,
        reason: Option<&String>,
    ) -> Result<Decision, TaskRefusal> {
        for_board(self.by, board, self.world, "answer for board")?;
        self.not_complete()?;
        if self.m.boards.get(board).map(|p| p.state) != Some(BoardParticipationState::Invited) {
            return Err(TaskRefusal::Invalid { why: format!("board {board} has no invitation to answer") });
        }
        match response {
            InviteResponse::Decline => {
                Ok(Decision::only(MilestoneChange::Declined { board: board.clone(), reason: reason.cloned() }))
            }
            InviteResponse::Accept => {
                let local_owner = owner_for(local_owner, self.by, board, self.world)?;
                let change = MilestoneChange::Accepted {
                    board: board.clone(),
                    local_owner,
                    release_version: release_version.cloned(),
                };
                let effects = if self.m.phase.is_live() {
                    vec![Effect::AutoFocus { boards: vec![board.clone()] }]
                } else {
                    Vec::new()
                };
                Ok(Decision { change, effects })
            }
        }
    }

    fn leave(&self, board: &BoardPrefix, reason: &str, terms: Option<&RemovalTerms>) -> Result<Decision, TaskRefusal> {
        self.live_board(board, "leave for board")?;
        if *board == self.m.owner_board {
            return Err(TaskRefusal::Invalid {
                why: format!("board {board} owns milestone {}: it completes it rather than leave", self.m.id),
            });
        }
        let tasks: Vec<_> = self.m.scope_on(board).map(|(t, _)| t.clone()).collect();
        let removals = match (tasks.is_empty(), terms) {
            (true, _) => Vec::new(),
            (false, None) => return Err(TaskRefusal::RemovalPreviewRequired { milestone: self.m.id.clone() }),
            (false, Some(terms)) => self.removals(&tasks, terms, RemovalKind::Leave)?,
        };
        let mut effects = vec![Effect::ClearFocus { boards: vec![board.clone()] }];
        effects.extend(terms.map_or_else(Vec::new, |t| follow_up_effect(&t.follow_ups)));
        let change = MilestoneChange::Left { board: board.clone(), reason: reason.to_owned(), removals };
        Ok(Decision { change, effects })
    }

    fn scope_add(&self, tasks: &[TaskId], blocker: bool, reason: Option<&String>) -> Result<Decision, TaskRefusal> {
        self.not_complete()?;
        for task in tasks {
            self.task_board(task, "scope")?;
            let board = task.board();
            if self.m.accepted(&board).is_none() {
                return Err(not_participating(self.m, &board));
            }
            let Some(found) = self.world.task(task) else { return Err(TaskRefusal::NoSuchTask { task: task.clone() }) };
            if found.kind == TaskKind::Review {
                return Err(TaskRefusal::Invalid {
                    why: format!("review {task} follows its task's milestone and is never scoped apart"),
                });
            }
            if found.facts.state.is_closed() {
                return Err(TaskRefusal::WrongState {
                    task: task.clone(),
                    state: found.facts.state,
                    why: "a closed task joins no scope".to_owned(),
                });
            }
            if let Some(other) = self.world.milestone_of(task) {
                let why = if other == self.m.id {
                    format!("task {task} is in milestone {other} already")
                } else {
                    format!("task {task} is in milestone {other}: carry it over from there")
                };
                return Err(TaskRefusal::Invalid { why });
            }
        }
        Ok(Decision::only(MilestoneChange::ScopeAdded { tasks: tasks.to_vec(), blocker, reason: reason.cloned() }))
    }

    fn set_blocker(&self, task: &TaskId, blocker: bool, reason: &str) -> Result<Decision, TaskRefusal> {
        self.task_board(task, "mark")?;
        self.not_complete()?;
        let entry = self.scoped(task)?;
        if entry.is_blocker == blocker {
            return Err(TaskRefusal::Invalid {
                why: format!("task {task} is {}a blocker already", if blocker { "" } else { "not " }),
            });
        }
        if !blocker && self.m.phase.is_frozen() {
            return Err(self.wrong_phase("after the freeze a blocker stops being one only by the removal rules"));
        }
        Ok(Decision::only(MilestoneChange::BlockerSet { task: task.clone(), blocker, reason: reason.to_owned() }))
    }

    fn remove_tasks(&self, tasks: &[TaskId], terms: &RemovalTerms) -> Result<Decision, TaskRefusal> {
        self.not_complete()?;
        let removals = self.removals(tasks, terms, RemovalKind::RemoveTasks)?;
        let change = MilestoneChange::TasksRemoved { removals };
        Ok(Decision { change, effects: follow_up_effect(&terms.follow_ups) })
    }

    /// The records of removing `tasks` under `terms`, each by one who acts for its board, after the freeze with its
    /// board's approval, on a board with a candidate with a decision naming it: no task is closed, nothing reverted.
    fn removals(
        &self,
        tasks: &[TaskId],
        terms: &RemovalTerms,
        kind: RemovalKind,
    ) -> Result<Vec<RemovalRecord>, TaskRefusal> {
        let mut boards = BTreeSet::new();
        for task in tasks {
            self.task_board(task, "remove")?;
            self.scoped(task)?;
            boards.insert(task.board());
        }
        self.reduction_approved(&boards, &terms.approvals, &terms.candidate_decisions)?;
        let mut evidence = self.world.removal_evidence(self.m, tasks, terms)?;
        if terms.action != RemovalAction::ScopeOnly
            && !evidence
                .values()
                .any(|e| matches!(e.work_state, RemovalWorkState::Merged | RemovalWorkState::Candidate))
        {
            return Err(TaskRefusal::Invalid {
                why: "a revert or a disabling follows merged work only: none of these tasks is merged".to_owned(),
            });
        }
        tasks
            .iter()
            .map(|task| {
                let board = task.board();
                let at_apply = evidence.remove(task).ok_or_else(|| TaskRefusal::RemovalPreviewInvalidated {
                    milestone: self.m.id.clone(),
                    reasons: vec![super::evidence::PreviewInvalidationReason::TaskChanged { task: task.clone() }],
                })?;
                Ok(RemovalRecord {
                    removal_seq: 0,
                    task: task.clone(),
                    board: board.clone(),
                    kind: kind.clone(),
                    by: self.by.id().clone(),
                    at: self.at,
                    reason: terms.reason.clone(),
                    request_exclusion: terms.request_exclusion,
                    preview_digest: terms.preview_digest.clone(),
                    was_blocker: self.m.scope.get(task).is_some_and(|e| e.is_blocker),
                    work_state_at_apply: at_apply.work_state,
                    evidence_at_apply: at_apply.evidence,
                    approval: terms.approvals.get(&board).cloned(),
                    candidate_decision: terms.candidate_decisions.get(&board).cloned(),
                    created_tasks: Vec::new(),
                })
            })
            .collect()
    }

    fn resolve_disarm(
        &self,
        task: &TaskId,
        removal_seq: Option<u64>,
        pr_url: &str,
        draft: &DisarmDraft,
    ) -> Result<Decision, TaskRefusal> {
        self.task_board(task, "resolve the disarm of")?;
        let exposure = self.m.exposure(task, removal_seq).ok_or_else(|| no_removal(self.m, task))?;
        let watched = exposure.watched_prs.get(pr_url).ok_or_else(|| TaskRefusal::Invalid {
            why: format!("pull request {pr_url} is not watched for the removal of {task}"),
        })?;
        match &watched.watch_state {
            WatchedPrState::Active => {}
            WatchedPrState::ClosedWithoutLanding { .. } => {
                return Err(TaskRefusal::PullAlreadyClosed { pr_url: pr_url.to_owned() });
            }
            WatchedPrState::Landed { .. } => return Err(TaskRefusal::PullAlreadyLanded { pr_url: pr_url.to_owned() }),
        }
        if !matches!(watched.disarm, Some(DisarmStatus::Pending { .. })) {
            return Err(TaskRefusal::Invalid { why: format!("no disarm of {pr_url} is left to do") });
        }
        // Checked against a fresh read of the forge only: the stored baseline may be stale, and an observation of a
        // newer head on a forge the bus does not see is accepted (§6.3 #3, #4).
        let fresh = self.world.fresh_pull(pr_url);
        let resolution = match draft {
            DisarmDraft::ObservedDisarmed { head, observed_at, reason } => {
                if let Some(fresh) = &fresh {
                    if fresh.head != *head {
                        return Err(TaskRefusal::DisarmHeadMismatch {
                            expected: fresh.head.clone(),
                            got: head.clone(),
                        });
                    }
                    if fresh.arm.is_armed() {
                        return Err(TaskRefusal::DisarmContradictsForge { arm: fresh.arm.clone() });
                    }
                }
                DisarmResolution::ObservedDisarmed(DisarmObservation {
                    pr_url: pr_url.to_owned(),
                    head: head.clone(),
                    by: self.by.id().clone(),
                    observed_at: *observed_at,
                    recorded_at: self.at,
                    reason: reason.clone(),
                })
            }
            DisarmDraft::AcceptedRisk { reason } => {
                let (head_at_decision, arm_at_decision) = match fresh {
                    Some(FreshPull { head, arm }) => (Some(head), arm),
                    None => (watched.last_head.clone(), ObservableArmState::Unknown),
                };
                DisarmResolution::AcceptedRisk(DisarmAcceptedRisk {
                    pr_url: pr_url.to_owned(),
                    head_at_decision,
                    arm_at_decision,
                    by: self.by.id().clone(),
                    decided_at: self.at,
                    reason: reason.clone(),
                })
            }
        };
        Ok(Decision::only(MilestoneChange::RemovalDisarmResolved {
            removal_seq: exposure.removal_seq,
            task: task.clone(),
            pr_url: pr_url.to_owned(),
            resolution,
        }))
    }

    /// That a reduction of the scope on each of `boards` carries what it needs: after the freeze an approval by one who
    /// acts for the board, on a board with a candidate a decision naming it exactly.
    fn reduction_approved(
        &self,
        boards: &BTreeSet<BoardPrefix>,
        approvals: &BTreeMap<BoardPrefix, ScopeApproval>,
        decisions: &BTreeMap<BoardPrefix, CandidateDecision>,
    ) -> Result<(), TaskRefusal> {
        let acts = |by: &UserId, board: &BoardPrefix| by == self.by.id() || self.world.acts_for(by, board);
        for board in boards {
            if self.m.phase.is_frozen() && !approvals.get(board).is_some_and(|a| acts(&a.by, board)) {
                return Err(TaskRefusal::ApprovalRequired { board: board.clone(), milestone: self.m.id.clone() });
            }
            if let Some(candidate) = self.m.boards.get(board).and_then(|p| p.candidate.as_ref()) {
                let decided =
                    decisions.get(board).is_some_and(|d| candidate.is(&d.version, &d.commit) && acts(&d.by, board));
                if !decided {
                    return Err(TaskRefusal::DecisionRequired { board: board.clone(), milestone: self.m.id.clone() });
                }
            }
        }
        Ok(())
    }

    /// That `task` may hold a freeze exception: scoped, or an open prerequisite of a scoped blocker, on any board.
    fn exceptable(&self, task: &TaskId) -> Result<(), TaskRefusal> {
        if self.m.scope.contains_key(task) {
            return Ok(());
        }
        let prerequisite = self
            .m
            .scope
            .iter()
            .filter(|(_, entry)| entry.is_blocker)
            .any(|(blocker, _)| self.world.prerequisites(blocker).contains(task));
        if prerequisite {
            return Ok(());
        }
        Err(TaskRefusal::Invalid {
            why: format!(
                "task {task} is neither in the scope of milestone {} nor an open prerequisite of its blockers",
                self.m.id
            ),
        })
    }

    fn carry_over(
        &self,
        tasks: &[TaskId],
        to: Option<&MilestoneId>,
        reason: &str,
        approvals: &BTreeMap<BoardPrefix, ScopeApproval>,
        decisions: &BTreeMap<BoardPrefix, CandidateDecision>,
    ) -> Result<Decision, TaskRefusal> {
        self.not_complete()?;
        let target = match to {
            None => None,
            Some(id) => {
                let target =
                    self.world.milestone(id).ok_or_else(|| TaskRefusal::NoSuchMilestone { milestone: id.clone() })?;
                if target.phase == MilestonePhase::Complete {
                    return Err(TaskRefusal::MilestoneWrongPhase {
                        milestone: id.clone(),
                        phase: target.phase,
                        why: "work is carried over to a milestone not complete".to_owned(),
                    });
                }
                Some(target)
            }
        };
        for task in tasks {
            self.task_board(task, "carry over")?;
            if self.scoped(task)?.is_blocker {
                return Err(TaskRefusal::Invalid {
                    why: format!("task {task} is a blocker: a must-have leaves only by the removal rules"),
                });
            }
            let found = self.world.task(task).ok_or_else(|| TaskRefusal::NoSuchTask { task: task.clone() })?;
            if found.facts.state.is_closed() {
                return Err(TaskRefusal::WrongState {
                    task: task.clone(),
                    state: found.facts.state,
                    why: "only unfinished work is carried over".to_owned(),
                });
            }
            if let Some(target) = target
                && target.accepted(&task.board()).is_none()
            {
                return Err(not_participating(target, &task.board()));
            }
        }
        let boards = tasks.iter().map(TaskId::board).collect();
        self.reduction_approved(&boards, approvals, decisions)?;
        let change = MilestoneChange::CarriedOver {
            tasks: tasks.to_vec(),
            to: to.cloned(),
            reason: reason.to_owned(),
            approvals: approvals
                .iter()
                .filter(|(b, _)| boards.contains(*b))
                .map(|(b, a)| (b.clone(), a.clone()))
                .collect(),
            candidate_decisions: decisions
                .iter()
                .filter(|(b, _)| boards.contains(*b))
                .map(|(b, d)| (b.clone(), d.clone()))
                .collect(),
        };
        let effects = to.map(|to| Effect::CarryIn { to: to.clone(), tasks: tasks.to_vec() }).into_iter().collect();
        Ok(Decision { change, effects })
    }

    fn complete(&self, reason: Option<&String>) -> Result<Decision, TaskRefusal> {
        self.owner("complete")?;
        if self.m.release_path() {
            self.phase(&[MilestonePhase::ReleaseCandidate], "a release milestone completes from its candidate")?;
        } else if !self.m.phase.is_live() {
            return Err(self.wrong_phase("only an active milestone completes"));
        }
        let facts = |task: &TaskId| {
            self.world
                .task(task)
                .map_or(TaskFacts { state: crate::TaskState::Open, open_reviews: false, unlanded_result: false }, |t| {
                    t.facts
                })
        };
        if let Some(task) = self.m.scope.keys().find(|t| !facts(t).state.is_closed()) {
            return Err(TaskRefusal::Invalid {
                why: format!("task {task} is open in the scope: carry it over or remove it first"),
            });
        }
        for board in self.m.accepted_boards() {
            let reasons = self.m.not_ready_reasons(board, &facts);
            if !reasons.is_empty() {
                return Err(TaskRefusal::BoardNotReady { board: board.clone(), reasons });
            }
        }
        let boards: Vec<_> = self.m.accepted_boards().cloned().collect();
        Ok(Decision {
            change: MilestoneChange::Completed { reason: reason.cloned() },
            effects: vec![Effect::ClearFocus { boards }],
        })
    }
}

/// That `by` acts for `board`.
fn for_board(by: &Requester, board: &BoardPrefix, world: &impl MilestoneWorld, what: &str) -> Result<(), TaskRefusal> {
    if world.manages(by, board) {
        return Ok(());
    }
    Err(not_allowed(by, &format!("{what} {board}: only one who acts for the board does")))
}

/// The local owner of `board`: `named`, who acts for it, else the one asking.
fn owner_for(
    named: Option<&UserId>,
    by: &Requester,
    board: &BoardPrefix,
    world: &impl MilestoneWorld,
) -> Result<UserId, TaskRefusal> {
    match named {
        None => Ok(by.id().clone()),
        Some(owner) if owner == by.id() || world.acts_for(owner, board) => Ok(owner.clone()),
        Some(owner) => Err(TaskRefusal::Invalid {
            why: format!("{owner} does not act for board {board}, so is not its local owner"),
        }),
    }
}

fn follow_up_effect(follow_ups: &[FollowUpDraft]) -> Vec<Effect> {
    if follow_ups.is_empty() {
        return Vec::new();
    }
    vec![Effect::CreateFollowUps { follow_ups: follow_ups.to_vec() }]
}

fn not_allowed(by: &Requester, what: &str) -> TaskRefusal {
    TaskRefusal::NotAllowed { by: by.id().clone(), what: what.to_owned() }
}

fn not_participating(m: &Milestone, board: &BoardPrefix) -> TaskRefusal {
    TaskRefusal::BoardNotParticipating { board: board.clone(), milestone: m.id.clone() }
}

fn no_removal(m: &Milestone, task: &TaskId) -> TaskRefusal {
    TaskRefusal::Invalid { why: format!("task {task} has no removal from milestone {}", m.id) }
}

mod duplicate;

pub use duplicate::{DuplicatePlan, DuplicateWorld, PlanReads, plan_duplicate_close};

#[cfg(test)]
mod tests;
