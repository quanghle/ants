//! What the keeper knows of the work a milestone removal takes out, from its own records and the forge's fresh state on
//! the bus alone (`docs/design/milestones.md` §6): never a call to a forge, never a look at a repository.
//!
//! - [`observe`]: one pull request as a fresh read of the bus forge shows it, or why it cannot (§6.1 rule 4).
//! - [`task_evidence`]: a task's three kinds of evidence, kept apart: landed, contained in the board's target's
//!   history, verified in its candidate (§6.1 rules 1 to 3). None of them, nor their absence, shows code left out.
//! - [`preview_digest`]: the canonical input a removal's preview binds, and its digest, which the apply recomputes
//!   (§6.2): what an approval was given on must not have changed.
//! - [`watch_changes`]: the milestone records one observation of a watched pull request makes (§6.3 #5, §6.4 T4/T5):
//!   when a resolved disarm is left to do again, when a watch ends, when a late landing is recorded.
//!
//! The keeper's milestone writes (ants-nu3.8) call these through [`RemovalEvidenceProvider`] and its `sign_watch`.
#![expect(dead_code, reason = "the keeper's milestone writes take it up (ants-nu3.8)")]

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::forge::{ForgeArm, ForgePullState, ForgePullUrl, canonical_pull};
use ants_proto::{
    BoardPrefix, ContainedEvidence, EvidenceSlot, EvidenceTarget, EvidenceUnknownReason as Why, LandedEvidence,
    LandedSource, Link, Milestone, MilestoneChange, MilestonePhase, ObservableArmState, ObservedPrState,
    PrRemovalEvidence, PreviewInvalidationReason, RemovalWorkState, Task, TaskId, TaskRemovalEvidence, UserId,
    VerifiedCandidateEvidence, WatchedPrState,
};
use ants_proto::{DisarmStatus, DisarmTrigger, KnownArmBaseline};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;

use super::state::{FRESH, State};

/// How long an externally resolved branch tip, and a containment attested against it, stay evidence: a branch moves.
pub(in crate::tasks::keeper) const BRANCH_TIP_FRESH: TimeDelta = TimeDelta::minutes(15);
/// How far in the future, by the NATS server's clock, an external observation's time may be.
pub(in crate::tasks::keeper) const CLOCK_SKEW: TimeDelta = TimeDelta::seconds(60);
/// The version of [`PreviewDigestInput`]'s form: a change of it changes every digest.
const DIGEST_SCHEMA: u32 = 1;

/// The bus forge as one decision or pass reads it: its state, none on a colony whose forge announced nothing, and the
/// NATS server's time every freshness is judged against.
#[derive(Clone, Copy)]
pub(in crate::tasks::keeper) struct ForgeView<'a> {
    state: Option<&'a State>,
    now: DateTime<Utc>,
}

impl<'a> ForgeView<'a> {
    pub(super) fn new(state: Option<&'a State>, now: DateTime<Utc>) -> Self {
        Self { state, now }
    }

    pub(in crate::tasks::keeper) fn now(&self) -> DateTime<Utc> {
        self.now
    }
}

/// The canonical form of a pull request URL, whether or not a forge is announced: `ORIGIN/ACCOUNT/REPO#N`, the origin
/// lowercased, for that form or a page's (`/pull/N`, `/pulls/N`) on an origin a bus forge may have; any other URL,
/// GitHub's included, as named. A removal's
/// watches are keyed by it, so a removal applied before the forge announced itself finds the links it rewrites after.
pub(in crate::tasks::keeper) fn canonical(url: &str) -> String {
    let url = url.trim();
    let origin = url.split_once("://").and_then(|(scheme, rest)| {
        let host = rest.split(['/', '#', '?']).next()?;
        Some(format!("{}://{}", scheme.to_ascii_lowercase(), host.to_ascii_lowercase()))
    });
    origin.and_then(|origin| canonical_pull(url, &origin).ok().flatten()).unwrap_or_else(|| url.to_owned())
}

/// One pull request as a fresh read of the bus forge shows it, or why it cannot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::tasks::keeper) enum PullObservation {
    Open {
        head: String,
        arm: ObservableArmState,
        observed_at: DateTime<Utc>,
    },
    Closed {
        observed_at: DateTime<Utc>,
    },
    Landed {
        /// The canonical URL of the repository it landed in, its account as the forge names it now.
        repo: String,
        head: Option<String>,
        merge_sha: Option<String>,
        /// The branch it landed on: none in v1, the bus forge does not say (§6.5).
        branch: Option<String>,
        observed_at: DateTime<Utc>,
    },
    /// `NoForgeOnBus`, `ForgeStale`, `ExternalForgeHost` or `PullMissingFromForgeState`.
    Unobservable {
        reason: Why,
    },
}

/// §6.1 rule 4: pull request `pr_url` as the active source of the bus forge shows it, if its announcement was put in
/// the last [`FRESH`] and the URL is on its origin.
pub(in crate::tasks::keeper) fn observe(forge: &ForgeView<'_>, pr_url: &str) -> PullObservation {
    let unobservable = |reason| PullObservation::Unobservable { reason };
    let Some((state, meta)) = forge.state.and_then(|s| s.active().map(|(_, meta)| (s, meta))) else {
        return unobservable(Why::NoForgeOnBus);
    };
    let age = forge.now - meta.put_at;
    if age < TimeDelta::zero() || age >= FRESH {
        return unobservable(Why::ForgeStale);
    }
    let Some(url) = ForgePullUrl::parse(&canonical(pr_url)) else { return unobservable(Why::ExternalForgeHost) };
    if !url.origin.eq_ignore_ascii_case(&meta.base_url) {
        return unobservable(Why::ExternalForgeHost);
    }
    let Some(pull) = state.pull(&url.account, &url.repo, url.number) else {
        return unobservable(Why::PullMissingFromForgeState);
    };
    if !pull.base_url.eq_ignore_ascii_case(&meta.base_url) {
        return unobservable(Why::ExternalForgeHost);
    }
    // The state holds every change committed before `covered`; of other accounts' boards, before `boards_covered`.
    let foreign = state.resolve_account(&url.account) != meta.account;
    let observed_at = match meta.boards_covered {
        Some(boards) if foreign => meta.covered.min(boards),
        _ => meta.covered,
    };
    match pull.state {
        ForgePullState::Open => PullObservation::Open { head: pull.head.clone(), arm: arm(pull), observed_at },
        ForgePullState::Closed => PullObservation::Closed { observed_at },
        ForgePullState::Landed => PullObservation::Landed {
            repo: format!("{}/{}", meta.base_url, pull.repo),
            head: (!pull.head.is_empty()).then(|| pull.head.clone()),
            merge_sha: pull.merge_sha.clone(),
            branch: None,
            observed_at,
        },
    }
}

/// Whether an open pull request's automatic merge is armed: each field unknown on its own, never read as unarmed.
fn arm(pull: &ants_proto::forge::ForgePull) -> ObservableArmState {
    match pull.readiness() {
        Some(r) => match r.arm {
            ForgeArm::Armed => ObservableArmState::Armed,
            ForgeArm::Queued => ObservableArmState::Queued,
            ForgeArm::Unarmed => ObservableArmState::Unarmed { reason: r.unarmed_reason },
            ForgeArm::Unknown => ObservableArmState::Unknown,
        },
        None => ObservableArmState::Unknown,
    }
}

/// The canonical URL of the repository of pull request `pr_url`: `ORIGIN/ACCOUNT/REPO`, or the URL before `#N` or
/// `/pull[s]/N`.
fn repo_of(pr_url: &str) -> String {
    if let Some(url) = ForgePullUrl::parse(pr_url) {
        return format!("{}/{}/{}", url.origin, url.account, url.repo);
    }
    let base = pr_url.split('#').next().unwrap_or(pr_url).trim_end_matches('/');
    match base.rsplit_once('/').and_then(|(rest, _)| rest.strip_suffix("/pull").or_else(|| rest.strip_suffix("/pulls")))
    {
        Some(repo) => repo.to_ascii_lowercase(),
        None => base.to_ascii_lowercase(),
    }
}

/// Whether `user` acts for `board`: a human, or a lead of the board's team. Asked again at each read, as a lead may have
/// left since a record was made.
pub(in crate::tasks::keeper) type ActsFor<'a> = &'a dyn Fn(&UserId, &BoardPrefix) -> bool;

/// §6.1: the evidence on `task`, homed on `board`, against the board's active target in `milestone`. Unredacted.
pub(in crate::tasks::keeper) fn task_evidence(
    forge: &ForgeView<'_>,
    acts_for: ActsFor<'_>,
    milestone: &Milestone,
    board: &BoardPrefix,
    task: &Task,
) -> TaskRemovalEvidence {
    let participation = milestone.boards.get(board);
    let board_target = participation.map_or(EvidenceTarget::Unset, ants_proto::BoardParticipation::evidence_target);
    let mut linked: BTreeMap<String, Option<&ants_proto::MergedPull>> = BTreeMap::new();
    for link in &task.links {
        if let Link::PullRequest { url, merged, .. } = link {
            let slot = linked.entry(canonical(url)).or_default();
            if slot.is_none() {
                *slot = merged.as_ref();
            }
        }
    }
    let prs = linked
        .into_iter()
        .map(|(pr_url, merged)| {
            pr_evidence(forge, acts_for, milestone, board, &board_target, task, pr_url, merged.cloned())
        })
        .collect();
    let verified_in_candidate = verified(acts_for, participation, board, &task.id);
    TaskRemovalEvidence { board_target, prs, verified_in_candidate }
}

#[expect(clippy::too_many_arguments, reason = "one pull request's evidence reads the whole of its task's context")]
fn pr_evidence(
    forge: &ForgeView<'_>,
    acts_for: ActsFor<'_>,
    milestone: &Milestone,
    board: &BoardPrefix,
    target: &EvidenceTarget,
    task: &Task,
    pr_url: String,
    merged: Option<ants_proto::MergedPull>,
) -> PrRemovalEvidence {
    // A landing the task's link records stands even when the forge cannot be read: a pull request lands once.
    let from_link = merged.map(|m| LandedEvidence {
        pr_url: pr_url.clone(),
        repo: repo_of(&pr_url),
        branch: None,
        landing_commit: m.merge,
        head: m.head,
        // The link's own time is in the task's history, not on the task: its last change is no earlier.
        observed_at: task.updated_at,
        source: LandedSource::TaskLogLink,
    });
    let (pr_state, head, observable_arm, landed) = match observe(forge, &pr_url) {
        PullObservation::Landed { repo, head, merge_sha, branch, observed_at } => {
            let landing_commit = merge_sha.or_else(|| from_link.as_ref().and_then(|l| l.landing_commit.clone()));
            let landed = LandedEvidence {
                pr_url: pr_url.clone(),
                repo,
                branch,
                landing_commit,
                head: head.clone(),
                observed_at,
                source: LandedSource::ForgeBusState,
            };
            (ObservedPrState::Landed, head, ObservableArmState::Unknown, Some(EvidenceSlot::Known(landed)))
        }
        _ if from_link.is_some() => {
            let head = from_link.as_ref().and_then(|l| l.head.clone());
            (ObservedPrState::Landed, head, ObservableArmState::Unknown, from_link.map(EvidenceSlot::Known))
        }
        PullObservation::Open { head, arm, .. } => (ObservedPrState::Open, Some(head), arm, None),
        PullObservation::Closed { .. } => (ObservedPrState::Closed, None, ObservableArmState::Unknown, None),
        PullObservation::Unobservable { reason } => {
            (ObservedPrState::Unknown, None, ObservableArmState::Unknown, Some(EvidenceSlot::unknown(reason)))
        }
    };
    let landing_commit = landed.as_ref().and_then(EvidenceSlot::known).and_then(|l| l.landing_commit.as_deref());
    let contained = contained(forge, acts_for, milestone, board, target, &task.id, &pr_url, landing_commit);
    PrRemovalEvidence { pr_url, pr_state, head, observable_arm, landed, contained }
}

/// Whether two targets name the same thing: a branch by repository, branch and tip; a candidate by version and commit.
/// A tip's time is no part of it: recording the same tip again does not move the target.
fn same_target(a: &EvidenceTarget, b: &EvidenceTarget) -> bool {
    match (a, b) {
        (
            EvidenceTarget::Branch { repo, branch, tip_sha, .. },
            EvidenceTarget::Branch { repo: r, branch: b, tip_sha: t, .. },
        ) => tip_sha.is_some() && repo == r && branch == b && tip_sha == t,
        (EvidenceTarget::Candidate { .. }, EvidenceTarget::Candidate { .. }) => a == b,
        _ => false,
    }
}

/// Whether an external observation at `at` is still evidence of a branch now.
fn branch_fresh(now: DateTime<Utc>, at: DateTime<Utc>) -> bool {
    let age = now - at;
    age >= -CLOCK_SKEW && age < BRANCH_TIP_FRESH
}

/// §6.1 rule 2: whether `landing_commit` is in the history of the board's active target, by an attestation of one
/// acting for the board, against that very target, fresh for a branch.
#[expect(clippy::too_many_arguments, reason = "an attestation is matched on each of these")]
fn contained(
    forge: &ForgeView<'_>,
    acts_for: ActsFor<'_>,
    milestone: &Milestone,
    board: &BoardPrefix,
    target: &EvidenceTarget,
    task: &TaskId,
    pr_url: &str,
    landing_commit: Option<&str>,
) -> EvidenceSlot<ContainedEvidence> {
    let Some(landing_commit) = landing_commit else { return EvidenceSlot::unknown(Why::LandingCommitUnknown) };
    match target {
        EvidenceTarget::Unset => return EvidenceSlot::unknown(Why::TargetUnset),
        EvidenceTarget::Branch { tip_sha: None, .. } | EvidenceTarget::Branch { tip_as_of: None, .. } => {
            return EvidenceSlot::unknown(Why::BranchTipUnresolved);
        }
        EvidenceTarget::Branch { tip_as_of: Some(as_of), .. } if !branch_fresh(forge.now, *as_of) => {
            return EvidenceSlot::unknown(Why::EvidenceStale);
        }
        _ => {}
    }
    let of_landing: Vec<_> = milestone
        .attestations
        .iter()
        .filter(|a| {
            a.board == *board && a.task == *task && canonical(&a.pr_url) == pr_url && a.landing_commit == landing_commit
        })
        .collect();
    if of_landing.is_empty() {
        return EvidenceSlot::unknown(Why::AttestationMissing);
    }
    let on_target: Vec<_> = of_landing.into_iter().filter(|a| same_target(&a.target, target)).collect();
    if on_target.is_empty() {
        return EvidenceSlot::unknown(Why::TargetMismatch);
    }
    let Some(attestation) = on_target.into_iter().rev().find(|a| acts_for(&a.attested_by, board)) else {
        return EvidenceSlot::unknown(Why::AttestationUnauthorized);
    };
    if matches!(target, EvidenceTarget::Branch { .. }) && !branch_fresh(forge.now, attestation.observed_at) {
        return EvidenceSlot::unknown(Why::EvidenceStale);
    }
    EvidenceSlot::Known(ContainedEvidence {
        landing_commit: attestation.landing_commit.clone(),
        target: target.clone(),
        attested_by: attestation.attested_by.clone(),
        observed_at: attestation.observed_at,
        recorded_at: attestation.recorded_at,
        note: attestation.note.clone(),
    })
}

/// §6.1 rule 3: whether the board's current candidate, not voided, was verified naming `task`, by one acting for it.
fn verified(
    acts_for: ActsFor<'_>,
    participation: Option<&ants_proto::BoardParticipation>,
    board: &BoardPrefix,
    task: &TaskId,
) -> EvidenceSlot<VerifiedCandidateEvidence> {
    let Some(candidate) = participation.and_then(|p| p.candidate.as_ref()) else {
        return EvidenceSlot::unknown(Why::CandidateNotPinned);
    };
    if candidate.invalidated.is_some() {
        return EvidenceSlot::unknown(Why::CandidateInvalidated);
    }
    let Some(verification) = candidate.verified.as_ref() else {
        return EvidenceSlot::unknown(Why::CandidateUnverified);
    };
    if !acts_for(&verification.recorded.by, board) {
        return EvidenceSlot::unknown(Why::VerificationUnauthorized);
    }
    if !verification.tasks.contains(task) {
        return EvidenceSlot::unknown(Why::NotNamedInVerification);
    }
    EvidenceSlot::Known(VerifiedCandidateEvidence {
        target: EvidenceTarget::Candidate { version: candidate.version.clone(), commit: candidate.commit.clone() },
        verified_by: verification.recorded.by.clone(),
        observed_at: verification.observed_at,
        recorded_at: verification.recorded.at,
        note: verification.note.clone(),
    })
}

/// Where a task's work stands, from its evidence: in the candidate, merged, in an open pull request (or one whose state
/// cannot be read, which may still land), under way, or not started.
pub(in crate::tasks::keeper) fn work_state(task: &Task, evidence: &TaskRemovalEvidence) -> RemovalWorkState {
    let in_candidate = evidence.verified_in_candidate.known().is_some()
        || evidence
            .prs
            .iter()
            .any(|pr| pr.contained.known().is_some_and(|c| matches!(c.target, EvidenceTarget::Candidate { .. })));
    if in_candidate {
        RemovalWorkState::Candidate
    } else if evidence.prs.iter().any(|pr| pr.pr_state == ObservedPrState::Landed) {
        RemovalWorkState::Merged
    } else if evidence.prs.iter().any(|pr| matches!(pr.pr_state, ObservedPrState::Open | ObservedPrState::Unknown)) {
        RemovalWorkState::OpenPr
    } else if task.attempt.is_some() {
        RemovalWorkState::Active
    } else {
        RemovalWorkState::NotStarted
    }
}

/// One task a preview removes, as the keeper's view holds it: its record's stream sequence, and the open tasks that
/// depend on it (`Blocks` on it, or children of it), each with its record's sequence.
pub(in crate::tasks::keeper) struct DigestTask<'a> {
    pub task: &'a Task,
    pub task_seq: u64,
    pub dependents: Vec<(TaskId, u64)>,
}

/// §6.2: what a removal's preview binds, in its canonical form. A change of any of it between the preview and its
/// apply refuses the apply. The forge's heartbeats (`put_at` and `covered` moving while still fresh), the colony's
/// other records and the times of a landing's observation on the bus are no part of it.
///
/// The milestone's own record sequence binds everything of `_m.id.<M>`: targets, tips, candidates, attestations,
/// verifications, the freeze and the scope. The board rows and evidence repeat what of it the preview shows, so that a
/// refusal can name what moved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(in crate::tasks::keeper) struct PreviewDigestInput {
    schema_version: u32,
    milestone: String,
    milestone_seq: u64,
    phase: MilestonePhase,
    request_exclusion: bool,
    boards: Vec<BoardDigest>,
    tasks: Vec<TaskDigest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct BoardDigest {
    board: BoardPrefix,
    active_target: EvidenceTarget,
    #[serde(skip_serializing_if = "Option::is_none")]
    candidate_recorded_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    candidate_verified_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    candidate_invalidated_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct TaskDigest {
    task: TaskId,
    task_seq: u64,
    work_state: RemovalWorkState,
    was_blocker: bool,
    affected_dependents: Vec<(TaskId, u64)>,
    verified_in_candidate: EvidenceSlot<VerifiedCandidateEvidence>,
    prs: Vec<PrDigest>,
}

/// A pull request's evidence as bound: as shown, but for the time the bus forge's state was observed, which its
/// heartbeats move.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct PrDigest {
    pr_url: String,
    pr_state: ObservedPrState,
    #[serde(skip_serializing_if = "Option::is_none")]
    head: Option<String>,
    observable_arm: ObservableArmState,
    #[serde(skip_serializing_if = "Option::is_none")]
    landed: Option<EvidenceSlot<LandedDigest>>,
    contained: EvidenceSlot<ContainedEvidence>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct LandedDigest {
    repo: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    landing_commit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    head: Option<String>,
    source: LandedSource,
}

impl PrDigest {
    fn of(pr: PrRemovalEvidence) -> Self {
        let landed = pr.landed.map(|slot| match slot {
            EvidenceSlot::Known(l) => EvidenceSlot::Known(LandedDigest {
                repo: l.repo,
                branch: l.branch,
                landing_commit: l.landing_commit,
                head: l.head,
                source: l.source,
            }),
            EvidenceSlot::Unknown { reason } => EvidenceSlot::Unknown { reason },
        });
        Self {
            pr_url: pr.pr_url,
            pr_state: pr.pr_state,
            head: pr.head,
            observable_arm: pr.observable_arm,
            landed,
            contained: pr.contained,
        }
    }
}

/// §6.2: the canonical input of removing `tasks` from `milestone`, and its digest, `sha256:` and 64 lowercase hex
/// digits over the input's JSON.
pub(in crate::tasks::keeper) fn preview_digest(
    forge: &ForgeView<'_>,
    acts_for: ActsFor<'_>,
    milestone: &Milestone,
    tasks: &[DigestTask<'_>],
    request_exclusion: bool,
) -> (PreviewDigestInput, String) {
    let mut boards = BTreeSet::new();
    let mut rows: BTreeMap<TaskId, TaskDigest> = BTreeMap::new();
    for t in tasks {
        let board = t.task.id.board();
        let evidence = task_evidence(forge, acts_for, milestone, &board, t.task);
        let mut dependents = t.dependents.clone();
        dependents.sort();
        dependents.dedup();
        rows.insert(
            t.task.id.clone(),
            TaskDigest {
                task: t.task.id.clone(),
                task_seq: t.task_seq,
                work_state: work_state(t.task, &evidence),
                was_blocker: milestone.scope.get(&t.task.id).is_some_and(|s| s.is_blocker),
                affected_dependents: dependents,
                verified_in_candidate: evidence.verified_in_candidate,
                prs: evidence.prs.into_iter().map(PrDigest::of).collect(),
            },
        );
        boards.insert(board);
    }
    let boards = boards
        .into_iter()
        .map(|board| {
            let p = milestone.boards.get(&board);
            let candidate = p.and_then(|p| p.candidate.as_ref());
            BoardDigest {
                active_target: p.map_or(EvidenceTarget::Unset, ants_proto::BoardParticipation::evidence_target),
                candidate_recorded_seq: candidate.map(|c| c.recorded.seq),
                candidate_verified_seq: candidate.and_then(|c| c.verified.as_ref()).map(|v| v.recorded.seq),
                candidate_invalidated_seq: candidate.and_then(|c| c.invalidated.as_ref()).map(|i| i.event_seq),
                board,
            }
        })
        .collect();
    let input = PreviewDigestInput {
        schema_version: DIGEST_SCHEMA,
        milestone: milestone.id.to_string(),
        milestone_seq: milestone.last_seq,
        phase: milestone.phase,
        request_exclusion,
        boards,
        tasks: rows.into_values().collect(),
    };
    let digest = digest(&input);
    (input, digest)
}

impl PreviewDigestInput {
    /// What moved from `self`, the input a preview bound, to `now`, the one its apply computes: each bound part named
    /// once, the milestone's record first. [`PreviewInvalidationReason::MilestoneChanged`] when nothing it names
    /// moved, as when only the form of the input did.
    pub(in crate::tasks::keeper) fn changes(&self, now: &Self) -> Vec<PreviewInvalidationReason> {
        use PreviewInvalidationReason as R;
        let mut reasons = Vec::new();
        if (&self.milestone, self.milestone_seq, self.phase, self.schema_version)
            != (&now.milestone, now.milestone_seq, now.phase, now.schema_version)
        {
            reasons.push(R::MilestoneChanged);
        }
        if self.request_exclusion != now.request_exclusion {
            reasons.push(R::ExclusionModeChanged);
        }
        let boards = |input: &Self| -> BTreeMap<BoardPrefix, BoardDigest> {
            input.boards.iter().map(|b| (b.board.clone(), b.clone())).collect()
        };
        let (was, is) = (boards(self), boards(now));
        for board in was.keys().chain(is.keys()).collect::<BTreeSet<_>>() {
            let (a, b) = (was.get(board), is.get(board));
            if a.map(|d| &d.active_target) != b.map(|d| &d.active_target) {
                reasons.push(R::BoardTargetChanged { board: board.clone() });
            }
            let candidate =
                |d: Option<&BoardDigest>| d.map(|d| (d.candidate_recorded_seq, d.candidate_invalidated_seq));
            if candidate(a) != candidate(b) {
                reasons.push(R::CandidateChanged { board: board.clone() });
            }
        }
        let tasks = |input: &Self| -> BTreeMap<TaskId, TaskDigest> {
            input.tasks.iter().map(|t| (t.task.clone(), t.clone())).collect()
        };
        let (was, is) = (tasks(self), tasks(now));
        for task in was.keys().chain(is.keys()).collect::<BTreeSet<_>>() {
            let (Some(a), Some(b)) = (was.get(task), is.get(task)) else {
                reasons.push(R::TaskChanged { task: task.clone() });
                continue;
            };
            if (a.task_seq, a.work_state, a.was_blocker) != (b.task_seq, b.work_state, b.was_blocker) {
                reasons.push(R::TaskChanged { task: task.clone() });
            }
            if a.affected_dependents != b.affected_dependents {
                reasons.push(R::DependenciesChanged { task: task.clone() });
            }
            let prs = |d: &TaskDigest| -> BTreeMap<String, PrDigest> {
                d.prs.iter().map(|p| (p.pr_url.clone(), p.clone())).collect()
            };
            let (was_prs, is_prs) = (prs(a), prs(b));
            for pr_url in was_prs.keys().chain(is_prs.keys()).collect::<BTreeSet<_>>() {
                let (x, y) = (was_prs.get(pr_url), is_prs.get(pr_url));
                type Shown<'p> = Option<(
                    &'p ObservedPrState,
                    &'p Option<String>,
                    &'p ObservableArmState,
                    &'p Option<EvidenceSlot<LandedDigest>>,
                )>;
                fn shown(p: Option<&PrDigest>) -> Shown<'_> {
                    p.map(|p| (&p.pr_state, &p.head, &p.observable_arm, &p.landed))
                }
                if shown(x) != shown(y) {
                    reasons.push(R::PullRequestChanged { task: task.clone(), pr_url: pr_url.clone() });
                }
                if x.is_some() && y.is_some() && x.map(|p| &p.contained) != y.map(|p| &p.contained) {
                    reasons.push(R::ContainmentEvidenceChanged { task: task.clone(), pr_url: pr_url.clone() });
                }
            }
            if a.verified_in_candidate != b.verified_in_candidate {
                reasons.push(R::CandidateVerificationChanged { task: task.clone() });
            }
        }
        if reasons.is_empty() {
            reasons.push(R::MilestoneChanged);
        }
        reasons
    }
}

fn digest(input: &PreviewDigestInput) -> String {
    let json = serde_json::to_vec(input).expect("a digest input is plain data");
    let hash = ring::digest::digest(&ring::digest::SHA256, &json);
    format!("sha256:{}", data_encoding::HEXLOWER.encode(hash.as_ref()))
}

/// The keeper's evidence of a removal: what ants-nu3.8's `MilestoneWorld::removal_evidence` and its reads call, with
/// the forge view of the decision.
pub(in crate::tasks::keeper) trait RemovalEvidenceProvider {
    fn observe(&self, forge: &ForgeView<'_>, pr_url: &str) -> PullObservation;
    fn task_evidence(
        &self,
        forge: &ForgeView<'_>,
        milestone: &Milestone,
        board: &BoardPrefix,
        task: &Task,
    ) -> TaskRemovalEvidence;
    fn preview_digest(
        &self,
        forge: &ForgeView<'_>,
        milestone: &Milestone,
        tasks: &[DigestTask<'_>],
        request_exclusion: bool,
    ) -> (PreviewDigestInput, String);
}

/// [`RemovalEvidenceProvider`] over the keeper's records and the bus forge, judging who acts for a board by `acts_for`.
pub(in crate::tasks::keeper) struct Evidence<F: Fn(&UserId, &BoardPrefix) -> bool> {
    pub acts_for: F,
}

impl<F: Fn(&UserId, &BoardPrefix) -> bool> RemovalEvidenceProvider for Evidence<F> {
    fn observe(&self, forge: &ForgeView<'_>, pr_url: &str) -> PullObservation {
        observe(forge, pr_url)
    }

    fn task_evidence(
        &self,
        forge: &ForgeView<'_>,
        milestone: &Milestone,
        board: &BoardPrefix,
        task: &Task,
    ) -> TaskRemovalEvidence {
        task_evidence(forge, &self.acts_for, milestone, board, task)
    }

    fn preview_digest(
        &self,
        forge: &ForgeView<'_>,
        milestone: &Milestone,
        tasks: &[DigestTask<'_>],
        request_exclusion: bool,
    ) -> (PreviewDigestInput, String) {
        preview_digest(forge, &self.acts_for, milestone, tasks, request_exclusion)
    }
}

/// What the watcher saw of one watched pull request of a removal.
#[derive(Debug, Clone)]
pub(in crate::tasks::keeper) struct WatchObservation {
    pub milestone: ants_proto::MilestoneId,
    pub removal_seq: u64,
    pub task: TaskId,
    /// Matched with the exposure's watched pull requests by [`canonical`] form.
    pub pr_url: String,
    pub seen: PullObservation,
}

/// §6.3 #5 and §6.4 T4/T5: the records one observation of a watched pull request makes on `milestone`, in order; none
/// when it holds them already, as on a heartbeat or a replay after a restart. `None` when the milestone has no such
/// watch. `at` is the time of the records, the NATS server's.
///
/// - Open: the baseline of head and arm moves in every disarm state. A resolved disarm is left to do again on a new
///   head, whatever the arm (`HeadChanged`), else on an armed or queued pull request seen unarmed since the
///   resolution (`ReArmedOnForge`): armed to queued is no re-arm, nor is armed seen again after an unknown gap.
/// - Unobservable: only the arm shown moves, to unknown; no disarm is cleared or left to do again, no watch ends.
/// - Closed without landing: the watch waits, as the pull request may be reopened. Seen open again, it is watched
///   again; the close counts as unarmed for a resolved disarm, so armed after the reopen is a re-arm. Seen landed,
///   its late landing is recorded.
/// - Landed: the late landing is recorded once, after completion as such; seen again with the commit it made, first
///   unknown, that commit is learned.
pub(in crate::tasks::keeper) fn watch_changes(
    milestone: &Milestone,
    seen: &WatchObservation,
    at: DateTime<Utc>,
) -> Option<Vec<MilestoneChange>> {
    let exposure = milestone.exposure(&seen.task, Some(seen.removal_seq))?;
    let wanted = canonical(&seen.pr_url);
    let (pr_url, watched) = exposure.watched_prs.iter().find(|(key, _)| canonical(key) == wanted)?;
    let (removal_seq, task, pr_url) = (seen.removal_seq, seen.task.clone(), pr_url.clone());
    let closed = matches!(watched.watch_state, WatchedPrState::ClosedWithoutLanding { .. });
    match (&watched.watch_state, &seen.seen) {
        (WatchedPrState::Landed { merge_sha: None, .. }, PullObservation::Landed { merge_sha: Some(sha), .. }) => {
            Some(vec![MilestoneChange::RemovalLandingCommitLearned {
                removal_seq,
                task,
                pr_url,
                merge_sha: sha.clone(),
                at,
            }])
        }
        (WatchedPrState::Landed { .. }, _)
        | (
            WatchedPrState::ClosedWithoutLanding { .. },
            PullObservation::Closed { .. } | PullObservation::Unobservable { .. },
        ) => Some(Vec::new()),
        (WatchedPrState::Active, PullObservation::Unobservable { .. }) => {
            Some(if watched.last_arm == ObservableArmState::Unknown {
                Vec::new()
            } else {
                vec![MilestoneChange::RemovalPrObserved {
                    removal_seq,
                    task,
                    pr_url,
                    head: None,
                    arm: ObservableArmState::Unknown,
                    at,
                }]
            })
        }
        (WatchedPrState::Active, PullObservation::Closed { .. }) => {
            Some(vec![MilestoneChange::RemovalPrClosed { removal_seq, task, pr_url, at }])
        }
        (_, PullObservation::Landed { repo, head, merge_sha, branch, .. }) => {
            Some(vec![MilestoneChange::RemovalLateMergeObserved {
                removal_seq,
                task,
                pr_url,
                repo: repo.clone(),
                branch: branch.clone(),
                head: head.clone(),
                merge_sha: merge_sha.clone(),
                at,
                post_completion: milestone.completed.is_some(),
            }])
        }
        (_, PullObservation::Open { head, arm, .. }) => {
            let mut changes = Vec::new();
            if closed || watched.last_head.as_deref() != Some(head.as_str()) || watched.last_arm != *arm {
                changes.push(MilestoneChange::RemovalPrObserved {
                    removal_seq,
                    task: task.clone(),
                    pr_url: pr_url.clone(),
                    head: Some(head.clone()),
                    arm: arm.clone(),
                    at,
                });
            }
            if matches!(watched.disarm, Some(DisarmStatus::Resolved { .. })) {
                let trigger = if watched.last_head.as_deref() != Some(head.as_str()) {
                    Some(DisarmTrigger::HeadChanged { old_head: watched.last_head.clone(), new_head: head.clone() })
                } else if arm.is_armed() && (closed || watched.arm_since_resolution == Some(KnownArmBaseline::Unarmed))
                {
                    Some(DisarmTrigger::ReArmedOnForge { arm: arm.clone() })
                } else {
                    None
                };
                if let Some(trigger) = trigger {
                    changes.push(MilestoneChange::RemovalDisarmReopened { removal_seq, task, pr_url, trigger, at });
                }
            }
            Some(changes)
        }
    }
}

#[cfg(test)]
mod tests;
