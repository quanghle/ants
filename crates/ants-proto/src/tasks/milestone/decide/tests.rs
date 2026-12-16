//! The milestone rules end to end over a small colony: who may make each change, what each phase allows, how a board's
//! focus moves, and that folding every record replays the same milestone and focus.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, Utc};

use super::*;
use crate::tasks::milestone::evidence::{EvidenceSlot, ObservableArmState, ObservedPrState, PrRemovalEvidence};
use crate::tasks::milestone::removal::{CandidateDecision, ScopeApproval};
use crate::tasks::milestone::state::{BoardFocus, FoldError};
use crate::{EvidenceTarget, FocusEvent, MilestoneEvent, NotReadyReason, TaskState};

pub(super) const COMMIT: &str = "8318695e49b19c6230e6db515f89415061cab135";
pub(super) const COMMIT2: &str = "9318695e49b19c6230e6db515f89415061cab135";
pub(super) const DIGEST: &str = "sha256:9f4c2a1b8e7d6c5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3ee12a";
pub(super) const PR: &str = "https://anthub.quangle.net/quang/ants#204";

pub(super) fn b(s: &str) -> BoardPrefix {
    s.parse().unwrap()
}

pub(super) fn t(s: &str) -> TaskId {
    s.parse().unwrap()
}

pub(super) fn user(s: &str) -> UserId {
    s.parse().unwrap()
}

pub(super) fn human() -> Requester {
    Requester::Human(user("quang"))
}

pub(super) fn ant(s: &str) -> Requester {
    Requester::Ant(user(s))
}

pub(super) fn start() -> DateTime<Utc> {
    "2026-12-16T12:00:00Z".parse().unwrap()
}

/// A colony of boards `ants`, `hub` and `web`, led by `ganondorf`, `hubby` and `webby`, with its tasks, milestones and
/// focus, every record of each key kept with its stream sequence.
pub(super) struct Colony {
    pub(super) leads: BTreeMap<UserId, BoardPrefix>,
    pub(super) tasks: BTreeMap<TaskId, WorldTask>,
    pub(super) milestones: BTreeMap<MilestoneId, (Milestone, Vec<(u64, MilestoneEvent)>)>,
    pub(super) focus: FocusTable,
    pub(super) focus_log: Vec<(u64, FocusEvent)>,
    pub(super) evidence: BTreeMap<TaskId, RemovalEvidenceAtApply>,
    /// The open prerequisites of each task, as the task graph tells them.
    pub(super) prereqs: BTreeMap<TaskId, BTreeSet<TaskId>>,
    /// What the preview digest check refuses, when set.
    pub(super) stale_preview: bool,
    /// Every task in full, for the duplicate rules.
    pub(super) graph: crate::TaskSet,
    /// The boards whose tasks no requester but a human reads.
    pub(super) hidden: BTreeSet<BoardPrefix>,
    /// The open pulls a fresh read of the bus forge shows, by URL.
    pub(super) pulls: BTreeMap<String, FreshPull>,
    pub(super) seq: u64,
    pub(super) next_id: u32,
}

impl Colony {
    pub(super) fn new() -> Self {
        let leads = [("ganondorf", "ants"), ("hubby", "hub"), ("webby", "web")]
            .into_iter()
            .map(|(lead, board)| (user(lead), b(board)))
            .collect();
        Self {
            leads,
            tasks: BTreeMap::new(),
            milestones: BTreeMap::new(),
            focus: FocusTable::default(),
            focus_log: Vec::new(),
            evidence: BTreeMap::new(),
            prereqs: BTreeMap::new(),
            stale_preview: false,
            graph: crate::TaskSet::default(),
            hidden: BTreeSet::new(),
            pulls: BTreeMap::new(),
            seq: 0,
            next_id: 0,
        }
    }

    pub(super) fn with_tasks(mut self, tasks: &[(&str, TaskKind)]) -> Self {
        for (id, kind) in tasks {
            self.tasks.insert(
                t(id),
                WorldTask {
                    kind: *kind,
                    facts: TaskFacts { state: TaskState::Open, open_reviews: false, unlanded_result: false },
                },
            );
            let draft = crate::TaskDraft { kind: *kind, ..crate::TaskDraft::new(format!("Task {id}"), 2) };
            if let Ok(task) = draft.task(t(id), &user("quang"), start()) {
                self.graph.insert(task);
            }
        }
        self
    }

    pub(super) fn set_state(&mut self, task: &str, state: TaskState) {
        self.tasks.get_mut(&t(task)).unwrap().facts.state = state;
    }

    pub(super) fn at(&self) -> DateTime<Utc> {
        start() + Duration::seconds(i64::try_from(self.seq).unwrap())
    }

    pub(super) fn get(&self, m: &MilestoneId) -> &Milestone {
        &self.milestones[m].0
    }

    /// Create a milestone on `board`, by `by`.
    pub(super) fn create(
        &mut self,
        by: &Requester,
        board: &str,
        release: Option<&str>,
    ) -> Result<MilestoneId, TaskRefusal> {
        let op = MilestoneOp::Create {
            name: "Sign-up on the host".into(),
            board: b(board),
            release_version: release.map(Into::into),
            local_owner: None,
        };
        let decision = decide(None, &op, by, self.at(), self)?;
        self.next_id += 1;
        let id = MilestoneId::new(&format!("m{:02}", self.next_id)).unwrap();
        self.seq += 1;
        let event = MilestoneEvent {
            milestone: id.clone(),
            by: by.id().clone(),
            at: self.at(),
            request: None,
            change: decision.change,
        };
        let m = Milestone::created(&event, self.seq).unwrap();
        self.milestones.insert(id.clone(), (m, vec![(self.seq, event)]));
        Ok(id)
    }

    /// Decide `op` and, applied, record its change and settle its effects as the keeper would.
    pub(super) fn ask(&mut self, by: &Requester, op: MilestoneOp) -> Result<Decision, TaskRefusal> {
        let id = op.milestone().unwrap().clone();
        let decision = decide(self.milestones.get(&id).map(|(m, _)| m), &op, by, self.at(), self)?;
        let origin = self.record(&id, by.id(), decision.change.clone());
        for effect in &decision.effects {
            match effect {
                Effect::AutoFocus { boards } => {
                    if let Some(change) = self.focus.auto_focus(&id, boards) {
                        self.record_focus(&UserId::keeper(), change);
                    }
                }
                Effect::ClearFocus { boards } => {
                    if let Some(change) = self.focus.clear_focus(&id, boards) {
                        self.record_focus(&UserId::keeper(), change);
                    }
                }
                Effect::CarryIn { to, tasks } => {
                    let change =
                        MilestoneChange::CarriedOverIn { from: id.clone(), origin_seq: origin, tasks: tasks.clone() };
                    self.record(to, &UserId::keeper(), change);
                }
                Effect::CreateFollowUps { .. } => {}
            }
        }
        Ok(decision)
    }

    pub(super) fn record(&mut self, id: &MilestoneId, by: &UserId, change: MilestoneChange) -> u64 {
        self.seq += 1;
        let event = MilestoneEvent { milestone: id.clone(), by: by.clone(), at: self.at(), request: None, change };
        let (m, log) = self.milestones.get_mut(id).unwrap();
        m.apply(&event, self.seq).unwrap();
        log.push((self.seq, event));
        self.seq
    }

    pub(super) fn focus_op(&mut self, by: &Requester, op: FocusOp) -> Result<(), TaskRefusal> {
        let change = decide_focus(&self.focus, &op, by, self)?;
        self.record_focus(by.id(), change);
        Ok(())
    }

    pub(super) fn record_focus(&mut self, by: &UserId, change: FocusChange) {
        self.seq += 1;
        let event = FocusEvent { by: by.clone(), at: self.at(), request: None, change };
        self.focus.apply(&event, self.seq);
        self.focus_log.push((self.seq, event));
    }

    pub(super) fn focus_of(&self, board: &str) -> Option<MilestoneId> {
        self.focus.focus(&b(board)).cloned()
    }

    /// Invite `board` and accept for it, by its lead, with `release`.
    pub(super) fn join(&mut self, m: &MilestoneId, board: &str, release: Option<&str>) {
        self.ask(&human(), MilestoneOp::Invite { milestone: m.clone(), board: b(board) }).unwrap();
        let lead = self.leads.iter().find(|(_, lb)| **lb == b(board)).unwrap().0.clone();
        self.ask(
            &Requester::Ant(lead),
            MilestoneOp::Respond {
                milestone: m.clone(),
                board: b(board),
                response: InviteResponse::Accept,
                release_version: release.map(Into::into),
                local_owner: None,
                reason: None,
            },
        )
        .unwrap();
    }

    pub(super) fn scope(
        &mut self,
        by: &Requester,
        m: &MilestoneId,
        tasks: &[&str],
        blocker: bool,
    ) -> Result<Decision, TaskRefusal> {
        self.ask(
            by,
            MilestoneOp::ScopeAdd {
                milestone: m.clone(),
                tasks: tasks.iter().map(|s| t(s)).collect(),
                blocker,
                reason: None,
            },
        )
    }

    pub(super) fn simple(
        &mut self,
        m: &MilestoneId,
        op: fn(MilestoneId) -> MilestoneOp,
    ) -> Result<Decision, TaskRefusal> {
        self.ask(&human(), op(m.clone()))
    }

    /// The milestone and focus as folding every record of their keys gives them.
    pub(super) fn replayed(&self, m: &MilestoneId) -> (Milestone, FocusTable) {
        let log = &self.milestones[m].1;
        let milestone = Milestone::fold(log.iter().map(|(seq, e)| (*seq, e))).unwrap().unwrap();
        let focus = FocusTable::fold(self.focus_log.iter().map(|(seq, e)| (*seq, e)));
        (milestone, focus)
    }
}

impl MilestoneWorld for Colony {
    fn manages(&self, by: &Requester, board: &BoardPrefix) -> bool {
        match by {
            Requester::Human(_) => true,
            Requester::Ant(ant) => self.leads.get(ant) == Some(board),
            Requester::Webhook(_) => false,
        }
    }

    fn acts_for(&self, user: &UserId, board: &BoardPrefix) -> bool {
        user.as_str() == "quang" || self.leads.get(user) == Some(board)
    }

    fn board_exists(&self, board: &BoardPrefix) -> bool {
        self.leads.values().any(|b| b == board)
    }

    fn task(&self, task: &TaskId) -> Option<WorldTask> {
        self.tasks.get(task).copied()
    }

    fn milestone_of(&self, task: &TaskId) -> Option<MilestoneId> {
        self.milestones.iter().find(|(_, (m, _))| m.scope.contains_key(task)).map(|(id, _)| id.clone())
    }

    fn milestone(&self, milestone: &MilestoneId) -> Option<&Milestone> {
        self.milestones.get(milestone).map(|(m, _)| m)
    }

    fn prerequisites(&self, task: &TaskId) -> BTreeSet<TaskId> {
        self.prereqs.get(task).cloned().unwrap_or_default()
    }

    fn removal_evidence(
        &self,
        milestone: &Milestone,
        tasks: &[TaskId],
        _terms: &RemovalTerms,
    ) -> Result<BTreeMap<TaskId, RemovalEvidenceAtApply>, TaskRefusal> {
        if self.stale_preview {
            return Err(TaskRefusal::RemovalPreviewInvalidated {
                milestone: milestone.id.clone(),
                reasons: vec![crate::PreviewInvalidationReason::MilestoneChanged],
            });
        }
        Ok(tasks
            .iter()
            .map(|task| {
                let evidence = self.evidence.get(task).cloned().unwrap_or_else(|| RemovalEvidenceAtApply {
                    work_state: RemovalWorkState::NotStarted,
                    evidence: TaskRemovalEvidence {
                        board_target: EvidenceTarget::Unset,
                        prs: Vec::new(),
                        verified_in_candidate: EvidenceSlot::Unknown { reason: None },
                    },
                });
                (task.clone(), evidence)
            })
            .collect())
    }

    fn fresh_pull(&self, pr_url: &str) -> Option<FreshPull> {
        self.pulls.get(pr_url).cloned()
    }
}

pub(super) fn terms() -> RemovalTerms {
    RemovalTerms {
        reason: "deferred".into(),
        preview_digest: DIGEST.into(),
        request_exclusion: false,
        approvals: BTreeMap::new(),
        candidate_decisions: BTreeMap::new(),
        action: RemovalAction::ScopeOnly,
        follow_ups: Vec::new(),
    }
}

pub(super) fn remove(m: &MilestoneId, tasks: &[&str], terms: RemovalTerms) -> MilestoneOp {
    MilestoneOp::RemoveTasks { milestone: m.clone(), tasks: tasks.iter().map(|s| t(s)).collect(), removal: terms }
}

pub(super) fn activate(m: MilestoneId) -> MilestoneOp {
    MilestoneOp::Activate { milestone: m, reason: None }
}

pub(super) fn freeze(m: MilestoneId) -> MilestoneOp {
    MilestoneOp::Freeze { milestone: m, reason: "feature complete".into() }
}

fn complete(m: MilestoneId) -> MilestoneOp {
    MilestoneOp::Complete { milestone: m, reason: None }
}

pub(super) fn candidate(m: &MilestoneId, board: &str, version: &str, commit: &str) -> MilestoneOp {
    MilestoneOp::RecordCandidate {
        milestone: m.clone(),
        board: b(board),
        version: version.into(),
        commit: commit.into(),
    }
}

pub(super) fn verify(m: &MilestoneId, board: &str, version: &str, commit: &str, tasks: &[&str]) -> MilestoneOp {
    MilestoneOp::VerifyCandidate {
        milestone: m.clone(),
        board: b(board),
        version: version.into(),
        commit: commit.into(),
        verified_tasks: tasks.iter().map(|s| t(s)).collect(),
        observed_at: start(),
        note: None,
    }
}

pub(super) fn sign_off(m: &MilestoneId, board: &str, version: &str, commit: &str) -> MilestoneOp {
    MilestoneOp::SignOffCandidate {
        milestone: m.clone(),
        board: b(board),
        version: version.into(),
        commit: commit.into(),
        reason: None,
    }
}

pub(super) fn not_allowed(result: Result<Decision, TaskRefusal>) -> String {
    match result {
        Err(TaskRefusal::NotAllowed { what, .. }) => what,
        other => panic!("expected NotAllowed, got {other:?}"),
    }
}

#[test]
fn a_milestone_is_created_planned_and_rights_follow_the_boards() {
    let mut colony = Colony::new().with_tasks(&[("ants-a1", TaskKind::Task), ("hub-h1", TaskKind::Task)]);
    let rule = colony.create(&ant("hubby"), "ants", None).unwrap_err();
    assert!(matches!(rule, TaskRefusal::NotAllowed { .. }), "{rule:?}");
    assert!(matches!(
        colony.create(&Requester::Webhook(user("hook")), "ants", None),
        Err(TaskRefusal::NotAllowed { .. })
    ));
    assert!(matches!(colony.create(&human(), "nope", None), Err(TaskRefusal::NoSuchBoard { .. })));

    let m = colony.create(&ant("ganondorf"), "ants", None).unwrap();
    let ms = colony.get(&m);
    assert_eq!(ms.phase, MilestonePhase::Planning);
    assert_eq!(ms.boards[&b("ants")].state, BoardParticipationState::Accepted);
    assert_eq!(ms.boards[&b("ants")].local_owner, Some(user("ganondorf")));

    // Rights table: who may invite, scope, activate.
    let invite = |board: &str| MilestoneOp::Invite { milestone: m.clone(), board: b(board) };
    let what = not_allowed(colony.ask(&ant("hubby"), invite("hub")));
    assert!(what.contains("owner board ants"), "{what}");
    colony.ask(&ant("ganondorf"), invite("hub")).unwrap();
    // A board not yet accepted takes no scope, whoever asks.
    assert!(matches!(
        colony.scope(&ant("hubby"), &m, &["hub-h1"], false),
        Err(TaskRefusal::BoardNotParticipating { .. })
    ));
    // Only the board's lead (or a human) answers for it.
    let accept = MilestoneOp::Respond {
        milestone: m.clone(),
        board: b("hub"),
        response: InviteResponse::Accept,
        release_version: None,
        local_owner: None,
        reason: None,
    };
    not_allowed(colony.ask(&ant("ganondorf"), accept.clone()));
    colony.ask(&ant("hubby"), accept).unwrap();
    // A lead of another board scopes none of its tasks; an ant not leading scopes none, its own included.
    let what = not_allowed(colony.scope(&ant("ganondorf"), &m, &["hub-h1"], false));
    assert!(what.contains("its board hub"), "{what}");
    not_allowed(colony.scope(&ant("worker"), &m, &["ants-a1"], false));
    colony.scope(&ant("hubby"), &m, &["hub-h1"], false).unwrap();
    colony.scope(&ant("ganondorf"), &m, &["ants-a1"], true).unwrap();
    // Lifecycle belongs to the owner board.
    not_allowed(colony.ask(&ant("hubby"), activate(m.clone())));
    colony.ask(&ant("ganondorf"), activate(m.clone())).unwrap();
    assert_eq!(colony.get(&m).phase, MilestonePhase::Active);
}

#[test]
fn declining_and_leaving_keep_tasks_out_and_leave_only_by_the_removal_rules() {
    let mut colony = Colony::new().with_tasks(&[("web-w1", TaskKind::Task), ("hub-h1", TaskKind::Task)]);
    let m = colony.create(&human(), "ants", None).unwrap();
    colony.ask(&human(), MilestoneOp::Invite { milestone: m.clone(), board: b("web") }).unwrap();
    let decline = MilestoneOp::Respond {
        milestone: m.clone(),
        board: b("web"),
        response: InviteResponse::Decline,
        release_version: None,
        local_owner: None,
        reason: Some("not this quarter".into()),
    };
    colony.ask(&ant("webby"), decline.clone()).unwrap();
    assert_eq!(colony.get(&m).boards[&b("web")].state, BoardParticipationState::Declined);
    assert!(matches!(
        colony.scope(&ant("webby"), &m, &["web-w1"], false),
        Err(TaskRefusal::BoardNotParticipating { .. })
    ));
    // A declined board answers no more until invited again.
    assert!(matches!(colony.ask(&ant("webby"), decline), Err(TaskRefusal::Invalid { .. })));

    colony.join(&m, "hub", None);
    colony.scope(&ant("hubby"), &m, &["hub-h1"], true).unwrap();
    colony.simple(&m, activate).unwrap();
    assert_eq!(colony.focus_of("hub"), Some(m.clone()));
    let leave =
        |removal| MilestoneOp::Leave { milestone: m.clone(), board: b("hub"), reason: "replanned".into(), removal };
    // Leaving with tasks in scope needs a removal preview's terms.
    assert!(matches!(colony.ask(&ant("hubby"), leave(None)), Err(TaskRefusal::RemovalPreviewRequired { .. })));
    not_allowed(colony.ask(&ant("ganondorf"), leave(Some(terms()))));
    colony.ask(&ant("hubby"), leave(Some(terms()))).unwrap();
    let ms = colony.get(&m);
    assert_eq!(ms.boards[&b("hub")].state, BoardParticipationState::Left);
    assert!(ms.scope.is_empty());
    let record = &ms.removals[0];
    assert_eq!((record.task.as_str(), record.was_blocker, &record.kind), ("hub-h1", true, &RemovalKind::Leave));
    assert_ne!(record.removal_seq, 0);
    assert_eq!(ms.exposures.len(), 1, "a task removed with no pull request is tracked all the same");
    // Its focus is cleared, and the task itself stays open and on its board.
    assert_eq!(colony.focus_of("hub"), None);
    assert_eq!(colony.tasks[&t("hub-h1")].facts.state, TaskState::Open);
    // The owner board completes rather than leaves.
    let own = MilestoneOp::Leave { milestone: m.clone(), board: b("ants"), reason: "x".into(), removal: None };
    assert!(matches!(colony.ask(&human(), own), Err(TaskRefusal::Invalid { .. })));
}

#[test]
fn activation_never_displaces_another_focus_and_switching_is_local() {
    let mut colony = Colony::new().with_tasks(&[("ants-a1", TaskKind::Task), ("hub-h1", TaskKind::Task)]);
    let other = colony.create(&human(), "hub", None).unwrap();
    colony.simple(&other, activate).unwrap();
    assert_eq!(colony.focus_of("hub"), Some(other.clone()));

    let shared = colony.create(&human(), "ants", None).unwrap();
    colony.join(&shared, "hub", None);
    colony.simple(&shared, activate).unwrap();
    // The board focusing elsewhere keeps its focus: the shared milestone is pending there.
    assert_eq!(colony.focus_of("ants"), Some(shared.clone()));
    assert_eq!(colony.focus_of("hub"), Some(other.clone()));

    // Only its lead switches it, and only to a live milestone it accepted.
    let set = |milestone: Option<&MilestoneId>| FocusOp::SetFocus {
        board: b("hub"),
        milestone: milestone.cloned(),
        reason: "ship sign-up first".into(),
    };
    assert!(matches!(colony.focus_op(&ant("ganondorf"), set(Some(&shared))), Err(TaskRefusal::NotAllowed { .. })));
    let planned = colony.create(&human(), "ants", None).unwrap();
    assert!(matches!(
        colony.focus_op(&ant("hubby"), set(Some(&planned))),
        Err(TaskRefusal::BoardNotParticipating { .. })
    ));
    colony.focus_op(&ant("hubby"), set(Some(&shared))).unwrap();
    assert_eq!(colony.focus_of("hub"), Some(shared.clone()));
    // The old focus stays active, its state untouched.
    assert_eq!(colony.get(&other).phase, MilestonePhase::Active);
    assert!(matches!(colony.focus_op(&ant("hubby"), set(Some(&shared))), Err(TaskRefusal::Invalid { .. })));

    // Policy: off until the board opts in.
    assert_eq!(colony.focus.board(&b("web")), BoardFocus::default());
    let policy = FocusOp::SetPolicy { board: b("hub"), spillover: true, backlog: false };
    assert!(matches!(colony.focus_op(&ant("webby"), policy.clone()), Err(TaskRefusal::NotAllowed { .. })));
    colony.focus_op(&ant("hubby"), policy).unwrap();
    assert!(colony.focus.board(&b("hub")).spillover);

    // Completion clears the focus only where it is the focus.
    colony.simple(&shared, complete).unwrap();
    assert_eq!((colony.focus_of("ants"), colony.focus_of("hub")), (None, None));
    let replayed = colony.replayed(&shared).1;
    assert_eq!(replayed, colony.focus);
}

#[test]
fn scope_is_per_task_one_milestone_at_most_and_an_epic_brings_no_children() {
    let mut colony = Colony::new().with_tasks(&[
        ("ants-e1", TaskKind::Epic),
        ("ants-e1.1", TaskKind::Task),
        ("ants-e1.2", TaskKind::Task),
        ("ants-a1.1", TaskKind::Review),
        ("ants-d1", TaskKind::Task),
    ]);
    colony.set_state("ants-d1", TaskState::Done);
    let m = colony.create(&human(), "ants", None).unwrap();
    let n = colony.create(&human(), "ants", None).unwrap();
    colony.scope(&human(), &m, &["ants-e1"], false).unwrap();
    assert_eq!(colony.get(&m).scope.keys().collect::<Vec<_>>(), [&t("ants-e1")]);
    // Its children join one by one, even into another milestone.
    colony.scope(&human(), &n, &["ants-e1.1"], false).unwrap();
    // One milestone at most: a second scoping is refused, naming the milestone to carry it from.
    let Err(TaskRefusal::Invalid { why }) = colony.scope(&human(), &m, &["ants-e1.1"], false) else { panic!() };
    assert!(why.contains(n.as_str()), "{why}");
    assert!(matches!(colony.scope(&human(), &m, &["ants-e1"], false), Err(TaskRefusal::Invalid { .. })));
    // Reviews follow their task; closed tasks and unknown ones join nothing.
    assert!(matches!(colony.scope(&human(), &m, &["ants-a1.1"], false), Err(TaskRefusal::Invalid { .. })));
    assert!(matches!(colony.scope(&human(), &m, &["ants-d1"], false), Err(TaskRefusal::WrongState { .. })));
    assert!(matches!(colony.scope(&human(), &m, &["ants-z9"], false), Err(TaskRefusal::NoSuchTask { .. })));
    // A batch is all or nothing.
    assert!(colony.scope(&human(), &m, &["ants-e1.2", "ants-d1"], false).is_err());
    assert!(!colony.get(&m).scope.contains_key(&t("ants-e1.2")));
}

#[test]
fn the_original_commitment_is_frozen_at_the_first_activation() {
    let mut colony = Colony::new().with_tasks(&[
        ("ants-a1", TaskKind::Task),
        ("ants-a2", TaskKind::Task),
        ("hub-h1", TaskKind::Task),
    ]);
    let m = colony.create(&human(), "ants", None).unwrap();
    colony.join(&m, "hub", None);
    colony.scope(&human(), &m, &["ants-a1", "hub-h1"], false).unwrap();
    colony.simple(&m, activate).unwrap();
    colony.scope(&human(), &m, &["ants-a2"], false).unwrap();
    let ms = colony.get(&m);
    assert_eq!(
        ms.original_commitment,
        BTreeMap::from([(b("ants"), BTreeSet::from([t("ants-a1")])), (b("hub"), BTreeSet::from([t("hub-h1")]))])
    );
    assert!(!ms.in_original(&t("ants-a2")));
    // Activation is once.
    assert!(matches!(colony.simple(&m, activate), Err(TaskRefusal::MilestoneWrongPhase { .. })));
}

#[test]
fn a_non_release_milestone_completes_from_active_after_carrying_its_open_work() {
    let mut colony = Colony::new().with_tasks(&[
        ("ants-a1", TaskKind::Task),
        ("ants-a2", TaskKind::Task),
        ("ants-a3", TaskKind::Task),
        ("ants-a4", TaskKind::Task),
    ]);
    let m = colony.create(&human(), "ants", None).unwrap();
    let next = colony.create(&human(), "ants", None).unwrap();
    colony.scope(&human(), &m, &["ants-a1", "ants-a2", "ants-a3"], false).unwrap();
    colony.scope(&human(), &m, &["ants-a4"], true).unwrap();
    colony.simple(&m, activate).unwrap();
    assert!(matches!(colony.simple(&m, freeze), Err(TaskRefusal::MilestoneWrongPhase { .. })));

    colony.set_state("ants-a1", TaskState::Done);
    colony.set_state("ants-a4", TaskState::Done);
    colony.set_state("ants-a3", TaskState::Failed);
    // ants-a2 is open: completion is refused until it is carried over or removed.
    let Err(TaskRefusal::Invalid { why }) = colony.simple(&m, complete) else { panic!() };
    assert!(why.contains("ants-a2"), "{why}");
    // Only open work carries over, and only to a board that accepted the target.
    let carry = |tasks: &[&str], to: Option<&MilestoneId>| MilestoneOp::CarryOver {
        milestone: m.clone(),
        tasks: tasks.iter().map(|s| t(s)).collect(),
        to: to.cloned(),
        reason: "next round".into(),
        approvals: BTreeMap::new(),
        candidate_decisions: BTreeMap::new(),
    };
    assert!(matches!(colony.ask(&human(), carry(&["ants-a1"], Some(&next))), Err(TaskRefusal::WrongState { .. })));
    not_allowed(colony.ask(&ant("hubby"), carry(&["ants-a2"], Some(&next))));
    let decision = colony.ask(&human(), carry(&["ants-a2"], Some(&next))).unwrap();
    // A carryover changes no task: the decision is the milestones' changes alone.
    assert_eq!(decision.effects, [Effect::CarryIn { to: next.clone(), tasks: vec![t("ants-a2")] }]);
    assert_eq!(colony.tasks[&t("ants-a2")].facts.state, TaskState::Open);
    assert!(colony.get(&next).scope.contains_key(&t("ants-a2")));
    assert_eq!(colony.get(&m).carried_out[&t("ants-a2")].to, Some(next));
    assert!(colony.get(&m).in_original(&t("ants-a2")), "the original commitment keeps what was carried over");

    colony.simple(&m, complete).unwrap();
    assert_eq!(colony.get(&m).phase, MilestonePhase::Complete);
    // Complete changes no more.
    assert!(matches!(colony.scope(&human(), &m, &["ants-a2"], false), Err(TaskRefusal::MilestoneWrongPhase { .. })));
}

#[test]
fn a_carry_in_applies_once_by_its_origin() {
    let mut colony = Colony::new().with_tasks(&[("ants-a1", TaskKind::Task)]);
    let m = colony.create(&human(), "ants", None).unwrap();
    let next = colony.create(&human(), "ants", None).unwrap();
    colony.scope(&human(), &m, &["ants-a1"], false).unwrap();
    let op = MilestoneOp::CarryOver {
        milestone: m.clone(),
        tasks: vec![t("ants-a1")],
        to: Some(next.clone()),
        reason: "r".into(),
        approvals: BTreeMap::new(),
        candidate_decisions: BTreeMap::new(),
    };
    colony.ask(&human(), op).unwrap();
    let (origin_seq, event) = colony.milestones[&next].1.last().cloned().unwrap();
    let before = colony.get(&next).clone();
    // A repeat of the same carry-in, as a retried reconciliation would append, changes nothing but the sequence.
    colony.record(&next, &UserId::keeper(), event.change);
    let after = colony.get(&next);
    assert_eq!(after.scope, before.scope);
    assert_eq!(after.applied_origins, before.applied_origins);
    assert_eq!(after.scope[&t("ants-a1")].carried_from, Some((m.clone(), origin_seq - 1)));
}

#[test]
fn the_release_path_freezes_takes_candidates_and_completes_on_a_signed_off_one() {
    let mut colony = Colony::new().with_tasks(&[
        ("ants-a1", TaskKind::Task),
        ("ants-b1", TaskKind::Bug),
        ("hub-h1", TaskKind::Task),
    ]);
    let m = colony.create(&human(), "ants", Some("0.17.0")).unwrap();
    colony.join(&m, "hub", Some("2.4.0"));
    colony.scope(&human(), &m, &["ants-a1", "ants-b1"], true).unwrap();
    colony.scope(&human(), &m, &["hub-h1"], false).unwrap();
    assert!(colony.get(&m).release_path());
    // Candidates come after the freeze; the freeze is the owner's.
    assert!(matches!(
        colony.simple(&m, activate).and(colony.ask(&human(), candidate(&m, "ants", "0.17.0", COMMIT))),
        Err(TaskRefusal::MilestoneWrongPhase { .. })
    ));
    not_allowed(colony.ask(&ant("hubby"), freeze(m.clone())));
    colony.simple(&m, freeze).unwrap();
    assert_eq!(colony.get(&m).phase, MilestonePhase::FeatureFreeze);
    // Exceptions: granted by the task's board, recorded with who and why, revoked the same way.
    let grant = MilestoneOp::GrantException { milestone: m.clone(), task: t("ants-a1"), reason: "migration".into() };
    not_allowed(colony.ask(&ant("hubby"), grant.clone()));
    colony.ask(&ant("ganondorf"), grant).unwrap();
    let exception = &colony.get(&m).exceptions[&t("ants-a1")];
    assert_eq!((exception.by.as_str(), exception.reason.as_str()), ("ganondorf", "migration"));
    let revoke = MilestoneOp::RevokeException { milestone: m.clone(), task: t("ants-a1"), reason: "done".into() };
    colony.ask(&ant("ganondorf"), revoke.clone()).unwrap();
    assert!(colony.get(&m).exceptions.is_empty());
    assert!(matches!(colony.ask(&ant("ganondorf"), revoke), Err(TaskRefusal::Invalid { .. })));
    // After the freeze a blocker is unmarked only by the removal rules.
    let unmark =
        MilestoneOp::SetBlocker { milestone: m.clone(), task: t("ants-b1"), blocker: false, reason: "x".into() };
    assert!(matches!(colony.ask(&human(), unmark), Err(TaskRefusal::MilestoneWrongPhase { .. })));

    // The first candidate moves the milestone to release candidate; the board's own lead records it.
    not_allowed(colony.ask(&ant("ganondorf"), candidate(&m, "hub", "2.4.0", COMMIT)));
    colony.ask(&ant("ganondorf"), candidate(&m, "ants", "0.17.0-rc.1", COMMIT)).unwrap();
    assert_eq!(colony.get(&m).phase, MilestonePhase::ReleaseCandidate);
    for task in ["ants-a1", "ants-b1", "hub-h1"] {
        colony.set_state(task, TaskState::Done);
    }
    // Sign-off needs verification of that exact candidate.
    assert!(matches!(
        colony.ask(&human(), sign_off(&m, "ants", "0.17.0-rc.1", COMMIT)),
        Err(TaskRefusal::Invalid { .. })
    ));
    assert!(matches!(
        colony.ask(&human(), verify(&m, "ants", "0.17.0-rc.1", COMMIT2, &[])),
        Err(TaskRefusal::Invalid { .. })
    ));
    colony.ask(&human(), verify(&m, "ants", "0.17.0-rc.1", COMMIT, &["ants-a1"])).unwrap();
    colony.ask(&human(), sign_off(&m, "ants", "0.17.0-rc.1", COMMIT)).unwrap();
    // A new candidate voids the old verification and sign-off.
    colony.ask(&human(), candidate(&m, "ants", "0.17.0-rc.2", COMMIT2)).unwrap();
    let c = colony.get(&m).boards[&b("ants")].candidate.clone().unwrap();
    assert_eq!((c.verified.is_none(), c.signed_off.is_none()), (true, true));
    // hub has no candidate: the milestone is not ready, naming the board and why.
    colony.ask(&human(), verify(&m, "ants", "0.17.0-rc.2", COMMIT2, &["ants-a1", "ants-b1"])).unwrap();
    colony.ask(&human(), sign_off(&m, "ants", "0.17.0-rc.2", COMMIT2)).unwrap();
    let Err(TaskRefusal::BoardNotReady { board, reasons }) = colony.simple(&m, complete) else { panic!() };
    assert_eq!((board, reasons), (b("hub"), vec![NotReadyReason::CandidateMissing]));
    colony.ask(&human(), candidate(&m, "hub", "2.4.0", COMMIT)).unwrap();
    colony.ask(&human(), verify(&m, "hub", "2.4.0", COMMIT, &["hub-h1"])).unwrap();
    colony.ask(&human(), sign_off(&m, "hub", "2.4.0", COMMIT)).unwrap();
    not_allowed(colony.ask(&ant("hubby"), complete(m.clone())));
    colony.simple(&m, complete).unwrap();
    assert_eq!(colony.get(&m).phase, MilestonePhase::Complete);
}

#[test]
fn readiness_counts_failed_and_unlanded_blockers() {
    let mut colony = Colony::new().with_tasks(&[("ants-a1", TaskKind::Task), ("ants-a2", TaskKind::Task)]);
    let m = colony.create(&human(), "ants", None).unwrap();
    colony.scope(&human(), &m, &["ants-a1", "ants-a2"], true).unwrap();
    colony.simple(&m, activate).unwrap();
    colony.set_state("ants-a1", TaskState::Failed);
    colony.set_state("ants-a2", TaskState::Done);
    colony.tasks.get_mut(&t("ants-a2")).unwrap().facts.unlanded_result = true;
    let Err(TaskRefusal::BoardNotReady { reasons, .. }) = colony.simple(&m, complete) else { panic!() };
    assert_eq!(
        reasons,
        [NotReadyReason::BlockerFailed { count: 1 }, NotReadyReason::BlockerUnlandedOrReview { count: 1 }]
    );
}

#[test]
fn removal_needs_approval_after_the_freeze_and_a_decision_on_a_pinned_candidate() {
    let mut colony = Colony::new().with_tasks(&[
        ("ants-a1", TaskKind::Task),
        ("ants-a2", TaskKind::Task),
        ("ants-a3", TaskKind::Task),
    ]);
    let m = colony.create(&human(), "ants", Some("0.17.0")).unwrap();
    colony.scope(&human(), &m, &["ants-a1", "ants-a2", "ants-a3"], true).unwrap();
    colony.simple(&m, activate).unwrap();
    // Before the freeze, a removal needs only the board's own lead and a preview's terms.
    not_allowed(colony.ask(&ant("hubby"), remove(&m, &["ants-a1"], terms())));
    colony.stale_preview = true;
    assert!(matches!(
        colony.ask(&ant("ganondorf"), remove(&m, &["ants-a1"], terms())),
        Err(TaskRefusal::RemovalPreviewInvalidated { .. })
    ));
    colony.stale_preview = false;
    colony.ask(&ant("ganondorf"), remove(&m, &["ants-a1"], terms())).unwrap();

    colony.simple(&m, freeze).unwrap();
    assert!(matches!(
        colony.ask(&ant("ganondorf"), remove(&m, &["ants-a2"], terms())),
        Err(TaskRefusal::ApprovalRequired { .. })
    ));
    // An approval by one who does not act for the board does not count.
    let mut approved = terms();
    approved.approvals.insert(b("ants"), ScopeApproval { by: user("hubby"), at: start() });
    assert!(matches!(
        colony.ask(&ant("ganondorf"), remove(&m, &["ants-a2"], approved.clone())),
        Err(TaskRefusal::ApprovalRequired { .. })
    ));
    approved.approvals.insert(b("ants"), ScopeApproval { by: user("quang"), at: start() });
    colony.ask(&ant("ganondorf"), remove(&m, &["ants-a2"], approved.clone())).unwrap();
    let record = colony.get(&m).removals.last().unwrap().clone();
    assert_eq!(record.approval.as_ref().map(|a| a.by.as_str()), Some("quang"));
    assert!(record.was_blocker, "a blocker removed stops being one by that removal, under its approval");

    // With a pinned candidate, a decision naming it exactly.
    colony.ask(&human(), candidate(&m, "ants", "0.17.0-rc.1", COMMIT)).unwrap();
    colony.ask(&human(), verify(&m, "ants", "0.17.0-rc.1", COMMIT, &[])).unwrap();
    assert!(matches!(
        colony.ask(&ant("ganondorf"), remove(&m, &["ants-a3"], approved.clone())),
        Err(TaskRefusal::DecisionRequired { .. })
    ));
    let decision = |commit: &str| CandidateDecision {
        version: "0.17.0-rc.1".into(),
        commit: commit.into(),
        by: user("ganondorf"),
        at: start(),
        reason: "void rc.1".into(),
    };
    let mut decided = approved.clone();
    decided.candidate_decisions.insert(b("ants"), decision(COMMIT2));
    assert!(matches!(
        colony.ask(&ant("ganondorf"), remove(&m, &["ants-a3"], decided.clone())),
        Err(TaskRefusal::DecisionRequired { .. })
    ));
    decided.candidate_decisions.insert(b("ants"), decision(COMMIT));
    colony.ask(&ant("ganondorf"), remove(&m, &["ants-a3"], decided)).unwrap();
    let ms = colony.get(&m);
    let c = ms.boards[&b("ants")].candidate.as_ref().unwrap();
    assert!(c.invalidated.is_some(), "a removal after the candidate voids its readiness");
    assert!(matches!(
        colony.ask(&human(), sign_off(&m, "ants", "0.17.0-rc.1", COMMIT)),
        Err(TaskRefusal::Invalid { .. })
    ));
    // No removal closed a task.
    assert!(colony.tasks.values().all(|task| task.facts.state == TaskState::Open));
    assert_eq!(colony.get(&m).removals.len(), 3);
}

#[test]
fn follow_ups_follow_merged_work_only_and_disarms_resolve_apart() {
    let mut colony = Colony::new().with_tasks(&[("ants-a1", TaskKind::Task), ("ants-a2", TaskKind::Task)]);
    let m = colony.create(&human(), "ants", None).unwrap();
    colony.scope(&human(), &m, &["ants-a1", "ants-a2"], false).unwrap();
    let mut revert = terms();
    revert.action = RemovalAction::CreateRevertTasks;
    revert.follow_ups = vec![FollowUpDraft { board: b("hub"), draft: crate::TaskDraft::new("Revert a1", 1) }];
    assert!(matches!(colony.ask(&human(), remove(&m, &["ants-a1"], revert)), Err(TaskRefusal::Invalid { .. })));

    let open_pr = |head: &str, arm: ObservableArmState| PrRemovalEvidence {
        pr_url: PR.into(),
        pr_state: ObservedPrState::Open,
        head: Some(head.into()),
        observable_arm: arm,
        landed: None,
        contained: EvidenceSlot::Unknown { reason: None },
    };
    colony.evidence.insert(
        t("ants-a2"),
        RemovalEvidenceAtApply {
            work_state: RemovalWorkState::OpenPr,
            evidence: TaskRemovalEvidence {
                board_target: EvidenceTarget::Unset,
                prs: vec![open_pr(COMMIT, ObservableArmState::Armed)],
                verified_in_candidate: EvidenceSlot::Unknown { reason: None },
            },
        },
    );
    let mut exclude = terms();
    exclude.request_exclusion = true;
    colony.ask(&human(), remove(&m, &["ants-a2"], exclude)).unwrap();
    let watched = &colony.get(&m).exposure(&t("ants-a2"), None).unwrap().watched_prs[PR];
    assert!(matches!(watched.disarm, Some(DisarmStatus::Pending { .. })));

    let resolve = |resolution| MilestoneOp::ResolveDisarm {
        milestone: m.clone(),
        task: t("ants-a2"),
        removal_seq: None,
        pr_url: PR.into(),
        resolution,
    };
    let observed =
        |head: &str| DisarmDraft::ObservedDisarmed { head: head.into(), observed_at: start(), reason: "seen".into() };
    colony.pulls.insert(PR.into(), FreshPull { head: COMMIT.into(), arm: ObservableArmState::Armed });
    not_allowed(colony.ask(&ant("hubby"), resolve(observed(COMMIT))));
    assert!(matches!(colony.ask(&human(), resolve(observed(COMMIT2))), Err(TaskRefusal::DisarmHeadMismatch { .. })));
    // The forge shows it armed: an observed disarm contradicts it; an accepted risk does not.
    assert!(matches!(colony.ask(&human(), resolve(observed(COMMIT))), Err(TaskRefusal::DisarmContradictsForge { .. })));
    colony.ask(&human(), resolve(DisarmDraft::AcceptedRisk { reason: "external".into() })).unwrap();
    let watched = &colony.get(&m).exposure(&t("ants-a2"), None).unwrap().watched_prs[PR];
    let Some(DisarmStatus::Resolved { resolution: DisarmResolution::AcceptedRisk(risk) }) = &watched.disarm else {
        panic!()
    };
    assert_eq!((risk.by.as_str(), risk.arm_at_decision.is_armed()), ("quang", true));
    // Resolved, nothing is left to do until a re-arm reopens it.
    assert!(matches!(colony.ask(&human(), resolve(observed(COMMIT))), Err(TaskRefusal::Invalid { .. })));
}

/// A colony whose task `ants-a2` was removed while its pull `PR` stood open and armed at `COMMIT`, leaving its disarm
/// pending with that stored baseline.
fn pending_disarm() -> (Colony, MilestoneId) {
    let mut colony = Colony::new().with_tasks(&[("ants-a2", TaskKind::Task)]);
    let m = colony.create(&human(), "ants", None).unwrap();
    colony.scope(&human(), &m, &["ants-a2"], false).unwrap();
    colony.evidence.insert(
        t("ants-a2"),
        RemovalEvidenceAtApply {
            work_state: RemovalWorkState::OpenPr,
            evidence: TaskRemovalEvidence {
                board_target: EvidenceTarget::Unset,
                prs: vec![PrRemovalEvidence {
                    pr_url: PR.into(),
                    pr_state: ObservedPrState::Open,
                    head: Some(COMMIT.into()),
                    observable_arm: ObservableArmState::Armed,
                    landed: None,
                    contained: EvidenceSlot::Unknown { reason: None },
                }],
                verified_in_candidate: EvidenceSlot::Unknown { reason: None },
            },
        },
    );
    let mut exclude = terms();
    exclude.request_exclusion = true;
    colony.ask(&human(), remove(&m, &["ants-a2"], exclude)).unwrap();
    (colony, m)
}

fn resolve_disarm(m: &MilestoneId, resolution: DisarmDraft) -> MilestoneOp {
    MilestoneOp::ResolveDisarm {
        milestone: m.clone(),
        task: t("ants-a2"),
        removal_seq: None,
        pr_url: PR.into(),
        resolution,
    }
}

fn observed_disarmed(head: &str) -> DisarmDraft {
    DisarmDraft::ObservedDisarmed { head: head.into(), observed_at: start(), reason: "seen".into() }
}

fn resolution(colony: &Colony, m: &MilestoneId) -> DisarmResolution {
    let watched = &colony.get(m).exposure(&t("ants-a2"), None).unwrap().watched_prs[PR];
    let Some(DisarmStatus::Resolved { resolution }) = &watched.disarm else { panic!("{:?}", watched.disarm) };
    resolution.clone()
}

#[test]
fn an_observed_disarm_is_checked_against_a_fresh_forge_read_only() {
    // No fresh read (an external or stale forge): a newer head is accepted, whatever the stored baseline's arm.
    let (mut colony, m) = pending_disarm();
    colony.ask(&human(), resolve_disarm(&m, observed_disarmed(COMMIT2))).unwrap();
    let DisarmResolution::ObservedDisarmed(seen) = resolution(&colony, &m) else { panic!() };
    assert_eq!(seen.head, COMMIT2);

    // A fresh read at another head refuses it, naming the fresh head.
    let (mut colony, m) = pending_disarm();
    colony
        .pulls
        .insert(PR.into(), FreshPull { head: COMMIT2.into(), arm: ObservableArmState::Unarmed { reason: None } });
    let refused = colony.ask(&human(), resolve_disarm(&m, observed_disarmed(COMMIT)));
    assert!(
        matches!(&refused, Err(TaskRefusal::DisarmHeadMismatch { expected, got }) if expected == COMMIT2 && got == COMMIT),
        "{refused:?}"
    );

    // Only a fresh armed or queued read contradicts it; fresh unarmed or unknown at its head does not.
    for (arm, contradicts) in [
        (ObservableArmState::Armed, true),
        (ObservableArmState::Queued, true),
        (ObservableArmState::Unarmed { reason: None }, false),
        (ObservableArmState::Unknown, false),
    ] {
        let (mut colony, m) = pending_disarm();
        colony.pulls.insert(PR.into(), FreshPull { head: COMMIT2.into(), arm: arm.clone() });
        let asked = colony.ask(&human(), resolve_disarm(&m, observed_disarmed(COMMIT2)));
        if contradicts {
            assert!(matches!(&asked, Err(TaskRefusal::DisarmContradictsForge { arm: a }) if *a == arm), "{asked:?}");
        } else {
            asked.unwrap();
            assert!(matches!(resolution(&colony, &m), DisarmResolution::ObservedDisarmed(_)));
        }
    }
}

#[test]
fn an_accepted_risk_records_the_fresh_head_and_arm_else_the_stored_head() {
    let accept = || DisarmDraft::AcceptedRisk { reason: "external".into() };
    let (mut colony, m) = pending_disarm();
    colony.pulls.insert(PR.into(), FreshPull { head: COMMIT2.into(), arm: ObservableArmState::Queued });
    colony.ask(&human(), resolve_disarm(&m, accept())).unwrap();
    let DisarmResolution::AcceptedRisk(risk) = resolution(&colony, &m) else { panic!() };
    assert_eq!((risk.head_at_decision.as_deref(), risk.arm_at_decision), (Some(COMMIT2), ObservableArmState::Queued));

    // Without a fresh read the stored head stands, and the arm is unknown: a stale baseline is no observation (§6.3 #4).
    let (mut colony, m) = pending_disarm();
    colony.ask(&human(), resolve_disarm(&m, accept())).unwrap();
    let DisarmResolution::AcceptedRisk(risk) = resolution(&colony, &m) else { panic!() };
    assert_eq!((risk.head_at_decision.as_deref(), risk.arm_at_decision), (Some(COMMIT), ObservableArmState::Unknown));
}

#[test]
fn every_change_replays_to_the_same_milestone_and_focus() {
    let mut colony = Colony::new().with_tasks(&[
        ("ants-a1", TaskKind::Task),
        ("ants-a2", TaskKind::Task),
        ("hub-h1", TaskKind::Task),
        ("hub-h2", TaskKind::Task),
    ]);
    let m = colony.create(&human(), "ants", Some("0.17.0")).unwrap();
    let next = colony.create(&human(), "ants", None).unwrap();
    colony.join(&m, "hub", None);
    colony.join(&next, "hub", None);
    colony.scope(&human(), &m, &["ants-a1", "hub-h1"], true).unwrap();
    colony.scope(&human(), &m, &["ants-a2", "hub-h2"], false).unwrap();
    colony.simple(&m, activate).unwrap();
    colony
        .ask(
            &human(),
            MilestoneOp::SetBoardTarget {
                milestone: m.clone(),
                board: b("ants"),
                repo: "https://anthub.quangle.net/quang/ants".into(),
                branch: "main".into(),
                tip: None,
            },
        )
        .unwrap();
    colony.simple(&m, freeze).unwrap();
    colony
        .ask(&human(), MilestoneOp::GrantException { milestone: m.clone(), task: t("ants-a2"), reason: "r".into() })
        .unwrap();
    let mut approved = terms();
    approved.approvals.insert(b("hub"), ScopeApproval { by: user("hubby"), at: start() });
    colony.ask(&ant("hubby"), remove(&m, &["hub-h2"], approved)).unwrap();
    colony.ask(&human(), candidate(&m, "ants", "0.17.0-rc.1", COMMIT)).unwrap();
    let carry = MilestoneOp::CarryOver {
        milestone: m.clone(),
        tasks: vec![t("ants-a2")],
        to: Some(next.clone()),
        reason: "later".into(),
        approvals: BTreeMap::from([(b("ants"), ScopeApproval { by: user("ganondorf"), at: start() })]),
        candidate_decisions: BTreeMap::from([(
            b("ants"),
            CandidateDecision {
                version: "0.17.0-rc.1".into(),
                commit: COMMIT.into(),
                by: user("quang"),
                at: start(),
                reason: "rebuild without a2".into(),
            },
        )]),
    };
    colony.ask(&human(), carry).unwrap();
    colony.ask(&human(), verify(&m, "ants", "0.17.0-rc.1", COMMIT, &[])).unwrap_err();

    for id in [&m, &next] {
        let (milestone, focus) = colony.replayed(id);
        assert_eq!(&milestone, colony.get(id), "{id}");
        assert_eq!(focus, colony.focus);
    }
    // The milestone records each change, so the audit history is its key's log; the state keeps who, when and why.
    let ms = colony.get(&m);
    assert_eq!(ms.carried_out[&t("ants-a2")].mark.reason.as_deref(), Some("later"));
    assert!(ms.exceptions.is_empty(), "an exception leaves with its carried task");
    assert_eq!(ms.removals[0].by.as_str(), "hubby");
    assert_eq!(colony.get(&next).scope[&t("ants-a2")].carried_from.as_ref().map(|(from, _)| from), Some(&m));
}

#[test]
fn a_fold_refuses_records_out_of_place() {
    let mut colony = Colony::new();
    let m = colony.create(&human(), "ants", None).unwrap();
    colony.simple(&m, activate).unwrap();
    let log = colony.milestones[&m].1.clone();
    let reversed: Vec<_> = log.iter().rev().map(|(s, e)| (*s, e)).collect();
    assert!(matches!(Milestone::fold(reversed), Err(FoldError::NotCreated { .. })));
    let mut milestone = Milestone::fold(log.iter().map(|(s, e)| (*s, e))).unwrap().unwrap();
    assert!(matches!(milestone.apply(&log[1].1, log[1].0), Err(FoldError::OutOfOrder { .. })));
    assert!(matches!(milestone.apply(&log[0].1, 99), Err(FoldError::CreatedTwice { .. })));
    assert_eq!(Milestone::fold(std::iter::empty()).unwrap(), None);
}

#[test]
fn a_freeze_exception_names_a_scoped_task_or_an_open_prerequisite_of_a_blocker() {
    let mut colony = Colony::new().with_tasks(&[
        ("ants-a1", TaskKind::Task),
        ("hub-p1", TaskKind::Task),
        ("hub-x1", TaskKind::Task),
    ]);
    colony.prereqs.insert(t("ants-a1"), BTreeSet::from([t("hub-p1")]));
    let m = colony.create(&human(), "ants", Some("0.17.0")).unwrap();
    colony.scope(&human(), &m, &["ants-a1"], true).unwrap();
    colony.simple(&m, activate).unwrap();
    colony.simple(&m, freeze).unwrap();
    let grant =
        |task: &str| MilestoneOp::GrantException { milestone: m.clone(), task: t(task), reason: "unblocks a1".into() };
    // A prerequisite on a board not taking part is excepted by one who acts for its own board.
    not_allowed(colony.ask(&ant("ganondorf"), grant("hub-p1")));
    colony.ask(&ant("hubby"), grant("hub-p1")).unwrap();
    assert!(colony.get(&m).exceptions.contains_key(&t("hub-p1")));
    assert!(!colony.get(&m).scope.contains_key(&t("hub-p1")), "an exception scopes nothing");
    // A task neither scoped nor a prerequisite of a blocker holds none.
    assert!(matches!(colony.ask(&ant("hubby"), grant("hub-x1")), Err(TaskRefusal::Invalid { .. })));
}

#[test]
fn a_carryover_after_the_freeze_is_a_reduction_of_scope() {
    let mut colony = Colony::new().with_tasks(&[
        ("ants-a1", TaskKind::Task),
        ("ants-a2", TaskKind::Task),
        ("ants-b1", TaskKind::Task),
    ]);
    let m = colony.create(&human(), "ants", Some("0.17.0")).unwrap();
    let next = colony.create(&human(), "ants", None).unwrap();
    colony.scope(&human(), &m, &["ants-a1", "ants-a2"], false).unwrap();
    colony.scope(&human(), &m, &["ants-b1"], true).unwrap();
    let carry = |task: &str, approvals: BTreeMap<BoardPrefix, ScopeApproval>, decisions| MilestoneOp::CarryOver {
        milestone: m.clone(),
        tasks: vec![t(task)],
        to: Some(next.clone()),
        reason: "later".into(),
        approvals,
        candidate_decisions: decisions,
    };
    // To itself: refused.
    let mut itself = carry("ants-a1", BTreeMap::new(), BTreeMap::new());
    if let MilestoneOp::CarryOver { to, .. } = &mut itself {
        *to = Some(m.clone());
    }
    assert!(matches!(colony.ask(&human(), itself), Err(TaskRefusal::Invalid { .. })));
    // A blocker leaves only by the removal rules.
    let Err(TaskRefusal::Invalid { why }) = colony.ask(&human(), carry("ants-b1", BTreeMap::new(), BTreeMap::new()))
    else {
        panic!()
    };
    assert!(why.contains("blocker"), "{why}");

    colony.simple(&m, activate).unwrap();
    colony.simple(&m, freeze).unwrap();
    assert!(matches!(
        colony.ask(&ant("ganondorf"), carry("ants-a1", BTreeMap::new(), BTreeMap::new())),
        Err(TaskRefusal::ApprovalRequired { .. })
    ));
    let approval = || BTreeMap::from([(b("ants"), ScopeApproval { by: user("quang"), at: start() })]);
    colony.ask(&ant("ganondorf"), carry("ants-a1", approval(), BTreeMap::new())).unwrap();
    let MilestoneChange::CarriedOver { approvals, .. } = &colony.milestones[&m].1.last().unwrap().1.change else {
        panic!("the carryover is its last record")
    };
    assert_eq!(approvals[&b("ants")].by.as_str(), "quang", "the record keeps the approval");

    // With a pinned candidate, a decision naming it.
    colony.ask(&human(), candidate(&m, "ants", "0.17.0-rc.1", COMMIT)).unwrap();
    assert!(matches!(
        colony.ask(&ant("ganondorf"), carry("ants-a2", approval(), BTreeMap::new())),
        Err(TaskRefusal::DecisionRequired { .. })
    ));
    let decision = BTreeMap::from([(
        b("ants"),
        CandidateDecision {
            version: "0.17.0-rc.1".into(),
            commit: COMMIT.into(),
            by: user("ganondorf"),
            at: start(),
            reason: "rebuild without a2".into(),
        },
    )]);
    colony.ask(&ant("ganondorf"), carry("ants-a2", approval(), decision)).unwrap();
    assert!(colony.get(&m).boards[&b("ants")].candidate.as_ref().unwrap().invalidated.is_some());
    assert_eq!(colony.tasks[&t("ants-a2")].facts.state, TaskState::Open);
}
