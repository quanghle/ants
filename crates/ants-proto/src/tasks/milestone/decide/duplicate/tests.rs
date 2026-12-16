//! Closing a task as a duplicate: the original it resolves to, its dependents and open parents following the original
//! without a cycle or a task out of bounds, and its milestone's scope and blocker mark moving to the original or leaving
//! by the removal rules, with the original's board's authority, all planned before anything is stored.

use std::collections::BTreeSet;

use super::super::tests::{COMMIT, Colony, DIGEST, activate, ant, b, candidate, freeze, human, start, t, user};
use super::*;
use crate::tasks::milestone::removal::{CandidateDecision, ScopeApproval};
use crate::tasks::milestone::{MilestoneOp, NotReadyReason};
use crate::{TaskKind, TaskState};

impl DuplicateWorld for Colony {
    fn graph(&self) -> &TaskSet {
        &self.graph
    }

    fn can_read(&self, by: &Requester, board: &BoardPrefix) -> bool {
        matches!(by, Requester::Human(_)) || !self.hidden.contains(board)
    }
}

fn of(original: &str) -> CloseDuplicate {
    CloseDuplicate { duplicate_of: Some(t(original)), ..CloseDuplicate::default() }
}

fn colony_of(tasks: &[&str]) -> Colony {
    let kinds: Vec<_> = tasks.iter().map(|id| (*id, TaskKind::Task)).collect();
    Colony::new().with_tasks(&kinds)
}

impl Colony {
    /// Give `task` a dependency of `kind` on `on`, straight in the graph.
    fn dep(&mut self, task: &str, kind: DepKind, on: &str) {
        let mut found = self.graph.get(&t(task)).unwrap().clone();
        found.deps.push(Dependency { kind, on: t(on) });
        self.graph.insert(found);
    }

    fn close(&mut self, task: &str, state: TaskState, duplicate_of: Option<&str>) {
        let mut found = self.graph.get(&t(task)).unwrap().clone();
        found.state = state;
        found.duplicate_of = duplicate_of.map(t);
        self.graph.insert(found);
        self.set_state(task, state);
    }

    fn plan(&self, by: &Requester, duplicate: &str, terms: &CloseDuplicate) -> Result<DuplicatePlan, TaskRefusal> {
        plan_duplicate_close(&t(duplicate), "the same work", terms, by, self.at(), self)
    }

    /// Store `plan` as the keeper would: the close, every move, the milestone's change.
    fn apply(&mut self, by: &Requester, plan: &DuplicatePlan) {
        assert!(plan.reads_hold(self), "nothing changed since the plan");
        self.close(plan.duplicate.as_str(), TaskState::Done, Some(plan.original.as_str()));
        for (task, change) in &plan.moves {
            self.seq += 1;
            let event = TaskEvent {
                task: task.clone(),
                by: UserId::keeper(),
                at: self.at(),
                fence: None,
                request: None,
                change: change.clone(),
            };
            let mut after = Task::apply(self.graph.get(task), &event).unwrap();
            after.graph_seq = self.seq;
            self.graph.insert(after);
        }
        if let Some((m, change)) = &plan.milestone {
            self.record(m, by.id(), change.clone());
        }
    }

    fn deps(&self, task: &str) -> Vec<Dependency> {
        self.graph.get(&t(task)).unwrap().deps.clone()
    }
}

fn blocks(on: &str) -> Dependency {
    Dependency { kind: DepKind::Blocks, on: t(on) }
}

#[test]
fn an_original_is_never_the_duplicate_itself_and_a_chain_resolves_to_the_task_that_is_no_duplicate() {
    let mut colony = colony_of(&["ants-d", "ants-o", "ants-a", "ants-b", "ants-c"]);
    let refusal = colony.plan(&human(), "ants-d", &of("ants-d")).unwrap_err();
    assert!(refusal.to_string().contains("no duplicate of itself"), "{refusal}");

    // A chain of closed duplicates leads to its end.
    colony.close("ants-a", TaskState::Done, Some("ants-b"));
    colony.close("ants-b", TaskState::Done, Some("ants-o"));
    let plan = colony.plan(&human(), "ants-d", &of("ants-a")).unwrap();
    assert_eq!(plan.original, t("ants-o"));
    let TaskChange::Closed { duplicate, resolution, .. } = &plan.close else { panic!("a close") };
    assert_eq!((duplicate.duplicate_of.as_ref(), resolution), (Some(&t("ants-o")), &Resolution::Done));
    let read: BTreeSet<_> = plan.reads.tasks.keys().cloned().collect();
    assert_eq!(read, ["ants-a", "ants-b", "ants-o", "ants-d"].map(t).into(), "every link of the chain is read");

    // An original that is a duplicate of the task closing is a loop.
    colony.close("ants-c", TaskState::Done, Some("ants-d"));
    let refusal = colony.plan(&human(), "ants-d", &of("ants-c")).unwrap_err();
    assert!(refusal.to_string().contains("is a loop"), "{refusal}");
    // And so is a chain that comes back on itself.
    colony.close("ants-o", TaskState::Done, Some("ants-a"));
    let refusal = colony.plan(&human(), "ants-d", &of("ants-a")).unwrap_err();
    assert!(refusal.to_string().contains("loop"), "{refusal}");

    // A reopened task is no duplicate any more.
    let mut reopened = colony.graph.get(&t("ants-c")).unwrap().clone();
    reopened = Task::apply(
        Some(&reopened),
        &TaskEvent {
            task: t("ants-c"),
            by: user("quang"),
            at: start(),
            fence: None,
            request: None,
            change: TaskChange::Reopened { reason: None },
        },
    )
    .unwrap();
    assert_eq!(reopened.duplicate_of, None);
}

#[test]
fn dependents_and_open_parents_follow_the_original_each_once() {
    let mut colony = colony_of(&["ants-p", "ants-p.1", "ants-o", "ants-x", "ants-y", "ants-z", "ants-w"]);
    let d = "ants-p.1";
    // x is blocked by both, y relates to the original, z only by the duplicate, w closed, and the original itself.
    colony.dep("ants-x", DepKind::Blocks, d);
    colony.dep("ants-x", DepKind::Blocks, "ants-o");
    colony.dep("ants-y", DepKind::Related, "ants-o");
    colony.dep("ants-y", DepKind::Blocks, d);
    colony.dep("ants-z", DepKind::Blocks, d);
    colony.dep("ants-w", DepKind::Blocks, d);
    colony.close("ants-w", TaskState::Done, None);
    colony.dep("ants-o", DepKind::Blocks, d);

    let plan = colony.plan(&human(), d, &of("ants-o")).unwrap();
    assert!(plan.milestone.is_none(), "in no milestone");
    colony.apply(&human(), &plan);

    assert_eq!(colony.deps("ants-x"), vec![blocks("ants-o")], "a shared dependent is blocked once");
    assert_eq!(colony.deps("ants-y"), vec![blocks("ants-o")], "a related dependency becomes blocks");
    assert_eq!(colony.deps("ants-z"), vec![blocks("ants-o")]);
    assert_eq!(colony.deps("ants-w"), vec![blocks("ants-o")], "a closed dependent follows too");
    assert!(colony.deps("ants-o").is_empty(), "the original is blocked by no duplicate of itself");
    assert_eq!(colony.deps("ants-p"), vec![blocks("ants-o")], "the parent waits for the original");
    let why = colony.graph.why(colony.graph.get(&t("ants-p")).unwrap(), start());
    assert!(why.iter().any(|r| matches!(r, crate::NotReady::BlockedBy { task, .. } if task == &t("ants-o"))));

    // The plan read every task it moved: a later move of one invalidates it.
    let mut colony2 = colony_with_shared_dependent();
    let plan = colony2.plan(&human(), "ants-d", &of("ants-o")).unwrap();
    assert!(plan.reads.tasks.contains_key(&t("ants-x")));
    let mut x = colony2.graph.get(&t("ants-x")).unwrap().clone();
    x.graph_seq = 99;
    colony2.graph.insert(x);
    assert!(!plan.reads_hold(&colony2));
}

#[test]
fn a_parent_blocked_by_its_own_child_duplicate_is_moved_once() {
    let mut colony = colony_of(&["ants-p", "ants-p.1", "ants-o"]);
    colony.dep("ants-p", DepKind::Blocks, "ants-p.1");
    let plan = colony.plan(&human(), "ants-p.1", &of("ants-o")).unwrap();
    assert_eq!(plan.moves.len(), 1, "{:?}", plan.moves);
    colony.apply(&human(), &plan);
    assert_eq!(colony.deps("ants-p"), vec![blocks("ants-o")]);
}

#[test]
fn a_plan_no_longer_holds_once_the_duplicate_changes_milestone() {
    let mut colony = colony_of(&["ants-d", "ants-o", "ants-e"]);
    let m = colony.create(&human(), "ants", None).unwrap();
    let plan = colony.plan(&human(), "ants-d", &of("ants-o")).unwrap();
    assert_eq!((plan.reads.duplicate_milestone.as_ref(), plan.milestone.as_ref()), (None, None));
    // Scoped in as a must-have between plan and apply: the plan would lose the mark.
    colony.scope(&human(), &m, &["ants-d"], true).unwrap();
    assert!(!plan.reads_hold(&colony));
    let plan = colony.plan(&human(), "ants-d", &of("ants-o")).unwrap();
    assert_eq!(plan.reads.duplicate_milestone, Some(m.clone()));
    assert!(plan.reads_hold(&colony));
    // Any later record of its milestone, a carryover elsewhere included, likewise.
    colony.scope(&human(), &m, &["ants-e"], false).unwrap();
    assert!(!plan.reads_hold(&colony));
}

fn colony_with_shared_dependent() -> Colony {
    let mut colony = colony_of(&["ants-d", "ants-o", "ants-x"]);
    colony.dep("ants-x", DepKind::Blocks, "ants-d");
    colony
}

#[test]
fn a_move_closing_a_cycle_or_breaking_a_bound_is_refused_and_nothing_is_planned() {
    // x waits for the duplicate, the original for x: moving x onto the original is a cycle.
    let mut colony = colony_of(&["ants-d", "ants-o", "ants-x"]);
    colony.dep("ants-x", DepKind::Blocks, "ants-d");
    colony.dep("ants-o", DepKind::Blocks, "ants-x");
    let before = colony.graph.clone();
    let Err(TaskRefusal::Cycle { path }) = colony.plan(&human(), "ants-d", &of("ants-o")) else { panic!("a cycle") };
    assert!(path.contains(&t("ants-x")) && path.contains(&t("ants-o")), "{path:?}");
    assert_eq!(colony.graph.tasks().collect::<Vec<_>>(), before.tasks().collect::<Vec<_>>(), "nothing changed");

    // The original is the dependent's parent: it waits for the dependent already.
    let mut colony = colony_of(&["ants-d", "ants-o", "ants-x"]);
    colony.dep("ants-x", DepKind::ParentChild, "ants-o");
    colony.dep("ants-x", DepKind::Blocks, "ants-d");
    assert!(matches!(colony.plan(&human(), "ants-d", &of("ants-o")), Err(TaskRefusal::Cycle { .. })));
    // An ancestor through dotted ids, likewise.
    let mut colony = colony_of(&["ants-d", "ants-o", "ants-o.1", "ants-o.1.1"]);
    colony.dep("ants-o.1.1", DepKind::Blocks, "ants-d");
    assert!(matches!(colony.plan(&human(), "ants-d", &of("ants-o")), Err(TaskRefusal::Cycle { .. })));

    // The duplicate's parent waiting for the original, which waits for the parent.
    let mut colony = colony_of(&["ants-p", "ants-p.1", "ants-o"]);
    colony.dep("ants-o", DepKind::Blocks, "ants-p");
    assert!(matches!(colony.plan(&human(), "ants-p.1", &of("ants-o")), Err(TaskRefusal::Cycle { .. })));

    // A duplicate with open children resolves them first.
    let colony = colony_of(&["ants-p", "ants-p.1", "ants-o"]);
    let refusal = colony.plan(&human(), "ants-p", &of("ants-o")).unwrap_err();
    assert!(refusal.to_string().contains("open children"), "{refusal}");

    // A parent at the bound of its dependencies takes no more.
    let mut colony = colony_of(&["ants-p", "ants-p.1", "ants-o"]);
    for n in 0..crate::MAX_TASK_DEPS {
        colony.dep("ants-p", DepKind::Related, &format!("ants-r{n}"));
    }
    let refusal = colony.plan(&human(), "ants-p.1", &of("ants-o")).unwrap_err();
    assert!(refusal.to_string().contains("at most"), "{refusal}");
}

#[test]
fn a_refusal_names_no_task_of_a_board_the_one_closing_does_not_read() {
    let mut colony = colony_of(&["ants-d", "ants-o", "web-x"]);
    colony.dep("web-x", DepKind::Blocks, "ants-d");
    colony.dep("ants-o", DepKind::Blocks, "web-x");
    colony.hidden.insert(b("web"));
    let refusal = colony.plan(&ant("ganondorf"), "ants-d", &of("ants-o")).unwrap_err();
    let text = refusal.to_string();
    assert!(!text.contains("web-x") && text.contains("not readable"), "{text}");
    assert!(matches!(colony.plan(&human(), "ants-d", &of("ants-o")), Err(TaskRefusal::Cycle { .. })));

    let refusal = colony.plan(&ant("ganondorf"), "ants-d", &of("web-missing")).unwrap_err();
    assert!(!refusal.to_string().contains("web-missing"), "{refusal}");
}

#[test]
fn an_original_from_a_participating_board_takes_the_duplicates_place_and_mark_by_its_boards_act() {
    let mut colony = colony_of(&["ants-d", "ants-e", "hub-o", "hub-p"]);
    let m = colony.create(&human(), "ants", None).unwrap();
    colony.join(&m, "hub", None);
    colony.scope(&human(), &m, &["ants-d"], true).unwrap();
    colony.scope(&human(), &m, &["ants-e"], false).unwrap();
    colony.simple(&m, activate).unwrap();

    // Bringing hub-o into the milestone is an act for hub, which ants' lead does not do.
    let refusal = colony.plan(&ant("ganondorf"), "ants-d", &of("hub-o")).unwrap_err();
    let TaskRefusal::NotAllowed { what, .. } = &refusal else { panic!("{refusal:?}") };
    assert!(what.contains("only one who acts for board hub") && what.contains("remove ants-d"), "{what}");
    // Removal terms do not belong to such a close.
    let mut with_terms = of("hub-o");
    with_terms.removal_preview_digest = Some(DIGEST.into());
    assert!(matches!(colony.plan(&ant("hubby"), "ants-d", &with_terms), Err(TaskRefusal::Invalid { .. })));

    let plan = colony.plan(&ant("hubby"), "ants-d", &of("hub-o")).unwrap();
    assert_eq!(plan.reads.original_milestone, None);
    colony.apply(&ant("hubby"), &plan);
    let ms = colony.get(&m).clone();
    assert!(!ms.scope.contains_key(&t("ants-d")));
    assert!(ms.scope[&t("hub-o")].is_blocker, "the must-have is not lost");
    let resolved = &ms.duplicates[&t("ants-d")];
    assert!(resolved.was_blocker && resolved.original_joined && resolved.original == t("hub-o"));
    assert!(ms.in_original(&t("ants-d")), "the original commitment stays");
    assert!(!ms.in_original(&t("hub-o")));
    // Counted once, on the original's board.
    let facts = |task: &TaskId| colony.task(task).unwrap().facts;
    assert_eq!(ms.scope_on(&b("ants")).count(), 1);
    assert_eq!(ms.scope_on(&b("hub")).count(), 1);
    assert_eq!(ms.not_ready_reasons(&b("hub"), &facts), vec![NotReadyReason::BlockerOpen { count: 1 }]);
    assert!(ms.not_ready_reasons(&b("ants"), &facts).is_empty());
    assert_eq!(colony.replayed(&m).0, ms, "replay gives the same milestone");

    // An original in the milestone already is counted once and takes the mark, by its board's act alone.
    colony.scope(&human(), &m, &["hub-p"], false).unwrap();
    colony
        .ask(
            &human(),
            MilestoneOp::SetBlocker { milestone: m.clone(), task: t("ants-e"), blocker: true, reason: "must".into() },
        )
        .unwrap();
    colony
        .ask(&human(), MilestoneOp::GrantException { milestone: m.clone(), task: t("ants-e"), reason: "late".into() })
        .unwrap();
    let refusal = colony.plan(&ant("ganondorf"), "ants-e", &of("hub-p")).unwrap_err();
    assert!(matches!(refusal, TaskRefusal::NotAllowed { .. }), "{refusal:?}");
    let plan = colony.plan(&human(), "ants-e", &of("hub-p")).unwrap();
    assert_eq!(plan.reads.original_milestone, Some(m.clone()));
    colony.apply(&human(), &plan);
    let ms = colony.get(&m).clone();
    assert!(ms.scope[&t("hub-p")].is_blocker && !ms.duplicates[&t("ants-e")].original_joined);
    assert!(ms.exceptions.is_empty(), "a duplicate's freeze exception is dropped, not carried to the original");
    assert_eq!(ms.scope.len(), 2);
    assert_eq!(colony.replayed(&m).0, ms);
}

#[test]
fn a_duplicate_moving_no_mark_needs_no_act_for_the_originals_board_and_a_review_takes_no_place() {
    let mut colony = Colony::new().with_tasks(&[
        ("ants-d", TaskKind::Task),
        ("ants-f", TaskKind::Task),
        ("hub-o", TaskKind::Task),
        ("hub-r", TaskKind::Review),
    ]);
    let m = colony.create(&human(), "ants", None).unwrap();
    colony.join(&m, "hub", None);
    colony.scope(&human(), &m, &["ants-d", "ants-f", "hub-o"], false).unwrap();
    let plan = colony.plan(&ant("ganondorf"), "ants-d", &of("hub-o")).unwrap();
    assert_eq!(
        plan.milestone,
        Some((m.clone(), MilestoneChange::DuplicateResolved { duplicate: t("ants-d"), original: t("hub-o") }))
    );
    // A review is created by the keeper only: made one here in the graph.
    let mut review = colony.graph.get(&t("hub-o")).unwrap().clone();
    review.id = t("hub-r");
    review.kind = TaskKind::Review;
    colony.graph.insert(review);
    let refusal = colony.plan(&human(), "ants-f", &of("hub-r")).unwrap_err();
    assert!(refusal.to_string().contains("follows its task's milestone"), "{refusal}");
}

#[test]
fn an_original_elsewhere_leaves_the_duplicate_to_the_removal_rules_with_their_approval_after_the_freeze() {
    let mut colony = colony_of(&["ants-d", "ants-e", "ants-g", "hub-o", "web-o"]);
    let m = colony.create(&human(), "ants", Some("0.17.0")).unwrap();
    let other = colony.create(&human(), "ants", None).unwrap();
    colony.join(&other, "hub", None);
    colony.scope(&human(), &other, &["hub-o"], false).unwrap();
    colony.scope(&human(), &m, &["ants-d", "ants-e", "ants-g"], true).unwrap();
    colony.simple(&m, activate).unwrap();

    // The original is in another milestone: a removal preview first.
    assert!(matches!(
        colony.plan(&ant("ganondorf"), "ants-d", &of("hub-o")),
        Err(TaskRefusal::RemovalPreviewRequired { .. })
    ));
    let mut terms = of("hub-o");
    terms.removal_preview_digest = Some(DIGEST.into());
    terms.removal_action = Some(RemovalAction::CreateRevertTasks);
    assert!(matches!(colony.plan(&ant("ganondorf"), "ants-d", &terms), Err(TaskRefusal::Invalid { .. })));
    terms.removal_action = None;
    let plan = colony.plan(&ant("ganondorf"), "ants-d", &terms).unwrap();
    assert!(plan.reads.milestones.contains_key(&other), "the original's milestone is read too");
    colony.apply(&ant("ganondorf"), &plan);
    let ms = colony.get(&m).clone();
    let record = ms.removals.last().unwrap();
    assert_eq!(record.kind, RemovalKind::DuplicateClose { duplicate_of: t("hub-o") });
    assert!(record.was_blocker, "the blocker's mark leaves with it");
    assert!(ms.exposure(&t("ants-d"), None).is_some(), "its exposure is tracked with no pull request");
    assert!(!colony.get(&other).scope[&t("hub-o")].is_blocker, "the original stays where it is");
    assert_eq!(colony.replayed(&m).0, ms);

    // After the freeze, with the board's approval, and on a pinned candidate a decision naming it.
    colony.simple(&m, freeze).unwrap();
    let mut terms = of("web-o");
    terms.removal_preview_digest = Some(DIGEST.into());
    assert!(matches!(colony.plan(&ant("ganondorf"), "ants-e", &terms), Err(TaskRefusal::ApprovalRequired { .. })));
    terms.approval = Some(ScopeApproval { by: user("quang"), at: start() });
    let plan = colony.plan(&ant("ganondorf"), "ants-e", &terms).unwrap();
    colony.apply(&ant("ganondorf"), &plan);
    assert_eq!(colony.get(&m).removals.last().unwrap().approval.as_ref().map(|a| a.by.as_str()), Some("quang"));

    colony.ask(&human(), candidate(&m, "ants", "0.17.0-rc.1", COMMIT)).unwrap();
    assert!(matches!(colony.plan(&ant("ganondorf"), "ants-g", &terms), Err(TaskRefusal::DecisionRequired { .. })));
    terms.candidate_decision = Some(CandidateDecision {
        version: "0.17.0-rc.1".into(),
        commit: COMMIT.into(),
        by: user("ganondorf"),
        at: start(),
        reason: "void rc.1".into(),
    });
    let plan = colony.plan(&ant("ganondorf"), "ants-g", &terms).unwrap();
    colony.apply(&ant("ganondorf"), &plan);
    let ms = colony.get(&m).clone();
    assert!(ms.boards[&b("ants")].candidate.as_ref().unwrap().invalidated.is_some());
    assert!(ms.scope.is_empty() && ms.in_original(&t("ants-g")), "the original commitment stays");
    assert_eq!(colony.replayed(&m).0, ms);

    // A task in no milestone takes no removal terms.
    let colony = colony_of(&["ants-n", "ants-o"]);
    let mut terms = of("ants-o");
    terms.request_exclusion = true;
    assert!(matches!(colony.plan(&human(), "ants-n", &terms), Err(TaskRefusal::Invalid { .. })));
}
