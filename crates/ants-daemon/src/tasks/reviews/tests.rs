//! Review tasks as a board's policy names them: one child per rule at the parent's priority, a named reviewer or the
//! team's ant with the fewest open reviews other than the author and the other reviewers, a later wait asking each
//! again, the pull request under review kept current on open reviews and the verdict asked for there, a closed parent
//! closing its open reviews as not made, a wait refused without a policy, and how the wait stands as its reviews close
//! with their verdicts or not made.

use ants_proto::{Link, Machine, ReviewRule, ReviewVerdict, TaskEvent, TaskState, Team, ThreadId, WaitSpec};
use ants_test_support::user as p;

use super::*;

fn at(minute: i64) -> DateTime<Utc> {
    "2026-12-01T12:00:00Z".parse::<DateTime<Utc>>().unwrap() + chrono::TimeDelta::minutes(minute)
}

/// backend (lead dev-a): dev-a, dev-b, dev-c.
fn directory() -> TeamDirectory {
    let mut directory = TeamDirectory::default();
    let mut backend = Team::new(p("backend"), p("dev-a"), p("alice"));
    backend.members.extend([p("dev-b"), p("dev-c")]);
    directory.create(backend, None).unwrap();
    directory
}

fn board(reviews: Vec<ReviewRule>) -> Board {
    Board {
        prefix: "sq".parse().unwrap(),
        title: "Squid".to_owned(),
        description: None,
        team: p("backend"),
        owner: p("alice"),
        created_by: p("alice"),
        created_at: at(0),
        paused: None,
        reviews,
        channel: None,
    }
}

fn rule(aspect: &str, by: Assignee) -> ReviewRule {
    ReviewRule { aspect: aspect.to_owned(), by, alternate: None }
}

fn apply(task: Option<&Task>, id: &str, by: &str, minute: i64, fence: Option<u64>, change: TaskChange) -> Task {
    let event = TaskEvent { task: id.parse().unwrap(), by: p(by), at: at(minute), fence, request: None, change };
    Task::apply(task, &event).unwrap()
}

/// Task sq-a by dev-b, started by dev-b (fence 5) and waiting on review of `head` since minute `minute`.
fn waiting(head: Option<&str>, minute: i64) -> Task {
    let draft = TaskDraft { assignee: Some(Assignee::Ant { ant: p("dev-b") }), ..TaskDraft::new("Port tabs", 1) };
    let task = apply(None, "sq-a", "dev-b", 0, None, TaskChange::Created { draft });
    let thread: ThreadId = "019a7d2c-0000-7000-8000-000000000001".parse().unwrap();
    let machine: Machine = "m1".parse().unwrap();
    let mut task = apply(
        Some(&task),
        "sq-a",
        "dev-b",
        1,
        None,
        TaskChange::AttemptStarted {
            ant: p("dev-b"),
            thread,
            machine,
            trails: Default::default(),
            channel: None,
            focus_seq: None,
        },
    );
    task.attempt.as_mut().unwrap().fence = 5;
    let wait = WaitSpec { review_target: None, kind: WaitKind::Review, on: head.map(str::to_owned), deadline: at(600) };
    apply(Some(&task), "sq-a", "dev-b", minute, Some(5), TaskChange::WaitSet { wait })
}

/// Take every follow-up of `task` into `set`, as the keeper appends them: the changes made.
fn settle(set: &mut TaskSet, board: &Board, task: &TaskId) -> Vec<FollowUp> {
    let mut made = Vec::new();
    while let Some(next) = {
        let last = set.tasks().filter(|t| t.id.parent().as_ref() == Some(task)).count();
        let task = set.get(task).unwrap();
        let plan =
            review_wait(task).map(|wait| Round::plan(set, board, &directory(), task, wait.on.clone(), None).unwrap());
        let pull = crate::tasks::waits::checker::pull_request::waited_on(task, None);
        follow_up(set, board, task, u32::try_from(last).unwrap(), plan.as_ref(), pull)
    } {
        let prev = set.get(&next.task).cloned();
        let changed = apply(prev.as_ref(), next.task.as_str(), next.by.as_str(), 30, None, next.change.clone());
        set.insert(changed);
        made.push(next);
        assert!(made.len() < 10, "follow-ups end");
    }
    made
}

#[test]
fn a_wait_on_review_gets_a_review_per_rule_assigned_by_the_policy() {
    let board = board(vec![
        rule("architecture", Assignee::Ant { ant: p("dev-a") }),
        rule("code", Assignee::Team { team: p("backend") }),
    ]);
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    let a: TaskId = "sq-a".parse().unwrap();
    let made = settle(&mut set, &board, &a);
    assert_eq!(made.len(), 2);
    let arch = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!((arch.kind, arch.priority, arch.created_by.as_str()), (TaskKind::Review, 1, "dev-b"));
    assert_eq!(arch.assignee, Some(Assignee::Ant { ant: p("dev-a") }));
    let of = arch.review.as_ref().unwrap();
    assert_eq!((of.aspect.as_str(), of.head.as_deref(), of.round), ("architecture", Some("aaa1111"), at(2)));
    let code = set.get(&"sq-a.2".parse().unwrap()).unwrap();
    assert_eq!(code.assignee, Some(Assignee::Ant { ant: p("dev-c") }), "neither the author nor the other reviewer");
    assert!(code.title.starts_with("Review code of sq-a: Port tabs"), "{}", code.title);

    let open: Vec<Task> = set.tasks().filter(|t| t.id.is_under(&a) && t.id != a).cloned().collect();
    assert_eq!(verdict(&a, &open, at(2), &board.reviews), None, "both open");
    let close = |task: &Task, by: &str, minute, resolution, reason: &str, verdict| {
        let change = TaskChange::closed(resolution, reason.to_owned(), verdict);
        apply(Some(task), task.id.as_str(), by, minute, None, change)
    };
    let approved = close(&open[0], "dev-a", 40, Resolution::Done, "fine", Some(ReviewVerdict::Approve));
    assert_eq!(verdict(&a, &[approved.clone(), open[1].clone()], at(2), &board.reviews), None, "one still open");
    let changes = close(&open[1], "dev-c", 41, Resolution::Done, "rename it", Some(ReviewVerdict::Changes));
    let told = verdict(&a, &[open[0].clone(), changes.clone()], at(2), &board.reviews).unwrap();
    assert!(told.contains("sq-a.1 architecture by dev-a: still open"), "changes asked fire the wait: {told}");
    assert!(told.contains("sq-a.2 code by dev-c: changes asked: rename it"), "{told}");
    let both = [approved.clone(), changes];
    assert!(
        verdict(&a, &both, at(2), &board.reviews).unwrap().contains("sq-a.1 architecture by dev-a: approved: fine")
    );
    assert_eq!(verdict(&a, &both, at(3), &board.reviews), None, "reviews of another wait answer none of this one");

    let not_made = close(&open[1], "dev-c", 41, Resolution::Failed, "the pull request is gone", None);
    let told = verdict(&a, &[open[0].clone(), not_made], at(2), &board.reviews).unwrap();
    assert!(
        told.contains("sq-a.2 code by dev-c: not made: the pull request is gone"),
        "a review not made fires the wait: {told}"
    );
    let approvals = close(&open[1], "dev-c", 41, Resolution::Done, "good", Some(ReviewVerdict::Approve));
    assert_eq!(
        verdict(&a, &[open[0].clone(), approvals.clone()], at(2), &board.reviews),
        None,
        "an approval waits for the others"
    );
    assert!(verdict(&a, &[approved, approvals], at(2), &board.reviews).is_some(), "all approved");
}

#[test]
fn a_team_prefers_a_standing_peer_and_keeps_eligible_current_children() {
    let h1 = "1111111111111111111111111111111111111111";
    let h2 = "2222222222222222222222222222222222222222";
    let board = board(vec![rule("code", Assignee::Team { team: p("backend") })]);
    let task = waiting(Some(h1), 2);
    let mut set = TaskSet::new([task.clone()]);
    let child = settle(&mut set, &board, &task.id).remove(0);
    assert_eq!(set.get(&child.task).unwrap().assignee, Some(Assignee::Ant { ant: p("dev-a") }));
    let mut current = waiting(Some(h2), 50);
    current.wait.as_mut().unwrap().fence = 5;
    set.insert(current.clone());
    let directory = directory();
    let disabled = BTreeSet::new();
    let reviewers = Reviewers::new(&directory, &disabled).with_standing(BTreeSet::from([p("dev-c")]));
    let plan = Round::planned(&set, &board, &current, Some(h2.into()), None, None, &reviewers).0;
    assert_eq!(plan.assignees[0], Some(Assignee::Ant { ant: p("dev-c") }));
    let reviewers = Reviewers::new(&directory, &disabled).with_standing(BTreeSet::from([p("dev-a")]));
    let plan = Round::planned(&set, &board, &current, Some(h2.into()), None, None, &reviewers).0;
    assert_eq!(plan.assignees[0], Some(Assignee::Ant { ant: p("dev-a") }));
    let mut at_head = set.get(&child.task).unwrap().clone();
    at_head.review.as_mut().unwrap().head = Some(h2.into());
    set.insert(at_head);
    let plan = Round::planned(
        &set,
        &board,
        &current,
        Some(h2.into()),
        None,
        None,
        &Reviewers::new(&directory, &disabled).with_standing(BTreeSet::from([p("dev-c")])),
    )
    .0;
    assert_eq!(plan.assignees[0], Some(Assignee::Ant { ant: p("dev-a") }));
}

#[test]
fn a_new_head_asks_each_review_again_and_reopens_those_closed() {
    let board = board(vec![rule("code", Assignee::Team { team: p("backend") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    settle(&mut set, &board, &a);
    let id: TaskId = "sq-a.1".parse().unwrap();
    let changes = TaskChange::closed(Resolution::Done, "rename", Some(ReviewVerdict::Changes));
    set.insert(apply(set.get(&id), "sq-a.1", "dev-a", 40, None, changes));

    let mut again = waiting(Some("bbb2222"), 50);
    again.wait.as_mut().unwrap().fence = 5;
    set.insert(again);
    let made = settle(&mut set, &board, &a);
    assert_eq!(made.len(), 1, "the review is asked again, no second one made");
    assert!(matches!(made[0].change, TaskChange::ReviewAsked { .. }));
    let review = set.get(&id).unwrap();
    assert_eq!(review.state, TaskState::Open);
    assert_eq!(review.review.as_ref().unwrap().round, at(50));
    assert!(settle(&mut set, &board, &a).is_empty(), "asked once per wait");
}

#[test]
fn a_failed_old_head_is_not_reused_or_a_failed_current_head() {
    let board = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    settle(&mut set, &board, &a);
    let id: TaskId = "sq-a.1".parse().unwrap();
    let failed = TaskChange::closed(Resolution::Failed, "not made", None);
    set.insert(apply(set.get(&id), "sq-a.1", "dev-a", 40, None, failed));
    let task = set.get(&a).unwrap();
    assert!(failed_for(&set, &board, task, Some("aaa1111"), None).is_some());
    set.insert(waiting(Some("bbb2222"), 50));
    let task = set.get(&a).unwrap();
    assert!(failed_for(&set, &board, task, Some("bbb2222"), None).is_none());
    let plan = Round::plan(&set, &board, &directory(), task, Some("bbb2222".into()), None).unwrap();
    let next =
        automatic(&set, &board, task, &plan, ("https://dev.example/acme/nav/pulls/951", at(50), &["code".into()]))
            .unwrap();
    assert_eq!(next.task, "sq-a.2".parse::<TaskId>().unwrap());
    assert!(matches!(next.change, TaskChange::Created { .. }));
    assert_eq!(set.get(&id).unwrap().state, TaskState::Failed);
}

#[test]
fn a_round_prefers_the_matching_head_over_an_older_child_of_the_same_aspect() {
    let board = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    settle(&mut set, &board, &a);
    let first: TaskId = "sq-a.1".parse().unwrap();
    let old = apply(
        set.get(&first),
        "sq-a.1",
        "dev-a",
        40,
        None,
        TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve)),
    );
    set.insert(old);
    let task = set.get(&a).unwrap();
    let plan = Round::plan(&set, &board, &directory(), task, Some("bbb2222".into()), None).unwrap();
    let id = "sq-a.2".parse::<TaskId>().unwrap();
    let of = ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some("bbb2222".into()),
        pull_request: Some("https://dev.example/acme/nav/pulls/951".into()),
        round: at(50),
    };
    let change = TaskChange::Created { draft: draft(task, &board.reviews[0], of, Assignee::Ant { ant: p("dev-a") }) };
    set.insert(apply(None, id.as_str(), "dev-b", 50, None, change));
    let current = set.get(&id).unwrap().clone();
    assert!(
        automatic(
            &set,
            &board,
            set.get(&a).unwrap(),
            &plan,
            ("https://dev.example/acme/nav/pulls/951", at(50), &["code".into()]),
        )
        .is_none()
    );
    assert_eq!(set.get(&first).unwrap().review.as_ref().unwrap().head.as_deref(), Some("aaa1111"));
    assert_eq!(current.review.as_ref().unwrap().head.as_deref(), Some("bbb2222"));
}

#[test]
fn the_same_pull_page_and_hash_do_not_relink_an_open_review() {
    let page = "https://hub.example/quang/ants/pulls/443";
    let hash = "https://hub.example/quang/ants#443";
    assert!(same_target(page, hash));
    assert!(!same_target(page, "https://hub.example/quang/ants#444"));
    let board = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    settle(&mut set, &board, &a);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    let mut review = review.clone();
    review.review.as_mut().unwrap().pull_request = Some(page.to_owned());
    assert!(
        renew(&review, &Assignee::Ant { ant: p("dev-a") }, at(2), Some(&"AAA1111".into()), Some(&hash.to_owned()))
            .is_none()
    );
}

/// The link of the pull request `url` as the task's result.
fn pull(url: &str) -> TaskChange {
    TaskChange::Linked { link: Link::PullRequest { url: url.to_owned(), number: None, merged: None } }
}

#[test]
fn a_review_names_the_pull_request_linked_before_the_wait() {
    let board = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let url = "https://dev.example/acme/nav/pulls/951";
    let mut set = TaskSet::new([apply(Some(&waiting(Some("aaa1111"), 2)), "sq-a", "dev-b", 3, None, pull(url))]);
    settle(&mut set, &board, &a);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!(review.review.as_ref().unwrap().pull_request.as_deref(), Some(url));
    assert!(!review.body.contains("aaa1111") && !review.body.contains(url), "the body copies neither: {}", review.body);
    let posted = "The verdict posted first, as the reviewer's own account, on the pull request under review that `task \
                  show` of this review names";
    assert!(review.acceptance.starts_with(posted), "{}", review.acceptance);
}

#[test]
fn a_pull_request_linked_after_the_wait_reaches_the_open_reviews_in_their_round() {
    let board = board(vec![
        rule("architecture", Assignee::Ant { ant: p("dev-a") }),
        rule("code", Assignee::Ant { ant: p("dev-c") }),
    ]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    settle(&mut set, &board, &a);
    let arch: TaskId = "sq-a.1".parse().unwrap();
    assert_eq!(set.get(&arch).unwrap().review.as_ref().unwrap().pull_request, None, "none linked yet");
    let approve = TaskChange::closed(Resolution::Done, "fine", Some(ReviewVerdict::Approve));
    set.insert(apply(set.get(&arch), "sq-a.1", "dev-a", 20, None, approve));

    let url = "https://dev.example/acme/nav/pulls/951";
    set.insert(apply(set.get(&a), "sq-a", "dev-b", 30, None, pull(url)));
    let made = settle(&mut set, &board, &a);
    assert_eq!(
        made.len(),
        2,
        "the open review learns it and the closed standalone aspect gets a linked review: {made:?}"
    );
    assert!(matches!(made[0].change, TaskChange::Created { .. }));
    assert_eq!(made[0].task, "sq-a.3".parse::<TaskId>().unwrap());
    assert_eq!(made[1].task, "sq-a.2".parse::<TaskId>().unwrap());
    let code = set.get(&"sq-a.2".parse().unwrap()).unwrap();
    let of = code.review.as_ref().unwrap();
    assert_eq!((of.pull_request.as_deref(), of.head.as_deref(), of.round), (Some(url), Some("aaa1111"), at(2)));
    assert_eq!(code.state, TaskState::Open);
    let approved = set.get(&arch).unwrap();
    assert_eq!((approved.state, approved.review.as_ref().unwrap().pull_request.as_ref()), (TaskState::Done, None));
    assert!(settle(&mut set, &board, &a).is_empty(), "told once");

    let mut waits_on_nothing = set.get(&a).unwrap().clone();
    waits_on_nothing.wait = None;
    set.insert(apply(
        Some(&waits_on_nothing),
        "sq-a",
        "dev-b",
        40,
        None,
        pull("https://dev.example/acme/nav/pulls/952"),
    ));
    let made = settle(&mut set, &board, &a);
    assert_eq!(made.len(), 2, "both open linked reviews move to the new result: {made:?}");
    assert!(made.iter().any(|next| next.task == "sq-a.2".parse::<TaskId>().unwrap()));
    assert!(made.iter().any(|next| next.task == "sq-a.3".parse::<TaskId>().unwrap()));
    for id in ["sq-a.2", "sq-a.3"] {
        let child = set.get(&id.parse().unwrap()).unwrap();
        assert_eq!(
            child.review.as_ref().unwrap().pull_request.as_deref(),
            Some("https://dev.example/acme/nav/pulls/952")
        );
    }
    assert_eq!(set.get(&arch).unwrap().verdict, Some(ReviewVerdict::Approve));
    assert!(set.get(&arch).unwrap().review.as_ref().unwrap().pull_request.is_none());
    assert!(settle(&mut set, &board, &a).is_empty());
}

#[test]
fn a_closed_task_closes_its_open_reviews() {
    let board = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(None, 2)]);
    settle(&mut set, &board, &a);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!(review.assignee, Some(Assignee::Ant { ant: p("dev-a") }));

    let link = TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() };
    let linked = apply(set.get(&a), "sq-a", "dev-b", 59, Some(5), link);
    let close = TaskChange::closed(Resolution::Done, "merged", None);
    set.insert(apply(Some(&linked), "sq-a", "dev-b", 60, Some(5), close));
    let made = settle(&mut set, &board, &a);
    assert_eq!(made.len(), 1);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!((review.state, review.verdict), (TaskState::Failed, None), "not made, with nothing left to review");
    assert!(review.reason.as_deref().is_some_and(|r| r.starts_with("not made")), "{:?}", review.reason);
}

#[test]
fn a_wait_on_review_needs_a_policy_and_a_task_that_is_no_review() {
    let task = waiting(None, 2);
    assert!(check_wait(&board(Vec::new()), &task).unwrap_err().to_string().contains("--review ASPECT=WHO"));
    let policy = board(vec![rule("code", Assignee::Human { human: p("alice") })]);
    assert!(check_wait(&policy, &task).is_ok());
    let review = Task { kind: TaskKind::Review, ..task };
    assert!(check_wait(&policy, &review).is_err());
}

#[test]
fn named_alternate_is_reserved_before_team_selection() {
    let mut dir = directory();
    let mut team = Team::new(p("solid-squid"), p("zelda"), p("alice"));
    team.members.extend([p("impa"), p("daruk"), p("other-peer")]);
    dir.create(team, None).unwrap();
    let policy = board(vec![
        rule("code", Assignee::Team { team: p("solid-squid") }),
        ReviewRule {
            aspect: "architecture".into(),
            by: Assignee::Ant { ant: p("impa") },
            alternate: Some(Assignee::Ant { ant: p("zelda") }),
        },
    ]);
    let task = waiting(None, 2);
    let set = TaskSet::new([task.clone()]);
    let selected = |author: Option<&str>, last_pusher| {
        let pull = ReviewHead { head: "aaa1111".into(), author: author.map(p), last_pusher: Some(p(last_pusher)) };
        Round::plan(&set, &policy, &dir, &task, None, Some(&pull))
    };
    let round = selected(Some("impa"), "daruk").unwrap();
    assert_eq!(
        round.assignees,
        [Some(Assignee::Ant { ant: p("other-peer") }), Some(Assignee::Ant { ant: p("zelda") })]
    );
    let round = selected(Some("zelda"), "daruk").unwrap();
    assert_eq!(round.assignees, [Some(Assignee::Ant { ant: p("other-peer") }), Some(Assignee::Ant { ant: p("impa") })]);
    let reason = selected(Some("impa"), "zelda").err().unwrap().to_string();
    assert!(reason.contains("no distinct eligible reviewer for architecture"), "{reason}");
    assert!(reason.contains("Ask the lead of sq to set a named alternate"), "{reason}");
    for forge_author in [Some("other-peer"), None] {
        let reason = selected(forge_author, "impa").err().unwrap().to_string();
        assert!(reason.contains("no distinct eligible reviewer for architecture"), "{reason}");
        assert!(reason.contains("last pusher") && reason.contains("correct the primary reviewer"), "{reason}");
    }
}

#[test]
fn a_named_self_review_or_duplicate_has_no_round() {
    let task = waiting(None, 2);
    let set = TaskSet::new([task.clone()]);
    let named = |aspect, name| rule(aspect, Assignee::Ant { ant: p(name) });
    for policy in [board(vec![named("code", "dev-b")]), board(vec![named("docs", "dev-a"), named("code", "dev-a")])] {
        assert!(Round::plan(&set, &policy, &directory(), &task, None, None).is_err());
    }
}

#[test]
fn a_covered_team_reviewer_is_reserved_before_a_new_named_aspect_in_either_rule_order() {
    let task = waiting(None, 2);
    let a: TaskId = "sq-a".parse().unwrap();
    let code = rule("code", Assignee::Team { team: p("backend") });
    let design = rule("design", Assignee::Ant { ant: p("dev-a") });
    for rules in [vec![code.clone(), design.clone()], vec![design, code]] {
        let policy = board(rules);
        let mut set = TaskSet::new([task.clone()]);
        let existing = apply(
            None,
            "sq-a.1",
            "dev-b",
            3,
            None,
            TaskChange::Created {
                draft: draft(
                    &task,
                    &rule("code", Assignee::Team { team: p("backend") }),
                    ReviewOf { standing: None, aspect: "code".into(), head: None, pull_request: None, round: at(2) },
                    Assignee::Ant { ant: p("dev-a") },
                ),
            },
        );
        set.insert(existing);
        let (plan, obstacles) = Round::for_aspects(
            &set,
            &policy,
            &task,
            None,
            None,
            Some(&["design".into()]),
            &Reviewers::new(&directory(), &BTreeSet::new()),
        );
        assert_eq!(plan.assignees[policy.reviews.iter().position(|r| r.aspect == "design").unwrap()], None);
        assert!(obstacles["design"].contains("distinct eligible reviewer"), "{obstacles:?}");
        assert!(set.get(&a).is_some());
    }
}

#[test]
fn disabled_team_peers_are_skipped_and_only_remaining_disabled_peers_send_reviews_to_the_pool() {
    let task = waiting(None, 2);
    let mut set = TaskSet::new([task.clone()]);
    let policy = board(vec![rule("code", Assignee::Team { team: p("backend") })]);
    let disabled = BTreeSet::from([p("dev-a")]);
    let plan = Round::plan_with(&set, &policy, &directory(), &task, None, None, &disabled).unwrap();
    assert_eq!(plan.assignees, [Some(Assignee::Ant { ant: p("dev-c") })]);

    let disabled = BTreeSet::from([p("dev-a"), p("dev-c")]);
    let plan = Round::plan_with(&set, &policy, &directory(), &task, None, None, &disabled).unwrap();
    let next = follow_up(&set, &policy, &task, 0, Some(&plan), None).unwrap();
    assert!(matches!(&next.change, TaskChange::Created { draft } if draft.assignee.is_none() && draft.area.is_none()));
    let review = apply(None, next.task.as_str(), next.by.as_str(), 3, None, next.change);
    assert!(review.assignee.is_none());
    set.insert(review);
    assert!(follow_up(&set, &policy, &task, 1, Some(&plan), None).is_none());
    let plan = Round::plan_with(&set, &policy, &directory(), &task, None, None, &BTreeSet::new()).unwrap();
    let next = follow_up(&set, &policy, &task, 1, Some(&plan), None).unwrap();
    assert!(
        matches!(next.change, TaskChange::ReviewAsked { reviewer: Some(Assignee::Ant { ant }), .. } if ant == p("dev-a"))
    );
}

#[test]
fn a_named_disabled_reviewer_goes_to_the_pool_but_an_independence_conflict_still_refuses() {
    let task = waiting(None, 2);
    let set = TaskSet::new([task.clone()]);
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let disabled = BTreeSet::from([p("dev-a")]);
    let plan = Round::plan_with(&set, &policy, &directory(), &task, None, None, &disabled).unwrap();
    let next = follow_up(&set, &policy, &task, 0, Some(&plan), None).unwrap();
    assert!(matches!(next.change, TaskChange::Created { draft } if draft.assignee.is_none()));

    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-b") })]);
    assert!(Round::plan_with(&set, &policy, &directory(), &task, None, None, &disabled).is_err());
}

fn pooled_review(ant: &str, head: &str, rule: ReviewRule, disabled: &BTreeSet<UserId>) -> (TaskSet, Board, Task) {
    let task = waiting(Some(head), 2);
    let mut set = TaskSet::new([task.clone()]);
    let policy = board(vec![rule]);
    let plan = Round::plan_with(&set, &policy, &directory(), &task, Some(head.into()), None, disabled).unwrap();
    let next = follow_up(&set, &policy, &task, 0, Some(&plan), None).unwrap();
    assert!(matches!(&next.change, TaskChange::Created { draft } if draft.assignee.is_none()));
    let review = apply(None, next.task.as_str(), next.by.as_str(), 3, None, next.change);
    let to = TaskChange::Assigned { to: Some(Assignee::Ant { ant: p(ant) }), recoverable: false };
    set.insert(apply(Some(&review), review.id.as_str(), "dev-a", 4, None, to));
    (set, policy, task)
}

#[test]
fn the_leads_assignment_of_a_pooled_review_stays() {
    let id = "sq-a.1".parse::<TaskId>().unwrap();
    let disabled = BTreeSet::from([p("dev-a")]);
    for (rule, ant) in [
        (rule("code", Assignee::Ant { ant: p("dev-a") }), "dev-c"),
        (rule("code", Assignee::Team { team: p("backend") }), "dev-d"),
    ] {
        let disabled = if matches!(rule.by, Assignee::Team { .. }) {
            BTreeSet::from([p("dev-a"), p("dev-c")])
        } else {
            disabled.clone()
        };
        let (set, policy, task) = pooled_review(ant, "aaa1111", rule, &disabled);
        let plan =
            Round::plan_with(&set, &policy, &directory(), &task, Some("aaa1111".into()), None, &disabled).unwrap();
        assert_eq!(plan.assignees, [Some(Assignee::Ant { ant: p(ant) })]);
        assert!(follow_up(&set, &policy, &task, 1, Some(&plan), None).is_none());
        assert_eq!(set.get(&id).unwrap().assignee, Some(Assignee::Ant { ant: p(ant) }));
    }
}

#[test]
fn a_verdict_on_a_pooled_review_needs_no_change() {
    let disabled = BTreeSet::from([p("dev-a")]);
    let (mut set, policy, task) =
        pooled_review("dev-c", "aaa1111", rule("code", Assignee::Ant { ant: p("dev-a") }), &disabled);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap().clone();
    let done = TaskChange::closed(Resolution::Done, "fine", Some(ReviewVerdict::Approve));
    set.insert(apply(Some(&review), review.id.as_str(), "dev-c", 5, None, done));
    let plan = Round::plan_with(&set, &policy, &directory(), &task, Some("aaa1111".into()), None, &disabled).unwrap();
    assert!(follow_up(&set, &policy, &task, 1, Some(&plan), None).is_none());
    assert_eq!(set.get(&review.id).unwrap().verdict, Some(ReviewVerdict::Approve));
}

#[test]
fn a_new_head_reopens_a_closed_review_with_the_reviewer_disabled_then_clears_the_idle_assignment() {
    let disabled = BTreeSet::from([p("dev-a")]);
    let (mut set, policy, _) =
        pooled_review("dev-a", "aaa1111", rule("code", Assignee::Ant { ant: p("dev-a") }), &disabled);
    let id = "sq-a.1".parse::<TaskId>().unwrap();
    let review = set.get(&id).unwrap().clone();
    let done = TaskChange::closed(Resolution::Done, "rename", Some(ReviewVerdict::Changes));
    set.insert(apply(Some(&review), id.as_str(), "dev-a", 5, None, done));
    let task = waiting(Some("bbb2222"), 10);
    set.insert(task.clone());
    let plan = Round::plan_with(&set, &policy, &directory(), &task, Some("bbb2222".into()), None, &disabled).unwrap();
    check_round(&set, &policy, &task, &plan, None, &[]).unwrap();
    let next = follow_up(&set, &policy, &task, 1, Some(&plan), None).unwrap();
    assert!(matches!(next.change, TaskChange::ReviewAsked { reviewer: None, .. }));
    set.insert(apply(set.get(&id), id.as_str(), next.by.as_str(), 11, None, next.change));
    let next = follow_up(&set, &policy, &task, 1, Some(&plan), None).unwrap();
    assert!(matches!(next.change, TaskChange::Assigned { to: None, recoverable: false }));
    set.insert(apply(set.get(&id), id.as_str(), next.by.as_str(), 12, None, next.change));
    assert_eq!(set.get(&id).unwrap().state, TaskState::Open);
    assert!(set.get(&id).unwrap().assignee.is_none());
    assert!(follow_up(&set, &policy, &task, 1, Some(&plan), None).is_none());
}

#[test]
fn a_disabled_author_still_yields_to_the_named_alternate() {
    let task = waiting(None, 2);
    let set = TaskSet::new([task.clone()]);
    let mut code = rule("code", Assignee::Ant { ant: p("dev-b") });
    code.alternate = Some(Assignee::Ant { ant: p("dev-c") });
    let policy = board(vec![code]);
    let on = Round::plan_with(&set, &policy, &directory(), &task, None, None, &BTreeSet::new()).unwrap();
    let off = Round::plan_with(&set, &policy, &directory(), &task, None, None, &BTreeSet::from([p("dev-b")])).unwrap();
    assert_eq!(on.assignees, [Some(Assignee::Ant { ant: p("dev-c") })]);
    assert_eq!(off.assignees, on.assignees);
    let disabled = BTreeSet::from([p("dev-b"), p("dev-c")]);
    assert!(Round::plan_with(&set, &policy, &directory(), &task, None, None, &disabled).is_err());
}

#[test]
fn matching_head_and_alias_do_not_renew_a_round_or_reopen_a_closed_verdict() {
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let task = waiting(Some(head), 2);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([task.clone()]);
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let page = "https://hub.example/quang/ants/pulls/443";
    let hash = "https://hub.example/quang/ants#443";
    let of = ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some(head.into()),
        pull_request: Some(page.into()),
        round: at(1),
    };
    let child = apply(
        None,
        "sq-a.1",
        "dev-b",
        3,
        None,
        TaskChange::Created { draft: draft(&task, &policy.reviews[0], of, Assignee::Ant { ant: p("dev-a") }) },
    );
    set.insert(child.clone());
    let plan = Round::plan(&set, &policy, &directory(), &task, Some(head.into()), None).unwrap();
    assert!(automatic(&set, &policy, &task, &plan, (hash, at(2), &["code".into()])).is_none());
    assert!(follow_up(&set, &policy, &task, 1, Some(&plan), Some(hash.into())).is_none());
    let closed = apply(
        Some(&child),
        "sq-a.1",
        "dev-a",
        4,
        None,
        TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve)),
    );
    set.insert(closed.clone());
    assert!(automatic(&set, &policy, &task, &plan, (hash, at(2), &["code".into()])).is_none());
    assert!(follow_up(&set, &policy, &task, 1, Some(&plan), Some(hash.into())).is_none());
    assert_eq!(set.get(&closed.id).unwrap().state, TaskState::Done);
    assert!(set.get(&a).is_some());
}

#[test]
fn a_closed_review_without_a_target_keeps_its_verdict_when_the_parent_links_a_pull() {
    let task = waiting(Some("aaa1111"), 2);
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let of = ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some("aaa1111".into()),
        pull_request: None,
        round: at(2),
    };
    let child = apply(
        None,
        "sq-a.1",
        "dev-b",
        3,
        None,
        TaskChange::Created { draft: draft(&task, &policy.reviews[0], of, Assignee::Ant { ant: p("dev-a") }) },
    );
    let closed = apply(
        Some(&child),
        "sq-a.1",
        "dev-a",
        4,
        None,
        TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve)),
    );
    let by = Assignee::Ant { ant: p("dev-a") };
    let first = "https://hub.example/quang/ants#443".to_owned();
    assert!(renew(&closed, &by, at(5), Some(&"aaa1111".into()), Some(&first)).is_none());
    assert!(renew(&child, &by, at(5), Some(&"aaa1111".into()), Some(&first)).is_some());
    let mut set = TaskSet::new([task.clone(), closed.clone()]);
    let plan = Round::plan(&set, &policy, &directory(), &task, Some("aaa1111".into()), None).unwrap();
    let next = follow_up(&set, &policy, &task, 1, Some(&plan), Some(first)).unwrap();
    assert_eq!(next.task, "sq-a.2".parse::<TaskId>().unwrap());
    assert!(matches!(next.change, TaskChange::Created { .. }));
    let new = apply(None, next.task.as_str(), next.by.as_str(), 5, None, next.change);
    assert!(check_result(&set, &new, &p("dev-a"), None).is_ok());
    set.insert(new.clone());
    assert_eq!(set.get(&closed.id).unwrap().verdict, Some(ReviewVerdict::Approve));
    let linked = apply(
        Some(&new),
        new.id.as_str(),
        "dev-a",
        6,
        None,
        TaskChange::closed(Resolution::Done, "linked", Some(ReviewVerdict::Approve)),
    );
    set.insert(linked.clone());
    let second = "https://hub.example/quang/ants#444".to_owned();
    assert!(renew(&linked, &by, at(5), Some(&"aaa1111".into()), Some(&second)).is_some());
}

#[test]
fn a_wait_satisfied_by_an_automatic_round_uses_its_exact_head_and_canonical_target() {
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let mut task = waiting(Some(head), 2);
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let hash = "https://hub.example/quang/ants#443";
    let page = "https://hub.example/quang/ants/pulls/443";
    task = apply(Some(&task), "sq-a", "dev-b", 3, None, pull(hash));
    let of = ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some(head.into()),
        pull_request: Some(page.into()),
        round: at(1),
    };
    let review = apply(
        None,
        "sq-a.1",
        "dev-b",
        3,
        None,
        TaskChange::Created { draft: draft(&task, &policy.reviews[0], of, Assignee::Ant { ant: p("dev-a") }) },
    );
    let closed = apply(
        Some(&review),
        "sq-a.1",
        "dev-a",
        4,
        None,
        TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve)),
    );
    assert!(verdict_for(&task, std::slice::from_ref(&closed), &policy.reviews).is_some());
    let mut different = closed.clone();
    different.review.as_mut().unwrap().pull_request = Some("https://hub.example/quang/ants#444".into());
    assert!(verdict_for(&task, &[different], &policy.reviews).is_none());
    let mut old = closed;
    old.review.as_mut().unwrap().head = Some("bbb2222".into());
    assert!(verdict_for(&task, &[old], &policy.reviews).is_none());
}

#[test]
fn a_stored_target_wins_over_later_links_and_without_one_the_latest_link_wins() {
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let first = "https://hub.example/quang/ants#443";
    let probe = "https://hub.example/quang/ants#444";
    let mut task = waiting(Some(head), 2);
    for url in [first, probe] {
        task = apply(Some(&task), "sq-a", "dev-b", 3, None, pull(url));
    }
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let of = ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some(head.into()),
        pull_request: Some(first.into()),
        round: at(1),
    };
    let review = apply(
        None,
        "sq-a.1",
        "dev-b",
        3,
        None,
        TaskChange::Created { draft: draft(&task, &policy.reviews[0], of, Assignee::Ant { ant: p("dev-a") }) },
    );
    let closed = apply(
        Some(&review),
        "sq-a.1",
        "dev-a",
        4,
        None,
        TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve)),
    );
    assert!(verdict_for(&task, std::slice::from_ref(&closed), &policy.reviews).is_none());
    task.wait.as_mut().unwrap().review_target = Some(first.to_owned());
    assert!(verdict_for(&task, std::slice::from_ref(&closed), &policy.reviews).is_some());
    task.wait.as_mut().unwrap().review_target = Some(probe.to_owned());
    assert!(verdict_for(&task, std::slice::from_ref(&closed), &policy.reviews).is_none());
    let mut moved = closed.clone();
    moved.review.as_mut().unwrap().pull_request = Some(probe.to_owned());
    moved.review.as_mut().unwrap().round = at(2);
    task.wait.as_mut().unwrap().review_target = Some(first.to_owned());
    assert!(verdict_for(&task, &[moved], &policy.reviews).is_some());
    task.wait.as_mut().unwrap().review_target = None;
    assert!(verdict_for(&task, &[closed], &policy.reviews).is_none());
}

#[test]
fn a_same_head_replacement_waits_for_its_own_verdict_then_follows_a_reroute_to_an_older_link() {
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let first = "https://hub.example/quang/ants#443";
    let replacement = "https://hub.example/quang/ants#444";
    let mut task = waiting(Some(head), 2);
    for url in [first, replacement] {
        task = apply(Some(&task), "sq-a", "dev-b", 3, None, pull(url));
    }
    task.wait.as_mut().unwrap().review_target = Some(replacement.to_owned());
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let of = ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some(head.into()),
        pull_request: Some(first.into()),
        round: at(1),
    };
    let review = apply(
        None,
        "sq-a.1",
        "dev-b",
        3,
        None,
        TaskChange::Created { draft: draft(&task, &policy.reviews[0], of, Assignee::Ant { ant: p("dev-a") }) },
    );
    let old = apply(
        Some(&review),
        "sq-a.1",
        "dev-a",
        4,
        None,
        TaskChange::closed(Resolution::Done, "approved A", Some(ReviewVerdict::Approve)),
    );
    assert!(
        verdict_for(&task, std::slice::from_ref(&old), &policy.reviews).is_none(),
        "A's old verdict is not B's verdict"
    );
    let mut moved = review;
    moved.review.as_mut().unwrap().pull_request = Some(replacement.to_owned());
    moved.review.as_mut().unwrap().round = at(2);
    assert!(verdict_for(&task, std::slice::from_ref(&moved), &policy.reviews).is_none(), "B is still open");
    moved = apply(
        Some(&moved),
        "sq-a.1",
        "dev-a",
        4,
        None,
        TaskChange::closed(Resolution::Done, "approved B", Some(ReviewVerdict::Approve)),
    );
    assert!(verdict_for(&task, std::slice::from_ref(&moved), &policy.reviews).unwrap().contains("approved B"));

    let mut rerouted = old;
    rerouted.review.as_mut().unwrap().round = at(2);
    rerouted.review.as_mut().unwrap().head = Some("bbbbbbb".to_owned());
    assert!(
        verdict_for(&task, std::slice::from_ref(&rerouted), &policy.reviews).is_none(),
        "wrong head is not a reroute"
    );
    rerouted.review.as_mut().unwrap().head = Some(head.into());
    let verdict = verdict_for(&task, std::slice::from_ref(&rerouted), &policy.reviews).unwrap();
    assert!(verdict.contains("approved A"), "a reroute to an older linked PR supplies the verdict: {verdict}");
    rerouted.review.as_mut().unwrap().pull_request = Some("https://hub.example/quang/ants#445".to_owned());
    assert!(verdict_for(&task, &[rerouted], &policy.reviews).is_some(), "a current child names its target");
}

#[test]
fn a_failed_later_duplicate_does_not_answer_the_recorded_open_target() {
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let open = "https://hub.example/quang/ants#443";
    let duplicate = "https://hub.example/quang/ants#444";
    let mut task = waiting(Some(head), 2);
    for url in [open, duplicate] {
        task = apply(Some(&task), "sq-a", "dev-b", 3, None, pull(url));
    }
    task.wait.as_mut().unwrap().review_target = Some(open.to_owned());
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let child = |id, url: &str, round| {
        let of = ReviewOf {
            standing: None,
            aspect: "code".into(),
            head: Some(head.into()),
            pull_request: Some(url.into()),
            round,
        };
        apply(
            None,
            id,
            "dev-b",
            3,
            None,
            TaskChange::Created { draft: draft(&task, &policy.reviews[0], of, Assignee::Ant { ant: p("dev-a") }) },
        )
    };
    let failed = apply(
        Some(&child("sq-a.1", duplicate, at(1))),
        "sq-a.1",
        "dev-a",
        4,
        None,
        TaskChange::closed(Resolution::Failed, "a duplicate of 443", None),
    );
    let current = child("sq-a.2", open, at(2));
    assert!(verdict_for(&task, &[failed.clone(), current.clone()], &policy.reviews).is_none());
    let closed = apply(
        Some(&current),
        "sq-a.2",
        "dev-a",
        4,
        None,
        TaskChange::closed(Resolution::Done, "approved 443", Some(ReviewVerdict::Approve)),
    );
    let verdict = verdict_for(&task, &[failed, closed], &policy.reviews).unwrap();
    assert!(verdict.contains("approved 443") && !verdict.contains("duplicate"), "{verdict}");
}

#[test]
fn a_current_child_clearing_a_removed_target_and_selecting_an_older_link_supplies_the_verdict() {
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let open = "https://hub.example/quang/ants#443";
    let probe = "https://hub.example/quang/ants#444";
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let mut task = waiting(Some(head), 2);
    task = apply(Some(&task), "sq-a", "dev-b", 3, None, pull(open));
    task.wait.as_mut().unwrap().review_target = Some(open.to_owned());
    let parent = task.clone();
    let child = |url: Option<&str>, round| {
        let of = ReviewOf {
            standing: None,
            aspect: "code".into(),
            head: Some(head.into()),
            pull_request: url.map(str::to_owned),
            round,
        };
        let review = apply(
            None,
            "sq-a.1",
            "dev-b",
            3,
            None,
            TaskChange::Created { draft: draft(&parent, &policy.reviews[0], of, Assignee::Ant { ant: p("dev-a") }) },
        );
        apply(
            Some(&review),
            "sq-a.1",
            "dev-a",
            4,
            None,
            TaskChange::closed(Resolution::Done, "approved fine", Some(ReviewVerdict::Approve)),
        )
    };
    let removed = TaskChange::ReferenceRemoved { url: open.to_owned() };
    task = apply(Some(&task), "sq-a", "dev-b", 4, None, removed);
    assert!(verdict_for(&task, &[child(None, at(1))], &policy.reviews).is_none(), "an older child cannot clear it");
    assert!(verdict_for(&task, &[child(None, at(2))], &policy.reviews).unwrap().contains("approved fine"));

    task.wait.as_mut().unwrap().review_target = None;
    task = apply(Some(&task), "sq-a", "dev-b", 5, None, pull(open));
    task = apply(Some(&task), "sq-a", "dev-b", 6, None, pull(probe));
    assert!(verdict_for(&task, &[child(Some(open), at(1))], &policy.reviews).is_none(), "latest link is the fallback");
    assert!(verdict_for(&task, &[child(Some(open), at(2))], &policy.reviews).unwrap().contains("approved fine"));
}

#[test]
fn an_abbreviated_head_renews_the_timestamp_but_a_full_head_keeps_its_round() {
    let task = waiting(Some("abc1234"), 2);
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let by = Assignee::Ant { ant: p("dev-a") };
    let head = "abc1234".to_owned();
    let mut set = TaskSet::new([task.clone()]);
    let plan = Round::plan(&set, &policy, &directory(), &task, Some(head.clone()), None).unwrap();
    let next = follow_up(&set, &policy, &task, 0, Some(&plan), None).unwrap();
    let child = apply(None, next.task.as_str(), next.by.as_str(), 3, None, next.change);
    assert!(matches!(renew(&child, &by, at(4), Some(&head), None),
        Some(TaskChange::ReviewAsked { round, .. }) if round == at(4)));
    let exact = "abcdef1234567890abcdef1234567890abcdef12".to_owned();
    let mut child = child;
    child.review.as_mut().unwrap().head = Some(exact.clone());
    assert!(renew(&child, &by, at(4), Some(&exact), None).is_none());
    set.insert(child);
}

#[test]
fn the_task_worker_triggers_an_alternate_only_without_forge_provenance() {
    let task = waiting(None, 2);
    let set = TaskSet::new([task.clone()]);
    let mut code = rule("code", Assignee::Ant { ant: p("dev-b") });
    code.alternate = Some(Assignee::Ant { ant: p("dev-a") });
    let board = board(vec![code]);
    let select = |forge| Round::plan(&set, &board, &directory(), &task, None, forge);
    assert_eq!(select(None).unwrap().assignees, [Some(Assignee::Ant { ant: p("dev-a") })]);
    let pull = ReviewHead { head: "aaa1111".into(), author: Some(p("dev-c")), last_pusher: None };
    let reason = select(Some(&pull)).err().unwrap().to_string();
    assert!(reason.contains("task worker") && reason.contains("correct the primary reviewer"), "{reason}");
}

const DISPATCH_HEAD: &str = "abcdef1234567890abcdef1234567890abcdef12";

fn team_policy(aspects: &[&str]) -> Board {
    board(aspects.iter().map(|aspect| rule(aspect, Assignee::Team { team: p("backend") })).collect())
}

fn settle_dispatch(set: &mut TaskSet, policy: &Board, task: &Task, disabled: &BTreeSet<UserId>) -> Vec<TaskChange> {
    let mut made = Vec::new();
    for minute in 20..30 {
        let plan =
            Round::plan_with(set, policy, &directory(), task, Some(DISPATCH_HEAD.into()), None, disabled).unwrap();
        let last = reviews_of(set, &task.id).count();
        let Some(next) = follow_up(set, policy, task, u32::try_from(last).unwrap(), Some(&plan), None) else {
            return made;
        };
        made.push(next.change.clone());
        set.insert(apply(set.get(&next.task), next.task.as_str(), next.by.as_str(), minute, None, next.change));
    }
    panic!("never settles: {made:?}")
}

fn assign_review(set: &mut TaskSet, id: &str, ant: &str) {
    let change = TaskChange::Assigned { to: Some(Assignee::Ant { ant: p(ant) }), recoverable: false };
    set.insert(apply(set.get(&id.parse().unwrap()), id, "dev-a", 40, None, change));
}

fn start_review(set: &mut TaskSet, id: &str, ant: &str) {
    let change = TaskChange::AttemptStarted {
        ant: p(ant),
        thread: "019a7d2c-0000-7000-8000-000000000002".parse().unwrap(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    set.insert(apply(set.get(&id.parse().unwrap()), id, ant, 41, None, change));
}

fn close_review(set: &mut TaskSet, id: &str, ant: &str) {
    let done = TaskChange::closed(Resolution::Done, "fine", Some(ReviewVerdict::Approve));
    set.insert(apply(set.get(&id.parse().unwrap()), id, ant, 42, None, done));
}

#[test]
fn two_team_aspects_pool_the_second_when_only_one_free_peer_remains() {
    let task = waiting(Some(DISPATCH_HEAD), 2);
    let mut set = TaskSet::new([task.clone()]);
    let policy = team_policy(&["code", "design"]);
    let off = BTreeSet::from([p("dev-c")]);
    let plan = Round::plan(&set, &policy, &directory(), &task, Some(DISPATCH_HEAD.into()), None).unwrap();
    assert_eq!(plan.assignees, [Some(Assignee::Ant { ant: p("dev-a") }), Some(Assignee::Ant { ant: p("dev-c") })]);
    assert_eq!(settle_dispatch(&mut set, &policy, &task, &off).len(), 2);
    assert_eq!(set.get(&"sq-a.1".parse().unwrap()).unwrap().assignee, Some(Assignee::Ant { ant: p("dev-a") }));
    let pooled = set.get(&"sq-a.2".parse().unwrap()).unwrap();
    assert!(pooled.assignee.is_none() && pooled.area.is_none());
    assert!(settle_dispatch(&mut set, &policy, &task, &off).is_empty());
}

#[test]
fn a_pooled_team_assignment_stays_when_a_named_rule_reserves_the_only_enabled_peer() {
    let task = waiting(Some(DISPATCH_HEAD), 2);
    let mut set = TaskSet::new([task.clone()]);
    let policy = board(vec![
        rule("design", Assignee::Ant { ant: p("dev-a") }),
        rule("code", Assignee::Team { team: p("backend") }),
    ]);
    let off = BTreeSet::from([p("dev-c")]);
    settle_dispatch(&mut set, &policy, &task, &off);
    assert!(set.get(&"sq-a.2".parse().unwrap()).unwrap().assignee.is_none());
    assign_review(&mut set, "sq-a.2", "dev-d");
    assert!(settle_dispatch(&mut set, &policy, &task, &off).is_empty());
    assert_eq!(set.get(&"sq-a.2".parse().unwrap()).unwrap().assignee, Some(Assignee::Ant { ant: p("dev-d") }));
}

#[test]
fn a_live_team_review_keeps_its_reviewer_when_dispatch_changes() {
    let task = waiting(Some(DISPATCH_HEAD), 2);
    let mut set = TaskSet::new([task.clone()]);
    let policy = team_policy(&["code"]);
    settle_dispatch(&mut set, &policy, &task, &BTreeSet::from([p("dev-a")]));
    start_review(&mut set, "sq-a.1", "dev-c");
    let off = BTreeSet::from([p("dev-c")]);
    assert!(settle_dispatch(&mut set, &policy, &task, &off).is_empty());
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!(review.assignee, Some(Assignee::Ant { ant: p("dev-c") }));
    assert_eq!(review.live_attempt().unwrap().ant, p("dev-c"));
}

#[test]
fn a_team_verdict_keeps_its_reviewer_when_dispatch_changes() {
    let task = waiting(Some(DISPATCH_HEAD), 2);
    let mut set = TaskSet::new([task.clone()]);
    let policy = team_policy(&["code"]);
    settle_dispatch(&mut set, &policy, &task, &BTreeSet::from([p("dev-a")]));
    close_review(&mut set, "sq-a.1", "dev-c");
    assert!(settle_dispatch(&mut set, &policy, &task, &BTreeSet::from([p("dev-c")])).is_empty());
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!(review.verdict, Some(ReviewVerdict::Approve));
    assert_eq!(review.assignee, Some(Assignee::Ant { ant: p("dev-c") }));
}

#[test]
fn a_live_pooled_named_review_keeps_its_lead_assignment_when_the_colony_entry_expires() {
    let task = waiting(Some(DISPATCH_HEAD), 2);
    let mut set = TaskSet::new([task.clone()]);
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let off = BTreeSet::from([p("dev-a")]);
    settle_dispatch(&mut set, &policy, &task, &off);
    assign_review(&mut set, "sq-a.1", "dev-c");
    start_review(&mut set, "sq-a.1", "dev-c");
    assert!(settle_dispatch(&mut set, &policy, &task, &off).is_empty());
    assert!(settle_dispatch(&mut set, &policy, &task, &BTreeSet::new()).is_empty());
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!(review.live_attempt().unwrap().ant, p("dev-c"));
    assert_eq!(review.assignee, Some(Assignee::Ant { ant: p("dev-c") }));
}

#[test]
fn a_pooled_named_verdict_keeps_its_lead_assignment_when_the_colony_entry_expires() {
    let task = waiting(Some(DISPATCH_HEAD), 2);
    let mut set = TaskSet::new([task.clone()]);
    let policy = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let off = BTreeSet::from([p("dev-a")]);
    settle_dispatch(&mut set, &policy, &task, &off);
    assign_review(&mut set, "sq-a.1", "dev-c");
    close_review(&mut set, "sq-a.1", "dev-c");
    assert!(settle_dispatch(&mut set, &policy, &task, &off).is_empty());
    assert!(settle_dispatch(&mut set, &policy, &task, &BTreeSet::new()).is_empty());
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!(review.verdict, Some(ReviewVerdict::Approve));
    assert_eq!(review.assignee, Some(Assignee::Ant { ant: p("dev-c") }));
}

#[test]
fn a_live_disabled_reviewer_is_still_replaced_when_the_forge_rules_them_out() {
    let task = waiting(Some(DISPATCH_HEAD), 2);
    let mut set = TaskSet::new([task.clone()]);
    let policy = team_policy(&["code"]);
    settle_dispatch(&mut set, &policy, &task, &BTreeSet::from([p("dev-a")]));
    start_review(&mut set, "sq-a.1", "dev-c");
    let forge = ReviewHead { head: DISPATCH_HEAD.into(), author: Some(p("dev-c")), last_pusher: None };
    let plan = Round::plan_with(&set, &policy, &directory(), &task, None, Some(&forge), &BTreeSet::from([p("dev-c")]))
        .unwrap();
    assert_eq!(plan.assignees, [Some(Assignee::Ant { ant: p("dev-a") })]);
    let next = follow_up(&set, &policy, &task, 1, Some(&plan), None).unwrap();
    assert!(
        matches!(next.change, TaskChange::ReviewAsked { reviewer: Some(Assignee::Ant { ant }), .. } if ant == p("dev-a"))
    );
}

#[test]
fn a_live_reviewer_who_becomes_ineligible_is_released_to_the_pool_for_named_and_team_rules() {
    for named in [true, false] {
        for conflict in ["author", "pusher", "worker"] {
            let mut task = waiting(Some(DISPATCH_HEAD), 2);
            let mut set = TaskSet::new([task.clone()]);
            let policy = if named {
                board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })])
            } else {
                team_policy(&["code"])
            };
            let mut disabled = BTreeSet::from([p("dev-a")]);
            if conflict == "worker" {
                disabled.insert(p("dev-b"));
            }
            settle_dispatch(&mut set, &policy, &task, &disabled);
            let id = "sq-a.1".parse::<TaskId>().unwrap();
            if named {
                assign_review(&mut set, id.as_str(), "dev-c");
            }
            start_review(&mut set, id.as_str(), "dev-c");
            let old = set.get(&id).unwrap();
            assert!(old.live_attempt().is_some());
            if conflict == "worker" {
                task.attempt.as_mut().unwrap().ant = p("dev-c");
                set.insert(task.clone());
            }
            let forge = ReviewHead {
                head: DISPATCH_HEAD.into(),
                author: (conflict == "author").then(|| p("dev-c")),
                last_pusher: (conflict == "pusher").then(|| p("dev-c")),
            };
            let plan = Round::plan_with(&set, &policy, &directory(), &task, None, Some(&forge), &disabled).unwrap();
            assert_eq!(plan.assignees, [Some(Assignee::Team { team: p("backend") })], "{named}/{conflict}");
            let next = follow_up(&set, &policy, &task, 1, Some(&plan), None).unwrap();
            assert!(
                matches!(&next.change, TaskChange::Released { to: None, reason } if reason.contains("author")
                && reason.contains("last pusher") && reason.contains("task worker")),
                "{named}/{conflict}: {next:?}"
            );
            let released = apply(set.get(&id), id.as_str(), next.by.as_str(), 50, None, next.change);
            assert_eq!(released.assignee, None);
            assert_eq!(released.state, TaskState::Open);
            assert_eq!(released.live_attempt(), None);
            assert_eq!(
                released.attempt.as_ref().unwrap().ended.as_ref().unwrap().end,
                ants_proto::AttemptEnd::Released
            );
            assert!(!released.recoverable);
            set.insert(released);
            assert!(follow_up(&set, &policy, &task, 1, Some(&plan), None).is_none());
            let head = "fedcba9876543210fedcba9876543210fedcba98";
            let mut next_task = waiting(Some(head), 55);
            if conflict == "worker" {
                next_task.attempt.as_mut().unwrap().ant = p("dev-c");
            }
            let forge = ReviewHead { head: head.into(), ..forge };
            let plan =
                Round::plan_with(&set, &policy, &directory(), &next_task, None, Some(&forge), &disabled).unwrap();
            let next = follow_up(&set, &policy, &next_task, 1, Some(&plan), None).unwrap();
            assert!(
                matches!(&next.change, TaskChange::ReviewAsked { head: Some(new), reviewer: None, .. } if new == head)
            );
            let asked = apply(set.get(&id), id.as_str(), next.by.as_str(), 56, None, next.change);
            assert!(asked.assignee.is_none());
            assert_eq!(asked.review.as_ref().unwrap().head.as_deref(), Some(head));
        }
    }
}
