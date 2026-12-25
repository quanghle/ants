//! Reviews and decisions: a board's review policy in bounds, a review task asked again opening unless it reviewed the
//! same head and learning the pull request under review, a review's verdict carried by its close as done alone, only
//! the keeper creating and asking reviews, and a decision closed only by its assignee or a human.

use super::*;

fn review_task(head: Option<&str>) -> Task {
    let review = ReviewOf {
        standing: None,
        aspect: "code".to_owned(),
        head: head.map(str::to_owned),
        pull_request: None,
        round: at(2),
    };
    let draft = TaskDraft {
        kind: TaskKind::Review,
        assignee: Some(ant("dev-b")),
        review: Some(Box::new(review)),
        ..TaskDraft::new("Review code of sq-a", 1)
    };
    draft.task(tid("sq-a.1"), &p("dev-a"), at(2)).unwrap()
}

fn closed(task: &Task, resolution: Resolution) -> Task {
    let verdict = (resolution == Resolution::Done).then_some(ReviewVerdict::Approve);
    let change = TaskChange::closed(resolution, "looked", verdict);
    Task::apply(Some(task), &event("sq-a.1", "dev-b", 3, change)).unwrap()
}

fn asked(task: &Task, head: Option<&str>) -> Task {
    let change =
        TaskChange::ReviewAsked { head: head.map(str::to_owned), pull_request: None, reviewer: None, round: at(4) };
    Task::apply(Some(task), &event("sq-a.1", "dev-a", 4, change)).unwrap()
}

#[test]
fn a_review_asked_again_opens_unless_it_reviewed_the_same_named_head() {
    let approved = closed(&review_task(Some("aaa1111")), Resolution::Done);
    let same = asked(&approved, Some("aaa1111"));
    assert_eq!(same.state, TaskState::Done, "the verdict on the same head stands");
    assert_eq!(same.verdict, Some(ReviewVerdict::Approve));
    assert_eq!(same.review.as_ref().unwrap().round, at(4), "it answers the new wait");

    let new_head = asked(&approved, Some("bbb2222"));
    assert_eq!(new_head.state, TaskState::Open);
    assert_eq!(new_head.review.as_ref().unwrap().head.as_deref(), Some("bbb2222"));
    assert_eq!(new_head.reason.as_deref(), Some("asked again for the head bbb2222"));
    assert_eq!(new_head.verdict, None, "a review opened again drops its verdict");

    let unnamed = asked(&closed(&review_task(None), Resolution::Failed), None);
    assert_eq!(unnamed.state, TaskState::Open, "no head named: every closed review is asked again");

    let open = asked(&review_task(Some("aaa1111")), Some("bbb2222"));
    assert_eq!(open.state, TaskState::Open, "an open review only learns the new head");

    let plain = task("sq-b", "dev-a", 1, 1, None);
    let change = TaskChange::ReviewAsked { head: None, pull_request: None, reviewer: None, round: at(4) };
    assert!(matches!(Task::apply(Some(&plain), &event("sq-b", "dev-a", 4, change)), Err(TaskRefusal::Invalid { .. })));
    let wrong = TaskDraft { review: review_task(None).review.map(Box::new), ..TaskDraft::new("Not a review", 1) };
    assert!(wrong.task(tid("sq-c"), &p("dev-a"), at(1)).is_err(), "only a review task reviews");
}

#[test]
fn a_review_closed_as_done_carries_its_verdict_and_one_failed_was_not_made() {
    let close = |task: &Task, resolution, verdict| {
        let change = TaskChange::closed(resolution, "rename the module", verdict);
        Task::apply(Some(task), &event(task.id.as_str(), "dev-b", 3, change))
    };
    let review = review_task(Some("aaa1111"));
    let changes = close(&review, Resolution::Done, Some(ReviewVerdict::Changes)).unwrap();
    assert_eq!((changes.state, changes.verdict), (TaskState::Done, Some(ReviewVerdict::Changes)));
    let not_made = close(&review, Resolution::Failed, None).unwrap();
    assert_eq!((not_made.state, not_made.verdict), (TaskState::Failed, None));

    let refused = |result: Result<Task, TaskRefusal>| match result {
        Err(TaskRefusal::Invalid { why }) => why,
        other => panic!("{other:?}"),
    };
    let why = refused(close(&review, Resolution::Done, None));
    assert!(why.contains("carries its verdict, approve or changes"), "{why}");
    let why = refused(close(&review, Resolution::Failed, Some(ReviewVerdict::Changes)));
    assert!(why.contains("it was not made and carries no verdict"), "{why}");
    let plain = task("sq-b", "dev-a", 1, 1, None);
    let why = refused(close(&plain, Resolution::Done, Some(ReviewVerdict::Approve)));
    assert!(why.contains("only a review carries a verdict"), "{why}");
    assert_eq!(close(&plain, Resolution::Done, None).unwrap().verdict, None);

    let reopened = TaskChange::Reopened { reason: None };
    let reopened = Task::apply(Some(&changes), &event("sq-a.1", "dev-a", 4, reopened)).unwrap();
    assert_eq!(reopened.verdict, None, "a review reopened drops its verdict");
    let mut stray = plain;
    stray.verdict = Some(ReviewVerdict::Approve);
    assert!(stray.check().is_err(), "a record giving a verdict to a task but a review closed as done is broken");
}

#[test]
fn reopening_a_review_clears_its_current_verdict_but_its_prior_close_and_trail_stay_in_history() {
    let review = review_task(Some("aaa1111"));
    let start = TaskChange::AttemptStarted {
        ant: p("dev-b"),
        thread: thread(),
        machine: machine(),
        trails: AttemptTrails::Required,
        channel: None,
        focus_seq: None,
    };
    let draft = TaskDraft {
        kind: TaskKind::Review,
        assignee: Some(ant("dev-b")),
        review: review.review.map(Box::new),
        ..TaskDraft::new("Review code of sq-a", 1)
    };
    let fenced = |fence, minute, change| TaskEvent { fence: Some(fence), ..event("sq-a.1", "dev-b", minute, change) };
    let events = [
        (1, event("sq-a.1", "dev-a", 1, TaskChange::Created { draft })),
        (2, event("sq-a.1", "dev-b", 2, start.clone())),
        (3, fenced(2, 3, TaskChange::AttemptTrailRun { run: run(1) })),
        (4, fenced(2, 4, TaskChange::closed(Resolution::Done, "rename it", Some(ReviewVerdict::Changes)))),
        (5, event("sq-a.1", "dev-a", 5, TaskChange::Reopened { reason: None })),
        (6, event("sq-a.1", "dev-b", 6, start)),
    ];
    let fold = |count| Task::fold(events[..count].iter().map(|(seq, e)| (*seq, e))).unwrap().unwrap();
    let closed = fold(4);
    assert_eq!(closed.verdict, Some(ReviewVerdict::Changes));
    assert_eq!(closed.attempt.as_ref().unwrap().trail_runs, [run(1)]);
    let reopened = fold(5);
    assert_eq!((reopened.state, reopened.verdict), (TaskState::Open, None));
    assert_eq!(reopened.attempt.as_ref().unwrap().trail_runs, [run(1)]);
    let fresh = fold(6);
    assert!(fresh.attempt.as_ref().unwrap().lacks_trail());
    assert_eq!(fresh.verdict, None);
    assert!(matches!(&events[3].1.change, TaskChange::Closed { verdict: Some(ReviewVerdict::Changes), .. }));
    assert_eq!(fold(4).attempt.unwrap().trail_runs, [run(1)]);
}

#[test]
fn an_open_review_asked_in_its_round_learns_the_pull_request_and_keeps_its_state() {
    let url = "https://dev.example/acme/nav/pulls/951";
    let review = review_task(Some("aaa1111"));
    let change = TaskChange::ReviewAsked {
        head: Some("aaa1111".to_owned()),
        pull_request: Some(url.to_owned()),
        reviewer: None,
        round: at(2),
    };
    let asked = Task::apply(Some(&review), &event("sq-a.1", "dev-a", 4, change)).unwrap();
    assert_eq!(asked.state, TaskState::Open);
    assert_eq!(asked.reason, None);
    let of = asked.review.as_ref().unwrap();
    assert_eq!((of.pull_request.as_deref(), of.round), (Some(url), at(2)));

    let change = TaskChange::ReviewAsked {
        head: None,
        pull_request: Some("two\nlines".to_owned()),
        reviewer: None,
        round: at(4),
    };
    assert!(matches!(
        Task::apply(Some(&review), &event("sq-a.1", "dev-a", 4, change)),
        Err(TaskRefusal::Invalid { .. })
    ));
}

#[test]
fn a_board_s_review_policy_names_each_aspect_once_within_bounds() {
    let rule = |aspect: &str| ReviewRule { aspect: aspect.to_owned(), by: ant("dev-a"), alternate: None };
    let mut board = board();
    board.reviews = vec![rule("architecture"), rule("code")];
    assert!(board.check("sq").is_ok());
    board.reviews.push(rule("code"));
    assert!(board.check("sq").unwrap_err().to_string().contains("named twice"));
    board.reviews = vec![rule("Code review")];
    assert!(board.check("sq").is_err());
    board.reviews = (0..=MAX_REVIEW_RULES).map(|i| rule(&format!("a{i}"))).collect();
    assert!(board.check("sq").is_err());
}

#[test]
fn review_policy_requires_distinct_named_primary_and_alternate() {
    let team = Assignee::Team { team: p("backend") };
    for (by, alternate, valid) in [
        (ant("impa"), ant("zelda"), true),
        (team.clone(), ant("zelda"), false),
        (ant("impa"), team, false),
        (ant("impa"), ant("impa"), false),
    ] {
        let rule = ReviewRule { aspect: "design".into(), by, alternate: Some(alternate) };
        assert_eq!(check_reviews(std::slice::from_ref(&rule)).is_ok(), valid, "{rule:?}");
    }
}

#[test]
fn reassigning_a_review_releases_the_old_attempt_and_reopens_a_closed_verdict_on_the_same_head() {
    let review = review_task(Some("aaa1111"));
    let start = TaskChange::AttemptStarted {
        ant: p("dev-b"),
        thread: thread(),
        machine: machine(),
        trails: AttemptTrails::default(),
        channel: None,
        focus_seq: None,
    };
    let mut active = Task::apply(Some(&review), &event("sq-a.1", "dev-b", 3, start)).unwrap();
    active.attempt.as_mut().unwrap().fence = 8;
    let wait = WaitSpec { review_target: None, kind: WaitKind::Time, on: None, deadline: at(30) };
    let mut parked = event("sq-a.1", "dev-b", 4, TaskChange::WaitSet { wait });
    parked.fence = Some(8);
    let waiting = Task::apply(Some(&active), &parked).unwrap();
    assert!(waiting.wait.as_ref().is_some_and(Wait::is_armed));

    let ask = |reviewer| {
        event(
            "sq-a.1",
            "dev-a",
            5,
            TaskChange::ReviewAsked { head: Some("aaa1111".to_owned()), pull_request: None, reviewer, round: at(5) },
        )
    };
    let renewed = Task::apply(Some(&waiting), &ask(Some(ant("dev-c")))).unwrap();
    assert_eq!(renewed.assignee, Some(ant("dev-c")));
    assert_eq!(renewed.state, TaskState::Open);
    assert!(renewed.wait.is_none());
    assert!(renewed.live_attempt().is_none());
    assert_eq!(renewed.attempt.unwrap().ended.unwrap().end, AttemptEnd::Released);

    let approved = closed(&review, Resolution::Done);
    let renewed = Task::apply(Some(&approved), &ask(Some(ant("dev-c")))).unwrap();
    assert_eq!(renewed.state, TaskState::Open);
    assert_eq!(renewed.assignee, Some(ant("dev-c")));
    assert_eq!(renewed.verdict, None);

    let invalid = ask(Some(Assignee::Team { team: p("backend") }));
    assert!(matches!(Task::apply(Some(&review), &invalid), Err(TaskRefusal::Invalid { .. })));
}

#[test]
fn only_the_keeper_creates_and_asks_reviews() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let draft = TaskDraft {
        kind: TaskKind::Review,
        review: review_task(None).review.map(Box::new),
        ..TaskDraft::new("Review", 1)
    };
    let ask = TaskChange::ReviewAsked { head: None, pull_request: None, reviewer: None, round: at(4) };
    for who in [Requester::Human(p("alice")), Requester::Ant(p("dev-a")), Requester::Ant(p("dev-b"))] {
        assert!(matches!(rights.may_create(&who, &draft, None), Err(TaskRefusal::NotAllowed { .. })), "{who:?}");
        let refused = rights.may_change(&who, &review_task(None), &ask);
        assert!(matches!(refused, Err(TaskRefusal::NotAllowed { .. })), "{who:?}");
    }
}

#[test]
fn a_decision_is_closed_only_by_its_assignee_or_a_human() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let close = TaskChange::closed(Resolution::Done, "use the bus", None);
    let draft = TaskDraft { kind: TaskKind::Decision, assignee: Some(ant("dev-c")), ..TaskDraft::new("Pick", 1) };
    let decision = draft.task(tid("sq-d"), &p("dev-b"), at(1)).unwrap();
    assert!(rights.may_change(&Requester::Ant(p("dev-c")), &decision, &close).is_ok(), "its assignee rules");
    assert!(rights.may_change(&Requester::Human(p("alice")), &decision, &close).is_ok(), "a human rules");
    for other in ["dev-b", "dev-a", "boss"] {
        let refused = rights.may_change(&Requester::Ant(p(other)), &decision, &close);
        assert!(matches!(refused, Err(TaskRefusal::NotAllowed { .. })), "{other}, its creator or a lead, does not");
    }
    let note = TaskChange::Noted { note: "context".to_owned() };
    assert!(rights.may_change(&Requester::Ant(p("dev-b")), &decision, &note).is_ok(), "its creator still notes");

    let unassigned = TaskDraft { kind: TaskKind::Decision, ..TaskDraft::new("Pick", 1) };
    let unassigned = unassigned.task(tid("sq-e"), &p("dev-b"), at(1)).unwrap();
    assert!(rights.may_change(&Requester::Ant(p("dev-a")), &unassigned, &close).is_ok(), "the lead, unassigned");
}
