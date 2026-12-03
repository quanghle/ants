//! Reviews and decisions: a board's review policy in bounds, a review task asked again opening unless it reviewed the
//! same head and learning the pull request under review, only the keeper creating and asking reviews, and a decision
//! closed only by its assignee or a human.

use super::*;

fn review_task(head: Option<&str>) -> Task {
    let review =
        ReviewOf { aspect: "code".to_owned(), head: head.map(str::to_owned), pull_request: None, round: at(2) };
    let draft = TaskDraft {
        kind: TaskKind::Review,
        assignee: Some(ant("dev-b")),
        review: Some(Box::new(review)),
        ..TaskDraft::new("Review code of sq-a", 1)
    };
    draft.task(tid("sq-a.1"), &p("dev-a"), at(2)).unwrap()
}

fn closed(task: &Task, resolution: Resolution) -> Task {
    let change = TaskChange::Closed { resolution, reason: "looked".to_owned() };
    Task::apply(Some(task), &event("sq-a.1", "dev-b", 3, change)).unwrap()
}

fn asked(task: &Task, head: Option<&str>) -> Task {
    let change = TaskChange::ReviewAsked { head: head.map(str::to_owned), pull_request: None, round: at(4) };
    Task::apply(Some(task), &event("sq-a.1", "dev-a", 4, change)).unwrap()
}

#[test]
fn a_review_asked_again_opens_unless_it_reviewed_the_same_named_head() {
    let approved = closed(&review_task(Some("aaa1111")), Resolution::Done);
    let same = asked(&approved, Some("aaa1111"));
    assert_eq!(same.state, TaskState::Done, "the verdict on the same head stands");
    assert_eq!(same.review.as_ref().unwrap().round, at(4), "it answers the new wait");

    let new_head = asked(&approved, Some("bbb2222"));
    assert_eq!(new_head.state, TaskState::Open);
    assert_eq!(new_head.review.as_ref().unwrap().head.as_deref(), Some("bbb2222"));
    assert_eq!(new_head.reason.as_deref(), Some("asked again for the head bbb2222"));

    let unnamed = asked(&closed(&review_task(None), Resolution::Failed), None);
    assert_eq!(unnamed.state, TaskState::Open, "no head named: every closed review is asked again");

    let open = asked(&review_task(Some("aaa1111")), Some("bbb2222"));
    assert_eq!(open.state, TaskState::Open, "an open review only learns the new head");

    let plain = task("sq-b", "dev-a", 1, 1, None);
    let change = TaskChange::ReviewAsked { head: None, pull_request: None, round: at(4) };
    assert!(matches!(Task::apply(Some(&plain), &event("sq-b", "dev-a", 4, change)), Err(TaskRefusal::Invalid { .. })));
    let wrong = TaskDraft { review: review_task(None).review.map(Box::new), ..TaskDraft::new("Not a review", 1) };
    assert!(wrong.task(tid("sq-c"), &p("dev-a"), at(1)).is_err(), "only a review task reviews");
}

#[test]
fn an_open_review_asked_in_its_round_learns_the_pull_request_and_keeps_its_state() {
    let url = "https://dev.example/acme/nav/pulls/951";
    let review = review_task(Some("aaa1111"));
    let change =
        TaskChange::ReviewAsked { head: Some("aaa1111".to_owned()), pull_request: Some(url.to_owned()), round: at(2) };
    let asked = Task::apply(Some(&review), &event("sq-a.1", "dev-a", 4, change)).unwrap();
    assert_eq!(asked.state, TaskState::Open);
    assert_eq!(asked.reason, None);
    let of = asked.review.as_ref().unwrap();
    assert_eq!((of.pull_request.as_deref(), of.round), (Some(url), at(2)));

    let change = TaskChange::ReviewAsked { head: None, pull_request: Some("two\nlines".to_owned()), round: at(4) };
    assert!(matches!(
        Task::apply(Some(&review), &event("sq-a.1", "dev-a", 4, change)),
        Err(TaskRefusal::Invalid { .. })
    ));
}

#[test]
fn a_board_s_review_policy_names_each_aspect_once_within_bounds() {
    let rule = |aspect: &str| ReviewRule { aspect: aspect.to_owned(), by: ant("dev-a") };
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
fn only_the_keeper_creates_and_asks_reviews() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let draft = TaskDraft {
        kind: TaskKind::Review,
        review: review_task(None).review.map(Box::new),
        ..TaskDraft::new("Review", 1)
    };
    let ask = TaskChange::ReviewAsked { head: None, pull_request: None, round: at(4) };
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
    let close = TaskChange::Closed { resolution: Resolution::Done, reason: "use the bus".to_owned() };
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
