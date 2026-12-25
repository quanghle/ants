//! Who may change a task: a human any; the lead of the board's team, or of a team above, any of the board's; an ant its
//! own tasks, those it created and a request to another ant, which that ant releases only to the requester's lead;
//! attempts only by their ant, a pool task by an ant under the pool's team; a link replaced by the keeper alone.

use super::*;

fn human() -> Requester {
    Requester::Human(p("alice"))
}

fn by(ant: &str) -> Requester {
    Requester::Ant(p(ant))
}

fn allowed(result: Result<(), TaskRefusal>) -> bool {
    match result {
        Ok(()) => true,
        Err(TaskRefusal::NotAllowed { .. }) => false,
        Err(other) => panic!("refused otherwise: {other}"),
    }
}

#[test]
fn a_human_and_the_leads_above_the_board_s_team_change_any_of_its_tasks() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let task = task("sq-a", "dev-c", 1, 1, Some(ant("dev-d")));
    let assign = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Team { team: p("web") }) };
    for who in [human(), by("dev-a"), by("boss")] {
        assert!(rights.manages(&who), "{who:?} manages the board");
        assert!(allowed(rights.may_change(&who, &task, &assign)), "{who:?} assigns");
        let draft = TaskDraft { assignee: Some(Assignee::Human { human: p("bob") }), ..TaskDraft::new("Decide", 0) };
        assert!(allowed(rights.may_create(&who, &draft, None)));
    }
    assert!(!rights.manages(&by("dev-c")), "the lead of another team");
    assert!(!rights.manages(&by("dev-b")), "a member");
    assert!(!allowed(rights.may_change(&by("dev-b"), &task, &assign)));
}

#[test]
fn an_ant_changes_its_own_tasks_and_those_it_created() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let note = TaskChange::Noted { note: "found the cause".into() };
    let theirs = task("sq-a", "dev-c", 1, 1, Some(ant("dev-d")));
    assert!(allowed(rights.may_change(&by("dev-d"), &theirs, &note)), "assigned to it");
    assert!(allowed(rights.may_change(&by("dev-c"), &theirs, &note)), "created by it");
    assert!(!allowed(rights.may_change(&by("dev-b"), &theirs, &note)), "neither");
    let to_b = TaskChange::Assigned { recoverable: false, to: Some(ant("dev-b")) };
    assert!(allowed(rights.may_change(&by("dev-c"), &theirs, &to_b)), "its creator reassigns it to an ant");
    assert!(!allowed(rights.may_change(&by("dev-d"), &theirs, &to_b)), "its assignee only releases it");
    let to_team = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Team { team: p("web") }) };
    assert!(!allowed(rights.may_change(&by("dev-c"), &theirs, &to_team)), "a team is the lead's to assign");
    // Creating: unassigned, its own, or a request to another ant; a child only of a task it may change.
    for assignee in [None, Some(ant("dev-c")), Some(ant("dev-b"))] {
        let draft = TaskDraft { assignee, ..TaskDraft::new("Port", 2) };
        assert!(allowed(rights.may_create(&by("dev-c"), &draft, None)));
    }
    let to_human = TaskDraft { assignee: Some(Assignee::Human { human: p("bob") }), ..TaskDraft::new("Decide", 2) };
    assert!(!allowed(rights.may_create(&by("dev-c"), &to_human, None)));
    let draft = TaskDraft::new("Part", 2);
    assert!(allowed(rights.may_create(&by("dev-d"), &draft, Some(&theirs))));
    assert!(!allowed(rights.may_create(&by("dev-b"), &draft, Some(&theirs))));
}

#[test]
fn a_request_to_another_ant_is_released_only_back_to_the_requester_s_lead() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let request = task("sq-a", "dev-d", 1, 1, Some(ant("dev-b")));
    assert_eq!(rights.release_target(&request, &p("dev-b")), Some(ant("dev-c")), "dev-d's lead");
    let release = |to: Option<Assignee>| TaskChange::Released { reason: "not mine".into(), to };
    assert!(allowed(rights.may_change(&by("dev-b"), &request, &release(Some(ant("dev-c"))))));
    assert!(!allowed(rights.may_change(&by("dev-b"), &request, &release(None))));
    assert!(!allowed(rights.may_change(&by("dev-b"), &request, &release(Some(ant("dev-d"))))));
    assert!(allowed(rights.may_change(&by("dev-d"), &request, &release(None))), "its requester");
    // From a lead's own request, or a human's, the release goes back to the board's pool.
    let from_lead = task("sq-b", "dev-c", 1, 1, Some(ant("dev-b")));
    assert_eq!(rights.release_target(&from_lead, &p("dev-b")), Some(ant("boss")), "the lead's own lead");
    let from_human = task("sq-c", "alice", 1, 1, Some(ant("dev-b")));
    assert_eq!(rights.release_target(&from_human, &p("dev-b")), None);
    assert!(allowed(rights.may_change(&by("dev-b"), &from_human, &release(None))));
}

#[test]
fn attempts_are_their_ant_s_and_a_pool_task_is_pulled_by_an_ant_under_its_team() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let start = |ant: &str| TaskChange::AttemptStarted {
        ant: p(ant),
        thread: thread(),
        machine: machine(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let pool = task("sq-a", "alice", 1, 1, None);
    assert!(allowed(rights.may_change(&by("dev-b"), &pool, &start("dev-b"))), "on the board's team");
    assert!(!allowed(rights.may_change(&by("dev-c"), &pool, &start("dev-c"))), "on another team");
    assert!(!allowed(rights.may_change(&by("dev-a"), &pool, &start("dev-b"))), "for another ant, even as its lead");
    assert!(!allowed(rights.may_change(&human(), &pool, &start("dev-b"))), "a human starts nothing");
    let web = task("sq-w", "alice", 1, 1, Some(Assignee::Team { team: p("web") }));
    assert!(allowed(rights.may_change(&by("dev-d"), &web, &start("dev-d"))), "under the assigned team");
    assert!(!allowed(rights.may_change(&by("dev-b"), &web, &start("dev-b"))));
    let mine = task("sq-m", "alice", 1, 1, Some(ant("dev-c")));
    assert!(allowed(rights.may_change(&by("dev-c"), &mine, &start("dev-c"))), "assigned, on whatever team");
    assert!(!allowed(rights.may_change(&by("dev-b"), &mine, &start("dev-b"))));
    let asked = task("sq-h", "alice", 1, 1, Some(Assignee::Human { human: p("bob") }));
    assert!(!allowed(rights.may_change(&by("dev-b"), &asked, &start("dev-b"))));

    let mut active = Task::apply(Some(&mine), &event("sq-m", "dev-c", 2, start("dev-c"))).unwrap();
    active.attempt.as_mut().unwrap().fence = 9;
    let branch = TaskChange::AttemptBranch { branch: Branch { name: "tabs".into(), unpushed: false } };
    assert!(allowed(rights.may_change(&by("dev-c"), &active, &branch)));
    assert!(!allowed(rights.may_change(&by("dev-a"), &active, &branch)), "not even the lead");
    assert!(!allowed(rights.may_change(&human(), &active, &branch)));
    assert!(allowed(rights.may_change(&by("dev-c"), &active, &TaskChange::AttemptLost)));
    assert!(allowed(rights.may_change(&by("dev-a"), &active, &TaskChange::AttemptLost)), "the lead ends it as lost");
    assert!(!allowed(rights.may_change(&by("dev-b"), &active, &TaskChange::AttemptLost)));
    assert_eq!(rights.may_change(&by("dev-c"), &mine, &branch), Err(TaskRefusal::NoLiveAttempt { task: tid("sq-m") }));
}

#[test]
fn only_a_human_exempts_a_task_from_the_trail_rule() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let mine = task("sq-a", "dev-c", 1, 1, Some(ant("dev-c")));
    let exempt = TaskDraft { no_trail: true, ..TaskDraft::new("Port", 2) };
    let edit = |no_trail| TaskChange::Edited { title: None, body: None, acceptance: None, kind: None, no_trail };
    // An ant that owns the task, the lead of the board's team and one above it are all refused.
    for who in [by("dev-c"), by("dev-a"), by("boss")] {
        assert!(!allowed(rights.may_create(&who, &exempt, None)), "{who:?} creates an exempt task");
        assert!(!allowed(rights.may_change(&who, &mine, &edit(Some(true)))), "{who:?} exempts a task");
        assert!(!allowed(rights.may_change(&who, &mine, &edit(Some(false)))), "{who:?} lifts an exemption");
        assert!(allowed(rights.may_create(&who, &TaskDraft::new("Port", 2), None)), "{who:?} creates one");
        assert!(allowed(rights.may_change(&who, &mine, &edit(None))), "{who:?} edits what else");
    }
    assert!(allowed(rights.may_create(&human(), &exempt, None)));
    assert!(allowed(rights.may_change(&human(), &mine, &edit(Some(true)))));
    let webhook = Requester::Webhook(p("hook"));
    let untrusted = TaskDraft { untrusted: true, ..exempt };
    assert!(!allowed(rights.may_create(&webhook, &untrusted, None)), "a webhook exempts no task");
}

#[test]
fn the_board_s_owner_supplies_input_waited_on_anyone_and_another_human_does_not() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let mine = task("sq-m", "alice", 1, 1, Some(ant("dev-c")));
    let start = TaskChange::AttemptStarted {
        ant: p("dev-c"),
        thread: thread(),
        machine: machine(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let mut active = Task::apply(Some(&mine), &event("sq-m", "dev-c", 2, start)).unwrap();
    active.attempt.as_mut().unwrap().fence = 9;
    let wait = WaitSpec { review_target: None, kind: WaitKind::Input, on: Some("bob".to_owned()), deadline: at(40) };
    let mut set = event("sq-m", "dev-c", 3, TaskChange::WaitSet { wait });
    set.fence = Some(9);
    let parked = Task::apply(Some(&active), &set).unwrap();
    let supply = TaskChange::InputSupplied { revision: 12, input: "icon.svg".to_owned() };

    assert!(rights.answers_for_anyone(&human()), "alice owns the board");
    for who in [human(), Requester::Human(p("bob")), by("dev-a"), by("boss")] {
        assert!(allowed(rights.may_change(&who, &parked, &supply)), "{who:?} supplies the input");
    }
    for who in [Requester::Human(p("carol")), by("dev-b"), by("dev-c"), by("alice")] {
        assert!(!rights.answers_for_anyone(&who), "{who:?} owns nothing");
        assert!(!allowed(rights.may_change(&who, &parked, &supply)), "{who:?} is refused");
    }
    let answered =
        |by: &str| TaskChange::WaitFired { outcome: WaitOutcome::Answered, output: None, answered_by: Some(p(by)) };
    assert!(allowed(rights.may_change(&by("dev-c"), &parked, &answered("alice"))), "the owner answered for another");
    assert!(!allowed(rights.may_change(&by("dev-c"), &parked, &answered("carol"))), "carol owns nothing");
    assert!(!allowed(rights.may_change(&human(), &parked, &answered("alice"))), "a firing stays the attempt's ant's");
}

#[test]
fn a_request_cannot_name_the_target_only_the_keeper_resolves() {
    let url = "https://hub.example/quang/ants#443";
    let wait = WaitSpec { kind: WaitKind::Review, on: None, deadline: at(40), review_target: Some(url.to_owned()) };
    let change = TaskChange::WaitSet { wait: wait.clone() };
    let mut request = TaskRequest::new(&by("dev-c"), TaskOp::Change { task: tid("sq-m"), change });
    request.fence = Some(9);
    let TaskRefusal::Invalid { why } = request.check_op().unwrap_err() else { panic!("a requester named a target") };
    assert!(why.contains("only the keeper"), "{why}");
    request.op = TaskOp::Change {
        task: tid("sq-m"),
        change: TaskChange::WaitSet { wait: WaitSpec { review_target: None, ..wait } },
    };
    assert!(request.check_op().is_ok());
}

#[test]
fn a_verified_admin_answers_for_anyone_and_an_unverified_human_does_not() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let mine = task("sq-m", "alice", 1, 1, Some(ant("dev-c")));
    let start = TaskChange::AttemptStarted {
        ant: p("dev-c"),
        thread: thread(),
        machine: machine(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let mut active = Task::apply(Some(&mine), &event("sq-m", "dev-c", 2, start)).unwrap();
    active.attempt.as_mut().unwrap().fence = 9;
    let wait = WaitSpec { review_target: None, kind: WaitKind::Input, on: Some("bob".to_owned()), deadline: at(40) };
    let mut set = event("sq-m", "dev-c", 3, TaskChange::WaitSet { wait });
    set.fence = Some(9);
    let parked = Task::apply(Some(&active), &set).unwrap();
    let supply = TaskChange::InputSupplied { revision: 12, input: "icon.svg".to_owned() };
    let carol = Requester::Human(p("carol"));

    assert!(allowed(rights.may_change_verified(&carol, &parked, &supply, Some(&p("carol")))), "carol is an admin");
    assert!(!allowed(rights.may_change_verified(&carol, &parked, &supply, Some(&p("dave")))), "dave's proof");
    assert!(!allowed(rights.may_change_verified(&carol, &parked, &supply, None)), "carol proved nothing");
    let dev_b = by("dev-b");
    assert!(!allowed(rights.may_change_verified(&dev_b, &parked, &supply, Some(&p("dev-b")))), "an ant is no admin");

    let answered =
        |by: &str| TaskChange::WaitFired { outcome: WaitOutcome::Answered, output: None, answered_by: Some(p(by)) };
    let fired = |admin: Option<&str>| {
        allowed(rights.may_change_verified(&by("dev-c"), &parked, &answered("carol"), admin.map(p).as_ref()))
    };
    assert!(fired(Some("carol")), "the keeper verified carol's answer");
    assert!(!fired(Some("dave")), "a proof of another admin");
    assert!(!fired(None), "carol's answer unproven");
    let human_fires = rights.may_change_verified(&carol, &parked, &answered("carol"), Some(&p("carol")));
    assert!(!allowed(human_fires), "a firing stays the attempt's ant's");
}

#[test]
fn a_link_is_replaced_by_the_keeper_alone() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let task = task("sq-a", "dev-c", 1, 1, Some(ant("dev-d")));
    let pull = |url: &str| Link::PullRequest { url: url.into(), number: Some(7), merged: None };
    let replace = TaskChange::LinkReplaced {
        from: pull("https://dev.example/o/r/pulls/7"),
        to: pull("https://dev.example/o/r#7"),
    };
    for who in [human(), by("dev-a"), by("boss"), by("dev-c"), by("dev-d")] {
        assert!(!allowed(rights.may_change(&who, &task, &replace)), "{who:?} replaces no link");
    }
}
