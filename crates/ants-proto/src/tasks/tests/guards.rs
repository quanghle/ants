//! The guards on tasks: a task stalls at its third attempt ending lost or stalled, counted from its log, until a human
//! or its board's lead reopens or assigns it, which starts the count over; a task of untrusted origin waits in triage,
//! ready for no one, names nothing that reaches trusted work, and leaves triage only by a human or the lead; a webhook
//! only creates such tasks, on the board its subject names.

use super::*;
use crate::subject;

fn fenced(mut event: TaskEvent, fence: u64) -> TaskEvent {
    event.fence = Some(fence);
    event
}

/// `task` with an attempt of dev-b started at minute `minute` and settled at fence `fence`.
fn started(task: &Task, minute: u32, fence: u64) -> Task {
    let start = TaskChange::AttemptStarted {
        ant: p("dev-b"),
        thread: thread(),
        machine: machine(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let mut active = Task::apply(Some(task), &event(task.id.as_str(), "dev-b", minute, start)).unwrap();
    active.attempt.as_mut().unwrap().fence = fence;
    active
}

fn lost(task: &Task, minute: u32, fence: u64) -> Task {
    Task::apply(Some(task), &fenced(event(task.id.as_str(), "dev-b", minute, TaskChange::AttemptLost), fence)).unwrap()
}

fn interrupted(task: &Task, minute: u32, fence: u64) -> Task {
    let change = TaskChange::AttemptInterrupted;
    Task::apply(Some(task), &fenced(event(task.id.as_str(), "dev-b", minute, change), fence)).unwrap()
}

#[test]
fn attempts_their_daemon_s_orderly_stop_interrupted_count_no_miss_while_lost_ones_still_stall() {
    let open = task("sq-a", "alice", 1, 1, Some(ant("dev-b")));
    let first = lost(&started(&open, 2, 10), 3, 10);
    let mut task = first;
    for (i, fence) in [20, 30, 40].into_iter().enumerate() {
        let minute = 4 + 2 * u32::try_from(i).unwrap();
        task = interrupted(&started(&task, minute, fence), minute + 1, fence);
        assert_eq!((task.state, task.misses, task.assignee.clone()), (TaskState::Open, 1, Some(ant("dev-b"))));
        let attempt = task.attempt.as_ref().unwrap();
        assert_eq!(attempt.ended.as_ref().map(|e| e.end), Some(AttemptEnd::Interrupted));
    }
    let second = lost(&started(&task, 20, 50), 21, 50);
    assert_eq!((second.state, second.misses), (TaskState::Open, 2));
    let third = lost(&started(&second, 22, 60), 23, 60);
    assert_eq!((third.state, third.misses), (TaskState::Stalled, MAX_MISSES), "a lost attempt still counts");
}

#[test]
fn the_third_attempt_ending_lost_or_stalled_stalls_the_task_until_reopened_or_assigned() {
    let open = task("sq-a", "alice", 1, 1, Some(ant("dev-b")));
    let first = lost(&started(&open, 2, 10), 3, 10);
    assert_eq!((first.state, first.misses), (TaskState::Open, 1));
    let stall = TaskChange::Stalled { reason: "no declaration twice".into(), focus_seq: None };
    let second = Task::apply(Some(&started(&first, 4, 20)), &event("sq-a", "dev-a", 5, stall)).unwrap();
    assert_eq!((second.state, second.misses), (TaskState::Stalled, 2));
    let reassigned = Task::apply(
        Some(&second),
        &event("sq-a", "dev-a", 6, TaskChange::Assigned { recoverable: false, to: Some(ant("dev-b")) }),
    );
    let reassigned = reassigned.unwrap();
    assert_eq!((reassigned.state, reassigned.misses), (TaskState::Open, 0), "an assignment starts the count over");
    let mut task = reassigned;
    for (i, fence) in [30, 40].into_iter().enumerate() {
        let minute = 10 + 2 * u32::try_from(i).unwrap();
        task = lost(&started(&task, minute, fence), minute + 1, fence);
        assert_eq!((task.state, task.misses), (TaskState::Open, u32::try_from(i).unwrap() + 1));
    }
    let third = lost(&started(&task, 20, 50), 21, 50);
    assert_eq!((third.state, third.misses), (TaskState::Stalled, MAX_MISSES), "stalled rather than due again");
    assert_eq!(third.reason.as_deref(), Some("3 attempts ended lost or stalled"));
    let set = TaskSet::new([third.clone()]);
    let why = set.why(&third, at(22));
    assert_eq!(why, [NotReady::Stalled { misses: 3, why: Some("3 attempts ended lost or stalled".into()) }]);
    assert_eq!(
        why[0].to_string(),
        "it is stalled (3 attempts ended lost or stalled): a human or the board's lead reopens or assigns it"
    );
    let reopened =
        Task::apply(Some(&third), &event("sq-a", "alice", 23, TaskChange::Reopened { reason: None })).unwrap();
    assert_eq!((reopened.state, reopened.misses, reopened.reason), (TaskState::Open, 0, None));
    let events: Vec<TaskEvent> = vec![];
    assert_eq!(Task::fold(events.iter().map(|e| (1, e))), Ok(None));
}

#[test]
fn every_reader_folding_the_log_counts_the_same_misses() {
    let draft = TaskDraft { assignee: Some(ant("dev-b")), ..TaskDraft::new("Port the tabs", 1) };
    let mut events = vec![(1, event("sq-a", "alice", 1, TaskChange::Created { draft }))];
    for (n, seq) in [(0u32, 2u64), (1, 4), (2, 6)] {
        let start = TaskChange::AttemptStarted {
            ant: p("dev-b"),
            thread: thread(),
            machine: machine(),
            trails: Default::default(),
            channel: None,
            focus_seq: None,
        };
        events.push((seq, event("sq-a", "dev-b", 2 + 2 * n, start)));
        events.push((seq + 1, fenced(event("sq-a", "dev-b", 3 + 2 * n, TaskChange::AttemptLost), seq)));
    }
    let folded = Task::fold(events.iter().map(|(seq, e)| (*seq, e))).unwrap().unwrap();
    assert_eq!((folded.state, folded.misses, folded.attempts), (TaskState::Stalled, 3, 3));
}

#[test]
fn only_a_human_or_the_board_s_lead_takes_a_task_out_of_a_stall() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let mut stalled = task("sq-a", "dev-b", 1, 1, Some(ant("dev-b")));
    stalled.state = TaskState::Stalled;
    for change in
        [TaskChange::Reopened { reason: None }, TaskChange::Assigned { recoverable: false, to: Some(ant("dev-b")) }]
    {
        assert!(matches!(
            rights.may_change(&Requester::Ant(p("dev-b")), &stalled, &change),
            Err(TaskRefusal::NotAllowed { .. })
        ));
        assert_eq!(rights.may_change(&Requester::Ant(p("dev-a")), &stalled, &change), Ok(()), "the lead");
        assert_eq!(rights.may_change(&Requester::Human(p("alice")), &stalled, &change), Ok(()));
    }
}

fn untrusted(title: &str) -> TaskDraft {
    TaskDraft { untrusted: true, ..TaskDraft::new(title, 2) }
}

#[test]
fn a_task_of_untrusted_origin_waits_in_triage_until_a_human_or_the_lead_accepts_or_assigns_it() {
    let triaged = untrusted("CI is red").task(tid("sq-a"), &p("dev-b"), at(1)).unwrap();
    assert!(triaged.untrusted && triaged.in_triage());
    let set = TaskSet::new([triaged.clone()]);
    assert_eq!(set.why(&triaged, at(2)), [NotReady::Triage]);
    assert!(set.ready(at(2)).is_empty());
    let accepted = Task::apply(Some(&triaged), &event("sq-a", "dev-a", 3, TaskChange::Accepted)).unwrap();
    assert_eq!(accepted.accepted, Some(Acceptance { by: p("dev-a"), at: at(3) }));
    assert!(accepted.untrusted && !accepted.in_triage(), "its origin stays on the record");
    assert!(TaskSet::new([accepted.clone()]).is_ready(&accepted, at(4)));
    assert!(matches!(
        Task::apply(Some(&accepted), &event("sq-a", "dev-a", 4, TaskChange::Accepted)),
        Err(TaskRefusal::Invalid { .. })
    ));
    let assigned = Task::apply(
        Some(&triaged),
        &event("sq-a", "alice", 5, TaskChange::Assigned { recoverable: false, to: Some(ant("dev-b")) }),
    );
    assert_eq!(assigned.unwrap().accepted, Some(Acceptance { by: p("alice"), at: at(5) }), "assigning accepts it");

    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    for change in [
        TaskChange::Accepted,
        TaskChange::Assigned { recoverable: false, to: Some(ant("dev-b")) },
        TaskChange::Prioritized { priority: 0 },
    ] {
        assert!(
            matches!(
                rights.may_change(&Requester::Ant(p("dev-b")), &triaged, &change),
                Err(TaskRefusal::NotAllowed { .. })
            ),
            "its creator, not leading the board: {change:?}"
        );
        assert_eq!(rights.may_change(&Requester::Ant(p("dev-a")), &triaged, &change), Ok(()), "the lead");
        assert_eq!(rights.may_change(&Requester::Ant(p("boss")), &triaged, &change), Ok(()), "a lead above");
    }
    let note = TaskChange::Noted { note: "seen it fail twice".into() };
    assert_eq!(rights.may_change(&Requester::Ant(p("dev-b")), &triaged, &note), Ok(()));
}

#[test]
fn an_untrusted_creation_names_nothing_that_reaches_trusted_work() {
    let by = p("dev-b");
    let refused =
        |draft: TaskDraft, id: &str| matches!(draft.task(tid(id), &by, at(1)), Err(TaskRefusal::NotAllowed { .. }));
    assert!(refused(TaskDraft { assignee: Some(ant("dev-b")), ..untrusted("x") }, "sq-a"), "an assignee");
    assert!(refused(untrusted("x"), "sq-a.1"), "a parent, which would wait for it");
    let child_of = Dependency { kind: DepKind::ParentChild, on: tid("sq-b") };
    assert!(refused(TaskDraft { deps: vec![child_of], ..untrusted("x") }, "sq-a"));
    let blocked_by = Dependency { kind: DepKind::Blocks, on: tid("sq-b") };
    let related = Dependency { kind: DepKind::Related, on: tid("sq-c") };
    let own = TaskDraft { deps: vec![blocked_by, related], ..untrusted("x") };
    assert!(own.task(tid("sq-a"), &by, at(1)).is_ok(), "its own blocker and a related task change no other task");
}

#[test]
fn a_webhook_creates_only_untrusted_tasks_on_its_subject_s_board_and_changes_none() {
    let hook = Requester::Webhook(p("ci"));
    let create = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft: untrusted("CI is red") };
    let request = TaskRequest::new(&hook, create);
    assert!(request.webhook && !request.human);
    assert_eq!(request.requester(), hook);
    assert_eq!(request.subject(), "ants.taskadm.ci.sq.webhook");
    assert!(request.check_subject("ants.taskadm.ci.sq.webhook").is_ok());
    assert!(request.check_subject("ants.taskadm.ci.other.webhook").is_err(), "another board");
    assert!(request.check_subject("ants.taskadm.ci").is_err(), "as an ant");
    assert_eq!(subject::ALL_WEBHOOK_TASKADM_REQUESTS, "ants.taskadm.*.*.webhook");
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    assert!(!rights.manages(&hook));
    assert_eq!(rights.may_create(&hook, &untrusted("CI is red"), None), Ok(()));
    assert!(matches!(rights.may_create(&hook, &TaskDraft::new("x", 1), None), Err(TaskRefusal::NotAllowed { .. })));
    let triaged = untrusted("CI is red").task(tid("sq-a"), &p("ci"), at(1)).unwrap();
    let note = TaskChange::Noted { note: "again".into() };
    assert!(matches!(rights.may_change(&hook, &triaged, &note), Err(TaskRefusal::NotAllowed { .. })));
}
