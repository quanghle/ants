//! Tests of the keeper's guards (requirement ants-r0ilb.24): a paused board refuses a new attempt from the first
//! request after the pause, and the queue drops its due entries within one repair while its live attempts and their
//! fired waits stay, then gives them back once resumed; a task whose third attempt ends lost stalls, due to no one,
//! until the board's lead assigns it again; and what a webhook creates is of untrusted origin, in the lead's triage
//! with no queue entry until the lead accepts it, which no other ant may.

use ants_proto::{BoardPause, WaitKind, WaitOutcome, WaitSpec};

use super::*;

/// Pause board `sq` as the human, or resume it, by writing it as `ants board` does.
pub(crate) async fn set_paused(stores: &Stores, paused: bool) {
    let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.paused = paused.then(|| BoardPause { by: ants_test_support::human(), at: Utc::now() });
    stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
}

#[tokio::test]
async fn a_paused_board_starts_no_new_attempt_while_its_live_attempts_go_on() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local_every(client.clone(), &js, None, Duration::from_millis(50)).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (running, _) = started_on(&asker, &stores, "Running").await;
    let (waiting, fence) = started_on(&asker, &stores, "Waiting").await;
    let deadline = Utc::now() + chrono::TimeDelta::hours(1);
    let wait = WaitSpec { review_target: None, kind: WaitKind::CiRun, on: Some("ci-1".to_owned()), deadline };
    let mut parked = change(&ant("dev-b"), &waiting, TaskChange::WaitSet { wait });
    parked.fence = Some(fence);
    applied(asker.ask(&parked).await.unwrap());
    let assigned = create(&human(), "Ready", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
    let (ready, _) = applied(asker.ask(&assigned).await.unwrap());
    let (pooled, _) = applied(asker.ask(&create(&human(), "Pooled", |_| {})).await.unwrap());
    assert_eq!(due_of(&stores, "dev-b", &ready).await, Some(DueReason::Ready));

    // The first start asked after the pause is refused, saying by whom and since when.
    set_paused(&stores, true).await;
    let TaskRefusal::BoardPaused { board, by, .. } =
        refusal(asker.ask(&change(&ant("dev-b"), &ready, started("dev-b"))).await.unwrap())
    else {
        panic!("not refused as paused")
    };
    assert_eq!((board.as_str(), by), ("sq", ants_test_support::human()));

    // Within one repair the due entries go; the running attempt stays, and its wait still fires.
    until_queued(&client, "the paused board's entries going", async || {
        due_of(&stores, "dev-b", &ready).await.is_none() && due_of(&stores, "backend", &pooled).await.is_none()
    })
    .await;
    assert_eq!(due_of(&stores, "dev-b", &running).await, Some(DueReason::Running));
    let mut fired = change(
        &ant("dev-b"),
        &waiting,
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None },
    );
    fired.fence = Some(fence);
    applied(asker.ask(&fired).await.unwrap());
    assert_eq!(due_of(&stores, "dev-b", &waiting).await, Some(DueReason::WaitFired));

    // Resumed, its tasks are due again within one repair, and start.
    set_paused(&stores, false).await;
    until_queued(&client, "the resumed board's entries coming back", async || {
        due_of(&stores, "dev-b", &ready).await.is_some() && due_of(&stores, "backend", &pooled).await.is_some()
    })
    .await;
    applied(asker.ask(&change(&ant("dev-b"), &ready, started("dev-b"))).await.unwrap());
}

#[tokio::test]
async fn a_task_whose_third_attempt_ends_lost_stalls_until_the_lead_assigns_it() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let assigned = create(&human(), "Flaky", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
    let (task, _) = applied(asker.ask(&assigned).await.unwrap());
    for n in 1..=ants_proto::MAX_MISSES {
        let (_, fence) = applied(asker.ask(&change(&ant("dev-b"), &task, started("dev-b"))).await.unwrap());
        let mut lost = change(&ant("dev-b"), &task, TaskChange::AttemptLost);
        lost.fence = Some(fence);
        applied(asker.ask(&lost).await.unwrap());
        let due = due_of(&stores, "dev-b", &task).await;
        if n < ants_proto::MAX_MISSES {
            assert_eq!(due, Some(DueReason::Ready), "due again after miss {n}");
        } else {
            assert_eq!(due, None, "stalled after miss {n}");
        }
    }
    let stalled = stores.task(&task).await.unwrap().unwrap().task;
    assert_eq!(stalled.state, TaskState::Stalled);
    assert_eq!(stalled.reason.as_deref(), Some("3 attempts ended lost or stalled"));

    // dev-b may not take it out of the stall; dev-a, the board's lead, may.
    let again = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: p("dev-b") }) };
    assert!(matches!(
        refusal(asker.ask(&change(&ant("dev-b"), &task, again.clone())).await.unwrap()),
        TaskRefusal::NotAllowed { .. }
    ));
    applied(asker.ask(&change(&ant("dev-a"), &task, again)).await.unwrap());
    assert_eq!(due_of(&stores, "dev-b", &task).await, Some(DueReason::Ready));
    assert_eq!(stores.task(&task).await.unwrap().unwrap().task.misses, 0);
}

#[tokio::test]
async fn what_a_webhook_creates_waits_in_the_lead_s_triage_until_accepted() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let ask = create(&Requester::Webhook(p("ci")), "Red CI on main", |d| d.area = Some("rust".to_owned()));
    assert!(matches!(&ask.op, TaskOp::Create { draft, .. } if !draft.untrusted), "its draft says nothing of trust");
    let (task, _) = applied(asker.ask(&ask).await.unwrap());
    let created = stores.task(&task).await.unwrap().unwrap().task;
    assert!(created.untrusted && created.in_triage(), "untrusted, in triage: {created:?}");
    assert_eq!(due_of(&stores, "backend", &task).await, None, "no pool entry while in triage");

    // A webhook names no one: an assignee is refused.
    let named = create(&Requester::Webhook(p("ci")), "Yours", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
    assert!(matches!(refusal(asker.ask(&named).await.unwrap()), TaskRefusal::NotAllowed { .. }));

    // dev-b may neither accept it nor take it; dev-a, the lead, accepts it, and it is due to the pool.
    let accept = |by: &str| change(&ant(by), &task, TaskChange::Accepted);
    assert!(matches!(refusal(asker.ask(&accept("dev-b")).await.unwrap()), TaskRefusal::NotAllowed { .. }));
    let take = change(
        &ant("dev-b"),
        &task,
        TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: p("dev-b") }) },
    );
    assert!(matches!(refusal(asker.ask(&take).await.unwrap()), TaskRefusal::NotAllowed { .. }));
    applied(asker.ask(&accept("dev-a")).await.unwrap());
    let accepted = stores.task(&task).await.unwrap().unwrap().task;
    assert_eq!(accepted.accepted.map(|a| a.by), Some(p("dev-a")));
    assert_eq!(due_of(&stores, "backend", &task).await, Some(DueReason::Pool));
}

#[tokio::test]
async fn a_recoverable_task_goes_back_to_the_pool_once_unless_its_ant_starts_it_first() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local_every(client.clone(), &js, None, Duration::from_millis(50)).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let marked = |title: &'static str| {
        create(&human(), title, |d| {
            d.assignee = Some(Assignee::Ant { ant: p("dev-b") });
            d.recoverable = true;
            d.area = Some("tasks".to_owned());
        })
    };
    let recover = || TaskChange::Recovered { reason: "[ants] dev-b is paused: back to the pool once".to_owned() };

    // Asked by the lead naming the last record read, it goes to the board's pool, the mark spent.
    let (moved, last) = applied(asker.ask(&marked("Moved")).await.unwrap());
    until_queued(&client, "the marked task due to its ant", async || {
        due_of(&stores, "dev-b", &moved).await == Some(DueReason::Ready)
    })
    .await;
    let before = Utc::now();
    let request = TaskRequest { last: Some(last), ..change(&ant("dev-a"), &moved, recover()) };
    applied(asker.ask(&request).await.unwrap());
    until_queued(&client, "the moved task in the pool", async || {
        due_of(&stores, "backend", &moved).await == Some(DueReason::Pool)
    })
    .await;
    assert_eq!(due_of(&stores, "dev-b", &moved).await, None);
    let pooled = entry_of(&stores, "backend", &moved).await.unwrap();
    assert!(pooled.since >= before, "the pool clock counts from the move, not the assignment: {}", pooled.since);
    let task = stores.task(&moved).await.unwrap().unwrap().task;
    assert!(task.assignee.is_none() && !task.recoverable);
    assert!(matches!(
        refusal(asker.ask(&change(&ant("dev-a"), &moved, recover())).await.unwrap()),
        TaskRefusal::WrongState { .. }
    ));

    // The ant starting it first keeps it: the lead's request names a record that has moved on.
    let (kept, last) = applied(asker.ask(&marked("Kept")).await.unwrap());
    applied(asker.ask(&change(&ant("dev-b"), &kept, started("dev-b"))).await.unwrap());
    let late = TaskRequest { last: Some(last), ..change(&ant("dev-a"), &kept, recover()) };
    assert!(matches!(asker.ask(&late).await.unwrap(), Some(TaskOutcome::Changed { .. })), "answered changed");
    let task = stores.task(&kept).await.unwrap().unwrap().task;
    assert!(task.assignee.as_ref().is_some_and(|a| a.is_ant(&p("dev-b"))) && task.live_attempt().is_some());

    // Its ant may not move it, nor may a member mark it.
    let (pinned, _) = applied(asker.ask(&marked("Own")).await.unwrap());
    assert!(matches!(
        refusal(asker.ask(&change(&ant("dev-b"), &pinned, recover())).await.unwrap()),
        TaskRefusal::NotAllowed { .. }
    ));
    let (plain, _) = applied(
        asker.ask(&create(&human(), "Plain", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }))).await.unwrap(),
    );
    let mark = TaskChange::Assigned { to: Some(Assignee::Ant { ant: p("dev-b") }), recoverable: true };
    assert!(matches!(
        refusal(asker.ask(&change(&ant("dev-b"), &plain, mark)).await.unwrap()),
        TaskRefusal::NotAllowed { .. }
    ));
    assert!(!stores.task(&plain).await.unwrap().unwrap().task.recoverable, "the member did not create it");
}
