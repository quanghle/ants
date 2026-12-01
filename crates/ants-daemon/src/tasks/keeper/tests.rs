//! Tests of the task keeper: it allots ids and stores a change only once it checked who may make it, its dependencies
//! and the one live attempt, on every task as the log holds it, so of two changes of one task made at once through two
//! keepers one is stored and the other answered `changed` or decided again; it answers a repeat with its first answer
//! and stores it once, drops a request on another's subject, keeps what is due to whom from the log, and a daemon
//! without credentials keeps the log itself with the same checks.

use ants_proto::{
    AntIdentity, DepKind, Dependency, DueReason, HumanEntry, NotReady, Requester, Resolution, TaskDraft, TaskState,
    Team,
};
use ants_test_support::{NatsServer, user as p};

use super::*;
use crate::bus;

/// eng (lead `boss`) holding backend (lead `dev-a`, with dev-b).
fn forest() -> TeamDirectory {
    let mut directory = TeamDirectory::default();
    directory.create(Team::new(p("eng"), p("boss"), ants_test_support::human()), None).unwrap();
    let mut backend = Team::new(p("backend"), p("dev-a"), ants_test_support::human());
    backend.members.push(p("dev-b"));
    directory.create(backend, Some(&p("eng"))).unwrap();
    directory
}

/// A bus with the stores of the tasks, board `sq` of team backend, the teams of [`forest`], the ants boss, dev-a,
/// dev-b and dev-c, and the human `human`.
async fn bus_with_board(server: &NatsServer) -> (async_nats::Client, jetstream::Context) {
    let (client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    for config in [
        crate::hub::tasks_config(),
        crate::hub::boards_config(),
        crate::hub::task_queue_config(),
        crate::hub::teams_config(),
    ] {
        js.create_stream(config).await.unwrap();
    }
    let humans = js.create_key_value(crate::hub::humans_config()).await.unwrap();
    let entry = HumanEntry::new(ants_test_support::human());
    humans.put(entry.key(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let identities = js.create_key_value(crate::hub::identities_config()).await.unwrap();
    for ant in ["boss", "dev-a", "dev-b", "dev-c"] {
        let record = AntIdentity::new(p(ant), format!("{ant}-id"), Utc::now());
        identities.put(ant, serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    }
    let teams = crate::teams::open(&js, None).await.unwrap();
    assert!(crate::teams::write(&teams, &forest(), 0).await.unwrap());
    let board = Board {
        prefix: "sq".parse().unwrap(),
        title: "Squid".to_owned(),
        description: None,
        team: p("backend"),
        owner: ants_test_support::human(),
        created_by: ants_test_support::human(),
        created_at: Utc::now(),
    };
    let boards = Stores::open(&js, None).await.unwrap().boards;
    boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    (client, js)
}

fn human() -> Requester {
    Requester::Human(ants_test_support::human())
}

fn ant(name: &str) -> Requester {
    Requester::Ant(p(name))
}

fn create(by: &Requester, title: &str, edit: impl FnOnce(&mut TaskDraft)) -> TaskRequest {
    let mut draft = TaskDraft::new(title, 2);
    edit(&mut draft);
    TaskRequest::new(by, TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft })
}

fn change(by: &Requester, task: &TaskId, change: TaskChange) -> TaskRequest {
    TaskRequest::new(by, TaskOp::Change { task: task.clone(), change })
}

fn applied(outcome: Option<TaskOutcome>) -> (TaskId, u64) {
    match outcome {
        Some(TaskOutcome::Applied { task, last }) => (task, last),
        other => panic!("{other:?} rather than applied"),
    }
}

fn refusal(outcome: Option<TaskOutcome>) -> TaskRefusal {
    match outcome {
        Some(TaskOutcome::Refused { refusal }) => refusal,
        other => panic!("{other:?} rather than a refusal"),
    }
}

fn started(ant: &str) -> TaskChange {
    TaskChange::AttemptStarted {
        ant: p(ant),
        thread: "019a7d2c-0000-7000-8000-000000000001".parse().unwrap(),
        machine: "m1".parse().unwrap(),
    }
}

/// Why task `task` is due to `holder`, None when it is not.
async fn due_of(stores: &Stores, holder: &str, task: &TaskId) -> Option<DueReason> {
    let due = stores.due(&p(holder)).await.unwrap();
    due.into_iter().find(|d| d.task == *task).map(|d| d.reason)
}

#[tokio::test]
async fn the_keeper_checks_each_change_and_answers_through_the_signer() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let serving = tokio::spawn(serve(client, js.clone(), None));
    let stores = Stores::open(&js, None).await.unwrap();
    let (a, _) = bus::connect(&server.url, None, None, &p("dev-b"), "test").await.unwrap();
    let (h, _) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();

    // A human creates a task; the keeper allots a base of three characters.
    let ask = create(&human(), "Port the fields", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
    let (epic, last) = applied(request(&h, &ask).await.unwrap());
    assert_eq!((epic.board().as_str(), epic.base().len(), epic.depth()), ("sq", 3, 0));
    assert_eq!(request(&h, &ask).await.unwrap(), Some(TaskOutcome::Applied { task: epic.clone(), last }));
    let history = stores.task(&epic).await.unwrap().unwrap();
    assert_eq!((history.events.len(), history.last), (1, last), "a repeat is stored once");
    assert_eq!(history.events[0].1.request, Some(ask.id));

    // The ant it is assigned to adds children, numbered on.
    let child = |title: &str| {
        let mut ask = create(&ant("dev-b"), title, |_| {});
        let TaskOp::Create { parent, .. } = &mut ask.op else { unreachable!() };
        *parent = Some(epic.clone());
        ask
    };
    let (first, _) = applied(request(&a, &child("One")).await.unwrap());
    let (second, _) = applied(request(&a, &child("Two")).await.unwrap());
    assert_eq!((first.path(), second.path()), (vec![1], vec![2]));

    // An ant without the right is refused, naming why.
    let (c, _) = bus::connect(&server.url, None, None, &p("dev-c"), "test").await.unwrap();
    let raise = change(&ant("dev-c"), &epic, TaskChange::Prioritized { priority: 0 });
    let TaskRefusal::NotAllowed { by, what } = refusal(request(&c, &raise).await.unwrap()) else { panic!() };
    assert_eq!((by, what), (p("dev-c"), format!("change {epic}, neither assigned to it nor its own")));

    // A dependency cycle is refused: the epic waits for its children, so a child blocked by it never is ready.
    let blocks =
        |on: &TaskId| TaskChange::DependencyAdded { dep: Dependency { kind: DepKind::Blocks, on: on.clone() } };
    let cycle = refusal(request(&a, &change(&ant("dev-b"), &first, blocks(&epic))).await.unwrap());
    assert_eq!(cycle, TaskRefusal::Cycle { path: vec![first.clone(), epic.clone(), first.clone()] });

    // A request naming a last record no longer the task's is answered changed.
    let mut stale = change(&human(), &epic, TaskChange::Prioritized { priority: 1 });
    stale.last = Some(last - 1);
    assert_eq!(request(&h, &stale).await.unwrap(), Some(TaskOutcome::Changed { task: epic.clone() }));

    // An attempt starts only on a ready task: the epic waits for its children.
    let start = change(&ant("dev-b"), &epic, started("dev-b"));
    let TaskRefusal::NotReady { reasons, .. } = refusal(request(&a, &start).await.unwrap()) else { panic!() };
    assert_eq!(reasons.len(), 2);
    assert!(matches!(&reasons[0], NotReady::OpenChild { task, .. } if *task == first));

    // A request on another's subject, or a human's asked for on an ant's, is dropped.
    let forged = change(&human(), &epic, TaskChange::Prioritized { priority: 4 });
    a.publish(subject::taskadm(&p("dev-b")), serde_json::to_vec(&forged).unwrap().into()).await.unwrap();
    a.flush().await.unwrap();
    let ping = change(&ant("dev-b"), &first, TaskChange::Noted { note: "after the forgery".to_owned() });
    applied(request(&a, &ping).await.unwrap());
    assert_eq!(stores.task(&epic).await.unwrap().unwrap().task.priority, 2, "the forged request changed nothing");
    serving.abort();
}

#[tokio::test]
async fn two_keepers_store_one_of_two_changes_of_a_task_made_at_once() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let (one, two) = (Keeper::open(&js, None).await.unwrap(), Keeper::open(&js, None).await.unwrap());
    let ask = create(&human(), "Contended", |d| d.assignee = Some(Assignee::Team { team: p("backend") }));
    let Ok(TaskOutcome::Applied { task, last }) = one.answer(&ask).await else { panic!() };

    // Both name the task's last record: one is stored, the other answered changed.
    let mut raise = change(&human(), &task, TaskChange::Prioritized { priority: 0 });
    let mut lower = change(&human(), &task, TaskChange::Prioritized { priority: 4 });
    (raise.last, lower.last) = (Some(last), Some(last));
    let (a, b) = tokio::join!(one.answer(&raise), two.answer(&lower));
    let outcomes = [a.unwrap(), b.unwrap()];
    let stored = outcomes.iter().filter(|o| matches!(o, TaskOutcome::Applied { .. })).count();
    let changed = outcomes.iter().filter(|o| **o == TaskOutcome::Changed { task: task.clone() }).count();
    assert_eq!((stored, changed), (1, 1), "{outcomes:?}");
    let history = one.stores().task(&task).await.unwrap().unwrap();
    assert_eq!(history.events.len(), 2);

    // An ant's attempt started twice at once, naming no last record: one starts, the other is decided on the log with
    // it and refused, never stored beside it.
    let start_a = change(&ant("dev-b"), &task, started("dev-b"));
    let start_b = change(&ant("dev-b"), &task, started("dev-b"));
    let (a, b) = tokio::join!(one.answer(&start_a), two.answer(&start_b));
    let outcomes = [a.unwrap(), b.unwrap()];
    let fences: Vec<u64> = outcomes
        .iter()
        .filter_map(|o| if let TaskOutcome::Applied { last, .. } = o { Some(*last) } else { None })
        .collect();
    assert_eq!(fences.len(), 1, "{outcomes:?}");
    let refused =
        outcomes.iter().find_map(|o| if let TaskOutcome::Refused { refusal } = o { Some(refusal) } else { None });
    assert!(matches!(refused, Some(TaskRefusal::LiveAttempt { fence, .. }) if *fence == fences[0]), "{outcomes:?}");
    let now = one.stores().task(&task).await.unwrap().unwrap().task;
    let live = now.live_attempt().map(|a| a.fence);
    assert_eq!((now.state, now.attempts, live), (TaskState::Active, 1, Some(fences[0])));

    // Two creations at once get two ids.
    let (x, y) = (create(&human(), "X", |_| {}), create(&human(), "Y", |_| {}));
    let (x, y) = tokio::join!(one.answer(&x), two.answer(&y));
    let ids: Vec<_> = [x.unwrap(), y.unwrap()]
        .into_iter()
        .map(|o| if let TaskOutcome::Applied { task, .. } = o { task } else { panic!("{o:?}") })
        .collect();
    assert_ne!(ids[0], ids[1]);
}

#[tokio::test]
async fn the_queue_holds_what_is_due_to_whom_as_the_log_tells() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let ask = |request: TaskRequest| {
        let asker = asker.clone();
        async move { applied(asker.ask(&request).await.unwrap()) }
    };

    // Assigned and ready: due to the ant; unassigned: to its board's team's pool.
    let (blocker, _) = ask(create(&human(), "First", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-a") }))).await;
    assert_eq!(due_of(&stores, "dev-a", &blocker).await, Some(DueReason::Ready));
    let blocked_by = vec![Dependency { kind: DepKind::Blocks, on: blocker.clone() }];
    let (pooled, _) = ask(create(&human(), "Then", |d| d.deps = blocked_by)).await;
    assert_eq!(due_of(&stores, "backend", &pooled).await, None, "blocked");

    // The blocker closing makes the blocked task due; the blocker no longer is.
    let close = TaskChange::Closed { resolution: Resolution::Done, reason: "done".to_owned() };
    ask(change(&ant("dev-a"), &blocker, close)).await;
    assert_eq!(due_of(&stores, "dev-a", &blocker).await, None);
    assert_eq!(due_of(&stores, "backend", &pooled).await, Some(DueReason::Pool));

    // An attempt started takes it out of the pool; a wait fired makes it due to the attempt's ant.
    let (_, fence) = ask(change(&ant("dev-b"), &pooled, started("dev-b"))).await;
    assert_eq!(due_of(&stores, "backend", &pooled).await, None);
    let wait = ants_proto::WaitSpec {
        kind: ants_proto::WaitKind::Time,
        on: None,
        deadline: Utc::now() + chrono::TimeDelta::hours(1),
    };
    let mut park = change(&ant("dev-b"), &pooled, TaskChange::WaitSet { wait });
    park.fence = Some(fence);
    ask(park).await;
    assert_eq!(due_of(&stores, "dev-b", &pooled).await, None);
    let fired = TaskChange::WaitFired { outcome: ants_proto::WaitOutcome::Deadline };
    let mut fire = change(&ant("dev-b"), &pooled, fired);
    fire.fence = Some(fence);
    ask(fire).await;
    assert_eq!(due_of(&stores, "dev-b", &pooled).await, Some(DueReason::WaitFired));

    // A queue entry lost or left behind is written again from the log.
    let entry = stores.due(&p("dev-b")).await.unwrap().remove(0);
    stores.queue.delete(entry.key()).await.unwrap();
    let mut ghost = entry.clone();
    ghost.holder = Assignee::Ant { ant: p("dev-c") };
    stores.queue.put(ghost.key(), serde_json::to_vec(&ghost).unwrap()).await.unwrap();
    let keeper = Keeper::open(&js, None).await.unwrap();
    assert_eq!(keeper.repair().await.unwrap(), 2);
    assert_eq!(due_of(&stores, "dev-b", &pooled).await, Some(DueReason::WaitFired));
    assert_eq!(due_of(&stores, "dev-c", &pooled).await, None);
    assert_eq!(keeper.repair().await.unwrap(), 0, "nothing more to write");
}

#[tokio::test]
async fn a_daemon_without_credentials_keeps_the_log_with_the_same_checks() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let ask = create(&ant("dev-c"), "Mine", |_| {});
    let Some(TaskOutcome::Applied { task, .. }) = asker.ask(&ask).await.unwrap() else { panic!() };
    let assign = change(&ant("dev-c"), &task, TaskChange::Assigned { to: Some(Assignee::Team { team: p("eng") }) });
    let TaskRefusal::NotAllowed { what, .. } = refusal(asker.ask(&assign).await.unwrap()) else { panic!() };
    assert_eq!(what, "assign a task to a team or a human; the board's lead does");
    let ghost = change(&ant("dev-c"), &task, TaskChange::Assigned { to: Some(Assignee::Ant { ant: p("ghost") }) });
    assert_eq!(
        refusal(asker.ask(&ghost).await.unwrap()),
        TaskRefusal::Invalid { why: "no ant ghost on the bus".to_owned() }
    );
    let elsewhere = TaskRequest::new(
        &human(),
        TaskOp::Create { board: "zz".parse().unwrap(), parent: None, draft: TaskDraft::new("Nowhere", 2) },
    );
    assert_eq!(
        refusal(asker.ask(&elsewhere).await.unwrap()),
        TaskRefusal::NoSuchBoard { board: "zz".parse().unwrap() }
    );
}
