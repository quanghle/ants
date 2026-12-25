//! Tests of the task keeper: it allots ids and stores a change only once it checked who may make it, its dependencies
//! and the one live attempt, on every task as the log holds it, so of two changes of one task made at once through two
//! keepers one is stored and the other answered `changed` or decided again; it answers a repeat with its first answer
//! and stores it once, a keeper started on a log too, drops a request on another's subject, keeps what is due to whom
//! and what each ant holds from the log, and a daemon without credentials keeps the log itself with the same checks,
//! writing the queue again from it as the signer does; it makes the review tasks a board's policy names, and keeps
//! the trail rule of an attempt.

use std::sync::Arc;

use ants_proto::{
    AntIdentity, DepKind, Dependency, DueReason, HumanEntry, NotReady, Requester, Resolution, TaskDraft, TaskDue,
    TaskState, Team,
};
use ants_test_support::{NatsServer, user as p};

use super::*;
use crate::bus::{self, relayed};

/// Share the local keeper with MCP after the forge has announced its origin.
pub(crate) fn announced(asker: &Asker, origin: &str) -> Keeping {
    asker.local.as_ref().unwrap().set_forge(Some(origin.to_owned()));
    Keeping(Way::Signer(asker.clone()))
}

/// eng (lead `boss`) holding backend (lead `dev-a`, with dev-b).
pub(crate) fn forest() -> TeamDirectory {
    let mut directory = TeamDirectory::default();
    directory.create(Team::new(p("eng"), p("boss"), ants_test_support::human()), None).unwrap();
    let mut backend = Team::new(p("backend"), p("dev-a"), ants_test_support::human());
    backend.members.push(p("dev-b"));
    directory.create(backend, Some(&p("eng"))).unwrap();
    directory
}

/// A bus with the stores of the tasks, board `sq` of team backend, the teams of [`forest`], the ants boss, dev-a,
/// dev-b and dev-c, and the human `human`.
pub(crate) async fn bus_with_board(server: &NatsServer) -> (async_nats::Client, jetstream::Context) {
    let (client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    with_board(&js).await;
    (client, js)
}

/// Wait up to 5 s for `holds` to hold, asked again as the task queue stores an entry or deletes one, as heard on `client`.
pub(crate) async fn until_queued(client: &async_nats::Client, what: &str, mut holds: impl AsyncFnMut() -> bool) {
    // Subscribed before the first look, so that no change after it goes unheard.
    let mut queued =
        relayed::subscribe(client, ants_proto::subject::kv_all(ants_proto::TASK_QUEUE_BUCKET)).await.unwrap();
    client.flush().await.unwrap();
    let looking = async {
        while !holds().await {
            queued.next().await;
        }
    };
    let bound = Duration::from_secs(5);
    assert!(tokio::time::timeout(bound, looking).await.is_ok(), "{what} did not happen within {bound:?}");
}

/// Make the stores and records of [`bus_with_board`] on `js`, keeping the humans and identities buckets a hub's
/// initialization made.
pub(crate) async fn with_board(js: &jetstream::Context) {
    for config in [
        crate::hub::tasks_config(),
        crate::hub::boards_config(),
        crate::hub::task_queue_config(),
        crate::hub::teams_config(),
    ] {
        js.create_stream(config).await.unwrap();
    }
    let kv = async |config: jetstream::kv::Config| match js.get_key_value(&config.bucket).await {
        Ok(kv) => kv,
        Err(_) => js.create_key_value(config).await.unwrap(),
    };
    let humans = kv(crate::hub::humans_config()).await;
    let entry = HumanEntry::new(ants_test_support::human());
    humans.put(entry.key(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let identities = kv(crate::hub::identities_config()).await;
    for ant in ["boss", "dev-a", "dev-b", "dev-c"] {
        let record = AntIdentity::new(p(ant), format!("{ant}-id"), Utc::now());
        identities.put(ant, serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    }
    let teams = crate::teams::open(js, None).await.unwrap();
    assert!(crate::teams::write(&teams, &forest(), 0).await.unwrap());
    add_board(js, "sq").await;
}

/// Make board `prefix` of team backend on `js`, whose stores [`with_board`] made.
pub(crate) async fn add_board(js: &jetstream::Context, prefix: &str) {
    let board = Board {
        prefix: prefix.parse().unwrap(),
        title: if prefix == "sq" { "Squid".to_owned() } else { format!("Board {prefix}") },
        description: None,
        team: p("backend"),
        owner: ants_test_support::human(),
        created_by: ants_test_support::human(),
        created_at: Utc::now(),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    };
    let boards = Stores::open(js, None).await.unwrap().boards;
    boards.put(prefix, serde_json::to_vec(&board).unwrap()).await.unwrap();
}

pub(crate) fn human() -> Requester {
    Requester::Human(ants_test_support::human())
}

fn ant(name: &str) -> Requester {
    Requester::Ant(p(name))
}

pub(crate) fn create(by: &Requester, title: &str, edit: impl FnOnce(&mut TaskDraft)) -> TaskRequest {
    create_on("sq", by, title, edit)
}

/// [`create`] on board `board`.
pub(crate) fn create_on(board: &str, by: &Requester, title: &str, edit: impl FnOnce(&mut TaskDraft)) -> TaskRequest {
    let mut draft = TaskDraft::new(title, 2);
    edit(&mut draft);
    TaskRequest::new(by, TaskOp::Create { board: board.parse().unwrap(), parent: None, draft })
}

fn change(by: &Requester, task: &TaskId, change: TaskChange) -> TaskRequest {
    TaskRequest::new(by, TaskOp::Change { task: task.clone(), change })
}

pub(crate) fn applied(outcome: Option<TaskOutcome>) -> (TaskId, u64) {
    match outcome {
        Some(TaskOutcome::Applied { task, last }) => (task, last),
        other => panic!("{other:?} rather than applied"),
    }
}

/// Hold a dispatcher's start at the real local keeper until the test releases it.
#[derive(Debug, Clone)]
pub(crate) struct Gate {
    pub entered: Arc<tokio::sync::Notify>,
    pub release: Arc<tokio::sync::Semaphore>,
    pub note_intake: tokio::sync::watch::Sender<Option<bool>>,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Semaphore::new(0)),
            note_intake: tokio::sync::watch::channel(None).0,
        }
    }
}

/// How a local keeping's ask goes wrong, as a keeper whose reply is late or lost makes it go
/// ([`Keeping::fail_next`]).
#[derive(Clone)]
pub(crate) enum Fault {
    /// The keeper stores the change, but its answer never arrives.
    Lost,
    /// No keeper answers yet: the request is kept here, for the test to have it answered later, a late answer.
    Unanswered(Arc<std::sync::Mutex<Vec<TaskRequest>>>),
    /// The dispatcher is still awaiting the keeper: hold its request and release the ask when told.
    Blocked(Arc<std::sync::Mutex<Vec<TaskRequest>>>, Arc<tokio::sync::Notify>),
    /// The keeper answers that the request expired, storing nothing.
    Expired,
}

impl Fault {
    pub(super) async fn ask(self, asker: &Asker, request: &TaskRequest) -> Result<Option<TaskOutcome>> {
        match self {
            Self::Lost => asker.ask(request).await.map(|_| None),
            Self::Unanswered(held) => {
                held.lock().unwrap().push(request.clone());
                Ok(None)
            }
            Self::Blocked(held, release) => {
                held.lock().unwrap().push(request.clone());
                release.notified().await;
                Ok(None)
            }
            Self::Expired => Ok(Some(TaskOutcome::Refused { refusal: TaskRefusal::Expired })),
        }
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
        thread: thread(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    }
}

/// The entry of task `task` under `holder`, None when it has none.
async fn entry_of(stores: &Stores, holder: &str, task: &TaskId) -> Option<TaskDue> {
    let due = stores.due(&p(holder)).await.unwrap();
    due.into_iter().find(|d| d.task == *task)
}

/// Why task `task` is under `holder`, due or held, None when it is not.
async fn due_of(stores: &Stores, holder: &str, task: &TaskId) -> Option<DueReason> {
    entry_of(stores, holder, task).await.map(|d| d.reason)
}

fn thread() -> ants_proto::ThreadId {
    "019a7d2c-0000-7000-8000-000000000001".parse().unwrap()
}

#[tokio::test]
async fn the_keeper_checks_each_change_and_answers_through_the_signer() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let serving = tokio::spawn(serve(client, js.clone(), None, None));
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
async fn the_queue_holds_what_is_due_to_whom_and_what_each_ant_holds_as_the_log_tells() {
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
    let close = TaskChange::closed(Resolution::Done, "done", None);
    ask(change(&ant("dev-a"), &blocker, close)).await;
    assert_eq!(due_of(&stores, "dev-a", &blocker).await, None);
    assert_eq!(due_of(&stores, "backend", &pooled).await, Some(DueReason::Pool));

    // An attempt started takes it out of the pool: its ant holds it, running, under the attempt's fence and thread.
    let (_, fence) = ask(change(&ant("dev-b"), &pooled, started("dev-b"))).await;
    assert_eq!(due_of(&stores, "backend", &pooled).await, None);
    let running = entry_of(&stores, "dev-b", &pooled).await.unwrap();
    assert_eq!((running.reason, running.fence, running.wait.as_ref()), (DueReason::Running, Some(fence), None));
    assert_eq!(running.thread, Some(thread()));
    assert!(!running.is_due(), "held, not due");

    // A wait set parks it, carrying what it waits on; the wait fired makes it due to the attempt's ant again.
    let wait = ants_proto::WaitSpec {
        review_target: None,
        kind: ants_proto::WaitKind::PullRequest,
        on: Some("udp/solid-squid#7".to_owned()),
        deadline: Utc::now() + chrono::TimeDelta::hours(1),
    };
    let mut park = change(&ant("dev-b"), &pooled, TaskChange::WaitSet { wait: wait.clone() });
    park.fence = Some(fence);
    ask(park).await;
    let parked = entry_of(&stores, "dev-b", &pooled).await.unwrap();
    assert_eq!((parked.reason, parked.fence, parked.wait.as_ref()), (DueReason::Parked, Some(fence), Some(&wait)));
    let fired = TaskChange::WaitFired { outcome: ants_proto::WaitOutcome::Deadline, output: None, answered_by: None };
    let mut fire = change(&ant("dev-b"), &pooled, fired);
    fire.fence = Some(fence);
    ask(fire).await;
    let woken = entry_of(&stores, "dev-b", &pooled).await.unwrap();
    assert_eq!((woken.reason, woken.wait.as_ref()), (DueReason::WaitFired, Some(&wait)));
    assert!(woken.is_due());

    // Lost or stale entries of every kind are written again from the log: a running and a parked one beside the fired.
    let (run, _) = ask(create(&human(), "Run", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }))).await;
    let (_, run_fence) = ask(change(&ant("dev-b"), &run, started("dev-b"))).await;
    let (wait_on, _) = ask(create(&human(), "Wait", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }))).await;
    let (_, wait_fence) = ask(change(&ant("dev-b"), &wait_on, started("dev-b"))).await;
    let mut park = change(&ant("dev-b"), &wait_on, TaskChange::WaitSet { wait: wait.clone() });
    park.fence = Some(wait_fence);
    ask(park).await;
    let held = stores.due(&p("dev-b")).await.unwrap();
    let reasons: Vec<_> = held.iter().map(|d| (d.task.clone(), d.reason)).collect();
    let mut kept = held.clone();
    kept.sort_by(ants_proto::due_order);
    assert_eq!(held, kept, "read in the order a daemon takes them, what is held last");
    assert_eq!(held[0].task, pooled, "{reasons:?}");
    assert_eq!(held.iter().filter(|d| d.is_due()).count(), 1, "{reasons:?}");
    for entry in &held {
        stores.queue.delete(entry.key()).await.unwrap();
    }
    let mut ghost = held[0].clone();
    ghost.holder = Assignee::Ant { ant: p("dev-c") };
    stores.queue.put(ghost.key(), serde_json::to_vec(&ghost).unwrap()).await.unwrap();
    let keeper = Keeper::open(&js, None).await.unwrap();
    assert_eq!(keeper.repair().await.unwrap(), 4);
    assert_eq!(stores.due(&p("dev-b")).await.unwrap().len(), 3);
    assert_eq!(due_of(&stores, "dev-b", &pooled).await, Some(DueReason::WaitFired));
    assert_eq!(
        entry_of(&stores, "dev-b", &run).await.map(|d| (d.reason, d.fence)),
        Some((DueReason::Running, Some(run_fence)))
    );
    assert_eq!(due_of(&stores, "dev-b", &wait_on).await, Some(DueReason::Parked));
    assert_eq!(due_of(&stores, "dev-c", &pooled).await, None);
    assert_eq!(keeper.repair().await.unwrap(), 0, "nothing more to write");
}

/// A task assigned to dev-b, which starts an attempt on it: the task and the attempt's fence.
async fn started_on(asker: &Asker, stores: &Stores, title: &str) -> (TaskId, u64) {
    let assigned = create(&human(), title, |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
    let (task, _) = applied(asker.ask(&assigned).await.unwrap());
    let (_, fence) = applied(asker.ask(&change(&ant("dev-b"), &task, started("dev-b"))).await.unwrap());
    assert_eq!(due_of(stores, "dev-b", &task).await, Some(DueReason::Running));
    (task, fence)
}

#[tokio::test]
async fn a_new_thread_starts_only_in_the_channel_its_board_names_and_a_thread_kept_keeps_its_own() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (ops, dev): (ants_proto::ChannelId, ants_proto::ChannelId) = ("ops".parse().unwrap(), "dev".parse().unwrap());
    let name = async |channel: &ants_proto::ChannelId| {
        let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
        board.channel = Some(channel.clone());
        stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    };
    let start = |task: &TaskId, channel: &ants_proto::ChannelId| {
        let mut started = started("dev-b");
        if let TaskChange::AttemptStarted { channel: on, .. } = &mut started {
            *on = Some(channel.clone());
        }
        change(&ant("dev-b"), task, started)
    };
    name(&ops).await;
    let assigned = create(&human(), "Channelled", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
    let (task, _) = applied(asker.ask(&assigned).await.unwrap());

    let TaskRefusal::Invalid { why } = refusal(asker.ask(&start(&task, &dev)).await.unwrap()) else { panic!() };
    assert_eq!(why, "board sq names channel ops, not dev, where a new thread of its tasks starts");
    let (_, fence) = applied(asker.ask(&start(&task, &ops)).await.unwrap());
    let channel = |history: ants_client::tasks::TaskHistory| history.task.thread_channel(&thread()).cloned();
    assert_eq!(channel(stores.task(&task).await.unwrap().unwrap()), Some(ops.clone()));

    name(&dev).await;
    let mut lost = change(&ant("dev-b"), &task, TaskChange::AttemptLost);
    lost.fence = Some(fence);
    applied(asker.ask(&lost).await.unwrap());
    applied(asker.ask(&start(&task, &ops)).await.unwrap());
    assert_eq!(channel(stores.task(&task).await.unwrap().unwrap()), Some(ops), "its thread keeps its channel");
}

#[tokio::test]
async fn an_attempt_ended_leaves_the_task_to_whom_it_is_due_or_to_none() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let ask = |request: TaskRequest| {
        let asker = asker.clone();
        async move { applied(asker.ask(&request).await.unwrap()) }
    };
    let under = |task: &TaskId, end: TaskChange, fence: u64| {
        let mut request = change(&ant("dev-b"), task, end);
        request.fence = Some(fence);
        request
    };

    // Closed: due to none.
    let (closed, fence) = started_on(&asker, &stores, "Closed").await;
    let mut link = under(&closed, TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() }, fence);
    link.thread_id = Some(thread());
    ask(link).await;
    ask(under(&closed, TaskChange::closed(Resolution::Done, "done", None), fence)).await;
    assert!(entry_of(&stores, "dev-b", &closed).await.is_none());

    // Released to none: back to the board's team's pool.
    let (released, fence) = started_on(&asker, &stores, "Released").await;
    ask(under(&released, TaskChange::Released { reason: "elsewhere".to_owned(), to: None }, fence)).await;
    assert!(entry_of(&stores, "dev-b", &released).await.is_none());
    assert_eq!(due_of(&stores, "backend", &released).await, Some(DueReason::Pool));

    // Lost: open again with its assignee kept, so due to the ant once more.
    let (lost, fence) = started_on(&asker, &stores, "Lost").await;
    ask(under(&lost, TaskChange::AttemptLost, fence)).await;
    let again = entry_of(&stores, "dev-b", &lost).await.unwrap();
    assert_eq!((again.reason, again.fence), (DueReason::Ready, None));

    // Stalled: not ready, due to none.
    let (stalled, fence) = started_on(&asker, &stores, "Stalled").await;
    ask(under(&stalled, TaskChange::Stalled { reason: "nothing moves".to_owned(), focus_seq: None }, fence)).await;
    assert!(entry_of(&stores, "dev-b", &stalled).await.is_none());
    assert_eq!(due_of(&stores, "backend", &stalled).await, None);
}

#[tokio::test]
async fn a_daemon_without_credentials_keeps_the_log_with_the_same_checks() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let ask = create(&ant("dev-c"), "Mine", |_| {});
    let Some(TaskOutcome::Applied { task, .. }) = asker.ask(&ask).await.unwrap() else { panic!() };
    let assign = change(
        &ant("dev-c"),
        &task,
        TaskChange::Assigned { recoverable: false, to: Some(Assignee::Team { team: p("eng") }) },
    );
    let TaskRefusal::NotAllowed { what, .. } = refusal(asker.ask(&assign).await.unwrap()) else { panic!() };
    assert_eq!(what, "assign a task to a team or a human; the board's lead does");
    let ghost = change(
        &ant("dev-c"),
        &task,
        TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: p("ghost") }) },
    );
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

#[tokio::test]
async fn a_daemon_keeping_the_log_writes_the_queue_again_as_the_signer_does() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let every = Duration::from_millis(50);
    let asker = Asker::local_every(client.clone(), &js, None, every).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (now, _) = applied(asker.ask(&create(&human(), "Now", |_| {})).await.unwrap());
    let until = Utc::now() + chrono::TimeDelta::milliseconds(250);
    let deferred = create(&human(), "Later", |d| {
        d.assignee = Some(Assignee::Ant { ant: p("dev-a") });
        d.defer_until = Some(until);
    });
    let (later, _) = applied(asker.ask(&deferred).await.unwrap());
    let before_its_time = due_of(&stores, "dev-a", &later).await;
    // Under load the time may come before the read ends, the task then rightly due: only a read ended before it
    // proves the deferral.
    if Utc::now() < until {
        assert_eq!(before_its_time, None, "deferred");
    }
    let pooled = entry_of(&stores, "backend", &now).await.unwrap();
    stores.queue.delete(pooled.key()).await.unwrap();

    // With no change asked for, the deferred task's time coming makes it due and the lost entry is written again.
    until_queued(&client, "the queue being written again", async || {
        due_of(&stores, "dev-a", &later).await.is_some() && due_of(&stores, "backend", &now).await.is_some()
    })
    .await;
    assert_eq!(due_of(&stores, "dev-a", &later).await, Some(DueReason::Ready));
    assert_eq!(due_of(&stores, "backend", &now).await, Some(DueReason::Pool));
}

#[tokio::test]
async fn a_keeper_started_on_a_log_answers_repeats_from_it_and_decides_on_every_task() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let first = Keeper::open(&js, None).await.unwrap();
    let ask = create(&human(), "Epic", |_| {});
    let Ok(TaskOutcome::Applied { task: epic, .. }) = first.answer(&ask).await else { panic!() };
    let mut child = create(&human(), "Child", |_| {});
    let TaskOp::Create { parent, .. } = &mut child.op else { unreachable!() };
    *parent = Some(epic.clone());
    let Ok(TaskOutcome::Applied { task: one, .. }) = first.answer(&child).await else { panic!() };
    let raise = change(&human(), &epic, TaskChange::Prioritized { priority: 0 });
    let Ok(TaskOutcome::Applied { last, .. }) = first.answer(&raise).await else { panic!() };

    // A keeper started afterwards, as `ants signer` does on reconnecting, holds the log from its last records.
    let second = Keeper::open(&js, None).await.unwrap();
    assert_eq!(second.answer(&raise).await.unwrap(), TaskOutcome::Applied { task: epic.clone(), last }, "a repeat");
    assert_eq!(second.stores().task(&epic).await.unwrap().unwrap().events.len(), 2, "stored once");
    let mut stale = change(&human(), &epic, TaskChange::Prioritized { priority: 3 });
    stale.last = Some(last - 1);
    assert_eq!(second.answer(&stale).await.unwrap(), TaskOutcome::Changed { task: epic.clone() });
    let mut another = create(&human(), "Another child", |_| {});
    let TaskOp::Create { parent, .. } = &mut another.op else { unreachable!() };
    *parent = Some(epic.clone());
    let Ok(TaskOutcome::Applied { task: two, .. }) = second.answer(&another).await else { panic!() };
    assert_eq!((one.to_string(), two.to_string()), (format!("{epic}.1"), format!("{epic}.2")), "numbered on");
    // The first keeper, behind by a change, catches up before deciding.
    let mut lower = change(&human(), &epic, TaskChange::Prioritized { priority: 4 });
    lower.last = Some(last);
    let Ok(TaskOutcome::Applied { .. }) = first.answer(&lower).await else { panic!() };
}

mod admins;
mod blocker_ledger;
mod duplicates;
mod forge_waits;
pub(crate) mod guards;
mod milestone_reads;
mod milestone_rounds;
mod milestones;
mod queue_policy;
mod reads;
mod results;
mod reviews;
mod start_policy;
mod trails;
mod watches;
