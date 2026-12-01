//! The task log under the credentials each holds: a human writes a board by compare-and-set and asks for tasks, an ant
//! asks to start, park and close an attempt, and the keeper in `ants signer`, with the signer's own credentials,
//! checks and appends each change, reading the team directory, the identities and the humans' entries, writes and
//! deletes the queue's entries, and answers each on its requester's inbox; the ant and the human read the tasks and
//! the queue with their own; and the dispatcher of an ant, on the ant's credentials, watches its queue and its team's,
//! starts the attempt of a task a human assigns it and of a pool task of its area, by the signer's keeper, and wakes
//! the ant in its inbox on each attempt's thread.

use ants_daemon::pause::Pause;
use ants_daemon::pool::SessionStore;
use ants_daemon::provider::wake::OwnWakes;
use ants_daemon::tasks::dispatch::Settings;
use ants_daemon::tasks::dispatch::follow::Dispatcher;
use ants_daemon::tasks::{Stores, keeper};
use ants_proto::{
    AntIdentity, Assignee, BOARDS_BUCKET, Board, DueReason, Envelope, HUMANS_BUCKET, HumanEntry, IDENTITIES_BUCKET,
    Requester, Resolution, TEAM_DIRECTORY_KEY, TEAMS_BUCKET, TaskChange, TaskDraft, TaskId, TaskOp, TaskOutcome,
    TaskRequest, TaskState, Team, TeamDirectory, WaitKind, WaitOutcome, WaitSpec,
};

use super::*;

/// The outcome of `request` asked on `client`: the task and its last record, when applied.
async fn applied(client: &Client, request: &TaskRequest) -> (TaskId, u64) {
    match keeper::request(client, request).await.unwrap() {
        Some(TaskOutcome::Applied { task, last }) => (task, last),
        other => panic!("{other:?} rather than applied for {:?}", request.op),
    }
}

/// Why task `task` is under `holder` as `stores` read it, due or held, None when it is not.
async fn reason(stores: &Stores, holder: &UserId, task: &TaskId) -> Option<DueReason> {
    stores.due(holder).await.unwrap().into_iter().find(|d| d.task == *task).map(|d| d.reason)
}

/// A bus as a human sets it up for tasks with the credentials each holds: the buckets, the human's own entry, a team
/// `team`, and by compare-and-set the board `sq` of that team; `ant` writes its own identity record.
async fn with_board(
    h_js: &jetstream::Context,
    human: &UserId,
    (a_js, ant): (&jetstream::Context, &UserId),
    team: Team,
) {
    for config in [
        ants_daemon::hub::tasks_config(),
        ants_daemon::hub::boards_config(),
        ants_daemon::hub::task_queue_config(),
        ants_daemon::hub::teams_config(),
    ] {
        h_js.create_stream(config).await.unwrap();
    }
    h_js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    h_js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    let entry = HumanEntry::new(human.clone());
    let humans = DirectKv::new(h_js, None, HUMANS_BUCKET).await.unwrap();
    humans.put(entry.key(), serde_json::to_vec(&entry).unwrap()).await.unwrap();
    let identity = AntIdentity::new(ant.clone(), format!("{ant}-id"), chrono::Utc::now());
    let identities = DirectKv::new(a_js, None, IDENTITIES_BUCKET).await.unwrap();
    identities.put(ant.as_str(), serde_json::to_vec(&identity).unwrap()).await.unwrap();
    let mut directory = TeamDirectory::default();
    let name = team.team.clone();
    directory.create(team, None).unwrap();
    let teams = DirectKv::whole(h_js, None, TEAMS_BUCKET).await.unwrap().past_relays();
    assert!(teams.update(TEAM_DIRECTORY_KEY, serde_json::to_vec(&directory).unwrap(), 0).await.unwrap());
    let board = Board {
        prefix: "sq".parse().unwrap(),
        title: "Squid".to_owned(),
        description: None,
        team: name,
        owner: human.clone(),
        created_by: human.clone(),
        created_at: chrono::Utc::now(),
    };
    let boards = DirectKv::whole(h_js, None, BOARDS_BUCKET).await.unwrap().past_relays();
    assert!(boards.update("sq", serde_json::to_vec(&board).unwrap(), 0).await.unwrap());
}

/// The keeper of `server`'s signer, with the signer's own credentials, serving until aborted.
async fn signer_keeper(server: &Server) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let approver =
        crate::credentials::approver::Approver::connect_signer(&server.url, &server.dir().join("auth"), None, WAIT)
            .await
            .unwrap();
    tokio::spawn(async move { keeper::serve(approver.client.clone(), approver.hub().clone(), None).await })
}

#[tokio::test]
async fn the_signer_keeps_the_task_log_ants_and_humans_ask_it_to_change() {
    let Some(server) = Server::start() else { return };
    let (human, dev_a) = (ants_test_support::human(), p("dev-a"));
    let (h_client, h_js) = server.connect(&human).await;
    let (a_client, a_js) = server.connect(&dev_a).await;

    // A human sets up the bus, with a team led by dev-a and its board; dev-a writes its own identity record.
    with_board(&h_js, &human, (&a_js, &dev_a), Team::new(p("backend"), dev_a.clone(), human.clone())).await;

    let serving = signer_keeper(&server).await;
    let (a_stores, h_stores) = (Stores::open(&a_js, None).await.unwrap(), Stores::open(&h_js, None).await.unwrap());

    // The human asks for a task for dev-a and one for itself: each is due to its assignee.
    let by_human = Requester::Human(human.clone());
    let create = |title: &str, assignee: Assignee| {
        let mut draft = TaskDraft::new(title, 2);
        draft.assignee = Some(assignee);
        TaskRequest::new(&by_human, TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft })
    };
    let (task, _) = applied(&h_client, &create("Port the fields", Assignee::Ant { ant: dev_a.clone() })).await;
    let (own, _) = applied(&h_client, &create("Review the port", Assignee::Human { human: human.clone() })).await;
    for stores in [&a_stores, &h_stores] {
        assert_eq!(reason(stores, &dev_a, &task).await, Some(DueReason::Ready));
        assert_eq!(reason(stores, &human, &own).await, Some(DueReason::Ready));
    }

    // dev-a starts an attempt, parks it on a pull request, the wait fires and it closes the task.
    let by_ant = Requester::Ant(dev_a.clone());
    let change = |change: TaskChange, fence: Option<u64>| TaskRequest {
        fence,
        ..TaskRequest::new(&by_ant, TaskOp::Change { task: task.clone(), change })
    };
    let start = TaskChange::AttemptStarted {
        ant: dev_a.clone(),
        thread: ants_proto::ThreadId::generate(),
        machine: "m1".parse().unwrap(),
    };
    let (_, fence) = applied(&a_client, &change(start, None)).await;
    assert_eq!(reason(&a_stores, &dev_a, &task).await, Some(DueReason::Running));
    let wait = WaitSpec {
        kind: WaitKind::PullRequest,
        on: Some("udp/solid-squid#7".to_owned()),
        deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
    };
    applied(&a_client, &change(TaskChange::WaitSet { wait }, Some(fence))).await;
    assert_eq!(reason(&a_stores, &dev_a, &task).await, Some(DueReason::Parked));
    applied(&a_client, &change(TaskChange::WaitFired { outcome: WaitOutcome::Deadline }, Some(fence))).await;
    assert_eq!(reason(&h_stores, &dev_a, &task).await, Some(DueReason::WaitFired));
    let close = TaskChange::Closed { resolution: Resolution::Done, reason: "merged".to_owned() };
    applied(&a_client, &change(close, Some(fence))).await;
    assert_eq!(reason(&a_stores, &dev_a, &task).await, None, "a closed task is under none");
    for stores in [&a_stores, &h_stores] {
        let history = stores.task(&task).await.unwrap().unwrap();
        assert_eq!((history.task.state, history.events.len()), (TaskState::Done, 5));
    }
    serving.abort();
}

/// The next message in `ant`'s inbox, read as its daemon reads it, within 10 s.
async fn next_in_inbox(inbox: &mut bus::Pull) -> Envelope {
    let msg = timeout(Duration::from_secs(10), inbox.next()).await.expect("a message in the inbox").unwrap().unwrap();
    msg.double_ack().await.unwrap();
    serde_json::from_slice(&msg.payload).unwrap()
}

/// Check that `wake` is from ants to `ant`, about `task`, on the thread of the live attempt of `task` that `stores`
/// read, `ant`'s.
async fn woken_on_attempt(stores: &Stores, ant: &UserId, task: &TaskId, wake: &Envelope) {
    assert_eq!((&wake.from, &wake.to, wake.wake_provider()), (ant, ant, Some("ants")));
    assert!(wake.text.contains(task.as_str()), "{}", wake.text);
    let history = stores.task(task).await.unwrap().unwrap();
    let attempt = history.task.live_attempt().expect("a live attempt");
    assert_eq!((&attempt.ant, &attempt.thread), (ant, &wake.thread_id), "the wake is on the attempt's thread");
    assert_eq!(reason(stores, ant, task).await, Some(DueReason::Running));
}

#[tokio::test]
async fn the_dispatcher_of_an_ant_starts_its_tasks_under_its_own_credentials() {
    let Some(server) = Server::start() else { return };
    let (human, dev_a) = (ants_test_support::human(), p("dev-a"));
    let (h_client, h_js) = server.connect(&human).await;
    let (a_client, a_js) = server.connect(&dev_a).await;

    // A human sets up the bus, the inbox stream and the ants' own buckets, with dev-a leading team backend, whose
    // board `sq` is.
    with_board(&h_js, &human, (&a_js, &dev_a), Team::new(p("backend"), dev_a.clone(), human.clone())).await;
    bus::ensure_stream(&h_js).await.unwrap();
    bus::init_own_buckets(&h_js).await.unwrap();
    let serving = signer_keeper(&server).await;
    let h_stores = Stores::open(&h_js, None).await.unwrap();

    // dev-a's daemon, with dev-a's credentials: its stores, the signer keeping the log, its own wakes sent to its
    // inbox, and its dispatcher pulling pool tasks of area rust.
    let stores = Stores::served(&a_js, None, &dev_a).await.expect("a bus keeping the task queue");
    let marks = bus::ensure_attempts(&a_js, None, &dev_a).await.unwrap();
    let outbox = ants_daemon::mcp::jetstream_outbox(a_js.clone());
    let wakes = OwnWakes::of(&dev_a, &a_js, outbox, SessionStore::memory(), marks);
    let dispatcher = Dispatcher {
        ant: &dev_a,
        js: &a_js,
        stores: stores.clone(),
        keeping: keeper::Keeping::signer(a_client.clone()),
        machine: "m1".parse().unwrap(),
        settings: Settings { capabilities: vec!["rust".to_owned()], ..Settings::default() },
        pause: Pause::new(false),
        wakes,
        // Never within the test: each start follows a change the watch of the queue saw, under dev-a's credentials.
        retry: Duration::from_hours(1),
    };
    let stream = bus::open_stream(&a_js, &dev_a).await.unwrap();
    let mut inbox = bus::inbox_consumer(&stream, &dev_a, WAIT, 5, 2).await.unwrap();

    let by_human = Requester::Human(human.clone());
    let create = |title: &str, edit: &dyn Fn(&mut TaskDraft)| {
        let mut draft = TaskDraft::new(title, 2);
        edit(&mut draft);
        TaskRequest::new(&by_human, TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft })
    };
    let steps = async {
        // The human assigns dev-a a task: its attempt starts and dev-a is woken on the attempt's thread.
        let assign = |d: &mut TaskDraft| d.assignee = Some(Assignee::Ant { ant: dev_a.clone() });
        let (task, _) = applied(&h_client, &create("Port the fields", &assign)).await;
        let wake = next_in_inbox(&mut inbox).await;
        woken_on_attempt(&stores, &dev_a, &task, &wake).await;

        // dev-a closes it; a pool task of its team, of an area among its capabilities, is pulled the same way.
        let fence = stores.due(&dev_a).await.unwrap().into_iter().find(|d| d.task == task).unwrap().fence;
        let close = TaskChange::Closed { resolution: Resolution::Done, reason: "merged".to_owned() };
        let by_ant = Requester::Ant(dev_a.clone());
        let closing = TaskRequest { fence, ..TaskRequest::new(&by_ant, TaskOp::Change { task, change: close }) };
        applied(&a_client, &closing).await;
        let (pooled, _) = applied(&h_client, &create("Pool work", &|d| d.area = Some("rust".to_owned()))).await;
        let wake = next_in_inbox(&mut inbox).await;
        woken_on_attempt(&stores, &dev_a, &pooled, &wake).await;
        assert_eq!(reason(&h_stores, &dev_a, &pooled).await, Some(DueReason::Running), "the human reads it too");
    };
    tokio::select! {
        () = dispatcher.run(|| None) => unreachable!("the dispatcher runs until dropped"),
        () = steps => {}
    }
    serving.abort();
}
