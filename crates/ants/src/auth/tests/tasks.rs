//! The task log under the credentials each holds: a human writes a board by compare-and-set and asks for tasks, an ant
//! asks to start, park and close an attempt, and the keeper in `ants signer`, with the signer's own credentials,
//! checks and appends each change, reading the team directory, the identities and the humans' entries, writes and
//! deletes the queue's entries, and answers each on its requester's inbox; the ant and the human read the tasks and
//! the queue with their own.

use ants_daemon::tasks::{Stores, keeper};
use ants_proto::{
    AntIdentity, Assignee, BOARDS_BUCKET, Board, DueReason, HUMANS_BUCKET, HumanEntry, IDENTITIES_BUCKET, Requester,
    Resolution, TEAM_DIRECTORY_KEY, TEAMS_BUCKET, TaskChange, TaskDraft, TaskId, TaskOp, TaskOutcome, TaskRequest,
    TaskState, Team, TeamDirectory, WaitKind, WaitOutcome, WaitSpec,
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

#[tokio::test]
async fn the_signer_keeps_the_task_log_ants_and_humans_ask_it_to_change() {
    let Some(server) = Server::start() else { return };
    let (human, dev_a) = (ants_test_support::human(), p("dev-a"));
    let (h_client, h_js) = server.connect(&human).await;
    let (a_client, a_js) = server.connect(&dev_a).await;

    // A human creates the buckets, its own entry, a team led by dev-a and, by compare-and-set, its board; dev-a
    // writes its own identity record.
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
    let humans = DirectKv::new(&h_js, None, HUMANS_BUCKET).await.unwrap();
    humans.put(entry.key(), serde_json::to_vec(&entry).unwrap()).await.unwrap();
    let identity = AntIdentity::new(dev_a.clone(), "dev-a-id".to_owned(), chrono::Utc::now());
    let identities = DirectKv::new(&a_js, None, IDENTITIES_BUCKET).await.unwrap();
    identities.put(dev_a.as_str(), serde_json::to_vec(&identity).unwrap()).await.unwrap();
    let mut directory = TeamDirectory::default();
    directory.create(Team::new(p("backend"), dev_a.clone(), human.clone()), None).unwrap();
    let teams = DirectKv::whole(&h_js, None, TEAMS_BUCKET).await.unwrap().past_relays();
    assert!(teams.update(TEAM_DIRECTORY_KEY, serde_json::to_vec(&directory).unwrap(), 0).await.unwrap());
    let board = Board {
        prefix: "sq".parse().unwrap(),
        title: "Squid".to_owned(),
        description: None,
        team: p("backend"),
        owner: human.clone(),
        created_by: human.clone(),
        created_at: chrono::Utc::now(),
    };
    let boards = DirectKv::whole(&h_js, None, BOARDS_BUCKET).await.unwrap().past_relays();
    assert!(boards.update("sq", serde_json::to_vec(&board).unwrap(), 0).await.unwrap());

    let approver =
        crate::credentials::approver::Approver::connect_signer(&server.url, &server.dir().join("auth"), None, WAIT)
            .await
            .unwrap();
    let serving = tokio::spawn(keeper::serve(approver.client.clone(), approver.hub().clone(), None));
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
