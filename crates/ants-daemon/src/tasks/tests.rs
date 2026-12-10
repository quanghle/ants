//! Tests of the reads of the task log: a board's tasks are read as the last record of each key, however many records
//! each holds and however many keys the board has, past a message a stream relayed onto a key, with a deleted key
//! reported unreadable; and the keeper's first view of the log is built the same way, with the requests of the last
//! while to answer a repeat from. A measurement of a large board is here too, run by hand (`--ignored`).

use std::sync::atomic::Ordering;
use std::time::Instant;

use ants_proto::{Task, TaskChange, TaskDraft, TaskEvent, TaskRecord, TaskRefusal, Uuid, subject};
use ants_test_support::NatsServer;
use chrono::Utc;

use super::view::View;
use super::*;

/// A client of its own on `server`, whose statistics count what the reads made with it received.
pub(super) async fn connect(server: &NatsServer) -> (async_nats::Client, jetstream::Context) {
    let client = async_nats::connect(&server.url).await.unwrap();
    let js = jetstream::new(client.clone());
    (client, js)
}

/// The messages and bytes `client` received so far.
pub(super) fn received(client: &async_nats::Client) -> (u64, u64) {
    let stats = client.statistics();
    (stats.in_messages.load(Ordering::Relaxed), stats.in_bytes.load(Ordering::Relaxed))
}

/// The records of `tasks` tasks of board `board`, `records` each, the body of each `body` bytes long, stored straight
/// into the log, with no keeper; each record names a request of its own. The ids of the tasks.
pub(super) async fn fill(
    js: &jetstream::Context,
    board: &str,
    tasks: usize,
    records: usize,
    body: usize,
) -> Vec<TaskId> {
    let prefix: BoardPrefix = board.parse().unwrap();
    let mut acks = Vec::new();
    let mut ids = Vec::new();
    let mut last: Vec<Option<Task>> = vec![None; tasks];
    for round in 0..records {
        for (n, task) in last.iter_mut().enumerate() {
            let id = TaskId::new(&prefix, &format!("t{n:05}")).unwrap();
            let change = match task {
                None => {
                    let mut draft = TaskDraft::new(format!("task {n}"), 2);
                    draft.body = "b".repeat(body);
                    TaskChange::Created { draft }
                }
                Some(_) => TaskChange::Edited {
                    title: None,
                    body: Some(format!("{round} {}", "e".repeat(body))),
                    acceptance: None,
                    kind: None,
                    no_trail: None,
                },
            };
            let event = TaskEvent {
                task: id.clone(),
                by: ants_test_support::human(),
                at: Utc::now(),
                fence: None,
                request: Some(Uuid::now_v7()),
                change,
            };
            let changed = Task::apply(task.as_ref(), &event).unwrap();
            let payload = serde_json::to_vec(&TaskRecord { event, task: changed.clone() }).unwrap();
            *task = Some(changed);
            acks.push(js.publish(subject::kv(TASKS_BUCKET, id.key()), payload.into()).await.unwrap());
            if round == 0 {
                ids.push(id);
            }
            if acks.len() >= 512 {
                for ack in acks.drain(..) {
                    ack.await.unwrap();
                }
            }
        }
    }
    for ack in acks {
        ack.await.unwrap();
    }
    ids
}

/// The stores of the tasks, and those the keeper reads besides, on `js`.
pub(super) async fn with_log(js: &jetstream::Context) {
    js.create_stream(crate::hub::tasks_config()).await.unwrap();
    js.create_stream(crate::hub::boards_config()).await.unwrap();
    js.create_stream(crate::hub::task_queue_config()).await.unwrap();
    js.create_stream(crate::hub::teams_config()).await.unwrap();
    js.create_key_value(crate::hub::humans_config()).await.unwrap();
    js.create_key_value(crate::hub::identities_config()).await.unwrap();
}

/// How long [`Stores::board_tasks`] and the keeper's first view take on a board of 3,000 tasks of 12 records of about
/// 3.4 KB each, and what they receive: right after the records are stored, when each is among the records the view
/// reads for the requests they name, and again once none is. Run by hand:
/// `cargo test -p ants-daemon --lib tasks::tests::measure -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "a measurement, run by hand"]
async fn measure_a_board_of_3000_tasks_of_12_records() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = connect(&server).await;
    with_log(&js).await;
    let started = Instant::now();
    fill(&js, "big", 3000, 12, 1400).await;
    eprintln!("filled 36,000 records in {:?}", started.elapsed());
    let stores = Stores::open(&js, None).await.unwrap();

    for round in 0..4 {
        if round == 3 {
            eprintln!("waiting until no record is recent");
            // A real wait, as the records are recent by the server's clock: this measurement is run by hand.
            tokio::time::sleep(std::time::Duration::from_secs(181)).await;
        }
        let before = received(&client);
        let started = Instant::now();
        let read = stores.board_tasks(&"big".parse().unwrap()).await.unwrap();
        let took = started.elapsed();
        let after = received(&client);
        assert_eq!(read.tasks.len(), 3000);
        eprintln!("board_tasks round {round}: {took:?}, {} messages, {} bytes", after.0 - before.0, after.1 - before.1);

        let before = received(&client);
        let started = Instant::now();
        let mut view = View::default();
        view.catch_up(&stores.tasks).await.unwrap();
        let took = started.elapsed();
        let after = received(&client);
        assert_eq!(view.set.tasks().count(), 3000);
        eprintln!(
            "keeper's first view round {round}: {took:?}, {} messages, {} bytes",
            after.0 - before.0,
            after.1 - before.1
        );
    }
}

/// Put `payload` under `key` of the log with `headers`, as a writer other than the keeper might.
pub(super) async fn put_with(js: &jetstream::Context, key: &str, headers: &[(&str, &str)], payload: Vec<u8>) {
    let mut map = async_nats::HeaderMap::new();
    for (name, value) in headers {
        map.insert(*name, *value);
    }
    js.publish_with_headers(subject::kv(TASKS_BUCKET, key), map, payload.into()).await.unwrap().await.unwrap();
}

/// The board's tasks as every record of the log tells them, as they were read before only the last records were.
async fn from_every_record(stores: &Stores, board: &str) -> BoardTasks {
    reading::board_tasks_of(messages(&stores.tasks, &format!("{board}.>")).await.unwrap())
}

#[tokio::test]
async fn a_board_is_read_as_the_last_record_of_each_task_past_a_relayed_one() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = connect(&server).await;
    with_log(&js).await;
    let stores = Stores::open(&js, None).await.unwrap();
    let board: BoardPrefix = "sq".parse().unwrap();
    assert_eq!(stores.board_tasks(&board).await.unwrap(), BoardTasks::default(), "a board with no task");

    let ids = fill(&js, "sq", 40, 12, 200).await;
    fill(&js, "other", 5, 3, 200).await;
    // The last message of one task is one a stream relayed, of another a delete.
    let relayed = &ids[3];
    let mut forged = stores.task(relayed).await.unwrap().unwrap().task;
    forged.title = "forged".to_owned();
    let record = TaskRecord { event: stores.task(relayed).await.unwrap().unwrap().events[0].1.clone(), task: forged };
    put_with(&js, &relayed.key(), &[("Nats-Stream", "ANTS")], serde_json::to_vec(&record).unwrap()).await;
    put_with(&js, &ids[7].key(), &[("KV-Operation", "DEL")], Vec::new()).await;

    let before = received(&client);
    let read = stores.board_tasks(&board).await.unwrap();
    let (messages, _) = (received(&client).0 - before.0, received(&client).1 - before.1);
    assert_eq!(read, from_every_record(&stores, "sq").await, "what callers see is unchanged");
    assert_eq!(read.tasks.len(), 39);
    let task = read.tasks.iter().find(|t| t.task.id == *relayed).unwrap();
    assert_eq!(task.task.title, "task 3", "as its writer put it");
    assert_eq!(task.last, stores.task(relayed).await.unwrap().unwrap().last);
    assert!(
        matches!(&read.unreadable[..], [TaskRefusal::Unreadable { key, why }] if *key == ids[7].key() && why == "deleted")
    );
    // One record per task and the end of the batch, then the relayed key's 13 messages and their end.
    assert!(messages <= 40 + 1 + 13 + 1, "{messages} messages read");
}

#[tokio::test]
async fn a_board_of_more_tasks_than_one_get_may_is_listed_first() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = connect(&server).await;
    with_log(&js).await;
    let stores = Stores::open(&js, None).await.unwrap();
    let tasks = ants_client::lasts::MULTI_LAST_MAX + 76;
    fill(&js, "sq", tasks, 3, 50).await;

    let before = received(&client);
    let read = stores.board_tasks(&"sq".parse().unwrap()).await.unwrap();
    let messages = received(&client).0 - before.0;
    assert_eq!(read.tasks.len(), tasks);
    assert_eq!(read, from_every_record(&stores, "sq").await);
    // The refusal, the listing, then one record per task and the end of each batch of 256.
    assert!(messages <= 2 + tasks as u64 + 6, "{messages} messages read for {tasks} tasks of 3 records");
}

#[tokio::test]
async fn a_bus_with_no_log_has_no_board_tasks() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = connect(&server).await;
    let stores = Stores::open(&js, None).await.unwrap();
    let error = stores.board_tasks(&"sq".parse().unwrap()).await.unwrap_err();
    assert!(format!("{error:#}").contains("there is no bucket ants_tasks"), "{error:#}");
}
