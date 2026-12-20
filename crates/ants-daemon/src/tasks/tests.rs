//! Tests of the reads of the task log: a board's tasks are read as the last record of each key, however many records
//! each holds and however many keys the board has, past a message a stream relayed onto a key, with a deleted key
//! reported unreadable; and the keeper's first view of the log is built the same way, with the requests of the last
//! while to answer a repeat from. A measurement of a large board is here too, run by hand (`--ignored`).

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ants_proto::{Task, TaskChange, TaskDraft, TaskEvent, TaskRecord, TaskRefusal, Uuid, subject};
use ants_test_support::NatsServer;
use chrono::Utc;

use super::view::View;
use super::*;
use crate::sync::MutexExt as _;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ReadKind {
    Queue,
    Task,
    History,
}

#[derive(Clone, Default)]
pub(crate) struct ReadFaults(Arc<Mutex<ReadFaultState>>);

#[derive(Default)]
struct ReadFaultState {
    kinds: std::collections::HashMap<ReadKind, ReadFault>,
    history: std::collections::HashMap<TaskId, ReadFault>,
}

#[derive(Default)]
struct ReadFault {
    calls: usize,
    slow: Option<(Duration, usize)>,
    failure: Option<(&'static str, usize)>,
}

impl ReadFault {
    fn take(&mut self) -> (Option<Duration>, Option<&'static str>) {
        self.calls += 1;
        let failure = self.failure.and_then(|(error, left)| {
            (left > 0).then(|| {
                self.failure = Some((error, left - 1));
                error
            })
        });
        let delay = self.slow.and_then(|(delay, left)| {
            (left > 0).then(|| {
                self.slow = Some((delay, left - 1));
                delay
            })
        });
        (delay, failure)
    }
}

impl ReadFaults {
    async fn read_for(&self, kind: ReadKind, task: Option<&TaskId>) -> Result<()> {
        let (delay, failure) = {
            let mut faults = self.0.locked();
            let (mut delay, mut failure) = faults.kinds.entry(kind).or_default().take();
            if let Some(task) = task {
                let (keyed_delay, keyed_failure) = faults.history.entry(task.clone()).or_default().take();
                delay = delay.max(keyed_delay);
                failure = failure.or(keyed_failure);
            }
            (delay, failure)
        };
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        if let Some(failure) = failure {
            anyhow::bail!("{failure}");
        }
        Ok(())
    }

    pub(crate) async fn read(&self, kind: ReadKind) -> Result<()> {
        self.read_for(kind, None).await
    }

    pub(crate) async fn history(&self, task: &TaskId) -> Result<()> {
        self.read_for(ReadKind::History, Some(task)).await
    }
}

impl Stores {
    pub(crate) fn slow_reads(&self, kind: ReadKind, delay: Duration, times: usize) {
        let mut faults = self.faults.0.locked();
        let fault = faults.kinds.entry(kind).or_default();
        fault.slow = Some((delay, times));
        fault.failure = None;
    }

    pub(crate) fn fail_reads(&self, kind: ReadKind, error: &'static str, times: usize) {
        let mut faults = self.faults.0.locked();
        let fault = faults.kinds.entry(kind).or_default();
        fault.failure = Some((error, times));
        fault.slow = None;
    }

    pub(crate) fn read_calls(&self, kind: ReadKind) -> usize {
        self.faults.0.locked().kinds.get(&kind).map_or(0, |fault| fault.calls)
    }

    pub(crate) fn slow_history(&self, task: &TaskId, delay: Duration, times: usize) {
        self.faults.0.locked().history.entry(task.clone()).or_default().slow = Some((delay, times));
    }

    pub(crate) fn fail_history(&self, task: &TaskId, error: &'static str, times: usize) {
        self.faults.0.locked().history.entry(task.clone()).or_default().failure = Some((error, times));
    }

    pub(crate) fn history_calls(&self, task: &TaskId) -> usize {
        self.faults.0.locked().history.get(task).map_or(0, |fault| fault.calls)
    }
}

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

async fn measure<T>(
    client: &async_nats::Client,
    what: &str,
    work: impl Future<Output = anyhow::Result<T>>,
) -> (T, u64, u64) {
    let (before, started) = (received(client), Instant::now());
    let count = work.await.unwrap();
    let network = started.elapsed();
    let (messages, bytes) = received(client);
    eprintln!("{what}: {network:?}, {} messages, {} bytes", messages - before.0, bytes - before.1);
    (count, messages - before.0, bytes - before.1)
}

fn decode<T>(what: &str, work: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = work();
    eprintln!("{what}: {:?} decoding", start.elapsed());
    result
}

/// A populated queue and a long task: compare the ordinary queue/history scans against latest reads and
/// attempt-scoped history, including lookup, decoding and network time as seen by the same client.
#[tokio::test]
async fn attempt_lookup_reads_latest_queue_entries_and_only_the_current_attempt_history() {
    use ants_proto::{Assignee, DueReason, TaskDue};

    let Some(server) = NatsServer::start() else { return };
    let (client, js) = connect(&server).await;
    with_log(&js).await;
    let stores = Stores::open(&js, None).await.unwrap();
    let ids = fill(&js, "sq", 1, 64, 1400).await;
    let id = &ids[0];
    let others = fill(&js, "other", 119, 2, 1400).await;
    let ant = ants_test_support::user("dev-a");
    let mut queue = Vec::new();
    for round in 0..crate::hub::TASK_QUEUE_HISTORY {
        for task in std::iter::once(id).chain(others.iter()) {
            let entry = TaskDue {
                task: task.clone(),
                holder: Assignee::Ant { ant: ant.clone() },
                reason: DueReason::Ready,
                priority: 2,
                created_at: Utc::now(),
                kind: Default::default(),
                area: None,
                thread: None,
                since: Utc::now() + chrono::TimeDelta::seconds(round),
                fence: None,
                wait: None,
                dispatch_rank: 0,
                focus_seq: 0,
            };
            let ack = js
                .publish(subject::kv(TASK_QUEUE_BUCKET, entry.key()), serde_json::to_vec(&entry).unwrap().into())
                .await
                .unwrap();
            queue.push(ack);
        }
    }
    for ack in queue {
        ack.await.unwrap();
    }
    let (old_messages, old_lookup, old_bytes) =
        measure(&client, "queue history baseline lookup", messages(&stores.queue, "dev-a.>")).await;
    let old = (decode("queue history baseline", || reading::due_of(old_messages).len()), old_lookup, old_bytes);
    let latest = measure(&client, "queue latest", async { Ok(stores.due(&ant).await?.len()) }).await;
    assert_eq!(latest.0, 120);
    assert!(latest.1 < old.1 / 4 && latest.2 < old.2 / 4, "old {old:?}, latest {latest:?}");
    let (latest_messages, _, _) =
        measure(&client, "queue latest lookup", async { stores.queue.lasts("dev-a.>").await }).await;
    assert_eq!(decode("queue latest", || reading::due_of(latest_messages.messages).len()), latest.0);

    let (old_messages, old_lookup, old_bytes) =
        measure(&client, "task history baseline lookup", messages(&stores.tasks, &id.key())).await;
    let old = (
        decode("task history baseline", || reading::history_of(id, old_messages).unwrap().unwrap().events.len()),
        old_lookup,
        old_bytes,
    );
    let latest = measure(&client, "task latest", async { Ok(usize::from(stores.last(id).await?.is_some())) }).await;
    assert_eq!((old.0, latest.0), (64, 1));
    assert!(latest.1 < old.1 / 4 && latest.2 < old.2 / 4, "old {old:?}, latest {latest:?}");
    let (latest_messages, _, _) =
        measure(&client, "task latest lookup", async { stores.tasks.lasts(&id.key()).await }).await;
    assert_eq!(decode("task latest", || reading::board_tasks_of(latest_messages.messages).tasks.len()), 1);
    let fence = stores.task(id).await.unwrap().unwrap().events[60].0;
    let (history, _, _) = measure(&client, "attempt history lookup and decode", async {
        Ok(stores.attempt_history(id, fence).await?.unwrap())
    })
    .await;
    assert_eq!(history.events.len(), 4);
    assert_eq!(history.events[0].0, fence);
    assert_eq!(history.task, stores.last(id).await.unwrap().unwrap());
}
