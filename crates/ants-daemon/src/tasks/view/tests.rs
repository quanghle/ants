//! Tests of the keeper's view of the task log: started from the last record of each key, it holds every task, every
//! key's last sequence, the keys that cannot be read and the requests a repeat may name as taking every record would,
//! past a message a stream relayed and a delete; it reads the records of the requests from when they were stored, not
//! every record; and it catches up from the sequence it started at.

use ants_test_support::NatsServer;

use super::*;
use crate::tasks::Stores;
use crate::tasks::tests::{connect, fill, put_with, received, with_log};

/// The view as taking every record of the log from the first makes it, as the keeper started before.
async fn from_every_record(tasks: &DirectKv) -> View {
    let mut view = View { started: true, ..View::default() };
    view.catch_up(tasks).await.unwrap();
    view
}

/// What a view holds: its tasks, each key's last sequence, the keys that cannot be read, the sequence it took the log
/// up to, and the requests it remembers.
type Held = (
    Vec<Task>,
    Vec<(String, u64)>,
    BTreeMap<String, String>,
    u64,
    Vec<(Uuid, Stored)>,
    VecDeque<(DateTime<Utc>, Uuid)>,
);

/// What `view` holds, to compare.
fn held(view: &View) -> Held {
    let mut tasks: Vec<Task> = view.set.tasks().cloned().collect();
    tasks.sort_by(|a, b| a.id.cmp(&b.id));
    let mut last: Vec<_> = view.last.clone().into_iter().collect();
    last.sort();
    let mut requests: Vec<_> = view.requests.clone().into_iter().collect();
    requests.sort_by_key(|(id, _)| *id);
    (tasks, last, view.unreadable.clone(), view.upto, requests, view.recent.clone())
}

#[tokio::test]
async fn the_view_starts_from_the_last_records_holding_what_every_record_tells() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = connect(&server).await;
    with_log(&js).await;
    let stores = Stores::open(&js, None).await.unwrap();
    let mut empty = View::default();
    assert!(empty.catch_up(&stores.tasks).await.unwrap().is_empty());
    assert_eq!(held(&empty), held(&from_every_record(&stores.tasks).await), "an empty log");

    let ids = fill(&js, "sq", 30, 6, 100).await;
    fill(&js, "other", 4, 2, 100).await;
    let history = stores.task(&ids[2]).await.unwrap().unwrap();
    let forged = TaskRecord { event: history.events[0].1.clone(), task: history.task.clone() };
    put_with(&js, &ids[2].key(), &[("Nats-Stream", "ANTS")], serde_json::to_vec(&forged).unwrap()).await;
    put_with(&js, &ids[5].key(), &[("KV-Operation", "DEL")], Vec::new()).await;
    put_with(&js, &ids[6].key(), &[], b"not a record".to_vec()).await;

    let mut started = View::default();
    let moved = started.catch_up(&stores.tasks).await.unwrap();
    assert_eq!(moved.len(), 34);
    let every = from_every_record(&stores.tasks).await;
    assert_eq!(held(&started), held(&every));
    assert!(matches!(started.task(&ids[5]), Err(TaskRefusal::Unreadable { why, .. }) if why == "deleted"));
    assert!(matches!(started.task(&ids[6]), Err(TaskRefusal::Unreadable { .. })));
    assert_eq!(started.last(&ids[2]), history.last, "its writer's last record, past the relayed one");
    assert_eq!(
        started.stored(&history.events[5].1.request.unwrap(), &ants_test_support::human()).unwrap().seq,
        history.last
    );

    // It catches up from the sequence it started at.
    let more = fill(&js, "new", 2, 1, 10).await;
    let moved = started.catch_up(&stores.tasks).await.unwrap();
    assert_eq!(moved.iter().map(|m| &m.task).collect::<Vec<_>>(), more.iter().collect::<Vec<_>>());
    assert_eq!(held(&started), held(&from_every_record(&stores.tasks).await));
    drop(client);
}

#[tokio::test]
async fn the_view_reads_the_records_of_recent_requests_by_time_not_every_record() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = connect(&server).await;
    with_log(&js).await;
    let stores = Stores::open(&js, None).await.unwrap();
    let old = fill(&js, "sq", 20, 10, 100).await;
    // The records are acknowledged, so stored before now: those since now are the recent ones.
    let since = Utc::now();
    let recent = fill(&js, "new", 3, 1, 100).await;

    let before = received(&client).0;
    let mut view = View::default();
    view.start_since(&stores.tasks, since).await.unwrap();
    let messages = received(&client).0 - before;
    assert_eq!(view.set.tasks().count(), 23);
    // The last record of each of the 23 tasks and the end of the batch; the 3 recent records again and their end.
    assert!(messages <= 23 + 1 + 3 + 1, "{messages} messages read");
    let by = ants_test_support::human();
    for id in &recent {
        let request = stores.task(id).await.unwrap().unwrap().events[0].1.request.unwrap();
        assert!(view.stored(&request, &by).is_some(), "a recent request is remembered");
    }
    let request = stores.task(&old[0]).await.unwrap().unwrap().events[9].1.request.unwrap();
    assert!(view.stored(&request, &by).is_none(), "an older one is not read");
}
