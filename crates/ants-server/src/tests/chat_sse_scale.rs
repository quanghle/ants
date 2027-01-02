//! Opt-in 200k-message and task-log SSE timing.

use super::*;
use std::time::{Duration, Instant};

const SCOPES: &[&str] = &[
    "messages",
    "colony",
    "channels",
    "teams",
    "boards",
    "milestones",
    "trail-runs",
    "status",
    "presence",
    "humans",
    "identities",
    "home:alice",
    "thread-states:alice",
    "inbox:alice",
    "read-marks:alice",
    "queue:alice",
];

async fn flush(acks: &mut Vec<async_nats::jetstream::context::PublishAckFuture>) {
    for ack in acks.drain(..) {
        ack.await.unwrap();
    }
}

async fn seed(js: &async_nats::jetstream::Context) {
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    for bucket in [
        ants_proto::COLONY_BUCKET,
        ants_proto::CHANNELS_BUCKET,
        ants_proto::TEAMS_BUCKET,
        ants_proto::BOARDS_BUCKET,
        ants_proto::TASKS_BUCKET,
        ants_proto::TASK_QUEUE_BUCKET,
        ants_proto::TRAIL_RUNS_BUCKET,
        ants_proto::HUMANS_BUCKET,
        ants_proto::IDENTITIES_BUCKET,
        ants_proto::THREADS_BUCKET,
        ants_proto::READ_BUCKET,
        ants_proto::DEVICES_BUCKET,
        ants_proto::PRESENCE_BUCKET,
    ] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.into(),
            history: if bucket == ants_proto::TASKS_BUCKET { 64 } else { 10 },
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let mut acks = Vec::with_capacity(256);
    let thread = ants_proto::ThreadId::generate();
    let alice = "alice".parse::<UserId>().unwrap();
    let bob = "bob".parse::<UserId>().unwrap();
    for index in 0..200_000 {
        let (from, to) = if index % 2 == 0 { (&alice, &bob) } else { (&bob, &alice) };
        let message = ants_proto::Envelope::on_thread(
            thread.clone(),
            from.clone(),
            to.clone(),
            format!("message {index} {}", "m".repeat(512)),
        );
        acks.push(js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap());
        if acks.len() == 256 {
            flush(&mut acks).await;
        }
    }
    flush(&mut acks).await;
    let prefix = "bench".parse::<ants_proto::BoardPrefix>().unwrap();
    let mut last = vec![None::<ants_proto::Task>; 3_125];
    for round in 0..64 {
        for (index, task) in last.iter_mut().enumerate() {
            let id = ants_proto::TaskId::new(&prefix, &format!("t{index:05}")).unwrap();
            let change = match task {
                None => {
                    let mut draft = ants_proto::TaskDraft::new(format!("task {index}"), 2);
                    draft.body = "b".repeat(512);
                    ants_proto::TaskChange::Created { draft }
                }
                Some(_) => ants_proto::TaskChange::Edited {
                    title: None,
                    body: Some(format!("{round} {}", "e".repeat(512))),
                    acceptance: None,
                    kind: None,
                    no_trail: None,
                },
            };
            let event = ants_proto::TaskEvent {
                task: id.clone(),
                by: alice.clone(),
                at: Utc::now(),
                fence: None,
                request: Some(Uuid::now_v7()),
                change,
            };
            let changed = ants_proto::Task::apply(task.as_ref(), &event).unwrap();
            let record = ants_proto::TaskRecord { event, task: changed.clone() };
            *task = Some(changed);
            let subject = ants_proto::subject::kv(ants_proto::TASKS_BUCKET, id.key());
            acks.push(js.publish(subject, serde_json::to_vec(&record).unwrap().into()).await.unwrap());
            if acks.len() == 256 {
                flush(&mut acks).await;
            }
        }
    }
    flush(&mut acks).await;
}

async fn scale_frame(body: &mut hyper::body::Incoming) -> (Option<String>, String, serde_json::Value) {
    let mut bytes = Vec::new();
    loop {
        let frame = body.frame().await.expect("SSE ended before the requested snapshot").unwrap().into_data().unwrap();
        bytes.extend_from_slice(&frame);
        if !bytes.ends_with(b"\n\n") {
            continue;
        }
        let text = std::str::from_utf8(&bytes).unwrap();
        let mut id = None;
        let mut event = None;
        let mut data = None;
        for line in text.lines() {
            if let Some(value) = line.strip_prefix("id: ") {
                id = Some(value.to_owned());
            } else if let Some(value) = line.strip_prefix("event: ") {
                event = Some(value.to_owned());
            } else if let Some(value) = line.strip_prefix("data: ") {
                data = Some(serde_json::from_str(value).unwrap());
            }
        }
        if let (Some(event), Some(data)) = (event, data) {
            return (id, event, data);
        }
        bytes.clear();
    }
}

async fn scope(
    f: &Fixture,
    key: &KeyPair,
    jwt: &str,
    name: &str,
    opens: &mut tokio::time::Interval,
) -> (Duration, Option<Duration>) {
    let query = format!("&scope={}", name.replace(':', "%3A"));
    opens.tick().await;
    let start = Instant::now();
    let response =
        tokio::time::timeout(Duration::from_secs(160), sse(f, key, jwt, &query, Uuid::new_v4(), None)).await.unwrap();
    let headers = start.elapsed();
    assert_eq!(response.status(), StatusCode::OK, "{name}");
    let mut body = response.into_body();
    if matches!(name, "status" | "presence") {
        return (headers, None);
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(160);
    loop {
        let (_, name_frame, data) = tokio::time::timeout_at(deadline, scale_frame(&mut body)).await.unwrap();
        if name_frame == "snapshot" && data["scope"] == name && data["last"] == true {
            return (headers, Some(start.elapsed()));
        }
    }
}

#[tokio::test]
#[ignore = "200k ANTS messages and task log revisions; run explicitly against main and the fix"]
async fn chat_sse_scale_200k() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    seed(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let keeper = ants_daemon::tasks::keeper::Keeper::open(&js, None).await.unwrap();
    let _ = f.service.state.keeper.set(std::sync::Arc::new(keeper));
    for (name, count) in [("ANTS", 200_000), ("KV_ants_tasks", 200_000)] {
        let stream = js.get_stream(name).await.unwrap();
        assert_eq!(stream.get_info().await.unwrap().state.messages, count);
    }
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let start = Instant::now();
    let (status, _, value) =
        tokio::time::timeout(Duration::from_secs(160), f.signed("GET", &f.path("/home/alice"), &jwt, &key, b""))
            .await
            .unwrap();
    eprintln!("scale cold GET Home: elapsed={:?} status={status} value={value}", start.elapsed());
    // The owner gets one token per second; leave a margin and never catch up with a burst after a slow scope.
    let mut opens = tokio::time::interval(Duration::from_millis(1100));
    opens.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    for name in SCOPES {
        let (headers, snapshot) = scope(&f, &key, &jwt, name, &mut opens).await;
        eprintln!("scale {name}: headers={headers:?} snapshot={snapshot:?}");
    }
    let query = SCOPES
        .iter()
        .filter(|name| **name != "home:alice")
        .map(|name| format!("&scope={}", name.replace(':', "%3A")))
        .collect::<String>();
    opens.tick().await;
    let start = Instant::now();
    let response = tokio::time::timeout(Duration::from_secs(160), sse(&f, &key, &jwt, &query, Uuid::new_v4(), None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    eprintln!("scale aggregate without Home: headers={:?}", start.elapsed());
    let mut body = response.into_body();
    let mut done = std::collections::HashSet::new();
    let mut cursor = None;
    let expected = SCOPES.iter().filter(|name| !matches!(**name, "home:alice" | "status" | "presence")).count();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(160);
    while done.len() < expected {
        let (id, name, data) = tokio::time::timeout_at(deadline, scale_frame(&mut body)).await.unwrap();
        if name == "snapshot" && data["last"] == true {
            let scope = data["scope"].as_str().unwrap();
            if done.insert(scope.to_owned()) {
                eprintln!("scale aggregate {scope}: snapshot={:?}", start.elapsed());
            }
            if id.is_some() {
                cursor = id;
            }
        }
    }
    eprintln!("scale aggregate without Home: snapshots={:?}", start.elapsed());
    assert!(cursor.is_some());
    let thread = ants_proto::ThreadId::generate();
    let alice = "alice".parse::<UserId>().unwrap();
    let bob = "bob".parse::<UserId>().unwrap();
    let live = ants_proto::Envelope::on_thread(thread.clone(), bob.clone(), alice.clone(), "scale live");
    js.publish(live.subject(), serde_json::to_vec(&live).unwrap().into()).await.unwrap().await.unwrap();
    let mut seen = std::collections::HashSet::new();
    for _ in 0..2 {
        let (id, kind, data) = tokio::time::timeout_at(deadline, scale_frame(&mut body)).await.unwrap();
        assert_eq!(kind, "change");
        assert_eq!(data["key"], live.id.to_string());
        assert!(seen.insert(data["scope"].as_str().unwrap().to_owned()));
        if id.is_some() {
            cursor = id;
        }
    }
    assert_eq!(seen, ["messages".to_owned(), "inbox:alice".to_owned()].into());
    assert!(tokio::time::timeout(Duration::from_millis(100), scale_frame(&mut body)).await.is_err());
    drop(body);
    let missed = ants_proto::Envelope::on_thread(thread, bob, alice, "scale missed");
    js.publish(missed.subject(), serde_json::to_vec(&missed).unwrap().into()).await.unwrap().await.unwrap();
    opens.tick().await;
    let start = Instant::now();
    let query = "&scope=messages&scope=inbox%3Aalice";
    let response =
        tokio::time::timeout(Duration::from_secs(3), sse(&f, &key, &jwt, query, Uuid::new_v4(), cursor.as_deref()))
            .await
            .expect("reconnect headers must not wait for snapshots");
    assert_eq!(response.status(), StatusCode::OK);
    eprintln!("scale reconnect: headers={:?}", start.elapsed());
    let mut body = response.into_body();
    let mut seen = std::collections::HashSet::new();
    for _ in 0..2 {
        let (_, kind, data) = tokio::time::timeout_at(deadline, scale_frame(&mut body)).await.unwrap();
        assert_eq!(kind, "change");
        assert_eq!(data["key"], missed.id.to_string());
        assert!(seen.insert(data["scope"].as_str().unwrap().to_owned()));
    }
    assert_eq!(seen, ["messages".to_owned(), "inbox:alice".to_owned()].into());
    assert!(tokio::time::timeout(Duration::from_millis(100), scale_frame(&mut body)).await.is_err());
    eprintln!("scale reconnect: replay={:?}, live and replay each exactly once", start.elapsed());
}
