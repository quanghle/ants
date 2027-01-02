//! Chat SSE startup and cursor delivery over production-sized message and revision history.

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

async fn stores(js: &async_nats::jetstream::Context) {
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
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    }
}

async fn open(f: &Fixture, key: &KeyPair, jwt: &str, scopes: &[&str]) -> (Duration, hyper::body::Incoming) {
    let query = scopes.iter().map(|scope| format!("&scope={}", scope.replace(':', "%3A"))).collect::<String>();
    let path = f.path(&format!("/events?stream={}{query}", Uuid::new_v4()));
    let home = if scopes.contains(&"home:alice") {
        let colony = f.service.colony(&f.account.public_key()).unwrap();
        let js = f.service.state.js.get().unwrap();
        let watch = colony.home_watch(js, None, &"alice".parse().unwrap());
        let receiver = watch.subscribe();
        Some((watch, receiver))
    } else {
        None
    };
    let start = Instant::now();
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(f.address).await.unwrap())).await.unwrap();
    tokio::spawn(conn);
    let response = sender.send_request(signed("GET", &path, jwt, key, b"")).await.unwrap();
    let headers = start.elapsed();
    if response.status() != StatusCode::OK {
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        if let Some((_, receiver)) = &home {
            eprintln!("Home watch: {:?}", receiver.borrow().current());
        }
        panic!("{scopes:?}: {status}: {}", String::from_utf8_lossy(&body));
    }
    (headers, response.into_body())
}

async fn commits(js: async_nats::jetstream::Context, stop: tokio::sync::watch::Receiver<bool>) {
    let mut stop = stop;
    let mut ticks = tokio::time::interval(Duration::from_millis(50));
    ticks.tick().await;
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = ticks.tick() => {
                js.publish("ants.health.ping", b"{}".as_slice().into()).await.unwrap().await.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn events_permissions_allow_home_multi_filter_consumer() {
    let f = Fixture::new().await;
    let Some(nats) = super::presence_contract::authenticated_hub(&f.account) else { return };
    let (admin, _, _) = super::presence_contract::connect_as(
        &nats,
        &f.account,
        ants_proto::Permissions { publish: vec![">".into()], subscribe: vec![">".into()] },
    )
    .await;
    stores(&async_nats::jetstream::new(admin)).await;
    let (client, _, _) =
        super::presence_contract::connect_as(&nats, &f.account, ants_proto::Permissions::for_server()).await;
    let js = async_nats::jetstream::new(client);
    let _ = f.service.state.js.set(js);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let (_, mut body) = open(&f, &key, &jwt, &["status", "home:alice"]).await;
    let (_, kind, snapshot) =
        tokio::time::timeout(Duration::from_secs(10), initial_event(&mut body)).await.expect("Home must arrive");
    assert_eq!(kind, "snapshot");
    assert_eq!(snapshot["scope"], "home:alice");
}

#[tokio::test]
async fn chat_sse_home_only_headers_do_not_wait_for_the_snapshot() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let human = "alice".parse().unwrap();
    let held = f.service.colony(&f.account.public_key()).unwrap().home_guard(&human).lock_owned().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let (headers, mut body) = tokio::time::timeout(Duration::from_secs(3), open(&f, &key, &jwt, &["home:alice"]))
        .await
        .expect("Home must not hold headers");
    assert!(headers < Duration::from_secs(3));
    assert!(tokio::time::timeout(Duration::from_millis(150), initial_event(&mut body)).await.is_err());
    drop(held);
    let (_, kind, snapshot) = tokio::time::timeout(Duration::from_secs(10), initial_event(&mut body)).await.unwrap();
    assert_eq!(kind, "snapshot");
    assert_eq!(snapshot["scope"], "home:alice");
}

#[tokio::test]
async fn chat_sse_messages_do_not_wait_for_a_sparse_inbox() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let thread = ants_proto::ThreadId::generate();
    let bob = "bob".parse::<ants_proto::UserId>().unwrap();
    let alice = "alice".parse::<ants_proto::UserId>().unwrap();
    let carol = "carol".parse::<ants_proto::UserId>().unwrap();
    let matching = ants_proto::Envelope::on_thread(thread.clone(), bob.clone(), alice, "only inbox match");
    js.publish(matching.subject(), serde_json::to_vec(&matching).unwrap().into()).await.unwrap().await.unwrap();
    for index in 0..20_000 {
        let message =
            ants_proto::Envelope::on_thread(thread.clone(), bob.clone(), carol.clone(), format!("history {index}"));
        js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    }
    let started = Instant::now();
    let (_, mut body) = open(&f, &key, &jwt, &["messages", "inbox:alice"]).await;
    let mut scopes = std::collections::HashSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (_, kind, snapshot) = tokio::time::timeout_at(deadline, initial_event(&mut body)).await.unwrap();
        assert_eq!(kind, "snapshot");
        let scope = snapshot["scope"].as_str().unwrap();
        if scope == "messages" {
            assert!(started.elapsed() < Duration::from_millis(750), "messages waited for sparse inbox");
            assert_eq!(snapshot["entities"].as_array().unwrap().len(), 100);
        } else if scope == "inbox:alice" {
            assert_eq!(snapshot["entities"][0]["key"], matching.id.to_string());
            assert!(started.elapsed() < Duration::from_millis(500), "sparse inbox waited for unrelated messages");
        }
        if snapshot["last"] == true {
            scopes.insert(scope.to_owned());
        }
        if scopes.len() == 2 {
            break;
        }
    }
}

#[tokio::test]
async fn chat_sse_history_measures_headers_and_each_default_scope() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let keeper = ants_daemon::tasks::keeper::Keeper::open(&js, None).await.unwrap();
    let _ = f.service.state.keeper.set(std::sync::Arc::new(keeper));
    let thread = ants_proto::ThreadId::generate();
    for index in 0..20_000 {
        let from = if index % 2 == 0 { "alice" } else { "bob" };
        let to = if index % 2 == 0 { "bob" } else { "alice" };
        let message = ants_proto::Envelope::on_thread(
            thread.clone(),
            from.parse().unwrap(),
            to.parse().unwrap(),
            format!("message {index}"),
        );
        js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    }
    for bucket in [
        ants_proto::COLONY_BUCKET,
        ants_proto::CHANNELS_BUCKET,
        ants_proto::TEAMS_BUCKET,
        ants_proto::HUMANS_BUCKET,
        ants_proto::IDENTITIES_BUCKET,
        ants_proto::THREADS_BUCKET,
        ants_proto::READ_BUCKET,
    ] {
        let kv = js.get_key_value(bucket).await.unwrap();
        for index in 0..1000 {
            kv.put(format!("key.{index}"), b"{}".as_slice().into()).await.unwrap();
        }
        for index in 0..1000 {
            kv.put(format!("key.{index}"), b"{}".as_slice().into()).await.unwrap();
        }
    }
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let mut elapsed = Vec::new();
    for scope in SCOPES {
        let key = KeyPair::new_user();
        let jwt = f.jwt(&key, "alice", "human");
        let start = Instant::now();
        let (headers, mut body) = open(&f, &key, &jwt, &[*scope]).await;
        let mut snapshot = None;
        if !matches!(*scope, "status" | "presence") {
            let frame = tokio::time::timeout(Duration::from_secs(15), initial_event(&mut body)).await.unwrap();
            assert_eq!(frame.1, "snapshot", "{scope}");
            assert_eq!(frame.2["scope"], *scope);
            snapshot = Some(start.elapsed());
        }
        elapsed.push((*scope, headers, snapshot));
        eprintln!("chat SSE {scope}: headers={headers:?} snapshot={snapshot:?}");
        drop(body);
    }
    eprintln!("chat SSE history (headers / snapshot): {elapsed:?}");
    let start = Instant::now();
    let human = "alice".parse().unwrap();
    let held = f.service.colony(&f.account.public_key()).unwrap().home_guard(&human).lock_owned().await;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let steady = tokio::spawn(commits(js.clone(), stopped));
    let opened = tokio::time::timeout(Duration::from_secs(5), open(&f, &key, &jwt, SCOPES)).await;
    let Ok((headers, mut body)) = opened else {
        drop(held);
        stop.send_replace(true);
        steady.await.unwrap();
        panic!("headers held by Home: {:?}", start.elapsed());
    };
    let mut snapshots = std::collections::HashSet::new();
    let other = tokio::time::timeout(Duration::from_secs(5), async {
        while snapshots.len() < SCOPES.len() - 3 {
            let frame = initial_event(&mut body).await;
            assert_eq!(frame.1, "snapshot");
            let scope = frame.2["scope"].as_str().unwrap();
            if scope != "home:alice" && frame.2["last"] == true {
                snapshots.insert(scope.to_owned());
            }
        }
    })
    .await;
    drop(held);
    assert!(other.is_ok(), "unrelated snapshots held by Home: {snapshots:?}");
    while !snapshots.contains("home:alice") {
        let frame = tokio::time::timeout(Duration::from_secs(15), initial_event(&mut body)).await.unwrap();
        assert_eq!(frame.1, "snapshot");
        if frame.2["last"] == true {
            snapshots.insert(frame.2["scope"].as_str().unwrap().to_owned());
        }
    }
    stop.send_replace(true);
    steady.await.unwrap();
    eprintln!("chat SSE aggregate: headers={headers:?} snapshots={:?}", start.elapsed());
    assert!(headers < Duration::from_secs(5), "headers: {headers:?}");
    assert!(start.elapsed() < Duration::from_secs(5), "aggregate snapshots: {:?}", start.elapsed());
}

#[tokio::test]
async fn chat_sse_message_exactly_once_across_snapshot_live_and_reconnect() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let thread = ants_proto::ThreadId::generate();
    let mut ids = Vec::new();
    for index in 0..4_000 {
        let message = ants_proto::Envelope::on_thread(
            thread.clone(),
            "bob".parse().unwrap(),
            "alice".parse().unwrap(),
            format!("history {index}"),
        );
        ids.push(message.id);
        js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    }
    let scopes = ["messages", "inbox:alice"];
    let (_, mut body) = open(&f, &key, &jwt, &scopes).await;
    for _ in scopes {
        let (_, name, snapshot) = initial_event(&mut body).await;
        assert_eq!(name, "snapshot");
        assert_eq!(snapshot["entities"].as_array().unwrap().len(), 100);
        assert_eq!(snapshot["entities"][0]["key"], ids[3_900].to_string());
        assert_eq!(snapshot["entities"][99]["key"], ids[3_999].to_string());
        let keys = snapshot["entities"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entity| entity["key"].as_str().unwrap().to_owned())
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(keys.len(), 100);
        assert!(ids[3_900..].iter().all(|id| keys.contains(&id.to_string())));
    }
    let marker =
        ants_proto::Envelope::on_thread(thread.clone(), "bob".parse().unwrap(), "alice".parse().unwrap(), "live");
    js.publish(marker.subject(), serde_json::to_vec(&marker).unwrap().into()).await.unwrap().await.unwrap();
    let mut seen = std::collections::HashSet::new();
    let mut live_cursors = Vec::new();
    for _ in scopes {
        let (cursor, name, change) = initial_event(&mut body).await;
        assert_eq!(name, "change");
        assert_eq!(change["key"], marker.id.to_string());
        assert!(seen.insert(change["scope"].as_str().unwrap().to_owned()));
        live_cursors.push(cursor.unwrap());
    }
    drop(body);
    let missed = ants_proto::Envelope::on_thread(thread, "bob".parse().unwrap(), "alice".parse().unwrap(), "missed");
    js.publish(missed.subject(), serde_json::to_vec(&missed).unwrap().into()).await.unwrap().await.unwrap();
    let cursor = live_cursors.last().unwrap();
    let mut resumed = sse(&f, &key, &jwt, "&scope=messages&scope=inbox:alice", Uuid::new_v4(), Some(cursor)).await;
    assert_eq!(resumed.status(), StatusCode::OK);
    let mut seen = std::collections::HashMap::new();
    for _ in scopes {
        let (_, name, change) = initial_event(resumed.body_mut()).await;
        assert_eq!(name, "change");
        let scope = change["scope"].as_str().unwrap().to_owned();
        let key = change["key"].as_str().unwrap().to_owned();
        assert_eq!(key, missed.id.to_string());
        assert!(seen.entry(scope).or_insert_with(std::collections::HashSet::new).insert(key));
    }
    assert_eq!(seen.len(), 2);
    assert!(seen.values().all(|keys| keys.len() == 1));
}

#[tokio::test]
async fn chat_sse_abandoned_open_stops_home_reads() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let human = "alice".parse().unwrap();
    let held = colony.home_guard(&human).lock_owned().await;
    let (headers, body) = tokio::time::timeout(Duration::from_secs(5), open(&f, &key, &jwt, &["status", "home:alice"]))
        .await
        .expect("headers wait for a blocked Home");
    assert!(headers < Duration::from_secs(5));
    drop(body);
    ants_test_support::eventually("abandoned Home reads detach", async || colony.home_watcher(&human).is_none()).await;
    drop(held);
    ants_test_support::quiet_for(Duration::from_millis(100), "no abandoned Home read starts again").await;
    assert!(colony.home_scans(&human) <= 1);
}

#[tokio::test]
async fn chat_sse_malformed_human_does_not_fail_home() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let humans = js.get_key_value(ants_proto::HUMANS_BUCKET).await.unwrap();
    humans.put("bad", b"{}".as_slice().into()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let (_, mut body) = open(&f, &key, &jwt, &["home:alice"]).await;
    let (_, kind, snapshot) = initial_event(&mut body).await;
    assert_eq!(kind, "snapshot");
    assert_eq!(snapshot["scope"], "home:alice");
    assert_eq!(snapshot["entities"][0]["body"]["count"], 0);
}

#[tokio::test]
async fn chat_sse_home_arrives_under_steady_channel_commits() {
    steady_channel_commits(Duration::from_millis(50)).await;
}

#[tokio::test]
async fn chat_sse_home_arrives_under_ten_millisecond_channel_commits() {
    steady_channel_commits(Duration::from_millis(10)).await;
}

async fn steady_channel_commits(period: Duration) {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let channel = "ops".parse::<ants_proto::ChannelId>().unwrap();
    let from = "bob".parse::<ants_proto::UserId>().unwrap();
    let threads =
        [ants_proto::ThreadId::generate(), ants_proto::ThreadId::generate(), ants_proto::ThreadId::generate()];
    for index in 0..2_000 {
        let post = ants_proto::ChannelPost::on_thread(
            channel.clone(),
            threads[index % threads.len()].clone(),
            from.clone(),
            format!("history {index}"),
        );
        js.publish(post.subject(), serde_json::to_vec(&post).unwrap().into()).await.unwrap().await.unwrap();
    }
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let commits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let writer_commits = commits.clone();
    let writer_js = js.clone();
    let writer_threads = threads.clone();
    let writer = tokio::spawn(async move {
        let mut index = 0;
        let mut ticks = tokio::time::interval(period);
        ticks.tick().await;
        loop {
            tokio::select! {
                _ = stopped.changed() => break,
                _ = ticks.tick() => {
                    let post = ants_proto::ChannelPost::on_thread(
                        channel.clone(),
                        writer_threads[index % writer_threads.len()].clone(),
                        from.clone(),
                        format!("live {index}"),
                    );
                    writer_js.publish(post.subject(), serde_json::to_vec(&post).unwrap().into()).await.unwrap().await.unwrap();
                    index += 1;
                    writer_commits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            }
        }
    });
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let (_, mut body) = open(&f, &key, &jwt, &["status", "home:alice"]).await;
    let (_, kind, snapshot) =
        tokio::time::timeout(Duration::from_secs(40), initial_event_within(&mut body, Duration::from_secs(40)))
            .await
            .expect("Home must arrive");
    assert_eq!(kind, "snapshot");
    assert_eq!(snapshot["scope"], "home:alice");
    assert_eq!(snapshot["entities"][0]["body"]["count"], 0);
    assert!(commits.load(std::sync::atomic::Ordering::SeqCst) > 0);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let human = "alice".parse().unwrap();
    let watch = colony.home_watcher(&human).unwrap();
    let mut receiver = watch.subscribe();
    ants_test_support::eventually("more relevant channel commits while Home remains readable", async || {
        commits.load(std::sync::atomic::Ordering::SeqCst) >= 4
    })
    .await;
    let revision = snapshot["entities"][0]["rev"].as_u64().unwrap();
    let scans = colony.home_scans(&human);
    let fresh = tokio::time::timeout(Duration::from_secs(40), crate::messaging::HomeWatch::read(&mut receiver))
        .await
        .expect("Home must stay readable during relevant channel commits")
        .unwrap();
    let further = colony.home_scans(&human).saturating_sub(scans);
    assert!(fresh.rev >= revision);
    assert!(further <= 2, "Home read started {further} further computes");
    stop.send_replace(true);
    writer.await.unwrap();
}

#[tokio::test]
async fn chat_sse_home_reader_after_a_data_notice_rejects_the_older_value() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let (_, mut body) = open(&f, &key, &jwt, &["home:alice"]).await;
    let (_, _, snapshot) = initial_event(&mut body).await;
    let revision = snapshot["entities"][0]["rev"].as_u64().unwrap();
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let human = "alice".parse().unwrap();
    let watch = colony.home_watcher(&human).unwrap();
    let mut notices = watch.subscribe();
    let held = colony.home_guard(&human).lock_owned().await;
    let post = ants_proto::ChannelPost::new(
        "ops".parse().unwrap(),
        "bob".parse().unwrap(),
        "a data commit after the published Home",
    );
    js.publish(post.subject(), serde_json::to_vec(&post).unwrap().into()).await.unwrap().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), notices.changed()).await.unwrap().unwrap();
    let mut reader = watch.subscribe();
    let read = crate::messaging::HomeWatch::read(&mut reader);
    tokio::pin!(read);
    assert!(tokio::time::timeout(Duration::from_millis(150), &mut read).await.is_err());
    drop(held);
    let fresh = tokio::time::timeout(Duration::from_secs(5), &mut read).await.unwrap().unwrap();
    assert!(fresh.rev > revision);
}

#[tokio::test]
async fn chat_sse_home_discards_a_grant_withdrawn_during_compute() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let (_, mut body) = open(&f, &key, &jwt, &["home:alice"]).await;
    let (_, _, snapshot) = initial_event(&mut body).await;
    assert_eq!(snapshot["entities"][0]["body"]["evidence"]["grant"]["kind"], "absent");
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let human = "alice".parse().unwrap();
    let watch = colony.home_watcher(&human).unwrap();
    let mut receiver = watch.subscribe();
    let held = colony.home_guard(&human).lock_owned().await;
    let post = ants_proto::ChannelPost::new("ops".parse().unwrap(), "bob".parse().unwrap(), "start another compute");
    js.publish(post.subject(), serde_json::to_vec(&post).unwrap().into()).await.unwrap().await.unwrap();
    ants_test_support::eventually("Home compute waits for guard", async || colony.home_scans(&human) == 2).await;
    let humans = ants_daemon::records::direct_kv::DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let withdrawal = super::signed_home_grant(&human, None, &jwt, &key);
    super::put_home_grant(&humans, &withdrawal).await;
    tokio::time::timeout(Duration::from_secs(3), receiver.wait_for(|value| value.current().is_none()))
        .await
        .unwrap()
        .unwrap();
    drop(held);
    let fresh = tokio::time::timeout(Duration::from_secs(5), crate::messaging::HomeWatch::read(&mut receiver))
        .await
        .unwrap()
        .unwrap();
    let home = serde_json::from_value::<ants_proto::api::Home>(fresh.body.unwrap()).unwrap();
    super::assert_home_grant(&home, &withdrawal);
    assert_eq!(home.basis, ants_proto::api::AssistantBasis::Excluded);
}

#[tokio::test]
async fn chat_sse_home_get_bounds_watched_and_direct_computes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let alice = "alice".parse().unwrap();
    let bob = "bob".parse().unwrap();
    let watch = colony.home_watch(&js, None, &alice);
    let receiver = watch.subscribe();
    let alice_guard = colony.home_guard(&alice).lock_owned().await;
    let bob_guard = colony.home_guard(&bob).lock_owned().await;
    let alice_key = KeyPair::new_user();
    let alice_jwt = f.jwt(&alice_key, "alice", "human");
    let bob_key = KeyPair::new_user();
    let bob_jwt = f.jwt(&bob_key, "bob", "human");
    let alice_path = f.path("/home/alice");
    let bob_path = f.path("/home/bob");
    let watched = f.signed("GET", &alice_path, &alice_jwt, &alice_key, b"");
    let direct = f.signed("GET", &bob_path, &bob_jwt, &bob_key, b"");
    let (mut watched, mut direct) = (Box::pin(watched), Box::pin(direct));
    assert!(
        tokio::time::timeout(Duration::from_millis(3500), async { tokio::join!(&mut watched, &mut direct) })
            .await
            .is_err()
    );
    let ((watched, watched_headers, _), (direct, direct_headers, _)) =
        tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(watched, direct) }).await.unwrap();
    assert_eq!(watched, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(direct, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(watched_headers["retry-after"], "1");
    assert_eq!(direct_headers["retry-after"], "1");
    drop((receiver, watch, alice_guard, bob_guard));
}

#[tokio::test]
async fn cold_home_reads_history_once_and_catches_done_and_grant_between_passes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let human = "alice".parse::<UserId>().unwrap();
    let bob = "bob".parse::<UserId>().unwrap();
    let humans = ants_daemon::records::direct_kv::DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let entry = ants_proto::HumanEntry::new(bob.clone());
    humans.put(entry.key(), serde_json::to_vec(&entry).unwrap()).await.unwrap();
    let thread = ants_proto::ThreadId::generate();
    let message = ants_proto::Envelope::on_thread(thread.clone(), bob, human.clone(), "home history");
    js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let (home, _) = crate::messaging::compute_home_at(&js, None, &colony, &human, Utc::now).await.unwrap();
    assert_eq!(home.count, Some(1));
    assert_eq!(colony.home_history_reads(), 1);
    let (ready, resume) = colony.home_pass_hook();
    let writer_js = js.clone();
    let writer_thread = thread.clone();
    let writer_human = human.clone();
    let writer = tokio::spawn(async move {
        ready.notified().await;
        let threads =
            ants_daemon::records::direct_kv::DirectKv::new(&writer_js, None, ants_proto::THREADS_BUCKET).await.unwrap();
        let done = ants_proto::ThreadDone::new(writer_thread, writer_human, ants_proto::LogSeq::of_stream(1));
        threads.put(&ants_proto::done_key(&done.thread_id), serde_json::to_vec(&done).unwrap()).await.unwrap();
        resume.notify_one();
    });
    let (home, _) = crate::messaging::compute_home_at(&js, None, &colony, &human, Utc::now).await.unwrap();
    writer.await.unwrap();
    assert_eq!(home.count, Some(0));
    assert_eq!(colony.home_history_reads(), 2);
    let threads = ants_daemon::records::direct_kv::DirectKv::new(&js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    threads.delete(&ants_proto::done_key(&thread)).await.unwrap();
    let mut source = crate::messaging::HomeSource::new(&human);
    let head = js.get_stream(ants_proto::STREAM).await.unwrap().get_info().await.unwrap().state.last_sequence;
    crate::messaging::home_history(&js, &human, head, &mut source).await.unwrap();
    let (first, fingerprint, _) =
        crate::messaging::home_inputs_once(&js, None, &colony, &human, head, Utc::now(), &mut source).await.unwrap();
    assert_eq!(first.count, Some(1));
    let done = ants_proto::ThreadDone::new(thread.clone(), human.clone(), ants_proto::LogSeq::of_stream(1));
    threads.put(&ants_proto::done_key(&thread), serde_json::to_vec(&done).unwrap()).await.unwrap();
    let (done_home, done_fingerprint, _) =
        crate::messaging::home_inputs_once(&js, None, &colony, &human, head, Utc::now(), &mut source).await.unwrap();
    assert_eq!(done_home.count, Some(0));
    assert_ne!(done_fingerprint, fingerprint);
    let humans = ants_daemon::records::direct_kv::DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let grant = super::signed_home_grant(&human, None, &jwt, &key);
    super::put_home_grant(&humans, &grant).await;
    let (fresh, grant_fingerprint, _) =
        crate::messaging::home_inputs_once(&js, None, &colony, &human, head, Utc::now(), &mut source).await.unwrap();
    assert_ne!(grant_fingerprint, done_fingerprint);
    super::assert_home_grant(&fresh, &grant);
}
