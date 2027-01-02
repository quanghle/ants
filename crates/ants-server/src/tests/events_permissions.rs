//! SSE cursor replay and Home approval lookups with the stock service credential on an authenticated bus.

use super::{
    presence_contract::{authenticated_hub, connect_as},
    *,
};
use ants_proto::{
    BOARDS_BUCKET, CHANNELS_BUCKET, COLONY_BUCKET, HUMANS_BUCKET, IDENTITIES_BUCKET, MACHINES_BUCKET, REACTIONS_BUCKET,
    READ_BUCKET, STREAM, TASK_QUEUE_BUCKET, TASKS_BUCKET, TEAMS_BUCKET, THREADS_BUCKET, TRAIL_RUNS_BUCKET,
};
use async_nats::jetstream::{Context, kv::Store, stream::DirectGetErrorKind};

const KV: &[(&str, &str, &str)] = &[
    (TASKS_BUCKET, "demo.a", "task:demo-a"),
    (READ_BUCKET, "alice", "read-marks:alice"),
    (REACTIONS_BUCKET, "alice.00000000-0000-0000-0000-000000000001.check", "reactions"),
    (THREADS_BUCKET, "marks.alice", "thread-states:alice"),
    (BOARDS_BUCKET, "demo", "boards"),
    (TASK_QUEUE_BUCKET, "alice.demo-a", "queue:alice"),
    (TRAIL_RUNS_BUCKET, "server.progress.fixture.phase", "trail-runs"),
    (COLONY_BUCKET, "dev-a", "colony"),
    (HUMANS_BUCKET, "alice", "humans"),
    (IDENTITIES_BUCKET, "dev-a", "identities"),
    (TEAMS_BUCKET, "directory", "teams"),
    (CHANNELS_BUCKET, "ops", "channels"),
    (MACHINES_BUCKET, "m.moves", "admin:m"),
];

fn value(bucket: &str, version: u64) -> Value {
    match bucket {
        HUMANS_BUCKET => {
            let mut value = ants_proto::HumanEntry::new("alice".parse().unwrap());
            value.registered_at += chrono::Duration::seconds(i64::try_from(version).unwrap());
            serde_json::to_value(value).unwrap()
        }
        IDENTITIES_BUCKET => {
            let mut value = ants_proto::AntIdentity::new("dev-a".parse().unwrap(), "seed".into(), Utc::now());
            value.prompts = version;
            serde_json::to_value(value).unwrap()
        }
        CHANNELS_BUCKET => {
            let mut value = ants_proto::ChannelEntry::new("ops".parse().unwrap());
            value.description = Some(version.to_string());
            serde_json::to_value(value).unwrap()
        }
        REACTIONS_BUCKET => {
            let by = "alice".parse().unwrap();
            let message = "00000000-0000-0000-0000-000000000001".parse().unwrap();
            serde_json::to_value(ants_proto::ReactionEntry::new(by, message, "check".parse().unwrap())).unwrap()
        }
        TASKS_BUCKET => {
            let event = ants_proto::TaskEvent {
                task: "demo-a".parse().unwrap(),
                by: "alice".parse().unwrap(),
                at: Utc::now(),
                fence: None,
                request: None,
                change: ants_proto::TaskChange::Created {
                    draft: ants_proto::TaskDraft::new(format!("fixture {version}"), 2),
                },
            };
            let task = ants_proto::Task::apply(None, &event).unwrap();
            serde_json::to_value(ants_proto::TaskRecord { event, task }).unwrap()
        }
        TRAIL_RUNS_BUCKET => {
            let event = ants_proto::StatusEvent::new(
                "dev-a".parse().unwrap(),
                ants_proto::ThreadId::generate(),
                ants_proto::StatusUpdate::Phase { run: "fixture".parse().unwrap(), phase: version.to_string() },
            );
            serde_json::to_value(event).unwrap()
        }
        MACHINES_BUCKET => json!({"moves":[]}),
        _ => json!({"version":version}),
    }
}

async fn put(store: &Store, bucket: &str, key: &str, version: u64) -> u64 {
    store.put(key, serde_json::to_vec(&value(bucket, version)).unwrap().into()).await.unwrap()
}

async fn head(js: &Context, bucket: &str) -> crate::events::Head {
    let name = ants_proto::subject::kv_stream(bucket);
    let info = js.get_stream(name).await.unwrap().get_info().await.unwrap();
    let incarnation = if bucket == TRAIL_RUNS_BUCKET {
        chrono::DateTime::<Utc>::from(std::time::SystemTime::from(info.created))
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
    } else {
        info.created.unix_timestamp_nanos().to_string()
    };
    crate::events::Head { incarnation, pos: info.state.last_sequence }
}

async fn milestone_event(
    body: &mut hyper::body::Incoming,
    pending: &mut std::collections::VecDeque<String>,
) -> (Option<String>, String, Value) {
    loop {
        if pending.is_empty() {
            let bytes = wire_frame(body).await.unwrap();
            pending.extend(event_frames(&mut String::new(), std::str::from_utf8(&bytes).unwrap()));
        }
        let frame = pending.pop_front().unwrap();
        if let Some(name) = frame.lines().find_map(|line| line.strip_prefix("event: ")) {
            let cursor = frame.lines().find_map(|line| line.strip_prefix("id: ")).map(str::to_owned);
            let value =
                serde_json::from_str(frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap()).unwrap();
            return (cursor, name.to_owned(), value);
        }
    }
}

async fn replay_stores(
    f: &mut Fixture,
    nats: &ants_test_support::NatsServer,
) -> (Context, std::collections::BTreeMap<&'static str, Store>) {
    let (admin, _, _) = connect_as(
        nats,
        &f.account,
        ants_proto::Permissions { publish: vec![">".into()], subscribe: vec![">".into()] },
    )
    .await;
    let admin = async_nats::jetstream::new(admin);
    admin.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let mut stores = std::collections::BTreeMap::new();
    for &(bucket, key, _) in KV {
        let store = admin
            .create_key_value(async_nats::jetstream::kv::Config {
                bucket: bucket.into(),
                history: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(put(&store, bucket, key, 1).await, 1);
        stores.insert(bucket, store);
    }
    let (client, service_key, service_jwt) = connect_as(nats, &f.account, ants_proto::Permissions::for_server()).await;
    let service_js = async_nats::jetstream::new(client);
    f.with_bus(nats).await;
    credentials(&f.state.join("bus.creds"), &service_jwt, &service_key);
    let _ = f.service.state.js.set(service_js.clone());
    assert!(service_js.get_stream("KV_ants_tasks").await.is_ok());
    (service_js, stores)
}

async fn check_bucket_permissions(service_js: &Context, store: &Store, bucket: &'static str, key: &str, scope: &str) {
    let name = ants_proto::subject::kv_stream(bucket);
    assert!(!ants_proto::Permissions::for_server().publishes(&format!("$JS.API.STREAM.MSG.GET.{name}")));
    let stream = service_js.get_stream(&name).await.unwrap();
    if bucket == TASKS_BUCKET {
        assert!(stream.get_raw_message(1).await.is_err(), "{scope}: stock service has no raw KV get");
    }
    assert_eq!(stream.direct_get(1).await.unwrap().sequence, 1, "{scope}");
    assert_eq!(stream.direct_get(2).await.unwrap_err().kind(), DirectGetErrorKind::NotFound, "{scope}");
    assert_eq!(put(store, bucket, key, 2).await, 2);
    let head = head(service_js, bucket).await;
    let position = ants_proto::api::Position {
        pos: 1,
        source: ants_proto::api::CursorSource { kind: "js".into(), incarnation: head.incarnation.clone() },
    };
    assert_eq!(
        crate::events::reason(
            Some(service_js),
            crate::events::Source::Kv(bucket),
            &head,
            Some(&position),
            false,
            Duration::from_secs(3600)
        )
        .await
        .unwrap(),
        None,
        "{scope}"
    );
    assert_eq!(stream.direct_get(2).await.unwrap().sequence, 2);
}

async fn replay_reactions(f: &Fixture, store: &Store, bucket: &str, kv_key: &str, scope: &str) {
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let mut first = sse(f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), None).await;
    assert_eq!(first.status(), StatusCode::OK);
    let (cursor, name, snapshot) = initial_event(first.body_mut()).await;
    assert_eq!((cursor, name.as_str(), snapshot["entities"].as_array().unwrap().len()), (None, "snapshot", 0));
    put(store, bucket, kv_key, 3).await;
    let (cursor, name, change) = event(first.body_mut()).await;
    assert_eq!((cursor, name.as_str(), change["rev"].as_u64()), (None, "change", Some(3)));
}

async fn replay_scope(f: &Fixture, store: &Store, bucket: &str, kv_key: &str, scope: &str) {
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let mut first = sse(f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), None).await;
    assert_eq!(first.status(), StatusCode::OK, "{scope}");
    let (cursor, name, snapshot) = initial_event(first.body_mut()).await;
    assert_eq!(name, "snapshot", "{scope}: {snapshot}");
    let before = snapshot["watermark"].as_u64().unwrap();
    assert!(before >= 2, "{scope}");
    assert_eq!(snapshot["entities"].as_array().unwrap().len(), 1, "{scope}: {snapshot}");
    let cursor = cursor.unwrap();
    let revision = put(store, bucket, kv_key, before + 1).await;
    assert_eq!(revision, before + 1);
    let latest = put(store, bucket, kv_key, before + 2).await;
    assert_eq!(latest, revision + 1);
    let mut replay = sse(f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), Some(&cursor)).await;
    assert_eq!(replay.status(), StatusCode::OK, "{scope}");
    let (first_cursor, name, change) = initial_event(replay.body_mut()).await;
    assert_eq!((name.as_str(), change["rev"].as_u64()), ("change", Some(revision)), "{scope}: {change}");
    let key_name = match bucket {
        TASKS_BUCKET => "demo-a",
        TRAIL_RUNS_BUCKET => "fixture.phase",
        _ => kv_key,
    };
    assert_eq!(change["key"], key_name, "{scope}");
    assert!(first_cursor.is_some(), "{scope}");
    let (next, name, change) = event(replay.body_mut()).await;
    assert_eq!((name.as_str(), change["rev"].as_u64()), ("change", Some(latest)), "{scope}: {change}");
    assert_eq!(change["key"], key_name, "{scope}");
    assert!(next.is_some(), "{scope}");
    let mut again = sse(f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), next.as_deref()).await;
    assert_eq!(again.status(), StatusCode::OK, "{scope}");
    if bucket == TRAIL_RUNS_BUCKET {
        if let Ok(Some(frame)) = tokio::time::timeout(Duration::from_millis(100), again.body_mut().frame()).await {
            let frame = frame.unwrap().into_data().unwrap();
            assert!(frame.starts_with(b": keepalive\n\n"), "{scope}: {frame:?}");
        }
    } else {
        assert_eq!(wire_frame(again.body_mut()).await.unwrap(), "retry: 1000\n\n");
        assert!(tokio::time::timeout(Duration::from_millis(100), again.body_mut().frame()).await.is_err(), "{scope}");
    }
}

async fn stale_and_missing(service_js: &Context, store: &Store) {
    let current = head(service_js, TASKS_BUCKET).await;
    let position = api::Position {
        pos: 1,
        source: api::CursorSource { kind: "js".into(), incarnation: current.incarnation.clone() },
    };
    assert_eq!(
        crate::events::reason(
            Some(service_js),
            crate::events::Source::Kv(TASKS_BUCKET),
            &current,
            Some(&position),
            false,
            Duration::ZERO
        )
        .await
        .unwrap(),
        Some(api::ResyncReason::StaleCursor)
    );
    store.purge("demo.a").await.unwrap();
    let current = head(service_js, TASKS_BUCKET).await;
    assert_eq!(
        crate::events::reason(
            Some(service_js),
            crate::events::Source::Kv(TASKS_BUCKET),
            &current,
            Some(&position),
            false,
            Duration::from_secs(3600)
        )
        .await
        .unwrap(),
        Some(api::ResyncReason::Gap)
    );
}

#[tokio::test]
async fn stock_service_sse_reconnect_replays_every_kv_source_once() {
    let mut f = Fixture::new().await;
    let Some(nats) = authenticated_hub(&f.account) else { return };
    let (service_js, stores) = replay_stores(&mut f, &nats).await;
    for &(bucket, key, scope) in KV {
        check_bucket_permissions(&service_js, &stores[bucket], bucket, key, scope).await;
    }
    for &(bucket, kv_key, scope) in KV {
        if bucket == REACTIONS_BUCKET {
            replay_reactions(&f, &stores[bucket], bucket, kv_key, scope).await;
            continue;
        }
        let aliases = match bucket {
            TASKS_BUCKET => vec![scope, "board:demo"],
            TRAIL_RUNS_BUCKET => vec![scope, "trail-run:fixture"],
            _ => vec![scope],
        };
        for scope in aliases {
            replay_scope(&f, &stores[bucket], bucket, kv_key, scope).await;
        }
    }
    stale_and_missing(&service_js, &stores[TASKS_BUCKET]).await;
}

#[tokio::test]
async fn stock_service_sse_reconnect_replays_milestone_scopes_once() {
    use ants_proto::{MilestoneOp, Requester, TaskOp, TaskOutcome, TaskRequest};
    let mut f = Fixture::new().await;
    let Some(nats) = authenticated_hub(&f.account) else { return };
    let (admin, _, _) = connect_as(
        &nats,
        &f.account,
        ants_proto::Permissions { publish: vec![">".into()], subscribe: vec![">".into()] },
    )
    .await;
    let admin = async_nats::jetstream::new(admin);
    task_stores(&admin).await;
    let (client, service_key, service_jwt) = connect_as(&nats, &f.account, ants_proto::Permissions::for_server()).await;
    let js = async_nats::jetstream::new(client);
    f.with_bus(&nats).await;
    credentials(&f.state.join("bus.creds"), &service_jwt, &service_key);
    let _ = f.service.state.js.set(js.clone());
    let keeper = Arc::new(ants_daemon::tasks::keeper::Keeper::open(&js, None).await.unwrap());
    let _ = f.service.state.keeper.set(keeper.clone());
    let by = Requester::Human("alice".parse().unwrap());
    let create = TaskRequest::new(
        &by,
        TaskOp::Milestone(MilestoneOp::Create {
            name: "Release".into(),
            board: "demo".parse().unwrap(),
            release_version: None,
            local_owner: None,
        }),
    );
    let (milestone, first) = match keeper.answer(&create).await.unwrap() {
        TaskOutcome::MilestoneApplied { milestone, last, .. } => (milestone, last),
        other => panic!("{other:?}"),
    };
    assert!(first > 0);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let scopes = ["milestones".to_owned(), format!("milestone:{milestone}")];
    let mut cursors = Vec::new();
    for scope in &scopes {
        let mut first = sse(&f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), None).await;
        assert_eq!(first.status(), StatusCode::OK);
        let (cursor, name, snapshot) = initial_event(first.body_mut()).await;
        assert_eq!(name, "snapshot", "{scope}: {snapshot}");
        assert_eq!(snapshot["entities"][0]["key"], milestone.to_string());
        cursors.push(cursor.unwrap());
    }
    let activate =
        TaskRequest::new(&by, TaskOp::Milestone(MilestoneOp::Activate { milestone: milestone.clone(), reason: None }));
    let revision = match keeper.answer(&activate).await.unwrap() {
        TaskOutcome::MilestoneApplied { last, .. } => last,
        other => panic!("{other:?}"),
    };
    assert!(revision > first);
    let target = TaskRequest::new(
        &by,
        TaskOp::Milestone(MilestoneOp::SetBoardTarget {
            milestone: milestone.clone(),
            board: "demo".parse().unwrap(),
            repo: "https://example.com/ants".into(),
            branch: "main".into(),
            tip: None,
        }),
    );
    let latest = match keeper.answer(&target).await.unwrap() {
        TaskOutcome::MilestoneApplied { last, .. } => last,
        other => panic!("{other:?}"),
    };
    assert!(latest > revision);
    for (scope, cursor) in scopes.iter().zip(&cursors) {
        let mut replay = sse(&f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), Some(cursor)).await;
        assert_eq!(replay.status(), StatusCode::OK, "{scope}");
        let mut pending = std::collections::VecDeque::new();
        let (first_cursor, name, change) = milestone_event(replay.body_mut(), &mut pending).await;
        assert_eq!((name.as_str(), change["rev"].as_u64()), ("change", Some(revision)), "{scope}: {change}");
        assert_eq!(change["body"]["milestone"]["phase"], "active");
        assert!(first_cursor.is_some());
        let mut seen = std::collections::BTreeSet::from([revision]);
        let mut next = None;
        while !seen.contains(&latest) {
            let (cursor, name, change) = milestone_event(replay.body_mut(), &mut pending).await;
            let rev = change["rev"].as_u64().unwrap();
            assert_eq!(name, "change", "{scope}: {change}");
            assert!(rev > revision && rev <= latest, "{scope}: {change}");
            assert!(seen.insert(rev), "{scope}: duplicate {rev}");
            assert!(cursor.is_some(), "{scope}");
            next = cursor;
        }
        assert!(next.is_some());
        let mut again = sse(&f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), next.as_deref()).await;
        assert_eq!(again.status(), StatusCode::OK, "{scope}");
        assert_eq!(wire_frame(again.body_mut()).await.unwrap(), "retry: 1000\n\n");
        assert!(tokio::time::timeout(Duration::from_millis(100), again.body_mut().frame()).await.is_err(), "{scope}");
    }
}

#[tokio::test]
async fn stock_service_home_approval_lookups_use_the_ants_stream_grant() {
    let mut f = Fixture::new().await;
    let Some(nats) = authenticated_hub(&f.account) else { return };
    let (admin, _, _) = connect_as(
        &nats,
        &f.account,
        ants_proto::Permissions { publish: vec![">".into()], subscribe: vec![">".into()] },
    )
    .await;
    let admin = async_nats::jetstream::new(admin);
    admin.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    for bucket in [THREADS_BUCKET, READ_BUCKET, HUMANS_BUCKET, ants_proto::DEVICES_BUCKET] {
        admin
            .create_key_value(async_nats::jetstream::kv::Config {
                bucket: bucket.into(),
                history: 10,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    let (client, service_key, service_jwt) = connect_as(&nats, &f.account, ants_proto::Permissions::for_server()).await;
    let js = async_nats::jetstream::new(client);
    f.with_bus(&nats).await;
    credentials(&f.state.join("bus.creds"), &service_jwt, &service_key);
    let _ = f.service.state.js.set(js.clone());
    let stream = js.get_stream(STREAM).await.unwrap();
    let mut request = ants_proto::ApprovalRequest::new(
        "dev-a".parse().unwrap(),
        ants_proto::ThreadId::generate(),
        ants_proto::ToolCall::default(),
        vec![ants_proto::Verdict::AllowOnce],
        Duration::from_secs(60),
    );
    request.human = Some("alice".parse().unwrap());
    let subject = request.decision_subject();
    assert!(matches!(
        stream.get_last_raw_message_by_subject(&subject).await.unwrap_err().kind(),
        async_nats::jetstream::stream::LastRawMessageErrorKind::NoMessageFound
    ));
    assert!(ants_proto::Permissions::for_server().publishes("$JS.API.STREAM.MSG.GET.ANTS"));
    js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap().await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let who = principal(&f, &key, &jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let scope = api::Scope::new("home:alice").unwrap();
    let home = async || {
        let entity = crate::messaging::home_snapshot(&js, None, &who, &colony, &scope).await.unwrap();
        serde_json::from_value::<api::Home>(entity.body.unwrap()).unwrap()
    };
    assert_eq!(home().await.count, Some(1));
    let decision = request.decide(ants_proto::Verdict::AllowOnce);
    js.publish(decision.subject(), serde_json::to_vec(&decision).unwrap().into()).await.unwrap().await.unwrap();
    assert_eq!(
        stream.get_last_raw_message_by_subject(&subject).await.unwrap().payload.as_ref(),
        serde_json::to_vec(&decision).unwrap()
    );
    assert_eq!(home().await.count, Some(0));
}
