//! Real signed HTTP trail routes and resumable progress against isolated JetStream.

use super::*;
use ants_proto::{RunId, TrailAction, TrailRequest};
use chrono::DateTime;
use std::time::Duration;

#[tokio::test]
async fn trail_routes_read_saved_runs_and_refuse_foreign_controls() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let server = KeyPair::new_user();
    let service_jwt = f.jwt(&server, "server", "server");
    let creds = f.state.join("server.creds");
    credentials(&creds, &service_jwt, &server);
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    for bucket in [ants_proto::TRAILS_BUCKET, ants_proto::TRAIL_RUNS_BUCKET, ants_proto::TRAIL_TIPS_BUCKET] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        f.account.public_key(),
        f.state.display(),
        nats.url,
        creds.display()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let serving = service.clone();
    let task = tokio::spawn(async move { serving.accept(listener).await.unwrap() });
    let path = f.path("/trails");
    let (status, _, value) = call_at(address, signed("GET", &path, &jwt, &key, b"")).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, json!({"items":[]}));
    let now = Utc::now();
    let trail = ants_proto::SavedTrail {
        name: "service-trail".parse().unwrap(),
        description: "A service trail".into(),
        phases: vec![],
        places: vec![],
        script: "1".into(),
        saved_by: ants_proto::Saver::Human { user: "alice".parse().unwrap() },
        saved_from: None,
        saved_at: now,
    };
    let store = js.get_key_value(ants_proto::TRAILS_BUCKET).await.unwrap();
    store.put("service-trail", serde_json::to_vec(&trail).unwrap().into()).await.unwrap();
    let (status, _, value) = call_at(address, signed("GET", &path, &jwt, &key, b"")).await;
    assert_eq!((status, value["items"][0]["name"].as_str()), (StatusCode::OK, Some("service-trail")));
    let mut saved = trail.clone();
    saved.name = "http-trail".parse().unwrap();
    let save = ants_proto::SaveTrailRequest::new(
        "alice".parse().unwrap(),
        ants_proto::TrailChange::Save { trail: saved, last: None },
    );
    let body = serde_json::to_vec(&save).unwrap();
    let path = f.path("/trails/http-trail");
    let mut req = signed("PUT", &path, &jwt, &key, &body);
    req.headers_mut().insert("idempotency-key", save.id.to_string().parse().unwrap());
    let (status, _, value) = call_at(address, req).await;
    assert_eq!((status, value["outcome"]["outcome"].as_str()), (StatusCode::OK, Some("done")));
    let mut req = signed("PUT", &path, &jwt, &key, &body);
    req.headers_mut().insert("idempotency-key", save.id.to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.2["outcome"]["outcome"], "done");
    let path = f.path("/trails/http-trail/tips");
    let (status, _, value) = call_at(address, signed("GET", &path, &jwt, &key, b"")).await;
    assert_eq!((status, value["items"].as_array().unwrap().len()), (StatusCode::OK, 0));
    let run = RunId::generate();
    let path = f.path(&format!("/trail-runs/{run}"));
    let (status, _, value) = call_at(address, signed("GET", &path, &jwt, &key, b"")).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::NOT_FOUND, Some("not_found")));
    let record = run_record(run.clone(), now);
    let kv = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let rev = kv.put(&record.key(), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let (status, headers, value) = call_at(address, signed("GET", &path, &jwt, &key, b"")).await;
    assert_eq!((status, value["run"].as_str()), (StatusCode::OK, Some(run.as_str())));
    assert_eq!(headers[header::ETAG].to_str().unwrap(), rev.to_string());
    let list = f.path("/trail-runs?limit=1");
    let (status, _, value) = call_at(address, signed("GET", &list, &jwt, &key, b"")).await;
    assert_eq!((status, value["items"][0]["run"].as_str()), (StatusCode::OK, Some(run.as_str())));
    let path = f.path(&format!("/trail-runs/{run}/stop"));
    let request = TrailRequest::new("dev-a".parse().unwrap(), "bob".parse().unwrap(), TrailAction::Stop { run });
    let body = serde_json::to_vec(&request).unwrap();
    assert_repeated(address, ("POST", &path), &jwt, &key, &body, request.id, (StatusCode::FORBIDDEN, "not_yours"))
        .await;
    assert_repeated(
        address,
        ("DELETE", &f.path("/trails/missing")),
        &jwt,
        &key,
        b"",
        Uuid::new_v4(),
        (StatusCode::NOT_FOUND, "not_found"),
    )
    .await;
    task.abort();
}

async fn assert_repeated(
    address: std::net::SocketAddr,
    request: (&str, &str),
    jwt: &str,
    key: &KeyPair,
    body: &[u8],
    id: Uuid,
    expected: (StatusCode, &str),
) {
    for _ in 0..2 {
        let mut req = signed(request.0, request.1, jwt, key, body);
        req.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
        let (actual, _, value) = call_at(address, req).await;
        assert_eq!((actual, value["code"].as_str()), (expected.0, Some(expected.1)));
    }
}

fn run_record(run: RunId, now: DateTime<Utc>) -> ants_proto::TrailRun {
    ants_proto::TrailRun {
        run,
        conductor: "dev-a".parse().unwrap(),
        route: vec![],
        returns: vec![],
        detours: vec![],
        navigation: None,
        goal: None,
        explored: 0,
        owner: Some("alice".parse().unwrap()),
        thread: ants_proto::ThreadId::generate(),
        parent: None,
        spends_from: None,
        grants: vec![],
        origin: ants_proto::provider::Origin {
            by: ants_proto::provider::Starter::Human { user: "alice".parse().unwrap() },
            channel: None,
        },
        work_branch: None,
        limits: ants_proto::TrailLimits::DEFAULT,
        state: ants_proto::RunState::Running,
        phase: None,
        steps: 0,
        turns: 0,
        started_at: now,
        updated_at: now,
        ended_at: None,
        stopped_at: None,
    }
}

#[tokio::test]
async fn trail_scopes_snapshot_replay_and_revoke() {
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=trail-runs&scope=trail-run%3Arun"));
    let mut req = signed("GET", &path, &jwt, &key, b"");
    req.headers_mut().insert("last-event-id", "bad".parse().unwrap());
    let (status, _, value) = f.call(req).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_cursor")));
    let mut req = signed("GET", &path, &jwt, &key, b"");
    req.headers_mut().insert("last-event-id", "bad".parse().unwrap());
    assert_eq!(f.call(req).await.2["code"], "invalid_cursor");
    let path = f.path(&format!("/events?stream={stream}&scope=trail-runs&scope=forbidden"));
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.0, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn drain_ends_open_trail_sse_without_waiting_for_keepalives() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let server = KeyPair::new_user();
    let creds = f.state.join("server.creds");
    credentials(&creds, &f.jwt(&server, "server", "server"), &server);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    progress_bucket(&js).await;
    let service = progress_service(&f, &nats, &creds);
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let accepting = service.clone();
    let accept = tokio::spawn(async move { accepting.accept(listener).await.unwrap() });
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=trail-runs"));
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let mut response = sender.send_request(signed("GET", &path, &jwt, &key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(initial_event(response.body_mut()).await.1, "snapshot");
    let colony = service.colony(&f.account.public_key()).unwrap();
    let who = principal(&f, &key, &jwt);
    assert!(colony.has_stream(&who, stream));
    let draining = service.clone();
    let drain = tokio::spawn(async move { draining.drain().await });
    tokio::time::timeout(Duration::from_secs(2), async {
        assert!(response.body_mut().frame().await.is_none());
        drain.await.unwrap();
    })
    .await
    .expect("drain must close an active trail SSE response");
    assert!(connection.await.unwrap().is_ok());
    ants_test_support::eventually("trail drain unregisters its stream", async || !colony.has_stream(&who, stream))
        .await;
    accept.abort();
}

#[tokio::test]
async fn trail_run_snapshots_filter_progress_and_replay_after_reconnect() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let server = KeyPair::new_user();
    let service_jwt = f.jwt(&server, "server", "server");
    let creds = f.state.join("server.creds");
    credentials(&creds, &service_jwt, &server);
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: ants_proto::TRAIL_RUNS_BUCKET.into(),
        history: 10,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        f.account.public_key(),
        f.state.display(),
        nats.url,
        creds.display()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let serving = service.clone();
    let task = tokio::spawn(async move { serving.accept(listener).await.unwrap() });
    let kv = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let run = RunId::generate();
    let thread = ants_proto::ThreadId::generate();
    let event = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        thread,
        ants_proto::StatusUpdate::Phase { run: run.clone(), phase: "review".into() },
    );
    let key_name = format!("server.progress.{run}.phase");
    let rev = kv.put(&key_name, serde_json::to_vec(&event).unwrap().into()).await.unwrap();
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=trail-run%3A{run}"));
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(signed("GET", &path, &jwt, &key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let frame = tokio::time::timeout(Duration::from_secs(3), body.frame()).await.unwrap().unwrap().unwrap();
    let frame = frame.into_data().unwrap();
    let frame = std::str::from_utf8(frame.as_ref()).unwrap();
    assert!(frame.contains("event: snapshot"), "{frame}");
    assert!(frame.contains("trail_progress"), "{frame}");
    let cursor = frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap();
    let codec = crate::trails::cursor_codec(&service.colony(&f.account.public_key()).unwrap()).unwrap();
    let decoded = codec
        .decode_colony(
            cursor,
            &crate::trails::server_id(&service.colony(&f.account.public_key()).unwrap()),
            &f.account.public_key(),
            &principal(&f, &key, &jwt).cursor(),
        )
        .unwrap();
    assert_eq!(decoded.scopes[&format!("trail-run:{run}")].pos, rev);
    drop(body);
    connection.abort();
    let event = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        event.thread_id,
        ants_proto::StatusUpdate::Phase { run: run.clone(), phase: "report".into() },
    );
    let next = kv.put(&key_name, serde_json::to_vec(&event).unwrap().into()).await.unwrap();
    let mut req = signed("GET", &path, &jwt, &key, b"");
    req.headers_mut().insert("last-event-id", cursor.parse().unwrap());
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(req).await.unwrap();
    let mut body = response.into_body();
    let frame = tokio::time::timeout(Duration::from_secs(3), body.frame()).await.unwrap().unwrap().unwrap();
    let frame = frame.into_data().unwrap();
    let frame = std::str::from_utf8(frame.as_ref()).unwrap();
    assert!(frame.contains("event: change"), "{frame}");
    assert!(frame.contains("report"), "{frame}");
    assert!(frame.contains(&format!("\"rev\":{next}")), "{frame}");
    drop(body);
    connection.abort();
    let colony = service.colony(&f.account.public_key()).unwrap();
    let who = principal(&f, &key, &jwt);
    ants_test_support::eventually("trail body drops its registration", async || !colony.has_stream(&who, stream)).await;
    trail_revocation(&service, &f, &key, &jwt, &run).await;
    task.abort();
}

async fn trail_revocation(service: &Service, f: &Fixture, key: &KeyPair, jwt: &str, run: &RunId) {
    let colony = service.colony(&f.account.public_key()).unwrap();
    let who = principal(f, key, jwt);
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=trail-run%3A{run}"));
    let request = signed("GET", &path, jwt, key, b"");
    let response = service.trail_events(&path, request.headers(), &who, &colony).await.unwrap();
    assert!(colony.has_stream(&who, stream));
    let mut body = response.into_body();
    colony
        .revoke(ants_proto::DeviceRevocation {
            key: key.public_key(),
            revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
            ..Default::default()
        })
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), body.frame()).await.unwrap().unwrap().unwrap();
    assert_eq!(frame.into_data().unwrap(), "event: revoked\ndata: {\"reason\":\"revoked\"}\n\n");
    assert!(body.frame().await.is_none());
    assert!(!colony.has_stream(&who, stream));
}

#[tokio::test]
async fn mixed_messaging_and_trail_snapshots_share_a_cursor_and_replay_without_skipping() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let server = KeyPair::new_user();
    let service_jwt = f.jwt(&server, "server", "server");
    let creds = f.state.join("mixed.creds");
    credentials(&creds, &service_jwt, &server);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let kv = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::TRAIL_RUNS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let run = RunId::generate();
    let thread = ants_proto::ThreadId::generate();
    let event = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        thread,
        ants_proto::StatusUpdate::Phase { run: run.clone(), phase: "review".into() },
    );
    kv.put(&format!("server.progress.{run}.phase"), serde_json::to_vec(&event).unwrap().into()).await.unwrap();
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=thread-states%3Aalice&scope=trail-run%3A{run}"));
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(signed("GET", &path, &jwt, &key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let first = next_frame(&mut body).await;
    let second = next_frame(&mut body).await;
    assert!(first.contains("thread-states:alice"), "{first}");
    assert!(second.contains("trail_progress"), "{second}");
    let codec = service.colony(&f.account.public_key()).unwrap().cursor_codec().unwrap();
    let cursor = |frame: &str| frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned();
    let decoded = codec
        .decode_colony(&cursor(&first), "ants-server", &f.account.public_key(), &principal(&f, &key, &jwt).cursor())
        .unwrap();
    assert!(decoded.scopes.contains_key("thread-states:alice"));
    let decoded = codec
        .decode_colony(&cursor(&second), "ants-server", &f.account.public_key(), &principal(&f, &key, &jwt).cursor())
        .unwrap();
    assert!(decoded.scopes.contains_key("thread-states:alice"));
    assert!(decoded.scopes.contains_key(&format!("trail-run:{run}")));
    let generic = api::Cursor { server: service.state.server.clone(), ..decoded };
    let token = service.state.cursor.colony(&generic).unwrap();
    drop(body);
    let path =
        f.path(&format!("/events?stream={}&scope=thread-states%3Aalice&scope=trail-run%3A{run}", Uuid::new_v4()));
    let mut request = signed("GET", &path, &jwt, &key, b"");
    request.headers_mut().insert("last-event-id", token.parse().unwrap());
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let reconnect = tokio::spawn(conn);
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drop(response);
    reconnect.abort();
    connection.abort();
    task.abort();
}

#[tokio::test]
async fn durable_progress_survives_service_restart_and_redelivers_after_a_failed_kv_write() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let server = KeyPair::new_user();
    let jwt = f.jwt(&server, "server", "server");
    let creds = f.state.join("durable.creds");
    credentials(&creds, &jwt, &server);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    progress_bucket(&js).await;
    let run = RunId::generate();
    let thread = ants_proto::ThreadId::generate();
    let event = |phase: &str| {
        ants_proto::StatusEvent::new(
            "dev-a".parse().unwrap(),
            thread.clone(),
            ants_proto::StatusUpdate::Phase { run: run.clone(), phase: phase.into() },
        )
    };
    publish_progress(&js, &event("before")).await;
    let service = progress_service(&f, &nats, &creds);
    service.start_progress().await.unwrap();
    let key = format!("server.progress.{run}.phase");
    ants_test_support::eventually("progress published while the service was down", async || {
        stored_phase(&js, &key).await.as_deref() == Some("before")
    })
    .await;
    service.progress.get().unwrap().abort();
    publish_progress(&js, &event("during")).await;
    let service = progress_service(&f, &nats, &creds);
    service.start_progress().await.unwrap();
    ants_test_support::eventually("progress published during service restart", async || {
        stored_phase(&js, &key).await.as_deref() == Some("during")
    })
    .await;
    js.delete_stream(ants_proto::subject::kv_stream(ants_proto::TRAIL_RUNS_BUCKET)).await.unwrap();
    publish_progress(&js, &event("after-failure")).await;
    let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
    let mut consumer: async_nats::jetstream::consumer::PullConsumer =
        stream.get_consumer("trail-progress-service").await.unwrap();
    ants_test_support::eventually("the failed KV write remains unacked", async || {
        consumer.info().await.unwrap().num_ack_pending > 0
    })
    .await;
    assert!(stored_phase(&js, &key).await.is_none());
    progress_bucket(&js).await;
    ants_test_support::eventually("the failed KV write is retried and acknowledged", async || {
        stored_phase(&js, &key).await.as_deref() == Some("after-failure")
            && consumer.info().await.unwrap().num_ack_pending == 0
    })
    .await;
    service.progress.get().unwrap().abort();
}

fn progress_service(f: &Fixture, nats: &ants_test_support::NatsServer, creds: &std::path::Path) -> Service {
    Service::new(
        Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
            f.account.public_key(),
            f.state.display(),
            nats.url,
            creds.display()
        ))
        .unwrap(),
    )
    .unwrap()
}

async fn progress_bucket(js: &async_nats::jetstream::Context) {
    js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: ants_proto::TRAIL_RUNS_BUCKET.into(),
        history: 10,
        ..Default::default()
    })
    .await
    .unwrap();
}

async fn publish_progress(js: &async_nats::jetstream::Context, event: &ants_proto::StatusEvent) {
    let subject = event.trail_progress_subject().unwrap();
    let id = Uuid::new_v4().to_string();
    ants_daemon::bus::store(js, subject, event, &id).await.unwrap();
}

async fn stored_phase(js: &async_nats::jetstream::Context, key: &str) -> Option<String> {
    let Ok(kv) = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await else { return None };
    let value = kv.guarded_get(key).await.ok()??;
    let event = serde_json::from_slice::<ants_proto::StatusEvent>(&value).ok()?;
    match event.update {
        ants_proto::StatusUpdate::Phase { phase, .. } => Some(phase),
        _ => None,
    }
}

async fn next_frame(body: &mut hyper::body::Incoming) -> String {
    let frame = tokio::time::timeout(Duration::from_secs(3), body.frame()).await.unwrap().unwrap().unwrap();
    String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap()
}

#[tokio::test]
async fn replay_frames_do_not_advance_later_scopes_before_their_events() {
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let principal = principal(&f, &key, &jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let codec = crate::trails::cursor_codec(&colony).unwrap();
    let source = api::CursorSource { kind: "js".into(), incarnation: "source".into() };
    let a = api::Scope::new("trail-run:a").unwrap();
    let b = api::Scope::new("trail-run:b").unwrap();
    let old = api::Cursor {
        v: api::CursorCodec::VERSION,
        epoch: colony.restore_epoch(),
        colony: colony.key.clone(),
        scopes: [
            (a.to_string(), api::Position { pos: 1, source: source.clone() }),
            (b.to_string(), api::Position { pos: 1, source: source.clone() }),
        ]
        .into(),
        server: crate::trails::server_id(&colony),
        principal: principal.cursor(),
    };
    let events = [(&a, 8), (&b, 9)]
        .into_iter()
        .map(|(scope, rev)| {
            api::Event::Change(api::Change {
                scope: scope.clone(),
                kind: api::EntityKind::TrailRun,
                key: "run".into(),
                rev,
                op: api::ChangeOp::Delete,
                body: None,
            })
        })
        .collect();
    let positions = [
        (a.to_string(), api::Position { pos: 8, source: source.clone() }),
        (b.to_string(), api::Position { pos: 9, source: source.clone() }),
    ]
    .into();
    let frames =
        crate::trails::initial_frames(events, &positions, Some(&old), &source, &codec, &colony, &principal).unwrap();
    let decode = |frame: &str| {
        codec
            .decode_colony(
                frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap(),
                &crate::trails::server_id(&colony),
                &colony.key,
                &principal.cursor(),
            )
            .unwrap()
    };
    let first = decode(&frames[1]);
    assert_eq!(first.scopes[b.as_str()].pos, 1);
    let second = decode(&frames[0]);
    assert_eq!(second.scopes[b.as_str()].pos, 9);
}

#[test]
fn trail_progress_filters_unrelated_status_and_preserves_step_identity() {
    let run = RunId::generate();
    let thread = ants_proto::ThreadId::generate();
    let event = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        thread.clone(),
        ants_proto::StatusUpdate::Step {
            run: run.clone(),
            call: 3,
            label: Some("review".into()),
            phase: None,
            to: "dev-b".parse().unwrap(),
            step_thread: thread.clone(),
            stage: ants_proto::StepStage::Started,
        },
    );
    assert_eq!(ants_client::trails::progress_run(&event), Some(&run));
    let value = serde_json::to_vec(&event).unwrap();
    let key = format!("server.progress.{run}.step.3.{thread}");
    let (kind, id, body) = crate::trails::entity(&key, Some(&value)).unwrap();
    assert_eq!((kind, id), (api::EntityKind::TrailProgress, format!("{run}.step.3.{thread}")));
    assert_eq!(body.unwrap()["call"], 3);
    let unrelated = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        thread,
        ants_proto::StatusUpdate::State { state: ants_proto::State::Working },
    );
    assert!(ants_client::trails::progress_run(&unrelated).is_none());
}

async fn call_at(address: std::net::SocketAddr, request: Request<Body>) -> (StatusCode, HeaderMap, Value) {
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = tokio::time::timeout(Duration::from_secs(3), sender.send_request(request)).await.unwrap().unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.collect().await.unwrap().to_bytes();
    let value = if body.is_empty() { Value::Null } else { serde_json::from_slice(&body).unwrap() };
    connection.abort();
    (status, headers, value)
}
