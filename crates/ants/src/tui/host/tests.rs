//! Tests the HTTP chat host against recorded SSE frames and a real service.

use super::*;
use ants_daemon::bus::relayed::{self, GuardedKv as _};

mod approvals;
mod decisions;

#[derive(Clone, Default)]
struct ServiceLogs(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl ServiceLogs {
    fn capture(&self) -> ServiceLogGuard {
        ServiceLogGuard { logs: self.clone(), _subscriber: ants_test_support::capture_logs(self.clone()) }
    }

    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

struct ServiceLogGuard {
    logs: ServiceLogs,
    _subscriber: tracing::subscriber::DefaultGuard,
}

impl Drop for ServiceLogGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let lines = self.logs.lines();
            eprintln!(
                "HTTP chat host service logs:\n{}",
                if lines.is_empty() { "(no warnings or errors)".to_owned() } else { lines.join("\n") }
            );
        }
    }
}

impl tracing::Subscriber for ServiceLogs {
    fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
        meta.level() <= &tracing::Level::WARN && meta.target().starts_with("ants_server")
    }

    fn event(&self, event: &tracing::Event<'_>) {
        use tracing::field::{Field, Visit};

        struct Fields(Vec<String>);
        impl Visit for Fields {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0.insert(0, format!("{value:?}"));
                } else {
                    self.0.push(format!("{}={value:?}", field.name()));
                }
            }
        }

        let mut fields = Fields(Vec::new());
        event.record(&mut fields);
        let meta = event.metadata();
        self.0.lock().unwrap().push(format!("{} {}: {}", meta.level(), meta.target(), fields.0.join(" ")));
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[test]
fn the_real_service_log_capture_keeps_the_underlying_error() {
    let logs = ServiceLogs::default();
    let _guard = logs.capture();
    tracing::info!(target: "ants_server::messaging", "not a failure");
    tracing::error!(target: "ants_server::messaging", error = %"underlying failure", "messaging store operation failed");
    assert_eq!(
        logs.lines(),
        ["ERROR ants_server::messaging: messaging store operation failed error=underlying failure"]
    );
}

async fn recording(
    response: impl Fn(&str, &[u8]) -> Option<serde_json::Value> + Send + 'static,
) -> (String, tokio::sync::mpsc::UnboundedReceiver<(String, Vec<u8>)>, tokio::task::JoinHandle<()>) {
    let (url, received, _, server) = recording_headers(response).await;
    (url, received, server)
}

async fn recording_headers(
    response: impl Fn(&str, &[u8]) -> Option<serde_json::Value> + Send + 'static,
) -> (
    String,
    tokio::sync::mpsc::UnboundedReceiver<(String, Vec<u8>)>,
    tokio::sync::mpsc::UnboundedReceiver<String>,
    tokio::task::JoinHandle<()>,
) {
    recording_status(response).await
}

async fn recording_status(
    response: impl Fn(&str, &[u8]) -> Option<serde_json::Value> + Send + 'static,
) -> (
    String,
    tokio::sync::mpsc::UnboundedReceiver<(String, Vec<u8>)>,
    tokio::sync::mpsc::UnboundedReceiver<String>,
    tokio::task::JoinHandle<()>,
) {
    recording_statuses(move |line, body| response(line, body).map(|value| (200, value))).await
}

async fn recording_statuses(
    response: impl Fn(&str, &[u8]) -> Option<(u16, serde_json::Value)> + Send + 'static,
) -> (
    String,
    tokio::sync::mpsc::UnboundedReceiver<(String, Vec<u8>)>,
    tokio::sync::mpsc::UnboundedReceiver<String>,
    tokio::task::JoinHandle<()>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (send, received) = tokio::sync::mpsc::unbounded_channel();
    let (send_headers, received_headers) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(stream.read_u8().await.unwrap());
            }
            let header = String::from_utf8(bytes).unwrap();
            let line = header.lines().next().unwrap().to_owned();
            let length = header
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase().strip_prefix("content-length: ").and_then(|n| n.parse::<usize>().ok())
                })
                .unwrap_or_default();
            let mut body = vec![0; length];
            stream.read_exact(&mut body).await.unwrap();
            let _ = send.send((line.clone(), body.clone()));
            let _ = send_headers.send(header);
            let result = response(&line, &body).or_else(|| {
                (line == "GET /v1/colonies/colony/trails HTTP/1.1")
                    .then_some((200, serde_json::json!({"items": [], "next_cursor": null})))
            });
            let (status, body) = result.map_or(("404 Not Found".to_owned(), String::new()), |(status, value)| {
                let reason = match status {
                    200 => "OK",
                    503 => "Service Unavailable",
                    _ => "Bad Request",
                };
                (format!("{status} {reason}"), value.to_string())
            });
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });
    (url, received, received_headers, server)
}

fn envelope(seq: u64, text: &str) -> serde_json::Value {
    let mut value =
        serde_json::to_value(ants_proto::Envelope::new("alice".parse().unwrap(), "bob".parse().unwrap(), text))
            .unwrap();
    value["seq"] = seq.into();
    value
}

fn row(seq: u64, envelope: &ants_proto::Envelope) -> serde_json::Value {
    let mut value = serde_json::to_value(envelope).unwrap();
    value["seq"] = seq.into();
    value
}

fn home() -> serde_json::Value {
    serde_json::json!({
        "colony":"colony","human":"alice","epoch":1,"revision":1,"authorization_epoch":1,
        "observed_at":"2026-12-01T00:00:00Z","basis":{"kind":"excluded"},"count":0,"items":[],
        "evidence":{"grant":{"kind":"absent","key":ants_proto::assistant_grant_key(&"alice".parse().unwrap()),"revision":0},"record":{"kind":"not_queried"},"key_status":{"kind":"not_queried"},"authorization_epoch":1}
    })
}

struct QueuedEvents(VecDeque<ApiEvent>);

impl Events for QueuedEvents {
    fn next(&mut self, _: Option<Duration>) -> ants_client::api::Pending<'_, Result<ApiEvent, ApiError>> {
        Box::pin(std::future::ready(self.0.pop_front().ok_or(ApiError::TimedOut)))
    }
}

#[tokio::test]
async fn home_snapshot_waits_independently_of_other_scopes() {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1)), Wanted::new(Part::Home, Opening(2))]);
    host.jobs.clear();
    let snapshot = |scope: &str, entities| {
        Event::Snapshot(ants_proto::api::Snapshot {
            scope: Scope::new(scope).unwrap(),
            part: 0,
            last: true,
            watermark: 1,
            entities,
            history: None,
        })
    };
    let home = snapshot(
        "home:alice",
        vec![ants_proto::api::Entity { kind: EntityKind::Home, key: "alice".into(), rev: 1, body: Some(home()) }],
    );
    host.connected(Box::new(QueuedEvents(VecDeque::from([
        ApiEvent::Api(snapshot("messages", Vec::new())),
        ApiEvent::Api(snapshot("home:alice", Vec::new())),
        ApiEvent::Api(home),
    ]))));
    host.approval_jobs.clear();
    assert!(matches!(host.next().await, Update::Link(ants_tui::Link::Connected)));
    assert!(matches!(host.next().await, Update::Messages { part: Part::Feed, .. }));
    assert!(host.ready.is_empty());
    assert!(host.event(snapshot("home:alice", Vec::new())).is_none());
    assert!(host.ready.is_empty());
    assert!(matches!(
        host.next().await,
        Update::Read { part: Part::Home, value: Read::Value(HostEvent::Home(_, Some(0))), .. }
    ));
    assert!(host.ready.is_empty());
    assert!(
        host.event(Event::Snapshot(ants_proto::api::Snapshot {
            scope: Scope::new("home:alice").unwrap(),
            part: 0,
            last: true,
            watermark: 2,
            entities: Vec::new(),
            history: None,
        }))
        .is_none()
    );
    assert!(host.ready.is_empty());
}

#[tokio::test]
async fn failed_get_home_is_quiet_while_the_stream_is_open() {
    let (url, _, _, server) = recording_statuses(|line, _| {
        assert!(line.contains("/home/alice"), "{line}");
        Some((503, serde_json::json!({"code":"unavailable","status":503,"title":"unavailable"})))
    })
    .await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Home, Opening(1))]);
    host.connected(Box::new(NoEvents));
    let update = host.jobs.next().await.unwrap();
    assert!(matches!(update, Update::Unanswered { part: Part::Home, .. }), "{update:?}");
    server.abort();
}

async fn held_home_requests() -> (
    String,
    tokio::sync::mpsc::UnboundedReceiver<()>,
    tokio::sync::mpsc::UnboundedSender<()>,
    tokio::task::JoinHandle<()>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (started, requests) = tokio::sync::mpsc::unbounded_channel();
    let (release, mut releases) = tokio::sync::mpsc::unbounded_channel();
    let service = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(stream.read_u8().await.unwrap());
            }
            let line = String::from_utf8(headers).unwrap();
            let body = if line.contains("/home/alice") {
                started.send(()).unwrap();
                releases.recv().await.unwrap();
                home().to_string()
            } else {
                assert!(line.contains("/threads/"), "{line}");
                serde_json::json!({"items":[],"next_cursor":null}).to_string()
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    (url, requests, release, service)
}

#[tokio::test]
async fn get_home_started_before_a_disconnect_is_discarded_and_a_new_get_can_refresh() {
    let (url, mut requests, release, service) = held_home_requests().await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Home, Opening(1))]);
    let mut jobs = std::mem::take(&mut host.jobs);
    let old = jobs.next();
    tokio::pin!(old);
    tokio::select! {
        _ = requests.recv() => {}
        _ = &mut old => panic!("GET finished before it was released"),
    }
    host.disconnected_after(None);
    release.send(()).unwrap();
    assert!(matches!(old.await, Some(Update::Unanswered { part: Part::Home, .. })));
    host.spawn(Part::Home, Opening(1), "home/alice".into());
    let fresh = host.jobs.next();
    tokio::pin!(fresh);
    tokio::select! {
        _ = requests.recv() => {}
        _ = &mut fresh => panic!("GET finished before it was released"),
    }
    release.send(()).unwrap();
    assert!(matches!(
        fresh.await,
        Some(Update::Read { part: Part::Home, value: Read::Value(HostEvent::Home(_, _)), .. })
    ));
    service.abort();
}

#[tokio::test]
async fn opening_a_thread_discards_the_old_get_home_and_starts_a_fresh_one() {
    let (url, mut requests, release, service) = held_home_requests().await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Home, Opening(1))]);
    let mut jobs = std::mem::take(&mut host.jobs);
    let old = jobs.next();
    tokio::pin!(old);
    tokio::select! {
        _ = requests.recv() => {}
        _ = &mut old => panic!("GET finished before it was released"),
    }
    host.connected(Box::new(NoEvents));
    assert!(matches!(host.ready.pop_front(), Some(Update::Link(ants_tui::Link::Connected))));
    let thread = ThreadId::generate();
    host.watch(&[Wanted::new(Part::Home, Opening(1)), Wanted::new(Part::Thread(thread.clone()), Opening(2))]);
    assert!(matches!(
        host.ready.pop_front(),
        Some(Update::Read { part: Part::Home, value: Read::Value(HostEvent::HomeStale), .. })
    ));
    release.send(()).unwrap();
    assert!(matches!(old.await, Some(Update::Unanswered { part: Part::Home, .. })));
    let second = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            tokio::select! {
                request = requests.recv() => break request,
                update = host.jobs.next() => match update {
                    Some(Update::Messages { part: Part::Thread(got), .. }) => assert_eq!(got, thread),
                    update => panic!("unexpected update: {update:?}"),
                },
            }
        }
    })
    .await
    .expect("a second GET Home");
    assert!(second.is_some());
    release.send(()).unwrap();
    for _ in 0..2 {
        match host.jobs.next().await.unwrap() {
            Update::Read { part: Part::Home, value: Read::Value(HostEvent::Home(_, Some(0))), .. } => {
                service.abort();
                return;
            }
            Update::Messages { part: Part::Thread(got), .. } => assert_eq!(got, thread),
            update => panic!("unexpected update: {update:?}"),
        }
    }
    panic!("no fresh Home arrived");
}

#[test]
fn feed_decodes_recorded_frames_and_deduplicates_revisions() {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    let scope = Scope::new("messages").unwrap();
    let snapshot = Event::Snapshot(ants_proto::api::Snapshot {
        scope: scope.clone(),
        part: 0,
        last: true,
        watermark: 2,
        entities: vec![ants_proto::api::Entity {
            kind: EntityKind::Message,
            key: "row".into(),
            rev: 2,
            body: Some(envelope(2, "hello")),
        }],
        history: None,
    });
    let update = host.event(snapshot).unwrap();
    assert!(
        matches!(update, Update::Messages { part: Part::Feed, opening: Opening(1), messages: Messages::Snapshot { through: 2, entries, .. } } if entries[0].text == "hello")
    );
    let change = Event::Change(ants_proto::api::Change {
        scope: scope.clone(),
        kind: EntityKind::Message,
        key: "row".into(),
        rev: 2,
        op: ChangeOp::Put,
        body: Some(envelope(2, "duplicate")),
    });
    assert!(host.event(change).is_none());
    let change = Event::Change(ants_proto::api::Change {
        scope,
        kind: EntityKind::Message,
        key: "row".into(),
        rev: 3,
        op: ChangeOp::Put,
        body: Some(envelope(3, "next")),
    });
    assert!(
        matches!(host.event(change), Some(Update::Messages { messages: Messages::Stored(rows), .. }) if rows[0].text == "next")
    );
}

#[test]
fn a_revoked_scope_is_gone_and_a_session_revocation_ends() {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    let thread = ThreadId::generate();
    host.watch(&[Wanted::new(Part::Thread(thread.clone()), Opening(2))]);
    let scope = Scope::new(format!("thread:{thread}")).unwrap();
    let event = Event::ResyncRequired(ants_proto::api::ResyncRequired {
        scope,
        reason: ants_proto::api::ResyncReason::ScopeRevoked,
    });
    assert!(matches!(host.event(event), Some(Update::Gone(Part::Thread(t))) if t == thread));
    assert!(
        matches!(host.event(Event::Revoked(ants_proto::api::Revoked { reason: "revoked".into() })), Some(Update::Ended(text)) if text == "revoked")
    );
}

#[tokio::test]
async fn the_chat_loop_connects_slowly_and_scope_changes_do_not_reconnect_forever() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let opens = Arc::new(AtomicUsize::new(0));
    let count = opens.clone();
    let service = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let count = count.clone();
            tokio::spawn(async move {
                let mut bytes = Vec::new();
                while !bytes.ends_with(b"\r\n\r\n") {
                    match stream.read_u8().await {
                        Ok(byte) => bytes.push(byte),
                        Err(_) => return,
                    }
                }
                if !String::from_utf8_lossy(&bytes).contains("/events?") {
                    let _ = stream
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                    return;
                }
                count.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(150)).await;
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n: open\n\n").await;
                tokio::time::sleep(Duration::from_secs(10)).await;
            });
        }
    });
    let api = HttpApi::new(&format!("http://{address}")).unwrap();
    let host = HttpHost::new(api, "colony".into(), "alice".parse().unwrap());
    let mut chat = ants_tui::chat_loop::Chat {
        host,
        model: ants_tui::model::Model::new(
            live::State::new("alice".parse().unwrap(), Duration::from_secs(60)),
            address.to_string(),
        ),
        editor: |_| Ok(String::new()),
        pager: |_| Ok(()),
        state: Ok(std::path::PathBuf::new()),
        handover: None,
        attention: ants_tui::terminal::Attention::new(ants_tui::terminal::Notify::Off),
        home: ants_tui::home::Queue::default(),
        clipboard: None,
        mouse: ants_tui::mouse::Mouse::default(),
        hyperlinks: false,
        switching: None,
    };
    chat.host.watch(&chat.model.wanted());
    let mut ticks = tokio::time::interval(ants_tui::TICK);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let end = tokio::time::Instant::now() + Duration::from_secs(2);
    while !chat.host.connected && tokio::time::Instant::now() < end {
        tokio::select! {
            _ = ticks.tick() => {}
            actions = chat.changed() => { for action in actions.unwrap() { chat.host.start(Request { id: Uuid::new_v4(), command: Command::Other(action) }); } }
        }
    }
    assert!(chat.host.connected);
    assert_eq!(opens.load(Ordering::SeqCst), 1);
    chat.host
        .watch(&[Wanted::new(Part::Feed, Opening(1)), Wanted::new(Part::Thread(ThreadId::generate()), Opening(1))]);
    let end = tokio::time::Instant::now() + Duration::from_millis(400);
    while tokio::time::Instant::now() < end {
        tokio::select! {
            _ = ticks.tick() => {}
            actions = chat.changed() => {
                for action in actions.unwrap() {
                    if matches!(action, Action::Refresh) { chat.host.start(Request { id: Uuid::new_v4(), command: Command::Refresh }); }
                }
            }
        }
    }
    assert_eq!(opens.load(Ordering::SeqCst), 2);
    service.abort();
}

#[test]
fn resync_replaces_beyond_the_window_and_snapshots_prune_deleted_sets() {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1)), Wanted::new(Part::Views, Opening(1))]);
    let scope = Scope::new("messages").unwrap();
    for reason in [
        ants_proto::api::ResyncReason::StaleCursor,
        ants_proto::api::ResyncReason::Epoch,
        ants_proto::api::ResyncReason::Source,
        ants_proto::api::ResyncReason::Gap,
        ants_proto::api::ResyncReason::SlowConsumer,
    ] {
        host.event(Event::ResyncRequired(ants_proto::api::ResyncRequired { scope: scope.clone(), reason }));
        let snapshot = Event::Snapshot(ants_proto::api::Snapshot {
            scope: scope.clone(),
            part: 0,
            last: true,
            watermark: 9,
            entities: vec![ants_proto::api::Entity {
                kind: EntityKind::Message,
                key: "row".into(),
                rev: 9,
                body: Some(envelope(9, "new")),
            }],
            history: Some("cursor".into()),
        });
        assert!(
            matches!(
                host.event(snapshot),
                Some(Update::Messages { messages: Messages::Snapshot { from: None, .. }, .. })
            ),
            "{reason:?}"
        );
    }
    let scope = Scope::new("channels").unwrap();
    let channel =
        serde_json::json!({"channel":"ops","members":[],"created_by":"alice","created_at":"2026-12-01T00:00:00Z"});
    host.event(Event::Change(ants_proto::api::Change {
        scope: scope.clone(),
        kind: EntityKind::Channel,
        key: "ops".into(),
        rev: 1,
        op: ChangeOp::Put,
        body: Some(channel),
    }));
    assert_eq!(host.channels.len(), 1);
    host.event(Event::Change(ants_proto::api::Change {
        scope,
        kind: EntityKind::Channel,
        key: "ops".into(),
        rev: 2,
        op: ChangeOp::Delete,
        body: None,
    }));
    assert!(host.channels.is_empty());
}

#[tokio::test]
async fn changed_mark_retries_use_new_idempotency_keys() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = tokio::spawn(async move {
        let mut keys = Vec::new();
        for attempt in 0..4 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(stream.read_u8().await.unwrap());
            }
            let headers = String::from_utf8(bytes).unwrap();
            if headers.starts_with("GET ") {
                let response = b"HTTP/1.1 200 OK\r\nETag: \"old\"\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
                stream.write_all(response).await.unwrap();
            } else {
                let key = headers
                    .lines()
                    .find_map(|line| line.to_ascii_lowercase().strip_prefix("idempotency-key: ").map(str::to_owned))
                    .unwrap();
                keys.push(key);
                let length = headers
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase().strip_prefix("content-length: ").and_then(|n| n.parse::<usize>().ok())
                    })
                    .unwrap();
                stream.read_exact(&mut vec![0; length]).await.unwrap();
                let response = if attempt == 1 {
                    b"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".as_slice()
                } else {
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}".as_slice()
                };
                stream.write_all(response).await.unwrap();
            }
        }
        keys
    });
    let api = HttpApi::new(&format!("http://{address}")).unwrap();
    let thread = ThreadId::generate();
    let id = Uuid::new_v4();
    assert!(
        mark_job(&api, "colony", &"alice".parse().unwrap(), id, thread, ants_tui::model::Marking::Pin).await.is_ok()
    );
    let keys = service.await.unwrap();
    assert_eq!(keys.len(), 2);
    assert_ne!(keys[0], keys[1]);
}

#[tokio::test]
async fn a_revoked_reopen_ends_and_a_second_outage_has_its_own_time() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") {
            bytes.push(stream.read_u8().await.unwrap());
        }
        let body = r#"{"type":"about:blank","title":"revoked","status":401,"code":"revoked"}"#;
        let response = format!(
            "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/problem+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    });
    let mut host =
        HttpHost::new(HttpApi::new(&format!("http://{address}")).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    assert!(matches!(host.next().await, Update::Ended(_)));
    service.await.unwrap();
    host.disconnected_after(None);
    let first = host.down.unwrap();
    host.connected(Box::new(NoEvents));
    assert!(host.down.is_none());
    host.disconnected_after(None);
    assert!(host.down.unwrap() >= first);
}

struct NoEvents;
impl Events for NoEvents {
    fn next(&mut self, _: Option<Duration>) -> ants_client::api::Pending<'_, Result<ApiEvent, ApiError>> {
        Box::pin(std::future::pending())
    }
}

type SignedRequests = std::sync::Arc<std::sync::Mutex<Vec<(String, Option<String>)>>>;

fn signed_stream_service(listener: tokio::net::TcpListener, received: SignedRequests) -> tokio::task::JoinHandle<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::spawn(async move {
        let mut clients = tokio::task::JoinSet::new();
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let received = received.clone();
            clients.spawn(async move {
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(stream.read_u8().await.unwrap());
            }
            let headers = String::from_utf8(bytes).unwrap().lines().map(str::to_owned).collect::<Vec<_>>();
            let line = headers[0].clone();
            if line.starts_with("GET /v1/colonies/colony/events?") {
                let cursor = headers
                    .iter()
                    .find_map(|line| line.to_ascii_lowercase().strip_prefix("last-event-id: ").map(str::to_owned));
                received.lock().unwrap().push((line.clone(), cursor));
                let frame = "id: opaque/next\r\nevent: snapshot\r\ndata: {\"scope\":\"messages\",\"part\":0,\"last\":true,\"watermark\":1,\"entities\":[]}\r\n\r\n";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{frame}",
                    frame.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            } else if line.starts_with("GET /v1/colonies/colony/humans/bob") {
                let response = b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                stream.write_all(response).await.unwrap();
            } else if line.starts_with("GET /v1/colonies/colony/device-keys?")
                || line.starts_with("GET /v1/colonies/colony/messages/search?")
            {
                let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{\"items\":[]}";
                stream.write_all(response).await.unwrap();
            } else {
                let signature =
                    headers.iter().find(|h| h.to_lowercase().starts_with("x-ants-signature:")).unwrap().clone();
                let length = headers
                    .iter()
                    .find_map(|line| {
                        line.to_ascii_lowercase().strip_prefix("content-length: ").and_then(|n| n.parse::<usize>().ok())
                    })
                    .unwrap();
                let mut body = vec![0; length];
                stream.read_exact(&mut body).await.unwrap();
                received.lock().unwrap().push((line.clone(), Some(signature)));
                assert!(String::from_utf8(body).unwrap().contains("hello"));
                let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
                stream.write_all(response).await.unwrap();
            }
            });
        }
    })
}

#[tokio::test]
async fn one_signed_stream_reconnects_with_its_cursor_and_writes_are_signed() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let service = signed_stream_service(listener, requests.clone());
    let api = HttpApi::new(&format!("http://{address}")).unwrap().with_device("jwt".into(), nkeys::KeyPair::new_user());
    let mut host = HttpHost::new(api.clone(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    let link = host.next().await;
    assert!(matches!(link, Update::Link(ants_tui::Link::Connected)), "{link:?}");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if matches!(host.next().await, Update::Messages { part: Part::Feed, .. }) {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(matches!(host.next().await, Update::Link(ants_tui::Link::Down(_))));
    host.retry = None;
    let link = host.next().await;
    assert!(matches!(link, Update::Link(ants_tui::Link::Connected)), "{link:?}");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if matches!(host.next().await, Update::Messages { part: Part::Feed, .. }) {
                break;
            }
        }
    })
    .await
    .unwrap();
    let req = Request {
        id: Uuid::new_v4(),
        command: Command::Run(
            exec::Job::Ask { to: "bob".parse().unwrap(), thread: None, text: "hello".into(), quote: None, team: None },
            "hello".into(),
        ),
    };
    let update = command(api, "colony".into(), "alice".parse().unwrap(), None, req).await.unwrap();
    assert!(matches!(update, Update::Outcome { result: Ok(_), .. }));
    service.abort();
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests[0].0.contains("scope=messages"));
    assert_eq!(requests[0].1, None);
    assert_eq!(requests[1].1.as_deref(), Some("opaque/next"));
    assert_eq!(requests[0].0.split('&').next(), requests[1].0.split('&').next());
    assert!(requests[2].0.starts_with("POST /v1/colonies/colony/messages"));
    assert!(
        requests[2].1.as_ref().unwrap().starts_with("x-ants-signature:")
            || requests[2].1.as_ref().unwrap().starts_with("X-Ants-Signature:")
    );
}

#[tokio::test]
async fn opening_a_thread_keeps_writes_connected_and_reads_history_once() {
    let (url, mut requests, server) = recording(|line, _| {
        if line.contains("/messages?") || line.contains("/inbox?") {
            Some(serde_json::json!({"items":[]}))
        } else {
            None
        }
    })
    .await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    host.connected(Box::new(NoEvents));
    host.ready.clear();
    let thread = ThreadId::generate();
    host.watch(&[Wanted::new(Part::Feed, Opening(1)), Wanted::new(Part::Thread(thread.clone()), Opening(2))]);
    assert!(host.connected);
    host.start(Request { id: Uuid::new_v4(), command: Command::Open(thread.clone()) });
    assert_eq!(host.jobs.len(), 2);
    let mut updates = Vec::new();
    while let Some(update) = host.jobs.next().await {
        updates.push(update);
    }
    assert!(updates.iter().any(|update| matches!(update, Update::Outcome { result: Ok(_), .. })));
    assert_eq!(
        updates
            .iter()
            .filter(|update| matches!(update, Update::Messages { part: Part::Thread(t), .. } if t == &thread))
            .count(),
        1
    );
    let first = requests.recv().await.unwrap().0;
    let second = requests.recv().await.unwrap().0;
    assert!(first.contains("/inbox?") || second.contains("/inbox?"));
    assert!(first.contains("/messages?") || second.contains("/messages?"));
    assert!(requests.try_recv().is_err());
    host.disconnected_after(None);
    assert!(!host.connected);
    assert!(matches!(host.ready.back(), Some(Update::Link(ants_tui::Link::Down(_)))));
    server.abort();
}

#[test]
fn live_thread_states_use_only_the_human_keys_and_deletes_clear_the_cards() {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Views, Opening(1))]);
    let scope = Scope::new("thread-states:alice").unwrap();
    let human: UserId = "alice".parse().unwrap();
    let assistant: UserId = "dev-a".parse().unwrap();
    let thread = ThreadId::generate();
    let mut marks = ants_proto::ThreadMarks::default();
    marks.pin(&thread);
    let reminders = ants_proto::Reminders::default();
    let done = ants_proto::ThreadDone::new(thread.clone(), human.clone(), ants_proto::LogSeq::of_stream(9));
    let title = ants_proto::ThreadTitle::new(thread.clone(), "title", human.clone()).unwrap();
    let mut rev = 0;
    let mut send = |host: &mut HttpHost, key: String, body: Option<serde_json::Value>| {
        rev += 1;
        host.event(Event::Change(ants_proto::api::Change {
            scope: scope.clone(),
            kind: EntityKind::ThreadState,
            key,
            rev,
            op: if body.is_some() { ChangeOp::Put } else { ChangeOp::Delete },
            body,
        }));
    };
    send(&mut host, ants_proto::assisted_marks_key(&human, &assistant), Some(serde_json::to_value(&marks).unwrap()));
    send(
        &mut host,
        ants_proto::assisted_reminders_key(&human, &assistant),
        Some(serde_json::to_value(&reminders).unwrap()),
    );
    send(&mut host, ants_proto::marks_key(&assistant), Some(serde_json::to_value(&marks).unwrap()));
    send(&mut host, ants_proto::reminders_key(&assistant), Some(serde_json::to_value(&reminders).unwrap()));
    assert!(host.ready.is_empty());
    send(&mut host, ants_proto::marks_key(&human), Some(serde_json::to_value(&marks).unwrap()));
    assert!(
        matches!(host.ready.pop_front(), Some(Update::Read { value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Marks(got))), .. }) if got == marks)
    );
    send(&mut host, ants_proto::reminders_key(&human), Some(serde_json::to_value(&reminders).unwrap()));
    assert!(
        matches!(host.ready.pop_front(), Some(Update::Read { value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Reminders(got))), .. }) if got == reminders)
    );
    send(&mut host, ants_proto::done_key(&thread), Some(serde_json::to_value(&done).unwrap()));
    assert!(
        matches!(host.ready.pop_front(), Some(Update::Read { value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Done(got))), .. }) if got == done)
    );
    send(&mut host, ants_proto::title_key(&thread), Some(serde_json::to_value(&title).unwrap()));
    assert!(
        matches!(host.ready.pop_front(), Some(Update::Read { value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Title(t, got))), .. }) if t == thread && got == "title")
    );
    send(&mut host, ants_proto::done_key(&thread), None);
    assert!(
        matches!(host.ready.pop_front(), Some(Update::Read { value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Undone(t))), .. }) if t == thread)
    );
    send(&mut host, ants_proto::title_key(&thread), None);
    assert!(
        matches!(host.ready.pop_front(), Some(Update::Read { value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Untitled(t))), .. }) if t == thread)
    );
    send(&mut host, ants_proto::marks_key(&human), None);
    assert!(
        matches!(host.ready.pop_front(), Some(Update::Read { value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Marks(got))), .. }) if got == ants_proto::ThreadMarks::default())
    );
    send(&mut host, ants_proto::reminders_key(&human), None);
    assert!(
        matches!(host.ready.pop_front(), Some(Update::Read { value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Reminders(got))), .. }) if got == reminders)
    );
}

#[tokio::test]
async fn resync_reads_older_history_of_both_open_threads_and_channels() {
    let (url, mut requests, server) = recording(|_, _| Some(serde_json::json!({"items":[]}))).await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    let thread = ThreadId::generate();
    let channel: ants_proto::ChannelId = "ops".parse().unwrap();
    host.watch(&[
        Wanted::new(Part::Thread(thread.clone()), Opening(1)),
        Wanted::new(Part::Channel(channel.clone()), Opening(1)),
    ]);
    while host.jobs.next().await.is_some() {}
    requests.recv().await.unwrap();
    requests.recv().await.unwrap();
    for (part, scope) in [
        (Part::Thread(thread.clone()), format!("thread:{thread}")),
        (Part::Channel(channel.clone()), format!("channel:{channel}")),
    ] {
        let scope = Scope::new(scope).unwrap();
        host.event(Event::ResyncRequired(ants_proto::api::ResyncRequired {
            scope: scope.clone(),
            reason: ants_proto::api::ResyncReason::Gap,
        }));
        let update = host.event(Event::Snapshot(ants_proto::api::Snapshot {
            scope,
            part: 0,
            last: true,
            watermark: 900,
            entities: Vec::new(),
            history: Some("cursor".into()),
        }));
        assert!(
            matches!(update, Some(Update::Messages { part: p, messages: Messages::Snapshot { from: None, .. }, .. }) if p == part)
        );
        assert_eq!(host.jobs.len(), 1);
        assert!(
            matches!(host.jobs.next().await, Some(Update::Messages { part: p, messages: Messages::Snapshot { from: None, .. }, .. }) if p == part)
        );
        let line = requests.recv().await.unwrap().0;
        match part {
            Part::Thread(thread) => assert!(line.contains(&format!("/threads/{thread}/messages?limit=1000"))),
            Part::Channel(channel) => assert!(line.contains(&format!("/channels/{channel}/messages?limit=100"))),
            _ => unreachable!(),
        }
    }
    server.abort();
}

#[tokio::test]
async fn a_second_different_answer_is_refused_without_a_second_write() {
    let thread = ThreadId::generate();
    let (alice, ant): (UserId, UserId) = ("alice".parse().unwrap(), "dev-a".parse().unwrap());
    let question = ants_proto::Envelope::asking(
        thread.clone(),
        ant,
        alice,
        ants_proto::Question::new("which?", &["yes".into(), "no".into()], false).unwrap(),
    );
    let alice = "alice".parse().unwrap();
    let answer = ants_proto::Envelope::answering(&question, alice, vec![ants_proto::Pick::option(1)]).unwrap();
    let question_for_response = question.clone();
    let answer_for_response = answer.clone();
    let answered = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stored = answered.clone();
    let (url, mut requests, server) = recording(move |line, body| {
        if line.starts_with("GET ") && line.contains("/threads/") {
            if line.contains("cursor=2") {
                Some(serde_json::json!({"items":[row(1, &question)]}))
            } else if stored.load(std::sync::atomic::Ordering::SeqCst) {
                Some(serde_json::json!({"items":[row(2, &answer)],"next_cursor":"2"}))
            } else {
                Some(serde_json::json!({"items":[row(1, &question)]}))
            }
        } else if line.starts_with("GET ") && line.contains("/messages/") {
            Some(serde_json::to_value(&question_for_response).unwrap())
        } else if line.starts_with("POST ") {
            stored.store(true, std::sync::atomic::Ordering::SeqCst);
            Some(serde_json::from_slice(body).unwrap())
        } else {
            None
        }
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let host = HttpHost::new(api.clone(), "colony".into(), "alice".parse().unwrap());
    let (base, human) = (host.base, host.human);
    let job = exec::Job::Answer {
        thread: thread.clone(),
        question: answer_for_response.answer.as_ref().unwrap().question,
        picks: vec![ants_proto::Pick::option(1)],
    };
    let update = command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    assert!(matches!(update, Update::Outcome { result: Ok(_), .. }));
    assert!(requests.recv().await.unwrap().0.contains("/threads/"));
    assert!(requests.recv().await.unwrap().0.contains("/messages/"));
    assert!(requests.recv().await.unwrap().0.contains("POST"));
    assert!(answered.load(std::sync::atomic::Ordering::SeqCst));
    let job = exec::Job::Answer {
        thread,
        question: answer_for_response.answer.as_ref().unwrap().question,
        picks: vec![ants_proto::Pick::option(2)],
    };
    let update =
        command(api, base, human, None, Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) })
            .await
            .unwrap_err();
    assert!(format!("{update:#}").contains("is answered already"));
    let line = requests.recv().await.unwrap().0;
    assert!(line.contains("/threads/") && !line.contains("cursor"));
    assert!(requests.recv().await.unwrap().0.contains("cursor=2"));
    assert!(requests.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn history_keeps_answers_from_newest_first_pages() {
    let thread = ThreadId::generate();
    let (alice, ant): (UserId, UserId) = ("alice".parse().unwrap(), "dev-a".parse().unwrap());
    let question = ants_proto::Envelope::asking(
        thread.clone(),
        ant,
        alice.clone(),
        ants_proto::Question::new("which?", &["yes".into(), "no".into()], false).unwrap(),
    );
    let answer = ants_proto::Envelope::answering(&question, alice.clone(), vec![ants_proto::Pick::option(1)]).unwrap();
    let question_id = question.id;
    let (url, mut requests, server) = recording(move |line, _| {
        if line.contains("cursor=2") {
            Some(serde_json::json!({"items":[row(1, &question)]}))
        } else {
            Some(serde_json::json!({"items":[row(2, &answer)],"next_cursor":"2"}))
        }
    })
    .await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), alice.clone());
    let part = Part::Thread(thread.clone());
    host.spawn(part.clone(), Opening(1), format!("threads/{thread}/messages?limit=1000"));
    let Some(Update::Messages {
        part: got,
        opening: Opening(1),
        messages: Messages::Snapshot { from: None, through: 2, entries },
    }) = host.jobs.next().await
    else {
        panic!("missing history")
    };
    assert_eq!(got, part);
    assert_eq!(entries.iter().map(|entry| entry.seq).collect::<Vec<_>>(), [1, 2]);
    assert!(entries[0].question.is_some());
    assert_eq!(entries[1].answer.as_ref().unwrap().question, question_id);
    assert!(ants_tui::work::entries::waiting(&entries, &alice, &thread, question_id).is_err());
    let line = requests.recv().await.unwrap().0;
    assert!(line.contains("/threads/") && !line.contains("cursor"));
    assert!(requests.recv().await.unwrap().0.contains("cursor=2"));
    assert!(requests.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn grant_uploads_attached_files_and_sends_the_references_to_the_stuck_ant() {
    let thread = ThreadId::generate();
    let (alice, ant): (UserId, UserId) = ("alice".parse().unwrap(), "dev-a".parse().unwrap());
    let mut escalation = ants_proto::Envelope::on_thread(thread.clone(), ant.clone(), alice, "stuck");
    escalation.escalation = Some(Box::new(ants_proto::Escalation::new(
        ant.clone(),
        thread.clone(),
        ants_proto::EscalationReason::TurnBudget,
    )));
    let (url, mut requests, server) = recording(move |line, body| {
        if line.starts_with("GET ") && line.contains("/threads/") {
            Some(serde_json::json!({"items":[row(1, &escalation)]}))
        } else if line.starts_with("GET ") && line.contains("/device-keys?") {
            Some(serde_json::json!({"items":[]}))
        } else if line.starts_with("POST ") {
            if line.contains("/attachments?") {
                Some(serde_json::json!({}))
            } else {
                Some(serde_json::from_slice(body).unwrap())
            }
        } else {
            None
        }
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let file = ants_tui::attachments::text("grant.txt", "the grant").unwrap();
    let job = exec::Job::Attached {
        job: Box::new(exec::Job::Grant { thread, text: "continue".into() }),
        files: vec![file.clone()].into(),
    };
    let update = command(
        api,
        "colony".into(),
        "alice".parse().unwrap(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    assert!(matches!(update, Update::Outcome { result: Ok(_), .. }));
    assert!(requests.recv().await.unwrap().0.contains("/threads/"));
    assert!(requests.recv().await.unwrap().0.contains("/humans/dev-a"));
    assert!(requests.recv().await.unwrap().0.contains("/device-keys?"));
    let (line, bytes) = requests.recv().await.unwrap();
    assert!(line.contains("/attachments?"));
    assert_eq!(bytes, file.bytes);
    let (line, bytes) = requests.recv().await.unwrap();
    assert!(line.contains("/messages"));
    let envelope: ants_proto::Envelope = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(envelope.to, ant);
    assert_eq!(envelope.attachments, vec![file.attachment]);
    assert!(requests.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn sending_to_a_human_without_a_device_refuses_before_writing() {
    let (url, mut requests, server) = recording(|line, _| {
        if line.contains("/humans/bob") {
            Some(serde_json::to_value(ants_proto::HumanEntry::new("bob".parse().unwrap())).unwrap())
        } else {
            None
        }
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let envelope = ants_proto::Envelope::new("alice".parse().unwrap(), "bob".parse().unwrap(), "private");
    let error = send_envelope(&api, "colony", None, envelope, Vec::new()).await.unwrap_err();
    assert!(format!("{error:#}").contains("needs device encryption credentials"));
    assert!(requests.recv().await.unwrap().0.contains("/humans/bob"));
    assert!(requests.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn a_real_service_serves_the_host_without_a_bus_address() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let logs = ServiceLogs::default();
    let _logs = logs.capture();
    let account = nkeys::KeyPair::new_account();
    let service_key = nkeys::KeyPair::new_user();
    let alice = nkeys::KeyPair::new_user();
    let bob = nkeys::KeyPair::new_user();
    let alice_xkey = nkeys::XKey::new();
    let bob_xkey = nkeys::XKey::new();
    let dir = ants_test_support::scratch_dir("cli-chat-host");
    let service_creds = dir.join("service.creds");
    std::fs::write(&service_creds, format!("-----BEGIN NATS USER JWT-----\n{}\n------END NATS USER JWT------\n\n-----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n", jwt(&account, &service_key, "server", true), service_key.seed().unwrap())).unwrap();
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    fixture(&js, &account, &bob, &bob_xkey).await;
    let config = ants_server::Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        account.public_key(),
        dir.display(),
        nats.url,
        service_creds.display()
    ))
    .unwrap();
    let service = ants_server::Service::new(config).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let server = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let jwt = jwt_key(&account, &alice, "alice", false, Some(&alice_xkey));
    let creds = dir.join("alice.creds");
    std::fs::write(&creds, ants_native::creds::xkey_block(ants_native::creds::Seed::File(&alice_xkey.seed().unwrap())))
        .unwrap();
    let api = HttpApi::new(&format!("http://{address}")).unwrap().with_device(jwt.clone(), alice.clone());
    let device = crate::remote::Device {
        human: "alice".parse().unwrap(),
        account: account.public_key(),
        jwt,
        key: alice,
        path: creds,
    };
    let mut host = HttpHost::new(api, account.public_key(), "alice".parse().unwrap()).with_device(device);
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    host.connect().await.unwrap();
    let link = host.next().await;
    assert!(matches!(link, Update::Link(ants_tui::Link::Connected)), "{link:?}");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if matches!(host.next().await, Update::Messages { part: Part::Feed, .. }) {
                break;
            }
        }
    })
    .await
    .unwrap();
    let request = Request {
        id: Uuid::new_v4(),
        command: Command::Run(
            exec::Job::Ask { to: "bob".parse().unwrap(), thread: None, text: "real".into(), quote: None, team: None },
            "real".into(),
        ),
    };
    host.start(request);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Update::Outcome { result, .. } = host.next().await {
                assert!(result.is_ok(), "{result:?}");
                break;
            }
        }
    })
    .await
    .unwrap();
    let raw = js.get_stream(ants_proto::STREAM).await.unwrap();
    let stored = raw.get_last_raw_message_by_subject("ants.>").await.unwrap();
    let value: serde_json::Value = serde_json::from_slice(&stored.payload).unwrap();
    assert!(value["sealed"].is_object(), "{value}");
    assert!(!String::from_utf8_lossy(&stored.payload).contains("real"));
    Box::pin(real_service_answers_once(&js, &mut host)).await;
    real_service_view_operations(&js, &mut host, &account).await;
    server.abort();
    ants_test_support::remove_scratch(&dir);
}

async fn real_service_view_operations(
    js: &async_nats::jetstream::Context,
    host: &mut HttpHost,
    account: &nkeys::KeyPair,
) {
    Box::pin(real_service_channel(js, host)).await;
    Box::pin(real_service_teams(js, host)).await;
    Box::pin(real_channel_without_teams(js, host)).await;
    Box::pin(real_service_admin(js, host, account)).await;
    Box::pin(real_service_views(js, host)).await;
    Box::pin(real_memories(js, host)).await;
    Box::pin(real_mcp(js, host, account)).await;
    Box::pin(real_service_withdraw(js, host)).await;
}

async fn real_service_channel(js: &async_nats::jetstream::Context, host: &mut HttpHost) {
    use ants_tui::channel;
    let channel: ants_proto::ChannelId = "ops".parse().unwrap();
    let human = host.human.clone();
    let api = host.api.clone();
    let base = host.base.clone();
    let device = host.device.clone();
    let request = |job| Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) };
    let run = |job| command(api.clone(), base.clone(), human.clone(), device.clone(), request(job));
    let channel_job = |manage| exec::Job::ManageChannel { channel: channel.clone(), manage };
    let result = run(channel_job(channel::Manage::Create(channel::Change {
        members: Some(vec![human.clone(), "dev-a".parse().unwrap()]),
        description: Some(Some("operations".into())),
        ..Default::default()
    })))
    .await
    .unwrap();
    assert!(matches!(result, Update::Outcome { result: Ok(_), .. }), "{result:?}");
    let channels = js.get_key_value(ants_proto::CHANNELS_BUCKET).await.unwrap();
    let stored = channels.guarded_get("ops").await.unwrap().unwrap();
    let entry: ants_proto::ChannelEntry = serde_json::from_slice(&stored).unwrap();
    assert_eq!(entry.members, vec![human.clone(), "dev-a".parse().unwrap()]);
    assert_eq!(entry.description.as_deref(), Some("operations"));
    assert!(run(channel_job(channel::Manage::Create(channel::Change::default()))).await.is_err());
    assert!(
        run(exec::Job::Channel {
            channel: channel.clone(),
            change: channel::Change { owner: Some(Some(human.clone())), ..Default::default() },
        })
        .await
        .is_err()
    );
    let stored = channels.guarded_get("ops").await.unwrap().unwrap();
    let unchanged: ants_proto::ChannelEntry = serde_json::from_slice(&stored).unwrap();
    assert_eq!(entry, unchanged);
    let duplicate = run(exec::Job::Channel {
        channel: channel.clone(),
        change: channel::Change { add: vec!["dev-a".parse().unwrap()], ..Default::default() },
    })
    .await
    .unwrap();
    assert_eq!(done(duplicate).warnings, ["dev-a is already a member of #ops"]);
    let result = run(channel_job(channel::Manage::Change(channel::Change {
        remove: vec!["dev-a".parse().unwrap()],
        ..Default::default()
    })))
    .await
    .unwrap();
    assert!(matches!(result, Update::Outcome { result: Ok(_), .. }), "{result:?}");
    let stored = channels.guarded_get("ops").await.unwrap().unwrap();
    let entry: ants_proto::ChannelEntry = serde_json::from_slice(&stored).unwrap();
    assert_eq!(entry.members, vec![human.clone()]);
    let absent = run(exec::Job::Channel {
        channel: channel.clone(),
        change: channel::Change { remove: vec!["dev-a".parse().unwrap()], ..Default::default() },
    })
    .await
    .unwrap();
    assert_eq!(done(absent).warnings, ["dev-a is no member of #ops"]);
    let result = run(exec::Job::Channel {
        channel: channel.clone(),
        change: channel::Change { description: Some(Some("operations".into())), ..Default::default() },
    })
    .await
    .unwrap();
    assert!(matches!(result, Update::Outcome { result: Ok(_), .. }), "{result:?}");
    let result = run(exec::Job::ChannelNotify { channel: channel.clone(), level: ants_proto::ChannelNotify::All })
        .await
        .unwrap();
    assert!(matches!(result, Update::Outcome { result: Ok(_), .. }), "{result:?}");
    let notify = js.get_key_value(ants_proto::NOTIFY_BUCKET).await.unwrap();
    let stored = notify.guarded_get(human.as_str()).await.unwrap().unwrap();
    let prefs: ants_proto::NotifyPrefs = serde_json::from_slice(&stored).unwrap();
    assert_eq!(prefs.channel(&channel), ants_proto::ChannelNotify::All);
    let post = ants_proto::ChannelPost::new(channel.clone(), human.clone(), "a post");
    js.publish(post.subject(), serde_json::to_vec(&post).unwrap().into()).await.unwrap().await.unwrap();
    let page: ants_proto::api::Page<serde_json::Value> =
        get(&api, &base, "channels/ops/messages?limit=100").await.unwrap();
    let seq = page.items[0]["seq"].as_u64().unwrap();
    let result = command(
        api.clone(),
        base.clone(),
        human.clone(),
        host.device.clone(),
        Request {
            id: Uuid::now_v7(),
            command: Command::MarkChannel(channel.clone(), ants_tui::host::Mark::Through(seq)),
        },
    )
    .await
    .unwrap();
    assert!(matches!(result, Update::Outcome { result: Ok(_), .. }), "{result:?}");
    let read = js.get_key_value(ants_proto::READ_BUCKET).await.unwrap();
    let stored = read.guarded_get(&format!("{human}.chan")).await.unwrap().unwrap();
    let markers: ants_proto::ChannelReadMarkers = serde_json::from_slice(&stored).unwrap();
    assert!(markers.is_read(&channel, ants_proto::LogSeq::of_stream(seq)));
}

async fn real_service_teams(js: &async_nats::jetstream::Context, host: &mut HttpHost) {
    let team: UserId = "crew".parse().unwrap();
    let human = host.human.clone();
    let api = host.api.clone();
    let base = host.base.clone();
    let device = host.device.clone();
    let request = |job| Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) };
    let run = |job| command(api.clone(), base.clone(), human.clone(), device.clone(), request(job));
    let result = run(exec::Job::TeamCreate(ants_client::teams::change::Create {
        team: team.clone(),
        lead: None,
        members: Vec::new(),
        owner: Some(human.clone()),
        description: Some("team".into()),
    }))
    .await
    .unwrap();
    assert!(matches!(result, Update::Outcome { result: Ok(_), .. }), "{result:?}");
    let teams = js.get_key_value(ants_proto::TEAMS_BUCKET).await.unwrap();
    let stored = teams.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert_eq!(directory.team(&team).unwrap().description.as_deref(), Some("team"));
    let refusal = run(exec::Job::Team {
        team: team.clone(),
        change: ants_client::teams::change::Change {
            owner: Some(Some("ghost".parse().unwrap())),
            ..Default::default()
        },
    })
    .await
    .unwrap_err();
    assert!(format!("{refusal:#}").contains("ghost is no human of the bus"), "{refusal:#}");
    let stored = teams.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let unchanged: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert_eq!(directory, unchanged);
    let result = run(exec::Job::Team {
        team: team.clone(),
        change: ants_client::teams::change::Change { description: Some(Some("changed".into())), ..Default::default() },
    })
    .await
    .unwrap();
    assert!(matches!(result, Update::Outcome { result: Ok(_), .. }), "{result:?}");
    let stored = teams.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert_eq!(directory.team(&team).unwrap().description.as_deref(), Some("changed"));
    let result = run(exec::Job::TeamDelete { team: team.clone() }).await.unwrap();
    assert!(matches!(result, Update::Outcome { result: Ok(_), .. }), "{result:?}");
    let stored = teams.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert!(directory.team(&team).is_none());
}

async fn real_channel_without_teams(js: &async_nats::jetstream::Context, host: &mut HttpHost) {
    use ants_tui::channel::{Change, Manage};
    let channel: ants_proto::ChannelId = "nodir".parse().unwrap();
    let teams = js.get_key_value(ants_proto::TEAMS_BUCKET).await.unwrap();
    let saved = teams.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    js.delete_key_value(ants_proto::TEAMS_BUCKET).await.unwrap();
    let channels = js.get_key_value(ants_proto::CHANNELS_BUCKET).await.unwrap();
    let (api, base, human, device) = (host.api.clone(), host.base.clone(), host.human.clone(), host.device.clone());
    let run = |job| {
        command(
            api.clone(),
            base.clone(),
            human.clone(),
            device.clone(),
            Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) },
        )
    };
    let add = |ant: &str| exec::Job::ManageChannel {
        channel: channel.clone(),
        manage: Manage::Change(Change { add: vec![ant.parse().unwrap()], ..Default::default() }),
    };
    let remove = |ant: &str| exec::Job::Channel {
        channel: channel.clone(),
        change: Change { remove: vec![ant.parse().unwrap()], ..Default::default() },
    };
    let entry = ants_proto::ChannelEntry::new(channel.clone());
    channels.put("nodir", serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let added = done(run(add("dev-a")).await.unwrap());
    assert!(!added.warnings.iter().any(|warning| warning.contains("team directory")), "{added:?}");
    let stored = channels.guarded_get("nodir").await.unwrap().unwrap();
    assert!(
        serde_json::from_slice::<ants_proto::ChannelEntry>(&stored)
            .unwrap()
            .members
            .contains(&"dev-a".parse().unwrap())
    );
    assert!(matches!(run(remove("dev-a")).await.unwrap(), Update::Outcome { result: Ok(_), .. }));
    let stored = channels.guarded_get("nodir").await.unwrap().unwrap();
    assert!(serde_json::from_slice::<ants_proto::ChannelEntry>(&stored).unwrap().members.is_empty());
    let change = exec::Job::Channel {
        channel: channel.clone(),
        change: Change { description: Some(Some("works".into())), ..Default::default() },
    };
    assert!(matches!(run(change).await.unwrap(), Update::Outcome { result: Ok(_), .. }));
    let stored = channels.guarded_get("nodir").await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<ants_proto::ChannelEntry>(&stored).unwrap().description.as_deref(),
        Some("works")
    );
    assert!(get::<ants_proto::TeamDirectory>(&api, &base, "teams").await.is_err());
    let teams = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::TEAMS_BUCKET.into(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    teams.put(ants_proto::TEAM_DIRECTORY_KEY, saved).await.unwrap();
    channels.delete("nodir").await.unwrap();
}

#[tokio::test]
async fn channel_team_lookup_failures_are_job_warnings() {
    let entry = ants_proto::ChannelEntry::new("ops".parse().unwrap());
    let (url, _, server) = recording(move |line, _| {
        if line.contains("/humans?") {
            Some(serde_json::json!({"items":[]}))
        } else if line.contains("/channels/ops") {
            Some(serde_json::to_value(&entry).unwrap())
        } else {
            None
        }
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let change = ants_tui::channel::Change { description: Some(Some("new".into())), ..Default::default() };
    let changed =
        change_channel(&api, "colony", Uuid::now_v7(), &"ops".parse().unwrap(), &change, false).await.unwrap();
    assert_eq!(changed.warnings.len(), 1, "{:?}", changed.warnings);
    assert!(changed.warnings[0].contains("not checking whether the users named are teams"), "{:?}", changed.warnings);
    server.abort();
}

#[tokio::test]
async fn directory_reads_follow_all_cursors_and_refuse_repeated_ones() {
    let channel = ants_proto::ChannelEntry::new("paged".parse().unwrap());
    let human = ants_proto::HumanEntry::new("paged-human".parse().unwrap());
    let identity = ants_proto::AntIdentity::new("paged-ant".parse().unwrap(), "id".into(), Utc::now());
    let (url, _, server) = recording(move |line, _| {
        let (path, second) = (line.split_whitespace().nth(1).unwrap(), line.contains("cursor=next"));
        let items = if path.contains("/channels?") {
            if second { vec![serde_json::to_value(&channel).unwrap()] } else { Vec::new() }
        } else if path.contains("/humans?") {
            if second { vec![serde_json::to_value(&human).unwrap()] } else { Vec::new() }
        } else if path.contains("/identities?") {
            if second { vec![serde_json::to_value(&identity).unwrap()] } else { Vec::new() }
        } else if path.contains("/moves?") {
            if second { vec![] } else { Vec::new() }
        } else {
            return None;
        };
        Some(serde_json::json!({"items":items,"next_cursor":if second { None } else { Some("next") }}))
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let mut host = HttpHost::new(api.clone(), "colony".into(), "alice".parse().unwrap());
    host.directory(Opening(1));
    let mut found = 0;
    for _ in 0..4 {
        let value = host.jobs.next().await.unwrap();
        if let Update::Read {
            value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Directory(Ok((channels, humans))))),
            ..
        } = value
        {
            assert_eq!(channels.len(), 1);
            assert!(humans.contains(&"paged-human".parse().unwrap()));
            found += 1;
        }
        if found == 1 {
            break;
        }
    }
    assert_eq!(found, 1);
    let entries = page_items::<ants_proto::AntIdentity>(&api, "colony", "identities?limit=1000").await.unwrap();
    assert_eq!(entries[0].ant.as_str(), "paged-ant");
    assert!(page_items::<ants_proto::Move>(&api, "colony", "moves?limit=1000").await.unwrap().is_empty());
    let known = humans(&api, "colony").await.unwrap();
    assert!(known.contains(&"paged-human".parse().unwrap()));
    let change =
        ants_tui::channel::Change { messenger: Some(Some("paged-human".parse().unwrap())), ..Default::default() };
    let error =
        change_channel(&api, "colony", Uuid::now_v7(), &"paged".parse().unwrap(), &change, true).await.err().unwrap();
    assert!(error.to_string().contains("paged-human is a human"), "{error:#}");
    let change = ants_tui::channel::Change { owner: Some(Some("paged-human".parse().unwrap())), ..Default::default() };
    let error =
        change_channel(&api, "colony", Uuid::now_v7(), &"paged".parse().unwrap(), &change, true).await.err().unwrap();
    assert!(error.to_string().contains("paged-human is a human"), "{error:#}");
    server.abort();
    let (url, _, server) = recording(|_, _| Some(serde_json::json!({"items":[],"next_cursor":"repeat"}))).await;
    let api = HttpApi::new(&url).unwrap();
    assert!(
        page_items::<ants_proto::HumanEntry>(&api, "colony", "humans?limit=1000")
            .await
            .unwrap_err()
            .to_string()
            .contains("repeated a cursor")
    );
    server.abort();
}

async fn real_service_admin(js: &async_nats::jetstream::Context, host: &mut HttpHost, account: &nkeys::KeyPair) {
    let human = host.human.clone();
    let api = host.api.clone();
    let base = host.base.clone();
    let device = host.device.clone();
    let request = |job| Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) };
    let run = |job| command(api.clone(), base.clone(), human.clone(), device.clone(), request(job));
    assert!(run(move_order("source".parse().unwrap())).await.is_err());
    let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
    let subject = ants_proto::subject::admin_order(&"source".parse().unwrap(), &"dev-a".parse().unwrap());
    assert!(stream.get_last_raw_message_by_subject(&subject).await.is_err());
    let mut admin = host.device.clone().unwrap();
    admin.key = nkeys::KeyPair::new_user();
    admin.jwt = jwt_role(account, &admin.key, "alice", false, true, None);
    let admin_api = HttpApi::new(host.api.url()).unwrap().with_device(admin.jwt.clone(), admin.key.clone());
    let result = command(
        admin_api.clone(),
        base.clone(),
        human.clone(),
        Some(admin.clone()),
        request(move_order("source".parse().unwrap())),
    )
    .await
    .unwrap();
    assert!(matches!(result, Update::Outcome { result: Ok(_), .. }), "{result:?}");
    let stored = stream.get_last_raw_message_by_subject(&subject).await.unwrap();
    let stored: ants_proto::AdminOrder = serde_json::from_slice(&stored.payload).unwrap();
    assert!(matches!(stored.op, ants_proto::AdminOp::Move { .. }));
    assert_eq!(stored.ant.as_str(), "dev-a");
    Box::pin(real_move_repeat(js, &admin_api, &base, &human, &admin, &stored)).await;
    let colony = js.get_key_value(ants_proto::COLONY_BUCKET).await.unwrap();
    let now = Utc::now();
    let entry = serde_json::json!({
        "ant":"dev-a","machine":"source","instance":"instance","harness":"copilot","capabilities":[],
        "started_at":now,"heartbeat_at":now,"activity":"idle","handling":0,"harnesses":0,
        "version":"0.17.0","perms":ants_proto::PERMISSIONS_VERSION
    });
    colony.put("dev-a", serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let machine: ants_proto::Machine = "source".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    Box::pin(real_admin_jobs(js, &admin_api, &base, &human, &admin, &machine, &ant)).await;
    Box::pin(real_move_reports(js, &admin_api, &base, &human, &admin)).await;
}

async fn real_admin_jobs(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    admin: &crate::remote::Device,
    machine: &ants_proto::Machine,
    ant: &UserId,
) {
    let request = |job| Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) };
    let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
    let jobs = [
        (ant.clone(), "restart", exec::Job::Restart { ant: ant.clone(), now: true }),
        (ant.clone(), "pause", exec::Job::Pause { ant: ant.clone(), paused: true }),
        (ant.clone(), "resume", exec::Job::Pause { ant: ant.clone(), paused: false }),
        (ant.clone(), "retire", exec::Job::Retire { ant: ant.clone() }),
        (
            "dev-b".parse().unwrap(),
            "add",
            exec::Job::Add(exec::AddAnt {
                name: "dev-b".parse().unwrap(),
                machine: machine.clone(),
                settings: Default::default(),
                wait: Duration::from_secs(2),
            }),
        ),
        (
            ant.clone(),
            "clone",
            exec::Job::Clone(exec::CloneAnt {
                src: ant.clone(),
                new: "dev-b".parse().unwrap(),
                machine: Some(machine.clone()),
                settings: Default::default(),
                wait: Duration::from_secs(2),
            }),
        ),
    ];
    let machines = js.get_key_value(ants_proto::MACHINES_BUCKET).await.unwrap();
    for (name, kind, job) in jobs {
        let subject = ants_proto::subject::admin_order(machine, &name);
        let mut subscriber = relayed::subscribe(&js.client(), subject.clone()).await.unwrap();
        js.client().flush().await.unwrap();
        let sent = command(api.clone(), base.into(), human.clone(), Some(admin.clone()), request(job));
        let acknowledge = async {
            let message = tokio::time::timeout(Duration::from_secs(5), subscriber.next()).await.unwrap().unwrap();
            let order: ants_proto::AdminOrder = serde_json::from_slice(&message.payload).unwrap();
            assert_eq!(order.op.kind(), kind);
            let result = match kind {
                "add" => Some(serde_json::json!({"key":"key-value"})),
                "clone" => {
                    Some(serde_json::json!({"home":"/clone","forked":["a"],"restarted":["b"],"worktrees":["w"]}))
                }
                _ => None,
            };
            let outcome = ants_proto::AdminOutcome::of(&order, ants_proto::OrderState::Applied, None, result);
            machines.put(outcome.key(), serde_json::to_vec(&outcome).unwrap().into()).await.unwrap();
            order
        };
        let (result, order) = tokio::join!(sent, acknowledge);
        let line = done_line(result.unwrap());
        match kind {
            "add" => assert!(line.contains("with key key-value"), "{line}"),
            "clone" => assert!(
                line.contains("Home: /clone.")
                    && line.contains("Sessions forked: a.")
                    && line.contains("Sessions starting over from the thread's history: b.")
                    && line.contains("Worktree branches: w."),
                "{line}"
            ),
            _ => {}
        }
        let stored = stream.get_last_raw_message_by_subject(&subject).await.unwrap();
        assert_eq!(serde_json::from_slice::<ants_proto::AdminOrder>(&stored.payload).unwrap(), order);
    }
}

async fn real_move_repeat(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    admin: &crate::remote::Device,
    stored: &ants_proto::AdminOrder,
) {
    let machines = js.get_key_value(ants_proto::MACHINES_BUCKET).await.unwrap();
    let underway = ants_proto::AdminOutcome::of(stored, ants_proto::OrderState::Underway, None, None);
    machines.put(underway.key(), serde_json::to_vec(&underway).unwrap().into()).await.unwrap();
    let request = |job| Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) };
    let repeated = command(
        api.clone(),
        base.into(),
        human.clone(),
        Some(admin.clone()),
        request(move_order("source".parse().unwrap())),
    )
    .await
    .unwrap();
    let line = done_line(repeated);
    assert!(line.contains(&stored.id.to_string()) && line.contains("carries it out"), "{line}");
    let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
    let subject = ants_proto::subject::admin_order(&"source".parse().unwrap(), &"dev-a".parse().unwrap());
    let last = stream.get_last_raw_message_by_subject(&subject).await.unwrap();
    assert_eq!(serde_json::from_slice::<ants_proto::AdminOrder>(&last.payload).unwrap().id, stored.id);
    let applied = ants_proto::AdminOutcome::of(stored, ants_proto::OrderState::Applied, None, None);
    machines.put(applied.key(), serde_json::to_vec(&applied).unwrap().into()).await.unwrap();
    let repeated = command(
        api.clone(),
        base.into(),
        human.clone(),
        Some(admin.clone()),
        request(move_order("source".parse().unwrap())),
    )
    .await
    .unwrap();
    let line = done_line(repeated);
    assert!(line.contains(&stored.id.to_string()) && line.contains("the daemon of source is done with it"), "{line}");
    let same = exec::Job::Move(ants_tui::orders::moves::Order {
        ant: "dev-new".parse().unwrap(),
        to: "source".parse().unwrap(),
        machine: Some("source".parse().unwrap()),
        settings: Default::default(),
        check: false,
        ignore_missing: false,
        wait: Duration::ZERO,
    });
    let error = command(api.clone(), base.into(), human.clone(), Some(admin.clone()), request(same)).await.unwrap_err();
    assert!(error.to_string().contains("dev-new is on source already"), "{error:#}");
}

fn done(update: Update) -> exec::Done {
    let Update::Outcome {
        detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))), ..
    } = update
    else {
        panic!("not a job outcome: {update:?}")
    };
    outcome.result.unwrap()
}

fn done_line(update: Update) -> String {
    done(update).line
}

#[tokio::test]
async fn move_repeats_use_distinct_idempotency_keys() {
    let order = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        "source".parse().unwrap(),
        "dev-a".parse().unwrap(),
        ants_proto::AdminOp::Move {
            to: "target".parse().unwrap(),
            check: false,
            ignore_missing: false,
            settings: Default::default(),
        },
        "",
    );
    let response = ants_proto::AdminOutcome::of(&order, ants_proto::OrderState::Pending, None, None);
    let (url, mut requests, mut headers, server) =
        recording_headers(move |_, _| Some(serde_json::to_value(&response).unwrap())).await;
    let api = HttpApi::new(&url).unwrap();
    for _ in 0..2 {
        assert_eq!(crate::remote::repeat_move(&api, "colony", &order.ant, &order.id).await.unwrap().id, order.id);
    }
    let mut keys = Vec::new();
    for _ in 0..2 {
        assert!(
            requests
                .recv()
                .await
                .unwrap()
                .0
                .starts_with(&format!("POST /v1/colonies/colony/ants/dev-a/orders/{}/repeat", order.id))
        );
        let headers = headers.recv().await.unwrap();
        let key = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("idempotency-key").then(|| value.trim().parse::<Uuid>().unwrap())
            })
            .unwrap();
        keys.push(key);
    }
    assert_ne!(keys[0], keys[1]);
    assert!(keys.iter().all(|key| *key != order.id));
    server.abort();
}

async fn real_move_reports(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    admin: &crate::remote::Device,
) {
    for (name, check) in [("dev-move", true), ("dev-real", false)] {
        Box::pin(real_move_report(js, api, base, human, admin, name, check)).await;
    }
}

async fn real_move_report(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    admin: &crate::remote::Device,
    name: &str,
    check: bool,
) {
    let (ant, source, target): (UserId, ants_proto::Machine, ants_proto::Machine) =
        (name.parse().unwrap(), "source".parse().unwrap(), "target".parse().unwrap());
    let mut orders = relayed::subscribe(&js.client(), ants_proto::subject::admin_order(&source, &ant)).await.unwrap();
    js.client().flush().await.unwrap();
    let machine_kv = js.get_key_value(ants_proto::MACHINES_BUCKET).await.unwrap();
    let reports = async {
        let message = tokio::time::timeout(Duration::from_secs(5), orders.next()).await.unwrap().unwrap();
        let order: ants_proto::AdminOrder = serde_json::from_slice(&message.payload).unwrap();
        let missing = ants_proto::NamedPath { path: "/missing".into(), named_by: "env.KEY".into() };
        let work =
            ants_proto::LeftWork { path: "/left".into(), branch: "branch".into(), uncommitted: true, unpushed: 2 };
        let left = ants_proto::MoveReport {
            home: Some("/old".into()),
            left: vec![work],
            notes: vec!["source note".into()],
            ..Default::default()
        };
        let taken = ants_proto::MoveReport {
            home: Some("/new".into()),
            workdir: Some("/work".into()),
            size: 2048,
            busy: Some("build".into()),
            missing: vec![missing],
            notes: vec!["target note".into()],
            ..Default::default()
        };
        for (machine, report) in [(&source, left), (&target, taken)] {
            let mut outcome = ants_proto::AdminOutcome::of(
                &order,
                ants_proto::OrderState::Applied,
                None,
                Some(serde_json::to_value(report).unwrap()),
            );
            outcome.machine = machine.clone();
            machine_kv.put(outcome.key(), serde_json::to_vec(&outcome).unwrap().into()).await.unwrap();
        }
    };
    let job = exec::Job::Move(ants_tui::orders::moves::Order {
        ant: ant.clone(),
        to: target.clone(),
        machine: Some(source.clone()),
        settings: Default::default(),
        check,
        ignore_missing: false,
        wait: Duration::from_secs(2),
    });
    let sent = command(
        api.clone(),
        base.into(),
        human.clone(),
        Some(admin.clone()),
        Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) },
    );
    let (result, ()) = tokio::join!(sent, reports);
    let line = done_line(result.unwrap());
    for expected in [
        "Workdir on target: /work.",
        "Home on target: /new.",
        "Busy now, which the move waits 2m for: build.",
        "Missing on target: /missing, named by env.KEY.",
        "Left on source: /left on branch branch with uncommitted changes and 2 commits on no remote.",
        "target: target note",
        "source: source note",
    ] {
        assert!(line.contains(expected), "{line}: {expected}");
    }
    if check {
        assert!(
            line.contains(&format!("{ant} can move from source to target."))
                && line.contains("To copy: about 2.0 KiB.")
                && !line.contains("Old home"),
            "{line}"
        );
    } else {
        assert!(
            line.contains(&format!("{ant} moved from source to target; its daemon there starts it."))
                && line.contains("Old home on source, kept for 7 days: /old.")
                && !line.contains("To copy"),
            "{line}"
        );
    }
}

fn move_order(machine: ants_proto::Machine) -> exec::Job {
    exec::Job::Move(ants_tui::orders::moves::Order {
        ant: "dev-a".parse().unwrap(),
        to: "target".parse().unwrap(),
        machine: Some(machine),
        settings: Default::default(),
        check: false,
        ignore_missing: false,
        wait: Duration::ZERO,
    })
}

async fn real_service_views(js: &async_nats::jetstream::Context, host: &mut HttpHost) {
    use ants_tui::{channel, reads::Read as SharedRead};
    let channel: ants_proto::ChannelId = "ops".parse().unwrap();
    let human = host.human.clone();
    let api = host.api.clone();
    let base = host.base.clone();
    let device = host.device.clone();
    let request = |job| Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) };
    let run = |job| command(api.clone(), base.clone(), human.clone(), device.clone(), request(job));
    let channel_job = |manage| exec::Job::ManageChannel { channel: channel.clone(), manage };
    let result = run(channel_job(channel::Manage::Delete)).await.unwrap();
    assert!(matches!(result, Update::Outcome { result: Ok(_), .. }), "{result:?}");
    let channels = js.get_key_value(ants_proto::CHANNELS_BUCKET).await.unwrap();
    assert!(channels.guarded_get("ops").await.unwrap().is_none());
    let mut model =
        ants_tui::model::Model::new(live::State::new(human.clone(), Duration::from_secs(60)), "real".into());
    let _ = model.select(ants_tui::nav::Item::Ant("dev-a".parse().unwrap()));
    host.watch(&[Wanted {
        part: Part::Views,
        opening: Opening(8),
        views: Some(ants_tui::host::Views { ant: Some("dev-a".parse().unwrap()), ..Default::default() }),
    }]);
    let mut found = HashSet::new();
    let end = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut queue = None;
    while found.len() < 5 && tokio::time::Instant::now() < end {
        if let Some(update) = host.jobs.next().await {
            match update {
                Update::Read {
                    value: Read::Value(HostEvent::Read(SharedRead::Directory(Ok((_, humans))))), ..
                } => {
                    if humans.contains(&human) {
                        model.read(SharedRead::Directory(Ok((Vec::new(), humans))), Utc::now());
                        found.insert("humans");
                    }
                }
                Update::Read { value: Read::Value(HostEvent::Read(SharedRead::Teams(Ok(Some(teams))))), .. } => {
                    model.read(SharedRead::Teams(Ok(Some(teams))), Utc::now());
                    found.insert("teams");
                }
                Update::Read { value: Read::Value(HostEvent::Read(SharedRead::Levels(levels))), .. } => {
                    if levels.get(&channel) == Some(&ants_proto::ChannelNotify::All) {
                        model.read(SharedRead::Levels(levels), Utc::now());
                        found.insert("levels");
                    }
                }
                Update::Read { value: Read::Value(HostEvent::Viewed(view)), .. } => match *view {
                    ants_tui::watched::ViewEvent::Ant(ants_tui::ant::Event::Queue(ant, value))
                        if ant.as_str() == "dev-a" =>
                    {
                        queue = Some(format!("{value:?}"));
                        if value == ants_tui::ant::Queue::Unanswered {
                            found.insert("queue");
                        }
                        model.view_event(
                            ants_tui::watched::ViewEvent::Ant(ants_tui::ant::Event::Queue(ant, value)),
                            Utc::now(),
                        );
                    }
                    ants_tui::watched::ViewEvent::Ant(ants_tui::ant::Event::Move(ant, Ok(None)))
                        if ant.as_str() == "dev-a" =>
                    {
                        model.view_event(
                            ants_tui::watched::ViewEvent::Ant(ants_tui::ant::Event::Move(ant, Ok(None))),
                            Utc::now(),
                        );
                        found.insert("move");
                    }
                    _ => {}
                },
                _ => {}
            }
        }
    }
    assert_eq!(found.len(), 5, "{found:?}; queue {queue:?}");
    assert!(model.data.humans.as_ref().unwrap().contains(&human));
    assert!(model.data.teams.is_some());
    assert_eq!(model.data.level(&channel), ants_proto::ChannelNotify::All);
    assert!(matches!(model.page(), ants_tui::model::Page::Ant(page) if page.queue == ants_tui::ant::Queue::Unanswered));
}

async fn real_memories(js: &async_nats::jetstream::Context, host: &mut HttpHost) {
    use ants_daemon::bus::relayed::subscribe;
    let ant: UserId = "dev-a".parse().unwrap();
    let mut requests = subscribe(&js.client(), ants_proto::subject::memories(&ant)).await.unwrap();
    js.client().flush().await.unwrap();
    let client = js.client();
    let responder = tokio::spawn(async move {
        let request = requests.next().await.unwrap();
        let request: ants_proto::MemoriesRequest = serde_json::from_slice(&request.payload).unwrap();
        let shown = ants_proto::MemoriesShown {
            core: ants_proto::CoreMemories { whoami: Some("tester".into()), ..Default::default() },
            ..Default::default()
        };
        let reply = request.answer(ants_proto::MemoriesOutcome::Read(shown));
        client.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
        client.flush().await.unwrap();
    });
    host.watch(&[Wanted {
        part: Part::Views,
        opening: Opening(2),
        views: Some(ants_tui::host::Views { memories: Some((ant.clone(), 1)), ..Default::default() }),
    }]);
    let value = pane_value(host, |event| matches!(event, ants_tui::watched::ViewEvent::Memories(_))).await;
    assert!(
        matches!(value, Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } if matches!(&*event, ants_tui::watched::ViewEvent::Memories(ants_tui::memories::Event(to, 1, Ok(memories))) if to == &ant && memories.core.whoami.as_deref() == Some("tester")))
    );
    responder.await.unwrap();
}

async fn real_mcp(js: &async_nats::jetstream::Context, host: &mut HttpHost, account: &nkeys::KeyPair) {
    use ants_daemon::bus::relayed::subscribe;
    let ant: UserId = "dev-a".parse().unwrap();
    let machine = "m1".parse::<ants_proto::Machine>().unwrap();
    let colony = js.get_key_value(ants_proto::COLONY_BUCKET).await.unwrap();
    colony
        .put("dev-a", serde_json::to_vec(&ants_test_support::colony_entry("dev-a", "m1")).unwrap().into())
        .await
        .unwrap();
    let mut admin = host.device.clone().unwrap();
    admin.jwt = jwt_role(account, &admin.key, "alice", false, true, None);
    host.api = host.api.clone().with_device(admin.jwt.clone(), admin.key.clone());
    host.device = Some(admin);
    let machines = js.get_key_value(ants_proto::MACHINES_BUCKET).await.unwrap();
    let mut orders = subscribe(&js.client(), ants_proto::subject::admin_order(&machine, &ant)).await.unwrap();
    js.client().flush().await.unwrap();
    let responder = tokio::spawn(async move {
        for _ in 0..2 {
            let order = orders.next().await.unwrap();
            let order: ants_proto::AdminOrder = serde_json::from_slice(&order.payload).unwrap();
            let result = match &order.op {
                ants_proto::AdminOp::ReadMcp => serde_json::to_value(ants_proto::McpReport {
                    harness: "test".into(),
                    protocol: "mcp".into(),
                    servers: Some(Vec::new()),
                    truncated: false,
                    read_at: Utc::now(),
                })
                .unwrap(),
                ants_proto::AdminOp::McpSignIn { server, .. } => serde_json::to_value(ants_proto::McpSignIn {
                    server: ants_proto::McpServerState {
                        name: server.clone(),
                        status: ants_proto::McpStatus::Connected,
                        error: None,
                        source: None,
                        tools: None,
                    },
                    authorization_url: None,
                    expires_at: None,
                })
                .unwrap(),
                op => panic!("unexpected admin order: {op:?}"),
            };
            let outcome = ants_proto::AdminOutcome::of(&order, ants_proto::OrderState::Applied, None, Some(result));
            machines.put(order.outcome_key(), serde_json::to_vec(&outcome).unwrap().into()).await.unwrap();
        }
    });
    host.mcp(ant.clone(), 1, Opening(2));
    let value =
        pane_value(host, |event| matches!(event, ants_tui::watched::ViewEvent::Mcp(ants_tui::mcp::Event::Read(..))))
            .await;
    assert!(
        matches!(value, Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } if matches!(&*event, ants_tui::watched::ViewEvent::Mcp(ants_tui::mcp::Event::Read(to, 1, Ok(report))) if to == &ant && report.harness == "test"))
    );
    host.mcp_sign(ant.clone(), 1, "remote".into(), None, Opening(2));
    let value =
        pane_value(host, |event| matches!(event, ants_tui::watched::ViewEvent::Mcp(ants_tui::mcp::Event::Signed(..))))
            .await;
    assert!(
        matches!(value, Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } if matches!(&*event, ants_tui::watched::ViewEvent::Mcp(ants_tui::mcp::Event::Signed(to, 1, Ok(signed))) if to == &ant && signed.server.name == "remote"))
    );
    responder.await.unwrap();
}

async fn pane_value(host: &mut HttpHost, accepts: impl Fn(&ants_tui::watched::ViewEvent) -> bool) -> Update {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let value = host.jobs.next().await.unwrap();
            if matches!(&value, Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } if accepts(event)) {
                return value;
            }
        }
    })
    .await
    .unwrap()
}

async fn real_service_withdraw(js: &async_nats::jetstream::Context, host: &mut HttpHost) {
    let human = host.human.clone();
    let api = host.api.clone();
    let base = host.base.clone();
    let device = host.device.clone();
    let request = |job| Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) };
    let run = |job| command(api.clone(), base.clone(), human.clone(), device.clone(), request(job));
    let message = ants_proto::Envelope::new(human.clone(), "dev-a".parse().unwrap(), "withdraw me");
    js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    let result = run(exec::Job::Withdraw {
        ants: vec!["dev-a".parse().unwrap()],
        message: message.id,
        edit: Some(Box::new(exec::Edit { text: "withdraw me".into(), files: Vec::new() })),
    })
    .await
    .unwrap_or_else(|error| panic!("first withdrawal failed: {error:#}"));
    let Update::Outcome {
        result: Ok(_),
        detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))),
        ..
    } = result
    else {
        panic!("withdrawal failed: {result:?}")
    };
    assert_eq!(outcome.result.unwrap().edit, Some(("withdraw me".into(), Vec::new())));
    let attempts = js.get_key_value(ants_proto::ATTEMPTS_BUCKET).await.unwrap();
    let stored = attempts
        .guarded_get(&ants_proto::message_mark_key(&"dev-a".parse().unwrap(), &message.id))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(serde_json::from_slice::<ants_proto::MessageMark>(&stored).unwrap(), ants_proto::MessageMark::Withdrawn { by, .. } if by == human)
    );
    let repeated = run(exec::Job::Withdraw { ants: vec!["dev-a".parse().unwrap()], message: message.id, edit: None })
        .await
        .unwrap_or_else(|error| panic!("repeated withdrawal failed: {error:#}"));
    assert!(matches!(repeated, Update::Outcome { result: Ok(_), .. }));
}

#[test]
fn presence_and_identity_updates_reach_the_shared_views() {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Views, Opening(1))]);
    let bob = "bob".parse().unwrap();
    let presence = ants_proto::Presence::new(bob, ants_proto::DeviceId::generate(), ants_proto::Following::Inbox);
    assert!(
        matches!(host.event(Event::Presence(presence.clone())), Some(Update::Read { value: Read::Value(HostEvent::Viewed(view)), .. }) if matches!(&*view, ants_tui::watched::ViewEvent::People(ants_tui::people::Event::Online(Ok(online))) if online.contains(&presence.human)))
    );
    let key = (presence.human.clone(), presence.device, presence.following);
    host.presence.insert(key, Instant::now() - ants_proto::PRESENCE_TTL);
    assert!(
        matches!(host.expire_presence(), Some(Update::Read { value: Read::Value(HostEvent::Viewed(view)), .. }) if matches!(&*view, ants_tui::watched::ViewEvent::People(ants_tui::people::Event::Online(Ok(online))) if online.is_empty()))
    );
    let identity = ants_proto::AntIdentity::new("dev-a".parse().unwrap(), "seed".into(), Utc::now());
    let scope = Scope::new("identities").unwrap();
    host.event(Event::Snapshot(ants_proto::api::Snapshot {
        scope,
        part: 0,
        last: true,
        watermark: 1,
        entities: vec![ants_proto::api::Entity {
            kind: EntityKind::Identity,
            key: "dev-a".into(),
            rev: 1,
            body: Some(serde_json::to_value(&identity).unwrap()),
        }],
        history: None,
    }));
    assert!(host.ready.iter().any(|update| matches!(update, Update::Read { value: Read::Value(HostEvent::Viewed(view)), .. } if matches!(view.as_ref(), ants_tui::watched::ViewEvent::Looks(looks) if looks.contains_key(&identity.ant)))));
    let team = ants_proto::Team::new("crew".parse().unwrap(), "dev-a".parse().unwrap(), "alice".parse().unwrap());
    let directory = ants_proto::TeamDirectory { teams: vec![team.clone()] };
    host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("teams").unwrap(),
        kind: EntityKind::Team,
        key: ants_proto::TEAM_DIRECTORY_KEY.into(),
        rev: 2,
        op: ants_proto::api::ChangeOp::Put,
        body: Some(serde_json::to_value(&directory).unwrap()),
    }));
    assert!(host.ready.iter().any(|update| matches!(update, Update::Read { value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Teams(Ok(Some(found))))), .. } if found.team(&team.team).is_some())));
    host.ant = Some("dev-a".parse().unwrap());
    let before = host.jobs.len();
    host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("admin:source").unwrap(),
        kind: EntityKind::Moves,
        key: "source.moves".into(),
        rev: 2,
        op: ants_proto::api::ChangeOp::Put,
        body: Some(serde_json::json!({})),
    }));
    assert_eq!(host.jobs.len(), before + 1);
}

#[test]
fn a_settings_pane_read_before_opening_still_polls_orders() {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    let ant: UserId = "dev-a".parse().unwrap();
    host.watch(&[Wanted {
        part: Part::Views,
        opening: Opening(1),
        views: Some(ants_tui::host::Views { settings: Some((ant.clone(), false)), ..Default::default() }),
    }]);
    assert_eq!(host.settings, Some(ant));
    assert!(host.settings_orders.is_some());
    assert!(host.ready.iter().all(|update| !matches!(update,
        Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. }
        if matches!(event.as_ref(), ants_tui::watched::ViewEvent::Settings(ants_tui::settings::Event::Read(_, Err(_)))))));
}

#[tokio::test]
async fn forge_views_sign_in_and_bearer_read_only_the_named_repository() {
    let (origin, mut requests, mut headers, server) = recording_headers(|line, _| {
        if line.starts_with("POST /api/session ") {
            Some(serde_json::json!({"account":"alice", "token":"session-token"}))
        } else if line.starts_with("GET /api/repos/alice/repo/pulls/7 ") {
            Some(serde_json::json!({"number":7, "title":"A pull", "body":"Details"}))
        } else if line.starts_with("GET /api/repos/quang/repo/queue ") {
            Some(serde_json::json!([]))
        } else {
            None
        }
    })
    .await;
    let key = nkeys::KeyPair::new_user();
    let device = crate::remote::Device {
        human: "alice".parse().unwrap(),
        account: "account".into(),
        jwt: "device-jwt".into(),
        key: key.clone(),
        path: PathBuf::from("device.creds"),
    };
    let pull = super::super::forge::pull(&origin, &device, "repo#7").await.unwrap();
    assert!(pull.line.contains("alice/repo#7"));
    assert!(pull.page.unwrap().contains("A pull"));
    let (line, body) = requests.recv().await.unwrap();
    assert!(line.starts_with("POST /api/session "));
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["jwt"], "device-jwt");
    let signature = data_encoding::BASE64URL_NOPAD.decode(value["signature"].as_str().unwrap().as_bytes()).unwrap();
    key.verify(format!("anthub-sign-in\n{origin}\n{}", value["at"]).as_bytes(), &signature).unwrap();
    assert!(headers.recv().await.unwrap().to_ascii_lowercase().contains("anthub-version: 0.5.0"));
    assert!(requests.recv().await.unwrap().0.starts_with("GET /api/repos/alice/repo/pulls/7 "));
    assert!(headers.recv().await.unwrap().to_ascii_lowercase().contains("authorization: bearer session-token"));
    let queue = super::super::forge::queue(&origin, &device, "quang/repo").await.unwrap();
    assert!(queue.line.contains("quang/repo is empty"));
    assert!(queue.page.is_none());
    assert!(requests.recv().await.unwrap().0.starts_with("POST /api/session "));
    assert!(requests.recv().await.unwrap().0.starts_with("GET /api/repos/quang/repo/queue "));
    assert!(headers.recv().await.unwrap().to_ascii_lowercase().contains("anthub-version: 0.5.0"));
    assert!(headers.recv().await.unwrap().to_ascii_lowercase().contains("authorization: bearer session-token"));
    server.abort();
}

#[tokio::test]
async fn remote_registration_decisions_are_signed_and_relayed_without_reinterpretation() {
    use ants_proto::api::{NonAdminGrant, RegistrationDecisionKind};
    let (url, mut received, mut headers, server) = recording_headers(move |line, _| {
        assert!(line.contains("/registrations/registration/decision"), "{line}");
        Some(serde_json::json!({"state":"accepted","id":"registration"}))
    })
    .await;
    let account = nkeys::KeyPair::new_account();
    let key = nkeys::KeyPair::new_user();
    let api = HttpApi::new(&url).unwrap().with_device(jwt(&account, &key, "alice", false), key);
    for decision in [
        RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device },
        RegistrationDecisionKind::Refuse { reason: "refused in ants chat".into() },
    ] {
        let body = ants_proto::api::RegistrationDecision { id: "registration".into(), decision };
        let expected = serde_json::to_value(&body).unwrap();
        let reply = get_registration_decision(&api, "colony", Uuid::new_v4(), "registration", body).await.unwrap();
        assert!(matches!(reply, ants_proto::api::RegistrationDecisionReply::Accepted { id } if id == "registration"));
        let (_, body) = received.recv().await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value, expected);
        assert!(headers.recv().await.unwrap().to_ascii_lowercase().contains("x-ants-signature:"));
    }
    server.abort();
}

#[tokio::test]
async fn remote_admin_registration_requires_a_distinct_device_and_replays_the_fresh_proof() {
    use ants_tui::credentials::{Event, Order};
    let (url, mut received, server) = recording(move |line, _| {
        assert!(line.contains("/registrations/registration/decision"), "{line}");
        Some(serde_json::json!({"state":"accepted","id":"registration"}))
    })
    .await;
    let account = nkeys::KeyPair::new_account();
    let key = nkeys::KeyPair::new_user();
    let fresh = nkeys::KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("chat-fresh-registration");
    let file = dir.join("fresh.creds");
    let fresh_jwt = jwt(&account, &fresh, "alice", false);
    let creds = |key: &nkeys::KeyPair, token: &str| {
        format!(
            "-----BEGIN NATS USER JWT-----\n{token}\n------END NATS USER JWT------\n\n-----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n",
            key.seed().unwrap()
        )
    };
    std::fs::write(&file, creds(&fresh, &fresh_jwt)).unwrap();
    let current = crate::remote::Device {
        human: "alice".parse().unwrap(),
        account: account.public_key(),
        jwt: jwt(&account, &key, "alice", false),
        key,
        path: file.clone(),
    };
    let api = HttpApi::new(&url).unwrap();
    let order = Order::Fresh("registration".into(), "challenge".into(), file.clone());
    let event = registration_order(&api, "colony", Some(&current), Uuid::new_v4(), &order).await.unwrap();
    assert!(matches!(event, Event::Done(_, Ok(_))));
    let (_, body) = received.recv().await.unwrap();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["decision"], "confirm_admin");
    assert_eq!(value["proof"]["credentials"], fresh_jwt);
    let signature =
        data_encoding::BASE64URL_NOPAD.decode(value["proof"]["signature"].as_str().unwrap().as_bytes()).unwrap();
    fresh.verify(b"ants-registration-fresh-v1\nchallenge", &signature).unwrap();
    std::fs::write(&file, creds(&current.key, &current.jwt)).unwrap();
    assert!(
        registration_order(&api, "colony", Some(&current), Uuid::new_v4(), &order)
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("distinct device")
    );
    server.abort();
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn remaining_notify_snooze_and_resume_use_the_public_preferences() {
    use ants_tui::notify::Job;
    let (url, mut received, server) = recording(move |line, _| {
        assert!(line.contains("/notifications/alice"), "{line}");
        Some(if line.starts_with("GET") { serde_json::json!({}) } else { serde_json::json!({"ok":true}) })
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    assert_eq!(work_done(&api, exec::Job::Notify(Job::Status)).await.unwrap().line, "not snoozed");
    assert_eq!(
        work_done(&api, exec::Job::Notify(Job::Snooze(Duration::from_secs(60)))).await.unwrap().line,
        "notifications snoozed"
    );
    let (line, body) = received.recv().await.unwrap();
    assert!(line.starts_with("GET"), "{line}");
    let (line, body_get) = received.recv().await.unwrap();
    assert!(line.starts_with("GET"), "{line}");
    assert!(body.is_empty() && body_get.is_empty());
    let (line, body) = received.recv().await.unwrap();
    assert!(line.starts_with("PUT"), "{line}");
    let prefs: ants_proto::NotifyPrefs = serde_json::from_slice(&body).unwrap();
    assert!(prefs.snoozed_until.is_some());
    assert_eq!(work_done(&api, exec::Job::Notify(Job::Resume)).await.unwrap().line, "notifications resumed");
    let (_, _) = received.recv().await.unwrap();
    let (line, body) = received.recv().await.unwrap();
    assert!(line.starts_with("PUT"), "{line}");
    let prefs: ants_proto::NotifyPrefs = serde_json::from_slice(&body).unwrap();
    assert!(prefs.snoozed_until.is_none());
    server.abort();
}

#[test]
fn slash_commands_and_ant_keys_go_through_the_shared_model() {
    let mut model =
        ants_tui::model::Model::new(live::State::new("alice".parse().unwrap(), Duration::from_secs(60)), "real".into());
    model.select(ants_tui::nav::Item::Channel("ops".parse().unwrap()));
    model.follow_drafts();
    model.ui.bar.focused = true;
    model.ui.bar.set_text("/notify mentions");
    assert!(matches!(model.key(ants_tui::model::Key::Enter, Utc::now()),
        Some(Action::Run(exec::Job::ChannelNotify { channel, level: ants_proto::ChannelNotify::Mentions }, _))
        if channel.as_str() == "ops"));
    model.select(ants_tui::nav::Item::Ant("dev-a".parse().unwrap()));
    model.focus = ants_tui::model::Focus::View;
    assert_eq!(model.key(ants_tui::model::Key::Char('r'), Utc::now()), None);
    assert!(matches!(model.key(ants_tui::model::Key::Char('y'), Utc::now()),
        Some(Action::Run(exec::Job::Restart { ant, now: false }, _)) if ant.as_str() == "dev-a"));
}

#[tokio::test]
async fn work_commands_store_board_and_task_changes_and_refuse_bad_writes() {
    use ants_tui::cmd::board::BoardCommand;
    let logs = ServiceLogs::default();
    let _guard = logs.capture();
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = nkeys::KeyPair::new_account();
    let service_key = nkeys::KeyPair::new_user();
    let alice = nkeys::KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-chat-work");
    let creds = dir.join("service.creds");
    std::fs::write(&creds, format!("-----BEGIN NATS USER JWT-----\n{}\n------END NATS USER JWT------\n\n-----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n", jwt(&account, &service_key, "server", true), service_key.seed().unwrap())).unwrap();
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    fixture(&js, &account, &nkeys::KeyPair::new_user(), &nkeys::XKey::new()).await;
    let identities = work_directory(&js).await;
    let reserved = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reserved.local_addr().unwrap();
    drop(reserved);
    let config = ants_server::Config::parse(&format!(
        "[server]\nlisten = \"{address}\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        account.public_key(),
        dir.display(),
        nats.url,
        creds.display()
    ))
    .unwrap();
    let service = ants_server::Service::new(config).unwrap();
    let server = tokio::spawn(async move { service.run().await.unwrap() });
    let url = format!("http://{address}");
    let api = HttpApi::new(&url).unwrap().with_device(jwt(&account, &alice, "alice", false), alice);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if tokio::net::TcpStream::connect(address).await.is_ok() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let base = account.public_key();
    let human: ants_proto::UserId = "alice".parse().unwrap();
    let ant: ants_proto::UserId = "dev".parse().unwrap();
    check_shared_settings(&api, &base, &ant, &identities).await;
    let board = "work".parse().unwrap();
    let job = exec::Job::Board(BoardCommand::Create {
        prefix: board,
        title: "Work".into(),
        team: "dev".parse().unwrap(),
        owner: None,
        description: None,
        reviews: Vec::new(),
        channel: None,
    });
    let update = command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    assert!(matches!(update, Update::Outcome { result: Ok(_), .. }));
    let stored: ants_proto::Board = get(&api, &base, "boards/work").await.unwrap();
    assert_eq!(stored.title, "Work");
    Box::pin(work_board_commands(&js, &api, &base, &human)).await;
    work_board_refusal(&api, &base, &human, stored.prefix.clone()).await;
    let task = Box::pin(work_task_commands(api.clone(), base.clone(), human.clone(), stored.prefix.clone())).await;
    Box::pin(work_milestone_commands(&js, &api, &base, &human, stored.prefix.clone(), task.clone())).await;
    Box::pin(work_task_result_writes(&api, &base, &human, &stored.prefix, &task)).await;
    Box::pin(work_task_input_and_accept(&api, &base, &human, &account, &url, &stored.prefix)).await;
    let list = exec::Job::Milestone(ants_tui::cmd::milestone::MilestoneCommand::List {
        board: None,
        phase: None,
        all: false,
        after: None,
        limit: None,
    });
    assert!(
        command(
            api.clone(),
            base.clone(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(list, String::new()) }
        )
        .await
        .is_ok()
    );
    work_save_trail(&js, &human).await;
    Box::pin(work_trail_commands(&js, &nats.url, &api, &base, &human)).await;
    server.abort();
    ants_test_support::remove_scratch(&dir);
}

async fn work_directory(js: &async_nats::jetstream::Context) -> async_nats::jetstream::kv::Store {
    let teams = js.get_key_value(ants_proto::TEAMS_BUCKET).await.unwrap();
    let team = ants_proto::Team::unled("dev".parse().unwrap(), "alice".parse().unwrap());
    teams
        .put(
            ants_proto::TEAM_DIRECTORY_KEY,
            serde_json::to_vec(&ants_proto::TeamDirectory { teams: vec![team] }).unwrap().into(),
        )
        .await
        .unwrap();
    let colony = js.get_key_value(ants_proto::COLONY_BUCKET).await.unwrap();
    colony.put("dev", serde_json::to_vec(&ants_test_support::colony_entry("dev", "m1")).unwrap().into()).await.unwrap();
    let identities = js.get_key_value(ants_proto::IDENTITIES_BUCKET).await.unwrap();
    identities.put("dev", serde_json::to_vec(&serde_json::json!({})).unwrap().into()).await.unwrap();
    identities
}

async fn check_shared_settings(api: &HttpApi, base: &str, ant: &UserId, identities: &async_nats::jetstream::kv::Store) {
    assert!(get::<ants_proto::api::AntSharedSettings>(api, base, "ants/dev/settings").await.unwrap().record.is_none());
    let shared = ants_proto::SharedSettings::new(ant.clone(), serde_json::Map::new(), "m1".parse().unwrap(), None);
    identities.put(shared.key(), serde_json::to_vec(&shared).unwrap().into()).await.unwrap();
    let unverified = get::<ants_proto::api::AntSharedSettings>(api, base, "ants/dev/settings").await.unwrap();
    assert_eq!(unverified.record, Some(shared));
    assert!(unverified.unverified.is_some());
    let reading = settings_read(api, base, None, ant, false).await.unwrap();
    assert!(matches!(reading.shared.as_deref(), Some(ants_tui::settings::SharedRecord::Unverified(_, _))));
}

async fn work_save_trail(js: &async_nats::jetstream::Context, human: &UserId) {
    let trails = js.get_key_value(ants_proto::TRAILS_BUCKET).await.unwrap();
    let trail = ants_proto::SavedTrail {
        name: "work-trail".parse().unwrap(),
        description: "work trail".into(),
        phases: Vec::new(),
        places: vec![ants_proto::TrailPlace::default()],
        script: "meta = {}".into(),
        saved_by: ants_proto::Saver::Human { user: human.clone() },
        saved_from: None,
        saved_at: Utc::now(),
    };
    trails.put(trail.key(), serde_json::to_vec(&trail).unwrap().into()).await.unwrap();
}

async fn work_job(api: &HttpApi, base: &str, human: &UserId, job: exec::Job) -> anyhow::Result<exec::Done> {
    let update = command(
        api.clone(),
        base.to_owned(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await?;
    let Update::Outcome {
        detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))), ..
    } = update
    else {
        panic!("missing work outcome");
    };
    outcome.result
}

fn work_create_args(board: &ants_proto::BoardPrefix, title: &str) -> ants_tui::cmd::task::CreateArgs {
    ants_tui::cmd::task::CreateArgs {
        title: title.into(),
        board: Some(board.clone()),
        parent: None,
        body: None,
        acceptance: None,
        kind: ants_proto::TaskKind::Task,
        priority: 2,
        area: None,
        assign: None,
        blocked_by: vec![],
        discovered_from: None,
        related: vec![],
        defer_until: None,
        no_trail: false,
        recoverable: false,
        milestone: None,
    }
}

async fn work_task_result_writes(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    board: &ants_proto::BoardPrefix,
    task: &ants_proto::TaskId,
) {
    use ants_tui::cmd::task::TaskCommand;
    let args = work_create_args(board, "Result target");
    let created = work_job(api, base, human, exec::Job::Task(TaskCommand::Create(Box::new(args)))).await.unwrap();
    assert!(created.line.starts_with("created work-"), "{created:?}");
    let target: ants_proto::TaskId = created.line.split_whitespace().nth(1).unwrap().parse().unwrap();
    let pr = "https://example.test/work/1";
    let link = ants_proto::TaskOp::Change {
        task: task.clone(),
        change: ants_proto::TaskChange::Linked {
            link: ants_proto::Link::PullRequest { url: pr.into(), number: Some(1), merged: None },
        },
    };
    let request = ants_proto::TaskRequest::new(&ants_proto::Requester::Human(human.clone()), link);
    let existing: ants_proto::Task = get(api, base, &format!("tasks/{task}")).await.unwrap();
    if !existing.links.iter().any(|link| matches!(link, ants_proto::Link::PullRequest { url, .. } if url == pr)) {
        assert!(matches!(
            crate::remote::client(api, base, human).ask_task(&request).await.unwrap(),
            Some(ants_proto::TaskOutcome::Applied { .. })
        ));
    }
    let link = ants_proto::TaskOp::Change {
        task: target.clone(),
        change: ants_proto::TaskChange::Linked {
            link: ants_proto::Link::PullRequest { url: pr.into(), number: Some(1), merged: None },
        },
    };
    let request = ants_proto::TaskRequest::new(&ants_proto::Requester::Human(human.clone()), link);
    assert!(matches!(
        crate::remote::client(api, base, human).ask_task(&request).await.unwrap(),
        Some(ants_proto::TaskOutcome::Applied { .. })
    ));
    work_job(
        api,
        base,
        human,
        exec::Job::Task(TaskCommand::Assign {
            id: task.clone(),
            who: Some(ants_tui::tasks::Who::Named(human.clone())),
            no_assignee: false,
            recoverable: false,
        }),
    )
    .await
    .unwrap();
    work_job(
        api,
        base,
        human,
        exec::Job::Task(TaskCommand::Assign {
            id: target.clone(),
            who: Some(ants_tui::tasks::Who::Named(human.clone())),
            no_assignee: false,
            recoverable: false,
        }),
    )
    .await
    .unwrap();
    for (job, field) in [
        (TaskCommand::Handoff { id: task.clone(), target, pr: Some(pr.into()) }, "handoff"),
        (
            TaskCommand::Hold {
                id: task.clone(),
                reason: "waiting".into(),
                until: Utc::now() + chrono::Duration::hours(1),
                pr: Some(pr.into()),
            },
            "hold",
        ),
        (TaskCommand::Resume { id: task.clone(), pr: Some(pr.into()) }, "resumed"),
        (
            TaskCommand::Abandon { id: task.clone(), reason: "no longer needed".into(), pr: Some(pr.into()) },
            "abandoned",
        ),
    ] {
        let outcome = work_job(api, base, human, exec::Job::Task(job)).await.unwrap();
        assert!(outcome.page.is_none(), "{outcome:?}");
        let stored: ants_proto::Task = get(api, base, &format!("tasks/{task}")).await.unwrap();
        let result = stored.result_responsibility.unwrap();
        assert_eq!(result.url, pr);
        match field {
            "handoff" => assert!(result.handoff.is_some()),
            "hold" => assert_eq!(result.hold.unwrap().reason, "waiting"),
            "resumed" => assert!(result.resumed && result.hold.is_none()),
            "abandoned" => assert_eq!(result.abandoned.as_deref(), Some("no longer needed")),
            _ => unreachable!(),
        }
    }
}

async fn work_task_input_and_accept(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    account: &nkeys::KeyPair,
    url: &str,
    board: &ants_proto::BoardPrefix,
) {
    use ants_tui::cmd::task::TaskCommand;
    let args = work_create_args(board, "Input");
    let created = work_job(api, base, human, exec::Job::Task(TaskCommand::Create(Box::new(args)))).await.unwrap();
    let task: ants_proto::TaskId = created.line.split_whitespace().nth(1).unwrap().parse().unwrap();
    let ant: UserId = "dev".parse().unwrap();
    work_job(
        api,
        base,
        human,
        exec::Job::Task(TaskCommand::Assign {
            id: task.clone(),
            who: Some(ants_tui::tasks::Who::Is(ants_proto::Assignee::Ant { ant: ant.clone() })),
            no_assignee: false,
            recoverable: false,
        }),
    )
    .await
    .unwrap();
    let queue: ants_proto::api::Page<ants_proto::TaskDue> = get(api, base, "queue/dev").await.unwrap();
    let due = queue.items.iter().find(|due| due.task == task).unwrap();
    let key = nkeys::KeyPair::new_user();
    let ant_api = HttpApi::new(url)
        .unwrap()
        .with_device(jwt_principal(account, &key, "dev", false, false, None, ants_proto::Role::Ant), key);
    let request = ants_proto::TaskRequest::new(
        &ants_proto::Requester::Ant(ant.clone()),
        ants_proto::TaskOp::Change {
            task: task.clone(),
            change: ants_proto::TaskChange::AttemptStarted {
                ant: ant.clone(),
                thread: ThreadId::generate(),
                machine: "mac".parse().unwrap(),
                trails: ants_proto::AttemptTrails::Required,
                channel: None,
                focus_seq: Some(due.focus_seq),
            },
        },
    );
    let started = crate::remote::client(&ant_api, base, &ant).ask_task(&request).await.unwrap();
    let Some(ants_proto::TaskOutcome::Applied { last, .. }) = started else {
        panic!("{started:?}");
    };
    let mut request = ants_proto::TaskRequest::new(
        &ants_proto::Requester::Ant(ant.clone()),
        ants_proto::TaskOp::Change {
            task: task.clone(),
            change: ants_proto::TaskChange::WaitSet {
                wait: ants_proto::WaitSpec {
                    kind: ants_proto::WaitKind::Input,
                    on: Some(human.to_string()),
                    deadline: Utc::now() + chrono::Duration::hours(1),
                    review_target: None,
                },
            },
        },
    );
    request.fence = Some(last);
    let waiting = crate::remote::client(&ant_api, base, &ant).ask_task(&request).await.unwrap();
    let Some(ants_proto::TaskOutcome::Applied { .. }) = waiting else {
        panic!("{waiting:?}");
    };
    let done = work_job(
        api,
        base,
        human,
        exec::Job::Task(TaskCommand::SupplyInput {
            id: task.clone(),
            input: "stored input".into(),
            wait_revision: None,
        }),
    )
    .await
    .unwrap();
    assert!(done.page.is_none());
    let stored: ants_proto::Task = get(api, base, &format!("tasks/{task}")).await.unwrap();
    assert_eq!(stored.wait.unwrap().fired.unwrap().output.as_deref(), Some("stored input"));
    let mut draft = ants_proto::TaskDraft::new("Triage", 2);
    draft.untrusted = true;
    let request = ants_proto::TaskRequest::new(
        &ants_proto::Requester::Human(human.clone()),
        ants_proto::TaskOp::Create { board: board.clone(), draft, parent: None },
    );
    let Some(ants_proto::TaskOutcome::Applied { task, .. }) =
        crate::remote::client(api, base, human).ask_task(&request).await.unwrap()
    else {
        panic!("not triaged");
    };
    work_job(api, base, human, exec::Job::Task(TaskCommand::Accept { id: task.clone() })).await.unwrap();
    let stored: ants_proto::Task = get(api, base, &format!("tasks/{task}")).await.unwrap();
    assert!(!stored.in_triage());
}

async fn work_board_commands(js: &async_nats::jetstream::Context, api: &HttpApi, base: &str, human: &UserId) {
    use ants_tui::cmd::board::BoardCommand;
    let (api, base, human) = (api.clone(), base.to_owned(), human.clone());
    let stored: ants_proto::Board = get(&api, &base, "boards/work").await.unwrap();
    let show = exec::Job::Board(BoardCommand::Show { prefix: stored.prefix.clone(), json: false, follow: true });
    let update = command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(show, String::new()) },
    )
    .await
    .unwrap();
    let Update::Outcome {
        detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))), ..
    } = update
    else {
        panic!("missing board outcome");
    };
    let done = outcome.result.unwrap();
    assert!(
        done.page.as_deref().is_some_and(|page| page.contains("team dev") && page.contains("owner alice")),
        "{done:?}"
    );
    assert!(done.warnings.iter().any(|warning| warning.contains("review evidence unavailable")), "{done:?}");
    js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: ants_proto::FORGE_CURSORS_BUCKET.into(),
        ..Default::default()
    })
    .await
    .unwrap();
    let show = exec::Job::Board(BoardCommand::Show { prefix: stored.prefix.clone(), json: false, follow: true });
    let update = command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(show, String::new()) },
    )
    .await
    .unwrap();
    let Update::Outcome {
        detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))), ..
    } = update
    else {
        panic!("missing board outcome");
    };
    let done = outcome.result.unwrap();
    assert!(!done.warnings.iter().any(|warning| warning.contains("open questions unavailable")), "{done:?}");
    assert!(done.page.as_deref().is_some_and(|page| page.contains("blockers: none")), "{done:?}");
    let pause = exec::Job::Board(BoardCommand::Pause { prefix: stored.prefix.clone() });
    command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(pause, String::new()) },
    )
    .await
    .unwrap();
    let stored: ants_proto::Board = get(&api, &base, "boards/work").await.unwrap();
    assert!(stored.paused.is_some());
    let set = exec::Job::Board(BoardCommand::Set {
        prefix: stored.prefix.clone(),
        title: Some("Updated work".into()),
        team: None,
        owner: None,
        description: Some("stored description".into()),
        no_description: false,
        reviews: Vec::new(),
        no_reviews: false,
        channel: None,
        no_channel: false,
    });
    command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(set, String::new()) },
    )
    .await
    .unwrap();
    let stored: ants_proto::Board = get(&api, &base, "boards/work").await.unwrap();
    assert_eq!(stored.title, "Updated work");
    assert_eq!(stored.description.as_deref(), Some("stored description"));
    let resume = exec::Job::Board(BoardCommand::Resume { prefix: stored.prefix.clone() });
    command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(resume, String::new()) },
    )
    .await
    .unwrap();
    let stored: ants_proto::Board = get(&api, &base, "boards/work").await.unwrap();
    assert!(stored.paused.is_none());
}

async fn work_board_refusal(api: &HttpApi, base: &str, human: &UserId, prefix: ants_proto::BoardPrefix) {
    let duplicate = exec::Job::Board(ants_tui::cmd::board::BoardCommand::Create {
        prefix,
        title: "Duplicate".into(),
        team: "dev".parse().unwrap(),
        owner: None,
        description: None,
        reviews: Vec::new(),
        channel: None,
    });
    assert!(
        command(
            api.clone(),
            base.to_owned(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(duplicate, String::new()) }
        )
        .await
        .is_err()
    );
}

async fn work_trail_commands(
    js: &async_nats::jetstream::Context,
    nats: &str,
    api: &HttpApi,
    base: &str,
    human: &UserId,
) {
    use ants_tui::trail::Job;
    for job in [
        Job::List,
        Job::Runs,
        Job::Map(ants_tui::trails::map::MapArgs::default()),
        Job::Plan {
            source: ants_tui::trail::Source::Goal("build".into()),
            conductor: Some("dev".parse().unwrap()),
            args: None,
            limits: ants_proto::TrailLimits::default(),
            thread: None,
        },
    ] {
        let plan = matches!(job, Job::Plan { .. });
        let update = command(
            api.clone(),
            base.to_owned(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(exec::Job::Trail(job), String::new()) },
        )
        .await
        .unwrap();
        let Update::Outcome {
            detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))),
            ..
        } = update
        else {
            panic!("missing trail outcome")
        };
        let done = outcome.result.unwrap();
        assert_eq!(done.planned.is_some(), plan);
    }
    let place = ants_proto::Place { trail: "work-trail".parse().unwrap(), at: None };
    let edge = ants_tui::trails::map::EdgeName { edge: "start".into(), to: Some(place.clone()), outcome: None };
    for (mark, expected) in [
        (ants_tui::trails::map::MapCommand::Pin { edge: edge.clone(), why: Some("pin".into()) }, (true, false)),
        (ants_tui::trails::map::MapCommand::Ban { edge: edge.clone(), why: Some("ban".into()) }, (false, true)),
        (ants_tui::trails::map::MapCommand::Unpin { edge }, (false, false)),
    ] {
        work_job(api, base, human, exec::Job::Trail(Job::Mark(mark))).await.unwrap();
        let map: ants_proto::api::TrailMapPage = get(api, base, "trail-map").await.unwrap();
        let edge = map.edges.iter().find(|e| e.summary.edge.from.is_none() && e.summary.edge.to == place);
        assert_eq!(edge.map_or((false, false), |e| (e.summary.pinned, e.summary.banned)), expected);
    }
    Box::pin(work_trail_effects(js, nats, api, base, human, &place)).await;
    work_trail_places(api, base, human, place).await;
}

async fn work_trail_effects(
    js: &async_nats::jetstream::Context,
    nats: &str,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    place: &ants_proto::Place,
) {
    use ants_tui::trail::Job;
    Box::pin(work_trail_tip(js, api, base, human, place)).await;
    let run = work_run(9);
    let runs = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    runs.put(run.key(), serde_json::to_vec(&run).unwrap().into()).await.unwrap();
    Box::pin(work_trail_evidence(js, api, base, human, place, &run)).await;
    work_job(
        api,
        base,
        human,
        exec::Job::Trail(Job::Credit {
            run: run.run.to_string().parse().unwrap(),
            outcome: ants_proto::RatingOutcome::Worked,
            why: Some("stored credit".into()),
        }),
    )
    .await
    .unwrap();
    let map = js.get_key_value(ants_proto::TRAIL_MAP_BUCKET).await.unwrap();
    let credit: ants_proto::MapCredit = serde_json::from_slice(
        &map.guarded_get(&ants_proto::trail_map_human_credit_key(&run.conductor, &run.run)).await.unwrap().unwrap(),
    )
    .unwrap();
    assert_eq!(credit.outcome, ants_proto::RatingOutcome::Worked);
    assert_eq!(credit.by, *human);
    let nc = async_nats::connect(nats).await.unwrap();
    let mut requests =
        ants_daemon::bus::relayed::subscribe(&nc, ants_proto::subject::trail(&run.conductor)).await.unwrap();
    nc.flush().await.unwrap();
    let responder = tokio::spawn(async move {
        for _ in 0..3 {
            let message = requests.next().await.unwrap();
            let request: ants_proto::TrailRequest = serde_json::from_slice(&message.payload).unwrap();
            let outcome = match &request.action {
                ants_proto::TrailAction::Start { trail, .. } => {
                    assert!(matches!(trail, ants_proto::TrailSource::Saved(name) if name.as_str() == "work-trail"));
                    ants_proto::TrailOutcome::Started { run: request.id.to_string().parse().unwrap() }
                }
                ants_proto::TrailAction::Stop { run } => {
                    ants_proto::TrailOutcome::Stopped { run: run.clone(), waiting: vec![] }
                }
                ants_proto::TrailAction::Resume { run, limits } => {
                    assert_eq!(limits.as_ref().unwrap().steps, 75);
                    ants_proto::TrailOutcome::Resumed { run: run.clone() }
                }
                _ => panic!("unexpected trail action"),
            };
            nc.publish(request.reply_subject(), serde_json::to_vec(&request.answer(outcome)).unwrap().into())
                .await
                .unwrap();
            nc.flush().await.unwrap();
        }
    });
    let start = ants_tui::trails::start::Start {
        source: ants_proto::TrailSource::Saved(place.trail.clone()),
        args: serde_json::Value::Null,
        conductor: run.conductor.clone(),
        thread: ThreadId::generate(),
        limits: ants_proto::TrailLimits::default(),
    };
    let started = work_job(api, base, human, exec::Job::Trail(Job::Start(Box::new(start)))).await.unwrap();
    assert!(started.line.starts_with("started run"), "{started:?}");
    let stopped =
        work_job(api, base, human, exec::Job::Trail(Job::Stop(run.run.to_string().parse().unwrap()))).await.unwrap();
    assert!(stopped.line.contains("stopped"), "{stopped:?}");
    let resumed = work_job(
        api,
        base,
        human,
        exec::Job::Trail(Job::Resume {
            run: run.run.to_string().parse().unwrap(),
            limits: ants_tui::trails::LimitArgs { steps: Some(75), ..Default::default() },
        }),
    )
    .await
    .unwrap();
    assert!(resumed.line.contains("resumed"), "{resumed:?}");
    assert!(resumed.line.contains("75 steps"), "{resumed:?}");
    tokio::time::timeout(Duration::from_secs(5), responder).await.unwrap().unwrap();
}

async fn work_trail_evidence(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    place: &ants_proto::Place,
    run: &ants_proto::TrailRun,
) {
    use ants_tui::trail::Job;
    let runs = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let mut held_run = run.clone();
    held_run.navigation = Some(ants_proto::Navigation {
        kind: ants_proto::NavigationKind::Request,
        navigator: run.conductor.clone(),
        leg: 0,
        call: Some(2),
        since: Utc::now(),
        woken: true,
        detour: None,
    });
    runs.put(held_run.key(), serde_json::to_vec(&held_run).unwrap().into()).await.unwrap();
    let pending_thread = work_trail_evidence_calls(js, run).await;
    work_trail_evidence_spend(js, run, pending_thread).await;
    let rating = ants_proto::TrailRating {
        trail: place.trail.clone(),
        conductor: run.conductor.clone(),
        run: run.run.clone(),
        outcome: ants_proto::RatingOutcome::Worked,
        task: "stored task".into(),
        why: "stored rating".into(),
        script: ants_proto::script_sha256("meta = {}"),
        untrusted: false,
        at: Utc::now(),
    };
    let ratings = js.get_key_value(ants_proto::TRAIL_RATINGS_BUCKET).await.unwrap();
    ratings.put(rating.key(), serde_json::to_vec(&rating).unwrap().into()).await.unwrap();
    let shown = work_job(api, base, human, exec::Job::Trail(Job::Show(ants_tui::trails::Shown::Run(run.run.clone()))))
        .await
        .unwrap();
    let page = shown.page.as_deref().unwrap();
    for evidence in [
        "stored journal prompt",
        "stored journal answer",
        "stored pending prompt",
        "waiting on a human it asked",
        "stored queued prompt",
        "child runs:",
        "call 4",
        "stored rating",
        "work-trail@held",
        "stored route reason",
        "170 tokens, cost 0.00 (dev 150 tokens, cost 0.00; dev-other 20 tokens, cost 0.00)",
        "counted no spend, as a harness reporting none: dev-no-spend",
    ] {
        assert!(page.contains(evidence), "{page}");
    }
    assert!(!page.contains("opaque state"), "{page}");
    assert!(shown.warnings.is_empty(), "{shown:?}");
    Box::pin(work_trail_map_evidence(js, api, base, human, place, run)).await;
}

async fn work_trail_evidence_calls(js: &async_nats::jetstream::Context, run: &ants_proto::TrailRun) -> ThreadId {
    let runs = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let entry = ants_proto::JournalEntry {
        call: 1,
        function: ants_proto::TrailFunction::Agent,
        args: serde_json::json!({"prompt": "stored journal prompt"}),
        answer: ants_proto::CallAnswer::Ok(serde_json::json!("stored journal answer")),
    };
    runs.put(
        ants_proto::trail_call_key(&run.conductor, &run.run, entry.call),
        serde_json::to_vec(&entry).unwrap().into(),
    )
    .await
    .unwrap();
    let pending_thread = ThreadId::generate();
    let session = ants_proto::TrailSession {
        session: "opaque state".into(),
        dump: None,
        pending: vec![ants_proto::PendingCall {
            call: 2,
            function: ants_proto::TrailFunction::Agent,
            args: serde_json::json!({"prompt": "stored pending prompt"}),
            to: "dev".parse().unwrap(),
            thread: pending_thread.clone(),
            message: Uuid::new_v4(),
            sent_at: Utc::now(),
            sent: true,
            turn_budget: 3,
            retries: 0,
            asked: true,
            phase: None,
        }],
        queued: vec![ants_proto::QueuedCall {
            call: 3,
            function: ants_proto::TrailFunction::Agent,
            args: serde_json::json!({"prompt": "stored queued prompt"}),
            phase: None,
        }],
        anew: vec![],
        changes: vec![ants_proto::HeldChange {
            call: 2,
            by: "dev".parse().unwrap(),
            thread: pending_thread.clone(),
            change: ants_proto::RouteChange {
                kind: ants_proto::ChangeKind::Switch,
                trail: Some("work-trail".parse().unwrap()),
                at: Some("held".into()),
                state: None,
                return_at: None,
                reason: "stored route reason".into(),
                run: None,
            },
            answer: None,
        }],
    };
    runs.put(ants_proto::trail_session_key(&run.conductor, &run.run), serde_json::to_vec(&session).unwrap().into())
        .await
        .unwrap();
    pending_thread
}

async fn work_trail_evidence_spend(
    js: &async_nats::jetstream::Context,
    run: &ants_proto::TrailRun,
    pending_thread: ThreadId,
) {
    let runs = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let marker = |call, to: &str| ants_proto::TrailStepThread {
        run: run.run.clone(),
        call,
        to: to.parse().unwrap(),
        run_thread: run.thread.clone(),
        label: None,
        phase: None,
    };
    let (first, second, third) = (ThreadId::generate(), pending_thread, ThreadId::generate());
    for (thread, call, to) in [(&first, 1, "dev"), (&second, 2, "dev"), (&third, 3, "dev-no-spend")] {
        runs.put(
            ants_proto::trail_thread_step_key(&run.conductor, &run.thread, thread),
            serde_json::to_vec(&marker(call, to)).unwrap().into(),
        )
        .await
        .unwrap();
    }
    let kv = ants_daemon::records::direct_kv::DirectKv::whole(js, None, ants_proto::SESSIONS_BUCKET).await.unwrap();
    let today = Utc::now().format("%Y-%m-%d").to_string();
    for (ant, thread, tokens) in [("dev", &first, 100), ("dev", &second, 50), ("dev-other", &first, 20)] {
        let ledger = ants_daemon::limits::caps::Ledger::kv(kv.clone(), ant.parse().unwrap(), Default::default());
        ledger.record_on(thread, &ants_daemon::harness::Spend::Tokens(tokens), &today).await.unwrap();
        if ant == "dev" && thread == &second {
            ledger.reset(thread).await.unwrap();
            assert_eq!(
                ants_daemon::limits::caps::thread_spent(&kv, &ant.parse().unwrap(), thread)
                    .await
                    .unwrap()
                    .unwrap()
                    .tokens,
                0
            );
            assert_eq!(ledger.thread_total(thread).await.unwrap().tokens, tokens);
        }
    }
    let mut child = work_run(10);
    child.parent = Some(ants_proto::TrailParent { run: run.run.clone(), call: 4, origin_thread: run.thread.clone() });
    runs.put(child.key(), serde_json::to_vec(&child).unwrap().into()).await.unwrap();
}

async fn work_trail_map_evidence(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    place: &ants_proto::Place,
    run: &ants_proto::TrailRun,
) {
    use ants_tui::trail::Job;
    let map = js.get_key_value(ants_proto::TRAIL_MAP_BUCKET).await.unwrap();
    let taken = ants_proto::MapMove::of(run, 0).unwrap();
    map.put(taken.key(), serde_json::to_vec(&taken).unwrap().into()).await.unwrap();
    let tip = ants_proto::TrailTip {
        trail: place.trail.clone(),
        id: ants_proto::TipId::generate(),
        writer: "dev".parse().unwrap(),
        text: "stored fork hint".into(),
        tip_key: Some(ants_proto::fork_tip_key(place)),
        run: run.run.clone(),
        script: ants_proto::script_sha256("meta = {}"),
        written_at: Utc::now(),
        retired: None,
    };
    let tips = js.get_key_value(ants_proto::TRAIL_TIPS_BUCKET).await.unwrap();
    tips.put(tip.key(), serde_json::to_vec(&tip).unwrap().into()).await.unwrap();
    let proposals = ants_proto::MapProposals {
        ant: "dev".parse().unwrap(),
        dream: 1,
        at: Utc::now(),
        proposals: vec![
            ants_proto::MapProposal {
                finding: "1.1".into(),
                kind: ants_proto::ProposalKind::Pave,
                places: vec![place.clone()],
                summary: "stored paving idea".into(),
                state: ants_proto::ProposalState::Open,
                reason: None,
                since: Utc::now(),
                humans: false,
            },
            ants_proto::MapProposal {
                finding: "1.2".into(),
                kind: ants_proto::ProposalKind::Pave,
                places: vec!["edgeless".parse().unwrap()],
                summary: "stored edgeless idea".into(),
                state: ants_proto::ProposalState::Open,
                reason: None,
                since: Utc::now(),
                humans: false,
            },
        ],
    };
    map.put(proposals.key(), serde_json::to_vec(&proposals).unwrap().into()).await.unwrap();
    let shown = work_job(
        api,
        base,
        human,
        exec::Job::Trail(Job::Map(ants_tui::trails::map::MapArgs {
            place: Some(ants_client::trails::map::Leaving::Place(place.clone())),
            outcome: None,
        })),
    )
    .await
    .unwrap();
    let page = shown.page.as_deref().unwrap();
    for evidence in ["work trail", "stored fork hint", "+0 ~0 !0", "stored paving idea", "open with dev"] {
        assert!(page.contains(evidence), "{page}");
    }
    assert!(shown.warnings.is_empty(), "{shown:?}");
    let whole = work_job(api, base, human, exec::Job::Trail(Job::Map(ants_tui::trails::map::MapArgs::default())))
        .await
        .unwrap();
    assert!(whole.page.as_deref().is_some_and(|page| page.contains("work-trail")), "{whole:?}");
    assert!(whole.page.as_deref().is_some_and(|page| page.contains("stored edgeless idea")), "{whole:?}");
    assert!(whole.page.as_deref().is_some_and(|page| page.contains("of removed trails: edgeless")), "{whole:?}");
    assert!(whole.warnings.is_empty(), "{whole:?}");
    Box::pin(work_trail_map_old(js, api, base, human, place, run, &proposals)).await;
    let scoped = work_job(
        api,
        base,
        human,
        exec::Job::Trail(Job::Map(ants_tui::trails::map::MapArgs { place: None, outcome: Some("fixed".into()) })),
    )
    .await
    .unwrap();
    assert!(scoped.page.as_deref().is_some_and(|page| page.contains("stored paving idea")), "{scoped:?}");
    assert!(!scoped.page.as_deref().is_some_and(|page| page.contains("stored edgeless idea")), "{scoped:?}");
    assert!(scoped.warnings.is_empty(), "{scoped:?}");
    Box::pin(work_trail_map_removed(js, api, base, human, place)).await;
}

async fn work_trail_map_old(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    place: &ants_proto::Place,
    run: &ants_proto::TrailRun,
    proposals: &ants_proto::MapProposals,
) {
    use ants_tui::trail::Job;
    let old: ants_proto::Place = "work-trail@old_step".parse().unwrap();
    let map = js.get_key_value(ants_proto::TRAIL_MAP_BUCKET).await.unwrap();
    let taken = ants_proto::MapMove::of(run, 0).unwrap();
    let mut fixed = taken.clone();
    fixed.run = work_run(12).run;
    fixed.edge = ants_proto::MapEdge { from: Some(place.clone()), outcome: Some("fixed".into()), to: place.clone() };
    map.put(fixed.key(), serde_json::to_vec(&fixed).unwrap().into()).await.unwrap();
    let mut to_old = taken;
    to_old.run = work_run(11).run;
    to_old.edge = ants_proto::MapEdge { from: Some(place.clone()), outcome: None, to: old.clone() };
    map.put(to_old.key(), serde_json::to_vec(&to_old).unwrap().into()).await.unwrap();
    let mut proposals = proposals.clone();
    for (finding, places, summary) in [
        ("1.3", vec![old.clone()], "old-only proposal"),
        ("1.4", vec![place.clone(), old.clone()], "selected and old proposal"),
    ] {
        proposals.proposals.push(ants_proto::MapProposal {
            finding: finding.into(),
            kind: ants_proto::ProposalKind::Pave,
            places,
            summary: summary.into(),
            state: ants_proto::ProposalState::Open,
            reason: None,
            since: Utc::now(),
            humans: false,
        });
    }
    map.put(proposals.key(), serde_json::to_vec(&proposals).unwrap().into()).await.unwrap();
    let invalid =
        get::<ants_proto::api::TrailMapPlace>(api, base, "trail-map/places/work-trail%40old_step").await.unwrap_err();
    assert!(invalid.to_string().contains("400"), "{invalid:#}");
    let shown = work_job(
        api,
        base,
        human,
        exec::Job::Trail(Job::Map(ants_tui::trails::map::MapArgs {
            place: Some(ants_client::trails::map::Leaving::Place(place.clone())),
            outcome: None,
        })),
    )
    .await
    .unwrap();
    let page = shown.page.as_deref().unwrap();
    assert!(page.contains("work-trail@old_step: no longer saved"), "{page}");
    assert!(page.contains("selected and old proposal"), "{page}");
    assert!(!page.contains("of removed trails: work-trail@old_step"), "{page}");
    assert!(!page.contains("unavailable"), "{page}");
    assert!(shown.warnings.is_empty(), "{shown:?}");
    let whole = work_job(api, base, human, exec::Job::Trail(Job::Map(ants_tui::trails::map::MapArgs::default())))
        .await
        .unwrap();
    let page = whole.page.as_deref().unwrap();
    assert!(page.contains("old-only proposal"), "{page}");
    assert!(!page.contains("of removed trails: work-trail@old_step"), "{page}");
    assert!(whole.warnings.is_empty(), "{whole:?}");
}

async fn work_trail_map_removed(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    place: &ants_proto::Place,
) {
    use ants_tui::trail::Job;
    let trails = js.get_key_value(ants_proto::TRAILS_BUCKET).await.unwrap();
    trails.delete(place.trail.as_str()).await.unwrap();
    let removed = work_job(
        api,
        base,
        human,
        exec::Job::Trail(Job::Map(ants_tui::trails::map::MapArgs {
            place: Some(ants_client::trails::map::Leaving::Place(place.clone())),
            outcome: None,
        })),
    )
    .await
    .unwrap();
    let page = removed.page.as_deref().unwrap();
    assert!(page.contains("stored paving idea"), "{page}");
    assert!(page.contains("of removed trails: work-trail"), "{page}");
    assert!(!page.contains("work trail"), "{page}");
    assert!(removed.warnings.is_empty(), "{removed:?}");
    work_save_trail(js, human).await;
}

async fn work_trail_tip(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    place: &ants_proto::Place,
) {
    use ants_tui::trail::Job;
    let tip = ants_proto::TrailTip {
        trail: place.trail.clone(),
        id: ants_proto::TipId::generate(),
        writer: "dev".parse().unwrap(),
        text: "stored tip".into(),
        tip_key: None,
        run: work_run(1).run,
        script: "a".repeat(64),
        written_at: Utc::now(),
        retired: None,
    };
    let tips = js.get_key_value(ants_proto::TRAIL_TIPS_BUCKET).await.unwrap();
    tips.put(tip.key(), serde_json::to_vec(&tip).unwrap().into()).await.unwrap();
    work_job(
        api,
        base,
        human,
        exec::Job::Trail(Job::Tips(ants_tui::trails::TipsArgs {
            name: place.trail.clone(),
            key: None,
            all: false,
            retire: Some(tip.id.clone()),
            writer: Some(tip.writer.clone()),
        })),
    )
    .await
    .unwrap();
    let stored = tips.guarded_get(&tip.retired_key()).await.unwrap().unwrap();
    let retired: ants_proto::TipRetired = serde_json::from_slice(&stored).unwrap();
    assert_eq!(retired.by, Some(human.clone()));
}

async fn work_trail_places(api: &HttpApi, base: &str, human: &UserId, place: ants_proto::Place) {
    use ants_tui::trail::Job;
    for (job, retired) in [
        (
            Job::Place(ants_tui::trails::map::PlaceCommand::Retire {
                place: place.clone(),
                why: Some("stored retirement".into()),
            }),
            true,
        ),
        (Job::Place(ants_tui::trails::map::PlaceCommand::Restore { place: place.clone() }), false),
    ] {
        command(
            api.clone(),
            base.to_owned(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(exec::Job::Trail(job), String::new()) },
        )
        .await
        .unwrap();
        let map: ants_proto::api::TrailMapPage = get(api, base, "trail-map").await.unwrap();
        assert_eq!(map.retired.iter().any(|item| item.place == place), retired);
    }
    let job = Job::Place(ants_tui::trails::map::PlaceCommand::Restore { place });
    assert!(
        command(
            api.clone(),
            base.to_owned(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(exec::Job::Trail(job), String::new()) },
        )
        .await
        .is_err()
    );
    let missing = "00000000-0000-0000-0000-000000000000".parse().unwrap();
    let job = Job::Stop(missing);
    assert!(
        command(
            api.clone(),
            base.to_owned(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(exec::Job::Trail(job), String::new()) }
        )
        .await
        .is_err()
    );
}

async fn work_milestone_commands(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    board: ants_proto::BoardPrefix,
    task: ants_proto::TaskId,
) {
    use ants_tui::cmd::milestone::MilestoneCommand;
    let job = exec::Job::Milestone(MilestoneCommand::Create {
        name: "Release".into(),
        board,
        release_version: Some("1.0".into()),
        owner: None,
    });
    let update = command(
        api.clone(),
        base.to_owned(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    let Update::Outcome {
        detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))), ..
    } = update
    else {
        panic!("missing milestone outcome")
    };
    let done = outcome.result.unwrap();
    assert!(done.page.is_none(), "{done:?}");
    let id = done.line.split_whitespace().nth(1).unwrap().to_owned();
    let snapshot: ants_proto::MilestoneSnapshot = get(api, base, &format!("milestones/{id}")).await.unwrap();
    assert_eq!(snapshot.milestone.summary.name, "Release");
    let milestone: ants_proto::MilestoneId = id.parse().unwrap();
    for (job, blocker) in [
        (
            MilestoneCommand::ScopeAdd {
                milestone: milestone.clone(),
                tasks: vec![task.clone()],
                blocker: true,
                reason: None,
            },
            true,
        ),
        (
            MilestoneCommand::Blocker {
                milestone: milestone.clone(),
                task: task.clone(),
                unset: true,
                reason: "stored change".into(),
            },
            false,
        ),
    ] {
        command(
            api.clone(),
            base.to_owned(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(exec::Job::Milestone(job), String::new()) },
        )
        .await
        .unwrap();
        let snapshot: ants_proto::MilestoneSnapshot = get(api, base, &format!("milestones/{id}")).await.unwrap();
        let scoped = snapshot.boards.iter().flat_map(|board| &board.tasks).find(|row| row.id == task).unwrap();
        assert_eq!(scoped.is_blocker, blocker);
    }
    let job = exec::Job::Milestone(MilestoneCommand::Activate {
        milestone: milestone.clone(),
        reason: Some("stored activation".into()),
    });
    command(
        api.clone(),
        base.to_owned(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    let snapshot: ants_proto::MilestoneSnapshot = get(api, base, &format!("milestones/{id}")).await.unwrap();
    assert_eq!(snapshot.milestone.summary.phase, ants_proto::MilestonePhase::Active);
    work_milestone_focus_and_refusal(api, base, human, &milestone).await;
    Box::pin(work_milestone_writes(js, api, base, human, &milestone, &task)).await;
    let snapshot: ants_proto::MilestoneSnapshot = get(api, base, &format!("milestones/{id}")).await.unwrap();
    let mut host = HttpHost::new(api.clone(), base.to_owned(), human.clone());
    host.watch(&[Wanted::new(Part::Views, Opening(1))]);
    host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("milestones").unwrap(),
        kind: EntityKind::Milestone,
        key: id,
        rev: 1,
        op: ChangeOp::Put,
        body: Some(serde_json::to_value(snapshot).unwrap()),
    }));
    assert!(matches!(
        host.ready.pop_front(),
        Some(Update::Read { part: Part::Views, value: Read::Value(HostEvent::Viewed(_)), .. })
    ));
}

async fn work_milestone_writes(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    human: &UserId,
    milestone: &ants_proto::MilestoneId,
    task: &ants_proto::TaskId,
) {
    use ants_tui::cmd::milestone::{CandidateCommand, ExceptionCommand, MilestoneCommand as C, TargetCommand};
    let board: ants_proto::BoardPrefix = "extra".parse().unwrap();
    work_milestone_board(api, base, human, &board).await;
    let work: ants_proto::BoardPrefix = "work".parse().unwrap();
    let commit = "a".repeat(40);
    let tip_time = Utc::now();
    let pr = "https://example.test/work/1";
    Box::pin(work_milestone_removal(api, base, human, milestone, task, &work, pr)).await;
    for command in [
        C::Invite { milestone: milestone.clone(), board: board.clone() },
        C::Decline { milestone: milestone.clone(), board: board.clone(), reason: Some("not yet".into()) },
        C::Invite { milestone: milestone.clone(), board: board.clone() },
        C::Accept {
            milestone: milestone.clone(),
            board: board.clone(),
            release_version: None,
            owner: None,
            reason: None,
        },
        C::Leave {
            milestone: milestone.clone(),
            board: board.clone(),
            reason: "leave".into(),
            terms: Default::default(),
        },
        C::Target(TargetCommand::Set {
            milestone: milestone.clone(),
            board: work.clone(),
            repo: "https://example.test/work".into(),
            branch: "main".into(),
            tip: Some(commit.clone()),
            tip_as_of: None,
        }),
        C::Target(TargetCommand::Tip {
            milestone: milestone.clone(),
            board: work.clone(),
            sha: "b".repeat(40),
            as_of: Some(tip_time),
        }),
        C::AttestContainment(Box::new(ants_tui::cmd::milestone::AttestArgs {
            milestone: milestone.clone(),
            task: task.clone(),
            pr: pr.into(),
            landing_commit: "d".repeat(40),
            candidate: None,
            repo: Some("https://example.test/work".into()),
            branch: Some("main".into()),
            tip: Some("b".repeat(40)),
            tip_as_of: Some(tip_time),
            observed_at: None,
            note: Some("stored containment".into()),
        })),
        C::Freeze { milestone: milestone.clone(), reason: "freeze".into() },
        C::Exception(ExceptionCommand::Grant {
            milestone: milestone.clone(),
            task: task.clone(),
            reason: "grant".into(),
        }),
        C::Exception(ExceptionCommand::Revoke {
            milestone: milestone.clone(),
            task: task.clone(),
            reason: "revoke".into(),
        }),
        C::Candidate(CandidateCommand::Record {
            milestone: milestone.clone(),
            board: work.clone(),
            version: "1.0".into(),
            commit: commit.clone(),
        }),
        C::Candidate(CandidateCommand::Verify {
            milestone: milestone.clone(),
            board: work.clone(),
            version: "1.0".into(),
            commit: commit.clone(),
            tasks: vec![task.clone()],
            observed_at: None,
            note: None,
        }),
        C::Candidate(CandidateCommand::SignOff {
            milestone: milestone.clone(),
            board: work.clone(),
            version: "1.0".into(),
            commit: commit.clone(),
            reason: None,
        }),
    ] {
        let stage = command.name();
        let done = work_job(api, base, human, exec::Job::Milestone(command))
            .await
            .unwrap_or_else(|e| panic!("{stage}: {e:#}"));
        assert!(done.page.is_none(), "{stage}: {done:?}");
        work_milestone_stage(js, api, base, milestone, task, &board, &stage).await;
    }
    work_milestone_complete(api, base, human, milestone, task, &work, &commit).await;
}

async fn work_milestone_board(api: &HttpApi, base: &str, human: &UserId, board: &ants_proto::BoardPrefix) {
    work_job(
        api,
        base,
        human,
        exec::Job::Board(ants_tui::cmd::board::BoardCommand::Create {
            prefix: board.clone(),
            title: "Extra".into(),
            team: "dev".parse().unwrap(),
            owner: None,
            description: None,
            reviews: vec![],
            channel: None,
        }),
    )
    .await
    .unwrap();
}

async fn work_milestone_removal(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    milestone: &ants_proto::MilestoneId,
    task: &ants_proto::TaskId,
    work: &ants_proto::BoardPrefix,
    pr: &str,
) {
    use ants_tui::cmd::milestone::MilestoneCommand as C;
    let request = ants_proto::TaskRequest::new(
        &ants_proto::Requester::Human(human.clone()),
        ants_proto::TaskOp::Change {
            task: task.clone(),
            change: ants_proto::TaskChange::Linked {
                link: ants_proto::Link::PullRequest { url: pr.into(), number: Some(1), merged: None },
            },
        },
    );
    assert!(matches!(
        crate::remote::client(api, base, human).ask_task(&request).await.unwrap(),
        Some(ants_proto::TaskOutcome::Applied { .. })
    ));
    let mut args = work_create_args(work, "Remove");
    args.milestone = Some(milestone.clone());
    let created = work_job(api, base, human, exec::Job::Task(ants_tui::cmd::task::TaskCommand::Create(Box::new(args))))
        .await
        .unwrap();
    let removable: ants_proto::TaskId = created.line.split_whitespace().nth(1).unwrap().parse().unwrap();
    let removed_pr = "https://example.test/work/2";
    let request = ants_proto::TaskRequest::new(
        &ants_proto::Requester::Human(human.clone()),
        ants_proto::TaskOp::Change {
            task: removable.clone(),
            change: ants_proto::TaskChange::Linked {
                link: ants_proto::Link::PullRequest { url: removed_pr.into(), number: Some(2), merged: None },
            },
        },
    );
    assert!(matches!(
        crate::remote::client(api, base, human).ask_task(&request).await.unwrap(),
        Some(ants_proto::TaskOutcome::Applied { .. })
    ));
    let preview = crate::remote::client(api, base, human)
        .read_tasks(ants_proto::TaskReadOp::RemovalPreview {
            milestone: milestone.clone(),
            tasks: vec![removable.clone()],
            request_exclusion: true,
        })
        .await
        .unwrap();
    let ants_proto::TaskReadOutcome::RemovalPreview(preview) = preview else {
        panic!("missing removal preview");
    };
    let remove = C::Remove(Box::new(ants_tui::cmd::milestone::RemoveArgs {
        milestone: milestone.clone(),
        tasks: vec![removable.clone()],
        preview: false,
        reason: Some("remove".into()),
        terms: ants_tui::cmd::milestone::RemovalArgs {
            preview_digest: Some(preview.preview_digest),
            request_exclusion: true,
            ..Default::default()
        },
    }));
    work_job(api, base, human, exec::Job::Milestone(remove)).await.unwrap();
    let snapshot: ants_proto::MilestoneSnapshot = get(api, base, &format!("milestones/{milestone}")).await.unwrap();
    assert!(snapshot.boards.iter().flat_map(|b| &b.removal_records).any(|record| record.task == removable));
    let resolve = C::ResolveDisarm(Box::new(ants_tui::cmd::milestone::ResolveDisarmArgs {
        milestone: milestone.clone(),
        task: removable.clone(),
        pr: removed_pr.into(),
        observed_head: None,
        observed_at: None,
        accept_risk: true,
        reason: "stored risk".into(),
        removal_seq: None,
    }));
    work_job(api, base, human, exec::Job::Milestone(resolve)).await.unwrap();
    let snapshot: ants_proto::MilestoneSnapshot = get(api, base, &format!("milestones/{milestone}")).await.unwrap();
    let watched =
        &snapshot.boards.iter().flat_map(|b| &b.removal_exposures).find(|e| e.task == removable).unwrap().watched_prs
            [removed_pr];
    assert!(
        matches!(&watched.disarm, Some(ants_proto::DisarmStatus::Resolved { resolution: ants_proto::DisarmResolution::AcceptedRisk(risk) }) if risk.reason == "stored risk")
    );
    let resolve = C::ResolveLateMerge(Box::new(ants_tui::cmd::milestone::ResolveLateMergeArgs {
        milestone: milestone.clone(),
        task: removable,
        pr: removed_pr.into(),
        action: ants_proto::LateMergeAction::ScopeOnlyAck,
        reason: "no late merge".into(),
        follow_ups: vec![],
        removal_seq: None,
    }));
    let error = work_job(api, base, human, exec::Job::Milestone(resolve)).await.unwrap_err();
    assert!(error.to_string().contains("no late merge"), "{error:#}");
}

async fn work_milestone_stage(
    js: &async_nats::jetstream::Context,
    api: &HttpApi,
    base: &str,
    milestone: &ants_proto::MilestoneId,
    task: &ants_proto::TaskId,
    board: &ants_proto::BoardPrefix,
    stage: &str,
) {
    let work = task.board();
    let snapshot: ants_proto::MilestoneSnapshot = get(api, base, &format!("milestones/{milestone}")).await.unwrap();
    let state = &snapshot.milestone.summary;
    match stage.split_whitespace().next().unwrap() {
        "invite" => assert!(snapshot.boards.iter().any(|b| b.summary.board == *board)),
        "decline" => {
            assert!(snapshot.boards.iter().any(|b| b.summary.board == *board
                && b.summary.participation == ants_proto::BoardParticipationState::Declined));
        }
        "accept" => {
            assert!(snapshot.boards.iter().any(|b| b.summary.board == *board
                && b.summary.participation == ants_proto::BoardParticipationState::Accepted));
        }
        "leave" => {
            assert!(
                snapshot.boards.iter().any(|b| b.summary.board == *board
                    && b.summary.participation == ants_proto::BoardParticipationState::Left)
            );
        }
        "target" => assert!(matches!(
            snapshot.boards.iter().find(|b| b.summary.board == work).unwrap().summary.target,
            ants_proto::EvidenceTarget::Branch { .. }
        )),
        "attest-containment" => {
            let bucket = js.get_key_value(ants_proto::TASKS_BUCKET).await.unwrap();
            let value = bucket.guarded_get(&milestone.key()).await.unwrap().unwrap();
            let record: ants_proto::MilestoneRecord = serde_json::from_slice(&value).unwrap();
            assert!(
                record
                    .milestone
                    .attestations
                    .iter()
                    .any(|a| a.task == *task && a.note.as_deref() == Some("stored containment"))
            );
        }
        "freeze" => assert_eq!(state.phase, ants_proto::MilestonePhase::FeatureFreeze),
        "exception" => assert_eq!(
            snapshot.boards.iter().flat_map(|b| &b.tasks).find(|t| t.id == *task).unwrap().freeze_exception.is_some(),
            stage.starts_with("exception grant")
        ),
        "candidate" => {
            assert!(snapshot.boards.iter().find(|b| b.summary.board == work).unwrap().summary.candidate.is_some());
        }
        _ => panic!("{stage}"),
    }
}

async fn work_milestone_complete(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    milestone: &ants_proto::MilestoneId,
    task: &ants_proto::TaskId,
    work: &ants_proto::BoardPrefix,
    commit: &str,
) {
    use ants_tui::cmd::milestone::{CandidateCommand, MilestoneCommand as C};
    let carry = C::Carryover {
        milestone: milestone.clone(),
        tasks: vec![task.clone()],
        to: None,
        backlog: true,
        reason: "carry".into(),
        approvals: vec![work.clone()],
        void_candidates: vec![(work.clone(), "1.0".into(), commit.into())],
        void_reason: None,
    };
    work_job(api, base, human, exec::Job::Milestone(carry)).await.unwrap();
    let snapshot: ants_proto::MilestoneSnapshot = get(api, base, &format!("milestones/{milestone}")).await.unwrap();
    assert!(!snapshot.boards.iter().flat_map(|b| &b.tasks).any(|row| row.id == *task));
    let replacement = "c".repeat(40);
    work_job(
        api,
        base,
        human,
        exec::Job::Milestone(C::Candidate(CandidateCommand::Record {
            milestone: milestone.clone(),
            board: work.clone(),
            version: "1.1".into(),
            commit: replacement.clone(),
        })),
    )
    .await
    .unwrap();
    work_job(
        api,
        base,
        human,
        exec::Job::Milestone(C::Candidate(CandidateCommand::Verify {
            milestone: milestone.clone(),
            board: work.clone(),
            version: "1.1".into(),
            commit: replacement.clone(),
            tasks: vec![],
            observed_at: None,
            note: None,
        })),
    )
    .await
    .unwrap();
    work_job(
        api,
        base,
        human,
        exec::Job::Milestone(C::Candidate(CandidateCommand::SignOff {
            milestone: milestone.clone(),
            board: work.clone(),
            version: "1.1".into(),
            commit: replacement,
            reason: None,
        })),
    )
    .await
    .unwrap();
    let complete = C::Complete { milestone: milestone.clone(), reason: None };
    work_job(api, base, human, exec::Job::Milestone(complete)).await.unwrap();
    let snapshot: ants_proto::MilestoneSnapshot = get(api, base, &format!("milestones/{milestone}")).await.unwrap();
    assert_eq!(snapshot.milestone.summary.phase, ants_proto::MilestonePhase::Complete);
}

async fn work_milestone_focus_and_refusal(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    milestone: &ants_proto::MilestoneId,
) {
    use ants_tui::cmd::milestone::MilestoneCommand;
    let missing = "work-missing".parse().unwrap();
    let refused = exec::Job::Milestone(MilestoneCommand::ScopeAdd {
        milestone: milestone.clone(),
        tasks: vec![missing],
        blocker: false,
        reason: None,
    });
    assert!(
        command(
            api.clone(),
            base.to_owned(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(refused, String::new()) }
        )
        .await
        .is_err()
    );
    let policy = exec::Job::Milestone(MilestoneCommand::Policy {
        board: "work".parse().unwrap(),
        spillover: false,
        backlog: false,
    });
    command(
        api.clone(),
        base.to_owned(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(policy, String::new()) },
    )
    .await
    .unwrap();
    let clear = exec::Job::Milestone(MilestoneCommand::Focus {
        board: "work".parse().unwrap(),
        milestone: None,
        none: true,
        reason: "clear stored focus".into(),
    });
    command(
        api.clone(),
        base.to_owned(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(clear, String::new()) },
    )
    .await
    .unwrap();
    let focus = exec::Job::Milestone(MilestoneCommand::Focus {
        board: "work".parse().unwrap(),
        milestone: Some(milestone.clone()),
        none: false,
        reason: "stored focus".into(),
    });
    command(
        api.clone(),
        base.to_owned(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(focus, String::new()) },
    )
    .await
    .unwrap();
    let snapshot: ants_proto::MilestoneSnapshot = get(api, base, &format!("milestones/{milestone}")).await.unwrap();
    assert!(
        snapshot
            .boards
            .iter()
            .find(|board| board.summary.board == "work".parse::<ants_proto::BoardPrefix>().unwrap())
            .is_some_and(|board| board.summary.focus.status == ants_proto::FocusStatus::Focused
                && !board.summary.focus.backlog
                && !board.summary.focus.spillover)
    );
}

async fn work_task_commands(
    api: HttpApi,
    base: String,
    human: UserId,
    board: ants_proto::BoardPrefix,
) -> ants_proto::TaskId {
    use ants_tui::cmd::task::TaskCommand;
    let args = ants_tui::cmd::task::CreateArgs {
        title: "Build".into(),
        board: Some(board),
        parent: None,
        body: None,
        acceptance: None,
        kind: ants_proto::TaskKind::Task,
        priority: 2,
        area: None,
        assign: None,
        blocked_by: Vec::new(),
        discovered_from: None,
        related: Vec::new(),
        defer_until: None,
        no_trail: false,
        recoverable: false,
        milestone: None,
    };
    let job = exec::Job::Task(TaskCommand::Create(Box::new(args)));
    let update = command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    assert!(matches!(update, Update::Outcome { result: Ok(_), .. }), "{update:?}");
    let tasks: ants_proto::api::Page<ants_proto::Task> = get(&api, &base, "boards/work/tasks").await.unwrap();
    assert_eq!(tasks.items.len(), 1);
    assert_eq!(tasks.items[0].title, "Build");
    let task = tasks.items[0].id.clone();
    let job = exec::Job::Task(TaskCommand::Defer { id: task.clone(), until: Utc::now() + chrono::Duration::hours(1) });
    command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    let stored: ants_proto::Task = get(&api, &base, &format!("tasks/{task}")).await.unwrap();
    assert_eq!(stored.state, ants_proto::TaskState::Deferred);
    let job = exec::Job::Task(TaskCommand::Undefer { id: task.clone() });
    command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    let stored: ants_proto::Task = get(&api, &base, &format!("tasks/{task}")).await.unwrap();
    assert_eq!(stored.state, ants_proto::TaskState::Open);
    let job = exec::Job::Task(TaskCommand::Update(Box::new(ants_tui::cmd::task::UpdateArgs {
        id: task.clone(),
        title: Some("Updated build".into()),
        body: Some("stored body".into()),
        acceptance: None,
        kind: None,
        no_trail: false,
        trail: false,
        milestone: None,
    })));
    command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    let stored: ants_proto::Task = get(&api, &base, &format!("tasks/{task}")).await.unwrap();
    assert_eq!(stored.title, "Updated build");
    assert_eq!(stored.body, "stored body");
    Box::pin(work_task_links_and_close(&api, &base, &human, &task)).await;
    task
}

async fn work_task_links_and_close(api: &HttpApi, base: &str, human: &UserId, task: &ants_proto::TaskId) {
    use ants_tui::cmd::task::TaskCommand;
    let (base, human) = (base.to_owned(), human.clone());
    let url = "https://example.test/work";
    let job = exec::Job::Task(TaskCommand::AddReference { id: task.clone(), label: "work".into(), url: url.into() });
    command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    let stored: ants_proto::Task = get(api, &base, &format!("tasks/{task}")).await.unwrap();
    assert!(
        matches!(&stored.links[..], [ants_proto::Link::Reference { label, url: stored }] if label == "work" && stored == url)
    );
    let job = exec::Job::Task(TaskCommand::RemoveReference { id: task.clone(), url: url.into() });
    command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    let stored: ants_proto::Task = get(api, &base, &format!("tasks/{task}")).await.unwrap();
    assert!(stored.links.is_empty());
    let job = exec::Job::Task(TaskCommand::Accept { id: task.clone() });
    assert!(
        command(
            api.clone(),
            base.clone(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) }
        )
        .await
        .is_err()
    );
    let job = exec::Job::Task(TaskCommand::Close {
        id: task.clone(),
        reason: "stored close".into(),
        failed: false,
        verdict: None,
        duplicate: ants_tui::cmd::task::DuplicateArgs::default(),
    });
    command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    let stored: ants_proto::Task = get(api, &base, &format!("tasks/{task}")).await.unwrap();
    assert_eq!(stored.state, ants_proto::TaskState::Done);
    assert_eq!(stored.reason.as_deref(), Some("stored close"));
    let job = exec::Job::Task(TaskCommand::Reopen { id: task.clone(), reason: Some("stored reopen".into()) });
    command(
        api.clone(),
        base.clone(),
        human.clone(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    let stored: ants_proto::Task = get(api, &base, &format!("tasks/{task}")).await.unwrap();
    assert_eq!(stored.state, ants_proto::TaskState::Open);
    assert_eq!(stored.reason.as_deref(), Some("stored reopen"));
    Box::pin(work_task_dependencies(api, &base, &human, task)).await;
}

async fn work_task_dependencies(api: &HttpApi, base: &str, human: &UserId, task: &ants_proto::TaskId) {
    use ants_tui::cmd::task::TaskCommand;
    let (base, human) = (base.to_owned(), human.clone());
    let draft = ants_proto::TaskDraft::new("Dependency", 2);
    let op = ants_proto::TaskOp::Create { board: "work".parse().unwrap(), parent: None, draft };
    let req = ants_proto::TaskRequest::new(&ants_proto::Requester::Human(human.clone()), op);
    let response: ants_proto::TaskReply = crate::remote::call(
        api,
        request("POST", path(&base, "tasks/requests"), Some(req.clone()), Some(&req.id.to_string())).unwrap(),
    )
    .await
    .and_then(|value| serde_json::from_value(value).map_err(Into::into))
    .unwrap();
    let ants_proto::TaskOutcome::Applied { task: dependency, .. } = response.outcome else {
        panic!("no dependency");
    };
    let send = |job| {
        command(
            api.clone(),
            base.clone(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(exec::Job::Task(job), String::new()) },
        )
    };
    send(TaskCommand::Assign {
        id: task.clone(),
        who: Some(ants_tui::tasks::Who::Is(ants_proto::Assignee::Human { human: human.clone() })),
        no_assignee: false,
        recoverable: false,
    })
    .await
    .unwrap();
    let stored: ants_proto::Task = get(api, &base, &format!("tasks/{task}")).await.unwrap();
    assert!(matches!(stored.assignee, Some(ants_proto::Assignee::Human { human: who }) if who == human));
    send(TaskCommand::AddDependency { id: task.clone(), on: dependency.clone(), kind: ants_proto::DepKind::Blocks })
        .await
        .unwrap();
    let stored: ants_proto::Task = get(api, &base, &format!("tasks/{task}")).await.unwrap();
    assert!(stored.deps.iter().any(|dep| dep.on == dependency));
    send(TaskCommand::RemoveDependency { id: task.clone(), on: dependency.clone(), kind: ants_proto::DepKind::Blocks })
        .await
        .unwrap();
    let stored: ants_proto::Task = get(api, &base, &format!("tasks/{task}")).await.unwrap();
    assert!(!stored.deps.iter().any(|dep| dep.on == dependency));
}

#[tokio::test]
async fn work_boards_retry_after_a_failed_read_and_preserve_pending_refreshes() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let attempts = Arc::new(AtomicUsize::new(0));
    let calls = attempts.clone();
    let (url, _, server) = recording(move |line, _| {
        if line.contains("/boards?") || line.contains("/boards ") {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                return None;
            }
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        if line.contains("/queue/alice") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        None
    })
    .await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Boards, Opening(1))]);
    let failed = host.jobs.next().await.unwrap();
    assert!(matches!(failed, Update::Failed { part: Part::Boards, .. }), "{failed:?}");
    work::completed(&mut host, &failed);
    assert!(!host.board_in_flight);
    host.board_read = Some(Instant::now() - Duration::from_secs(10));
    work::poll(&mut host);
    assert!(host.board_in_flight);
    work::boards(&mut host, Opening(1));
    assert!(host.board_pending);
    let succeeded = host.jobs.next().await.unwrap();
    assert!(matches!(succeeded, Update::Read { part: Part::Boards, .. }), "{succeeded:?}");
    work::completed(&mut host, &succeeded);
    assert!(host.board_in_flight);
    assert!(!host.board_pending);
    let pending = host.jobs.next().await.unwrap();
    assert!(matches!(pending, Update::Read { part: Part::Boards, .. }), "{pending:?}");
    work::completed(&mut host, &pending);
    assert!(!host.board_in_flight);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    server.abort();
}

#[test]
fn work_events_apply_board_and_task_deltas_to_the_model() {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Boards, Opening(1)), Wanted::new(Part::Views, Opening(1))]);
    let board = ants_proto::Board {
        prefix: "work".parse().unwrap(),
        title: "Work".into(),
        description: None,
        team: "dev".parse().unwrap(),
        owner: "alice".parse().unwrap(),
        created_by: "alice".parse().unwrap(),
        created_at: Utc::now(),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    };
    let mut model = ants_tui::model::Model::new(
        live::State::new("alice".parse().unwrap(), Duration::from_secs(60)),
        "service".into(),
    );
    host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("boards").unwrap(),
        kind: EntityKind::Board,
        key: "work".into(),
        rev: 1,
        op: ChangeOp::Put,
        body: Some(serde_json::to_value(&board).unwrap()),
    }));
    let Some(Update::Read { value: Read::Value(HostEvent::Read(read)), .. }) = host.ready.pop_front() else {
        panic!("board event")
    };
    model.read(read, Utc::now());
    assert!(model.data.boards.is_none());
    model.read(ants_tui::reads::Read::Boards(ants_tui::board::Boards::default()), Utc::now());
    assert_eq!(model.data.boards.as_ref().unwrap().boards[0].title, "Work");
    let task = ants_proto::TaskDraft::new("Build", 2)
        .task("work-t".parse().unwrap(), &"alice".parse().unwrap(), Utc::now())
        .unwrap();
    host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("board:work").unwrap(),
        kind: EntityKind::Task,
        key: "work-t".into(),
        rev: 2,
        op: ChangeOp::Put,
        body: Some(serde_json::to_value(&task).unwrap()),
    }));
    let Some(Update::Read { value: Read::Value(HostEvent::Read(read)), .. }) = host.ready.pop_front() else {
        panic!("task event")
    };
    model.read(read, Utc::now());
    assert!(model.data.boards.as_ref().unwrap().set.get(&task.id).is_some());
    host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("board:work").unwrap(),
        kind: EntityKind::Task,
        key: "work-t".into(),
        rev: 3,
        op: ChangeOp::Delete,
        body: None,
    }));
    let Some(Update::Read { value: Read::Value(HostEvent::Read(read)), .. }) = host.ready.pop_front() else {
        panic!("task deletion")
    };
    model.read(read, Utc::now());
    assert!(model.data.boards.as_ref().unwrap().set.get(&task.id).is_none());
    let due = ants_proto::TaskDue {
        task: task.id,
        holder: ants_proto::Assignee::Human { human: "alice".parse().unwrap() },
        reason: ants_proto::DueReason::Ready,
        priority: 2,
        created_at: Utc::now(),
        kind: ants_proto::TaskKind::Task,
        area: None,
        thread: None,
        since: Utc::now(),
        fence: None,
        wait: None,
        dispatch_rank: 3,
        focus_seq: 0,
    };
    host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("queue:alice").unwrap(),
        kind: EntityKind::Queue,
        key: due.key(),
        rev: 4,
        op: ChangeOp::Put,
        body: Some(serde_json::to_value(&due).unwrap()),
    }));
    let Some(Update::Read { value: Read::Value(HostEvent::Read(read)), .. }) = host.ready.pop_front() else {
        panic!("queue event")
    };
    model.read(read, Utc::now());
    assert!(model.data.boards.as_ref().unwrap().queue.contains(&due));
}

#[test]
fn work_trail_progress_refreshes_the_open_thread_and_ignores_invalid_board_values() {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Boards, Opening(1)), Wanted::new(Part::Views, Opening(1))]);
    host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("boards").unwrap(),
        kind: EntityKind::Board,
        key: "work".into(),
        rev: 1,
        op: ChangeOp::Put,
        body: Some(serde_json::json!({"invalid": true})),
    }));
    assert!(matches!(
        host.ready.pop_front(),
        Some(Update::Read { value: Read::Value(HostEvent::Read(ants_tui::reads::Read::BoardsFailed(error))), .. })
            if error.to_string().contains("invalid board work")
    ));
    let thread = ThreadId::generate();
    host.steps = Some(ants_tui::steps::Shown { thread, ants: Vec::new(), heard: 0 });
    let jobs = host.jobs.len();
    host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("trail-runs").unwrap(),
        kind: EntityKind::TrailProgress,
        key: "dev.run".into(),
        rev: 2,
        op: ChangeOp::Put,
        body: Some(serde_json::json!({})),
    }));
    assert_eq!(host.jobs.len(), jobs + 1);
    assert!(host.step_read.is_some());
    host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("trail-runs").unwrap(),
        kind: EntityKind::TrailProgress,
        key: "dev.run".into(),
        rev: 2,
        op: ChangeOp::Put,
        body: Some(serde_json::json!({})),
    }));
    assert_eq!(host.jobs.len(), jobs + 1);
}

#[tokio::test]
async fn work_commands_keep_primary_reads_and_expose_unavailable_review_evidence() {
    use ants_tui::cmd::{board::BoardCommand, task::TaskCommand};
    let (url, mut received, server) = recording(|line, _| {
        if line.contains("/review-blockers") {
            return None;
        }
        if line.contains("/tasks/work-t/history") {
            let task = ants_proto::TaskDraft::new("Build", 2)
                .task("work-t".parse().unwrap(), &"alice".parse().unwrap(), Utc::now())
                .unwrap();
            return Some(serde_json::json!({"task": task, "last": 1, "items": [], "events": []}));
        }
        if line.contains("/tasks/work-t/why") {
            return Some(serde_json::json!({"outcome": {"outcome": "denied", "denial": {"kind": "unknown_task", "task": "work-t"}}}));
        }
        if line.contains("/boards/work/tasks") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        if line.contains("/boards/work") {
            return Some(serde_json::json!({
                "prefix": "work", "title": "Work", "team": "dev", "owner": "alice", "created_by": "alice",
                "created_at": "2026-12-01T00:00:00Z", "reviews": []
            }));
        }
        if line.contains("/teams") {
            return Some(serde_json::json!({"directory": {"teams": []}}));
        }
        if line.contains("/ants") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let human: UserId = "alice".parse().unwrap();
    let id = "work-t".parse().unwrap();
    let prefix = "work".parse().unwrap();
    for (job, primary) in [
        (exec::Job::Task(TaskCommand::Show { id, json: true }), "task"),
        (exec::Job::Board(BoardCommand::Show { prefix, json: true, follow: false }), "prefix"),
        (exec::Job::Board(BoardCommand::Blockers { prefix: None, json: true }), "reviews"),
    ] {
        let update = command(
            api.clone(),
            "colony".into(),
            human.clone(),
            None,
            Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
        )
        .await
        .unwrap();
        let Update::Outcome {
            detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))),
            ..
        } = update
        else {
            panic!("missing command outcome");
        };
        let done = outcome.result.unwrap();
        assert!(!done.warnings.is_empty(), "{primary}: {done:?}");
        assert!(done.warnings.iter().any(|warning| warning.contains("review evidence unavailable")), "{done:?}");
        let page = done.page.unwrap();
        let page: serde_json::Value = serde_json::from_str(&page).unwrap();
        assert!(page.get(primary).is_some(), "{page}");
        assert!(page["reviews"].is_null(), "{page}");
        assert!(page["review_error"].is_string(), "{page}");
        assert_eq!(page["unknown_detectors"][0]["kind"], "missing_review", "{page}");
    }
    assert!(received.try_recv().is_ok());
    server.abort();
}

async fn real_service_answers_once(js: &async_nats::jetstream::Context, host: &mut HttpHost) {
    let thread = ThreadId::generate();
    let question = ants_proto::Envelope::asking(
        thread.clone(),
        "dev-a".parse().unwrap(),
        host.human.clone(),
        ants_proto::Question::new("which?", &["yes".into(), "no".into()], false).unwrap(),
    );
    js.publish(question.subject(), serde_json::to_vec(&question).unwrap().into()).await.unwrap().await.unwrap();
    let api = host.api.clone();
    let base = host.base.clone();
    let human = host.human.clone();
    let device = host.device.clone();
    let answer = |pick| Request {
        id: Uuid::new_v4(),
        command: Command::Run(
            exec::Job::Answer {
                thread: thread.clone(),
                question: question.id,
                picks: vec![ants_proto::Pick::option(pick)],
            },
            String::new(),
        ),
    };
    let first = command(api.clone(), base.clone(), human.clone(), device.clone(), answer(1)).await.unwrap();
    assert!(matches!(first, Update::Outcome { result: Ok(_), .. }));
    let page: ants_proto::api::Page<serde_json::Value> =
        get(&api, &base, &format!("threads/{thread}/messages?limit=1000")).await.unwrap();
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.items[0]["answer"]["question"], question.id.to_string());
    assert_eq!(page.items[1]["id"], question.id.to_string());
    let entries = thread_entries(&api, &base, device.as_ref(), &thread).await.unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries[0].question.is_some());
    assert_eq!(entries[1].answer.as_ref().unwrap().question, question.id);
    let part = Part::Thread(thread.clone());
    host.spawn(part.clone(), Opening(1), format!("threads/{thread}/messages?limit=1000"));
    let Some(Update::Messages { part: got, messages: Messages::Snapshot { from: None, entries, .. }, .. }) =
        host.jobs.next().await
    else {
        panic!("missing history")
    };
    assert_eq!(got, part);
    assert_eq!(entries.len(), 2);
    assert!(entries[0].question.is_some());
    assert_eq!(entries[1].answer.as_ref().unwrap().question, question.id);
    let second = command(api.clone(), base.clone(), human, device.clone(), answer(2)).await.unwrap_err();
    assert!(format!("{second:#}").contains("is answered already"), "{second:#}");
    let entries = thread_entries(&api, &base, device.as_ref(), &thread).await.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1].answer.as_ref().unwrap().picks, vec![ants_proto::Pick::option(1)]);
}

async fn fixture(
    js: &async_nats::jetstream::Context,
    account: &nkeys::KeyPair,
    bob: &nkeys::KeyPair,
    bob_xkey: &nkeys::XKey,
) {
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    js.create_stream(ants_daemon::hub::threads_config()).await.unwrap();
    for bucket in [
        ants_proto::READ_BUCKET,
        ants_proto::HUMANS_BUCKET,
        ants_proto::DEVICES_BUCKET,
        ants_proto::REACTIONS_BUCKET,
        ants_proto::TRAIL_RUNS_BUCKET,
        ants_proto::TRAILS_BUCKET,
        ants_proto::TRAIL_TIPS_BUCKET,
        ants_proto::TRAIL_RATINGS_BUCKET,
        ants_proto::TRAIL_MAP_BUCKET,
        ants_proto::CHANNELS_BUCKET,
        ants_proto::ATTEMPTS_BUCKET,
        ants_proto::COLONY_BUCKET,
        ants_proto::NOTIFY_BUCKET,
        ants_proto::TEAMS_BUCKET,
        ants_proto::SESSIONS_BUCKET,
        ants_proto::MACHINES_BUCKET,
        ants_proto::BOARDS_BUCKET,
        ants_proto::TASKS_BUCKET,
        ants_proto::TASK_QUEUE_BUCKET,
        ants_proto::PRESENCE_BUCKET,
    ] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.into(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let teams = js.get_key_value(ants_proto::TEAMS_BUCKET).await.unwrap();
    teams
        .put(ants_proto::TEAM_DIRECTORY_KEY, serde_json::to_vec(&ants_proto::TeamDirectory::default()).unwrap().into())
        .await
        .unwrap();
    js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    let humans = js.get_key_value(ants_proto::HUMANS_BUCKET).await.unwrap();
    for name in ["alice", "bob"] {
        humans
            .put(name, serde_json::to_vec(&ants_proto::HumanEntry::new(name.parse().unwrap())).unwrap().into())
            .await
            .unwrap();
    }
    let devices = js.get_key_value(ants_proto::DEVICES_BUCKET).await.unwrap();
    let bob_id = Uuid::new_v5(&Uuid::NAMESPACE_OID, bob.public_key().as_bytes());
    devices.put(format!("bob.{bob_id}"), jwt_key(account, bob, "bob", false, Some(bob_xkey)).into()).await.unwrap();
}

fn jwt(account: &nkeys::KeyPair, key: &nkeys::KeyPair, name: &str, service: bool) -> String {
    jwt_key(account, key, name, service, None)
}

fn jwt_key(
    account: &nkeys::KeyPair,
    key: &nkeys::KeyPair,
    name: &str,
    service: bool,
    xkey: Option<&nkeys::XKey>,
) -> String {
    jwt_role(account, key, name, service, false, xkey)
}

fn jwt_role(
    account: &nkeys::KeyPair,
    key: &nkeys::KeyPair,
    name: &str,
    service: bool,
    admin: bool,
    xkey: Option<&nkeys::XKey>,
) -> String {
    jwt_principal(account, key, name, service, admin, xkey, ants_proto::Role::Human)
}

fn jwt_principal(
    account: &nkeys::KeyPair,
    key: &nkeys::KeyPair,
    name: &str,
    service: bool,
    admin: bool,
    xkey: Option<&nkeys::XKey>,
    role: ants_proto::Role,
) -> String {
    let header = data_encoding::BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let now = u64::try_from(Utc::now().timestamp()).unwrap();
    let user = name.parse().unwrap();
    let permissions =
        if service { ants_proto::Permissions::for_server() } else { ants_proto::Permissions::for_user(&user, role) };
    let mut tags = if service {
        vec![ants_proto::SERVER_TAG.to_owned()]
    } else {
        vec![format!("ants-device:{}", Uuid::new_v5(&Uuid::NAMESPACE_OID, key.public_key().as_bytes()))]
    };
    if admin {
        tags.push(ants_proto::ADMIN_TAG.to_owned());
    }
    tags.push(ants_proto::PERMISSIONS_VERSION.tag());
    if let Some(xkey) = xkey {
        tags.push(format!("ants-xkey:{}", xkey.public_key()));
    }
    let payload = serde_json::json!({"iss":account.public_key(),"sub":key.public_key(),"name":name,"iat":now,"nats":{"type":"user","tags":tags,"version":2,"pub":{"allow":permissions.publish},"sub":{"allow":permissions.subscribe}}});
    let signed = format!("{header}.{}", data_encoding::BASE64URL_NOPAD.encode(payload.to_string().as_bytes()));
    format!("{signed}.{}", data_encoding::BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()))
}

async fn work_done(api: &HttpApi, job: exec::Job) -> anyhow::Result<exec::Done> {
    let update = command(
        api.clone(),
        "colony".into(),
        "alice".parse().unwrap(),
        None,
        Request { id: Uuid::new_v4(), command: Command::Run(job, String::new()) },
    )
    .await?;
    let Update::Outcome {
        detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))), ..
    } = update
    else {
        panic!("no work command outcome");
    };
    outcome.result
}

fn work_task(id: &str, deps: Vec<ants_proto::Dependency>, closed: bool) -> ants_proto::Task {
    let mut draft = ants_proto::TaskDraft::new(format!("T {id}"), 2);
    draft.deps = deps;
    let mut task = draft.task(id.parse().unwrap(), &"alice".parse().unwrap(), Utc::now()).unwrap();
    if closed {
        task.state = ants_proto::TaskState::Done;
    }
    task
}

#[tokio::test]
async fn work_readiness_includes_cross_board_blockers_and_renders_review_gaps() {
    use ants_tui::cmd::{
        board::BoardCommand,
        task::{Filter, TaskCommand},
    };
    for closed in [false, true] {
        let (url, _, server) = recording(move |line, _| {
            if line.contains("/review-blockers") {
                return Some(serde_json::json!({"request_id": Uuid::nil(), "by": "alice", "route": "person", "outcome": "review_blockers", "reviews": [{
                        "task": "work-t", "pull_request": "https://example.com/pr/1", "head": null,
                        "verified_nanos": 0, "status": "gap", "cause_code": "missing", "cause": "missing",
                        "next_safe_action": "ask for review"
                    }]}));
            }
            if line.contains("/boards/work/tasks") {
                let dep = ants_proto::Dependency { kind: ants_proto::DepKind::Blocks, on: "base-x".parse().unwrap() };
                return Some(serde_json::json!({"items": [work_task("work-t", vec![dep], false)], "next_cursor": null}));
            }
            if line.contains("/boards/base/tasks") {
                return Some(serde_json::json!({"items": [work_task("base-x", vec![], closed)], "next_cursor": null}));
            }
            if line.contains("/tasks/work-t/history") {
                let task = work_task("work-t", vec![], false);
                return Some(serde_json::json!({"task": task, "last": 1, "items": [], "events": []}));
            }
            if line.contains("/tasks/work-t/why") {
                return Some(serde_json::json!({"request_id": Uuid::nil(), "by": "alice", "route": "person", "outcome": "denied", "denial": "not_found", "what": "work-t"}));
            }
            if line.contains("/boards/work ") {
                return Some(work_board("work"));
            }
            if line.contains("/boards ") || line.contains("/boards?") {
                return Some(serde_json::json!({"items": [work_board("base"), work_board("work")], "next_cursor": null}));
            }
            if line.contains("/teams") { return Some(serde_json::json!({"directory": {"teams": []}})); }
            if line.contains("/ants") { return Some(serde_json::json!({"items": [], "next_cursor": null})); }
            None
        }).await;
        let api = HttpApi::new(&url).unwrap();
        for board in [None, Some("work".parse().unwrap())] {
            let done = work_done(
                &api,
                exec::Job::Task(TaskCommand::Ready { filter: Filter { board, ..Default::default() }, json: false }),
            )
            .await
            .unwrap();
            assert_eq!(done.page.as_deref().is_some_and(|page| page.contains("work-t")), closed, "{done:?}");
        }
        let done = work_done(
            &api,
            exec::Job::Board(BoardCommand::Show { prefix: "work".parse().unwrap(), json: false, follow: false }),
        )
        .await
        .unwrap();
        assert_eq!(
            done.page.as_deref().is_some_and(|page| page.split("stalled:").next().unwrap().contains("work-t")),
            closed,
            "{done:?}"
        );
        for job in [
            exec::Job::Task(TaskCommand::Show { id: "work-t".parse().unwrap(), json: false }),
            exec::Job::Task(TaskCommand::Why { id: "work-t".parse().unwrap(), json: false }),
        ] {
            let done = work_done(&api, job).await.unwrap();
            assert!(
                done.page.as_deref().is_some_and(|page| page.contains("missing review") && page.contains("work-t")),
                "{done:?}"
            );
        }
        server.abort();
    }
}

fn work_board(prefix: &str) -> serde_json::Value {
    serde_json::json!({"prefix": prefix, "title": prefix, "team": "dev", "owner": "alice", "created_by": "alice",
        "created_at": "2026-12-01T00:00:00Z", "reviews": []})
}

#[tokio::test]
async fn work_scope_failure_preserves_created_or_changed_task() {
    use ants_tui::cmd::task::{CreateArgs, TaskCommand, UpdateArgs};
    let (url, _, server) = recording(|line, body| {
        if !line.contains("/tasks/requests") {
            return None;
        }
        let request: serde_json::Value = serde_json::from_slice(body).unwrap();
        let outcome = if request["op"]["kind"] == "milestone" {
            serde_json::json!({"outcome": "milestone_changed", "milestone": "ms-abc"})
        } else {
            serde_json::json!({"outcome": "applied", "task": "work-t", "last": 1})
        };
        Some(serde_json::json!({"request_id": request["id"], "by": request["by"], "outcome": outcome}))
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let args = CreateArgs {
        title: "Build".into(),
        board: Some("work".parse().unwrap()),
        parent: None,
        body: None,
        acceptance: None,
        kind: ants_proto::TaskKind::Task,
        priority: 2,
        area: None,
        assign: None,
        blocked_by: vec![],
        discovered_from: None,
        related: vec![],
        defer_until: None,
        no_trail: false,
        recoverable: false,
        milestone: Some("ms-abc".parse().unwrap()),
    };
    let mut update = UpdateArgs {
        id: "work-t".parse().unwrap(),
        title: Some("Updated".into()),
        body: None,
        acceptance: None,
        kind: None,
        no_trail: false,
        trail: false,
        milestone: Some("ms-abc".parse().unwrap()),
    };
    for job in [TaskCommand::Create(Box::new(args)), TaskCommand::Update(Box::new(update.clone()))] {
        let error = work_done(&api, exec::Job::Task(job)).await.unwrap_err();
        assert!(error.to_string().contains("work-t"), "{error:#}");
        assert!(error.to_string().contains("milestone ms-abc"), "{error:#}");
    }
    update.title = None;
    let error = work_done(&api, exec::Job::Task(TaskCommand::Update(Box::new(update)))).await.unwrap_err();
    assert!(error.to_string().contains("milestone ms-abc"), "{error:#}");
    server.abort();
}

#[tokio::test]
async fn work_supply_input_changed_is_a_failure_not_a_success() {
    use ants_tui::cmd::task::TaskCommand;
    let (url, _, server) = recording(|line, body| {
        if line.contains("/tasks/work-t/history") {
            let mut task = work_task("work-t", vec![], false);
            task.state = ants_proto::TaskState::Waiting;
            task.attempt = Some(ants_proto::Attempt {
                fence: 7, ant: "dev".parse().unwrap(), thread: ThreadId::generate(), machine: "mac".parse().unwrap(),
                started_at: Utc::now(), branch: None, ended: None, trails: Default::default(), trail_runs: Vec::new(), no_trail: None,
            });
            task.wait = Some(ants_proto::Wait {
                kind: ants_proto::WaitKind::Input, on: Some("alice".into()), deadline: Utc::now() + chrono::Duration::hours(1),
                review_target: None, standing: Vec::new(), gaps: Vec::new(), told_blockers: Vec::new(), fence: 7, set_at: Utc::now(),
                revision: Some(8), fired: None,
            });
            return Some(serde_json::json!({"task": task, "last": 8, "items": [], "events": []}));
        }
        if !line.contains("/tasks/requests") { return None; }
        let request: serde_json::Value = serde_json::from_slice(body).unwrap();
        Some(serde_json::json!({"request_id": request["id"], "by": request["by"], "outcome": {"outcome": "changed", "task": "work-t"}}))
    }).await;
    let api = HttpApi::new(&url).unwrap();
    let job = TaskCommand::SupplyInput { id: "work-t".parse().unwrap(), input: "path".into(), wait_revision: None };
    let error = work_done(&api, exec::Job::Task(job)).await.unwrap_err();
    assert!(error.to_string().contains("task work-t changed; read it again"), "{error:#}");
    server.abort();
}

fn work_public_question_task(thread: &ThreadId) -> ants_proto::Task {
    let mut task = work_task("work-t", vec![], false);
    task.state = ants_proto::TaskState::Active;
    task.attempt = Some(ants_proto::Attempt {
        fence: 1,
        ant: "dev".parse().unwrap(),
        thread: thread.clone(),
        machine: "machine".parse().unwrap(),
        started_at: Utc::now(),
        branch: None,
        ended: None,
        trails: ants_proto::AttemptTrails::Required,
        trail_runs: Vec::new(),
        no_trail: None,
    });
    task
}

#[tokio::test]
async fn work_reads_public_board_questions_and_ranked_tips() {
    use ants_tui::{
        cmd::{board::BoardCommand, task::TaskCommand},
        trail::Job,
    };
    let thread = ThreadId::generate();
    let question = ants_proto::OpenQuestion {
        id: Uuid::new_v4(),
        seq: 1,
        at: Utc::now(),
        thread: thread.clone(),
        from: "dev".parse().unwrap(),
        to: "bob".parse().unwrap(),
        questions: ants_proto::Questions {
            questions: vec![ants_proto::Question::new("ship?", &["yes".into(), "no".into()], false).unwrap()],
        },
    };
    let (url, mut received, server) = recording(move |line, _| {
        if line.contains("/boards/work/questions") {
            return Some(serde_json::json!({"items": [question], "next_cursor": null}));
        }
        if line.contains("/tasks/work-t/history") {
            let mut task = work_task("work-t", vec![], false);
            task.threads = vec![ants_proto::TaskThread {
                assignee: ants_proto::Assignee::Human { human: "bob".parse().unwrap() },
                thread: thread.clone(),
                channel: None,
            }];
            return Some(serde_json::json!({"task": task, "last": 1, "items": [], "events": []}));
        }
        if line.contains("/boards/work/tasks") {
            return Some(serde_json::json!({"items": [work_public_question_task(&thread)], "next_cursor": null}));
        }
        if line.contains("/boards/work ") {
            return Some(work_board("work"));
        }
        if line.contains("/boards ") || line.contains("/boards?") {
            return Some(serde_json::json!({"items": [work_board("work")], "next_cursor": null}));
        }
        if line.contains("/review-blockers") {
            return Some(serde_json::json!({"request_id": Uuid::nil(), "by": "alice", "route": "person", "outcome": "review_blockers", "reviews": []}));
        }
        if line.contains("/trails/demo/tips") {
            return Some(serde_json::json!({"items": [{
                "trail": "demo", "id": "abcdefgh", "writer": "dev", "text": "try this",
                "tip_key": "review", "run": Uuid::nil(), "script": "old", "written_at": Utc::now(),
                "status": "retired", "live": false, "older_script": true, "score": 1.0,
                "last_used": Utc::now(), "helpful": 2, "stale": 1, "wrong": 3, "votes": []
            }], "next_cursor": null}));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(&api, exec::Job::Task(TaskCommand::Show { id: "work-t".parse().unwrap(), json: false }))
        .await
        .unwrap();
    assert!(done.page.as_deref().is_some_and(|page| page.contains("ship?") && page.contains("bob")), "{done:?}");
    assert!(!done.warnings.iter().any(|warning| warning.contains("open questions")), "{done:?}");
    let done = work_done(
        &api,
        exec::Job::Board(BoardCommand::Show { prefix: "work".parse().unwrap(), json: false, follow: false }),
    )
    .await
    .unwrap();
    assert!(done.page.as_deref().is_some_and(|page| page.contains("asks a human, unanswered")), "{done:?}");
    assert!(!done.warnings.iter().any(|warning| warning.contains("open questions")), "{done:?}");
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Tips(ants_tui::trails::TipsArgs {
            name: "demo".parse().unwrap(),
            key: Some("review".into()),
            all: true,
            retire: None,
            writer: None,
        })),
    )
    .await
    .unwrap();
    assert!(done.warnings.is_empty(), "{done:?}");
    assert!(
        done.page.as_deref().is_some_and(|page| page.contains("+2 ~1 !3")
            && page.contains("older script")
            && page.contains("try this")),
        "{done:?}"
    );
    let mut calls = Vec::new();
    while let Ok((line, _)) = received.try_recv() {
        calls.push(line);
    }
    assert!(calls.iter().any(|line| line.contains("/boards/work/questions")), "{calls:?}");
    assert!(calls.iter().any(|line| line.contains("/trails/demo/tips?key=review&all=true")), "{calls:?}");
    server.abort();
}

#[tokio::test]
async fn work_reads_trail_evidence_and_live_only_empty_tips() {
    use ants_tui::{trail::Job, trails::TipsArgs};
    let (url, mut received, server) = recording(|line, _| {
        if line.contains("/threads/") && line.contains("/trail-runs") {
            let thread = line.split('/').nth(5).unwrap();
            return Some(serde_json::json!({"items": [{"thread": thread, "runs": [], "steps": []}]}));
        }
        if line.contains("/journal") {
            return Some(serde_json::json!({"items": [{"call": 1, "function": "agent", "args": {"prompt": "journal prompt"}, "answer": {"ok": "journal answer"}}], "next_cursor": null}));
        }
        if line.contains("/pending") {
            return Some(serde_json::json!({"pending": [], "queued": [{"call": 2, "function": "agent", "args": {"prompt": "queued prompt"}}]}));
        }
        if line.contains("/children") {
            let mut child = work_run(2);
            child.parent = Some(ants_proto::TrailParent { run: work_run(1).run, call: 3, origin_thread: ThreadId::generate() });
            return Some(serde_json::json!({"items": [child], "next_cursor": null}));
        }
        if line.contains("/ratings") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        if line.contains("/trail-runs/") {
            return Some(serde_json::to_value(work_run(1)).unwrap());
        }
        if line.contains("/trail-map/places/") {
            return Some(serde_json::json!({"place": {"trail": "work-trail"}, "description": "selected place", "tips": [], "proposals": []}));
        }
        if line.contains("/trail-map/proposals") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        if line.contains("/trail-map") {
            return Some(serde_json::json!({"items": [], "edges": [], "retired": []}));
        }
        if line.contains("/trails/demo/tips") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Tips(TipsArgs {
            name: "demo".parse().unwrap(),
            key: None,
            all: false,
            retire: None,
            writer: None,
        })),
    )
    .await
    .unwrap();
    assert!(done.page.as_deref().is_some_and(|page| page.contains("no live tips on trail demo")), "{done:?}");
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Tips(TipsArgs {
            name: "demo".parse().unwrap(),
            key: Some("review".into()),
            all: false,
            retire: None,
            writer: None,
        })),
    )
    .await
    .unwrap();
    assert!(
        done.page.as_deref().is_some_and(|page| page.contains("no live tips under key review on trail demo")),
        "{done:?}"
    );
    let done =
        work_done(&api, exec::Job::Trail(Job::Show(ants_tui::trails::Shown::Run(work_run(1).run)))).await.unwrap();
    let page = done.page.as_deref().unwrap();
    for evidence in
        ["journal:", "journal prompt", "journal answer", "queued calls:", "queued prompt", "child runs:", "call 3"]
    {
        assert!(page.contains(evidence), "{page}");
    }
    assert!(done.warnings.is_empty(), "{done:?}");
    let done =
        work_done(&api, exec::Job::Trail(Job::Map(ants_tui::trails::map::MapArgs { place: None, outcome: None })))
            .await
            .unwrap();
    assert!(done.warnings.is_empty(), "{done:?}");
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Map(ants_tui::trails::map::MapArgs {
            place: Some("work-trail".parse().unwrap()),
            outcome: None,
        })),
    )
    .await
    .unwrap();
    assert!(done.page.as_deref().unwrap().contains("selected place"), "{done:?}");
    assert!(done.warnings.is_empty(), "{done:?}");
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    for tail in ["/journal", "/pending", "/children", "/trail-map/places/work-trail"] {
        assert!(calls.iter().any(|(line, _)| line.contains(tail)), "{calls:?}");
    }
    server.abort();
}

#[tokio::test]
async fn work_trail_detail_warns_on_failed_reads_but_a_missing_map_place_is_optional() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, _, server) = recording(|line, _| {
        if line.contains("/trail-runs/") {
            return Some(serde_json::to_value(work_run(1)).unwrap());
        }
        if line == "GET /v1/colonies/colony/trail-map?from=work-trail HTTP/1.1" {
            return Some(serde_json::json!({"items": [], "edges": [], "retired": []}));
        }
        if line.contains("/trail-map/proposals") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done =
        work_done(&api, exec::Job::Trail(Job::Show(ants_tui::trails::Shown::Run(work_run(1).run)))).await.unwrap();
    assert!(done.page.is_some(), "{done:?}");
    for evidence in ["journal", "pending calls", "children", "run spend", "step threads"] {
        assert!(
            done.warnings.iter().any(|warning| warning.contains(evidence) && warning.contains("unavailable")),
            "{done:?}"
        );
    }
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Map(MapArgs { place: Some("work-trail".parse().unwrap()), outcome: None })),
    )
    .await
    .unwrap();
    assert!(done.warnings.is_empty(), "{done:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_warns_when_a_saved_places_fork_tips_are_not_found() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, mut received, _, server) = recording_statuses(|line, _| {
        if line.contains("/trails ") {
            return Some((
                200,
                serde_json::json!({"items": [{
                    "name": "work-trail", "description": "saved desc", "script": "meta = {}",
                    "saved_by": {"kind": "human", "user": "alice"}, "saved_at": "2026-01-01T00:00:00Z"
                }], "next_cursor": null}),
            ));
        }
        if line.contains("/trail-map/places/") {
            return Some((404, serde_json::json!({"code": "not_found", "detail": "place unavailable"})));
        }
        if line.contains("/trail-map/proposals") {
            return Some((200, serde_json::json!({"items": [], "next_cursor": null})));
        }
        if line.contains("/trail-map?") {
            return Some((200, serde_json::json!({"items": [], "edges": [], "retired": []})));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Map(MapArgs { place: Some("work-trail".parse().unwrap()), outcome: None })),
    )
    .await
    .unwrap();
    let page = done.page.as_deref().unwrap();
    assert!(page.contains("place work-trail: saved desc"), "{page}");
    assert!(!page.contains("tips left at this fork"), "{page}");
    assert!(
        done.warnings.iter().any(|warning| warning.contains("fork tips for work-trail unavailable")
            && warning.contains("service route not found")),
        "{done:?}"
    );
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Map(MapArgs { place: Some("work-trail@missing".parse().unwrap()), outcome: None })),
    )
    .await
    .unwrap();
    assert!(done.warnings.is_empty(), "{done:?}");
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    assert_eq!(calls.iter().filter(|(line, _)| line.contains("/trail-map/places/")).count(), 2, "{calls:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_missing_fork_tips_stay_optional_when_saved_trails_failed() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, _, _, server) = recording_statuses(|line, _| {
        if line.contains("/trails ") {
            return Some((503, serde_json::json!({"code": "unavailable", "detail": "saved storage unavailable"})));
        }
        if line.contains("/trail-map/places/") {
            return Some((404, serde_json::json!({"code": "not_found", "detail": "place unavailable"})));
        }
        if line.contains("/trail-map/proposals") {
            return Some((200, serde_json::json!({"items": [], "next_cursor": null})));
        }
        if line.contains("/trail-map?") {
            return Some((200, serde_json::json!({"items": [], "edges": [], "retired": []})));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Map(MapArgs { place: Some("work-trail".parse().unwrap()), outcome: None })),
    )
    .await
    .unwrap();
    assert!(
        done.warnings
            .iter()
            .any(|warning| warning.contains("saved trail places unavailable") && warning.contains("503")),
        "{done:?}"
    );
    assert!(!done.warnings.iter().any(|warning| warning.contains("fork tips")), "{done:?}");
    assert!(done.page.as_deref().is_some_and(|page| page.contains("place work-trail: unavailable")), "{done:?}");
    server.abort();
}

#[tokio::test]
async fn work_trail_detail_does_not_hide_non_404_map_failures() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, _, _, server) = recording_statuses(|line, _| {
        if line.contains("/trail-map/places/") {
            return Some((503, serde_json::json!({"code": "unavailable", "detail": "map store unavailable"})));
        }
        if line.contains("/trail-map/proposals") {
            return Some((503, serde_json::json!({"code": "unavailable", "detail": "proposals store unavailable"})));
        }
        if line.contains("/trail-map?") {
            return Some((200, serde_json::json!({"items": [], "edges": [], "retired": []})));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Map(MapArgs { place: Some("work-trail".parse().unwrap()), outcome: None })),
    )
    .await
    .unwrap();
    assert!(
        done.warnings
            .iter()
            .any(|warning| warning.contains("map place work-trail unavailable") && warning.contains("503")),
        "{done:?}"
    );
    assert!(done.page.as_deref().is_some_and(|page| page.contains("no edges")), "{done:?}");
    assert!(done.page.as_deref().is_some_and(|page| page.contains("unavailable")), "{done:?}");
    assert!(done.warnings.iter().any(|warning| warning.contains("trail map proposals unavailable")), "{done:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_reads_all_edge_pages_and_keeps_their_retirements() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, mut received, server) = recording(|line, _| {
        if line.contains("/trail-map/proposals") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        if line.contains("/trail-map") {
            let (to, cursor) = if line.contains("cursor=next") { ("later", None) } else { ("earlier", Some("next")) };
            let edge = ants_proto::EdgeSummary {
                edge: ants_proto::MapEdge { from: None, outcome: None, to: to.parse().unwrap() },
                runs: 1,
                credited: 0,
                credits: Default::default(),
                last_used: None,
                pinned: false,
                banned: false,
                retired: false,
                removed: false,
                reasons: vec![],
            };
            let edge = ants_proto::api::TrailMapEdge { id: edge.edge.id(), summary: edge, rate: None };
            let retired = ants_proto::PlaceRetired {
                place: "gone".parse().unwrap(),
                by: "alice".parse().unwrap(),
                why: Some("held".into()),
                at: Utc::now(),
            };
            return Some(serde_json::json!({
                "items": [edge], "edges": [edge], "retired": [retired], "next_cursor": cursor
            }));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(&api, exec::Job::Trail(Job::Map(MapArgs::default()))).await.unwrap();
    let page = done.page.as_deref().unwrap();
    for evidence in ["2 edges", "earlier", "later", "retired places", "gone", "held"] {
        assert!(page.contains(evidence), "{page}");
    }
    assert_eq!(page.matches("by alice").count(), 1, "{page}");
    assert!(done.warnings.is_empty(), "{done:?}");
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert!(calls.iter().any(|(line, _)| line.contains("cursor=next")), "{calls:?}");
    assert!(calls.iter().any(|(line, _)| line.contains("/trail-map/proposals")), "{calls:?}");
    assert!(calls.iter().any(|(line, _)| line.contains("/trails ")), "{calls:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_refuses_repeated_cursors() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, mut received, server) = recording(|line, _| {
        line.contains("/trail-map").then_some(serde_json::json!({
            "items": [], "edges": [], "retired": [], "next_cursor": "again"
        }))
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let error = work_done(&api, exec::Job::Trail(Job::Map(MapArgs::default()))).await.unwrap_err();
    assert!(error.to_string().contains("trail map repeated a cursor"), "{error:#}");
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(calls[1].0.contains("cursor=again"), "{calls:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_proposals_page_and_fail_without_hiding_edges() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, mut received, _, server) = recording_statuses(|line, _| {
        if line.contains("/trail-map/proposals") {
            if line.contains("cursor=next") {
                return Some((503, serde_json::json!({"code": "unavailable", "detail": "proposal page failed"})));
            }
            return Some((
                200,
                serde_json::json!({"items": [{
                "ant": "dev", "dream": 1, "finding": "1.1", "kind": "pave",
                "places": [], "summary": "first proposal",
                "state": "open", "since": "2026-01-01T00:00:00Z", "humans": false
            }], "next_cursor": "next"}),
            ));
        }
        if line.contains("/trail-map") {
            return Some((200, serde_json::json!({"items": [], "edges": [], "retired": []})));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(&api, exec::Job::Trail(Job::Map(MapArgs::default()))).await.unwrap();
    assert!(done.page.as_deref().is_some_and(|page| page.contains("no edges")), "{done:?}");
    assert!(!done.page.as_deref().is_some_and(|page| page.contains("first proposal")), "{done:?}");
    assert!(
        done.warnings
            .iter()
            .any(|warning| warning.contains("trail map proposals unavailable") && warning.contains("503")),
        "{done:?}"
    );
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    assert!(calls.iter().any(|(line, _)| line.contains("/trail-map/proposals?cursor=next")), "{calls:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_warns_when_ranked_fork_tip_votes_are_missing() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let tip = ants_proto::TrailTip {
        trail: "work-trail".parse().unwrap(),
        id: "abcdefgh".parse().unwrap(),
        writer: "dev".parse().unwrap(),
        text: "fork hint".into(),
        tip_key: Some("fork:work-trail".into()),
        run: work_run(1).run,
        script: "a".repeat(64),
        written_at: Utc::now(),
        retired: None,
    };
    let (url, mut received, server) = recording(move |line, _| {
        if line.contains("/trail-map/places/") {
            return Some(serde_json::json!({
                "place": {"trail": "work-trail"}, "description": "selected place",
                "tips": [tip], "proposals": []
            }));
        }
        if line.contains("/trail-map/proposals") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        if line.contains("/trail-map") {
            return Some(serde_json::json!({"items": [], "edges": [], "retired": []}));
        }
        if line.contains("/trails/work-trail/tips") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Map(MapArgs { place: Some("work-trail".parse().unwrap()), outcome: None })),
    )
    .await
    .unwrap();
    assert!(done.page.as_deref().is_some_and(|page| page.contains("fork hint")), "{done:?}");
    assert!(
        done.warnings.iter().any(
            |warning| warning.contains("fork tip votes for work-trail unavailable") && warning.contains("abcdefgh")
        ),
        "{done:?}"
    );
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    assert!(calls.iter().any(|(line, _)| line.contains("/trails/work-trail/tips?key=fork%3Awork-trail")), "{calls:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_navigation_warns_when_no_held_route_change_matches() {
    use ants_tui::trail::Job;
    let mut run = work_run(1);
    run.navigation = Some(ants_proto::Navigation {
        kind: ants_proto::NavigationKind::Request,
        navigator: "dev".parse().unwrap(),
        leg: 0,
        call: Some(2),
        since: Utc::now(),
        woken: true,
        detour: None,
    });
    let (url, _, server) = recording(move |line, _| {
        if line.contains("/journal") || line.contains("/children") || line.contains("/ratings") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        if line.contains("/pending") {
            return Some(serde_json::json!({"pending": [], "queued": [], "changes": []}));
        }
        if line.contains("/threads/") {
            return Some(serde_json::json!({"items": [{"thread": run.thread, "runs": [], "steps": []}]}));
        }
        if line.contains("/trail-runs/") {
            return Some(serde_json::to_value(&run).unwrap());
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done =
        work_done(&api, exec::Job::Trail(Job::Show(ants_tui::trails::Shown::Run(work_run(1).run)))).await.unwrap();
    assert!(done.page.as_deref().is_some_and(|page| page.contains("to take or refuse a route change")), "{done:?}");
    assert!(done.warnings.iter().any(|warning| warning.contains("route change details unavailable")), "{done:?}");
    assert!(!done.warnings.iter().any(|warning| warning.contains("HTTP does not expose")), "{done:?}");
    assert!(done.page.as_deref().unwrap().contains("spent on its step threads"), "{done:?}");
    assert!(!done.warnings.iter().any(|warning| warning.contains("run spend unavailable")), "{done:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_navigation_renders_the_matching_held_route_change() {
    use ants_tui::trail::Job;
    let mut run = work_run(1);
    run.navigation = Some(ants_proto::Navigation {
        kind: ants_proto::NavigationKind::Request,
        navigator: "dev".parse().unwrap(),
        leg: 0,
        call: Some(2),
        since: Utc::now(),
        woken: true,
        detour: None,
    });
    let (url, _, server) = recording(move |line, _| {
        if line.contains("/journal") || line.contains("/children") || line.contains("/ratings") {
            return Some(serde_json::json!({"items": [], "next_cursor": null}));
        }
        if line.contains("/pending") {
            let change = |call, reason| {
                serde_json::json!({"call": call, "by": "dev", "thread": run.thread, "change": {
                    "kind": "switch", "trail": "work-trail", "at": "held", "reason": reason
                }})
            };
            return Some(serde_json::json!({"pending": [], "queued": [], "changes": [
                change(1, "wrong call"), change(2, "matching route reason")
            ]}));
        }
        if line.contains("/threads/") {
            return Some(serde_json::json!({"items": [{"thread": run.thread, "runs": [], "steps": []}]}));
        }
        if line.contains("/trail-runs/") {
            return Some(serde_json::to_value(&run).unwrap());
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done =
        work_done(&api, exec::Job::Trail(Job::Show(ants_tui::trails::Shown::Run(work_run(1).run)))).await.unwrap();
    let page = done.page.as_deref().unwrap();
    assert!(page.contains("work-trail@held"), "{page}");
    assert!(page.contains("matching route reason"), "{page}");
    assert!(!page.contains("wrong call"), "{page}");
    assert!(done.warnings.is_empty(), "{done:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_navigation_warns_when_the_held_changes_read_fails() {
    use ants_tui::trail::Job;
    let mut run = work_run(1);
    run.navigation = Some(ants_proto::Navigation {
        kind: ants_proto::NavigationKind::Request,
        navigator: "dev".parse().unwrap(),
        leg: 0,
        call: Some(2),
        since: Utc::now(),
        woken: true,
        detour: None,
    });
    let (url, _, _, server) = recording_statuses(move |line, _| {
        if line.contains("/pending") {
            return Some((503, serde_json::json!({"code":"unavailable","detail":"pending store failed"})));
        }
        if line.contains("/journal") || line.contains("/children") || line.contains("/ratings") {
            return Some((200, serde_json::json!({"items":[],"next_cursor":null})));
        }
        if line.contains("/threads/") {
            return Some((200, serde_json::json!({"items":[{"thread":run.thread,"runs":[],"steps":[]}]})));
        }
        if line.contains("/trail-runs/") {
            return Some((200, serde_json::to_value(&run).unwrap()));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done =
        work_done(&api, exec::Job::Trail(Job::Show(ants_tui::trails::Shown::Run(work_run(1).run)))).await.unwrap();
    assert!(done.page.as_deref().is_some_and(|page| page.contains("to take or refuse a route change")), "{done:?}");
    assert!(done.warnings.iter().any(|warning| warning.contains("route change details unavailable")), "{done:?}");
    assert!(
        done.warnings.iter().any(|warning| warning.contains("pending calls unavailable") && warning.contains("503")),
        "{done:?}"
    );
    server.abort();
}

#[tokio::test]
async fn work_run_spend_warns_when_step_markers_fail() {
    use ants_tui::trail::Job;
    let run = work_run(1);
    let (url, _, _, server) = recording_statuses(move |line, _| {
        if line.contains("/threads/") {
            return Some((
                503,
                serde_json::json!({"type":"about:blank","status":503,"title":"step marker store failed",
                    "code":"unavailable","detail":"step marker store failed"}),
            ));
        }
        if line.contains("/journal") || line.contains("/children") || line.contains("/ratings") {
            return Some((200, serde_json::json!({"items":[],"next_cursor":null})));
        }
        if line.contains("/pending") {
            return Some((200, serde_json::json!({"pending":[],"queued":[],"changes":[]})));
        }
        if line.contains("/trail-runs/") {
            return Some((200, serde_json::to_value(&run).unwrap()));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done =
        work_done(&api, exec::Job::Trail(Job::Show(ants_tui::trails::Shown::Run(work_run(1).run)))).await.unwrap();
    assert!(!done.page.as_deref().unwrap().contains("spent on its step threads"), "{done:?}");
    assert!(
        done.warnings.iter().any(|warning| warning.contains("step threads unavailable")
            && warning.contains("503")
            && warning.contains("step marker store failed")),
        "{done:?}"
    );
    server.abort();
}

#[tokio::test]
async fn work_run_spend_filters_root_steps_pages_spend_and_warns_on_any_failed_thread() {
    use ants_tui::trail::Job;
    let (mut first, mut second, nested, other) =
        (ThreadId::generate(), ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    if first > second {
        std::mem::swap(&mut first, &mut second);
    }
    let fail = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let fail_page = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (url, mut received, server) =
        work_run_spend_service(work_run(1), &first, &second, &nested, &other, fail.clone(), fail_page.clone()).await;
    let api = HttpApi::new(&url).unwrap();
    let done =
        work_done(&api, exec::Job::Trail(Job::Show(ants_tui::trails::Shown::Run(work_run(1).run)))).await.unwrap();
    let page = done.page.as_deref().unwrap();
    assert!(!page.contains("spent on its step threads"), "{page}");
    assert!(
        done.warnings.iter().any(|warning| warning.contains("run spend unavailable") && warning.contains("503")),
        "{done:?}"
    );
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    assert!(calls.iter().any(|(line, _)| line.contains(&format!("spend?thread={first}"))), "{calls:?}");
    assert!(calls.iter().any(|(line, _)| line.contains("cursor=next")), "{calls:?}");
    assert!(calls.iter().any(|(line, _)| line.contains(&format!("spend?thread={second}"))), "{calls:?}");
    assert!(
        !calls.iter().any(|(line, _)| line.contains(nested.as_str()) || line.contains(other.as_str())),
        "{calls:?}"
    );
    fail.store(false, std::sync::atomic::Ordering::Relaxed);
    fail_page.store(true, std::sync::atomic::Ordering::Relaxed);
    let done =
        work_done(&api, exec::Job::Trail(Job::Show(ants_tui::trails::Shown::Run(work_run(1).run)))).await.unwrap();
    assert!(!done.page.as_deref().unwrap().contains("spent on its step threads"), "{done:?}");
    assert!(
        done.warnings.iter().any(|warning| warning.contains("run spend unavailable")
            && warning.contains("503")
            && warning.contains("spend page failed")),
        "{done:?}"
    );
    fail_page.store(false, std::sync::atomic::Ordering::Relaxed);
    let done =
        work_done(&api, exec::Job::Trail(Job::Show(ants_tui::trails::Shown::Run(work_run(1).run)))).await.unwrap();
    let page = done.page.as_deref().unwrap();
    assert!(page.contains("120 tokens, cost 0.50 (dev-a 100 tokens, cost 0.50; dev-b 20 tokens, cost 0.00)"), "{page}");
    assert!(!page.contains("counted no spend"), "{page}");
    assert!(done.warnings.is_empty(), "{done:?}");
    server.abort();
}

async fn work_run_spend_service(
    run: ants_proto::TrailRun,
    first: &ThreadId,
    second: &ThreadId,
    nested: &ThreadId,
    other: &ThreadId,
    fail: std::sync::Arc<std::sync::atomic::AtomicBool>,
    fail_page: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> (String, tokio::sync::mpsc::UnboundedReceiver<(String, Vec<u8>)>, tokio::task::JoinHandle<()>) {
    let (root, one, two, child, foreign) =
        (run.thread.clone(), first.clone(), second.clone(), nested.clone(), other.clone());
    let (url, received, _, server) = recording_statuses(move |line, _| {
        if line.contains("/journal") {
            return Some((
                200,
                serde_json::json!({"items": [
                {"call": 1, "function": "agent", "args": {}, "answer": {"ok": null}}
            ], "next_cursor": null}),
            ));
        }
        if line.contains("/pending") {
            return Some((
                200,
                serde_json::json!({"pending": [
                {"call": 2, "function": "human", "args": {}, "to": "owner", "thread": two,
                 "message": Uuid::nil(), "sent_at": Utc::now(), "sent": true, "turn_budget": 1, "retries": 0}
            ], "queued": [], "changes": []}),
            ));
        }
        if line.contains("/children") || line.contains("/ratings") {
            return Some((200, serde_json::json!({"items": [], "next_cursor": null})));
        }
        if line.contains("/threads/") && line.contains("/trail-runs") {
            let step = |thread: &ThreadId, run: &ants_proto::RunId, conductor: &str, call, to: &str| {
                serde_json::json!({"run":run,"conductor":conductor,"call":call,"to":to,"thread":thread,
                    "stage":"started","at":Utc::now()})
            };
            let own = &run.run;
            return Some((
                200,
                serde_json::json!({"items": [
                    {"thread":root,"runs":[],"steps":[step(&one,own,"dev",1,"dev-a"),step(&two,own,"dev",2,"owner"),
                        step(&foreign,&work_run(2).run,"dev",4,"foreign"),step(&foreign,own,"other",5,"foreign")]},
                    {"thread":child,"runs":[],"steps":[step(&child,own,"dev",3,"nested")]}
                ]}),
            ));
        }
        if line.contains("/spend?thread=") {
            let thread = if line.contains(one.as_str()) { &one } else { &two };
            if thread == &two {
                if fail.load(std::sync::atomic::Ordering::Relaxed) {
                    return Some((503, serde_json::json!({"code":"unavailable","detail":"spend store failed"})));
                }
                return Some((200, serde_json::json!({"items": [], "next_cursor": null})));
            }
            let cursor = line.contains("cursor=");
            if cursor && fail_page.load(std::sync::atomic::Ordering::Relaxed) {
                return Some((
                    503,
                    serde_json::json!({"type":"about:blank","status":503,"title":"spend page failed",
                        "code":"unavailable","detail":"spend page failed"}),
                ));
            }
            return Some((
                200,
                serde_json::json!({"items": [{
                "ant":if cursor { "dev-b" } else { "dev-a" }, "thread":thread,
                "spent":{"tokens":1,"cost":0.0},
                "total":{"tokens":if cursor { 20 } else { 100 },"cost":if cursor { 0.0 } else { 0.5 }}
            }], "next_cursor":if cursor { None } else { Some("next") }}),
            ));
        }
        if line.contains("/trail-runs/") {
            return Some((200, serde_json::to_value(&run).unwrap()));
        }
        None
    })
    .await;
    (url, received, server)
}

#[tokio::test]
async fn work_map_marks_proposal_places_not_on_edges_from_saved_trails() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, mut received, server) = recording(|line, _| {
        if line.contains("/trails ") {
            return Some(serde_json::json!({"items": [{
                "name": "elsewhere", "description": "saved off-edge place", "script": "meta = {}",
                "saved_by": {"kind": "human", "user": "alice"}, "saved_at": "2026-01-01T00:00:00Z"
            }], "next_cursor": null}));
        }
        if line.contains("/trail-map/places/work-trail") {
            return Some(serde_json::json!({
                "place": {"trail": "work-trail"}, "description": "selected place", "tips": [], "proposals": [{
                    "ant": "dev", "dream": 1, "finding": "1.1", "kind": "pave",
                    "places": [{"trail": "work-trail"}, {"trail": "elsewhere"}, {"trail": "gone"}],
                    "summary": "proposal with off-edge places",
                    "state": "open", "since": "2026-01-01T00:00:00Z", "humans": false
                }]
            }));
        }
        if line.contains("/trail-map/places/elsewhere") {
            return Some(serde_json::json!({
                "place": {"trail": "elsewhere"}, "description": "saved off-edge place", "tips": [], "proposals": []
            }));
        }
        if line.contains("/trail-map/proposals") {
            return Some(serde_json::json!({"items": [{
                "ant": "dev", "dream": 1, "finding": "1.1", "kind": "pave",
                "places": [{"trail": "work-trail"}, {"trail": "elsewhere"}, {"trail": "gone"}],
                "summary": "proposal with off-edge places",
                "state": "open", "since": "2026-01-01T00:00:00Z", "humans": false
            }], "next_cursor": null}));
        }
        if line.contains("/trail-map?") {
            return Some(serde_json::json!({"items": [], "edges": [], "retired": []}));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Map(MapArgs { place: Some("work-trail".parse().unwrap()), outcome: None })),
    )
    .await
    .unwrap();
    let page = done.page.as_deref().unwrap();
    assert!(page.contains("proposal with off-edge places"), "{page}");
    assert!(page.contains("of removed trails: gone"), "{page}");
    assert!(!page.contains("of removed trails: elsewhere"), "{page}");
    assert!(done.warnings.is_empty(), "{done:?}");
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    assert_eq!(calls.iter().filter(|(line, _)| line.contains("/trail-map/places/work-trail")).count(), 1, "{calls:?}");
    assert!(
        !calls
            .iter()
            .any(|(line, _)| line.contains("/trail-map/places/elsewhere") || line.contains("/trail-map/places/gone")),
        "{calls:?}"
    );
    server.abort();
}

#[tokio::test]
async fn work_map_reads_saved_places_once_and_only_queries_the_selected_place_for_tips() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, mut received, server) = recording(|line, _| {
        if line.contains("/trail-map/places/work-trail") {
            return Some(serde_json::json!({
                "place": {"trail": "work-trail"}, "description": "selected detail", "tips": [], "proposals": []
            }));
        }
        if line.contains("/trail-map/places/") {
            return Some(serde_json::json!({
                "place": {"trail": "elsewhere"}, "description": "wrong per-place read", "tips": [], "proposals": []
            }));
        }
        if line.contains("/trail-map/proposals") {
            return Some(serde_json::json!({"items": [{
                "ant": "dev", "dream": 1, "finding": "1.1", "kind": "pave",
                "places": [{"trail": "work-trail"}, {"trail": "elsewhere"}, {"trail": "gone"}],
                "summary": "saved and removed proposal",
                "state": "open", "since": "2026-01-01T00:00:00Z", "humans": false
            }], "next_cursor": null}));
        }
        if line.contains("/trail-map") {
            let edge = ants_proto::EdgeSummary {
                edge: ants_proto::MapEdge {
                    from: Some("work-trail".parse().unwrap()),
                    outcome: None,
                    to: "elsewhere".parse().unwrap(),
                },
                runs: 1,
                credited: 0,
                credits: Default::default(),
                last_used: None,
                pinned: false,
                banned: false,
                retired: false,
                removed: false,
                reasons: vec![],
            };
            let edge = ants_proto::api::TrailMapEdge { id: edge.edge.id(), summary: edge, rate: None };
            return Some(serde_json::json!({"items": [edge], "edges": [edge], "retired": []}));
        }
        if line.contains("/trails") {
            let mut trail = ants_proto::SavedTrail {
                name: "elsewhere".parse().unwrap(),
                description: "saved from list".into(),
                phases: Vec::new(),
                places: Vec::new(),
                script: "meta = {}".into(),
                saved_by: ants_proto::Saver::Human { user: "alice".parse().unwrap() },
                saved_from: None,
                saved_at: Utc::now(),
            };
            if line.contains("cursor=next") {
                trail.name = "work-trail".parse().unwrap();
                trail.description = "selected from list".into();
                return Some(serde_json::json!({"items": [trail], "next_cursor": null}));
            }
            return Some(serde_json::json!({"items": [trail], "next_cursor": "next"}));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(
        &api,
        exec::Job::Trail(Job::Map(MapArgs { place: Some("work-trail".parse().unwrap()), outcome: None })),
    )
    .await
    .unwrap();
    let page = done.page.as_deref().unwrap();
    assert!(page.contains("saved from list"), "{page}");
    assert!(page.contains("selected from list"), "{page}");
    assert!(page.contains("of removed trails: gone"), "{page}");
    assert!(!page.contains("of removed trails: elsewhere"), "{page}");
    assert!(done.warnings.is_empty(), "{done:?}");
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    assert_eq!(calls.iter().filter(|(line, _)| line.contains("/trails ")).count(), 1, "{calls:?}");
    assert_eq!(calls.iter().filter(|(line, _)| line.contains("/trails?cursor=next")).count(), 1, "{calls:?}");
    assert_eq!(calls.iter().filter(|(line, _)| line.contains("/trail-map/places/")).count(), 1, "{calls:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_failed_saved_trails_warn_without_marking_proposals_removed() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, mut received, _, server) = recording_statuses(|line, _| {
        if line.contains("/trail-map/proposals") {
            return Some((
                200,
                serde_json::json!({"items": [{
                "ant": "dev", "dream": 1, "finding": "1.1", "kind": "pave",
                "places": [{"trail": "unknown"}], "summary": "keep proposal",
                "state": "open", "since": "2026-01-01T00:00:00Z", "humans": false
            }], "next_cursor": null}),
            ));
        }
        if line.contains("/trail-map") {
            return Some((200, serde_json::json!({"items": [], "edges": [], "retired": []})));
        }
        if line.contains("/trails ") {
            return Some((503, serde_json::json!({"code": "unavailable", "detail": "saved storage unavailable"})));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(&api, exec::Job::Trail(Job::Map(MapArgs::default()))).await.unwrap();
    let page = done.page.as_deref().unwrap();
    assert!(page.contains("keep proposal"), "{page}");
    assert!(!page.contains("of removed trails"), "{page}");
    assert!(
        done.warnings
            .iter()
            .any(|warning| warning.contains("saved trail places unavailable") && warning.contains("503")),
        "{done:?}"
    );
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    assert!(!calls.iter().any(|(line, _)| line.contains("/trail-map/places/")), "{calls:?}");
    server.abort();
}

#[tokio::test]
async fn work_map_outcome_reads_scoped_proposals_and_keeps_matching_edge_evidence() {
    use ants_tui::{trail::Job, trails::map::MapArgs};
    let (url, mut received, server) = recording(|line, _| {
        if line.contains("/trail-map/places/") {
            let place = if line.contains("from") { "from" } else { "to" };
            return Some(serde_json::json!({
                "place": {"trail": place}, "description": format!("{place} description"), "tips": [],
                "proposals": []
            }));
        }
        if line.contains("/trail-map/proposals") {
            return Some(serde_json::json!({"items": [{
                "ant": "dev", "dream": 1, "finding": "1.1", "kind": "pave",
                "places": [{"trail": "from"}, {"trail": "to"}], "summary": "scoped proposal",
                "state": "open", "since": "2026-01-01T00:00:00Z", "humans": false
            }], "next_cursor": null}));
        }
        if line.contains("/trail-map") {
            let edge = ants_proto::EdgeSummary {
                edge: ants_proto::MapEdge {
                    from: Some("from".parse().unwrap()),
                    outcome: Some("fixed".into()),
                    to: "to".parse().unwrap(),
                },
                runs: 1,
                credited: 0,
                credits: Default::default(),
                last_used: None,
                pinned: false,
                banned: false,
                retired: false,
                removed: false,
                reasons: vec![],
            };
            let edge = ants_proto::api::TrailMapEdge { id: edge.edge.id(), summary: edge, rate: None };
            return Some(serde_json::json!({"items": [edge], "edges": [edge], "retired": []}));
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(&api, exec::Job::Trail(Job::Map(MapArgs { place: None, outcome: Some("fixed".into()) })))
        .await
        .unwrap();
    let page = done.page.as_deref().unwrap();
    assert!(page.contains("after outcome fixed") && page.contains("scoped proposal"), "{done:?}");
    assert_eq!(page.matches("scoped proposal").count(), 1, "{done:?}");
    assert!(page.contains("1 proposal"), "{done:?}");
    assert!(done.warnings.is_empty(), "{done:?}");
    let calls = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert!(calls.iter().any(|(line, _)| line.contains("/trail-map?outcome=fixed")), "{calls:?}");
    assert!(calls.iter().any(|(line, _)| line.contains("/trail-map/proposals?outcome=fixed")), "{calls:?}");
    assert!(calls.iter().any(|(line, _)| line.contains("/trails ")), "{calls:?}");
    assert!(!calls.iter().any(|(line, _)| line.contains("/trail-map/places/")), "{calls:?}");
    server.abort();
}

#[tokio::test]
async fn work_writes_are_lines_without_a_pager_and_name_unavailable_evidence() {
    use ants_tui::cmd::task::{Filter, TaskCommand};
    let (url, _, server) = recording(|line, body| {
        if line.contains("/tasks/requests") {
            let request: serde_json::Value = serde_json::from_slice(body).unwrap();
            return Some(serde_json::json!({"request_id": request["id"], "by": request["by"], "outcome": {"outcome": "applied", "task": "work-t", "last": 5}}));
        }
        if line.contains("/tasks/work-t/history") {
            return Some(serde_json::json!({"task": work_task("work-t", vec![], false), "last": 5, "items": [], "events": []}));
        }
        if line.contains("/review-blockers") {
            return Some(serde_json::json!({"request_id": Uuid::nil(), "by": "alice", "route": "person", "outcome": "review_blockers", "reviews": []}));
        }
        if line.contains("/boards/work/tasks") {
            return Some(serde_json::json!({"items": [work_task("work-t", vec![], false)], "next_cursor": null}));
        }
        if line.contains("/boards ") || line.contains("/boards?") {
            return Some(serde_json::json!({"items": [work_board("work")], "next_cursor": null}));
        }
        None
    }).await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(&api, exec::Job::Task(TaskCommand::Undefer { id: "work-t".parse().unwrap() })).await.unwrap();
    assert_eq!(done.line, "work-t [open] P2 unassigned: T work-t");
    assert!(done.page.is_none(), "{done:?}");
    for job in [
        TaskCommand::Show { id: "work-t".parse().unwrap(), json: false },
        TaskCommand::List { filter: Filter::default(), all: false, state: None, json: false },
    ] {
        let show = matches!(&job, TaskCommand::Show { .. });
        let done = work_done(&api, exec::Job::Task(job)).await.unwrap();
        if show {
            assert!(done.warnings.iter().any(|w| w.contains("open questions unavailable")), "{done:?}");
        }
        assert!(done.warnings.iter().any(|w| w.contains("colony") || w.contains("resume")), "{done:?}");
    }
    server.abort();
}

#[tokio::test]
async fn work_trail_ratings_are_paged_once_per_trail_and_shown_in_the_table() {
    use ants_tui::trail::Job;
    let (url, mut received, server) = recording(|line, _| {
        if line.contains("/trail-runs ") || line.contains("/trail-runs?") {
            return Some(serde_json::json!({"items": [work_run(1), work_run(2), work_run(3)], "next_cursor": null}));
        }
        if line.contains("/trails/work-trail/ratings") {
            let run = if line.contains("cursor") { 3 } else { 1 };
            let rating = ants_proto::TrailRating {
                trail: "work-trail".parse().unwrap(),
                conductor: "dev".parse().unwrap(),
                run: work_run(run).run,
                outcome: ants_proto::RatingOutcome::Worked,
                task: "work".into(),
                why: "stored".into(),
                script: "a".repeat(64),
                untrusted: false,
                at: Utc::now(),
            };
            return Some(
                serde_json::json!({"items": [rating], "next_cursor": if run == 1 { Some("older+/") } else { None }}),
            );
        }
        None
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let done = work_done(&api, exec::Job::Trail(Job::Runs)).await.unwrap();
    let page = done.page.unwrap();
    assert!(page.lines().next().unwrap().contains("RATED"), "{page}");
    for line in page.lines().skip(1) {
        assert_eq!(line.contains("worked"), !line.contains(&work_run(2).run.to_string()), "{page}");
    }
    let requests = std::iter::from_fn(|| received.try_recv().ok()).collect::<Vec<_>>();
    let ratings = requests.iter().filter(|(line, _)| line.contains("/ratings")).collect::<Vec<_>>();
    assert_eq!(ratings.len(), 2, "{ratings:?}");
    assert!(ratings[1].0.contains("older%2B%2F"), "{ratings:?}");
    server.abort();
}

fn work_run(n: u8) -> ants_proto::TrailRun {
    ants_proto::TrailRun {
        run: Uuid::from_u128(n.into()).to_string().parse().unwrap(),
        conductor: "dev".parse().unwrap(),
        route: vec![ants_proto::TrailLeg {
            trail: Some("work-trail".parse().unwrap()),
            local: false,
            at: None,
            phases: vec![],
            script: String::new(),
            args: serde_json::Value::Null,
            first_call: 0,
            started_at: Utc::now(),
            steps: 0,
            via: ants_proto::LegVia::default(),
            outcome: None,
        }],
        returns: vec![],
        detours: vec![],
        navigation: None,
        goal: None,
        explored: 0,
        owner: Some("owner".parse().unwrap()),
        thread: ThreadId::generate(),
        parent: None,
        spends_from: None,
        grants: vec![],
        origin: ants_proto::provider::Origin {
            by: ants_proto::provider::Starter::Human { user: "alice".parse().unwrap() },
            channel: None,
        },
        untrusted_task: false,
        work_branch: None,
        limits: ants_proto::TrailLimits::default(),
        state: ants_proto::RunState::Running,
        phase: None,
        steps: 0,
        turns: 0,
        started_at: Utc::now(),
        updated_at: Utc::now(),
        ended_at: None,
        last_end_at: None,
        rated_at: None,
        stopped_at: None,
    }
}

#[test]
fn work_trail_snapshot_burst_queues_only_one_refresh() {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Boards, Opening(1)), Wanted::new(Part::Views, Opening(1))]);
    host.steps = Some(ants_tui::steps::Shown { thread: ThreadId::generate(), ants: Vec::new(), heard: 0 });
    let before = host.jobs.len();
    for n in 0..300 {
        host.event(Event::Change(ants_proto::api::Change {
            scope: Scope::new("trail-runs").unwrap(),
            kind: EntityKind::TrailProgress,
            key: format!("run{n}.end"),
            rev: n + 1,
            op: ChangeOp::Put,
            body: Some(serde_json::json!({})),
        }));
    }
    assert!(host.jobs.len() <= before + 1, "queued {} reads", host.jobs.len() - before);
}

struct Quiet;

impl Events for Quiet {
    fn next(&mut self, _: Option<Duration>) -> ants_client::api::Pending<'_, Result<ApiEvent, ApiError>> {
        Box::pin(std::future::pending())
    }
}

fn review_device() -> (crate::remote::Device, String) {
    let account = nkeys::KeyPair::new_account();
    let key = nkeys::KeyPair::new_user();
    let token = jwt_role(&account, &key, "alice", false, true, None);
    let device = crate::remote::Device {
        human: "alice".parse().unwrap(),
        account: account.public_key(),
        jwt: token.clone(),
        key,
        path: "x".into(),
    };
    (device, token)
}

#[tokio::test]
async fn held_orders_and_decisions_are_read_and_answers_are_signed() {
    let (device, token) = review_device();
    let order = ants_proto::AdminOrder::new(
        "pa".parse().unwrap(),
        "m1".parse().unwrap(),
        "dev-a".parse().unwrap(),
        ants_proto::AdminOp::Pause,
        token.clone(),
    );
    let request = ants_proto::ApprovalRequest::new(
        "dev-a".parse().unwrap(),
        ThreadId::generate(),
        ants_proto::ToolCall { kind: "execute".into(), title: "cargo test".into(), ..Default::default() },
        vec![ants_proto::Verdict::AllowOnce],
        Duration::from_secs(3600),
    );
    let decision = ants_proto::api::AssistantDecision {
        assistant: "pa".parse().unwrap(),
        act: ants_proto::Act::Decision {
            ant: request.ant.clone(),
            request_id: request.id,
            verdict: ants_proto::Verdict::AllowOnce,
        },
        request,
        sent_at: Utc::now(),
    };
    let (held_order, held_decision) = (order.clone(), decision.clone());
    let (url, mut received, server) = recording(move |line, body| {
        if line.contains("/assistant/held") {
            Some(serde_json::json!({"orders":[held_order],"decisions":[held_decision]}))
        } else if line.starts_with("PUT") && line.contains("/confirmations") {
            Some(serde_json::from_slice(body).unwrap())
        } else {
            None
        }
    })
    .await;
    let api = HttpApi::new(&url).unwrap().with_device(token, device.key.clone());
    let mut host = HttpHost::new(api, "colony".into(), device.human.clone()).with_device(device.clone());
    host.watch(&[Wanted::new(Part::Feed, Opening(7))]);
    host.opening.insert(Part::Views, Opening(8));
    host.connected = true;
    host.events = Some(Box::new(Quiet));
    host.held(Opening(8));
    let mut model =
        ants_tui::model::Model::new(live::State::new(device.human.clone(), Duration::from_secs(60)), "real".into());
    let update = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let update = host.next().await;
            if matches!(&update, Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } if matches!(event.as_ref(), ants_tui::watched::ViewEvent::Held(ants_tui::held::Event::Read(Ok(_))))) {
                break update;
            }
            if let Update::Read { value: Read::Value(HostEvent::Feed(event)), .. } = update {
                model.take(*event, Utc::now());
            }
        }
    })
    .await
    .unwrap();
    let Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } = update else { panic!("{update:?}") };
    let ants_tui::watched::ViewEvent::Held(ants_tui::held::Event::Read(Ok(orders))) = *event else {
        panic!("wrong held event")
    };
    assert_eq!(orders.as_slice(), std::slice::from_ref(&order));
    assert_eq!(ants_tui::held::items(&model.data).len(), 1);
    let acts = ants_tui::held::acts(&model.data, &decision.request);
    assert_eq!(acts.len(), 1);
    let item = ants_tui::held::Item::Order(Box::new(order.clone()));
    host.start(Request {
        id: Uuid::now_v7(),
        command: Command::Other(Action::Answer(ants_tui::held::Answer {
            held: item,
            answer: ants_proto::ActAnswer::Deny,
        })),
    });
    let update = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let update = host.next().await;
            if matches!(&update, Update::Outcome { .. }) {
                break update;
            }
        }
    })
    .await
    .unwrap();
    let Update::Outcome { result, detail, .. } = update else { panic!("{update:?}") };
    assert!(result.is_ok(), "{result:?}");
    assert!(
        matches!(detail, Some(Read::Value(HostEvent::Viewed(event))) if matches!(event.as_ref(), ants_tui::watched::ViewEvent::Held(ants_tui::held::Event::Done(_, _))))
    );
    let mut written = Vec::new();
    while let Ok((line, body)) = received.try_recv() {
        if line.starts_with("PUT") && line.contains("/confirmations") {
            written.push(serde_json::from_slice::<ants_proto::Confirmations>(&body).unwrap());
        }
    }
    server.abort();
    assert_eq!(written.len(), 1);
    assert_eq!(written[0].acts[0].answer, ants_proto::ActAnswer::Deny);
    assert_eq!(written[0].acts[0].act, ants_proto::Act::Order { machine: order.machine, ant: order.ant, id: order.id });
    written[0].verify(&ants_proto::confirmations_key(&device.human), &device.account, Utc::now()).unwrap();
}

#[tokio::test]
async fn assistant_allow_reports_rules_without_printing_the_device_credential() {
    let (device, token) = review_device();
    let record = ants_proto::PreAllow::new(
        device.human.clone(),
        "pa".parse().unwrap(),
        vec!["dev-a/execute:cargo test*".into()],
        Utc::now(),
        token.clone(),
    );
    let (url, _, server) = recording(move |line, _| {
        if line.contains("/pre-allow") {
            Some(serde_json::to_value(&record).unwrap())
        } else if line.contains("/assistants/alice") {
            Some(serde_json::json!({"human":"alice","assistant":"pa","verified":true,"signer_revoked":false}))
        } else {
            None
        }
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let mut model =
        ants_tui::model::Model::new(live::State::new(device.human.clone(), Duration::from_secs(60)), "real".into());
    model.follow_drafts();
    model.ui.bar.focused = true;
    model.ui.bar.set_text("/assistant allow");
    let Some(Action::Run(job, _)) = model.key(ants_tui::model::Key::Enter, Utc::now()) else {
        panic!("no assistant job")
    };
    let update = command(
        api,
        "colony".into(),
        device.human.clone(),
        Some(device),
        Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) },
    )
    .await
    .unwrap();
    let Update::Outcome {
        detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))), ..
    } = update
    else {
        panic!("{update:?}")
    };
    let done = outcome.result.unwrap();
    server.abort();
    assert!(done.line.contains("dev-a/execute:cargo test*"), "{done:?}");
    assert!(!done.line.contains(&token), "{done:?}");
    assert!(!done.line.starts_with('{'), "{done:?}");
}

#[tokio::test]
async fn the_open_thread_reads_its_marks_done_muting_and_spend() {
    let thread = ThreadId::generate();
    let (read_thread, shown_thread) = (thread.clone(), thread.clone());
    let (url, _, server) = recording(move |line, _| {
        if line.contains("/marks") {
            let mut marks = ants_proto::ThreadMarks::default();
            marks.pin(&read_thread);
            Some(serde_json::to_value(marks).unwrap())
        } else if line.contains("/done?thread=") {
            Some(serde_json::to_value(ants_proto::ThreadDone::new(
                read_thread.clone(),
                "alice".parse().unwrap(),
                ants_proto::LogSeq::of_stream(3),
            )).unwrap())
        } else if line.contains("/notifications/") {
            Some(serde_json::json!({"muted":{read_thread.to_string():"2026-12-31T00:00:00Z"}}))
        } else if line.contains("/spend?thread=") {
            Some(serde_json::json!({"items":[{"ant":"dev-a","thread":read_thread,"spent":{"tokens":10,"cost":1.25},"total":{"tokens":20,"cost":2.5}}],"next_cursor":null}))
        } else {
            None
        }
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let mut host = HttpHost::new(api, "colony".into(), "alice".parse().unwrap());
    host.connected = true;
    host.events = Some(Box::new(Quiet));
    host.watch(&[Wanted {
        part: Part::Views,
        opening: Opening(8),
        views: Some(ants_tui::host::Views { open: Some(shown_thread.clone()), ..Default::default() }),
    }]);
    let update = pane_value(&mut host, |event| {
        matches!(event, ants_tui::watched::ViewEvent::Acted(ants_tui::acts::Acted::About(_, _)))
    })
    .await;
    server.abort();
    let Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } = update else { panic!("{update:?}") };
    let ants_tui::watched::ViewEvent::Acted(ants_tui::acts::Acted::About(thread, result)) = *event else {
        panic!("wrong open thread event")
    };
    assert_eq!(thread, shown_thread);
    let about = result.unwrap();
    assert!(about.marks.pinned.contains_key(&thread));
    assert_eq!(about.done.unwrap().thread_id, thread);
    assert!(about.muted.is_some());
    assert_eq!(about.spend.unwrap()[0].ant.as_str(), "dev-a");
}

#[tokio::test]
async fn tree_reads_links_and_spend_including_threads_known_only_from_links() {
    let root = ThreadId::generate();
    let child = ThreadId::generate();
    let linked = ThreadId::generate();
    let (read_root, read_child, read_linked) = (root.clone(), child.clone(), linked.clone());
    let (url, mut received, server) = recording(move |line, _| {
        if line.contains("/links") {
            Some(serde_json::json!([{"from":"dev-a","to":"dev-b","on":read_linked}]))
        } else if line.contains("/spend?thread=") {
            let thread = if line.contains(&read_linked.to_string()) { &read_linked } else if line.contains(&read_child.to_string()) { &read_child } else { &read_root };
            Some(serde_json::json!({"items":[{"ant":"dev-a","thread":thread,"spent":{"tokens":10,"cost":1.25},"total":{"tokens":20,"cost":2.5}}],"next_cursor":null}))
        } else { None }
    }).await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted {
        part: Part::Views,
        opening: Opening(8),
        views: Some(ants_tui::host::Views {
            tree: Some((root.clone(), vec![root.clone(), child.clone()])),
            ..Default::default()
        }),
    }]);
    let update = pane_value(&mut host, |event| {
        matches!(event, ants_tui::watched::ViewEvent::Tree(ants_tui::tree::Event::Read(..)))
    })
    .await;
    let Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } = update else { panic!("{update:?}") };
    let ants_tui::watched::ViewEvent::Tree(ants_tui::tree::Event::Read(got, Some(links), Some(spend))) = *event else {
        panic!("wrong tree")
    };
    assert_eq!(got, root);
    assert_eq!(links[0].on, Some(linked.clone()));
    assert_eq!(spend.len(), 3);
    assert!(spend.iter().all(|r| r.spent.cost == 1.25 && r.total.cost == 2.5));
    let mut calls = Vec::new();
    while let Ok((line, _)) = received.try_recv() {
        calls.push(line);
    }
    server.abort();
    assert!(calls.iter().any(|line| line.contains(&format!("spend?thread={linked}"))), "{calls:?}");
}

#[tokio::test]
async fn an_applied_setting_rereads_the_pane_without_reopening_it() {
    let (device, token) = review_device();
    let ant: UserId = "dev-a".parse().unwrap();
    let model = std::sync::Arc::new(std::sync::Mutex::new("gpt-5".to_owned()));
    let stored = model.clone();
    let (url, mut received, server) = recording(move |line, body| {
        if line.starts_with("POST") && line.contains("/admin-orders") {
            let order: ants_proto::AdminOrder = serde_json::from_slice(body).unwrap();
            let mut outcome = serde_json::json!({"id":order.id,"machine":order.machine,"ant":order.ant,"op":order.op,"state":"applied","decided_at":Utc::now()});
            if order.op == ants_proto::AdminOp::ReadSettings {
                outcome["result"] = serde_json::json!({"fields":{"model":*stored.lock().unwrap()},"hidden":[]});
            } else { *stored.lock().unwrap() = "gpt-6".into(); }
            Some(outcome)
        } else if line.contains("/ants/dev-a/orders") {
            Some(serde_json::json!({"items":[],"next_cursor":null}))
        } else if line.contains("/ants/dev-a/settings") {
            Some(serde_json::json!({}))
        } else if line.contains("/ants/dev-a") {
            Some(serde_json::json!({"ant":"dev-a","machine":"m1","instance":"i","harness":"copilot","capabilities":[],"started_at":Utc::now(),"heartbeat_at":Utc::now(),"activity":"idle","handling":0,"harnesses":0,"version":"0.17.0","perms":ants_proto::PERMISSIONS_VERSION}))
        } else { None }
    }).await;
    let api = HttpApi::new(&url).unwrap().with_device(token, device.key.clone());
    let mut host = HttpHost::new(api, "colony".into(), device.human.clone()).with_device(device);
    host.connected = true;
    host.events = Some(Box::new(Quiet));
    host.watch(&[Wanted {
        part: Part::Views,
        opening: Opening(8),
        views: Some(ants_tui::host::Views { settings: Some((ant.clone(), true)), ..Default::default() }),
    }]);
    let first = pane_value(&mut host, |event| {
        matches!(event, ants_tui::watched::ViewEvent::Settings(ants_tui::settings::Event::Read(_, Ok(_))))
    })
    .await;
    let Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } = first else { panic!("{first:?}") };
    let ants_tui::watched::ViewEvent::Settings(ants_tui::settings::Event::Read(_, Ok(first))) = *event else {
        panic!("wrong read")
    };
    assert_eq!(first.read.unwrap().settings.fields["model"], "gpt-5");
    let op = ants_tui::settings::order(
        &serde_json::from_value(serde_json::json!({"fields":{"model":"gpt-5"},"hidden":[]})).unwrap(),
        None,
        &["model = gpt-6".parse().unwrap()],
    );
    host.start(Request {
        id: Uuid::now_v7(),
        command: Command::Other(Action::Settings(ants_tui::settings::Ask::Set(ant.clone(), "m1".parse().unwrap(), op))),
    });
    let update = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let update = host.next().await;
            if matches!(&update, Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } if matches!(event.as_ref(), ants_tui::watched::ViewEvent::Settings(ants_tui::settings::Event::Read(_, Ok(read))) if read.read.as_ref().is_some_and(|r| r.settings.fields["model"] == "gpt-6"))) {
                break update;
            }
        }
    }).await.unwrap();
    assert!(matches!(update, Update::Read { .. }));
    let mut ops = Vec::new();
    while let Ok((line, body)) = received.try_recv() {
        if line.starts_with("POST") && line.contains("/admin-orders") {
            let order: ants_proto::AdminOrder = serde_json::from_slice(&body).unwrap();
            ops.push(order.op);
        }
    }
    server.abort();
    assert_eq!(ops.len(), 3);
    assert_eq!(ops[0], ants_proto::AdminOp::ReadSettings);
    assert_eq!(ops[2], ants_proto::AdminOp::ReadSettings);
}

#[tokio::test]
async fn inline_images_are_fetched_checked_encoded_and_redrawn() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (device, token) = review_device();
    let png = data_encoding::BASE64
        .decode(b"iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEUlEQVR4nGP4z8DA8B+MgBgAHfAD/dPQfSYAAAAASUVORK5CYII=")
        .unwrap();
    let attachment = ants_tui::attachments::reference("shot.png", "image/png", &png).unwrap();
    let message = ants_proto::Envelope::new(device.human.clone(), "dev-a".parse().unwrap(), "look");
    let listed =
        ants_client::attachments::listed(std::slice::from_ref(&attachment), |id| message.attachment_handle(id))
            .remove(0);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (send, mut received) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(stream.read_u8().await.unwrap());
            }
            let headers = String::from_utf8(bytes).unwrap();
            let line = headers.lines().next().unwrap().to_owned();
            let _ = send.send(line);
            let (kind, body) = if headers.to_ascii_lowercase().contains("accept: application/octet-stream") {
                ("application/octet-stream", png.clone())
            } else {
                ("application/json", serde_json::to_vec(&attachment).unwrap())
            };
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
        }
    });
    let api = HttpApi::new(&url).unwrap().with_device(token, device.key.clone());
    let mut host = HttpHost::new(api, "colony".into(), device.human.clone())
        .with_device(device)
        .with_images(Some(ants_tui::images::Picker::halfblocks()));
    host.connected = true;
    host.events = Some(Box::new(Quiet));
    let wanted = Wanted {
        part: Part::Views,
        opening: Opening(8),
        views: Some(ants_tui::host::Views { images: vec![listed.clone()], ..Default::default() }),
    };
    host.watch(std::slice::from_ref(&wanted));
    let update = pane_value(&mut host, |event| matches!(event, ants_tui::watched::ViewEvent::Image(..))).await;
    let Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } = update else { panic!("{update:?}") };
    assert!(matches!(*event, ants_tui::watched::ViewEvent::Image(handle, Some(_)) if handle == listed.handle));
    host.watch(&[wanted]);
    assert!(host.images.iter().any(|image| image.handle == listed.handle));
    host.start(Request { id: Uuid::now_v7(), command: Command::RedrawImages });
    let update = pane_value(&mut host, |event| matches!(event, ants_tui::watched::ViewEvent::Image(..))).await;
    let Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } = update else { panic!("{update:?}") };
    assert!(matches!(*event, ants_tui::watched::ViewEvent::Image(handle, Some(_)) if handle == listed.handle));
    let mut calls = Vec::new();
    while let Ok(line) = received.try_recv() {
        if line.contains("/attachments/") {
            calls.push(line);
        }
    }
    server.abort();
    assert_eq!(calls.len(), 4, "{calls:?}");
    assert!(calls.iter().all(|line| line.contains(&format!("attachments/{}", listed.handle.id))), "{calls:?}");
}

struct ProbeQuiet;
impl ants_client::api::Events for ProbeQuiet {
    fn next(&mut self, wait: Option<Duration>) -> ants_client::api::Pending<'_, Result<ApiEvent, ApiError>> {
        Box::pin(async move {
            tokio::time::sleep(wait.unwrap_or(Duration::from_secs(1))).await;
            Err(ApiError::TimedOut)
        })
    }
}

async fn probe_settings_drive(host: &mut HttpHost, seconds: u64) -> Vec<String> {
    use ants_tui::settings::{Event, Sent};
    use ants_tui::watched::ViewEvent;
    let mut got = Vec::new();
    let end = tokio::time::Instant::now() + Duration::from_secs(seconds);
    while let Ok(update) = tokio::time::timeout_at(end, host.next()).await {
        let value = match update {
            Update::Read { value, .. } => Some(value),
            Update::Outcome { detail, .. } => detail,
            _ => None,
        };
        if let Some(Read::Value(HostEvent::Viewed(view))) = value
            && let ViewEvent::Settings(event) = *view
        {
            got.push(match event {
                Event::Read(_, Ok(r)) => format!("read {:?} stale {:?}", r.read.map(|r| r.settings.fields), r.stale),
                Event::Read(_, Err(e)) => format!("read failed {e}"),
                Event::Listed(_, l) => format!("listed {:?}", l.map(|l| l.len())),
                Event::Sent(_, Sent::Applied(_)) => "applied".into(),
                Event::Sent(_, s) => format!("sent {s:?}"),
            });
        }
    }
    got
}

#[tokio::test]
async fn applied_settings_are_reread_without_reopening_the_pane() {
    use ants_tui::settings::Ask;
    let account = nkeys::KeyPair::new_account();
    let key = nkeys::KeyPair::new_user();
    let token = jwt_role(&account, &key, "alice", false, true, None);
    let model = std::sync::Arc::new(std::sync::Mutex::new("gpt-5".to_owned()));
    let read_model = std::sync::Arc::new(std::sync::Mutex::new("gpt-5".to_owned()));
    let (url, mut received, server) = recording(move |line, body| {
        let now = Utc::now();
        if line.starts_with("POST") && line.contains("/admin-orders") {
            let order: ants_proto::AdminOrder = serde_json::from_slice(body).unwrap();
            let mut outcome = serde_json::json!({"id":order.id,"machine":order.machine,"ant":order.ant,"op":order.op,
                "state":"applied","decided_at":now});
            if order.op == ants_proto::AdminOp::ReadSettings {
                *read_model.lock().unwrap() = model.lock().unwrap().clone();
                outcome["result"] = serde_json::json!({"fields":{"model":*model.lock().unwrap()},"hidden":[]});
            } else {
                *model.lock().unwrap() = "gpt-6".into();
            }
            return Some(outcome);
        }
        if line.contains("/ants/dev-a/orders") {
            return Some(serde_json::json!({"items":[{"id":Uuid::now_v7(),"machine":"m1","ant":"dev-a","op":ants_proto::AdminOp::ReadSettings,
                "state":"applied","decided_at":now,"result":{"fields":{"model":*read_model.lock().unwrap()},"hidden":[]}}],"next_cursor":null}));
        }
        if line.contains("/ants/dev-a/settings") {
            return Some(serde_json::json!({}));
        }
        if line.contains("/ants/dev-a") {
            return Some(serde_json::json!({"ant":"dev-a","machine":"m1","instance":"i","harness":"copilot","capabilities":[],
                "started_at":now,"heartbeat_at":now,"activity":"idle","handling":0,"harnesses":0,"version":"0.17.0",
                "perms":ants_proto::PERMISSIONS_VERSION}));
        }
        None
    })
    .await;
    let device = crate::remote::Device {
        human: "alice".parse().unwrap(),
        account: account.public_key(),
        jwt: token.clone(),
        key: nkeys::KeyPair::from_seed(&key.seed().unwrap()).unwrap(),
        path: "x".into(),
    };
    let api = HttpApi::new(&url).unwrap().with_device(token, key);
    let mut host = HttpHost::new(api, "colony".into(), "alice".parse().unwrap());
    host.device = Some(device);
    let ant: UserId = "dev-a".parse().unwrap();
    let watch = |host: &mut HttpHost, read| {
        host.watch(&[Wanted {
            part: Part::Views,
            opening: Opening(8),
            views: Some(ants_tui::host::Views { settings: Some((ant.clone(), read)), ..Default::default() }),
        }]);
    };
    let ops = |received: &mut tokio::sync::mpsc::UnboundedReceiver<(String, Vec<u8>)>| {
        let mut ops = Vec::new();
        while let Ok((line, body)) = received.try_recv() {
            if line.starts_with("POST") && line.contains("/admin-orders") {
                let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                ops.push(v["op"].to_string());
            }
        }
        ops
    };
    watch(&mut host, true);
    host.connecting = None;
    host.retry = None;
    host.connected = true;
    host.events = Some(Box::new(ProbeQuiet));
    let opened = probe_settings_drive(&mut host, 1).await;
    println!("PROBE opened: {opened:?} orders {:?}", ops(&mut received));
    let op: ants_proto::AdminOp = ants_tui::settings::order(
        &serde_json::from_value(serde_json::json!({"fields":{"model":"gpt-5"},"hidden":[]})).unwrap(),
        None,
        &["model = gpt-6".parse().unwrap()],
    );
    let set = Action::Settings(Ask::Set(ant.clone(), "m1".parse().unwrap(), op));
    host.start(Request { id: Uuid::now_v7(), command: Command::Other(set) });
    watch(&mut host, false);
    println!("PROBE connected {}", host.connected);
    let after = probe_settings_drive(&mut host, 11).await;
    println!("PROBE after set: {after:?} orders {:?}", ops(&mut received));
    host.start(Request { id: Uuid::now_v7(), command: Command::Other(Action::Settings(Ask::Read(ant.clone()))) });
    let control = probe_settings_drive(&mut host, 1).await;
    println!("PROBE control read: {control:?} orders {:?}", ops(&mut received));
    assert!(control.iter().any(|e| e.contains("gpt-6")), "control");
    server.abort();
    assert!(after.iter().any(|e| e.contains("gpt-6")), "the pane keeps the old value: {after:?}");
}

#[tokio::test]
async fn assistant_allow_reads_rules_as_text_without_exposing_the_device_credential() {
    let account = nkeys::KeyPair::new_account();
    let key = nkeys::KeyPair::new_user();
    let token = jwt(&account, &key, "alice", false);
    let rules = vec!["dev-a/execute:cargo test*".to_owned()];
    let record =
        ants_proto::PreAllow::new("alice".parse().unwrap(), "pa".parse().unwrap(), rules, Utc::now(), token.clone());
    let (url, _received, server) = recording(move |line, _| {
        if line.contains("/pre-allow") {
            return Some(serde_json::to_value(&record).unwrap());
        }
        line.contains("/assistants/alice")
            .then(|| serde_json::json!({"human":"alice","assistant":"pa","verified":true,"signer_revoked":false}))
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let device = crate::remote::Device {
        human: "alice".parse().unwrap(),
        account: account.public_key(),
        jwt: token.clone(),
        key,
        path: "x".into(),
    };
    let mut model =
        ants_tui::model::Model::new(live::State::new("alice".parse().unwrap(), Duration::from_secs(60)), "real".into());
    model.follow_drafts();
    model.ui.bar.focused = true;
    model.ui.bar.set_text("/assistant allow");
    let action = model.key(ants_tui::model::Key::Enter, Utc::now());
    let Some(Action::Run(job, _)) = action else { panic!("no job: {action:?}") };
    let done = exec_done(
        command(
            api,
            "colony".into(),
            "alice".parse().unwrap(),
            Some(device),
            Request { id: Uuid::now_v7(), command: Command::Run(job, String::new()) },
        )
        .await
        .unwrap(),
    );
    server.abort();
    println!(
        "PROBE assistant line starts {:?} page {:?} credential {}",
        done.line.chars().take(90).collect::<String>(),
        done.page.is_some(),
        done.line.contains(&token)
    );
    assert!(!done.line.contains(&token), "the status line shows the device's credential");
    assert!(!done.line.starts_with('{'), "raw JSON");
}

fn exec_done(update: Update) -> exec::Done {
    let Update::Outcome {
        detail: Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(_, outcome)))), ..
    } = update
    else {
        panic!("not finished")
    };
    outcome.result.unwrap()
}

#[tokio::test]
async fn host_feeds_held_tree_and_image_views() {
    use ants_tui::watched::ViewEvent;
    let account = nkeys::KeyPair::new_account();
    let key = nkeys::KeyPair::new_user();
    let token = jwt_role(&account, &key, "alice", false, true, None);
    let order = ants_proto::AdminOrder::new(
        "pa".parse().unwrap(),
        "m1".parse().unwrap(),
        "dev-a".parse().unwrap(),
        ants_proto::AdminOp::Pause,
        token.clone(),
    );
    let held = order.clone();
    let (url, mut received, server) = recording(move |line, _| {
        if line.contains("/assistant/held") {
            return Some(serde_json::json!({"orders":[held],"decisions":[]}));
        }
        if line.contains("/links") {
            return Some(serde_json::json!([]));
        }
        if line.starts_with("GET") && line.contains("/confirmations") {
            return None;
        }
        if line.starts_with("PUT") && line.contains("/confirmations") {
            return Some(serde_json::json!({}));
        }
        line.starts_with("GET").then(|| serde_json::json!({"items":[],"next_cursor":null}))
    })
    .await;
    let device = crate::remote::Device {
        human: "alice".parse().unwrap(),
        account: account.public_key(),
        jwt: token.clone(),
        key: nkeys::KeyPair::from_seed(&key.seed().unwrap()).unwrap(),
        path: "x".into(),
    };
    let api = HttpApi::new(&url).unwrap().with_device(token, key);
    let mut host = HttpHost::new(api, "colony".into(), "alice".parse().unwrap());
    host.device = Some(device);
    let thread = ThreadId::generate();
    let image: ants_client::attachments::Listed = serde_json::from_value(serde_json::json!({
        "id": Uuid::now_v7(), "name":"shot.png","size":3,"mime":"image/png","media_type":"image/png",
        "sha256":"00".repeat(32),"digest":"00".repeat(32),"object":"o","handle":format!("dev-a.inbox.alice.{}", Uuid::now_v7())
    })).map_err(|e| println!("PROBE image fixture: {e}")).ok().unwrap_or_else(|| panic!("fixture"));
    host.watch(&[Wanted {
        part: Part::Views,
        opening: Opening(8),
        views: Some(ants_tui::host::Views {
            tree: Some((thread.clone(), vec![thread.clone()])),
            images: vec![image],
            ..Default::default()
        }),
    }]);
    host.connecting = None;
    host.retry = None;
    host.connected = true;
    host.events = Some(Box::new(ProbeQuiet));
    host.start(Request {
        id: Uuid::now_v7(),
        command: Command::Other(Action::Answer(ants_tui::held::Answer {
            held: ants_tui::held::Item::Order(Box::new(order)),
            answer: ants_proto::ActAnswer::Confirm,
        })),
    });
    let (mut views, mut outcomes) = (Vec::new(), Vec::new());
    let end = tokio::time::Instant::now() + Duration::from_secs(17);
    while let Ok(update) = tokio::time::timeout_at(end, host.next()).await {
        match update {
            Update::Read { value: Read::Value(HostEvent::Viewed(view)), .. } => views.push(match *view {
                ViewEvent::Held(_) => "held",
                ViewEvent::Tree(_) => "tree",
                ViewEvent::Image(..) => "image",
                ViewEvent::Credentials(_) => "credentials",
                _ => "other",
            }),
            Update::Outcome { result, detail, .. } => outcomes.push((result.map(|_| ()), detail.is_some())),
            _ => {}
        }
    }

    let mut lines = Vec::new();
    while let Ok((line, _)) = received.try_recv() {
        lines.push(line);
    }
    println!("PROBE views {views:?}\nPROBE answer {outcomes:?}\nPROBE requests {lines:#?}");
    server.abort();
    assert!(views.contains(&"credentials"), "control");
    assert!(outcomes.iter().any(|(result, detail)| result.is_ok() && *detail), "{outcomes:?}");
    for want in ["held", "tree", "image"] {
        assert!(views.contains(&want), "never fed: {want}; {views:?}");
    }
}

async fn held_tree_updates(
    host: &mut HttpHost,
    model: &mut ants_tui::model::Model,
    root: &ThreadId,
    linked: &ThreadId,
    ant: &UserId,
    request: &ants_proto::ApprovalRequest,
) -> (bool, bool) {
    use ants_tui::watched::ViewEvent;
    let mut seen = (false, false);
    for _ in 0..8 {
        let update = tokio::time::timeout(Duration::from_secs(3), host.next()).await.unwrap();
        match update {
            Update::Read { value: Read::Value(HostEvent::Feed(event)), .. } => {
                model.take(*event, Utc::now());
            }
            Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } => {
                if let ViewEvent::Tree(ants_tui::tree::Event::Read(got, Some(links), Some(spend))) = event.as_ref() {
                    assert_eq!(got, root);
                    assert_eq!(links[0].on, Some(linked.clone()));
                    assert_eq!(&spend[0].thread, linked);
                    assert_eq!(spend[0].spent.tokens, 10);
                    seen.1 = true;
                }
                if matches!(event.as_ref(), ViewEvent::Held(_)) {
                    seen.0 = true;
                }
                model.view_event(*event, Utc::now());
            }
            _ => {}
        }
        if seen == (true, true) && model.data.live.held.contains_key(&(ant.clone(), request.id)) {
            break;
        }
    }
    seen
}

#[tokio::test]
async fn held_decisions_tree_links_and_spend_reach_the_model_and_answers_refresh() {
    use ants_tui::watched::ViewEvent;
    let account = nkeys::KeyPair::new_account();
    let key = nkeys::KeyPair::new_user();
    let token = jwt_role(&account, &key, "alice", false, true, None);
    let human: UserId = "alice".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    let assistant: UserId = "pa".parse().unwrap();
    let root = ThreadId::generate();
    let linked = ThreadId::generate();
    let mut request = ants_proto::ApprovalRequest::new(
        ant.clone(),
        root.clone(),
        ants_proto::ToolCall::default(),
        vec![],
        Duration::from_secs(60),
    );
    request.human = Some(human.clone());
    let decision = ants_proto::api::AssistantDecision {
        assistant: assistant.clone(),
        act: ants_proto::Act::Decision {
            ant: ant.clone(),
            request_id: request.id,
            verdict: ants_proto::Verdict::AllowOnce,
        },
        request: request.clone(),
        sent_at: Utc::now(),
    };
    let held = serde_json::json!({"orders": [], "decisions": [decision]});
    let reports = serde_json::json!({"items":[{"ant":ant,"thread":linked,"spent":{"tokens":10,"cost":0.5},"total":{"tokens":20,"cost":1.0}}],"next_cursor":null});
    let links = serde_json::json!([{"from":human,"to":ant,"on":linked}]);
    let (url, mut received, server) = recording(move |line, _| {
        if line.contains("/assistant/held") {
            Some(held.clone())
        } else if line.contains("/links") {
            Some(links.clone())
        } else if line.contains("/spend") {
            Some(reports.clone())
        } else if line.starts_with("GET") && line.contains("/confirmations") {
            None
        } else {
            Some(serde_json::json!({}))
        }
    })
    .await;
    let device = crate::remote::Device {
        human: human.clone(),
        account: account.public_key(),
        jwt: token.clone(),
        key: nkeys::KeyPair::from_seed(&key.seed().unwrap()).unwrap(),
        path: "x".into(),
    };
    let api = HttpApi::new(&url).unwrap().with_device(token, key);
    let mut host = HttpHost::new(api, "colony".into(), human.clone()).with_device(device);
    host.connected = true;
    host.events = Some(Box::new(ProbeQuiet));
    host.opening.insert(Part::Views, Opening(2));
    host.opening.insert(Part::Feed, Opening(3));
    host.held(Opening(2));
    host.tree(Opening(2), root.clone(), vec![root.clone()]);
    let mut model = ants_tui::model::Model::new(live::State::new(human, Duration::from_secs(60)), "test".into());
    assert_eq!(held_tree_updates(&mut host, &mut model, &root, &linked, &ant, &request).await, (true, true));
    assert_eq!(model.data.live.held[&(ant.clone(), request.id)][0].assistant, assistant);
    assert!(ants_tui::held::items(&model.data).iter().any(|item| item.id() == request.id));
    let answer = ants_tui::held::Answer {
        held: ants_tui::held::Item::Decision(Box::new(ants_tui::held::Decision {
            request: request.clone(),
            act: model.data.live.held[&(ant.clone(), request.id)][0].clone(),
        })),
        answer: ants_proto::ActAnswer::Deny,
    };
    host.start(Request { id: Uuid::now_v7(), command: Command::Other(Action::Answer(answer.clone())) });
    let mut done = false;
    for _ in 0..8 {
        let update = tokio::time::timeout(Duration::from_secs(3), host.next()).await.unwrap();
        if let Update::Outcome { detail: Some(Read::Value(HostEvent::Viewed(event))), .. } = update
            && let ViewEvent::Held(ants_tui::held::Event::Done(got, result)) = *event
        {
            assert_eq!(*got, answer);
            assert!(result.unwrap().starts_with("denied"));
            done = true;
            break;
        }
    }
    assert!(done);
    assert!(host.held.is_some_and(|next| next <= Instant::now()));
    let calls: Vec<_> = std::iter::from_fn(|| received.try_recv().ok()).map(|(line, _)| line).collect();
    assert!(calls.iter().any(|line| line.contains(&format!("spend?thread={linked}"))), "{calls:?}");
    assert!(calls.iter().any(|line| line.starts_with("PUT") && line.contains("/confirmations")), "{calls:?}");
    server.abort();
}

fn apply_host_outcome_to_model(model: &mut ants_tui::model::Model, update: Update) {
    let Update::Outcome { detail, .. } = update else { panic!("{update:?}") };
    match detail {
        Some(Read::Value(HostEvent::Viewed(event))) => drop(model.view_event(*event, Utc::now())),
        Some(Read::Value(HostEvent::Feed(event))) => drop(model.take(*event, Utc::now())),
        Some(other) => panic!("{other:?}"),
        None => {}
    }
}

#[tokio::test]
async fn a_second_tool_request_can_be_answered_after_the_first() {
    let (device, _) = review_device();
    let (url, mut received, server) =
        recording(move |line, _| line.contains("/decision").then(|| serde_json::json!({}))).await;
    let api = HttpApi::new(&url).unwrap();
    let ask = |title: &str| {
        ants_proto::ApprovalRequest::new(
            "dev-a".parse().unwrap(),
            ThreadId::generate(),
            ants_proto::ToolCall { kind: "execute".into(), title: title.into(), ..Default::default() },
            vec![ants_proto::Verdict::AllowOnce, ants_proto::Verdict::Reject],
            Duration::from_secs(3600),
        )
    };
    let (first, second) = (ask("cargo test"), ask("git push"));
    let mut model =
        ants_tui::model::Model::new(live::State::new(device.human.clone(), Duration::from_secs(60)), "real".into());
    let now = Utc::now();
    model.take(live::Event::Approval(ants_tui::tools::Update::Pending(first.clone())), now);
    let decide =
        |model: &mut ants_tui::model::Model| (0..3).find_map(|_| model.key(ants_tui::model::Key::Char('a'), now));
    let Some(action @ Action::Decide(..)) = decide(&mut model) else { panic!("the first is not decided") };
    let update = command(
        api,
        "colony".into(),
        device.human.clone(),
        Some(device),
        Request { id: Uuid::now_v7(), command: Command::Other(action) },
    )
    .await
    .unwrap();
    assert!(matches!(&update, Update::Outcome { result: Ok(_), .. }), "{update:?}");
    assert!(received.try_recv().unwrap().0.contains("/decision"));
    apply_host_outcome_to_model(&mut model, update);
    model.take(live::Event::Approval(ants_tui::tools::Update::Resolved(first, ants_tui::tools::State::Expired)), now);
    server.abort();
    model.take(live::Event::Approval(ants_tui::tools::Update::Pending(second)), now);
    let again = decide(&mut model);
    assert!(
        matches!(again, Some(Action::Decide(..))),
        "second: {again:?}, still storing: {:?}",
        model.asking().map(|asking| asking.storing)
    );
}

#[tokio::test]
async fn disconnected_refusals_end_all_pending_actions() {
    let order = ants_proto::AdminOrder::new(
        "pa".parse().unwrap(),
        "m1".parse().unwrap(),
        "dev-a".parse().unwrap(),
        ants_proto::AdminOp::Pause,
        "x",
    );
    let actions = [
        (
            "held answer",
            Action::Answer(ants_tui::held::Answer {
                held: ants_tui::held::Item::Order(Box::new(order)),
                answer: ants_proto::ActAnswer::Confirm,
            }),
        ),
        (
            "credentials",
            Action::Credentials(ants_tui::credentials::Order::Approve("dev-a".parse().unwrap(), "k".into())),
        ),
        (
            "settings",
            Action::Settings(ants_tui::settings::Ask::Set(
                "dev-a".parse().unwrap(),
                "m1".parse().unwrap(),
                ants_proto::AdminOp::Pause,
            )),
        ),
        ("tldr", Action::Summarise(ants_tui::catchup::Ask::Tldr { thread: ThreadId::generate(), ahead: false })),
        ("digest", Action::Summarise(ants_tui::catchup::Ask::Digest(Utc::now()))),
        ("search", Action::Search(ants_tui::search_filter::Search::default())),
        ("allow all", Action::AllowAll(Vec::new())),
    ];
    for (name, action) in actions {
        let mut host =
            HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
        host.start(Request { id: Uuid::now_v7(), command: Command::Other(action) });
        let update = host.jobs.next().await.unwrap();
        let Update::Outcome { result: Err(why), detail, .. } = update else { panic!("{update:?}") };
        assert!(why.contains("disconnected"), "{why}");
        assert!(detail.is_some(), "{name}: {why}");
    }
}

#[tokio::test]
async fn decision_failures_and_batch_outcomes_always_reach_the_model() {
    let (device, _) = review_device();
    let request = || {
        ants_proto::ApprovalRequest::new(
            "dev-a".parse().unwrap(),
            ThreadId::generate(),
            ants_proto::ToolCall { kind: "execute".into(), title: "cargo test".into(), ..Default::default() },
            vec![ants_proto::Verdict::AllowOnce, ants_proto::Verdict::Reject],
            Duration::from_secs(3600),
        )
    };
    let first = request();
    let second = request();
    let failed_id = first.id.to_string();
    let (url, _, _, server) = recording_statuses(move |line, _| {
        line.contains("/decision").then(|| {
            if line.contains(&failed_id) {
                (503, serde_json::json!({"error": "down"}))
            } else {
                (200, serde_json::json!({}))
            }
        })
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let mut model =
        ants_tui::model::Model::new(live::State::new(device.human.clone(), Duration::from_secs(60)), "real".into());
    let now = Utc::now();
    model.take(live::Event::Approval(ants_tui::tools::Update::Pending(first.clone())), now);
    let action = model.key(ants_tui::model::Key::Char('a'), now).unwrap();
    let run = |api, action| {
        command(
            api,
            "colony".into(),
            device.human.clone(),
            Some(device.clone()),
            Request { id: Uuid::now_v7(), command: Command::Other(action) },
        )
    };
    let failed = run(api.clone(), action).await.unwrap();
    let Update::Outcome { result: Err(_), detail: Some(Read::Value(HostEvent::Feed(event))), .. } = &failed else {
        panic!("{failed:?}");
    };
    assert!(matches!(**event, live::Event::Decided(Err(_))));
    apply_host_outcome_to_model(&mut model, failed);
    assert!(model.asking().is_none());
    model.take(live::Event::Approval(ants_tui::tools::Update::Pending(second.clone())), now);
    model.key(ants_tui::model::Key::Down, now);
    assert!(
        matches!(model.key(ants_tui::model::Key::Char('a'), now), Some(Action::Decide(approval, _)) if approval.id == second.id)
    );
    let failed = run(api.clone(), Action::AllowAll(vec![first.clone()])).await.unwrap();
    assert!(matches!(failed, Update::Outcome { result: Err(_), detail: Some(Read::Value(HostEvent::Feed(_))), .. }));
    let stored = run(api, Action::AllowAll(vec![first, second])).await.unwrap();
    let Update::Outcome { result: Ok(_), detail: Some(Read::Value(HostEvent::Feed(event))), .. } = stored else {
        panic!("{stored:?}")
    };
    assert!(
        matches!(*event, live::Event::Decided(Ok(line)) if line.contains("allowed once 1 of 2") && line.contains("1 failed"))
    );
    server.abort();
}
