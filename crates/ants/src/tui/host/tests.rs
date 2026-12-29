//! Tests the HTTP chat host against recorded SSE frames and a real service.

use super::*;

async fn recording(
    response: impl Fn(&str, &[u8]) -> Option<serde_json::Value> + Send + 'static,
) -> (String, tokio::sync::mpsc::UnboundedReceiver<(String, Vec<u8>)>, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (send, received) = tokio::sync::mpsc::unbounded_channel();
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
            let (status, body) =
                response(&line, &body).map_or(("404 Not Found", String::new()), |value| ("200 OK", value.to_string()));
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });
    (url, received, server)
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

#[tokio::test]
async fn one_signed_stream_reconnects_with_its_cursor_and_writes_are_signed() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let received = requests.clone();
    let service = tokio::spawn(async move {
        for _ in 0..5 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(stream.read_u8().await.unwrap());
            }
            let text = String::from_utf8(bytes).unwrap();
            let headers = text.lines().collect::<Vec<_>>();
            let line = String::from(headers[0]);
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
            } else if line.starts_with("GET /v1/colonies/colony/device-keys?") {
                let response = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{\"items\":[]}";
                stream.write_all(response).await.unwrap();
            } else {
                let signature = String::from(
                    *headers.iter().find(|line| line.to_ascii_lowercase().starts_with("x-ants-signature:")).unwrap(),
                );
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
        }
    });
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
    service.await.unwrap();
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
    real_service_answers_once(&js, &mut host).await;
    server.abort();
    ants_test_support::remove_scratch(&dir);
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
        ants_proto::CHANNELS_BUCKET,
        ants_proto::ATTEMPTS_BUCKET,
        ants_proto::COLONY_BUCKET,
        ants_proto::NOTIFY_BUCKET,
        ants_proto::TEAMS_BUCKET,
        ants_proto::IDENTITIES_BUCKET,
        ants_proto::SESSIONS_BUCKET,
        ants_proto::MACHINES_BUCKET,
        ants_proto::BOARDS_BUCKET,
        ants_proto::TASKS_BUCKET,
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
    let header = data_encoding::BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let now = u64::try_from(Utc::now().timestamp()).unwrap();
    let user = name.parse().unwrap();
    let permissions = if service {
        ants_proto::Permissions::for_server()
    } else {
        ants_proto::Permissions::for_user(&user, ants_proto::Role::Human)
    };
    let mut tags = if service {
        vec![ants_proto::SERVER_TAG.to_owned()]
    } else {
        vec![format!("ants-device:{}", Uuid::new_v5(&Uuid::NAMESPACE_OID, key.public_key().as_bytes()))]
    };
    tags.push(ants_proto::PERMISSIONS_VERSION.tag());
    if let Some(xkey) = xkey {
        tags.push(format!("ants-xkey:{}", xkey.public_key()));
    }
    let payload = serde_json::json!({"iss":account.public_key(),"sub":key.public_key(),"name":name,"iat":now,"nats":{"type":"user","tags":tags,"version":2,"pub":{"allow":permissions.publish},"sub":{"allow":permissions.subscribe}}});
    let signed = format!("{header}.{}", data_encoding::BASE64URL_NOPAD.encode(payload.to_string().as_bytes()));
    format!("{signed}.{}", data_encoding::BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()))
}
