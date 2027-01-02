//! Real HTTP tests for shared thread metadata, channels, notification preferences and filtered history.

use super::*;
use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::{
    ChannelAdminOutcome, ChannelAdminReply, ChannelAdminRequest, ChannelEntry, ChannelOp, ChannelPost,
    ChannelReadMarkers, ChannelWrite, Envelope, HumanEntry, LogSeq, NotifyPrefs, ReadMarker, Sealed, SealedKey, Team,
    TeamDirectory, ThreadId, ThreadMarks, ThreadSummary, ThreadTitle, UserId,
};

async fn call(
    f: &Fixture,
    method: &str,
    path: &str,
    jwt: &str,
    key: &KeyPair,
    body: &[u8],
    rev: Option<&str>,
) -> (StatusCode, HeaderMap, Value) {
    let mut request = signed(method, path, jwt, key, body);
    if let Some(rev) = rev {
        request.headers_mut().insert("if-match", rev.parse().unwrap());
    }
    if method == "POST"
        && let Some(id) =
            serde_json::from_slice::<Value>(body).ok().and_then(|body| body["id"].as_str().map(str::to_owned))
    {
        request.headers_mut().insert("idempotency-key", id.parse().unwrap());
    }
    f.call(request).await
}

struct ChatFixture {
    f: Fixture,
    js: async_nats::jetstream::Context,
    alice: KeyPair,
    bob: KeyPair,
    ant: KeyPair,
    web: KeyPair,
    jwt: String,
    bob_jwt: String,
    ant_jwt: String,
    web_jwt: String,
    thread: ThreadId,
    message: Envelope,
    other: Envelope,
    missing: Uuid,
}

async fn chat_fixture(nats: &ants_test_support::NatsServer) -> ChatFixture {
    let mut f = Fixture::new().await;
    f.with_bus(nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.to_owned(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    for bucket in
        [ants_proto::READ_BUCKET, ants_proto::THREADS_BUCKET, ants_proto::REACTIONS_BUCKET, ants_proto::LINKS_BUCKET]
    {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.to_owned(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let alice = KeyPair::new_user();
    let bob = KeyPair::new_user();
    let ant = KeyPair::new_user();
    let web = KeyPair::new_user();
    let jwt = f.jwt(&alice, "alice", "human");
    let bob_jwt = f.jwt(&bob, "bob", "human");
    let ant_jwt = f.jwt(&ant, "dev-a", "ant");
    let web_jwt = f.jwt(&web, "alice", "web");
    let thread = ThreadId::generate();
    let from = "dev-a".parse().unwrap();
    let to = "dev-b".parse().unwrap();
    let message = Envelope::on_thread(thread.clone(), from, to, "between ants");
    js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    let other =
        Envelope::on_thread(ThreadId::generate(), "dev-c".parse().unwrap(), "dev-d".parse().unwrap(), "private");
    js.publish(other.subject(), serde_json::to_vec(&other).unwrap().into()).await.unwrap().await.unwrap();
    let missing = Uuid::now_v7();
    ChatFixture { f, js, alice, bob, ant, web, jwt, bob_jwt, ant_jwt, web_jwt, thread, message, other, missing }
}

#[tokio::test]
async fn messaging_chat_markers_reactions_links_and_live_states() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let c = chat_fixture(&nats).await;
    chat_markers(&c).await;
    chat_reactions(&c).await;
    chat_live_states(&c).await;
    chat_links(&c).await;
}

async fn chat_markers(c: &ChatFixture) {
    let ChatFixture { f, alice, bob, web, jwt, bob_jwt, web_jwt, .. } = c;
    let marks = f.path("/channel-marks/alice");
    let inbox = f.path("/read-marks/alice");
    assert_eq!(call(f, "GET", &marks, bob_jwt, bob, b"", None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(call(f, "PUT", &marks, bob_jwt, bob, b"{}", None).await.0, StatusCode::FORBIDDEN);
    let (status, headers, value) = call(f, "GET", &marks, web_jwt, web, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, serde_json::to_value(ChannelReadMarkers::default()).unwrap());
    assert_eq!(headers["etag"], "0");
    assert_eq!(call(f, "PUT", &marks, web_jwt, web, b"{}", None).await.0, StatusCode::OK);
    let channel_revision = call(f, "PUT", &marks, jwt, alice, br#"{"channels":{}}"#, None).await.1["etag"].clone();
    assert_eq!(call(f, "PUT", &marks, jwt, alice, b"{}", None).await.1["etag"], channel_revision);
    let mut channels = ChannelReadMarkers::default();
    channels.mark(&"ops".parse().unwrap(), LogSeq::of_stream(7));
    let bytes = serde_json::to_vec(&channels).unwrap();
    assert_eq!(call(f, "PUT", &marks, jwt, alice, &bytes, Some("\"0\"")).await.0, StatusCode::CONFLICT);
    let (status, headers, value) = call(f, "PUT", &marks, jwt, alice, &bytes, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, serde_json::to_value(&channels).unwrap());
    let revision = headers["etag"].to_str().unwrap();
    assert_eq!(call(f, "PUT", &marks, jwt, alice, &bytes, Some(revision)).await.1["etag"], revision);
    assert_eq!(
        call(f, "GET", &inbox, jwt, alice, b"", None).await.2,
        serde_json::to_value(ReadMarker::default()).unwrap()
    );
    let (status, headers, _) = call(f, "PUT", &inbox, jwt, alice, br#"{"below":0,"read":[]}"#, None).await;
    assert_eq!(status, StatusCode::OK);
    let inbox_revision = headers["etag"].clone();
    assert_eq!(call(f, "PUT", &inbox, jwt, alice, b"{}", None).await.1["etag"], inbox_revision);
    assert_eq!(call(f, "GET", &marks, jwt, alice, b"", None).await.2, value);

    let mut marker_stream = sse(f, alice, jwt, "&scope=read-marks:alice", Uuid::new_v4(), None).await;
    let (marker_cursor, _, snapshot) = initial_event(marker_stream.body_mut()).await;
    assert!(
        snapshot["entities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entity| entity["kind"] == "channel_read_markers" && entity["key"] == "alice.chan")
    );
    let marker_cursor = marker_cursor.unwrap();
    let marker = ReadMarker { below: LogSeq::of_stream(3), ..Default::default() };
    let (status, headers, _) = call(f, "PUT", &inbox, jwt, alice, &serde_json::to_vec(&marker).unwrap(), None).await;
    assert_eq!(status, StatusCode::OK);
    let inbox_revision = headers["etag"].clone();
    assert_eq!(
        call(f, "PUT", &inbox, jwt, alice, br#"{"below":3,"read":[]}"#, Some(inbox_revision.to_str().unwrap())).await.1
            ["etag"],
        inbox_revision
    );
    assert_eq!(call(f, "PUT", &inbox, jwt, alice, b"{}", Some("\"0\"")).await.0, StatusCode::CONFLICT);
    let (live_cursor, name, change) = event(marker_stream.body_mut()).await;
    assert!(live_cursor.is_some());
    assert_eq!(
        (name.as_str(), change["kind"].as_str(), change["key"].as_str()),
        ("change", Some("read_marker"), Some("alice"))
    );
    let mut replay = sse(f, alice, jwt, "&scope=read-marks:alice", Uuid::new_v4(), Some(&marker_cursor)).await;
    let (_, name, change) = initial_event(replay.body_mut()).await;
    assert_eq!((name.as_str(), change["key"].as_str()), ("change", Some("alice")));
    assert_eq!(
        sse(f, bob, bob_jwt, "&scope=read-marks:alice", Uuid::new_v4(), None).await.status(),
        StatusCode::FORBIDDEN
    );
}

async fn chat_reactions(c: &ChatFixture) {
    let ChatFixture { f, alice, bob, ant, web, jwt, bob_jwt, ant_jwt, web_jwt, message, other, missing, .. } = c;
    let list = f.path(&format!("/reactions?message={}&message={}&message={}", message.id, other.id, missing));
    assert_eq!(call(f, "GET", &list, jwt, alice, b"", None).await.2[message.id.to_string()], json!([]));
    let (status, _, value) = call(f, "GET", &list, ant_jwt, ant, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert!(value.get(message.id.to_string()).is_some());
    assert!(value.get(other.id.to_string()).is_none());
    assert!(value.get(missing.to_string()).is_none());
    assert_eq!(call(f, "GET", &f.path("/reactions"), jwt, alice, b"", None).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(
        call(f, "GET", &f.path("/reactions?message=invalid"), jwt, alice, b"", None).await.0,
        StatusCode::BAD_REQUEST
    );
    let mut reactions = sse(f, alice, jwt, "&scope=reactions", Uuid::new_v4(), None).await;
    let (reaction_cursor, _, snapshot) = initial_event(reactions.body_mut()).await;
    assert!(reaction_cursor.is_none());
    assert!(snapshot["entities"].as_array().unwrap().is_empty());
    let mut mixed = sse(f, alice, jwt, "&scope=reactions&scope=read-marks:alice", Uuid::new_v4(), None).await;
    let mut snapshots = std::collections::BTreeMap::new();
    for _ in 0..2 {
        let (token, name, snapshot) = initial_event(mixed.body_mut()).await;
        assert_eq!(name, "snapshot");
        assert!(snapshots.insert(snapshot["scope"].as_str().unwrap().to_owned(), token).is_none());
    }
    assert!(snapshots["reactions"].is_none());
    let mixed_cursor = snapshots["read-marks:alice"].as_deref().unwrap();
    let decoded = f
        .service
        .state
        .cursor
        .decode_colony(
            mixed_cursor,
            &f.service.state.server,
            &f.account.public_key(),
            &principal(f, alice, jwt).cursor(),
        )
        .unwrap();
    assert!(!decoded.scopes.contains_key("reactions"));
    assert!(decoded.scopes.contains_key("read-marks:alice"));
    let mut ant_reactions = sse(f, ant, ant_jwt, "&scope=reactions", Uuid::new_v4(), None).await;
    initial_event(ant_reactions.body_mut()).await;
    let change = ants_proto::ReactionChange::new("eyes".parse().unwrap(), false);
    let request = ants_proto::ReactionsRequest::change("alice".parse().unwrap(), other.id, change.clone());
    let bytes = serde_json::to_vec(&request).unwrap();
    assert_eq!(call(f, "POST", &f.path("/reactions"), web_jwt, web, &bytes, None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(call(f, "POST", &f.path("/reactions"), bob_jwt, bob, &bytes, None).await.0, StatusCode::FORBIDDEN);
    let (status, _, value) = call(f, "POST", &f.path("/reactions"), jwt, alice, &bytes, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["outcome"], json!({"outcome":"applied","changed":true}));
    let (cursor, name, value) = event(reactions.body_mut()).await;
    assert!(cursor.is_none());
    assert_eq!((name.as_str(), value["kind"].as_str()), ("change", Some("reaction")));
    assert_eq!(value["body"]["message"], other.id.to_string());
    assert!(event(mixed.body_mut()).await.0.is_none());
    let repeat = call(f, "POST", &f.path("/reactions"), jwt, alice, &bytes, None).await;
    assert_eq!(repeat.2["outcome"]["changed"], true);
    let request = ants_proto::ReactionsRequest::change(
        "dev-a".parse().unwrap(),
        message.id,
        ants_proto::ReactionChange::new("check".parse().unwrap(), false),
    );
    let (status, _, value) =
        call(f, "POST", &f.path("/reactions"), ant_jwt, ant, &serde_json::to_vec(&request).unwrap(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (_, name, value) = event(ant_reactions.body_mut()).await;
    assert_eq!((name.as_str(), value["body"]["message"].as_str()), ("change", Some(message.id.to_string().as_str())));
    let (_, name, value) = event(reactions.body_mut()).await;
    assert_eq!((name.as_str(), value["body"]["message"].as_str()), ("change", Some(message.id.to_string().as_str())));
    let mut reopened = sse(f, alice, jwt, "&scope=reactions", Uuid::new_v4(), Some(mixed_cursor)).await;
    let (cursor, name, value) = initial_event(reopened.body_mut()).await;
    assert!(cursor.is_none());
    assert_eq!(name, "snapshot");
    assert!(value["entities"].as_array().unwrap().is_empty());
    let (status, _, value) = call(f, "GET", &list, jwt, alice, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value[other.id.to_string()][0]["by"], json!(["alice"]));
    let change = ants_proto::ReactionChange::new("eyes".parse().unwrap(), true);
    let request = ants_proto::ReactionsRequest::change("alice".parse().unwrap(), other.id, change);
    let (status, _, value) =
        call(f, "POST", &f.path("/reactions"), jwt, alice, &serde_json::to_vec(&request).unwrap(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["outcome"]["changed"], true);
    let (_, name, value) = event(reactions.body_mut()).await;
    assert_eq!((name.as_str(), value["op"].as_str()), ("change", Some("delete")));
    assert!(value.get("body").is_none());
}

async fn chat_live_states(c: &ChatFixture) {
    let ChatFixture { f, alice, ant, jwt, ant_jwt, thread, .. } = c;
    let mut title_stream = sse(f, alice, jwt, "&scope=thread-states:alice", Uuid::new_v4(), None).await;
    initial_event(title_stream.body_mut()).await;
    let mut ant_states = sse(f, ant, ant_jwt, "&scope=thread-states:dev-a", Uuid::new_v4(), None).await;
    initial_event(ant_states.body_mut()).await;
    let title = ThreadTitle::new(thread.clone(), "Live title", "alice".parse().unwrap()).unwrap();
    let path = f.path(&format!("/threads/{thread}/title"));
    assert_eq!(call(f, "PUT", &path, jwt, alice, &serde_json::to_vec(&title).unwrap(), None).await.0, StatusCode::OK);
    let (_, name, value) = event(title_stream.body_mut()).await;
    assert_eq!(
        (name.as_str(), value["key"].as_str(), value["body"]["title"].as_str()),
        ("change", Some(format!("title.{thread}").as_str()), Some("Live title"))
    );
    let (_, name, value) = event(ant_states.body_mut()).await;
    assert_eq!((name.as_str(), value["key"].as_str()), ("change", Some(format!("title.{thread}").as_str())));
    let summary = ThreadSummary {
        thread_id: thread.clone(),
        text: "Live summary".into(),
        by: "dev-a".parse().unwrap(),
        asker: "alice".parse().unwrap(),
        at: Utc::now(),
        upto: LogSeq::of_stream(1),
        tokens: 2,
    };
    let path = f.path(&format!("/threads/{thread}/summary"));
    assert_eq!(call(f, "PUT", &path, jwt, alice, &serde_json::to_vec(&summary).unwrap(), None).await.0, StatusCode::OK);
    let (_, name, value) = event(title_stream.body_mut()).await;
    assert_eq!(
        (name.as_str(), value["key"].as_str(), value["body"]["text"].as_str()),
        ("change", Some(format!("summary.{thread}").as_str()), Some("Live summary"))
    );
    let mut reopened = sse(f, alice, jwt, "&scope=thread-states:alice", Uuid::new_v4(), None).await;
    let (_, _, snapshot) = initial_event(reopened.body_mut()).await;
    let entities = snapshot["entities"].as_array().unwrap();
    assert!(entities.iter().any(|e| e["key"] == format!("summary.{thread}")));
    let mut ant_reopened = sse(f, ant, ant_jwt, "&scope=thread-states:dev-a", Uuid::new_v4(), None).await;
    let (_, _, snapshot) = initial_event(ant_reopened.body_mut()).await;
    assert!(snapshot["entities"].as_array().unwrap().iter().all(|e| e["key"] != format!("summary.{thread}")));
}

async fn chat_links(c: &ChatFixture) {
    let ChatFixture { f, js, alice, jwt, thread, .. } = c;
    let links = DirectKv::new(js, None, ants_proto::LINKS_BUCKET).await.unwrap();
    links
        .put(
            &ants_proto::link_key(&"dev-a".parse().unwrap(), thread, &"dev-b".parse().unwrap()),
            thread.to_string().into_bytes(),
        )
        .await
        .unwrap();
    let path = f.path(&format!("/threads/{thread}/links"));
    let (status, _, value) = call(f, "GET", &path, jwt, alice, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, json!([{"from":"dev-a","to":"dev-b","on":thread.to_string()}]));
    assert_eq!(
        call(f, "GET", &f.path(&format!("/threads/{}/links", ThreadId::generate())), jwt, alice, b"", None).await.2,
        json!([])
    );
}

#[tokio::test]
async fn messaging_marker_and_thread_state_scopes_resync_gaps_and_epoch() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let c = chat_fixture(&nats).await;
    let ChatFixture { f, alice, jwt, thread, .. } = &c;
    let marker = ReadMarker { below: LogSeq::of_stream(3), ..Default::default() };
    call(f, "PUT", &f.path("/read-marks/alice"), jwt, alice, &serde_json::to_vec(&marker).unwrap(), None).await;
    let title = ThreadTitle::new(thread.clone(), "Fresh title", "alice".parse().unwrap()).unwrap();
    call(
        f,
        "PUT",
        &f.path(&format!("/threads/{thread}/title")),
        jwt,
        alice,
        &serde_json::to_vec(&title).unwrap(),
        None,
    )
    .await;
    for scope in ["read-marks:alice", "thread-states:alice"] {
        let selector = format!("&scope={scope}");
        let mut first = sse(f, alice, jwt, &selector, Uuid::new_v4(), None).await;
        let (token, name, snapshot) = initial_event(first.body_mut()).await;
        assert_eq!(name, "snapshot");
        assert!(!snapshot["entities"].as_array().unwrap().is_empty());
        let token = token.unwrap();
        let mut cursor = f
            .service
            .state
            .cursor
            .decode_colony(&token, &f.service.state.server, &f.account.public_key(), &principal(f, alice, jwt).cursor())
            .unwrap();
        cursor.scopes.get_mut(scope).unwrap().pos = 1000;
        let stale = f.service.state.cursor.colony(&cursor).unwrap();
        let mut response = sse(f, alice, jwt, &selector, Uuid::new_v4(), Some(&stale)).await;
        let (id, name, value) = initial_event(response.body_mut()).await;
        assert_eq!(
            (id, name.as_str(), value["scope"].as_str(), value["reason"].as_str()),
            (None, "resync_required", Some(scope), Some("gap"))
        );
        let (id, name, value) = event(response.body_mut()).await;
        assert!(id.is_some());
        assert_eq!((name.as_str(), value["scope"].as_str()), ("snapshot", Some(scope)));
        assert!(!value["entities"].as_array().unwrap().is_empty());
    }
    let selector = "&scope=read-marks:alice&scope=thread-states:alice";
    let mut first = sse(f, alice, jwt, selector, Uuid::new_v4(), None).await;
    let mut token = None;
    for _ in 0..2 {
        let (cursor, name, _) = initial_event(first.body_mut()).await;
        assert_eq!(name, "snapshot");
        token = Some(cursor.unwrap());
    }
    let token = token.unwrap();
    f.service.restore(&f.account.public_key()).unwrap();
    let mut response = sse(f, alice, jwt, selector, Uuid::new_v4(), Some(&token)).await;
    let mut scopes = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let (id, name, value) = initial_event(response.body_mut()).await;
        assert_eq!(
            (id, name.as_str(), value["scope"].as_str(), value["reason"].as_str()),
            (None, "resync_required", value["scope"].as_str(), Some("epoch"))
        );
        assert!(scopes.insert(value["scope"].as_str().unwrap().to_owned()));
    }
    assert_eq!(scopes, ["read-marks:alice".to_owned(), "thread-states:alice".to_owned()].into());
    for _ in 0..2 {
        let (id, name, value) = event(response.body_mut()).await;
        assert!(id.is_some());
        assert_eq!(name, "snapshot");
        assert!(scopes.remove(value["scope"].as_str().unwrap()));
    }
    assert!(scopes.is_empty());
}

#[tokio::test]
async fn messaging_reaction_batch_limit_is_the_same_over_tls_http2_and_http1() {
    use rustls::pki_types::pem::PemObject as _;
    use std::io::BufReader;
    use tokio_rustls::{TlsConnector, rustls};

    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let c = chat_fixture(&nats).await;
    let f = &c.f;
    let dir = f.state.join("tls");
    std::fs::create_dir(&dir).unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    std::fs::write(&key_path, cert.key_pair.serialize_pem()).unwrap();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\ntls_cert = \"{}\"\ntls_key = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        f.account.public_key(), cert_path.display(), key_path.display(), dir.join("state").display(), nats.url, f.state.join("bus.creds").display()
    )).unwrap();
    let service = Service::new(config).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let accepting = service.clone();
    let task = tokio::spawn(async move { accepting.accept(listener).await.unwrap() });
    for protocol in ["h2", "http/1.1"] {
        let mut roots = rustls::RootCertStore::empty();
        let pem = cert.cert.pem();
        let mut pem = BufReader::new(pem.as_bytes());
        roots.add(rustls::pki_types::CertificateDer::pem_reader_iter(&mut pem).next().unwrap().unwrap()).unwrap();
        #[expect(deprecated, reason = "keep the explicit ring provider without a second TLS backend")]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![protocol.as_bytes().to_vec()];
        let connector = TlsConnector::from(Arc::new(config));
        for count in [100, 101] {
            let ids =
                std::iter::repeat_with(Uuid::now_v7).take(count).map(|id| format!("message={id}")).collect::<Vec<_>>();
            let path = f.path(&format!("/reactions?{}", ids.join("&")));
            let mut request = signed("GET", &path, &c.jwt, &c.alice, b"");
            // Keep a large header list below the 32 KiB HTTP/2 limit as device JWTs and the batch URI grow.
            let headers: usize =
                request.headers().iter().map(|(name, value)| name.as_str().len() + value.len() + 32).sum();
            let path_size = path.len() + 32 + 3 * 32 + "GET".len() + "https".len() + address.to_string().len();
            let padding_header = "x-test-padding".len() + 32;
            let padding = 28_000 - headers - path_size - padding_header;
            assert!(padding >= 8_000, "the test still adds a large header: {padding}");
            request.headers_mut().insert("x-test-padding", "x".repeat(padding).parse().unwrap());
            let tls = connector
                .connect(
                    rustls::pki_types::ServerName::try_from("localhost").unwrap(),
                    TcpStream::connect(address).await.unwrap(),
                )
                .await
                .unwrap();
            if protocol == "h2" {
                let (mut sender, conn) =
                    hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls)).await.unwrap();
                let connection = tokio::spawn(conn);
                let response = sender.send_request(request).await.unwrap();
                reaction_batch_response(response, count).await;
                connection.abort();
                continue;
            }
            let (mut sender, conn) = http1::handshake(TokioIo::new(tls)).await.unwrap();
            let connection = tokio::spawn(conn);
            let response = sender.send_request(request).await.unwrap();
            reaction_batch_response(response, count).await;
            connection.abort();
        }
    }
    task.abort();
}

async fn reaction_batch_response(response: Response<hyper::body::Incoming>, count: usize) {
    assert_eq!(response.status(), if count == 100 { StatusCode::OK } else { StatusCode::BAD_REQUEST });
    let body = response.collect().await.unwrap().to_bytes();
    let value: Value = serde_json::from_slice(&body).unwrap();
    if count == 100 {
        assert_eq!(value, json!({}));
    } else {
        assert_eq!(value["code"], "invalid_request");
    }
}

#[tokio::test]
async fn messaging_metadata_does_not_recompute_home() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let colony = service.colony(&f.account.public_key()).unwrap();
    let human = "alice".parse().unwrap();
    let watch = colony.home_watch(js, None, &human);
    let mut reader = watch.subscribe();
    messaging::HomeWatch::read(&mut reader).await.unwrap();
    assert_eq!(colony.home_scans(&human), 1);
    let thread = ThreadId::generate();
    let title = ThreadTitle::new(thread.clone(), "Home ignores this", human.clone()).unwrap();
    let summary = ThreadSummary {
        thread_id: thread.clone(),
        text: "Also ignored".into(),
        by: "dev-a".parse().unwrap(),
        asker: human.clone(),
        at: Utc::now(),
        upto: LogSeq::of_stream(1),
        tokens: 2,
    };
    let kv = DirectKv::new(js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    kv.put(&ants_proto::title_key(&thread), serde_json::to_vec(&title).unwrap()).await.unwrap();
    kv.put(&ants_proto::summary_key(&thread), serde_json::to_vec(&summary).unwrap()).await.unwrap();
    ants_test_support::quiet_for(Duration::from_millis(1200), "title and summary must not invalidate Home").await;
    assert_eq!(colony.home_scans(&human), 1);
    let marks = ThreadMarks::default();
    kv.put(&ants_proto::marks_key(&human), serde_json::to_vec(&marks).unwrap()).await.unwrap();
    ants_test_support::eventually("a human mark invalidates Home", async || colony.home_scans(&human) > 1).await;
    drop(reader);
    drop(watch);
    task.abort();
    let _ = task.await;
}

fn channel_message_id(id: Uuid, channel: &str, rev: u64) -> String {
    format!("{id}-{channel}-{rev}")
}

#[tokio::test]
async fn messaging_metadata_channels_and_notifications_enforce_roles_and_revisions() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.to_owned(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    js.create_stream(ants_daemon::hub::threads_config()).await.unwrap();
    for bucket in [ants_proto::CHANNELS_BUCKET, ants_proto::NOTIFY_BUCKET] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.to_owned(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let alice = KeyPair::new_user();
    let bob = KeyPair::new_user();
    let ant = KeyPair::new_user();
    let web = KeyPair::new_user();
    let assistant = KeyPair::new_user();
    let alice_jwt = f.jwt(&alice, "alice", "human");
    let bob_jwt = f.jwt(&bob, "bob", "human");
    let ant_jwt = f.jwt(&ant, "dev-a", "ant");
    let web_jwt = f.jwt(&web, "alice", "web");
    let assistant_jwt = f.jwt(&assistant, "pa", "assistant");
    let thread = assert_done_refusals(&f, &js, &alice, &alice_jwt).await;
    let title_path = f.path(&format!("/threads/{thread}/title"));
    let summary_path = f.path(&format!("/threads/{thread}/summary"));
    let aggregate = f.path(&format!("/threads/{thread}"));
    let body = serde_json::to_vec(&ThreadTitle::new(thread.clone(), "Shared title", "alice".parse().unwrap()).unwrap())
        .unwrap();
    let (status, headers, _) = call(&f, "GET", &title_path, &alice_jwt, &alice, b"", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(headers["etag"], "\"0\"");
    assert_eq!(call(&f, "GET", &aggregate, &ant_jwt, &ant, b"", None).await.2["thread_id"], thread.to_string());
    assert_eq!(call(&f, "PUT", &title_path, &web_jwt, &web, &body, None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(call(&f, "PUT", &title_path, &bob_jwt, &bob, &body, None).await.0, StatusCode::FORBIDDEN);
    let (status, headers, value) = call(&f, "PUT", &title_path, &alice_jwt, &alice, &body, Some("\"0\"")).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let rev = headers["etag"].to_str().unwrap().to_owned();
    assert_eq!(call(&f, "DELETE", &title_path, &alice_jwt, &alice, b"", Some("\"0\"")).await.0, StatusCode::CONFLICT);
    assert_eq!(call(&f, "GET", &title_path, &ant_jwt, &ant, b"", None).await.2["title"], "Shared title");
    assert!(call(&f, "GET", &aggregate, &alice_jwt, &alice, b"", None).await.1.get("etag").is_none());
    let renamed = ThreadTitle::new(thread.clone(), "Renamed", "bob".parse().unwrap()).unwrap();
    let renamed_body = serde_json::to_vec(&renamed).unwrap();
    assert_eq!(call(&f, "PUT", &title_path, &bob_jwt, &bob, &renamed_body, Some(&rev)).await.0, StatusCode::OK);
    assert_eq!(call(&f, "PUT", &title_path, &bob_jwt, &bob, &renamed_body, Some(&rev)).await.0, StatusCode::CONFLICT);
    assert_eq!(call(&f, "GET", &aggregate, &alice_jwt, &alice, b"", None).await.2["title"]["title"], "Renamed");
    let summary = ThreadSummary {
        thread_id: thread.clone(),
        text: "Summary".to_owned(),
        by: "dev-a".parse().unwrap(),
        asker: "alice".parse().unwrap(),
        at: Utc::now(),
        upto: LogSeq::of_stream(1),
        tokens: 2,
    };
    let summary_body = serde_json::to_vec(&summary).unwrap();
    assert_eq!(call(&f, "GET", &summary_path, &ant_jwt, &ant, b"", None).await.0, StatusCode::FORBIDDEN);
    let (status, headers, _) = call(&f, "GET", &summary_path, &alice_jwt, &alice, b"", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(headers["etag"], "\"0\"");
    assert_eq!(call(&f, "PUT", &summary_path, &assistant_jwt, &assistant, &summary_body, None).await.0, StatusCode::OK);
    assert_eq!(call(&f, "GET", &summary_path, &assistant_jwt, &assistant, b"", None).await.0, StatusCode::OK);
    assert_eq!(call(&f, "PUT", &summary_path, &bob_jwt, &bob, &summary_body, None).await.0, StatusCode::OK);
    let (status, _, _) = call(&f, "DELETE", &summary_path, &bob_jwt, &bob, b"", None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, headers, value) = call(&f, "PUT", &summary_path, &alice_jwt, &alice, &summary_body, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(call(&f, "GET", &summary_path, &web_jwt, &web, b"", None).await.2["text"], "Summary");
    assert!(call(&f, "GET", &aggregate, &ant_jwt, &ant, b"", None).await.2.get("summary").is_none());
    assert_eq!(
        call(&f, "DELETE", &summary_path, &alice_jwt, &alice, b"", Some(headers["etag"].to_str().unwrap())).await.0,
        StatusCode::NO_CONTENT
    );
    let (status, headers, _) = call(&f, "GET", &summary_path, &alice_jwt, &alice, b"", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let deleted = headers["etag"].to_str().unwrap().to_owned();
    assert_ne!(deleted, "\"0\"");
    assert_eq!(
        call(&f, "PUT", &summary_path, &alice_jwt, &alice, &summary_body, Some("\"0\"")).await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        call(&f, "PUT", &summary_path, &alice_jwt, &alice, &summary_body, Some(&deleted)).await.0,
        StatusCode::OK
    );
    assert_assisted_title(&f, &assistant, &assistant_jwt, &thread).await;
    assert_suggested_title(&f, &js, &alice, &alice_jwt, &bob, &bob_jwt).await;
    channels_and_notifications(f, js, &thread).await;
}

async fn assert_assisted_title(f: &Fixture, assistant: &KeyPair, jwt: &str, thread: &ThreadId) {
    let title = ThreadTitle::new(thread.clone(), "Assisted", "pa".parse().unwrap())
        .unwrap()
        .on_behalf(Some("alice".parse().unwrap()));
    let body = serde_json::to_vec(&title).unwrap();
    let path = f.path(&format!("/threads/{thread}/title"));
    assert_eq!(call(f, "PUT", &path, jwt, assistant, &body, None).await.0, StatusCode::OK);
    assert_eq!(call(f, "GET", &path, jwt, assistant, b"", None).await.2["title"], "Assisted");
}

async fn assert_suggested_title(
    f: &Fixture,
    js: &async_nats::jetstream::Context,
    alice: &KeyPair,
    alice_jwt: &str,
    bob: &KeyPair,
    bob_jwt: &str,
) {
    let thread = ThreadId::generate();
    let mut message = Envelope::on_thread(thread.clone(), "dev-a".parse().unwrap(), "alice".parse().unwrap(), "reply");
    message.title = Some("Suggested title".to_owned());
    js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    let path = f.path(&format!("/threads/{thread}/title"));
    let title = ThreadTitle::new(thread, "Suggested title", message.from).unwrap();
    let body = serde_json::to_vec(&title).unwrap();
    assert_eq!(call(f, "PUT", &path, bob_jwt, bob, &body, None).await.0, StatusCode::OK);
    assert_eq!(call(f, "PUT", &path, alice_jwt, alice, &body, None).await.0, StatusCode::OK);
    assert_eq!(call(f, "DELETE", &path, alice_jwt, alice, b"", None).await.0, StatusCode::NO_CONTENT);
    assert_eq!(call(f, "PUT", &path, alice_jwt, alice, &body, None).await.0, StatusCode::FORBIDDEN);
}

async fn assert_done_marking_and_undo(
    f: &Fixture,
    js: &async_nats::jetstream::Context,
    alice: &KeyPair,
    jwt: &str,
    thread: &ThreadId,
) {
    let path = f.path(&format!("/thread-states/alice/done?thread={thread}"));
    let done = ants_proto::ThreadDone::new(thread.clone(), "alice".parse().unwrap(), LogSeq::ZERO);
    let body = serde_json::to_vec(&done).unwrap();
    let kv = DirectKv::new(js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    assert_eq!(call(f, "PUT", &path, jwt, alice, &body, Some("99")).await.0, StatusCode::CONFLICT);
    assert!(kv.keys(&format!("done.{}.*", thread)).await.unwrap().is_empty());
    let (status, headers, _) = call(f, "PUT", &path, jwt, alice, &body, Some("0")).await;
    assert_eq!(status, StatusCode::OK);
    let revision = headers["etag"].to_str().unwrap().to_owned();
    let marking = kv.keys(&format!("done.{}.*", thread)).await.unwrap();
    assert_eq!(marking.len(), 1);
    let (stored, _) = kv.lookup_last(&marking[0]).await.unwrap();
    let ants_daemon::records::direct_kv::Lookup::Value(stored) = stored else { panic!("missing marking") };
    assert_eq!(serde_json::from_slice::<ants_proto::ThreadDone>(&stored).unwrap(), done);
    assert_eq!(call(f, "DELETE", &path, jwt, alice, b"", Some("0")).await.0, StatusCode::CONFLICT);
    assert_eq!(call(f, "GET", &path, jwt, alice, b"", None).await.0, StatusCode::OK);
    assert_eq!(call(f, "DELETE", &path, jwt, alice, b"", Some(&revision)).await.0, StatusCode::NO_CONTENT);
    assert_eq!(call(f, "GET", &path, jwt, alice, b"", None).await.0, StatusCode::NOT_FOUND);
    let (entry, at) = kv.lookup_marked(ants_proto::done_key(thread), ants_proto::THREAD_UNDONE).await.unwrap();
    assert!(matches!(entry, ants_daemon::records::direct_kv::Lookup::NoValue));
    assert!(at.is_some());
    assert!(at.unwrap().elapsed().unwrap() < std::time::Duration::from_secs(10));
    let (_, undone_revision) = kv.lookup_last(ants_proto::done_key(thread)).await.unwrap();
    assert_eq!(call(f, "DELETE", &path, jwt, alice, b"", None).await.0, StatusCode::NO_CONTENT);
    assert_eq!(kv.lookup_last(ants_proto::done_key(thread)).await.unwrap().1, undone_revision);
    assert_eq!(
        call(f, "DELETE", &path, jwt, alice, b"", Some(&undone_revision.to_string())).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(kv.lookup_last(ants_proto::done_key(thread)).await.unwrap().1, undone_revision);
}

async fn assert_done_refusals(
    f: &Fixture,
    js: &async_nats::jetstream::Context,
    alice: &KeyPair,
    jwt: &str,
) -> ThreadId {
    let thread = ThreadId::generate();
    assert_done_marking_and_undo(f, js, alice, jwt, &thread).await;
    let done_path = f.path(&format!("/thread-states/alice/done?thread={thread}"));
    let done = ants_proto::ThreadDone::new(thread.clone(), "alice".parse().unwrap(), LogSeq::ZERO);
    let done_body = serde_json::to_vec(&done).unwrap();
    assert_eq!(call(f, "PUT", &done_path, jwt, alice, &done_body, None).await.0, StatusCode::OK);
    assert_eq!(call(f, "DELETE", &done_path, jwt, alice, b"", Some("0")).await.0, StatusCode::CONFLICT);
    assert_eq!(call(f, "GET", &done_path, jwt, alice, b"", None).await.0, StatusCode::OK);
    let foreign = f.path(&format!("/thread-states/bob/done?thread={thread}"));
    assert_eq!(call(f, "DELETE", &foreign, jwt, alice, b"", None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(
        call(f, "DELETE", &f.path("/thread-states/alice/done"), jwt, alice, b"", None).await.0,
        StatusCode::BAD_REQUEST
    );
    for kind in ["marks", "reminders"] {
        let path = f.path(&format!("/thread-states/alice/{kind}"));
        assert_eq!(call(f, "DELETE", &path, jwt, alice, b"", None).await.0, StatusCode::NOT_FOUND);
    }
    assert_eq!(call(f, "DELETE", &done_path, jwt, alice, b"", None).await.0, StatusCode::NO_CONTENT);
    thread
}

async fn channels_and_notifications(f: Fixture, js: async_nats::jetstream::Context, thread: &ThreadId) {
    let alice = KeyPair::new_user();
    let ant = KeyPair::new_user();
    let web = KeyPair::new_user();
    let assistant = KeyPair::new_user();
    let alice_jwt = f.jwt(&alice, "alice", "human");
    let ant_jwt = f.jwt(&ant, "dev-a", "ant");
    let web_jwt = f.jwt(&web, "alice", "web");
    let assistant_jwt = f.jwt(&assistant, "pa", "assistant");
    let kv = DirectKv::new(&js, None, ants_proto::CHANNELS_BUCKET).await.unwrap();
    for name in ["ops", "dev"] {
        let channel = ChannelEntry::new(name.parse().unwrap());
        kv.put(name, serde_json::to_vec(&channel).unwrap()).await.unwrap();
    }
    let (status, _, value) = call(&f, "GET", &f.path("/channels"), &ant_jwt, &ant, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(
        value["items"].as_array().unwrap().iter().map(|v| v["channel"].as_str().unwrap()).collect::<Vec<_>>(),
        ["dev", "ops"]
    );
    let (status, _, value) = call(&f, "GET", &f.path("/channels?limit=1"), &ant_jwt, &ant, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["channel"], "dev");
    let cursor = value["next_cursor"].as_str().unwrap();
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/channels?limit=1&cursor={cursor}")), &ant_jwt, &ant, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["channel"], "ops");
    assert_eq!(call(&f, "GET", &f.path("/channels/ops"), &web_jwt, &web, b"", None).await.2["channel"], "ops");
    assert_eq!(call(&f, "GET", &f.path("/channels/missing"), &web_jwt, &web, b"", None).await.0, StatusCode::NOT_FOUND);

    let notify = f.path("/notifications/alice");
    let foreign = f.path("/notifications/bob");
    let (status, headers, value) = call(&f, "GET", &notify, &web_jwt, &web, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, serde_json::to_value(NotifyPrefs::default()).unwrap());
    assert_eq!(headers["etag"], "\"0\"");
    assert_eq!(call(&f, "GET", &foreign, &web_jwt, &web, b"", None).await.0, StatusCode::FORBIDDEN);
    let mut prefs = NotifyPrefs { snoozed_until: Some(Utc::now() + chrono::Duration::hours(1)), ..Default::default() };
    prefs.muted.insert(thread.clone(), Utc::now() + chrono::Duration::hours(2));
    let mut invalid = prefs.clone();
    invalid.snoozed_until = Some(Utc::now() + chrono::Duration::days(400));
    assert_eq!(
        call(&f, "PUT", &notify, &alice_jwt, &alice, &serde_json::to_vec(&invalid).unwrap(), None).await.0,
        StatusCode::BAD_REQUEST
    );
    invalid = prefs.clone();
    invalid.muted.insert(thread.clone(), Utc::now() + chrono::Duration::days(400));
    assert_eq!(
        call(&f, "PUT", &notify, &alice_jwt, &alice, &serde_json::to_vec(&invalid).unwrap(), None).await.0,
        StatusCode::BAD_REQUEST
    );
    prefs.set_channel(&"ops".parse().unwrap(), ants_proto::ChannelNotify::All);
    let body = serde_json::to_vec(&prefs).unwrap();
    assert_eq!(call(&f, "PUT", &notify, &web_jwt, &web, &body, None).await.0, StatusCode::FORBIDDEN);
    let (status, headers, value) = call(&f, "PUT", &notify, &alice_jwt, &alice, &body, Some("\"0\"")).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, serde_json::to_value(&prefs).unwrap());
    assert_eq!(call(&f, "PUT", &notify, &alice_jwt, &alice, &body, Some("\"0\"")).await.0, StatusCode::CONFLICT);
    assert_eq!(call(&f, "GET", &notify, &web_jwt, &web, b"", None).await.1["etag"], headers["etag"]);
    assert_eq!(call(&f, "GET", &notify, &ant_jwt, &ant, b"", None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(call(&f, "GET", &notify, &assistant_jwt, &assistant, b"", None).await.0, StatusCode::FORBIDDEN);
}

async fn channel_directory(f: &mut Fixture, nats: &ants_test_support::NatsServer) -> DirectKv {
    f.with_bus(nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    for bucket in [ants_proto::CHANNELS_BUCKET, ants_proto::HUMANS_BUCKET, ants_proto::TEAMS_BUCKET] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.to_owned(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let humans = DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    for name in ["alice", "bob"] {
        let human = HumanEntry::new(name.parse().unwrap());
        humans.put(name, serde_json::to_vec(&human).unwrap()).await.unwrap();
    }
    let team = Team::new("backend".parse().unwrap(), "lead".parse().unwrap(), "alice".parse().unwrap());
    let teams = DirectKv::new(&js, None, ants_proto::TEAMS_BUCKET).await.unwrap();
    teams.put("directory", serde_json::to_vec(&TeamDirectory { teams: vec![team] }).unwrap()).await.unwrap();
    DirectKv::new(&js, None, ants_proto::CHANNELS_BUCKET).await.unwrap()
}

#[tokio::test]
async fn human_channel_directory_writes_store_entries_and_refuse_without_writing() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let bob = KeyPair::new_user();
    let bob_jwt = f.jwt(&bob, "bob", "human");
    let ant = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant, "dev-a", "ant");
    let owner = KeyPair::new_user();
    let owner_jwt = f.jwt(&owner, "lead", "ant");
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    let assistant = KeyPair::new_user();
    let assistant_jwt = f.jwt(&assistant, "pa", "assistant");
    let path = f.path("/channels/ops");
    let collection = f.path("/channels");
    let body =
        br#"{"channel":"ops","members":["dev-a","alice"],"owner":"lead","messenger":"dev-b","description":" old "}"#;
    assert_eq!(call(&f, "GET", &path, &jwt, &human, b"", None).await.0, StatusCode::NOT_FOUND);
    assert_eq!(call(&f, "PUT", &path, &jwt, &human, br#"{"owner":null}"#, None).await.0, StatusCode::NOT_FOUND);
    assert_eq!(call(&f, "DELETE", &path, &jwt, &human, b"", None).await.0, StatusCode::NOT_FOUND);
    for (jwt, key) in [(&ant_jwt, &ant), (&web_jwt, &web), (&assistant_jwt, &assistant)] {
        assert_eq!(call(&f, "POST", &collection, jwt, key, body, None).await.0, StatusCode::FORBIDDEN);
        assert_eq!(call(&f, "PUT", &path, jwt, key, body, None).await.0, StatusCode::FORBIDDEN);
        assert_eq!(call(&f, "DELETE", &path, jwt, key, b"", None).await.0, StatusCode::FORBIDDEN);
    }
    assert_eq!(call(&f, "POST", &collection, &jwt, &human, br#"{}"#, None).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(
        call(&f, "POST", &collection, &jwt, &human, br#"{"channel":"not valid"}"#, None).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(call(&f, "PUT", &path, &jwt, &human, br#"{"channel":"dev"}"#, None).await.0, StatusCode::BAD_REQUEST);
    let id = Uuid::now_v7();
    let mut create = signed("POST", &collection, &jwt, &human, body);
    create.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    let (status, headers, value) = f.call(create).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let first = headers["etag"].to_str().unwrap().to_owned();
    let mut retry = signed("POST", &collection, &jwt, &human, body);
    retry.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    let (status, headers, repeated) = f.call(retry).await;
    assert_eq!(status, StatusCode::OK, "{repeated}");
    assert_eq!(repeated, value);
    assert_eq!(headers["etag"], first);
    let stored = serde_json::from_slice::<ChannelEntry>(&channels.get("ops").await.unwrap().unwrap()).unwrap();
    assert_eq!(value, serde_json::to_value(&stored).unwrap());
    assert_eq!(stored.description.as_deref(), Some("old"));
    assert_eq!(stored.members, ["dev-a".parse().unwrap(), "alice".parse().unwrap()]);
    assert_eq!(stored.owner, Some("lead".parse().unwrap()));
    assert_eq!(call(&f, "GET", &path, &web_jwt, &web, b"", None).await.1["etag"], first);
    assert_eq!(call(&f, "POST", &collection, &jwt, &human, body, None).await.0, StatusCode::CONFLICT);

    let set = br#"{"members":["dev-c","dev-c"],"add":["dev-d"],"description":null}"#;
    let (status, headers, value) = call(&f, "PUT", &path, &bob_jwt, &bob, set, Some(&first)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let second = headers["etag"].to_str().unwrap().to_owned();
    assert_ne!(first, second);
    let changed = serde_json::from_slice::<ChannelEntry>(&channels.get("ops").await.unwrap().unwrap()).unwrap();
    assert_eq!(changed.members, ["dev-c".parse().unwrap(), "dev-d".parse().unwrap()]);
    assert_eq!(changed.owner, stored.owner);
    assert_eq!(changed.messenger, stored.messenger);
    assert_eq!(changed.description, None);
    assert_eq!(call(&f, "PUT", &path, &jwt, &human, br#"{"owner":null}"#, Some(&first)).await.0, StatusCode::CONFLICT);
    assert_eq!(call(&f, "DELETE", &path, &jwt, &human, b"", Some(&first)).await.0, StatusCode::CONFLICT);
    assert_eq!(call(&f, "PUT", &path, &jwt, &human, br#"{}"#, None).await.0, StatusCode::BAD_REQUEST);
    for (invalid, refusal) in [
        (r#"{"messenger":"bob"}"#, "human"),
        (r#"{"owner":"bob"}"#, "invalid"),
        (r#"{"members":["backend"]}"#, "invalid"),
        (r#"{"description":"bad\u0001name"}"#, "invalid"),
    ] {
        let (status, _, value) = call(&f, "PUT", &path, &jwt, &human, invalid.as_bytes(), None).await;
        assert_eq!(status, StatusCode::CONFLICT, "{value}");
        assert_eq!(value["refusal"]["kind"], "channel");
        assert_eq!(value["refusal"]["reason"]["refusal"], refusal);
        assert_eq!(
            serde_json::from_slice::<ChannelEntry>(&channels.get("ops").await.unwrap().unwrap()).unwrap(),
            changed
        );
    }
    let long = format!("{{\"description\":\"{}\"}}", "x".repeat(ants_proto::MAX_CHANNEL_DESCRIPTION + 1));
    assert_eq!(call(&f, "PUT", &path, &jwt, &human, long.as_bytes(), None).await.0, StatusCode::CONFLICT);
    let (status, headers, value) =
        call(&f, "PUT", &path, &jwt, &human, br#"{"messenger":null,"owner":null}"#, Some(&second)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["messenger"], Value::Null);
    assert_eq!(value["owner"], Value::Null);
    let third = headers["etag"].to_str().unwrap().to_owned();
    assert_eq!(call(&f, "DELETE", &path, &owner_jwt, &owner, b"", None).await.0, StatusCode::FORBIDDEN);
    let (status, _, value) = call(&f, "DELETE", &path, &jwt, &human, b"", Some(&third)).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{value}");
    assert!(channels.get("ops").await.unwrap().is_none());
    assert_eq!(call(&f, "GET", &path, &jwt, &human, b"", None).await.0, StatusCode::NOT_FOUND);
    assert_eq!(call(&f, "DELETE", &path, &jwt, &human, b"", None).await.0, StatusCode::NOT_FOUND);
    let (status, _, value) = call(&f, "POST", &collection, &jwt, &human, br#"{"channel":"ops"}"#, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["members"], json!([]));
    assert_eq!(value["owner"], Value::Null);
    assert_eq!(call(&f, "GET", &path, &jwt, &human, b"", None).await.2, value);
    let _: ChannelWrite = serde_json::from_value(value).unwrap();
}

#[tokio::test]
async fn channel_admin_forwards_owner_and_nonowner_requests() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let mut entry = ChannelEntry::new("ops".parse().unwrap());
    entry.owner = Some("lead".parse().unwrap());
    channels.put("ops", serde_json::to_vec(&entry).unwrap()).await.unwrap();
    let ant = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant, "dev-a", "ant");
    let owner = KeyPair::new_user();
    let owner_jwt = f.jwt(&owner, "lead", "ant");
    let mut result = Vec::new();
    for (name, key, jwt, op) in [
        ("dev-a", &ant, &ant_jwt, ChannelOp::ClearMessenger),
        ("lead", &owner, &owner_jwt, ChannelOp::AddMember { ant: "dev-z".parse().unwrap() }),
    ] {
        let request =
            ChannelAdminRequest::new("ops".parse().unwrap(), name.parse().unwrap(), "t1".parse().unwrap(), vec![op]);
        let mut calls = ants_daemon::bus::relayed::subscribe(&client, request.subject()).await.unwrap();
        client.flush().await.unwrap();
        let (responder, store) = (client.clone(), channels.clone());
        let answering = tokio::spawn(async move {
            let message = calls.next().await.unwrap();
            let request: ChannelAdminRequest = serde_json::from_slice(&message.payload).unwrap();
            let mut entry = serde_json::from_slice::<ChannelEntry>(&store.get("ops").await.unwrap().unwrap()).unwrap();
            let outcome = match entry.apply(&request.ant, &request.ops, &ants_proto::Humans::default()) {
                Ok(changed) => {
                    store.put("ops", serde_json::to_vec(&entry).unwrap()).await.unwrap();
                    let (_, revision) = store.lookup_last("ops").await.unwrap();
                    ChannelAdminOutcome::Applied { entry, revision, changed }
                }
                Err(refusal) => ChannelAdminOutcome::Refused { refusal },
            };
            let reply = ChannelAdminReply { request_id: request.id, outcome };
            responder.publish(message.reply.unwrap(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
            responder.flush().await.unwrap();
        });
        let body = serde_json::to_vec(&request).unwrap();
        let mut request_http = signed("POST", &f.path("/channels/ops/admin"), jwt, key, &body);
        request_http.headers_mut().insert("idempotency-key", request.id.to_string().parse().unwrap());
        let (status, _, value) = f.call(request_http).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        answering.await.unwrap();
        result.push(value);
    }
    assert_eq!(result[0]["outcome"]["refusal"], json!({"refusal":"not_owner","detail":{"owner":"lead"}}));
    assert_eq!(result[1]["outcome"]["outcome"], "applied");
    assert_eq!(result[1]["outcome"]["changed"], json!(["added dev-z"]));
    assert!(channels.get("ops").await.unwrap().is_some_and(|value| {
        serde_json::from_slice::<ChannelEntry>(&value).unwrap().is_member(&"dev-z".parse().unwrap())
    }));
}

#[tokio::test]
async fn channel_directory_server_revisions_and_sse_keep_unreadable_entries_distinct() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let bob = KeyPair::new_user();
    let bob_jwt = f.jwt(&bob, "bob", "human");
    let server = KeyPair::new_user();
    let server_jwt = f.jwt(&server, "server", "server");
    let collection = f.path("/channels");
    let path = f.path("/channels/ops");
    let (status, headers, value) =
        call(&f, "POST", &collection, &server_jwt, &server, br#"{"channel":"ops","members":["dev-a"]}"#, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let rev = headers["etag"].to_str().unwrap().to_owned();
    let (status, _, value) = call(&f, "PUT", &path, &server_jwt, &server, br#"{"members":null}"#, Some(&rev)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["members"], json!([]));
    let rev = call(&f, "GET", &path, &jwt, &human, b"", None).await.1["etag"].to_str().unwrap().to_owned();
    let (left, right) = tokio::join!(
        call(&f, "PUT", &path, &jwt, &human, br#"{"description":"left"}"#, Some(&rev)),
        call(&f, "PUT", &path, &bob_jwt, &bob, br#"{"description":"right"}"#, Some(&rev))
    );
    assert_eq!([left.0, right.0].iter().filter(|status| **status == StatusCode::OK).count(), 1);
    assert_eq!([left.0, right.0].iter().filter(|status| **status == StatusCode::CONFLICT).count(), 1);
    let (a, b, c, d) = tokio::join!(
        call(&f, "PUT", &path, &jwt, &human, br#"{"add":["dev-a"]}"#, None),
        call(&f, "PUT", &path, &bob_jwt, &bob, br#"{"add":["dev-b"]}"#, None),
        call(&f, "PUT", &path, &jwt, &human, br#"{"add":["dev-c"]}"#, None),
        call(&f, "PUT", &path, &bob_jwt, &bob, br#"{"add":["dev-d"]}"#, None)
    );
    for (status, _, value) in [a, b, c, d] {
        assert_eq!(status, StatusCode::OK, "{value}");
    }
    let stored = serde_json::from_slice::<ChannelEntry>(&channels.get("ops").await.unwrap().unwrap()).unwrap();
    assert_eq!(stored.members.len(), 4);
    for name in ["dev-a", "dev-b", "dev-c", "dev-d"] {
        assert!(stored.is_member(&name.parse().unwrap()));
    }

    for key in ["broken", "foreign"] {
        unreadable_channel_writes(&f, &channels, &jwt, &human, &collection, key).await;
    }
    let (status, _, value) = call(&f, "GET", &collection, &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 1);
    assert_eq!(value["items"][0]["channel"], "ops");
    assert_eq!(
        call(&f, "POST", &collection, &jwt, &human, br#"{"channel":"broken"}"#, None).await.0,
        StatusCode::CONFLICT
    );
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let _ = f.service.state.js.set(js);
    let mut response = sse(&f, &human, &jwt, "&scope=channels", Uuid::new_v4(), None).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (cursor, _, snapshot) = event(response.body_mut()).await;
    assert!(snapshot["entities"].as_array().unwrap().iter().any(|v| v["key"] == "ops"));
    assert!(!snapshot["entities"].as_array().unwrap().iter().any(|v| v["key"] == "broken" || v["key"] == "foreign"));
    let (status, _, value) = call(&f, "PUT", &path, &server_jwt, &server, br#"{"description":"live"}"#, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (_, name, value) = event(response.body_mut()).await;
    assert_eq!(
        (name.as_str(), value["key"].as_str(), value["body"]["description"].as_str()),
        ("change", Some("ops"), Some("live"))
    );
    let mut replay = sse(&f, &human, &jwt, "&scope=channels", Uuid::new_v4(), cursor.as_deref()).await;
    replay.body_mut().frame().await.unwrap().unwrap();
    let (_, name, value) = event(replay.body_mut()).await;
    assert_eq!(
        (name.as_str(), value["key"].as_str(), value["body"]["description"].as_str()),
        ("change", Some("ops"), Some("live"))
    );
    assert_eq!(call(&f, "DELETE", &path, &server_jwt, &server, b"", None).await.0, StatusCode::NO_CONTENT);
    let (_, name, value) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), value["key"].as_str(), value["op"].as_str()), ("change", Some("ops"), Some("delete")));
    let id = Uuid::now_v7();
    let mut create = signed("POST", &collection, &jwt, &human, br#"{"channel":"idem"}"#);
    create.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    assert_eq!(f.call(create).await.0, StatusCode::OK);
    let mut different = signed("POST", &collection, &jwt, &human, br#"{"channel":"idem","owner":null}"#);
    different.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    assert_eq!(f.call(different).await.0, StatusCode::CONFLICT);
}

async fn unreadable_channel_writes(
    f: &Fixture,
    channels: &DirectKv,
    jwt: &str,
    human: &KeyPair,
    collection: &str,
    key: &str,
) {
    let value = if key == "broken" {
        b"not json".to_vec()
    } else {
        serde_json::to_vec(&ChannelEntry::new("other".parse().unwrap())).unwrap()
    };
    channels.put(key, value.clone()).await.unwrap();
    let (_, rev) = channels.lookup_last(key).await.unwrap();
    let path = f.path(&format!("/channels/{key}"));
    assert_eq!(call(f, "GET", &path, jwt, human, b"", None).await.0, StatusCode::NOT_FOUND);
    let stale = format!("\"{}\"", rev - 1);
    let current = format!("\"{rev}\"");
    let (status, _, problem) = call(f, "PUT", &path, jwt, human, br#"{"description":"fixed"}"#, Some(&stale)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{problem}");
    assert_eq!(channels.get(key).await.unwrap(), Some(value.clone()));
    let (status, _, problem) = call(f, "DELETE", &path, jwt, human, b"", Some(&stale)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{problem}");
    assert_eq!(channels.get(key).await.unwrap(), Some(value.clone()));
    let (status, headers, repaired) =
        call(f, "PUT", &path, jwt, human, br#"{"description":"fixed"}"#, Some(&current)).await;
    assert_eq!(status, StatusCode::OK, "{repaired}");
    let stored = serde_json::from_slice::<ChannelEntry>(&channels.get(key).await.unwrap().unwrap()).unwrap();
    assert_eq!(stored.channel.as_str(), key);
    assert!(stored.members.is_empty());
    assert_eq!(stored.messenger, None);
    assert_eq!(stored.owner, None);
    assert_eq!(stored.description.as_deref(), Some("fixed"));
    assert_eq!(repaired, serde_json::to_value(&stored).unwrap());
    assert_ne!(headers["etag"], current);
    assert_eq!(call(f, "GET", &path, jwt, human, b"", None).await.2, repaired);

    channels.put(key, value.clone()).await.unwrap();
    let (_, rev) = channels.lookup_last(key).await.unwrap();
    let stale = format!("\"{}\"", rev - 1);
    let current = format!("\"{rev}\"");
    let (status, _, problem) = call(f, "DELETE", &path, jwt, human, b"", Some(&stale)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{problem}");
    assert_eq!(channels.get(key).await.unwrap(), Some(value.clone()));
    let (status, _, problem) = call(f, "DELETE", &path, jwt, human, b"", Some(&current)).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{problem}");
    assert_eq!(channels.get(key).await.unwrap(), None);
    assert_eq!(call(f, "GET", &path, jwt, human, b"", None).await.0, StatusCode::NOT_FOUND);

    channels.put(key, value.clone()).await.unwrap();
    let (status, _, repaired) = call(f, "PUT", &path, jwt, human, br#"{"owner":null}"#, None).await;
    assert_eq!(status, StatusCode::OK, "{repaired}");
    assert_eq!(repaired, serde_json::to_value(ChannelEntry::new(key.parse().unwrap())).unwrap());
    channels.put(key, value.clone()).await.unwrap();
    let (status, _, problem) = call(f, "DELETE", &path, jwt, human, b"", None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{problem}");
    assert_eq!(channels.get(key).await.unwrap(), None);

    channels.put(key, value.clone()).await.unwrap();
    let body = format!(r#"{{"channel":"{key}"}}"#);
    assert_eq!(call(f, "POST", collection, jwt, human, body.as_bytes(), None).await.0, StatusCode::CONFLICT);
    assert_eq!(channels.get(key).await.unwrap(), Some(value));
}

#[tokio::test]
async fn channel_directory_counts_human_and_admin_callers_without_human_entries() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let key = KeyPair::new_user();
    let admin_key = KeyPair::new_user();
    let human = f.jwt(&key, "carol", "human");
    let admin = f.jwt(&admin_key, "carol", "admin");
    let path = f.path("/channels/ops");
    let collection = f.path("/channels");
    let (status, _, value) =
        call(&f, "POST", &collection, &human, &key, br#"{"channel":"ops","members":["carol"]}"#, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["members"], json!(["carol"]));
    for (jwt, key) in [(&human, &key), (&admin, &admin_key)] {
        for (field, reason) in [("messenger", "human"), ("owner", "invalid")] {
            let body = format!(r#"{{"{field}":"carol"}}"#);
            let (status, _, value) = call(&f, "PUT", &path, jwt, key, body.as_bytes(), None).await;
            assert_eq!(status, StatusCode::CONFLICT, "{value}");
            assert_eq!(value["refusal"]["reason"]["refusal"], reason);
            let stored = serde_json::from_slice::<ChannelEntry>(&channels.get("ops").await.unwrap().unwrap()).unwrap();
            assert_eq!(stored.messenger, None);
            assert_eq!(stored.owner, None);
        }
    }
}

#[tokio::test]
async fn channel_directory_missing_bucket_is_unavailable_for_reads_and_writes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/channels/ops");
    let collection = f.path("/channels");
    for (method, path, body) in [
        ("GET", path.as_str(), b"".as_slice()),
        ("POST", collection.as_str(), br#"{"channel":"ops"}"#.as_slice()),
        ("PUT", path.as_str(), br#"{"owner":null}"#.as_slice()),
        ("DELETE", path.as_str(), b"".as_slice()),
    ] {
        let (status, _, value) = call(&f, method, path, &jwt, &key, body, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{method}: {value}");
        assert_eq!(value["code"], "unavailable");
    }
}

#[tokio::test]
async fn channel_directory_delete_retries_a_stored_tombstone_without_a_cached_answer() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let lost = Uuid::now_v7();
    for name in ["lost", "other"] {
        let channel = ChannelEntry::new(name.parse().unwrap());
        channels.put(name, serde_json::to_vec(&channel).unwrap()).await.unwrap();
    }
    let (_, rev) = channels.lookup_last("lost").await.unwrap();
    let old = format!("\"{rev}\"");
    let marker = lost.to_string();
    channels.delete_with_marker("lost", rev, None, marker.as_bytes()).await.unwrap();
    let path = f.path("/channels/lost");
    let mut retry = signed("DELETE", &path, &jwt, &key, b"");
    retry.headers_mut().insert("idempotency-key", lost.to_string().parse().unwrap());
    retry.headers_mut().insert("if-match", old.parse().unwrap());
    let (status, _, value) = f.call(retry).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{value}");
    assert!(channels.get("lost").await.unwrap().is_none());
    let (status, _, value) = call(&f, "DELETE", &path, &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{value}");

    let id = Uuid::now_v7();
    let path = f.path("/channels/other");
    let mut delete = signed("DELETE", &path, &jwt, &key, b"");
    delete.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    assert_eq!(f.call(delete).await.0, StatusCode::NO_CONTENT);
    let (value, marked) = channels.lookup_marked("other", id.to_string().as_bytes()).await.unwrap();
    assert!(matches!(value, ants_daemon::records::direct_kv::Lookup::NoValue));
    assert!(marked.is_some());
}

#[tokio::test]
async fn channel_directory_delete_retry_deletes_a_recreated_channel() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let id = Uuid::now_v7();
    let entry = ChannelEntry::new("ops".parse().unwrap());
    channels.put("ops", serde_json::to_vec(&entry).unwrap()).await.unwrap();
    let rev = channels.lookup_last("ops").await.unwrap().1;
    channels.delete_with_marker("ops", rev, None, id.to_string().as_bytes()).await.unwrap();
    channels.put("ops", serde_json::to_vec(&entry).unwrap()).await.unwrap();
    let path = f.path("/channels/ops");
    let mut retry = signed("DELETE", &path, &jwt, &key, b"");
    retry.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    let (status, _, value) = f.call(retry).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{value}");
    assert!(channels.get("ops").await.unwrap().is_none());
    let (value, marked) = channels.lookup_marked("ops", id.to_string().as_bytes()).await.unwrap();
    assert!(matches!(value, ants_daemon::records::direct_kv::Lookup::NoValue));
    assert!(marked.is_some());
}

#[tokio::test]
async fn channel_directory_post_retries_its_stored_entry_without_a_cached_answer() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/channels");
    let id = Uuid::now_v7();
    let mut entry = ChannelEntry::new("ops".parse().unwrap());
    entry.description = Some("stored".to_owned());
    let original = channels
        .update_as_revision("ops", serde_json::to_vec(&entry).unwrap(), 0, &channel_message_id(id, "ops", 0))
        .await
        .unwrap()
        .unwrap();
    let mut retry = signed("POST", &path, &jwt, &key, br#"{"channel":"ops","description":"stored"}"#);
    retry.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    let (status, headers, value) = f.call(retry).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, serde_json::to_value(&entry).unwrap());
    assert_eq!(headers["etag"], format!("\"{original}\""));
    assert_eq!(channels.lookup_last("ops").await.unwrap().1, original);
    assert_eq!(channels.get("ops").await.unwrap(), Some(serde_json::to_vec(&entry).unwrap()));
}

#[tokio::test]
async fn channel_directory_put_retries_its_stored_entry_without_a_cached_answer() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    for (name, conditional) in [("ops", true), ("dev", false)] {
        let mut entry = ChannelEntry::new(name.parse().unwrap());
        channels.put(name, serde_json::to_vec(&entry).unwrap()).await.unwrap();
        let old = channels.lookup_last(name).await.unwrap().1;
        entry.description = Some("stored".to_owned());
        let id = Uuid::now_v7();
        let original = channels
            .update_as_revision(name, serde_json::to_vec(&entry).unwrap(), old, &channel_message_id(id, name, old))
            .await
            .unwrap()
            .unwrap();
        let path = f.path(&format!("/channels/{name}"));
        let mut retry = signed("PUT", &path, &jwt, &key, br#"{"description":"stored"}"#);
        retry.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
        if conditional {
            retry.headers_mut().insert("if-match", format!("\"{old}\"").parse().unwrap());
        }
        let (status, headers, value) = f.call(retry).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        assert_eq!(value, serde_json::to_value(&entry).unwrap());
        assert_eq!(headers["etag"], format!("\"{original}\""));
        assert_eq!(channels.lookup_last(name).await.unwrap().1, original);
        assert_eq!(channels.get(name).await.unwrap(), Some(serde_json::to_vec(&entry).unwrap()));
    }
}

#[tokio::test]
async fn channel_directory_put_retry_applies_again_after_another_writer_changes_the_channel() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let mut entry = ChannelEntry::new("ops".parse().unwrap());
    entry.description = Some("initial".to_owned());
    channels.put("ops", serde_json::to_vec(&entry).unwrap()).await.unwrap();
    let old = channels.lookup_last("ops").await.unwrap().1;
    let id = Uuid::now_v7();
    entry.members = vec!["first".parse().unwrap()];
    channels
        .update_as_revision("ops", serde_json::to_vec(&entry).unwrap(), old, &channel_message_id(id, "ops", old))
        .await
        .unwrap()
        .unwrap();
    entry.members = vec!["second".parse().unwrap()];
    entry.description = Some("theirs".to_owned());
    channels.put("ops", serde_json::to_vec(&entry).unwrap()).await.unwrap();
    let current = channels.lookup_last("ops").await.unwrap().1;
    let path = f.path("/channels/ops");
    let mut retry = signed("PUT", &path, &jwt, &key, br#"{"add":["first"]}"#);
    retry.headers_mut().insert("idempotency-key", Uuid::now_v7().to_string().parse().unwrap());
    retry.headers_mut().insert("if-match", format!("\"{old}\"").parse().unwrap());
    let (status, _, value) = f.call(retry).await;
    assert_eq!(status, StatusCode::CONFLICT, "{value}");
    assert_eq!(channels.lookup_last("ops").await.unwrap().1, current);

    let mut retry = signed("PUT", &path, &jwt, &key, br#"{"add":["first"]}"#);
    retry.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    let (status, headers, value) = f.call(retry).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    entry.members.push("first".parse().unwrap());
    assert_eq!(value, serde_json::to_value(&entry).unwrap());
    let stored = channels.lookup_last("ops").await.unwrap().1;
    assert_ne!(stored, current);
    assert_eq!(headers["etag"], format!("\"{stored}\""));
    assert_eq!(channels.get("ops").await.unwrap(), Some(serde_json::to_vec(&entry).unwrap()));
}

#[tokio::test]
async fn channel_directory_post_retry_recreates_an_entry_deleted_by_another_writer() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let id = Uuid::now_v7();
    let mut entry = ChannelEntry::new("ops".parse().unwrap());
    entry.description = Some("stored".to_owned());
    channels
        .update_as_revision("ops", serde_json::to_vec(&entry).unwrap(), 0, &channel_message_id(id, "ops", 0))
        .await
        .unwrap()
        .unwrap();
    let original = channels.lookup_last("ops").await.unwrap().1;
    channels.delete("ops").await.unwrap();
    let deleted = channels.lookup_last("ops").await.unwrap().1;
    assert_ne!(deleted, original);
    let path = f.path("/channels");
    let mut retry = signed("POST", &path, &jwt, &key, br#"{"channel":"ops","description":"stored"}"#);
    retry.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    let (status, headers, value) = f.call(retry).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, serde_json::to_value(&entry).unwrap());
    let stored = channels.lookup_last("ops").await.unwrap().1;
    assert_ne!(stored, deleted);
    assert_ne!(stored, original);
    assert_eq!(headers["etag"], format!("\"{stored}\""));
    assert_eq!(channels.get("ops").await.unwrap(), Some(serde_json::to_vec(&entry).unwrap()));
}

#[tokio::test]
async fn channel_directory_post_retries_do_not_reuse_another_channels_zero_revision() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let id = Uuid::now_v7();
    let first = ChannelEntry::new("ops".parse().unwrap());
    let original = channels
        .update_as_revision("ops", serde_json::to_vec(&first).unwrap(), 0, &channel_message_id(id, "ops", 0))
        .await
        .unwrap()
        .unwrap();
    let path = f.path("/channels");
    let mut retry = signed("POST", &path, &jwt, &key, br#"{"channel":"dev"}"#);
    retry.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    let (status, headers, value) = f.call(retry).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let second = ChannelEntry::new("dev".parse().unwrap());
    assert_eq!(value, serde_json::to_value(&second).unwrap());
    assert_eq!(channels.get("dev").await.unwrap(), Some(serde_json::to_vec(&second).unwrap()));
    assert_eq!(headers["etag"], format!("\"{}\"", channels.lookup_last("dev").await.unwrap().1));
    assert_eq!(channels.lookup_last("ops").await.unwrap().1, original);
    assert_eq!(channels.get("ops").await.unwrap(), Some(serde_json::to_vec(&first).unwrap()));
}

#[tokio::test]
async fn channel_directory_idempotency_distinguishes_named_targets_and_methods() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let channels = channel_directory(&mut f, &nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    for name in ["ops", "dev"] {
        let channel = ChannelEntry::new(name.parse().unwrap());
        channels.put(name, serde_json::to_vec(&channel).unwrap()).await.unwrap();
    }
    let ops = f.path("/channels/ops");
    let dev_path = f.path("/channels/dev");
    for (method, body) in [("PUT", br#"{"owner":null}"#.as_slice()), ("DELETE", b"".as_slice())] {
        let id = Uuid::now_v7();
        for (path, expected) in [(&ops, StatusCode::OK), (&dev_path, StatusCode::CONFLICT)] {
            let mut request = signed(method, path, &jwt, &key, body);
            request.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
            let (status, _, value) = f.call(request).await;
            let expected = if method == "DELETE" && path == &ops { StatusCode::NO_CONTENT } else { expected };
            assert_eq!(status, expected, "{method} {path}: {value}");
            if path == &dev_path {
                assert_eq!(value["code"], "idempotency_conflict");
            }
        }
    }
    let dev = serde_json::from_slice::<ChannelEntry>(&channels.get("dev").await.unwrap().unwrap()).unwrap();
    assert_eq!(dev.owner, None);
    let id = Uuid::now_v7();
    let collection = f.path("/channels");
    for (method, path, status) in [("PUT", &dev_path, StatusCode::OK), ("POST", &collection, StatusCode::CONFLICT)] {
        let body = br#"{"channel":"dev","owner":null}"#;
        let mut request = signed(method, path, &jwt, &key, body);
        request.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
        let (actual, _, value) = f.call(request).await;
        assert_eq!(actual, status, "{method} {path}: {value}");
        if method == "POST" {
            assert_eq!(value["code"], "idempotency_conflict");
        }
    }
}

#[tokio::test]
async fn messaging_filtered_history_and_thread_listing_keep_role_and_page_boundaries() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.to_owned(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    for bucket in [ants_proto::THREADS_BUCKET, ants_proto::DEVICES_BUCKET, ants_proto::HUMANS_BUCKET] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.to_owned(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let thread = ThreadId::generate();
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let dev: UserId = "dev-a".parse().unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let ant = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant, "dev-a", "ant");
    let mut ids = Vec::new();
    for (index, text) in ["Deploy failed", "Deploy passed", "other"].into_iter().enumerate() {
        let message = Envelope::on_thread(thread.clone(), alice.clone(), bob.clone(), text);
        ids.push(message.id);
        js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
        if index == 1 {
            let post = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), dev.clone(), "Deploy channel");
            js.publish(post.subject(), serde_json::to_vec(&post).unwrap().into()).await.unwrap().await.unwrap();
        }
    }
    let foreign = Envelope::new(bob.clone(), dev.clone(), "Deploy private");
    js.publish(foreign.subject(), serde_json::to_vec(&foreign).unwrap().into()).await.unwrap().await.unwrap();
    let search = f.path("/messages/search?from=alice&to=bob&type=message&grep=deploy&limit=1");
    let (status, _, value) = call(&f, "GET", &search, &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["id"], ids[1].to_string());
    assert!(value["items"][0]["seq"].as_u64().is_some());
    let cursor = value["next_cursor"].as_str().unwrap();
    let (status, _, value) = call(&f, "GET", &format!("{search}&cursor={cursor}"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["id"], ids[0].to_string());
    assert!(value.get("next_cursor").is_none());
    let (status, _, value) =
        call(&f, "GET", &f.path("/messages/search?channel=ops&type=post&grep=DEPLOY"), &ant_jwt, &ant, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["text"], "Deploy channel");
    let (status, _, value) = call(&f, "GET", &f.path("/threads/search"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["thread_id"], "search");
    assert!(value.get("items").is_none());
    let (status, _, value) = call(&f, "GET", &f.path("/messages/search?grep=private"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["id"], foreign.id.to_string());
    let (status, _, value) = call(&f, "GET", &f.path("/messages/search?grep=private"), &ant_jwt, &ant, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["id"], foreign.id.to_string());
    assert_eq!(
        call(&f, "GET", &f.path("/messages/search?type=unknown"), &jwt, &key, b"", None).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        call(&f, "GET", &f.path("/messages/search?since=bad"), &jwt, &key, b"", None).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        call(&f, "GET", &f.path("/messages/search?cursor=bad"), &jwt, &key, b"", None).await.0,
        StatusCode::BAD_REQUEST
    );
    let (status, _, value) = call(&f, "GET", &f.path("/threads?grep=deploy"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 2);
    assert!(
        value["items"].as_array().unwrap().iter().any(|v| v["thread_id"] == thread.to_string() && v["messages"] == 4)
    );
    let mut marks = ThreadMarks::default();
    marks.pinned.insert(thread.clone(), Utc::now());
    let kv = DirectKv::new(&js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    kv.put(ants_proto::marks_key(&alice), serde_json::to_vec(&marks).unwrap()).await.unwrap();
    let (status, _, value) = call(&f, "GET", &f.path("/threads?pinned=true"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 1);
    assert_eq!(value["items"][0]["thread_id"], thread.to_string());
    assert_eq!(value["items"][0]["pinned"], true);
}

#[tokio::test]
async fn sealing_only_human_parties_protects_titles_from_forged_ant_messages() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.to_owned(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    for bucket in [ants_proto::THREADS_BUCKET, ants_proto::HUMANS_BUCKET] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.to_owned(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let humans = DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    for name in ["alice", "bob", "carol"] {
        let human = HumanEntry::new(name.parse().unwrap());
        humans.put(name, serde_json::to_vec(&human).unwrap()).await.unwrap();
    }
    let (alice, bob, carol, ant) = (KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user());
    let (alice_jwt, bob_jwt, carol_jwt, ant_jwt) = (
        f.jwt(&alice, "alice", "human"),
        f.jwt(&bob, "bob", "human"),
        f.jwt(&carol, "carol", "human"),
        f.jwt(&ant, "dev-a", "ant"),
    );
    let sealed = || {
        Box::new(Sealed {
            v: ants_proto::SEALED_VERSION,
            device: ants_proto::DeviceId::generate(),
            keys: vec![SealedKey { device: ants_proto::DeviceId::generate(), key: "key".to_owned() }],
            body: "ciphertext".to_owned(),
        })
    };
    let ordinary = ThreadId::generate();
    let mut forged = Envelope::on_thread(ordinary.clone(), "dev-a".parse().unwrap(), "bob".parse().unwrap(), "");
    forged.sealed = Some(sealed());
    let mut request = signed("POST", &f.path("/messages"), &ant_jwt, &ant, &serde_json::to_vec(&forged).unwrap());
    request.headers_mut().insert("idempotency-key", forged.id.to_string().parse().unwrap());
    assert_eq!(f.call(request).await.0, StatusCode::FORBIDDEN);
    js.publish(forged.subject(), serde_json::to_vec(&forged).unwrap().into()).await.unwrap().await.unwrap();
    forged.id = uuid::Uuid::now_v7();
    forged.on_behalf_of = Some("alice".parse().unwrap());
    js.publish(forged.subject(), serde_json::to_vec(&forged).unwrap().into()).await.unwrap().await.unwrap();
    let title = ThreadTitle::new(ordinary.clone(), "Ordinary title", "alice".parse().unwrap()).unwrap();
    let path = f.path(&format!("/threads/{ordinary}/title"));
    assert_eq!(
        call(&f, "PUT", &path, &alice_jwt, &alice, &serde_json::to_vec(&title).unwrap(), None).await.0,
        StatusCode::OK
    );

    let private = ThreadId::generate();
    let mut genuine = Envelope::on_thread(private.clone(), "alice".parse().unwrap(), "bob".parse().unwrap(), "");
    genuine.sealed = Some(sealed());
    let mut request = signed("POST", &f.path("/messages"), &alice_jwt, &alice, &serde_json::to_vec(&genuine).unwrap());
    request.headers_mut().insert("idempotency-key", genuine.id.to_string().parse().unwrap());
    assert_eq!(f.call(request).await.0, StatusCode::OK);
    let path = f.path(&format!("/threads/{private}/title"));
    let plain = ThreadTitle::new(private.clone(), "Plain title", "alice".parse().unwrap()).unwrap();
    assert_eq!(
        call(&f, "PUT", &path, &alice_jwt, &alice, &serde_json::to_vec(&plain).unwrap(), None).await.0,
        StatusCode::FORBIDDEN
    );
    let mut title = ThreadTitle::new(private.clone(), "hidden", "bob".parse().unwrap()).unwrap();
    title.title.clear();
    title.sealed = Some(sealed());
    assert_eq!(
        call(&f, "PUT", &path, &bob_jwt, &bob, &serde_json::to_vec(&title).unwrap(), None).await.0,
        StatusCode::OK
    );
    let mut foreign = ThreadTitle::new(private, "hidden", "carol".parse().unwrap()).unwrap();
    foreign.title.clear();
    foreign.sealed = Some(sealed());
    assert_eq!(
        call(&f, "PUT", &path, &carol_jwt, &carol, &serde_json::to_vec(&foreign).unwrap(), None).await.0,
        StatusCode::FORBIDDEN
    );
}

async fn search_stores(nats: &ants_test_support::NatsServer, f: &mut Fixture) -> async_nats::jetstream::Context {
    f.with_bus(nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.to_owned(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    for bucket in [ants_proto::THREADS_BUCKET, ants_proto::DEVICES_BUCKET, ants_proto::HUMANS_BUCKET] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.to_owned(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    js
}

async fn publish(js: &async_nats::jetstream::Context, subject: String, body: &impl serde::Serialize) -> u64 {
    js.publish(subject, serde_json::to_vec(body).unwrap().into()).await.unwrap().await.unwrap().sequence
}

async fn publish_raw(js: &async_nats::jetstream::Context, subject: String, body: String) -> u64 {
    js.publish(subject, body.into()).await.unwrap().await.unwrap().sequence
}

#[tokio::test]
async fn messaging_latest_snapshots_keep_recent_and_older_matching_messages() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let thread = ThreadId::generate();
    let older = Envelope::on_thread(thread.clone(), ant.clone(), alice.clone(), "older");
    let older_seq = publish(&js, older.subject(), &older).await;
    for _ in 0..260 {
        let noise = Envelope::on_thread(ThreadId::generate(), bob.clone(), ant.clone(), "noise");
        publish(&js, noise.subject(), &noise).await;
    }
    let recent = Envelope::on_thread(thread.clone(), ant.clone(), alice.clone(), "recent");
    let recent_seq = publish(&js, recent.subject(), &recent).await;
    let path = f.path(&format!("/threads/{thread}/messages?limit=5"));
    let (status, _, page) = call(&f, "GET", &path, &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["items"][0]["id"], recent.id.to_string());
    assert_eq!(page["items"][1]["id"], older.id.to_string());
    let cursor = page["next_cursor"].as_str().unwrap();
    let path = f.path(&format!("/threads/{thread}/messages?limit=5&after={cursor}"));
    let (status, _, page) = call(&f, "GET", &path, &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert!(page["items"].as_array().unwrap().is_empty());
    let who = principal(&f, &human, &jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    for scope in [format!("thread:{thread}"), "inbox:alice".to_owned()] {
        let scopes = [api::Scope::new(&scope).unwrap()];
        let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
        let (_, _, frame) = messaging_frame(&frames[0]);
        assert_eq!(
            frame["entities"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entity| entity["rev"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [older_seq, recent_seq],
            "{scope}: {frame}"
        );
    }
}

#[tokio::test]
async fn messaging_full_recent_pages_do_not_lose_the_older_cursor() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    let thread = ThreadId::generate();
    let older = Envelope::on_thread(thread.clone(), ant.clone(), alice.clone(), "older");
    publish(&js, older.subject(), &older).await;
    let channel_thread = ThreadId::generate();
    let channel = "ops".parse().unwrap();
    let channel_older = ChannelPost::on_thread(channel, channel_thread.clone(), alice.clone(), "channel older");
    publish(&js, channel_older.subject(), &channel_older).await;
    for _ in 0..260 {
        publish_raw(&js, "ants.noise".to_owned(), "{}".to_owned()).await;
    }
    let mut recent = Vec::new();
    let mut channel_recent = Vec::new();
    let mut aggregate = Vec::new();
    for i in 0..5 {
        let item = Envelope::on_thread(thread.clone(), ant.clone(), alice.clone(), format!("recent {i}"));
        publish(&js, item.subject(), &item).await;
        recent.push(item.id);
        aggregate.push(item.id);
        let item = ChannelPost::on_thread(
            "ops".parse().unwrap(),
            channel_thread.clone(),
            alice.clone(),
            format!("channel {i}"),
        );
        publish(&js, item.subject(), &item).await;
        channel_recent.push(item.id);
        aggregate.push(item.id);
    }
    let mut aggregate_expected = aggregate.clone();
    aggregate_expected.insert(0, older.id);
    aggregate_expected.insert(1, channel_older.id);
    for (path, mut expected) in [
        (
            f.path(&format!("/threads/{thread}/messages?limit=5")),
            recent.iter().rev().copied().chain([older.id]).collect::<Vec<_>>(),
        ),
        (f.path("/inbox?limit=5"), recent.iter().rev().copied().chain([older.id]).collect::<Vec<_>>()),
        (
            f.path("/channels/ops/messages?limit=5"),
            channel_recent.iter().copied().chain([channel_older.id]).collect::<Vec<_>>(),
        ),
        (f.path("/messages?limit=5"), aggregate_expected),
    ] {
        let mut all = Vec::new();
        let mut cursor = None;
        loop {
            let target = cursor.as_ref().map_or_else(|| path.clone(), |cursor| format!("{path}&cursor={cursor}"));
            let (status, _, page) = call(&f, "GET", &target, &jwt, &human, b"", None).await;
            assert_eq!(status, StatusCode::OK, "{page}");
            let ids = page["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| Uuid::parse_str(item["id"].as_str().unwrap()).unwrap())
                .collect::<Vec<_>>();
            assert!(ids.len() <= 5);
            all.extend(ids);
            cursor = page["next_cursor"].as_str().map(str::to_owned);
            if page["items"].as_array().unwrap().is_empty() {
                assert!(cursor.is_none(), "{target}: {page}");
            }
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(all.len(), expected.len(), "{path}: {all:?}");
        if path.contains("/channels/") || path.ends_with("/messages?limit=5") && !path.contains("/threads/") {
            all.sort();
            expected.sort();
        }
        assert_eq!(all, expected, "{path}");
    }
}

#[tokio::test]
async fn messaging_quiet_thread_replay_does_not_return_old_entities() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let thread = ThreadId::generate();
    let old = Envelope::on_thread(thread.clone(), "dev-a".parse().unwrap(), "alice".parse().unwrap(), "old");
    publish(&js, old.subject(), &old).await;
    let who = principal(&f, &human, &jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let scopes = [api::Scope::new(format!("thread:{thread}")).unwrap()];
    let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
    let (cursor, _, _) = messaging_frame(&frames[0]);
    for _ in 0..3 {
        let noise =
            Envelope::on_thread(ThreadId::generate(), "bob".parse().unwrap(), "dev-a".parse().unwrap(), "noise");
        publish(&js, noise.subject(), &noise).await;
    }
    let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, cursor.as_deref()).await.unwrap();
    assert!(frames.is_empty(), "{frames:?}");
}

#[tokio::test]
async fn messaging_old_active_and_opaque_threads_keep_all_matching_messages() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let old: ThreadId =
        Uuid::new_v7(uuid::Timestamp::from_unix(uuid::NoContext, 1_700_000_000, 0)).to_string().parse().unwrap();
    let opaque: ThreadId = "digest-ganondorf".parse().unwrap();
    let mut cases = Vec::new();
    for thread in [old, opaque] {
        let older = Envelope::on_thread(thread.clone(), "dev-a".parse().unwrap(), "alice".parse().unwrap(), "older");
        publish(&js, older.subject(), &older).await;
        cases.push((thread, older.id));
    }
    for _ in 0..260 {
        publish_raw(&js, "ants.noise".to_owned(), "{}".to_owned()).await;
    }
    for (thread, older) in cases {
        let recent = Envelope::on_thread(thread.clone(), "dev-a".parse().unwrap(), "alice".parse().unwrap(), "recent");
        publish(&js, recent.subject(), &recent).await;
        let path = f.path(&format!("/threads/{thread}/messages?limit=5"));
        let (status, _, page) = call(&f, "GET", &path, &jwt, &human, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert_eq!(page["items"][0]["id"], recent.id.to_string());
        assert_eq!(page["items"][1]["id"], older.to_string());
    }
}

#[tokio::test]
async fn messaging_assistant_inbox_and_keeper_thread_reads_keep_their_scope() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let assistant = KeyPair::new_user();
    let assistant_jwt = f.jwt(&assistant, "pa", "assistant");
    let keeper = KeyPair::new_user();
    let keeper_jwt = f.jwt(&keeper, "keeper", "keeper");
    let alice: UserId = "alice".parse().unwrap();
    let pa: UserId = "pa".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let carol: UserId = "carol".parse().unwrap();
    let thread = ThreadId::generate();
    let human_message = Envelope::on_thread(thread.clone(), bob.clone(), alice.clone(), "human inbox");
    let assistant_message = Envelope::on_thread(thread.clone(), bob.clone(), pa.clone(), "assistant inbox");
    let foreign = Envelope::on_thread(thread.clone(), bob, carol, "foreign thread message");
    for message in [&human_message, &assistant_message, &foreign] {
        publish(&js, message.subject(), message).await;
    }
    let (status, _, page) = call(&f, "GET", &f.path("/inbox?limit=5"), &assistant_jwt, &assistant, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    assert_eq!(page["items"][0]["id"], human_message.id.to_string());
    let path = f.path(&format!("/threads/{thread}/messages?limit=5"));
    for (key, jwt) in [(&assistant, &assistant_jwt), (&keeper, &keeper_jwt)] {
        let (status, _, page) = call(&f, "GET", &path, jwt, key, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert!(page["items"].as_array().unwrap().iter().any(|item| item["id"] == foreign.id.to_string()));
    }
}

#[tokio::test]
async fn messaging_repeated_approval_ids_keep_the_first_publication() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let ant: UserId = "dev-a".parse().unwrap();
    let thread = ThreadId::generate();
    let mut request = ants_proto::ApprovalRequest::new(
        ant,
        thread.clone(),
        ants_proto::ToolCall::default(),
        vec![ants_proto::Verdict::AllowOnce],
        Duration::from_secs(60),
    );
    let ahead = u64::try_from((chrono::Utc::now() + chrono::Duration::minutes(2)).timestamp()).unwrap();
    request.id = Uuid::new_v7(uuid::Timestamp::from_unix(uuid::NoContext, ahead, 0));
    publish(&js, request.subject(), &request).await;
    let mut duplicate = request.clone();
    duplicate.thread_id = ThreadId::generate();
    duplicate.options = vec![ants_proto::Verdict::Reject];
    publish(&js, duplicate.subject(), &duplicate).await;
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/messages/{}", request.id)), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["thread_id"], thread.to_string());
    let decision = request.decide(ants_proto::Verdict::AllowOnce);
    let body = serde_json::to_vec(&api::Decision {
        id: request.id.to_string(),
        decision: serde_json::to_value(decision).unwrap(),
    })
    .unwrap();
    let (status, _, value) =
        call(&f, "POST", &f.path(&format!("/tool-requests/{}/decision", request.id)), &jwt, &human, &body, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
}

#[tokio::test]
async fn messaging_channel_and_aggregate_history_use_disjoint_newest_windows() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let channel = "ops".parse().unwrap();
    let alice: UserId = "alice".parse().unwrap();
    let thread = ThreadId::generate();
    let older = ChannelPost::on_thread(channel, thread.clone(), alice.clone(), "older");
    publish(&js, older.subject(), &older).await;
    for _ in 0..300 {
        let noise = Envelope::new("bob".parse().unwrap(), "dev-a".parse().unwrap(), "noise");
        publish(&js, noise.subject(), &noise).await;
    }
    let recent = ChannelPost::on_thread("ops".parse().unwrap(), thread, alice, "recent");
    publish(&js, recent.subject(), &recent).await;
    for path in [f.path("/channels/ops/messages?limit=5"), f.path("/messages?limit=5")] {
        let (status, _, page) = call(&f, "GET", &path, &jwt, &human, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert!(page["items"].as_array().unwrap().iter().any(|item| item["id"] == recent.id.to_string()));
    }
    let (status, _, page) = call(&f, "GET", &f.path("/channels/ops/messages?limit=5"), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["items"][0]["id"], older.id.to_string());
    assert_eq!(page["items"][1]["id"], recent.id.to_string());
}

#[tokio::test]
async fn messaging_duplicate_json_keys_are_absent_from_every_channel_and_aggregate_surface() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let thread = ThreadId::generate();
    let channel = "ops".parse().unwrap();
    let post = ChannelPost::on_thread(channel, thread.clone(), alice.clone(), "duplicate JSON key");
    let serialized = serde_json::to_string(&post).unwrap();
    let duplicated = format!("{{\"from\":\"mallory\",{}", &serialized[1..]);
    assert!(serde_json::from_str::<Value>(&duplicated).is_ok());
    assert!(serde_json::from_str::<api::Message>(&duplicated).is_err());
    let duplicate_seq = publish_raw(&js, post.subject(), duplicated).await;
    let (status, _, value) = call(&f, "GET", &f.path(&format!("/messages/{}", post.id)), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{value}");
    let mut prior = Vec::new();
    for scope in ["channel:ops", "messages"] {
        let mut live = sse(&f, &human, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), None).await;
        let (cursor, name, snapshot) = initial_event(live.body_mut()).await;
        assert_eq!(name, "snapshot");
        assert_eq!(
            snapshot["entities"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entity| entity["rev"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            prior,
            "{scope}: {snapshot}"
        );
        let who = principal(&f, &human, &jwt);
        let colony = f.service.colony(&f.account.public_key()).unwrap();
        let scopes = [api::Scope::new(scope).unwrap()];
        let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
        let (direct_cursor, _, direct) = messaging_frame(&frames[0]);
        assert_eq!(
            direct["entities"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entity| entity["rev"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            prior,
            "direct {scope}: {direct}"
        );
        if scope == "messages" {
            let (status, _, value) = call(&f, "GET", &f.path("/messages"), &jwt, &human, b"", None).await;
            assert_eq!(status, StatusCode::OK, "{value}");
            assert_eq!(
                value["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|entity| entity["seq"].as_u64().unwrap())
                    .collect::<Vec<_>>(),
                prior,
                "{value}"
            );
        }
        let sentinel = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), alice.clone(), scope);
        let seq = publish(&js, sentinel.subject(), &sentinel).await;
        assert!(seq > duplicate_seq);
        prior.push(seq);
        let (_, name, change) = initial_event(live.body_mut()).await;
        assert_eq!(name, "change");
        assert_eq!(change["rev"], seq);
        let mut replay = sse(&f, &human, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), cursor.as_deref()).await;
        let (_, name, replayed) = initial_event(replay.body_mut()).await;
        assert_eq!(name, "change");
        assert_eq!(replayed, change);
        let frames =
            messaging::snapshots(&f.service.state, &who, &colony, &scopes, direct_cursor.as_deref()).await.unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(messaging_frame(&frames[0]).2, change);
    }
}

#[tokio::test]
async fn messaging_duplicate_foreign_fields_cannot_change_the_delivered_message_variant() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let thread = ThreadId::generate();
    let post = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), alice.clone(), "hybrid");
    let mut live = sse(&f, &human, &jwt, "&scope=channel:ops", Uuid::new_v4(), None).await;
    let (cursor, _, _) = initial_event(live.body_mut()).await;
    let who = principal(&f, &human, &jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let scopes = [api::Scope::new("channel:ops").unwrap()];
    let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
    let (direct_cursor, _, _) = messaging_frame(&frames[0]);
    let serialized = serde_json::to_string(&post).unwrap();
    let duplicated = format!("{{\"to\":\"bob\",\"to\":\"bob\",{}", &serialized[1..]);
    assert!(matches!(serde_json::from_str::<api::Message>(&duplicated).unwrap(), api::Message::Channel(_)));
    assert!(matches!(
        serde_json::from_value::<api::Message>(serde_json::from_str(&duplicated).unwrap()).unwrap(),
        api::Message::Envelope(_)
    ));
    let forged = publish_raw(&js, post.subject(), duplicated).await;
    let sentinel = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), alice.clone(), "sentinel");
    let sentinel_seq = publish(&js, sentinel.subject(), &sentinel).await;
    assert!(forged < sentinel_seq);
    let (_, name, change) = initial_event(live.body_mut()).await;
    assert_eq!(name, "change");
    assert_eq!(change["rev"], sentinel_seq);
    let mut replay = sse(&f, &human, &jwt, "&scope=channel:ops", Uuid::new_v4(), cursor.as_deref()).await;
    let (_, name, replayed) = initial_event(replay.body_mut()).await;
    assert_eq!(name, "change");
    assert_eq!(replayed, change);
    let (status, _, value) = call(&f, "GET", &f.path(&format!("/messages/{}", post.id)), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{value}");
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/threads/{thread}/messages")), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(
        value["items"].as_array().unwrap().iter().map(|item| item["id"].as_str().unwrap()).collect::<Vec<_>>(),
        [sentinel.id.to_string()]
    );
    let (status, _, value) = call(&f, "GET", &f.path("/messages"), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(
        value["items"].as_array().unwrap().iter().map(|item| item["seq"].as_u64().unwrap()).collect::<Vec<_>>(),
        [sentinel_seq]
    );
    let mut fresh = sse(&f, &human, &jwt, "&scope=channel:ops", Uuid::new_v4(), None).await;
    let (_, name, snapshot) = initial_event(fresh.body_mut()).await;
    assert_eq!(name, "snapshot");
    assert_eq!(
        snapshot["entities"].as_array().unwrap().iter().map(|item| item["rev"].as_u64().unwrap()).collect::<Vec<_>>(),
        [sentinel_seq]
    );
    let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
    let (_, _, direct) = messaging_frame(&frames[0]);
    assert_eq!(direct["entities"], snapshot["entities"]);
    let frames =
        messaging::snapshots(&f.service.state, &who, &colony, &scopes, direct_cursor.as_deref()).await.unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(messaging_frame(&frames[0]).2, change);
}

#[tokio::test]
async fn messaging_approval_lookups_scan_once_for_a_thread_snapshot_and_history() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let ant: UserId = "dev-a".parse().unwrap();
    let thread = ThreadId::generate();
    let other = ThreadId::generate();
    let mut decisions = std::collections::BTreeMap::new();
    let mut own = Vec::new();
    for number in 0..4 {
        let request = ants_proto::ApprovalRequest::new(
            ant.clone(),
            if number == 1 { other.clone() } else { thread.clone() },
            ants_proto::ToolCall::default(),
            Vec::new(),
            Duration::from_secs(60),
        );
        publish(&js, request.subject(), &request).await;
        let decision = request.decide(ants_proto::Verdict::AllowOnce);
        let seq = publish(&js, decision.subject(), &decision).await;
        decisions.insert(seq, (ant.clone(), request.id));
        if number != 1 {
            own.push(seq);
        }
    }
    let sentinel = Envelope::on_thread(thread.clone(), ant, "alice".parse().unwrap(), "sentinel");
    let head = publish(&js, sentinel.subject(), &sentinel).await;
    let mut requests = events::ApprovalRequests::default();
    let retained = messaging::retained_decisions(&js, &thread, &decisions, &mut requests).await.unwrap();
    assert_eq!(retained, own.iter().copied().collect());
    let history_scans = requests.scans();
    let scope = api::Scope::new(format!("thread:{thread}")).unwrap();
    let principal = principal(&f, &human, &jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let mut requests = events::ApprovalRequests::default();
    let entities = events::fresh(
        &colony,
        (Some(&js), &mut requests),
        None,
        events::Source::Messages,
        &scope,
        &principal,
        &events::Head { incarnation: "test".into(), pos: head },
    )
    .await
    .unwrap();
    assert_eq!(
        entities.iter().map(|entity| entity.rev).filter(|seq| decisions.contains_key(seq)).collect::<Vec<_>>(),
        own
    );
    assert_eq!(
        (history_scans, requests.scans()),
        (1, 1),
        "thread history and fresh snapshots should scan once per ant"
    );
}

#[tokio::test]
async fn messaging_thread_snapshots_reject_decisions_before_their_requests() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let ant: UserId = "dev-a".parse().unwrap();
    let thread = ThreadId::generate();
    let request = ants_proto::ApprovalRequest::new(
        ant.clone(),
        thread.clone(),
        ants_proto::ToolCall::default(),
        Vec::new(),
        Duration::from_secs(60),
    );
    let scope = format!("thread:{thread}");
    let scopes = [api::Scope::new(scope.clone()).unwrap()];
    let who = principal(&f, &human, &jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let sentinel = Envelope::on_thread(thread.clone(), ant.clone(), "alice".parse().unwrap(), "before");
    publish(&js, sentinel.subject(), &sentinel).await;
    let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
    let (cursor, _, _) = messaging_frame(&frames[0]);
    let decision = request.decide(ants_proto::Verdict::AllowOnce);
    let decision_seq = publish(&js, decision.subject(), &decision).await;
    let request_seq = publish(&js, request.subject(), &request).await;
    let after = request.decide(ants_proto::Verdict::Reject);
    let after_seq = publish(&js, after.subject(), &after).await;
    let end = Envelope::on_thread(thread.clone(), ant, "alice".parse().unwrap(), "after");
    let end_seq = publish(&js, end.subject(), &end).await;
    let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, cursor.as_deref()).await.unwrap();
    let entities = frames.iter().map(|frame| messaging_frame(frame).2).collect::<Vec<_>>();
    assert_eq!(
        entities.iter().map(|entity| entity["rev"].as_u64().unwrap()).collect::<Vec<_>>(),
        [request_seq, after_seq, end_seq]
    );
    assert!(!entities.iter().any(|entity| entity["rev"] == decision_seq));
    let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
    let (_, _, fresh) = messaging_frame(&frames[0]);
    assert!(!fresh["entities"].as_array().unwrap().iter().any(|entity| entity["rev"] == decision_seq));
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/threads/{thread}/messages")), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert!(!value["items"].as_array().unwrap().iter().any(|entity| entity["seq"] == decision_seq));
    let mut duplicate = request.clone();
    duplicate.thread_id = ThreadId::generate();
    publish(&js, duplicate.subject(), &duplicate).await;
    let repeated = publish(&js, after.subject(), &after).await;
    let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
    let (_, _, fresh) = messaging_frame(&frames[0]);
    assert!(fresh["entities"].as_array().unwrap().iter().any(|entity| entity["rev"] == repeated));
    assert!(!fresh["entities"].as_array().unwrap().iter().any(|entity| entity["rev"] == decision_seq));
}

#[tokio::test]
async fn stored_message_variants_are_consistent_on_live_channel_snapshots_and_aggregate_history() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let thread = ThreadId::generate();
    let channel = "ops".parse().unwrap();
    let post = ChannelPost::on_thread(channel, thread.clone(), alice.clone(), "valid post");
    let note = ants_proto::NotesPost::new(thread.clone(), alice.clone(), "valid note");
    let envelope = Envelope::on_thread(thread.clone(), alice.clone(), bob.clone(), "valid inbox");
    let approval = ants_proto::ApprovalRequest::new(
        bob.clone(),
        thread.clone(),
        ants_proto::ToolCall::default(),
        Vec::new(),
        Duration::from_secs(60),
    );
    let valid = publish_valid_variants(&js, &post, &note, &envelope, &approval).await;
    let forged = publish_forged_variants(&js, &thread, &alice, &bob, &post, &envelope, &approval).await;
    let (last_forged, wrong_subject) = forged;
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/messages/{wrong_subject}")), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{value}");

    for scope in ["messages", "channel:ops"] {
        let expected = if scope == "messages" { valid.clone() } else { vec![valid[0], valid[4]] };
        let mut stream = sse(&f, &human, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), None).await;
        let (cursor, name, snapshot) = initial_event(stream.body_mut()).await;
        assert_eq!(name, "snapshot");
        assert_eq!(
            snapshot["entities"].as_array().unwrap().iter().map(|v| v["rev"].as_u64().unwrap()).collect::<Vec<_>>(),
            expected,
            "{scope}"
        );
        let who = principal(&f, &human, &jwt);
        let colony = f.service.colony(&f.account.public_key()).unwrap();
        let scopes = [api::Scope::new(scope).unwrap()];
        let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
        let (direct_cursor, _, direct) = messaging_frame(&frames[0]);
        assert_eq!(
            direct["entities"].as_array().unwrap().iter().map(|v| v["rev"].as_u64().unwrap()).collect::<Vec<_>>(),
            expected,
            "direct {scope}"
        );
        if scope == "messages" {
            assert_aggregate_variants(&f, &human, &jwt, &post, &approval, &valid).await;
        }
        let fresh = if scope == "messages" {
            Envelope::on_thread(thread.clone(), alice.clone(), bob.clone(), "sentinel")
        } else {
            let post = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), alice.clone(), "sentinel");
            let seq = publish(&js, post.subject(), &post).await;
            assert!(seq > last_forged);
            let (_, name, change) = initial_event(stream.body_mut()).await;
            assert_eq!(name, "change");
            assert_eq!(change["rev"], seq);
            assert_eq!(change["key"], post.id.to_string());
            let mut replay = sse(&f, &human, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), cursor.as_deref()).await;
            let (_, name, replayed) = initial_event(replay.body_mut()).await;
            assert_eq!(name, "change");
            assert_eq!(replayed, change);
            let frames =
                messaging::snapshots(&f.service.state, &who, &colony, &scopes, direct_cursor.as_deref()).await.unwrap();
            assert_eq!(frames.len(), 1);
            let (_, _, direct) = messaging_frame(&frames[0]);
            assert_eq!(direct["rev"], seq);
            continue;
        };
        let seq = publish(&js, fresh.subject(), &fresh).await;
        let (_, name, change) = initial_event(stream.body_mut()).await;
        assert_eq!(name, "change");
        assert_eq!(change["rev"], seq);
        assert_eq!(change["key"], fresh.id.to_string());
        let mut replay = sse(&f, &human, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), cursor.as_deref()).await;
        let (_, name, replayed) = initial_event(replay.body_mut()).await;
        assert_eq!(name, "change");
        assert_eq!(replayed, change);
    }
}

async fn publish_valid_variants(
    js: &async_nats::jetstream::Context,
    post: &ChannelPost,
    note: &ants_proto::NotesPost,
    envelope: &Envelope,
    approval: &ants_proto::ApprovalRequest,
) -> Vec<u64> {
    let thread = &envelope.thread_id;
    let alice = &envelope.from;
    let bob = &envelope.to;
    let webhook =
        Envelope::on_thread(thread.clone(), "github".parse().unwrap(), bob.clone(), "webhook inbox").from_webhook();
    let webhook_post =
        ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), "github".parse().unwrap(), "webhook post")
            .from_webhook(Vec::new());
    let decision = approval.decide(ants_proto::Verdict::AllowOnce);
    let dead = ants_proto::DeadLetter::of_payload(bob.clone(), LogSeq::of_stream(1), 1, "failed", b"bad");
    let timeline = ants_proto::Timeline::new(bob.clone(), thread.clone(), envelope.id, Vec::new(), 0);
    let order = ants_proto::AdminOrder::new(
        alice.clone(),
        "machine".parse().unwrap(),
        bob.clone(),
        ants_proto::AdminOp::Pause,
        "credentials",
    );
    let mut valid = Vec::new();
    for (subject, body) in [
        (post.subject(), serde_json::to_value(post).unwrap()),
        (note.subject(), serde_json::to_value(note).unwrap()),
        (envelope.subject(), serde_json::to_value(envelope).unwrap()),
        (webhook.subject(), serde_json::to_value(&webhook).unwrap()),
        (webhook_post.subject(), serde_json::to_value(&webhook_post).unwrap()),
        (approval.subject(), serde_json::to_value(approval).unwrap()),
        (decision.subject(), serde_json::to_value(&decision).unwrap()),
        (dead.subject(), serde_json::to_value(&dead).unwrap()),
        (timeline.subject(), serde_json::to_value(&timeline).unwrap()),
        (order.subject(), serde_json::to_value(&order).unwrap()),
    ] {
        valid.push(publish(js, subject, &body).await);
    }
    valid
}

async fn publish_forged_variants(
    js: &async_nats::jetstream::Context,
    thread: &ThreadId,
    alice: &UserId,
    bob: &UserId,
    post: &ChannelPost,
    envelope: &Envelope,
    approval: &ants_proto::ApprovalRequest,
) -> (u64, Uuid) {
    let wrong: UserId = "wrong".parse().unwrap();
    let github: UserId = "github".parse().unwrap();
    let note = ants_proto::NotesPost::new(thread.clone(), alice.clone(), "forged note");
    let dead = ants_proto::DeadLetter::of_payload(bob.clone(), LogSeq::of_stream(1), 1, "failed", b"bad");
    let timeline = ants_proto::Timeline::new(bob.clone(), thread.clone(), envelope.id, Vec::new(), 0);
    let order = ants_proto::AdminOrder::new(
        alice.clone(),
        "machine".parse().unwrap(),
        bob.clone(),
        ants_proto::AdminOp::Pause,
        "credentials",
    );
    let webhook = Envelope::on_thread(thread.clone(), github.clone(), bob.clone(), "forged webhook").from_webhook();
    let webhook_post =
        ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), github.clone(), "forged webhook post")
            .from_webhook(Vec::new());
    for (subject, body) in [
        (ants_proto::subject::inbox(bob, alice), serde_json::to_value(post).unwrap()),
        (ants_proto::subject::notes(thread, alice), serde_json::to_value(envelope).unwrap()),
        (ants_proto::subject::chan(&"ops".parse().unwrap(), alice), serde_json::to_value(&note).unwrap()),
        (ants_proto::subject::approvals(bob), serde_json::to_value(envelope).unwrap()),
        (ants_proto::subject::approval_decision(bob, &approval.id), serde_json::to_value(approval).unwrap()),
        (ants_proto::subject::dead(bob), serde_json::to_value(envelope).unwrap()),
        (ants_proto::subject::timeline(thread, bob), serde_json::to_value(envelope).unwrap()),
        (ants_proto::subject::admin_order(&"machine".parse().unwrap(), bob), serde_json::to_value(envelope).unwrap()),
        (ants_proto::subject::inbox(bob, &wrong), serde_json::to_value(envelope).unwrap()),
        (ants_proto::subject::chan(&"ops".parse().unwrap(), &wrong), serde_json::to_value(post).unwrap()),
        (ants_proto::subject::notes(&ThreadId::generate(), alice), serde_json::to_value(&note).unwrap()),
        (ants_proto::subject::approvals(&wrong), serde_json::to_value(approval).unwrap()),
        (ants_proto::subject::dead(&wrong), serde_json::to_value(&dead).unwrap()),
        (ants_proto::subject::timeline(&ThreadId::generate(), bob), serde_json::to_value(&timeline).unwrap()),
        (ants_proto::subject::admin_order(&"other".parse().unwrap(), bob), serde_json::to_value(&order).unwrap()),
        (ants_proto::subject::inbox(bob, &github), serde_json::to_value(&webhook).unwrap()),
        (ants_proto::subject::chan(&"ops".parse().unwrap(), &github), serde_json::to_value(&webhook_post).unwrap()),
    ] {
        publish(js, subject, &body).await;
    }
    let mut hybrid = serde_json::to_value(post).unwrap();
    hybrid["to"] = serde_json::json!(bob);
    assert!(matches!(serde_json::from_value::<api::Message>(hybrid.clone()).unwrap(), api::Message::Envelope(_)));
    publish(js, post.subject(), &hybrid).await;
    let mut hybrid_note = serde_json::to_value(&note).unwrap();
    hybrid_note["to"] = serde_json::json!(bob);
    publish(js, note.subject(), &hybrid_note).await;
    let wrong_subject = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), alice.clone(), "forged ID");
    let last = publish(js, ants_proto::subject::notes(thread, alice), &wrong_subject).await;
    (last, wrong_subject.id)
}

async fn assert_aggregate_variants(
    f: &Fixture,
    human: &KeyPair,
    jwt: &str,
    post: &ChannelPost,
    approval: &ants_proto::ApprovalRequest,
    valid: &[u64],
) {
    let (status, _, value) = call(f, "GET", &f.path("/messages"), jwt, human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(
        value["items"].as_array().unwrap().iter().map(|v| v["seq"].as_u64().unwrap()).collect::<Vec<_>>(),
        valid
    );
    for (index, item) in value["items"].as_array().unwrap().iter().enumerate() {
        assert!(item["stored_at"].is_string(), "{index}: {item}");
    }
    let decision_key = format!("dec10000-0000-0000-0000-{:012x}", valid[6]);
    let (status, _, page) =
        call(f, "GET", &f.path(&format!("/messages?before={decision_key}&limit=1")), jwt, human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["items"][0]["id"], approval.id.to_string());
    let cursor = api::encode_query(&format!("after:{decision_key}"));
    let (status, _, page) =
        call(f, "GET", &f.path(&format!("/messages?cursor={cursor}&limit=1")), jwt, human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["items"][0]["seq"], valid[7]);
    let (status, _, value) = call(f, "GET", &f.path(&format!("/messages/{}", post.id)), jwt, human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["id"], post.id.to_string());
}

#[tokio::test]
async fn messaging_find_and_thread_history_validate_channel_and_notes_subjects() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let thread = ThreadId::generate();
    let message = Envelope::on_thread(thread.clone(), bob.clone(), alice.clone(), "valid inbox");
    let message_seq = publish(&js, message.subject(), &message).await;
    let note = ants_proto::NotesPost::new(thread.clone(), alice.clone(), "valid notes");
    let note_seq = publish(&js, note.subject(), &note).await;
    let post = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), alice.clone(), "valid channel");
    let post_seq = publish(&js, post.subject(), &post).await;
    let webhook = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), bob.clone(), "valid webhook");
    let webhook = ChannelPost { webhook: true, ..webhook };
    let webhook_seq = publish(&js, webhook.subject(), &webhook).await;
    let forged_channel = ChannelPost::on_thread("dev".parse().unwrap(), thread.clone(), alice.clone(), "wrong channel");
    publish(&js, ants_proto::subject::chan(&post.channel, &alice), &forged_channel).await;
    let forged_sender = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), bob.clone(), "wrong sender");
    publish(&js, ants_proto::subject::chan(&post.channel, &alice), &forged_sender).await;
    let forged_flag = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), alice.clone(), "wrong flag");
    publish(&js, ants_proto::subject::webhook_chan(&post.channel, &alice), &forged_flag).await;
    let forged_note = ants_proto::NotesPost::new(thread.clone(), bob.clone(), "wrong notes sender");
    publish(&js, ants_proto::subject::notes(&thread, &alice), &forged_note).await;
    let forged_thread = ants_proto::NotesPost::new(ThreadId::generate(), alice.clone(), "wrong notes thread");
    publish(&js, ants_proto::subject::notes(&thread, &alice), &forged_thread).await;
    let forged_inbox = Envelope::on_thread(thread.clone(), bob.clone(), alice.clone(), "wrong inbox");
    publish(&js, ants_proto::subject::inbox(&alice, &alice), &forged_inbox).await;
    let timeline = ants_proto::Timeline::new(bob, thread.clone(), message.id, Vec::new(), 0);
    let timeline_seq = publish(&js, timeline.subject(), &timeline).await;
    for (id, expected) in [
        (message.id, Some(message_seq)),
        (note.id, Some(note_seq)),
        (post.id, Some(post_seq)),
        (webhook.id, Some(webhook_seq)),
        (forged_channel.id, None),
        (forged_sender.id, None),
        (forged_flag.id, None),
        (forged_note.id, None),
        (forged_thread.id, None),
        (forged_inbox.id, None),
    ] {
        let (status, headers, value) =
            call(&f, "GET", &f.path(&format!("/messages/{id}")), &jwt, &human, b"", None).await;
        if let Some(seq) = expected {
            assert_eq!(status, StatusCode::OK, "{id}: {value}");
            assert_eq!(headers["etag"], seq.to_string());
            assert_eq!(value["id"], id.to_string());
        } else {
            assert_eq!(status, StatusCode::NOT_FOUND, "{id}: {value}");
        }
    }
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/threads/{thread}/messages")), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let items = value["items"].as_array().unwrap();
    assert_eq!(
        items.iter().map(|v| v["seq"].as_u64().unwrap()).collect::<Vec<_>>(),
        [timeline_seq, webhook_seq, post_seq, note_seq, message_seq]
    );
    assert_eq!(items[0]["message"], message.id.to_string());
    assert_eq!(
        items[1..].iter().map(|v| v["id"].as_str().unwrap()).collect::<Vec<_>>(),
        [webhook.id.to_string(), post.id.to_string(), note.id.to_string(), message.id.to_string()]
    );
}

#[tokio::test]
async fn messaging_find_and_thread_history_validate_the_clients_wire_variant_for_every_family() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let thread = ThreadId::generate();
    let envelope = Envelope::on_thread(thread.clone(), alice.clone(), bob.clone(), "valid envelope");
    let envelope_seq = publish(&js, envelope.subject(), &envelope).await;
    let post = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), alice.clone(), "valid post");
    let post_seq = publish(&js, post.subject(), &post).await;
    let note = ants_proto::NotesPost::new(thread.clone(), alice.clone(), "valid note");
    let note_seq = publish(&js, note.subject(), &note).await;
    let approval = ants_proto::ApprovalRequest::new(
        bob.clone(),
        thread.clone(),
        ants_proto::ToolCall::default(),
        Vec::new(),
        std::time::Duration::from_secs(60),
    );
    let approval_seq = publish(&js, approval.subject(), &approval).await;
    let decision = approval.decide(ants_proto::Verdict::AllowOnce);
    let decision_seq = publish(&js, decision.subject(), &decision).await;
    let dead = ants_proto::DeadLetter::of_envelope(
        bob.clone(),
        LogSeq::of_stream(envelope_seq),
        3,
        "failed",
        envelope.clone(),
    );
    let dead_seq = publish(&js, dead.subject(), &dead).await;
    let timeline = ants_proto::Timeline::new(bob.clone(), thread.clone(), envelope.id, Vec::new(), 0);
    let timeline_seq = publish(&js, timeline.subject(), &timeline).await;
    let (order, order_seq, move_order, move_seq) = publish_wire_orders_and_other_approval(&js, &alice, &bob).await;
    publish_forged_message_families(&f, &js, &human, &jwt, &thread, &approval).await;

    for (id, seq) in [
        (envelope.id, envelope_seq),
        (post.id, post_seq),
        (note.id, note_seq),
        (approval.id, approval_seq),
        (order.id, order_seq),
        (move_order.id, move_seq),
    ] {
        let (status, headers, value) =
            call(&f, "GET", &f.path(&format!("/messages/{id}")), &jwt, &human, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{id}: {value}");
        assert_eq!(headers["etag"], seq.to_string());
    }
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/threads/{thread}/messages")), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let items = value["items"].as_array().unwrap();
    assert_eq!(
        items.iter().map(|v| v["seq"].as_u64().unwrap()).collect::<Vec<_>>(),
        [timeline_seq, dead_seq, decision_seq, approval_seq, note_seq, post_seq, envelope_seq]
    );
    assert_eq!(items[0]["message"], envelope.id.to_string());
    assert_eq!(items[1]["envelope"]["id"], envelope.id.to_string());
    assert_eq!(items[2]["request_id"], approval.id.to_string());
    assert_eq!(items[3]["id"], approval.id.to_string());
    assert_message_snapshot_keys(
        &f,
        &human,
        &jwt,
        &thread,
        &[
            (approval_seq, approval.id.to_string(), serde_json::to_value(&approval).unwrap()),
            (
                decision_seq,
                format!("dec10000-0000-0000-0000-{decision_seq:012x}"),
                serde_json::to_value(&decision).unwrap(),
            ),
            (order_seq, order.id.to_string(), serde_json::to_value(&order).unwrap()),
            (
                timeline_seq,
                format!("feed0000-0000-0000-0000-{timeline_seq:012x}"),
                serde_json::to_value(&timeline).unwrap(),
            ),
            (dead_seq, format!("dead0000-0000-0000-0000-{dead_seq:012x}"), serde_json::to_value(&dead).unwrap()),
        ],
    )
    .await;
}

async fn publish_wire_orders_and_other_approval(
    js: &async_nats::jetstream::Context,
    alice: &UserId,
    bob: &UserId,
) -> (ants_proto::AdminOrder, u64, ants_proto::AdminOrder, u64) {
    let order = ants_proto::AdminOrder::new(
        alice.clone(),
        "machine".parse().unwrap(),
        bob.clone(),
        ants_proto::AdminOp::Pause,
        "credentials",
    );
    let order_seq = publish(js, order.subject(), &order).await;
    let move_order = ants_proto::AdminOrder::new(
        alice.clone(),
        "source".parse().unwrap(),
        bob.clone(),
        ants_proto::AdminOp::Move {
            to: "destination".parse().unwrap(),
            settings: serde_json::Map::new(),
            check: false,
            ignore_missing: false,
        },
        "credentials",
    );
    let move_seq = publish(js, move_order.subjects()[1].clone(), &move_order).await;
    let other_approval = ants_proto::ApprovalRequest::new(
        bob.clone(),
        ThreadId::generate(),
        ants_proto::ToolCall::default(),
        Vec::new(),
        std::time::Duration::from_secs(60),
    );
    publish(js, other_approval.subject(), &other_approval).await;
    let other_decision = other_approval.decide(ants_proto::Verdict::AllowOnce);
    publish(js, other_decision.subject(), &other_decision).await;
    (order, order_seq, move_order, move_seq)
}

async fn assert_message_snapshot_keys(
    f: &Fixture,
    human: &KeyPair,
    jwt: &str,
    thread: &ThreadId,
    expected: &[(u64, String, Value)],
) {
    assert_ne!(expected[0].1, expected[1].1);
    let mut snapshot = sse(f, human, jwt, "&scope=messages", Uuid::new_v4(), None).await;
    snapshot.body_mut().frame().await.unwrap().unwrap();
    let (_, name, value) = event(snapshot.body_mut()).await;
    assert_eq!(name, "snapshot");
    let entities = value["entities"].as_array().unwrap();
    for (rev, key, body) in expected {
        let entity = entities.iter().find(|v| v["rev"] == *rev).unwrap();
        assert_eq!(entity["key"], *key);
        assert_eq!(entity["body"], *body);
    }
    let who = principal(f, human, jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    for scope in ["messages".to_owned(), format!("thread:{thread}")] {
        let scopes = [ants_proto::api::Scope::new(scope).unwrap()];
        let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
        let (_, _, direct) = messaging_frame(&frames[0]);
        let entities = direct["entities"].as_array().unwrap();
        for (rev, key, body) in expected {
            if scopes[0].as_str().starts_with("thread:") && body.get("machine").is_some() {
                continue;
            }
            let entity = entities.iter().find(|v| v["rev"] == *rev).unwrap();
            assert_eq!(entity["key"], *key);
            assert_eq!(entity["body"], *body);
        }
        let keys = entities.iter().map(|v| v["key"].as_str().unwrap()).collect::<std::collections::HashSet<_>>();
        assert_eq!(keys.len(), entities.len());
    }
}

#[tokio::test]
async fn messaging_approval_decision_extra_id_keeps_subject_key_in_snapshots_replay_and_live() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let bob: UserId = "bob".parse().unwrap();
    let thread = ThreadId::generate();
    let request = ants_proto::ApprovalRequest::new(
        bob,
        thread.clone(),
        ants_proto::ToolCall::default(),
        Vec::new(),
        std::time::Duration::from_secs(60),
    );
    let request_seq = publish(&js, request.subject(), &request).await;
    let scope = format!("&scope=thread:{thread}");
    let mut stream = sse(&f, &human, &jwt, &scope, Uuid::new_v4(), None).await;
    let (cursor, name, snapshot) = initial_event(stream.body_mut()).await;
    assert_eq!(name, "snapshot");
    assert_eq!(snapshot["entities"][0]["key"], request.id.to_string());
    assert_eq!(snapshot["entities"][0]["rev"], request_seq);
    let mut decision = serde_json::to_value(request.decide(ants_proto::Verdict::AllowOnce)).unwrap();
    decision["id"] = serde_json::json!(request.id);
    assert!(matches!(
        serde_json::from_value::<ants_proto::api::Message>(decision.clone()).unwrap(),
        ants_proto::api::Message::ApprovalDecision(_)
    ));
    let decision_seq = publish(&js, request.decision_subject(), &decision).await;
    let key = format!("dec10000-0000-0000-0000-{decision_seq:012x}");
    assert_ne!(key, request.id.to_string());
    let (_, name, live) = initial_event(stream.body_mut()).await;
    assert_eq!(name, "change");
    assert_eq!(live["key"], key);
    assert_eq!(live["rev"], decision_seq);
    assert_eq!(live["body"], decision);
    let mut replay = sse(&f, &human, &jwt, &scope, Uuid::new_v4(), cursor.as_deref()).await;
    let (_, name, replayed) = initial_event(replay.body_mut()).await;
    assert_eq!(name, "change");
    assert_eq!(replayed["key"], key);
    assert_eq!(replayed["rev"], decision_seq);
    assert_eq!(replayed["body"], decision);
    for scope in [format!("thread:{thread}"), "messages".to_owned()] {
        let scopes = [ants_proto::api::Scope::new(scope).unwrap()];
        let who = principal(&f, &human, &jwt);
        let colony = f.service.colony(&f.account.public_key()).unwrap();
        let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
        let (_, _, fresh) = messaging_frame(&frames[0]);
        let entities = fresh["entities"].as_array().unwrap();
        let request_entity = entities.iter().find(|entity| entity["rev"] == request_seq).unwrap();
        assert_eq!(request_entity["key"], request.id.to_string());
        assert_eq!(request_entity["body"], serde_json::to_value(&request).unwrap());
        let decision_entity = entities.iter().find(|entity| entity["rev"] == decision_seq).unwrap();
        assert_eq!(decision_entity["key"], key);
        assert_eq!(decision_entity["rev"], decision_seq);
        assert_eq!(decision_entity["body"], decision);
    }
}

async fn publish_forged_message_families(
    f: &Fixture,
    js: &async_nats::jetstream::Context,
    human: &KeyPair,
    jwt: &str,
    thread: &ThreadId,
    approval: &ants_proto::ApprovalRequest,
) {
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let wrong: UserId = "wrong-bot".parse().unwrap();
    for (name, subject) in [
        ("approval", ants_proto::subject::approvals(&wrong)),
        ("decision", ants_proto::subject::approval_decision(&wrong, &Uuid::now_v7())),
        ("dead", ants_proto::subject::dead(&wrong)),
        ("timeline", ants_proto::subject::timeline(thread, &wrong)),
        ("admin", ants_proto::subject::admin_order(&"machine".parse().unwrap(), &wrong)),
    ] {
        for (kind, body) in [
            (
                "envelope",
                serde_json::to_value(Envelope::on_thread(thread.clone(), alice.clone(), bob.clone(), name)).unwrap(),
            ),
            (
                "post",
                serde_json::to_value(ChannelPost::on_thread(
                    "ops".parse().unwrap(),
                    thread.clone(),
                    alice.clone(),
                    name,
                ))
                .unwrap(),
            ),
            ("note", serde_json::to_value(ants_proto::NotesPost::new(thread.clone(), alice.clone(), name)).unwrap()),
        ] {
            let id = body["id"].as_str().unwrap().to_owned();
            publish(js, subject.clone(), &body).await;
            let (status, _, value) = call(f, "GET", &f.path(&format!("/messages/{id}")), jwt, human, b"", None).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{name}/{kind}: {value}");
        }
    }
    let hybrid = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), alice.clone(), "hybrid post");
    let mut hybrid = serde_json::to_value(hybrid).unwrap();
    hybrid["to"] = serde_json::json!(bob);
    assert!(matches!(
        serde_json::from_value::<ants_proto::api::Message>(hybrid.clone()).unwrap(),
        ants_proto::api::Message::Envelope(_)
    ));
    for subject in [ants_proto::subject::chan(&"ops".parse().unwrap(), &alice), ants_proto::subject::approvals(&wrong)]
    {
        publish(js, subject, &hybrid).await;
    }
    let hybrid_note = ants_proto::NotesPost::new(thread.clone(), alice.clone(), "hybrid note");
    let mut hybrid_note = serde_json::to_value(hybrid_note).unwrap();
    hybrid_note["to"] = serde_json::json!(bob);
    assert!(matches!(
        serde_json::from_value::<ants_proto::api::Message>(hybrid_note.clone()).unwrap(),
        ants_proto::api::Message::Envelope(_)
    ));
    publish(js, ants_proto::subject::notes(thread, &alice), &hybrid_note).await;
    let mut approval_hybrid = serde_json::to_value(approval).unwrap();
    let approval_envelope = Envelope::on_thread(thread.clone(), alice.clone(), bob.clone(), "hybrid approval");
    let envelope_fields = serde_json::to_value(&approval_envelope).unwrap();
    approval_hybrid.as_object_mut().unwrap().extend(envelope_fields.as_object().unwrap().clone());
    assert!(matches!(
        serde_json::from_value::<ants_proto::api::Message>(approval_hybrid.clone()).unwrap(),
        ants_proto::api::Message::Envelope(_)
    ));
    publish(js, ants_proto::subject::approvals(&wrong), &approval_hybrid).await;
    for id in [hybrid["id"].as_str().unwrap(), hybrid_note["id"].as_str().unwrap(), &approval_envelope.id.to_string()] {
        let (status, _, value) = call(f, "GET", &f.path(&format!("/messages/{id}")), jwt, human, b"", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{id}: {value}");
    }
}

#[tokio::test]
async fn messaging_thread_replay_keeps_only_decisions_whose_requests_precede_the_cursor() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let thread = ThreadId::generate();
    let other = ThreadId::generate();
    let request = |thread| {
        ants_proto::ApprovalRequest::new(
            bob.clone(),
            thread,
            ants_proto::ToolCall::default(),
            Vec::new(),
            std::time::Duration::from_secs(60),
        )
    };
    let own = request(thread.clone());
    let foreign = request(other);
    let own_seq = publish(&js, own.subject(), &own).await;
    publish(&js, foreign.subject(), &foreign).await;
    let scope = format!("&scope=thread:{thread}");
    let mut snapshot = sse(&f, &human, &jwt, &scope, Uuid::new_v4(), None).await;
    let (cursor, name, value) = initial_event(snapshot.body_mut()).await;
    assert_eq!(name, "snapshot");
    let own_entity = value["entities"].as_array().unwrap().iter().find(|v| v["rev"] == own_seq).unwrap();
    assert_eq!(own_entity["key"], own.id.to_string());
    assert_eq!(own_entity["body"], serde_json::to_value(&own).unwrap());
    assert!(!value["entities"].as_array().unwrap().iter().any(|v| v["body"]["id"] == foreign.id.to_string()));
    let decision = own.decide(ants_proto::Verdict::AllowOnce);
    let foreign_decision = foreign.decide(ants_proto::Verdict::Reject);
    let decision_seq = publish(&js, decision.subject(), &decision).await;
    publish(&js, foreign_decision.subject(), &foreign_decision).await;
    let sentinel = Envelope::on_thread(thread, alice, bob, "sentinel");
    publish(&js, sentinel.subject(), &sentinel).await;
    let (_, name, live) = initial_event(snapshot.body_mut()).await;
    assert_eq!(name, "change");
    assert_eq!(live["key"], format!("dec10000-0000-0000-0000-{decision_seq:012x}"));
    assert_eq!(live["rev"], decision_seq);
    assert_eq!(live["body"], serde_json::to_value(&decision).unwrap());
    let mut replay = sse(&f, &human, &jwt, &scope, Uuid::new_v4(), cursor.as_deref()).await;
    let (_, name, value) = initial_event(replay.body_mut()).await;
    assert_eq!(name, "change");
    assert_eq!(value["key"], live["key"]);
    assert_ne!(own_entity["key"], value["key"]);
    assert_eq!(value["rev"], decision_seq);
    assert_eq!(value["body"], serde_json::to_value(&decision).unwrap());
    let (_, name, value) = initial_event(replay.body_mut()).await;
    assert_eq!(name, "change");
    assert_eq!(value["body"]["id"], sentinel.id.to_string());
}

#[tokio::test]
async fn messaging_thread_replay_looks_up_requests_before_the_cursor() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let thread = ThreadId::generate();
    let other = ThreadId::generate();
    let request = |thread| {
        ants_proto::ApprovalRequest::new(
            bob.clone(),
            thread,
            ants_proto::ToolCall::default(),
            Vec::new(),
            std::time::Duration::from_secs(60),
        )
    };
    let own = request(thread.clone());
    let foreign = request(other);
    let own_seq = publish(&js, own.subject(), &own).await;
    let foreign_seq = publish(&js, foreign.subject(), &foreign).await;
    let scopes = [ants_proto::api::Scope::new(format!("thread:{thread}")).unwrap()];
    let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
    assert_eq!(frames.len(), 1);
    let (cursor, name, snapshot) = messaging_frame(&frames[0]);
    assert_eq!(name, "snapshot");
    assert_eq!(snapshot["entities"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["entities"][0]["body"]["id"], own.id.to_string());
    assert_eq!(snapshot["entities"][0]["key"], own.id.to_string());
    assert_eq!(snapshot["entities"][0]["body"], serde_json::to_value(&own).unwrap());
    assert_eq!(snapshot["entities"][0]["rev"], own_seq);
    assert_eq!(snapshot["watermark"], foreign_seq);
    let cursor = cursor.unwrap();
    assert!(foreign_seq > own_seq);
    let decision = own.decide(ants_proto::Verdict::AllowOnce);
    let foreign_decision = foreign.decide(ants_proto::Verdict::Reject);
    let decision_seq = publish(&js, decision.subject(), &decision).await;
    let foreign_decision_seq = publish(&js, foreign_decision.subject(), &foreign_decision).await;
    let sentinel = Envelope::on_thread(thread, bob, "alice".parse().unwrap(), "sentinel");
    let sentinel_seq = publish(&js, sentinel.subject(), &sentinel).await;
    let frames = messaging::snapshots(&f.service.state, &who, &colony, &scopes, Some(&cursor)).await.unwrap();
    assert_eq!(frames.len(), 2, "{frames:?}");
    let (_, name, own_change) = messaging_frame(&frames[0]);
    assert_eq!(name, "change");
    assert_eq!(own_change["key"], format!("dec10000-0000-0000-0000-{decision_seq:012x}"));
    assert_ne!(snapshot["entities"][0]["key"], own_change["key"]);
    assert_eq!(own_change["body"], serde_json::to_value(&decision).unwrap());
    assert_eq!(own_change["rev"], decision_seq);
    let fresh = messaging::snapshots(&f.service.state, &who, &colony, &scopes, None).await.unwrap();
    let (_, _, fresh) = messaging_frame(&fresh[0]);
    let fresh_decision = fresh["entities"].as_array().unwrap().iter().find(|v| v["rev"] == decision_seq).unwrap();
    assert_eq!(fresh_decision["key"], own_change["key"]);
    assert_eq!(fresh_decision["body"], own_change["body"]);
    let (_, name, sentinel_change) = messaging_frame(&frames[1]);
    assert_eq!(name, "change");
    assert_eq!(sentinel_change["body"]["id"], sentinel.id.to_string());
    assert_eq!(sentinel_change["rev"], sentinel_seq);
    assert!(decision_seq < foreign_decision_seq && foreign_decision_seq < sentinel_seq);
    assert!(!frames.iter().any(|frame| frame.contains(&foreign.id.to_string())));
}

fn messaging_frame(frame: &str) -> (Option<String>, String, Value) {
    let cursor = frame.lines().find_map(|line| line.strip_prefix("id: ")).map(str::to_owned);
    let name = frame.lines().find_map(|line| line.strip_prefix("event: ")).unwrap().to_owned();
    let event = frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
    (cursor, name, serde_json::from_str(event).unwrap())
}

#[tokio::test]
async fn approval_request_index_scans_only_new_positions_of_each_ants_subject() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let ant: UserId = "dev-a".parse().unwrap();
    let other: UserId = "dev-b".parse().unwrap();
    let thread = ThreadId::generate();
    let request = |ant, thread| {
        ants_proto::ApprovalRequest::new(
            ant,
            thread,
            ants_proto::ToolCall::default(),
            Vec::new(),
            Duration::from_secs(60),
        )
    };
    let own = request(ant.clone(), thread.clone());
    let second = request(ant.clone(), thread.clone());
    let foreign = request(other.clone(), thread.clone());
    let forged = request(other.clone(), thread);
    let own_seq = publish(&js, own.subject(), &own).await;
    let unrelated = Envelope::new(ant.clone(), "alice".parse().unwrap(), "unrelated");
    let unrelated_seq = publish(&js, unrelated.subject(), &unrelated).await;
    let second_seq = publish(&js, second.subject(), &second).await;
    let forged_seq = publish(&js, ants_proto::subject::approvals(&ant), &forged).await;
    let foreign_seq = publish(&js, foreign.subject(), &foreign).await;
    let decision_seq = publish(&js, own.decision_subject(), &own.decide(ants_proto::Verdict::AllowOnce)).await;
    let mut hybrid = serde_json::to_value(&own).unwrap();
    let envelope = Envelope::new(ant.clone(), "alice".parse().unwrap(), "hybrid");
    hybrid["from"] = serde_json::json!(envelope.from);
    hybrid["to"] = serde_json::json!(envelope.to);
    hybrid["text"] = serde_json::json!(envelope.text);
    hybrid["turn_budget"] = serde_json::json!(envelope.turn_budget);
    hybrid["sent_at"] = serde_json::json!(envelope.sent_at);
    hybrid["id"] = serde_json::json!(Uuid::now_v7());
    assert!(matches!(serde_json::from_value::<api::Message>(hybrid.clone()).unwrap(), api::Message::Envelope(_)));
    let hybrid_id = hybrid["id"].as_str().unwrap().to_owned();
    let hybrid_seq = publish(&js, own.subject(), &hybrid).await;
    let duplicate = request(ant.clone(), own.thread_id.clone());
    let mut raw = serde_json::to_value(&duplicate).unwrap();
    raw["from"] = serde_json::json!(ant);
    raw["text"] = serde_json::json!("hybrid request");
    raw["turn_budget"] = serde_json::json!(0);
    raw["sent_at"] = serde_json::json!(chrono::Utc::now());
    let serialized = serde_json::to_string(&raw).unwrap();
    let duplicated =
        format!("{{\"to\":\"bob\",\"to\":\"bob\",\"attachments\":[],\"attachments\":[],{}", &serialized[1..]);
    assert!(matches!(serde_json::from_str::<api::Message>(&duplicated).unwrap(), api::Message::ApprovalRequest(_)));
    assert!(matches!(
        serde_json::from_value::<api::Message>(serde_json::from_str(&duplicated).unwrap()).unwrap(),
        api::Message::Envelope(_)
    ));
    let duplicate_seq = publish_raw(&js, duplicate.subject(), duplicated).await;
    let mut index = events::ApprovalRequests::default();
    let id = own.id.to_string();
    assert_eq!(index.thread(Some(&js), ant.as_str(), &id, 0).await.unwrap(), None);
    assert_eq!(index.scans(), 0);
    assert_eq!(index.thread(Some(&js), ant.as_str(), &id, own_seq).await.unwrap(), Some(own.thread_id.clone()));
    assert_eq!(index.scans(), 1);
    assert_eq!(index.thread(Some(&js), ant.as_str(), &second.id.to_string(), unrelated_seq).await.unwrap(), None);
    assert_eq!(index.scans(), 2);
    assert_eq!(
        index.thread(Some(&js), ant.as_str(), &second.id.to_string(), second_seq).await.unwrap(),
        Some(second.thread_id.clone())
    );
    assert_eq!(index.scans(), 3);
    assert_eq!(
        index.thread(Some(&js), ant.as_str(), &id, decision_seq - 1).await.unwrap(),
        Some(own.thread_id.clone())
    );
    assert_eq!(index.scans(), 4);
    assert_eq!(index.thread(Some(&js), ant.as_str(), &forged.id.to_string(), forged_seq).await.unwrap(), None);
    assert_eq!(
        index.thread(Some(&js), ant.as_str(), &id, decision_seq - 1).await.unwrap(),
        Some(own.thread_id.clone())
    );
    assert_eq!(index.scans(), 4);
    assert_eq!(index.thread(Some(&js), ant.as_str(), &id, own_seq - 1).await.unwrap(), None);
    assert_eq!(
        index.thread(Some(&js), other.as_str(), &foreign.id.to_string(), foreign_seq).await.unwrap(),
        Some(foreign.thread_id.clone())
    );
    assert_eq!(index.scans(), 5);
    assert_eq!(
        index.thread(Some(&js), other.as_str(), &foreign.id.to_string(), decision_seq - 1).await.unwrap(),
        Some(foreign.thread_id)
    );
    assert_eq!(index.scans(), 5);
    assert_eq!(index.thread(Some(&js), ant.as_str(), &hybrid_id, hybrid_seq).await.unwrap(), None);
    assert_eq!(index.scans(), 6);
    assert_eq!(index.thread(Some(&js), ant.as_str(), &duplicate.id.to_string(), duplicate_seq).await.unwrap(), None);
    assert_eq!(index.scans(), 7);
}

#[tokio::test]
async fn approval_decisions_use_valid_prior_requests_of_the_same_ant_and_stable_keys() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let ant: UserId = "dev-a".parse().unwrap();
    let other: UserId = "dev-b".parse().unwrap();
    let alice: UserId = "alice".parse().unwrap();
    let thread = ThreadId::generate();
    let foreign = ThreadId::generate();
    let request = |ant, thread| {
        ants_proto::ApprovalRequest::new(
            ant,
            thread,
            ants_proto::ToolCall::default(),
            Vec::new(),
            Duration::from_secs(60),
        )
    };
    let own = request(ant.clone(), thread.clone());
    let second = request(ant.clone(), thread.clone());
    let unrelated = request(ant.clone(), foreign.clone());
    let missing = request(other.clone(), thread.clone());
    let forged = request(other.clone(), thread.clone());
    publish(&js, own.subject(), &own).await;
    publish(&js, second.subject(), &second).await;
    publish(&js, unrelated.subject(), &unrelated).await;
    publish(&js, ants_proto::subject::approvals(&ant), &forged).await;
    let scope = format!("&scope=thread:{thread}");
    let mut live = sse(&f, &human, &jwt, &scope, Uuid::new_v4(), None).await;
    let (cursor, name, snapshot) = initial_event(live.body_mut()).await;
    assert_eq!(name, "snapshot");
    assert_eq!(snapshot["entities"].as_array().unwrap().len(), 2);
    let mut changes = Vec::new();
    for (request, verdict) in [
        (&own, ants_proto::Verdict::AllowOnce),
        (&unrelated, ants_proto::Verdict::Reject),
        (&missing, ants_proto::Verdict::Reject),
        (&forged, ants_proto::Verdict::Reject),
        (&second, ants_proto::Verdict::Reject),
        (&own, ants_proto::Verdict::Reject),
    ] {
        let decision = request.decide(verdict);
        let subject = if request.id == forged.id {
            ants_proto::subject::approval_decision(&ant, &forged.id)
        } else {
            decision.subject()
        };
        let mut body = serde_json::to_value(decision).unwrap();
        if request.id == forged.id {
            body["ant"] = serde_json::json!(ant);
        }
        let seq = publish(&js, subject, &body).await;
        if request.id == own.id || request.id == second.id {
            changes.push((seq, body));
        }
    }
    let sentinel = Envelope::on_thread(thread.clone(), alice.clone(), ant.clone(), "sentinel");
    let sentinel_seq = publish(&js, sentinel.subject(), &sentinel).await;
    for (seq, body) in &changes {
        let (_, name, change) = initial_event(live.body_mut()).await;
        assert_eq!(name, "change");
        assert_eq!(change["rev"], *seq);
        assert_eq!(change["body"], *body);
        assert_eq!(change["key"], format!("dec10000-0000-0000-0000-{seq:012x}"));
    }
    let (_, name, sentinel_change) = initial_event(live.body_mut()).await;
    assert_eq!(name, "change");
    assert_eq!(sentinel_change["rev"], sentinel_seq);
    let mut replay = sse(&f, &human, &jwt, &scope, Uuid::new_v4(), cursor.as_deref()).await;
    for (seq, body) in &changes {
        let (_, name, change) = initial_event(replay.body_mut()).await;
        assert_eq!(name, "change");
        assert_eq!(change["rev"], *seq);
        assert_eq!(change["body"], *body);
    }
    let (_, name, replayed) = initial_event(replay.body_mut()).await;
    assert_eq!(name, "change");
    assert_eq!(replayed, sentinel_change);
    let (status, _, page) = call(
        &f,
        "GET",
        &f.path(&format!("/threads/{thread}/messages?before={}", sentinel.id)),
        &jwt,
        &human,
        b"",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(
        page["items"].as_array().unwrap().iter().filter_map(|v| v.get("request_id")).collect::<Vec<_>>(),
        [serde_json::json!(own.id), serde_json::json!(second.id), serde_json::json!(own.id)].iter().collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn messaging_search_drops_forged_inbox_and_channel_payloads_before_listing_threads() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let ant: UserId = "dev-a".parse().unwrap();
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let mallory: UserId = "mallory".parse().unwrap();
    let thread = ThreadId::generate();
    let standalone = ThreadId::generate();
    let valid = Envelope::on_thread(thread.clone(), bob.clone(), alice.clone(), "visible message")
        .with_owner(Some(alice.clone()));
    publish(&js, valid.subject(), &valid).await;
    let forged = Envelope::on_thread(thread.clone(), mallory.clone(), bob.clone(), "FORGED inbox")
        .with_owner(Some(mallory.clone()));
    publish(&js, ants_proto::subject::inbox(&bob, &ant), &forged).await;
    let forged = Envelope::on_thread(standalone.clone(), mallory.clone(), bob.clone(), "FORGED standalone")
        .with_owner(Some(mallory.clone()));
    publish(&js, ants_proto::subject::inbox(&bob, &ant), &forged).await;
    let mut post = ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), mallory.clone(), "FORGED post");
    post.owner = Some(mallory.clone());
    publish(&js, ants_proto::subject::chan(&post.channel, &ant), &post).await;
    let mut post =
        ChannelPost::on_thread("ops".parse().unwrap(), standalone.clone(), mallory.clone(), "FORGED standalone post");
    post.owner = Some(mallory.clone());
    publish(&js, ants_proto::subject::chan(&post.channel, &ant), &post).await;
    for path in [
        "/messages/search?grep=forged",
        "/messages/search?from=mallory",
        "/messages/search?channel=ops&type=post&grep=forged",
        "/threads?grep=forged",
        "/threads?owner=mallory",
    ] {
        let (status, _, value) = call(&f, "GET", &f.path(path), &jwt, &human, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{path}: {value}");
        assert_eq!(value["items"], serde_json::json!([]), "{path}: {value}");
    }
    let (status, _, value) = call(&f, "GET", &f.path("/threads?grep=visible"), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 1);
    let item = &value["items"][0];
    assert_eq!(item["thread_id"], thread.to_string());
    assert_eq!(item["owner"], "alice");
    assert_eq!(item["opening"], "visible message");
    assert_eq!(item["users"], serde_json::json!(["alice", "bob"]));
    assert_eq!(item["messages"], 1);
}

#[tokio::test]
async fn messaging_search_validates_delivered_variants_before_paging_and_listing_threads() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    let thread = ThreadId::generate();
    let standalone = ThreadId::generate();
    let valid = publish_search_variants(&js, &alice, &bob, &ant, &thread, &standalone).await;

    for path in [
        "/messages/search?grep=hybrid&limit=1",
        "/messages/search?type=post&grep=hybrid&limit=1",
        "/messages/search?type=note&grep=hybrid&limit=1",
        "/threads?grep=hybrid",
    ] {
        let (status, _, value) = call(&f, "GET", &f.path(path), &jwt, &human, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{path}: {value}");
        assert_eq!(value["items"], serde_json::json!([]), "{path}: {value}");
        assert!(value.get("next_cursor").is_none(), "{path}: {value}");
    }

    let (status, _, value) = call(&f, "GET", &f.path("/threads"), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 1, "{value}");
    assert_eq!(value["items"][0]["thread_id"], thread.to_string());
    assert_eq!(value["items"][0]["messages"], valid.len());

    for (kind, indices) in [
        ("message", vec![0]),
        ("escalation", vec![1]),
        ("mention", vec![2]),
        ("post", vec![3]),
        ("note", vec![4]),
        ("approval", vec![5]),
        ("decision", vec![6, 7]),
        ("dead", vec![8]),
    ] {
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("/messages/search?type={kind}")), &jwt, &human, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{kind}: {value}");
        assert_eq!(
            value["items"].as_array().unwrap().iter().map(|item| item["seq"].as_u64().unwrap()).collect::<Vec<_>>(),
            indices.into_iter().map(|index| valid[index].0).collect::<Vec<_>>(),
            "{kind}: {value}"
        );
    }
    assert_search_pages(&f, &human, &jwt, &valid).await;
}

async fn publish_search_variants(
    js: &async_nats::jetstream::Context,
    alice: &UserId,
    bob: &UserId,
    ant: &UserId,
    thread: &ThreadId,
    standalone: &ThreadId,
) -> Vec<(u64, Value)> {
    let channel = "ops".parse().unwrap();
    let message = Envelope::on_thread(thread.clone(), alice.clone(), bob.clone(), "valid message");
    let escalation =
        Envelope::on_thread(thread.clone(), ant.clone(), alice.clone(), "valid escalation").with_escalation(Some(
            ants_proto::Escalation::new(ant.clone(), thread.clone(), ants_proto::EscalationReason::Asked),
        ));
    let post = ChannelPost::on_thread(channel, thread.clone(), alice.clone(), "valid post");
    let mention = post.mention_notice(alice);
    let note = ants_proto::NotesPost::new(thread.clone(), alice.clone(), "valid note");
    let approval = ants_proto::ApprovalRequest::new(
        ant.clone(),
        thread.clone(),
        ants_proto::ToolCall { kind: "execute".into(), title: "valid approval".into(), ..Default::default() },
        vec![ants_proto::Verdict::AllowOnce],
        Duration::from_secs(60),
    );
    let decision = approval.decide(ants_proto::Verdict::AllowOnce);
    let inbox_decision = Envelope::decision(thread.clone(), alice.clone(), decision.clone());
    let dead = ants_proto::DeadLetter::of_envelope(
        ant.clone(),
        LogSeq::of_stream(1),
        1,
        "failed",
        Envelope::on_thread(thread.clone(), alice.clone(), ant.clone(), "valid dead"),
    );
    let mut valid = Vec::new();
    for (subject, mut body) in [
        (message.subject(), serde_json::to_value(&message).unwrap()),
        (escalation.subject(), serde_json::to_value(&escalation).unwrap()),
        (mention.subject(), serde_json::to_value(&mention).unwrap()),
        (post.subject(), serde_json::to_value(&post).unwrap()),
        (note.subject(), serde_json::to_value(&note).unwrap()),
        (approval.subject(), serde_json::to_value(&approval).unwrap()),
        (decision.subject(), serde_json::to_value(&decision).unwrap()),
        (inbox_decision.subject(), serde_json::to_value(&inbox_decision).unwrap()),
        (dead.subject(), serde_json::to_value(&dead).unwrap()),
    ] {
        let seq = publish(js, subject, &body).await;
        body["seq"] = seq.into();
        valid.push((seq, body));
        publish_search_hybrid(js, alice, thread, standalone, valid.len()).await;
    }
    valid
}

async fn publish_search_hybrid(
    js: &async_nats::jetstream::Context,
    alice: &UserId,
    thread: &ThreadId,
    standalone: &ThreadId,
    index: usize,
) {
    let target = if index % 4 < 2 { thread.clone() } else { standalone.clone() };
    let (subject, serialized, channel) = if index.is_multiple_of(2) {
        let post = ChannelPost::on_thread("ops".parse().unwrap(), target, alice.clone(), "hybrid channel");
        (post.subject(), serde_json::to_string(&post).unwrap(), true)
    } else {
        let note = ants_proto::NotesPost::new(target, alice.clone(), "hybrid notes");
        (note.subject(), serde_json::to_string(&note).unwrap(), false)
    };
    let duplicated = index.is_multiple_of(3);
    let prefix = if duplicated { r#"{"to":"bob","to":"bob","# } else { r#"{"to":"bob","# };
    let raw = format!("{prefix}{}", &serialized[1..]);
    let delivered = serde_json::from_str::<Value>(&raw).unwrap();
    assert!(matches!(serde_json::from_value::<api::Message>(delivered).unwrap(), api::Message::Envelope(_)));
    if duplicated {
        let raw_message = serde_json::from_str::<api::Message>(&raw).unwrap();
        assert_eq!(matches!(&raw_message, api::Message::Channel(_)), channel);
        assert_eq!(matches!(&raw_message, api::Message::Notes(_)), !channel);
    }
    publish_raw(js, subject, raw).await;
}

async fn assert_search_pages(f: &Fixture, human: &KeyPair, jwt: &str, valid: &[(u64, Value)]) {
    let mut all = Vec::new();
    let mut cursor = None;
    for page in (0..valid.len()).step_by(2) {
        let path = match cursor {
            Some(cursor) => format!("/messages/search?limit=2&cursor={cursor}"),
            None => "/messages/search?limit=2".to_owned(),
        };
        let (status, _, value) = call(f, "GET", &f.path(&path), jwt, human, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{path}: {value}");
        let items = value["items"].as_array().unwrap();
        let end = (page + 2).min(valid.len());
        let expected =
            valid[valid.len() - end..valid.len() - page].iter().map(|(_, body)| body.clone()).collect::<Vec<_>>();
        assert_eq!(items, &expected, "{path}: {value}");
        for item in items {
            assert!(serde_json::from_value::<api::Message>(item.clone()).is_ok());
        }
        all.extend(items.iter().cloned());
        cursor = value.get("next_cursor").map(|cursor| cursor.as_str().unwrap().to_owned());
        if end < valid.len() {
            let decoded: Value = serde_json::from_slice(
                &data_encoding::BASE64URL_NOPAD.decode(cursor.as_ref().unwrap().as_bytes()).unwrap(),
            )
            .unwrap();
            assert_eq!(decoded["seq"], items[0]["seq"]);
        } else {
            assert!(cursor.is_none(), "{path}: {value}");
        }
    }
    all.sort_by_key(|item| item["seq"].as_u64().unwrap());
    assert_eq!(all, valid.iter().map(|(_, body)| body.clone()).collect::<Vec<_>>());
}

#[tokio::test]
async fn messaging_search_keeps_historical_bounds_and_thread_cursors_follow_their_place() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let (a, b, c) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    for thread in [&c, &b, &a] {
        let message = Envelope::on_thread(thread.clone(), bob.clone(), alice.clone(), "cursor");
        publish(&js, message.subject(), &message).await;
    }
    for path in ["/messages?from=alice", "/messages/search?kind=message", "/messages/search?kinds=message"] {
        assert_eq!(call(&f, "GET", &f.path(path), &jwt, &key, b"", None).await.0, StatusCode::BAD_REQUEST);
    }
    assert_eq!(call(&f, "GET", &f.path("/messages"), &jwt, &key, b"", None).await.0, StatusCode::OK);
    let (status, _, value) = call(&f, "GET", &f.path("/messages/search?until=2000-01-01"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"], serde_json::json!([]));
    let (status, _, value) = call(&f, "GET", &f.path("/messages/search?limit=1"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let cursor = value["next_cursor"].as_str().unwrap();
    let decoded: Value =
        serde_json::from_slice(&data_encoding::BASE64URL_NOPAD.decode(cursor.as_bytes()).unwrap()).unwrap();
    assert!(decoded["since"].as_str().is_some());
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/messages/search?limit=1&cursor={cursor}")), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (status, _, value) = call(&f, "GET", &f.path("/threads?limit=1"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["thread_id"], a.to_string());
    let cursor = value["next_cursor"].as_str().unwrap();
    let decoded: Value =
        serde_json::from_slice(&data_encoding::BASE64URL_NOPAD.decode(cursor.as_bytes()).unwrap()).unwrap();
    assert!(decoded["since"].as_str().is_some());
    let message = Envelope::on_thread(c.clone(), bob.clone(), alice.clone(), "new activity");
    publish(&js, message.subject(), &message).await;
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/threads?limit=1&cursor={cursor}")), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["thread_id"], b.to_string());
    assert!(value.get("next_cursor").is_none());
    let mut stale = decoded;
    stale["thread_id"] = ThreadId::generate().to_string().into();
    stale["last_at"] = "2000-01-01T00:00:00Z".into();
    let cursor = data_encoding::BASE64URL_NOPAD.encode(serde_json::to_vec(&stale).unwrap().as_slice());
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/threads?limit=1&cursor={cursor}")), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"], serde_json::json!([]));
    let (status, _, value) = call(&f, "GET", &f.path("/threads?limit=1"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["thread_id"], c.to_string());
}

#[tokio::test]
async fn messaging_search_and_threads_keep_cursor_windows_when_relative_bounds_repeat() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let threads = [ThreadId::generate(), ThreadId::generate(), ThreadId::generate()];
    let mut last_seq = 0;
    for thread in &threads {
        let message = Envelope::on_thread(thread.clone(), bob.clone(), alice.clone(), "relative cursor");
        last_seq = publish(&js, message.subject(), &message).await;
    }

    for route in ["/messages/search", "/threads"] {
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("{route}?since=2h&limit=1")), &jwt, &key, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{route}: {value}");
        assert_eq!(value["items"][0]["thread_id"], threads[2].to_string());
        let cursor = value["next_cursor"].as_str().unwrap();
        let decoded: Value =
            serde_json::from_slice(&data_encoding::BASE64URL_NOPAD.decode(cursor.as_bytes()).unwrap()).unwrap();
        let initial_since = decoded["since"].as_str().unwrap();
        assert!(initial_since.parse::<chrono::DateTime<Utc>>().is_ok());
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("{route}?since=2h&limit=1&cursor={cursor}")), &jwt, &key, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{route}: {value}");
        assert_eq!(value["items"][0]["thread_id"], threads[1].to_string());
        let cursor = value["next_cursor"].as_str().unwrap();
        let decoded: Value =
            serde_json::from_slice(&data_encoding::BASE64URL_NOPAD.decode(cursor.as_bytes()).unwrap()).unwrap();
        assert_eq!(decoded["since"], initial_since);
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("{route}?since=3h&limit=1&cursor={cursor}")), &jwt, &key, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{route}: {value}");
        assert_eq!(value["items"][0]["thread_id"], threads[0].to_string());
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("{route}?since=bad&cursor={cursor}")), &jwt, &key, b"", None).await;
        assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_request")));
    }

    let stored = js.get_stream(ants_proto::STREAM).await.unwrap().get_raw_message(last_seq).await.unwrap().time;
    let stored = chrono::DateTime::<Utc>::from(std::time::SystemTime::from(stored));
    let ready = stored + chrono::Duration::seconds(1) + chrono::Duration::milliseconds(100);
    let mut ticks = tokio::time::interval(std::time::Duration::from_millis(20));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while Utc::now() < ready {
            ticks.tick().await;
        }
    })
    .await
    .unwrap();

    let path = "/messages/search?since=2h&until=1s&limit=1";
    let (status, _, value) = call(&f, "GET", &f.path(path), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["thread_id"], threads[2].to_string());
    let cursor = value["next_cursor"].as_str().unwrap();
    let decoded: Value =
        serde_json::from_slice(&data_encoding::BASE64URL_NOPAD.decode(cursor.as_bytes()).unwrap()).unwrap();
    let initial_until = decoded["until"].as_str().unwrap();
    assert!(initial_until.parse::<chrono::DateTime<Utc>>().is_ok());
    let (status, _, value) = call(&f, "GET", &f.path(&format!("{path}&cursor={cursor}")), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["thread_id"], threads[1].to_string());
    let cursor = value["next_cursor"].as_str().unwrap();
    let decoded: Value =
        serde_json::from_slice(&data_encoding::BASE64URL_NOPAD.decode(cursor.as_bytes()).unwrap()).unwrap();
    assert_eq!(decoded["until"], initial_until);
    let (status, _, value) = call(
        &f,
        "GET",
        &f.path(&format!("/messages/search?since=3h&until=2s&limit=1&cursor={cursor}")),
        &jwt,
        &key,
        b"",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["thread_id"], threads[0].to_string());
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/messages/search?until=bad&cursor={cursor}")), &jwt, &key, b"", None).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_request")));
}

#[tokio::test]
async fn messaging_search_and_threads_refuse_dates_outside_the_jetstream_range_without_aborting() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    for _ in 0..2 {
        let message = Envelope::on_thread(ThreadId::generate(), bob.clone(), alice.clone(), "date bounds");
        publish(&js, message.subject(), &message).await;
    }

    for query in ["until=-262143-01-01", "until=0000-01-01", "until=0000-01-01T00:00:00Z", "until=+10000-01-01"] {
        let (key_name, value) = query.split_once('=').unwrap();
        let query = format!("{key_name}={}", ants_proto::api::encode_query(value));
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("/messages/search?{query}")), &jwt, &key, b"", None).await;
        assert_eq!(
            (status, value["code"].as_str()),
            (StatusCode::BAD_REQUEST, Some("invalid_request")),
            "{query}: {value}"
        );
        assert_eq!(call(&f, "GET", &f.path("/messages/search"), &jwt, &key, b"", None).await.0, StatusCode::OK);
    }

    for route in ["/messages/search", "/threads"] {
        for query in [
            "since=-10000-01-01",
            "since=4400000d",
            "since=+10000-01-01",
            "since=9999-12-31T23:59:60Z",
            "since=9999-12-31T23:59:60",
        ] {
            let (key_name, value) = query.split_once('=').unwrap();
            let query = format!("{key_name}={}", ants_proto::api::encode_query(value));
            let (status, _, value) = call(&f, "GET", &f.path(&format!("{route}?{query}")), &jwt, &key, b"", None).await;
            assert_eq!(
                (status, value["code"].as_str()),
                (StatusCode::BAD_REQUEST, Some("invalid_request")),
                "{route}?{query}: {value}"
            );
            assert_eq!(call(&f, "GET", &f.path(route), &jwt, &key, b"", None).await.0, StatusCode::OK);
        }
        let (status, _, value) = call(&f, "GET", &f.path(&format!("{route}?limit=1")), &jwt, &key, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{route}: {value}");
        let cursor = value["next_cursor"].as_str().unwrap();
        let mut decoded: Value =
            serde_json::from_slice(&data_encoding::BASE64URL_NOPAD.decode(cursor.as_bytes()).unwrap()).unwrap();
        let mut fields = vec!["since"];
        if route == "/messages/search" {
            fields.push("until");
        }
        for field in fields {
            for date in ["-10000-01-01T00:00:00Z", "9999-12-31T23:59:60Z"] {
                let mut changed = decoded.clone();
                changed[field] = date.into();
                let cursor = data_encoding::BASE64URL_NOPAD.encode(serde_json::to_vec(&changed).unwrap().as_slice());
                let (status, _, value) =
                    call(&f, "GET", &f.path(&format!("{route}?cursor={cursor}")), &jwt, &key, b"", None).await;
                assert_eq!(
                    (status, value["code"].as_str()),
                    (StatusCode::BAD_REQUEST, Some("invalid_cursor")),
                    "{route} {field} {date}: {value}"
                );
                assert_eq!(call(&f, "GET", &f.path(route), &jwt, &key, b"", None).await.0, StatusCode::OK);
            }
        }
        decoded["since"] = "0000-01-01T00:00:00Z".into();
        let cursor = data_encoding::BASE64URL_NOPAD.encode(serde_json::to_vec(&decoded).unwrap().as_slice());
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("{route}?cursor={cursor}")), &jwt, &key, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{route}: {value}");
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("{route}?since=9999-12-31")), &jwt, &key, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{route}: {value}");
        assert_eq!(value["items"], serde_json::json!([]));
        let (status, _, value) = call(
            &f,
            "GET",
            &f.path(&format!("{route}?since={}", ants_proto::api::encode_query("2016-12-31T23:59:60Z"))),
            &jwt,
            &key,
            b"",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{route}: {value}");
        assert_eq!(value["items"].as_array().unwrap().len(), 2);
    }
    let (status, _, value) = call(&f, "GET", &f.path("/messages/search?until=0000-01-02"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"], serde_json::json!([]));
    let (status, _, value) =
        call(&f, "GET", &f.path("/messages/search?since=0&until=0000-01-01"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"], serde_json::json!([]));
}

#[tokio::test]
async fn messaging_search_and_thread_cursors_preserve_timestamp_boundaries_and_malformed_cursor_errors() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    for _ in 0..2 {
        let message = Envelope::on_thread(ThreadId::generate(), bob.clone(), alice.clone(), "cursor position");
        publish(&js, message.subject(), &message).await;
    }
    let path = f.path("/threads?limit=1");
    let (status, _, value) = call(&f, "GET", &path, &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let cursor = value["next_cursor"].as_str().unwrap();
    let decoded: Value =
        serde_json::from_slice(&data_encoding::BASE64URL_NOPAD.decode(cursor.as_bytes()).unwrap()).unwrap();
    for route in ["/messages/search", "/threads"] {
        let at = "9999-12-31T23:59:59.999999999Z";
        let encoded = ants_proto::api::encode_query(at);
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("{route}?since={encoded}")), &jwt, &key, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{route} {at}: {value}");
        assert_eq!(value["items"], serde_json::json!([]));
    }
    for at in ["9999-12-31T23:59:60Z", "9999-12-31T23:59:60"] {
        let encoded = ants_proto::api::encode_query(at);
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("/messages/search?since=0&until={encoded}")), &jwt, &key, b"", None).await;
        assert_eq!(
            (status, value["code"].as_str()),
            (StatusCode::BAD_REQUEST, Some("invalid_request")),
            "{at}: {value}"
        );
    }
    let (status, _, value) = call(
        &f,
        "GET",
        &f.path("/messages/search?since=0&until=9999-12-31T23%3A59%3A59.999999999Z"),
        &jwt,
        &key,
        b"",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 2);
    let mut changed = decoded;
    changed["last_at"] = "invalid".into();
    let cursor = data_encoding::BASE64URL_NOPAD.encode(serde_json::to_vec(&changed).unwrap().as_slice());
    let (status, _, value) =
        call(&f, "GET", &f.path(&format!("/threads?cursor={cursor}")), &jwt, &key, b"", None).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_cursor")), "{value}");
    for cursor in ["bad", "e30"] {
        let (status, _, value) =
            call(&f, "GET", &f.path(&format!("/threads?cursor={cursor}")), &jwt, &key, b"", None).await;
        assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_cursor")), "{value}");
    }
    let (status, _, value) = call(&f, "GET", &path, &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["opening"], "cursor position");
}

#[tokio::test]
async fn messaging_thread_listing_preserves_titles_and_reopens_archives_on_dead_letters() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    let thread = ThreadId::generate();
    let mut message = Envelope::on_thread(thread.clone(), ant.clone(), alice.clone(), "opening");
    message.title = Some("Suggested".to_owned());
    let seq = publish(&js, message.subject(), &message).await;
    let kv = DirectKv::new(&js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    let mut marks = ThreadMarks::default();
    marks.archive(&thread, LogSeq::of_stream(seq));
    kv.put(ants_proto::marks_key(&alice), serde_json::to_vec(&marks).unwrap()).await.unwrap();
    let (status, _, value) = call(&f, "GET", &f.path("/threads?archived=true"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["suggestion"], serde_json::json!({"ant":"dev-a","text":"Suggested"}));
    assert!(!value["items"][0]["new_activity"].as_bool().unwrap_or(false));
    let dead = ants_proto::DeadLetter::of_envelope(ant.clone(), LogSeq::of_stream(seq), 1, "failed", message);
    publish(&js, ants_proto::subject::dead(&ant), &dead).await;
    let (status, _, value) = call(&f, "GET", &f.path("/threads"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["thread_id"], thread.to_string());
    assert_eq!(value["items"][0]["new_activity"], true);
    let mut title = ThreadTitle::new(thread.clone(), "placeholder", alice.clone()).unwrap();
    title.title.clear();
    title.sealed = Some(Box::new(Sealed {
        v: ants_proto::SEALED_VERSION,
        device: ants_proto::DeviceId::generate(),
        keys: vec![SealedKey { device: ants_proto::DeviceId::generate(), key: "key".into() }],
        body: "ciphertext".into(),
    }));
    let title_path = f.path(&format!("/threads/{thread}/title"));
    assert_eq!(
        call(&f, "PUT", &title_path, &jwt, &key, &serde_json::to_vec(&title).unwrap(), None).await.0,
        StatusCode::OK
    );
    let (status, _, value) = call(&f, "GET", &f.path("/threads"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["title"], serde_json::to_value(&title).unwrap());
    let humans = DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    for user in [&alice, &bob] {
        humans.put(user.as_str(), serde_json::to_vec(&HumanEntry::new(user.clone())).unwrap()).await.unwrap();
    }
    let mut sealed = Envelope::on_thread(thread.clone(), alice, bob, "");
    sealed.sealed = title.sealed.clone();
    publish(&js, sealed.subject(), &sealed).await;
    let (status, _, value) = call(&f, "GET", &f.path("/threads"), &jwt, &key, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["sealed"], true);
}

#[tokio::test]
async fn messaging_thread_listing_includes_only_verified_assistant_marks() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let js = search_stores(&nats, &mut f).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let assistant = KeyPair::new_user();
    let assistant_jwt = f.jwt(&assistant, "dev-a", "assistant");
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    let (pinned, archived, ordinary) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    let mut archived_seq = 0;
    for thread in [&pinned, &archived, &ordinary] {
        let message = Envelope::on_thread(thread.clone(), bob.clone(), alice.clone(), "mark");
        let seq = publish(&js, message.subject(), &message).await;
        if thread == &archived {
            archived_seq = seq;
        }
    }
    let devices = DirectKv::new(&js, None, ants_proto::DEVICES_BUCKET).await.unwrap();
    let humans = DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let mut grant = ants_proto::AssistantGrant::new(alice.clone(), Some(ant.clone()), Utc::now(), &jwt);
    grant.signature = data_encoding::BASE64URL_NOPAD.encode(&human.sign(&grant.signed()).unwrap());
    humans.put(grant.key(), serde_json::to_vec(&grant).unwrap()).await.unwrap();
    devices
        .put(
            ants_proto::assistant_record_key(&ant),
            serde_json::to_vec(&ants_proto::AssistantRecord { jwt: assistant_jwt.clone() }).unwrap(),
        )
        .await
        .unwrap();
    let threads = DirectKv::new(&js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    let mut marks = ThreadMarks::default();
    marks.pin(&pinned);
    marks.archive(&archived, LogSeq::of_stream(archived_seq));
    threads.put(ants_proto::assisted_marks_key(&alice, &ant), serde_json::to_vec(&marks).unwrap()).await.unwrap();
    for (key, jwt) in [(&human, &jwt), (&assistant, &assistant_jwt)] {
        for (path, expected) in [("/threads?pinned=true", &pinned), ("/threads?archived=true", &archived)] {
            let (status, _, value) = call(&f, "GET", &f.path(path), jwt, key, b"", None).await;
            assert_eq!(status, StatusCode::OK, "{path}: {value}");
            assert_eq!(value["items"].as_array().unwrap().len(), 1);
            assert_eq!(value["items"][0]["thread_id"], expected.to_string());
        }
    }
    let (status, _, value) = call(&f, "GET", &f.path("/threads"), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 2);
    assert!(value["items"].as_array().unwrap().iter().all(|item| item["thread_id"] != archived.to_string()));
    let revoked = ants_proto::revoked_device_key(&assistant.public_key());
    devices
        .put(
            &revoked,
            serde_json::to_vec(&ants_proto::DeviceRevocation {
                key: assistant.public_key(),
                revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
                ..Default::default()
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (status, _, value) = call(&f, "GET", &f.path("/threads?pinned=true"), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"], serde_json::json!([]));
    devices.delete(&revoked).await.unwrap();
    grant.assistant = None;
    grant.issued_at += chrono::Duration::seconds(1);
    grant.signature = data_encoding::BASE64URL_NOPAD.encode(&human.sign(&grant.signed()).unwrap());
    humans.put(grant.key(), serde_json::to_vec(&grant).unwrap()).await.unwrap();
    for path in ["/threads?pinned=true", "/threads?archived=true"] {
        let (status, _, value) = call(&f, "GET", &f.path(path), &jwt, &human, b"", None).await;
        assert_eq!(status, StatusCode::OK, "{path}: {value}");
        assert_eq!(value["items"], serde_json::json!([]));
    }
    let (status, _, value) = call(&f, "GET", &f.path("/threads"), &jwt, &human, b"", None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert!(value["items"].as_array().unwrap().iter().any(|item| item["thread_id"] == archived.to_string()));
}
