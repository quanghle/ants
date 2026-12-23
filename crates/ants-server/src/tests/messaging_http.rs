//! Real HTTP tests for shared thread metadata, channels, notification preferences and filtered history.

use super::*;
use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::{
    ChannelEntry, ChannelPost, Envelope, HumanEntry, LogSeq, NotifyPrefs, Sealed, SealedKey, ThreadId, ThreadMarks,
    ThreadSummary, ThreadTitle, UserId,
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
    f.call(request).await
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
    for bucket in [ants_proto::THREADS_BUCKET, ants_proto::CHANNELS_BUCKET, ants_proto::NOTIFY_BUCKET] {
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
    let thread = ThreadId::generate();
    let title_path = f.path(&format!("/threads/{thread}/title"));
    let summary_path = f.path(&format!("/threads/{thread}/summary"));
    let aggregate = f.path(&format!("/threads/{thread}"));
    let title = ThreadTitle::new(thread.clone(), "Shared title", "alice".parse().unwrap()).unwrap();
    let body = serde_json::to_vec(&title).unwrap();
    assert_eq!(call(&f, "GET", &title_path, &alice_jwt, &alice, b"", None).await.0, StatusCode::NOT_FOUND);
    assert_eq!(call(&f, "GET", &aggregate, &ant_jwt, &ant, b"", None).await.2["thread_id"], thread.to_string());
    assert_eq!(call(&f, "PUT", &title_path, &web_jwt, &web, &body, None).await.0, StatusCode::FORBIDDEN);
    assert_eq!(call(&f, "PUT", &title_path, &bob_jwt, &bob, &body, None).await.0, StatusCode::FORBIDDEN);
    let (status, headers, value) = call(&f, "PUT", &title_path, &alice_jwt, &alice, &body, Some("\"0\"")).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let rev = headers["etag"].to_str().unwrap().to_owned();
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
    assert_eq!(call(&f, "GET", &summary_path, &alice_jwt, &alice, b"", None).await.0, StatusCode::NOT_FOUND);
    let assisted = ThreadTitle::new(thread.clone(), "Assisted", "pa".parse().unwrap())
        .unwrap()
        .on_behalf(Some("alice".parse().unwrap()));
    let assisted_body = serde_json::to_vec(&assisted).unwrap();
    assert_eq!(call(&f, "PUT", &title_path, &assistant_jwt, &assistant, &assisted_body, None).await.0, StatusCode::OK);
    assert_eq!(call(&f, "GET", &title_path, &assistant_jwt, &assistant, b"", None).await.2["title"], "Assisted");

    let suggested_thread = ThreadId::generate();
    let mut message =
        Envelope::on_thread(suggested_thread.clone(), "dev-a".parse().unwrap(), "alice".parse().unwrap(), "reply");
    message.title = Some("Suggested title".to_owned());
    js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    let suggested_path = f.path(&format!("/threads/{suggested_thread}/title"));
    let suggested = ThreadTitle::new(suggested_thread.clone(), "Suggested title", message.from.clone()).unwrap();
    let suggested_body = serde_json::to_vec(&suggested).unwrap();
    assert_eq!(call(&f, "PUT", &suggested_path, &bob_jwt, &bob, &suggested_body, None).await.0, StatusCode::OK);
    assert_eq!(call(&f, "PUT", &suggested_path, &alice_jwt, &alice, &suggested_body, None).await.0, StatusCode::OK);
    assert_eq!(call(&f, "DELETE", &suggested_path, &alice_jwt, &alice, b"", None).await.0, StatusCode::NO_CONTENT);
    assert_eq!(
        call(&f, "PUT", &suggested_path, &alice_jwt, &alice, &suggested_body, None).await.0,
        StatusCode::FORBIDDEN
    );

    channels_and_notifications(f, js, &thread).await;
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
