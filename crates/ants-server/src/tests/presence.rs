//! SSE presence snapshots, live puts and human-device following lifetimes against real JetStream.

use super::*;
use ants_proto::{DeviceId, Following, Presence};
use async_nats::jetstream::{self, kv};

async fn fixture(nats: &ants_test_support::NatsServer) -> (Fixture, jetstream::Context, kv::Store) {
    let mut f = Fixture::new().await;
    f.with_bus(nats).await;
    let js = jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let kv = js.create_key_value(ants_daemon::hub::presence_config()).await.unwrap();
    js.create_stream(jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: vec!["ants.>".into()],
        ..Default::default()
    })
    .await
    .unwrap();
    js.create_key_value(kv::Config { bucket: ants_proto::TRAIL_RUNS_BUCKET.into(), history: 10, ..Default::default() })
        .await
        .unwrap();
    (f, js, kv)
}

async fn put(kv: &kv::Store, presence: &Presence) -> u64 {
    kv.put(presence.key(), serde_json::to_vec(presence).unwrap().into()).await.unwrap()
}

async fn stored(kv: &kv::Store, presence: &Presence) -> Option<kv::Entry> {
    kv.guarded_entry(&presence.key()).await.unwrap().filter(|entry| entry.operation == kv::Operation::Put)
}

fn presence(human: &str, what: Following) -> Presence {
    Presence::new(human.parse().unwrap(), DeviceId::generate(), what)
}

async fn http_open(
    f: &Fixture,
    key: &KeyPair,
    jwt: &str,
    scopes: &str,
    id: Uuid,
) -> (Response<hyper::body::Incoming>, JoinHandle<Result<(), hyper::Error>>) {
    home_http(f.address, &f.path(&format!("/events?stream={id}{scopes}")), jwt, key, None).await
}

#[tokio::test]
async fn opening_presence_sends_every_held_device_then_live_puts_without_ids() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let (f, js, kv) = fixture(&nats).await;
    let one = presence("alice", Following::Inbox);
    let two = presence("bob", Following::Approvals);
    let gone = presence("carol", Following::Inbox);
    let spoofed = presence("mallory", Following::Inbox);
    put(&kv, &one).await;
    put(&kv, &two).await;
    put(&kv, &gone).await;
    kv.delete(gone.key()).await.unwrap();
    let mut headers = async_nats::HeaderMap::new();
    for (name, value) in
        [("Nats-Stream", "KV_ants_trail_runs"), ("Nats-Subject", "$KV.ants_trail_runs.dev-a.x"), ("Nats-Sequence", "1")]
    {
        headers.insert(name, value);
    }
    js.client()
        .publish_with_headers(
            format!("$KV.{}.{}", ants_proto::PRESENCE_BUCKET, spoofed.key()),
            headers,
            serde_json::to_vec(&spoofed).unwrap().into(),
        )
        .await
        .unwrap();
    js.client().flush().await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let mut response = sse(&f, &key, &jwt, "&scope=presence", Uuid::new_v4(), None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(wire_frame(response.body_mut()).await.unwrap(), "retry: 1000\n\n");
    let mut initial = Vec::new();
    for _ in 0..2 {
        let (id, name, value) = event(response.body_mut()).await;
        assert!(id.is_none());
        assert_eq!(name, "presence");
        initial.push(serde_json::from_value::<Presence>(value).unwrap());
    }
    assert!(initial.contains(&one) && initial.contains(&two));
    assert!(!initial.contains(&gone));
    assert!(!initial.contains(&spoofed));

    let three = presence("dave", Following::Inbox);
    put(&kv, &three).await;
    let (id, name, value) = event(response.body_mut()).await;
    assert!(id.is_none());
    assert_eq!(name, "presence");
    assert_eq!(serde_json::from_value::<Presence>(value).unwrap(), three);

    let mut reopened = sse(&f, &key, &jwt, "&scope=presence", Uuid::new_v4(), None).await;
    assert_eq!(wire_frame(reopened.body_mut()).await.unwrap(), "retry: 1000\n\n");
    let mut again = Vec::new();
    for _ in 0..3 {
        let (id, name, value) = event(reopened.body_mut()).await;
        assert!(id.is_none());
        assert_eq!(name, "presence");
        again.push(serde_json::from_value::<Presence>(value).unwrap());
    }
    assert!(again.contains(&one) && again.contains(&two) && again.contains(&three));
}

#[tokio::test]
async fn following_holds_and_renews_device_presence_until_its_last_stream_ends() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let (f, _, kv) = fixture(&nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let device = principal(&f, &key, &jwt).device.unwrap();
    let inbox = Presence::new("alice".parse().unwrap(), device, Following::Inbox);
    let approvals = Presence::new("alice".parse().unwrap(), device, Following::Approvals);
    let id = Uuid::new_v4();
    let start = tokio::time::Instant::now();
    let (first, first_connection) =
        http_open(&f, &key, &jwt, "&scope=messages&following=inbox&following=approvals", id).await;
    assert_eq!(first.status(), StatusCode::OK);
    let initial = stored(&kv, &inbox).await.unwrap();
    let initial_approvals = stored(&kv, &approvals).await.unwrap();
    let first_value: Presence = serde_json::from_slice(&initial.value).unwrap();
    let (second, second_connection) =
        http_open(&f, &key, &jwt, "&scope=messages&following=inbox", Uuid::new_v4()).await;
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(stored(&kv, &inbox).await.unwrap().value, initial.value);
    drop(first);
    first_connection.abort();
    ants_test_support::eventually("the approvals presence is deleted with its only stream", async || {
        stored(&kv, &approvals).await.is_none()
    })
    .await;
    assert!(initial_approvals.revision > 0);
    assert_eq!(stored(&kv, &inbox).await.unwrap().value, initial.value);

    let mut renewed = None;
    ants_test_support::eventually_within(
        ants_proto::PRESENCE_TTL + Duration::from_secs(12),
        "an open stream renews its device past the TTL",
        async || {
            renewed = stored(&kv, &inbox)
                .await
                .filter(|entry| entry.revision > initial.revision && start.elapsed() > ants_proto::PRESENCE_TTL);
            renewed.is_some()
        },
    )
    .await;
    let renewed = renewed.unwrap();
    assert_eq!(serde_json::from_slice::<Presence>(&renewed.value).unwrap(), first_value);
    drop(second);
    second_connection.abort();
    ants_test_support::eventually("the last stream deletes inbox presence", async || {
        stored(&kv, &inbox).await.is_none()
    })
    .await;
}

#[tokio::test]
async fn following_refuses_principals_without_a_human_device_and_revocation_deletes_presence() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let (f, _, kv) = fixture(&nats).await;
    for (name, role) in
        [("ant", "ant"), ("helper", "assistant"), ("server", "server"), ("signer", "signer"), ("forge", "forge")]
    {
        let key = KeyPair::new_user();
        let jwt = f.jwt(&key, name, role);
        let response = sse(&f, &key, &jwt, "&scope=messages&following=inbox", Uuid::new_v4(), None).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{role}");
    }
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let response = sse(&f, &key, &jwt, "&scope=messages&following=elsewhere", Uuid::new_v4(), None).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "bob", "web");
    let web_device = principal(&f, &web, &web_jwt).device.unwrap();
    let web_presence = Presence::new("bob".parse().unwrap(), web_device, Following::Inbox);
    let response = sse(&f, &web, &web_jwt, "&scope=messages&following=inbox", Uuid::new_v4(), None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(stored(&kv, &web_presence).await.is_some());
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    colony
        .revoke(ants_proto::DeviceRevocation {
            key: web.public_key(),
            revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
            ..Default::default()
        })
        .unwrap();
    ants_test_support::eventually("revocation removes presence without reading the stream", async || {
        stored(&kv, &web_presence).await.is_none()
    })
    .await;
    let revoked = sse(&f, &web, &web_jwt, "&scope=messages&following=inbox", Uuid::new_v4(), None).await;
    assert_eq!(revoked.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn trail_sse_also_holds_presence_and_sends_the_presence_scope() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let (f, _, kv) = fixture(&nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let device = principal(&f, &key, &jwt).device.unwrap();
    let expected = Presence::new("alice".parse().unwrap(), device, Following::Inbox);
    let (mut response, connection) =
        http_open(&f, &key, &jwt, "&scope=trail-runs&scope=presence&following=inbox", Uuid::new_v4()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let (cursor, name, snapshot) = initial_event(response.body_mut()).await;
    assert!(cursor.is_some());
    assert_eq!(name, "snapshot");
    assert_eq!(snapshot["scope"], "trail-runs");
    let (cursor, name, value) = event(response.body_mut()).await;
    assert!(cursor.is_none());
    assert_eq!(name, "presence");
    assert_eq!(serde_json::from_value::<Presence>(value).unwrap().key(), expected.key());
    assert!(stored(&kv, &expected).await.is_some());
    drop(response);
    connection.abort();
    ants_test_support::eventually("the trail stream deletes its device presence", async || {
        stored(&kv, &expected).await.is_none()
    })
    .await;
}
