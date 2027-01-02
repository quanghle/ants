//! Real signed SSE presence snapshots, live boundary writes and device following lifetimes.

use super::*;
use ants_proto::{DeviceId, Following, Presence, UserId};
use async_nats::jetstream::kv::Store;
use futures::StreamExt as _;
use std::time::Duration;

fn account_jwt(operator: &KeyPair, account: &KeyPair, storage: i64) -> String {
    let limits = json!({
        "subs": -1, "data": -1, "payload": -1, "conn": -1, "leaf": -1, "wildcards": true,
        "mem_storage": storage, "disk_storage": storage, "streams": storage, "consumer": storage,
    });
    ants_operator::auth::signed(
        operator,
        &account.public_key(),
        "test",
        json!({"limits": limits, "type": "account", "version": 2}),
        Some(ants_operator::auth::now().unwrap()),
        None,
    )
    .unwrap()
}

pub(super) fn authenticated_hub(account: &KeyPair) -> Option<ants_test_support::NatsServer> {
    let operator = KeyPair::new_operator();
    let system = KeyPair::new_account();
    let operator_jwt = ants_operator::auth::signed(
        &operator,
        &operator.public_key(),
        "test",
        json!({"system_account": system.public_key(), "type": "operator", "version": 2}),
        Some(ants_operator::auth::now().unwrap()),
        None,
    )
    .unwrap();
    let (system_jwt, account_jwt) = (account_jwt(&operator, &system, 0), account_jwt(&operator, account, -1));
    let (system, account) = (system.public_key(), account.public_key());
    ants_test_support::NatsServer::spawn_with(|dir| {
        format!(
            "jetstream {{ store_dir: {:?} }}\noperator: {operator_jwt}\nsystem_account: {system}\n\
             resolver: MEMORY\nresolver_preload: {{\n{system}: {system_jwt}\n{account}: {account_jwt}\n}}\n",
            dir.join("js")
        )
    })
}

pub(super) async fn connect_as(
    nats: &ants_test_support::NatsServer,
    account: &KeyPair,
    permissions: ants_proto::Permissions,
) -> (async_nats::Client, KeyPair, String) {
    let key = KeyPair::new_user();
    let jwt = ants_operator::auth::user_jwt(account, &key.public_key(), "test", permissions, json!({}), None).unwrap();
    let client =
        async_nats::ConnectOptions::with_credentials(&ants_daemon::secrets::creds::text(&jwt, &key.seed().unwrap()))
            .unwrap()
            .connect(&nats.url)
            .await
            .unwrap();
    (client, key, jwt)
}

#[derive(Clone)]
struct Connection {
    _task: Arc<ConnectionTask>,
}

struct ConnectionTask(JoinHandle<Result<(), hyper::Error>>);

impl Drop for ConnectionTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn fixture(nats: &ants_test_support::NatsServer) -> (Fixture, async_nats::jetstream::Context, Store) {
    fixture_with_age(nats, ants_proto::PRESENCE_TTL).await
}

async fn fixture_with_age(
    nats: &ants_test_support::NatsServer,
    age: Duration,
) -> (Fixture, async_nats::jetstream::Context, Store) {
    let mut f = Fixture::new().await;
    f.with_bus(nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let mut config = ants_daemon::hub::presence_config();
    config.max_age = age;
    let kv = js.create_key_value(config).await.unwrap();
    let _ = f.service.state.js.set(js.clone());
    (f, js, kv)
}

fn presence(human: &str, what: Following) -> Presence {
    Presence::new(human.parse().unwrap(), DeviceId::generate(), what)
}

async fn put(kv: &Store, presence: &Presence) -> u64 {
    kv.put(&presence.key(), serde_json::to_vec(presence).unwrap().into()).await.unwrap()
}

async fn held(kv: &Store, presence: &Presence) -> Option<Presence> {
    kv.guarded_get(&presence.key()).await.unwrap().and_then(|bytes| serde_json::from_slice(&bytes).ok())
}

async fn revision(kv: &Store, presence: &Presence) -> Option<u64> {
    kv.guarded_entry(&presence.key())
        .await
        .unwrap()
        .filter(|entry| entry.operation == async_nats::jetstream::kv::Operation::Put)
        .map(|entry| entry.revision)
}

async fn open(f: &Fixture, key: &KeyPair, jwt: &str, id: Uuid, query: &str) -> hyper::Response<hyper::body::Incoming> {
    let path = f.path(&format!("/events?stream={id}{query}"));
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(f.address).await.unwrap())).await.unwrap();
    let connection = Connection { _task: Arc::new(ConnectionTask(tokio::spawn(conn))) };
    let mut response = sender.send_request(signed("GET", &path, jwt, key, b"")).await.unwrap();
    response.extensions_mut().insert(connection);
    response
}

async fn no_event(body: &mut hyper::body::Incoming) {
    assert!(tokio::time::timeout(Duration::from_millis(120), body.frame()).await.is_err());
}

#[tokio::test]
async fn presence_sse_sends_held_before_live_and_suppresses_deletes_expiry_and_bad_records() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let (f, js, kv) = fixture_with_age(&nats, Duration::from_secs(5)).await;
    let a = presence("alice", Following::Inbox);
    let b = presence("bob", Following::Approvals);
    let deleted = presence("carol", Following::Inbox);
    let expired = presence("dave", Following::Inbox);
    let bad = presence("erin", Following::Inbox);
    let relayed = presence("fred", Following::Inbox);
    put(&kv, &deleted).await;
    kv.delete(&deleted.key()).await.unwrap();
    put(&kv, &expired).await;
    ants_test_support::eventually("the presence expires", async || {
        kv.guarded_entry(&expired.key())
            .await
            .unwrap()
            .is_none_or(|entry| entry.operation != async_nats::jetstream::kv::Operation::Put)
    })
    .await;
    put(&kv, &a).await;
    put(&kv, &b).await;
    kv.put(&bad.key(), b"not-json".to_vec().into()).await.unwrap();
    kv.put(&relayed.key(), serde_json::to_vec(&b).unwrap().into()).await.unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Stream", "KV_ants_presence");
    headers.insert("Nats-Subject", ants_proto::subject::kv(ants_proto::PRESENCE_BUCKET, relayed.key()));
    headers.insert("Nats-Sequence", "1");
    js.client()
        .publish_with_headers(
            ants_proto::subject::kv(ants_proto::PRESENCE_BUCKET, relayed.key()),
            headers,
            serde_json::to_vec(&relayed).unwrap().into(),
        )
        .await
        .unwrap();
    js.client().flush().await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "reader", "human");
    let mut response = open(&f, &key, &jwt, Uuid::new_v4(), "&scope=presence").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(wire_frame(response.body_mut()).await.unwrap(), "retry: 1000\n\n");
    let mut initial = Vec::new();
    for _ in 0..2 {
        let (cursor, name, data) = event(response.body_mut()).await;
        assert!(cursor.is_none());
        assert_eq!(name, "presence");
        initial.push(serde_json::from_value::<Presence>(data).unwrap());
    }
    assert!(initial.contains(&a) && initial.contains(&b));
    no_event(response.body_mut()).await;
    kv.delete(&a.key()).await.unwrap();
    kv.purge(&b.key()).await.unwrap();
    let live = presence("gail", Following::Inbox);
    put(&kv, &live).await;
    let (cursor, name, data) = event(response.body_mut()).await;
    assert!(cursor.is_none());
    assert_eq!(name, "presence");
    assert_eq!(serde_json::from_value::<Presence>(data).unwrap(), live);
    no_event(response.body_mut()).await;
    let mut reconnect = open(&f, &key, &jwt, Uuid::new_v4(), "&scope=presence").await;
    assert_eq!(wire_frame(reconnect.body_mut()).await.unwrap(), "retry: 1000\n\n");
    let (cursor, name, data) = event(reconnect.body_mut()).await;
    assert!(cursor.is_none());
    assert_eq!(name, "presence");
    assert_eq!(serde_json::from_value::<Presence>(data).unwrap(), live);
    no_event(reconnect.body_mut()).await;
}

#[tokio::test]
async fn presence_sse_keeps_boundary_writes_and_mixed_trail_following() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let (f, js, kv) = fixture(&nats).await;
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: ants_proto::TRAIL_RUNS_BUCKET.into(),
        history: 10,
        ..Default::default()
    })
    .await
    .unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let who = principal(&f, &key, &jwt);
    let boundary = presence("bob", Following::Inbox);
    let own = Presence::new(who.user.id.clone(), who.device.unwrap(), Following::Approvals);
    let mut response =
        open(&f, &key, &jwt, Uuid::new_v4(), "&scope=trail-runs&scope=presence&following=approvals").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(held(&kv, &own).await.is_some());
    let (_, name, value) = initial_event(response.body_mut()).await;
    assert_eq!(name, "snapshot");
    assert_eq!(value["scope"], "trail-runs");
    let (_, name, value) = event(response.body_mut()).await;
    assert_eq!(name, "presence");
    assert_eq!(serde_json::from_value::<Presence>(value).unwrap().key(), own.key());
    put(&kv, &boundary).await;
    let (cursor, name, value) = event(response.body_mut()).await;
    assert!(cursor.is_none());
    assert_eq!(name, "presence");
    assert_eq!(serde_json::from_value::<Presence>(value).unwrap(), boundary);
    f.service
        .colony(&f.account.public_key())
        .unwrap()
        .revoke(DeviceRevocation {
            key: key.public_key(),
            revoked_at: 1,
            name: Some(who.user.id.clone()),
            device: who.device,
            ..Default::default()
        })
        .unwrap();
    let (_, name, value) = event(response.body_mut()).await;
    assert_eq!(name, "revoked");
    assert_eq!(value["reason"], "revoked");
    ants_test_support::eventually("mixed trail following is deleted on revocation", async || {
        held(&kv, &own).await.is_none()
    })
    .await;
}

#[tokio::test]
async fn presence_and_following_open_with_only_the_service_bus_permissions() {
    let f = Fixture::new().await;
    let Some(nats) = authenticated_hub(&f.account) else { return };
    let (admin, _, _) = connect_as(
        &nats,
        &f.account,
        ants_proto::Permissions { publish: vec![">".into()], subscribe: vec![">".into()] },
    )
    .await;
    let admin = async_nats::jetstream::new(admin);
    let kv = admin.create_key_value(ants_daemon::hub::presence_config()).await.unwrap();
    let (client, service_key, service_jwt) = connect_as(&nats, &f.account, ants_proto::Permissions::for_server()).await;
    let service_js = async_nats::jetstream::new(client);
    assert!(service_js.get_key_value(ants_proto::PRESENCE_BUCKET).await.is_ok());
    assert!(!ants_proto::Permissions::for_server().publishes("$JS.API.STREAM.CREATE.KV_ants_presence"));
    assert!(!ants_proto::Permissions::for_server().publishes("$JS.API.STREAM.UPDATE.KV_ants_presence"));
    let mut f = f;
    f.with_bus(&nats).await;
    credentials(&f.state.join("bus.creds"), &service_jwt, &service_key);
    let held_presence = presence("bob", Following::Approvals);
    put(&kv, &held_presence).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let who = principal(&f, &key, &jwt);
    let own = Presence::new(who.user.id.clone(), who.device.unwrap(), Following::Inbox);
    let mut snapshot = open(&f, &key, &jwt, Uuid::new_v4(), "&scope=presence").await;
    assert_eq!(snapshot.status(), StatusCode::OK);
    assert_eq!(wire_frame(snapshot.body_mut()).await.unwrap(), "retry: 1000\n\n");
    let (cursor, name, data) = event(snapshot.body_mut()).await;
    assert!(cursor.is_none());
    assert_eq!(name, "presence");
    assert_eq!(serde_json::from_value::<Presence>(data).unwrap(), held_presence);
    let following = open(&f, &key, &jwt, Uuid::new_v4(), "&scope=status&following=inbox").await;
    assert_eq!(following.status(), StatusCode::OK);
    assert!(held(&kv, &own).await.is_some());
    let (_, name, data) = event(snapshot.body_mut()).await;
    assert_eq!(name, "presence");
    assert_eq!(serde_json::from_value::<Presence>(data).unwrap().key(), own.key());
    drop(following);
    ants_test_support::eventually("the restricted service deletes its own presence", async || {
        held(&kv, &own).await.is_none()
    })
    .await;
}

#[tokio::test]
async fn following_sse_keeps_shared_device_lifetimes_renews_and_deletes_on_end() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let (f, _, kv) = fixture(&nats).await;
    let key = KeyPair::new_user();
    let device = DeviceId::generate();
    let jwt = f.jwt_device(&key, "alice", "human", u64::try_from(Utc::now().timestamp()).unwrap() - 10, device);
    let human: UserId = "alice".parse().unwrap();
    let inbox = Presence::new(human.clone(), device, Following::Inbox);
    let approvals = Presence::new(human.clone(), device, Following::Approvals);
    let id = Uuid::new_v4();
    let mut a = open(&f, &key, &jwt, id, "&scope=status&following=inbox&following=approvals").await;
    assert_eq!(a.status(), StatusCode::OK);
    assert_eq!(wire_frame(a.body_mut()).await.unwrap(), "retry: 1000\n\n");
    let held_inbox = held(&kv, &inbox).await.unwrap();
    let held_approvals = held(&kv, &approvals).await.unwrap();
    assert_eq!(held(&kv, &inbox).await, Some(held_inbox.clone()));
    assert_eq!(held(&kv, &approvals).await, Some(held_approvals.clone()));
    let other = KeyPair::new_user();
    let other_device = DeviceId::generate();
    let other_jwt =
        f.jwt_device(&other, "alice", "human", u64::try_from(Utc::now().timestamp()).unwrap() - 10, other_device);
    let other_presence = Presence::new(human.clone(), other_device, Following::Inbox);
    let mut independent = open(&f, &other, &other_jwt, Uuid::new_v4(), "&scope=status&following=inbox").await;
    assert_eq!(independent.status(), StatusCode::OK);
    assert_eq!(wire_frame(independent.body_mut()).await.unwrap(), "retry: 1000\n\n");
    assert!(held(&kv, &other_presence).await.is_some());
    let mut b = open(&f, &key, &jwt, Uuid::new_v4(), "&scope=status&following=inbox").await;
    assert_eq!(b.status(), StatusCode::OK);
    assert_eq!(wire_frame(b.body_mut()).await.unwrap(), "retry: 1000\n\n");
    assert_eq!(held(&kv, &inbox).await, Some(held_inbox.clone()));
    drop(a);
    ants_test_support::eventually("only the first stream releases approvals", async || {
        held(&kv, &approvals).await.is_none()
    })
    .await;
    assert_eq!(held(&kv, &inbox).await, Some(held_inbox.clone()));
    let rev = revision(&kv, &inbox).await.unwrap();
    ants_test_support::eventually_within(Duration::from_secs(12), "a stream renews its presence", async || {
        revision(&kv, &inbox).await.unwrap() > rev
    })
    .await;
    assert_eq!(held(&kv, &inbox).await, Some(held_inbox));
    drop(b);
    ants_test_support::eventually("the last stream deletes inbox", async || held(&kv, &inbox).await.is_none()).await;
    assert!(held(&kv, &other_presence).await.is_some());
    drop(independent);
    ants_test_support::eventually("the independent device deletes its own presence", async || {
        held(&kv, &other_presence).await.is_none()
    })
    .await;
}

#[tokio::test]
async fn trail_sse_ends_when_the_presence_watch_ends() {
    let mut watch = crate::trails::presence_notices(
        futures::stream::iter([crate::events::Notice::Frame("presence".into())]).boxed(),
    );
    assert!(matches!(watch.next().await, Some(crate::events::Notice::Frame(frame)) if frame == "presence"));
    assert!(matches!(watch.next().await, Some(crate::events::Notice::Ended)));
    assert!(watch.next().await.is_none());
    let mut empty = crate::trails::presence_notices(futures::stream::empty().boxed());
    assert!(matches!(empty.next().await, Some(crate::events::Notice::Ended)));
    assert!(empty.next().await.is_none());
}

#[tokio::test]
async fn following_sse_refuses_bad_selectors_and_deviceless_principals_without_retaining_presence() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let (f, _, kv) = fixture(&nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    for suffix in ["&following=wrong", "&following=inbox&following=inbox", "&following=inbox&following=wrong"] {
        let response = open(&f, &key, &jwt, Uuid::new_v4(), &format!("&scope=status{suffix}")).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{suffix}");
    }
    let ant = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant, "dev-a", "ant");
    let response = open(&f, &ant, &ant_jwt, Uuid::new_v4(), "&scope=status&following=inbox").await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let path = f.path(&format!("/events?stream={}&scope=status&following=inbox", Uuid::new_v4()));
    let mut req = signed("GET", &path, &jwt, &key, b"");
    req.headers_mut().insert("last-event-id", "bad".parse().unwrap());
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(f.address).await.unwrap())).await.unwrap();
    tokio::spawn(conn);
    assert_eq!(sender.send_request(req).await.unwrap().status(), StatusCode::BAD_REQUEST);
    let who = principal(&f, &key, &jwt);
    let expected = Presence::new("alice".parse().unwrap(), who.device.unwrap(), Following::Inbox);
    assert!(held(&kv, &expected).await.is_none());
}

#[tokio::test]
async fn following_sse_replacement_keeps_presence_and_revocation_ends_it() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let (f, _, kv) = fixture(&nats).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let who = principal(&f, &key, &jwt);
    let expected = Presence::new(who.user.id.clone(), who.device.unwrap(), Following::Inbox);
    let id = Uuid::new_v4();
    let mut old = open(&f, &key, &jwt, id, "&scope=status&following=inbox").await;
    assert_eq!(wire_frame(old.body_mut()).await.unwrap(), "retry: 1000\n\n");
    let since = held(&kv, &expected).await.unwrap();
    let mut replacement = open(&f, &key, &jwt, id, "&scope=status&following=inbox").await;
    assert_eq!(wire_frame(replacement.body_mut()).await.unwrap(), "retry: 1000\n\n");
    assert_eq!(held(&kv, &expected).await, Some(since.clone()));
    drop(old);
    assert_eq!(held(&kv, &expected).await, Some(since));
    f.service
        .colony(&f.account.public_key())
        .unwrap()
        .revoke(DeviceRevocation {
            key: key.public_key(),
            revoked_at: 1,
            name: Some(who.user.id.clone()),
            device: who.device,
            ..Default::default()
        })
        .unwrap();
    let (_, name, value) = event(replacement.body_mut()).await;
    assert_eq!(name, "revoked");
    assert_eq!(value["reason"], "revoked");
    ants_test_support::eventually("revocation deletes following presence", async || {
        held(&kv, &expected).await.is_none()
    })
    .await;
}
