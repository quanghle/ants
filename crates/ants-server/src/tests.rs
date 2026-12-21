//! Listener, HTTP authorization, CORS and revocation-fence tests against real signed requests.

use super::*;
use ants_daemon::bus::relayed::GuardedKv as _;
use data_encoding::BASE64URL_NOPAD;
use http_body_util::Empty;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use nkeys::KeyPair;
use serde_json::{Value, json};
use tokio::task::JoinHandle;
use uuid::Uuid;

struct Fixture {
    account: KeyPair,
    service: Service,
    address: std::net::SocketAddr,
    listener: JoinHandle<()>,
    state: std::path::PathBuf,
}

impl Fixture {
    async fn new() -> Self {
        let account = KeyPair::new_account();
        let state = std::env::temp_dir().join(format!("ants-server-state-{}", Uuid::new_v4()));
        let service = Service::new(
            Config::parse(&format!(
                "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nallowed_origins = [\"https://page.example\"]\nstate_dir = \"{}\"",
                account.public_key(), state.display()
            ))
            .unwrap(),
        )
        .unwrap();
        let listener = service.bind().await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = service.clone();
        let listener = tokio::spawn(async move {
            task.accept(listener).await.unwrap();
        });
        Self { account, service, address, listener, state }
    }

    fn jwt(&self, key: &KeyPair, name: &str, role: &str) -> String {
        self.jwt_at(key, name, role, u64::try_from(Utc::now().timestamp()).unwrap() - 10)
    }

    fn jwt_at(&self, key: &KeyPair, name: &str, role: &str, issued: u64) -> String {
        let device: ants_proto::DeviceId = Uuid::from_u128(
            key.public_key().bytes().fold(0u128, |value, byte| value.wrapping_mul(31).wrapping_add(u128::from(byte))),
        )
        .to_string()
        .parse()
        .unwrap();
        self.jwt_device(key, name, role, issued, device)
    }

    fn jwt_device(&self, key: &KeyPair, name: &str, role: &str, issued: u64, device: ants_proto::DeviceId) -> String {
        let user = name.parse().unwrap();
        let (permissions, mut tags) = match role {
            "human" => (ants_proto::Permissions::for_user(&user, ants_proto::Role::Human), vec![device.tag()]),
            "web" => (ants_proto::Permissions::for_web(&user), vec![device.tag(), ants_proto::WEB_TAG.into()]),
            "server" => (ants_proto::Permissions::for_server(), vec![ants_proto::SERVER_TAG.into()]),
            "signer" => (ants_proto::Permissions::for_enroll_approver(), vec![ants_proto::SIGNER_TAG.into()]),
            "forge" => (ants_proto::Permissions::for_forge(), Vec::new()),
            _ => panic!("unknown test role"),
        };
        tags.push(ants_proto::PERMISSIONS_VERSION.tag());
        let header = BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
        let body = json!({"iss":self.account.public_key(),"sub":key.public_key(),"name":name,"iat":issued,"nats":{"type":"user","tags":tags,"version":2,"pub":{"allow":permissions.publish},"sub":{"allow":permissions.subscribe}}});
        let signed = format!("{header}.{}", BASE64URL_NOPAD.encode(body.to_string().as_bytes()));
        let signature = BASE64URL_NOPAD.encode(&self.account.sign(signed.as_bytes()).unwrap());
        format!("{signed}.{signature}")
    }

    fn path(&self, suffix: &str) -> String {
        format!("/v1/colonies/{}{suffix}", self.account.public_key())
    }

    async fn call(&self, request: Request<Body>) -> (StatusCode, HeaderMap, Value) {
        let (mut sender, conn) =
            http1::handshake(TokioIo::new(TcpStream::connect(self.address).await.unwrap())).await.unwrap();
        let connection = tokio::spawn(conn);
        let response = sender.send_request(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.collect().await.unwrap().to_bytes();
        let value = if body.is_empty() { Value::Null } else { serde_json::from_slice(&body).unwrap() };
        connection.abort();
        (status, headers, value)
    }

    async fn signed(
        &self,
        method: &str,
        path: &str,
        jwt: &str,
        key: &KeyPair,
        body: &[u8],
    ) -> (StatusCode, HeaderMap, Value) {
        self.call(signed(method, path, jwt, key, body)).await
    }

    async fn with_bus(&mut self, nats: &ants_test_support::NatsServer) {
        let key = KeyPair::new_user();
        let jwt = self.jwt(&key, "server", "server");
        let creds = self.state.join("bus.creds");
        credentials(&creds, &jwt, &key);
        self.service = Service::new(
            Config::parse(&format!(
                "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
                self.account.public_key(), self.state.display(), nats.url, creds.display()
            ))
            .unwrap(),
        )
        .unwrap();
        self.listener.abort();
        let listener = self.service.bind().await.unwrap();
        self.address = listener.local_addr().unwrap();
        let service = self.service.clone();
        self.listener = tokio::spawn(async move { service.accept(listener).await.unwrap() });
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.listener.abort();
        let _ = std::fs::remove_dir_all(&self.state);
    }
}

fn signed(method: &str, path: &str, jwt: &str, key: &KeyPair, body: &[u8]) -> Request<Body> {
    let timestamp = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let nonce = Uuid::new_v4().to_string();
    let signature =
        BASE64URL_NOPAD.encode(&key.sign(&api::signing_bytes(method, path, body, &timestamp, &nonce)).unwrap());
    Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Ants-Device {jwt}"))
        .header("x-ants-timestamp", timestamp)
        .header("x-ants-nonce", nonce)
        .header("x-ants-signature", signature)
        .header("idempotency-key", Uuid::now_v7().to_string())
        .body(Body::new(Full::new(Bytes::copy_from_slice(body))))
        .unwrap()
}

fn unsigned(path: &str) -> Request<Body> {
    Request::builder().uri(path).body(Body::new(Empty::new())).unwrap()
}

#[tokio::test]
async fn registration_http_relays_unsigned_creation_and_signed_decisions() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let mut calls = ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::REGISTRATION_API).await.unwrap();
    client.flush().await.unwrap();
    let relay = tokio::spawn(async move {
        for _ in 0..4 {
            let message = calls.next().await.unwrap();
            let call: api::RegistrationCall = serde_json::from_slice(&message.payload).unwrap();
            assert!(call.path.starts_with("/v1/colonies/"));
            if call.method == "POST" && call.path.ends_with("/decision") {
                assert_eq!(call.headers.len(), 5);
                assert!(call.headers.contains_key("idempotency-key"));
            } else if call.method == "POST" {
                assert!(call.headers.contains_key("idempotency-key"));
            } else {
                assert!(call.headers.is_empty());
            }
            let response = api::RegistrationResponse::json(200, json!({"method":call.method,"path":call.path}));
            client.publish(message.reply.unwrap(), serde_json::to_vec(&response).unwrap().into()).await.unwrap();
            client.flush().await.unwrap();
        }
    });
    let path = f.path("/registrations");
    let (status, _, value) = f
        .call(
            Request::post(&path)
                .header("idempotency-key", Uuid::now_v7().to_string())
                .body(Body::new(Full::new(Bytes::from("{}"))))
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["method"], "POST");
    let poll = format!("{path}/id");
    assert_eq!(f.call(unsigned(&poll)).await.2["path"], poll);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let decision = format!("{poll}/decision");
    let request = signed("POST", &decision, &jwt, &key, b"{}");
    let headers = request.headers().clone();
    assert_eq!(f.call(request).await.2["path"], decision);
    let mut retry = Request::post(&decision).body(Body::new(Full::new(Bytes::from_static(b"{}")))).unwrap();
    *retry.headers_mut() = headers.clone();
    assert_eq!(f.call(retry).await.2["code"], "replayed");
    let mut fresh = signed("POST", &decision, &jwt, &key, b"{}");
    fresh.headers_mut().insert("idempotency-key", headers["idempotency-key"].clone());
    assert_eq!(f.call(fresh).await.2["path"], decision);
    relay.await.unwrap();
}

#[tokio::test]
async fn renewal_http_rejects_another_human_and_relays_its_signed_rotation() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let mut calls = ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::renew("alice")).await.unwrap();
    client.flush().await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let next = KeyPair::new_user().public_key();
    let mut renewal = ants_proto::RenewRequest::new("alice", &next, "test");
    renewal.current = jwt.clone();
    renewal.signature = BASE64URL_NOPAD.encode(&key.sign(&renewal.signed()).unwrap());
    let path = f.path("/renewals");
    let mut foreign = renewal.clone();
    foreign.name = "bob".into();
    let wrong = serde_json::to_vec(&foreign).unwrap();
    assert_eq!(f.signed("POST", &path, &jwt, &key, &wrong).await.2["code"], "not_yours");
    let mut foreign = renewal.clone();
    foreign.current = "another credential".into();
    let wrong = serde_json::to_vec(&foreign).unwrap();
    assert_eq!(f.signed("POST", &path, &jwt, &key, &wrong).await.2["code"], "not_yours");
    let bytes = serde_json::to_vec(&renewal).unwrap();
    let relay = tokio::spawn(async move {
        let message = calls.next().await.unwrap();
        let request: ants_proto::RenewRequest = serde_json::from_slice(&message.payload).unwrap();
        assert_eq!(request, renewal);
        let answer = ants_proto::RenewReply::signed("alice", &next, "renewed".into());
        client.publish(answer.subject(), serde_json::to_vec(&answer).unwrap().into()).await.unwrap();
        client.flush().await.unwrap();
    });
    let (status, _, value) = f.signed("POST", &path, &jwt, &key, &bytes).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["jwt"], "renewed");
    relay.await.unwrap();
}

#[tokio::test]
async fn device_keys_http_verifies_ownership_and_hides_revoked_entries() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let key = KeyPair::new_user();
    let device = ants_proto::DeviceId::generate();
    let encryption = nkeys::XKey::new().public_key();
    let jwt = |key: &KeyPair, name: &str, device: ants_proto::DeviceId, encryption: &str| {
        let jwt = f.jwt_device(key, name, "human", u64::try_from(Utc::now().timestamp()).unwrap() - 10, device);
        let (header, rest) = jwt.split_once('.').unwrap();
        let (claims, _) = rest.split_once('.').unwrap();
        let mut claims: Value = serde_json::from_slice(&BASE64URL_NOPAD.decode(claims.as_bytes()).unwrap()).unwrap();
        claims["nats"]["tags"]
            .as_array_mut()
            .unwrap()
            .push(format!("{}{encryption}", ants_proto::DeviceKey::TAG).into());
        let signed = format!("{header}.{}", BASE64URL_NOPAD.encode(&serde_json::to_vec(&claims).unwrap()));
        let signature = BASE64URL_NOPAD.encode(&f.account.sign(signed.as_bytes()).unwrap());
        format!("{signed}.{signature}")
    };
    let alice = jwt(&key, "alice", device, &encryption);
    let own = f.path(&format!("/device-keys/alice/{device}"));
    let entry = api::DeviceEntry { jwt: alice.clone() };
    let body = serde_json::to_vec(&entry).unwrap();
    let list = f.path("/device-keys?human=alice");
    assert_eq!(f.signed("GET", &list, &alice, &key, b"").await.2["items"], json!([]));
    assert_eq!(f.signed("PUT", &own, &alice, &key, &body).await.0, StatusCode::OK);
    let kv = js.get_key_value(ants_proto::DEVICES_BUCKET).await.unwrap();
    let bob = KeyPair::new_user();
    let bob_jwt = jwt(&bob, "bob", device, &encryption);
    assert_eq!(f.signed("PUT", &own, &bob_jwt, &bob, &body).await.2["code"], "not_yours");
    let other = ants_proto::DeviceId::generate();
    let elsewhere = f.path(&format!("/device-keys/alice/{other}"));
    assert_eq!(f.signed("PUT", &elsewhere, &alice, &key, &body).await.2["code"], "not_yours");
    let (status, _, value) = f.signed("GET", &list, &bob_jwt, &bob, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["items"].as_array().unwrap().len(), 1);
    assert_eq!(value["items"][0]["jwt"], alice);
    let bad_device = ants_proto::DeviceId::generate();
    kv.put(ants_proto::device_entry_key(&"alice".parse().unwrap(), &bad_device), bob_jwt.clone().into()).await.unwrap();
    assert_eq!(f.signed("GET", &list, &bob_jwt, &bob, b"").await.2["items"].as_array().unwrap().len(), 1);
    kv.put(ants_proto::revoked_device_key(&key.public_key()), b"{}".to_vec().into()).await.unwrap();
    assert_eq!(f.signed("GET", &list, &bob_jwt, &bob, b"").await.2["items"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn device_keys_http_publishes_only_the_principals_verified_jwt_and_filters_revocations() {
    use ants_daemon::hub;
    use ants_proto::{DeviceId, DeviceKey, device_entry_key, revoked_device_key};

    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let bucket = hub::ensure_bucket(&js, hub::Object::Devices).await.unwrap();
    let key = KeyPair::new_user();
    let device = DeviceId::generate();
    let raw = f.jwt_device(&key, "alice", "human", u64::try_from(Utc::now().timestamp()).unwrap() - 10, device);
    let mut parts = raw.split('.');
    let header = parts.next().unwrap();
    let mut claims: Value =
        serde_json::from_slice(&BASE64URL_NOPAD.decode(parts.next().unwrap().as_bytes()).unwrap()).unwrap();
    let xkey = nkeys::XKey::new();
    let xkey: DeviceKey = xkey.public_key().parse().unwrap();
    claims["nats"]["tags"].as_array_mut().unwrap().push(json!(xkey.tag()));
    let signed = format!("{header}.{}", BASE64URL_NOPAD.encode(&serde_json::to_vec(&claims).unwrap()));
    let jwt = format!("{signed}.{}", BASE64URL_NOPAD.encode(&f.account.sign(signed.as_bytes()).unwrap()));
    let path = f.path(&format!("/device-keys/alice/{device}"));
    let body = serde_json::to_vec(&api::DeviceEntry { jwt: jwt.clone() }).unwrap();
    assert_eq!(f.signed("PUT", &path, &jwt, &key, &body).await.0, StatusCode::OK);
    assert_eq!(
        bucket.guarded_get(&device_entry_key(&"alice".parse().unwrap(), &device)).await.unwrap().unwrap().as_ref(),
        jwt.as_bytes()
    );
    assert_eq!(
        f.signed("GET", &f.path("/device-keys?human=alice"), &jwt, &key, b"").await.2["items"],
        json!([{"jwt":jwt}])
    );
    let other = f.path(&format!("/device-keys/bob/{device}"));
    assert_eq!(f.signed("PUT", &other, &jwt, &key, &body).await.0, StatusCode::FORBIDDEN);
    let forged = serde_json::to_vec(&api::DeviceEntry { jwt: f.jwt(&key, "alice", "human") }).unwrap();
    assert_eq!(f.signed("PUT", &path, &jwt, &key, &forged).await.0, StatusCode::BAD_REQUEST);
    bucket.put(&revoked_device_key(&key.public_key()), b"revoked".to_vec().into()).await.unwrap();
    assert_eq!(f.signed("GET", &f.path("/device-keys?human=alice"), &jwt, &key, b"").await.2["items"], json!([]));
}

fn credentials(path: &std::path::Path, jwt: &str, key: &KeyPair) {
    std::fs::write(path, ants_daemon::secrets::creds::text(jwt, &key.seed().unwrap())).unwrap();
}

fn principal(f: &Fixture, key: &KeyPair, jwt: &str) -> Principal {
    let path = f.path("/session");
    let request = signed("GET", &path, jwt, key, b"");
    Principal::verify(jwt, &f.account.public_key(), request.headers(), "GET", &path, b"", Utc::now()).unwrap()
}

fn stream_closed(stream: &mut tokio::sync::broadcast::Receiver<Option<String>>) {
    assert!(stream.try_recv().unwrap().unwrap().contains("revoked"));
    assert!(stream.try_recv().unwrap().is_none());
}

fn stream_open(stream: &mut tokio::sync::broadcast::Receiver<Option<String>>) {
    assert!(matches!(stream.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));
}

#[tokio::test]
async fn version_cors_and_unknown_colonies() {
    let f = Fixture::new().await;
    let mut req = unsigned("/v1/version");
    req.headers_mut().insert("ants-protocol", "999".parse().unwrap());
    req.headers_mut().insert("origin", "https://page.example".parse().unwrap());
    let (status, headers, value) = f.call(req).await;
    assert_eq!((status, value["protocol"].as_u64()), (StatusCode::OK, Some(1)));
    assert_eq!(headers["ants-protocol"], "1");
    assert_eq!(headers["ants-version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(headers["access-control-allow-origin"], "https://page.example");
    assert!(headers["access-control-allow-methods"].to_str().unwrap().contains("DELETE"));
    assert!(headers["access-control-expose-headers"].to_str().unwrap().contains("Retry-After"));
    let mut req = unsigned("/v1/version");
    req.headers_mut().insert("origin", "https://other.example".parse().unwrap());
    assert!(f.call(req).await.1.get("access-control-allow-origin").is_none());
    let path = f.path("/session");
    let (status, _, value) = f.call(unsigned(&path)).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::UNAUTHORIZED, Some("unauthenticated")));
    let (status, _, value) = f
        .call(Request::builder().uri(&path).header("ants-protocol", "999").body(Body::new(Empty::new())).unwrap())
        .await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::UPGRADE_REQUIRED, Some("version_mismatch")));
    assert_eq!(value["fix"], "ants-server update (hub first)");
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let wrong = format!("/v1/colonies/{}/session", KeyPair::new_account().public_key());
    assert_eq!(f.signed("GET", &wrong, &jwt, &key, b"").await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn authenticates_and_refuses_replays_altered_bodies_and_wrong_capabilities() {
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/session");
    let (status, headers, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["ants-authz-epoch"], "0");
    assert_eq!(value["principal"]["name"], "alice");
    assert_eq!(value["roles"], json!(["human"]));
    assert!(value["capabilities"].as_array().unwrap().contains(&json!("tasks_read")));
    let mut req = signed("GET", &path, &jwt, &key, b"");
    req.headers_mut().insert("x-ants-timestamp", "2020-01-01T00:00:00Z".parse().unwrap());
    let (status, _, value) = f.call(req).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::UNAUTHORIZED, Some("clock_skew")));
    assert!(value["server_time"].is_string());
    let req = signed("GET", &path, &jwt, &key, b"");
    let timestamp = req.headers()["x-ants-timestamp"].to_str().unwrap().to_owned();
    let nonce = req.headers()["x-ants-nonce"].to_str().unwrap().to_owned();
    let signature = req.headers()["x-ants-signature"].to_str().unwrap().to_owned();
    assert_eq!(f.call(req).await.0, StatusCode::OK);
    let req = Request::builder()
        .uri(&path)
        .header("authorization", format!("Ants-Device {jwt}"))
        .header("x-ants-timestamp", timestamp)
        .header("x-ants-nonce", nonce)
        .header("x-ants-signature", signature)
        .body(Body::new(Empty::new()))
        .unwrap();
    assert_eq!(f.call(req).await.2["code"], "replayed");
    let mut req = signed("GET", &path, &jwt, &key, b"");
    *req.body_mut() = Body::new(Full::new(Bytes::from_static(b"changed")));
    assert_eq!(f.call(req).await.2["code"], "bad_signature");
    let mut req = signed("GET", &path, &jwt, &key, b"");
    req.headers_mut().insert("x-ants-nonce", Uuid::now_v7().to_string().parse().unwrap());
    assert_eq!(f.call(req).await.2["code"], "invalid_request");
    let bad_path = "/v1/colonies/other%2fsession";
    assert_eq!(f.signed("GET", bad_path, &jwt, &key, b"").await.2["code"], "invalid_request");
    let (status, _, value) = f.signed("POST", &f.path("/revocations"), &jwt, &key, b"{}").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::FORBIDDEN, Some("forbidden")));
    let web_key = KeyPair::new_user();
    let web = f.jwt(&web_key, "alice", "web");
    assert_eq!(f.signed("GET", &path, &web, &web_key, b"").await.2["roles"], json!(["web"]));
}

#[tokio::test]
async fn revocations_refuse_next_request_fence_late_answers_and_close_all_streams() {
    let f = Fixture::new().await;
    let (human, server) = (KeyPair::new_user(), KeyPair::new_user());
    let (human_jwt, server_jwt) = (f.jwt(&human, "alice", "human"), f.jwt(&server, "server", "server"));
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let principal = Principal::verify(
        &human_jwt,
        &f.account.public_key(),
        signed("GET", &f.path("/session"), &human_jwt, &human, b"").headers(),
        "GET",
        &f.path("/session"),
        b"",
        Utc::now(),
    )
    .unwrap();
    let old_epoch = colony.epoch();
    let a = colony.stream(&principal, Uuid::new_v4(), false).unwrap();
    let b = colony.stream(&principal, Uuid::new_v4(), false).unwrap();
    let mut a = a;
    let mut b = b;
    let report = json!({"key":human.public_key(),"revoked_at":Utc::now().timestamp()});
    let body = serde_json::to_vec(&report).unwrap();
    let path = f.path("/revocations");
    let (status, _, value) = f.signed("POST", &path, &server_jwt, &server, &body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["key"], report["key"]);
    assert_eq!(value["epoch"], 1);
    assert_eq!(colony.epoch(), 1);
    assert_eq!(colony.fence(&principal, old_epoch).unwrap_err().code, ErrorCode::Revoked);
    for receiver in [&mut a, &mut b] {
        assert!(receiver.recv().await.unwrap().unwrap().contains("event: revoked"));
        assert!(receiver.recv().await.unwrap().is_none());
    }
    assert_eq!(f.signed("GET", &f.path("/session"), &human_jwt, &human, b"").await.2["code"], "revoked");
    assert_eq!(f.signed("GET", &path, &server_jwt, &server, b"").await.0, StatusCode::NOT_FOUND);
    assert_eq!(f.signed("POST", &path, &server_jwt, &server, &body).await.0, StatusCode::OK);
    assert_eq!(colony.epoch(), 1);
    let request = signed("POST", &path, &server_jwt, &server, &body);
    let id = request.headers()["idempotency-key"].clone();
    assert_eq!(f.call(request).await.0, StatusCode::OK);
    let mut request = signed("POST", &path, &server_jwt, &server, b"{}");
    request.headers_mut().insert("idempotency-key", id.clone());
    assert_eq!(f.call(request).await.2["code"], "idempotency_conflict");
    let unrelated = DeviceRevocation { key: KeyPair::new_user().public_key(), revoked_at: 1, ..Default::default() };
    colony.revoke(unrelated).unwrap();
    let mut retry = signed("POST", &path, &server_jwt, &server, &body);
    retry.headers_mut().insert("idempotency-key", id);
    assert_eq!(f.call(retry).await.2["epoch"], 1);
}

#[tokio::test]
async fn signer_and_forge_policy_and_sse_scope_are_distinct() {
    let f = Fixture::new().await;
    let (signer, forge) = (KeyPair::new_user(), KeyPair::new_user());
    let (signer_jwt, forge_jwt) = (f.jwt(&signer, "signer", "signer"), f.jwt(&forge, "anthub", "forge"));
    let revocations = f.path("/revocations");
    assert_eq!(f.signed("GET", &revocations, &signer_jwt, &signer, b"").await.0, StatusCode::NOT_FOUND);
    assert_eq!(f.signed("GET", &revocations, &forge_jwt, &forge, b"").await.0, StatusCode::NOT_FOUND);
    let body = serde_json::to_vec(&json!({"key":KeyPair::new_user().public_key(),"revoked_at":Utc::now().timestamp()}))
        .unwrap();
    assert_eq!(f.signed("POST", &revocations, &forge_jwt, &forge, &body).await.2["code"], "forbidden");
    assert_eq!(f.signed("POST", &revocations, &signer_jwt, &signer, &body).await.0, StatusCode::OK);
    let path = format!("{}?stream={}&scope=revocations", f.path("/events"), Uuid::new_v4());
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(f.address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(signed("GET", &path, &forge_jwt, &forge, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    connection.abort();
}

#[tokio::test]
async fn epoch_changes_reauthorize_unrelated_principals_and_role_changes_fence_old_principals() {
    let f = Fixture::new().await;
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let key = KeyPair::new_user();
    let renewed = KeyPair::new_user();
    let issued = u64::try_from(Utc::now().timestamp()).unwrap();
    let human = f.jwt_at(&key, "alice", "human", issued - 20);
    let path = f.path("/session");
    let principal = |jwt: &str, key: &KeyPair| {
        let request = signed("GET", &path, jwt, key, b"");
        Principal::verify(jwt, &f.account.public_key(), request.headers(), "GET", &path, b"", Utc::now()).unwrap()
    };
    let old = principal(&human, &key);
    let web = f.jwt_device(&renewed, "alice", "web", issued - 10, old.device.unwrap());
    colony.check(&old).unwrap();
    let epoch = colony.epoch();
    colony
        .revoke(DeviceRevocation {
            key: KeyPair::new_user().public_key(),
            revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
            ..Default::default()
        })
        .unwrap();
    assert!(colony.fence(&old, epoch).is_ok());
    let epoch = colony.epoch();
    let current = principal(&web, &renewed);
    colony.check(&current).unwrap();
    assert_eq!(colony.fence(&old, epoch).unwrap_err().code, ErrorCode::Fenced);
    assert!(colony.fence(&current, epoch).is_ok());
    let mut stream = colony.stream(&current, Uuid::new_v4(), false).unwrap();
    assert_eq!(colony.check(&old).unwrap_err().code, ErrorCode::Fenced);
    assert!(colony.check(&current).is_ok());
    assert!(matches!(stream.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));
    assert!(colony.check(&old).is_err());
    assert!(matches!(stream.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));
}

#[tokio::test]
async fn acknowledged_revocations_survive_restart_and_do_not_cross_colonies() {
    let f = Fixture::new().await;
    let other = KeyPair::new_account();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\nstate_dir = \"{}\"\n[server.colonies]\n{} = \"unused\"\n{} = \"unused\"",
        f.state.join("multi").display(),
        f.account.public_key(),
        other.public_key()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let colony = service.colony(&f.account.public_key()).unwrap();
    let other_colony = service.colony(&other.public_key()).unwrap();
    let watcher_key = KeyPair::new_user();
    let jwt = f.jwt(&watcher_key, "server", "server");
    let request = signed("GET", &f.path("/session"), &jwt, &watcher_key, b"");
    let principal = Principal::verify(
        &jwt,
        &f.account.public_key(),
        request.headers(),
        "GET",
        &f.path("/session"),
        b"",
        Utc::now(),
    )
    .unwrap();
    let mut feed = colony.stream(&principal, Uuid::new_v4(), true).unwrap();
    let mut other_feed = other_colony.stream(&principal, Uuid::new_v4(), true).unwrap();
    let first = DeviceRevocation { key: KeyPair::new_user().public_key(), revoked_at: 1, ..Default::default() };
    service.observe(&f.account.public_key(), first.clone()).unwrap();
    assert_eq!(colony.epoch(), 1);
    assert_eq!(other_colony.epoch(), 0);
    assert!(feed.try_recv().unwrap().unwrap().contains("revocation"));
    assert!(matches!(other_feed.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));
    let second = DeviceRevocation { key: KeyPair::new_user().public_key(), revoked_at: 2, ..Default::default() };
    service.observe(&f.account.public_key(), second.clone()).unwrap();
    assert_eq!(colony.epoch(), 2);
    assert_eq!(other_colony.epoch(), 0);
    assert!(feed.try_recv().unwrap().unwrap().contains("revocation"));
    assert!(matches!(other_feed.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));

    let (human, server) = (KeyPair::new_user(), KeyPair::new_user());
    let (human_jwt, server_jwt) = (f.jwt(&human, "alice", "human"), f.jwt(&server, "server", "server"));
    let path = f.path("/revocations");
    let report = DeviceRevocation {
        key: human.public_key(),
        revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
        ..Default::default()
    };
    let body = serde_json::to_vec(&report).unwrap();
    assert_eq!(f.signed("POST", &path, &server_jwt, &server, &body).await.0, StatusCode::OK);
    f.listener.abort();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"",
        f.account.public_key(),
        f.state.display()
    ))
    .unwrap();
    let restarted = Service::new(config).unwrap();
    let listener = restarted.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = restarted.clone();
    let listener = tokio::spawn(async move {
        task.accept(listener).await.unwrap();
    });
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let answer = sender.send_request(signed("GET", &f.path("/session"), &human_jwt, &human, b"")).await.unwrap();
    assert_eq!(answer.status(), StatusCode::UNAUTHORIZED);
    let body = answer.collect().await.unwrap().to_bytes();
    assert_eq!(serde_json::from_slice::<Value>(&body).unwrap()["code"], "revoked");
    connection.abort();
    listener.abort();
}

#[tokio::test]
async fn device_name_and_role_revocations_only_fence_their_targets() {
    let f = Fixture::new().await;
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let key = KeyPair::new_user();
    let other = KeyPair::new_user();
    let path = f.path("/session");
    let principal = |key: &KeyPair, jwt: &str| {
        let request = signed("GET", &path, jwt, key, b"");
        Principal::verify(jwt, &f.account.public_key(), request.headers(), "GET", &path, b"", Utc::now()).unwrap()
    };
    let human = principal(&key, &f.jwt(&key, "alice", "human"));
    let another = principal(&other, &f.jwt(&other, "alice", "human"));
    let at = u64::try_from(Utc::now().timestamp()).unwrap();
    let report = |name, device, role| DeviceRevocation {
        key: key.public_key(),
        revoked_at: at,
        name,
        device,
        role,
        ..Default::default()
    };
    colony.revoke(report(Some(human.user.id.clone()), human.device, None)).unwrap();
    assert_eq!(colony.check(&human).unwrap_err().code, ErrorCode::Revoked);
    assert!(colony.check(&another).is_ok());
    let restarted = Service::new(
        Config::parse(&format!(
            "[server]\ncolony = \"{}\"\nstate_dir = \"{}\"",
            f.account.public_key(),
            f.state.display()
        ))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(restarted.colony(&f.account.public_key()).unwrap().check(&human).unwrap_err().code, ErrorCode::Revoked);
    colony.revoke(report(Some(human.user.id), None, None)).unwrap();
    assert_eq!(colony.check(&another).unwrap_err().code, ErrorCode::Revoked);
}

#[tokio::test]
async fn name_and_role_revocation_closes_and_refuses_only_matching_principals_across_keys() {
    let f = Fixture::new().await;
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let (first, second, web, bob) =
        (KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user());
    let (first_jwt, second_jwt, web_jwt, bob_jwt) = (
        f.jwt(&first, "alice", "human"),
        f.jwt(&second, "alice", "human"),
        f.jwt(&web, "alice", "web"),
        f.jwt(&bob, "bob", "human"),
    );
    let (first_p, second_p, web_p, bob_p) = (
        principal(&f, &first, &first_jwt),
        principal(&f, &second, &second_jwt),
        principal(&f, &web, &web_jwt),
        principal(&f, &bob, &bob_jwt),
    );
    let mut first_stream = colony.stream(&first_p, Uuid::new_v4(), false).unwrap();
    let mut second_stream = colony.stream(&second_p, Uuid::new_v4(), false).unwrap();
    let mut web_stream = colony.stream(&web_p, Uuid::new_v4(), false).unwrap();
    let mut bob_stream = colony.stream(&bob_p, Uuid::new_v4(), false).unwrap();
    let revoked_at = u64::try_from(Utc::now().timestamp()).unwrap();
    colony
        .revoke(DeviceRevocation {
            key: first.public_key(),
            revoked_at,
            name: Some(first_p.user.id.clone()),
            role: Some("human".into()),
            ..Default::default()
        })
        .unwrap();
    stream_closed(&mut first_stream);
    stream_closed(&mut second_stream);
    stream_open(&mut web_stream);
    stream_open(&mut bob_stream);
    for (key, jwt, expected) in [
        (&first, &first_jwt, StatusCode::UNAUTHORIZED),
        (&second, &second_jwt, StatusCode::UNAUTHORIZED),
        (&web, &web_jwt, StatusCode::OK),
        (&bob, &bob_jwt, StatusCode::OK),
    ] {
        let (status, _, value) = f.signed("GET", &f.path("/session"), jwt, key, b"").await;
        assert_eq!(status, expected);
        if status == StatusCode::UNAUTHORIZED {
            assert_eq!(value["code"], "revoked");
        }
    }
    let restarted = Service::new(
        Config::parse(&format!(
            "[server]\ncolony = \"{}\"\nstate_dir = \"{}\"",
            f.account.public_key(),
            f.state.display()
        ))
        .unwrap(),
    )
    .unwrap();
    let restarted = restarted.colony(&f.account.public_key()).unwrap();
    assert_eq!(restarted.check(&first_p).unwrap_err().code, ErrorCode::Revoked);
    assert_eq!(restarted.check(&second_p).unwrap_err().code, ErrorCode::Revoked);
    assert!(restarted.check(&web_p).is_ok());
    assert!(restarted.check(&bob_p).is_ok());
}

#[tokio::test]
async fn device_and_role_revocation_closes_and_refuses_only_the_same_key_device_and_role() {
    let f = Fixture::new().await;
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let (key, other_key) = (KeyPair::new_user(), KeyPair::new_user());
    let (device, other_device) = (ants_proto::DeviceId::generate(), ants_proto::DeviceId::generate());
    let issued = u64::try_from(Utc::now().timestamp()).unwrap() - 10;
    let jwt = f.jwt_device(&key, "alice", "human", issued, device);
    let other_device_jwt = f.jwt_device(&key, "alice", "human", issued, other_device);
    let other_key_jwt = f.jwt_device(&other_key, "alice", "human", issued, device);
    let (target, same_key, same_device) =
        (principal(&f, &key, &jwt), principal(&f, &key, &other_device_jwt), principal(&f, &other_key, &other_key_jwt));
    let mut target_stream = colony.stream(&target, Uuid::new_v4(), false).unwrap();
    let mut same_key_stream = colony.stream(&same_key, Uuid::new_v4(), false).unwrap();
    let mut same_device_stream = colony.stream(&same_device, Uuid::new_v4(), false).unwrap();
    colony
        .revoke(DeviceRevocation {
            key: key.public_key(),
            revoked_at: issued + 1,
            device: Some(device),
            role: Some("human".into()),
            ..Default::default()
        })
        .unwrap();
    stream_closed(&mut target_stream);
    stream_open(&mut same_key_stream);
    stream_open(&mut same_device_stream);
    for (key, jwt, expected) in [
        (&key, &jwt, StatusCode::UNAUTHORIZED),
        (&key, &other_device_jwt, StatusCode::OK),
        (&other_key, &other_key_jwt, StatusCode::OK),
    ] {
        let (status, _, value) = f.signed("GET", &f.path("/session"), jwt, key, b"").await;
        assert_eq!(status, expected);
        if status == StatusCode::UNAUTHORIZED {
            assert_eq!(value["code"], "revoked");
        }
    }
    let restarted = Service::new(
        Config::parse(&format!(
            "[server]\ncolony = \"{}\"\nstate_dir = \"{}\"",
            f.account.public_key(),
            f.state.display()
        ))
        .unwrap(),
    )
    .unwrap();
    let restarted = restarted.colony(&f.account.public_key()).unwrap();
    assert_eq!(restarted.check(&target).unwrap_err().code, ErrorCode::Revoked);
    assert!(restarted.check(&same_key).is_ok());
    assert!(restarted.check(&same_device).is_ok());
    let web_jwt = f.jwt_device(&key, "alice", "web", issued + 1, device);
    let web = principal(&f, &key, &web_jwt);
    assert!(colony.check(&web).is_ok());
    let (status, _, _) = f.signed("GET", &f.path("/session"), &web_jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn failed_persistence_never_acknowledges_a_revocation() {
    let f = Fixture::new().await;
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let account = f.account.public_key();
    let target = f.state.join(format!("{account}.json"));
    std::fs::create_dir(&target).unwrap();
    let revocation = DeviceRevocation { key: KeyPair::new_user().public_key(), revoked_at: 1, ..Default::default() };
    assert!(colony.revoke(revocation.clone()).is_err());
    assert_eq!(colony.epoch(), 0);
    std::fs::remove_dir(&target).unwrap();
    colony.revoke(revocation).unwrap();
    assert_eq!(colony.epoch(), 1);
}

#[test]
fn shared_bus_rejects_ambiguous_colonies() {
    let (a, b) = (KeyPair::new_account().public_key(), KeyPair::new_account().public_key());
    let config = format!("[server]\ncolony = \"{a}\"\nnats = \"nats://127.0.0.1:4222\"\ncreds = \"/tmp/server.creds\"");
    assert!(Config::parse(&config).is_ok());
    let config = format!(
        "[server]\nnats = \"nats://127.0.0.1:4222\"\ncreds = \"/tmp/server.creds\"\n[server.colonies]\n{a} = \"unused\"\n{b} = \"unused\""
    );
    assert!(Config::parse(&config).unwrap_err().to_string().contains("one colony"));
}

#[tokio::test]
async fn watcher_startup_rejects_credentials_from_another_account_before_connecting() {
    let a = Fixture::new().await;
    let b = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = b.jwt(&key, "server", "server");
    let creds = a.state.join("foreign.creds");
    credentials(&creds, &jwt, &key);
    let config = Config::parse(&format!("[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"nats://127.0.0.1:1\"\ncreds = \"{}\"", a.account.public_key(), a.state.display(), creds.display())).unwrap();
    let service = Service::new(config).unwrap();
    let error = format!("{:#}", service.run().await.unwrap_err());
    assert!(error.contains(&b.account.public_key()), "{error}");
    assert!(error.contains(&a.account.public_key()), "{error}");
    assert!(error.contains("not configured colony"), "{error}");
    assert!(!error.contains("connecting to NATS"), "{error}");
}

#[tokio::test]
async fn watcher_startup_accepts_its_account_and_loads_initial_and_live_records() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "server", "server");
    let creds = f.state.join("matching.creds");
    credentials(&creds, &jwt, &key);
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let kv = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::DEVICES_BUCKET.into(),
            history: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    let initial = DeviceRevocation { key: KeyPair::new_user().public_key(), revoked_at: 1, ..Default::default() };
    kv.put(ants_proto::revoked_device_key(&initial.key), serde_json::to_vec(&initial).unwrap().into()).await.unwrap();
    let port = ants_test_support::free_port();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        f.account.public_key(),
        f.state.display(),
        nats.url,
        creds.display()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let colony = service.colony(&f.account.public_key()).unwrap();
    let task = tokio::spawn(service.run());
    ants_test_support::eventually("initial bus revocation", async || colony.epoch() == 1).await;
    ants_test_support::eventually("service listener", async || TcpStream::connect(("127.0.0.1", port)).await.is_ok())
        .await;
    let live = DeviceRevocation { key: KeyPair::new_user().public_key(), revoked_at: 2, ..Default::default() };
    kv.put(ants_proto::revoked_device_key(&live.key), serde_json::to_vec(&live).unwrap().into()).await.unwrap();
    ants_test_support::eventually("live bus revocation", async || colony.epoch() == 2).await;
    task.abort();
    let _ = task.await;
}

async fn messaging_service(
    f: &Fixture,
    nats: &ants_test_support::NatsServer,
    creds: &std::path::Path,
) -> (Service, std::net::SocketAddr, tokio::task::JoinHandle<Result<(), anyhow::Error>>) {
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.to_owned(),
        subjects: vec!["ants.>".to_owned()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    js.create_stream(ants_daemon::hub::files_config()).await.unwrap();
    for bucket in
        [ants_proto::THREADS_BUCKET, ants_proto::READ_BUCKET, ants_proto::HUMANS_BUCKET, ants_proto::DEVICES_BUCKET]
    {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.to_owned(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let service = Service::new(
        Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
            f.account.public_key(),
            f.state.display(),
            nats.url,
            creds.display()
        ))
        .unwrap(),
    )
    .unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let task = tokio::spawn(async move { running.accept(listener).await });
    (service, address, task)
}

fn assert_message_snapshots(snapshots: &[String], envelope: &ants_proto::Envelope) {
    assert_eq!(snapshots.len(), 2);
    assert!(snapshots.iter().all(|frame| frame.contains("event: snapshot\n") && frame.contains("\nid: ")));
    assert!(snapshots[0].contains("\"human\":\"alice\""));
    assert!(snapshots[1].contains(envelope.id.to_string().as_str()));
}

#[tokio::test]
async fn thread_state_keys_reject_wrong_selectors_and_return_acknowledged_revisions() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let state = &service.state;
    let js = state.bus.as_ref().unwrap().connect().await.unwrap();
    let route = api::route("PUT", "/v1/colonies/account/thread-states/alice/marks").unwrap();
    let marks = serde_json::to_vec(&ants_proto::ThreadMarks::default()).unwrap();
    let result = messaging::handle(
        route,
        "/v1/colonies/account/thread-states/alice/marks?thread=wrong",
        &HeaderMap::new(),
        &marks,
        &who,
        state,
    )
    .await;
    assert_eq!(result.unwrap_err().status, 400);
    let result = messaging::handle(
        route,
        "/v1/colonies/account/thread-states/alice/marks",
        &HeaderMap::new(),
        &marks,
        &who,
        state,
    )
    .await
    .unwrap();
    let first = result.headers()["etag"].to_str().unwrap().parse::<u64>().unwrap();
    assert!(first > 0);
    let kv = ants_daemon::records::direct_kv::DirectKv::new(js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    kv.put("other", b"{}").await.unwrap();
    let marks =
        ants_proto::ThreadMarks { kept: [(ants_proto::ThreadId::generate(), Utc::now())].into(), ..Default::default() };
    let result = messaging::handle(
        route,
        "/v1/colonies/account/thread-states/alice/marks",
        &HeaderMap::new(),
        &serde_json::to_vec(&marks).unwrap(),
        &who,
        state,
    )
    .await
    .unwrap();
    let second = result.headers()["etag"].to_str().unwrap().parse::<u64>().unwrap();
    assert!(second > first + 1);
    let mut headers = HeaderMap::new();
    headers.insert(header::IF_MATCH, second.to_string().parse().unwrap());
    let result = messaging::handle(
        route,
        "/v1/colonies/account/thread-states/alice/marks",
        &headers,
        &serde_json::to_vec(&marks).unwrap(),
        &who,
        state,
    )
    .await
    .unwrap();
    assert!(result.headers()["etag"].to_str().unwrap().parse::<u64>().unwrap() > second);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn read_marker_returns_acknowledged_revision_for_if_match() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let state = &service.state;
    let js = state.bus.as_ref().unwrap().connect().await.unwrap();
    let marker = api::route("PUT", "/v1/colonies/account/read-marks/{name}").unwrap();
    let mark = serde_json::to_vec(&ants_proto::ReadMarker::default()).unwrap();
    let result =
        messaging::handle(marker, "/v1/colonies/account/read-marks/alice", &HeaderMap::new(), &mark, &who, state)
            .await
            .unwrap();
    let first = result.headers()["etag"].to_str().unwrap().parse::<u64>().unwrap();
    let reads = ants_daemon::records::direct_kv::DirectKv::new(js, None, ants_proto::READ_BUCKET).await.unwrap();
    reads.put("other-again", b"{}").await.unwrap();
    let mut next = ants_proto::ReadMarker::default();
    next.mark(ants_proto::LogSeq::of_stream(1));
    let result = messaging::handle(
        marker,
        "/v1/colonies/account/read-marks/alice",
        &HeaderMap::new(),
        &serde_json::to_vec(&next).unwrap(),
        &who,
        state,
    )
    .await
    .unwrap();
    let second = result.headers()["etag"].to_str().unwrap().parse::<u64>().unwrap();
    assert!(second > first + 1);
    let mut headers = HeaderMap::new();
    headers.insert(header::IF_MATCH, second.to_string().parse().unwrap());
    let result = messaging::handle(
        marker,
        "/v1/colonies/account/read-marks/alice",
        &headers,
        &serde_json::to_vec(&next).unwrap(),
        &who,
        state,
    )
    .await
    .unwrap();
    assert!(result.headers()["etag"].to_str().unwrap().parse::<u64>().unwrap() >= second);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn messaging_snapshots_replay_101_messages_and_cumulative_cursors() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let scopes = [api::Scope::new("messages").unwrap(), api::Scope::new("inbox:alice").unwrap()];
    let mut messages = Vec::new();
    for n in 0..101 {
        let envelope =
            ants_proto::Envelope::new("bob".parse().unwrap(), "alice".parse().unwrap(), format!("message-{n}"));
        let ack = js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap();
        ack.await.unwrap();
        messages.push(envelope);
    }
    let frames = messaging::snapshots(&service.state, &who, &colony, &scopes, None).await.unwrap();
    assert_eq!(frames.len(), 2);
    for frame in &frames {
        let data = frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
        let snapshot: api::Snapshot = serde_json::from_str(data).unwrap();
        assert_eq!(snapshot.entities.len(), 100);
        assert_eq!(snapshot.entities[0].key, messages[1].id.to_string());
        assert_eq!(snapshot.entities[99].key, messages[100].id.to_string());
        assert_eq!(snapshot.history.as_deref(), Some("2"));
    }
    let route = api::route("GET", "/v1/colonies/account/inbox").unwrap();
    let page =
        messaging::handle(route, "/v1/colonies/account/inbox?cursor=2", &HeaderMap::new(), &[], &who, &service.state)
            .await
            .unwrap();
    let page: api::Page<api::Message> =
        serde_json::from_slice(&page.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(page.items.len(), 1);
    assert!(matches!(&page.items[0], api::Message::Envelope(e) if e.id == messages[0].id));
    let cursor = frames[0].lines().find_map(|line| line.strip_prefix("id: ")).unwrap();
    let codec = colony.cursor_codec().unwrap();
    let decoded = codec.decode_colony(cursor, "ants-server", &colony.key, &who.cursor()).unwrap();
    assert!(decoded.scopes.contains_key("messages"));
    assert!(!decoded.scopes.contains_key("inbox:alice"));
    let cursor = frames[1].lines().find_map(|line| line.strip_prefix("id: ")).unwrap();
    let decoded = codec.decode_colony(cursor, "ants-server", &colony.key, &who.cursor()).unwrap();
    assert!(decoded.scopes.contains_key("messages") && decoded.scopes.contains_key("inbox:alice"));
    let next = ants_proto::Envelope::new("bob".parse().unwrap(), "alice".parse().unwrap(), "next");
    js.publish(next.subject(), serde_json::to_vec(&next).unwrap().into()).await.unwrap().await.unwrap();
    let replay = messaging::snapshots(&service.state, &who, &colony, &scopes, Some(cursor)).await.unwrap();
    assert_eq!(replay.len(), 2);
    for frame in &replay {
        assert!(frame.contains("event: change"));
        assert!(frame.contains(next.id.to_string().as_str()));
    }
    let partial = replay[0].lines().find_map(|line| line.strip_prefix("id: ")).unwrap();
    let decoded = codec.decode_colony(partial, "ants-server", &colony.key, &who.cursor()).unwrap();
    assert!(decoded.scopes["messages"].pos > decoded.scopes["inbox:alice"].pos);
    let resumed = messaging::snapshots(&service.state, &who, &colony, &scopes, Some(partial)).await.unwrap();
    assert_eq!(resumed.len(), 1);
    assert!(resumed[0].contains("\"scope\":\"inbox:alice\""));
    assert!(resumed[0].contains(next.id.to_string().as_str()));
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn reconnect_replays_129_changes_through_http_without_blocking() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let scopes = [api::Scope::new("messages").unwrap()];
    let initial = messaging::snapshots(&service.state, &who, &colony, &scopes, None).await.unwrap();
    let cursor = initial[0].lines().find_map(|line| line.strip_prefix("id: ")).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    for n in 0..129 {
        let e = ants_proto::Envelope::new("bob".parse().unwrap(), "alice".parse().unwrap(), format!("m{n}"));
        js.publish(e.subject(), serde_json::to_vec(&e).unwrap().into()).await.unwrap().await.unwrap();
    }
    let path = f.path(&format!("/events?stream={}&scope=messages", Uuid::now_v7()));
    let mut request = signed("GET", &path, &jwt, &human, b"");
    request.headers_mut().insert("last-event-id", cursor.parse().unwrap());
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response =
        tokio::time::timeout(std::time::Duration::from_secs(5), sender.send_request(request)).await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let mut data = String::new();
    let mut pending = String::new();
    let mut count = 0;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while count < 129 {
            let frame = body.frame().await.unwrap().unwrap();
            let Some(bytes) = frame.data_ref() else { continue };
            let frame = std::str::from_utf8(bytes).unwrap();
            pending.push_str(frame);
            while let Some(end) = pending.find("\n\n") {
                let event = pending.drain(..end + 2).collect::<String>();
                assert!(event.contains("event: change"));
                assert!(event.contains("id: "));
                data.push_str(&event);
                count += 1;
            }
        }
    })
    .await
    .unwrap();
    assert!(data.contains("m128"));
    connection.abort();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn message_filters_share_a_cut_and_live_source_reset_replaces_http_cache() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let message = ants_proto::Envelope::new("bob".parse().unwrap(), "alice".parse().unwrap(), "first");
    let first =
        js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    let cut = first.sequence;
    let path = f.path(&format!("/events?stream={}&scope=messages", Uuid::now_v7()));
    let request = signed("GET", &path, &jwt, &human, b"");
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(request).await.unwrap();
    let mut body = response.into_body();
    let mut pending = String::new();
    let mut read = |frame: &str| event_frames(&mut pending, frame);
    let mut events = Vec::new();
    while events.is_empty() {
        let frame = body.frame().await.unwrap().unwrap();
        if let Some(bytes) = frame.data_ref() {
            events.extend(read(std::str::from_utf8(bytes).unwrap()));
        }
    }
    assert!(events[0].contains("event: snapshot"));
    assert!(events[0].contains(message.id.to_string().as_str()));
    let later = ants_proto::Envelope::new("bob".parse().unwrap(), "alice".parse().unwrap(), "later");
    js.publish(later.subject(), serde_json::to_vec(&later).unwrap().into()).await.unwrap().await.unwrap();
    let channel = ants_proto::ChannelPost::new("ops".parse().unwrap(), "bob".parse().unwrap(), "after cut");
    js.publish(channel.subject(), serde_json::to_vec(&channel).unwrap().into()).await.unwrap().await.unwrap();
    let mut seen = Vec::new();
    for filter in [ants_proto::subject::ALL_INBOXES, ants_proto::subject::ALL_CHANNELS] {
        ants_daemon::stream::reading::read_back_until(
            js,
            filter,
            async_nats::jetstream::consumer::DeliverPolicy::All,
            cut,
            |seq, _, _, _| {
                seen.push(seq);
                std::ops::ControlFlow::Continue(())
            },
        )
        .await
        .unwrap();
    }
    assert_eq!(seen, vec![cut]);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut changed = false;
        while !changed {
            let frame = body.frame().await.unwrap().unwrap();
            let Some(bytes) = frame.data_ref() else { continue };
            for event in read(std::str::from_utf8(bytes).unwrap()) {
                changed |= event.contains("event: change");
            }
        }
    })
    .await
    .unwrap();
    js.delete_stream(ants_proto::STREAM).await.unwrap();
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let mut reset = false;
    let mut empty = false;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !reset || !empty {
            let frame = body.frame().await.unwrap().unwrap();
            let Some(bytes) = frame.data_ref() else { continue };
            for event in read(std::str::from_utf8(bytes).unwrap()) {
                if event.contains("event: resync_required") {
                    reset = true;
                }
                if event.contains("event: snapshot") && event.contains("\"entities\":[]") {
                    empty = true;
                }
            }
        }
    })
    .await
    .unwrap();
    assert!(reset && empty);
    connection.abort();
    task.abort();
    let _ = task.await;
}

fn event_frames(pending: &mut String, frame: &str) -> Vec<String> {
    pending.push_str(frame);
    let mut events = Vec::new();
    while let Some(end) = pending.find("\n\n") {
        events.push(pending.drain(..end + 2).collect());
    }
    events
}

#[test]
fn live_forwarding_keeps_only_home_comparison_state() {
    fn entity(kind: api::EntityKind, key: &str, rev: u64) -> api::Entity {
        api::Entity { kind, key: key.into(), rev, body: Some(json!({"key": key})) }
    }
    fn snapshot(scope: &str, entities: Vec<api::Entity>) -> String {
        api::Event::Snapshot(api::Snapshot {
            scope: api::Scope::new(scope).unwrap(),
            part: 0,
            last: true,
            watermark: entities.iter().map(|e| e.rev).max().unwrap_or_default(),
            entities,
            history: None,
        })
        .frame(Some("cursor"))
        .unwrap()
    }
    fn reset(scope: &str) -> String {
        api::Event::ResyncRequired(api::ResyncRequired {
            scope: api::Scope::new(scope).unwrap(),
            reason: api::ResyncReason::Source,
        })
        .frame(None)
        .unwrap()
    }
    let home = "home:alice";
    let message = "messages";
    let home_entity = entity(api::EntityKind::Home, "alice", 10);
    let message_entity = entity(api::EntityKind::Message, "initial", 1);
    let initial = [snapshot(message, vec![message_entity]), snapshot(home, vec![home_entity.clone()])];
    let mut live = LiveState::new(None, &initial).unwrap();
    assert_eq!(live.home.len(), 1);
    assert_eq!(live.home[home]["alice"], home_entity);
    for n in 0..300 {
        let key = format!("message-{n}");
        let frame = api::Event::Change(api::Change {
            scope: api::Scope::new(message).unwrap(),
            kind: api::EntityKind::Message,
            key,
            rev: n + 2,
            op: api::ChangeOp::Put,
            body: Some(json!({"text": "forwarded"})),
        })
        .frame(Some("cursor"))
        .unwrap();
        assert_eq!(live.forward(frame.clone()).unwrap(), vec![frame]);
        assert_eq!(live.home.len(), 1);
        assert_eq!(live.home[home].len(), 1);
    }
    let nonhome = snapshot(message, vec![entity(api::EntityKind::Message, "replacement", 2)]);
    assert_eq!(live.forward(nonhome.clone()).unwrap(), vec![nonhome]);
    assert_eq!(live.home.len(), 1);
    assert!(live.forward(snapshot(home, vec![home_entity.clone()])).unwrap().is_empty());
    let updated = entity(api::EntityKind::Home, "alice", 11);
    let changes = live.forward(snapshot(home, vec![updated.clone()])).unwrap();
    assert_eq!(changes.len(), 1);
    assert!(changes[0].contains("event: change"));
    assert_eq!(live.home[home]["alice"], updated);
    let reset_message = reset(message);
    assert_eq!(live.forward(reset_message.clone()).unwrap(), vec![reset_message]);
    assert!(live.resets.is_empty());
    let empty = snapshot(message, Vec::new());
    assert_eq!(live.forward(empty.clone()).unwrap(), vec![empty]);
    let reset_home = reset(home);
    assert_eq!(live.forward(reset_home.clone()).unwrap(), vec![reset_home]);
    assert!(live.home.is_empty());
    assert!(live.resets.contains(home));
    let empty_home = snapshot(home, Vec::new());
    assert_eq!(live.forward(empty_home.clone()).unwrap(), vec![empty_home]);
    assert!(live.home[home].is_empty());
    assert!(live.resets.is_empty());
    assert_eq!(live.forward(reset(home)).unwrap().len(), 1);
    let lower = snapshot(home, vec![home_entity.clone()]);
    assert_eq!(live.forward(lower.clone()).unwrap(), vec![lower]);
    assert_eq!(live.home[home]["alice"], home_entity);
}

#[tokio::test]
async fn thread_state_resume_keeps_a_shared_revision_until_all_entities_are_delivered() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let kv = ants_daemon::records::direct_kv::DirectKv::new(js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    let scopes = [api::Scope::new("thread-states:alice").unwrap()];
    let reminders = ants_proto::Reminders::default();
    kv.put(ants_proto::reminders_key(&who.user.id), serde_json::to_vec(&reminders).unwrap()).await.unwrap();
    kv.put(ants_proto::marks_key(&who.user.id), serde_json::to_vec(&ants_proto::ThreadMarks::default()).unwrap())
        .await
        .unwrap();
    let snapshot = messaging::snapshots(&service.state, &who, &colony, &scopes, None).await.unwrap();
    let cursor = snapshot[0].lines().find_map(|line| line.strip_prefix("id: ")).unwrap();
    let mut reminders = reminders;
    reminders.snoozed.snooze(&ants_proto::ThreadId::generate(), Utc::now(), Utc::now() + chrono::Duration::hours(1));
    kv.put(ants_proto::reminders_key(&who.user.id), serde_json::to_vec(&reminders).unwrap()).await.unwrap();
    let changes = messaging::snapshots(&service.state, &who, &colony, &scopes, Some(cursor)).await.unwrap();
    assert_eq!(changes.len(), 2);
    assert!(changes[0].contains("\"key\":\"snoozes\""));
    assert!(changes[1].contains("\"key\":\"reminders\""));
    let partial = changes[0].lines().find_map(|line| line.strip_prefix("id: ")).unwrap();
    let codec = colony.cursor_codec().unwrap();
    let position = codec.decode_colony(partial, "ants-server", &colony.key, &who.cursor()).unwrap();
    assert_eq!(position.scopes["thread-states:alice"].pos, 2);
    let resumed = messaging::snapshots(&service.state, &who, &colony, &scopes, Some(partial)).await.unwrap();
    assert_eq!(resumed.len(), 2);
    assert!(resumed[1].contains("\"key\":\"reminders\""));
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn thread_state_cuts_include_interleaved_keys_in_revision_order() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let kv = ants_daemon::records::direct_kv::DirectKv::whole(js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    let scopes = [api::Scope::new("thread-states:alice").unwrap()];
    let initial = messaging::snapshots(&service.state, &who, &colony, &scopes, None).await.unwrap();
    let cursor = initial[0].lines().find_map(|line| line.strip_prefix("id: ")).unwrap();
    let initial: api::Snapshot =
        serde_json::from_str(initial[0].lines().find_map(|line| line.strip_prefix("data: ")).unwrap()).unwrap();
    assert!(initial.entities.is_empty());
    let mut reminders = ants_proto::Reminders::default();
    reminders.snoozed.snooze(&ants_proto::ThreadId::generate(), Utc::now(), Utc::now() + chrono::Duration::hours(1));
    kv.put(ants_proto::reminders_key(&who.user.id), serde_json::to_vec(&reminders).unwrap()).await.unwrap();
    let reminder_rev = kv.lookup_last(&ants_proto::reminders_key(&who.user.id)).await.unwrap().1;
    let stable = kv.lasts(">").await.unwrap();
    kv.put(ants_proto::marks_key(&who.user.id), serde_json::to_vec(&ants_proto::ThreadMarks::default()).unwrap())
        .await
        .unwrap();
    let mark_rev = kv.lookup_last(&ants_proto::marks_key(&who.user.id)).await.unwrap().1;
    assert!(mark_rev > reminder_rev);
    assert_eq!(stable.upto, reminder_rev);
    assert_eq!(stable.messages.len(), 1);
    assert_eq!(stable.messages[0].key, ants_proto::reminders_key(&who.user.id));
    let replay = messaging::snapshots(&service.state, &who, &colony, &scopes, Some(cursor)).await.unwrap();
    let replay = replay
        .iter()
        .map(|frame| {
            let data = frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
            serde_json::from_str::<api::Change>(data).unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        replay.iter().map(|e| (e.key.as_str(), e.rev)).collect::<Vec<_>>(),
        vec![("snoozes", reminder_rev), ("reminders", reminder_rev), ("marks", mark_rev)]
    );
    let after = messaging::snapshots(&service.state, &who, &colony, &scopes, None).await.unwrap();
    let data = after[0].lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
    let snapshot: api::Snapshot = serde_json::from_str(data).unwrap();
    assert_eq!(snapshot.watermark, mark_rev);
    assert_eq!(
        snapshot.entities.iter().map(|e| (e.key.as_str(), e.rev)).collect::<Vec<_>>(),
        vec![("snoozes", reminder_rev), ("reminders", reminder_rev), ("marks", mark_rev)]
    );
    let frames = messaging::snapshots(
        &service.state,
        &who,
        &colony,
        &scopes,
        Some(after[0].lines().find_map(|line| line.strip_prefix("id: ")).unwrap()),
    )
    .await
    .unwrap();
    assert!(frames.is_empty());
    task.abort();
    let _ = task.await;
}

fn test_approval(thread: &ants_proto::ThreadId) -> ants_proto::ApprovalRequest {
    ants_proto::ApprovalRequest::new(
        "dev-a".parse().unwrap(),
        thread.clone(),
        ants_proto::ToolCall::default(),
        vec![ants_proto::Verdict::AllowOnce],
        std::time::Duration::from_secs(60),
    )
}

#[tokio::test]
async fn messaging_pages_descend_and_general_scope_covers_all_message_classes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let thread = ants_proto::ThreadId::generate();
    let mut messages = Vec::new();
    for n in 0..3 {
        let envelope = ants_proto::Envelope::on_thread(
            thread.clone(),
            "bob".parse().unwrap(),
            "alice".parse().unwrap(),
            format!("m{n}"),
        );
        let ack =
            js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap().await.unwrap();
        messages.push((ack.sequence, envelope));
    }
    let route = api::route("GET", "/v1/colonies/account/threads/{t}/messages").unwrap();
    let path = format!("/v1/colonies/account/threads/{thread}/messages?limit=2");
    let page = messaging::handle(route, &path, &HeaderMap::new(), &[], &who, &service.state).await.unwrap();
    let first: api::Page<api::Message> =
        serde_json::from_slice(&page.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(first.items.len(), 2);
    assert!(matches!(&first.items[0], api::Message::Envelope(e) if e.id == messages[2].1.id));
    assert!(matches!(&first.items[1], api::Message::Envelope(e) if e.id == messages[1].1.id));
    assert_eq!(first.next_cursor, Some(messages[1].0.to_string()));
    let path = format!("{path}&after={}", first.next_cursor.unwrap());
    let page = messaging::handle(route, &path, &HeaderMap::new(), &[], &who, &service.state).await.unwrap();
    let second: api::Page<api::Message> =
        serde_json::from_slice(&page.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(second.items.len(), 1);
    assert!(matches!(&second.items[0], api::Message::Envelope(e) if e.id == messages[0].1.id));
    let notes = ants_proto::NotesPost::new(thread.clone(), "bob".parse().unwrap(), "notes");
    let channel =
        ants_proto::ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), "bob".parse().unwrap(), "channel");
    let request = test_approval(&thread);
    let decision = request.decide(ants_proto::Verdict::AllowOnce);
    let dead = ants_proto::DeadLetter::of_envelope(
        "dev-a".parse().unwrap(),
        ants_proto::LogSeq::of_stream(1),
        1,
        "failed",
        messages[0].1.clone(),
    );
    let timeline = ants_proto::Timeline::new("dev-a".parse().unwrap(), thread.clone(), messages[0].1.id, Vec::new(), 0);
    let admin = ants_proto::AdminOrder {
        id: Uuid::now_v7(),
        admin: "alice".parse().unwrap(),
        on_behalf_of: None,
        machine: "mac".parse().unwrap(),
        ant: "dev-a".parse().unwrap(),
        op: ants_proto::AdminOp::Pause,
        sent_at: Utc::now(),
        credentials: "jwt".into(),
        signature: "signature".into(),
    };
    let records = [
        (notes.subject(), serde_json::to_value(&notes).unwrap()),
        (channel.subject(), serde_json::to_value(&channel).unwrap()),
        (request.subject(), serde_json::to_value(&request).unwrap()),
        (decision.subject(), serde_json::to_value(&decision).unwrap()),
        (ants_proto::subject::dead(&dead.ant), serde_json::to_value(&dead).unwrap()),
        (timeline.subject(), serde_json::to_value(&timeline).unwrap()),
        (ants_proto::subject::admin_order(&admin.machine, &admin.ant), serde_json::to_value(&admin).unwrap()),
    ];
    for (subject, body) in &records {
        js.publish(subject.clone(), serde_json::to_vec(body).unwrap().into()).await.unwrap().await.unwrap();
    }
    let scopes = [api::Scope::new("messages").unwrap()];
    let frames = messaging::snapshots(&service.state, &who, &colony, &scopes, None).await.unwrap();
    let data = frames[0].lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
    let snapshot: api::Snapshot = serde_json::from_str(data).unwrap();
    assert_eq!(snapshot.entities.len(), 10);
    for (_, body) in &records {
        assert!(snapshot.entities.iter().any(|entity| entity.body.as_ref() == Some(body)));
        let _: api::Message = serde_json::from_value(body.clone()).unwrap();
    }
    let path = format!("/v1/colonies/account/threads/{thread}/messages?limit=100");
    let page = messaging::handle(route, &path, &HeaderMap::new(), &[], &who, &service.state).await.unwrap();
    let page: api::Page<api::Message> =
        serde_json::from_slice(&page.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(page.items.iter().any(|i| matches!(i, api::Message::Notes(_))));
    assert!(page.items.iter().any(|i| matches!(i, api::Message::Channel(_))));
    assert!(page.items.iter().any(|i| matches!(i, api::Message::ApprovalRequest(_))));
    assert!(page.items.iter().any(|i| matches!(i, api::Message::Dead(_))));
    assert!(page.items.iter().any(|i| matches!(i, api::Message::Timeline(_))));
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn home_revisions_change_for_decisions_and_expiry() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let scopes = [api::Scope::new("home:alice").unwrap()];
    let mut request = ants_proto::ApprovalRequest::new(
        "dev-a".parse().unwrap(),
        ants_proto::ThreadId::generate(),
        ants_proto::ToolCall { kind: "execute".into(), title: "ls".into(), ..Default::default() },
        vec![ants_proto::Verdict::AllowOnce],
        std::time::Duration::from_secs(60),
    );
    request.human = Some("alice".parse().unwrap());
    let publish = |request: &ants_proto::ApprovalRequest| {
        let bytes = serde_json::to_vec(request).unwrap();
        let subject = request.subject();
        async move {
            js.publish(subject, bytes.into()).await.unwrap().await.unwrap();
        }
    };
    publish(&request).await;
    let first = messaging::snapshots(&service.state, &who, &colony, &scopes, None).await.unwrap();
    let value = |frame: &str| {
        let data = frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
        let snapshot: api::Snapshot = serde_json::from_str(data).unwrap();
        serde_json::from_value::<api::Home>(snapshot.entities[0].body.clone().unwrap()).unwrap()
    };
    let initial = value(&first[0]);
    assert_eq!(initial.count, Some(1));
    let decision = request.decide(ants_proto::Verdict::AllowOnce);
    js.publish(decision.subject(), serde_json::to_vec(&decision).unwrap().into()).await.unwrap().await.unwrap();
    let second = messaging::snapshots(&service.state, &who, &colony, &scopes, None).await.unwrap();
    let decided = value(&second[0]);
    assert_eq!(decided.count, Some(0));
    assert!(decided.revision > initial.revision);
    let mut expiring = ants_proto::ApprovalRequest::new(
        "dev-b".parse().unwrap(),
        ants_proto::ThreadId::generate(),
        ants_proto::ToolCall { kind: "execute".into(), title: "pwd".into(), ..Default::default() },
        vec![ants_proto::Verdict::AllowOnce],
        std::time::Duration::from_secs(60),
    );
    expiring.human = Some("alice".parse().unwrap());
    publish(&expiring).await;
    let third = messaging::snapshots(&service.state, &who, &colony, &scopes, None).await.unwrap();
    let pending = value(&third[0]);
    assert_eq!(pending.count, Some(1));
    expiring.expires_at = Utc::now() - chrono::Duration::seconds(1);
    publish(&expiring).await;
    let fourth = messaging::snapshots(&service.state, &who, &colony, &scopes, None).await.unwrap();
    let expired = value(&fourth[0]);
    assert_eq!(expired.count, Some(0));
    assert!(expired.revision > pending.revision);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn home_tracks_message_sequences_independently_from_kv_and_human_changes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let scope = [api::Scope::new("home:alice").unwrap()];
    let get = || async {
        let frames = messaging::snapshots(&service.state, &who, &colony, &scope, None).await.unwrap();
        let data = frames[0].lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
        let snapshot: api::Snapshot = serde_json::from_str(data).unwrap();
        serde_json::from_value::<api::Home>(snapshot.entities[0].body.clone().unwrap()).unwrap()
    };
    let e = ants_proto::Envelope::new("bob".parse().unwrap(), "alice".parse().unwrap(), "first");
    js.publish(e.subject(), serde_json::to_vec(&e).unwrap().into()).await.unwrap().await.unwrap();
    let reads = ants_daemon::records::direct_kv::DirectKv::new(js, None, ants_proto::READ_BUCKET).await.unwrap();
    for n in 0..20 {
        reads.put("padding", n.to_string().into_bytes()).await.unwrap();
    }
    reads.put("alice", serde_json::to_vec(&ants_proto::ReadMarker::default()).unwrap()).await.unwrap();
    let first = get().await;
    let humans = ants_daemon::records::direct_kv::DirectKv::new(js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let bob = ants_proto::HumanEntry::new("bob".parse().unwrap());
    humans.put(bob.key(), serde_json::to_vec(&bob).unwrap()).await.unwrap();
    let classified = get().await;
    assert!(classified.revision > first.revision);
    assert_eq!(classified.count, Some(1));
    let next = ants_proto::Envelope::on_thread(
        e.thread_id.clone(),
        "bob".parse().unwrap(),
        "alice".parse().unwrap(),
        "second",
    );
    js.publish(next.subject(), serde_json::to_vec(&next).unwrap().into()).await.unwrap().await.unwrap();
    let second = get().await;
    assert!(second.revision > classified.revision);
    assert_eq!(second.items[0].count, 2);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn delayed_home_get_does_not_supersede_a_new_grant() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let who = principal(&f, &human, &jwt);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let scope = [api::Scope::new("home:alice").unwrap()];
    let home = |frame: &str| {
        let data = frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
        let snapshot: api::Snapshot = serde_json::from_str(data).unwrap();
        serde_json::from_value::<api::Home>(snapshot.entities[0].body.clone().unwrap()).unwrap()
    };
    let first = messaging::snapshots(&service.state, &who, &colony, &scope, None).await.unwrap();
    let first = home(&first[0]);
    assert!(matches!(first.evidence.grant, api::Lookup::Absent { .. }));
    let held = colony.home_guard(&"alice".parse().unwrap()).lock_owned().await;
    let state = service.state.clone();
    let path = f.path("/home/alice");
    let get = tokio::spawn(async move {
        let route = api::route("GET", "/v1/colonies/account/home/{human}").unwrap();
        messaging::handle(route, &path, &HeaderMap::new(), &[], &who, &state).await.unwrap()
    });
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let devices = ants_daemon::records::direct_kv::DirectKv::new(js, None, ants_proto::DEVICES_BUCKET).await.unwrap();
    let mut grant = ants_proto::AssistantGrant::new("alice".parse().unwrap(), None, Utc::now(), jwt.clone());
    grant.signature = BASE64URL_NOPAD.encode(&human.sign(&grant.signed()).unwrap());
    devices.put(&grant.key(), serde_json::to_vec(&grant).unwrap()).await.unwrap();
    drop(held);
    let response = get.await.unwrap();
    let fresh: api::Home = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(fresh.revision > first.revision);
    assert!(matches!(fresh.evidence.grant, api::Lookup::Present { .. }));
    let who = principal(&f, &human, &jwt);
    let second = messaging::snapshots(&service.state, &who, &colony, &scope, None).await.unwrap();
    let second = home(&second[0]);
    assert_eq!(second.revision, fresh.revision);
    assert_eq!(second.evidence, fresh.evidence);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn messaging_http_round_trips_messages_and_thread_state() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let send = |method: &'static str, path: String, body: Vec<u8>, id: Uuid| {
        let jwt = jwt.clone();
        let human = &human;
        async move {
            let mut request = signed(method, &path, &jwt, human, &body);
            request.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
            let (mut sender, conn) =
                http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
            let connection = tokio::spawn(conn);
            let response = sender.send_request(request).await.unwrap();
            let status = response.status();
            let body = response.collect().await.unwrap().to_bytes();
            connection.abort();
            (status, serde_json::from_slice::<Value>(&body).unwrap())
        }
    };
    let envelope = ants_proto::Envelope::new("alice".parse().unwrap(), "bob".parse().unwrap(), "sealed-canary");
    let body = serde_json::to_vec(&envelope).unwrap();
    let (status, value) = send("POST", f.path("/messages"), body.clone(), envelope.id).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, serde_json::to_value(&envelope).unwrap());
    let (status, value) = send("POST", f.path("/messages"), body, envelope.id).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (status, value) = send("GET", f.path(&format!("/messages/{}", envelope.id)), Vec::new(), Uuid::now_v7()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, serde_json::to_value(&envelope).unwrap());
    let (status, value) = send("GET", f.path("/home/alice"), Vec::new(), Uuid::now_v7()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["human"], "alice");
    let (status, value) = send("GET", f.path("/home/bob"), Vec::new(), Uuid::now_v7()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{value}");
    let who = principal(&f, &human, &jwt);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let snapshots = messaging::snapshots(
        &service.state,
        &who,
        &colony,
        &[api::Scope::new("home:alice").unwrap(), api::Scope::new("messages").unwrap()],
        None,
    )
    .await
    .unwrap();
    assert_message_snapshots(&snapshots, &envelope);
    let marker = ants_proto::ReadMarker::default();
    let (status, value) =
        send("PUT", f.path("/read-marks/alice"), serde_json::to_vec(&marker).unwrap(), Uuid::now_v7()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let marks = ants_proto::ThreadMarks::default();
    let (status, value) =
        send("PUT", f.path("/thread-states/alice/marks"), serde_json::to_vec(&marks).unwrap(), Uuid::now_v7()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let attachment_id = Uuid::now_v7();
    let message = api::encode_query(&envelope.subject());
    let upload = f.path(&format!("/attachments?id={attachment_id}&message={message}&name=file.txt&mime=text%2Fplain"));
    let raw = b"{}";
    let mut request = signed("POST", &upload, &jwt, &human, raw);
    request.headers_mut().insert("idempotency-key", attachment_id.to_string().parse().unwrap());
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let value = response.collect().await.unwrap().to_bytes();
    let attachment: ants_proto::Attachment = serde_json::from_slice(&value).unwrap();
    assert_eq!(attachment.sha256, ants_daemon::files::sha256(raw));
    let download = f.path(&format!("/attachments/{attachment_id}?message={message}"));
    let response = sender.send_request(signed("GET", &download, &jwt, &human, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-digest"],
        format!(
            "sha-256=:{}:",
            data_encoding::BASE64.encode(&data_encoding::HEXLOWER.decode(attachment.sha256.as_bytes()).unwrap())
        )
    );
    assert_eq!(response.collect().await.unwrap().to_bytes().as_ref(), raw);
    connection.abort();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn tls_negotiates_http2_and_http1() {
    use rustls::pki_types::pem::PemObject as _;
    use std::io::BufReader;
    use tokio_rustls::{TlsConnector, rustls};

    let dir = std::env::temp_dir().join(format!("ants-server-tls-{}", Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(dir.join("cert.pem"), cert.cert.pem()).unwrap();
    std::fs::write(dir.join("key.pem"), cert.key_pair.serialize_pem()).unwrap();
    let account = KeyPair::new_account().public_key();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{account}\"\ntls_cert = \"{}\"\ntls_key = \"{}\"\nstate_dir = \"{}\"",
        dir.join("cert.pem").display(),
        dir.join("key.pem").display(),
        dir.join("state").display()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = service.clone();
    let listener = tokio::spawn(async move {
        task.accept(listener).await.unwrap();
    });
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
        let tcp = TcpStream::connect(address).await.unwrap();
        let tls = connector.connect(rustls::pki_types::ServerName::try_from("localhost").unwrap(), tcp).await.unwrap();
        if protocol == "h2" {
            let (mut sender, conn) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls)).await.unwrap();
            let connection = tokio::spawn(conn);
            let response = sender.send_request(unsigned("/v1/version")).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            connection.abort();
        } else {
            let (mut sender, conn) = http1::handshake(TokioIo::new(tls)).await.unwrap();
            let connection = tokio::spawn(conn);
            let response = sender.send_request(unsigned("/v1/version")).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            connection.abort();
        }
    }
    listener.abort();
    std::fs::remove_dir_all(dir).unwrap();
}
