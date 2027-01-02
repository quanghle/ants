//! Listener, HTTP authorization, CORS and revocation-fence tests against real signed requests.

use super::*;
use ants_daemon::{bus::relayed::GuardedKv as _, records::direct_kv::DirectKv};
use ants_proto::{AssistantGrant, AssistantRecord, HumanEntry, Reminders, TeamAdminRequest, TeamOp, ThreadId, UserId};
use data_encoding::BASE64URL_NOPAD;
use http_body_util::Empty;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use nkeys::KeyPair;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::task::JoinHandle;
use uuid::Uuid;

mod assistant;
mod boards;
mod chat_sse;
mod chat_sse_scale;
mod colony_moves;
mod events_permissions;
mod home_scale;
mod messaging_http;
mod presence;
mod presence_contract;
mod trails;

#[tokio::test]
async fn review_an_idle_connection_opened_after_drain_observes_the_stop() {
    let fixture = Fixture::new().await;
    fixture.service.drain().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (client, server) = tokio::join!(TcpStream::connect(listener.local_addr().unwrap()), listener.accept());
    let (client, (server, _)) = (client.unwrap(), server.unwrap());
    let result = tokio::time::timeout(Duration::from_secs(1), fixture.service.connection(server)).await;
    drop(client);
    assert!(result.is_ok(), "a connection opened after drain must see the stop immediately");
    fixture.listener.abort();
    std::fs::remove_dir_all(&fixture.state).unwrap();
}

#[tokio::test]
async fn drain_ends_open_sse_without_waiting_for_keepalives() {
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=boards"));
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(f.address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let mut response = sender.send_request(signed("GET", &path, &jwt, &key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(wire_frame(response.body_mut()).await.unwrap(), "retry: 1000\n\n");
    assert_eq!(initial_event(response.body_mut()).await.1, "snapshot");
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let principal = principal(&f, &key, &jwt);
    assert!(colony.has_stream(&principal, stream));
    let service = f.service.clone();
    let draining = tokio::spawn(async move { service.drain().await });
    tokio::time::timeout(Duration::from_secs(2), async {
        assert!(response.body_mut().frame().await.is_none());
        draining.await.unwrap();
    })
    .await
    .expect("drain must close an active SSE response without waiting 30 seconds");
    assert!(!colony.has_stream(&principal, stream));
    assert!(connection.await.unwrap().is_ok());
}

#[tokio::test]
async fn drain_allows_an_ordinary_request_in_flight_to_finish() {
    use std::fmt::Write as _;
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    let f = Fixture::new().await;
    let signer = KeyPair::new_user();
    let jwt = f.jwt(&signer, "server", "server");
    let revocation = DeviceRevocation { key: KeyPair::new_user().public_key(), revoked_at: 1, ..Default::default() };
    let body = serde_json::to_vec(&revocation).unwrap();
    let path = f.path("/revocations");
    let request = signed("POST", &path, &jwt, &signer, &body);
    let mut tcp = BufReader::new(TcpStream::connect(f.address).await.unwrap());
    let mut headers = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nExpect: 100-continue\r\n",
        body.len()
    );
    for (name, value) in request.headers() {
        write!(headers, "{name}: {}\r\n", value.to_str().unwrap()).unwrap();
    }
    headers.push_str("\r\n");
    tcp.get_mut().write_all(headers.as_bytes()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(tcp.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            assert!(!line.starts_with("HTTP/1.1 200"), "{line}");
        }
    })
    .await
    .expect("the server must accept the request before the body is sent");
    let service = f.service.clone();
    let draining = tokio::spawn(async move { service.drain().await });
    let mut stopped = f.service.stop.subscribe();
    stopped.wait_for(|stop| *stop).await.unwrap();
    assert!(!draining.is_finished());
    tcp.get_mut().write_all(&body).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut status = String::new();
        tcp.read_line(&mut status).await.unwrap();
        assert!(status.starts_with("HTTP/1.1 200"), "{status}");
        draining.await.unwrap();
    })
    .await
    .expect("drain must let an ordinary in-flight request finish");
}

#[tokio::test]
async fn drain_closes_tls_connections_stuck_in_the_handshake() {
    let dir = ants_test_support::scratch_dir("server-drain-tls");
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    std::fs::write(&key_path, cert.key_pair.serialize_pem()).unwrap();
    let account = KeyPair::new_account().public_key();
    let config = Config::parse(&format!(
        "[server]\nlisten = '127.0.0.1:0'\ncolony = '{account}'\ntls_cert = '{}'\ntls_key = '{}'\nstate_dir = '{}'",
        cert_path.display(),
        key_path.display(),
        dir.join("state").display()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let accepting = service.clone();
    let accept = tokio::spawn(async move { accepting.accept(listener).await.unwrap() });
    let mut client = TcpStream::connect(address).await.unwrap();
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    client.write_all(&[22]).await.unwrap();
    ants_test_support::eventually("TLS connection is accepted", async || {
        service.active.load(std::sync::atomic::Ordering::SeqCst) == 1
    })
    .await;
    let mut data = [0u8; 1];
    let service = service.clone();
    let drain = tokio::spawn(async move { service.drain().await });
    tokio::time::timeout(Duration::from_secs(2), async {
        assert_eq!(client.read(&mut data).await.unwrap(), 0);
        drain.await.unwrap();
    })
    .await
    .expect("drain must close an incomplete TLS handshake");
    accept.abort();
    std::fs::remove_dir_all(dir).unwrap();
}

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
            "admin" => (
                ants_proto::Permissions::for_user(&user, ants_proto::Role::Human),
                vec![device.tag(), ants_proto::ADMIN_TAG.into()],
            ),
            "web" => (ants_proto::Permissions::for_web(&user), vec![device.tag(), ants_proto::WEB_TAG.into()]),
            "ant" => (ants_proto::Permissions::for_user(&user, ants_proto::Role::Ant), Vec::new()),
            "assistant" => (
                ants_proto::Permissions::for_assistant(&user, &"alice".parse().unwrap()),
                vec![ants_proto::AssistantOf::tag(&"alice".parse().unwrap())],
            ),
            "server" => (ants_proto::Permissions::for_server(), vec![ants_proto::SERVER_TAG.into()]),
            "signer" => (ants_proto::Permissions::for_enroll_approver(), vec![ants_proto::SIGNER_TAG.into()]),
            "forge" => (ants_proto::Permissions::for_forge(), Vec::new()),
            "keeper" => (ants_proto::Permissions::for_task_keeper(), Vec::new()),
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
                "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nallowed_origins = [\"https://page.example\"]\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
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
        for index in 0..7 {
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
            let response = if call.method == "POST" && call.path.ends_with("/registrations") {
                api::RegistrationResponse::json(
                    if index == 0 { 201 } else { 200 },
                    api::RegistrationCreated { id: "opaque".into(), state: api::RegistrationPendingState::Pending },
                )
            } else if call.method == "GET" && call.path.ends_with("/gone") {
                api::RegistrationResponse::json(410, api::Problem::new(api::ErrorCode::Gone))
            } else if call.method == "GET" && call.path.ends_with("/unavailable") {
                api::RegistrationResponse::json(503, api::Problem::new(api::ErrorCode::Unavailable))
            } else {
                api::RegistrationResponse::json(200, json!({"method":call.method,"path":call.path}))
            };
            client.publish(message.reply.unwrap(), serde_json::to_vec(&response).unwrap().into()).await.unwrap();
            client.flush().await.unwrap();
        }
    });
    let path = f.path("/registrations");
    let (status, headers, value) = f
        .call(
            Request::post(&path)
                .header("idempotency-key", Uuid::now_v7().to_string())
                .header(header::ORIGIN, "https://page.example")
                .body(Body::new(Full::new(Bytes::from("{}"))))
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(value["id"], "opaque");
    assert_eq!(headers[header::LOCATION], format!("{path}/opaque"));
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    assert!(
        headers[header::ACCESS_CONTROL_EXPOSE_HEADERS].to_str().unwrap().split(", ").any(|name| name == "Location")
    );
    let (status, headers, value) = f
        .call(
            Request::post(&path)
                .header("idempotency-key", Uuid::now_v7().to_string())
                .body(Body::new(Full::new(Bytes::from("{}"))))
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["id"], "opaque");
    assert_eq!(headers[header::LOCATION], format!("{path}/opaque"));
    let (status, headers, value) = f.call(unsigned(&format!("{path}/gone"))).await;
    assert_eq!(status, StatusCode::GONE);
    assert_eq!(headers[header::CONTENT_TYPE], "application/problem+json");
    assert_eq!(value["code"], "gone");
    let (status, headers, value) = f.call(unsigned(&format!("{path}/unavailable"))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers[header::CONTENT_TYPE], "application/problem+json");
    assert_eq!(headers[header::RETRY_AFTER], "1");
    assert_eq!(value["code"], "unavailable");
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
async fn registration_routes_reject_oversized_bodies_and_unsupported_protocols() {
    let f = Fixture::new().await;
    let path = f.path("/registrations");
    let poll = format!("{path}/id");
    for (method, path) in [
        ("POST", path.clone()),
        ("GET", path),
        ("GET", poll.clone()),
        ("POST", format!("{poll}/decision")),
        ("POST", format!("{poll}/redeem")),
    ] {
        let request = |body: Vec<u8>, protocol: Option<u32>| {
            let mut request =
                Request::builder().method(method).uri(&path).header("idempotency-key", Uuid::now_v7().to_string());
            if let Some(protocol) = protocol {
                request = request.header("ants-protocol", protocol);
            }
            request.body(Body::new(Full::new(Bytes::from(body)))).unwrap()
        };
        let (status, headers, value) = f.call(request(vec![b'x'; 64 * 1024 + 1], None)).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{method} {path}");
        assert_eq!(headers[header::CONTENT_TYPE], "application/problem+json");
        assert_eq!(value["code"], "payload_too_large");
        let (status, headers, value) = f.call(request(Vec::new(), Some(api::PROTOCOL + 1))).await;
        assert_eq!(status, StatusCode::UPGRADE_REQUIRED, "{method} {path}");
        assert_eq!(headers[header::CONTENT_TYPE], "application/problem+json");
        assert_eq!(value["code"], "version_mismatch");
    }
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

fn stream_closed(stream: &mut state::Receiver) {
    assert!(stream.try_recv().unwrap().unwrap().contains("revoked"));
    assert!(stream.try_recv().unwrap().is_none());
}

async fn put(kv: &async_nats::jetstream::kv::Store, key: &str, value: &impl serde::Serialize) {
    kv.put(key, serde_json::to_vec(value).unwrap().into()).await.unwrap();
}

async fn request(
    f: &Fixture,
    method: &str,
    path: &str,
    jwt: &str,
    key: &KeyPair,
    body: &impl serde::Serialize,
    headers: (Uuid, Option<&str>),
) -> (StatusCode, HeaderMap, Value) {
    let (id, revision) = headers;
    let bytes = serde_json::to_vec(body).unwrap();
    let mut req = signed(method, path, jwt, key, &bytes);
    req.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    if let Some(rev) = revision {
        req.headers_mut().insert("if-match", rev.parse().unwrap());
    }
    f.call(req).await
}

#[tokio::test]
async fn colony_routes_read_entries_and_reject_foreign_records() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let colony =
        js.create_key_value(ants_daemon::hub::colony_config(std::time::Duration::from_secs(600))).await.unwrap();
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let machines = js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let a = ants_test_support::colony_entry("a", "mini");
    let b = ants_test_support::colony_entry("b", "mini");
    put(&colony, "b", &b).await;
    put(&colony, "a", &a).await;
    colony.put("foreign", serde_json::to_vec(&b).unwrap().into()).await.unwrap();
    colony.put("malformed", Vec::from(b"{}").into()).await.unwrap();
    let path = f.path("/ants?limit=1");
    let (status, _, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["items"][0]["ant"], "a");
    let cursor = value["next_cursor"].as_str().unwrap();
    let (status, _, value) = f.signed("GET", &format!("{path}&cursor={cursor}"), &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["items"][0]["ant"], "b");
    assert!(value.get("next_cursor").is_none());
    assert_eq!(f.signed("GET", &f.path("/ants?cursor=bad"), &jwt, &key, b"").await.2["code"], "invalid_cursor");
    assert_eq!(f.signed("GET", &f.path("/ants?limit=0"), &jwt, &key, b"").await.2["code"], "invalid_request");
    let (status, headers, value) = f.signed("GET", &f.path("/ants/a"), &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["ant"], "a");
    assert!(headers["etag"].to_str().unwrap().starts_with('"'));
    assert_eq!(f.signed("GET", &f.path("/ants/foreign"), &jwt, &key, b"").await.0, StatusCode::NOT_FOUND);
    assert_eq!(f.signed("GET", &f.path("/ants/absent"), &jwt, &key, b"").await.0, StatusCode::NOT_FOUND);
    put(&humans, "alice", &ants_proto::HumanEntry::new("alice".parse().unwrap())).await;
    put(&humans, "foreign", &ants_proto::HumanEntry::new("alice".parse().unwrap())).await;
    assert_eq!(f.signed("GET", &f.path("/humans/alice"), &jwt, &key, b"").await.0, StatusCode::OK);
    assert_eq!(f.signed("GET", &f.path("/humans/foreign"), &jwt, &key, b"").await.0, StatusCode::NOT_FOUND);
    let record = |machine: &str| ants_proto::MachineRecord {
        machine: machine.parse().unwrap(),
        ants: vec!["a".parse().unwrap()],
        hostname: format!("{machine}.local"),
        version: "1".into(),
        updated_at: Utc::now(),
        drift: Default::default(),
    };
    put(&machines, "mini", &record("mini")).await;
    put(&machines, "alpha", &record("alpha")).await;
    put(&machines, "foreign", &record("mini")).await;
    put(&machines, "_account", &json!({})).await;
    let (status, _, value) = f.signed("GET", &f.path("/machines"), &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        value["items"].as_array().unwrap().iter().map(|v| v["machine"].as_str().unwrap()).collect::<Vec<_>>(),
        ["alpha", "mini"]
    );
}

#[tokio::test]
async fn colony_routes_list_humans_identities_and_the_account_holder() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let identities = js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    let machines = js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let other = KeyPair::new_user();
    let other_jwt = f.jwt(&other, "forge", "forge");
    for name in ["alice", "bob"] {
        put(&humans, name, &ants_proto::HumanEntry::new(name.parse().unwrap())).await;
    }
    put(&humans, "foreign", &ants_proto::HumanEntry::new("alice".parse().unwrap())).await;
    put(&humans, "alice.grant", &json!({"secret":"not public"})).await;
    put(&humans, "alice.pre-allow", &json!({"secret":"not public"})).await;
    put(&humans, "alice.confirmations", &json!({"secret":"not public"})).await;
    put(&humans, "bad", &json!({"human":"bad"})).await;
    for name in ["dev-a", "dev-b"] {
        put(&identities, name, &ants_proto::AntIdentity::new(name.parse().unwrap(), "seed".into(), Utc::now())).await;
    }
    put(&identities, "foreign", &ants_proto::AntIdentity::new("dev-a".parse().unwrap(), "seed".into(), Utc::now()))
        .await;
    put(&identities, "_internal", &json!({"secret":"not public"})).await;
    put(&identities, "dev-a.internal", &json!({"secret":"not public"})).await;
    put(&identities, "bad", &json!({"ant":"bad"})).await;
    put(
        &machines,
        ants_proto::ACCOUNT_HOLDER_KEY,
        &ants_proto::AccountHolder {
            machine: "mini".parse().unwrap(),
            hostname: "mini.local".into(),
            version: "1".into(),
            updated_at: Utc::now(),
        },
    )
    .await;
    for (path, field, names) in [("/humans", "human", ["alice", "bob"]), ("/identities", "ant", ["dev-a", "dev-b"])] {
        let (status, _, value) = f.signed("GET", &f.path(&format!("{path}?limit=1")), &jwt, &key, b"").await;
        assert_eq!(status, StatusCode::OK, "{path}: {value}");
        assert_eq!(value["items"][0][field], names[0]);
        let cursor = value["next_cursor"].as_str().unwrap();
        let (status, _, value) =
            f.signed("GET", &f.path(&format!("{path}?limit=1&cursor={cursor}")), &jwt, &key, b"").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(value["items"][0][field], names[1]);
        assert!(value.get("next_cursor").is_none());
        assert_eq!(f.signed("GET", &f.path(path), &other_jwt, &other, b"").await.0, StatusCode::FORBIDDEN);
    }
    for name in ["alice.grant", "foreign", "missing"] {
        assert_eq!(
            f.signed("GET", &f.path(&format!("/humans/{name}")), &jwt, &key, b"").await.0,
            StatusCode::NOT_FOUND,
            "{name}"
        );
    }
    let (status, _, value) = f.signed("GET", &f.path("/machines"), &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert!(value["items"].as_array().unwrap().is_empty());
    assert_eq!(value["account_holder"]["machine"], "mini");
}

async fn queue_daemons(
    client: &async_nats::Client,
    ant: &ants_proto::UserId,
    alice: &ants_proto::UserId,
    first: &ants_proto::Envelope,
    held: &ants_proto::Envelope,
) -> Vec<JoinHandle<()>> {
    use futures::StreamExt as _;
    let queued = {
        let alice = alice.clone();
        move |message: &ants_proto::Envelope, seq, running| ants_proto::QueuedMessage {
            id: message.id,
            thread_id: message.thread_id.clone(),
            from: alice.clone(),
            channel: None,
            sent_at: message.sent_at,
            seq: ants_proto::LogSeq::of_stream(seq),
            running,
            harness_wait: None,
            ahead: 0,
            redelivery: false,
        }
    };
    let (ready_tx, mut ready_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut daemons = Vec::new();
    for daemon in 0..2 {
        let (client, ant, queued) = (client.clone(), ant.clone(), queued.clone());
        let (first, held, ready) = (first.clone(), held.clone(), ready_tx.clone());
        daemons.push(tokio::spawn(async move {
            let mut requests =
                ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::queue(&ant)).await.unwrap();
            client.flush().await.unwrap();
            ready.send(()).unwrap();
            let message = requests.next().await.unwrap();
            let request = serde_json::from_slice::<ants_proto::QueueRequest>(&message.payload).unwrap();
            assert_eq!(request.by.as_str(), "alice");
            let place = ants_proto::ConsumerPlace {
                acked: ants_proto::LogSeq::ZERO,
                delivered: ants_proto::LogSeq::of_stream(if daemon == 0 { 3 } else { 4 }),
                undelivered: 1,
                ack_pending: if daemon == 0 { 3 } else { 4 },
            };
            let messages = if daemon == 0 { vec![queued(&first, 1, true)] } else { vec![queued(&held, 2, false)] };
            let reply = request.answer(messages, Some(place), None);
            client.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
            client.flush().await.unwrap();
        }));
    }
    drop(ready_tx);
    ready_rx.recv().await.unwrap();
    ready_rx.recv().await.unwrap();
    daemons
}

#[tokio::test]
async fn colony_routes_queue_aggregates_two_daemons_and_distinguishes_unanswered() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    ants_daemon::bus::ensure_stream(&js).await.unwrap();
    ants_daemon::bus::init_own_buckets(&js).await.unwrap();
    js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let ant: ants_proto::UserId = "dev-a".parse().unwrap();
    let alice: ants_proto::UserId = "alice".parse().unwrap();
    let first = ants_proto::Envelope::new(alice.clone(), ant.clone(), "first");
    let on_thread = |text| ants_proto::Envelope::on_thread(first.thread_id.clone(), alice.clone(), ant.clone(), text);
    let held = on_thread("held");
    let withdrawn = on_thread("withdrawn");
    let started = on_thread("started");
    let undelivered = on_thread("undelivered");
    for (index, message) in [&first, &held, &withdrawn, &started, &undelivered].into_iter().enumerate() {
        let ack =
            js.publish(message.subject(), serde_json::to_vec(message).unwrap().into()).await.unwrap().await.unwrap();
        assert_eq!(ack.sequence, (index + 1) as u64);
    }
    let attempts = js.get_key_value(ants_proto::ATTEMPTS_BUCKET).await.unwrap();
    for (message, mark) in [
        (
            &held,
            ants_proto::MessageMark::Retrying {
                thread_id: first.thread_id.clone(),
                at: Utc::now(),
                held: Some(ants_proto::Hold::SignIn),
            },
        ),
        (
            &withdrawn,
            ants_proto::MessageMark::Withdrawn { by: alice.clone(), at: Utc::now(), on_behalf_of: None, held: None },
        ),
        (&started, ants_proto::MessageMark::Started { thread_id: first.thread_id.clone(), at: Utc::now() }),
    ] {
        put(&attempts, &ants_proto::message_mark_key(&ant, &message.id), &mark).await;
    }
    let daemons = queue_daemons(&client, &ant, &alice, &first, &held).await;
    let (status, _, value) = f.signed("GET", &f.path("/ants/dev-a/queue"), &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["state"], "read");
    let waiting = value["waiting"].as_array().unwrap();
    assert_eq!(
        waiting.iter().map(|v| v["id"].as_str().unwrap()).collect::<Vec<_>>(),
        [
            first.id.to_string(),
            held.id.to_string(),
            withdrawn.id.to_string(),
            started.id.to_string(),
            undelivered.id.to_string()
        ]
    );
    assert_eq!(waiting[0]["running"], true);
    assert_eq!(waiting[1]["held"], "sign_in");
    assert_eq!(waiting[2]["withdrawn_by"], "alice");
    assert_eq!(waiting[3]["started"], true);
    assert_eq!(waiting[3]["redelivery"], true);
    assert_eq!(waiting[4]["delivered"], false);
    assert_eq!(value["more"], 0);
    for daemon in daemons {
        daemon.await.unwrap();
    }
    let (status, _, value) = f.signed("GET", &f.path("/ants/dev-a/queue"), &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value, json!({"state":"unanswered"}));
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    assert_eq!(f.signed("GET", &f.path("/ants/dev-a/queue"), &web_jwt, &web, b"").await.0, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn colony_routes_settings_cas_and_idempotency() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::colony_settings_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    let path = f.path("/settings");
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.2["trails"], "required");
    let settings = json!({"trails":"optional","navigator":"ask"});
    let (status, headers, value) =
        request(&f, "PUT", &path, &jwt, &key, &settings, (Uuid::now_v7(), Some("\"0\""))).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["by"], "alice");
    assert_eq!(value["trails"], "optional");
    let rev = headers["etag"].to_str().unwrap();
    assert_ne!(rev, "\"0\"");
    assert_eq!(
        request(&f, "PUT", &path, &jwt, &key, &settings, (Uuid::now_v7(), Some("\"0\""))).await.2["code"],
        "conflict"
    );
    assert_eq!(
        request(&f, "PUT", &path, &web_jwt, &web, &settings, (Uuid::now_v7(), None)).await.2["code"],
        "forbidden"
    );
    let id = Uuid::now_v7();
    let second = json!({"trails":"required","navigator":"ask"});
    let (status, _, value) = request(&f, "PUT", &path, &jwt, &key, &second, (id, Some(rev))).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (status, _, retry) = request(&f, "PUT", &path, &jwt, &key, &second, (id, Some(rev))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value, retry);
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &settings, (id, None)).await.2["code"], "idempotency_conflict");
    f.with_bus(&nats).await;
    assert_eq!(request(&f, "PUT", &path, &jwt, &key, &second, (id, Some(rev))).await.2, retry);
}

#[tokio::test]
async fn colony_routes_teams_enforce_authority_and_revisions() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::teams_config()).await.unwrap();
    let identities = js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    for ant in ["lead", "worker"] {
        let ant = ant.parse().unwrap();
        let value = ants_proto::AntIdentity::new(ant, "id".into(), Utc::now());
        put(&identities, value.key(), &value).await;
    }
    put(&humans, "alice", &ants_proto::HumanEntry::new("alice".parse().unwrap())).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let lead = KeyPair::new_user();
    let lead_jwt = f.jwt(&lead, "lead", "ant");
    let path = f.path("/teams");
    let initial = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(initial.0, StatusCode::OK);
    assert_eq!(initial.2["teams"], json!([]));
    let create = TeamAdminRequest::new(
        "alice".parse().unwrap(),
        "eng".parse().unwrap(),
        vec![TeamOp::CreateTeam {
            team: "eng".parse().unwrap(),
            lead: Some("lead".parse().unwrap()),
            description: None,
            owner: None,
        }],
        0,
    );
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &create, (create.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["outcome"]["outcome"], "applied");
    let rev = value["outcome"]["last"].as_u64().unwrap();
    assert_eq!(request(&f, "POST", &path, &jwt, &key, &create, (create.id, None)).await.2, value);
    let denied = TeamAdminRequest::new(
        "worker".parse().unwrap(),
        "eng".parse().unwrap(),
        vec![TeamOp::SetDescription { description: "no".into() }],
        rev,
    );
    let worker = KeyPair::new_user();
    let worker_jwt = f.jwt(&worker, "worker", "ant");
    assert_eq!(request(&f, "POST", &path, &worker_jwt, &worker, &denied, (denied.id, None)).await.2["code"], "refused");
    let change = TeamAdminRequest::new(
        "lead".parse().unwrap(),
        "eng".parse().unwrap(),
        vec![TeamOp::SetDescription { description: "yes".into() }],
        rev,
    );
    let (status, _, value) = request(&f, "POST", &path, &lead_jwt, &lead, &change, (change.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.2["teams"][0]["description"], "yes");
    let stale =
        TeamAdminRequest::new("alice".parse().unwrap(), "eng".parse().unwrap(), vec![TeamOp::ClearDescription], 0);
    assert_eq!(request(&f, "POST", &path, &jwt, &key, &stale, (stale.id, None)).await.2["code"], "conflict");
}

#[tokio::test]
async fn public_team_owners_are_human_only_and_stored() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::teams_config()).await.unwrap();
    let identities = js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    for name in ["alice", "bob"] {
        put(&humans, name, &ants_proto::HumanEntry::new(name.parse().unwrap())).await;
    }
    put(&identities, "lead", &ants_proto::AntIdentity::new("lead".parse().unwrap(), "id".into(), Utc::now())).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let lead = KeyPair::new_user();
    let lead_jwt = f.jwt(&lead, "lead", "ant");
    let path = f.path("/teams");
    let ant = |name: &str| name.parse().unwrap();
    let create = TeamAdminRequest::new(
        ant("alice"),
        ant("eng"),
        vec![TeamOp::CreateTeam {
            team: ant("eng"),
            lead: Some(ant("lead")),
            description: None,
            owner: Some(ant("bob")),
        }],
        0,
    );
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &create, (create.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let mut rev = value["outcome"]["last"].as_u64().unwrap();
    let kv = ants_daemon::teams::open(&js, None).await.unwrap();
    assert_eq!(
        ants_daemon::teams::read_checked(&kv).await.unwrap().0.team(&ant("eng")).unwrap().owner,
        Some(ant("bob"))
    );

    let create = TeamAdminRequest::new(ant("alice"), ant("eng"), vec![TeamOp::SetOwner { owner: ant("alice") }], rev);
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &create, (create.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    rev = value["outcome"]["last"].as_u64().unwrap();
    assert_eq!(
        ants_daemon::teams::read_checked(&kv).await.unwrap().0.team(&ant("eng")).unwrap().owner,
        Some(ant("alice"))
    );

    let denied = TeamAdminRequest::new(ant("lead"), ant("eng"), vec![TeamOp::ClearOwner], rev);
    let (status, _, value) = request(&f, "POST", &path, &lead_jwt, &lead, &denied, (denied.id, None)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{value}");
    assert_eq!(value["refusal"]["reason"]["refusal"], "human_only");
    assert_eq!(ants_daemon::teams::read_checked(&kv).await.unwrap().1, rev);

    let helper = KeyPair::new_user();
    let helper_jwt = f.jwt(&helper, "helper", "assistant");
    let denied = TeamAdminRequest::new(ant("helper"), ant("eng"), vec![TeamOp::ClearOwner], rev);
    let (status, _, value) = request(&f, "POST", &path, &helper_jwt, &helper, &denied, (denied.id, None)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{value}");
    assert_eq!(value["refusal"]["reason"]["refusal"], "human_only");

    let wrong = TeamAdminRequest::new(ant("bob"), ant("eng"), vec![TeamOp::ClearOwner], rev);
    assert_eq!(request(&f, "POST", &path, &jwt, &key, &wrong, (wrong.id, None)).await.2["code"], "not_yours");

    let admin = KeyPair::new_user();
    let admin_jwt = f.jwt(&admin, "alice", "admin");
    let set = TeamAdminRequest::new(ant("alice"), ant("eng"), vec![TeamOp::SetOwner { owner: ant("bob") }], rev);
    let (status, _, value) = request(&f, "POST", &path, &admin_jwt, &admin, &set, (set.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    rev = value["outcome"]["last"].as_u64().unwrap();
    assert_eq!(
        ants_daemon::teams::read_checked(&kv).await.unwrap().0.team(&ant("eng")).unwrap().owner,
        Some(ant("bob"))
    );

    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    let clear = TeamAdminRequest::new(ant("alice"), ant("eng"), vec![TeamOp::ClearOwner], rev);
    let (status, _, value) = request(&f, "POST", &path, &web_jwt, &web, &clear, (clear.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["outcome"]["changed"], json!(["team eng has no owner"]));
    assert_eq!(ants_daemon::teams::read_checked(&kv).await.unwrap().0.team(&ant("eng")).unwrap().owner, None);
}

#[tokio::test]
async fn public_team_owner_refusals_do_not_store_changes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::teams_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    put(&humans, "bob", &ants_proto::HumanEntry::new("bob".parse().unwrap())).await;
    let kv = ants_daemon::teams::open(&js, None).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/teams");
    let id = |name: &str| name.parse().unwrap();
    let team = ants_proto::Team::unled(id("eng"), id("alice"));
    let directory = ants_proto::TeamDirectory { teams: vec![team] };
    assert!(ants_daemon::teams::write(&kv, &directory, 0).await.unwrap());
    let rev = ants_daemon::teams::read_checked(&kv).await.unwrap().1;

    let unknown = TeamAdminRequest::new(id("alice"), id("eng"), vec![TeamOp::SetOwner { owner: id("ghost") }], rev);
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &unknown, (unknown.id, None)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{value}");
    assert_eq!(value["refusal"]["reason"]["refusal"], "unknown_human");
    let stale = TeamAdminRequest::new(id("alice"), id("eng"), vec![TeamOp::SetOwner { owner: id("bob") }], 0);
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &stale, (stale.id, None)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{value}");
    assert_eq!(value["code"], "conflict");
    let unknown = TeamAdminRequest::new(
        id("alice"),
        id("eng"),
        vec![TeamOp::CreateTeam { team: id("missing"), lead: None, description: None, owner: Some(id("ghost")) }],
        rev,
    );
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &unknown, (unknown.id, None)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{value}");
    assert_eq!(value["refusal"]["reason"]["refusal"], "unknown_human");
    for op in [TeamOp::SetOwner { owner: id("bob") }, TeamOp::ClearOwner] {
        let missing = TeamAdminRequest::new(id("alice"), id("missing"), vec![op], rev);
        let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &missing, (missing.id, None)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{value}");
        assert_eq!(value["refusal"]["reason"]["refusal"], "no_such_team");
    }
    let (stored, last) = ants_daemon::teams::read_checked(&kv).await.unwrap();
    assert_eq!(last, rev);
    assert_eq!(stored, directory);
}

#[tokio::test]
async fn public_team_repair_previews_raw_rules_and_only_apply_writes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::teams_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let kv = ants_daemon::teams::open(&js, None).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/teams/repair");
    let generic = f.path("/teams");
    let id = |name: &str| name.parse().unwrap();
    let team = |name: &str, members: &[&str]| {
        let mut team = ants_proto::Team::unled(id(name), id("alice"));
        team.members = members.iter().map(|name| id(name)).collect();
        team
    };
    let initial = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(initial.0, StatusCode::OK, "{:?}", initial.2);
    assert_eq!(initial.1["etag"], "\"0\"");
    assert_eq!(initial.2, json!({"outcome":"repair","last":0,"broken":[],"applied":false}));
    let broken =
        ants_proto::TeamDirectory { teams: vec![team("eng", &["worker", "worker"]), team("web", &["worker"])] };
    let rev = kv.update(ants_proto::TEAM_DIRECTORY_KEY, serde_json::to_vec(&broken).unwrap(), 0).await.unwrap();
    assert!(rev);
    let rev = ants_daemon::teams::read(&kv).await.unwrap().unwrap().last;
    assert_eq!(f.signed("GET", &generic, &jwt, &key, b"").await.2["refusal"]["reason"]["refusal"], "unreadable");
    let (status, headers, preview) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{preview}");
    assert_eq!(headers["etag"], format!("\"{rev}\""));
    assert_eq!(preview["last"], rev);
    assert_eq!(preview["broken"].as_array().unwrap().len(), 2);
    assert_eq!(preview["applied"], false);
    assert_eq!(ants_daemon::teams::read(&kv).await.unwrap().unwrap().last, rev);

    let stale = TeamAdminRequest::repair(id("alice"), true, 0);
    assert_eq!(request(&f, "POST", &path, &jwt, &key, &stale, (stale.id, None)).await.2["code"], "conflict");
    let dry = TeamAdminRequest::repair(id("alice"), false, rev);
    let (status, _, value) = request(&f, "POST", &generic, &jwt, &key, &dry, (dry.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["outcome"], preview);
    assert_eq!(ants_daemon::teams::read(&kv).await.unwrap().unwrap().last, rev);

    let ant = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant, "worker", "ant");
    let denied = TeamAdminRequest::repair(id("worker"), true, rev);
    assert_eq!(
        request(&f, "POST", &generic, &ant_jwt, &ant, &denied, (denied.id, None)).await.2["refusal"]["reason"]["refusal"],
        "human_only"
    );
    assert_eq!(f.signed("GET", &path, &ant_jwt, &ant, b"").await.0, StatusCode::OK);
    assert_eq!(f.signed("GET", &path, &ant_jwt, &ant, b"").await.2, preview);
    let helper = KeyPair::new_user();
    let helper_jwt = f.jwt(&helper, "helper", "assistant");
    assert_eq!(f.signed("GET", &path, &helper_jwt, &helper, b"").await.2, preview);

    let client = async_nats::connect(&nats.url).await.unwrap();
    let mut updates =
        ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::status_of(&id("alice"))).await.unwrap();
    client.flush().await.unwrap();
    let apply = TeamAdminRequest::repair(id("alice"), true, rev);
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &apply, (apply.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["outcome"]["applied"], true);
    assert_eq!(value["outcome"]["broken"], preview["broken"]);
    let stored = ants_daemon::teams::read_checked(&kv).await.unwrap();
    assert_ne!(stored.1, rev);
    assert_eq!(stored.0.teams[0].members, [id("worker")]);
    assert!(stored.0.teams[1].members.is_empty());
    let mut notices = Vec::new();
    for _ in 0..2 {
        let msg = tokio::time::timeout(std::time::Duration::from_secs(5), futures::StreamExt::next(&mut updates)).await;
        let event: ants_proto::StatusEvent = serde_json::from_slice(&msg.unwrap().unwrap().payload).unwrap();
        let ants_proto::StatusUpdate::TeamChanged { team, change, entry, parent } = event.update else {
            panic!("{event:?}")
        };
        assert_eq!(event.thread_id.as_str(), team.as_str());
        assert_eq!(change, ants_proto::TeamChange::Changed);
        assert_eq!(entry.as_deref(), stored.0.team(&team));
        assert!(parent.is_none());
        notices.push(team);
    }
    notices.sort();
    assert_eq!(notices, [id("eng"), id("web")]);
    assert_eq!(request(&f, "POST", &path, &jwt, &key, &apply, (apply.id, None)).await.2, value);
    let clean = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(clean.2["broken"], json!([]));
    assert_eq!(clean.2["applied"], false);

    kv.update(ants_proto::TEAM_DIRECTORY_KEY, b"not a directory".to_vec(), stored.1).await.unwrap();
    let invalid = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(invalid.0, StatusCode::CONFLICT);
    assert_eq!(invalid.2["refusal"]["reason"]["refusal"], "unreadable");
    let rev = kv.lookup_last(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().1;
    let apply = TeamAdminRequest::repair(id("alice"), true, rev);
    assert_eq!(
        request(&f, "POST", &generic, &jwt, &key, &apply, (apply.id, None)).await.2["refusal"]["reason"]["refusal"],
        "unreadable"
    );
    assert_eq!(kv.lookup_last(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().1, rev);
}

#[tokio::test]
async fn public_team_repair_refuses_mixed_operations_and_accepts_admin_and_web() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::teams_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let kv = ants_daemon::teams::open(&js, None).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/teams/repair");
    let generic = f.path("/teams");
    let id = |name: &str| name.parse().unwrap();
    let invalid = TeamAdminRequest::new(id("alice"), id("eng"), vec![TeamOp::ClearOwner], 0);
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &invalid, (invalid.id, None)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{value}");
    assert_eq!(value["refusal"]["reason"]["refusal"], "invalid");
    let mixed =
        TeamAdminRequest::new(id("alice"), id("eng"), vec![TeamOp::Repair { apply: true }, TeamOp::ClearOwner], 0);
    let (status, _, value) = request(&f, "POST", &generic, &jwt, &key, &mixed, (mixed.id, None)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{value}");
    assert_eq!(value["refusal"]["reason"]["refusal"], "invalid");
    assert_eq!(kv.lookup_last(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().1, 0);
    for role in ["admin", "web"] {
        let key = KeyPair::new_user();
        let jwt = f.jwt(&key, "alice", role);
        let apply = TeamAdminRequest::repair(id("alice"), true, 0);
        let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &apply, (apply.id, None)).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        assert_eq!(value["outcome"], json!({"outcome":"repair","last":0,"broken":[],"applied":false}));
    }
}

#[tokio::test]
async fn colony_routes_forward_memories_with_subject_and_request_checks() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "web");
    let ant = "worker".parse().unwrap();
    let mut requests =
        ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::memories(&ant)).await.unwrap();
    client.flush().await.unwrap();
    let daemon = tokio::spawn({
        let client = client.clone();
        async move {
            use futures::StreamExt as _;
            let received = requests.next().await.unwrap();
            let request = serde_json::from_slice::<ants_proto::MemoriesRequest>(&received.payload).unwrap();
            assert_eq!(request.by.as_str(), "alice");
            assert_eq!(request.ant.as_str(), "worker");
            let wrong = request.answer(ants_proto::MemoriesOutcome::Refused { error: "wrong".into() });
            client
                .publish(
                    wrong.subject(),
                    serde_json::to_vec(&ants_proto::MemoriesReply { request_id: Uuid::now_v7(), ..wrong })
                        .unwrap()
                        .into(),
                )
                .await
                .unwrap();
            let reply = request.answer(ants_proto::MemoriesOutcome::Read(Default::default()));
            client.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
            client.flush().await.unwrap();
        }
    });
    let (status, _, value) = f.signed("GET", &f.path("/ants/worker/memories"), &jwt, &key, b"").await;
    daemon.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["outcome"], "read");
    let ant_key = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant_key, "worker", "ant");
    assert_eq!(f.signed("GET", &f.path("/ants/worker/memories"), &ant_jwt, &ant_key, b"").await.2["code"], "forbidden");
}

#[tokio::test]
async fn colony_routes_admin_orders_are_signed_acknowledged_and_replayed() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let machines = js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "admin");
    let mut order = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        "mini".parse().unwrap(),
        "worker".parse().unwrap(),
        ants_proto::AdminOp::Pause,
        &jwt,
    );
    order.signature = BASE64URL_NOPAD.encode(&key.sign(&order.signed()).unwrap());
    let path = f.path("/admin-orders");
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &order, (order.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["state"], "pending");
    let human = KeyPair::new_user();
    let human_jwt = f.jwt(&human, "carol", "human");
    let same_human = KeyPair::new_user();
    let same_human_jwt = f.jwt(&same_human, "alice", "human");
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    for (jwt, key) in [(&human_jwt, &human), (&web_jwt, &web)] {
        let (status, _, value) = request(&f, "POST", &path, jwt, key, &order, (order.id, None)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{value}");
        assert_eq!(value["code"], "forbidden");
    }
    let stored = js.get_stream("ANTS").await.unwrap().get_last_raw_message_by_subject(&order.subject()).await.unwrap();
    assert_eq!(serde_json::from_slice::<ants_proto::AdminOrder>(&stored.payload).unwrap(), order);
    let (status, _, retry) = request(&f, "POST", &path, &jwt, &key, &order, (order.id, None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value, retry);
    let get = f.path(&format!("/admin-orders/{}", order.id));
    assert_eq!(f.signed("GET", &get, &jwt, &key, b"").await.2["state"], "pending");
    let other = KeyPair::new_user();
    let other_jwt = f.jwt(&other, "bob", "admin");
    for (jwt, key) in [(&other_jwt, &other), (&human_jwt, &human), (&same_human_jwt, &same_human)] {
        let (status, _, value) = f.signed("GET", &get, jwt, key, b"").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{value}");
    }
    let (status, _, value) = f.signed("GET", &get, &web_jwt, &web, b"").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{value}");
    let outcome = ants_proto::AdminOutcome::of(&order, ants_proto::OrderState::Applied, None, None);
    put(&machines, &outcome.key(), &outcome).await;
    let (status, headers, value) = f.signed("GET", &get, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["state"], "applied");
    assert!(headers.contains_key("etag"));
    for (jwt, key) in [(&other_jwt, &other), (&human_jwt, &human), (&same_human_jwt, &same_human)] {
        let (status, other_headers, other_value) = f.signed("GET", &get, jwt, key, b"").await;
        assert_eq!(status, StatusCode::OK, "{other_value}");
        assert_eq!(other_value, value);
        assert_eq!(other_headers["etag"], headers["etag"]);
    }
    let (status, _, denied) = f.signed("GET", &get, &web_jwt, &web, b"").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    assert_eq!(denied["code"], "forbidden");
    let unreadable = ants_proto::AdminOutcome::unreadable(
        order.id,
        order.machine.clone(),
        order.ant.clone(),
        "could not read".into(),
    );
    put(&machines, &unreadable.key(), &unreadable).await;
    let (status, _, value) = f.signed("GET", &get, &other_jwt, &other, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["state"], "refused");
    assert!(value.get("admin").is_none());
    assert_eq!(f.signed("GET", &get, &human_jwt, &human, b"").await.2, value);
    let server = KeyPair::new_user();
    let server_jwt = f.jwt(&server, "server", "server");
    assert_eq!(f.signed("GET", &get, &server_jwt, &server, b"").await.2, value);
    let mut invalid = order.clone();
    invalid.id = Uuid::now_v7();
    invalid.signature = BASE64URL_NOPAD.encode(&other.sign(&invalid.signed()).unwrap());
    assert_eq!(request(&f, "POST", &path, &jwt, &key, &invalid, (invalid.id, None)).await.2["code"], "bad_signature");
    invalid.credentials = other_jwt;
    assert_eq!(
        request(&f, "POST", &path, &jwt, &key, &invalid, (invalid.id, None)).await.2["code"],
        "idempotency_conflict"
    );
}

#[tokio::test]
async fn colony_routes_repeat_only_the_original_admins_exact_signed_move() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "admin");
    let mut order = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        "mini".parse().unwrap(),
        "worker".parse().unwrap(),
        ants_proto::AdminOp::Move {
            to: "other".parse().unwrap(),
            settings: Default::default(),
            check: true,
            ignore_missing: false,
        },
        &jwt,
    );
    order.signature = BASE64URL_NOPAD.encode(&key.sign(&order.signed()).unwrap());
    let target = "other".parse().unwrap();
    let subject = ants_proto::subject::admin_order(&target, &order.ant);
    let message = async_nats::jetstream::message::PublishMessage::build()
        .payload(serde_json::to_vec(&order).unwrap().into())
        .message_id(order.message_id(&subject));
    js.send_publish(subject, message).await.unwrap().await.unwrap();
    let path = f.path(&format!("/ants/worker/orders/{}/repeat", order.id));
    for (name, role, code) in
        [("bob", "admin", "not_yours"), ("alice", "admin", "not_yours"), ("alice", "human", "forbidden")]
    {
        let other = KeyPair::new_user();
        let jwt = f.jwt(&other, name, role);
        let (status, _, value) = request(&f, "POST", &path, &jwt, &other, &(), (Uuid::now_v7(), None)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{value}");
        assert_eq!(value["code"], code);
    }
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &(), (order.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["id"], order.id.to_string());
    for subject in order.subjects() {
        let stored = js.get_stream("ANTS").await.unwrap().get_last_raw_message_by_subject(&subject).await.unwrap();
        assert_eq!(serde_json::from_slice::<ants_proto::AdminOrder>(&stored.payload).unwrap(), order);
    }
    let mut pause = order.clone();
    pause.id = Uuid::now_v7();
    pause.op = ants_proto::AdminOp::Pause;
    pause.signature = BASE64URL_NOPAD.encode(&key.sign(&pause.signed()).unwrap());
    let path = f.path("/admin-orders");
    assert_eq!(request(&f, "POST", &path, &jwt, &key, &pause, (pause.id, None)).await.0, StatusCode::OK);
    let path = f.path(&format!("/ants/worker/orders/{}/repeat", pause.id));
    let (status, _, value) = request(&f, "POST", &path, &jwt, &key, &(), (Uuid::now_v7(), None)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
}

#[tokio::test]
async fn colony_routes_admin_order_history_is_oldest_first_with_separate_moves_and_permissions() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let machines = js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "admin");
    let human = KeyPair::new_user();
    let human_jwt = f.jwt(&human, "bob", "human");
    let server = KeyPair::new_user();
    let server_jwt = f.jwt(&server, "server", "server");
    let path = f.path("/ants/worker/orders");
    let empty = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(empty.0, StatusCode::OK, "{}", empty.2);
    assert_eq!(empty.2, json!({"items":[]}));
    for (name, role) in [("worker", "ant"), ("alice", "web"), ("helper", "assistant"), ("signer", "signer")] {
        let other = KeyPair::new_user();
        let other_jwt = f.jwt(&other, name, role);
        let denied = f.signed("GET", &path, &other_jwt, &other, b"").await;
        assert_eq!(denied.0, StatusCode::FORBIDDEN, "{}", denied.2);
        assert_eq!(denied.2["code"], "forbidden");
    }
    let mut earlier = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        "mini".parse().unwrap(),
        "worker".parse().unwrap(),
        ants_proto::AdminOp::Pause,
        &jwt,
    );
    earlier.id = Uuid::from_u128(0x01900000_0000_7000_8000_000000000001);
    earlier.signature = BASE64URL_NOPAD.encode(&key.sign(&earlier.signed()).unwrap());
    let mut later = earlier.clone();
    later.id = Uuid::from_u128(0x01900000_0000_7000_8000_000000000002);
    later.machine = "other".parse().unwrap();
    later.signature = BASE64URL_NOPAD.encode(&key.sign(&later.signed()).unwrap());
    let mut moving = earlier.clone();
    moving.id = Uuid::from_u128(0x01900000_0000_7000_8000_000000000003);
    moving.machine = "source".parse().unwrap();
    moving.op = ants_proto::AdminOp::Move {
        to: "target".parse().unwrap(),
        settings: Default::default(),
        check: false,
        ignore_missing: false,
    };
    moving.signature = BASE64URL_NOPAD.encode(&key.sign(&moving.signed()).unwrap());
    for order in [&moving, &later, &earlier, &earlier] {
        let (status, _, value) =
            request(&f, "POST", &f.path("/admin-orders"), &jwt, &key, order, (order.id, None)).await;
        assert_eq!(status, StatusCode::OK, "{value}");
    }
    let outcome =
        ants_proto::AdminOutcome::of(&earlier, ants_proto::OrderState::Applied, None, Some(json!({"read":true})));
    put(&machines, &outcome.key(), &outcome).await;
    let mut target =
        ants_proto::AdminOutcome::of(&moving, ants_proto::OrderState::Refused, Some("target refused".into()), None);
    target.machine = "target".parse().unwrap();
    put(&machines, &target.key(), &target).await;
    malformed_order_history(&js, &machines, &earlier).await;
    for (reader, token) in [(&key, &jwt), (&human, &human_jwt), (&server, &server_jwt)] {
        let (status, _, value) = f.signed("GET", &path, token, reader, b"").await;
        assert_eq!(status, StatusCode::OK, "{value}");
        let rows = value["items"].as_array().unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| (
                    row["id"].as_str().unwrap().to_owned(),
                    row["machine"].as_str().unwrap(),
                    row["state"].as_str().unwrap()
                ))
                .collect::<Vec<_>>(),
            [
                (earlier.id.to_string(), "mini", "applied"),
                (later.id.to_string(), "other", "pending"),
                (moving.id.to_string(), "source", "pending"),
                (moving.id.to_string(), "target", "refused"),
            ]
        );
        assert_eq!(rows[0]["result"], json!({"read":true}));
        assert!(rows[0].get("decided_at").is_some());
        assert!(rows[1].get("decided_at").is_none());
        assert_eq!(rows[3]["reason"], "target refused");
    }
    let (status, _, value) = f.signed("GET", &format!("{path}?limit=2"), &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 2);
    let cursor = value["next_cursor"].as_str().unwrap();
    let (status, _, value) = f.signed("GET", &format!("{path}?limit=2&cursor={cursor}"), &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 2);
    assert!(value.get("next_cursor").is_none());
    assert_eq!(f.signed("GET", &format!("{path}?limit=0"), &jwt, &key, b"").await.2["code"], "invalid_request");
    assert_eq!(f.signed("GET", &format!("{path}?cursor=bad"), &jwt, &key, b"").await.2["code"], "invalid_cursor");
    js.delete_stream(ants_proto::STREAM).await.unwrap();
    let (status, _, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{value}");
    assert_eq!(value["code"], "unavailable");
}

async fn malformed_order_history(
    js: &async_nats::jetstream::Context,
    machines: &async_nats::jetstream::kv::Store,
    order: &ants_proto::AdminOrder,
) {
    let foreign = ants_proto::AdminOutcome::unreadable(
        Uuid::now_v7(),
        "mini".parse().unwrap(),
        "foreign".parse().unwrap(),
        "foreign".into(),
    );
    put(machines, &foreign.key(), &foreign).await;
    machines.put("mini.worker.bad", b"{}".to_vec().into()).await.unwrap();
    let invalid = Uuid::now_v7();
    machines.put(&format!("mini.worker.{invalid}"), b"not JSON".to_vec().into()).await.unwrap();
    let mismatch = ants_proto::AdminOutcome::unreadable(
        Uuid::now_v7(),
        "mini".parse().unwrap(),
        "worker".parse().unwrap(),
        "wrong key".into(),
    );
    machines
        .put(&format!("other.worker.{}", mismatch.id), serde_json::to_vec(&mismatch).unwrap().into())
        .await
        .unwrap();
    let subject = ants_proto::subject::admin_order(&"mini".parse().unwrap(), &"worker".parse().unwrap());
    js.publish(subject.clone(), b"not JSON".to_vec().into()).await.unwrap().await.unwrap();
    let mut mismatch = order.clone();
    mismatch.id = Uuid::now_v7();
    mismatch.ant = "foreign".parse().unwrap();
    js.publish(subject, serde_json::to_vec(&mismatch).unwrap().into()).await.unwrap().await.unwrap();
}

#[tokio::test]
async fn colony_routes_admin_order_history_distinguishes_missing_stores() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/ants/worker/orders");
    let (status, _, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{value}");
    assert_eq!(value["code"], "unavailable");
    js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let (status, _, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{value}");
    assert_eq!(value["code"], "unavailable");
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.2, json!({"items":[]}));
}

#[tokio::test]
async fn colony_routes_admin_move_prefers_source_outcome_over_target() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let machines = js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let admin = KeyPair::new_user();
    let jwt = f.jwt(&admin, "alice", "admin");
    let other = KeyPair::new_user();
    let other_jwt = f.jwt(&other, "bob", "admin");
    let human = KeyPair::new_user();
    let human_jwt = f.jwt(&human, "carol", "human");
    let mut order = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        "source".parse().unwrap(),
        "worker".parse().unwrap(),
        ants_proto::AdminOp::Move {
            to: "target".parse().unwrap(),
            settings: Default::default(),
            check: false,
            ignore_missing: false,
        },
        &jwt,
    );
    order.signature = BASE64URL_NOPAD.encode(&admin.sign(&order.signed()).unwrap());
    let (status, _, value) =
        request(&f, "POST", &f.path("/admin-orders"), &jwt, &admin, &order, (order.id, None)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["state"], "pending");
    let get = f.path(&format!("/admin-orders/{}", order.id));
    let mut target = ants_proto::AdminOutcome::of(&order, ants_proto::OrderState::Underway, None, None);
    target.machine = "target".parse().unwrap();
    let target_rev = machines.put(&target.key(), serde_json::to_vec(&target).unwrap().into()).await.unwrap();
    let (status, headers, value) = f.signed("GET", &get, &jwt, &admin, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["machine"], "target");
    assert_eq!(value["state"], "underway");
    assert_eq!(headers["etag"], format!("\"{target_rev}\""));
    let (status, _, value) = f.signed("GET", &get, &other_jwt, &other, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["machine"], "target");

    let source = ants_proto::AdminOutcome::of(&order, ants_proto::OrderState::Underway, None, None);
    let source_rev = machines.put(&source.key(), serde_json::to_vec(&source).unwrap().into()).await.unwrap();
    for (jwt, key) in [(&jwt, &admin), (&other_jwt, &other), (&human_jwt, &human)] {
        let (status, headers, value) = f.signed("GET", &get, jwt, key, b"").await;
        assert_eq!(status, StatusCode::OK, "{value}");
        assert_eq!(value["machine"], "source");
        assert_eq!(value["state"], "underway");
        assert_eq!(headers["etag"], format!("\"{source_rev}\""));
    }

    target.state = ants_proto::OrderState::Applied;
    let later_target = machines.put(&target.key(), serde_json::to_vec(&target).unwrap().into()).await.unwrap();
    assert!(later_target > source_rev);
    let (status, headers, value) = f.signed("GET", &get, &other_jwt, &other, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["machine"], "source");
    assert_eq!(value["state"], "underway");
    assert_eq!(headers["etag"], format!("\"{source_rev}\""));

    let final_source = ants_proto::AdminOutcome::of(&order, ants_proto::OrderState::Applied, None, None);
    let final_rev = machines.put(&final_source.key(), serde_json::to_vec(&final_source).unwrap().into()).await.unwrap();
    assert!(final_rev > later_target);
    for (jwt, key) in [(&jwt, &admin), (&other_jwt, &other), (&human_jwt, &human)] {
        let (status, headers, value) = f.signed("GET", &get, jwt, key, b"").await;
        assert_eq!(status, StatusCode::OK, "{value}");
        assert_eq!(value["machine"], "source");
        assert_eq!(value["state"], "applied");
        assert_eq!(headers["etag"], format!("\"{final_rev}\""));
    }

    target.op = None;
    let mut source = final_source;
    source.op = None;
    let source_rev = machines.put(&source.key(), serde_json::to_vec(&source).unwrap().into()).await.unwrap();
    let target_rev = machines.put(&target.key(), serde_json::to_vec(&target).unwrap().into()).await.unwrap();
    assert!(target_rev > source_rev);
    let (status, headers, value) = f.signed("GET", &get, &other_jwt, &other, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["machine"], "source");
    assert_eq!(headers["etag"], format!("\"{source_rev}\""));
}

fn stream_open(stream: &mut state::Receiver) {
    assert!(matches!(stream.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));
}

async fn sse(
    f: &Fixture,
    key: &KeyPair,
    jwt: &str,
    scopes: &str,
    id: Uuid,
    cursor: Option<&str>,
) -> Response<hyper::body::Incoming> {
    let path = f.path(&format!("/events?stream={id}{}", scopes.replace(':', "%3A")));
    let mut request = signed("GET", &path, jwt, key, b"");
    if let Some(cursor) = cursor {
        request.headers_mut().insert("last-event-id", cursor.parse().unwrap());
    }
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(f.address).await.unwrap())).await.unwrap();
    tokio::spawn(conn);
    sender.send_request(request).await.unwrap()
}

async fn event(body: &mut hyper::body::Incoming) -> (Option<String>, String, Value) {
    let data = wire_frame(body).await.unwrap();
    let text = std::str::from_utf8(&data).unwrap();
    let id = text.lines().find_map(|line| line.strip_prefix("id: ")).map(str::to_owned);
    let name = text.lines().find_map(|line| line.strip_prefix("event: ")).unwrap().to_owned();
    let value = serde_json::from_str(text.lines().find_map(|line| line.strip_prefix("data: ")).unwrap()).unwrap();
    (id, name, value)
}

async fn wire_frame(body: &mut hyper::body::Incoming) -> Option<Bytes> {
    wire_frame_within(body, std::time::Duration::from_secs(8)).await
}

async fn wire_frame_within(body: &mut hyper::body::Incoming, limit: std::time::Duration) -> Option<Bytes> {
    let mut data = Vec::new();
    loop {
        let frame = tokio::time::timeout(limit, body.frame()).await.unwrap()?;
        let frame = frame.unwrap();
        if let Ok(bytes) = frame.into_data() {
            data.extend_from_slice(&bytes);
        }
        if data.ends_with(b"\n\n") {
            return Some(Bytes::from(data));
        }
    }
}

async fn initial_event(body: &mut hyper::body::Incoming) -> (Option<String>, String, Value) {
    initial_event_within(body, std::time::Duration::from_secs(8)).await
}

async fn initial_event_within(
    body: &mut hyper::body::Incoming,
    limit: std::time::Duration,
) -> (Option<String>, String, Value) {
    loop {
        let data = wire_frame_within(body, limit).await.unwrap();
        let text = std::str::from_utf8(&data).unwrap();
        if let Some(name) = text.lines().find_map(|line| line.strip_prefix("event: ")) {
            let id = text.lines().find_map(|line| line.strip_prefix("id: ")).map(str::to_owned);
            let value =
                serde_json::from_str(text.lines().find_map(|line| line.strip_prefix("data: ")).unwrap()).unwrap();
            return (id, name.to_owned(), value);
        }
    }
}

async fn home_http(
    address: std::net::SocketAddr,
    path: &str,
    jwt: &str,
    key: &KeyPair,
    cursor: Option<&str>,
) -> (hyper::Response<hyper::body::Incoming>, JoinHandle<Result<(), hyper::Error>>) {
    let mut request = signed("GET", path, jwt, key, b"");
    if let Some(cursor) = cursor {
        request.headers_mut().insert("last-event-id", cursor.parse().unwrap());
    }
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    (sender.send_request(request).await.unwrap(), connection)
}

fn home_value(value: &Value) -> api::Home {
    serde_json::from_value(value.clone()).unwrap()
}

fn home_grant(key: &KeyPair, jwt: &str, assistant: Option<&str>) -> AssistantGrant {
    signed_home_grant(&"alice".parse().unwrap(), assistant.map(|name| name.parse().unwrap()), jwt, key)
}

fn history_record(name: &str, id: Uuid, threads: &[String], text: String) -> Value {
    let alice = "alice".parse().unwrap();
    match name {
        "thread" => {
            let mut post = ants_proto::NotesPost::new(threads[0].parse().unwrap(), alice, text);
            post.id = id;
            serde_json::to_value(post).unwrap()
        }
        "channel" => {
            let mut post = ants_proto::ChannelPost::new("ops".parse().unwrap(), alice, text);
            post.id = id;
            post.thread_id = threads[1].parse().unwrap();
            serde_json::to_value(post).unwrap()
        }
        _ => {
            let mut message = ants_proto::Envelope::new("bob".parse().unwrap(), alice, text);
            message.id = id;
            message.thread_id = threads[2].parse().unwrap();
            serde_json::to_value(message).unwrap()
        }
    }
}

#[tokio::test]
async fn sse_snapshots_are_scoped_and_authenticated_across_reconnects() {
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let id = Uuid::new_v4();
    let mut response = sse(&f, &key, &jwt, "&scope=boards&scope=board:a", id, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.body_mut();
    let retry = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(retry.as_ref(), b"retry: 1000\n\n");
    let (id1, name, value) = event(body).await;
    assert_eq!((name.as_str(), value["scope"].as_str()), ("snapshot", Some("boards")));
    let cursor = id1.unwrap();
    assert!(!cursor.is_empty());
    let (id2, _, value) = event(body).await;
    assert_eq!(value["scope"], "board:a");
    assert!(id2.is_some());
    let principal = principal(&f, &key, &jwt);
    let decoded = f
        .service
        .state
        .cursor
        .decode_colony(&cursor, &f.service.state.server, &f.account.public_key(), &principal.cursor())
        .unwrap();
    assert_eq!(decoded.scopes.len(), 1);
    let mut response = sse(&f, &key, &jwt, "&scope=boards", id, Some(&cursor)).await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "{}",
        response.body_mut().collect().await.unwrap().to_bytes().escape_ascii()
    );
    let retry = response.body_mut().frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(retry.as_ref(), b"retry: 1000\n\n");
    let bad = KeyPair::new_user();
    let bad_jwt = f.jwt(&bad, "bob", "human");
    assert_eq!(
        sse(&f, &bad, &bad_jwt, "&scope=boards", Uuid::new_v4(), Some(&cursor)).await.status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        sse(&f, &key, &jwt, "&scope=boards&scope=boards", Uuid::new_v4(), None).await.status(),
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn sse_jetstream_replays_changes_and_resyncs_gaps_and_restore_epochs() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let boards = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::BOARDS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    boards.put("a", serde_json::to_vec(&json!({"id":"a","value":1})).unwrap().into()).await.unwrap();
    boards.put("b", serde_json::to_vec(&json!({"id":"b"})).unwrap().into()).await.unwrap();
    js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: ants_proto::TASKS_BUCKET.into(),
        history: 10,
        ..Default::default()
    })
    .await
    .unwrap();
    let _ = f.service.state.js.set(js);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let id = Uuid::new_v4();
    let mut response = sse(&f, &key, &jwt, "&scope=boards", id, None).await;
    let retry = response.body_mut().frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(retry.as_ref(), b"retry: 1000\n\n");
    let (cursor, _, snapshot) = event(response.body_mut()).await;
    assert_eq!(snapshot["watermark"], 2);
    assert_eq!(snapshot["entities"].as_array().unwrap().len(), 2);
    let cursor = cursor.unwrap();
    boards.put("a", serde_json::to_vec(&json!({"id":"a","value":2})).unwrap().into()).await.unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=boards", id, Some(&cursor)).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (cursor, name, value) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), value["key"].as_str(), value["rev"].as_u64()), ("change", Some("a"), Some(3)));
    assert!(cursor.is_some());
    let mut missing = f
        .service
        .state
        .cursor
        .decode_colony(
            &cursor.unwrap(),
            &f.service.state.server,
            &f.account.public_key(),
            &principal(&f, &key, &jwt).cursor(),
        )
        .unwrap();
    missing.scopes.get_mut("boards").unwrap().pos = 100;
    let cursor = f.service.state.cursor.colony(&missing).unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=boards", id, Some(&cursor)).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (cursor, name, value) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), value["reason"].as_str()), ("resync_required", Some("gap")));
    assert!(cursor.is_none());
    let (cursor, name, value) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), value["watermark"].as_u64()), ("snapshot", Some(3)));
    let cursor = cursor.unwrap();
    f.service.restore(&f.account.public_key()).unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=boards&scope=task:a-a", id, Some(&cursor)).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let mut scopes = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let (token, name, value) = event(response.body_mut()).await;
        assert!(token.is_none());
        assert_eq!((name.as_str(), value["reason"].as_str()), ("resync_required", Some("epoch")));
        assert!(scopes.insert(value["scope"].as_str().unwrap().to_owned()));
    }
    assert_eq!(scopes, ["boards".to_owned(), "task:a-a".to_owned()].into());
    let mut replacement = None;
    for _ in 0..2 {
        let (token, name, value) = event(response.body_mut()).await;
        assert_eq!(name, "snapshot");
        assert!(scopes.remove(value["scope"].as_str().unwrap()));
        replacement = Some(token.unwrap());
    }
    assert!(scopes.is_empty());
    let mut decoded = f
        .service
        .state
        .cursor
        .decode_colony(
            replacement.as_deref().unwrap(),
            &f.service.state.server,
            &f.account.public_key(),
            &principal(&f, &key, &jwt).cursor(),
        )
        .unwrap();
    assert_eq!(decoded.epoch, 1);
    decoded.scopes.remove("task:a-a");
    let replacement = f.service.state.cursor.colony(&decoded).unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=boards&scope=task:a-a", id, Some(&replacement)).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (replacement, name, value) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), value["scope"].as_str()), ("snapshot", Some("task:a-a")));
    let mut response = sse(&f, &key, &jwt, "&scope=boards&scope=task:a-a", id, Some(&replacement.unwrap())).await;
    response.body_mut().frame().await.unwrap().unwrap();
    assert!(tokio::time::timeout(std::time::Duration::from_millis(100), response.body_mut().frame()).await.is_err());
}

#[tokio::test]
async fn sse_stale_and_missing_cursor_positions_resync_only_the_affected_scope() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let _boards = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::BOARDS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let tasks = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::TASKS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    tasks.put("a.a", serde_json::to_vec(&json!({"id":"a-a"})).unwrap().into()).await.unwrap();
    tasks.put("a.b", serde_json::to_vec(&json!({"id":"a-b"})).unwrap().into()).await.unwrap();
    let _ = f.service.state.js.set(js.clone());
    tasks.put("a.fixture", serde_json::to_vec(&json!({"id":"a-fixture"})).unwrap().into()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let id = Uuid::new_v4();
    let mut response = sse(&f, &key, &jwt, "&scope=boards&scope=task:a-a", id, None).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (_, _, _) = event(response.body_mut()).await;
    let (cursor, _, _) = event(response.body_mut()).await;
    let cursor = cursor.unwrap();
    let mut decoded = f
        .service
        .state
        .cursor
        .decode_colony(&cursor, &f.service.state.server, &f.account.public_key(), &principal(&f, &key, &jwt).cursor())
        .unwrap();
    decoded.scopes.get_mut("task:a-a").unwrap().pos = 1;
    let cursor = f.service.state.cursor.colony(&decoded).unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=boards&scope=task:a-a", id, Some(&cursor)).await;
    response.body_mut().frame().await.unwrap().unwrap();
    assert!(tokio::time::timeout(std::time::Duration::from_millis(100), response.body_mut().frame()).await.is_err());
    let stream = js.get_stream("KV_ants_boards").await.unwrap();
    stream.purge().filter("$KV.ants_boards.a").await.unwrap();
    let task_stream = js.get_stream("KV_ants_tasks").await.unwrap();
    task_stream.purge().filter("$KV.ants_tasks.a.fixture").await.unwrap();
    task_stream.purge().filter("$KV.ants_tasks.a.a").await.unwrap();
    let mut decoded = f
        .service
        .state
        .cursor
        .decode_colony(&cursor, &f.service.state.server, &f.account.public_key(), &principal(&f, &key, &jwt).cursor())
        .unwrap();
    decoded.scopes.get_mut("task:a-a").unwrap().pos = 1;
    let cursor = f.service.state.cursor.colony(&decoded).unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=boards&scope=task:a-a", id, Some(&cursor)).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (_, name, value) = event(response.body_mut()).await;
    assert_eq!(
        (name.as_str(), value["scope"].as_str(), value["reason"].as_str()),
        ("resync_required", Some("task:a-a"), Some("gap"))
    );
    let (_, name, value) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), value["scope"].as_str()), ("snapshot", Some("task:a-a")));
    assert!(value["entities"].as_array().unwrap().is_empty());
    let reason = super::events::reason(
        Some(&js),
        super::events::Source::Kv(ants_proto::TASKS_BUCKET),
        &super::events::Head { incarnation: "generation".into(), pos: 2 },
        Some(&ants_proto::api::Position {
            pos: 2,
            source: ants_proto::api::CursorSource { kind: "js".into(), incarnation: "generation".into() },
        }),
        false,
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(reason, Some(ants_proto::api::ResyncReason::StaleCursor));
}

#[tokio::test]
async fn sse_revocation_closes_live_streams_and_sheds_the_oldest_of_sixteen() {
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let principal = principal(&f, &key, &jwt);
    let mut streams = Vec::new();
    for _ in 0..16 {
        streams.push(colony.stream(&principal, Uuid::new_v4(), false).unwrap());
    }
    let _ = colony.open_stream(&principal, Uuid::new_v4(), false).unwrap();
    assert!(streams[0].recv().await.unwrap().is_none());
    assert!(matches!(streams[1].try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));
    let mut response = sse(&f, &key, &jwt, "&scope=boards", Uuid::new_v4(), None).await;
    let retry = response.body_mut().frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(retry.as_ref(), b"retry: 1000\n\n");
    event(response.body_mut()).await;
    colony
        .revoke(DeviceRevocation {
            key: key.public_key(),
            revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
            ..Default::default()
        })
        .unwrap();
    let (cursor, name, value) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), value["reason"].as_str()), ("revoked", Some("revoked")));
    assert!(cursor.is_none());
    assert!(response.body_mut().frame().await.is_none());
}

#[tokio::test]
async fn task_sse_discards_queued_frames_on_revocation_and_refuses_malformed_scopes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    task_stores(&js).await;
    let _ = f.service.state.js.set(js.clone());
    let keeper = ants_daemon::tasks::keeper::Keeper::open(&js, None).await.unwrap();
    let _ = f.service.state.keeper.set(std::sync::Arc::new(keeper));
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    for scope in ["task:bogus", "board:INVALID", "queue:INVALID", "milestone:wrong"] {
        let encoded = scope.replace(':', "%3A");
        let path = f.path(&format!("/events?stream={}&scope={encoded}", Uuid::new_v4()));
        let (status, _, _) = f.signed("GET", &path, &jwt, &key, b"").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{scope}");
    }
    let mut response =
        sse(&f, &key, &jwt, "&scope=boards&scope=board:demo&scope=queue:alice", Uuid::new_v4(), None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(task_event(response.body_mut()).await.0, "retry");
    let mut scopes = std::collections::BTreeSet::new();
    for _ in 0..3 {
        let (frame, event) = task_frame(response.body_mut()).await;
        assert!(frame.starts_with("event: snapshot\n"), "{frame}");
        assert!(scopes.insert(event["scope"].as_str().unwrap().to_owned()));
    }
    assert_eq!(scopes, ["boards".to_owned(), "board:demo".to_owned(), "queue:alice".to_owned()].into());
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let principal = principal(&f, &key, &jwt);
    let stream = Uuid::new_v4();
    let (receiver, opened) = colony.open_stream(&principal, stream, false).unwrap();
    f.service
        .colony(&f.account.public_key())
        .unwrap()
        .revoke(DeviceRevocation {
            key: key.public_key(),
            revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
            ..Default::default()
        })
        .unwrap();
    let frame = tokio::time::timeout(std::time::Duration::from_secs(10), response.body_mut().frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap();
    assert!(text.starts_with("event: revoked\n"), "{text}");
    assert!(response.body_mut().frame().await.is_none());
    let (output, input) = tokio::sync::mpsc::unbounded_channel();
    let size = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    for frame in ["event: change\nqueued-one\n\n", "event: change\nqueued-two\n\n"] {
        size.fetch_add(frame.len(), std::sync::atomic::Ordering::Relaxed);
        output.send(frame.to_owned()).unwrap();
    }
    let mut queued = Box::pin(
        super::EventBody {
            input,
            size: size.clone(),
            drain: Arc::new(tokio::sync::Notify::new()),
            stop: f.service.stop.subscribe(),
            colony,
            principal,
            stream,
            opened,
            receiver,
        }
        .stream(),
    );
    let frame = queued.next().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(frame.as_ref(), b"event: revoked\ndata: {\"reason\":\"revoked\"}\n\n");
    assert!(queued.next().await.is_none());
    assert_eq!(size.load(std::sync::atomic::Ordering::Relaxed), 0);
}

#[tokio::test]
async fn sse_status_is_live_only_and_never_carries_a_cursor() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    let _ = f.service.state.js.set(js);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let mut response = sse(&f, &key, &jwt, "&scope=status", Uuid::new_v4(), None).await;
    let retry = response.body_mut().frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(retry.as_ref(), b"retry: 1000\n\n");
    let status = ants_proto::StatusEvent::new(
        "ant".parse().unwrap(),
        Uuid::now_v7().to_string().parse().unwrap(),
        ants_proto::StatusUpdate::Message { text: "working".into() },
    );
    client.publish(status.subject(), serde_json::to_vec(&status).unwrap().into()).await.unwrap();
    client.flush().await.unwrap();
    let (cursor, name, value) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), value["ant"].as_str()), ("status", Some("ant")));
    assert!(cursor.is_none());
}

#[tokio::test]
async fn sse_tombstones_board_tasks_and_thread_state_keys() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let tasks = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::TASKS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let threads = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::THREADS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = f.service.state.js.set(js);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let p = principal(&f, &key, &jwt);
    let row = |key: &str, payload: &[u8], op: &str| ants_client::requests::Stored {
        seq: 1,
        stored_at: Utc::now(),
        subject: ants_proto::subject::kv(ants_proto::TASKS_BUCKET, key),
        headers: vec![("KV-Operation".into(), op.into())],
        payload: payload.to_vec(),
    };
    let scope = ants_proto::api::Scope::new("board:a").unwrap();
    let tombstone =
        super::events::entity(&scope, super::events::Source::Kv(ants_proto::TASKS_BUCKET), &row("a.a", b"", "DEL"), &p)
            .unwrap();
    assert_eq!(
        (tombstone.kind, tombstone.key.as_str(), tombstone.body),
        (ants_proto::api::EntityKind::Task, "a-a", None)
    );
    assert!(
        super::events::entity(
            &scope,
            super::events::Source::Kv(ants_proto::TASKS_BUCKET),
            &row("ab.a", b"", "DEL"),
            &p
        )
        .is_none()
    );
    for key in ["marks.alice", "marks.alice.ant", "reminders.alice", "reminders.alice.ant"] {
        assert!(super::events::thread_state_for(key, "alice"), "{key}");
    }
    for key in ["marks.alice2", "marks.alice2.ant", "reminders.alice2", "reminders.alice2.ant", "done.alice.extra"] {
        assert!(!super::events::thread_state_for(key, "alice"), "{key}");
    }
    assert!(super::events::thread_state_for("done.alice", "bob"));
    let thread = Uuid::now_v7().to_string();
    assert!(super::events::thread_state_for(&format!("done.{thread}"), "alice"));
    assert!(super::events::thread_state_for(&format!("done.{thread}"), "bob"));
    let record = |id: &str| {
        let task = id.parse().unwrap();
        let event = ants_proto::TaskEvent {
            task,
            by: "alice".parse().unwrap(),
            at: Utc::now(),
            fence: None,
            request: None,
            change: ants_proto::TaskChange::Created { draft: ants_proto::TaskDraft::new("fixture", 2) },
        };
        let task = ants_proto::Task::apply(None, &event).unwrap();
        serde_json::to_vec(&ants_proto::TaskRecord { event, task }).unwrap()
    };
    tasks.put("a.a", record("a-a").into()).await.unwrap();
    tasks.put("ab.a", record("ab-a").into()).await.unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=board:a", Uuid::new_v4(), None).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (cursor, _, snapshot) = event(response.body_mut()).await;
    assert_eq!(snapshot["entities"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["entities"][0]["key"], "a-a");
    tasks.put("a.b", record("a-b").into()).await.unwrap();
    let (id, name, value) = event(response.body_mut()).await;
    assert!(id.is_some());
    assert_eq!((name.as_str(), value["key"].as_str()), ("change", Some("a-b")));
    let cursor = cursor.unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=board:a", Uuid::new_v4(), Some(&cursor)).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (_, name, value) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), value["key"].as_str()), ("change", Some("a-b")));
    threads.put("marks.alice", serde_json::to_vec(&json!({"pinned":{}})).unwrap().into()).await.unwrap();
    threads.put("marks.alice2", serde_json::to_vec(&json!({"pinned":{}})).unwrap().into()).await.unwrap();
    threads.put("reminders.alice", serde_json::to_vec(&json!({"reminders":{}})).unwrap().into()).await.unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=thread-states:alice", Uuid::new_v4(), None).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (_, _, value) = event(response.body_mut()).await;
    assert_eq!(value["entities"].as_array().unwrap().len(), 2);
    assert_eq!(value["entities"][0]["key"], "marks.alice");
    assert_eq!(value["entities"][1]["key"], "reminders.alice");
}

#[tokio::test]
async fn sse_real_tombstones_remove_snapshot_and_replay_and_live() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let boards = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::BOARDS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = f.service.state.js.set(js);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    boards.put("a", br#"{"id":"a"}"#.to_vec().into()).await.unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=boards", Uuid::new_v4(), None).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (cursor, _, snapshot) = event(response.body_mut()).await;
    assert_eq!(snapshot["entities"].as_array().unwrap().len(), 1);
    boards.delete("a").await.unwrap();
    let (_, name, change) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), change["op"].as_str(), change["key"].as_str()), ("change", Some("delete"), Some("a")));
    assert!(change.get("body").is_none());
    let mut response = sse(&f, &key, &jwt, "&scope=boards", Uuid::new_v4(), Some(&cursor.unwrap())).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (_, name, change) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), change["op"].as_str()), ("change", Some("delete")));
    assert!(change.get("body").is_none());
    let mut response = sse(&f, &key, &jwt, "&scope=boards", Uuid::new_v4(), None).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (_, _, snapshot) = event(response.body_mut()).await;
    assert!(snapshot["entities"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn sse_admin_outcomes_are_filtered_in_snapshot_replay_and_live() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let machines = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::MACHINES_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = f.service.state.js.set(js);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let machine = "m".parse().unwrap();
    let other = "m2".parse().unwrap();
    let ant = "ant".parse().unwrap();
    let held = ants_proto::held_orders_key(&machine);
    machines.put(held, br#"{}"#.to_vec().into()).await.unwrap();
    machines.put(ants_proto::admin_outcome_key(&other, &ant, &Uuid::new_v4()), br#"{}"#.to_vec().into()).await.unwrap();
    let one = ants_proto::admin_outcome_key(&machine, &ant, &Uuid::new_v4());
    machines.put(&one, br#"{}"#.to_vec().into()).await.unwrap();
    let mut response = sse(&f, &key, &jwt, "&scope=admin:m", Uuid::new_v4(), None).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (cursor, _, snapshot) = event(response.body_mut()).await;
    assert_eq!(snapshot["entities"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["entities"][0]["key"], one);
    let two = ants_proto::admin_outcome_key(&machine, &ant, &Uuid::new_v4());
    machines.put(&two, br#"{}"#.to_vec().into()).await.unwrap();
    let (_, name, change) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), change["key"].as_str()), ("change", Some(two.as_str())));
    let mut response = sse(&f, &key, &jwt, "&scope=admin:m", Uuid::new_v4(), Some(&cursor.unwrap())).await;
    response.body_mut().frame().await.unwrap().unwrap();
    let (_, name, change) = event(response.body_mut()).await;
    assert_eq!((name.as_str(), change["key"].as_str()), ("change", Some(two.as_str())));
}

async fn scope_gap(f: &Fixture, key: &KeyPair, jwt: &str, scope: &str, cursor: &str) {
    let principal = principal(f, key, jwt);
    let mut cursor = f
        .service
        .state
        .cursor
        .decode_colony(cursor, &f.service.state.server, &f.account.public_key(), &principal.cursor())
        .unwrap();
    cursor.scopes.get_mut(scope).unwrap().pos = u64::MAX;
    let cursor = f.service.state.cursor.colony(&cursor).unwrap();
    let mut resync = sse(f, key, jwt, &format!("&scope={scope}"), Uuid::new_v4(), Some(&cursor)).await;
    assert_eq!(resync.status(), StatusCode::OK, "{scope}");
    let (_, name, value) = initial_event(resync.body_mut()).await;
    assert_eq!((name.as_str(), value["reason"].as_str()), ("resync_required", Some("gap")));
    let (_, name, value) = event(resync.body_mut()).await;
    assert_eq!(name, "snapshot");
    assert!(value["entities"].as_array().unwrap().is_empty());
}

async fn scope_live_record(
    scope: &str,
    humans: &async_nats::jetstream::kv::Store,
    identities: &async_nats::jetstream::kv::Store,
    machines: &async_nats::jetstream::kv::Store,
    machine: &ants_proto::Machine,
    moves: &ants_proto::Moves,
) -> &'static str {
    match scope {
        "humans" => {
            let mut human = serde_json::to_value(ants_proto::HumanEntry::new("bob".parse().unwrap())).unwrap();
            human["secret"] = json!("not public");
            put(humans, "bob", &human).await;
            "bob"
        }
        "identities" => {
            let identity = ants_proto::AntIdentity::new("dev-b".parse().unwrap(), "seed".into(), Utc::now());
            put(identities, "dev-b", &identity).await;
            "dev-b"
        }
        _ => {
            put(machines, &ants_proto::moves_key(machine), moves).await;
            "m.moves"
        }
    }
}

#[tokio::test]
async fn sse_humans_identities_and_machine_moves_filter_snapshot_replay_live_and_resync() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let humans = js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let identities = js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    let machines = js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let _ = f.service.state.js.set(js);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let human = ants_proto::HumanEntry::new("alice".parse().unwrap());
    let identity = ants_proto::AntIdentity::new("dev-a".parse().unwrap(), "seed".into(), Utc::now());
    let mut raw = serde_json::to_value(&human).unwrap();
    raw["secret"] = json!("not public");
    put(&humans, "alice", &raw).await;
    put(&humans, "alice.assistant", &json!({"secret":"not public"})).await;
    put(&humans, "foreign", &human).await;
    put(&identities, "dev-a", &identity).await;
    put(&identities, "foreign", &identity).await;
    put(&identities, "_internal", &json!({"secret":"not public"})).await;
    let machine: ants_proto::Machine = "m".parse().unwrap();
    let other: ants_proto::Machine = "m2".parse().unwrap();
    let order = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        machine.clone(),
        "dev-a".parse().unwrap(),
        ants_proto::AdminOp::Move {
            to: other.clone(),
            settings: Default::default(),
            check: false,
            ignore_missing: false,
        },
        &jwt,
    );
    let moves = ants_proto::Moves { moves: vec![ants_proto::MoveRecord::new(order, machine.clone())] };
    put(&machines, &ants_proto::moves_key(&machine), &moves).await;
    put(&machines, &ants_proto::moves_key(&other), &moves).await;
    for (scope, kind, record) in
        [("humans", "human", "alice"), ("identities", "identity", "dev-a"), ("admin:m", "moves", "m.moves")]
    {
        let key = KeyPair::new_user();
        let jwt = f.jwt(&key, "alice", "human");
        let mut response = sse(&f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), None).await;
        assert_eq!(response.status(), StatusCode::OK, "{scope}");
        let (cursor, _, snapshot) = initial_event(response.body_mut()).await;
        assert_eq!(snapshot["entities"].as_array().unwrap().len(), 1, "{scope}: {snapshot}");
        assert_eq!(snapshot["entities"][0]["key"], record);
        assert_eq!(snapshot["entities"][0]["kind"], kind);
        assert!(snapshot["entities"][0]["body"].get("secret").is_none());
        match scope {
            "humans" => put(&humans, "alice.confirmed", &json!({"secret":"still not public"})).await,
            "identities" => put(&identities, "_another", &json!({"secret":"still not public"})).await,
            _ => put(&machines, &ants_proto::moves_key(&"m3".parse().unwrap()), &json!({"moves":[]})).await,
        }
        match scope {
            "humans" => {
                humans.delete("alice").await.unwrap();
            }
            "identities" => {
                identities.delete("dev-a").await.unwrap();
            }
            _ => {
                machines.delete(ants_proto::moves_key(&machine)).await.unwrap();
            }
        }
        let (_, name, change) = event(response.body_mut()).await;
        assert_eq!(name, "change");
        assert_eq!(change["key"], record);
        assert_eq!(change["op"], "delete");
        assert!(change.get("body").is_none());
        let mut replay = sse(&f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), Some(&cursor.unwrap())).await;
        assert_eq!(replay.status(), StatusCode::OK, "{scope}");
        let (_, name, change) = initial_event(replay.body_mut()).await;
        assert_eq!(name, "change");
        assert_eq!(change["key"], record);
        assert_eq!(change["op"], "delete");
        let mut fresh = sse(&f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), None).await;
        assert_eq!(fresh.status(), StatusCode::OK, "{scope}");
        let (fresh_cursor, _, snapshot) = initial_event(fresh.body_mut()).await;
        assert!(snapshot["entities"].as_array().unwrap().is_empty());
        scope_gap(&f, &key, &jwt, scope, &fresh_cursor.unwrap()).await;
        let new_record = scope_live_record(scope, &humans, &identities, &machines, &machine, &moves).await;
        let (_, name, value) = event(fresh.body_mut()).await;
        assert_eq!(
            (name.as_str(), value["op"].as_str(), value["key"].as_str()),
            ("change", Some("put"), Some(new_record))
        );
        assert!(value["body"].get("secret").is_none());
    }
}

#[tokio::test]
async fn sse_idle_and_busy_streams_expire_and_resume_with_fresh_authentication() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: ants_proto::BOARDS_BUCKET.into(),
        history: 10,
        ..Default::default()
    })
    .await
    .unwrap();
    let _ = f.service.state.js.set(js);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let p = principal(&f, &key, &jwt);
    let id = Uuid::new_v4();
    let mut idle = sse(&f, &key, &jwt, "&scope=boards", id, None).await;
    let (cursor, _, _) = initial_event(idle.body_mut()).await;
    let mut busy = sse(&f, &key, &jwt, "&scope=boards&scope=status", Uuid::new_v4(), None).await;
    initial_event(busy.body_mut()).await;
    let status = ants_proto::StatusEvent::new(
        "ant".parse().unwrap(),
        Uuid::now_v7().to_string().parse().unwrap(),
        ants_proto::StatusUpdate::Message { text: "working".into() },
    );
    client.publish(status.subject(), serde_json::to_vec(&status).unwrap().into()).await.unwrap();
    client.flush().await.unwrap();
    let (_, name, _) = event(busy.body_mut()).await;
    assert_eq!(name, "status");
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    assert_eq!(colony.stream_count(&p), 2);
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(3600)).await;
    tokio::time::resume();
    assert!(idle.body_mut().frame().await.is_none());
    assert!(busy.body_mut().frame().await.is_none());
    assert_eq!(colony.stream_count(&p), 0);
    let mut resumed = sse(&f, &key, &jwt, "&scope=boards", id, Some(&cursor.unwrap())).await;
    assert_eq!(resumed.status(), StatusCode::OK);
    resumed.body_mut().frame().await.unwrap().unwrap();
    assert_eq!(colony.stream_count(&p), 1);
}

#[tokio::test]
async fn sse_large_snapshots_drain_for_prompt_readers_and_shed_stalled_readers() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let boards = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::BOARDS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = f.service.state.js.set(js);
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    for i in 0..600 {
        boards
            .put(format!("b{i:03}"), serde_json::to_vec(&json!({"id":i,"data":"x".repeat(12_000)})).unwrap().into())
            .await
            .unwrap();
    }
    let stalled_id = Uuid::new_v4();
    let mut stalled = sse(&f, &key, &jwt, "&scope=boards", stalled_id, None).await;
    let mut prompt = sse(&f, &key, &jwt, "&scope=boards", Uuid::new_v4(), None).await;
    prompt.body_mut().frame().await.unwrap().unwrap();
    let mut parts = 0;
    let mut bytes = 0;
    loop {
        let data = wire_frame(prompt.body_mut()).await.unwrap();
        bytes += data.len();
        let text = std::str::from_utf8(&data).unwrap();
        let value: Value =
            serde_json::from_str(text.lines().find_map(|line| line.strip_prefix("data: ")).unwrap()).unwrap();
        assert_eq!(value["scope"], "boards");
        assert_ne!(value["reason"], "slow_consumer");
        parts += 1;
        if value["last"] == true {
            assert!(text.lines().any(|line| line.starts_with("id: ")));
            break;
        }
    }
    assert!(parts > 1);
    assert!(bytes > 1 << 20);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let p = principal(&f, &key, &jwt);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut ticks = tokio::time::interval(std::time::Duration::from_millis(20));
        while f.service.state.metrics.slow_count() == 0 {
            ticks.tick().await;
        }
    })
    .await
    .unwrap();
    assert!(colony.has_stream(&p, stalled_id));
    stalled.body_mut().frame().await.unwrap().unwrap();
    let mut saw_slow = false;
    while let Some(data) = wire_frame(stalled.body_mut()).await {
        let text = std::str::from_utf8(&data).unwrap();
        if text.contains("slow_consumer") {
            saw_slow = true;
        }
    }
    assert!(saw_slow);
    assert!(!colony.has_stream(&p, stalled_id));
}

#[tokio::test]
async fn sse_message_history_uses_real_colony_boundaries_and_never_widens_scope() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: ants_proto::STREAM_SUBJECTS.iter().map(|v| (*v).into()).collect(),
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let _ = f.service.state.js.set(js.clone());
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let thread = Uuid::new_v4().to_string();
    let channel_thread = Uuid::new_v4().to_string();
    let inbox_thread = Uuid::new_v4().to_string();
    let channel = "ops";
    let alice = "alice".parse().unwrap();
    let bob = "bob".parse().unwrap();
    let carol: ants_proto::UserId = "carol".parse().unwrap();
    let threads = [thread.clone(), channel_thread.clone(), inbox_thread.clone()];
    let mut ids = Vec::new();
    let mut oldest = Vec::new();
    for (name, subject) in [
        ("thread", ants_proto::subject::notes(&thread.parse().unwrap(), &alice)),
        ("channel", ants_proto::subject::chan(&channel.parse().unwrap(), &alice)),
        ("inbox", ants_proto::subject::inbox(&alice, &bob)),
    ] {
        let mut set = Vec::new();
        for index in 0..102 {
            let id = Uuid::new_v4();
            let text = if index == 2 { "x".repeat(270_000) } else { "ok".into() };
            let value = history_record(name, id, &threads, text);
            js.publish(subject.clone(), serde_json::to_vec(&value).unwrap().into()).await.unwrap().await.unwrap();
            set.push(id);
        }
        oldest.push(set[2]);
        ids.push(set);
    }
    let excluded = Uuid::new_v4();
    let mut other = ants_proto::Envelope::new(carol.clone(), bob.clone(), "private");
    other.id = excluded;
    other.thread_id = Uuid::new_v4().to_string().parse().unwrap();
    js.publish(ants_proto::subject::inbox(&bob, &carol), serde_json::to_vec(&other).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    for (index, (suffix, expected)) in
        [("messages", None), ("thread", Some(thread.as_str())), ("channel", Some(channel)), ("inbox", Some("alice"))]
            .into_iter()
            .enumerate()
    {
        let scope = expected.map_or_else(|| suffix.to_owned(), |name| format!("{suffix}:{name}"));
        let mut response = sse(&f, &key, &jwt, &format!("&scope={scope}"), Uuid::new_v4(), None).await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "{scope}: {}",
            response.body_mut().collect().await.unwrap().to_bytes().escape_ascii()
        );
        let (_, name, snapshot) = initial_event(response.body_mut()).await;
        assert_eq!(name, "snapshot", "{scope}");
        let entities = snapshot["entities"].as_array().unwrap();
        assert_eq!(entities.iter().any(|entity| entity["key"] == excluded.to_string()), index == 0, "{scope}");
        let history = snapshot["history"].as_str().unwrap();
        assert!(history.starts_with(&format!("/v1/colonies/{}/", f.account.public_key())));
        assert!(!history.contains("{c}"));
        if index == 0 {
            assert!(history.contains("/messages?before="));
            assert_eq!(entities.len(), 100);
        } else {
            assert_eq!(entities.len(), 100);
            assert_eq!(entities[0]["key"], oldest[index - 1].to_string());
            assert!(entities[0].get("body").is_none());
            let path = format!("{history}&limit=1");
            let (status, _, page) = f.signed("GET", &path, &jwt, &key, b"").await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(page["items"].as_array().unwrap().len(), 1, "{scope}: {page}");
            assert_eq!(page["items"][0]["id"], ids[index - 1][1].to_string());
            assert!(page["next_cursor"].is_string());
            let typed: ants_proto::api::Page<ants_proto::api::SequencedMessage> = serde_json::from_value(page).unwrap();
            assert!(typed.items[0].seq > 0);
            assert_eq!(typed.next_cursor, Some(ids[index - 1][1].to_string()));
            match (index, &typed.items[0].message) {
                (1, ants_proto::api::Message::Notes(_)) => {}
                (2, ants_proto::api::Message::Channel(_)) => {}
                (3, ants_proto::api::Message::Envelope(_)) => {}
                _ => panic!("wrong message variant for {scope}"),
            }
        }
    }
}

#[tokio::test]
async fn sse_message_roles_filter_snapshot_replay_live_and_history() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: ants_proto::STREAM_SUBJECTS.iter().map(|v| (*v).into()).collect(),
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let _ = f.service.state.js.set(js.clone());
    let ant: ants_proto::UserId = "dev-a".parse().unwrap();
    let bob: ants_proto::UserId = "bob".parse().unwrap();
    let carol: ants_proto::UserId = "carol".parse().unwrap();
    let thread: ants_proto::ThreadId = Uuid::new_v4().to_string().parse().unwrap();
    let mut private = ants_proto::Envelope::new(carol.clone(), bob.clone(), "private");
    private.thread_id = thread.clone();
    let mut own = ants_proto::Envelope::new(bob.clone(), ant.clone(), "own");
    own.thread_id = thread.clone();
    let mut sent = ants_proto::Envelope::new(ant.clone(), carol.clone(), "sent");
    sent.thread_id = thread.clone();
    let notes = ants_proto::NotesPost::new(thread.clone(), bob.clone(), "notes");
    let mut channel = ants_proto::ChannelPost::new("ops".parse().unwrap(), bob.clone(), "channel");
    channel.thread_id = thread.clone();
    let approval = ants_proto::ApprovalRequest::new(
        ant.clone(),
        thread.clone(),
        ants_proto::ToolCall { kind: "execute".into(), title: "tool".into(), ..Default::default() },
        vec![],
        std::time::Duration::from_secs(60),
    );
    let other_approval = ants_proto::ApprovalRequest { id: Uuid::new_v4(), ant: bob.clone(), ..approval.clone() };
    let decision = ants_proto::ApprovalDecision::new(approval.id, ant.clone(), ants_proto::Verdict::AllowOnce);
    let dead = ants_proto::DeadLetter::of_payload(ant.clone(), ants_proto::LogSeq::of_stream(1), 1, "bad", b"bad");
    let timeline = ants_proto::Timeline::new(ant.clone(), thread.clone(), own.id, Vec::new(), 0);
    let admin = ants_proto::AdminOrder {
        id: Uuid::new_v4(),
        admin: bob.clone(),
        on_behalf_of: None,
        machine: "m".parse().unwrap(),
        ant: ant.clone(),
        op: ants_proto::AdminOp::Pause,
        sent_at: Utc::now(),
        credentials: "jwt".into(),
        signature: "signature".into(),
    };
    for (subject, value) in [
        (private.subject(), serde_json::to_value(&private).unwrap()),
        (own.subject(), serde_json::to_value(&own).unwrap()),
        (sent.subject(), serde_json::to_value(&sent).unwrap()),
        (notes.subject(), serde_json::to_value(&notes).unwrap()),
        (channel.subject(), serde_json::to_value(&channel).unwrap()),
        (approval.subject(), serde_json::to_value(&approval).unwrap()),
        (other_approval.subject(), serde_json::to_value(&other_approval).unwrap()),
        (decision.subject(), serde_json::to_value(&decision).unwrap()),
        (ants_proto::subject::dead(&ant), serde_json::to_value(&dead).unwrap()),
        (timeline.subject(), serde_json::to_value(&timeline).unwrap()),
        (ants_proto::subject::admin_order(&admin.machine, &admin.ant), serde_json::to_value(&admin).unwrap()),
    ] {
        js.publish(subject, serde_json::to_vec(&value).unwrap().into()).await.unwrap().await.unwrap();
    }
    let human_key = KeyPair::new_user();
    let human = f.jwt(&human_key, "alice", "human");
    let ant_key = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant_key, "dev-a", "ant");
    let ids = RoleIds {
        private: private.id,
        own: own.id,
        sent: sent.id,
        notes: notes.id,
        channel: channel.id,
        approval: approval.id,
        other_approval: other_approval.id,
        admin: admin.id,
        thread,
    };
    for (key, jwt, broad) in [(&human_key, &human, true), (&ant_key, &ant_jwt, false)] {
        assert_message_role(&f, key, jwt, broad, &ids).await;
    }
    let mut human_stream = sse(&f, &human_key, &human, "&scope=messages", Uuid::new_v4(), None).await;
    let (human_cursor, _, _) = initial_event(human_stream.body_mut()).await;
    let mut ant_stream = sse(&f, &ant_key, &ant_jwt, "&scope=messages", Uuid::new_v4(), None).await;
    let (ant_cursor, _, _) = initial_event(ant_stream.body_mut()).await;
    let private = ants_proto::Envelope::new(carol.clone(), bob.clone(), "live private");
    let sentinel = ants_proto::Envelope::new(bob.clone(), ant.clone(), "live own");
    for message in [&private, &sentinel] {
        js.publish(message.subject(), serde_json::to_vec(message).unwrap().into()).await.unwrap().await.unwrap();
    }
    for (stream, broad) in [(&mut human_stream, true), (&mut ant_stream, false)] {
        assert_message_delivery(stream.body_mut(), private.id, sentinel.id, broad).await;
    }
    for (key, jwt, cursor, broad) in [(&human_key, &human, human_cursor, true), (&ant_key, &ant_jwt, ant_cursor, false)]
    {
        let mut response = sse(&f, key, jwt, "&scope=messages", Uuid::new_v4(), cursor.as_deref()).await;
        assert_message_delivery(response.body_mut(), private.id, sentinel.id, broad).await;
    }
}

async fn assert_message_delivery(body: &mut hyper::body::Incoming, private: Uuid, sentinel: Uuid, broad: bool) {
    let mut saw_private = false;
    loop {
        let (_, name, change) = initial_event(body).await;
        assert_eq!(name, "change");
        if change["key"] == private.to_string() {
            saw_private = true;
        }
        if change["key"] == sentinel.to_string() {
            break;
        }
    }
    assert_eq!(saw_private, broad);
}

struct RoleIds {
    private: Uuid,
    own: Uuid,
    sent: Uuid,
    notes: Uuid,
    channel: Uuid,
    approval: Uuid,
    other_approval: Uuid,
    admin: Uuid,
    thread: ants_proto::ThreadId,
}

async fn assert_message_role(f: &Fixture, key: &KeyPair, jwt: &str, broad: bool, ids: &RoleIds) {
    let mut response = sse(f, key, jwt, "&scope=messages", Uuid::new_v4(), None).await;
    let (_, _, snapshot) = initial_event(response.body_mut()).await;
    let entities = snapshot["entities"].as_array().unwrap();
    for (key, expected) in [
        (ids.private, broad),
        (ids.own, true),
        (ids.sent, true),
        (ids.notes, true),
        (ids.channel, true),
        (ids.approval, true),
        (ids.other_approval, broad),
        (ids.admin, broad),
    ] {
        assert_eq!(entities.iter().any(|entity| entity["key"] == key.to_string()), expected, "{key}: {entities:?}");
    }
    assert!(entities.iter().any(|entity| entity["body"]["log_seq"] == 1));
    assert!(entities.iter().any(|entity| entity["body"]["message"] == ids.own.to_string()));
    assert!(entities.iter().any(|entity| entity["body"]["request_id"] == ids.approval.to_string()));
    let (status, _, page) = f.signed("GET", &f.path("/messages"), jwt, key, b"").await;
    assert_eq!(status, StatusCode::OK);
    let page: ants_proto::api::Page<ants_proto::api::SequencedMessage> = serde_json::from_value(page).unwrap();
    assert!(page.items.iter().all(|item| item.seq > 0));
    assert_eq!(
        page.items
            .iter()
            .any(|item| matches!(&item.message, ants_proto::api::Message::Envelope(e) if e.id == ids.private)),
        broad
    );
    assert!(
        page.items.iter().any(|item| matches!(&item.message, ants_proto::api::Message::Notes(p) if p.id == ids.notes))
    );
    assert!(
        page.items
            .iter()
            .any(|item| matches!(&item.message, ants_proto::api::Message::Channel(p) if p.id == ids.channel))
    );
    assert!(page.items.iter().any(|item| matches!(&item.message, ants_proto::api::Message::ApprovalRequest(_))));
    assert!(page.items.iter().any(|item| matches!(&item.message, ants_proto::api::Message::ApprovalDecision(_))));
    assert!(page.items.iter().any(|item| matches!(&item.message, ants_proto::api::Message::Dead(_))));
    assert!(page.items.iter().any(|item| matches!(&item.message, ants_proto::api::Message::Timeline(_))));
    assert_eq!(page.items.iter().any(|item| matches!(&item.message, ants_proto::api::Message::Admin(_))), broad);
    let mut thread = sse(f, key, jwt, &format!("&scope=thread:{}", ids.thread), Uuid::new_v4(), None).await;
    let (_, _, snapshot) = initial_event(thread.body_mut()).await;
    assert_eq!(snapshot["entities"].as_array().unwrap().iter().any(|e| e["key"] == ids.private.to_string()), broad);
    assert!(
        snapshot["entities"].as_array().unwrap().iter().any(|e| e["body"]["request_id"] == ids.approval.to_string())
    );
    let (status, _, history) =
        f.signed("GET", &f.path(&format!("/threads/{}/messages", ids.thread)), jwt, key, b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(history["items"].as_array().unwrap().iter().any(|e| e["id"] == ids.private.to_string()), broad);
}

#[tokio::test]
async fn sse_source_termination_closes_the_connection_and_reconnect_recovers() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: ants_proto::STREAM_SUBJECTS.iter().map(|v| (*v).into()).collect(),
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let boards = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::BOARDS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = f.service.state.js.set(js.clone());
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let stream = Uuid::new_v4();
    let mut response = sse(&f, &key, &jwt, "&scope=messages&scope=boards", stream, None).await;
    let (mut cursor, _, _) = initial_event(response.body_mut()).await;
    let (last, _, _) = initial_event(response.body_mut()).await;
    cursor = last.or(cursor);
    let reply =
        ants_daemon::bus::relayed::request(&client, "$JS.API.CONSUMER.LIST.KV_ants_boards", "{}".into()).await.unwrap();
    let list: Value = serde_json::from_slice(&reply.payload).unwrap();
    let name = list["consumers"].as_array().unwrap().iter().find_map(|item| item["name"].as_str()).unwrap();
    let stream_info = js.get_stream("KV_ants_boards").await.unwrap();
    stream_info.delete_consumer(name).await.unwrap();
    let closed = tokio::time::timeout(std::time::Duration::from_secs(8), async {
        loop {
            match response.body_mut().frame().await {
                None => break,
                Some(Ok(_)) => {}
                Some(Err(_)) => break,
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "other source kept a dead connection open");
    let message = ants_proto::Envelope::new("alice".parse().unwrap(), "bob".parse().unwrap(), "after closure");
    js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    let mut resumed = sse(&f, &key, &jwt, "&scope=messages&scope=boards", Uuid::new_v4(), cursor.as_deref()).await;
    let (id, name, change) = initial_event(resumed.body_mut()).await;
    assert_eq!((name.as_str(), change["key"].as_str()), ("change", Some(message.id.to_string().as_str())));
    assert!(id.is_some());
    boards.put("b", serde_json::to_vec(&json!({"id":"b"})).unwrap().into()).await.unwrap();
    let (_, name, change) = initial_event(resumed.body_mut()).await;
    assert_eq!((name.as_str(), change["scope"].as_str()), ("change", Some("boards")));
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
    retry.headers_mut().insert("idempotency-key", id.clone());
    assert_eq!(f.call(retry).await.2["epoch"], 1);
    let other = KeyPair::new_user();
    let other_jwt = f.jwt(&other, "server", "server");
    let mut different_signer = signed("POST", &path, &other_jwt, &other, &body);
    different_signer.headers_mut().insert("idempotency-key", id);
    assert_eq!(f.call(different_signer).await.2["code"], "idempotency_conflict");
}

#[tokio::test]
async fn dropping_a_replaced_receiver_unregisters_only_its_own_stream() {
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/session");
    let request = signed("GET", &path, &jwt, &key, b"");
    let principal =
        Principal::verify(&jwt, &f.account.public_key(), request.headers(), "GET", &path, b"", Utc::now()).unwrap();
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let stream = Uuid::new_v4();
    let mut old = colony.stream(&principal, stream, false).unwrap();
    let mut replacement = colony.stream(&principal, stream, false).unwrap();
    assert!(old.try_recv().unwrap().is_none());
    assert_eq!(colony.stream_count(&principal), 1);
    drop(old);
    assert_eq!(colony.stream_count(&principal), 1);
    let different = colony.stream(&principal, Uuid::new_v4(), false).unwrap();
    assert_eq!(colony.stream_count(&principal), 2);
    drop(different);
    assert_eq!(colony.stream_count(&principal), 1);
    colony
        .revoke(DeviceRevocation {
            key: key.public_key(),
            revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
            ..Default::default()
        })
        .unwrap();
    assert!(replacement.try_recv().unwrap().unwrap().starts_with("event: revoked"));
    assert_eq!(colony.stream_count(&principal), 0);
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
async fn slow_http_streams_receive_terminal_revocation_and_eof_even_after_lag() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    f.service = service;
    f.address = address;
    let (forge, server, target) = (KeyPair::new_user(), KeyPair::new_user(), KeyPair::new_user());
    let (forge_jwt, server_jwt, target_jwt) =
        (f.jwt(&forge, "anthub", "forge"), f.jwt(&server, "server", "server"), f.jwt(&target, "alice", "human"));
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let open = |key: &KeyPair, jwt: &str, scope: &str| {
        let path = format!("{}?stream={}&scope={scope}", f.path("/events"), Uuid::new_v4());
        signed("GET", &path, jwt, key, b"")
    };
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(f.address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let mut response = sender.send_request(open(&forge, &forge_jwt, "revocations")).await.unwrap();
    let (mut target_sender, target_conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(f.address).await.unwrap())).await.unwrap();
    let target_connection = tokio::spawn(target_conn);
    let mut target_response = target_sender.send_request(open(&target, &target_jwt, "home%3Aalice")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(target_response.status(), StatusCode::OK);
    let retry = response.body_mut().frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(retry, "retry: 1000\n\n");
    assert_eq!(initial_event(response.body_mut()).await.1, "snapshot");
    let retry = target_response.body_mut().frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(retry, "retry: 1000\n\n");
    let snapshot = tokio::time::timeout(Duration::from_secs(2), target_response.body_mut().frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(std::str::from_utf8(&snapshot.into_data().unwrap()).unwrap().starts_with("event: snapshot"));
    let report = |key: String| DeviceRevocation { key, revoked_at: 1, ..Default::default() };
    for _ in 0..40 {
        colony.revoke(report(KeyPair::new_user().public_key())).unwrap();
    }
    let revocation =
        DeviceRevocation { revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(), ..report(target.public_key()) };
    colony.revoke(revocation.clone()).unwrap();
    let body = serde_json::to_vec(&revocation).unwrap();
    assert_eq!(f.signed("POST", &f.path("/revocations"), &server_jwt, &server, &body).await.0, StatusCode::OK);
    loop {
        let data = wire_frame(target_response.body_mut()).await.unwrap();
        if data == "event: revoked\ndata: {\"reason\":\"revoked\"}\n\n" {
            break;
        }
        assert!(std::str::from_utf8(&data).unwrap().starts_with("event: change"));
    }
    assert!(tokio::time::timeout(Duration::from_secs(2), target_response.body_mut().frame()).await.unwrap().is_none());
    let mut saw_resync = false;
    while let Some(data) = wire_frame(response.body_mut()).await {
        let text = std::str::from_utf8(&data).unwrap();
        assert!(!saw_resync, "frames followed slow_consumer");
        if text.starts_with("event: resync_required\n") {
            let event: Value =
                serde_json::from_str(text.lines().find_map(|line| line.strip_prefix("data: ")).unwrap()).unwrap();
            assert_eq!(event["scope"], "revocations");
            assert_eq!(event["reason"], "slow_consumer");
            saw_resync = true;
        } else {
            assert!(text.starts_with("event: change\n"), "{text}");
        }
    }
    assert!(saw_resync);
    let mut reconnected = sse(&f, &forge, &forge_jwt, "&scope=revocations", Uuid::new_v4(), None).await;
    assert_eq!(reconnected.status(), StatusCode::OK);
    let retry = wire_frame(reconnected.body_mut()).await.unwrap();
    assert_eq!(retry, "retry: 1000\n\n");
    let (_, event, value) = initial_event(reconnected.body_mut()).await;
    assert_eq!(event, "snapshot");
    assert_eq!(value["scope"], "revocations");
    assert!(value["entities"].as_array().unwrap().iter().any(|entity| entity["key"] == revocation.key));
    assert_eq!(f.signed("GET", &f.path("/session"), &target_jwt, &target, b"").await.2["code"], "revoked");
    assert_eq!(
        f.signed(
            "GET",
            &format!("{}?stream={}&scope=home%3Aalice", f.path("/events"), Uuid::new_v4()),
            &target_jwt,
            &target,
            b""
        )
        .await
        .2["code"],
        "revoked"
    );
    connection.abort();
    target_connection.abort();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn a_slow_revocation_feed_receives_its_own_terminal_event() {
    let f = Fixture::new().await;
    let (forge, server) = (KeyPair::new_user(), KeyPair::new_user());
    let (forge_jwt, server_jwt) = (f.jwt(&forge, "anthub", "forge"), f.jwt(&server, "server", "server"));
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let path = format!("{}?stream={}&scope=revocations", f.path("/events"), Uuid::new_v4());
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(f.address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let mut response = sender.send_request(signed("GET", &path, &forge_jwt, &forge, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(wire_frame(response.body_mut()).await.unwrap(), "retry: 1000\n\n");
    let (_, event, snapshot) = initial_event(response.body_mut()).await;
    assert_eq!(event, "snapshot");
    assert_eq!(snapshot["scope"], "revocations");
    let local_principal = principal(&f, &forge, &forge_jwt);
    let mut local = colony.stream(&local_principal, Uuid::new_v4(), true).unwrap();
    for _ in 0..40 {
        colony
            .revoke(DeviceRevocation { key: KeyPair::new_user().public_key(), revoked_at: 1, ..Default::default() })
            .unwrap();
    }
    let resync = local.try_recv().unwrap().unwrap();
    assert!(resync.starts_with("event: resync_required\n"));
    assert!(resync.contains("\"reason\":\"slow_consumer\""));
    let revocation = DeviceRevocation {
        key: forge.public_key(),
        revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
        ..Default::default()
    };
    // The producer must not see the queued slow-consumer notice before its own revocation.
    colony.revoke(revocation.clone()).unwrap();
    let body = serde_json::to_vec(&revocation).unwrap();
    assert_eq!(f.signed("POST", &f.path("/revocations"), &server_jwt, &server, &body).await.0, StatusCode::OK);
    assert_eq!(local.try_recv().unwrap().unwrap(), "event: revoked\ndata: {\"reason\":\"revoked\"}\n\n");
    assert!(local.try_recv().unwrap().is_none());
    let mut saw_terminal = false;
    let mut frames = Vec::new();
    while let Some(frame) = wire_frame(response.body_mut()).await {
        assert!(!saw_terminal, "frames followed revoked");
        let text = std::str::from_utf8(&frame).unwrap();
        frames.push(text.lines().filter(|line| line.starts_with("event:")).collect::<Vec<_>>().join(","));
        if frame == "event: revoked\ndata: {\"reason\":\"revoked\"}\n\n" {
            saw_terminal = true;
        }
    }
    assert!(saw_terminal, "revocation feed ended without its terminal event: {frames:?}");
    connection.abort();
}

#[tokio::test]
async fn revocation_http_post_closes_its_open_sse_feed_with_terminal_and_eof() {
    let f = Fixture::new().await;
    let (forge, server) = (KeyPair::new_user(), KeyPair::new_user());
    let (forge_jwt, server_jwt) = (f.jwt(&forge, "anthub", "forge"), f.jwt(&server, "server", "server"));
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let stream = Uuid::new_v4();
    let mut response = sse(&f, &forge, &forge_jwt, "&scope=revocations", stream, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(wire_frame(response.body_mut()).await.unwrap(), "retry: 1000\n\n");
    let (_, event, snapshot) = initial_event(response.body_mut()).await;
    assert_eq!(event, "snapshot");
    assert_eq!(snapshot["scope"], "revocations");
    assert!(snapshot["entities"].as_array().unwrap().is_empty());
    assert!(colony.has_stream(&principal(&f, &forge, &forge_jwt), stream));

    let report = DeviceRevocation {
        key: forge.public_key(),
        revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
        ..Default::default()
    };
    let (status, _, value) =
        f.signed("POST", &f.path("/revocations"), &server_jwt, &server, &serde_json::to_vec(&report).unwrap()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["key"], report.key);
    assert_eq!(value["epoch"], 1);
    assert_eq!(colony.epoch(), 1);
    assert_eq!(wire_frame(response.body_mut()).await.unwrap(), "event: revoked\ndata: {\"reason\":\"revoked\"}\n\n");
    assert!(wire_frame(response.body_mut()).await.is_none());
    assert!(!colony.has_stream(&principal(&f, &forge, &forge_jwt), stream));
}

#[tokio::test]
async fn revocation_sse_terminal_can_span_http_data_frames() {
    let (client, server) = tokio::io::duplex(1024);
    let server = tokio::spawn(async move {
        let service = hyper::service::service_fn(|_| async {
            let chunks = ["event: revoked\n", "data: {\"reason\":\"revoked\"}\n\n"];
            let body = Body::new(http_body_util::StreamBody::new(futures::stream::iter(
                chunks.into_iter().map(|chunk| Ok::<_, Infallible>(Frame::data(Bytes::from_static(chunk.as_bytes())))),
            )));
            Ok::<_, Infallible>(Response::new(body))
        });
        hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(server), service).await.unwrap();
    });
    let (mut sender, conn) = http1::handshake(TokioIo::new(client)).await.unwrap();
    let connection = tokio::spawn(conn);
    let mut raw = sender.send_request(unsigned("/")).await.unwrap();
    assert_eq!(raw.body_mut().frame().await.unwrap().unwrap().into_data().unwrap(), "event: revoked\n");
    assert_eq!(
        raw.body_mut().frame().await.unwrap().unwrap().into_data().unwrap(),
        "data: {\"reason\":\"revoked\"}\n\n"
    );
    assert!(raw.body_mut().frame().await.is_none());
    let mut response = sender.send_request(unsigned("/")).await.unwrap();
    assert_eq!(wire_frame(response.body_mut()).await.unwrap(), "event: revoked\ndata: {\"reason\":\"revoked\"}\n\n");
    assert!(wire_frame(response.body_mut()).await.is_none());
    connection.abort();
    server.abort();
}

#[tokio::test]
async fn revocation_supersedes_queued_frames_after_the_live_producer_exits() {
    let f = Fixture::new().await;
    let forge = KeyPair::new_user();
    let jwt = f.jwt(&forge, "anthub", "forge");
    let principal = principal(&f, &forge, &jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=revocations"));
    let route = api::route("GET", &path).unwrap();
    let request = signed("GET", &path, &jwt, &forge, b"");
    let response = f.service.events(route, &path, request.headers(), &principal, &colony).await.unwrap();
    assert!(colony.has_stream(&principal, stream));
    let mut body = response.into_body();
    for i in 0..4 {
        colony
            .revoke(DeviceRevocation {
                key: format!("{i}{}", "x".repeat(260_000)),
                revoked_at: 1,
                ..Default::default()
            })
            .unwrap();
    }
    ants_test_support::eventually("live producer exits on overflow", async || f.service.state.metrics.active() == 0)
        .await;
    assert_eq!(f.service.state.metrics.slow_count(), 1);
    assert!(colony.has_stream(&principal, stream), "registration must survive producer exit");
    colony
        .revoke(DeviceRevocation {
            key: forge.public_key(),
            revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
            ..Default::default()
        })
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(2), body.frame()).await.unwrap().unwrap().unwrap();
    assert_eq!(frame.into_data().unwrap(), "event: revoked\ndata: {\"reason\":\"revoked\"}\n\n");
    assert!(body.frame().await.is_none());
    assert!(!colony.has_stream(&principal, stream));

    let other = KeyPair::new_user();
    let jwt = f.jwt(&other, "other", "forge");
    let principal = self::principal(&f, &other, &jwt);
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=revocations"));
    let request = signed("GET", &path, &jwt, &other, b"");
    let response = f.service.events(route, &path, request.headers(), &principal, &colony).await.unwrap();
    assert!(colony.has_stream(&principal, stream));
    drop(response);
    assert!(!colony.has_stream(&principal, stream));
}

#[tokio::test]
async fn role_change_terminal_supersedes_queued_frames_after_the_producer_consumes_it() {
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let renewed = KeyPair::new_user();
    let issued = u64::try_from(Utc::now().timestamp()).unwrap();
    let human = f.jwt_at(&key, "alice", "human", issued - 20);
    let old = principal(&f, &key, &human);
    let web = f.jwt_device(&renewed, "alice", "web", issued - 10, old.device.unwrap());
    let current = principal(&f, &renewed, &web);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=boards"));
    let route = api::route("GET", &path).unwrap();
    let request = signed("GET", &path, &human, &key, b"");
    let mut body = f.service.events(route, &path, request.headers(), &old, &colony).await.unwrap().into_body();
    ants_test_support::eventually("initial frames are queued behind the paused body", async || {
        f.service.state.metrics.frames() >= 2
    })
    .await;
    colony.check(&current).unwrap();
    assert_eq!(colony.check(&old).unwrap_err().code, ErrorCode::Fenced);
    ants_test_support::eventually("producer consumes role change terminal", async || {
        f.service.state.metrics.active() == 0
    })
    .await;
    let frame = tokio::time::timeout(Duration::from_secs(2), body.frame()).await.unwrap().unwrap().unwrap();
    assert_eq!(frame.into_data().unwrap(), "event: revoked\ndata: {\"reason\":\"role_changed\"}\n\n");
    assert!(body.frame().await.is_none());
    assert!(!colony.has_stream(&old, stream));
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
    let error = format!("{:#}", Box::pin(service.run()).await.unwrap_err());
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
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    ants_test_support::eventually("durable progress after the ANTS stream appears", async || {
        let Ok(stream) = js.get_stream(ants_proto::STREAM).await else { return false };
        stream.consumer_info("trail-progress-service").await.is_ok()
    })
    .await;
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

async fn reconnect_events(
    address: std::net::SocketAddr,
    path: &str,
    jwt: &str,
    human: &KeyPair,
    cursor: &str,
) -> (hyper::body::Incoming, tokio::task::JoinHandle<Result<(), hyper::Error>>) {
    let mut request = signed("GET", path, jwt, human, b"");
    request.headers_mut().insert("last-event-id", cursor.parse().unwrap());
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    (response.into_body(), connection)
}

async fn assert_empty_resync(body: &mut hyper::body::Incoming, pending: &mut String) {
    let mut reset = false;
    let mut empty = false;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !reset || !empty {
            let frame = body.frame().await.unwrap().unwrap();
            let Some(bytes) = frame.data_ref() else { continue };
            for event in event_frames(pending, std::str::from_utf8(bytes).unwrap()) {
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
    let mut seqs = Vec::new();
    for n in 0..101 {
        let envelope =
            ants_proto::Envelope::new("bob".parse().unwrap(), "alice".parse().unwrap(), format!("message-{n}"));
        let ack = js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap();
        seqs.push(ack.await.unwrap().sequence);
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
    let page: api::Page<api::SequencedMessage> =
        serde_json::from_slice(&page.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(page.items.len(), 1);
    assert!(matches!(&page.items[0].message, api::Message::Envelope(e) if e.id == messages[0].id));
    assert_eq!(page.items[0].seq, seqs[0]);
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
                if event.starts_with(':') || event.starts_with("retry:") {
                    continue;
                }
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
async fn oversized_initial_snapshot_completes_in_parts_and_advances_its_cursor() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let who = principal(&f, &key, &jwt);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let mut messages = Vec::new();
    for n in 0..8 {
        let len = if n == 7 { 300 * 1024 } else { 190 * 1024 };
        let envelope = ants_proto::Envelope::new(
            "bob".parse().unwrap(),
            "alice".parse().unwrap(),
            format!("m{n}{}", "x".repeat(len)),
        );
        js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap().await.unwrap();
        messages.push(envelope);
    }
    let path = f.path(&format!("/events?stream={}&scope=messages", Uuid::now_v7()));
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(signed("GET", &path, &jwt, &key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let mut data = String::new();
    let mut entities = Vec::new();
    let mut cursor = None;
    let mut parts = 0;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let frame = body.frame().await.unwrap().unwrap();
            let Some(bytes) = frame.data_ref() else { continue };
            data.push_str(std::str::from_utf8(bytes).unwrap());
            while let Some(end) = data.find("\n\n") {
                let event = data.drain(..end + 2).collect::<String>();
                if event.starts_with("retry:") {
                    continue;
                }
                assert!(event.starts_with("event: snapshot\n"), "{event}");
                let value = event.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
                let snapshot: api::Snapshot = serde_json::from_str(value).unwrap();
                assert_eq!(snapshot.part, parts);
                assert_eq!(snapshot.watermark, 8);
                assert_eq!(snapshot.last, event.contains("\nid: "));
                parts += 1;
                entities.extend(snapshot.entities);
                if snapshot.last {
                    cursor = event.lines().find_map(|line| line.strip_prefix("id: ")).map(str::to_owned);
                    return;
                }
            }
        }
    })
    .await
    .unwrap();
    assert!(parts > 1);
    assert_eq!(
        entities.iter().map(|entity| entity.key.clone()).collect::<Vec<_>>(),
        messages.iter().map(|message| message.id.to_string()).collect::<Vec<_>>()
    );
    assert!(entities[..7].iter().all(|entity| entity.body.is_some()));
    assert!(entities.iter().map(|entity| serde_json::to_vec(entity).unwrap().len()).sum::<usize>() > 1024 * 1024);
    assert!(entities[7].body.is_none());
    let token = cursor.unwrap();
    let decoded =
        service.state.cursor.decode_colony(&token, &service.state.server, &colony.key, &who.cursor()).unwrap();
    assert_eq!(decoded.scopes["messages"].pos, 8);
    let next = ants_proto::Envelope::new("bob".parse().unwrap(), "alice".parse().unwrap(), "next");
    js.publish(next.subject(), serde_json::to_vec(&next).unwrap().into()).await.unwrap().await.unwrap();
    let path = f.path(&format!("/events?stream={}&scope=messages", Uuid::now_v7()));
    let mut request = signed("GET", &path, &jwt, &key, b"");
    request.headers_mut().insert("last-event-id", token.parse().unwrap());
    let (mut replay_sender, replay_conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let replay_connection = tokio::spawn(replay_conn);
    let response = replay_sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let (_, event, value) = initial_event(&mut body).await;
    assert_eq!(event, "change");
    assert_eq!(value["key"], next.id.to_string());
    replay_connection.abort();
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
            events.retain(|event| !event.starts_with(':') && !event.starts_with("retry:"));
        }
    }
    assert!(events[0].contains("event: snapshot"));
    assert!(events[0].contains(message.id.to_string().as_str()));
    let mut cursor = events[0].lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned();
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
                if let Some(id) = event.lines().find_map(|line| line.strip_prefix("id: ")) {
                    cursor = id.to_owned();
                }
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
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while let Some(frame) = body.frame().await {
            assert!(frame.is_ok());
        }
    })
    .await
    .unwrap();
    let (mut body, reconnect) = reconnect_events(address, &path, &jwt, &human, &cursor).await;
    assert_empty_resync(&mut body, &mut pending).await;
    reconnect.abort();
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
    let first: api::Page<api::SequencedMessage> =
        serde_json::from_slice(&page.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(first.items.len(), 2);
    assert!(matches!(&first.items[0].message, api::Message::Envelope(e) if e.id == messages[2].1.id));
    assert!(matches!(&first.items[1].message, api::Message::Envelope(e) if e.id == messages[1].1.id));
    assert_eq!(first.items.iter().map(|item| item.seq).collect::<Vec<_>>(), vec![messages[2].0, messages[1].0]);
    assert_eq!(first.next_cursor, Some(messages[1].0.to_string()));
    let path = format!("{path}&after={}", first.next_cursor.unwrap());
    let page = messaging::handle(route, &path, &HeaderMap::new(), &[], &who, &service.state).await.unwrap();
    let second: api::Page<api::SequencedMessage> =
        serde_json::from_slice(&page.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(second.items.len(), 1);
    assert!(matches!(&second.items[0].message, api::Message::Envelope(e) if e.id == messages[0].1.id));
    assert_eq!(second.items[0].seq, messages[0].0);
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
    let page: api::Page<api::SequencedMessage> =
        serde_json::from_slice(&page.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(page.items.iter().any(|i| matches!(&i.message, api::Message::Notes(_))));
    assert!(page.items.iter().any(|i| matches!(&i.message, api::Message::Channel(_))));
    assert!(page.items.iter().any(|i| matches!(&i.message, api::Message::ApprovalRequest(_))));
    assert!(page.items.iter().any(|i| matches!(&i.message, api::Message::Dead(_))));
    assert!(page.items.iter().any(|i| matches!(&i.message, api::Message::Timeline(_))));
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn signed_message_pages_preserve_thread_and_inbox_cursors() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let thread = ants_proto::ThreadId::generate();
    let mut ids = Vec::new();
    let mut seqs = Vec::new();
    for n in 0..3 {
        let envelope = ants_proto::Envelope::on_thread(
            thread.clone(),
            "bob".parse().unwrap(),
            "alice".parse().unwrap(),
            format!("m{n}"),
        );
        let ack =
            js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap().await.unwrap();
        ids.push(envelope.id);
        seqs.push(ack.sequence);
    }
    let get = |suffix: String| {
        let jwt = jwt.clone();
        let key = &key;
        let path = f.path(&suffix);
        async move {
            let request = signed("GET", &path, &jwt, key, b"");
            let (mut sender, conn) =
                http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
            let connection = tokio::spawn(conn);
            let response = sender.send_request(request).await.unwrap();
            let status = response.status();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let value = serde_json::from_slice(&body).unwrap();
            connection.abort();
            (status, value)
        }
    };
    for (suffix, param) in [(format!("/threads/{thread}/messages"), "after"), ("/inbox".into(), "cursor")] {
        let (status, page) = get(format!("{suffix}?limit=2")).await;
        assert_eq!(status, StatusCode::OK);
        let first: api::Page<api::SequencedMessage> = serde_json::from_value(page).unwrap();
        assert_eq!(
            first
                .items
                .iter()
                .map(|i| match &i.message {
                    api::Message::Envelope(e) => e.id,
                    _ => panic!(),
                })
                .collect::<Vec<_>>(),
            vec![ids[2], ids[1]]
        );
        assert_eq!(first.items.iter().map(|item| item.seq).collect::<Vec<_>>(), vec![seqs[2], seqs[1]]);
        assert_eq!(first.next_cursor, Some(seqs[1].to_string()));
        let (status, page) = get(format!("{suffix}?limit=2&{param}={}", first.next_cursor.unwrap())).await;
        assert_eq!(status, StatusCode::OK);
        let second: api::Page<api::SequencedMessage> = serde_json::from_value(page).unwrap();
        assert_eq!(
            second
                .items
                .iter()
                .map(|i| match &i.message {
                    api::Message::Envelope(e) => e.id,
                    _ => panic!(),
                })
                .collect::<Vec<_>>(),
            vec![ids[0]]
        );
        assert_eq!(second.items[0].seq, seqs[0]);
        assert_eq!(second.next_cursor, Some(seqs[0].to_string()));
        let (status, page) = get(format!("{suffix}?limit=2&{param}={}", second.next_cursor.unwrap())).await;
        assert_eq!(status, StatusCode::OK);
        let end: api::Page<api::SequencedMessage> = serde_json::from_value(page).unwrap();
        assert!(end.items.is_empty());
        assert!(end.next_cursor.is_none());
        for invalid in [
            format!("{suffix}?limit=2&after=1&cursor=2"),
            format!("{suffix}?limit=2&before={}&cursor=2", ids[0]),
            format!("{suffix}?limit=2&after=1&after=2"),
            format!("{suffix}?limit=2&limit=2"),
        ] {
            assert_eq!(get(invalid).await.0, StatusCode::BAD_REQUEST);
        }
    }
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
async fn home_http_stream_sends_fresh_snapshots_and_live_changes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let connect = |id, cursor: Option<String>| {
        let jwt = jwt.clone();
        let human = &human;
        let path = f.path(&format!("/events?stream={id}&scope=home%3Aalice"));
        async move {
            let mut request = signed("GET", &path, &jwt, human, b"");
            if let Some(cursor) = cursor {
                request.headers_mut().insert("last-event-id", cursor.parse().unwrap());
            }
            let (mut sender, conn) =
                http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
            let connection = tokio::spawn(conn);
            let response = sender.send_request(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            (response.into_body(), connection)
        }
    };
    let id = Uuid::new_v4();
    let (mut body, connection) = connect(id, None).await;
    let (cursor, kind, snapshot) = initial_event(&mut body).await;
    assert_eq!(kind, "snapshot");
    assert_eq!(snapshot["scope"], "home:alice");
    let initial: api::Home = serde_json::from_value(snapshot["entities"][0]["body"].clone()).unwrap();
    assert_eq!(initial.count, Some(0));
    let (mut second_body, second_connection) = connect(Uuid::new_v4(), None).await;
    let (_, kind, snapshot) = initial_event(&mut second_body).await;
    assert_eq!(kind, "snapshot");
    let second: api::Home = serde_json::from_value(snapshot["entities"][0]["body"].clone()).unwrap();
    assert_eq!(second.revision, initial.revision);
    let colony = service.colony(&f.account.public_key()).unwrap();
    let human: ants_proto::UserId = "alice".parse().unwrap();
    assert_eq!(colony.home_scans(&human), 1);
    let mut request = test_approval(&ants_proto::ThreadId::generate());
    request.human = Some("alice".parse().unwrap());
    js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap().await.unwrap();
    let ((_, kind, change), (_, second_kind, second_change)) =
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(initial_event(&mut body), initial_event(&mut second_body))
        })
        .await
        .unwrap();
    assert_eq!(kind, "change");
    assert_eq!(second_kind, "change");
    assert_eq!(change, second_change);
    let changed: api::Home = serde_json::from_value(change["body"].clone()).unwrap();
    assert_eq!(changed.count, Some(1));
    assert!(changed.revision > initial.revision);
    assert_eq!(colony.home_scans(&human), 2);
    connection.abort();
    second_connection.abort();
    ants_test_support::eventually("Home watchers detached", async || colony.home_watcher(&human).is_none()).await;
    let scans = colony.home_scans(&human);
    let other = ants_proto::Envelope::new("bob".parse().unwrap(), "carol".parse().unwrap(), "unrelated");
    js.publish(other.subject(), serde_json::to_vec(&other).unwrap().into()).await.unwrap().await.unwrap();
    ants_test_support::quiet_for(std::time::Duration::from_millis(1200), "a detached Home must not scan again").await;
    assert_eq!(colony.home_scans(&human), scans);
    let (mut body, connection) = connect(id, cursor).await;
    let (_, kind, snapshot) = initial_event(&mut body).await;
    assert_eq!(kind, "snapshot");
    let resumed: api::Home = serde_json::from_value(snapshot["entities"][0]["body"].clone()).unwrap();
    assert_eq!(resumed.count, Some(1));
    assert!(resumed.revision >= changed.revision);
    connection.abort();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn aggregate_sse_opens_and_delivers_inbox_while_shared_home_is_stalled() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let human = "alice".parse::<UserId>().unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let unrelated = "bob".parse::<UserId>().unwrap();
    let carol = "carol".parse::<UserId>().unwrap();
    let humans = DirectKv::new(js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let bob = ants_proto::HumanEntry::new(unrelated.clone());
    humans.put(bob.key(), serde_json::to_vec(&bob).unwrap()).await.unwrap();
    for n in 0..3000 {
        let message = ants_proto::Envelope::new(unrelated.clone(), carol.clone(), format!("history {n}"));
        js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    }
    let own = ants_proto::Envelope::new(unrelated.clone(), human.clone(), "first");
    js.publish(own.subject(), serde_json::to_vec(&own).unwrap().into()).await.unwrap().await.unwrap();
    let colony = service.colony(&f.account.public_key()).unwrap();
    let held = colony.home_guard(&human).lock_owned().await;
    let scopes = "&scope=home%3Aalice&scope=inbox%3Aalice";
    let key = &key;
    let open = |id, cursor: Option<String>| {
        let path = f.path(&format!("/events?stream={id}{scopes}"));
        let jwt = jwt.clone();
        async move { home_http(address, &path, &jwt, key, cursor.as_deref()).await }
    };
    let start = tokio::time::Instant::now();
    let (response, connection) = tokio::time::timeout(Duration::from_secs(3), open(Uuid::new_v4(), None))
        .await
        .expect("aggregate headers must not wait for Home");
    assert_eq!(response.status(), StatusCode::OK);
    let headers = start.elapsed();
    let mut body = response.into_body();
    let (_, kind, snapshot) = initial_event(&mut body).await;
    assert_eq!((kind.as_str(), snapshot["scope"].as_str()), ("snapshot", Some("inbox:alice")));
    assert_eq!(snapshot["entities"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["entities"][0]["key"], own.id.to_string());
    let inbox = start.elapsed();
    let second = ants_proto::Envelope::new(unrelated.clone(), human.clone(), "second");
    js.publish(second.subject(), serde_json::to_vec(&second).unwrap().into()).await.unwrap().await.unwrap();
    let (cursor, kind, change) = tokio::time::timeout(Duration::from_secs(3), event(&mut body)).await.unwrap();
    assert_eq!((kind.as_str(), change["key"].as_str()), ("change", Some(second.id.to_string().as_str())));
    assert!(cursor.is_some());
    assert!(tokio::time::timeout(Duration::from_millis(100), event(&mut body)).await.is_err());
    let cursor = cursor.unwrap();
    drop(held);
    let (_, kind, snapshot) = initial_event(&mut body).await;
    assert_eq!((kind.as_str(), snapshot["scope"].as_str()), ("snapshot", Some("home:alice")));
    let home = home_value(&snapshot["entities"][0]["body"]);
    assert_eq!(home.count, Some(2));
    let home = start.elapsed();
    drop(body);
    connection.abort();
    let _ = connection.await;
    let third = ants_proto::Envelope::new(unrelated.clone(), human.clone(), "third");
    js.publish(third.subject(), serde_json::to_vec(&third).unwrap().into()).await.unwrap().await.unwrap();
    let (response, connection) = open(Uuid::new_v4(), Some(cursor)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let (_, kind, change) = initial_event(&mut body).await;
    assert_eq!((kind.as_str(), change["key"].as_str()), ("change", Some(third.id.to_string().as_str())));
    let (_, kind, snapshot) = initial_event(&mut body).await;
    assert_eq!((kind.as_str(), snapshot["scope"].as_str()), ("snapshot", Some("home:alice")));
    assert_eq!(home_value(&snapshot["entities"][0]["body"]).count, Some(3));
    eprintln!("aggregate SSE: headers={headers:?}, inbox={inbox:?}, Home={home:?}");
    drop(body);
    connection.abort();
    let _ = connection.await;
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn shared_home_completes_a_stable_cut_under_steady_history_commits() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let human = "alice".parse::<UserId>().unwrap();
    let ant = "dev-a".parse::<UserId>().unwrap();
    let thread = ThreadId::generate();
    for n in 0..2000 {
        let post = ants_proto::NotesPost::new(thread.clone(), ant.clone(), format!("history {n}"));
        js.publish(post.subject(), serde_json::to_vec(&post).unwrap().into()).await.unwrap().await.unwrap();
    }
    let (stop, mut stopped) = tokio::sync::oneshot::channel();
    let writer_js = js.clone();
    let writer = tokio::spawn(async move {
        let mut n = 0;
        loop {
            tokio::select! {
                _ = &mut stopped => break,
                _ = tokio::time::sleep(Duration::from_millis(2)) => {
                    let post = ants_proto::NotesPost::new(thread.clone(), ant.clone(), format!("live {n}"));
                    writer_js.publish(post.subject(), serde_json::to_vec(&post).unwrap().into()).await.unwrap().await.unwrap();
                    n += 1;
                }
            }
        }
    });
    let colony = service.colony(&f.account.public_key()).unwrap();
    let watch = colony.home_watch(js, None, &human);
    let mut receiver = watch.subscribe();
    let started = tokio::time::Instant::now();
    let home = tokio::time::timeout(Duration::from_secs(10), messaging::HomeWatch::read(&mut receiver))
        .await
        .expect("a stable Home cut must publish under steady commits")
        .unwrap();
    assert_eq!(home_value(&home.body.unwrap()).count, Some(0));
    let elapsed = started.elapsed();
    stop.send(()).unwrap();
    writer.await.unwrap();
    eprintln!("steady Home snapshot: {elapsed:?}");
    drop(receiver);
    drop(watch);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn shared_home_coalesces_changes_and_wakes_for_expiry_and_authority() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let human = "alice".parse().unwrap();
    let watch = colony.home_watch(js, None, &human);
    let mut first = watch.subscribe();
    let mut second = watch.subscribe();
    let home = |value: &api::Entity| serde_json::from_value::<api::Home>(value.body.clone().unwrap()).unwrap();
    async fn read_change(receiver: &mut tokio::sync::watch::Receiver<messaging::HomeValue>) -> api::Home {
        let prior =
            receiver.borrow_and_update().current().and_then(|value| value.as_ref().ok()).map(|entity| entity.rev);
        loop {
            receiver.changed().await.unwrap();
            if let Some(value) = receiver.borrow_and_update().current().cloned()
                && (value.as_ref().is_err() || value.as_ref().is_ok_and(|entity| Some(entity.rev) != prior))
            {
                return serde_json::from_value(value.unwrap().body.unwrap()).unwrap();
            }
        }
    }
    let initial = home(&messaging::HomeWatch::read(&mut first).await.unwrap());
    assert_eq!(initial.count, Some(0));
    assert_eq!(home(&messaging::HomeWatch::read(&mut second).await.unwrap()).revision, initial.revision);
    assert_eq!(colony.home_scans(&human), 1);
    let expiry = Utc::now() + chrono::Duration::seconds(3);
    for _ in 0..2 {
        let mut request = test_approval(&ants_proto::ThreadId::generate());
        request.human = Some(human.clone());
        request.expires_at = expiry;
        js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap().await.unwrap();
    }
    let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(read_change(&mut first), read_change(&mut second))
    })
    .await
    .unwrap();
    assert_eq!(a.count, Some(2));
    assert_eq!(a.revision, b.revision);
    assert_eq!(colony.home_scans(&human), 2);
    let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(read_change(&mut first), read_change(&mut second))
    })
    .await
    .unwrap();
    assert_eq!(a.count, Some(0));
    assert_eq!(a.revision, b.revision);
    let prior = a.revision;
    assert_eq!(colony.home_scans(&human), 3);
    colony
        .revoke(ants_proto::DeviceRevocation {
            key: KeyPair::new_user().public_key(),
            revoked_at: 1,
            ..Default::default()
        })
        .unwrap();
    let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(read_change(&mut first), read_change(&mut second))
    })
    .await
    .unwrap();
    assert!(a.revision > prior);
    assert_eq!(a.revision, b.revision);
    assert_eq!(a.authorization_epoch, 1);
    assert_eq!(colony.home_scans(&human), 4);
    colony.restore().unwrap();
    let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(read_change(&mut first), read_change(&mut second))
    })
    .await
    .unwrap();
    assert_eq!(a.revision, b.revision);
    assert_eq!(a.epoch, 1);
    assert_eq!(colony.home_scans(&human), 5);
    drop(first);
    drop(second);
    drop(watch);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn home_get_and_reopen_wait_for_current_restore_and_authority() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let colony = service.colony(&f.account.public_key()).unwrap();
    let human = "alice".parse().unwrap();
    let id = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={id}&scope=home%3Aalice"));
    let (response, connection) = home_http(address, &path, &jwt, &key, None).await;
    let mut body = response.into_body();
    let (cursor, _, first) = initial_event(&mut body).await;
    assert_eq!(home_value(&first["entities"][0]["body"]).epoch, 0);
    let held = colony.home_guard(&human).lock_owned().await;
    colony.restore().unwrap();
    let get_path = f.path("/home/alice");
    let get = {
        let jwt = jwt.clone();
        let key = &key;
        let path = get_path.clone();
        async move { home_http(address, &path, &jwt, key, None).await }
    };
    let reopen = {
        let jwt = jwt.clone();
        let key = &key;
        let path = path.clone();
        let cursor = cursor.clone();
        async move { home_http(address, &path, &jwt, key, cursor.as_deref()).await }
    };
    let (mut get, mut reopen) = (Box::pin(get), Box::pin(reopen));
    assert!(tokio::time::timeout(Duration::from_millis(150), &mut get).await.is_err(), "GET served a stale Home");
    let (reopen, reopen_connection) =
        tokio::time::timeout(Duration::from_secs(2), &mut reopen).await.expect("reopen must send headers");
    assert_eq!(reopen.status(), StatusCode::OK);
    let mut body = reopen.into_body();
    let (_, kind, resync) = initial_event(&mut body).await;
    assert_eq!(kind, "resync_required");
    assert_eq!(resync["reason"], "epoch");
    assert!(tokio::time::timeout(Duration::from_millis(150), initial_event(&mut body)).await.is_err());
    ants_test_support::eventually("current Home scan waits for guard", async || colony.home_scans(&human) == 2).await;
    drop(held);
    let (get, get_connection) = tokio::time::timeout(Duration::from_secs(10), get).await.unwrap();
    assert_eq!(get.status(), StatusCode::OK);
    let get: api::Home = serde_json::from_slice(&get.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(get.epoch, 1);
    let (_, kind, snapshot) = initial_event(&mut body).await;
    assert_eq!(kind, "snapshot");
    assert_eq!(home_value(&snapshot["entities"][0]["body"]).epoch, 1);
    colony
        .revoke(ants_proto::DeviceRevocation {
            key: KeyPair::new_user().public_key(),
            revoked_at: 1,
            ..Default::default()
        })
        .unwrap();
    let (get, auth_connection) = home_http(address, &get_path, &jwt, &key, None).await;
    assert_eq!(get.headers()["ants-authz-epoch"], "1");
    let get: api::Home = serde_json::from_slice(&get.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(get.authorization_epoch, 1);
    assert_eq!(get.evidence.authorization_epoch, 1);
    auth_connection.abort();
    get_connection.abort();
    reopen_connection.abort();
    connection.abort();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn home_get_and_reopen_never_serve_expired_cached_count() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let human: ants_proto::UserId = "alice".parse().unwrap();
    let id = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={id}&scope=home%3Aalice"));
    let (response, connection) = home_http(address, &path, &jwt, &key, None).await;
    let mut body = response.into_body();
    let (cursor, _, first) = initial_event(&mut body).await;
    assert_eq!(home_value(&first["entities"][0]["body"]).count, Some(0));
    let mut request = test_approval(&ants_proto::ThreadId::generate());
    request.human = Some(human.clone());
    let expiry = Utc::now() + chrono::Duration::seconds(3);
    request.expires_at = expiry;
    js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap().await.unwrap();
    let (_, kind, pending) = initial_event(&mut body).await;
    assert_eq!(kind, "change");
    let pending = home_value(&pending["body"]);
    assert_eq!(pending.count, Some(1));
    let held = colony.home_guard(&human).lock_owned().await;
    let at = (expiry - Utc::now()).to_std().unwrap_or_default() + std::time::Duration::from_millis(100);
    tokio::time::sleep(at).await;
    ants_test_support::eventually("expiry starts a Home scan behind the guard", async || {
        colony.home_scans(&human) == 3
    })
    .await;
    let get_path = f.path("/home/alice");
    let get = {
        let jwt = jwt.clone();
        let key = &key;
        let path = get_path.clone();
        async move { home_http(address, &path, &jwt, key, None).await }
    };
    let reopen = {
        let jwt = jwt.clone();
        let key = &key;
        let path = path.clone();
        let cursor = cursor.clone();
        async move { home_http(address, &path, &jwt, key, cursor.as_deref()).await }
    };
    let (mut get, mut reopen) = (Box::pin(get), Box::pin(reopen));
    assert!(tokio::time::timeout(Duration::from_millis(150), &mut get).await.is_err(), "GET served expired count");
    let (reopen, reopen_connection) =
        tokio::time::timeout(Duration::from_secs(2), &mut reopen).await.expect("reopen must send headers");
    assert_eq!(reopen.status(), StatusCode::OK);
    let mut body = reopen.into_body();
    assert!(tokio::time::timeout(Duration::from_millis(150), initial_event(&mut body)).await.is_err());
    drop(held);
    let (get, get_connection) = tokio::time::timeout(Duration::from_secs(10), get).await.unwrap();
    assert_eq!(get.status(), StatusCode::OK);
    let get: api::Home = serde_json::from_slice(&get.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(get.count, Some(0));
    assert!(get.revision > pending.revision);
    let (_, kind, snapshot) = initial_event(&mut body).await;
    assert_eq!(kind, "snapshot");
    let reopened = home_value(&snapshot["entities"][0]["body"]);
    assert_eq!(reopened.count, Some(0));
    assert_eq!(reopened.revision, get.revision);
    get_connection.abort();
    reopen_connection.abort();
    connection.abort();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn home_discards_expiry_between_its_last_sample_and_publication() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let human: ants_proto::UserId = "alice".parse().unwrap();
    let mut request = test_approval(&ants_proto::ThreadId::generate());
    request.human = Some(human.clone());
    let start = Utc::now();
    request.expires_at = start + chrono::Duration::seconds(1);
    js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap().await.unwrap();
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let (home, expiry) = messaging::compute_home_at(js, None, &colony, &human, || {
        if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 3 {
            start
        } else {
            start + chrono::Duration::seconds(2)
        }
    })
    .await
    .unwrap();
    assert_eq!(home.count, Some(0));
    assert!(expiry.is_none());
    assert!(calls.load(std::sync::atomic::Ordering::SeqCst) >= 6);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn home_recovers_transient_authority_failure_without_a_write() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let colony = service.colony(&f.account.public_key()).unwrap();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let human = "alice".parse().unwrap();
    colony.fail_home_lookups(2);
    let watch = colony.home_watch(js, None, &human);
    let mut receiver = watch.subscribe();
    let initial = messaging::HomeWatch::read(&mut receiver).await.unwrap();
    let initial = home_value(&initial.body.unwrap());
    assert!(matches!(initial.basis, api::AssistantBasis::Unavailable));
    assert!(initial.count.is_none());
    tokio::time::timeout(std::time::Duration::from_secs(10), receiver.changed()).await.unwrap().unwrap();
    let recovered = receiver.borrow_and_update().current().cloned().unwrap().unwrap();
    let recovered = home_value(&recovered.body.unwrap());
    assert!(matches!(recovered.basis, api::AssistantBasis::Excluded));
    assert_eq!(recovered.count, Some(0));
    assert!(recovered.revision > initial.revision);
    assert_eq!(colony.home_scans(&human), 2);
    drop(receiver);
    drop(watch);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn home_source_end_is_terminal_and_reconnect_recovers_both_readers() {
    let empty = futures::stream::empty::<Result<(), String>>().boxed();
    let remaining = futures::stream::pending::<Result<(), String>>().boxed();
    let mut sources =
        futures::stream::select_all([messaging::home_source_notices("KV_ants_devices".into(), empty), remaining]);
    assert_eq!(sources.next().await, Some(Err("Home invalidation source KV_ants_devices ended".into())));
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let mut readers = Vec::new();
    for _ in 0..2 {
        let id = Uuid::new_v4();
        let path = f.path(&format!("/events?stream={id}&scope=home%3Aalice"));
        let (response, connection) = home_http(address, &path, &jwt, &key, None).await;
        let mut body = response.into_body();
        let (cursor, _, initial) = initial_event(&mut body).await;
        assert!(matches!(home_value(&initial["entities"][0]["body"]).evidence.grant, api::Lookup::Absent { .. }));
        readers.push((path, cursor, body, connection));
    }
    let devices = js.get_stream(format!("KV_{}", ants_proto::DEVICES_BUCKET)).await.unwrap();
    let name = devices.consumer_names().next().await.unwrap().unwrap();
    assert!(name.starts_with("home-"));
    devices.delete_consumer(&name).await.unwrap();
    for (_, _, body, _) in &mut readers {
        assert!(tokio::time::timeout(std::time::Duration::from_secs(10), wire_frame(body)).await.unwrap().is_none());
    }
    let kv = ants_daemon::records::direct_kv::DirectKv::new(js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let grant = home_grant(&key, &jwt, None);
    kv.put(&grant.key(), serde_json::to_vec(&grant).unwrap()).await.unwrap();
    for (path, cursor, _, connection) in readers {
        connection.abort();
        let (response, connection) = home_http(address, &path, &jwt, &key, cursor.as_deref()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let (_, _, initial) = initial_event(&mut body).await;
        assert!(matches!(home_value(&initial["entities"][0]["body"]).evidence.grant, api::Lookup::Present { .. }));
        connection.abort();
    }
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

fn signed_home_grant(human: &UserId, assistant: Option<UserId>, jwt: &str, key: &KeyPair) -> AssistantGrant {
    let mut grant = AssistantGrant::new(human.clone(), assistant, Utc::now(), jwt);
    grant.signature = BASE64URL_NOPAD.encode(&key.sign(&grant.signed()).unwrap());
    grant
}

fn home_assistant_jwt(f: &Fixture, key: &KeyPair, assistant: &UserId, human: &UserId) -> String {
    let header = BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let permissions = ants_proto::Permissions::for_assistant(assistant, human);
    let claims = json!({
        "iss": f.account.public_key(), "sub": key.public_key(), "name": assistant.as_str(),
        "iat": Utc::now().timestamp() - 10,
        "nats": { "type": "user", "version": 2, "tags": [ants_proto::AssistantOf::tag(human)],
            "pub": {"allow": permissions.publish}, "sub": {"allow": permissions.subscribe} }
    });
    let signed = format!("{header}.{}", BASE64URL_NOPAD.encode(claims.to_string().as_bytes()));
    let signature = BASE64URL_NOPAD.encode(&f.account.sign(signed.as_bytes()).unwrap());
    format!("{signed}.{signature}")
}

async fn put_home_grant(humans: &DirectKv, grant: &AssistantGrant) {
    humans.put(grant.key(), serde_json::to_vec(grant).unwrap()).await.unwrap();
}

async fn get_home(address: std::net::SocketAddr, path: &str, jwt: &str, key: &KeyPair) -> api::Home {
    let (response, connection) = home_http(address, path, jwt, key, None).await;
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    connection.abort();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    serde_json::from_slice(&body).unwrap()
}

fn assert_home_grant(home: &api::Home, grant: &AssistantGrant) {
    assert!(matches!(&home.evidence.grant, api::Lookup::Present { key, value, .. }
        if key == &grant.key() && serde_json::from_slice::<AssistantGrant>(&BASE64URL_NOPAD.decode(value.as_bytes()).unwrap()).unwrap() == *grant));
}

fn assert_home_record(home: &api::Home, record: &AssistantRecord, assistant: &UserId, key: &KeyPair) {
    assert_eq!(home.basis, api::AssistantBasis::Included { ant: assistant.to_string(), key: key.public_key() });
    assert!(matches!(&home.evidence.record, api::Lookup::Present { key, value, .. }
        if key == &ants_proto::assistant_record_key(assistant) && serde_json::from_slice::<AssistantRecord>(&BASE64URL_NOPAD.decode(value.as_bytes()).unwrap()).unwrap() == *record));
    assert!(
        matches!(&home.evidence.key_status, api::KeyStatus::Unrevoked { key: public_key, .. } if public_key == &key.public_key())
    );
}

fn assert_home_threads(home: &api::Home, threads: &[&ThreadId]) {
    assert_eq!(home.count, Some(u64::try_from(threads.len()).unwrap()));
    assert_eq!(home.items.len(), threads.len());
    assert!(threads.iter().all(|thread| home.items.iter().any(|item| item.thread == thread.to_string())));
}

async fn home_assistant_inputs(
    f: &Fixture,
    js: &async_nats::jetstream::Context,
    human: &UserId,
    assistant: &UserId,
    assistant_key: &KeyPair,
    jwt: &str,
    key: &KeyPair,
) -> (AssistantGrant, AssistantRecord, [ThreadId; 3]) {
    let humans = DirectKv::new(js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let devices = DirectKv::new(js, None, ants_proto::DEVICES_BUCKET).await.unwrap();
    let threads = DirectKv::new(js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    let now = Utc::now();
    let record = AssistantRecord { jwt: home_assistant_jwt(f, assistant_key, assistant, human) };
    devices.put(ants_proto::assistant_record_key(assistant), serde_json::to_vec(&record).unwrap()).await.unwrap();
    let bob = HumanEntry::new("bob".parse().unwrap());
    humans.put(bob.key(), serde_json::to_vec(&bob).unwrap()).await.unwrap();
    let stored = signed_home_grant(human, Some(assistant.clone()), jwt, key);
    put_home_grant(&humans, &stored).await;

    let (assisted, own_wins, own) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    for (thread, text) in [(&assisted, "assistant snooze"), (&own_wins, "own snooze wins"), (&own, "own snooze")] {
        let envelope = ants_proto::Envelope::on_thread(thread.clone(), bob.human.clone(), human.clone(), text);
        js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap().await.unwrap();
    }
    let mut own_reminders = Reminders::default();
    own_reminders.snoozed.snooze(&own_wins, now - chrono::Duration::minutes(1), now + chrono::Duration::hours(1));
    own_reminders.snoozed.snooze(&own, Utc::now(), now + chrono::Duration::hours(1));
    threads.put(ants_proto::reminders_key(human), serde_json::to_vec(&own_reminders).unwrap()).await.unwrap();
    let mut assisted_reminders = Reminders::default();
    for thread in [&assisted, &own_wins] {
        assisted_reminders.snoozed.snooze(thread, Utc::now(), now + chrono::Duration::hours(1));
    }
    threads
        .put(ants_proto::assisted_reminders_key(human, assistant), serde_json::to_vec(&assisted_reminders).unwrap())
        .await
        .unwrap();
    humans.put("alice.profile", b"not a human entry".to_vec()).await.unwrap();
    (stored, record, [assisted, own_wins, own])
}

#[tokio::test]
async fn home_reads_human_grants_and_refreshes_assistant_snoozes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let human: UserId = "alice".parse().unwrap();
    let assistant: UserId = "asst".parse().unwrap();
    let assistant_key = KeyPair::new_user();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let humans = DirectKv::new(js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let devices = DirectKv::new(js, None, ants_proto::DEVICES_BUCKET).await.unwrap();
    let (stored, record, [assisted, own_wins, _]) =
        home_assistant_inputs(&f, js, &human, &assistant, &assistant_key, &jwt, &key).await;
    let get_path = f.path("/home/alice");
    let first = get_home(address, &get_path, &jwt, &key).await;
    assert_home_grant(&first, &stored);
    assert_home_record(&first, &record, &assistant, &assistant_key);
    assert_eq!(first.available_count(&f.account.public_key(), Utc::now()), Ok(Some(1)));
    assert_home_threads(&first, &[&own_wins]);

    let path = f.path(&format!("/events?stream={}&scope=home%3Aalice", Uuid::new_v4()));
    let (response, connection) = home_http(address, &path, &jwt, &key, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let (cursor, kind, snapshot) = initial_event(&mut body).await;
    assert!(cursor.is_some());
    assert_eq!(kind, "snapshot");
    let initial = home_value(&snapshot["entities"][0]["body"]);
    assert_eq!(initial, first);

    let changed = signed_home_grant(&human, Some(assistant.clone()), &jwt, &key);
    put_home_grant(&humans, &changed).await;
    let (cursor, kind, event) = initial_event(&mut body).await;
    assert!(cursor.is_some());
    assert_eq!(kind, "change");
    let updated = home_value(&event["body"]);
    assert!(updated.revision > initial.revision);
    assert_eq!(updated.basis, initial.basis);
    assert_home_grant(&updated, &changed);
    assert_eq!(updated.available_count(&f.account.public_key(), Utc::now()), Ok(Some(1)));
    assert_home_threads(&updated, &[&own_wins]);
    assert_eq!(get_home(address, &get_path, &jwt, &key).await, updated);

    let withdrawal = signed_home_grant(&human, None, &jwt, &key);
    put_home_grant(&humans, &withdrawal).await;
    let (cursor, kind, event) = initial_event(&mut body).await;
    assert!(cursor.is_some());
    assert_eq!(kind, "change");
    let withdrawn = home_value(&event["body"]);
    assert!(withdrawn.revision > updated.revision);
    assert_eq!(withdrawn.basis, api::AssistantBasis::Excluded);
    assert_home_grant(&withdrawn, &withdrawal);
    assert_eq!(withdrawn.evidence.record, api::Lookup::NotQueried);
    assert_eq!(withdrawn.evidence.key_status, api::KeyStatus::NotQueried);
    assert_eq!(withdrawn.available_count(&f.account.public_key(), Utc::now()), Ok(Some(2)));
    assert_home_threads(&withdrawn, &[&assisted, &own_wins]);
    assert_eq!(get_home(address, &get_path, &jwt, &key).await, withdrawn);
    connection.abort();
    ants_test_support::eventually("Home watcher detached", async || {
        service.colony(&f.account.public_key()).unwrap().home_watcher(&human).is_none()
    })
    .await;

    let (response, connection) = home_http(address, &path, &jwt, &key, cursor.as_deref()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let (_, kind, snapshot) = initial_event(&mut body).await;
    assert_eq!(kind, "snapshot");
    let reconnected = home_value(&snapshot["entities"][0]["body"]);
    assert_eq!(reconnected, get_home(address, &get_path, &jwt, &key).await);
    assert_eq!(reconnected.revision, withdrawn.revision);
    assert_eq!(reconnected.evidence, withdrawn.evidence);
    assert_home_threads(&reconnected, &[&assisted, &own_wins]);

    put_home_grant(&humans, &signed_home_grant(&human, Some(assistant.clone()), &jwt, &key)).await;
    let (_, kind, event) = initial_event(&mut body).await;
    assert_eq!(kind, "change");
    let restored = home_value(&event["body"]);
    assert_eq!(restored.basis, initial.basis);
    assert_home_threads(&restored, &[&own_wins]);
    let revocation = ants_proto::DeviceRevocation {
        key: assistant_key.public_key(),
        revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
        ..Default::default()
    };
    devices
        .put(ants_proto::revoked_device_key(&revocation.key), serde_json::to_vec(&revocation).unwrap())
        .await
        .unwrap();
    let (_, kind, event) = initial_event(&mut body).await;
    assert_eq!(kind, "change");
    let revoked = home_value(&event["body"]);
    assert!(revoked.revision > restored.revision);
    assert_eq!(revoked.basis, api::AssistantBasis::Excluded);
    assert!(matches!(&revoked.evidence.key_status, api::KeyStatus::Revoked { key, .. } if key == &revocation.key));
    assert_eq!(revoked.available_count(&f.account.public_key(), Utc::now()), Ok(Some(2)));
    assert_home_threads(&revoked, &[&assisted, &own_wins]);
    assert_eq!(get_home(address, &get_path, &jwt, &key).await, revoked);
    connection.abort();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn home_excludes_malformed_grants_without_failing_get_or_sse() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let human: UserId = "alice".parse().unwrap();
    let assistant: UserId = "asst".parse().unwrap();
    let assistant_key = KeyPair::new_user();
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let humans = DirectKv::new(js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let (grant, _, [assisted, own_wins, _]) =
        home_assistant_inputs(&f, js, &human, &assistant, &assistant_key, &jwt, &key).await;
    let grant_key = ants_proto::assistant_grant_key(&human);
    let get_path = f.path("/home/alice");
    let path = f.path(&format!("/events?stream={}&scope=home%3Aalice", Uuid::new_v4()));
    let excluded = |home: &api::Home, bytes: &[u8]| {
        assert_eq!(home.basis, api::AssistantBasis::Excluded);
        assert_home_threads(home, &[&assisted, &own_wins]);
        assert!(matches!(&home.evidence.grant, api::Lookup::Present { key, value, .. }
            if key == &grant_key && BASE64URL_NOPAD.decode(value.as_bytes()).unwrap() == bytes));
        assert_eq!(home.evidence.record, api::Lookup::NotQueried);
        assert_eq!(home.evidence.key_status, api::KeyStatus::NotQueried);
        assert_eq!(home.available_count(&f.account.public_key(), Utc::now()), Ok(Some(2)));
    };
    let malformed: &[&[u8]] = &[b"not JSON", b"{}", br#"{"human":"alice"}"#];
    humans.put(&grant_key, malformed[0].to_vec()).await.unwrap();
    let first = get_home(address, &get_path, &jwt, &key).await;
    excluded(&first, malformed[0]);
    let (response, connection) = home_http(address, &path, &jwt, &key, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let (_, kind, snapshot) = initial_event(&mut body).await;
    assert_eq!(kind, "snapshot");
    let initial = home_value(&snapshot["entities"][0]["body"]);
    assert_eq!(initial, first);
    let mut prior = initial.revision;
    for bytes in &malformed[1..] {
        humans.put(&grant_key, bytes.to_vec()).await.unwrap();
        let (_, kind, event) = initial_event(&mut body).await;
        assert_eq!(kind, "change");
        let changed = home_value(&event["body"]);
        assert!(changed.revision > prior);
        excluded(&changed, bytes);
        assert_eq!(get_home(address, &get_path, &jwt, &key).await, changed);
        prior = changed.revision;
    }
    put_home_grant(&humans, &grant).await;
    let (_, kind, event) = initial_event(&mut body).await;
    assert_eq!(kind, "change");
    let restored = home_value(&event["body"]);
    assert!(restored.revision > prior);
    assert!(matches!(restored.basis, api::AssistantBasis::Included { .. }));
    assert_home_threads(&restored, &[&own_wins]);
    assert_eq!(restored.available_count(&f.account.public_key(), Utc::now()), Ok(Some(1)));
    connection.abort();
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
    let humans = ants_daemon::records::direct_kv::DirectKv::new(js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let grant = home_grant(&human, &jwt, None);
    humans.put(&grant.key(), serde_json::to_vec(&grant).unwrap()).await.unwrap();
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
async fn home_reads_assistant_authority_and_refreshes_snoozes_from_humans() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("messaging.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let assistant_key = KeyPair::new_user();
    let human: UserId = "alice".parse().unwrap();
    let assistant: UserId = "asst".parse().unwrap();
    let record = AssistantRecord { jwt: home_assistant_jwt(&f, &assistant_key, &assistant, &human) };
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap();
    let humans = DirectKv::new(js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let devices = DirectKv::new(js, None, ants_proto::DEVICES_BUCKET).await.unwrap();
    let threads = DirectKv::new(js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    devices.put(ants_proto::assistant_record_key(&assistant), serde_json::to_vec(&record).unwrap()).await.unwrap();
    let grant = home_grant(&key, &jwt, Some("asst"));
    let grant_key = grant.key();
    let mut request = test_approval(&ThreadId::generate());
    request.human = Some(human.clone());
    js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap().await.unwrap();
    let at = Utc::now();
    let mut snoozes = ants_proto::ThreadSnoozes::default();
    snoozes.snooze(&request.thread_id, at, at + chrono::Duration::hours(1));
    let reminders = Reminders { snoozed: snoozes, ..Default::default() };
    threads
        .put(ants_proto::assisted_reminders_key(&human, &assistant), serde_json::to_vec(&reminders).unwrap())
        .await
        .unwrap();
    let scope = [api::Scope::new("home:alice").unwrap()];
    let snapshot = || async {
        let who = principal(&f, &key, &jwt);
        let colony = service.colony(&f.account.public_key()).unwrap();
        let frames = messaging::snapshots(&service.state, &who, &colony, &scope, None).await.unwrap();
        let data = frames[0].lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
        let snapshot: api::Snapshot = serde_json::from_str(data).unwrap();
        home_value(&snapshot.entities[0].body.clone().unwrap())
    };
    let get_path = f.path("/home/alice");
    let initial = get_home(address, &get_path, &jwt, &key).await;
    assert_eq!(initial.basis, api::AssistantBasis::Excluded);
    assert_home_threads(&initial, &[&request.thread_id]);
    assert!(matches!(&initial.evidence.grant, api::Lookup::Absent { key, .. } if key == &grant_key));
    assert!(matches!(initial.evidence.record, api::Lookup::NotQueried));
    devices.put(&grant_key, serde_json::to_vec(&grant).unwrap()).await.unwrap();
    let wrong_bucket = snapshot().await;
    assert_eq!(wrong_bucket.basis, api::AssistantBasis::Excluded);
    assert_home_threads(&wrong_bucket, &[&request.thread_id]);
    assert!(matches!(wrong_bucket.evidence.grant, api::Lookup::Absent { .. }));
    let path = f.path(&format!("/events?stream={}&scope=home%3Aalice", Uuid::new_v4()));
    let (response, connection) = home_http(address, &path, &jwt, &key, None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let (_, kind, initial) = initial_event(&mut body).await;
    assert_eq!(kind, "snapshot");
    let initial = home_value(&initial["entities"][0]["body"]);
    put_home_grant(&humans, &grant).await;
    let (_, kind, change) = initial_event(&mut body).await;
    assert_eq!(kind, "change");
    let included = home_value(&change["body"]);
    assert_home_record(&included, &record, &assistant, &assistant_key);
    assert_home_threads(&included, &[]);
    assert!(included.revision > initial.revision);
    assert_home_grant(&included, &grant);
    assert_eq!(included.verify(&f.account.public_key(), Utc::now()), Ok(included.basis.clone()));
    assert_eq!(get_home(address, &get_path, &jwt, &key).await, included);
    assert_eq!(snapshot().await, included);
    let withdrawal = home_grant(&key, &jwt, None);
    put_home_grant(&humans, &withdrawal).await;
    let (_, kind, change) = initial_event(&mut body).await;
    assert_eq!(kind, "change");
    let withdrawn = home_value(&change["body"]);
    assert_eq!(withdrawn.basis, api::AssistantBasis::Excluded);
    assert_home_threads(&withdrawn, &[&request.thread_id]);
    assert!(withdrawn.revision > included.revision);
    assert_home_grant(&withdrawn, &withdrawal);
    assert!(matches!(withdrawn.evidence.record, api::Lookup::NotQueried));
    assert_eq!(withdrawn.verify(&f.account.public_key(), Utc::now()), Ok(withdrawn.basis.clone()));
    assert_eq!(get_home(address, &get_path, &jwt, &key).await, withdrawn);
    assert_eq!(snapshot().await, withdrawn);
    connection.abort();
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

async fn dead_http(f: &Fixture, method: &str, path: &str, jwt: &str, key: &KeyPair) -> (StatusCode, HeaderMap, Value) {
    let path = f.path(path);
    let mut request = signed(method, &path, jwt, key, b"");
    if method == "POST" {
        request.headers_mut().insert("idempotency-key", Uuid::now_v7().to_string().parse().unwrap());
    }
    f.call(request).await
}

async fn publish_dead(js: &async_nats::jetstream::Context, letter: &ants_proto::DeadLetter) -> u64 {
    js.publish(letter.subject(), serde_json::to_vec(letter).unwrap().into()).await.unwrap().await.unwrap().sequence
}

#[tokio::test]
async fn dead_http_pages_are_ordered_filtered_and_replay_and_drop_by_stream_sequence() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let (status, _, value) = dead_http(&f, "GET", "/dead", &jwt, &key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, json!({"items":[]}));
    let ant = "dev-a".parse().unwrap();
    let other = "dev-b".parse().unwrap();
    let envelope = ants_proto::Envelope::new("alice".parse().unwrap(), ant, "original");
    let first = ants_proto::DeadLetter::of_envelope(
        envelope.to.clone(),
        ants_proto::LogSeq::of_stream(1),
        2,
        "first",
        envelope.clone(),
    );
    let second = ants_proto::DeadLetter::of_payload(other, ants_proto::LogSeq::of_stream(2), 3, "second", b"bad");
    let third = ants_proto::DeadLetter::of_payload(
        "dev-a".parse().unwrap(),
        ants_proto::LogSeq::of_stream(3),
        4,
        "third",
        b"other",
    );
    let ordinary = ants_proto::Envelope::new("alice".parse().unwrap(), "dev-a".parse().unwrap(), "ordinary");
    let ordinary_seq = js
        .publish(ordinary.subject(), serde_json::to_vec(&ordinary).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap()
        .sequence;
    let first_seq = publish_dead(&js, &first).await;
    let forged = ants_proto::DeadLetter::of_payload(
        "dev-b".parse().unwrap(),
        ants_proto::LogSeq::of_stream(8),
        1,
        "forged",
        b"bad",
    );
    js.publish(ants_proto::subject::dead(&"dev-a".parse().unwrap()), serde_json::to_vec(&forged).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let second_seq = publish_dead(&js, &second).await;
    let third_seq = publish_dead(&js, &third).await;
    let (status, _, value) = dead_http(&f, "GET", "/dead?limit=2", &jwt, &key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 2);
    assert_eq!(value["items"][0]["seq"], first_seq);
    assert_eq!(value["items"][1]["seq"], second_seq);
    let mut flat = serde_json::to_value(&first).unwrap();
    flat["seq"] = json!(first_seq);
    assert_eq!(value["items"][0], flat);
    let cursor = value["next_cursor"].as_str().unwrap();
    let (status, _, value) = dead_http(&f, "GET", &format!("/dead?limit=2&cursor={cursor}"), &jwt, &key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["seq"], third_seq);
    assert!(value.get("next_cursor").is_none());
    dead_http_filters_and_missing(&f, &jwt, &key, [first_seq, second_seq, third_seq, ordinary_seq]).await;
    let (status, _, value) = dead_http(&f, "POST", &format!("/dead/{first_seq}/replay"), &jwt, &key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, serde_json::to_value(&envelope).unwrap());
    let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
    let replayed = stream.get_last_raw_message_by_subject(&envelope.subject()).await.unwrap();
    assert_eq!(serde_json::from_slice::<ants_proto::Envelope>(&replayed.payload).unwrap(), envelope);
    let (status, _, value) = dead_http(&f, "POST", &format!("/dead/{second_seq}/drop"), &jwt, &key).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{value}");
    assert_eq!(value, Value::Null);
    let (status, _, value) = dead_http(&f, "GET", "/dead", &jwt, &key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["seq"], third_seq);
    assert_eq!(value["items"].as_array().unwrap().len(), 1);
    let (status, _, value) = dead_http(&f, "POST", &format!("/dead/{third_seq}/drop"), &jwt, &key).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{value}");
}

async fn dead_http_filters_and_missing(f: &Fixture, jwt: &str, key: &KeyPair, seqs: [u64; 4]) {
    let [first_seq, second_seq, third_seq, ordinary_seq] = seqs;
    let (status, _, value) = dead_http(f, "GET", "/dead?cursor=bad", jwt, key).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(value["code"], "invalid_cursor");
    for query in ["limit=0", "limit=1001", "limit=2&limit=3"] {
        let (status, _, value) = dead_http(f, "GET", &format!("/dead?{query}"), jwt, key).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
        assert_eq!(value["code"], "invalid_request");
    }
    let ant_key = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant_key, "dev-a", "ant");
    let (status, _, value) = dead_http(f, "GET", "/dead", &ant_jwt, &ant_key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(
        value["items"].as_array().unwrap().iter().map(|v| v["seq"].as_u64().unwrap()).collect::<Vec<_>>(),
        [first_seq, third_seq]
    );
    let web_key = KeyPair::new_user();
    let web_jwt = f.jwt(&web_key, "alice", "web");
    let (status, _, value) = dead_http(f, "GET", "/dead", &web_jwt, &web_key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 3);
    let (status, _, value) = dead_http(f, "POST", &format!("/dead/{second_seq}/drop"), &ant_jwt, &ant_key).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{value}");
    for seq in [ordinary_seq, 9999] {
        for action in ["replay", "drop"] {
            let (status, _, value) = dead_http(f, "POST", &format!("/dead/{seq}/{action}"), jwt, key).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{value}");
            assert_eq!(value["code"], "not_found");
        }
    }
}

#[tokio::test]
async fn dead_http_refuses_permanent_replay_and_subject_failures_without_removing_the_letter() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let ant: ants_proto::UserId = "dev-a".parse().unwrap();
    let other: ants_proto::UserId = "dev-b".parse().unwrap();
    let junk = ants_proto::DeadLetter::of_payload(ant.clone(), ants_proto::LogSeq::of_stream(1), 1, "junk", b"bad");
    let wrong_recipient = ants_proto::DeadLetter::of_envelope(
        ant.clone(),
        ants_proto::LogSeq::of_stream(2),
        1,
        "wrong recipient",
        ants_proto::Envelope::new("alice".parse().unwrap(), other.clone(), "not for dev-a"),
    );
    let forged = ants_proto::DeadLetter::of_payload(other, ants_proto::LogSeq::of_stream(3), 1, "forged", b"bad");
    let junk_seq = publish_dead(&js, &junk).await;
    let recipient_seq = publish_dead(&js, &wrong_recipient).await;
    let forged_seq = js
        .publish(ants_proto::subject::dead(&ant), serde_json::to_vec(&forged).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap()
        .sequence;
    for (seq, expected) in [(junk_seq, &junk), (recipient_seq, &wrong_recipient)] {
        let (status, _, value) = dead_http(&f, "POST", &format!("/dead/{seq}/replay"), &jwt, &key).await;
        assert_eq!((status, value["code"].as_str()), (StatusCode::CONFLICT, Some("refused")), "{value}");
        assert_eq!(ants_daemon::delivery::dead::get(&stream, seq).await.unwrap(), *expected);
    }
    for action in ["replay", "drop"] {
        let (status, _, value) = dead_http(&f, "POST", &format!("/dead/{forged_seq}/{action}"), &jwt, &key).await;
        assert_eq!((status, value["code"].as_str()), (StatusCode::NOT_FOUND, Some("not_found")), "{value}");
        let stored = stream.get_raw_message(forged_seq).await.unwrap();
        assert_eq!(stored.subject.as_str(), ants_proto::subject::dead(&ant));
        assert_eq!(serde_json::from_slice::<ants_proto::DeadLetter>(&stored.payload).unwrap(), forged);
    }
}

async fn queue_http(
    f: &Fixture,
    request: &ants_proto::CancelRequest,
    jwt: &str,
    key: &KeyPair,
) -> (StatusCode, HeaderMap, Value) {
    let path = f.path("/queue");
    let body = serde_json::to_vec(request).unwrap();
    let mut http = signed("POST", &path, jwt, key, &body);
    http.headers_mut().insert("idempotency-key", request.id.to_string().parse().unwrap());
    f.call(http).await
}

#[tokio::test]
async fn human_queue_http_withdraws_directly_and_refuses_existing_marks_and_forged_requests() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    js.create_key_value(ants_daemon::hub::kept_config(ants_proto::ATTEMPTS_BUCKET)).await.unwrap();
    js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let ant = "dev-a".parse().unwrap();
    let human = "alice".parse().unwrap();
    let thread = ants_proto::ThreadId::generate();
    let envelope = ants_proto::Envelope::on_thread(thread.clone(), human, ant, "waiting");
    let ant = &envelope.to;
    let human = &envelope.from;
    let kv = ants_daemon::records::direct_kv::DirectKv::new(&js, None, ants_proto::ATTEMPTS_BUCKET).await.unwrap();
    let request = ants_proto::CancelRequest::new(ant.clone(), thread.clone(), human.clone()).withdrawing(envelope.id);
    let (status, _, value) = queue_http(&f, &request, &jwt, &key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["cancelled"], true);
    let stored: ants_proto::MessageMark =
        serde_json::from_slice(&kv.get(ants_proto::message_mark_key(ant, &envelope.id)).await.unwrap().unwrap())
            .unwrap();
    assert!(matches!(stored, ants_proto::MessageMark::Withdrawn { by, on_behalf_of: None, .. } if by == *human));
    let duplicate = ants_proto::CancelRequest { id: Uuid::now_v7(), ..request.clone() };
    let (status, _, value) = queue_http(&f, &duplicate, &jwt, &key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["cancelled"], true);
    let (status, _, value) = queue_http(&f, &request, &jwt, &key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["cancelled"], true);
    let forged = ants_proto::CancelRequest { by: "bob".parse().unwrap(), id: Uuid::now_v7(), ..request.clone() };
    let (status, _, value) = queue_http(&f, &forged, &jwt, &key).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{value}");
    assert_eq!(value["code"], "not_yours");
    let retry_id = Uuid::now_v7();
    let client = js.client();
    let mut requests = ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::queue(ant)).await.unwrap();
    let mut answers = ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::queued(ant)).await.unwrap();
    client.flush().await.unwrap();
    let daemon = tokio::spawn({
        let client = client.clone();
        let ant = ant.clone();
        let thread = thread.clone();
        async move {
            for n in 0..2 {
                let message = requests.next().await.unwrap();
                let request: ants_proto::QueueRequest = serde_json::from_slice(&message.payload).unwrap();
                assert_eq!(request.check_subject(&message.subject), Ok(()));
                let mut answer = request.answer(Vec::new(), None, None);
                client
                    .publish(
                        ants_proto::subject::queued(&"dev-b".parse().unwrap()),
                        serde_json::to_vec(&answer).unwrap().into(),
                    )
                    .await
                    .unwrap();
                answer.ant = "dev-b".parse().unwrap();
                client.publish(request.reply_subject(), serde_json::to_vec(&answer).unwrap().into()).await.unwrap();
                answer.ant = ant.clone();
                if n == 1 {
                    answer.messages.push(ants_proto::QueuedMessage {
                        id: retry_id,
                        thread_id: thread.clone(),
                        from: "alice".parse().unwrap(),
                        channel: None,
                        sent_at: Utc::now(),
                        seq: ants_proto::LogSeq::of_stream(1),
                        running: false,
                        harness_wait: None,
                        ahead: 0,
                        redelivery: false,
                    });
                }
                client.publish(request.reply_subject(), serde_json::to_vec(&answer).unwrap().into()).await.unwrap();
                client.flush().await.unwrap();
            }
        }
    });
    let missing = ants_proto::CancelRequest::new(ant.clone(), thread, human.clone()).withdrawing(Uuid::now_v7());
    let (status, _, value) = queue_http(&f, &missing, &jwt, &key).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{value}");
    assert_eq!(value["code"], "not_found");
    assert!(kv.get(ants_proto::message_mark_key(ant, &missing.withdraw.unwrap())).await.unwrap().is_none());
    while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(50), answers.next()).await {}
    queue_http_existing_marks(&f, &kv, &jwt, &key, &request, retry_id).await;
    daemon.await.unwrap();
}

async fn queue_http_existing_marks(
    f: &Fixture,
    kv: &ants_daemon::records::direct_kv::DirectKv,
    jwt: &str,
    key: &KeyPair,
    request: &ants_proto::CancelRequest,
    retry_id: Uuid,
) {
    let ant = &request.ant;
    let human = &request.by;
    let thread = &request.thread_id;
    for (name, mark) in [
        ("started", ants_proto::MessageMark::Started { thread_id: thread.clone(), at: Utc::now() }),
        ("finished", ants_proto::MessageMark::Finished { thread_id: thread.clone(), at: Utc::now() }),
        (
            "retrying",
            ants_proto::MessageMark::Retrying {
                thread_id: thread.clone(),
                at: Utc::now(),
                held: Some(ants_proto::Hold::ProviderLimit),
            },
        ),
    ] {
        let id = if name == "retrying" { retry_id } else { Uuid::now_v7() };
        kv.put(ants_proto::message_mark_key(ant, &id), serde_json::to_vec(&mark).unwrap()).await.unwrap();
        let req = ants_proto::CancelRequest::new(ant.clone(), thread.clone(), human.clone()).withdrawing(id);
        let (status, _, value) = queue_http(f, &req, jwt, key).await;
        assert_eq!(status, StatusCode::OK, "{name}: {value}");
        if name == "retrying" {
            assert_eq!(value["cancelled"], true);
            let stored: ants_proto::MessageMark =
                serde_json::from_slice(&kv.get(ants_proto::message_mark_key(ant, &id)).await.unwrap().unwrap())
                    .unwrap();
            assert!(matches!(
                stored,
                ants_proto::MessageMark::Withdrawn { held: Some(ants_proto::Hold::ProviderLimit), .. }
            ));
            continue;
        }
        assert_eq!(value["cancelled"], false, "{name}");
        assert_eq!(value["mark"], serde_json::to_value(&mark).unwrap(), "{name}");
        assert_eq!(
            serde_json::from_slice::<ants_proto::MessageMark>(
                &kv.get(ants_proto::message_mark_key(ant, &id)).await.unwrap().unwrap()
            )
            .unwrap(),
            mark
        );
    }
}

#[tokio::test]
async fn assistant_queue_http_forwards_withdrawals_and_checks_the_reply_subject() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    f.with_bus(&nats).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "pa", "assistant");
    let ant = "dev-a".parse().unwrap();
    let thread = ants_proto::ThreadId::generate();
    let request = ants_proto::CancelRequest::new(ant, thread.clone(), "pa".parse().unwrap())
        .for_human("alice".parse().unwrap())
        .withdrawing(Uuid::now_v7());
    let mut calls = ants_daemon::bus::relayed::subscribe(&client, request.subject()).await.unwrap();
    client.flush().await.unwrap();
    let daemon = tokio::spawn({
        let client = client.clone();
        let request = request.clone();
        async move {
            let message = calls.next().await.unwrap();
            let received: ants_proto::CancelRequest = serde_json::from_slice(&message.payload).unwrap();
            assert_eq!(received, request);
            assert_eq!(received.check_subject(&message.subject), Ok(()));
            let mut forged = request.answer(true);
            forged.ant = "dev-b".parse().unwrap();
            client.publish(request.reply_subject(), serde_json::to_vec(&forged).unwrap().into()).await.unwrap();
            client
                .publish(
                    ants_proto::subject::cancelled(&"dev-b".parse().unwrap(), &thread),
                    serde_json::to_vec(&request.answer(true)).unwrap().into(),
                )
                .await
                .unwrap();
            let answer = request.answer(true);
            client.publish(answer.subject(), serde_json::to_vec(&answer).unwrap().into()).await.unwrap();
            client.flush().await.unwrap();
        }
    });
    let (status, _, value) = queue_http(&f, &request, &jwt, &key).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["cancelled"], true);
    daemon.await.unwrap();
    let forged =
        ants_proto::CancelRequest { id: Uuid::now_v7(), on_behalf_of: Some("bob".parse().unwrap()), ..request };
    let (status, _, value) = queue_http(&f, &forged, &jwt, &key).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{value}");
    assert_eq!(value["code"], "not_yours");
}

#[tokio::test]
async fn task_routes_keep_the_keeper_and_read_bus_snapshots() {
    use ants_proto::{Requester, TaskDraft, TaskOp, TaskReadReply, TaskReply, TaskRequest};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    let revision = task_stores(&js).await;
    let (port, running) = task_service(&f, &nats.url).await;
    let human_key = KeyPair::new_user();
    let human_jwt = f.jwt(&human_key, "alice", "human");
    let by = Requester::Human("alice".parse().unwrap());
    let request = TaskRequest::new(
        &by,
        TaskOp::Create { board: "demo".parse().unwrap(), parent: None, draft: TaskDraft::new("first", 2) },
    );
    let path = f.path("/tasks/requests");
    let body = serde_json::to_vec(&request).unwrap();
    let call =
        async |method: &str, path: &str, body: &[u8]| task_call(port, &human_jwt, &human_key, method, path, body).await;
    let (status, _, value) = call("POST", &path, &body).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let reply: TaskReply = serde_json::from_value(value).unwrap();
    let ants_proto::TaskOutcome::Applied { task, last } = &reply.outcome else { panic!("{reply:?}") };
    assert_eq!(*last, 1);
    assert_eq!(call("POST", &path, &body).await.2, serde_json::to_value(&reply).unwrap());
    let (status, headers, value) = call("GET", &f.path(&format!("/tasks/{task}")), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(headers["etag"], format!("\"{last}\""));
    assert_eq!(value["title"], "first");
    let (status, _, value) = call("GET", &f.path("/boards"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["prefix"], "demo");
    let (status, headers, value) = call("GET", &f.path("/boards/demo"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(headers["etag"], format!("\"{revision}\""));
    assert_eq!(value["title"], "Demo");
    let (status, _, value) = call("GET", &f.path("/boards/demo/tasks"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["id"], task.to_string());
    let (status, _, value) = call("GET", &f.path("/queue/alice"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"], json!([]));
    let (status, _, value) = call("GET", &f.path(&format!("/tasks/{task}/why")), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let reply: TaskReadReply = serde_json::from_value(value).unwrap();
    assert!(matches!(reply.outcome, ants_proto::TaskReadOutcome::TaskWhy(_)));
    let (status, _, value) = call("GET", &f.path("/milestones"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["milestones"], json!([]));
    let (status, _, value) = call("GET", &f.path("/milestones/ms-demo"), b"").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{value}");
    let (status, _, value) = call("GET", &f.path("/tasks/demo-zzz"), b"").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{value}");
    let (status, _, value) = call("GET", &f.path("/boards/demo/tasks?limit=0"), b"").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
    let (status, _, value) = call("GET", &f.path("/boards/demo/tasks?cursor=invalid"), b"").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_cursor")));
    let change = TaskRequest::new(
        &by,
        TaskOp::Change { task: task.clone(), change: ants_proto::TaskChange::Noted { note: "bus".into() } },
    );
    let outcome = ants_daemon::tasks::keeper::request(&client, &change).await.unwrap().unwrap();
    assert!(matches!(&outcome, ants_proto::TaskOutcome::Applied { last: 2, .. }));
    let (status, _, value) = call("POST", &path, &serde_json::to_vec(&change).unwrap()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["outcome"], serde_json::to_value(outcome).unwrap());
    let (status, headers, value) = call("GET", &f.path(&format!("/tasks/{task}")), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(headers["etag"], "\"2\"");
    assert_eq!(value["id"], task.to_string());
    let kv = ants_daemon::records::direct_kv::DirectKv::whole(&js, None, ants_proto::TASKS_BUCKET).await.unwrap();
    let (value, _) = kv.lookup_last(&task.key()).await.unwrap();
    let ants_daemon::records::direct_kv::Lookup::Value(value) = value else { panic!("missing task") };
    let stored = ants_proto::TaskRecord::read(&value, &task.key(), 2).unwrap();
    assert!(matches!(&stored.event.change, ants_proto::TaskChange::Noted { note } if note == "bus"));
    task_streams(&f, port, &human_jwt, &human_key, &by, task, &path).await;
    running.abort();
    let _ = running.await;
}

#[tokio::test]
async fn board_questions_are_scoped_to_task_threads_and_valid_cross_human_answers() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client.clone());
    task_stores(&js).await;
    ants_daemon::bus::ensure_stream(&js).await.unwrap();
    let (port, running) = task_service(&f, &nats.url).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let tasks = js.get_key_value(ants_proto::TASKS_BUCKET).await.unwrap();
    let humans = js.get_key_value(ants_proto::HUMANS_BUCKET).await.unwrap();
    for name in ["alice", "bob"] {
        let human = HumanEntry::new(name.parse().unwrap());
        humans.put(name, serde_json::to_vec(&human).unwrap().into()).await.unwrap();
    }
    let thread = ThreadId::generate();
    let task = "demo-a".parse().unwrap();
    let event = ants_proto::TaskEvent {
        task,
        by: "alice".parse().unwrap(),
        at: Utc::now(),
        fence: None,
        request: None,
        change: ants_proto::TaskChange::Created { draft: ants_proto::TaskDraft::new("first", 2) },
    };
    let mut task = ants_proto::Task::apply(None, &event).unwrap();
    task.threads.push(ants_proto::TaskThread {
        assignee: ants_proto::Assignee::Ant { ant: "dev-a".parse().unwrap() },
        thread: thread.clone(),
        channel: None,
    });
    tasks.put("demo.a", serde_json::to_vec(&ants_proto::TaskRecord { event, task }).unwrap().into()).await.unwrap();
    let question = |thread: &ThreadId, to: &str, text: &str| {
        let q = ants_proto::Question::new(text, &["yes".into(), "no".into()], true).unwrap();
        ants_proto::Envelope::asking(thread.clone(), "dev-a".parse().unwrap(), to.parse().unwrap(), q)
    };
    let first = question(&thread, "alice", "ship?");
    let second = question(&thread, "bob", "tag?");
    let foreign = question(&ThreadId::generate(), "alice", "not a task");
    for message in [&first, &second, &foreign] {
        ants_daemon::bus::publish(&js, message).await.unwrap();
    }
    let mut invalid =
        ants_proto::Envelope::answering(&first, "alice".parse().unwrap(), vec![ants_proto::Pick::option(1)]).unwrap();
    invalid.thread_id = ThreadId::generate();
    ants_daemon::bus::publish(&js, &invalid).await.unwrap();
    let path = f.path("/boards/demo/questions?limit=1");
    let (status, _, value) = task_call(port, &jwt, &key, "GET", &path, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["id"].as_str(), Some(first.id.to_string().as_str()));
    let cursor = value["next_cursor"].as_str().unwrap();
    let second_path = format!("{path}&cursor={cursor}");
    let (status, _, value) = task_call(port, &jwt, &key, "GET", &second_path, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["id"].as_str(), Some(second.id.to_string().as_str()));
    assert!(value.get("next_cursor").is_none());
    let bob: UserId = "bob".parse().unwrap();
    let sender: UserId = "dev-a".parse().unwrap();
    for subject in [ants_proto::subject::inbox(&bob, &sender), ants_proto::subject::inbox(&sender, &bob)] {
        js.publish(subject, b"not JSON".to_vec().into()).await.unwrap().await.unwrap();
        let (status, _, value) = task_call(port, &jwt, &key, "GET", &f.path("/boards/demo/questions"), b"").await;
        assert_eq!(status, StatusCode::OK, "{value}");
        assert_eq!(value["items"].as_array().unwrap().len(), 2);
        let (status, _, value) = task_call(port, &jwt, &key, "GET", &f.path("/boards/demo/tasks"), b"").await;
        assert_eq!(status, StatusCode::OK, "{value}");
    }
    let (status, _, value) = task_call(port, &jwt, &key, "GET", &f.path("/boards/missing/questions"), b"").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::NOT_FOUND, Some("not_found")));
    let (status, _, value) =
        task_call(port, &jwt, &key, "GET", &f.path("/boards/demo/questions?cursor=invalid"), b"").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_cursor")));
    let answer =
        ants_proto::Envelope::answering(&first, "alice".parse().unwrap(), vec![ants_proto::Pick::option(1)]).unwrap();
    ants_daemon::bus::publish(&js, &answer).await.unwrap();
    let (status, _, value) = task_call(port, &jwt, &key, "GET", &f.path("/boards/demo/questions"), b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["items"].as_array().unwrap().len(), 1);
    assert_eq!(value["items"][0]["id"], second.id.to_string());
    board_question_assistant(&f, &js, port, (&jwt, &key), &humans, &second, (&bob, &sender)).await;
    running.abort();
    let _ = running.await;
}

async fn board_question_assistant(
    f: &Fixture,
    js: &async_nats::jetstream::Context,
    port: u16,
    reader: (&str, &KeyPair),
    humans: &async_nats::jetstream::kv::Store,
    second: &ants_proto::Envelope,
    people: (&UserId, &UserId),
) {
    let (jwt, key) = reader;
    let (bob, sender) = people;
    let assistant_key = KeyPair::new_user();
    let assistant: UserId = "dev-b".parse().unwrap();
    let assistant_jwt = home_assistant_jwt(f, &assistant_key, &assistant, bob);
    let bob_key = KeyPair::new_user();
    let bob_jwt = f.jwt(&bob_key, "bob", "human");
    let grant = signed_home_grant(bob, Some(assistant.clone()), &bob_jwt, &bob_key);
    let devices = js.get_key_value(ants_proto::DEVICES_BUCKET).await.unwrap();
    humans.put(grant.key(), serde_json::to_vec(&grant).unwrap().into()).await.unwrap();
    devices
        .put(
            ants_proto::assistant_record_key(&assistant),
            serde_json::to_vec(&AssistantRecord { jwt: assistant_jwt }).unwrap().into(),
        )
        .await
        .unwrap();
    js.publish(ants_proto::subject::inbox(sender, &assistant), b"not JSON".to_vec().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let mut forged =
        ants_proto::Envelope::answering(second, assistant.clone(), vec![ants_proto::Pick::option(1)]).unwrap();
    forged.on_behalf_of = Some("alice".parse().unwrap());
    ants_daemon::bus::publish(js, &forged).await.unwrap();
    let (_, _, value) = task_call(port, jwt, key, "GET", &f.path("/boards/demo/questions"), b"").await;
    assert_eq!(value["items"].as_array().unwrap().len(), 1);
    let mut valid =
        ants_proto::Envelope::answering(second, assistant.clone(), vec![ants_proto::Pick::option(1)]).unwrap();
    valid.on_behalf_of = Some(bob.clone());
    ants_daemon::bus::publish(js, &valid).await.unwrap();
    let (_, _, value) = task_call(port, jwt, key, "GET", &f.path("/boards/demo/questions"), b"").await;
    assert_eq!(value["items"], json!([]));
    let ant = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant, "dev-a", "ant");
    assert_eq!(
        task_call(port, &ant_jwt, &ant, "GET", &f.path("/boards/demo/questions"), b"").await.0,
        StatusCode::FORBIDDEN
    );
    devices.put(ants_proto::assistant_record_key(&assistant), b"bad".to_vec().into()).await.unwrap();
    let (status, _, value) = task_call(port, jwt, key, "GET", &f.path("/boards/demo/questions"), b"").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")));
}

async fn task_history_records(f: &Fixture, port: u16, jwt: &str, key: &KeyPair) -> ants_proto::TaskId {
    use ants_proto::{Requester, TaskChange, TaskDraft, TaskOp, TaskRequest};
    let request = TaskRequest::new(
        &Requester::Human("alice".parse().unwrap()),
        TaskOp::Create { board: "demo".parse().unwrap(), parent: None, draft: TaskDraft::new("history", 2) },
    );
    let (status, _, value) =
        task_call(port, jwt, key, "POST", &f.path("/tasks/requests"), &serde_json::to_vec(&request).unwrap()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let reply: ants_proto::TaskReply = serde_json::from_value(value).unwrap();
    let ants_proto::TaskOutcome::Applied { task, .. } = reply.outcome else { panic!("{reply:?}") };
    for note in ["one", "two"] {
        let request = TaskRequest::new(
            &Requester::Human("alice".parse().unwrap()),
            TaskOp::Change { task: task.clone(), change: TaskChange::Noted { note: note.into() } },
        );
        let (status, _, value) =
            task_call(port, jwt, key, "POST", &f.path("/tasks/requests"), &serde_json::to_vec(&request).unwrap()).await;
        assert_eq!(status, StatusCode::OK, "{value}");
    }
    task
}

async fn assert_task_history_roles(f: &Fixture, port: u16, task: &ants_proto::TaskId) {
    let history = f.path(&format!("/tasks/{task}/history"));
    for (name, role) in [
        ("bob", "human"),
        ("admin", "admin"),
        ("web", "web"),
        ("dev-a", "ant"),
        ("assistant", "assistant"),
        ("forge", "forge"),
        ("keeper", "keeper"),
        ("server", "server"),
    ] {
        let reader = KeyPair::new_user();
        let jwt = f.jwt(&reader, name, role);
        let (status, _, value) = task_call(port, &jwt, &reader, "GET", &history, b"").await;
        assert_eq!(status, StatusCode::OK, "{role}: {value}");
        assert_eq!(value["items"].as_array().unwrap().len(), 3);
    }
    let signer = KeyPair::new_user();
    let jwt = f.jwt(&signer, "signer", "signer");
    assert_eq!(task_call(port, &jwt, &signer, "GET", &history, b"").await.0, StatusCode::FORBIDDEN);
}

async fn assert_task_history_limits(f: &Fixture, port: u16, jwt: &str, key: &KeyPair, task: &ants_proto::TaskId) {
    let path = f.path(&format!("/tasks/{task}/history"));
    let (status, _, value) = task_call(port, jwt, key, "GET", &format!("{path}?limit=2"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let cursor = value["next_cursor"].as_str().unwrap();
    let (status, _, value) = task_call(port, jwt, key, "GET", &format!("{path}?cursor={cursor}&limit=500"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 1);
    assert_eq!(value["items"][0]["seq"], 3);
    assert!(value.get("next_cursor").is_none());
    let (status, _, value) = task_call(port, jwt, key, "GET", &f.path("/boards/demo/tasks?limit=1"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert!(value.get("next_cursor").is_none());
    for (id, expected) in [("demo-missing", StatusCode::NOT_FOUND), ("not_a_task", StatusCode::BAD_REQUEST)] {
        let (status, _, value) = task_call(port, jwt, key, "GET", &f.path(&format!("/tasks/{id}/history")), b"").await;
        assert_eq!(status, expected, "{value}");
    }
}

async fn assert_task_history_foreign_page(f: &Fixture, port: u16, jwt: &str, key: &KeyPair, task: &ants_proto::TaskId) {
    let (status, _, value) = task_call(port, jwt, key, "GET", &f.path("/boards/demo/tasks?limit=1"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let cursor = value["next_cursor"].as_str().unwrap();
    let path = f.path(&format!("/tasks/{task}/history?cursor={cursor}"));
    let (status, _, value) = task_call(port, jwt, key, "GET", &path, b"").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_cursor")));
}

#[tokio::test]
async fn task_history_pages_stored_events_for_task_readers_and_fence_cursors() {
    use ants_proto::{Requester, TaskChange, TaskDraft, TaskEvent, TaskOp, TaskRequest, api::TaskHistoryPage};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    task_stores(&js).await;
    let (port, running) = task_service(&f, &nats.url).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let task = task_history_records(&f, port, &jwt, &key).await;
    let history = format!("/tasks/{task}/history");
    let get = async |jwt: &str, key: &KeyPair, suffix: &str| {
        task_call(port, jwt, key, "GET", &f.path(&format!("{history}{suffix}")), b"").await
    };
    let (status, _, value) = get(&jwt, &key, "?limit=1").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let first: TaskHistoryPage = serde_json::from_value(value).unwrap();
    assert_eq!((first.task.id, first.last), (task.clone(), 3));
    assert!(matches!(&first.items[0].event, TaskEvent { change: TaskChange::Created { .. }, .. }));
    assert_eq!(first.items[0].seq, 1);
    assert_eq!(first.events, first.items.iter().cloned().map(Into::into).collect::<Vec<_>>());
    let cursor = first.next_cursor.unwrap();
    let (status, _, value) = get(&jwt, &key, &format!("?limit=1&cursor={cursor}")).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let second: TaskHistoryPage = serde_json::from_value(value).unwrap();
    assert_eq!(second.items[0].seq, 2);
    assert!(matches!(&second.items[0].event, TaskEvent { change: TaskChange::Noted { note }, .. } if note == "one"));
    let cursor = second.next_cursor.unwrap();
    let (status, _, value) = get(&jwt, &key, &format!("?limit=1&cursor={cursor}")).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let third: TaskHistoryPage = serde_json::from_value(value).unwrap();
    assert_eq!(third.items[0].seq, 3);
    assert!(matches!(&third.items[0].event, TaskEvent { change: TaskChange::Noted { note }, .. } if note == "two"));
    assert!(third.next_cursor.is_none());
    let (status, _, value) = get(&jwt, &key, "").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"].as_array().unwrap().len(), 3);
    assert!(value.get("next_cursor").is_none());
    assert_task_history_roles(&f, port, &task).await;
    assert_task_history_limits(&f, port, &jwt, &key, &task).await;
    for suffix in ["?limit=0", "?limit=501", "?limit=no"] {
        let (status, _, value) = get(&f.jwt(&key, "alice", "human"), &key, suffix).await;
        assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_request")));
    }
    let (status, _, value) = get(&f.jwt(&key, "alice", "human"), &key, "?cursor=invalid").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_cursor")));
    let (status, _, value) = get(&f.jwt(&key, "alice", "human"), &key, &format!("?cursor={cursor}")).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let other = KeyPair::new_user();
    let jwt = f.jwt(&other, "alice", "human");
    assert_eq!(get(&jwt, &other, &format!("?cursor={cursor}")).await.0, StatusCode::BAD_REQUEST);
    let (status, _, value) = task_call(
        port,
        &f.jwt(&key, "alice", "human"),
        &key,
        "GET",
        &f.path(&format!("/tasks/demo-other/history?cursor={cursor}")),
        b"",
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{value}");
    let request = TaskRequest::new(
        &Requester::Human("alice".parse().unwrap()),
        TaskOp::Create { board: "demo".parse().unwrap(), parent: None, draft: TaskDraft::new("second", 2) },
    );
    let (status, _, value) = task_call(
        port,
        &f.jwt(&key, "alice", "human"),
        &key,
        "POST",
        &f.path("/tasks/requests"),
        &serde_json::to_vec(&request).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let reply: ants_proto::TaskReply = serde_json::from_value(value).unwrap();
    let ants_proto::TaskOutcome::Applied { task: other, .. } = reply.outcome else { panic!("{reply:?}") };
    let (status, _, value) = task_call(
        port,
        &f.jwt(&key, "alice", "human"),
        &key,
        "GET",
        &f.path(&format!("/tasks/{other}/history?cursor={cursor}")),
        b"",
    )
    .await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_cursor")));
    assert_task_history_foreign_page(&f, port, &f.jwt(&key, "alice", "human"), &key, &task).await;
    let kv = js.get_key_value(ants_proto::TASKS_BUCKET).await.unwrap();
    kv.put(task.key(), b"broken".as_slice().into()).await.unwrap();
    let (status, _, value) = get(&f.jwt(&key, "alice", "human"), &key, "").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{value}");
    js.delete_stream(ants_proto::subject::kv_stream(ants_proto::TASKS_BUCKET)).await.unwrap();
    let (status, _, value) =
        task_call(port, &f.jwt(&key, "alice", "human"), &key, "GET", &f.path(&format!("/tasks/{other}/history")), b"")
            .await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")));
    running.abort();
    let _ = running.await;
}

/// A keeper's stored record of a first approval missing for over ten verified minutes, private fields included.
fn missing_review_record(task: &ants_proto::TaskId) -> Value {
    json!({
        "assessment": {
            "key": {
                "task": task, "origin": "https://hub.example", "account": "quang", "repo": "ants", "number": 7,
                "head": "abcdef"
            },
            "disposition": "gap", "reason": "missing_aspects",
            "missing": [{"aspect": "code", "reason": "private-reason"}],
            "lost_approval": null, "approval_only": null, "covered_at": null, "source": "private-source"
        },
        "episode": "episode-1", "ended": false, "duration": ants_proto::REVIEW_BLOCKER_AFTER_NS + 1,
        "last_sample": null, "last_server": null, "session": "private-session", "task_cursor": 1, "board_cursor": 1,
        "task_revision": 1, "board_revision": 1, "child_revisions": {}, "forge_revision": 1, "aliases_revision": 0,
        "watermark": null, "timer_evidence": {"private-timer": "x"}, "receipts": {"private-receipt": "x"},
        "dispatch_obstacles": {"code": {"reason": "private-obstacle", "inputs": "private-inputs"}}
    })
}

#[tokio::test]
async fn review_blockers_are_read_for_a_task_a_board_or_all_and_refused_by_name() {
    use ants_proto::{
        Requester, TaskDraft, TaskId, TaskOp, TaskReadDenial, TaskReadOutcome, TaskReadReply, TaskRequest,
    };
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    task_stores(&js).await;
    let boards = js.get_key_value(ants_proto::BOARDS_BUCKET).await.unwrap();
    let mut other: Value = serde_json::from_slice(&boards.guarded_get("demo").await.unwrap().unwrap()).unwrap();
    other["prefix"] = "other".into();
    boards.put("other", serde_json::to_vec(&other).unwrap().into()).await.unwrap();
    let (port, running) = task_service(&f, &nats.url).await;
    let key = KeyPair::new_user();
    let issued = u64::try_from(Utc::now().timestamp()).unwrap() - 20;
    let jwt = f.jwt_at(&key, "alice", "human", issued);
    let get = async |jwt: &str, key: &KeyPair, tail: &str| {
        let (status, headers, value) =
            task_call(port, jwt, key, "GET", &f.path(&format!("/review-blockers{tail}")), b"").await;
        (status, headers.contains_key("etag"), value)
    };
    let create = async |board: &str| {
        let op = TaskOp::Create { board: board.parse().unwrap(), parent: None, draft: TaskDraft::new("first", 2) };
        let request = TaskRequest::new(&Requester::Human("alice".parse().unwrap()), op);
        let body = serde_json::to_vec(&request).unwrap();
        let (status, _, value) = task_call(port, &jwt, &key, "POST", &f.path("/tasks/requests"), &body).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        match serde_json::from_value::<ants_proto::TaskReply>(value).unwrap().outcome {
            ants_proto::TaskOutcome::Applied { task, .. } => task,
            refused => panic!("{refused:?}"),
        }
    };
    let (task, elsewhere) = (create("demo").await, create("other").await);

    // Evidence that cannot be read is unavailable, never an empty answer.
    for tail in [String::new(), "?board=demo".into(), format!("?task={task}")] {
        let (status, _, value) = get(&jwt, &key, &tail).await;
        assert_eq!((status, &value["code"]), (StatusCode::SERVICE_UNAVAILABLE, &json!("unavailable")), "{tail}");
    }

    let bucket =
        async_nats::jetstream::kv::Config { bucket: ants_proto::FORGE_CURSORS_BUCKET.into(), ..Default::default() };
    let evidence = js.create_key_value(bucket).await.unwrap();
    for task in [&task, &elsewhere] {
        let record = serde_json::to_vec(&missing_review_record(task)).unwrap();
        evidence.put(format!("first_review.{}", task.key()), record.into()).await.unwrap();
    }
    let read = async |tail: &str| {
        let (status, etag, value) = get(&jwt, &key, tail).await;
        assert_eq!((status, etag), (StatusCode::OK, false), "{tail}: {value}");
        assert!(!value.to_string().contains("private-"), "{value}");
        let reply: TaskReadReply = serde_json::from_value(value).unwrap();
        assert_eq!((reply.by.as_str(), reply.route), ("alice", ants_proto::TaskReadRoute::Person));
        reply.outcome
    };
    let tasks = async |tail: &str| match read(tail).await {
        TaskReadOutcome::ReviewBlockers { reviews } => reviews.into_iter().map(|r| r.task).collect::<Vec<TaskId>>(),
        other => panic!("{tail}: {other:?}"),
    };
    assert_eq!(tasks("").await, [task.clone(), elsewhere.clone()]);
    assert_eq!(tasks("?board=demo").await, std::slice::from_ref(&task));
    assert_eq!(tasks(&format!("?task={elsewhere}")).await, std::slice::from_ref(&elsewhere));
    assert_eq!(tasks(&format!("?board=demo&task={task}")).await, std::slice::from_ref(&task));
    let (_, _, value) = get(&jwt, &key, &format!("?task={task}")).await;
    assert_eq!(value["outcome"], "review_blockers");
    assert_eq!(
        value["reviews"],
        json!([{
            "task": task, "episode": "episode-1", "pull_request": "https://hub.example/quang/ants#7",
            "head": "abcdef", "verified_nanos": ants_proto::REVIEW_BLOCKER_AFTER_NS + 1, "status": "gap",
            "cause_code": "missing_aspects", "cause": "first approval still missing; missing: code",
            "next_safe_action":
                format!("Check `ants task show {task}` and the pull request; request or reopen the missing review")
        }])
    );

    // The keeper names what it does not hold, as for why a task waits; a malformed selector never reaches it.
    let missing = |what: &str| TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: what.into() });
    assert_eq!(read("?board=absent").await, missing("board absent"));
    assert_eq!(read("?task=demo-zzz").await, missing("task demo-zzz"));
    let mismatch = read(&format!("?board=other&task={task}")).await;
    assert!(matches!(mismatch, TaskReadOutcome::Denied(TaskReadDenial::Invalid { .. })), "{mismatch:?}");
    for tail in ["?board=Not%20a%20board", "?board=", "?task=demo"] {
        let (status, _, value) = get(&jwt, &key, tail).await;
        assert_eq!((status, &value["code"]), (StatusCode::BAD_REQUEST, &json!("invalid_request")), "{tail}");
    }

    // The device's newer role fences the credentials it replaced.
    let device = principal(&f, &key, &jwt).device.unwrap();
    let renewed = KeyPair::new_user();
    let web = f.jwt_device(&renewed, "alice", "web", issued + 10, device);
    assert_eq!(get(&web, &renewed, "?board=demo").await.0, StatusCode::OK);
    let (status, _, value) = get(&jwt, &key, "?board=demo").await;
    assert_eq!((status, &value["code"]), (StatusCode::CONFLICT, &json!("fenced")), "{value}");
    running.abort();
    let _ = running.await;
}

#[tokio::test]
async fn task_milestone_and_queue_scopes_keep_populated_snapshots_and_live_changes() {
    use ants_proto::{MilestoneOp, Requester, TaskDraft, TaskOp, TaskRequest};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    task_stores(&js).await;
    let humans = js.get_key_value(ants_proto::HUMANS_BUCKET).await.unwrap();
    let human = ants_proto::HumanEntry::new("alice".parse().unwrap());
    humans.put(human.key(), serde_json::to_vec(&human).unwrap().into()).await.unwrap();
    let (port, running) = task_service(&f, &nats.url).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let by = Requester::Human("alice".parse().unwrap());
    let path = f.path("/tasks/requests");
    let call = async |method: &str, path: &str, body: &[u8]| task_call(port, &jwt, &key, method, path, body).await;
    let write = async |op| {
        let request = TaskRequest::new(&by, op);
        let (status, _, value) = call("POST", &path, &serde_json::to_vec(&request).unwrap()).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        serde_json::from_value::<ants_proto::TaskReply>(value).unwrap().outcome
    };
    let task =
        match write(TaskOp::Create { board: "demo".parse().unwrap(), parent: None, draft: TaskDraft::new("first", 2) })
            .await
        {
            ants_proto::TaskOutcome::Applied { task, .. } => task,
            other => panic!("{other:?}"),
        };
    let milestone = match write(TaskOp::Milestone(MilestoneOp::Create {
        name: "Release".into(),
        board: "demo".parse().unwrap(),
        release_version: None,
        local_owner: None,
    }))
    .await
    {
        ants_proto::TaskOutcome::MilestoneApplied { milestone, .. } => milestone,
        other => panic!("{other:?}"),
    };
    let detail = f.path(&format!("/milestones/{milestone}?board=demo&task_scope=all"));
    task_milestone_detail(&f, port, &jwt, &key, &detail, &milestone).await;
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let scopes = format!(
        "{}?stream={}&scope=queue%3Aalice&scope=milestones&scope=milestone%3A{milestone}",
        f.path("/events"),
        Uuid::new_v4()
    );
    let mut response = sender.send_request(signed("GET", &scopes, &jwt, &key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let (name, _) = task_event(response.body_mut()).await;
    assert_eq!(name, "retry");
    let cursors = task_scope_snapshots(response.body_mut(), &milestone).await;
    let scope =
        MilestoneOp::ScopeAdd { milestone: milestone.clone(), tasks: vec![task.clone()], blocker: true, reason: None };
    assert!(matches!(write(TaskOp::Milestone(scope)).await, ants_proto::TaskOutcome::MilestoneApplied { .. }));
    let mut changed = std::collections::BTreeSet::new();
    while changed.len() < 2 {
        let (name, event) = task_event(response.body_mut()).await;
        if name == "change"
            && event["scope"].as_str().is_some_and(|scope| scope.starts_with("milestone"))
            && event["body"]["boards"][0]["tasks"].as_array().is_some_and(Vec::is_empty)
        {
            continue;
        }
        assert_eq!(name, "change");
        let scope = event["scope"].as_str().unwrap().to_owned();
        assert!(scope == "milestones" || scope == format!("milestone:{milestone}"), "{scope}");
        assert_eq!(event["key"], milestone.to_string());
        assert_eq!(event["body"]["boards"][0]["tasks"][0]["id"], task.to_string());
        assert_eq!(event["rev"], event["body"]["log_seq"]);
        changed.insert(scope);
    }
    let (mut replay_sender, replay_conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let replay_connection = tokio::spawn(replay_conn);
    let scope = format!("{}?stream={}&scope=milestone%3A{milestone}", f.path("/events"), Uuid::new_v4());
    let mut reconnect = signed("GET", &scope, &jwt, &key, b"");
    reconnect.headers_mut().insert("last-event-id", cursors[&format!("milestone:{milestone}")].parse().unwrap());
    let mut replay = replay_sender.send_request(reconnect).await.unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(task_event(replay.body_mut()).await.0, "retry");
    let (frame, event) = task_frame(replay.body_mut()).await;
    assert!(frame.starts_with("event: change\n"), "{frame}");
    assert_eq!(event["key"], milestone.to_string());
    assert_eq!(event["rev"], event["body"]["log_seq"]);
    assert_eq!(event["body"]["boards"][0]["tasks"][0]["id"], task.to_string());
    replay_connection.abort();
    let (status, headers, value) = call("GET", &detail, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(headers["etag"], format!("\"{}\"", value["log_seq"]));
    assert_eq!(value["boards"][0]["tasks"][0]["id"], task.to_string());
    task_milestone_preview(&f, port, &jwt, &key, &milestone, &task).await;
    task_queue_scope(&f, port, &jwt, &key, &by, &task, response.body_mut()).await;
    connection.abort();
    running.abort();
    let _ = running.await;
}

async fn task_milestone_detail(
    f: &Fixture,
    port: u16,
    jwt: &str,
    key: &KeyPair,
    detail: &str,
    milestone: &ants_proto::MilestoneId,
) {
    let (status, headers, value) = task_call(port, jwt, key, "GET", detail, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(headers["etag"], format!("\"{}\"", value["log_seq"]));
    assert_eq!(value["milestone"]["name"], "Release");
    let (status, _, value) = task_call(port, jwt, key, "GET", &f.path("/milestones?board=demo"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["milestones"][0]["milestone"]["id"], milestone.to_string());
}

async fn task_scope_snapshots(
    body: &mut hyper::body::Incoming,
    milestone: &ants_proto::MilestoneId,
) -> std::collections::BTreeMap<String, String> {
    let mut snapshots = std::collections::BTreeMap::new();
    let mut cursors = std::collections::BTreeMap::new();
    for _ in 0..3 {
        let (frame, event) = task_frame(body).await;
        assert!(frame.starts_with("event: snapshot\n"), "{frame}");
        let scope = event["scope"].as_str().unwrap().to_owned();
        cursors.insert(scope.clone(), frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned());
        snapshots.insert(scope, event);
    }
    assert_eq!(snapshots["queue:alice"]["entities"], json!([]));
    for scope in ["milestones".to_owned(), format!("milestone:{milestone}")] {
        let entity = &snapshots[&scope]["entities"][0];
        assert_eq!(entity["key"], milestone.to_string());
        assert_eq!(entity["kind"], "milestone");
        assert_eq!(entity["body"]["milestone"]["name"], "Release");
    }
    cursors
}

#[tokio::test]
async fn milestone_batch_reconnects_after_the_first_live_and_replayed_frame() {
    use ants_proto::{MilestoneOp, Requester, TaskOp, TaskRequest};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    task_stores(&js).await;
    let (port, running) = task_service(&f, &nats.url).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let by = Requester::Human("alice".parse().unwrap());
    let path = f.path("/tasks/requests");
    let write = async |op| {
        let request = TaskRequest::new(&by, op);
        let (status, _, value) =
            task_call(port, &jwt, &key, "POST", &path, &serde_json::to_vec(&request).unwrap()).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        match serde_json::from_value::<ants_proto::TaskReply>(value).unwrap().outcome {
            ants_proto::TaskOutcome::MilestoneApplied { milestone, .. } => milestone,
            other => panic!("{other:?}"),
        }
    };
    let mut milestones = Vec::new();
    for name in ["A", "B"] {
        milestones.push(
            write(TaskOp::Milestone(MilestoneOp::Create {
                name: name.into(),
                board: "demo".parse().unwrap(),
                release_version: None,
                local_owner: None,
            }))
            .await,
        );
    }
    write(TaskOp::Milestone(MilestoneOp::Activate { milestone: milestones[1].clone(), reason: None })).await;
    let open = async |cursor: Option<&str>| {
        let (mut sender, conn) =
            http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
        let connection = tokio::spawn(conn);
        let path = format!("{}?stream={}&scope=milestones", f.path("/events"), Uuid::new_v4());
        let mut request = signed("GET", &path, &jwt, &key, b"");
        if let Some(cursor) = cursor {
            request.headers_mut().insert("last-event-id", cursor.parse().unwrap());
        }
        let mut response = sender.send_request(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(task_event(response.body_mut()).await.0, "retry");
        (response, connection)
    };
    let (mut live, live_connection) = open(None).await;
    let (_, event) = task_frame(live.body_mut()).await;
    assert_eq!(event["entities"].as_array().unwrap().len(), 2);
    write(TaskOp::Milestone(MilestoneOp::Complete { milestone: milestones[1].clone(), reason: None })).await;
    let (first, event) = task_frame(live.body_mut()).await;
    assert_eq!(event["key"], milestones[0].to_string());
    assert_eq!(event["op"], "put");
    let cursor = first.lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned();
    live_connection.abort();
    let (mut replay, replay_connection) = open(Some(&cursor)).await;
    let (first, event) = task_frame(replay.body_mut()).await;
    assert_eq!(event["key"], milestones[0].to_string());
    assert_eq!(event["op"], "put");
    let cursor = first.lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned();
    replay_connection.abort();
    let (mut resumed, resumed_connection) = open(Some(&cursor)).await;
    let mut deleted = false;
    let mut after_delete = String::new();
    for _ in 0..2 {
        let (frame, event) = task_frame(resumed.body_mut()).await;
        if event["key"] == milestones[1].to_string() && event["op"] == "delete" {
            deleted = true;
            after_delete = frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned();
            break;
        }
    }
    assert!(deleted);
    write(TaskOp::Milestone(MilestoneOp::Activate { milestone: milestones[0].clone(), reason: None })).await;
    write(TaskOp::Milestone(MilestoneOp::Complete { milestone: milestones[0].clone(), reason: None })).await;
    let (mut disconnected, disconnected_connection) = open(Some(&after_delete)).await;
    let (_, activated) = task_frame(disconnected.body_mut()).await;
    assert_eq!((activated["key"].as_str(), activated["op"].as_str()), (Some(milestones[0].as_str()), Some("put")));
    let mut previous = activated["rev"].as_u64().unwrap();
    assert_milestone_completion(&js, disconnected.body_mut(), &milestones[0], &mut previous).await;
    disconnected_connection.abort();
    resumed_connection.abort();
    running.abort();
    let _ = running.await;
}

async fn assert_milestone_completion(
    js: &async_nats::jetstream::Context,
    body: &mut hyper::body::Incoming,
    id: &ants_proto::MilestoneId,
    previous: &mut u64,
) {
    let head = js
        .get_stream(ants_proto::subject::kv_stream(ants_proto::TASKS_BUCKET))
        .await
        .unwrap()
        .get_info()
        .await
        .unwrap()
        .state
        .last_sequence;
    let mut observed = Vec::new();
    for _ in 0..head.saturating_sub(*previous).saturating_mul(2) {
        let Ok((_, event)) = tokio::time::timeout(std::time::Duration::from_secs(2), task_frame(body)).await else {
            break;
        };
        observed.push(event.clone());
        assert_eq!(event["key"], id.to_string());
        let rev = event["rev"].as_u64().unwrap();
        assert!(rev > *previous);
        *previous = rev;
        if event["op"] == "delete" {
            return;
        }
        assert_eq!(event["op"], "put");
    }
    panic!("head={head} previous={previous} events={observed:?}");
}

struct MilestoneFocusFixture {
    fixture: Fixture,
    service: Service,
    port: u16,
    running: JoinHandle<()>,
    key: KeyPair,
    jwt: String,
    milestones: Vec<ants_proto::MilestoneId>,
}

impl MilestoneFocusFixture {
    async fn new(nats: &ants_test_support::NatsServer) -> Self {
        use ants_proto::{MilestoneOp, TaskOp};
        let fixture = Fixture::new().await;
        let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
        task_stores(&js).await;
        let (port, running, service) = task_service_with_state(&fixture, &nats.url).await;
        let key = KeyPair::new_user();
        let jwt = fixture.jwt(&key, "alice", "human");
        let mut f = Self { fixture, service, port, running, key, jwt, milestones: Vec::new() };
        for name in ["A", "B"] {
            let outcome = f
                .write(TaskOp::Milestone(MilestoneOp::Create {
                    name: name.into(),
                    board: "demo".parse().unwrap(),
                    release_version: None,
                    local_owner: None,
                }))
                .await;
            let ants_proto::TaskOutcome::MilestoneApplied { milestone, .. } = outcome else { panic!("{outcome:?}") };
            f.milestones.push(milestone);
        }
        for milestone in &f.milestones {
            assert!(matches!(
                f.write(TaskOp::Milestone(MilestoneOp::Activate { milestone: milestone.clone(), reason: None })).await,
                ants_proto::TaskOutcome::MilestoneApplied { .. }
            ));
        }
        match f.write(Self::focus(Some(f.milestones[0].clone()))).await {
            ants_proto::TaskOutcome::FocusApplied { .. } | ants_proto::TaskOutcome::FocusChanged { .. } => {}
            ants_proto::TaskOutcome::Refused { refusal: ants_proto::TaskRefusal::Invalid { why } } => {
                assert!(why.contains("focuses on that already"), "{why}");
            }
            other => panic!("{other:?}"),
        }
        f
    }

    async fn write(&self, op: ants_proto::TaskOp) -> ants_proto::TaskOutcome {
        use ants_proto::{Requester, TaskRequest};
        let by = Requester::Human("alice".parse().unwrap());
        let request = TaskRequest::new(&by, op);
        let (status, _, value) = task_call(
            self.port,
            &self.jwt,
            &self.key,
            "POST",
            &self.fixture.path("/tasks/requests"),
            &serde_json::to_vec(&request).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{value}");
        serde_json::from_value::<ants_proto::TaskReply>(value).unwrap().outcome
    }

    fn focus(milestone: Option<ants_proto::MilestoneId>) -> ants_proto::TaskOp {
        ants_proto::TaskOp::BoardFocus(ants_proto::FocusOp::SetFocus {
            board: "demo".parse().unwrap(),
            milestone,
            reason: "switch".into(),
        })
    }

    fn decoded(&self, token: &str) -> api::Cursor {
        let colony = self.service.colony(&self.fixture.account.public_key()).unwrap();
        self.service
            .state
            .cursor
            .decode_colony(
                token,
                &self.service.state.server,
                &colony.key,
                &principal(&self.fixture, &self.key, &self.jwt).cursor(),
            )
            .unwrap()
    }

    async fn open(
        &self,
        cursor: Option<&str>,
        scope: &str,
    ) -> (hyper::Response<hyper::body::Incoming>, JoinHandle<()>) {
        let (mut sender, conn) =
            http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", self.port)).await.unwrap())).await.unwrap();
        let connection = tokio::spawn(async move { conn.await.unwrap() });
        let path = format!("{}?stream={}&scope={scope}", self.fixture.path("/events"), Uuid::new_v4());
        let mut request = signed("GET", &path, &self.jwt, &self.key, b"");
        if let Some(cursor) = cursor {
            request.headers_mut().insert("last-event-id", cursor.parse().unwrap());
        }
        let mut response = sender.send_request(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(task_event(response.body_mut()).await.0, "retry");
        (response, connection)
    }
}

async fn milestone_reads(client: &async_nats::Client) -> ants_daemon::bus::relayed::Heard {
    let reads = ants_daemon::bus::relayed::subscribe(client, ">").await.unwrap();
    client.flush().await.unwrap();
    reads
}

async fn milestone_replay_seeds(mut reads: ants_daemon::bus::relayed::Heard) -> usize {
    use futures::StreamExt as _;
    let mut observed = 0;
    while let Ok(Some(message)) = tokio::time::timeout(std::time::Duration::from_millis(100), reads.next()).await {
        if message.subject.ends_with("DIRECT.GET.KV_ants_tasks")
            && let Ok(get) = serde_json::from_slice::<Value>(&message.payload)
            && get["next_by_subj"] == "$KV.ants_tasks.>"
            && get["seq"] == 1
        {
            observed += 1;
        }
    }
    observed
}

#[tokio::test]
async fn mixed_task_and_trail_sse_snapshots_and_replays_both_scopes() {
    use ants_proto::{RunId, StatusEvent, StatusUpdate, TaskDraft, TaskOp, TaskOutcome};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let f = MilestoneFocusFixture::new(&nats).await;
    let kv = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::TRAIL_RUNS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let task = match f
        .write(TaskOp::Create { board: "demo".parse().unwrap(), parent: None, draft: TaskDraft::new("mixed", 2) })
        .await
    {
        TaskOutcome::Applied { task, .. } => task,
        other => panic!("{other:?}"),
    };
    let run = RunId::generate();
    let thread = ants_proto::ThreadId::generate();
    let progress = |phase: &str| {
        StatusEvent::new(
            "dev-a".parse().unwrap(),
            thread.clone(),
            StatusUpdate::Phase { run: run.clone(), phase: phase.into() },
        )
    };
    let key = format!("server.progress.{run}.phase");
    kv.put(&key, serde_json::to_vec(&progress("initial")).unwrap().into()).await.unwrap();
    let scopes = format!("board%3Ademo&scope=trail-run%3A{run}");
    let (mut live, connection) = f.open(None, &scopes).await;
    let cursor = |frame: &str| frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned();
    let (mut snapshots, mut initial) = (std::collections::BTreeMap::new(), String::new());
    for _ in 0..2 {
        let (frame, snapshot) = task_frame(live.body_mut()).await;
        initial = cursor(&frame);
        assert!(snapshots.insert(snapshot["scope"].as_str().unwrap().to_owned(), snapshot).is_none());
    }
    let board = &snapshots["board:demo"];
    assert_eq!(board["entities"][0]["key"], task.to_string());
    let trail = &snapshots[&format!("trail-run:{run}")];
    assert_eq!(trail["entities"][0]["body"]["phase"], "initial");
    let decoded = f.decoded(&initial);
    assert!(decoded.scopes.contains_key("board:demo"));
    assert!(decoded.scopes.contains_key(&format!("trail-run:{run}")));
    let stream = js.get_stream(ants_proto::subject::kv_stream(ants_proto::TRAIL_RUNS_BUCKET)).await.unwrap();
    let created = chrono::DateTime::<Utc>::from(std::time::SystemTime::from(stream.cached_info().created));
    assert_eq!(
        decoded.scopes[&format!("trail-run:{run}")].source.incarnation,
        created.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
    );
    assert!(matches!(
        f.write(TaskOp::Change { task: task.clone(), change: ants_proto::TaskChange::Noted { note: "live".into() } })
            .await,
        TaskOutcome::Applied { .. }
    ));
    let (frame, changed) = task_frame(live.body_mut()).await;
    assert_eq!(changed["scope"], "board:demo");
    assert_eq!(changed["key"], task.to_string());
    assert_eq!(changed["op"], "put");
    let live_cursor = cursor(&frame);
    kv.put(&key, serde_json::to_vec(&progress("live")).unwrap().into()).await.unwrap();
    let (frame, changed) = task_frame(live.body_mut()).await;
    assert_eq!(changed["scope"], format!("trail-run:{run}"));
    assert_eq!(changed["body"]["phase"], "live");
    let latest = cursor(&frame);
    for token in [&initial, &live_cursor, &latest] {
        let decoded = f.decoded(token);
        assert!(decoded.scopes.contains_key("board:demo"));
        assert!(decoded.scopes.contains_key(&format!("trail-run:{run}")));
    }
    drop(live);
    connection.abort();
    assert!(matches!(
        f.write(TaskOp::Change {
            task: task.clone(),
            change: ants_proto::TaskChange::Noted { note: "offline".into() }
        })
        .await,
        TaskOutcome::Applied { .. }
    ));
    kv.put(&key, serde_json::to_vec(&progress("offline")).unwrap().into()).await.unwrap();
    let (mut replay, connection) = f.open(Some(&latest), &scopes).await;
    let mut replayed = std::collections::BTreeMap::new();
    for _ in 0..2 {
        let (frame, changed) = task_frame(replay.body_mut()).await;
        assert!(replayed.insert(changed["scope"].as_str().unwrap().to_owned(), (frame, changed)).is_none());
    }
    let (frame, changed) = &replayed["board:demo"];
    assert_eq!(changed["key"], task.to_string());
    let board_pos = f.decoded(&cursor(frame)).scopes["board:demo"].pos;
    assert!(board_pos > decoded.scopes["board:demo"].pos);
    let (frame, changed) = &replayed[&format!("trail-run:{run}")];
    assert_eq!(changed["body"]["phase"], "offline");
    let trail_pos = f.decoded(&cursor(frame)).scopes[&format!("trail-run:{run}")].pos;
    assert!(trail_pos > decoded.scopes[&format!("trail-run:{run}")].pos);
    connection.abort();
    f.running.abort();
}

#[tokio::test]
async fn milestone_source_reset_replaces_focus_cache_before_later_changes() {
    use crate::events::{Engine, Head, Source};
    use std::sync::{Arc, atomic::AtomicUsize};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = MilestoneFocusFixture::new(&nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let colony = f.service.colony(&f.fixture.account.public_key()).unwrap();
    let auth = principal(&f.fixture, &f.key, &f.jwt);
    let scope = api::Scope::new("milestones").unwrap();
    let source = Source::Kv(ants_proto::TASKS_BUCKET);
    let stream = Uuid::new_v4();
    let (receiver, opened) = colony.open_stream(&auth, stream, false).unwrap();
    let (initial, live) = crate::events::open(
        &colony,
        Some(&js),
        f.service.state.keeper.get(),
        &auth,
        None,
        &f.service.state,
        vec![scope.clone()],
        opened,
    )
    .await
    .unwrap();
    let (output, mut input) = tokio::sync::mpsc::unbounded_channel();
    let mut engine = Engine::new(
        colony,
        auth.clone(),
        receiver,
        live,
        initial,
        output,
        (Arc::new(AtomicUsize::new(0)), Arc::new(tokio::sync::Notify::new())),
        f.service.state.keeper.get().cloned(),
        Vec::new(),
    );
    let initial_pos =
        crate::tasks::projection_at(f.service.state.keeper.get().map(AsRef::as_ref), &auth, &scope).await.unwrap().0;
    assert!(matches!(
        f.write(MilestoneFocusFixture::focus(Some(f.milestones[1].clone()))).await,
        ants_proto::TaskOutcome::FocusApplied { .. }
    ));
    let reset_pos =
        crate::tasks::projection_at(f.service.state.keeper.get().map(AsRef::as_ref), &auth, &scope).await.unwrap().0;
    let mut head = Head { incarnation: "reset".into(), pos: reset_pos };
    assert!(engine.source_reset(&scope, source, &head, Some(&js)).await.unwrap());
    let reset = input.recv().await.unwrap();
    assert!(reset.contains("\"reason\":\"source\""), "{reset}");
    let frame = input.recv().await.unwrap();
    let snapshot: api::Snapshot =
        serde_json::from_str(frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap()).unwrap();
    assert_eq!(
        snapshot
            .entities
            .iter()
            .find(|entity| entity.key == f.milestones[1].to_string())
            .unwrap()
            .body
            .as_ref()
            .unwrap()["boards"][0]["focus"]["status"],
        "focused"
    );
    assert!(matches!(
        f.write(MilestoneFocusFixture::focus(Some(f.milestones[0].clone()))).await,
        ants_proto::TaskOutcome::FocusApplied { .. }
    ));
    head.pos =
        crate::tasks::projection_at(f.service.state.keeper.get().map(AsRef::as_ref), &auth, &scope).await.unwrap().0;
    engine.task_milestones(&scope, source, &head, initial_pos.max(reset_pos)).await.unwrap();
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let frame = input.recv().await.unwrap();
        let change: api::Change =
            serde_json::from_str(frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap()).unwrap();
        assert_eq!(change.op, api::ChangeOp::Put);
        let focused = change.body.unwrap()["boards"][0]["focus"]["status"].as_str().unwrap() == "focused";
        assert_eq!(focused, change.key == f.milestones[0].to_string());
        seen.insert(change.key);
    }
    assert_eq!(seen.len(), 2);
    assert!(input.try_recv().is_err());
    f.running.abort();
}

#[tokio::test]
async fn milestone_focus_only_live_and_replay_uses_bounded_log_reads() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let client = async_nats::connect(&nats.url).await.unwrap();
    let f = MilestoneFocusFixture::new(&nats).await;
    let milestones = &f.milestones;
    let cursor = |frame: &str| frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned();
    let assert_focus = |event: &Value, id: &ants_proto::MilestoneId| {
        assert_eq!(event["key"], id.to_string());
        assert_eq!(event["op"], "put");
        let focus = &event["body"]["boards"][0]["focus"];
        if *id == milestones[0] {
            assert_eq!(focus["status"], "pending");
            assert_eq!(focus["active_focus"], milestones[1].to_string());
        } else {
            assert_eq!(focus["status"], "focused");
        }
        assert_eq!(event["rev"], event["body"]["log_seq"]);
    };
    let (mut live, live_connection) = f.open(None, "milestones").await;
    let (frame, event) = task_frame(live.body_mut()).await;
    assert_eq!(event["entities"].as_array().unwrap().len(), 2);
    let initial_cursor = cursor(&frame);
    match f.write(MilestoneFocusFixture::focus(Some(milestones[1].clone()))).await {
        ants_proto::TaskOutcome::FocusApplied { .. } | ants_proto::TaskOutcome::FocusChanged { .. } => {}
        other => panic!("{other:?}"),
    }
    let mut changed = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let (_, event) = task_frame(live.body_mut()).await;
        let id = milestones.iter().find(|id| event["key"] == id.as_str()).unwrap();
        assert_focus(&event, id);
        assert!(changed.insert(id.clone()));
    }
    assert_eq!(changed.len(), 2);
    live_connection.abort();

    let reads = milestone_reads(&client).await;
    let (mut replay, replay_connection) = f.open(Some(&initial_cursor), "milestones").await;
    let mut changed = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let (_, event) = task_frame(replay.body_mut()).await;
        let id = milestones.iter().find(|id| event["key"] == id.as_str()).unwrap();
        assert_focus(&event, id);
        assert!(changed.insert(id.clone()));
    }
    assert_eq!(changed.len(), 2);
    replay_connection.abort();
    let (status, _, detail) =
        task_call(f.port, &f.jwt, &f.key, "GET", &f.fixture.path(&format!("/milestones/{}", milestones[0])), b"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["boards"][0]["focus"]["status"], "pending");
    assert_eq!(detail["boards"][0]["focus"]["active_focus"], milestones[1].to_string());

    assert_eq!(milestone_replay_seeds(reads).await, 1, "a replay seeds its prior view once");

    let (mut detail_live, detail_connection) = f.open(None, &format!("milestone%3A{}", milestones[0])).await;
    let (frame, _) = task_frame(detail_live.body_mut()).await;
    let detail_cursor = cursor(&frame);
    assert!(matches!(
        f.write(MilestoneFocusFixture::focus(None)).await,
        ants_proto::TaskOutcome::FocusApplied { .. } | ants_proto::TaskOutcome::FocusChanged { .. }
    ));
    let (_, event) = task_frame(detail_live.body_mut()).await;
    assert_eq!(event["key"], milestones[0].to_string());
    assert_eq!(event["body"]["boards"][0]["focus"]["status"], "unfocused");
    detail_connection.abort();
    let (mut detail_replay, detail_replay_connection) =
        f.open(Some(&detail_cursor), &format!("milestone%3A{}", milestones[0])).await;
    let (_, event) = task_frame(detail_replay.body_mut()).await;
    assert_eq!(event["key"], milestones[0].to_string());
    assert_eq!(event["body"]["boards"][0]["focus"]["status"], "unfocused");
    detail_replay_connection.abort();
    let reads = milestone_reads(&client).await;
    let (mut all, all_connection) = f.open(Some(&initial_cursor), "milestones").await;
    let mut statuses = std::collections::BTreeMap::new();
    for _ in 0..4 {
        let (_, event) = task_frame(all.body_mut()).await;
        let id = event["key"].as_str().unwrap().to_owned();
        statuses.entry(id).or_insert_with(Vec::new).push(event["body"]["boards"][0]["focus"]["status"].clone());
    }
    assert_eq!(statuses[&milestones[0].to_string()], vec![json!("pending"), json!("unfocused")]);
    assert_eq!(statuses[&milestones[1].to_string()], vec![json!("focused"), json!("unfocused")]);
    all_connection.abort();
    assert_eq!(milestone_replay_seeds(reads).await, 1, "a multi-revision replay seeds its prior view once");
    f.running.abort();
    let _ = f.running.await;
}

async fn task_milestone_preview(
    f: &Fixture,
    port: u16,
    jwt: &str,
    key: &KeyPair,
    milestone: &ants_proto::MilestoneId,
    task: &ants_proto::TaskId,
) {
    use ants_proto::{TaskReadOp, TaskReadRequest};
    let call = async |method: &str, path: &str, body: &[u8]| task_call(port, jwt, key, method, path, body).await;
    let now = Utc::now();
    let preview = TaskReadRequest {
        id: Uuid::now_v7(),
        by: "alice".parse().unwrap(),
        route: ants_proto::TaskReadRoute::Person,
        op: TaskReadOp::RemovalPreview {
            milestone: milestone.clone(),
            tasks: vec![task.clone()],
            request_exclusion: true,
        },
        requested_at: now,
        expires_at: now + chrono::Duration::seconds(60),
    };
    let preview_path = f.path("/milestones/removal-preview");
    let body = serde_json::to_vec(&preview).unwrap();
    let (status, _, value) = call("POST", &preview_path, &body).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["request_id"], preview.id.to_string());
    assert_eq!(value["milestone"], milestone.to_string());
    assert_eq!(value["items"][0]["task"], task.to_string());
    assert_eq!(value["items"][0]["was_blocker"], true);
    assert!(value["preview_digest"].as_str().unwrap().starts_with("sha256:"));
    let (status, _, repeated) = call("POST", &preview_path, &body).await;
    assert_eq!(status, StatusCode::OK, "{repeated}");
    for field in ["request_id", "log_seq", "milestone_seq", "milestone", "preview_digest", "items"] {
        assert_eq!(repeated[field], value[field], "{field}");
    }
}

async fn task_queue_scope(
    f: &Fixture,
    port: u16,
    jwt: &str,
    key: &KeyPair,
    by: &ants_proto::Requester,
    task: &ants_proto::TaskId,
    body: &mut hyper::body::Incoming,
) {
    use ants_proto::{TaskChange, TaskOp, TaskRequest};
    let call = async |method: &str, path: &str, body: &[u8]| task_call(port, jwt, key, method, path, body).await;
    let assign = TaskOp::Change {
        task: task.clone(),
        change: TaskChange::Assigned {
            to: Some(ants_proto::Assignee::Human { human: "alice".parse().unwrap() }),
            recoverable: false,
        },
    };
    let request = TaskRequest::new(by, assign);
    let (status, _, value) = call("POST", &f.path("/tasks/requests"), &serde_json::to_vec(&request).unwrap()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["outcome"]["outcome"], "applied", "{value}");
    let (status, _, value) = call("GET", &f.path("/queue/alice"), b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["items"][0]["task"], task.to_string());
    let (frame, event) = loop {
        let (frame, event) = task_frame(body).await;
        if event["scope"] == "queue:alice" {
            break (frame, event);
        }
        assert!(frame.starts_with("event: change\n"), "{frame}");
    };
    assert!(frame.starts_with("event: change\n"), "{frame}");
    assert_eq!(event["scope"].as_str(), Some("queue:alice"));
    assert_eq!(event["kind"], "queue");
    assert_eq!(event["key"], format!("alice.{}", task.key()));
    assert_eq!(event["body"], value["items"][0]);
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let scopes = format!("{}?stream={}&scope=queue%3Aalice", f.path("/events"), Uuid::new_v4());
    let mut response = sender.send_request(signed("GET", &scopes, jwt, key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(task_event(response.body_mut()).await.0, "retry");
    let (name, snapshot) = task_event(response.body_mut()).await;
    assert_eq!(name, "snapshot");
    assert_eq!(snapshot["entities"][0]["key"], event["key"]);
    assert_eq!(snapshot["entities"][0]["rev"], event["rev"]);
    assert_eq!(snapshot["entities"][0]["body"], event["body"]);
    let token = frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned();
    let unassign = TaskRequest::new(
        by,
        TaskOp::Change { task: task.clone(), change: TaskChange::Assigned { to: None, recoverable: false } },
    );
    let (status, _, value) = call("POST", &f.path("/tasks/requests"), &serde_json::to_vec(&unassign).unwrap()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (_, deleted) = loop {
        let (name, event) = task_event(body).await;
        if event["scope"] == "queue:alice" {
            break (name, event);
        }
    };
    assert_eq!(deleted["op"], "delete");
    assert_eq!(deleted["key"], event["key"]);
    assert!(deleted.get("body").is_none());
    let (mut replay_sender, replay_conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let replay_connection = tokio::spawn(replay_conn);
    let mut reconnect = signed("GET", &scopes, jwt, key, b"");
    reconnect.headers_mut().insert("last-event-id", token.parse().unwrap());
    let mut replay = replay_sender.send_request(reconnect).await.unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(task_event(replay.body_mut()).await.0, "retry");
    let (_, deleted) = task_event(replay.body_mut()).await;
    assert_eq!(deleted["op"], "delete");
    assert_eq!(deleted["key"], event["key"]);
    replay_connection.abort();
    connection.abort();
}

async fn task_service(f: &Fixture, url: &str) -> (u16, JoinHandle<()>) {
    let (port, running, _) = task_service_with_state(f, url).await;
    (port, running)
}

async fn task_service_with_state(f: &Fixture, url: &str) -> (u16, JoinHandle<()>, Service) {
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "server", "server");
    let creds = f.state.join("task.creds");
    credentials(&creds, &jwt, &key);
    let port = ants_test_support::free_port();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{url}\"\ncreds = \"{}\"",
        f.account.public_key(),
        f.state.display(),
        creds.display()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let clone = service.clone();
    let running = tokio::spawn(async move { Box::pin(clone.run()).await.unwrap() });
    ants_test_support::eventually("service task listener", async || {
        TcpStream::connect(("127.0.0.1", port)).await.is_ok()
    })
    .await;
    (port, running, service)
}

async fn task_event(body: &mut hyper::body::Incoming) -> (String, Value) {
    let (_, value) = task_frame(body).await;
    if value.is_null() {
        return ("retry".to_owned(), value);
    }
    let name = if value.get("op").is_some() { "change" } else { "snapshot" };
    (name.to_owned(), value)
}

async fn task_frame(body: &mut hyper::body::Incoming) -> (String, Value) {
    let frame = tokio::time::timeout(std::time::Duration::from_secs(10), wire_frame(body)).await.unwrap().unwrap();
    let text = String::from_utf8(frame.to_vec()).unwrap();
    if text.starts_with("retry: ") {
        return (text, Value::Null);
    }
    assert!(text.contains("id: "), "{text}");
    let event = text.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
    let value = serde_json::from_str(event).unwrap();
    (text, value)
}

async fn task_stores(js: &async_nats::jetstream::Context) -> u64 {
    use ants_proto::Board;
    for (bucket, history) in [
        (ants_proto::DEVICES_BUCKET, 2),
        (ants_proto::TASKS_BUCKET, 64),
        (ants_proto::BOARDS_BUCKET, 2),
        (ants_proto::TASK_QUEUE_BUCKET, 2),
        (ants_proto::TEAMS_BUCKET, 2),
        (ants_proto::IDENTITIES_BUCKET, 2),
        (ants_proto::HUMANS_BUCKET, 2),
    ] {
        js.create_key_value(async_nats::jetstream::kv::Config { bucket: bucket.into(), history, ..Default::default() })
            .await
            .unwrap();
    }
    let board = Board {
        prefix: "demo".parse().unwrap(),
        title: "Demo".into(),
        description: None,
        team: "team".parse().unwrap(),
        owner: "alice".parse().unwrap(),
        created_by: "alice".parse().unwrap(),
        created_at: Utc::now(),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    };
    let boards = js.get_key_value(ants_proto::BOARDS_BUCKET).await.unwrap();
    boards.put("demo", serde_json::to_vec(&board).unwrap().into()).await.unwrap()
}

async fn task_call(
    port: u16,
    jwt: &str,
    key: &KeyPair,
    method: &str,
    path: &str,
    body: &[u8],
) -> (StatusCode, HeaderMap, Value) {
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let mut request = signed(method, path, jwt, key, body);
    if let Ok(value) = serde_json::from_slice::<Value>(body)
        && let Some(id) = value["id"].as_str()
    {
        request.headers_mut().insert("idempotency-key", id.parse().unwrap());
    }
    let response = sender.send_request(request).await.unwrap();
    let (status, headers) = (response.status(), response.headers().clone());
    let body = response.collect().await.unwrap().to_bytes();
    connection.abort();
    (status, headers, serde_json::from_slice::<Value>(&body).unwrap())
}

async fn task_streams(
    f: &Fixture,
    port: u16,
    jwt: &str,
    key: &KeyPair,
    by: &ants_proto::Requester,
    task: &ants_proto::TaskId,
    path: &str,
) {
    use ants_proto::{TaskOp, TaskRequest};
    let call = async |method: &str, path: &str, body: &[u8]| task_call(port, jwt, key, method, path, body).await;
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let scopes = format!(
        "{}?stream={}&scope=boards&scope=board%3Ademo&scope=task%3A{task}&scope=queue%3Aalice&scope=milestones",
        f.path("/events"),
        Uuid::new_v4()
    );
    let mut response = sender.send_request(signed("GET", &scopes, jwt, key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let frame = tokio::time::timeout(std::time::Duration::from_secs(10), response.body_mut().frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap().starts_with("retry: "));
    for _ in 0..5 {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(10), response.body_mut().frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let text = String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap();
        assert!(text.starts_with("event: snapshot\n"), "{text}");
        assert!(text.contains("id: "), "{text}");
    }
    let note = TaskRequest::new(
        by,
        TaskOp::Change { task: task.clone(), change: ants_proto::TaskChange::Noted { note: "live".into() } },
    );
    let (status, _, value) = call("POST", path, &serde_json::to_vec(&note).unwrap()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let mut changes = Vec::new();
    while changes.len() < 2 {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(10), response.body_mut().frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let text = String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap();
        if text.starts_with("event: change\n")
            && (text.contains("board:demo") || text.contains(&format!("task:{task}")))
        {
            assert!(text.contains("id: "), "{text}");
            changes.push(text);
        }
    }
    assert!(changes.iter().any(|frame| frame.contains("board:demo")));
    assert!(changes.iter().any(|frame| frame.contains(&format!("task:{task}"))));
    connection.abort();
    let task_change = changes.iter().find(|frame| frame.contains(&format!("task:{task}"))).unwrap();
    let token = task_change.lines().find_map(|line| line.strip_prefix("id: ")).unwrap();
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let scopes = format!("{}?stream={}&scope=task%3A{task}", f.path("/events"), Uuid::new_v4());
    let mut reconnect = signed("GET", &scopes, jwt, key, b"");
    reconnect.headers_mut().insert("last-event-id", token.parse().unwrap());
    let mut response = sender.send_request(reconnect).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let frame = tokio::time::timeout(std::time::Duration::from_secs(10), response.body_mut().frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap().starts_with("retry: "));
    let note = TaskRequest::new(
        by,
        TaskOp::Change {
            task: task.clone(),
            change: ants_proto::TaskChange::Edited {
                title: Some("resumed".into()),
                body: None,
                acceptance: None,
                kind: None,
                no_trail: None,
            },
        },
    );
    let (status, _, value) = call("POST", path, &serde_json::to_vec(&note).unwrap()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let frame = tokio::time::timeout(std::time::Duration::from_secs(10), response.body_mut().frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap();
    assert!(text.starts_with("event: change\n"), "{text}");
    assert!(text.contains("resumed"), "{text}");
    connection.abort();
}

#[tokio::test]
async fn task_board_reconnect_replays_second_edit_without_another_write() {
    use ants_proto::{TaskChange, TaskDraft, TaskOp, TaskRequest};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    task_stores(&js).await;
    let (port, running) = task_service(&f, &nats.url).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let by = ants_proto::Requester::Human("alice".parse().unwrap());
    let path = f.path("/tasks/requests");
    let call = async |method: &str, path: &str, body: &[u8]| task_call(port, &jwt, &key, method, path, body).await;
    let mut tasks = Vec::new();
    for title in ["first", "second"] {
        let request = TaskRequest::new(
            &by,
            TaskOp::Create { board: "demo".parse().unwrap(), parent: None, draft: TaskDraft::new(title, 2) },
        );
        let (status, _, value) = call("POST", &path, &serde_json::to_vec(&request).unwrap()).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        tasks.push(value["outcome"]["task"].as_str().unwrap().parse::<ants_proto::TaskId>().unwrap());
    }
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let scope = format!("{}?stream={}&scope=board%3Ademo", f.path("/events"), Uuid::new_v4());
    let mut response = sender.send_request(signed("GET", &scope, &jwt, &key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(task_event(response.body_mut()).await.0, "retry");
    let (_, initial) = task_event(response.body_mut()).await;
    assert_eq!(initial["entities"].as_array().unwrap().len(), 2);
    for task in &tasks {
        let request = TaskRequest::new(
            &by,
            TaskOp::Change { task: task.clone(), change: TaskChange::Noted { note: "both".into() } },
        );
        let (status, _, value) = call("POST", &path, &serde_json::to_vec(&request).unwrap()).await;
        assert_eq!(status, StatusCode::OK, "{value}");
    }
    let (text, first) = task_frame(response.body_mut()).await;
    assert_eq!(first["scope"], "board:demo");
    let token = text.lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned();
    let (_, second) = task_event(response.body_mut()).await;
    assert_ne!(first["key"], second["key"]);
    connection.abort();
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let mut reconnect = signed("GET", &scope, &jwt, &key, b"");
    reconnect.headers_mut().insert("last-event-id", token.parse().unwrap());
    let mut response = sender.send_request(reconnect).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(task_event(response.body_mut()).await.0, "retry");
    let (_, replayed) = task_event(response.body_mut()).await;
    assert_eq!(replayed["scope"], "board:demo");
    assert_eq!(replayed["key"], second["key"]);
    assert!(tasks.iter().any(|task| replayed["key"] == task.to_string()));
    connection.abort();
    running.abort();
    let _ = running.await;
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
