//! Listener, HTTP authorization, CORS and revocation-fence tests against real signed requests.

use super::*;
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
