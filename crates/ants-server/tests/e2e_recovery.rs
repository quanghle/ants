//! External service process recovery with signed writes, open SSE and bounded replay.

use std::collections::BTreeSet;
use std::net::{SocketAddr, TcpListener};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use ants_proto::api::{self, Event};
use ants_proto::{DeviceRevocation, Permissions};
use chrono::Utc;
use data_encoding::BASE64URL_NOPAD;
use http_body_util::{BodyExt as _, Empty, Full};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use nkeys::KeyPair;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use uuid::Uuid;

struct Fixture {
    root: PathBuf,
    client: Client,
    child: Option<Child>,
}

struct Client {
    account: String,
    key: KeyPair,
    jwt: String,
    address: SocketAddr,
}

impl Client {
    fn duplicate(&self) -> Self {
        Self {
            account: self.account.clone(),
            key: KeyPair::from_seed(&self.key.seed().unwrap()).unwrap(),
            jwt: self.jwt.clone(),
            address: self.address,
        }
    }
}

impl Deref for Fixture {
    type Target = Client;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

impl Fixture {
    fn new(previous: Option<&Path>) -> Self {
        let root = std::env::temp_dir().join(format!("ants-service-recovery-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = socket.local_addr().unwrap();
        drop(socket);
        let account = KeyPair::new_account();
        let key = KeyPair::new_user();
        let rights = Permissions::for_server();
        let header = BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
        let body = json!({"iss":account.public_key(),"sub":key.public_key(),"name":"server","iat":Utc::now().timestamp() - 10,
            "nats":{"type":"user","tags":[ants_proto::SERVER_TAG,ants_proto::PERMISSIONS_VERSION.tag()],"version":2,
            "pub":{"allow":rights.publish},"sub":{"allow":rights.subscribe}}});
        let signed = format!("{header}.{}", BASE64URL_NOPAD.encode(body.to_string().as_bytes()));
        let jwt = format!("{signed}.{}", BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()));
        let client = Client { account: account.public_key(), key, jwt, address };
        let mut fixture = Self { root, client, child: None };
        fixture.start(previous);
        fixture
    }

    fn start(&mut self, previous: Option<&Path>) {
        let binary = previous.map_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_ants-server")), Path::to_path_buf);
        let config = self.root.join("config.toml");
        std::fs::write(
            &config,
            format!(
                "[server]\nlisten = \"{}\"\ncolony = \"{}\"\nstate_dir = \"{}\"\n",
                self.address,
                self.account,
                self.root.join("state").display()
            ),
        )
        .unwrap();
        let log = std::fs::OpenOptions::new().create(true).append(true).open(self.root.join("service.log")).unwrap();
        self.child = Some(
            Command::new(binary)
                .args(["serve", "--config"])
                .arg(config)
                .stdout(Stdio::from(log.try_clone().unwrap()))
                .stderr(Stdio::from(log))
                .spawn()
                .unwrap(),
        );
    }

    fn kill(&mut self) {
        let mut child = self.child.take().unwrap();
        if child.try_wait().unwrap().is_none() {
            child.kill().unwrap();
        }
        child.wait().unwrap();
    }
}

impl Client {
    fn path(&self, suffix: &str) -> String {
        format!("/v1/colonies/{}{suffix}", self.account)
    }

    fn request(&self, method: &str, path: &str, body: Vec<u8>, cursor: Option<&str>, id: Uuid) -> Request<Full<Bytes>> {
        let timestamp = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let nonce = Uuid::new_v4().to_string();
        let signature = BASE64URL_NOPAD
            .encode(&self.key.sign(&api::signing_bytes(method, path, &body, &timestamp, &nonce)).unwrap());
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", self.address.to_string())
            .header("authorization", format!("Ants-Device {}", self.jwt))
            .header("x-ants-timestamp", timestamp)
            .header("x-ants-nonce", nonce)
            .header("x-ants-signature", signature)
            .header("idempotency-key", id.to_string());
        if let Some(cursor) = cursor {
            request = request.header("last-event-id", cursor);
        }
        request.body(Full::new(Bytes::from(body))).unwrap()
    }

    async fn send(&self, method: &str, path: &str, body: Vec<u8>, id: Uuid) -> Result<(StatusCode, Value), String> {
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(
            TcpStream::connect(self.address).await.map_err(|e| e.to_string())?,
        ))
        .await
        .map_err(|e| e.to_string())?;
        let task = tokio::spawn(conn);
        let response =
            sender.send_request(self.request(method, path, body, None, id)).await.map_err(|e| e.to_string())?;
        let status = response.status();
        let bytes = response.collect().await.map_err(|e| e.to_string())?.to_bytes();
        let value =
            if bytes.is_empty() { Value::Null } else { serde_json::from_slice(&bytes).map_err(|e| e.to_string())? };
        task.abort();
        Ok((status, value))
    }

    async fn stream(&self, stream: Uuid, cursor: Option<&str>) -> Result<Response<Incoming>, String> {
        let path = self.path(&format!("/events?stream={stream}&scope=revocations"));
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(
            TcpStream::connect(self.address).await.map_err(|e| e.to_string())?,
        ))
        .await
        .map_err(|e| e.to_string())?;
        tokio::spawn(conn);
        let response = sender
            .send_request(self.request("GET", &path, Vec::new(), cursor, Uuid::now_v7()))
            .await
            .map_err(|e| e.to_string())?;
        if response.status() != StatusCode::OK {
            return Err(format!("stream: {}", response.status()));
        }
        Ok(response)
    }
}

impl Fixture {
    async fn ready(&mut self) {
        let mut interval = tokio::time::interval(Duration::from_millis(50));
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                interval.tick().await;
                if let Some(status) = self.child.as_mut().unwrap().try_wait().unwrap() {
                    panic!(
                        "service exited {status}: {}",
                        std::fs::read_to_string(self.root.join("service.log")).unwrap()
                    );
                }
                let Ok(tcp) = TcpStream::connect(self.address).await else { continue };
                let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp)).await.unwrap();
                let task = tokio::spawn(conn);
                let response = sender
                    .send_request(
                        Request::get("/v1/version")
                            .header("host", self.address.to_string())
                            .body(Empty::<Bytes>::new())
                            .unwrap(),
                    )
                    .await;
                task.abort();
                if response.is_ok_and(|response| response.status() == StatusCode::OK) {
                    return;
                }
            }
        })
        .await
        .unwrap();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if self.child.is_some() {
            self.kill();
        }
        std::fs::remove_dir_all(&self.root).unwrap();
    }
}

async fn event(body: &mut Incoming, pending: &mut Vec<u8>) -> Option<(Option<String>, Event)> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let frame = body.frame().await?.ok()?;
            let Some(bytes) = frame.data_ref() else { continue };
            pending.extend_from_slice(bytes);
            while let Some(at) = pending.windows(2).position(|pair| pair == b"\n\n") {
                let text = String::from_utf8(pending.drain(..at + 2).collect()).unwrap();
                let Some(name) = text.lines().find_map(|line| line.strip_prefix("event: ")) else { continue };
                let data = text.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
                let id = text.lines().find_map(|line| line.strip_prefix("id: ")).map(str::to_owned);
                let value = serde_json::from_str::<Value>(data).unwrap();
                let event = serde_json::from_value(json!({"event":name,"data":value})).unwrap();
                return Some((id, event));
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "nightly/release: real process kills and ten concurrent streams"]
#[expect(clippy::too_many_lines, reason = "one recovery scenario with ten streams, concurrent writes and rollback")]
async fn process_kills_resume_open_streams_without_loss_or_duplicates() {
    let previous = std::env::var_os("ANTS_E2E_PREVIOUS").map(PathBuf::from);
    let mut fixture = Fixture::new(previous.as_deref());
    fixture.ready().await;
    let mut streams = tokio::task::JoinSet::new();
    let (opened, mut opened_rx) = tokio::sync::mpsc::unbounded_channel();
    for _ in 0..10 {
        let client = fixture.client.duplicate();
        let opened = opened.clone();
        streams.spawn(async move {
            let stream = Uuid::new_v4();
            let mut cursor = None;
            let mut seen = BTreeSet::new();
            let mut announced = false;
            loop {
                let response = client.stream(stream, cursor.as_deref()).await;
                if let Ok(mut response) = response {
                    let mut pending = Vec::new();
                    loop {
                        let Some((id, event)) = event(response.body_mut(), &mut pending).await else { break };
                        if let Some(id) = id {
                            cursor = Some(id);
                        }
                        match event {
                            Event::Snapshot(snapshot) => {
                                for entity in snapshot.entities {
                                    assert!(seen.insert(entity.key), "duplicate snapshot revocation");
                                }
                                if !announced {
                                    opened.send(()).unwrap();
                                    announced = true;
                                }
                            }
                            Event::Change(change) => {
                                assert!(seen.insert(change.key), "duplicate revocation");
                            }
                            Event::ResyncRequired(reset) => {
                                assert_eq!(
                                    reset.reason,
                                    api::ResyncReason::SlowConsumer,
                                    "unexpected resync: {reset:?}"
                                );
                                seen.clear();
                                cursor = None;
                            }
                            Event::Revoked(_) => panic!("unexpected revocation"),
                            Event::Status(_) | Event::Presence(_) => panic!("unexpected ephemeral revocation event"),
                        }
                        if seen.len() == 1290 {
                            return seen;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
    }
    drop(opened);
    for _ in 0..10 {
        tokio::time::timeout(Duration::from_secs(30), opened_rx.recv()).await.unwrap().unwrap();
    }
    let mut expected = BTreeSet::new();
    for round in 0..10 {
        let (first, mut first_rx) = tokio::sync::mpsc::unbounded_channel();
        let (failed, mut failed_rx) = tokio::sync::mpsc::unbounded_channel();
        let (outage, mut outage_rx) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Barrier::new(6));
        let mut writers = tokio::task::JoinSet::new();
        for writer in 0..10 {
            let client = fixture.client.duplicate();
            let first = first.clone();
            let failed = failed.clone();
            let outage = outage.clone();
            let release = release.clone();
            let keys = (0..if writer < 9 { 13 } else { 12 })
                .map(|_| (Uuid::now_v7(), KeyPair::new_user().public_key()))
                .collect::<Vec<_>>();
            for (_, key) in &keys {
                expected.insert(key.clone());
            }
            writers.spawn(async move {
                let mut answers = Vec::new();
                for (index, (id, key)) in keys.into_iter().enumerate() {
                    if index == 1 {
                        if writer >= 5 {
                            release.wait().await;
                        } else {
                            outage.send(()).unwrap();
                        }
                    }
                    let revocation = DeviceRevocation { key, revoked_at: 1, ..Default::default() };
                    let body = serde_json::to_vec(&revocation).unwrap();
                    let mut retried = false;
                    loop {
                        match client.send(Method::POST.as_str(), &client.path("/revocations"), body.clone(), id).await {
                            Ok((StatusCode::OK, value)) => {
                                assert_eq!(value["key"], revocation.key);
                                if retried {
                                    assert_eq!(value["key"], revocation.key);
                                }
                                if index == 0 {
                                    first.send(()).unwrap();
                                }
                                answers.push(value);
                                break;
                            }
                            Ok((status, value))
                                if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS =>
                            {
                                assert_eq!(value["code"], "unavailable");
                            }
                            Ok((status, value)) => panic!("write {status}: {value}"),
                            Err(_) => {}
                        }
                        if !retried {
                            failed.send(()).unwrap();
                            retried = true;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
                answers
            });
        }
        drop(first);
        drop(failed);
        drop(outage);
        for _ in 0..10 {
            tokio::time::timeout(Duration::from_secs(30), first_rx.recv()).await.unwrap().unwrap();
        }
        for _ in 0..5 {
            tokio::time::timeout(Duration::from_secs(30), outage_rx.recv()).await.unwrap().unwrap();
        }
        fixture.kill();
        release.wait().await;
        for _ in 0..5 {
            tokio::time::timeout(Duration::from_secs(30), failed_rx.recv()).await.unwrap().unwrap();
        }
        if round == 1
            && let Some(previous) = previous.as_deref()
        {
            fixture.start(Some(previous));
        } else {
            fixture.start(None);
        }
        fixture.ready().await;
        while let Some(result) = writers.join_next().await {
            result.unwrap();
        }
    }
    assert_eq!(expected.len(), 1290);
    for _ in 0..10 {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(15), streams.join_next()).await.unwrap().unwrap().unwrap(),
            expected
        );
    }
}
