//! The [`Forge`] anthub is: its HTTPS API, read as the colony's human by signing in with the credentials the CLI
//! connects with, as anthub's own client does. The sign-in, a statement signed with the credentials' NKey and sent once
//! with their user JWT, answers a session token that every read carries. The credentials go to the configured origin
//! alone, over https (http for a loopback address only), and a session lasts the one view asked for.

use std::path::{Path, PathBuf};

use ants_daemon::secrets::{creds, keystore};
use anyhow::{Context as _, Result, bail};
use data_encoding::BASE64URL_NOPAD;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use hyper::http::{Method, StatusCode};
use serde::Deserialize;
use serde::de::DeserializeOwned;

use super::{Forge, Found, PullDetails, PullRef, QueueEntry, RepoRef};

/// Anthub API version implemented by the two views.
const API_VERSION: &str = "0.5.0";

/// Most bytes of an answer read.
const MAX_ANSWER: usize = 8 << 20;

/// Anthub at `origin`, asked as the human of the credentials at `creds`.
pub struct Anthub {
    origin: String,
    creds: PathBuf,
}

#[derive(Deserialize)]
struct Session {
    #[serde(default)]
    account: String,
    token: String,
}

impl Anthub {
    /// Anthub at `origin` (`scheme://host`), which must be https unless it is a loopback address.
    pub fn new(origin: &str, creds: &Path) -> Result<Self> {
        let loopback = ["http://127.0.0.1", "http://localhost"]
            .iter()
            .any(|local| origin.strip_prefix(local).is_some_and(|rest| rest.is_empty() || rest.starts_with(':')));
        if !origin.starts_with("https://") && !loopback {
            bail!("the forge {origin} is not https, which the sign-in with the credentials needs");
        }
        Ok(Self { origin: origin.to_owned(), creds: creds.to_path_buf() })
    }

    async fn sign_in(&self) -> Result<Session> {
        let (jwt, key) = creds::load(&self.creds, keystore::os())?;
        let at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs();
        let statement = format!("anthub-sign-in\n{}\n{at}", self.origin);
        let signature = key.sign(statement.as_bytes()).map_err(|e| anyhow::anyhow!("signing in: {e}"))?;
        let body = serde_json::json!({ "jwt": jwt, "at": at, "signature": BASE64URL_NOPAD.encode(&signature) });
        self.call("/api/session", None, Some(serde_json::to_vec(&body)?)).await
    }

    /// `path` of the forge as `session` may read it, or the sign-in with `body` when it has none.
    async fn call<T: DeserializeOwned>(
        &self,
        path: &str,
        session: Option<&Session>,
        body: Option<Vec<u8>>,
    ) -> Result<T> {
        let method = if body.is_some() { Method::POST } else { Method::GET };
        let mut headers = vec![("anthub-version", API_VERSION.to_owned())];
        if let Some(session) = session {
            headers.push(("authorization", format!("Bearer {}", session.token)));
        }
        let body = body.map(|body| ("application/json", body));
        let url = format!("{}{path}", self.origin);
        let (status, answer) = crate::http::fetch(method, &url, &headers, body, MAX_ANSWER)
            .await
            .with_context(|| format!("asking the forge {}", self.origin))?;
        if !status.is_success() {
            let error = serde_json::from_slice::<serde_json::Value>(&answer)
                .ok()
                .and_then(|v| v["error"].as_str().map(super::text::clean));
            return Err(match (status, error) {
                (_, Some(error)) => anyhow::anyhow!("the forge {} refused: {error}", self.origin),
                (StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN, None) => {
                    anyhow::anyhow!("the forge {} refused these credentials ({status})", self.origin)
                }
                (_, None) => anyhow::anyhow!("the forge {} answered {status}", self.origin),
            });
        }
        serde_json::from_slice(&answer).with_context(|| {
            format!("the answer of the forge {} is too long, broke off or is no JSON as expected", self.origin)
        })
    }

    async fn read<T: DeserializeOwned>(&self, repo: &RepoRef, path: &str) -> Result<Found<T>> {
        let session = self.sign_in().await?;
        let account = repo.account.clone().unwrap_or_else(|| session.account.clone());
        if account.is_empty() {
            bail!("the forge named no account for {}: ask as ACCOUNT/{}", repo.name, repo.name);
        }
        let value = self.call(&format!("/api/repos/{account}/{}{path}", repo.name), Some(&session), None).await?;
        Ok(Found { account, repo: repo.name.clone(), value })
    }
}

impl Forge for Anthub {
    fn pull<'a>(&'a self, pull: &'a PullRef) -> LocalBoxFuture<'a, Result<Found<PullDetails>>> {
        async move { self.read(&pull.repo, &format!("/pulls/{}", pull.number)).await }.boxed_local()
    }

    fn queue<'a>(&'a self, repo: &'a RepoRef) -> LocalBoxFuture<'a, Result<Found<Vec<QueueEntry>>>> {
        async move { self.read(repo, "/queue").await }.boxed_local()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nkeys::KeyPair;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;

    /// What a request of the fake forge carried: its line, its authorization and its body.
    type Seen = Arc<Mutex<Vec<(String, Option<String>, String)>>>;

    /// A forge on a loopback port answering each request in turn with `answers` (status, body), and what it saw.
    async fn forge_answering(answers: Vec<(u16, String)>) -> (String, Seen) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let seen: Seen = Arc::default();
        let log = seen.clone();
        tokio::spawn(async move {
            for (status, body) in answers {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(stream.read_u8().await.unwrap());
                }
                let head = String::from_utf8(head).unwrap();
                let header = |name: &str| {
                    head.lines().find_map(|l| {
                        l.to_ascii_lowercase()
                            .strip_prefix(&format!("{name}: "))
                            .map(|_| l[name.len() + 2..].to_owned())
                    })
                };
                assert_eq!(header("anthub-version").as_deref(), Some("0.5.0"));
                let length: usize = header("content-length").map_or(0, |l| l.parse().unwrap());
                let mut sent = vec![0; length];
                stream.read_exact(&mut sent).await.unwrap();
                let line = head.lines().next().unwrap().to_owned();
                log.lock().unwrap().push((line, header("authorization"), String::from_utf8(sent).unwrap()));
                let answer =
                    format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                stream.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        (origin, seen)
    }

    fn creds_file(dir: &Path) -> (PathBuf, KeyPair) {
        let key = KeyPair::new_user();
        let path = dir.join("alice.creds");
        std::fs::write(&path, creds::text("header.payload.signature", &key.seed().unwrap())).unwrap();
        (path, key)
    }

    const SESSION: &str = r#"{"name":"alice","account":"quang","token":"tok","expires_at":9}"#;

    #[tokio::test]
    async fn a_pull_request_is_read_with_the_session_of_a_sign_in_the_credentials_signed_for_the_origin() {
        let pull = r#"{"number":7,"title":"T","state":"open","blockers":["needs 1 approval"],"future":1,
                       "queue":{"position":1,"number":7,"state":"queued","sha":"abc","base":"def","checks":[]}}"#;
        let (origin, seen) = forge_answering(vec![(200, SESSION.to_owned()), (200, pull.to_owned())]).await;
        let dir = ants_test_support::scratch_dir("forge-pull");
        let (path, key) = creds_file(&dir);
        let anthub = Anthub::new(&origin, &path).unwrap();
        let found = anthub.pull(&PullRef::parse("ants#7", &origin).unwrap()).await.unwrap();
        assert_eq!((found.account.as_str(), found.repo.as_str()), ("quang", "ants"), "the session's account fills in");
        assert_eq!(found.value.blockers, ["needs 1 approval"]);
        assert_eq!(found.value.queue.unwrap().position, 1);

        let seen = seen.lock().unwrap();
        assert_eq!(seen[0].0, "POST /api/session HTTP/1.1");
        assert_eq!(seen[0].1, None, "the sign-in carries no token");
        let body: serde_json::Value = serde_json::from_str(&seen[0].2).unwrap();
        assert_eq!(body["jwt"], "header.payload.signature");
        let statement = format!("anthub-sign-in\n{origin}\n{}", body["at"]);
        let signature = BASE64URL_NOPAD.decode(body["signature"].as_str().unwrap().as_bytes()).unwrap();
        key.verify(statement.as_bytes(), &signature).expect("signed for the origin, as anthub checks it");
        assert_eq!(seen[1].0, "GET /api/repos/quang/ants/pulls/7 HTTP/1.1");
        assert_eq!(seen[1].1.as_deref(), Some("Bearer tok"));
        ants_test_support::remove_scratch(&dir);
    }

    #[tokio::test]
    async fn a_queue_is_read_for_the_account_named_and_a_refusal_is_told_cleaned_of_control_characters() {
        let queue = r#"[{"position":1,"number":4,"state":"running","sha":"a","base":"b","checks":[]}]"#;
        let refusal = "{\"error\":\"not \\u001b[31myours\"}";
        let (origin, seen) = forge_answering(vec![
            (200, SESSION.to_owned()),
            (200, queue.to_owned()),
            (200, SESSION.to_owned()),
            (403, refusal.to_owned()),
        ])
        .await;
        let dir = ants_test_support::scratch_dir("forge-queue");
        let (path, _) = creds_file(&dir);
        let anthub = Anthub::new(&origin, &path).unwrap();
        let found = anthub.queue(&RepoRef::parse("other/ants").unwrap()).await.unwrap();
        assert_eq!(found.account, "other");
        assert_eq!(found.value[0].number, 4);
        assert_eq!(seen.lock().unwrap()[1].0, "GET /api/repos/other/ants/queue HTTP/1.1");
        let e = anthub.queue(&RepoRef::parse("ants").unwrap()).await.unwrap_err().to_string();
        assert!(e.ends_with("refused: not [31myours"), "{e}");
        ants_test_support::remove_scratch(&dir);
    }

    #[tokio::test]
    async fn a_sign_in_refused_says_so_and_no_pull_request_is_asked_for() {
        let (origin, seen) =
            forge_answering(vec![(401, r#"{"error":"signed in too long ago, or a clock is wrong"}"#.to_owned())]).await;
        let dir = ants_test_support::scratch_dir("forge-refused");
        let (path, _) = creds_file(&dir);
        let e =
            Anthub::new(&origin, &path).unwrap().pull(&PullRef::parse("ants#7", &origin).unwrap()).await.unwrap_err();
        assert!(e.to_string().contains("refused: signed in too long ago"), "{e}");
        assert_eq!(seen.lock().unwrap().len(), 1);
        ants_test_support::remove_scratch(&dir);
    }

    #[tokio::test]
    async fn credentials_without_a_readable_seed_fail_before_anything_is_sent() {
        let (origin, seen) = forge_answering(vec![]).await;
        let dir = ants_test_support::scratch_dir("forge-noseed");
        let path = dir.join("none.creds");
        let e = Anthub::new(&origin, &path).unwrap().queue(&RepoRef::parse("ants").unwrap()).await.unwrap_err();
        assert!(format!("{e:#}").contains("none.creds"), "{e:#}");
        assert!(seen.lock().unwrap().is_empty());
        ants_test_support::remove_scratch(&dir);
    }

    #[test]
    fn only_https_or_a_loopback_address_is_signed_in_to() {
        let at = |origin| Anthub::new(origin, Path::new("/x.creds")).is_ok();
        assert!(at("https://anthub.example") && at("https://anthub.example:8443"));
        assert!(at("http://127.0.0.1:3000") && at("http://localhost") && !at("http://[::1]:1"));
        assert!(!at("http://anthub.example") && !at("http://localhost.evil.example") && !at("http://127.0.0.1.evil"));
    }
}
