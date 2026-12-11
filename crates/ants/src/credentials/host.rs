//! A colony on a shared NATS cluster telling its host to close the connections of revoked users: the optional
//! `host.toml` of its auth directory ([`Host`]) and the colony-signed HTTPS request of [`send`], which the host verifies
//! against the colony's account keys before it re-signs the account JWT with the revocations and pushes it.
//!
//! The colony holds no operator key there, so the revocations recorded in the devices bucket
//! ([`crate::people::devices::record_revocations`]) stop the hub's own services at once, while the connections already
//! open and the credentials not expired close only when the host applies the same revocations to its JWT of the
//! account.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use hyper::http::{Method, Uri};
use ring::rand::{SecureRandom as _, SystemRandom};
use serde::{Deserialize, Serialize};

use crate::auth::{self, Revocations};
use crate::http;

/// The colony's settings for its NATS host, in the auth directory.
pub const HOST_FILE: &str = "host.toml";

/// The environment variable naming the host's revocation endpoint, which `--revocation-url` overrides and which
/// overrides [`HOST_FILE`].
pub const REVOCATION_URL_ENV: &str = "ANTS_REVOCATION_URL";

/// What the signature of a request covers before the compact JSON of its payload: no signature of another use of the
/// colony's keys is valid for it.
const DOMAIN: &str = "ants-host-revoke-v1\n";

/// How long a request is valid for, in seconds from when it was issued.
const VALID_FOR: u64 = 300;

const TIMEOUT: Duration = Duration::from_secs(20);

/// The longest answer read from the host.
const MAX_ANSWER: usize = 64 * 1024;

/// What the notice of a colony without an endpoint says, as `docs/spec/colony.md#a-colony-on-a-hub` requires.
pub const UNSET_NOTICE: &str = "revocations recorded in ants_devices (anthub, admin orders, assistant orders, sealing, \
     and renewals refuse these keys at once); no host revocation endpoint configured, so bus permissions stay open \
     until the host updates the account JWT or credentials expire.";

/// The contents of [`HOST_FILE`].
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct HostFile {
    revocation_url: Option<String>,
    ca_file: Option<PathBuf>,
}

/// The host's revocation endpoint of a colony on a shared cluster, if it has one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Host {
    /// Where [`send`] posts the revocations; none when the host takes none.
    pub revocation_url: Option<String>,
    /// The PEM file of the CA certificates trusted for the endpoint's certificate, instead of the system's.
    pub ca_file: Option<PathBuf>,
}

impl Host {
    /// The settings of `dir`'s [`HOST_FILE`], if it has one; the endpoint of `url` (`--revocation-url`) if given, else
    /// of [`REVOCATION_URL_ENV`], takes the place of the file's. A relative `ca_file` is relative to `dir`. Fails on a
    /// file that does not read, and on an endpoint [`check_url`] refuses.
    pub fn load(dir: &Path, url: Option<&str>) -> Result<Self> {
        let path = dir.join(HOST_FILE);
        let file: HostFile = match std::fs::read_to_string(&path) {
            Ok(text) => toml::from_str(&text).with_context(|| format!("reading {}", path.display()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => HostFile::default(),
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        let named = |value: Option<String>| value.map(|v| v.trim().to_owned()).filter(|v| !v.is_empty());
        let revocation_url = named(url.map(str::to_owned))
            .or_else(|| named(std::env::var(REVOCATION_URL_ENV).ok()))
            .or_else(|| named(file.revocation_url));
        if let Some(url) = &revocation_url {
            check_url(url).context("the host's revocation endpoint")?;
        }
        let ca_file = file.ca_file.map(|ca| if ca.is_relative() { dir.join(ca) } else { ca });
        Ok(Self { revocation_url, ca_file })
    }
}

/// Fail unless `url` is an https:// URL, or an http:// one of a loopback address (`127.0.0.1`, `[::1]`), which tests
/// use. The error never names the URL, which may hold a secret.
pub fn check_url(url: &str) -> Result<()> {
    let uri: Uri = url.parse().map_err(|_| anyhow::anyhow!("not a URL"))?;
    let Some(host) = uri.host() else { bail!("a URL without a host") };
    match uri.scheme_str() {
        Some("https") => Ok(()),
        Some("http") if matches!(host, "127.0.0.1" | "[::1]") => Ok(()),
        Some("http") => {
            bail!("a plain http:// URL: the endpoint must be https:// (http:// only on 127.0.0.1 or [::1])")
        }
        _ => bail!("not an https:// URL"),
    }
}

/// What the colony signs: the fields in lexicographic order, as compact JSON.
#[derive(Serialize)]
struct Payload<'a> {
    account: &'a str,
    expires_at: u64,
    issued_at: u64,
    kind: &'a str,
    nonce: &'a str,
    revocations: &'a BTreeMap<String, u64>,
    version: u32,
}

/// The request body: [`Payload`] and its signature.
#[derive(Serialize)]
struct Signed<'a> {
    #[serde(flatten)]
    payload: &'a Payload<'a>,
    signature: &'a str,
}

/// The bytes the signature of `payload` covers: [`DOMAIN`] and its compact JSON.
fn signed_bytes(payload: &Payload<'_>) -> Result<Vec<u8>> {
    let mut bytes = DOMAIN.as_bytes().to_vec();
    serde_json::to_writer(&mut bytes, payload)?;
    Ok(bytes)
}

/// The body of the request carrying `revocations` of the account `kind` ("bus", signed with `account.nk`, or "store",
/// signed with `store.nk`) issued at `issued_at`, with `nonce`.
fn body(
    key: &nkeys::KeyPair,
    kind: &str,
    revocations: &BTreeMap<String, u64>,
    issued_at: u64,
    nonce: &str,
) -> Result<Vec<u8>> {
    let account = key.public_key();
    let payload = Payload {
        account: &account,
        expires_at: issued_at + VALID_FOR,
        issued_at,
        kind,
        nonce,
        revocations,
        version: 1,
    };
    let signature = auth::sign(key, &signed_bytes(&payload)?)?;
    Ok(serde_json::to_vec(&Signed { payload: &payload, signature: &signature })?)
}

/// What the host answered to one request.
#[derive(Debug, PartialEq, Eq)]
pub struct Sent {
    /// "bus" or "store".
    pub kind: &'static str,
    /// The NATS server that applied it, as the host names it.
    pub server: String,
    /// How many revocations the account carries there.
    pub revoked: u64,
}

/// Post to the endpoint of `host` the revocations of the bus's account, and those of the store account when it has
/// some, each signed with the account's key in `dir`: the host closes the connections of the users revoked. Fails on
/// the first request the host does not apply; none when `host` has no endpoint.
pub async fn send(dir: &Path, host: &Host, revocations: &Revocations) -> Result<Vec<Sent>> {
    let Some(url) = &host.revocation_url else { return Ok(Vec::new()) };
    check_url(url).context("the host's revocation endpoint")?;
    let tls = host.ca_file.as_deref().map(http::tls_connector_from_pem).transpose()?;
    let mut requests: Vec<(&'static str, &str, &BTreeMap<String, u64>)> =
        vec![("bus", auth::ACCOUNT_SEED, &revocations.team)];
    if !revocations.store.is_empty() {
        requests.push(("store", auth::STORE_SEED, &revocations.store));
    }
    let mut sent = Vec::new();
    for (kind, seed, revocations) in requests {
        let key = auth::read_seed(&dir.join(seed))?;
        let body = body(&key, kind, revocations, auth::now()?, &nonce()?)?;
        let post =
            http::fetch_trusting(Method::POST, url, &[], Some(("application/json", body)), MAX_ANSWER, tls.as_ref());
        let (status, _, answer) = tokio::time::timeout(TIMEOUT, post)
            .await
            .map_err(|_| anyhow::anyhow!("no answer from the host's revocation endpoint within {TIMEOUT:?}"))?
            .with_context(|| format!("posting the {kind} account's revocations to the host"))?;
        if !status.is_success() {
            let hint =
                if status.as_u16() == 503 { " (the host could not push them to NATS: safe to retry)" } else { "" };
            bail!("the host's revocation endpoint answered {status} to the {kind} account's revocations{hint}");
        }
        let answer: serde_json::Value = serde_json::from_slice(&answer)
            .with_context(|| format!("the host's answer to the {kind} account's revocations is not JSON"))?;
        if answer["applied"] != true {
            bail!("the host did not apply the {kind} account's revocations");
        }
        sent.push(Sent {
            kind,
            server: answer["server"].as_str().unwrap_or("?").to_owned(),
            revoked: answer["revoked_count"].as_u64().unwrap_or(revocations.len() as u64),
        });
    }
    Ok(sent)
}

/// 16 random bytes in hex.
fn nonce() -> Result<String> {
    let mut bytes = [0u8; 16];
    SystemRandom::new().fill(&mut bytes).map_err(|_| anyhow::anyhow!("no system randomness"))?;
    Ok(bytes.iter().fold(String::new(), |mut hex, b| {
        let _ = write!(hex, "{b:02x}");
        hex
    }))
}

#[cfg(test)]
pub(crate) mod tests {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;

    use super::*;

    fn account() -> nkeys::KeyPair {
        nkeys::KeyPair::new_account()
    }

    #[test]
    fn only_https_and_loopback_http_endpoints_are_accepted() {
        for ok in ["https://hub.example/ants/v1/revocations", "http://127.0.0.1:8080/x", "http://[::1]:8080/x"] {
            check_url(ok).unwrap_or_else(|e| panic!("{ok}: {e:#}"));
        }
        for refused in [
            "http://hub.example/x",
            "http://localhost/x",
            "http://10.0.0.1/x",
            "ftp://hub.example/x",
            "hub.example",
            "",
        ] {
            let e = check_url(refused).unwrap_err();
            assert!(!format!("{e:#}").contains("hub.example"), "an error names the URL: {e:#}");
        }
    }

    #[test]
    fn the_payload_is_signed_with_its_domain_in_lexicographic_order() {
        let key = account();
        let revocations = BTreeMap::from([("UB".to_owned(), 7), ("UA".to_owned(), 5)]);
        let body = body(&key, "bus", &revocations, 1000, "00ff").unwrap();
        let sent: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let signature = sent["signature"].as_str().unwrap();
        let account = key.public_key();
        let payload = format!(
            "ants-host-revoke-v1\n{{\"account\":\"{account}\",\"expires_at\":1300,\"issued_at\":1000,\
             \"kind\":\"bus\",\"nonce\":\"00ff\",\"revocations\":{{\"UA\":5,\"UB\":7}},\"version\":1}}"
        );
        auth::check_signature(&account, payload.as_bytes(), signature).unwrap();
        assert!(auth::check_signature(&account, payload.replace("bus", "store").as_bytes(), signature).is_err());
        let bare = payload.strip_prefix("ants-host-revoke-v1\n").unwrap();
        assert!(auth::check_signature(&account, bare.as_bytes(), signature).is_err(), "the domain is signed");
        assert_eq!(sent["revocations"], serde_json::json!({ "UA": 5, "UB": 7 }));
        assert_eq!(sent["version"], 1);
    }

    #[test]
    fn host_toml_gives_the_endpoint_and_a_flag_overrides_it() {
        let dir = ants_test_support::scratch_dir("host-toml");
        assert_eq!(Host::load(&dir, None).unwrap().revocation_url, None);
        std::fs::write(
            dir.join(HOST_FILE),
            "revocation_url = \"https://hub.example/ants/v1/revocations\"\nca_file = \"ca.pem\"\n",
        )
        .unwrap();
        let host = Host::load(&dir, None).unwrap();
        assert_eq!(host.revocation_url.as_deref(), Some("https://hub.example/ants/v1/revocations"));
        assert_eq!(host.ca_file, Some(dir.join("ca.pem")));
        let host = Host::load(&dir, Some("http://127.0.0.1:9/x")).unwrap();
        assert_eq!(host.revocation_url.as_deref(), Some("http://127.0.0.1:9/x"));
        assert!(Host::load(&dir, Some("http://hub.example/x")).is_err());
        std::fs::write(dir.join(HOST_FILE), "revocation_url = \"http://hub.example/x\"\n").unwrap();
        assert!(Host::load(&dir, None).is_err(), "a plain http:// endpoint in the file is refused");
        std::fs::write(dir.join(HOST_FILE), "unknown = 1\n").unwrap();
        assert!(Host::load(&dir, None).is_err());
    }

    /// Serve `answers` in turn on a loopback port, each to one request; the requests' bodies as they come.
    pub(crate) async fn serve(answers: Vec<(u16, &'static str)>) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/ants/v1/revocations", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let mut bodies = Vec::new();
            for (status, answer) in answers {
                let (mut tcp, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let body = loop {
                    let mut buf = [0u8; 4096];
                    let n = tcp.read(&mut buf).await.unwrap();
                    assert!(n > 0, "the client closed before sending its body");
                    request.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&request).into_owned();
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let length = head
                            .lines()
                            .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length: ").map(str::to_owned))
                            .map_or(0, |l| l.trim().parse::<usize>().unwrap());
                        assert!(head.starts_with("POST /ants/v1/revocations "), "{head}");
                        if body.len() >= length {
                            break body.to_owned();
                        }
                    }
                };
                bodies.push(body);
                let reply = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",
                    answer.len()
                );
                tcp.write_all(reply.as_bytes()).await.unwrap();
            }
            bodies
        });
        (url, task)
    }

    fn colony(name: &str) -> PathBuf {
        let dir = ants_test_support::scratch_dir(name);
        auth::init_shared(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn the_bus_revocations_are_posted_signed_and_the_store_ones_only_when_there_are_some() {
        let dir = colony("host-bus");
        let (url, server) = serve(vec![
            (200, r#"{"applied":true,"server":"hub-1","revoked_count":2}"#),
            (200, r#"{"applied":true,"server":"hub-1","revoked_count":1}"#),
        ])
        .await;
        let host = Host { revocation_url: Some(url), ca_file: None };
        let bus = BTreeMap::from([("UA".to_owned(), 5), ("UB".to_owned(), 7)]);
        let store = BTreeMap::from([("UC".to_owned(), 9)]);
        let sent = send(&dir, &host, &Revocations { team: bus, store, ..Revocations::default() }).await.unwrap();
        assert_eq!(
            sent,
            [
                Sent { kind: "bus", server: "hub-1".to_owned(), revoked: 2 },
                Sent { kind: "store", server: "hub-1".to_owned(), revoked: 1 }
            ]
        );
        let bodies = server.await.unwrap();
        for (body, kind, key) in [
            (&bodies[0], "bus", auth::account_key(&dir).unwrap()),
            (&bodies[1], "store", auth::store_key(&dir).unwrap()),
        ] {
            let sent: serde_json::Value = serde_json::from_str(body).unwrap();
            assert_eq!(sent["kind"], kind);
            assert_eq!(sent["account"], key.as_str());
            assert_eq!(sent["expires_at"].as_u64().unwrap(), sent["issued_at"].as_u64().unwrap() + 300);
            assert_eq!(sent["nonce"].as_str().unwrap().len(), 32);
            let signature = sent["signature"].as_str().unwrap();
            let mut payload = sent.clone();
            payload.as_object_mut().unwrap().remove("signature");
            let data = [DOMAIN.as_bytes(), serde_json::to_string(&payload).unwrap().as_bytes()].concat();
            auth::check_signature(&key, &data, signature).unwrap();
        }
    }

    #[tokio::test]
    async fn no_store_request_goes_without_store_revocations() {
        let dir = colony("host-nostore");
        let (url, server) = serve(vec![(200, r#"{"applied":true,"server":"s","revoked_count":0}"#)]).await;
        let host = Host { revocation_url: Some(url), ca_file: None };
        let sent = send(&dir, &host, &Revocations::default()).await.unwrap();
        assert_eq!(sent.len(), 1, "the bus snapshot goes even when empty, so the host lifts expired revocations");
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_host_failing_to_apply_is_an_error_and_no_endpoint_is_none_sent() {
        let dir = colony("host-fail");
        let (url, _server) = serve(vec![(503, "{}"), (200, r#"{"applied":false}"#)]).await;
        let host = Host { revocation_url: Some(url), ca_file: None };
        let e = send(&dir, &host, &Revocations::default()).await.unwrap_err();
        assert!(format!("{e:#}").contains("503") && format!("{e:#}").contains("retry"), "{e:#}");
        let e = send(&dir, &host, &Revocations::default()).await.unwrap_err();
        assert!(format!("{e:#}").contains("did not apply"), "{e:#}");
        assert!(send(&dir, &Host::default(), &Revocations::default()).await.unwrap().is_empty());
        let plain = Host { revocation_url: Some("http://hub.example/x".to_owned()), ca_file: None };
        assert!(send(&dir, &plain, &Revocations::default()).await.is_err());
    }
}
