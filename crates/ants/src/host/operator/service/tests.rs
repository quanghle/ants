//! The operator service against a real nats-server running as a shared host's hub (operator JWT with a signing key and
//! `strict_signing_key_usage`, full resolver with deletion allowed): colonies' accounts created, updated, revoked in
//! and deleted over the Unix socket, and what a colony's users then reach, or no longer do.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ants_test_support::{NatsServer, eventually, remove_scratch, scratch_dir};
use http_body_util::{BodyExt as _, Full};
use hyper::Request;
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use nkeys::KeyPair;
use serde_json::{Value, json};
use tokio::net::UnixStream;

use super::super::config::{Config, Role};
use super::super::init::{self, HUB_CONF, OPERATOR_JWT, ROOT_SEED, SIGNING_SEED};
use super::{Operator, bind, serve_on};
use crate::auth;

/// The storage of each tier in these tests: small, as a server refuses a limit above the free space of its disk.
const PERSONAL_DISK: i64 = 64 << 20;
const TEAM_DISK: i64 = 128 << 20;

/// A hub for the operator, the operator serving it and what stops them.
struct Hub {
    server: NatsServer,
    out: PathBuf,
    socket: PathBuf,
    operator: Arc<Operator>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for Hub {
    fn drop(&mut self) {
        drop(self.stop.take());
        let _ = std::fs::remove_file(&self.socket);
        remove_scratch(&self.out);
    }
}

fn uid() -> u32 {
    // SAFETY: geteuid has no preconditions.
    unsafe { libc::geteuid() }
}

fn socket_path() -> PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    // A Unix socket path is limited to about 100 bytes: not under the scratch directories.
    PathBuf::from(format!("/tmp/ants-op-{}-{}.sock", std::process::id(), N.fetch_add(1, Ordering::Relaxed)))
}

/// A hub whose `hub-base.conf` `tweak` may change, and an operator serving `role` to this user. None without
/// nats-server.
async fn hub(role: Role, tweak: impl FnOnce(&Path, &mut String)) -> Option<Hub> {
    let out = scratch_dir("operator-hub");
    let out_dir = out.clone();
    let mut tweak = Some(tweak);
    let server = NatsServer::spawn_with(|dir| {
        let args = init::Args::for_test(&out_dir, &dir.join("resolver"), &dir.join("js"));
        init::offline(&args).unwrap();
        let mut conf = std::fs::read_to_string(out_dir.join(HUB_CONF)).unwrap();
        (tweak.take().unwrap())(&out_dir, &mut conf);
        conf
    })?;
    let socket = socket_path();
    std::fs::write(
        out.join("operator.toml"),
        format!(
            "socket = {socket:?}\nnats = {:?}\n[[peers]]\nuid = {}\nrole = {:?}\n\
             [tiers.personal]\ndisk_storage = {PERSONAL_DISK}\n[tiers.team]\ndisk_storage = {TEAM_DISK}\n",
            server.url,
            uid(),
            if role == Role::Accounts { "accounts" } else { "signer" },
        ),
    )
    .unwrap();
    let config = Config::load(&out.join("operator.toml")).unwrap();
    let operator = Operator::open(&config).unwrap();
    let listener = bind(&socket).unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(serve_on(operator.clone(), listener, async move {
        let _ = stopped.await;
    }));
    Some(Hub { server, out, socket, operator, stop: Some(stop) })
}

async fn call(socket: &Path, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let stream = UnixStream::connect(socket).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(connection);
    request_on(&mut sender, method, path, body).await
}

async fn request_on(
    sender: &mut hyper::client::conn::http1::SendRequest<Full<Bytes>>,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let body = body.map_or_else(String::new, |body| body.to_string());
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "operator")
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

impl Hub {
    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        call(&self.socket, method, path, body).await
    }

    async fn create(&self, colony: &Colony, tier: &str) -> (u16, Value) {
        self.call("POST", "/internal/v1/accounts", Some(json!({ "host_spec": colony.spec, "tier": tier }))).await
    }

    /// The `disk_storage` the server holds in the JWT of `account`.
    fn stored_disk_limit(&self, account: &str) -> Option<i64> {
        let jwt = std::fs::read_to_string(self.resolver_file(account)).ok()?;
        let (_, body) = ants_proto::verified_jwt(&jwt).ok()?;
        body["nats"]["limits"]["disk_storage"].as_i64()
    }

    fn resolver_file(&self, account: &str) -> PathBuf {
        self.server.dir().join("resolver").join(format!("{account}.jwt"))
    }
}

/// A colony's keys, as `ants auth init --shared` makes them.
struct Colony {
    dir: PathBuf,
    spec: Value,
    bus: String,
    store: String,
}

impl Colony {
    fn new() -> Self {
        let dir = scratch_dir("operator-colony");
        auth::init_shared(&dir).unwrap();
        let spec = auth::host_spec(&dir).unwrap();
        let (bus, store) = (auth::account_key(&dir).unwrap(), auth::store_key(&dir).unwrap());
        Self { dir, spec, bus, store }
    }

    /// The credentials file of a new user of the bus account, allowed everything, and its public key.
    fn user(&self, name: &str) -> (PathBuf, String) {
        let account = auth::read_seed(&self.dir.join(auth::ACCOUNT_SEED)).unwrap();
        let user = KeyPair::new_user();
        let nats = json!({
            "pub": { "allow": [">"] }, "sub": { "allow": [">"] }, "subs": -1, "data": -1, "payload": -1,
            "type": "user", "version": 2,
        });
        let jwt = auth::signed(&account, &user.public_key(), name, nats, Some(auth::now().unwrap()), None).unwrap();
        let path = self.dir.join(format!("{name}.creds"));
        auth::write_creds(&path, &jwt, &user).unwrap();
        (path, user.public_key())
    }

    async fn connect(&self, creds: &Path, url: &str) -> Result<async_nats::Client, async_nats::ConnectError> {
        async_nats::ConnectOptions::with_credentials_file(creds).await.unwrap().connect(url).await
    }
}

impl Drop for Colony {
    fn drop(&mut self) {
        remove_scratch(&self.dir);
    }
}

/// The JetStream storage the account's users see as their limit: the store account's, through the import.
async fn storage_limit(client: &async_nats::Client) -> i64 {
    let jetstream = async_nats::jetstream::new(client.clone());
    jetstream.query_account().await.unwrap().limits.max_storage.unwrap()
}

#[tokio::test]
async fn a_colony_created_on_the_host_serves_its_users_jetstream_through_its_store_account() {
    let Some(hub) = hub(Role::Accounts, |_, _| ()).await else { return };
    let colony = Colony::new();

    let (status, created) = hub.create(&colony, "personal").await;
    assert_eq!(status, 200, "{created}");
    assert_eq!(created["created"], true);
    assert_eq!(created["pushed"], json!(["store", "bus"]));
    assert_eq!(
        (created["bus_pub"].as_str(), created["store_pub"].as_str()),
        (Some(&*colony.bus), Some(&*colony.store))
    );

    // Both JWTs are signed by the delegated signing key, never the root key.
    let signing = auth::read_seed(&hub.out.join(SIGNING_SEED)).unwrap().public_key();
    for account in [&colony.bus, &colony.store] {
        let jwt = std::fs::read_to_string(hub.resolver_file(account)).unwrap();
        assert_eq!(auth::verified(&jwt).unwrap().iss, signing);
    }

    let (creds, _) = colony.user("ant");
    let client = colony.connect(&creds, &hub.server.url).await.unwrap();
    let jetstream = async_nats::jetstream::new(client.clone());
    let bucket = jetstream
        .create_key_value(async_nats::jetstream::kv::Config { bucket: "colony".to_owned(), ..Default::default() })
        .await
        .unwrap();
    bucket.put("key", "value".into()).await.unwrap();
    assert_eq!(bucket.get("key").await.unwrap().unwrap(), "value");
    assert_eq!(storage_limit(&client).await, PERSONAL_DISK);

    // Creating it again changes nothing and pushes it again.
    let (status, again) = hub.create(&colony, "personal").await;
    assert_eq!((status, &again["created"]), (200, &json!(false)), "{again}");
    // With another tier or spec it is an update's to make.
    let (status, refused) = hub.create(&colony, "team").await;
    assert_eq!(status, 409, "{refused}");
    let (status, shown) = hub.call("GET", &format!("/internal/v1/accounts/{}", colony.bus), None).await;
    assert_eq!((status, shown["tier"].as_str(), shown["state"].as_str()), (200, Some("personal"), Some("active")));
}

#[tokio::test]
async fn an_account_signed_by_the_root_key_is_refused_by_the_hub() {
    let Some(hub) = hub(Role::Accounts, |_, _| ()).await else { return };
    let root = auth::read_seed(&hub.out.join(ROOT_SEED)).unwrap();
    let colony = Colony::new();
    let spec = super::super::accounts::Spec::parse(&colony.spec).unwrap();
    let limits = super::super::accounts::Limits::of(super::super::config::Tiers::default().personal);
    let accounts =
        super::super::accounts::sign(&root, &spec, &limits, &Default::default(), auth::now().unwrap()).unwrap();
    let sys =
        super::super::sys::Sys::connect(&hub.server.url, &auth::read_seed(&hub.out.join(init::SYSTEM_SEED)).unwrap())
            .await
            .unwrap();
    let error = sys.update(&colony.bus, accounts.bus).await.unwrap_err();
    assert!(!error.to_string().is_empty(), "{error:#}");
    assert!(!hub.resolver_file(&colony.bus).exists());
}

#[tokio::test]
async fn an_update_changes_the_limits_and_the_issue_times_never_go_back_within_a_second() {
    let Some(hub) = hub(Role::Accounts, |_, _| ()).await else { return };
    let colony = Colony::new();
    assert_eq!(hub.create(&colony, "personal").await.0, 200);
    let (creds, _) = colony.user("ant");
    let client = colony.connect(&creds, &hub.server.url).await.unwrap();
    assert_eq!(storage_limit(&client).await, PERSONAL_DISK);

    let path = format!("/internal/v1/accounts/{}", colony.bus);
    let (status, updated) = hub.call("PUT", &path, Some(json!({ "tier": "team" }))).await;
    assert_eq!(status, 200, "{updated}");
    assert_eq!(updated["pushed"], json!(["bus", "store"]));
    eventually("the server stores the team tier's JWT", async || {
        hub.stored_disk_limit(&colony.store) == Some(TEAM_DISK)
    })
    .await;
    eventually("the server applies the team tier's storage", async || storage_limit(&client).await == TEAM_DISK).await;

    let (status, back) = hub.call("PUT", &path, Some(json!({ "tier": "personal", "host_spec": colony.spec }))).await;
    assert_eq!(status, 200, "{back}");
    eventually("the server applies the personal tier again", async || storage_limit(&client).await == PERSONAL_DISK)
        .await;

    let other = Colony::new();
    let (status, error) = hub.call("PUT", &path, Some(json!({ "host_spec": other.spec }))).await;
    assert_eq!(status, 400, "{error}");
    let (status, _) = hub.call("PUT", &path, Some(json!({}))).await;
    assert_eq!(status, 400);
    let missing = format!("/internal/v1/accounts/{}", other.bus);
    assert_eq!(hub.call("PUT", &missing, Some(json!({ "tier": "team" }))).await.0, 404);
}

#[tokio::test]
async fn revoked_users_are_refused_by_the_hub_and_a_colony_over_the_cap_is_refused_whole() {
    let Some(hub) = hub(Role::Accounts, |_, _| ()).await else { return };
    let colony = Colony::new();
    assert_eq!(hub.create(&colony, "team").await.0, 200);
    let (revoked_creds, revoked) = colony.user("revoked");
    let (kept_creds, _) = colony.user("kept");
    let client = colony.connect(&revoked_creds, &hub.server.url).await.unwrap();

    let path = format!("/internal/v1/accounts/{}/revocations", colony.bus);
    let entry = json!({ "key": revoked, "revoked_at": auth::now().unwrap() });
    let (status, answer) = hub.call("POST", &path, Some(json!({ "bus": [entry] }))).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["pushed"], json!(["bus"]));
    assert_eq!(answer["revoked_count"], json!({ "bus": 1, "store": 0 }));

    assert!(colony.connect(&revoked_creds, &hub.server.url).await.is_err());
    assert!(colony.connect(&kept_creds, &hub.server.url).await.is_ok());
    eventually("the revoked user's open connection is closed", async || {
        client.connection_state() != async_nats::connection::State::Connected
    })
    .await;

    // A key never expiring stays; one expired is dropped with the next request.
    let gone = json!({ "key": KeyPair::new_user().public_key(), "revoked_at": 5, "expires_at": 6 });
    let (_, answer) = hub.call("POST", &path, Some(json!({ "bus": [gone] }))).await;
    assert_eq!(answer["revoked_count"], json!({ "bus": 1, "store": 0 }));

    let too_many: Vec<Value> =
        (0..=8_000).map(|_| json!({ "key": KeyPair::new_user().public_key(), "revoked_at": 1 })).collect();
    let (status, answer) = hub.call("POST", &path, Some(json!({ "bus": too_many }))).await;
    assert_eq!(status, 400, "{answer}");
    let (_, shown) = hub.call("GET", &format!("/internal/v1/accounts/{}", colony.bus), None).await;
    assert_eq!(shown["revoked_count"], json!({ "bus": 1, "store": 0 }));
    let (status, _) = hub.call("POST", &path, Some(json!({ "bus": [{ "key": "UNOTAKEY", "revoked_at": 1 }] }))).await;
    assert_eq!(status, 400);
}

#[tokio::test]
async fn system_and_opposite_account_keys_are_reserved() {
    let Some(hub) = hub(Role::Accounts, |_, _| ()).await else { return };
    let colony = Colony::new();
    assert_eq!(hub.create(&colony, "personal").await.0, 200);
    for (target, source) in [
        (auth::ACCOUNT_SEED, hub.out.join(init::SYSTEM_SEED)),
        (auth::STORE_SEED, hub.out.join(init::SYSTEM_SEED)),
        (auth::ACCOUNT_SEED, colony.dir.join(auth::STORE_SEED)),
        (auth::STORE_SEED, colony.dir.join(auth::ACCOUNT_SEED)),
    ] {
        let mut other = Colony::new();
        std::fs::copy(source, other.dir.join(target)).unwrap();
        other.spec = auth::host_spec(&other.dir).unwrap();
        assert_eq!(hub.create(&other, "personal").await.0, 409);
    }
}

#[tokio::test]
async fn a_delete_purges_the_store_then_deletes_both_claims_and_repeats_with_the_same_answer() {
    let Some(hub) = hub(Role::Accounts, |_, _| ()).await else { return };
    let colony = Colony::new();
    assert_eq!(hub.create(&colony, "personal").await.0, 200);
    let (creds, _) = colony.user("ant");
    let client = colony.connect(&creds, &hub.server.url).await.unwrap();
    let jetstream = async_nats::jetstream::new(client.clone());
    let bucket = jetstream
        .create_key_value(async_nats::jetstream::kv::Config { bucket: "colony".to_owned(), ..Default::default() })
        .await
        .unwrap();
    bucket.put("key", "value".into()).await.unwrap();
    let files = hub.server.dir().join("js").join("jetstream").join(&colony.store);
    assert!(files.exists(), "{}", files.display());

    let path = format!("/internal/v1/accounts/{}", colony.bus);
    let bus = colony.bus.clone();
    hub.operator
        .db
        .run(move |conn| {
            conn.execute(
                "WITH RECURSIVE users(n) AS (VALUES (1) UNION ALL SELECT n+1 FROM users WHERE n<8000)
            INSERT INTO revocations(bus_pub, account, key, revoked_at) SELECT ?1, 'bus', 'U'||n, 1 FROM users",
                [bus],
            )?;
            Ok(())
        })
        .await
        .unwrap();
    let (status, deleted) = hub.call("DELETE", &path, None).await;
    assert_eq!(status, 200, "{deleted}");
    assert_eq!(deleted["deleted"], true);
    assert!(deleted.get("pending_root_delete").is_none(), "{deleted}");

    assert!(colony.connect(&creds, &hub.server.url).await.is_err());
    eventually("the server drops the claims and the store's files", async || {
        !hub.resolver_file(&colony.bus).exists() && !hub.resolver_file(&colony.store).exists() && !files.exists()
    })
    .await;
    assert_eq!(hub.call("GET", &path, None).await.0, 404);

    let (status, again) = hub.call("DELETE", &path, None).await;
    assert_eq!((status, &again["deleted"]), (200, &json!(false)), "{again}");
    let (status, pending) = hub.call("GET", "/internal/v1/pending-root-deletes", None).await;
    assert_eq!((status, pending["pending"].as_array().map(Vec::len)), (200, Some(0)));
}

#[tokio::test]
async fn a_hub_that_refuses_deletions_keeps_the_accounts_dead_and_lists_them_for_the_root_key() {
    let Some(hub) =
        hub(Role::Accounts, |_, conf| *conf = conf.replace("allow_delete: true", "allow_delete: false")).await
    else {
        return;
    };
    let colony = Colony::new();
    assert_eq!(hub.create(&colony, "personal").await.0, 200);
    let (creds, _) = colony.user("ant");
    assert!(colony.connect(&creds, &hub.server.url).await.is_ok());

    let path = format!("/internal/v1/accounts/{}", colony.bus);
    let (status, deleted) = hub.call("DELETE", &path, None).await;
    assert_eq!(status, 200, "{deleted}");
    assert_eq!((&deleted["deleted"], &deleted["pending_root_delete"]), (&json!(true), &json!(true)));
    assert_eq!(deleted["pushed"], json!(["bus", "store"]));

    assert!(colony.connect(&creds, &hub.server.url).await.is_err());
    assert!(hub.resolver_file(&colony.bus).exists());
    assert_eq!(hub.call("GET", &path, None).await.0, 404);
    let (_, pending) = hub.call("GET", "/internal/v1/pending-root-deletes", None).await;
    assert_eq!(pending["pending"][0]["bus"], colony.bus.as_str());
    assert_eq!(pending["pending"][0]["store"], colony.store.as_str());
    assert_eq!(hub.create(&colony, "personal").await.0, 409);
    // The same answer again, and nothing listed twice.
    assert_eq!(hub.call("DELETE", &path, None).await.1["deleted"], false);
    let (_, pending) = hub.call("GET", "/internal/v1/pending-root-deletes", None).await;
    assert_eq!(pending["pending"].as_array().map(Vec::len), Some(1));
}

#[tokio::test]
async fn a_service_may_ask_only_what_its_role_allows_and_a_stranger_nothing() {
    let Some(hub) = hub(Role::Signer, |_, _| ()).await else { return };
    let colony = Colony::new();
    let (status, answer) = hub.create(&colony, "personal").await;
    assert_eq!(status, 403, "{answer}");
    let path = format!("/internal/v1/accounts/{}", colony.bus);
    assert_eq!(hub.call("DELETE", &path, None).await.0, 403);
    assert_eq!(hub.call("PUT", &path, Some(json!({ "tier": "team" }))).await.0, 403);
    assert_eq!(hub.call("GET", "/internal/v1/pending-root-deletes", None).await.0, 403);
    assert_eq!(hub.call("GET", &path, None).await.0, 404);
    assert_eq!(hub.call("POST", &format!("{path}/revocations"), Some(json!({}))).await.0, 404);
    assert_eq!(hub.call("GET", "/internal/v1/nothing", None).await.0, 404);

    let stream = UnixStream::connect(&hub.socket).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(connection);
    assert_eq!(request_on(&mut sender, "GET", &path, None).await.0, 404);
    hub.operator.reload(&{
        let mut config = Config::load(&hub.out.join("operator.toml")).unwrap();
        config.peers.clear();
        config
    });
    assert_eq!(request_on(&mut sender, "GET", &path, None).await.0, 403);
    assert_eq!(hub.call("GET", &path, None).await.0, 403);
}

#[tokio::test]
async fn resigning_after_a_rotation_has_the_new_signing_key_sign_every_colony() {
    let new = KeyPair::new_operator();
    let trusting_both = |out: &Path, conf: &mut String| {
        // The hub trusts the old and the new signing key, as between the first and last step of a rotation.
        let root = auth::read_seed(&out.join(ROOT_SEED)).unwrap();
        let old = auth::read_seed(&out.join(SIGNING_SEED)).unwrap();
        let system = auth::read_seed(&out.join(init::SYSTEM_SEED)).unwrap();
        let jwt = init::operator_jwt_with(&root, &[&old, &new], &system).unwrap();
        *conf = conf
            .lines()
            .map(|line| if line.starts_with("operator: ") { format!("operator: {jwt}") } else { line.to_owned() })
            .collect::<Vec<_>>()
            .join("\n");
    };
    let Some(mut hub) = hub(Role::Accounts, trusting_both).await else { return };
    let old = auth::read_seed(&hub.out.join(SIGNING_SEED)).unwrap().public_key();
    let colonies = [Colony::new(), Colony::new()];
    for colony in &colonies {
        assert_eq!(hub.create(colony, "personal").await.0, 200);
        let jwt = std::fs::read_to_string(hub.resolver_file(&colony.bus)).unwrap();
        assert_eq!(auth::verified(&jwt).unwrap().iss, old);
    }

    auth::write_seed(&hub.out.join("new-signing.nk"), &new).unwrap();
    let mut config = Config::load(&hub.out.join("operator.toml")).unwrap();
    config.signing_key = hub.out.join("new-signing.nk");
    let rotated = Operator::open(&config).unwrap();
    let path = hub.out.join(init::SYSTEM_JWT);
    let prior = init::read_jwt(&path);
    assert_eq!(rotated.resign_all(&path).await.unwrap(), 2);
    let jwt = init::read_jwt(&path);
    let issued = |s: &str| ants_proto::verified_jwt(s).unwrap().1["iat"].as_u64().unwrap();
    assert!(issued(&jwt) > issued(&prior));
    assert_eq!(auth::verified(&jwt).unwrap().iss, new.public_key());
    let system = &rotated.system;
    eventually("the resolver holds the rotated system JWT", async || {
        std::fs::read_to_string(hub.resolver_file(&system.public_key())).is_ok_and(|s| s.trim() == jwt)
    })
    .await;
    hub.server.stop();
    let root = auth::read_seed(&hub.out.join(ROOT_SEED)).unwrap();
    let operator = init::operator_jwt(&root, &new, system).unwrap();
    let conf = hub.server.dir().join("nats.conf");
    let text = std::fs::read_to_string(&conf).unwrap().replace(&prior, &jwt);
    let text = text
        .lines()
        .map(|line| if line.starts_with("operator: ") { format!("operator: {operator}") } else { line.to_owned() })
        .collect::<Vec<_>>()
        .join("\n");
    ants_test_support::write_conf(&conf, &text);
    hub.server.start_again();
    super::Sys::connect(&hub.server.url, system).await.unwrap();
    for colony in &colonies {
        for account in [&colony.bus, &colony.store] {
            eventually("the server holds the account signed by the new key", async || {
                let jwt = std::fs::read_to_string(hub.resolver_file(account)).unwrap();
                auth::verified(&jwt).unwrap().iss == new.public_key()
            })
            .await;
        }
        // Their users keep their connections' credentials: the accounts' keys did not change.
        let (creds, _) = colony.user("ant");
        assert!(colony.connect(&creds, &hub.server.url).await.is_ok());
    }
}

#[test]
fn a_new_operator_is_written_once_and_the_root_key_signs_only_the_operator_jwt() {
    let out = scratch_dir("operator-init");
    let args = init::Args::for_test(&out, Path::new("/var/lib/nats/resolver"), Path::new("/var/lib/nats/jetstream"));
    init::offline(&args).unwrap();

    let root = auth::read_seed(&out.join(ROOT_SEED)).unwrap().public_key();
    let signing = auth::read_seed(&out.join(SIGNING_SEED)).unwrap().public_key();
    let system = auth::read_seed(&out.join(init::SYSTEM_SEED)).unwrap().public_key();
    let (claims, body) = ants_proto::verified_jwt(&init::read_jwt(&out.join(OPERATOR_JWT))).unwrap();
    assert_eq!((claims.iss.as_str(), claims.sub.as_str()), (root.as_str(), root.as_str()));
    assert_eq!(body["nats"]["signing_keys"], json!([signing]));
    assert_eq!(body["nats"]["strict_signing_key_usage"], true);
    assert_eq!(body["nats"]["system_account"], system.as_str());
    let (claims, _) = ants_proto::verified_jwt(&init::read_jwt(&out.join(init::SYSTEM_JWT))).unwrap();
    assert_eq!((claims.iss, claims.sub), (signing, system));

    let conf = std::fs::read_to_string(out.join(HUB_CONF)).unwrap();
    for wanted in
        ["type: full", "allow_delete: true", "max_control_line: 65536", "js_api_reply_v2: true", "jetstream {"]
    {
        assert!(conf.contains(wanted), "{wanted}: {conf}");
    }
    assert!(!conf.contains("websocket"));
    for seed in [ROOT_SEED, SIGNING_SEED, init::SYSTEM_SEED] {
        let text = std::fs::read_to_string(out.join(seed)).unwrap();
        assert!(!conf.contains(text.trim()));
        #[cfg(unix)]
        assert_eq!(std::os::unix::fs::MetadataExt::mode(&std::fs::metadata(out.join(seed)).unwrap()) & 0o777, 0o600);
    }
    assert!(Config::load(&out.join(init::OPERATOR_TOML)).is_err());

    let error = init::offline(&args).unwrap_err().to_string();
    assert!(error.contains("already holds"), "{error}");
    let mut with_origin = args;
    with_origin.out = scratch_dir("operator-init-origin");
    with_origin.origin = Some("https://ants.example.com".to_owned());
    init::offline(&with_origin).unwrap();
    let conf = std::fs::read_to_string(with_origin.out.join(HUB_CONF)).unwrap();
    assert!(conf.contains("allowed_origins: [\"https://ants.example.com\"]"), "{conf}");
    with_origin.origin = Some("http://ants.example.com/".to_owned());
    with_origin.out = scratch_dir("operator-init-bad");
    assert!(init::offline(&with_origin).is_err());
    for suffix in ["/a", "?a", "#a", "\\a", "\r", ":99999", "@example.org"] {
        with_origin.origin = Some(format!("https://ants.example.com{suffix}"));
        assert!(init::offline(&with_origin).is_err(), "{suffix:?}");
    }
}
