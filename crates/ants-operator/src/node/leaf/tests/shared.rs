//! Tests of a leaf node on a shared cluster: two uplinks and no system account, clients checked against the
//! `leaf-server.conf` of its own operator, a hub that only trusts the host's, what waits in the outbox while the hub
//! is out of reach, and how a revocation reaches the leaf node.

use std::fs;
use std::process::Command;
use std::time::Duration;

use ants_daemon::bus;
use ants_proto::{Envelope, JsDomain, Role, UserId};
use ants_test_support::{NatsServer, free_port, scratch_dir};
use async_nats::jetstream;
use tokio::time::timeout;

use super::*;
use crate::auth;
use crate::node::members::EnrollApprover;
use crate::node::outbox;

/// A colony on a shared cluster in a scratch directory, with credentials for m1's leaf node issued.
fn shared_team() -> (PathBuf, PathBuf) {
    let dir = scratch_dir("leaf-shared");
    auth::init_shared(&dir).unwrap();
    let creds = dir.join("leaf-m1.creds");
    let ants = [("dev-a".parse().unwrap(), Role::Ant), ("dev-b".parse().unwrap(), Role::Ant)];
    let domain: JsDomain = "hub".parse().unwrap();
    auth::issue_leaf(&dir, &M1, &ants, &[], EnrollApprover::Without, Some(&domain), &creds).unwrap();
    (dir, creds)
}

#[test]
fn a_leaf_of_a_shared_cluster_has_two_uplinks_and_trusts_its_own_leaf_server_conf() {
    let (dir, creds) = shared_team();
    assert!(!auth::leaf_system_creds(&creds).exists(), "a shared colony has no system account credentials");
    let trust = dir.join(auth::LEAF_SERVER_CONF);
    let text = fs::read_to_string(&trust).unwrap();
    assert!(auth::is_leaf_server_conf(&text));
    for seed in [auth::LEAF_OPERATOR_SEED, auth::LEAF_SYSTEM_SEED] {
        assert!(dir.join(seed).is_file(), "{seed} not made");
    }
    for host in ["operator.nk", "system.nk", "server.conf"] {
        assert!(!dir.join(host).exists(), "{host} written for a colony that holds no operator");
    }

    let uplinks = ["nats-leaf://hub.example.com:7422".to_owned()];
    let shared = Leaf { shared: true, ..leaf(&uplinks, &creds, &trust) };
    let rendered = render(&shared, &dir).unwrap();
    assert_eq!(rendered.matches("credentials:").count(), 2, "{rendered}");
    assert!(rendered.contains("leaf-m1.creds") && rendered.contains("leaf-m1.store.creds"), "{rendered}");
    assert!(!rendered.contains(".system.creds") && !rendered.contains("resolver {"), "{rendered}");
    assert!(is_shared(&rendered));

    // The hub's server.conf is no trust file of a shared colony, nor a leaf-server.conf one of a self-hosted colony.
    let (hosted, hosted_creds) = team();
    let hosted_conf = hosted.join(auth::SERVER_CONF);
    let rendered = render(&leaf(&uplinks, &hosted_creds, &hosted_conf), &hosted).unwrap();
    assert_eq!(rendered.matches("credentials:").count(), 3);
    assert!(!is_shared(&rendered));
    let wrong = render(&Leaf { shared: true, ..leaf(&uplinks, &hosted_creds, &hosted_conf) }, &hosted).unwrap_err();
    assert!(wrong.to_string().contains("not the leaf-server.conf"), "{wrong:#}");
    let wrong = render(&Leaf { shared: false, ..leaf(&uplinks, &creds, &trust) }, &dir).unwrap_err();
    assert!(wrong.to_string().contains("--no-system"), "{wrong:#}");
}

/// Write `revoked.json` of `dir` revoking `key` now: what `ants-server auth revoke` records.
fn revoke_key(dir: &Path, key: &str) {
    let entry = serde_json::json!([{ "key": key, "revoked_at": auth::now().unwrap() }]);
    fs::write(dir.join(crate::credentials::revoke::REVOKED), entry.to_string()).unwrap();
}

/// A hub of the host of a shared cluster, which trusts its own operator and holds the colony's two accounts as it
/// signs them, a colony's directory, and the files of m1's leaf node, which outlive the leaf's process, to restart it.
struct Shared {
    hub: NatsServer,
    team: PathBuf,
    leaf_creds: PathBuf,
    files: PathBuf,
    leaf_port: u16,
    listen: String,
    domain: JsDomain,
}

impl Shared {
    fn new() -> Option<Self> {
        let leaf_port = free_port();
        let (team, leaf_creds) = shared_team();
        // The host's operator signs the colony's two accounts: a trust file of another operator than the leaf's.
        let host = scratch_dir("leaf-shared-host");
        for seed in [auth::ACCOUNT_SEED, auth::STORE_SEED] {
            fs::copy(team.join(seed), host.join(seed)).unwrap();
        }
        auth::write_leaf_server_conf(&host).unwrap();
        let operator = |dir: &Path| {
            let text = fs::read_to_string(dir.join(auth::LEAF_SERVER_CONF)).unwrap();
            text.lines().find(|line| line.starts_with("operator:")).map(str::to_owned)
        };
        assert_ne!(operator(&host), operator(&team), "the leaf and the hub trust one operator");
        let hub = NatsServer::spawn_with(|dir| {
            fs::copy(host.join(auth::LEAF_SERVER_CONF), dir.join("host.conf")).unwrap();
            format!(
                "jetstream {{ store_dir: {:?}, domain: hub }}\ninclude \"host.conf\"\n\
                 leafnodes {{ listen: \"127.0.0.1:{leaf_port}\", no_advertise: true }}\n\
                 feature_flags {{ js_api_reply_v2: true }}\n",
                dir.join("js")
            )
        })?;
        let files = scratch_dir("leaf-shared-files");
        let listen = format!("127.0.0.1:{}", free_port());
        let shared = Self { hub, team, leaf_creds, files, leaf_port, listen, domain: "hub".parse().unwrap() };
        shared.configure(leaf_port);
        Some(shared)
    }

    /// Credentials for `user`, an ant or the human, of the colony.
    fn creds(&self, user: &UserId) -> PathBuf {
        let out = self.hub.dir().join(format!("{user}.creds"));
        let role = crate::test_support::role_of(user);
        crate::test_support::issue(&self.team, user, role, Some(&self.domain), &out).unwrap();
        out
    }

    /// Write the leaf node's configuration, with its uplink at `port` of the host's machine, and copy the colony's
    /// current `leaf-server.conf` beside it.
    fn configure(&self, port: u16) {
        let trust = self.files.join(auth::LEAF_SERVER_CONF);
        fs::copy(self.team.join(auth::LEAF_SERVER_CONF), &trust).unwrap();
        let uplinks = [format!("nats-leaf://127.0.0.1:{port}")];
        let config = Leaf {
            shared: true,
            hub_domain: Some(&self.domain),
            listen: &self.listen,
            ..leaf(&uplinks, &self.leaf_creds, &trust)
        };
        write(&config, &self.files.join("leaf.conf")).unwrap();
    }

    fn start_leaf(&self) -> NatsServer {
        NatsServer::spawn_with(|dir| {
            let include = relative(&normalize(dir).unwrap(), &normalize(&self.files.join("leaf.conf")).unwrap());
            format!("include {}\n", quote(&include.unwrap().to_string_lossy()))
        })
        .unwrap()
    }

    fn reload(leaf_node: &NatsServer) {
        let status = Command::new("kill").arg("-HUP").arg(leaf_node.pid().to_string()).status().unwrap();
        assert!(status.success());
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.files);
    }
}

async fn messages(js: &jetstream::Context, name: &str) -> u64 {
    js.get_stream(name).await.unwrap().info().await.unwrap().state.messages
}

/// A leaf node with two uplinks and the colony's own trust file keeps what an ant sends while the hub is out of reach
/// in its outbox and the hub takes it once back, and lets in the colony's clients only.
#[tokio::test]
async fn a_shared_cluster_leaf_keeps_the_outbox_and_admits_only_the_colony_s_clients() {
    let Some(hub) = Shared::new() else { return };
    let (human, dev_a) = (ants_test_support::human(), "dev-a".parse::<UserId>().unwrap());
    let (_h, h_js) =
        bus::connect(&hub.hub.url, Some(&hub.creds(&human)), Some(&hub.domain), &human, "test").await.unwrap();
    bus::ensure_stream(&h_js).await.unwrap();
    let leaf_node = hub.start_leaf();

    let mut a_js =
        bus::connect(&leaf_node.url, Some(&hub.creds(&dev_a)), Some(&hub.domain), &dev_a, "test").await.unwrap().1;
    a_js.set_timeout(crate::test_support::PATIENT);
    ants_test_support::eventually("the leaf reaches the hub", async || bus::open_stream(&a_js, &dev_a).await.is_ok())
        .await;
    let members = [(dev_a.clone(), Role::Ant), ("dev-b".parse().unwrap(), Role::Ant)];
    let setup = outbox::connect(&hub.hub.url, Some(&hub.creds(&human)), &human).await.unwrap();
    outbox::admit(&setup, &h_js, &M1, &members).await.unwrap();
    outbox::sourced(&h_js, &M1, outbox::SOURCE_WAIT).await.unwrap();

    // Another colony's credentials, on the same host, are no client of this leaf node.
    let other = scratch_dir("leaf-shared-other");
    auth::init_shared(&other).unwrap();
    let foreign = other.join("dev-a.creds");
    crate::test_support::issue(&other, &dev_a, Role::Ant, Some(&hub.domain), &foreign).unwrap();
    assert!(watched(&leaf_node.url, &foreign).await.is_err(), "the leaf took another colony's credentials");

    hub.configure(free_port());
    Shared::reload(&leaf_node);
    // With the uplink down the hub's JetStream may go unanswered rather than refuse: a short timeout sees it gone.
    let mut hasty = a_js.clone();
    hasty.set_timeout(Duration::from_secs(2));
    ants_test_support::eventually("the uplink is down", async || bus::open_stream(&hasty, &dev_a).await.is_err()).await;
    let kept = Envelope::new(dev_a.clone(), human.clone(), "kept");
    assert_eq!(bus::publish(&hasty, &kept).await.unwrap(), bus::Stored::Outbox);
    assert_eq!(messages(&h_js, ants_proto::STREAM).await, 0);

    hub.configure(hub.leaf_port);
    Shared::reload(&leaf_node);
    ants_test_support::eventually("the hub takes the outbox", async || messages(&h_js, ants_proto::STREAM).await == 1)
        .await;
    drop(setup);
}

/// A revocation applied to the trust file of a leaf node of a shared cluster takes a reload (`SIGHUP`) of
/// nats-server 2.15.3: it closes the revoked client's connection, refuses its credentials from then on, also after a
/// restart, and leaves the other clients of the leaf node alone.
#[tokio::test]
async fn a_revocation_reaches_a_shared_cluster_leaf_by_reload_and_outlives_its_restart() {
    let Some(hub) = Shared::new() else { return };
    let (dev_a, dev_b) = ("dev-a".parse::<UserId>().unwrap(), "dev-b".parse::<UserId>().unwrap());
    let leaf_node = hub.start_leaf();
    let (a_creds, b_creds) = (hub.creds(&dev_a), hub.creds(&dev_b));
    let (_a, mut a_closed) = watched(&leaf_node.url, &a_creds).await.unwrap();
    let (b, mut b_closed) = watched(&leaf_node.url, &b_creds).await.unwrap();

    revoke_key(&hub.team, &auth::read_creds(&a_creds).unwrap().1.public_key());
    auth::write_leaf_server_conf(&hub.team).unwrap();
    hub.configure(hub.leaf_port);
    Shared::reload(&leaf_node);
    timeout(Duration::from_secs(10), a_closed.recv()).await.expect("a reload left the revoked client connected");
    assert!(watched(&leaf_node.url, &a_creds).await.is_err(), "the reloaded leaf still takes the revoked client");
    b.flush().await.unwrap();
    assert!(b_closed.try_recv().is_err(), "dev-b's connection was closed");

    drop((b, leaf_node));
    let leaf_node = hub.start_leaf();
    assert!(watched(&leaf_node.url, &a_creds).await.is_err(), "the restarted leaf takes the revoked client");
    assert!(watched(&leaf_node.url, &b_creds).await.is_ok(), "the restarted leaf refuses dev-b");
}
