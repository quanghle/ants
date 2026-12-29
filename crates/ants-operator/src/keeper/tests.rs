//! `ants keeper` on a real nats-server: with only its own credentials and no readable auth directory, it answers
//! ants' task changes, team changes, trail saves and reactions, publishes the version it runs and, with `--metrics`,
//! serves its health and metrics; it creates the buckets held in memory again only with the hub's keeper credentials;
//! it refuses credentials not the keeper's.

use std::future::pending;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;

use ants_daemon::bus;
#[cfg(unix)]
use ants_proto::{
    Envelope, ReactionChange, ReactionsOutcome, ReactionsRequest, SaveTrailRequest, TrailChange, WEBHOOKS_BUCKET,
    keeper_serving_key,
};
use ants_proto::{Permissions, Role, TaskChange, TaskOp, TaskRequest, TeamAdminRequest, TeamOp};
use ants_test_support::user as p;
use tokio::time::timeout;

use super::*;
use crate::test_support::Server;

const WAIT: Duration = Duration::from_secs(20);

fn quick() -> Options {
    Options { retry: Duration::from_millis(200), buckets_every: Duration::from_millis(200), ..Options::default() }
}

/// The keeper's credentials of the team of `server`, in a file outside its auth directory.
fn keeper_creds(server: &Server, hub_buckets: bool) -> PathBuf {
    let out = server.dir().join("keeper.creds");
    crate::auth::issue_keeper_with(&server.dir().join("auth"), None, hub_buckets, &out).unwrap();
    out
}

/// Make the auth directory `dir` unreadable to this process until the guard drops; None where the process reads it
/// all the same (as root).
#[cfg(unix)]
struct Unreadable(PathBuf);

#[cfg(unix)]
impl Unreadable {
    fn new(dir: &Path) -> Option<Self> {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o000)).unwrap();
        let guard = Self(dir.to_owned());
        std::fs::read_dir(dir).is_err().then_some(guard)
    }
}

#[cfg(unix)]
impl Drop for Unreadable {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
}

/// With only its own credentials and the auth directory unreadable, the keeper answers an ant's task change, team
/// change, trail save and reactions, and puts the version it runs.
#[cfg(unix)]
#[tokio::test]
async fn the_keeper_answers_ants_with_its_own_credentials_and_no_auth_directory() {
    let Some(server) = Server::start() else { return };
    let (human, dev_a) = (ants_test_support::human(), p("dev-a"));
    let h_creds = server.creds_as(&human, Role::Human);
    let (_, h_js) = bus::connect(&server.url, Some(&h_creds), None, &human, "test").await.unwrap();
    let rights = crate::people::humans::Rights::from_creds(Some(&h_creds)).unwrap();
    ants_daemon::hub::init(&h_js, |s| rights.may_publish(s)).await.unwrap();
    let to_a = Envelope::new(human, dev_a.clone(), "for dev-a");
    bus::publish(&h_js, &to_a).await.unwrap();
    let (a_client, _) = server.connect_as(&dev_a, Role::Ant).await;
    let creds = keeper_creds(&server, true);
    let Some(_unreadable) = Unreadable::new(&server.dir().join("auth")) else { return };

    let options = quick();
    let serving = Box::pin(serve(&server.url, Some(&creds), None, &options, pending()));
    let asking = async {
        let change = ReactionChange::new("eyes".parse().unwrap(), false);
        let changed = ants_daemon::records::reactions::request(
            &a_client,
            &ReactionsRequest::change(dev_a.clone(), to_a.id, change),
        )
        .await
        .unwrap();
        assert_eq!(changed, Some(ReactionsOutcome::Applied { changed: true }));
        let listed = ants_daemon::records::reactions::ask(&a_client, &dev_a, to_a.id).await.unwrap();
        let reacted = ants_proto::Reacted::new("eyes".parse().unwrap(), vec![dev_a.clone()]);
        assert_eq!(listed, Some(ReactionsOutcome::Listed { reactions: vec![reacted] }));

        let team = TeamAdminRequest::new(dev_a.clone(), p("no-team"), vec![TeamOp::ClearDescription], 0);
        let answered = ants_daemon::teams::keeper::request_within(&a_client, &team, WAIT).await.unwrap();
        assert!(answered.is_some(), "the keeper answers a team change");

        let trail = TrailChange::Remove { name: "no-trail".parse().unwrap(), last: 0 };
        let trail = SaveTrailRequest::new(dev_a.clone(), trail);
        let answered = ants_daemon::trail::keeper::request_within(&a_client, &trail, WAIT).await.unwrap();
        assert!(answered.is_some(), "the keeper answers a trail save");

        let op =
            TaskOp::Change { task: "none-1".parse().unwrap(), change: TaskChange::Noted { note: "a note".to_owned() } };
        let task = TaskRequest::new(&ants_proto::Requester::Ant(dev_a.clone()), op);
        let answered = ants_daemon::tasks::keeper::request_within(&a_client, &task, WAIT).await.unwrap();
        assert!(answered.is_some(), "the keeper answers a task change");

        let published = DirectKv::new(&h_js, None, WEBHOOKS_BUCKET).await.unwrap();
        crate::test_support::eventually("the keeper puts the version it runs", async || {
            published.get(&keeper_serving_key()).await.is_ok_and(|v| v.is_some())
        })
        .await;
    };
    timeout(WAIT * 3, async {
        tokio::select! {
            r = serving => panic!("the keeper stopped: {r:?}"),
            () = asking => {}
        }
    })
    .await
    .unwrap();
}

/// The buckets held in memory, which a restart of nats-server drops, the keeper on the hub creates again: a web page,
/// whose credentials create no bucket, has its presence stored once the server is back, and daemons their colony
/// entries.
#[tokio::test]
async fn the_keeper_creates_the_buckets_a_restart_of_the_server_dropped() {
    use ants_proto::{Following, PRESENCE_BUCKET, presence_key};
    let Some(mut server) = Server::start_restartable() else { return };
    let alice = p("alice");
    let (mut page, device) = crate::test_support::presence::page(&server, &alice).await;
    page.set_timeout(crate::test_support::ACROSS_RESTARTS);
    let subject = format!("$KV.{PRESENCE_BUCKET}.{}", presence_key(&alice, &device, Following::Inbox));
    let put = async || match page.publish(subject.clone(), "{}".into()).await {
        Ok(ack) => ack.await.is_ok(),
        Err(_) => false,
    };
    assert!(!put().await, "no bucket, and a page creates none");

    let creds = keeper_creds(&server, true);
    let url = server.url.clone();
    let options = quick();
    let serving = Box::pin(serve(&url, Some(&creds), None, &options, pending()));
    let check = async {
        crate::test_support::eventually("the page's presence stored", put).await;
        server.stop();
        server.start_again();
        let restarted = "the page's presence stored after the restart";
        ants_test_support::eventually_within(WAIT, restarted, put).await;
        let (_, h_js) = server.connect_as(&alice, Role::Human).await;
        let colony = h_js.get_key_value(COLONY_BUCKET).await;
        assert!(colony.is_ok(), "the colony bucket is back: {:?}", colony.err());
    };
    tokio::select! {
        r = serving => panic!("the keeper stopped: {r:?}"),
        () = check => {}
    }
}

/// A keeper whose credentials keep no bucket, as a leaf node's uplink carries them, creates none.
#[tokio::test]
async fn a_keeper_without_the_hub_s_bucket_rights_creates_no_bucket() {
    let Some(server) = Server::start() else { return };
    let alice = p("alice");
    let creds = keeper_creds(&server, false);
    let options = quick();
    let serving = Box::pin(serve(&server.url, Some(&creds), None, &options, pending()));
    let (_, h_js) = server.connect_as(&alice, Role::Human).await;
    let check = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(h_js.get_key_value(COLONY_BUCKET).await.is_err(), "no colony bucket made");
    };
    tokio::select! {
        r = serving => panic!("the keeper stopped: {r:?}"),
        () = check => {}
    }
}

/// Only the hub's keeper credentials keep the buckets held in memory, with or without a JetStream domain.
#[test]
fn only_the_hub_s_keeper_credentials_keep_the_buckets() {
    let domain: JsDomain = "hub".parse().unwrap();
    assert!(keeps_buckets(&Permissions::for_keeper(true).publish));
    assert!(keeps_buckets(&Permissions::for_keeper(true).with_js_domain(Some(&domain)).publish));
    assert!(!keeps_buckets(&Permissions::for_keeper(false).publish));
    assert!(!keeps_buckets(&Permissions::for_keeper(false).with_js_domain(Some(&domain)).publish));
}

#[test]
fn only_the_service_with_bus_credentials_owns_tasks_in_the_config() {
    let home = ants_test_support::scratch_dir("keeper-task-owner");
    let config = home.join("config.toml");
    assert!(!service_tasks(&config).unwrap(), "no config: the standalone keeper owns tasks");
    std::fs::write(&config, "[server]\ncolony = 'AABC'\n").unwrap();
    assert!(!service_tasks(&config).unwrap(), "HTTP alone owns no task changes");
    std::fs::write(&config, "nats = 'nats://hub'\n[server]\ncolony = 'AABC'\n").unwrap();
    assert!(!service_tasks(&config).unwrap(), "a top-level bus alone does not configure the service");
    std::fs::write(&config, "[server]\ncolony = 'AABC'\nnats = 'nats://hub'\ncreds = 'server.creds'\n").unwrap();
    assert!(service_tasks(&config).unwrap(), "the configured service owns task changes");
    std::fs::write(&config, "nats = 'nats://hub'\n[server]\ncolony = 'AABC'\ncreds = 'server.creds'\n").unwrap();
    assert!(service_tasks(&config).unwrap(), "the top-level bus defaults to the service too");
    std::fs::write(&config, "[server]\ncolony = 'AABC'\nnats = 'nats://hub'\n").unwrap();
    assert!(service_tasks(&config).unwrap_err().to_string().contains("nats and creds"));
}

#[tokio::test]
async fn a_standalone_keeper_leaves_tasks_to_the_service_but_still_answers_teams() {
    let Some(server) = Server::start() else { return };
    let (human, dev) = (ants_test_support::human(), p("dev-a"));
    let h_creds = server.creds_as(&human, Role::Human);
    let (_, h_js) = bus::connect(&server.url, Some(&h_creds), None, &human, "test").await.unwrap();
    let rights = crate::people::humans::Rights::from_creds(Some(&h_creds)).unwrap();
    ants_daemon::hub::init(&h_js, |s| rights.may_publish(s)).await.unwrap();
    let (client, _) = server.connect_as(&dev, Role::Ant).await;
    let creds = keeper_creds(&server, false);
    let options = Options { no_tasks: true, ..quick() };
    let serving = Box::pin(serve(&server.url, Some(&creds), None, &options, pending()));
    let asking = async {
        let team = TeamAdminRequest::new(dev.clone(), p("no-team"), vec![TeamOp::ClearDescription], 0);
        let answered = ants_daemon::teams::keeper::request_within(&client, &team, WAIT).await.unwrap();
        assert!(answered.is_some(), "the standalone keeper still answers team changes");
        let op =
            TaskOp::Change { task: "none-1".parse().unwrap(), change: TaskChange::Noted { note: "a note".to_owned() } };
        let task = TaskRequest::new(&ants_proto::Requester::Ant(dev), op);
        assert!(
            ants_daemon::tasks::keeper::request_within(&client, &task, Duration::from_secs(1)).await.unwrap().is_none()
        );
    };
    timeout(WAIT * 2, async {
        tokio::select! {
            r = serving => panic!("the keeper stopped: {r:?}"),
            () = asking => {}
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn the_standalone_keeper_reads_device_revocations_with_its_issuers_key() {
    let Some(server) = Server::start() else { return };
    let human = ants_test_support::human();
    let h_creds = server.creds_as(&human, Role::Human);
    let (_, h_js) = bus::connect(&server.url, Some(&h_creds), None, &human, "test").await.unwrap();
    let rights = crate::people::humans::Rights::from_creds(Some(&h_creds)).unwrap();
    ants_daemon::hub::init(&h_js, |s| rights.may_publish(s)).await.unwrap();
    let key = nkeys::KeyPair::new_user().public_key();
    let revoked = ants_proto::revoked_device_key(&key);
    let revoker = crate::auth::revoker_creds(&server.dir().join("auth"), None).unwrap();
    let revoker = async_nats::ConnectOptions::with_credentials(&revoker)
        .unwrap()
        .custom_inbox_prefix(ants_proto::ENROLL_INBOX)
        .connect(&server.url)
        .await
        .unwrap();
    let revoker = jetstream::new(revoker);
    let devices = revoker.get_key_value(ants_proto::DEVICES_BUCKET).await.unwrap();
    devices.put(&revoked, "revoked".into()).await.unwrap();
    let creds = keeper_creds(&server, false);
    assert_eq!(creds::account(&creds).unwrap(), crate::auth::account_key(&server.dir().join("auth")).unwrap());
    let (_, k_js) = bus::connect(&server.url, Some(&creds), None, &UserId::keeper(), "test").await.unwrap();
    let k_devices = DirectKv::new(&k_js, None, ants_proto::DEVICES_BUCKET).await.unwrap();
    assert_eq!(k_devices.get(&revoked).await.unwrap().as_deref(), Some(b"revoked".as_slice()));
}

/// Credentials other than the keeper's, a human's the config file's `[cli]` names, say, are refused before connecting.
#[tokio::test]
async fn the_keeper_refuses_credentials_not_its_own() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let err = serve(&server.url, Some(&creds), None, &quick(), pending()).await.unwrap_err();
    assert!(format!("{err:#}").contains("not the keeper's"), "{err:#}");
}

/// With `--metrics` and only its own credentials, the auth directory unreadable, the keeper answers `/healthz` once
/// its reaction watch runs and `/metrics` with the human reply reaction counters.
#[cfg(unix)]
#[tokio::test]
async fn the_keeper_serves_health_and_metrics_with_its_own_credentials() {
    let Some(server) = Server::start() else { return };
    let human = ants_test_support::human();
    let h_creds = server.creds_as(&human, Role::Human);
    let (_, h_js) = bus::connect(&server.url, Some(&h_creds), None, &human, "test").await.unwrap();
    let rights = crate::people::humans::Rights::from_creds(Some(&h_creds)).unwrap();
    ants_daemon::hub::init(&h_js, |s| rights.may_publish(s)).await.unwrap();
    let creds = keeper_creds(&server, true);
    let Some(_unreadable) = Unreadable::new(&server.dir().join("auth")) else { return };

    let metrics = std::net::SocketAddr::from(([127, 0, 0, 1], ants_test_support::free_port()));
    let options = Options { metrics: Some(metrics), ..quick() };
    let serving = Box::pin(serve(&server.url, Some(&creds), None, &options, pending()));
    let scraping = async {
        ants_test_support::eventually_within(WAIT, "the keeper healthy", async || {
            scrape(metrics, "/healthz").await.is_ok_and(|(status, _)| status == 200)
        })
        .await;
        let (status, exposition) = scrape(metrics, "/metrics").await.unwrap();
        assert_eq!(status, 200);
        assert!(exposition.contains("# TYPE ants_human_reply_reactions_total counter"), "{exposition}");
    };
    timeout(WAIT * 2, async {
        tokio::select! {
            r = serving => panic!("the keeper stopped: {r:?}"),
            () = scraping => {}
        }
    })
    .await
    .unwrap();
}

/// The status and body of a GET to the keeper's metrics listener, once it is bound.
#[cfg(unix)]
async fn scrape(addr: std::net::SocketAddr, path: &str) -> std::io::Result<(u16, String)> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut stream = tokio::net::TcpStream::connect(addr).await?;
    stream.write_all(format!("GET {path} HTTP/1.1\r\nHost: metrics\r\n\r\n").as_bytes()).await?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await?;
    let (head, body) = answer.split_once("\r\n\r\n").unwrap_or_else(|| panic!("GET {path}: {answer:?}"));
    Ok((head.split(' ').nth(1).unwrap().parse().unwrap(), body.to_owned()))
}
