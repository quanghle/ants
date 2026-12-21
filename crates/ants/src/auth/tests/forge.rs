//! The forge's state bucket (`ants_forge_state`): the forge writes it per key, purging a key by a rollup of its subject
//! without the right to purge the stream, the task keeper reads and watches it, an ant neither; and what crosses a leaf
//! node's uplink.

use std::time::SystemTime;

use ants_proto::{FORGE_INBOX, FORGE_STATE_BUCKET};
use ants_test_support::{NatsServer, free_port};
use async_nats::jetstream::kv::{Operation, Store};

use super::*;
use crate::credentials::approver::Approver;
use crate::credentials::issued::Kind;
use crate::node::members::Members;

/// A JetStream context, of `domain` if any, for the forge, whose credentials `ants auth user --forge` issues, replies
/// under [`FORGE_INBOX`].
async fn connect_forge(dir: &Path, url: &str, domain: Option<&JsDomain>) -> jetstream::Context {
    let team = dir.join("auth");
    let creds = team.join("forge-state.creds");
    if !creds.exists() {
        let rights = Permissions::for_forge().with_js_domain(domain);
        issue_with(&team, &p("anthub"), Kind::Forge, rights, &creds).unwrap();
    }
    let client = async_nats::ConnectOptions::with_credentials_file(&creds)
        .await
        .unwrap()
        .custom_inbox_prefix(FORGE_INBOX)
        .connect(url)
        .await
        .unwrap();
    let mut js = match domain {
        Some(domain) => jetstream::with_domain(client, domain.as_str()),
        None => jetstream::new(client),
    };
    js.set_timeout(PATIENT);
    js
}

async fn create_hub_objects(js: &jetstream::Context, human_creds: &Path) {
    let rights = crate::people::humans::Rights::from_creds(Some(human_creds)).unwrap();
    ants_daemon::hub::init(js, |s| rights.may_publish(s)).await.unwrap();
}

async fn keys(kv: &Store) -> Vec<String> {
    let mut keys: Vec<String> = kv.keys().await.unwrap().try_collect().await.unwrap();
    keys.sort();
    keys
}

/// `ants init` creates the bucket allowing rollups and direct gets, with per-message TTLs and entries of history 1,
/// and the forge's credentials put, read the time of, list and purge a key, never the whole stream.
#[tokio::test]
async fn the_forge_puts_reads_lists_and_purges_its_keys_but_not_the_stream() {
    let Some(server) = Server::start() else { return };
    let human = ants_test_support::human();
    let (_h, h_js) = server.connect(&human).await;
    create_hub_objects(&h_js, &server.creds(&human)).await;
    let config = h_js.get_stream(format!("KV_{FORGE_STATE_BUCKET}")).await.unwrap().cached_info().config.clone();
    assert!(config.allow_rollup && config.allow_direct && config.allow_message_ttl, "{config:?}");
    assert_eq!(config.max_messages_per_subject, 1);
    assert_eq!(config.storage, jetstream::stream::StorageType::File);

    let forge = connect_forge(server.dir(), &server.url, None).await;
    let kv = forge.get_key_value(FORGE_STATE_BUCKET).await.unwrap();
    let before = SystemTime::now();
    kv.put("clock.hub", "1".into()).await.unwrap();
    kv.put("pull.1", "open".into()).await.unwrap();
    kv.put("pull.2", "open".into()).await.unwrap();
    kv.create_with_ttl("run.1", "done".into(), Duration::from_secs(3600)).await.unwrap();
    let clock = kv.entry("clock.hub").await.unwrap().expect("the clock key");
    assert_eq!((clock.operation, &clock.value[..]), (Operation::Put, &b"1"[..]));
    let created = SystemTime::from(clock.created);
    assert!(created >= before - Duration::from_secs(5), "NATS stored the clock key at {created:?}");
    kv.put("pull.1", "merged".into()).await.unwrap();
    assert_eq!(kv.entry("pull.1").await.unwrap().unwrap().value, "merged", "history 1 keeps the last");
    assert_eq!(keys(&kv).await, ["clock.hub", "pull.1", "pull.2", "run.1"]);

    kv.purge("pull.1").await.unwrap();
    kv.purge_with_ttl("pull.2", Duration::from_secs(3600)).await.unwrap();
    assert_matches!(kv.entry("pull.1").await.unwrap(), Some(e) if e.operation == Operation::Purge);
    assert_eq!(keys(&kv).await, ["clock.hub", "run.1"], "a purged key is not listed, the others stay");
    kv.delete("run.1").await.unwrap();

    let stream = forge.get_stream(format!("KV_{FORGE_STATE_BUCKET}")).await.unwrap();
    assert!(denied(stream.purge().into_future()).await, "no right to purge the whole stream");
    assert!(
        denied(stream.purge().filter(format!("$KV.{FORGE_STATE_BUCKET}.pull.>")).into_future()).await,
        "nor part of it"
    );
    assert!(denied(forge.delete_stream(format!("KV_{FORGE_STATE_BUCKET}"))).await, "nor to delete it");
    assert!(kv.entry("clock.hub").await.unwrap().is_some(), "the entries stay");
}

/// The task keeper reads the bucket by direct gets and watches it, and writes none; ants reach none of it, a human
/// only sets it up.
#[tokio::test]
async fn the_keeper_reads_and_watches_the_forge_state_and_an_ant_writes_none_of_it() {
    let Some(server) = Server::start() else { return };
    let (human, dev_a, team) = (ants_test_support::human(), p("dev-a"), server.dir().join("auth"));
    let (_h, h_js) = server.connect(&human).await;
    create_hub_objects(&h_js, &server.creds(&human)).await;
    let forge = connect_forge(server.dir(), &server.url, None).await;
    let written = forge.get_key_value(FORGE_STATE_BUCKET).await.unwrap();
    written.put("pull.1", "open".into()).await.unwrap();

    let creds = team.join("forge-keeper.creds");
    issue_keeper(&team, None, &creds).unwrap();
    let keeper = connect_to(&server.url, &creds, None, &UserId::keeper()).await;
    let kv = keeper.get_key_value(FORGE_STATE_BUCKET).await.unwrap();
    assert_eq!(kv.entry("pull.1").await.unwrap().unwrap().value, "open");
    let mut watch = kv.watch_with_history(">").await.unwrap();
    let first = timeout(WAIT, watch.next()).await.unwrap().unwrap().unwrap();
    assert_eq!((first.key.as_str(), first.operation), ("pull.1", Operation::Put));
    written.put("pull.2", "open".into()).await.unwrap();
    let next = timeout(WAIT, watch.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(next.key, "pull.2", "the keeper hears a put as it happens");
    written.purge("pull.2").await.unwrap();
    let purged = timeout(WAIT, watch.next()).await.unwrap().unwrap().unwrap();
    assert_eq!((purged.key.as_str(), purged.operation), ("pull.2", Operation::Purge));
    assert!(denied(kv.put("pull.3", "x".into())).await, "the keeper writes none");
    assert!(denied(kv.purge("pull.1")).await, "nor purges any");
    assert_eq!(written.entry("pull.1").await.unwrap().unwrap().value, "open");
    let signer = Approver::connect_signer(&server.url, &team, None, WAIT).await.unwrap();
    assert!(denied(signer.hub().get_key_value(FORGE_STATE_BUCKET)).await, "the signer no longer owns task state");

    let (_a, a_js) = server.connect(&dev_a).await;
    assert!(denied(a_js.get_key_value(FORGE_STATE_BUCKET)).await, "an ant gets no stream info of it");
    let publish = a_js.publish(format!("$KV.{FORGE_STATE_BUCKET}.pull.9"), "x".into()).await;
    assert!(denied(publish.unwrap().into_future()).await, "an ant writes none");
    let direct = DirectKv::whole(&a_js, None, FORGE_STATE_BUCKET).await.unwrap();
    assert!(denied(direct.get("pull.1")).await, "an ant reads none");
    let as_human = DirectKv::whole(&h_js, None, FORGE_STATE_BUCKET).await.unwrap();
    assert!(denied(as_human.put("pull.9", "x")).await, "a human writes none");
    assert!(h_js.get_stream(format!("KV_{FORGE_STATE_BUCKET}")).await.is_ok(), "a human sets it up and looks it up");
}

/// A forge and a keeper on a leaf node, whose uplink carries their rights, reach the hub's bucket through its domain.
#[tokio::test]
async fn the_forge_and_the_keeper_behind_a_leaf_node_reach_the_forge_state_on_the_hub() {
    let leaf_port = free_port();
    let Some(hub) = crate::test_support::spawn_hub(leaf_port, "") else { return };
    let team = hub.dir().join("auth");
    let domain: JsDomain = "hub".parse().unwrap();
    let human = ants_test_support::human();
    let h_creds = team.join("human.creds");
    issue(&team, &human, Role::Human, Some(&domain), &h_creds).unwrap();
    let h_js = connect_to(&hub.url, &h_creds, Some(&domain), &human).await;
    create_hub_objects(&h_js, &h_creds).await;

    let machine: Machine = "forge".parse().unwrap();
    let uplink = team.join("leaf-forge.creds");
    let members = Members { forge: true, enroll_approver: true, ..Default::default() };
    issue_leaf_for(&team, &machine, &members, Some(&domain), &uplink).unwrap();
    let (jwt, _) = read_creds(&uplink).unwrap();
    let carried = allowed(&verified_body(&jwt).unwrap().1);
    let rights = Permissions::for_forge().with_uplink_js_domain(Some(&domain));
    assert!(rights.publish.iter().all(|s| carried.publish.contains(s)), "the uplink carries {rights:?}");
    let task_rights = Permissions::for_task_keeper().with_uplink_js_domain(Some(&domain));
    let task_writes = [
        format!("$JS.{domain}.API.$KV.{}.>", ants_proto::TASKS_BUCKET),
        format!("$JS.{domain}.API.$KV.{}.>", ants_proto::TASK_QUEUE_BUCKET),
    ];
    let task_requests = [
        "ants.taskadm.*",
        "ants.taskadm.*.person",
        "ants.taskadm.*.*.webhook",
        "ants.taskread.*",
        "ants.taskread.*.person",
        "ants.taskread.*.web",
    ];
    for right in &task_writes {
        assert!(task_rights.publish.iter().any(|item| item == right));
        assert!(!carried.publish.iter().any(|item| item == right), "{right} belongs to the keeper");
    }
    for right in task_requests {
        assert!(task_rights.subscribe.iter().any(|item| item == right));
        assert!(!carried.subscribe.iter().any(|item| item == right), "{right} belongs to the keeper");
    }
    let only = team.join("leaf-approver-only.creds");
    let members = Members { humans: vec![human.clone()], enroll_approver: true, ..Default::default() };
    issue_leaf_for(&team, &machine, &members, Some(&domain), &only).unwrap();
    let (jwt, _) = read_creds(&only).unwrap();
    let approver = allowed(&verified_body(&jwt).unwrap().1);
    for right in &task_writes {
        assert!(!approver.publish.iter().any(|item| item == right), "{right} belongs to the keeper");
    }
    for right in task_requests {
        assert!(!approver.subscribe.iter().any(|item| item == right), "{right} belongs to the keeper");
    }
    let explicitly_kept = team.join("leaf-keeper.creds");
    let members = Members { keeper: true, ..Default::default() };
    issue_leaf_for(&team, &machine, &members, Some(&domain), &explicitly_kept).unwrap();
    let (jwt, _) = read_creds(&explicitly_kept).unwrap();
    let kept = allowed(&verified_body(&jwt).unwrap().1);
    for right in &task_writes {
        assert!(kept.publish.iter().any(|item| item == right), "{right} belongs to the keeper");
    }
    for right in task_requests {
        assert!(kept.subscribe.iter().any(|item| item == right), "{right} belongs to the keeper");
    }
    let members = Members { forge: true, keeper: true, enroll_approver: true, ..Default::default() };
    issue_leaf_for(&team, &machine, &members, Some(&domain), &uplink).unwrap();

    let account = load(&team.join(ACCOUNT_SEED)).unwrap().public_key();
    let leaf = NatsServer::spawn_with(|dir| {
        fs::copy(team.join(SERVER_CONF), dir.join(SERVER_CONF)).unwrap();
        format!(
            "include \"{SERVER_CONF}\"\nleafnodes {{ remotes: [{{ url: \"nats-leaf://127.0.0.1:{leaf_port}\"\n\
                 account: {account}\ncredentials: {uplink:?} }}] }}\n"
        )
    })
    .unwrap();

    let forge_js = connect_forge(hub.dir(), &leaf.url, Some(&domain)).await;
    let mut written = None;
    for _ in 0..50 {
        if let Ok(kv) = forge_js.get_key_value(FORGE_STATE_BUCKET).await {
            written = Some(kv);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let written = written.expect("the forge on the leaf reaches the hub's bucket");
    written.put("clock.hub", "1".into()).await.unwrap();
    written.put("pull.1", "open".into()).await.unwrap();
    assert!(written.entry("clock.hub").await.unwrap().is_some());
    assert_eq!(keys(&written).await, ["clock.hub", "pull.1"]);

    let creds = team.join("forge-keeper.creds");
    issue_keeper(&team, Some(&domain), &creds).unwrap();
    let keeper = connect_to(&leaf.url, &creds, Some(&domain), &UserId::keeper()).await;
    let kv = keeper.get_key_value(FORGE_STATE_BUCKET).await.unwrap();
    assert_eq!(kv.entry("pull.1").await.unwrap().unwrap().value, "open");
    let mut watch = kv.watch_with_history(">").await.unwrap();
    assert_eq!(timeout(WAIT, watch.next()).await.unwrap().unwrap().unwrap().key, "clock.hub");
    written.purge("pull.1").await.unwrap();
    let purged = written.entry("pull.1").await.unwrap().unwrap();
    assert_eq!(purged.operation, Operation::Purge, "a purge crosses the uplink");
}
