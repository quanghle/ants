//! Tests of the doctor's hub checks: the stream and buckets `ants init` makes, the server's version, its
//! consumers and storage, the versions allowing renewal, whether the hub acks with v2 subjects, the resolver and the
//! store account.

use super::*;

#[tokio::test]
async fn a_fresh_hub_is_missing_its_stream_until_init() {
    let Some(server) = Server::start() else { return };
    let alice = "alice".parse::<UserId>().unwrap();
    let setup = setup(&server, Some(server.creds_as(&alice, Role::Human)));

    let checks = Box::pin(run(&setup)).await;
    assert_eq!(named(&checks, "server")[0].status, Status::Ok, "{checks:#?}");
    assert_eq!(named(&checks, "jetstream")[0].status, Status::Ok, "{checks:#?}");
    let hub = named(&checks, "hub");
    let stream = hub.iter().find(|c| c.detail == format!("stream {STREAM} is missing")).expect("missing stream");
    assert_eq!((stream.status, stream.fix.as_slice()), (Status::Fail, ["ants-server init".to_owned()].as_slice()));
    assert_eq!(named(&checks, "config")[0].status, Status::Skip);
    assert_eq!(named(&checks, "leaf")[0].status, Status::Skip);

    let (_, js) = server.connect_as(&alice, Role::Human).await;
    let rights = Rights::from_creds(setup.creds.as_deref()).unwrap();
    hub::init(&js, |s| rights.may_publish(s)).await.unwrap();
    let checks = Box::pin(run(&setup)).await;
    // No `ants-server keeper` runs here, so the human's task changes go unanswered; all else is sound.
    let (keeper, rest): (Vec<_>, Vec<_>) = checks.iter().partition(|c| c.check == "task changes");
    assert!(rest.iter().all(|c| matches!(c.status, Status::Ok | Status::Skip)), "{checks:#?}");
    assert!(keeper.iter().all(|c| c.detail.starts_with("nothing answers the human's task changes")), "{keeper:#?}");
    let hub = named(&checks, "hub");
    assert_eq!(hub.len(), 1, "{checks:#?}");
    assert!(hub[0].detail.contains("ants_presence, bucket ants_identities not checked"), "{}", hub[0]);
}

#[tokio::test]
async fn a_bucket_allowing_rollups_fails_the_hub_check_until_init() {
    let Some(server) = Server::start() else { return };
    let alice = "alice".parse::<UserId>().unwrap();
    let setup = setup(&server, Some(server.creds_as(&alice, Role::Human)));
    let (_, js) = server.connect_as(&alice, Role::Human).await;
    let rights = Rights::from_creds(setup.creds.as_deref()).unwrap();
    hub::init(&js, |s| rights.may_publish(s)).await.unwrap();
    let stream = js.get_stream(hub::Object::TrailRuns.stream_name()).await.unwrap();
    let config = jetstream::stream::Config { allow_rollup: true, ..stream.cached_info().config.clone() };
    js.update_stream(&config).await.unwrap();

    let checks = Box::pin(run(&setup)).await;
    let hub = named(&checks, "hub");
    assert_eq!(hub.len(), 1, "{checks:#?}");
    assert_eq!(hub[0].status, Status::Fail);
    assert!(hub[0].detail.starts_with("bucket ants_trail_runs allows rollups"), "{}", hub[0]);
    assert_eq!(hub[0].fix, ["ants-server init"]);
    hub::init(&js, |s| rights.may_publish(s)).await.unwrap();
    let checks = Box::pin(run(&setup)).await;
    assert_eq!(named(&checks, "hub")[0].status, Status::Ok, "{checks:#?}");
}

/// A hub whose nats-server runs without `js_ack_fc_v2` acks with v1 subjects, which credentials never allow: the
/// doctor fails it, naming the flag, and passes a hub with it.
#[tokio::test]
async fn a_hub_without_v2_acks_fails_the_ack_check() {
    for (server, v2) in [(Server::start(), true), (Server::start_v1_acks(), false)] {
        let Some(server) = server else { return };
        let alice = "alice".parse::<UserId>().unwrap();
        let setup = setup(&server, Some(server.creds_as(&alice, Role::Human)));
        let (_, js) = server.connect_as(&alice, Role::Human).await;
        let rights = Rights::from_creds(setup.creds.as_deref()).unwrap();
        hub::init(&js, |s| rights.may_publish(s)).await.unwrap();
        bus::ensure_colony(&js, ants_proto::COLONY_TTL).await.unwrap();
        let checks = Box::pin(run(&setup)).await;
        let acks = named(&checks, "acks");
        assert_eq!((acks.len(), acks[0].status), (1, Status::Skip), "an empty colony: {checks:#?}");

        let ant = "ant-a".parse::<UserId>().unwrap();
        let (_, ant_js) = server.connect_as(&ant, Role::Ant).await;
        let entry = ants_test_support::colony_entry(ant.as_str(), "m1");
        let colony = ant_js.get_key_value(ants_proto::COLONY_BUCKET).await.unwrap();
        colony.put(entry.key(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
        let checks = Box::pin(run(&setup)).await;
        let acks = named(&checks, "acks");
        assert_eq!(acks.len(), 1, "{checks:#?}");
        if v2 {
            assert_eq!(acks[0].status, Status::Ok, "{}", acks[0]);
            continue;
        }
        assert_eq!(acks[0].status, Status::Fail, "{}", acks[0]);
        assert!(acks[0].detail.contains("without js_ack_fc_v2, so every ack is refused"), "{}", acks[0]);
        assert_eq!(acks[0].fix, [crate::auth::HUB_FLAGS_FIX]);
    }
}

#[test]
fn ack_subjects_tell_v1_from_v2() {
    let v1 = "$JS.ACK.KV_ants_colony.abc.1.2.3.1765000000000000000.0";
    assert_eq!(acks(v1).status, Status::Fail);
    let v2 = "$JS.ACK.hub.Z4k1.KV_ants_colony.abc.1.2.3.1765000000000000000.0.Tg5h";
    assert_eq!(acks(v2).status, Status::Ok);
    assert_eq!(acks("_INBOX.x").status, Status::Warn);
}

#[test]
fn the_server_must_support_v2_ack_and_flow_control() {
    let version = ants_daemon::bus::check_server_version;
    for current in ["2.15.3", "2.16.1", "3.0.0"] {
        assert!(version(current).is_ok(), "{current}");
    }
    for old in ["2.15.0-beta.1", "2.15.2", "2.14.9", "unknown"] {
        let error = version(old).unwrap_err().to_string();
        assert!(error.contains("2.15.3 or later with js_ack_fc_v2 enabled"), "{error}");
    }
}

#[test]
fn consumers_warn_near_the_limit_the_hub_enforces() {
    let mut config = jetstream::stream::Config::default();
    assert_eq!(consumer_limit(&config), 1000);
    config.max_consumers = -1;
    assert_eq!(consumer_limit(&config), 1000, "-1 leaves the default");
    config.max_consumers = hub::MAX_CONSUMERS;
    assert_eq!(consumer_limit(&config), 10_000);

    let stream = hub::Object::Stream;
    assert_eq!(consumers(stream, 799, 1000).status, Status::Ok);
    let near = consumers(stream, 800, 1000);
    assert_eq!(near.status, Status::Warn);
    assert_eq!(near.fix, [format!("nats stream edit {STREAM} --max-consumers 2000")]);
    let full = consumers(stream, 9_000, 10_000);
    assert_eq!(full.fix, [format!("nats stream edit {STREAM} --max-consumers 20000")]);
    let humans = consumers(hub::Object::Humans, 900, 1000);
    assert_eq!(
        humans.detail,
        "900 on stream KV_ants_humans, which takes 1000: once full, no daemon can watch bucket ants_humans"
    );
    assert_eq!(humans.fix, ["nats stream edit KV_ants_humans --max-consumers 2000"]);
}

#[test]
fn storage_warns_past_the_share_naming_the_largest_streams() {
    let config = Path::new("ants.toml");
    let usage = |used, limit| Usage { domain: None, leaf: false, store: storage::Store::File, used, limit };
    assert_eq!(storage_check(&usage(79, Some(100)), &[], 80, config, false).status, Status::Ok);
    let full = storage_check(&usage(90, Some(100)), &[("ANTS".to_owned(), 70)], 80, config, false);
    assert_eq!(full.status, Status::Warn);
    assert!(full.detail.ends_with("past 80%: once full, JetStream refuses new messages; using most: ANTS 70 B"));
    assert!(full.fix[0].contains("max_file_store"), "{:?}", full.fix);
    let unknown = storage_check(&usage(90, None), &[], 80, config, false);
    assert_eq!(unknown.status, Status::Ok);
    assert!(
        unknown
            .detail
            .ends_with("limit unknown: set max_file_store in [storage] of ants.toml to be warned before it fills")
    );
}

#[test]
fn a_hosted_account_s_full_storage_is_the_host_s_to_raise() {
    let config = Path::new("ants.toml");
    let usage = |leaf, store| Usage { domain: None, leaf, store, used: 90, limit: Some(100) };
    let hosted = storage_check(&usage(false, storage::Store::Memory), &[], 80, config, true);
    assert_eq!(hosted.status, Status::Warn);
    assert!(hosted.fix[0].contains("ants dead list") && hosted.fix[0].contains("host to raise"), "{:?}", hosted.fix);
    assert!(hosted.fix[0].ends_with("max_memory"), "{:?}", hosted.fix);
    let leaf = storage_check(&usage(true, storage::Store::File), &[], 80, config, true);
    assert!(leaf.fix[0].contains("uplink"), "the leaf node's is this machine's: {:?}", leaf.fix);
}

#[test]
fn account_caps_warn_past_the_share_and_a_required_max_bytes_always() {
    use ants_daemon::monitoring::storage::{AccountCaps, Count};
    let count = |noun, used, limit| Count { noun, used, limit };
    let caps = |streams, consumers, max_bytes_required| AccountCaps {
        streams: count("streams", streams, Some(10)),
        consumers: count("consumers", consumers, None),
        max_bytes_required,
    };
    let quiet = account_checks(&caps(7, 5000, false), 80, true);
    assert_eq!(
        quiet.iter().map(|c| (c.check.as_str(), c.status, c.detail.as_str())).collect::<Vec<_>>(),
        [
            ("account streams", Status::Ok, "7 of 10 streams (70%)"),
            ("account consumers", Status::Ok, "5000 consumers, no account limit"),
        ]
    );
    let near = account_checks(&caps(8, 0, true), 80, true);
    assert_eq!(
        near.iter().map(|c| (c.check.as_str(), c.status)).collect::<Vec<_>>(),
        [("account streams", Status::Warn), ("account consumers", Status::Ok), ("account limits", Status::Warn),]
    );
    assert_eq!(near[0].detail, "8 of 10 streams (80%), past 80%: once full, no more streams can be created");
    assert!(near[0].fix[0].starts_with("ask the hub host to raise the account's max_streams"), "{:?}", near[0].fix);
    assert!(near[2].fix[0].contains("max_bytes_required: false"), "{:?}", near[2].fix);
    let own = account_checks(&caps(10, 0, true), 80, false);
    assert!(own[0].fix[0].starts_with("raise max_streams in the limits of the store account"), "{:?}", own[0].fix);
    let consumers = AccountCaps { consumers: count("consumers", 90, Some(100)), ..caps(0, 0, false) };
    assert_eq!(account_checks(&consumers, 80, true)[1].status, Status::Warn);
    assert_eq!(account_checks(&consumers, 0, true)[1].status, Status::Ok, "no warning at 0");
}

/// A colony on a shared cluster holds no operator and system account keys: the hub's resolver and store account are
/// its host's, and their checks skip, naming the host, without connecting.
#[tokio::test]
async fn the_resolver_and_store_account_checks_skip_cleanly_in_a_shared_cluster_colony() {
    let Some(server) = Server::start() else { return };
    let team = server.dir().join("shared-auth");
    auth::init_shared(&team).unwrap();
    assert!(auth::holds_colony(&team) && !auth::holds_operator(&team));
    let setup = Setup { team, ..setup(&server, None) };
    for through_leaf in [false, true] {
        for check in [check_resolver(&setup, through_leaf).await, check_store_account(&setup, through_leaf).await] {
            assert_eq!(check.status, Status::Skip, "{check}");
            assert!(check.detail.starts_with("shared-cluster colony (no operator/system account keys)"), "{check}");
        }
    }
}

#[tokio::test]
async fn the_versions_check_waits_for_every_component_to_allow_renewal() {
    let Some(server) = Server::start() else { return };
    let alice = "alice".parse::<UserId>().unwrap();
    let setup = setup(&server, Some(server.creds_as(&alice, Role::Human)));
    let (_, js) = server.connect_as(&alice, Role::Human).await;
    let rights = Rights::from_creds(setup.creds.as_deref()).unwrap();
    hub::init(&js, |s| rights.may_publish(s)).await.unwrap();
    let versions =
        async || Box::pin(run(&setup)).await.into_iter().find(|c| c.check == "versions").expect("a versions check");

    let dev_a = "dev-a".parse::<UserId>().unwrap();
    let (_, a_js) = server.connect_as(&dev_a, Role::Ant).await;
    let colony = a_js.get_key_value(ants_proto::COLONY_BUCKET).await.unwrap();
    let now = chrono::Utc::now();
    let mut entry = serde_json::json!({
        "ant": "dev-a", "machine": "m1", "instance": "run-1", "harness": "copilot", "capabilities": [],
        "started_at": now, "heartbeat_at": now, "activity": "idle", "handling": 0, "harnesses": 0,
        "version": "0.0.1", "perms": PERMISSIONS_VERSION.0 - 1,
    });
    colony.put("dev-a", serde_json::to_vec(&entry).unwrap().into()).await.unwrap();

    let manager = UserId::channel_manager();
    let creds = server.dir().join("channel-manager.creds");
    auth::issue_channel_manager(&server.dir().join("auth"), None, &creds).unwrap();
    let (_, m_js) = bus::connect(&server.url, Some(&creds), None, &manager, "test").await.unwrap();
    let published =
        ants_daemon::records::direct_kv::DirectKv::new(&m_js, None, ants_proto::WEBHOOKS_BUCKET).await.unwrap();
    let key = ants_proto::channel_manager_serving_key();
    published.put(&key, versions::serving().await).await.expect("the channel manager publishes its version");

    let keeper = UserId::keeper();
    let creds = server.dir().join("keeper.creds");
    auth::issue_keeper(&server.dir().join("auth"), None, &creds).unwrap();
    let (_, k_js) = bus::connect(&server.url, Some(&creds), None, &keeper, "test").await.unwrap();
    let published =
        ants_daemon::records::direct_kv::DirectKv::new(&k_js, None, ants_proto::WEBHOOKS_BUCKET).await.unwrap();
    let key = ants_proto::keeper_serving_key();
    published.put(&key, versions::serving().await).await.expect("the keeper publishes its version");

    let hook = "github".parse::<UserId>().unwrap();
    let creds = server.dir().join("github.creds");
    let to = [ants_proto::Destination::Ant(dev_a.clone())];
    let permissions = ants_proto::Permissions::for_webhook(&hook, &to);
    crate::test_support::issue_with(
        &server.dir().join("auth"),
        &hook,
        crate::credentials::issued::Kind::Webhook,
        permissions,
        &creds,
    )
    .unwrap();
    let _bus = crate::webhook::Bus::connect(&hook, Some(&creds), &server.url, None, "test").await.unwrap();

    let may = |s: &str| rights.may_publish(s);
    let mut running = None;
    ants_test_support::eventually("the webhook listed as running", async || {
        let now = versions::running(&js, may, chrono::Utc::now()).await.unwrap();
        let listed = now.components.iter().any(|c| c.what.starts_with("webhook github on"));
        running = Some(now);
        listed
    })
    .await;
    let running = running.unwrap();
    assert_eq!(running.components.len(), 4, "{running:?}");
    assert!(running.components.iter().any(|c| c.what.starts_with("the keeper")), "{running:?}");
    assert!(running.unseen.is_empty(), "{running:?}");
    let check = versions().await;
    assert_eq!(check.status, Status::Warn, "{check}");
    let old = format!("the daemon of dev-a on m1 (ants 0.0.1, permissions {})", PERMISSIONS_VERSION.0 - 1);
    assert!(check.detail.starts_with(&format!("older than permissions version {PERMISSIONS_VERSION}: {old}")));
    assert!(check.detail.contains("mixed: "), "{check}");
    assert!(!check.detail.contains("the channel manager on") && !check.detail.contains("webhook github on"));
    assert!(!check.detail.contains("the keeper on"), "{check}");
    assert!(check.fix[0].starts_with("renew or reissue their credentials into staged files"), "{check}");
    assert!(check.fix[0].contains("together and restart it"), "{check}");

    entry["version"] = ants_proto::ANTS_VERSION.into();
    entry["perms"] = PERMISSIONS_VERSION.0.into();
    colony.put("dev-a", serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let check = versions().await;
    assert_eq!(check.status, Status::Ok, "{check}");
    assert!(check.detail.starts_with("4 running components"), "{check}");
}

#[tokio::test]
async fn an_ants_credentials_skip_the_hub_check() {
    let Some(server) = Server::start() else { return };
    let ant = "dev-a".parse::<UserId>().unwrap();
    let checks = Box::pin(run(&setup(&server, Some(server.creds_as(&ant, Role::Ant))))).await;
    assert_eq!(named(&checks, "jetstream")[0].status, Status::Ok, "{checks:#?}");
    assert_eq!(named(&checks, "hub")[0].status, Status::Skip, "{checks:#?}");
}

/// With the account keys, the hub is asked whether it keeps pushed accounts: a warning without a `full` resolver, and
/// for a hub of another bus, which refuses the system account.
#[tokio::test]
async fn the_hub_resolver_check_warns_of_a_hub_keeping_pushed_accounts_in_memory() {
    for full in [false, true] {
        let Some(hub) = ants_test_support::NatsServer::spawn_with(|dir| {
            auth::init(&dir.join("auth")).unwrap();
            let resolver =
                if full { format!("resolver {{ type: full, dir: {:?} }}\n", dir.join("jwt")) } else { String::new() };
            format!("include \"auth/{}\"\n{resolver}", auth::SERVER_CONF)
        }) else {
            return;
        };
        let setup = Setup {
            nats: hub.url.clone(),
            creds: None,
            js_domain: None,
            human: None,
            config: hub.dir().join("no-config.toml"),
            leaf_config: hub.dir().join("no-leaf.conf"),
            hub_config: hub.dir().join("no-nats.conf"),
            nats_conf: None,
            harnesses: false,
            team: hub.dir().join("auth"),
            webhooks: hub.dir().join("no-webhooks.toml"),
            home: None,
            worker: None,
        };
        let check = check_resolver(&setup, false).await;
        if full {
            assert_eq!(check.status, Status::Ok, "{check}");
        } else {
            assert_eq!(check.status, Status::Warn, "{check}");
            assert!(check.fix[0].starts_with("add `resolver { type: full"), "{check}");
        }
        assert_eq!(check_resolver(&setup, true).await.status, Status::Skip, "through the leaf node");

        auth::init(&hub.dir().join("other")).unwrap();
        let other = Setup { team: hub.dir().join("other"), ..setup };
        let check = check_resolver(&other, false).await;
        assert_eq!(check.status, Status::Warn, "{check}");
        assert!(check.detail.contains("refuses the bus's system account"), "{check}");
        let none = Setup { team: hub.dir().join("no-team"), ..other };
        assert_eq!(check_resolver(&none, false).await.status, Status::Skip);
    }
}

/// The store account check fails on a hub whose bus's account holds JetStream and passes once it runs the store
/// account's `server.conf`.
#[tokio::test]
async fn the_store_account_check_fails_until_the_hub_keeps_jetstream_in_the_store_account() {
    let Some(mut hub) = Server::start_with_team_jetstream() else { return };
    let setup = |hub: &Server| Setup {
        nats: hub.url.clone(),
        creds: None,
        js_domain: None,
        human: None,
        config: hub.dir().join("no-config.toml"),
        leaf_config: hub.dir().join("no-leaf.conf"),
        hub_config: hub.dir().join("no-nats.conf"),
        nats_conf: None,
        harnesses: false,
        team: hub.dir().join("auth"),
        webhooks: hub.dir().join("no-webhooks.toml"),
        home: None,
        worker: None,
    };
    let check = check_store_account(&setup(&hub), false).await;
    assert_eq!(check.status, Status::Skip, "no member connected yet: {check}");
    let human = ants_test_support::human();
    let (client, _js) = hub.connect(&human).await;
    let check = check_store_account(&setup(&hub), false).await;
    assert_eq!(check.status, Status::Fail, "{check}");
    assert!(check.detail.contains("the bus's account holds JetStream"), "{check}");
    assert!(check.fix[0].contains("migrate or remove the JetStream store manually"), "{check}");
    assert_eq!(check_store_account(&setup(&hub), true).await.status, Status::Skip, "through the leaf node");

    drop(client);
    hub.stop();
    let team = hub.dir().join("auth");
    auth::write_server_conf(&team, &auth::Revocations::default()).unwrap();
    let _ = std::fs::remove_dir_all(hub.dir().join("js"));
    hub.start_again();
    let (_client, _js) = hub.connect(&human).await;
    let check = check_store_account(&setup(&hub), false).await;
    assert_eq!(check.status, Status::Ok, "{check}");
}
