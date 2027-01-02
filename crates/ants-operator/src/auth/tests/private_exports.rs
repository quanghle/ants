//! The store account's private exports (`token_req`): the colony's own bus account reaches JetStream, the KV buckets
//! and the republished subjects through them, a second colony on the same server does not, a colony that began with
//! public exports upgrades in place, and the bus account's JWT stays far below the server's payload limit.

use std::collections::BTreeMap;

use ants_test_support::{remove_scratch, scratch_dir};

use super::claims::activation_jwt;
use super::*;

/// A fresh colony of a shared cluster in `dir` (`ants-server auth init --shared`) whose two account JWTs the operator of the
/// server `host` signs, as its host does from the colony's host spec, with `imports` for the bus account.
struct Tenant {
    dir: PathBuf,
    keys: Keys,
}

impl Tenant {
    fn new(host: &Path, dir: PathBuf) -> Self {
        init_shared(&dir).unwrap();
        let keys = Keys {
            operator: load(&host.join(OPERATOR_SEED)).unwrap(),
            system: load(&host.join(SYSTEM_SEED)).unwrap(),
            store: load(&dir.join(STORE_SEED)).unwrap(),
            account: load(&dir.join(ACCOUNT_SEED)).unwrap(),
        };
        Self { dir, keys }
    }

    /// The bus account JWT as the host signs it, importing `imports`.
    fn bus_jwt(&self, imports: serde_json::Value) -> String {
        let nats = json!({
            "limits": limits(false),
            "imports": imports,
            "default_permissions": { "pub": {}, "sub": {} },
            "type": "account",
            "version": 2,
        });
        jwt(&self.keys.operator, &self.keys.account.public_key(), TEAM, nats, None).unwrap()
    }
}

/// Have the server at `url` take `jwt` as the JWT of `account`, through the system account of `host`.
async fn push_jwt(url: &str, host: &Path, account: &str, jwt: String) {
    let client = crate::credentials::push::connect_system(url, host).await.unwrap();
    let answer = client.request(format!("$SYS.REQ.ACCOUNT.{account}.CLAIMS.UPDATE"), jwt.into()).await.unwrap();
    let answer = String::from_utf8_lossy(&answer.payload).into_owned();
    assert!(answer.contains("jwt updated"), "{answer}");
}

/// Whether a request for the stream info of `stream` through `client` gets an answer naming it.
async fn sees_stream(client: &Client, stream: &str) -> bool {
    let request = client.request(format!("$JS.API.STREAM.INFO.{stream}"), "".into());
    match timeout(Duration::from_secs(2), request).await {
        Ok(Ok(answer)) => String::from_utf8_lossy(&answer.payload).contains(&format!("\"name\":\"{stream}\"")),
        _ => false,
    }
}

#[tokio::test]
async fn the_bus_account_reaches_jetstream_the_buckets_and_the_republished_subjects_through_private_imports() {
    let Some(server) = Server::start() else { return };
    let (dev_a, human) = (p("dev-a"), ants_test_support::human());
    let (client, js) = server.connect(&dev_a).await;
    let (_, h_js) = server.connect(&human).await;
    bus::ensure_stream(&h_js).await.unwrap();
    let ttl = ants_proto::COLONY_TTL;
    let h_kv = bus::ensure_colony(&h_js, ttl).await.unwrap();
    let a_kv = bus::ensure_colony(&js, ttl).await.unwrap();
    let entry = ants_test_support::colony_entry("dev-a", "m1");
    a_kv.put("dev-a", serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let listed: ColonyEntry = serde_json::from_slice(&h_kv.get("dev-a").await.unwrap().unwrap()).unwrap();
    assert_eq!(listed, entry);

    // What the ants stream stores comes back republished under the ant's inbox prefix.
    let mut heard = client.subscribe(format!("{}.stored.>", inbox_prefix(&dev_a))).await.unwrap();
    subscribed(&js, &dev_a).await;
    client.publish(subject::inbox(&dev_a, &dev_a), "hello".into()).await.unwrap();
    let message = timeout(WAIT, heard.next()).await.expect("nothing republished").unwrap();
    assert_eq!(&message.payload[..], b"hello");

    // The exports are the store account's private ones, each with the activation JWT that admits the bus account.
    let dir = server.dir().join("auth");
    let imports = store::imports(&load(&dir.join(STORE_SEED)).unwrap(), &account_key(&dir).unwrap()).unwrap();
    for import in imports.as_array().unwrap() {
        let token = verified(import["token"].as_str().unwrap()).unwrap();
        assert_eq!(token.sub, account_key(&dir).unwrap());
        assert_eq!(token.iss, store_key(&dir).unwrap());
    }
}

#[tokio::test]
async fn the_forge_watches_the_revocations_through_the_private_imports() {
    use ants_proto::{DEVICES_BUCKET, FORGE_EVENTS, FORGE_INBOX, FORGE_REVOCATIONS, FORGE_STREAM};
    use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, pull};

    let Some(server) = Server::start() else { return };
    let team = server.dir().join("auth");
    let (_, h_js) = server.connect(&ants_test_support::human()).await;
    ants_daemon::hub::ensure_bucket(&h_js, ants_daemon::hub::Object::Devices).await.unwrap();
    h_js.create_stream(async_nats::jetstream::stream::Config {
        name: FORGE_STREAM.into(),
        subjects: vec![FORGE_EVENTS.into()],
        ..Default::default()
    })
    .await
    .unwrap();
    let ant = p("dev-a");
    let ant_creds = server.creds(&ant);
    let (_, key) = read_creds(&ant_creds).unwrap();

    let forge = p("anthub");
    let creds = team.join("anthub.creds");
    let rights = Permissions::for_forge();
    issue_with(&team, &forge, crate::credentials::issued::Kind::Forge, rights, &creds).unwrap();
    let client = async_nats::ConnectOptions::with_credentials_file(&creds)
        .await
        .unwrap()
        .custom_inbox_prefix(FORGE_INBOX)
        .connect(&server.url)
        .await
        .unwrap();
    let mut js = async_nats::jetstream::new(client);
    js.set_timeout(crate::test_support::PATIENT);
    // The forge publishes its events into ANTS_FORGE through the private import of `ants.forge.>`.
    let ack = js.publish("ants.forge.app.pull.1", b"{}".as_slice().into()).await.unwrap().await.unwrap();
    assert_eq!(ack.stream, FORGE_STREAM);
    let stream = js.get_stream_no_info(subject::kv_stream(DEVICES_BUCKET)).await.unwrap();
    let config = pull::Config {
        name: Some(FORGE_REVOCATIONS.to_owned()),
        filter_subject: subject::revoked_devices(),
        ack_policy: AckPolicy::None,
        deliver_policy: DeliverPolicy::LastPerSubject,
        ..Default::default()
    };
    let consumer = stream.create_consumer(config).await.unwrap();

    crate::credentials::revoke::revoke(&team, None, &[key.public_key()]).unwrap();
    crate::people::devices::record_revocations(&server.url, None, &team).await.unwrap();
    let mut batch = consumer.fetch().max_messages(1).expires(Duration::from_secs(2)).messages().await.unwrap();
    let message = timeout(Duration::from_secs(3), batch.next()).await.unwrap().unwrap().unwrap();
    let record: ants_proto::DeviceRevocation = serde_json::from_slice(&message.payload).unwrap();
    assert_eq!(record.key, key.public_key());
}

#[tokio::test]
async fn a_second_colony_on_the_same_server_cannot_import_the_first_one_s_store() {
    let Some(server) = Server::start_full_resolver() else { return };
    let host = server.dir().join("auth");
    let (dev_a, human) = (p("dev-a"), ants_test_support::human());
    let (_, h_js) = server.connect(&human).await;
    bus::ensure_colony(&h_js, ants_proto::COLONY_TTL).await.unwrap();
    let (a_client, a_js) = server.connect(&dev_a).await;
    let kv = bus::ensure_colony(&a_js, ants_proto::COLONY_TTL).await.unwrap();
    let put = |what: String| {
        let entry = ColonyEntry { capabilities: vec![what], ..ants_test_support::colony_entry("dev-a", "m1") };
        kv.put("dev-a", serde_json::to_vec(&entry).unwrap().into())
    };
    put("colony A".to_owned()).await.unwrap();
    let stream = subject::kv_stream(ants_proto::COLONY_BUCKET);
    assert!(sees_stream(&a_client, &stream).await, "the first colony reaches its own store");

    // The colony's own pairing, signed by its host, works beside it.
    let b = Tenant::new(&host, server.dir().join("colony-b"));
    let own = store::imports(&b.keys.store, &b.keys.account.public_key()).unwrap();
    push_jwt(&server.url, &host, &b.keys.store.public_key(), store_jwt(&b.keys, &BTreeMap::new()).unwrap()).await;
    push_jwt(&server.url, &host, &b.keys.account.public_key(), b.bus_jwt(own)).await;
    let creds = b.dir.join("b.creds");
    let all = Permissions { publish: vec![">".to_owned()], subscribe: vec![">".to_owned()] };
    issue_with(&b.dir, &p("dev-b"), crate::credentials::issued::Kind::Ant, all, &creds).unwrap();
    let b_client = async_nats::connect_with_options(&server.url, creds_options(&creds).await).await.unwrap();
    assert!(!sees_stream(&b_client, &stream).await, "the second colony reached the first one's stream");

    // The first colony's store is named by its public key, which no secret protects: an import of it with no
    // activation JWT, with one the second colony's store account signed, or with the one made for the first colony's
    // bus account is still refused.
    let a_store = load(&host.join(STORE_SEED)).unwrap();
    let a_imports = store::imports(&a_store, &account_key(&host).unwrap()).unwrap();
    let a_store_key = a_store.public_key();
    let bus_b = b.keys.account.public_key();
    let tokenless = with_tokens(&a_imports, |_| None);
    let forged = with_tokens(&a_imports, |i| {
        let (subject, kind) = (i["subject"].as_str().unwrap(), i["type"].as_str().unwrap());
        Some(activation_jwt(&b.keys.store, &bus_b, subject, kind).unwrap())
    });
    let stolen = with_tokens(&a_imports, |i| i["token"].as_str().map(str::to_owned));
    for (what, imports) in [("tokenless", tokenless), ("forged", forged), ("stolen", stolen)] {
        // A server may refuse the update itself, or take the account and ignore the imports it cannot admit.
        let client = crate::credentials::push::connect_system(&server.url, &host).await.unwrap();
        let update = format!("$SYS.REQ.ACCOUNT.{bus_b}.CLAIMS.UPDATE");
        client.request(update, b.bus_jwt(imports).into()).await.unwrap();
        let b_client = async_nats::connect_with_options(&server.url, creds_options(&creds).await).await.unwrap();
        assert!(!sees_stream(&b_client, &stream).await, "{what} import reached the first colony's stream");
        let mut leak = b_client.subscribe(format!("$KV.{}.>", ants_proto::COLONY_BUCKET)).await.unwrap();
        put(format!("again {what}")).await.unwrap();
        b_client.flush().await.unwrap();
        let heard = timeout(Duration::from_millis(500), leak.next()).await;
        assert!(heard.is_err(), "{what} import heard the first colony's bucket");
        let direct = format!("$JS.API.DIRECT.GET.{stream}.$KV.{}.dev-a", ants_proto::COLONY_BUCKET);
        let got = timeout(Duration::from_secs(1), b_client.request(direct, "".into())).await;
        assert!(
            !matches!(got, Ok(Ok(ref m)) if String::from_utf8_lossy(&m.payload).contains("again")),
            "{what} import read the bucket"
        );
    }
    assert_ne!(a_store_key, b.keys.store.public_key());
}

/// The options of a connection with `creds`.
async fn creds_options(creds: &Path) -> async_nats::ConnectOptions {
    async_nats::ConnectOptions::with_credentials_file(creds)
        .await
        .unwrap()
        .request_timeout(Some(Duration::from_secs(2)))
}

/// `imports` with the activation JWT `token` gives for each, or none.
fn with_tokens(imports: &serde_json::Value, token: impl Fn(&serde_json::Value) -> Option<String>) -> serde_json::Value {
    imports
        .as_array()
        .unwrap()
        .iter()
        .map(|import| {
            let mut import = import.clone();
            match token(&import) {
                Some(token) => import["token"] = token.into(),
                None => drop(import.as_object_mut().unwrap().remove("token")),
            }
            import
        })
        .collect()
}

/// The configuration an earlier release wrote: the store account's exports public, the bus account's imports without
/// activation JWTs.
fn write_public_server_conf(dir: &Path) {
    let keys = Keys::load(dir).unwrap();
    let strip = |value: serde_json::Value, field: &str| -> serde_json::Value {
        let items = value.as_array().unwrap().iter().map(|item| {
            let mut item = item.clone();
            item.as_object_mut().unwrap().remove(field);
            item
        });
        items.collect()
    };
    let store_nats = json!({
        "limits": limits(true),
        "exports": strip(store::exports(), "token_req"),
        "default_permissions": { "pub": {}, "sub": {} },
        "type": "account",
        "version": 2,
    });
    let store_jwt = jwt(&keys.operator, &keys.store.public_key(), STORE, store_nats, None).unwrap();
    let imports = strip(store::imports(&keys.store, &keys.account.public_key()).unwrap(), "token");
    let bus_nats = json!({
        "limits": limits(false),
        "imports": imports,
        "default_permissions": { "pub": {}, "sub": {} },
        "type": "account",
        "version": 2,
    });
    let bus_jwt = jwt(&keys.operator, &keys.account.public_key(), TEAM, bus_nats, None).unwrap();
    let conf = server_conf(&keys, None, &Revocations::default(), SERVER_CONF_HEADER).unwrap();
    let conf: String = conf
        .lines()
        .map(|line| {
            let line = line.trim_start();
            if line.starts_with(&format!("{}: ", keys.store.public_key())) {
                format!("  {}: {store_jwt}\n", keys.store.public_key())
            } else if line.starts_with(&format!("{}: ", keys.account.public_key())) {
                format!("  {}: {bus_jwt}\n", keys.account.public_key())
            } else {
                format!("{line}\n")
            }
        })
        .collect();
    fs::write(dir.join(SERVER_CONF), conf).unwrap();
}

#[tokio::test]
async fn a_colony_on_public_exports_upgrades_through_a_push_and_keeps_its_data_and_credentials() {
    let Some(server) = ants_test_support::NatsServer::spawn_with(|dir| {
        init(&dir.join("auth")).unwrap();
        write_public_server_conf(&dir.join("auth"));
        format!("jetstream {{ store_dir: {:?} }}\ninclude \"auth/{SERVER_CONF}\"\n", dir.join("js"))
    }) else {
        return;
    };
    let team = server.dir().join("auth");
    let public = fs::read_to_string(team.join(SERVER_CONF)).unwrap();
    let (dev_a, human) = (p("dev-a"), ants_test_support::human());
    let (a_creds, h_creds) = (team.join("dev-a.creds"), team.join("human.creds"));
    issue(&team, &dev_a, Role::Ant, None, &a_creds).unwrap();
    issue(&team, &human, Role::Human, None, &h_creds).unwrap();

    // Messages, a KV bucket and a consumer exist before the upgrade.
    let h_js = connect_to(&server.url, &h_creds, None, &human).await;
    bus::ensure_stream(&h_js).await.unwrap();
    bus::ensure_colony(&h_js, ants_proto::COLONY_TTL).await.unwrap();
    let entry_of = |what: &str| {
        let entry =
            ColonyEntry { capabilities: vec![what.to_owned()], ..ants_test_support::colony_entry("dev-a", "m1") };
        serde_json::to_vec(&entry).unwrap()
    };
    let (a_client, a_js) = bus::connect(&server.url, Some(&a_creds), None, &dev_a, "test").await.unwrap();
    subscribed(&a_js, &dev_a).await;
    let a_kv = bus::ensure_colony(&a_js, ants_proto::COLONY_TTL).await.unwrap();
    a_kv.put("dev-a", entry_of("before").into()).await.unwrap();
    let a_stream = bus::open_stream(&a_js, &dev_a).await.unwrap();
    drop(bus::inbox_consumer(&a_stream, &dev_a, WAIT, 5, 1).await.unwrap());
    a_client.publish(subject::inbox(&dev_a, &dev_a), "queued".into()).await.unwrap();
    a_client.flush().await.unwrap();

    // `ants-server auth push` writes the private exports and sends the bus account's JWT before the store account's.
    crate::credentials::push::push(&server.url, &team).await.unwrap();
    let after = fs::read_to_string(team.join(SERVER_CONF)).unwrap();
    assert_ne!(after, public, "the server.conf still holds the public exports");

    // The same credentials, on a connection made before the push and on one made after, keep serving: the consumer
    // made before delivers the message stored before.
    let name = ants_proto::inbox_consumer(&dev_a);
    assert_eq!(timeout(WAIT, a_stream.consumer_info(&name)).await.expect("answered").unwrap().name, name);
    let (_, a_js_after) = bus::connect(&server.url, Some(&a_creds), None, &dev_a, "test").await.unwrap();
    let stream_after = bus::open_stream(&a_js_after, &dev_a).await.unwrap();
    let mut queued = bus::inbox_consumer(&stream_after, &dev_a, WAIT, 5, 1).await.unwrap();
    let message = timeout(WAIT, queued.next()).await.expect("the stored message is not delivered").unwrap().unwrap();
    assert_eq!(&message.payload[..], b"queued");
    message.double_ack().await.unwrap();
    let a_kv_after = bus::ensure_colony(&a_js_after, ants_proto::COLONY_TTL).await.unwrap();
    for kv in [&a_kv, &a_kv_after] {
        let listed: ColonyEntry = serde_json::from_slice(&kv.get("dev-a").await.unwrap().unwrap()).unwrap();
        assert_eq!(listed.capabilities, ["before"]);
    }
    a_kv_after.put("dev-a", entry_of("after").into()).await.unwrap();
    let listed: ColonyEntry = serde_json::from_slice(&a_kv.get("dev-a").await.unwrap().unwrap()).unwrap();
    assert_eq!(listed.capabilities, ["after"]);
    let mut heard = a_client.subscribe(format!("{}.stored.>", inbox_prefix(&dev_a))).await.unwrap();
    a_client.publish(subject::inbox(&dev_a, &dev_a), "after".into()).await.unwrap();
    let message = timeout(WAIT, heard.next()).await.expect("nothing republished after the upgrade").unwrap();
    assert_eq!(&message.payload[..], b"after");
}

#[test]
fn the_bus_account_s_jwt_stays_far_below_the_payload_limit_of_a_server() {
    let dir = scratch_dir("bus-jwt");
    init(&dir).unwrap();
    let keys = Keys::load(&dir).unwrap();
    remove_scratch(&dir);
    let plain = account_jwt(&keys, &BTreeMap::new()).unwrap().len();
    // Imports carry one activation JWT each, 600 bytes or so.
    assert!(plain < 32 * 1024, "the bus account's JWT is {plain} bytes");
    let max_payload = 1024 * 1024;
    // A thousand revoked user keys, a year of busy credentials, leave it under a third of the limit.
    let revoked: BTreeMap<String, u64> = (0..1000).map(|_| (KeyPair::new_user().public_key(), 1_700_000_000)).collect();
    let revoking = account_jwt(&keys, &revoked).unwrap().len();
    assert!(revoking < max_payload / 3, "the bus account's JWT with 1000 revocations is {revoking} bytes");
    eprintln!("bus account JWT: {plain} bytes, with 1000 revocations {revoking} bytes");
}

/// Every file name in `dir`, to show that a refused command left nothing behind.
fn listing(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> =
        std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
    names.sort();
    names
}

#[test]
fn a_shared_colony_s_directory_signs_no_account() {
    let dir = scratch_dir("shared-signs-nothing");
    init_shared(&dir).unwrap();
    assert!(holds_colony(&dir) && !holds_operator(&dir));
    let before = listing(&dir);
    let e = write_server_conf(&dir, &Revocations::default()).unwrap_err();
    assert!(e.to_string().contains("shared cluster"), "{e:#}");
    assert_eq!(listing(&dir), before);
    remove_scratch(&dir);
}

#[test]
fn a_shared_colony_s_leaf_gets_bus_and_store_credentials_and_a_trust_file_but_no_system_credentials() {
    let dir = scratch_dir("shared-leaf");
    init_shared(&dir).unwrap();
    let machine: Machine = "m1".parse().unwrap();
    let members = crate::node::members::Members::new(&[(p("dev-a"), Role::Ant)], &[], EnrollApprover::Without);
    let out = dir.join("leaf-m1.creds");
    issue_leaf_for(&dir, &machine, &members, None, &out).unwrap();
    assert_eq!(
        listing(&dir),
        [
            "account.nk",
            "issued.jsonl",
            "leaf-m1.creds",
            "leaf-m1.store.creds",
            "leaf-operator.nk",
            "leaf-server.conf",
            "leaf-system.nk",
            "store.nk"
        ]
    );
    let trust = fs::read_to_string(dir.join(LEAF_SERVER_CONF)).unwrap();
    assert!(is_leaf_server_conf(&trust) && !is_leaf_server_conf(&format!("\n{trust}")));
    let (bus, store) = (account_key(&dir).unwrap(), store_key(&dir).unwrap());
    assert!(trust.contains(&format!("{bus}: ")) && trust.contains(&format!("{store}: ")), "{trust}");
    for seed in ["SA", "SO", "SU"] {
        assert!(!trust.contains(&format!("\n{seed}")), "the trust file carries a seed");
    }
    // The trusted operator is the leaf node's own, never the host's, and stays as it is when the file is rewritten.
    let operator = |text: &str| text.lines().find(|l| l.starts_with("operator: ")).map(str::to_owned).unwrap();
    issue_leaf_for(&dir, &machine, &members, None, &out).unwrap();
    assert_eq!(operator(&fs::read_to_string(dir.join(LEAF_SERVER_CONF)).unwrap()), operator(&trust));

    // A revocation is in the trust file's bus account at once, written by the revoking itself.
    let key = KeyPair::new_user().public_key();
    crate::credentials::revoke::revoke(&dir, None, std::slice::from_ref(&key)).unwrap();
    let bus_jwt = fs::read_to_string(dir.join(LEAF_SERVER_CONF))
        .unwrap()
        .lines()
        .find_map(|l| l.trim().strip_prefix(&format!("{bus}: ")).map(str::to_owned))
        .unwrap();
    let (_, body) = verified_body(&bus_jwt).unwrap();
    assert!(body["nats"]["revocations"].get(&key).is_some(), "{body}");
    remove_scratch(&dir);
}

#[test]
fn revoking_in_a_shared_colony_s_directory_records_it_without_an_operator() {
    let dir = scratch_dir("shared-revoke");
    init_shared(&dir).unwrap();
    let key = KeyPair::new_user().public_key();
    let revoked = crate::credentials::revoke::revoke(&dir, None, std::slice::from_ref(&key)).unwrap();
    assert_eq!(revoked.len(), 1);
    assert!(crate::credentials::revoke::revoke_assistants(&dir, "someone").unwrap().is_empty());
    assert_eq!(listing(&dir).iter().filter(|name| *name == crate::credentials::revoke::REVOKED).count(), 1);
    assert!(!dir.join(SERVER_CONF).exists(), "no account JWT is signed without the operator");
    let snapshot = crate::credentials::revoke::settle(&dir).unwrap();
    assert!(snapshot.team.contains_key(&key) && snapshot.store.contains_key(&key));
    remove_scratch(&dir);
}

#[tokio::test]
async fn a_shared_colony_records_its_revocations_and_tells_its_host_without_operator_keys() {
    let Some(server) = Server::start_full_resolver() else { return };
    let host = server.dir().join("auth");
    let c = Tenant::new(&host, server.dir().join("colony-c"));
    let own = store::imports(&c.keys.store, &c.keys.account.public_key()).unwrap();
    push_jwt(&server.url, &host, &c.keys.store.public_key(), store_jwt(&c.keys, &BTreeMap::new()).unwrap()).await;
    push_jwt(&server.url, &host, &c.keys.account.public_key(), c.bus_jwt(own)).await;
    let creds = c.dir.join("human.creds");
    issue(&c.dir, &ants_test_support::human(), Role::Human, None, &creds).unwrap();
    let human = ants_test_support::human();
    let (_, js) = bus::connect(&server.url, Some(&creds), None, &human, "test").await.unwrap();
    ants_daemon::hub::ensure_bucket(&js, ants_daemon::hub::Object::Devices).await.unwrap();
    let kv = js.get_key_value(ants_proto::DEVICES_BUCKET).await.unwrap();

    assert!(!holds_operator(&c.dir));
    let key = KeyPair::new_user().public_key();
    crate::credentials::revoke::revoke(&c.dir, None, std::slice::from_ref(&key)).unwrap();
    assert!(kv.get(ants_proto::revoked_device_key(&key)).await.unwrap().is_none(), "recorded by the push only");

    // Without an endpoint, the revocation is recorded, and the command says what stays open.
    let mut say = crate::text::Say::Gather(Vec::new());
    crate::credentials::push::push_and_report_to(&server.url, None, &c.dir, None, &mut say).await.unwrap();
    let said = say.into_lines().join("\n");
    assert!(said.contains("no host revocation endpoint configured"), "{said}");
    assert!(kv.get(ants_proto::revoked_device_key(&key)).await.unwrap().is_some());

    // With one, the host is told as well, and a host that fails to apply it fails the command, the record kept.
    let other = KeyPair::new_user().public_key();
    crate::credentials::revoke::revoke(&c.dir, None, std::slice::from_ref(&other)).unwrap();
    let (endpoint, posted) = crate::credentials::host::tests::serve(vec![
        (200, r#"{"applied":true,"server":"hub-1","revoked_count":2}"#),
        (200, r#"{"applied":true,"server":"hub-1","revoked_count":2}"#),
        (503, "{}"),
    ])
    .await;
    let mut say = crate::text::Say::Gather(Vec::new());
    crate::credentials::push::push_and_report_to(&server.url, None, &c.dir, Some(&endpoint), &mut say).await.unwrap();
    let said = say.into_lines().join("\n");
    assert!(said.contains("host hub-1 applied the bus account's 2 revocations"), "{said}");
    assert!(kv.get(ants_proto::revoked_device_key(&other)).await.unwrap().is_some());
    let third = KeyPair::new_user().public_key();
    crate::credentials::revoke::revoke(&c.dir, None, std::slice::from_ref(&third)).unwrap();
    let mut say = crate::text::Say::Gather(Vec::new());
    let e = crate::credentials::push::push_and_report_to(&server.url, None, &c.dir, Some(&endpoint), &mut say)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("503"), "{e:#}");
    assert!(kv.get(ants_proto::revoked_device_key(&third)).await.unwrap().is_some(), "recorded before the host");
    let bodies = posted.await.unwrap();
    let sent: serde_json::Value = serde_json::from_str(&bodies[0]).unwrap();
    assert_eq!(sent["account"], account_key(&c.dir).unwrap().as_str());
    assert!(sent["revocations"].as_object().unwrap().len() == 2);
}

#[tokio::test]
async fn pushing_from_a_shared_colony_s_directory_fails_at_the_start() {
    let dir = scratch_dir("shared-no-push");
    init_shared(&dir).unwrap();
    let before = listing(&dir);
    // The URL is never dialed: the guard comes first.
    let e = crate::credentials::push::push("nats://127.0.0.1:1", &dir).await.unwrap_err();
    assert!(e.to_string().contains("shared cluster"), "{e:#}");
    assert_eq!(listing(&dir), before);
    remove_scratch(&dir);
}

#[test]
fn init_refuses_a_directory_holding_any_file_of_a_colony_s_keys() {
    for name in [ACCOUNT_SEED, STORE_SEED, OPERATOR_SEED, SYSTEM_SEED, SERVER_CONF] {
        for shared in [true, false] {
            let dir = scratch_dir("init-refused");
            std::fs::write(dir.join(name), "kept\n").unwrap();
            let e = if shared { init_shared(&dir) } else { init(&dir) }.unwrap_err();
            assert!(e.to_string().contains(name), "{name}: {e:#}");
            assert_eq!(listing(&dir), [name], "{name}: nothing else is written");
            assert_eq!(std::fs::read_to_string(dir.join(name)).unwrap(), "kept\n");
            remove_scratch(&dir);
        }
    }
    // A self-hosted directory takes no shared colony, and the other way round.
    let (hosted, shared) = (scratch_dir("init-hosted"), scratch_dir("init-shared"));
    init(&hosted).unwrap();
    init_shared(&shared).unwrap();
    assert!(init_shared(&hosted).is_err() && holds_operator(&hosted));
    assert!(init(&shared).is_err() && !holds_operator(&shared));
    for dir in [hosted, shared] {
        remove_scratch(&dir);
    }
}
