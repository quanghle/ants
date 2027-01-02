//! A leaf node's uplink credentials: the rights they carry, their size, and what clients on the leaf node reach
//! with them.

use ants_test_support::{NatsServer, free_port};

use super::*;

/// What `attempt` answers once it does, for up to a minute: the failure names the last error it gave, which a fault
/// that never ends shows as itself and not as a bare timeout.
async fn answered<T>(what: &str, mut attempt: impl AsyncFnMut() -> Result<T, String>) -> T {
    let start = tokio::time::Instant::now();
    loop {
        match attempt().await {
            Ok(value) => return value,
            Err(error) => {
                assert!(start.elapsed() < Duration::from_secs(60), "{what}: gave up after 60s, last: {error}");
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn leaf_with_jetstream(leaf_port: u16, team: &Path, m1: &Machine, domain: &JsDomain, leaf_creds: &Path) -> NatsServer {
    let (server_conf, listen) = (team.join(SERVER_CONF), format!("127.0.0.1:{}", free_port()));
    let system_creds = leaf_system_creds(leaf_creds);
    NatsServer::spawn_with(|dir| {
        let uplinks = [format!("nats-leaf://127.0.0.1:{leaf_port}")];
        let config = crate::node::leaf::Leaf {
            machine: m1,
            hub_domain: Some(domain),
            uplinks: &uplinks,
            creds: leaf_creds,
            system_creds: Some(&system_creds),
            shared: false,
            server_conf: &server_conf,
            ca_file: None,
            proxy: None,
            listen: &listen,
        };
        crate::node::leaf::write(&config, &dir.join("leaf.conf")).unwrap();
        "include \"leaf.conf\"\n".to_owned()
    })
    .unwrap()
}

async fn check_storage_watchers(watchers: &[&ants_daemon::monitoring::storage::Watcher]) {
    for _ in 0..3 {
        for watcher in watchers {
            watcher.check().await;
        }
    }
}

async fn storage_warning_retry(
    warnings: &mut async_nats::Subscriber,
    warning: &Envelope,
    hub: &jetstream::Context,
    watchers: &[(&UserId, &jetstream::Context)],
    raised_limit: u64,
) {
    // A concurrent checker can retry the pending notice under its own sender before the publisher has completed
    // the lock. NATS core delivers that retry as well; JetStream stores only its shared ID. Check the raw subscription
    // for distinct crossings while in flight, then start a fresh one to assert no raw repeats once all checks finish.
    let retry = |got: &async_nats::Message| {
        let repeat: Envelope = serde_json::from_slice(&got.payload).unwrap();
        assert_eq!(
            (repeat.id, repeat.thread_id.clone()),
            (warning.id, warning.thread_id.clone()),
            "a distinct warning at the raised limit"
        );
        repeat
    };
    while let Some(Some(got)) = futures::FutureExt::now_or_never(warnings.next()) {
        retry(&got);
    }
    // Reproduce that queued core copy deterministically, including a different sender: only JetStream deduplicates it.
    let mut repeat = warning.clone();
    let (ant, js) = watchers.iter().find(|(ant, _)| *ant != &warning.from).unwrap();
    repeat.from = (*ant).clone();
    repeat.escalation = Some(Box::new(ants_proto::Escalation::new(
        (*ant).clone(),
        repeat.thread_id.clone(),
        ants_proto::EscalationReason::Storage,
    )));
    let message = jetstream::message::PublishMessage::build()
        .payload(serde_json::to_vec(&repeat).unwrap().into())
        .message_id(repeat.id.to_string())
        .header("X-Ants-Test-Retry", "1");
    let replay = js.send_publish(repeat.subject(), message).await.unwrap().await.unwrap();
    timeout(WAIT, async {
        loop {
            let got = warnings.next().await.unwrap();
            let received = retry(&got);
            if got.headers.as_ref().and_then(|h| h.get("X-Ants-Test-Retry")).is_some_and(|v| v.as_str() == "1") {
                assert_eq!(&received.from, *ant, "the retry came from the other daemon");
                break;
            }
        }
    })
    .await
    .expect("the raw retry reaches the core subscription");
    let stream = hub.get_stream(STREAM).await.unwrap();
    let mut stored = Vec::new();
    for (ant, _) in watchers {
        match stream.get_last_raw_message_by_subject(&subject::inbox(&warning.to, ant)).await {
            Ok(msg) => {
                let notice: Envelope = serde_json::from_slice(&msg.payload).unwrap();
                if notice.text.contains(&ants_daemon::monitoring::storage::show_size(raised_limit)) {
                    assert_eq!(
                        (notice.id, notice.thread_id),
                        (warning.id, warning.thread_id.clone()),
                        "a distinct stored warning at the raised limit"
                    );
                    stored.push(msg.sequence);
                }
            }
            Err(e) if e.kind() == jetstream::stream::LastRawMessageErrorKind::NoMessageFound => {}
            Err(e) => panic!("reading the warning stored from {ant}: {e}"),
        }
    }
    assert_eq!(stored.len(), 1, "one stored warning across daemons at the raised limit: {stored:?}");
    assert_eq!(replay.sequence, stored[0], "the retry did not store another copy");
    assert!(replay.duplicate, "JetStream recognized the retry across senders");
    warnings.unsubscribe().await.unwrap();
    *warnings = hub.client().subscribe(subject::inbox_of(&warning.to)).await.unwrap();
    subscribed(hub, &warning.to).await;
}

fn storage_hub() -> Option<(NatsServer, u16)> {
    let leaf_port = free_port();
    let hub = NatsServer::spawn_with(|dir| {
        init(&dir.join("auth")).unwrap();
        format!(
            "jetstream {{ store_dir: {:?}, domain: hub }}\ninclude \"auth/{SERVER_CONF}\"\n\
             resolver {{ type: full, dir: {:?} }}\nleafnodes {{ listen: \"127.0.0.1:{leaf_port}\", no_advertise: true }}\n",
            dir.join("js"),
            dir.join("jwt"),
        )
    })?;
    Some((hub, leaf_port))
}

#[tokio::test]
async fn short_lived_retirement_credentials_remove_an_ant_through_the_enroll_approver_leaf() {
    use ants_daemon::teams;
    use ants_proto::{KEEPER_INBOX, TEAM_DIRECTORY_KEY, TEAMS_BUCKET};

    let leaf_port = free_port();
    let Some(hub) = crate::test_support::spawn_hub(leaf_port, "feature_flags { js_api_reply_v2: true }") else {
        return;
    };
    let team = hub.dir().join("auth");
    let domain: JsDomain = "hub".parse().unwrap();
    let (human, ant, stays) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let human_creds = team.join("human.creds");
    issue(&team, &human, Role::Human, Some(&domain), &human_creds).unwrap();
    let hub_js = connect_to(&hub.url, &human_creds, Some(&domain), &human).await;
    crate::test_support::put_team(&hub_js, "crew").await;
    let kv = teams::open(&hub_js, Some(&domain)).await.unwrap();
    let (mut directory, last) = teams::read_checked(&kv).await.unwrap();
    directory.add(&p("crew"), &ant).unwrap();
    directory.add(&p("crew"), &stays).unwrap();
    assert!(teams::write(&kv, &directory, last).await.unwrap());

    let machine: Machine = "approver".parse().unwrap();
    let leaf_creds = team.join("leaf-approver.creds");
    issue_leaf(&team, &machine, &[(human.clone(), Role::Human)], &[], EnrollApprover::With, Some(&domain), &leaf_creds)
        .unwrap();
    let leaf = leaf_with_jetstream(leaf_port, &team, &machine, &domain, &leaf_creds);
    let (_, js) = bus::connect(&leaf.url, Some(&human_creds), Some(&domain), &human, "leaf-ready").await.unwrap();
    let ready = async || {
        let kv = teams::open(&js, Some(&domain)).await.map_err(|e| e.to_string())?;
        teams::read_checked(&kv).await.map_err(|e| e.to_string())
    };
    assert_eq!(answered("leaf reaches the hub team directory", ready).await.0, directory);

    let short_lived = crate::teams::keeper(&leaf.url, Some(&domain), &team, Duration::from_secs(5)).await.unwrap();
    let leaf_kv = teams::open(&short_lived, Some(&domain)).await.unwrap();
    let read = tokio::time::timeout(Duration::from_secs(5), teams::read_checked(&leaf_kv)).await.unwrap().unwrap();
    assert_eq!(read.0, directory);
    let removed = crate::teams::drop_ant_or_say(&short_lived, Some(&domain), &ant).await;
    assert_eq!(removed, Some(format!("took {ant} off team crew")));
    let hub_read = teams::read_checked(&kv).await.unwrap();
    assert!(hub_read.0.holder(&ant).is_none());
    assert_eq!(hub_read.0.team(&p("crew")).unwrap().members, [stays]);
    assert!(crate::teams::drop_ant_or_say(&short_lived, Some(&domain), &ant).await.is_none());
    assert_eq!(teams::read_checked(&kv).await.unwrap().1, hub_read.1);

    let rights = allowed(&verified_body(&read_creds(&leaf_creds).unwrap().0).unwrap().1);
    assert!(rights.publish.contains(&format!("$JS.{domain}.API.{}", subject::kv(TEAMS_BUCKET, TEAM_DIRECTORY_KEY))));
    assert!(rights.subscribe.contains(&format!("{KEEPER_INBOX}.>")));
    assert!(!rights.subscribe.contains(&subject::ALL_TEAMADM_REQUESTS.to_owned()));
}

async fn storage_watcher(
    js: &jetstream::Context,
    domain: &JsDomain,
    ant: &UserId,
    human: &UserId,
    max: u64,
) -> ants_daemon::monitoring::storage::Watcher {
    use ants_daemon::monitoring::storage::{Settings, Watcher};
    Watcher {
        notes: bus::ensure_sessions(js, Some(domain), ant).await.unwrap(),
        js: js.clone(),
        hub_domain: Some(domain.clone()),
        ant: ant.clone(),
        human: human.clone(),
        settings: Settings { max_file_store: Some(max), ..Settings::default() },
        server: String::new(),
    }
}

#[tokio::test]
async fn the_forge_watches_only_revocations_and_publishes_events_through_its_leaf() {
    use ants_daemon::hub::{Finding, Object, Problem, apply};
    use ants_proto::{DEVICES_BUCKET, FORGE_INBOX, FORGE_REVOCATIONS, FORGE_STREAM, TASK_QUEUE_BUCKET};
    use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, pull};
    use futures::StreamExt;

    let leaf_port = ants_test_support::free_port();
    let Some(hub) = crate::test_support::spawn_hub(leaf_port, "") else { return };
    let team = hub.dir().join("auth");
    let domain: JsDomain = "hub".parse().unwrap();
    let human = ants_test_support::human();
    let h_creds = team.join("human.creds");
    issue(&team, &human, Role::Human, Some(&domain), &h_creds).unwrap();
    let h_js = connect_to(&hub.url, &h_creds, Some(&domain), &human).await;
    let devices = ants_daemon::hub::ensure_bucket(&h_js, ants_daemon::hub::Object::Devices).await.unwrap();
    apply(&h_js, &Finding { object: Object::ForgeStream, problem: Problem::Missing }).await.unwrap();
    h_js.create_stream(ants_daemon::hub::task_queue_config()).await.unwrap();
    let ant = p("dev-a");
    let ant_creds = team.join("dev-a.creds");
    issue(&team, &ant, Role::Ant, Some(&domain), &ant_creds).unwrap();
    let (_, key) = read_creds(&ant_creds).unwrap();

    let forge = p("anthub");
    let creds = team.join("anthub.creds");
    let rights = Permissions::for_forge().with_js_domain(Some(&domain));
    issue_with(&team, &forge, crate::credentials::issued::Kind::Forge, rights, &creds).unwrap();
    let finding = ants_daemon::secrets::creds::check(&creds).unwrap();
    assert_eq!(finding.kind, ants_daemon::secrets::creds::Kind::Forge);

    let machine: Machine = "forge".parse().unwrap();
    let uplink = team.join("leaf-forge.creds");
    let members = crate::node::members::Members { forge: true, ..Default::default() };
    issue_leaf_for(&team, &machine, &members, Some(&domain), &uplink).unwrap();
    assert_eq!(crate::node::members::issued(&team, &machine).unwrap(), Some(members));
    let account = load(&team.join(ACCOUNT_SEED)).unwrap().public_key();
    let leaf = NatsServer::spawn_with(|dir| {
        fs::copy(team.join(SERVER_CONF), dir.join(SERVER_CONF)).unwrap();
        format!(
            "include \"{SERVER_CONF}\"\nleafnodes {{ remotes: [{{ url: \"nats-leaf://127.0.0.1:{leaf_port}\"\n\
                account: {account}\ncredentials: {uplink:?} }}] }}\n"
        )
    })
    .unwrap();
    let client = async_nats::ConnectOptions::with_credentials_file(&creds)
        .await
        .unwrap()
        .custom_inbox_prefix(FORGE_INBOX)
        .connect(&leaf.url)
        .await
        .unwrap();
    let mut js = async_nats::jetstream::with_domain(client, domain.as_str());
    js.set_timeout(PATIENT);
    // The leaf node learns the hub's JetStream API through the uplink: it answers StreamNotFound until it has.
    let ack = answered("the leaf node's publish to the forge stream is acked", async || {
        let ack = js.publish("ants.forge.app.pull.1", b"{}".as_slice().into()).await.map_err(|e| e.to_string())?;
        ack.await.map_err(|e| e.to_string())
    })
    .await;
    assert_eq!(ack.stream, FORGE_STREAM);
    let stream_on_leaf = async |bucket: &str| {
        answered(&format!("the leaf node reaches the stream of {bucket}"), async || {
            js.get_stream_no_info(subject::kv_stream(bucket)).await.map_err(|e| e.to_string())
        })
        .await
    };
    let queue = stream_on_leaf(TASK_QUEUE_BUCKET).await;
    assert!(queue.info_with_subjects(subject::tasks_due(&ant)).await.unwrap().next().await.is_none());

    let stream = stream_on_leaf(DEVICES_BUCKET).await;
    let config = pull::Config {
        name: Some(FORGE_REVOCATIONS.to_owned()),
        filter_subject: subject::revoked_devices(),
        ack_policy: AckPolicy::None,
        deliver_policy: DeliverPolicy::LastPerSubject,
        ..Default::default()
    };
    let mut consumer = stream.create_consumer(config.clone()).await.unwrap();
    assert_eq!(consumer.info().await.unwrap().num_pending, 0);

    crate::credentials::revoke::revoke(&team, None, &[key.public_key()]).unwrap();
    crate::people::devices::record_revocations(&hub.url, Some(&domain), &team).await.unwrap();
    let mut batch = consumer.fetch().max_messages(1).expires(Duration::from_secs(2)).messages().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), batch.next()).await.unwrap().unwrap().unwrap();
    let record: ants_proto::DeviceRevocation = serde_json::from_slice(&message.payload).unwrap();
    assert_eq!(record.key, key.public_key());
    assert!(devices.get(ants_proto::revoked_device_key(&record.key)).await.unwrap().is_some());

    stream.delete_consumer(FORGE_REVOCATIONS).await.unwrap();
    for filter_subject in [String::new(), subject::kv_all(DEVICES_BUCKET)] {
        let unfiltered = pull::Config { filter_subject, ..config.clone() };
        assert!(denied(stream.create_consumer(unfiltered)).await, "forge read outside the revocations");
    }
}
use crate::test_support::uplink_for_most_ants;

#[test]
fn a_renewed_uplink_keeps_its_key_and_rights_and_a_revoked_one_is_not_renewed() {
    let dir = ants_test_support::scratch_dir("extend-leaf");
    let (team, out, m1) = (dir.join("auth"), dir.join("leaf-m1.creds"), "m1".parse::<Machine>().unwrap());
    init(&team).unwrap();
    issue_leaf(&team, &m1, &[(p("dev-a"), Role::Ant)], &[], EnrollApprover::Without, None, &out).unwrap();
    let (jwt, key) = read_creds(&out).unwrap();
    let renewed = extend_leaf(&team, &jwt, &m1, Permissions::for_leaf(&m1, [(&p("dev-c"), Role::Ant)])).unwrap();
    assert!(allows_all(&renewed, &jwt).unwrap() && !allows_all(&jwt, &renewed).unwrap());
    assert_eq!(check_leaf(&account_key(&team).unwrap(), &renewed, &m1).unwrap().sub, key.public_key());
    let none = || Permissions { publish: vec![], subscribe: vec![] };
    let ant = sign_user(&team, &p("leaf-m1"), Role::Ant, None, &KeyPair::new_user().public_key()).unwrap();
    assert!(extend_leaf(&team, &ant, &m1, none()).is_err(), "an ant named leaf-m1 is no leaf");
    revoke::revoke(&team, Some("leaf-m1"), &[]).unwrap();
    let err = extend_leaf(&team, &jwt, &m1, none()).unwrap_err().to_string();
    assert!(err.contains("revoked"), "{err}");
    std::fs::remove_dir_all(dir).unwrap();
}

/// An ant whose credentials make it a human's assistant takes the assistant's rights into a leaf node's uplink, issued
/// or renewed, and an ant's again once those credentials are revoked.
#[test]
fn a_leaf_uplink_carries_an_assistant_s_rights() {
    use ants_daemon::secrets::creds;
    let dir = ants_test_support::scratch_dir("leaf-assistant");
    let (team, out, m1) = (dir.join("auth"), dir.join("leaf-m1.creds"), "m1".parse::<Machine>().unwrap());
    init(&team).unwrap();
    let (alice, pa, dev_a) = (p("alice"), p("pa"), p("dev-a"));
    issue(&team, &alice, Role::Human, None, &dir.join("alice.creds")).unwrap();
    let new = Registered { assistant_of: Some(alice.clone()), ..Registered::default() };
    let rights = Permissions::for_assistant(&pa, &alice);
    Issue::new(&team, &pa, Kind::Assistant, rights).with(&new).into_file(&dir.join("pa.creds")).unwrap();
    issue_leaf(
        &team,
        &m1,
        &[(pa.clone(), Role::Ant), (dev_a.clone(), Role::Ant)],
        &[],
        EnrollApprover::Without,
        None,
        &out,
    )
    .unwrap();
    let sorted = |mut rights: Permissions| {
        for all in [&mut rights.publish, &mut rights.subscribe] {
            all.sort();
            all.dedup();
        }
        rights
    };
    let carried = |jwt: &str| sorted(allowed(&verified_body(jwt).unwrap().1));
    let as_assistant = [(&pa, LeafRole::AssistantOf(&alice)), (&dev_a, LeafRole::Ant)];
    let (jwt, _) = read_creds(&out).unwrap();
    assert_eq!(carried(&jwt), sorted(Permissions::for_leaf(&m1, as_assistant)));
    let marker = "$JS.API.DIRECT.GET.KV_ants_read.$KV.ants_read.alice.chan";
    assert!(carried(&jwt).publish.iter().any(|s| s == marker), "pa reads alice's read markers through the leaf");
    let finding = creds::Finding::from_jwt(&jwt).unwrap();
    let creds::Kind::Leaf { ants, humans, .. } = finding.kind else { panic!("{:?}", finding.kind) };
    assert_eq!((ants, humans), (vec![pa.clone(), dev_a.clone()], vec![]), "an assistant is an ant of the leaf");

    let renewed = renew(&team, &jwt, &KeyPair::new_user().public_key(), None).unwrap();
    assert_eq!(carried(&renewed.jwt), carried(&jwt));
    revoke::revoke(&team, Some("pa"), &[]).unwrap();
    let as_ant = renew(&team, &renewed.jwt, &KeyPair::new_user().public_key(), None).unwrap();
    assert_eq!(carried(&as_ant.jwt), sorted(Permissions::for_leaf(&m1, [(&pa, Role::Ant), (&dev_a, Role::Ant)])));
    std::fs::remove_dir_all(dir).unwrap();
}

/// A retired ant's rights leave the uplink, renewed for the same key, while those its other members, webhooks and
/// enrollment approver share with it stay.
#[test]
fn a_shrunk_uplink_drops_only_what_the_retired_ant_needed() {
    let dir = ants_test_support::scratch_dir("shrink-leaf");
    let (team, out, m1) = (dir.join("auth"), dir.join("leaf-m1.creds"), "m1".parse::<Machine>().unwrap());
    init(&team).unwrap();
    let hub: JsDomain = "hub".parse().unwrap();
    let hook = Permissions::for_webhook(&p("hook"), &[Destination::Ant(p("dev-a"))]);
    issue_with(&team, &p("hook"), Kind::Webhook, hook, &team.join("hook.creds")).unwrap();
    let on_m1 = members(&[p("dev-a")], &[p("alice")]);
    issue_leaf(&team, &m1, &on_m1, &[p("hook")], EnrollApprover::With, Some(&hub), &out).unwrap();
    let (jwt, key) = read_creds(&out).unwrap();
    let more = Permissions::for_leaf(&m1, [(&p("dev-c"), Role::Ant)]).with_uplink_js_domain(Some(&hub));
    let with_c = extend_leaf(&team, &jwt, &m1, more).unwrap();

    let without_c = shrink_leaf(&team, &with_c, &m1, &p("dev-c"), LeafRole::Ant).unwrap().unwrap();
    assert!(allows_all(&without_c, &jwt).unwrap() && allows_all(&jwt, &without_c).unwrap(), "as issued again");
    assert_eq!(check_leaf(&account_key(&team).unwrap(), &without_c, &m1).unwrap().sub, key.public_key());
    assert_eq!(shrink_leaf(&team, &without_c, &m1, &p("dev-c"), LeafRole::Ant).unwrap(), None, "nothing left");

    let without_a = shrink_leaf(&team, &jwt, &m1, &p("dev-a"), LeafRole::Ant).unwrap().unwrap();
    let finding = ants_daemon::secrets::creds::Finding::from_jwt(&without_a).unwrap();
    let ants_daemon::secrets::creds::Kind::Leaf { ants, humans, webhooks, enroll_approver, .. } = finding.kind else {
        panic!("{finding:?}")
    };
    assert!(ants.is_empty(), "{ants:?}");
    assert!(humans.contains(&p("alice")) && webhooks == [p("hook")] && enroll_approver, "{humans:?} {webhooks:?}");
    let (_, body) = verified_body(&without_a).unwrap();
    let publish = allowed(&body).publish;
    assert!(publish.iter().any(|s| s.starts_with("ants.inbox.dev-a.")), "the webhook's: {publish:?}");
    std::fs::remove_dir_all(dir).unwrap();
}

/// What lets the acks and flow control of a leaf node's ants cross its uplink, a subject without `*` each, stays with
/// whichever ant leaves it.
#[test]
fn a_shrunk_uplink_still_carries_the_acks_of_the_ants_left() {
    let dir = ants_test_support::scratch_dir("shrink-leaf-acks");
    let (team, out, m1) = (dir.join("auth"), dir.join("leaf-m1.creds"), "m1".parse::<Machine>().unwrap());
    init(&team).unwrap();
    for (ants, humans) in [(vec!["dev-a", "dev-b"], vec![]), (vec!["dev-a"], vec!["alice"])] {
        let on_m1 =
            members(&ants.iter().copied().map(p).collect::<Vec<_>>(), &humans.into_iter().map(p).collect::<Vec<_>>());
        issue_leaf(&team, &m1, &on_m1, &[], EnrollApprover::Without, None, &out).unwrap();
        let (jwt, _) = read_creds(&out).unwrap();
        for left in ants {
            let shrunk = shrink_leaf(&team, &jwt, &m1, &p(left), LeafRole::Ant).unwrap().unwrap();
            let publish = allowed(&verified_body(&shrunk).unwrap().1).publish;
            for import in ["$JS.ACK.", "$JS.FC."] {
                assert!(publish.iter().any(|s| s.starts_with(import) && !s.contains('*')), "{import} without {left}");
            }
        }
        std::fs::remove_file(&out).unwrap();
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn uplink_credentials_a_hub_would_refuse_are_neither_issued_nor_renewed() {
    let dir = ants_test_support::scratch_dir("uplink-size");
    let (team, out, m1) = (dir.join("auth"), dir.join("leaf-m1.creds"), "m1".parse::<Machine>().unwrap());
    init(&team).unwrap();
    let domain: JsDomain = "hub".parse().unwrap();
    let (ants, err) = uplink_for_most_ants(&team, &m1, Some(&domain), &out);
    eprintln!("{} ants fit the uplink of m1 (domain {domain})", ants.len());
    assert!(ants.len() >= 42, "only {} ants fit", ants.len());
    assert!(err.contains("max_control_line 65536") && err.contains("another leaf node"), "{err}");
    let (jwt, _) = read_creds(&out).unwrap();
    assert!(jwt.len() <= MAX_UPLINK_JWT, "the refused credentials are not written");
    // As long a name as that of the ant refused.
    let more = Permissions::for_leaf(&m1, [(&p("dev-xx"), Role::Ant)]).with_uplink_js_domain(Some(&domain));
    let err = extend_leaf(&team, &jwt, &m1, more).unwrap_err().to_string();
    assert!(err.contains("the uplink credentials of m1 would take"), "{err}");
    std::fs::remove_dir_all(dir).unwrap();
}

/// Each ant added behind a leaf node (`request_ant`, enrollment) grows its uplink JWT by the same amount, about
/// 5.5 KB for a six-character name, 5.9 KB with the hub's JetStream domain, whose plain JetStream API and KV forms it
/// leaves out: no permission is shared between two ants, and none is a pattern matching an ant not yet added.
#[test]
fn each_ant_added_grows_the_uplink_by_the_same_measure() {
    let dir = ants_test_support::scratch_dir("uplink-growth");
    let (team, out, m1) = (dir.join("auth"), dir.join("leaf-m1.creds"), "m1".parse::<Machine>().unwrap());
    init(&team).unwrap();
    let hub: JsDomain = "hub".parse().unwrap();
    for (domain, least, most) in [(None, 4_900, 5_500), (Some(&hub), 5_300, 6_000)] {
        issue_leaf(&team, &m1, &members(&[p("dev-00")], &[]), &[], EnrollApprover::Without, domain, &out).unwrap();
        let (mut jwt, _) = read_creds(&out).unwrap();
        let mut growth = Vec::new();
        for i in 1..=5 {
            let more =
                Permissions::for_leaf(&m1, [(&p(&format!("dev-{i:02}")), Role::Ant)]).with_uplink_js_domain(domain);
            let renewed = extend_leaf(&team, &jwt, &m1, more).unwrap();
            growth.push(renewed.len() - jwt.len());
            jwt = renewed;
        }
        if domain.is_some() {
            let publish = allowed(&verified_body(&jwt).unwrap().1).publish;
            let plain = publish.iter().find(|s| s.starts_with("$JS.API.") || s.starts_with("$KV."));
            assert_eq!(plain, None, "the hub denies the plain forms on a leaf connection of another domain");
        }
        let (min, max) = (*growth.iter().min().unwrap(), *growth.iter().max().unwrap());
        eprintln!("uplink of m1 (domain {domain:?}): {} bytes, each ant adds {growth:?}", jwt.len());
        assert!(max - min <= 4, "ants of names of one length grow it alike: {growth:?}");
        assert!((least..=most).contains(&max), "{max} bytes per ant, domain {domain:?}");
        let room = (MAX_UPLINK_JWT - jwt.len()) / max + 6;
        assert!(room >= if domain.is_some() { 42 } else { 46 }, "{room} ants fit");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// Each assistant added behind a leaf node grows its uplink JWT by the same amount, about 4 KB for six-character
/// names of it and its human, 4.5 KB with the hub's JetStream domain: less than an ant, as it holds none of an ant's
/// reader consumers. The first one adds about 3.1 KB more (3.4 KB with the domain), the human reads every assistant
/// shares, the tasks' and the ordered consumers' among them.
#[test]
fn each_assistant_added_grows_the_uplink_by_the_same_measure() {
    let dir = ants_test_support::scratch_dir("uplink-assistant-growth");
    let (team, out, m1) = (dir.join("auth"), dir.join("leaf-m1.creds"), "m1".parse::<Machine>().unwrap());
    init(&team).unwrap();
    let hub: JsDomain = "hub".parse().unwrap();
    for (domain, each, shared) in [(None, 3_600..=4_100, 2_700..=3_200), (Some(&hub), 4_000..=4_600, 2_900..=3_500)] {
        issue_leaf(&team, &m1, &members(&[p("dev-00")], &[]), &[], EnrollApprover::Without, domain, &out).unwrap();
        let (mut jwt, _) = read_creds(&out).unwrap();
        let mut growth = Vec::new();
        for i in 1..=5 {
            let (assistant, human) = (p(&format!("pa-{i:03}")), p(&format!("hu-{i:03}")));
            let more = Permissions::for_leaf(&m1, [(&assistant, LeafRole::AssistantOf(&human))]);
            let renewed = extend_leaf(&team, &jwt, &m1, more.with_uplink_js_domain(domain)).unwrap();
            growth.push(renewed.len() - jwt.len());
            jwt = renewed;
        }
        eprintln!("uplink of m1 (domain {domain:?}): {} bytes, each assistant adds {growth:?}", jwt.len());
        let (min, max) = (*growth[1..].iter().min().unwrap(), *growth[1..].iter().max().unwrap());
        assert!(max - min <= 4, "assistants of names of one length grow it alike: {growth:?}");
        assert!(each.contains(&max), "{max} bytes per assistant, domain {domain:?}");
        assert!(shared.contains(&(growth[0] - max)), "{} bytes more for the first, domain {domain:?}", growth[0]);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// The longest uplink credentials `ants-server auth leaf` issues, far over the hub's max_control_line, still connect.
#[tokio::test]
async fn the_longest_uplink_credentials_connect() {
    let leaf_port = free_port();
    let Some(hub) = Server::start_with(
        "domain: hub",
        &format!("leafnodes {{ listen: \"127.0.0.1:{leaf_port}\"\nno_advertise: true }}\n"),
    ) else {
        return;
    };
    let (domain, human, m1) = ("hub".parse::<JsDomain>().unwrap(), ants_test_support::human(), "m1".parse().unwrap());
    let team = hub.dir().join("auth");
    let (_h_client, mut h_js) =
        bus::connect(&hub.url, Some(&hub.creds_in(&human, Some(&domain))), Some(&domain), &human, "test")
            .await
            .unwrap();
    h_js.set_timeout(PATIENT);
    bus::ensure_stream(&h_js).await.unwrap();
    let leaf_creds = hub.dir().join("leaf-m1.creds");
    let (ants, _) = uplink_for_most_ants(&team, &m1, Some(&domain), &leaf_creds);
    assert!(read_creds(&leaf_creds).unwrap().0.len() > MAX_UPLINK_JWT - 9 * 1024);
    let account = load(&team.join(ACCOUNT_SEED)).unwrap().public_key();
    let leaf = NatsServer::spawn_with(|dir| {
        fs::copy(team.join(SERVER_CONF), dir.join(SERVER_CONF)).unwrap();
        format!(
            "include \"{SERVER_CONF}\"\nleafnodes {{ remotes: [{{ url: \"nats-leaf://127.0.0.1:{leaf_port}\"\n\
                 account: {account}\ncredentials: {leaf_creds:?} }}] }}\n"
        )
    })
    .unwrap();
    let last = ants.last().unwrap();
    let js = connect_to(&leaf.url, &hub.creds_in(last, Some(&domain)), Some(&domain), last).await;
    ants_test_support::eventually("the last ant on the leaf reaches the hub stream", async || {
        bus::open_stream(&js, last).await.is_ok()
    })
    .await;
}

/// A hub with a JetStream domain, and a leaf node without JetStream whose uplink uses `ants-server auth leaf` credentials
/// for dev-a and the webhook github: dev-a reaches the hub's stream through the domain, and github delivers there
/// (to dev-b, elsewhere); dev-b and the webhook alerts, also valid on the leaf, get nothing across.
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "a hub and its leaf node set up, then each client checked across")]
async fn clients_on_a_leaf_node_reach_the_hub_stream_through_its_domain() {
    let leaf_port = free_port();
    let Some(hub) = Server::start_with(
        "domain: hub",
        &format!("leafnodes {{ listen: \"127.0.0.1:{leaf_port}\"\nno_advertise: true }}\n"),
    ) else {
        return;
    };
    let domain: JsDomain = "hub".parse().unwrap();
    let (human, dev_a, dev_b) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let team = hub.dir().join("auth");

    let (h_client, mut h_js) =
        bus::connect(&hub.url, Some(&hub.creds_in(&human, Some(&domain))), Some(&domain), &human, "test")
            .await
            .unwrap();
    h_js.set_timeout(PATIENT);
    bus::ensure_stream(&h_js).await.unwrap();
    bus::init_own_buckets(&h_js).await.unwrap();
    crate::test_support::webhook::ensure_bucket(&h_js).await.unwrap();

    let (github, alerts) = (p("github"), p("alerts"));
    for hook in [&github, &alerts] {
        let permissions = Permissions::for_webhook(hook, &[Destination::Ant(dev_b.clone())]);
        issue_with(
            &team,
            hook,
            crate::credentials::issued::Kind::Webhook,
            permissions.with_js_domain(Some(&domain)),
            &team.join(format!("{hook}.creds")),
        )
        .unwrap();
    }
    let leaf_creds = hub.dir().join("leaf-m1.creds");
    let m1: Machine = "m1".parse().unwrap();
    let on_m1 = members(std::slice::from_ref(&dev_a), &[]);
    let missing =
        issue_leaf(&team, &m1, &on_m1, &[p("ci")], EnrollApprover::Without, Some(&domain), &leaf_creds).unwrap_err();
    assert!(format!("{missing:#}").contains("ants-server auth user ci --webhook"), "{missing:#}");
    issue(&team, &p("dev-c"), Role::Ant, Some(&domain), &team.join("dev-c.creds")).unwrap();
    let ant =
        issue_leaf(&team, &m1, &on_m1, &[p("dev-c")], EnrollApprover::Without, Some(&domain), &leaf_creds).unwrap_err();
    assert!(format!("{ant:#}").contains("no webhook's"), "{ant:#}");
    issue_leaf(&team, &m1, &[], std::slice::from_ref(&github), EnrollApprover::Without, None, &leaf_creds).unwrap();
    issue_leaf(&team, &m1, &on_m1, std::slice::from_ref(&github), EnrollApprover::Without, Some(&domain), &leaf_creds)
        .unwrap();
    assert!(
        async_nats::ConnectOptions::with_credentials_file(&leaf_creds).await.unwrap().connect(&hub.url).await.is_err(),
        "leaf credentials do not work for clients"
    );
    let account = load(&team.join(ACCOUNT_SEED)).unwrap().public_key();
    let leaf = NatsServer::spawn_with(|dir| {
        fs::copy(team.join(SERVER_CONF), dir.join(SERVER_CONF)).unwrap();
        format!(
            "include \"{SERVER_CONF}\"\nleafnodes {{ remotes: [{{ url: \"nats-leaf://127.0.0.1:{leaf_port}\"\n\
                 account: {account}\ncredentials: {leaf_creds:?} }}] }}\n"
        )
    })
    .unwrap();

    // Without the domain the JetStream API stays on the leaf, which has none.
    let a_plain = connect_to(&leaf.url, &hub.creds(&dev_a), None, &dev_a).await;
    let a_js = connect_to(&leaf.url, &hub.creds_in(&dev_a, Some(&domain)), Some(&domain), &dev_a).await;
    let mut stream = None;
    ants_test_support::eventually("dev-a on the leaf reaches the hub stream", async || {
        stream = bus::open_stream(&a_js, &dev_a).await.ok();
        stream.is_some()
    })
    .await;
    let stream = stream.unwrap();
    assert!(denied(bus::open_stream(&a_plain, &dev_a)).await, "no JetStream without the domain");
    let usages = ants_daemon::monitoring::storage::measure(&a_js, Some(&domain), &Default::default()).await.unwrap();
    assert!(usages.iter().all(|u| !u.leaf && u.domain.as_deref() == Some("hub")), "{usages:?}");

    // github, as `ants-server webhook serve` on the leaf, keeps its events in the bucket and delivers to dev-b's inbox.
    let hook_js = connect_to(&leaf.url, &team.join("github.creds"), Some(&domain), &github).await;
    let seen = DirectKv::new(&hook_js, Some(&domain), ants_proto::WEBHOOKS_BUCKET).await.unwrap();
    ants_test_support::eventually("github on the leaf reaches the hub's webhooks bucket", async || {
        seen.exists(&github).await.unwrap_or(false)
    })
    .await;
    assert!(seen.create(ants_proto::webhook_seen_key(&github, "e1"), "{}").await.unwrap());
    let event = Envelope::new(github.clone(), dev_b.clone(), "build red").from_webhook();
    let stored = hook_js.publish(event.subject(), serde_json::to_vec(&event).unwrap().into()).await.unwrap();
    let stored = stored.await.unwrap().sequence;
    let on_hub = h_js.get_stream(STREAM).await.unwrap().get_raw_message(stored).await.unwrap();
    assert_eq!(serde_json::from_slice::<Envelope>(&on_hub.payload).unwrap(), event);
    let alerts_js = connect_to(&leaf.url, &team.join("alerts.creds"), Some(&domain), &alerts).await;
    let alerts_seen = DirectKv::new(&alerts_js, Some(&domain), ants_proto::WEBHOOKS_BUCKET).await.unwrap();
    let exists = timeout(DENIAL, alerts_seen.exists(&alerts)).await;
    assert!(!matches!(exists, Ok(Ok(true))), "alerts is not on the uplink");

    // dev-a serves its inbox from the leaf, keeps its session, and replies.
    let mut human_inbox = h_client.subscribe(subject::inbox_of(&human)).await.unwrap();
    h_client.flush().await.unwrap();
    let ask = Envelope::new(human.clone(), dev_a.clone(), "hi");
    bus::publish(&h_js, &ask).await.unwrap();
    let mut inbox = bus::inbox_consumer(&stream, &dev_a, WAIT, 5, 2).await.unwrap();
    let msg = timeout(WAIT, inbox.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(serde_json::from_slice::<Envelope>(&msg.payload).unwrap(), ask);
    let sessions = bus::ensure_sessions(&a_js, Some(&domain), &dev_a).await.unwrap();
    let key = session_key(&dev_a, &ask.thread_id);
    sessions.put(&key, "s1").await.unwrap();
    assert_eq!(sessions.get(&key).await.unwrap().as_deref(), Some(&b"s1"[..]));
    let attempts = bus::ensure_attempts(&a_js, Some(&domain), &dev_a).await.unwrap();
    let marker = attempt_key(&dev_a, ants_proto::LogSeq::of_stream(msg.info().unwrap().stream_sequence));
    attempts.put(&marker, "started").await.unwrap();
    assert!(attempts.get(&marker).await.unwrap().is_some());
    attempts.delete(&marker).await.unwrap();
    let reply = ask.reply(dev_a.clone(), "hello", Role::Human).unwrap();
    bus::publish(&a_js, &reply).await.unwrap();
    msg.double_ack().await.unwrap();
    let got = timeout(WAIT, human_inbox.next()).await.unwrap().unwrap();
    assert_eq!(serde_json::from_slice::<Envelope>(&got.payload).unwrap(), reply);
    // And reads the decision stored on one of its approval requests.
    let decision = subject::approval_decision(&dev_a, &ants_proto::Uuid::now_v7());
    h_js.publish(decision.clone(), "allow".into()).await.unwrap().await.unwrap();
    assert_eq!(&stream.direct_get_last_for_subject(decision).await.unwrap().payload[..], b"allow");

    // The uplink carries only what dev-a may do: the leaf accepts dev-b, but nothing of dev-b crosses either way.
    let b_js = connect_to(&leaf.url, &hub.creds_in(&dev_b, Some(&domain)), Some(&domain), &dev_b).await;
    assert!(denied(bus::open_stream(&b_js, &dev_b)).await, "dev-b's JetStream requests stay on the leaf");
    let (a_client, b_client) = (a_js.client(), b_js.client());
    let mut a_live = a_client.subscribe(subject::inbox_of(&dev_a)).await.unwrap();
    let mut b_live = b_client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
    let mut statuses = h_client.subscribe("ants.status.>").await.unwrap();
    // dev-a's round trip goes up the uplink behind its subscription and comes back behind the human's, so the hub and
    // the leaf know both before anyone publishes; dev-b's, which is to stay on the leaf, would have crossed ahead of
    // dev-a's, on the same connection, were it to cross.
    b_client.flush().await.unwrap();
    subscribed(&h_js, &human).await;
    subscribed(&a_js, &dev_a).await;
    let thread = &ask.thread_id;
    b_client.publish(subject::status(&dev_b, thread), "b".into()).await.unwrap();
    b_client.flush().await.unwrap();
    a_client.publish(subject::status(&dev_a, thread), "a".into()).await.unwrap();
    let got = timeout(WAIT, statuses.next()).await.unwrap().unwrap();
    assert_eq!(got.subject.as_str(), subject::status(&dev_a, thread), "dev-b's status stays on the leaf");
    h_client.publish(subject::inbox(&dev_b, &human), "to b".into()).await.unwrap();
    h_client.publish(subject::inbox(&dev_a, &human), "to a".into()).await.unwrap();
    h_client.flush().await.unwrap();
    assert_eq!(&timeout(WAIT, a_live.next()).await.unwrap().unwrap().payload[..], b"to a");
    // What crossed for dev-b would have come ahead of "to a" on the uplink; the round trip of dev-b's own connection
    // drains whatever the leaf queued for it behind that.
    b_client.flush().await.unwrap();
    assert!(futures::FutureExt::now_or_never(b_live.next()).is_none(), "nothing for dev-b crosses");
}

/// The shared warning lock is read and written across an uplink, even once the hub takes an account update.
#[tokio::test]
async fn storage_warning_locks_cross_a_leaf_uplink_after_an_account_update() {
    use ants_daemon::monitoring::storage::{self, Settings};

    let Some((hub, leaf_port)) = storage_hub() else { return };
    let (domain, m1) = ("hub".parse::<JsDomain>().unwrap(), "m1".parse::<Machine>().unwrap());
    let (human, dev_a, dev_b) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let team = hub.dir().join("auth");
    let creds = |user: &UserId| {
        let out = hub.dir().join(format!("{user}.creds"));
        let role = if user == &human { Role::Human } else { Role::Ant };
        issue(&team, user, role, Some(&domain), &out).unwrap();
        out
    };
    let h = creds(&human);
    let (h_client, h_js) = bus::connect(&hub.url, Some(&h), Some(&domain), &human, "test").await.unwrap();
    bus::ensure_stream(&h_js).await.unwrap();
    bus::init_own_buckets(&h_js).await.unwrap();
    let data = h_js.publish(subject::inbox(&dev_a, &human), vec![b'x'; 4096].into()).await.unwrap().await.unwrap();
    let used = storage::measure(&h_js, Some(&domain), &Settings::default()).await.unwrap()[0].used;
    let leaf_creds = hub.dir().join("leaf-m1.creds");
    let on_m1 = members(std::slice::from_ref(&dev_b), &[]);
    issue_leaf(&team, &m1, &on_m1, &[], EnrollApprover::Without, Some(&domain), &leaf_creds).unwrap();
    let leaf = leaf_with_jetstream(leaf_port, &team, &m1, &domain, &leaf_creds);
    let a_js = connect_to(&hub.url, &creds(&dev_a), Some(&domain), &dev_a).await;
    let b_js = connect_to(&leaf.url, &creds(&dev_b), Some(&domain), &dev_b).await;
    let watcher =
        async |js: &jetstream::Context, ant: &UserId, max: u64| storage_watcher(js, &domain, ant, &human, max).await;
    let mut b = None;
    ants_test_support::eventually("dev-b reaches the sessions bucket on the hub", async || {
        b = bus::ensure_sessions(&b_js, Some(&domain), &dev_b).await.ok();
        b.is_some()
    })
    .await;
    let a = watcher(&a_js, &dev_a, used + used / 10).await;
    let b = watcher(&b_js, &dev_b, used + used / 10).await;
    let note = ants_proto::storage_warning_key(Some(domain.as_str()), "file");
    let mut warnings = h_client.subscribe(subject::inbox_of(&human)).await.unwrap();
    subscribed(&h_js, &human).await;

    // An account update withdraws the hub's interest, then sends it again through the leaf's permissions.
    creds(&p("carol"));
    crate::credentials::revoke::revoke(&team, Some("carol"), &[]).unwrap();
    crate::credentials::push::push(&hub.url, &team).await.unwrap();
    let probe = ants_proto::storage_warning_key(Some(domain.as_str()), "memory");
    let probe_value = answered("the leaf writes a warning key after an account update", async || {
        b.notes.create(&probe, "probe").await.map_err(|e| e.to_string())
    })
    .await;
    assert!(probe_value, "the leaf writes a warning key after an update");
    b.notes.delete(&probe).await.unwrap();

    b.check().await;
    assert!(b.notes.get(&note).await.unwrap().is_some(), "the leaf stores the shared warning lock");
    assert!(a.notes.get(&note).await.unwrap().is_some(), "the hub reads the leaf's warning lock");
    let got = timeout(WAIT, warnings.next()).await.unwrap().unwrap();
    let warning: Envelope = serde_json::from_slice(&got.payload).unwrap();
    assert_eq!(warning.escalation.map(|e| e.reason), Some(ants_proto::EscalationReason::Storage));
    assert!(warning.text.contains("domain hub"), "{}", warning.text);
    // A daemon with a different fallback limit cannot reset the crossing another daemon observed.
    watcher(&b_js, &dev_b, used * 100).await.check().await;
    assert!(a.notes.get(&note).await.unwrap().is_some(), "another daemon's limit cannot reset the shared lock");
    check_storage_watchers(&[&a, &b]).await;
    assert!(timeout(Duration::from_millis(300), warnings.next()).await.is_err(), "only one warning across daemons");

    // Raising the limits does not itself warn, nor does a daemon still configured with the old limit repeat it.
    let base = storage::measure(&h_js, Some(&domain), &Settings::default()).await.unwrap()[0].used;
    let raised_limit = base * 3 / 2;
    let a_raised = watcher(&a_js, &dev_a, raised_limit).await;
    let b_raised = watcher(&b_js, &dev_b, raised_limit).await;
    check_storage_watchers(&[&a_raised, &b_raised, &a, &b]).await;
    assert!(timeout(Duration::from_millis(300), warnings.next()).await.is_err(), "raising the limit is not a crossing");
    let stored = a.notes.get(&note).await.unwrap().unwrap();
    let stored: serde_json::Value = serde_json::from_slice(&stored).unwrap();
    assert_eq!(stored["limit"], used + used / 10, "the old limit still holds while under the raised threshold");

    let growth = h_js
        .publish(subject::inbox(&dev_a, &human), vec![b'x'; (raised_limit / 4) as usize].into())
        .await
        .unwrap()
        .await
        .unwrap();
    let grown = storage::measure(&h_js, Some(&domain), &Settings::default()).await.unwrap()[0].used;
    assert!(grown >= raised_limit * 80 / 100, "the new limit is crossed");
    tokio::join!(a_raised.check(), b_raised.check());
    let got = timeout(WAIT, warnings.next()).await.expect("one warning at the raised limit").unwrap();
    let warning: Envelope = serde_json::from_slice(&got.payload).unwrap();
    assert_eq!(warning.escalation.as_ref().map(|e| e.reason), Some(ants_proto::EscalationReason::Storage));
    assert!(warning.text.contains(&storage::show_size(raised_limit)), "{}", warning.text);
    check_storage_watchers(&[&a, &b, &a_raised, &b_raised]).await;
    storage_warning_retry(&mut warnings, &warning, &h_js, &[(&dev_a, &a_js), (&dev_b, &b_js)], raised_limit).await;
    assert!(timeout(Duration::from_millis(300), warnings.next()).await.is_err(), "no repeats at the raised limit");
    let stored = b.notes.get(&note).await.unwrap().unwrap();
    let stored: serde_json::Value = serde_json::from_slice(&stored).unwrap();
    assert_eq!(stored["limit"], raised_limit);
    assert_eq!(stored["warn_percent"], 80);
    h_js.get_stream(STREAM).await.unwrap().delete_message(growth.sequence).await.unwrap();

    h_js.get_stream(STREAM).await.unwrap().delete_message(data.sequence).await.unwrap();
    a.check().await;
    assert!(b.notes.get(&note).await.unwrap().is_none());
    h_js.publish(subject::inbox(&dev_a, &human), vec![b'x'; 4096].into()).await.unwrap().await.unwrap();
    b.check().await;
    let got = timeout(WAIT, warnings.next()).await.unwrap().unwrap();
    let warning: Envelope = serde_json::from_slice(&got.payload).unwrap();
    assert_eq!(warning.escalation.map(|e| e.reason), Some(ants_proto::EscalationReason::Storage));
    a.check().await;
    b.check().await;
    assert!(timeout(Duration::from_millis(300), warnings.next()).await.is_err(), "only one warning on recrossing");
}

/// A human whose CLI goes through a leaf node decides approval requests, the signer's included, on which nothing on
/// the leaf subscribes: the hub's stream stores the decision, also once the hub took an update of the bus's account,
/// as a revocation pushes.
#[tokio::test]
async fn a_human_behind_a_leaf_node_stores_decisions_on_approval_requests() {
    let leaf_port = free_port();
    let Some(hub) = NatsServer::spawn_with(|dir| {
        init(&dir.join("auth")).unwrap();
        format!(
            "jetstream {{ store_dir: {:?}, domain: hub }}\ninclude \"auth/{SERVER_CONF}\"\n\
             resolver {{ type: full, dir: {:?} }}\nleafnodes {{ listen: \"127.0.0.1:{leaf_port}\", no_advertise: true }}\n",
            dir.join("js"),
            dir.join("jwt"),
        )
    }) else {
        return;
    };
    let (domain, alice, bob, m1) =
        ("hub".parse::<JsDomain>().unwrap(), p("alice"), p("bob"), "m1".parse::<Machine>().unwrap());
    let team = hub.dir().join("auth");
    let creds = |user: &UserId| {
        let out = hub.dir().join(format!("{user}.creds"));
        issue(&team, user, Role::Human, Some(&domain), &out).unwrap();
        out
    };
    let h_js = connect_to(&hub.url, &creds(&bob), Some(&domain), &bob).await;
    bus::ensure_stream(&h_js).await.unwrap();
    let leaf_creds = hub.dir().join("leaf-m1.creds");
    let on_m1 = members(&[], std::slice::from_ref(&alice));
    issue_leaf(&team, &m1, &on_m1, &[], EnrollApprover::Without, Some(&domain), &leaf_creds).unwrap();
    let (server_conf, listen) = (team.join(SERVER_CONF), format!("127.0.0.1:{}", free_port()));
    let system_creds = leaf_system_creds(&leaf_creds);
    let leaf = NatsServer::spawn_with(|dir| {
        let uplinks = [format!("nats-leaf://127.0.0.1:{leaf_port}")];
        let config = crate::node::leaf::Leaf {
            machine: &m1,
            hub_domain: Some(&domain),
            uplinks: &uplinks,
            creds: &leaf_creds,
            system_creds: Some(&system_creds),
            shared: false,
            server_conf: &server_conf,
            ca_file: None,
            proxy: None,
            listen: &listen,
        };
        crate::node::leaf::write(&config, &dir.join("leaf.conf")).unwrap();
        "include \"leaf.conf\"\n".to_owned()
    })
    .unwrap();
    let js = connect_to(&leaf.url, &creds(&alice), Some(&domain), &alice).await;
    crate::test_support::eventually("alice on the leaf reaches the hub stream", async || {
        bus::open_stream(&js, &alice).await.is_ok()
    })
    .await;
    let stream = h_js.get_stream(STREAM).await.unwrap();
    let decide = async |asker: &UserId, when: &str| {
        let decision = subject::approval_decision(asker, &ants_proto::Uuid::now_v7());
        let stored = js.publish(decision.clone(), "deny".into()).await.unwrap().await;
        assert!(stored.is_ok(), "{when}, the hub's stream stores alice's decision on {decision}: {stored:?}");
        assert_eq!(&stream.get_last_raw_message_by_subject(&decision).await.unwrap().payload[..], b"deny");
    };
    decide(&UserId::signer(), "at first").await;
    creds(&p("carol"));
    crate::credentials::revoke::revoke(&team, Some("carol"), &[]).unwrap();
    crate::credentials::push::push(&hub.url, &team).await.unwrap();
    // The hub withdraws the interest and sends it again, once the uplink allows it.
    let probe = subject::approval_decision(&UserId::signer(), &ants_proto::Uuid::now_v7());
    ants_test_support::eventually("the interest crosses the uplink again", async || {
        js.publish(probe.clone(), "deny".into()).await.unwrap().await.is_ok()
    })
    .await;
    for asker in [UserId::signer(), p("dev-a")] {
        decide(&asker, "after an update of the account").await;
    }
}
