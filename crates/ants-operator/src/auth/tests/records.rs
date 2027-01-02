//! What ants and humans record in the bus's buckets: colony entries, storage warnings, escalation chains,
//! links, attachments, reactions, saved trails and trail runs.

use super::*;

#[tokio::test]
async fn ants_write_their_own_colony_entry_and_everyone_reads_the_colony() {
    let Some(server) = Server::start() else { return };
    let (human, dev_a) = (ants_test_support::human(), p("dev-a"));
    let ttl = ants_proto::COLONY_TTL;

    let (_a, a_js) = server.connect(&dev_a).await;
    assert!(denied(bus::ensure_colony(&a_js, ttl)).await, "only the human creates the bucket");
    let (_h, h_js) = server.connect(&human).await;
    let h_kv = bus::ensure_colony(&h_js, ttl).await.unwrap();

    let a_kv = bus::ensure_colony(&a_js, ttl).await.unwrap();
    let entry = ColonyEntry { capabilities: vec!["rust".to_owned()], ..ants_test_support::colony_entry("dev-a", "m1") };
    let registration = Registration::start(a_kv.clone(), entry.clone(), ants_proto::COLONY_HEARTBEAT).await.unwrap();
    assert!(denied(a_kv.put("dev-b", "spoof".into())).await, "dev-a cannot list dev-b");
    // Ants read the colony, to route requests by capability.
    let (_b, b_js) = server.connect(&p("dev-b")).await;
    let b_kv = bus::ensure_colony(&b_js, ttl).await.unwrap();
    // dev-b may write its own key only, and an entry there naming dev-a is skipped.
    let forged = ColonyEntry { capabilities: vec!["deploy".to_owned()], ..entry.clone() };
    b_kv.put("dev-b", serde_json::to_vec(&forged).unwrap().into()).await.unwrap();
    for kv in [&b_kv, &h_kv] {
        assert_eq!(ants_daemon::colony::list_entries(kv).await.unwrap(), std::slice::from_ref(&entry));
    }
    b_kv.delete("dev-b").await.unwrap();

    let listed: ColonyEntry = serde_json::from_slice(&h_kv.get("dev-a").await.unwrap().unwrap()).unwrap();
    assert_eq!(listed, entry);
    let keys: Vec<String> = h_kv.keys().await.unwrap().try_collect().await.unwrap();
    assert_eq!(keys, ["dev-a"]);
    let mut watch = h_kv.watch_with_history(">").await.unwrap();
    let seen = timeout(WAIT, watch.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(seen.key, "dev-a");
    assert!(denied(h_kv.put("dev-a", "spoof".into())).await, "the human does not write the colony");

    registration.deregister().await;
    assert!(h_kv.get("dev-a").await.unwrap().is_none());
}

#[tokio::test]
async fn the_colony_keys_consumer_info_is_readable_by_every_user_and_no_other_stream() {
    use async_nats::jetstream::consumer::{DeliverPolicy, push};

    let Some(server) = Server::start() else { return };
    let (human, ant) = (ants_test_support::human(), p("dev-a"));
    let (_, h_js) = server.connect(&human).await;
    bus::ensure_colony(&h_js, ants_proto::COLONY_TTL).await.unwrap();
    let entry = ants_test_support::colony_entry("dev-a", "m1");
    let (_, a_js) = server.connect(&ant).await;
    let a_kv = bus::ensure_colony(&a_js, ants_proto::COLONY_TTL).await.unwrap();
    a_kv.put("dev-a", serde_json::to_vec(&entry).unwrap().into()).await.unwrap();

    for user in [&human, &ant] {
        let (client, js) = server.connect(user).await;
        let kv = bus::ensure_colony(&js, ants_proto::COLONY_TTL).await.unwrap();
        let stream = js.get_stream_no_info(subject::kv_stream(ants_proto::COLONY_BUCKET)).await.unwrap();
        let deliver = client.new_inbox();
        let _subscription = client.subscribe(deliver.clone()).await.unwrap();
        let consumer = stream
            .create_consumer(push::OrderedConfig {
                deliver_subject: deliver,
                filter_subject: subject::kv_all(ants_proto::COLONY_BUCKET),
                headers_only: true,
                deliver_policy: DeliverPolicy::LastPerSubject,
                ..Default::default()
            })
            .await
            .unwrap();
        let name = &consumer.cached_info().name;
        let info = timeout(WAIT, consumer.get_info()).await.expect("consumer info denied").unwrap();
        assert_eq!(&info.name, name, "the ordered consumer's name is server-generated");
        assert_eq!(info.config.filter_subject, subject::kv_all(ants_proto::COLONY_BUCKET));
        assert!(matches!(
            timeout(WAIT, stream.consumer_info("missing")).await.unwrap().unwrap_err().kind(),
            async_nats::jetstream::context::ConsumerInfoErrorKind::NotFound
        ));
        let keys = kv.keys().await.unwrap().try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(keys, ["dev-a"]);
    }
}

#[tokio::test]
async fn ants_warn_a_human_once_per_crossing_of_a_storage_limit() {
    use ants_daemon::monitoring::storage::{self, Settings, Watcher};
    let Some(server) = Server::start() else { return };
    let (human, dev_a, dev_b) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let (h_client, h_js) = server.connect(&human).await;
    bus::ensure_stream(&h_js).await.unwrap();
    bus::init_own_buckets(&h_js).await.unwrap();
    let data = h_js.publish(subject::inbox(&dev_a, &human), vec![b'x'; 4096].into()).await.unwrap().await.unwrap();
    let used = storage::measure(&h_js, None, &Settings::default()).await.unwrap()[0].used;
    let watcher = async |ant: &UserId, max_file_store: u64| {
        let (_, js) = server.connect(ant).await;
        Watcher {
            notes: bus::ensure_sessions(&js, None, ant).await.unwrap(),
            js,
            hub_domain: None,
            ant: ant.clone(),
            human: human.clone(),
            settings: Settings { max_file_store: Some(max_file_store), ..Settings::default() },
            server: String::new(),
        }
    };
    let (a, b) = (watcher(&dev_a, used + used / 10).await, watcher(&dev_b, used + used / 10).await);
    let mut warnings = h_client.subscribe(subject::inbox_of(&human)).await.unwrap();
    subscribed(&h_js, &human).await;
    let note = ants_proto::storage_warning_key(None, "file");

    tokio::join!(a.check(), b.check());
    a.check().await;
    b.check().await;
    let got = timeout(WAIT, warnings.next()).await.unwrap().unwrap();
    let warning: Envelope = serde_json::from_slice(&got.payload).unwrap();
    assert_eq!(warning.escalation.map(|e| e.reason), Some(ants_proto::EscalationReason::Storage));
    assert!(warning.text.contains("JetStream file store of the hub") && warning.text.contains("Using most: "));
    for _ in 0..3 {
        a.check().await;
        b.check().await;
    }
    assert!(timeout(Duration::from_millis(300), warnings.next()).await.is_err(), "one warning per crossing");
    let stored = a.notes.get(&note).await.unwrap().unwrap();
    let stored: serde_json::Value = serde_json::from_slice(&stored).unwrap();
    assert_eq!(stored["limit"], used + used / 10);
    assert_eq!(stored["warn_percent"], 80);

    // Well under the share the note goes, and the next crossing warns again.
    h_js.get_stream(STREAM).await.unwrap().delete_message(data.sequence).await.unwrap();
    a.check().await;
    assert!(a.notes.get(&note).await.unwrap().is_none());
    h_js.publish(subject::inbox(&dev_a, &human), vec![b'x'; 4096].into()).await.unwrap().await.unwrap();
    b.check().await;
    let got = timeout(WAIT, warnings.next()).await.unwrap().unwrap();
    let warning: Envelope = serde_json::from_slice(&got.payload).unwrap();
    assert_eq!(warning.escalation.map(|e| e.reason), Some(ants_proto::EscalationReason::Storage));
    a.check().await;
    b.check().await;
    assert!(timeout(Duration::from_millis(300), warnings.next()).await.is_err(), "only once on the next crossing");

    a.notes.put(&note, b"not-json".to_vec()).await.unwrap();
    b.check().await;
    assert!(
        timeout(Duration::from_millis(300), warnings.next()).await.is_err(),
        "an unreadable legacy lock still suppresses"
    );
    watcher(&dev_a, used * 100).await.check().await;
    assert!(a.notes.get(&note).await.unwrap().is_none(), "an unreadable lock can reset at the reading daemon's share");
    b.check().await;
    timeout(WAIT, warnings.next()).await.expect("a crossing after an unreadable legacy lock");
}

#[tokio::test]
async fn a_failed_storage_warning_retries_with_the_same_ids_and_a_lost_ack_stores_no_repeat() {
    use ants_daemon::monitoring::storage::{self, Settings, Watcher};
    let Some(server) = Server::start() else { return };
    let (human, dev_a, dev_b) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let (h_client, h_js) = server.connect(&human).await;
    let stream = bus::ensure_stream(&h_js).await.unwrap();
    bus::init_own_buckets(&h_js).await.unwrap();
    let data = h_js.publish(subject::inbox(&dev_a, &human), vec![b'x'; 4096].into()).await.unwrap().await.unwrap();
    let used = storage::measure(&h_js, None, &Settings::default()).await.unwrap()[0].used;
    let watcher = async |ant: &UserId| {
        let (_, mut js) = server.connect(ant).await;
        js.set_timeout(WAIT);
        Watcher {
            notes: bus::ensure_sessions(&js, None, ant).await.unwrap(),
            js,
            hub_domain: None,
            ant: ant.clone(),
            human: human.clone(),
            settings: Settings { max_file_store: Some(used + used / 10), ..Settings::default() },
            server: String::new(),
        }
    };
    let (a, b) = (watcher(&dev_a).await, watcher(&dev_b).await);
    let note = ants_proto::storage_warning_key(None, "file");
    let mut warnings = h_client.subscribe(subject::inbox_of(&human)).await.unwrap();
    subscribed(&h_js, &human).await;
    h_client.flush().await.unwrap();
    let config = stream.cached_info().config.clone();
    let mut stopped = config.clone();
    stopped.subjects = vec![subject::ALL_NOTES.to_owned()];
    h_js.update_stream(stopped).await.unwrap();
    a.check().await;
    let pending = a.notes.get(&note).await.unwrap().expect("a failed publish leaves the shared lock");
    let pending: serde_json::Value = serde_json::from_slice(&pending).unwrap();
    assert_eq!(pending["pending"], true);
    let notice: Envelope = serde_json::from_value(pending["notice"].clone()).unwrap();
    assert_eq!(notice.from, dev_a);
    assert!(timeout(Duration::from_millis(300), warnings.next()).await.is_ok(), "the uncaptured publish is core only");
    b.check().await;
    let got = timeout(WAIT, warnings.next()).await.unwrap().unwrap();
    let retry: Envelope = serde_json::from_slice(&got.payload).unwrap();
    assert_eq!((retry.id, retry.thread_id, retry.from), (notice.id, notice.thread_id.clone(), dev_b.clone()));
    assert_eq!(retry.text, notice.text);
    let escalation = retry.escalation.unwrap();
    assert_eq!((escalation.stuck, escalation.thread_id), (dev_b.clone(), notice.thread_id.clone()));
    let pending = b.notes.get(&note).await.unwrap().unwrap();
    let pending: serde_json::Value = serde_json::from_slice(&pending).unwrap();
    assert_eq!(pending["pending"], true, "another ant's failed publish keeps the lock pending");
    warnings.unsubscribe().await.unwrap();

    h_js.update_stream(config).await.unwrap();
    // The first publish may have been stored even though its ack did not arrive. Store that exact notice before retry.
    let stored = bus::publish_json(&h_js, notice.subject(), &notice, Some(&notice.id.to_string())).await.unwrap();
    b.check().await;
    a.check().await;
    let stream = h_js.get_stream(STREAM).await.unwrap();
    let got = stream.get_last_raw_message_by_subject(&notice.subject()).await.unwrap();
    assert_eq!(got.sequence, stored, "another ant's retry did not store a second copy");
    let got: Envelope = serde_json::from_slice(&got.payload).unwrap();
    assert_eq!((got.id, got.thread_id), (notice.id, notice.thread_id));
    assert!(stream.get_last_raw_message_by_subject(&subject::inbox(&human, &dev_b)).await.is_err());
    let completed = a.notes.get(&note).await.unwrap().unwrap();
    let completed: serde_json::Value = serde_json::from_slice(&completed).unwrap();
    assert_eq!(completed["pending"], false);
    warnings = h_client.subscribe(subject::inbox_of(&human)).await.unwrap();
    h_client.flush().await.unwrap();
    for _ in 0..3 {
        a.check().await;
        b.check().await;
    }
    assert!(timeout(Duration::from_millis(300), warnings.next()).await.is_err(), "completed warnings do not retry");

    // The first ant goes away, and a different ant alone must be able to deliver the next failed crossing.
    stream.delete_message(data.sequence).await.unwrap();
    a.check().await;
    assert!(a.notes.get(&note).await.unwrap().is_none());
    h_js.publish(subject::inbox(&dev_a, &human), vec![b'x'; 4096].into()).await.unwrap().await.unwrap();
    let config = stream.cached_info().config.clone();
    let mut stopped = config.clone();
    stopped.subjects = vec![subject::ALL_NOTES.to_owned()];
    h_js.update_stream(stopped).await.unwrap();
    a.check().await;
    let pending = a.notes.get(&note).await.unwrap().unwrap();
    let pending: serde_json::Value = serde_json::from_slice(&pending).unwrap();
    let notice: Envelope = serde_json::from_value(pending["notice"].clone()).unwrap();
    drop(a);
    h_js.update_stream(config).await.unwrap();
    b.check().await;
    let stream = h_js.get_stream(STREAM).await.unwrap();
    let got = stream.get_last_raw_message_by_subject(&subject::inbox(&human, &dev_b)).await.unwrap();
    let got: Envelope = serde_json::from_slice(&got.payload).unwrap();
    assert_eq!((got.id, got.thread_id, got.from), (notice.id, notice.thread_id, dev_b.clone()));
    assert_eq!(got.escalation.unwrap().stuck, dev_b);
    let completed = b.notes.get(&note).await.unwrap().unwrap();
    let completed: serde_json::Value = serde_json::from_slice(&completed).unwrap();
    assert_eq!(completed["pending"], false);
}

#[tokio::test]
async fn ants_keep_their_own_escalation_chain_and_read_everyone_s() {
    let Some(server) = Server::start() else { return };
    let (human, dev_a, lead) = (ants_test_support::human(), p("dev-a"), p("lead"));
    let (_a, a_js) = server.connect(&dev_a).await;
    assert!(denied(bus::ensure_chains(&a_js)).await, "only the human creates the bucket");
    let (_h, h_js) = server.connect(&human).await;
    let h_kv = bus::ensure_chains(&h_js).await.unwrap();

    let (_l, l_js) = server.connect(&lead).await;
    ants_daemon::records::chains::publish(&l_js, &lead, std::slice::from_ref(&dev_a)).await.unwrap();
    let a_kv = bus::ensure_chains(&a_js).await.unwrap();
    assert_eq!(ants_daemon::records::chains::read(&a_kv, &lead).await.unwrap(), Some(vec![dev_a.clone()]));
    assert_eq!(ants_daemon::records::chains::read(&h_kv, &lead).await.unwrap(), Some(vec![dev_a.clone()]));

    // dev-a writes its own key only, and an entry there naming lead is skipped.
    assert!(denied(a_kv.put("lead", "spoof".into())).await, "dev-a cannot rewrite lead's chain");
    let forged = ants_proto::ChainEntry::new(lead.clone(), vec![human.clone()]);
    a_kv.put("dev-a", serde_json::to_vec(&forged).unwrap().into()).await.unwrap();
    assert_eq!(ants_daemon::records::chains::read(&h_kv, &dev_a).await.unwrap(), None);
    assert!(denied(h_kv.put("lead", "spoof".into())).await, "the human does not write chains");
}

#[tokio::test]
async fn ants_record_the_links_they_pass_on_and_read_everyone_s() {
    let Some(server) = Server::start() else { return };
    let (dev_a, dev_b, lead) = (p("dev-a"), p("dev-b"), p("lead"));
    let (_a, a_js) = server.connect(&dev_a).await;
    assert!(denied(bus::ensure_links(&a_js)).await, "only the human creates the bucket");
    let (_h, h_js) = server.connect(&ants_test_support::human()).await;
    let h_kv = bus::ensure_links(&h_js).await.unwrap();

    let origin = ThreadId::generate();
    let spin = |from: &UserId, to: &UserId| {
        Envelope::on_thread(origin.clone(), from.clone(), to.clone(), "")
            .with_creator(Some(lead.clone()))
            .spun_off(ThreadId::generate())
    };
    let spun = spin(&dev_a, &dev_b);
    ants_daemon::records::links::pass_on(&a_js, &spun).await.unwrap();
    let a_kv = a_js.get_key_value(ants_proto::LINKS_BUCKET).await.unwrap();
    for forged in [link_key(&lead, &origin, &dev_b), link_key(&dev_b, &origin, &dev_a)] {
        assert!(denied(a_kv.put(forged, "spoof".into())).await, "dev-a records its own links only");
    }
    assert!(denied(h_kv.put(link_key(&lead, &origin, &dev_a), "spoof".into())).await, "the human records none");

    let (_b, b_js) = server.connect(&dev_b).await;
    for js in [&a_js, &b_js, &h_js] {
        assert_eq!(
            ants_daemon::records::links::passed_on(js, &origin).await.unwrap(),
            [(dev_a.clone(), dev_b.clone())]
        );
    }
    assert!(ants_daemon::records::links::passed_on(&b_js, &ThreadId::generate()).await.unwrap().is_empty());
    let passed = ants_daemon::records::links::Passed { from: dev_a, to: dev_b, on: Some(spun.thread_id) };
    assert_eq!(
        ants_daemon::records::links::passed(&h_js, &origin).await.unwrap(),
        [passed],
        "with the thread it went on"
    );
}

#[tokio::test]
async fn senders_store_their_own_attachments_and_ants_read_those_of_the_messages_they_read() {
    use ants_daemon::files;
    use ants_proto::{AttachmentHandle, AttachmentScope};

    let Some(server) = Server::start() else { return };
    let (human, dev_a, dev_b, dev_c) = (ants_test_support::human(), p("dev-a"), p("dev-b"), p("dev-c"));
    let (_a, a_js) = server.connect(&dev_a).await;
    assert!(denied(a_js.create_stream(ants_daemon::hub::files_config())).await, "only a human creates it");
    let (_h, h_js) = server.connect(&human).await;
    h_js.create_stream(ants_daemon::hub::files_config()).await.unwrap();
    let (_b, b_js) = server.connect(&dev_b).await;
    let (_c, c_js) = server.connect(&dev_c).await;

    let store = async |js: &jetstream::Context, from: &UserId, scope: AttachmentScope| {
        let attachment = files::reference("report.txt", "text/plain", b"findings").unwrap();
        let handle = AttachmentHandle { from: from.clone(), scope, id: attachment.id };
        files::put(js, &handle, &attachment, b"findings").await.unwrap();
        handle
    };
    let to_b = store(&a_js, &dev_a, AttachmentScope::Inbox(dev_b.clone())).await;
    let notes = store(&a_js, &dev_a, AttachmentScope::Notes(ThreadId::generate())).await;
    let channel: ChannelId = "ops".parse().unwrap();
    let chan = store(&b_js, &dev_b, AttachmentScope::Chan(channel)).await;
    let from_human = store(&h_js, &human, AttachmentScope::Inbox(dev_a.clone())).await;
    for (js, handle) in [(&b_js, &to_b), (&a_js, &to_b), (&h_js, &to_b), (&c_js, &notes), (&c_js, &chan)] {
        assert_eq!(files::get(js, handle, None).await.unwrap().1, b"findings", "{handle}");
    }
    assert_eq!(files::get(&a_js, &from_human, None).await.unwrap().1, b"findings");
    assert!(denied(files::get(&c_js, &to_b, None)).await, "dev-c reads no messages between dev-a and dev-b");

    let (raw, mut errors) = server.watched(&dev_c).await;
    let theirs = format!("$JS.API.DIRECT.GET.{}.{}", ants_proto::FILES_STREAM, to_b.chunk_subject(0));
    raw.publish(theirs.clone(), "".into()).await.unwrap();
    assert!(next_violation(&raw, &mut errors).await.contains(&theirs), "reading others' attachments is denied");
    let forged = AttachmentHandle { from: dev_a.clone(), ..to_b.clone() }.chunk_subject(1);
    raw.publish(forged.clone(), "x".into()).await.unwrap();
    assert!(next_violation(&raw, &mut errors).await.contains(&forged), "storing as another sender is denied");
}

#[tokio::test]
async fn humans_write_only_their_own_reactions_and_ants_change_theirs_through_ants_keeper() {
    use ants_daemon::records::reactions::{self, Answering, Reacted};
    use ants_proto::{ReactionChange, ReactionsOutcome, ReactionsRequest};

    let Some(server) = Server::start() else { return };
    let (human, dev_a, dev_b) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let (eyes, check): (ants_proto::Reaction, ants_proto::Reaction) =
        ("eyes".parse().unwrap(), "check".parse().unwrap());
    let (a_client, a_js) = server.connect(&dev_a).await;
    assert!(denied(a_js.create_stream(ants_daemon::hub::reactions_config())).await, "only a human creates it");
    let (h_client, h_js) = server.connect(&human).await;
    bus::ensure_stream(&h_js).await.unwrap();
    h_js.create_stream(ants_daemon::hub::reactions_config()).await.unwrap();
    let (to_a, between) = (
        Envelope::new(human.clone(), dev_a.clone(), "for dev-a"),
        Envelope::new(human.clone(), dev_b.clone(), "for dev-b"),
    );
    for envelope in [&to_a, &between] {
        bus::publish(&h_js, envelope).await.unwrap();
    }
    let message = to_a.id;
    let mut heard = h_client.subscribe(subject::ALL).await.unwrap();
    h_client.flush().await.unwrap();

    assert!(reactions::add(&h_js, None, &human, &message, &eyes).await.unwrap());
    assert!(denied(reactions::add(&h_js, None, &dev_a, &message, &check)).await, "a human reacts as nobody else");
    // dev-a neither writes reactions, not even its own, nor reads them.
    assert!(denied(reactions::add(&a_js, None, &dev_a, &message, &eyes)).await);
    assert!(denied(reactions::load(&a_js, &[message])).await, "an ant reads no reactions");
    let (raw, mut errors) = server.watched(&dev_a).await;
    for key in [format!("dev-a.{message}.x"), format!("dev-b.{message}.x")] {
        let forged = format!("$KV.ants_reactions.{key}");
        raw.publish(forged.clone(), "{}".into()).await.unwrap();
        assert!(next_violation(&raw, &mut errors).await.contains(&forged), "a direct reaction is denied");
    }
    let theirs = format!("$KV.ants_reactions.{human}.{message}.eyes");
    let mut delete = async_nats::HeaderMap::new();
    delete.insert("KV-Operation", "DEL");
    raw.publish_with_headers(theirs.clone(), delete, "".into()).await.unwrap();
    assert!(next_violation(&raw, &mut errors).await.contains(&theirs), "removing another's reaction is denied");
    let quiet = timeout(Duration::from_millis(300), heard.next()).await;
    assert!(quiet.is_err(), "a reaction is no message: {quiet:?}");

    // `ants-server keeper`'s credentials answer an ant's requests, for the messages it reads only.
    let as_keeper =
        crate::test_support::Keeper::connect(&server.url, &server.dir().join("auth"), None, WAIT).await.unwrap();
    let serving = tokio::spawn(reactions::serve(
        as_keeper.client.clone(),
        as_keeper.hub().clone(),
        None,
        Answering::ListsAndChanges,
    ));
    let change = |message, reaction: &ants_proto::Reaction, remove| {
        ReactionsRequest::change(dev_a.clone(), message, ReactionChange::new(reaction.clone(), remove))
    };
    let applied = |changed| Some(ReactionsOutcome::Applied { changed });
    assert_eq!(reactions::request(&a_client, &change(message, &eyes, false)).await.unwrap(), applied(true));
    assert_eq!(reactions::request(&a_client, &change(message, &check, false)).await.unwrap(), applied(true));
    let unread = reactions::request(&a_client, &change(between.id, &eyes, false)).await.unwrap();
    assert_eq!(unread, Some(ReactionsOutcome::Unknown), "dev-a reads no message to dev-b");
    let expected = vec![
        Reacted::new(check.clone(), vec![dev_a.clone()]),
        Reacted::new(eyes.clone(), vec![dev_a.clone(), human.clone()]),
    ];
    let listed = reactions::ask(&a_client, &dev_a, message).await.unwrap();
    assert_eq!(listed, Some(ReactionsOutcome::Listed { reactions: expected.clone() }));
    assert_eq!(reactions::load(&h_js, &[message]).await.unwrap()[&message], expected);
    assert!(!reactions::load(&h_js, &[between.id]).await.unwrap().contains_key(&between.id));
    assert_eq!(reactions::request(&a_client, &change(message, &eyes, true)).await.unwrap(), applied(true));
    assert_eq!(reactions::request(&a_client, &change(message, &eyes, true)).await.unwrap(), applied(false));
    let all = reactions::load(&h_js, &[message]).await.unwrap();
    assert_eq!(all[&message][1], Reacted::new(eyes, vec![human]));
    serving.abort();
}

#[tokio::test]
async fn keeper_metrics_count_live_human_thumbs_on_ant_replies_only() {
    use ants_daemon::records::reactions;
    use ants_proto::{HumanEntry, Reaction, ReactionChange, ReactionsRequest, Role};
    use ants_test_support::{eventually_within, free_port};

    let Some(server) = Server::start() else { return };
    let (human, dev_a, dev_b) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let (a_client, a_js) = server.connect(&dev_a).await;
    let (_, b_js) = server.connect(&dev_b).await;
    let (_, h_js) = server.connect(&human).await;
    bus::ensure_stream(&h_js).await.unwrap();
    h_js.create_stream(ants_daemon::hub::reactions_config()).await.unwrap();
    let humans = crate::people::humans::ensure(&h_js).await.unwrap();
    let entry = serde_json::to_vec(&HumanEntry::new(human.clone())).unwrap();
    humans.put(human.as_str(), entry.into()).await.unwrap();

    let asked = Envelope::new(human.clone(), dev_a.clone(), "a question");
    let answer = asked.reply(dev_a.clone(), "an answer", Role::Human).unwrap();
    let human_reply = answer.reply(human.clone(), "a human answer", Role::Ant).unwrap();
    let old = asked.reply(dev_a.clone(), "before metrics", Role::Human).unwrap();
    for (js, msg) in [(&h_js, &asked), (&a_js, &answer), (&h_js, &human_reply), (&a_js, &old)] {
        bus::publish(js, msg).await.unwrap();
    }
    let post = ChannelPost::new("ops".parse().unwrap(), human.clone(), "an ops question");
    let channel_reply =
        post.reply(dev_b.clone(), "a channel answer", &[], &ants_proto::Humans::of([human.clone()])).unwrap();
    bus::publish_json(&b_js, channel_reply.subject(), &channel_reply, None).await.unwrap();
    let (up, down, eyes): (Reaction, Reaction, Reaction) =
        ("thumbsup".parse().unwrap(), "thumbs-down".parse().unwrap(), "eyes".parse().unwrap());
    assert!(reactions::add(&h_js, None, &human, &old.id, &up).await.unwrap());

    let metrics = ([127, 0, 0, 1], free_port()).into();
    let creds = crate::test_support::keeper::creds(&server.dir().join("auth"), None).unwrap();
    let options = crate::keeper::Options { metrics: Some(metrics), ..crate::keeper::Options::default() };
    let serving = crate::keeper::serve(&server.url, Some(&creds), None, &options, std::future::pending());
    let test = async {
        eventually_within(WAIT, "the keeper reaction watch bound and healthy", async || {
            scrape(metrics, "/healthz").await.is_ok_and(|(status, _)| status == 200)
        })
        .await;
        let change = ReactionsRequest::change(dev_a.clone(), answer.id, ReactionChange::new(down.clone(), false));
        assert!(matches!(
            reactions::request(&a_client, &change).await.unwrap(),
            Some(ants_proto::ReactionsOutcome::Applied { changed: true })
        ));
        assert!(reactions::add(&h_js, None, &human, &human_reply.id, &up).await.unwrap());
        assert!(reactions::add(&h_js, None, &human, &answer.id, &eyes).await.unwrap());
        assert!(reactions::add(&h_js, None, &human, &answer.id, &up).await.unwrap());
        assert!(!reactions::add(&h_js, None, &human, &answer.id, &up).await.unwrap());
        assert!(reactions::remove(&h_js, None, &human, &answer.id, &up).await.unwrap());
        assert!(reactions::add(&h_js, None, &human, &channel_reply.id, &down).await.unwrap());

        let expected = [
            "ants_human_reply_reactions_total{ant=\"dev-a\",reaction=\"thumbs-up\"} 1",
            "ants_human_reply_reactions_total{ant=\"dev-a\",reaction=\"thumbs-down\"} 0",
            "ants_human_reply_reactions_total{ant=\"dev-b\",reaction=\"thumbs-up\"} 0",
            "ants_human_reply_reactions_total{ant=\"dev-b\",reaction=\"thumbs-down\"} 1",
        ];
        eventually_within(WAIT, "the last reaction counted", async || {
            scrape(metrics, "/metrics").await.unwrap().1.lines().any(|line| line == expected[3])
        })
        .await;
        let (status, exposition) = scrape(metrics, "/metrics").await.unwrap();
        assert_eq!(status, 200);
        assert_eq!(exposition.lines().filter(|l| l.starts_with("ants_")).collect::<Vec<_>>(), expected);
    };
    tokio::select! {
        result = serving => panic!("the keeper stopped: {result:?}"),
        () = test => {}
    }
}

/// `ants keeper` reads every run's records, to check the run an ant names as a trail's source, and writes none.
#[tokio::test]
async fn ants_keeper_reads_the_runs_ants_save_trails_from() {
    use ants_proto::{RunId, TRAIL_RUNS_BUCKET, trail_session_key};
    let Some(server) = Server::start() else { return };
    let dev_a = p("dev-a");
    let (_a, a_js) = server.connect(&dev_a).await;
    let (_h, h_js) = server.connect(&ants_test_support::human()).await;
    h_js.create_stream(ants_daemon::hub::trail_runs_config()).await.unwrap();
    let key = trail_session_key(&dev_a, &RunId::generate());
    DirectKv::new(&a_js, None, TRAIL_RUNS_BUCKET).await.unwrap().put(&key, b"{}".to_vec()).await.unwrap();
    let as_keeper =
        crate::test_support::Keeper::connect(&server.url, &server.dir().join("auth"), None, WAIT).await.unwrap();
    let keeper = DirectKv::whole(as_keeper.hub(), None, TRAIL_RUNS_BUCKET).await.unwrap().past_relays();
    assert_eq!(keeper.get(&key).await.unwrap().as_deref(), Some(&b"{}"[..]));
    assert!(denied(keeper.put(&key, b"{}".to_vec())).await, "the keeper writes no run");
}

/// Revoking the last key of a conductor no daemon serves ends its unfinished runs, each owner told why on the run's
/// thread as the conductor, and leaves its finished runs and the runs of others as they are.
#[tokio::test]
async fn revoking_a_conductor_ends_its_unfinished_runs_on_their_threads() {
    use ants_proto::{RunState, TRAIL_RUNS_BUCKET, TrailRun, TrailRunIndex, trail_run_key, trail_runs_index_key};
    use ants_test_support::trail_run;

    let Some(server) = Server::start() else { return };
    let team = server.dir().join("auth");
    let (human, dev_a, dev_b) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let mut inspect = Permissions::for_user(&human, Role::Human);
    inspect.publish.extend([format!("$JS.API.STREAM.MSG.GET.{STREAM}"), format!("$JS.API.STREAM.INFO.{STREAM}")]);
    let human_creds = server.dir().join("human.creds");
    issue_with(&team, &human, Role::Human.into(), inspect, &human_creds).unwrap();
    let h_js = connect_to(&server.url, &human_creds, None, &human).await;
    h_js.create_stream(ants_daemon::hub::trail_runs_config()).await.unwrap();
    let stream = bus::ensure_stream(&h_js).await.unwrap();
    ants_daemon::hub::ensure_bucket(&h_js, ants_daemon::hub::Object::Devices).await.unwrap();
    bus::ensure_colony(&h_js, ants_proto::COLONY_TTL).await.unwrap();
    let conductor = server.creds(&dev_a);
    let key = read_creds(&conductor).unwrap().1.public_key();
    let a_js = connect_to(&server.url, &conductor, None, &dev_a).await;
    let (_b, b_js) = server.connect(&dev_b).await;

    let now = chrono::Utc::now();
    let (running, stopped) =
        (trail_run(&dev_a, Some("deploy"), RunState::Running, now), trail_run(&dev_a, None, RunState::Waiting, now));
    let done = trail_run(&dev_a, Some("deploy"), RunState::Done { result: serde_json::Value::Null }, now);
    let others = trail_run(&dev_b, Some("deploy"), RunState::Running, now);
    let put = async |js: &jetstream::Context, run: &TrailRun| {
        let runs = DirectKv::new(js, None, TRAIL_RUNS_BUCKET).await.unwrap();
        runs.put(trail_run_key(&run.conductor, &run.run), serde_json::to_vec(run).unwrap()).await.unwrap();
    };
    for run in [&running, &stopped, &done] {
        put(&a_js, run).await;
    }
    put(&b_js, &others).await;
    let index = TrailRunIndex { runs: vec![running.run.clone(), stopped.run.clone(), done.run.clone()] };
    let a_runs = DirectKv::new(&a_js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    a_runs.put(trail_runs_index_key(&dev_a), serde_json::to_vec(&index).unwrap()).await.unwrap();

    let conn = crate::connection::Connection { nats: &server.url, creds: None, js_domain: None, human: None };
    crate::cmd::auth::revoke_credentials(None, vec![key], Vec::new(), false, Some(team.clone()), &conn).await.unwrap();

    let runs = DirectKv::whole(&h_js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    let header = async |run: &TrailRun| -> TrailRun {
        let stored = runs.get(trail_run_key(&run.conductor, &run.run)).await.unwrap().unwrap();
        serde_json::from_slice(&stored).unwrap()
    };
    let why = "its conductor dev-a was retired or revoked, so no daemon conducts it any more";
    let mut told = Vec::new();
    for seq in 1..=stream.get_info().await.unwrap().state.last_sequence {
        let message = stream.get_raw_message(seq).await.unwrap();
        if message.subject.as_str() == subject::inbox(&human, &dev_a) {
            told.push(serde_json::from_slice::<Envelope>(&message.payload).unwrap());
        }
    }
    assert_eq!(told.len(), 2, "{told:?}");
    for run in [&running, &stopped] {
        let ended = header(run).await;
        assert_eq!(ended.state, RunState::Failed { error: why.to_owned(), limit: None, stopped: None });
        assert!(ended.ended_at.is_some());
        let told = told.iter().find(|told| told.thread_id == run.thread).expect("the owner is told on the thread");
        assert!(told.text.contains(run.run.as_str()) && told.text.contains(why), "{}", told.text);
    }
    assert_eq!(header(&done).await, done, "a finished run stays as it was");
    assert_eq!(header(&others).await, others, "another conductor's run stays as it was");
    let index: TrailRunIndex =
        serde_json::from_slice(&runs.get(trail_runs_index_key(&dev_a)).await.unwrap().unwrap()).unwrap();
    assert!(index.runs.is_empty(), "no run is left in the conductor's index");
}

#[tokio::test]
async fn humans_save_the_trails_and_each_ant_keeps_only_the_runs_it_conducts() {
    use ants_proto::{
        RunId, SavedTrail, Saver, TRAIL_RATINGS_BUCKET, TRAIL_RUNS_BUCKET, TRAIL_TIPS_BUCKET, TRAILS_BUCKET, ThreadId,
        TrailStepThread, trail_rating_key, trail_run_key, trail_session_key, trail_thread_step_key,
        trail_thread_steps_prefix, trail_tip_key, trail_tip_retired_key, trail_tip_vote_key,
    };
    let Some(server) = Server::start() else { return };
    let (human, dev_a, dev_b) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let (_a, a_js) = server.connect(&dev_a).await;
    let (_h, h_js) = server.connect(&human).await;
    let configs = [
        ants_daemon::hub::trails_config(),
        ants_daemon::hub::trail_runs_config(),
        ants_daemon::hub::trail_tips_config(),
        ants_daemon::hub::trail_ratings_config(),
    ];
    for config in configs {
        assert!(denied(a_js.create_stream(config.clone())).await, "only a human creates {}", config.name);
        h_js.create_stream(config).await.unwrap();
    }

    let trail = SavedTrail {
        name: "deploy".parse().unwrap(),
        description: "Ship it".to_owned(),
        phases: vec!["build".to_owned()],
        places: Vec::new(),
        script: "agent('build')".to_owned(),
        saved_by: Saver::Human { user: human.clone() },
        saved_from: None,
        saved_at: chrono::Utc::now(),
    };
    let saved = DirectKv::whole(&h_js, None, TRAILS_BUCKET).await.unwrap();
    saved.put(trail.key(), serde_json::to_vec(&trail).unwrap()).await.unwrap();
    let read = DirectKv::whole(&a_js, None, TRAILS_BUCKET).await.unwrap();
    let got: SavedTrail = serde_json::from_slice(&read.get("deploy").await.unwrap().unwrap()).unwrap();
    assert_eq!(got, trail);
    let theirs = SavedTrail { saved_by: Saver::Ant { user: dev_a.clone() }, ..trail.clone() };
    assert!(denied(read.put("release", serde_json::to_vec(&theirs).unwrap())).await, "an ant's credentials save none");
    assert!(denied(read.delete("deploy")).await, "an ant's credentials delete none");
    saved.delete("deploy").await.unwrap();
    assert!(read.get("deploy").await.unwrap().is_none(), "a human deletes any");

    let run = RunId::generate();
    let runs = DirectKv::new(&a_js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    runs.put(trail_session_key(&dev_a, &run), b"{}".to_vec()).await.unwrap();
    assert_eq!(runs.get(trail_session_key(&dev_a, &run)).await.unwrap().as_deref(), Some(&b"{}"[..]));
    assert!(denied(runs.put(trail_run_key(&dev_b, &run), b"{}".to_vec())).await, "dev-a writes no run of dev-b's");
    let (_b, b_js) = server.connect(&dev_b).await;
    let theirs = DirectKv::new(&b_js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    assert!(denied(theirs.get(trail_session_key(&dev_a, &run))).await, "dev-b reads none of dev-a's");
    let all = DirectKv::whole(&h_js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    assert_eq!(all.get(trail_session_key(&dev_a, &run)).await.unwrap().as_deref(), Some(&b"{}"[..]));
    assert!(denied(all.put(trail_session_key(&dev_a, &run), b"{}".to_vec())).await, "a human writes no run");

    let (thread, other, step) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    let marker = |run_thread: &ThreadId| {
        let (run, to, run_thread) = (run.clone(), dev_b.clone(), run_thread.clone());
        serde_json::to_vec(&TrailStepThread { phase: None, run, call: 1, to, run_thread, label: None }).unwrap()
    };
    let key = trail_thread_step_key(&dev_a, &thread, &step);
    runs.put(&key, marker(&thread)).await.unwrap();
    runs.put(trail_thread_step_key(&dev_a, &other, &ThreadId::generate()), marker(&other)).await.unwrap();
    let foreign = trail_thread_step_key(&dev_b, &thread, &step);
    assert!(denied(runs.put(&foreign, marker(&thread))).await, "dev-a keeps no step under dev-b's runs");
    assert!(denied(theirs.get(&key)).await, "dev-b reads none of dev-a's steps");
    let filter = format!("$KV.{TRAIL_RUNS_BUCKET}.{}*", trail_thread_steps_prefix(&dev_a, &thread));
    let read = crate::buckets::latest_in(&h_js, TRAIL_RUNS_BUCKET, &filter).await.unwrap();
    assert_eq!(read, [(key.clone(), marker(&thread))], "a human reads the steps on one thread alone");
    assert!(denied(all.put(&key, marker(&thread))).await, "a human keeps no step");

    let (deploy, tip) = ("deploy".parse().unwrap(), ants_proto::TipId::generate());
    let tips = DirectKv::whole(&a_js, None, TRAIL_TIPS_BUCKET).await.unwrap();
    assert!(tips.create(trail_tip_key(&deploy, &dev_a, &tip), b"{}".to_vec()).await.unwrap());
    tips.put(trail_tip_vote_key(&deploy, &dev_b, &tip, &dev_a), b"{}".to_vec()).await.unwrap();
    let forged = [
        trail_tip_key(&deploy, &dev_b, &tip),
        trail_tip_vote_key(&deploy, &dev_a, &tip, &dev_b),
        trail_tip_retired_key(&deploy, &dev_a, &tip),
    ];
    for key in forged {
        assert!(denied(tips.put(&key, b"{}".to_vec())).await, "dev-a writes no tip or vote of dev-b's: {key}");
    }
    let filter = format!("$KV.{TRAIL_TIPS_BUCKET}.deploy.>");
    assert_eq!(crate::buckets::latest_in(&b_js, TRAIL_TIPS_BUCKET, &filter).await.unwrap().len(), 2, "ants read all");
    let stream = h_js.get_stream(format!("KV_{TRAIL_TIPS_BUCKET}")).await.unwrap();
    stream.purge().filter(&filter).await.unwrap();
    assert!(crate::buckets::latest_in(&b_js, TRAIL_TIPS_BUCKET, &filter).await.unwrap().is_empty(), "a human purges");

    let ratings = DirectKv::whole(&a_js, None, TRAIL_RATINGS_BUCKET).await.unwrap();
    ratings.put(trail_rating_key(&deploy, &dev_a, &run), b"{}".to_vec()).await.unwrap();
    let forged = trail_rating_key(&deploy, &dev_b, &run);
    assert!(denied(ratings.put(&forged, b"{}".to_vec())).await, "dev-a rates no run of dev-b's");
    let as_human = DirectKv::whole(&h_js, None, TRAIL_RATINGS_BUCKET).await.unwrap();
    assert!(denied(as_human.put(&forged, b"{}".to_vec())).await, "a human writes no rating");
    let filter = format!("$KV.{TRAIL_RATINGS_BUCKET}.deploy.>");
    assert_eq!(
        crate::buckets::latest_in(&b_js, TRAIL_RATINGS_BUCKET, &filter).await.unwrap().len(),
        1,
        "ants read all"
    );
    let stream = h_js.get_stream(format!("KV_{TRAIL_RATINGS_BUCKET}")).await.unwrap();
    stream.purge().filter(&filter).await.unwrap();
    assert!(
        crate::buckets::latest_in(&b_js, TRAIL_RATINGS_BUCKET, &filter).await.unwrap().is_empty(),
        "a human purges"
    );
}

/// Each ant puts the moves of its own runs and its credits of them on the trail map, a human credits any run and pins
/// or bans edges, under keys no ant writes, and every one reads them all.
#[tokio::test]
async fn each_ant_maps_its_own_runs_and_only_humans_credit_any_run_or_pin_an_edge() {
    use ants_proto::{
        MapEdge, Place, RunId, TRAIL_MAP_BUCKET, trail_map_credit_key, trail_map_human_credit_key, trail_map_mark_key,
        trail_map_move_key,
    };
    let Some(server) = Server::start() else { return };
    let (human, dev_a, dev_b) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let (_a, a_js) = server.connect(&dev_a).await;
    let (_b, b_js) = server.connect(&dev_b).await;
    let (_h, h_js) = server.connect(&human).await;
    let config = ants_daemon::hub::trail_map_config();
    assert!(denied(a_js.create_stream(config.clone())).await, "only a human creates {}", config.name);
    h_js.create_stream(config).await.unwrap();

    let run = RunId::generate();
    let edge = MapEdge { from: None, outcome: None, to: Place { trail: "deploy".parse().unwrap(), at: None } };
    let as_a = DirectKv::whole(&a_js, None, TRAIL_MAP_BUCKET).await.unwrap();
    as_a.put_for(trail_map_move_key(&dev_a, &run, 0), b"{}".to_vec(), Duration::from_secs(60)).await.unwrap();
    as_a.put(trail_map_credit_key(&dev_a, &run), b"{}".to_vec()).await.unwrap();
    for (forged, why) in [
        (trail_map_move_key(&dev_b, &run, 0), "dev-a records no move of dev-b's runs"),
        (trail_map_credit_key(&dev_b, &run), "nor credits them"),
        (trail_map_human_credit_key(&dev_a, &run), "nor credits a run as a human"),
        (trail_map_mark_key(&edge), "nor pins an edge"),
    ] {
        assert!(denied(as_a.put(&forged, b"{}".to_vec())).await, "{why}");
    }
    let as_human = DirectKv::whole(&h_js, None, TRAIL_MAP_BUCKET).await.unwrap();
    as_human.put(trail_map_human_credit_key(&dev_a, &run), b"{}".to_vec()).await.unwrap();
    as_human.put(trail_map_mark_key(&edge), b"{}".to_vec()).await.unwrap();
    assert!(as_human.delete(trail_map_mark_key(&edge)).await.is_ok(), "a human lifts a mark");
    assert!(denied(as_human.put(trail_map_move_key(&dev_a, &run, 1), b"{}".to_vec())).await, "a human moves no run");
    let mut keys = Vec::new();
    let read = DirectKv::whole(&b_js, None, TRAIL_MAP_BUCKET).await.unwrap();
    read.scan(">", |key, _| keys.push(key.to_owned())).await.unwrap();
    keys.sort();
    let mut expected = vec![
        trail_map_move_key(&dev_a, &run, 0),
        trail_map_credit_key(&dev_a, &run),
        trail_map_human_credit_key(&dev_a, &run),
    ];
    expected.sort();
    assert_eq!(keys, expected, "an ant reads all of them");
}

/// One message with a `Nats-Rollup` header to a key an ant may write would remove every other entry of the bucket:
/// the trail buckets `ants init` creates refuse it, under an ant's rights or a human's, and keep the entries of others.
#[tokio::test]
async fn a_rollup_under_an_ant_s_rights_leaves_the_trail_entries_of_others() {
    use ants_proto::{
        RunId, TRAIL_MAP_BUCKET, TRAIL_RATINGS_BUCKET, TRAIL_RUNS_BUCKET, TRAIL_TIPS_BUCKET, TRAILS_BUCKET, TipId,
        trail_map_credit_key, trail_rating_key, trail_session_key, trail_tip_key,
    };
    let Some(server) = Server::start() else { return };
    let (human, dev_a, dev_b) = (ants_test_support::human(), p("dev-a"), p("dev-b"));
    let (_h, h_js) = server.connect(&human).await;
    let rights = crate::people::humans::Rights::from_creds(Some(&server.creds(&human))).unwrap();
    ants_daemon::hub::init(&h_js, |s| rights.may_publish(s)).await.unwrap();
    let (_a, a_js) = server.connect(&dev_a).await;
    let (_b, b_js) = server.connect(&dev_b).await;

    let deploy = "deploy".parse().unwrap();
    let (run, tip) = (RunId::generate(), TipId::generate());
    let (rating_a, rating_b) = (trail_rating_key(&deploy, &dev_a, &run), trail_rating_key(&deploy, &dev_b, &run));
    let keys = [
        (TRAIL_RUNS_BUCKET, trail_session_key(&dev_a, &run), trail_session_key(&dev_b, &run)),
        (TRAIL_TIPS_BUCKET, trail_tip_key(&deploy, &dev_a, &tip), trail_tip_key(&deploy, &dev_b, &tip)),
        (TRAIL_RATINGS_BUCKET, rating_a, rating_b),
        (TRAIL_MAP_BUCKET, trail_map_credit_key(&dev_a, &run), trail_map_credit_key(&dev_b, &run)),
    ];
    let rollup = async |js: &jetstream::Context, subject: String| {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Nats-Rollup", "all");
        js.publish_with_headers(subject, headers, "{}".into()).await.unwrap().await
    };
    for (bucket, own, others) in keys {
        js_put(&b_js, bucket, &others).await;
        js_put(&a_js, bucket, &own).await;
        assert!(denied(rollup(&a_js, format!("$KV.{bucket}.{own}"))).await, "{bucket} refuses dev-a's rollup");
        let stream = h_js.get_stream(format!("KV_{bucket}")).await.unwrap();
        assert_eq!(stream.cached_info().state.messages, 2, "{bucket} keeps dev-b's entry and dev-a's");
    }
    let saved = DirectKv::whole(&h_js, None, TRAILS_BUCKET).await.unwrap();
    saved.put("deploy", b"{}".to_vec()).await.unwrap();
    saved.put("release", b"{}".to_vec()).await.unwrap();
    assert!(denied(rollup(&h_js, format!("$KV.{TRAILS_BUCKET}.deploy"))).await, "a saved trail's rollup is refused");
    assert!(saved.get("release").await.unwrap().is_some(), "the other saved trail stays");
}

/// Put `{}` under `key` of `bucket` as the user of `js`, by plain KV subject.
async fn js_put(js: &jetstream::Context, bucket: &str, key: &str) {
    js.publish(format!("$KV.{bucket}.{key}"), "{}".into()).await.unwrap().await.unwrap();
}

#[tokio::test]
async fn humans_and_the_keeper_write_the_team_directory_and_ants_read_it() {
    use ants_daemon::records::direct_kv::Lookup;
    use ants_proto::{TEAM_DIRECTORY_KEY, TEAMS_BUCKET, Team, TeamDirectory};
    let Some(server) = Server::start() else { return };
    let (human, dev_a) = (ants_test_support::human(), p("dev-a"));
    let (_a, a_js) = server.connect(&dev_a).await;
    let (_h, h_js) = server.connect(&human).await;
    let config = ants_daemon::hub::teams_config();
    assert!(denied(a_js.create_stream(config.clone())).await, "only a human creates {}", config.name);
    h_js.create_stream(config).await.unwrap();

    let mut directory = TeamDirectory::default();
    directory.create(Team::new(p("backend"), dev_a.clone(), human.clone()), None).unwrap();
    let written = DirectKv::whole(&h_js, None, TEAMS_BUCKET).await.unwrap().past_relays();
    assert!(written.update(TEAM_DIRECTORY_KEY, serde_json::to_vec(&directory).unwrap(), 0).await.unwrap());
    let read = DirectKv::whole(&a_js, None, TEAMS_BUCKET).await.unwrap().past_relays();
    let (found, last) = read.lookup_last(TEAM_DIRECTORY_KEY).await.unwrap();
    let Lookup::Value(bytes) = found else { panic!("the directory reads") };
    assert_eq!(TeamDirectory::read(&bytes).unwrap(), directory);
    assert!(denied(read.update(TEAM_DIRECTORY_KEY, b"{}".to_vec(), last)).await, "an ant's credentials write none");
    assert!(denied(read.put("other", b"{}".to_vec())).await, "nor another key");

    let as_keeper =
        crate::test_support::Keeper::connect(&server.url, &server.dir().join("auth"), None, WAIT).await.unwrap();
    let keeper = DirectKv::whole(as_keeper.hub(), None, TEAMS_BUCKET).await.unwrap().past_relays();
    assert!(keeper.update(TEAM_DIRECTORY_KEY, serde_json::to_vec(&directory).unwrap(), last).await.unwrap());
    assert!(!written.update(TEAM_DIRECTORY_KEY, b"{}".to_vec(), last).await.unwrap(), "compare-and-set");

    // The keeper reads a human's entry, which the name of a team a lead creates must not be.
    let humans = h_js.create_key_value(ants_daemon::hub::humans_config()).await.unwrap();
    let entry = ants_proto::HumanEntry::new(human.clone());
    humans.put(human.as_str(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let entries = DirectKv::new(as_keeper.hub(), None, ants_proto::HUMANS_BUCKET).await.unwrap();
    assert!(matches!(entries.lookup(human.as_str()).await.unwrap(), Lookup::Value(_)));
}
