//! Tests of the NATS connection and JetStream objects: waiting for a server, leaf or credential store, failing at once
//! on what retrying cannot cure, missing streams naming `ants init`, full stores naming the setting to raise,
//! credentials in URLs, and live inbox readers.

use std::path::Path;
use std::sync::Arc;

use ants_proto::{CHANNELS_BUCKET, COLONY_BUCKET, Envelope, JsDomain, STREAM, UserId, inbox_prefix, subject};
use ants_test_support::{NatsServer, eventually, eventually_within, free_port, have};
use async_nats::jetstream::{consumer, stream};
use futures::StreamExt as _;
use tokio::sync::Notify;

use super::connect::{Backoff, connect_retrying_backoff, redacted};
use super::live::{Seen, as_published};
use super::publish::{WARNED_UNCAPTURED, subject_kind};
use super::*;
use crate::records::direct_kv::DirectKv;
use crate::secrets::keystore::{self, Store as _};
use crate::sync::MutexExt as _;

fn dev() -> UserId {
    "dev-a".parse().unwrap()
}

#[test]
fn mismatched_credentials_are_for_diagnosis_or_manual_renewal_only() {
    let dir = ants_test_support::scratch_dir("old-credentials");
    let path = dir.join("dev-a.creds");
    let key = nkeys::KeyPair::new_user();
    let store = keystore::Memory::default();
    store.set(&key.public_key(), &key.seed().unwrap()).unwrap();
    let current = ants_proto::PERMISSIONS_VERSION;
    for (tags, why, identifiable) in [
        (vec![ants_proto::PermissionsVersion(current.0 - 1).tag()], "renew or reissue credentials", true),
        (vec![ants_proto::PermissionsVersion(current.0 + 1).tag()], "upgrade ants", true),
        (vec![], "no permissions version", false),
    ] {
        let claims = serde_json::json!({ "name": "dev-a", "sub": key.public_key(), "nats": { "tags": tags } });
        let jwt = format!("e30.{}.sig", data_encoding::BASE64URL_NOPAD.encode(claims.to_string().as_bytes()));
        std::fs::write(&path, crate::secrets::creds::stored_text(&jwt, &key.public_key())).unwrap();
        store.lock();
        let error = authenticate(async_nats::ConnectOptions::new(), &path, &store).err().unwrap();
        assert!(format!("{error:#}").contains(why), "{error:#}");
        store.unlock();
        let maintenance = authenticate_for_maintenance(async_nats::ConnectOptions::new(), &path, &store).map(|_| ());
        assert_eq!(maintenance.is_ok(), identifiable, "{maintenance:?}");
    }
    ants_test_support::remove_scratch(&dir);
}

tokio::task_local! {
    pub(super) static SERVER_RETRY: Arc<Notify>;
    pub(super) static JETSTREAM_RETRY: Arc<Notify>;
}

/// The delays of the retrying tests: short, not the seconds a daemon waits.
const FAST: Backoff = Backoff { first: Duration::from_millis(100), max: Duration::from_millis(400) };

/// [`connect_retrying`] with the delays [`FAST`].
async fn connect_fast(
    url: &str,
    creds: Option<&Path>,
    js_domain: Option<&JsDomain>,
    user: &UserId,
    stop: impl Future<Output = ()>,
) -> anyhow::Result<Option<(async_nats::Client, jetstream::Context)>> {
    connect_retrying_backoff(url, creds, keystore::os(), js_domain, user, "test", stop, FAST).await
}

/// A bound on what must end at once, not a time waited: a connection that retried would not end, or only after the
/// JetStream request's own timeout of five seconds.
const AT_ONCE: Duration = Duration::from_secs(3);

#[tokio::test]
async fn waits_for_a_server_that_starts_later() {
    if !have("nats-server") {
        return;
    }
    let port = free_port();
    let url = format!("nats://127.0.0.1:{port}");
    let retry = Arc::new(Notify::new());
    let later = async {
        tokio::time::timeout(Duration::from_secs(10), retry.notified()).await.expect("no server retry");
        tokio::task::spawn_blocking(move || NatsServer::start_on(port).unwrap()).await.unwrap()
    };
    let dev = dev();
    let connecting = connect_fast(&url, None, None, &dev, std::future::pending());
    let connecting = SERVER_RETRY.scope(retry.clone(), connecting);
    let (connected, _server) = tokio::join!(tokio::time::timeout(Duration::from_secs(20), connecting), later);
    let (_client, js) = connected.expect("still waiting for the server").unwrap().unwrap();
    ensure_stream(&js).await.unwrap();
}

/// A leaf node listens before its uplink joins the hub, whose JetStream it reaches through the hub's domain.
#[tokio::test]
async fn waits_for_jetstream_behind_a_leaf_whose_uplink_joins_later() {
    let uplink_port = free_port();
    let Some(leaf) = NatsServer::spawn_with(|_| {
        format!("leafnodes {{ remotes: [{{ url: \"nats-leaf://127.0.0.1:{uplink_port}\" }}] }}\n")
    }) else {
        return;
    };
    let retry = Arc::new(Notify::new());
    let later = async {
        tokio::time::timeout(Duration::from_secs(10), retry.notified()).await.expect("no JetStream retry");
        tokio::task::spawn_blocking(move || {
            NatsServer::spawn_with(|dir| {
                format!(
                    "jetstream {{ store_dir: {:?}, domain: hub }}\nleafnodes {{ listen: \"127.0.0.1:{uplink_port}\" }}\n",
                    dir.join("js")
                )
            })
            .unwrap()
        })
        .await
        .unwrap()
    };
    let (dev, hub) = (dev(), "hub".parse().unwrap());
    let connecting = connect_fast(&leaf.url, None, Some(&hub), &dev, std::future::pending());
    let connecting = JETSTREAM_RETRY.scope(retry.clone(), connecting);
    let (connected, _hub) = tokio::join!(tokio::time::timeout(Duration::from_secs(20), connecting), later);
    let (_client, js) = connected.expect("still waiting for JetStream").unwrap().unwrap();
    ensure_stream(&js).await.unwrap();
}

#[tokio::test]
async fn fails_at_once_on_a_denied_jetstream_request() {
    let Some(server) = NatsServer::start_with(|_| {
        "authorization { users: [{ user: dev, password: pw, permissions: { publish: { deny: \"$JS.API.>\" } } }] }\n\
             no_auth_user: dev\n"
            .to_owned()
    }) else {
        return;
    };
    // Sooner than the JetStream request's own timeout.
    let failed = tokio::time::timeout(AT_ONCE, connect_fast(&server.url, None, None, &dev(), std::future::pending()))
        .await
        .expect("retried the denied request");
    let err = format!("{:#}", failed.err().unwrap());
    assert!(err.to_lowercase().contains("permissions violation"), "{err}");
}

#[tokio::test]
async fn stops_waiting_on_the_stop_signal() {
    let url = format!("nats://127.0.0.1:{}", free_port());
    let retry = Arc::new(Notify::new());
    let dev = dev();
    let connecting = connect_fast(&url, None, None, &dev, retry.notified());
    let stopped = tokio::time::timeout(AT_ONCE, SERVER_RETRY.scope(retry.clone(), connecting)).await;
    assert!(stopped.expect("ignored the stop signal").unwrap().is_none());
}

#[tokio::test]
async fn fails_at_once_on_what_retrying_cannot_cure() {
    let Some(server) = NatsServer::start_with(|_| "authorization { user: dev, password: right }".to_owned()) else {
        return;
    };
    // async-nats would send no credentials from the URL, so it is refused; the URL's are masked.
    let wrong = server.url.replacen("nats://", "nats://dev:wrong@", 1);
    let missing = Path::new("no-such.creds");
    let cases = [
        (server.url.as_str(), None, "authorization violation"),
        (wrong.as_str(), None, "authenticate with a .creds file"),
        (server.url.as_str(), Some(missing), "reading credentials"),
        ("nats://[::1", None, "NATS server URL is invalid"),
    ];
    for (url, creds, why) in cases {
        let failed = tokio::time::timeout(AT_ONCE, connect_fast(url, creds, None, &dev(), std::future::pending()))
            .await
            .unwrap_or_else(|_| panic!("retried {url} with {creds:?}"));
        let err = format!("{:#}", failed.err().unwrap());
        assert!(err.contains(why) && !err.contains("wrong"), "{err}");
    }
}

#[tokio::test]
async fn waits_for_a_locked_credential_store_but_not_for_a_seed_it_lacks() {
    let Some(server) = NatsServer::start() else {
        return;
    };
    let key = nkeys::KeyPair::new_user();
    let tags = [ants_proto::PERMISSIONS_VERSION.tag()];
    let claims = serde_json::json!({ "name": "dev-a", "sub": key.public_key(), "nats": { "tags": tags } });
    let jwt = format!("e30.{}.sig", data_encoding::BASE64URL_NOPAD.encode(claims.to_string().as_bytes()));
    let creds = server.dir().join("dev-a.creds");
    std::fs::write(&creds, crate::secrets::creds::stored_text(&jwt, &key.public_key())).unwrap();
    let (store, dev) = (keystore::Memory::default(), dev());
    let connect = || {
        connect_retrying_backoff(&server.url, Some(&creds), &store, None, &dev, "test", std::future::pending(), FAST)
    };
    let fails_at_once = async |why: &str| {
        let failed = tokio::time::timeout(AT_ONCE, connect()).await.expect("retried");
        let err = format!("{:#}", failed.err().unwrap());
        assert!(err.contains(why), "{err}");
    };

    fails_at_once("holds no seed").await;
    store.set(&key.public_key(), &nkeys::KeyPair::new_user().seed().unwrap()).unwrap();
    fails_at_once("the seed of another key").await;

    store.set(&key.public_key(), &key.seed().unwrap()).unwrap();
    store.lock();
    let unlock = async {
        // Once the connection has waited for the store twice.
        eventually("the connection waits for the store", async || store.refused() >= 2).await;
        store.unlock();
    };
    let (connected, ()) = tokio::time::timeout(Duration::from_secs(20), async { tokio::join!(connect(), unlock) })
        .await
        .expect("still waiting for the store");
    connected.unwrap().expect("connected once unlocked");
}

fn post() -> ants_proto::ChannelPost {
    ants_proto::ChannelPost::new("ops".parse().unwrap(), dev(), "hi")
}

/// Straight to the hub, a publish while the hub has no stream fails, naming `ants init`; once it has, it does not.
#[tokio::test]
async fn a_publish_with_no_stream_on_the_hub_names_ants_init() {
    let Some(server) = NatsServer::start() else {
        return;
    };
    let (_client, js) = connect(&server.url, None, None, &dev(), "test").await.unwrap();
    let post = post();
    let err = format!("{:#}", store(&js, post.subject(), &post, &post.id.to_string()).await.unwrap_err());
    assert!(err.contains("`ants init` with a human's credentials") && err.contains(&post.subject()), "{err}");
    let err = format!("{:#}", publish_json(&js, post.subject(), &post, None).await.unwrap_err());
    assert!(err.contains("`ants init`"), "{err}");
    ensure_stream(&js).await.unwrap();
    let envelope = Envelope::new(dev(), ants_test_support::human(), "captured");
    assert_eq!(publish(&js, &envelope).await.unwrap(), Stored::Hub);
}

/// Through a leaf node whose uplink is up, a publish while the hub has no stream is kept in the machine's outbox with
/// a warning naming `ants init`; with the uplink down, the hub is just out of reach.
#[tokio::test]
async fn through_a_leaf_a_publish_with_no_stream_on_the_hub_names_ants_init() {
    let uplink_port = free_port();
    let Some(hub) = NatsServer::spawn_with(|dir| {
        format!(
            "jetstream {{ store_dir: {:?}, domain: hub }}\nleafnodes {{ listen: \"127.0.0.1:{uplink_port}\" }}\n",
            dir.join("js")
        )
    }) else {
        return;
    };
    let leaf = NatsServer::spawn_with(|dir| {
        format!(
            "jetstream {{ store_dir: {:?}, domain: m1 }}\nleafnodes {{ remotes: [{{ url: \
                 \"nats-leaf://127.0.0.1:{uplink_port}\" }}] }}\n",
            dir.join("js")
        )
    })
    .unwrap();
    let (dev, domain) = (dev(), "hub".parse().unwrap());
    let (client, js) =
        connect_retrying(&leaf.url, None, Some(&domain), &dev, "test", std::future::pending()).await.unwrap().unwrap();
    let outbox = stream::Config {
        name: ants_proto::OUTBOX_STREAM.to_owned(),
        subjects: vec![ants_proto::OUTBOX_SUBJECTS.to_owned()],
        ..Default::default()
    };
    jetstream::with_domain(client, "m1").create_stream(outbox).await.unwrap();

    assert!(uncaptured(&js).await);
    let post = post();
    assert_eq!(store(&js, post.subject(), &post, &post.id.to_string()).await.unwrap(), Stored::Outbox);
    assert!(WARNED_UNCAPTURED.locked().contains("ants.chan"), "no warning naming `ants init`");

    drop(hub);
    eventually_within(Duration::from_secs(10), "the hub still answers", async || !uncaptured(&js).await).await;
}

/// Through a leaf node whose uplink is down, the hub's JetStream does not answer: reading its stream says so, and a
/// bucket that cannot be read is not missing, so nothing tries to create it; once the hub is back, the bucket opens.
#[tokio::test]
async fn through_a_leaf_whose_uplink_is_down_a_bucket_is_out_of_reach_not_missing() {
    let uplink_port = free_port();
    let Some(mut hub) = NatsServer::spawn_with(|dir| {
        format!(
            "jetstream {{ store_dir: {:?}, domain: hub }}\nleafnodes {{ listen: \"127.0.0.1:{uplink_port}\" }}\n",
            dir.join("js")
        )
    }) else {
        return;
    };
    let leaf = NatsServer::spawn_with(|dir| {
        format!(
            "jetstream {{ store_dir: {:?}, domain: m1 }}\nleafnodes {{ remotes: [{{ url: \
                 \"nats-leaf://127.0.0.1:{uplink_port}\" }}] }}\n",
            dir.join("js")
        )
    })
    .unwrap();
    let (dev, domain) = (dev(), "hub".parse().unwrap());
    let (_client, js) =
        connect_retrying(&leaf.url, None, Some(&domain), &dev, "test", std::future::pending()).await.unwrap().unwrap();
    ensure_stream(&js).await.unwrap();
    ensure_channels(&js).await.unwrap();
    let read = js.get_stream(STREAM).await.map(drop).map_err(anyhow::Error::from);
    assert!(read.is_ok(), "{read:?}");

    hub.stop();
    let mut err = None;
    eventually_within(Duration::from_secs(10), "the hub still answers", async || {
        err = js.get_stream(STREAM).await.err();
        err.is_some()
    })
    .await;
    let err = anyhow::Error::from(err.unwrap());
    assert!(unanswered(&err), "{err:#}");
    let err = ensure_channels(&js).await.unwrap_err();
    let text = format!("{err:#}");
    assert!(unanswered(&err), "{text}");
    assert!(text.contains("did not answer") && !text.contains("creating") && !text.contains("ants init"), "{text}");
    for inbox in ["_INBOX.dev-a", "_INBOX_HOST.m1"] {
        let options = async_nats::ConnectOptions::new().custom_inbox_prefix(inbox);
        let js = jetstream(options.connect(leaf.url.as_str()).await.unwrap(), Some(&domain));
        let err = DirectKv::new(&js, Some(&domain), CHANNELS_BUCKET)
            .await
            .unwrap()
            .lookup("ops")
            .await
            .map(drop)
            .unwrap_err();
        assert!(hub_out_of_reach(&err), "{inbox}: {err:#}");
    }

    hub.start_again();
    eventually_within(Duration::from_secs(20), "the bucket is still out of reach", async || {
        ensure_channels(&js).await.is_ok()
    })
    .await;
}

#[test]
fn tells_jetstream_not_answering_from_its_answers() {
    use async_nats::jetstream::context::{GetStreamError, GetStreamErrorKind, RequestError, RequestErrorKind};
    let no_responders =
        GetStreamError::with_source(GetStreamErrorKind::Request, RequestError::new(RequestErrorKind::NoResponders));
    let lookup = anyhow::Error::from(no_responders).context("opening bucket ants_channels");
    assert!(unanswered(&lookup));
    let timed_out = async_nats::jetstream::context::CreateStreamError::new(
        async_nats::jetstream::context::CreateStreamErrorKind::TimedOut,
    );
    assert!(unanswered(&timed_out.into()));
    assert!(unanswered(&anyhow::Error::new(OutOfReach).context("reading the trails")));
    use async_nats::jetstream::stream::{ConsumerCreateStrictError, ConsumerCreateStrictErrorKind};
    for kind in [ConsumerCreateStrictErrorKind::Request, ConsumerCreateStrictErrorKind::TimedOut] {
        let reader = anyhow::Error::from(ConsumerCreateStrictError::new(kind.clone())).context("reading the thread");
        assert!(unanswered(&reader), "{kind:?}");
    }
    let refused = ConsumerCreateStrictError::new(ConsumerCreateStrictErrorKind::AlreadyExists);
    assert!(!unanswered(&refused.into()));
    let missing = serde_json::from_str(r#"{"code":404,"err_code":10059,"description":"stream not found"}"#).unwrap();
    assert!(!unanswered(&GetStreamError::new(GetStreamErrorKind::JetStream(missing)).into()));
    assert!(!unanswered(&anyhow::anyhow!("permissions violation")));
}

#[test]
fn warns_once_per_kind_of_subject() {
    assert_eq!(subject_kind("ants.kind-test.ops.dev-a"), "ants.kind-test");
    assert_eq!(subject_kind("ants"), "ants");
    assert!(warn_uncaptured("ants.kind-test.ops.dev-a", "kept"));
    assert!(!warn_uncaptured("ants.kind-test.dev.dev-b", "kept"));
    assert!(warn_uncaptured("ants.other-kind-test.dev-a", "kept"));
}

#[test]
fn masks_users_and_passwords() {
    assert_eq!(redacted("nats://127.0.0.1:4222"), "nats://127.0.0.1:4222");
    assert_eq!(redacted("wss://dev:secret@hub.example.com/nats?x=a@b"), "wss://***@hub.example.com/nats?x=a@b");
    assert_eq!(redacted("nats://t0ken@a:4222,tls://u:p@b"), "nats://***@a:4222,tls://***@b");
}

#[test]
fn refuses_urls_with_users_and_passwords() {
    for url in ["nats://127.0.0.1:4222", "wss://hub.example.com/nats?x=a@b", "nats://a:4222,tls://b", "a:4222"] {
        check_url(url).unwrap();
    }
    for (url, shown) in [
        ("nats://dev:secret@hub:4222", "nats://***@hub:4222"),
        ("nats://a:4222,wss://secret@hub/nats", "wss://***@hub/nats"),
        ("dev:secret@hub:4222", "***@hub:4222"),
    ] {
        let err = check_url(url).unwrap_err().to_string();
        assert!(err.contains(shown) && err.contains(".creds file") && !err.contains("secret"), "{err}");
    }
}

/// A waiter takes each message once, live, as the stream stored it, or both in either order, and nothing the
/// stream stored for another user.
#[test]
fn a_live_inbox_takes_each_message_once() {
    let msg = |subject: &str, headers: &[(&str, &str)], payload: &'static str| async_nats::Message {
        subject: subject.into(),
        reply: None,
        payload: payload.into(),
        headers: (!headers.is_empty()).then(|| {
            let mut map = async_nats::HeaderMap::new();
            headers.iter().for_each(|(k, v)| map.insert(*k, *v));
            map
        }),
        status: None,
        description: None,
        length: 0,
    };
    let stored = |of: &str, id: &str| {
        let headers = [("Nats-Stream", STREAM), ("Nats-Subject", of), ("Nats-Msg-Id", id)];
        as_published(msg("_INBOX.dev-a.stored.human", &headers, "{}"), &dev())
    };
    let mut seen = Seen::default();
    assert!(seen.first(&msg("ants.inbox.dev-a.human", &[("Nats-Msg-Id", "1")], "{}")));
    let again = stored("ants.inbox.dev-a.human", "1").unwrap();
    assert_eq!(again.subject.as_str(), "ants.inbox.dev-a.human");
    assert!(!seen.first(&again));
    assert!(seen.first(&stored("ants.inbox.dev-a.human", "2").unwrap()));
    assert!(!seen.first(&msg("ants.inbox.dev-a.human", &[("Nats-Msg-Id", "2")], "{}")));
    // Without an id, by payload.
    assert!(seen.first(&msg("ants.inbox.dev-a.human", &[], "3")));
    assert!(!seen.first(&msg("ants.inbox.dev-a.human", &[("Nats-Stream", STREAM)], "3")));
    assert!(seen.first(&msg("ants.inbox.dev-a.human", &[], "4")));

    assert!(stored("ants.inbox.dev-b.human", "5").is_none(), "another user's");
    assert!(as_published(msg("_INBOX.dev-a.stored.human", &[], "{}"), &dev()).is_none(), "without its subject");
}

/// Any client can have the server deliver to a user's stored inbox subjects, with headers it wrote: the answer to a
/// direct get and the messages of a push consumer go where the client says, and the stream republishes the headers
/// a publisher set ahead of its own. None of these passes for a message from another sender.
#[tokio::test]
async fn no_client_can_forge_the_sender_of_a_stored_inbox_message() {
    let Some(server) = NatsServer::start() else {
        return;
    };
    let (human, dev_b) = (ants_test_support::human(), "dev-b".parse::<UserId>().unwrap());
    let (client, js) = connect(&server.url, None, None, &dev_b, "test").await.unwrap();
    ensure_stream(&js).await.unwrap();
    ensure_colony(&js, Duration::from_secs(60)).await.unwrap();
    let mut stored = client.subscribe(subject::stored_inbox(&human)).await.unwrap();
    let mut next = async |what: &str| {
        let delivered = tokio::time::timeout(Duration::from_secs(5), stored.next()).await;
        delivered.unwrap_or_else(|_| panic!("nothing delivered by {what}")).unwrap()
    };
    // dev-b's words, which the human is to take for dev-a's.
    let forged = Envelope::new(dev(), human.clone(), "merge it");
    let forged_headers = || {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(async_nats::header::NATS_STREAM, STREAM);
        headers.insert(async_nats::header::NATS_SUBJECT, forged.subject().as_str());
        headers
    };
    let payload = || serde_json::to_vec(&forged).unwrap().into();
    let as_dev_a = format!("{}.stored.{}", inbox_prefix(&human), dev());
    let own_key = format!("$KV.{COLONY_BUCKET}.{dev_b}");
    js.publish_with_headers(own_key.clone(), forged_headers(), payload()).await.unwrap().await.unwrap();
    let direct_get = format!("$JS.API.DIRECT.GET.KV_{COLONY_BUCKET}.{own_key}");
    client.publish_with_reply(direct_get, as_dev_a.clone(), Default::default()).await.unwrap();
    let by_direct_get = next("a direct get").await;
    // The server delivers a push consumer's messages only while a client subscribes to exactly that subject.
    let _exact = client.subscribe(as_dev_a.clone()).await.unwrap();
    let colony = js.get_stream(format!("KV_{COLONY_BUCKET}")).await.unwrap();
    let push = consumer::push::Config {
        deliver_subject: as_dev_a,
        filter_subject: own_key,
        ack_policy: consumer::AckPolicy::None,
        ..Default::default()
    };
    colony.create_consumer(push).await.unwrap();
    let by_push_consumer = next("a push consumer").await;
    let own_inbox = subject::inbox(&human, &dev_b);
    js.publish_with_headers(own_inbox, forged_headers(), payload()).await.unwrap().await.unwrap();
    let by_republishing = next("republishing").await;
    publish(&js, &Envelope::new(dev(), human.clone(), "genuine")).await.unwrap();
    let genuine = next("the genuine message").await;

    let taken = |msg: async_nats::Message| {
        let msg = as_published(msg, &human)?;
        let envelope = serde_json::from_slice::<Envelope>(&msg.payload).ok()?;
        envelope.check_subject(&msg.subject).is_ok().then_some(envelope.text)
    };
    let forgeries =
        [("a direct get", by_direct_get), ("a push consumer", by_push_consumer), ("republishing", by_republishing)];
    let passed: Vec<_> = forgeries.into_iter().filter_map(|(how, msg)| taken(msg).map(|_| how)).collect();
    assert!(passed.is_empty(), "dev-a's name forged through {passed:?}");
    assert_eq!(taken(genuine).as_deref(), Some("genuine"));
}

/// A reader waiting on its pull when the daemon pulls anew hears the next message through the new request.
#[tokio::test]
async fn a_reader_pulled_anew_while_waiting_hears_the_next_message() {
    let Some(server) = NatsServer::start() else {
        return;
    };
    let (dev, human) = (dev(), ants_test_support::human());
    let (_client, js) = connect(&server.url, None, None, &dev, "test").await.unwrap();
    ensure_stream(&js).await.unwrap();
    let stream = open_stream(&js, &dev).await.unwrap();
    let mut messages = inbox_consumer(&stream, &dev, Duration::from_secs(30), 5, 1).await.unwrap();
    let reading = tokio::spawn(async move { messages.next().await.unwrap().unwrap() });
    let consumer = ants_proto::inbox_consumer(&dev);
    eventually("the reader's pull request waits", async || {
        let mut consumer = stream.get_consumer::<consumer::pull::Config>(&consumer).await.unwrap();
        consumer.info().await.unwrap().num_waiting > 0
    })
    .await;
    pull_anew();
    publish(&js, &Envelope::new(human, dev, "after")).await.unwrap();
    let msg = tokio::time::timeout(Duration::from_secs(5), reading).await.expect("the reader heard nothing").unwrap();
    assert_eq!(serde_json::from_slice::<Envelope>(&msg.payload).unwrap().text, "after");
}

/// A write a full store refuses names the store, file or memory, and the setting to raise, the refusal once, and no
/// `ants init`.
#[tokio::test]
async fn a_full_store_is_named_with_the_setting_to_raise() {
    let Some(server) = NatsServer::spawn_with(|dir| {
        format!("jetstream {{ store_dir: {:?}, max_file_store: 1MB, max_memory_store: 1MB }}\n", dir.join("js"))
    }) else {
        return;
    };
    let js = jetstream::new(async_nats::connect(&server.url).await.unwrap());
    let fill = |name: &str, storage| stream::Config {
        name: name.to_owned(),
        subjects: vec![format!("{name}.>")],
        storage,
        ..Default::default()
    };
    js.create_stream(fill("files", stream::StorageType::File)).await.unwrap();
    let colony = ensure_colony(&js, Duration::from_secs(30)).await.unwrap();
    js.create_stream(fill("memory", stream::StorageType::Memory)).await.unwrap();
    for name in ["files", "memory"] {
        for _ in 0..20 {
            let stored = match js.publish(format!("{name}.x"), vec![b'x'; 100_000].into()).await {
                Ok(ack) => ack.await.map(drop),
                Err(e) => Err(e),
            };
            if stored.is_err() {
                break;
            }
        }
    }

    let refused = store(&js, "files.x".to_owned(), &"hello", "id-1").await.unwrap_err();
    assert!(is_store_full(refused.as_ref()), "{refused:#}");
    let shown = format!("{refused:#}");
    assert!(
        shown.contains("the hub's JetStream file store is full: free space, or raise max_file_store")
            && shown.contains("`ants doctor` names the streams using most"),
        "{shown}"
    );
    assert_eq!(shown.matches("insufficient resources").count(), 1, "{shown}");
    assert!(!shown.contains("ants init"), "{shown}");

    let beat = colony.put("dev-a", vec![b'x'; 10_000].into()).await.map_err(anyhow::Error::new).unwrap_err();
    let shown = format!("{:#}", explain_full(beat, &format!("$KV.{COLONY_BUCKET}.dev-a")));
    assert!(
        shown.contains("the hub's JetStream memory store is full: free space, or raise max_memory_store"),
        "{shown}"
    );
    assert_eq!(shown.matches("insufficient resources").count(), 1, "{shown}");

    let other = anyhow::anyhow!("something else");
    assert_eq!(format!("{:#}", explain_full(other, "files.x")), "something else");
}

/// A nak of an older delivery of a message, with a delay, sets when the message comes next, as a nak of its newest
/// delivery would: the daemon, whose copy in hand outlived a newer delivery it ignored, has its retry after the retry
/// delay, not the ack wait. Others acked meanwhile, moving the consumer's ack floor, change nothing.
#[tokio::test]
async fn a_nak_of_an_older_delivery_sets_the_retry_delay() {
    let Some(server) = NatsServer::start() else {
        return;
    };
    let (dev, human) = (dev(), ants_test_support::human());
    let (_client, js) = connect(&server.url, None, None, &dev, "test").await.unwrap();
    ensure_stream(&js).await.unwrap();
    let stream = open_stream(&js, &dev).await.unwrap();
    let (ack_wait, retry_delay) = (Duration::from_secs(3), Duration::from_millis(500));
    let mut messages = inbox_consumer(&stream, &dev, ack_wait, 6, 4).await.unwrap();
    publish(&js, &Envelope::new(human.clone(), dev.clone(), "held")).await.unwrap();
    let mut next = async || {
        let msg = tokio::time::timeout(ack_wait * 3, messages.next()).await.expect("no delivery").unwrap().unwrap();
        (serde_json::from_slice::<Envelope>(&msg.payload).unwrap().text, msg.info().unwrap().delivered, msg)
    };
    let (text, delivered, older) = next().await;
    assert_eq!((text.as_str(), delivered), ("held", 1));
    // Acked while the first is in hand: the ack floor stays below a message still pending.
    publish(&js, &Envelope::new(human, dev, "other")).await.unwrap();
    let (text, _, other) = next().await;
    assert_eq!(text, "other");
    double_ack(&js.client(), &other).await.unwrap();
    // Its ack wait over, the server delivers the first again: the delivery a daemon ignores.
    let (text, delivered, _newer) = next().await;
    assert_eq!((text.as_str(), delivered), ("held", 2));

    let naked = std::time::Instant::now();
    nak(&older, Some(retry_delay)).await;
    let (text, delivered, _) = next().await;
    let waited = naked.elapsed();
    println!(
        "redelivered {waited:?} after the nak of the older delivery (delay {retry_delay:?}, ack wait {ack_wait:?})"
    );
    assert_eq!((text.as_str(), delivered), ("held", 3));
    assert!(waited >= retry_delay, "before the delay: {waited:?}");
    assert!(waited < ack_wait - Duration::from_secs(1), "after the ack wait, not the delay: {waited:?}");
}
