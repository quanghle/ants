//! The colony against a real nats-server: entries appear, refresh, leave on a clean stop and expire after a crash.

#![cfg_attr(
    target_os = "macos",
    allow(linker_messages, reason = "a test binary's unwind tables outgrow what ld64 encodes compactly (16 MB)")
)]
#![expect(clippy::disallowed_methods, reason = "tests read and hear as they please")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use ants_daemon::bus;
use ants_daemon::colony::{self, Beats, Registration, Workload};
use ants_proto::{Activity, ColonyEntry, MemoryLow, SignInNeeded};
use ants_test_support::{NatsServer as Server, colony_entry, eventually_within};
use async_nats::jetstream::kv;

fn entry(ant: &str) -> ColonyEntry {
    entry_on(ant, "test")
}

/// An entry of a daemon run of its own on `machine`.
fn entry_on(ant: &str, machine: &str) -> ColonyEntry {
    static RUNS: AtomicUsize = AtomicUsize::new(0);
    ColonyEntry {
        instance: format!("run-{}", RUNS.fetch_add(1, Ordering::Relaxed)),
        capabilities: vec!["rust".to_owned()],
        whoami: Some("Maintain the Rust backend.".to_owned()),
        ..colony_entry(ant, machine)
    }
}

async fn read(kv: &kv::Store, ant: &str) -> Option<ColonyEntry> {
    kv.get(ant).await.unwrap().map(|v| serde_json::from_slice(&v).unwrap())
}

#[tokio::test]
async fn entries_refresh_leave_and_expire() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let ttl = Duration::from_secs(1);
    let kv = bus::ensure_colony(&js, ttl).await.unwrap();
    let config = js.get_stream("KV_ants_colony").await.unwrap().cached_info().config.clone();
    assert!(!config.allow_rollup, "the colony is created denying rollups");
    let beat = Duration::from_millis(150);

    // Heartbeats outlive the TTL, then a clean stop removes the entry at once.
    let a = Registration::start(kv.clone(), entry("dev-a"), beat).await.unwrap();
    let first = read(&kv, "dev-a").await.expect("dev-a registered");
    assert_eq!(first.capabilities, ["rust"]);
    assert_eq!(first.whoami.as_deref(), Some("Maintain the Rust backend."));
    // The TTL is what the test is about: a real wait past it.
    tokio::time::sleep(ttl + Duration::from_millis(500)).await;
    let later = read(&kv, "dev-a").await.expect("heartbeats keep dev-a listed");
    assert!(later.heartbeat_at > first.heartbeat_at);
    assert_eq!(later.started_at, first.started_at);
    assert_eq!(later.whoami, first.whoami);
    a.deregister().await;
    assert!(read(&kv, "dev-a").await.is_none());

    // A daemon that dies just stops beating; its entry expires after the TTL.
    let b = Registration::start(kv.clone(), entry("dev-b"), beat).await.unwrap();
    drop(b);
    assert!(read(&kv, "dev-b").await.is_some());
    let start = Instant::now();
    eventually_within(ttl * 10, "dev-b unlisted", async || read(&kv, "dev-b").await.is_none()).await;
    let gone_after = start.elapsed();
    assert!(gone_after >= ttl - Duration::from_millis(500), "expired too early: {gone_after:?}");

    // An existing bucket keeps its max age.
    let reopened = bus::ensure_colony(&js, Duration::from_secs(60)).await.unwrap();
    assert_eq!(reopened.status().await.unwrap().max_age(), ttl);
}

#[tokio::test]
async fn listing_gives_every_entry_by_ant() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let kv = bus::ensure_colony(&js, Duration::from_secs(30)).await.unwrap();
    assert!(colony::list_entries(&kv).await.unwrap().is_empty());

    let beat = Duration::from_secs(10);
    let _b = Registration::start(kv.clone(), entry("dev-b"), beat).await.unwrap();
    let _a = Registration::start(kv.clone(), entry("dev-a"), beat).await.unwrap();
    kv.put("junk", "not an entry".into()).await.unwrap();
    let listed: Vec<_> = colony::list_entries(&kv).await.unwrap().into_iter().map(|e| e.ant.to_string()).collect();
    assert_eq!(listed, ["dev-a", "dev-b"]);
}

/// Poll until `ant`'s entry shows `activity`, or fail after `limit`.
async fn wait_activity(kv: &kv::Store, ant: &str, activity: Activity, limit: Duration) -> ColonyEntry {
    let mut entry = None;
    let shows = async || {
        let read = read(kv, ant).await.expect("listed");
        entry.insert(read).activity == activity
    };
    eventually_within(limit, &format!("{ant} {activity:?}"), shows).await;
    entry.expect("read")
}

#[tokio::test]
async fn turning_working_or_idle_shows_before_the_next_beat() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let kv = bus::ensure_colony(&js, Duration::from_secs(30)).await.unwrap();
    let workload = Arc::new(Workload::default());
    workload.set_harnesses(1);
    let beat = Duration::from_secs(60);
    let _a = Registration::start_with(
        kv.clone(),
        entry("dev-a"),
        beat,
        Beats { workload: Some(workload.clone()), ..Beats::default() },
    )
    .await
    .unwrap();
    let first = read(&kv, "dev-a").await.unwrap();
    assert_eq!((first.activity, first.handling, first.harnesses), (Activity::Idle, 0, 1));

    let working = workload.working();
    let busy = wait_activity(&kv, "dev-a", Activity::Working, Duration::from_secs(5)).await;
    assert_eq!(busy.handling, 1);
    drop(working);
    wait_activity(&kv, "dev-a", Activity::Idle, Duration::from_secs(5)).await;
}

/// Poll until `ant`'s entry shows `signed_out`, or fail after `limit`.
async fn wait_signed_out(kv: &kv::Store, ant: &str, signed_out: Option<&SignInNeeded>, limit: Duration) {
    let what = format!("{ant} signed out as {signed_out:?}");
    let shows = async || read(kv, ant).await.expect("listed").signed_out.as_ref() == signed_out;
    eventually_within(limit, &what, shows).await;
}

#[tokio::test]
async fn a_signed_out_harness_shows_until_it_signs_in_before_the_next_beat() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let kv = bus::ensure_colony(&js, Duration::from_secs(30)).await.unwrap();
    let workload = Arc::new(Workload::default());
    let beat = Duration::from_secs(60);
    let _a = Registration::start_with(
        kv.clone(),
        entry("dev-a"),
        beat,
        Beats { workload: Some(workload.clone()), ..Beats::default() },
    )
    .await
    .unwrap();
    assert_eq!(read(&kv, "dev-a").await.unwrap().signed_out, None);

    let out = SignInNeeded { since: chrono::Utc::now(), sign_in: Some("copilot login".to_owned()) };
    workload.set_signed_out(Some(out.clone()));
    wait_signed_out(&kv, "dev-a", Some(&out), Duration::from_secs(5)).await;
    workload.set_signed_out(None);
    wait_signed_out(&kv, "dev-a", None, Duration::from_secs(5)).await;
}

#[tokio::test]
async fn memory_turning_low_or_recovering_shows_before_the_next_beat() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let kv = bus::ensure_colony(&js, Duration::from_secs(30)).await.unwrap();
    let workload = Arc::new(Workload::default());
    let beat = Duration::from_secs(60);
    let _a = Registration::start_with(
        kv.clone(),
        entry("dev-a"),
        beat,
        Beats { workload: Some(workload.clone()), ..Beats::default() },
    )
    .await
    .unwrap();
    assert_eq!(read(&kv, "dev-a").await.unwrap().memory_low, None);

    let limit = Duration::from_secs(5);
    let low = Some(MemoryLow { since: chrono::Utc::now(), available: 900 << 20, max_harnesses: 1 });
    workload.set_memory_low(low.clone());
    eventually_within(limit, "dev-a low on memory", async || {
        read(&kv, "dev-a").await.expect("listed").memory_low == low
    })
    .await;
    workload.set_memory_low(None);
    let recovered = async || read(&kv, "dev-a").await.expect("listed").memory_low.is_none();
    eventually_within(limit, "dev-a recovered", recovered).await;
}

/// The built-in messenger waits while another daemon serves the messenger, on this machine or another, takes over once
/// that one stops, and of two daemons starting at once only one goes ahead.
#[tokio::test]
async fn the_builtin_messenger_waits_for_another_daemons_messenger() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let kv = bus::ensure_colony(&js, Duration::from_secs(30)).await.unwrap();
    let every = Duration::from_millis(20);

    let mut here = entry_on("messenger", "here");
    colony::wait_for_turn(&kv, &mut here, every).await.unwrap();
    assert_eq!(read(&kv, "messenger").await.map(|e| e.machine).as_deref(), Some("here"), "nobody served it");
    colony::wait_for_turn(&kv, &mut here, every).await.unwrap();
    assert_eq!(read(&kv, "messenger").await.unwrap().instance, here.instance, "its own entry");
    let mut neighbour = entry_on("messenger", "here");
    let blocked = tokio::time::timeout(every * 5, colony::wait_for_turn(&kv, &mut neighbour, every)).await;
    assert!(blocked.is_err(), "started while another daemon on the same machine serves the messenger");
    kv.delete("messenger").await.unwrap();

    let there = Registration::start(kv.clone(), entry_on("messenger", "there"), Duration::from_secs(10)).await.unwrap();
    let waiting = tokio::spawn({
        let kv = kv.clone();
        async move { colony::wait_for_turn(&kv, &mut here, every).await }
    });
    // Nothing tells that a daemon does not go ahead: a real wait over a few of its looks.
    tokio::time::sleep(every * 5).await;
    assert!(!waiting.is_finished(), "started while another machine serves the messenger");
    assert_eq!(read(&kv, "messenger").await.unwrap().machine, "there");
    there.deregister().await;
    tokio::time::timeout(Duration::from_secs(5), waiting).await.expect("took over").unwrap().unwrap();
    assert_eq!(read(&kv, "messenger").await.unwrap().machine, "here");
    kv.delete("messenger").await.unwrap();

    let racing = |machine: &str| {
        let (kv, mut entry) = (kv.clone(), entry_on("messenger", machine));
        tokio::spawn(async move { colony::wait_for_turn(&kv, &mut entry, every).await })
    };
    let (a, b) = (racing("a"), racing("b"));
    let either = async || a.is_finished() || b.is_finished();
    eventually_within(Duration::from_secs(5), "one of two daemons starting at once going ahead", either).await;
    // As above, a real wait over a few looks.
    tokio::time::sleep(every * 5).await;
    assert!(a.is_finished() != b.is_finished(), "exactly one of two daemons starting at once goes ahead");
    a.abort();
    b.abort();
}

/// A daemon waiting for its turn reckons when the entry expires from its last put, the colony leaving no marker of an
/// expiry, so it takes over soon after the expiry, without looking at the colony every `every`.
#[tokio::test]
async fn a_waiting_daemon_takes_over_as_soon_as_the_entry_expires() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let ttl = Duration::from_secs(1);
    let kv = bus::ensure_colony(&js, ttl).await.unwrap();

    let there = Registration::start(kv.clone(), entry_on("messenger", "there"), Duration::from_secs(60)).await;
    let put_at = Instant::now();
    drop(there.unwrap());
    let mut here = entry_on("messenger", "here");
    let every = Duration::from_secs(60);
    // How soon nats-server expires the entry varies; any takeover well before `every` came from the reckoning.
    tokio::time::timeout(ttl * 10, colony::wait_for_turn(&kv, &mut here, every)).await.expect("took over").unwrap();
    let took = put_at.elapsed();
    assert!(took >= ttl - Duration::from_millis(500), "took over before the entry expired: {took:?}");
    assert_eq!(read(&kv, "messenger").await.unwrap().instance, here.instance);
}

/// While heartbeats keep the entry, a waiting daemon reckons its expiry anew from each put its watch shows, and takes
/// over soon after the last one's.
#[tokio::test]
async fn a_waiting_daemon_takes_over_soon_after_the_last_heartbeat() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let ttl = Duration::from_secs(1);
    let kv = bus::ensure_colony(&js, ttl).await.unwrap();

    let there = Registration::start(kv.clone(), entry_on("messenger", "there"), Duration::from_millis(150)).await;
    let mut here = entry_on("messenger", "here");
    let waiting = tokio::spawn({
        let kv = kv.clone();
        async move { colony::wait_for_turn(&kv, &mut here, Duration::from_secs(60)).await.map(|_| here) }
    });
    // The TTL is what the test is about: a real wait past it, the heartbeats coming.
    tokio::time::sleep(ttl * 2).await;
    assert!(!waiting.is_finished(), "waits while the heartbeats come");
    drop(there.unwrap());
    let stopped = Instant::now();
    let here = tokio::time::timeout(ttl * 5, waiting).await.expect("took over").unwrap().unwrap();
    let took = stopped.elapsed();
    assert!(took >= ttl - Duration::from_millis(500), "took over before the entry expired: {took:?}");
    assert!(took < ttl * 3, "took over long after the entry expired: {took:?}");
    assert_eq!(read(&kv, "messenger").await.unwrap().instance, here.instance);
}

/// Poll until `registration` is lost, or fail after `limit`.
async fn wait_lost(registration: &Registration, limit: Duration) {
    tokio::time::timeout(limit, registration.lost()).await.expect("handed over");
    assert!(registration.is_lost());
}

/// A held messenger entry is handed over as soon as another daemon puts the entry, such as one serving a listed
/// messenger, and its daemon then leaves that daemon's entry alone; the built-in messenger takes over again once that
/// daemon stops.
#[tokio::test]
async fn the_builtin_messenger_hands_over_to_a_messenger_started_later() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let kv = bus::ensure_colony(&js, Duration::from_secs(30)).await.unwrap();
    let every = Duration::from_millis(20);
    // No heartbeat comes during the test: the watch of the entry does it all.
    let beat = Duration::from_secs(60);

    let mut builtin = entry_on("messenger", "here");
    let revision = colony::wait_for_turn(&kv, &mut builtin, every).await.unwrap();
    let held = Registration::hold(kv.clone(), builtin.clone(), revision, beat, Beats::default()).await.unwrap();

    // Deleted under it, the entry is put back at once.
    kv.delete("messenger").await.unwrap();
    let put_back = async || read(&kv, "messenger").await.is_some_and(|e| e.instance == builtin.instance);
    eventually_within(Duration::from_secs(5), "messenger entry put back", put_back).await;
    assert!(!held.is_lost());

    // A listed messenger, here on the same machine, puts its entry regardless.
    let listed = entry_on("messenger", "here");
    let explicit = Registration::start(kv.clone(), listed.clone(), Duration::from_secs(10)).await.unwrap();
    wait_lost(&held, Duration::from_secs(2)).await;
    held.deregister().await;
    assert_eq!(read(&kv, "messenger").await.unwrap().instance, listed.instance, "left the other daemon's entry");

    // Once the listed messenger stops, the built-in messenger, waiting again, takes over.
    let mut again = entry_on("messenger", "here");
    let waiting = tokio::spawn({
        let kv = kv.clone();
        async move { colony::wait_for_turn(&kv, &mut again, every).await.map(|_| again) }
    });
    // As above, a real wait over a few looks.
    tokio::time::sleep(every * 5).await;
    assert!(!waiting.is_finished(), "started while the listed messenger serves");
    explicit.deregister().await;
    let again = tokio::time::timeout(Duration::from_secs(5), waiting).await.expect("took over").unwrap().unwrap();
    assert_eq!(read(&kv, "messenger").await.unwrap().instance, again.instance);
}

/// Of two daemons that each put the messenger's entry in turn, only the one whose put is the latest keeps serving:
/// one whose entry went away and was put by another daemon (as after its heartbeats stopped for the TTL) finds that
/// entry at its next put and hands over.
#[tokio::test]
async fn of_two_builtin_messengers_only_the_latest_put_serves() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let kv = bus::ensure_colony(&js, Duration::from_secs(30)).await.unwrap();
    let (every, beat) = (Duration::from_millis(100), Duration::from_millis(200));

    let mut a = entry_on("messenger", "here");
    let stale = colony::wait_for_turn(&kv, &mut a, every).await.unwrap();
    kv.delete("messenger").await.unwrap();
    let mut b = entry_on("messenger", "here");
    let revision = colony::wait_for_turn(&kv, &mut b, every).await.unwrap();
    let b_held = Registration::hold(kv.clone(), b.clone(), revision, beat, Beats::default()).await.unwrap();

    let first = read(&kv, "messenger").await.unwrap();

    let a_held = Registration::hold(kv.clone(), a, stale, beat, Beats::default()).await.unwrap();
    assert!(a_held.is_lost(), "its entry was put by another daemon");
    a_held.deregister().await;
    let mut later = None;
    let newer = async || {
        later = read(&kv, "messenger").await.filter(|e| e.heartbeat_at > first.heartbeat_at);
        later.is_some()
    };
    eventually_within(Duration::from_secs(5), "a newer messenger heartbeat", newer).await;
    let later = later.unwrap();
    assert_eq!(later.instance, b.instance, "its heartbeats go on");
    assert!(!b_held.is_lost());
}

/// Over a server taking no credentials, a daemon's heartbeats create the colony again when nats-server lost it, as a
/// restart drops the buckets held in memory, and put their entries in it: one listed regardless and one held.
#[tokio::test]
async fn heartbeats_create_a_lost_colony_again() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let kv = bus::ensure_colony(&js, Duration::from_secs(30)).await.unwrap();
    let beat = Duration::from_millis(200);

    let _listed = Registration::start_with(
        kv.clone(),
        entry("dev-a"),
        beat,
        Beats { recreate: Some(js.clone()), ..Beats::default() },
    )
    .await
    .unwrap();
    let mut messenger = entry_on("messenger", "here");
    let revision = colony::wait_for_turn(&kv, &mut messenger, beat).await.unwrap();
    let held = Registration::hold(
        kv.clone(),
        messenger,
        revision,
        beat,
        Beats { recreate: Some(js.clone()), ..Beats::default() },
    )
    .await
    .unwrap();

    js.delete_key_value(ants_proto::COLONY_BUCKET).await.unwrap();
    let listed_again = async || {
        let Ok(kv) = js.get_key_value(ants_proto::COLONY_BUCKET).await else { return false };
        read(&kv, "dev-a").await.is_some() && read(&kv, "messenger").await.is_some()
    };
    eventually_within(Duration::from_secs(10), "both entries put in a new colony", listed_again).await;
    assert!(!held.is_lost(), "its own entry, put again");
}

/// The ERROR and INFO lines logged, as `LEVEL message`.
#[derive(Clone, Default)]
struct Logged(Arc<std::sync::Mutex<Vec<String>>>);

impl Logged {
    fn has(&self, start: &str) -> bool {
        self.0.lock().unwrap().iter().any(|l| l.starts_with(start))
    }
}

impl tracing::Subscriber for Logged {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::INFO && metadata.target().starts_with("ants_daemon::bus::outage")
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut line = event.metadata().level().to_string();
        event.record(&mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
            if field.name() == "message" {
                line = format!("{line} {value:?}");
            }
        });
        self.0.lock().unwrap().push(line);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Through a leaf node whose uplink to the hub is down, the heartbeats go unanswered while the leaf node answers:
/// past the threshold the outage watch logs one ERROR naming what carries the uplink, and an INFO once the hub is back.
#[tokio::test]
async fn heartbeats_unanswered_behind_a_leaf_whose_hub_is_down_get_one_error_then_an_info() {
    let uplink_port = ants_test_support::free_port();
    let hub_conf = move |dir: &std::path::Path| {
        format!(
            "jetstream {{ store_dir: {:?}, domain: hub }}\nleafnodes {{ listen: \"127.0.0.1:{uplink_port}\" }}\n",
            dir.join("js")
        )
    };
    let Some(mut hub) = Server::spawn_with(hub_conf) else { return };
    let leaf = Server::spawn_with(|dir| {
        format!(
            "jetstream {{ store_dir: {:?}, domain: m1 }}\nleafnodes {{ remotes: [{{ url: \
             \"nats-leaf://127.0.0.1:{uplink_port}\" }}] }}\n",
            dir.join("js")
        )
    })
    .unwrap();
    let logged = Logged::default();
    let _logging = tracing::subscriber::set_default(logged.clone());
    let runs = |_: &str, of: bus::outage::Of| (of == bus::outage::Of::JetStream).then(|| "the uplink, here".to_owned());
    let _watching = bus::outage::watch(Duration::from_millis(500), runs);
    let (human, domain) = (ants_test_support::human(), "hub".parse().unwrap());
    let connecting = bus::connect_retrying(&leaf.url, None, Some(&domain), &human, "test", std::future::pending());
    let (_client, js) = connecting.await.unwrap().unwrap();
    let kv = bus::ensure_colony(&js, Duration::from_secs(30)).await.unwrap();
    let answers = Some(bus::outage::Reporter::jetstream(&leaf.url));
    // The hub's restart loses the buckets held in memory, the colony among them: the heartbeats create them again.
    let beats = Beats { answers, recreate: Some(js.clone()), ..Beats::default() };
    let _a = Registration::start_with(kv, entry("dev-a"), Duration::from_millis(200), beats).await.unwrap();

    hub.stop();
    let error = "ERROR JetStream does not answer through the NATS server for over 500ms";
    eventually_within(Duration::from_secs(20), "the ERROR", async || logged.has(error)).await;
    assert!(logged.has(&format!("{error}, as when a leaf node's uplink to the hub is down: the uplink, here")));
    hub.start_again();
    let info = "INFO JetStream answers again";
    eventually_within(Duration::from_secs(30), "the INFO", async || logged.has(info)).await;
    let lines = logged.0.lock().unwrap().clone();
    assert_eq!(lines.iter().filter(|l| l.starts_with("ERROR")).count(), 1, "{lines:#?}");
}
