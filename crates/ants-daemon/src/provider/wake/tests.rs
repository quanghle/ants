//! Tests of providers' wake requests: messages on the ant's threads or a new one, repeats sent once, retries under the
//! same id, refusals, the hourly cap, ants' own wakes on a new thread within that cap, only ants served here woken,
//! and a wake replacing another withdrawing it, a watcher's wake naming the wake it withdrew only when it did, an
//! own wake known sent by its record or by its message taken up, and recovery of a task wake stored before a stop
//! left it unstamped queued.

use std::sync::atomic::{AtomicBool, Ordering};

use agent_client_protocol::v1::schema::SessionId;
use ants_proto::DEFAULT_TURN_BUDGET;
use ants_proto::provider::{Capabilities, InitializeParams, InitializeResult, PROTOCOL_VERSION, Provider};
use ants_test_support::NatsServer;

use super::*;
use crate::bus;
use crate::pool::Stored;
use ants_test_support::user as p;

/// What a wake sent: the envelopes, as the outbox got them.
type Sent = Arc<Mutex<Vec<Envelope>>>;

struct Setup {
    _server: NatsServer,
    js: jetstream::Context,
    sent: Sent,
    /// Fails the next send once it stored the message, as a daemon stopping before it records the wake sent.
    fail_after_storing: Arc<AtomicBool>,
    sessions: SessionStore,
    /// A thread the ant has a session for.
    thread: ThreadId,
}

impl Setup {
    async fn start() -> Option<Self> {
        let server = NatsServer::start()?;
        let (_, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
        bus::ensure_stream(&js).await.unwrap();
        let sessions = SessionStore::memory();
        let thread = ThreadId::generate();
        let (session, cwd) = (SessionId::new("s1"), std::path::PathBuf::from("/"));
        let stored = Stored { session, harness: "fake".to_owned(), cwd, cloned: false, arrived: None };
        sessions.put(&thread, stored).await.unwrap();
        let sent = Sent::default();
        let fail_after_storing = Arc::new(AtomicBool::new(false));
        Some(Self { _server: server, js, sent, fail_after_storing, sessions, thread })
    }

    /// A waker of `ant` for provider `clock`, sending through the stream.
    async fn waker(&self, ant: &UserId) -> Waker {
        let (js, sent, fail) = (self.js.clone(), self.sent.clone(), self.fail_after_storing.clone());
        let outbox: Outbox = Arc::new(move |envelope: Envelope| {
            let (js, sent, fail) = (js.clone(), sent.clone(), fail.clone());
            Box::pin(async move {
                bus::publish(&js, &envelope).await?;
                sent.locked().push(envelope);
                if fail.swap(false, Ordering::SeqCst) {
                    anyhow::bail!("stopped");
                }
                Ok(())
            })
        });
        let marks = bus::ensure_attempts(&self.js, None, ant).await.unwrap();
        Waker::new(ant.clone(), "clock", outbox, self.sessions.clone(), marks, Owners::new(self.js.clone()))
    }

    fn sent(&self) -> Vec<Envelope> {
        self.sent.locked().clone()
    }

    async fn stored(&self) -> u64 {
        bus::ensure_stream(&self.js).await.unwrap().info().await.unwrap().state.messages
    }
}

fn request(ant: &UserId, thread: Option<&ThreadId>, id: &str) -> WakeRequest {
    WakeRequest {
        ant: ant.clone(),
        thread: thread.cloned(),
        text: "standup in 5".to_owned(),
        id: id.to_owned(),
        replaces: None,
        watcher: None,
    }
}

#[tokio::test]
async fn a_wake_on_a_thread_of_the_ant_is_a_message_to_it_from_its_provider() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-dev");
    let waker = setup.waker(&ant).await;
    let woken = waker.wake("clock", request(&ant, Some(&setup.thread), "r1")).await.unwrap();
    assert_eq!(woken.thread, setup.thread);
    let [sent] = setup.sent().try_into().unwrap();
    assert_eq!((&sent.from, &sent.to, &sent.thread_id), (&ant, &ant, &setup.thread));
    assert_eq!((sent.wake_provider(), sent.text.as_str()), (Some("clock"), "standup in 5"));
    assert_eq!(sent.wake_id(), Some("r1"), "the request's id, which names what it wakes for");
    assert_eq!(sent.turn_budget, DEFAULT_TURN_BUDGET, "a fresh budget, none of the thread's");
    assert_eq!(setup.stored().await, 1);
}

#[tokio::test]
async fn a_wake_without_a_thread_starts_one() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-new");
    let waker = setup.waker(&ant).await;
    let woken = waker.wake("clock", request(&ant, None, "r1")).await.unwrap();
    assert_ne!(woken.thread, setup.thread);
    let [sent] = setup.sent().try_into().unwrap();
    assert_eq!((&sent.thread_id, sent.owner.as_ref()), (&woken.thread, None));
}

#[tokio::test]
async fn a_repeated_wake_is_sent_once_and_names_the_same_thread() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-again");
    let waker = setup.waker(&ant).await;
    let first = waker.wake("clock", request(&ant, None, "r1")).await.unwrap();
    let again = waker.wake("clock", request(&ant, None, "r1")).await.unwrap();
    assert_eq!(again, first);
    let restarted = setup.waker(&ant).await;
    assert_eq!(restarted.wake("clock", request(&ant, None, "r1")).await.unwrap(), first, "remembered in the bucket");
    assert_eq!(setup.sent().len(), 1);
    let other = waker.wake("clock", request(&ant, None, "r2")).await.unwrap();
    assert_ne!(other, first, "another id wakes it again");
    assert_eq!(setup.sent().len(), 2);
}

#[tokio::test]
async fn a_wake_not_recorded_sent_is_sent_again_under_its_id() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-retry");
    let waker = setup.waker(&ant).await;
    setup.fail_after_storing.store(true, Ordering::SeqCst);
    let failed = waker.wake("clock", request(&ant, Some(&setup.thread), "r1")).await.unwrap_err();
    assert_eq!(failed.code, RpcError::UNAVAILABLE);
    let woken = waker.wake("clock", request(&ant, Some(&setup.thread), "r1")).await.unwrap();
    assert_eq!(woken.thread, setup.thread);
    let [first, second] = setup.sent().try_into().unwrap();
    assert_eq!(first.id, second.id);
    assert_eq!(setup.stored().await, 1, "the stream keeps one");
    waker.wake("clock", request(&ant, Some(&setup.thread), "r1")).await.unwrap();
    assert_eq!(setup.sent().len(), 2, "sent once recorded");
}

#[tokio::test]
async fn a_wake_the_ant_does_not_take_is_refused() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-refused");
    let waker = setup.waker(&ant).await;
    let refused = |request: WakeRequest, provider: &'static str| {
        let waker = &waker;
        async move { waker.wake(provider, request).await.unwrap_err().code }
    };
    let invalid = RpcError::INVALID_PARAMS;
    assert_eq!(refused(request(&ant, None, "r1"), "sense").await, invalid, "another provider's ant");
    let foreign = ThreadId::generate();
    let unknown = refused(request(&ant, Some(&foreign), "r1"), "clock").await;
    assert_eq!(unknown, RpcError::UNKNOWN_THREAD, "no thread of the ant");
    assert_eq!(refused(WakeRequest { text: " \n".to_owned(), ..request(&ant, None, "r1") }, "clock").await, invalid);
    let long = "x".repeat(MAX_WAKE_TEXT + 1);
    assert_eq!(refused(WakeRequest { text: long, ..request(&ant, None, "r1") }, "clock").await, invalid);
    assert_eq!(refused(request(&ant, None, ""), "clock").await, invalid);
    assert!(setup.sent().is_empty());
}

#[tokio::test]
async fn an_ant_is_woken_at_most_so_often_an_hour() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-often");
    let waker = setup.waker(&ant).await;
    for n in 0..WAKES_PER_HOUR {
        waker.wake("clock", request(&ant, None, &n.to_string())).await.unwrap();
    }
    let refused = waker.wake("clock", request(&ant, None, "over")).await.unwrap_err();
    assert_eq!(refused.code, RpcError::UNAVAILABLE);
    waker.wake("clock", request(&ant, None, "0")).await.expect("a repeat counts for nothing");
    assert_eq!(setup.sent().len(), WAKES_PER_HOUR);
}

#[tokio::test]
async fn ants_wakes_an_ant_on_a_new_thread_of_its_naming_within_the_cap_it_shares() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-own");
    let waker = Arc::new(setup.waker(&ant).await);
    let own = OwnWakes(waker.clone());
    let fresh = ThreadId::generate();
    assert_eq!(own.wake("task:sq-a:1:start", fresh.clone(), "start the task").await.unwrap(), fresh);
    assert_eq!(own.wake("task:sq-a:1:start", fresh.clone(), "start the task").await.unwrap(), fresh, "a repeat");
    let [sent] = setup.sent().try_into().unwrap();
    assert_eq!((&sent.from, &sent.to, &sent.thread_id), (&ant, &ant, &fresh));
    assert_eq!((sent.wake_provider(), sent.turn_budget), (Some(ANTS), DEFAULT_TURN_BUDGET));
    assert_eq!(sent.wake_id(), Some("task:sq-a:1:start"));
    for n in 1..WAKES_PER_HOUR {
        waker.wake("clock", request(&ant, None, &n.to_string())).await.unwrap();
    }
    assert!(!own.has_room(), "the provider's wakes and ants' count together");
    let refused = own.wake("task:sq-b:1:start", ThreadId::generate(), "start").await.unwrap_err();
    assert_eq!(refused.code, RpcError::UNAVAILABLE);
}

/// A provider that keeps the host ants hands it, and uses wake.
#[derive(Default)]
struct Clock {
    host: Mutex<Option<Arc<dyn Host>>>,
}

impl Provider for Clock {
    fn initialize(
        &self,
        params: InitializeParams,
        host: Arc<dyn Host>,
    ) -> BoxFuture<'_, Result<InitializeResult, RpcError>> {
        *self.host.locked() = Some(host);
        let info = ants_proto::provider::Info { name: "clock".to_owned(), version: "1".to_owned() };
        let capabilities = Capabilities { wake: true, ..Capabilities::NONE };
        Box::pin(std::future::ready(params.accept(&[PROTOCOL_VERSION], info, capabilities)))
    }
}

#[tokio::test]
async fn a_provider_wakes_only_the_ants_served_here() {
    let Some(setup) = Setup::start().await else { return };
    let clock = Arc::new(Clock::default());
    let served = Wakers::default();
    super::super::connect(clock.clone(), &served).await.expect("connects");
    let host = clock.host.locked().clone().unwrap();
    let ant = p("wake-served");
    let unserved = host.wake(request(&ant, None, "r1")).await.unwrap_err();
    assert_eq!(unserved.code, RpcError::UNAVAILABLE);
    let serving = register(&served, Arc::new(setup.waker(&ant).await));
    let woken = host.wake(request(&ant, None, "r1")).await.unwrap();
    assert_eq!(setup.sent()[0].thread_id, woken.thread);
    drop(serving);
    assert_eq!(host.wake(request(&ant, None, "r2")).await.unwrap_err().code, RpcError::UNAVAILABLE);
}

#[tokio::test]
async fn a_wake_replacing_another_withdraws_its_message_while_it_waits() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-replaces");
    let waker = setup.waker(&ant).await;
    waker.wake("clock", request(&ant, None, "w:1")).await.unwrap();
    let replacing = WakeRequest { replaces: Some("w:1".to_owned()), ..request(&ant, None, "w:2") };
    waker.wake("clock", replacing).await.unwrap();
    let [first, second] = setup.sent().try_into().unwrap();
    let marks = bus::ensure_attempts(&setup.js, None, &ant).await.unwrap();
    let found = crate::delivery::attempts::withdraw(&marks, &ant, &first.id, &p("someone"), None).await.unwrap();
    assert!(matches!(&found, Some(ants_proto::MessageMark::Withdrawn { by, .. }) if by == &ant), "{found:?}");
    let found = crate::delivery::attempts::withdraw(&marks, &ant, &second.id, &ant, None).await.unwrap();
    assert_eq!(found, None, "the replacing wake waits on");
}

/// The part of watcher `w`'s wake whose output is `output`, as a provider asks for it.
fn watched(output: &str, replaces: Option<Uuid>) -> WatchWake {
    WatchWake {
        id: "w".to_owned(),
        title: "CI of #7".to_owned(),
        done: false,
        output: Some(output.to_owned()),
        cut: false,
        replaces,
    }
}

/// Watcher `w`'s wake request `id`, replacing its request `replaces`.
fn watcher_request(ant: &UserId, id: &str, replaces: Option<&str>, output: &str) -> WakeRequest {
    let watcher = Some(watched(output, None));
    WakeRequest { replaces: replaces.map(str::to_owned), watcher, ..request(ant, None, id) }
}

#[tokio::test]
async fn a_watcher_s_wake_names_the_wake_it_withdrew_and_a_retry_names_it_again() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-watcher");
    let waker = setup.waker(&ant).await;
    waker.wake("clock", watcher_request(&ant, "w:1", None, "red")).await.unwrap();
    setup.fail_after_storing.store(true, Ordering::SeqCst);
    let replacing = watcher_request(&ant, "w:2", Some("w:1"), "green");
    waker.wake("clock", replacing.clone()).await.unwrap_err();
    waker.wake("clock", replacing).await.unwrap();
    let [first, second, retried] = setup.sent().try_into().unwrap();
    assert_eq!(first.wake_watcher(), Some(&watched("red", None)), "the first replaces none");
    assert_eq!(second.wake_watcher(), Some(&watched("green", Some(first.id))), "it withdrew the first");
    assert_eq!(Envelope { sent_at: second.sent_at, ..retried }, second, "the same message again");
    assert_eq!(setup.stored().await, 2, "the stream keeps one of each");
}

#[tokio::test]
async fn a_watcher_s_wake_names_no_wake_the_ant_took_up_already() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-taken");
    let waker = setup.waker(&ant).await;
    waker.wake("clock", watcher_request(&ant, "w:1", None, "red")).await.unwrap();
    let first = setup.sent()[0].clone();
    let marks = bus::ensure_attempts(&setup.js, None, &ant).await.unwrap();
    let started = MessageMark::Started { thread_id: first.thread_id.clone(), at: chrono::Utc::now() };
    let key = ants_proto::message_mark_key(&ant, &first.id);
    marks.put(&key, serde_json::to_vec(&started).unwrap()).await.unwrap();

    setup.fail_after_storing.store(true, Ordering::SeqCst);
    let replacing = watcher_request(&ant, "w:2", Some("w:1"), "green");
    waker.wake("clock", replacing.clone()).await.unwrap_err();
    // Had the retry withdrawn anew, it would win on a mark gone, as of a message held back to wait.
    marks.delete(&key).await.unwrap();
    waker.wake("clock", replacing).await.unwrap();
    let [_, second, retried] = setup.sent().try_into().unwrap();
    assert_eq!(second.wake_watcher(), Some(&watched("green", None)), "the first goes on");
    assert_eq!(retried.wake_watcher(), second.wake_watcher(), "a retry keeps what the first try found");
}

#[tokio::test]
async fn a_watcher_s_wake_names_no_wake_its_provider_claims_or_another_withdrew() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-claims");
    let waker = setup.waker(&ant).await;
    waker.wake("clock", watcher_request(&ant, "w:1", None, "red")).await.unwrap();
    let first = setup.sent()[0].clone();
    let claimed = Some(watched("green", Some(first.id)));
    waker.wake("clock", WakeRequest { watcher: claimed, ..request(&ant, None, "w:2") }).await.unwrap();
    assert_eq!(setup.sent()[1].wake_watcher(), Some(&watched("green", None)), "no request replaced, none withdrawn");

    let marks = bus::ensure_attempts(&setup.js, None, &ant).await.unwrap();
    crate::delivery::attempts::withdraw(&marks, &ant, &first.id, &p("alice"), None).await.unwrap();
    waker.wake("clock", watcher_request(&ant, "w:3", Some("w:1"), "amber")).await.unwrap();
    assert_eq!(setup.sent()[2].wake_watcher(), Some(&watched("amber", None)), "a human withdrew it");
}

#[tokio::test]
async fn a_watcher_s_wake_with_more_output_than_a_wake_carries_is_refused() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-long-output");
    let waker = setup.waker(&ant).await;
    let long = watcher_request(&ant, "w:1", None, &"x".repeat(MAX_WATCH_OUTPUT + 1));
    assert_eq!(waker.wake("clock", long).await.unwrap_err().code, RpcError::INVALID_PARAMS);
    let untitled = WakeRequest {
        watcher: Some(WatchWake { title: " ".to_owned(), ..watched("red", None) }),
        ..request(&ant, None, "w:1")
    };
    assert_eq!(waker.wake("clock", untitled).await.unwrap_err().code, RpcError::INVALID_PARAMS);
    assert!(setup.sent().is_empty());
}

#[tokio::test]
async fn recovery_leaves_a_local_wait_publish_in_progress() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-dev");
    let id = "task:sq-a:1:wait:2";
    let thread = &setup.thread;
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let waker = setup.waker(&ant).await;
    let outbox = {
        let (started, release, original) = (started.clone(), release.clone(), waker.outbox.clone());
        Arc::new(move |envelope| {
            let (started, release, original) = (started.clone(), release.clone(), original.clone());
            Box::pin(async move {
                started.notify_one();
                release.notified().await;
                original(envelope).await
            }) as BoxFuture<'static, anyhow::Result<()>>
        })
    };
    let wakes = OwnWakes(Arc::new(Waker { outbox, ..waker }));
    let first = wakes.wake(id, thread.clone(), "fired");
    let check = async {
        started.notified().await;
        assert!(wakes.wake(id, thread.clone(), "fired").await.is_err());
        let recovered = wakes
            .recover_wait(
                id,
                thread.clone(),
                "fired",
                None,
                (&setup.js, crate::stream::reading::Reading::daemon(false)),
                async || panic!("an in-flight local publish must not claim the retry"),
            )
            .await
            .unwrap();
        assert!(!recovered);
        assert_eq!(setup.stored().await, 0);
        release.notify_one();
    };
    let (sent, ()) = tokio::join!(first, check);
    sent.unwrap();
    assert_eq!(setup.stored().await, 1);
}

#[tokio::test]
async fn recovering_a_task_wait_keeps_its_message_and_position_after_a_lost_publish_ack() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-dev");
    let id = "task:sq-a:1:wait:2";
    let thread = &setup.thread;
    let wakes = OwnWakes(Arc::new(setup.waker(&ant).await));
    setup.fail_after_storing.store(true, Ordering::SeqCst);
    assert!(wakes.wake(id, thread.clone(), "fired").await.is_err());
    assert_eq!(setup.stored().await, 1);

    let restarted = OwnWakes(Arc::new(setup.waker(&ant).await));
    assert!(restarted.wake(id, thread.clone(), "fired").await.is_err());
    assert_eq!(setup.sent().len(), 1, "ordinary dispatch defers an ambiguous publish to reconciliation");
    let progress = restarted.progress();
    let now = chrono::Utc::now();
    assert!(progress.record(id, Stage::Reconciled, now).await.unwrap());
    restarted
        .recover_wait(
            id,
            thread.clone(),
            "fired",
            None,
            (&setup.js, crate::stream::reading::Reading::daemon(false)),
            async || Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(setup.stored().await, 1, "the stream kept the original envelope");
    let sent = setup.sent();
    assert_eq!(sent.len(), 1, "an envelope already in the stream is not republished");
    assert!(!wakes.progress().record(id, Stage::Reconciled, now).await.unwrap());
    let record = progress.get(id).await.unwrap().unwrap();
    assert_eq!(record.reconcile_attempts, 1);
    assert!(record.queued_at.is_some());
}

#[tokio::test]
async fn a_recovery_stores_a_wake_when_the_original_publish_never_reached_jetstream() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-dev");
    let id = "task:sq-a:1:wait:2";
    let thread = &setup.thread;
    let waker = setup.waker(&ant).await;
    let original = Arc::new(Mutex::new(None));
    let capture = original.clone();
    let missing = OwnWakes(Arc::new(Waker {
        outbox: Arc::new(move |envelope| {
            *capture.locked() = Some(envelope.id);
            Box::pin(async { anyhow::bail!("publish interrupted before reaching the server") })
        }),
        ..waker
    }));
    assert!(missing.wake(id, thread.clone(), "fired").await.is_err());
    assert_eq!(setup.stored().await, 0);

    let unavailable = NatsServer::start().expect("a second isolated server");
    let (_, unknown) = bus::connect(&unavailable.url, None, None, &ant, "unavailable hub").await.unwrap();
    let restarted = OwnWakes(Arc::new(setup.waker(&ant).await));
    let progress = restarted.progress();
    assert!(progress.record(id, Stage::Reconciled, chrono::Utc::now()).await.unwrap());
    assert!(
        restarted
            .recover_wait(
                id,
                thread.clone(),
                "fired",
                None,
                (&unknown, crate::stream::reading::Reading::daemon(false)),
                async || Ok(true)
            )
            .await
            .is_err()
    );
    assert_eq!(setup.stored().await, 0, "an uncertain probe cannot authorize publishing");
    restarted
        .recover_wait(
            id,
            thread.clone(),
            "fired",
            None,
            (&setup.js, crate::stream::reading::Reading::daemon(false)),
            async || Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(setup.stored().await, 1);
    assert_eq!(Some(setup.sent()[0].id), *original.locked());
}

#[tokio::test]
async fn the_sent_shortcut_does_not_create_queue_evidence() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-dev");
    let id = "task:sq-a:1:wait:2";
    let wakes = OwnWakes(Arc::new(setup.waker(&ant).await));
    wakes.wake(id, setup.thread.clone(), "fired").await.unwrap();
    wakes.0.marks.delete(ants_proto::wake_record_key(&ant, id)).await.unwrap();
    wakes.wake(id, setup.thread.clone(), "fired").await.unwrap();
    assert_eq!(setup.stored().await, 1);
    assert!(wakes.progress().get(id).await.unwrap().is_none_or(|wake| wake.queued_at.is_none()));
}

/// A daemon stopping after the stream stored a wait's wake but before stamping it queued, its mark recorded sent or
/// not, leaves no gap: recovery finds the wake in the stream, dates its queueing from there and sends nothing again.
#[tokio::test]
async fn a_wake_stored_but_never_stamped_queued_is_dated_from_the_stream_by_recovery() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-dev");
    let wakes = OwnWakes(Arc::new(setup.waker(&ant).await));
    for (n, sent) in [(2, true), (3, false)] {
        let id = format!("task:sq-a:1:wait:{n}");
        // Unsent: the stream stored the wake, and the daemon stopped before recording it sent.
        setup.fail_after_storing.store(!sent, Ordering::SeqCst);
        assert_eq!(wakes.wake(&id, setup.thread.clone(), "fired").await.is_ok(), sent);
        let progress = wakes.progress();
        wakes.0.marks.delete(ants_proto::wake_record_key(&ant, &id)).await.unwrap();
        progress.discover(&id).await;
        let record = progress.get(&id).await.unwrap().unwrap();
        assert!(record.queued_at.is_none(), "as a stop leaves it");

        let stopped = chrono::Utc::now();
        let restarted = OwnWakes(Arc::new(setup.waker(&ant).await));
        let reading = (&setup.js, crate::stream::reading::Reading::daemon(false));
        let recovered = restarted
            .recover_wait(&id, setup.thread.clone(), "fired", None, reading, async || panic!("no retry"))
            .await
            .unwrap();
        assert!(recovered, "mark sent: {sent}");
        let queued = restarted.progress().get(&id).await.unwrap().unwrap().queued_at.unwrap();
        assert!(queued <= stopped, "dated from the stream, not the recovery");
    }
    assert_eq!((setup.sent().len(), setup.stored().await), (2, 2), "each sent once");
}

/// An own wake whose record of the send failed after the publish counts as sent once its message is taken up.
#[tokio::test]
async fn an_own_wake_left_recorded_unsent_counts_as_sent_once_its_message_is_taken_up() {
    let Some(setup) = Setup::start().await else { return };
    let ant = p("wake-unrecorded");
    let own = OwnWakes(Arc::new(setup.waker(&ant).await));
    let thread = own.wake("review-wake", ThreadId::generate(), "the review fired").await.unwrap();
    assert!(own.sent_at("review-wake").await.unwrap().is_some(), "recorded sent");

    let key = mark_key(&ant, ANTS, "review-wake");
    let (mark, _) = own.0.read_mark(&key).await.unwrap().0.unwrap();
    let message = mark.message;
    own.0.put_mark(&key, &Mark { sent: false, ..mark }).await.unwrap();
    assert_eq!(own.sent_at("review-wake").await.unwrap(), None, "unsent, its message not taken up");

    let started = MessageMark::Started { thread_id: thread, at: chrono::Utc::now() };
    let message_key = ants_proto::message_mark_key(&ant, &message);
    own.0.marks.put(&message_key, serde_json::to_vec(&started).unwrap()).await.unwrap();
    assert!(own.sent_at("review-wake").await.unwrap().is_some(), "its message was taken up");
}
