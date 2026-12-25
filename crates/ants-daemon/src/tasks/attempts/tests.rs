//! Tests of the attempts as a daemon keeps them, over a server with the task board: a turn ending with nothing
//! declared prompts the ant once more, then marks the task stalled, once per attempt even across a restart; a turn
//! that declared, or that a human or a steering message cut, needs nothing, even when its wait fired before its end
//! was handled, and neither does one prompted before the live attempt started; a capped one stalls; an attempt whose
//! daemon is gone ends lost, a change under it is refused, and the dispatcher starts the task again on its thread,
//! naming the branch the lost attempt recorded; an attempt of another daemon still live is left to it; one its
//! daemon's orderly stop cut, as the stop note it left says, ends interrupted with no miss, through a restart and two
//! reload drains, while one with no note, or started after the note, still ends lost; an unread prior note is not
//! overwritten and separate fence evidence reaches the next daemon; a message never answered ends the attempt lost.

use std::sync::Arc;

use ants_proto::{
    AttemptEnd, Branch, COLONY_TTL, Envelope, TASK_QUEUE_BUCKET, TASKS_BUCKET, TaskId, TaskState, WaitKind, WaitSpec,
    subject,
};
use ants_test_support::{NatsServer, user as p};
use async_nats::jetstream;
use futures::StreamExt as _;
use tokio::sync::watch;

use super::*;
use crate::bus::{self, relayed};
use crate::pool::SessionStore;
use crate::tasks::keeper::Asker;
use crate::tasks::keeper::tests::{applied, bus_with_board, create, human};

mod review_wake;

/// How long a test waits for what it expects to happen: a bound on failing, not a time to let anything happen.
pub(crate) const BOUND: Duration = Duration::from_secs(10);

/// How long a test leaves a loop alone to show that it does not act: an absence can only be shown by waiting, and the
/// loops under test take their passes within milliseconds.
pub(crate) async fn quiet() {
    tokio::time::sleep(Duration::from_millis(150)).await;
}

/// What the wakes of one ant sent, its waiters told as each is sent.
#[derive(Clone)]
pub(crate) struct Sent(Arc<watch::Sender<Vec<Envelope>>>);

impl Default for Sent {
    fn default() -> Self {
        Self(Arc::new(watch::Sender::new(Vec::new())))
    }
}

impl Sent {
    /// The outbox of the wakes keeping what they send here.
    pub(crate) fn outbox(&self) -> crate::mcp::Outbox {
        let sent = self.clone();
        Arc::new(move |envelope: Envelope| {
            let sent = sent.clone();
            Box::pin(async move {
                sent.0.send_modify(|all| all.push(envelope));
                Ok(())
            })
        })
    }

    pub(crate) fn all(&self) -> Vec<Envelope> {
        self.0.borrow().clone()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Vec<Envelope>> {
        self.0.subscribe()
    }

    /// The envelopes once `n` were sent, failing after [`BOUND`].
    pub(crate) async fn until(&self, n: usize) -> Vec<Envelope> {
        let mut sent = self.subscribe();
        let wait = sent.wait_for(|all| all.len() >= n);
        match tokio::time::timeout(BOUND, wait).await {
            Ok(Ok(all)) => all.clone(),
            _ => panic!("{} wakes sent rather than {n}", self.all().len()),
        }
    }
}

/// A bus with the board, and dev-b's daemon on machine m1: its keeping, its wakes and what they sent, and a pool of
/// fake harnesses.
pub(crate) struct Fixture {
    _server: NatsServer,
    pub(crate) client: async_nats::Client,
    pub(crate) js: jetstream::Context,
    /// The board's lead, a human, making tasks.
    pub(crate) lead: Asker,
    pub(crate) stores: Stores,
    pub(crate) keeping: Keeping,
    pub(crate) wakes: OwnWakes,
    sent: Sent,
    pub(crate) pool: Pool,
    pub(crate) before: lost::Before,
}

impl Fixture {
    pub(crate) async fn start() -> Option<Self> {
        let server = NatsServer::start()?;
        let (client, js) = bus_with_board(&server).await;
        let lead = Asker::local(client, &js, None).await.unwrap();
        let (client, js) = bus::connect(&server.url, None, None, &p("dev-b"), "test").await.unwrap();
        let sent = Sent::default();
        let marks = bus::ensure_attempts(&js, None, &p("dev-b")).await.unwrap();
        let wakes = OwnWakes::of(&p("dev-b"), &js, sent.outbox(), SessionStore::memory(), marks);
        let stores = Stores::served(&js, None, &p("dev-b")).await.expect("a bus keeping the task queue");
        let keeping = Keeping::local(client.clone(), js.clone(), None);
        let (launch, _, _) = crate::pool::fake::launch();
        let pool = Pool::new(launch, SessionStore::memory(), 1, Duration::from_secs(60));
        let before = lost::Before::none("run-m1");
        Some(Self { _server: server, client, js, lead, stores, keeping, wakes, sent, pool, before })
    }

    pub(crate) fn attempts(&self) -> Attempts<'_> {
        Attempts {
            ant: dev_b(),
            stores: self.stores.clone(),
            keeping: self.keeping.clone(),
            machine: "m1".parse().unwrap(),
            wakes: self.wakes.clone(),
            pool: &self.pool,
            events: Events::default(),
            command_wait: COMMAND_WAIT,
            before: &self.before,
        }
    }

    /// A task assigned to dev-b, and its attempt started by the daemon of `machine` on a new thread: the task, the
    /// attempt's fence and its thread.
    pub(crate) async fn started(&self, title: &str, machine: &str) -> (TaskId, u64, ThreadId) {
        let assigned = create(&human(), title, |d| d.assignee = Some(ants_proto::Assignee::Ant { ant: p("dev-b") }));
        let (task, _) = applied(self.lead.ask(&assigned).await.unwrap());
        let thread = ThreadId::generate();
        let start = TaskChange::AttemptStarted {
            ant: p("dev-b"),
            thread: thread.clone(),
            machine: machine.parse().unwrap(),
            trails: Default::default(),
            channel: None,
            focus_seq: None,
        };
        let request =
            TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change: start });
        let (_, fence) = applied(self.keeping.ask(&request).await.unwrap());
        (task, fence, thread)
    }

    /// Ask `change` of `task` as dev-b under the attempt of `fence`.
    pub(crate) async fn ask(&self, task: &TaskId, fence: u64, change: TaskChange) -> Option<TaskOutcome> {
        let mut request = TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change });
        request.fence = Some(fence);
        self.keeping.ask(&request).await.unwrap()
    }

    pub(crate) async fn task(&self, task: &TaskId) -> TaskHistory {
        self.stores.task(task).await.unwrap().unwrap()
    }

    pub(crate) fn sent(&self) -> Vec<Envelope> {
        self.sent.all()
    }

    /// The first `Some` of `holds`, asked again as the log or the queue stores a record or a wake is sent, `None`
    /// when `bound` passed first.
    pub(crate) async fn until_within<T>(
        &self,
        bound: Duration,
        mut holds: impl AsyncFnMut() -> Option<T>,
    ) -> Option<T> {
        let subjects = [subject::kv_all(TASKS_BUCKET), subject::kv_all(TASK_QUEUE_BUCKET)];
        // Subscribed before the first look, so that no change after it goes unheard.
        let mut stored = relayed::subscribe_all(&self.client, subjects).await.unwrap();
        self.client.flush().await.unwrap();
        let mut sent = self.sent.subscribe();
        let looking = async {
            loop {
                if let Some(found) = holds().await {
                    return found;
                }
                tokio::select! {
                    _ = stored.next() => {}
                    _ = sent.changed() => {}
                }
            }
        };
        tokio::time::timeout(bound, looking).await.ok()
    }
}

fn dev_b() -> &'static UserId {
    static DEV_B: std::sync::OnceLock<UserId> = std::sync::OnceLock::new();
    DEV_B.get_or_init(|| p("dev-b"))
}

fn person_wait() -> WaitSpec {
    WaitSpec {
        review_target: None,
        kind: WaitKind::Person,
        on: Some("quang".to_owned()),
        deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
    }
}

#[tokio::test]
async fn a_turn_ending_with_nothing_declared_prompts_once_more_then_stalls_even_across_a_restart() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Port the slider", "m1").await;

    fx.attempts().turn_ended(&thread, SystemTime::now(), None, TurnEnd::Ended, &[], 0).await;
    let sent = fx.sent();
    assert_eq!(sent.len(), 1, "one more prompt: {sent:?}");
    assert_eq!(sent[0].thread_id, thread, "on the attempt's thread");
    assert!(
        sent[0].text.contains("ended with nothing declared") && sent[0].text.contains(task.as_str()),
        "{}",
        sent[0].text
    );
    for tool in ["task_done", "task_wait", "task_release"] {
        assert!(sent[0].text.contains(tool), "names {tool}: {}", sent[0].text);
    }
    assert!(sent[0].text.contains("complete declares nothing; it is not a declaration."), "{}", sent[0].text);
    let history = fx.task(&task).await;
    assert_eq!(history.task.state, TaskState::Active, "still worked on");
    let noted = history
        .events
        .iter()
        .filter(|(_, e)| e.fence == Some(fence) && matches!(&e.change, TaskChange::Noted { note } if note == REMINDED));
    assert_eq!(noted.count(), 1, "noted under the attempt's fence");

    // A restart between the two endings: a new daemon reads the note, granting no third prompt.
    let restarted = fx.attempts();
    restarted.turn_ended(&thread, SystemTime::now(), None, TurnEnd::Ended, &[], 0).await;
    assert_eq!(fx.sent().len(), 1, "no third prompt");
    let history = fx.task(&task).await;
    assert_eq!((history.task.state, history.task.misses), (TaskState::Stalled, 1));
    assert_eq!(history.task.reason.as_deref(), Some(STALLED));
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Stalled);
}

#[tokio::test]
async fn a_slow_queue_and_attempt_history_recover_without_repeating_the_reminder_or_crossing_fences() {
    use crate::tasks::tests::ReadKind;

    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Port the slider", "m1").await;
    let (other, other_fence, other_thread) = fx.started("Another", "m1").await;
    fx.stores.slow_reads(ReadKind::Queue, Duration::from_secs(4), 1);
    fx.stores.slow_reads(ReadKind::History, Duration::from_secs(4), 1);
    let attempts = fx.attempts();
    let started = std::time::Instant::now();
    attempts.turn_ended(&thread, SystemTime::now(), None, TurnEnd::Ended, &[], 0).await;
    assert!(started.elapsed() < Duration::from_millis(7500), "both slow lookups recover within their bounds");
    assert_eq!(fx.sent().len(), 1);
    assert_eq!(fx.sent()[0].thread_id, thread);
    let history = fx.task(&task).await;
    assert_eq!(history.task.state, TaskState::Active);
    assert_eq!(
        history
            .events
            .iter()
            .filter(
                |(_, e)| e.fence == Some(fence) && matches!(&e.change, TaskChange::Noted { note } if note == REMINDED)
            )
            .count(),
        1
    );
    assert_eq!(attempts.held_on(&other_thread).await.unwrap().fence, other_fence);
    assert_eq!(fx.task(&other).await.task.state, TaskState::Active);
    attempts.turn_ended(&thread, SystemTime::now(), None, TurnEnd::Ended, &[], 0).await;
    assert_eq!(fx.sent().len(), 1, "the second turn stalls, rather than repeating the reminder");
    assert_eq!(fx.task(&task).await.task.state, TaskState::Stalled);
}

#[tokio::test]
async fn exhausted_history_reads_retry_the_turn_end_without_losing_it_or_its_watch() {
    crate::sync::boxed(|| turn_ends_recover_after_exhausted_reads(crate::tasks::tests::ReadKind::History, false)).await;
}

#[tokio::test]
async fn exhausted_queue_reads_retry_the_turn_end_without_losing_it_or_its_watch() {
    crate::sync::boxed(|| turn_ends_recover_after_exhausted_reads(crate::tasks::tests::ReadKind::Queue, false)).await;
}

#[tokio::test]
async fn exhausted_history_timeouts_retry_the_turn_end_without_losing_it_or_its_watch() {
    crate::sync::boxed(|| turn_ends_recover_after_exhausted_reads(crate::tasks::tests::ReadKind::History, true)).await;
}

#[tokio::test]
async fn exhausted_queue_timeouts_retry_the_turn_end_without_losing_it_or_its_watch() {
    crate::sync::boxed(|| turn_ends_recover_after_exhausted_reads(crate::tasks::tests::ReadKind::Queue, true)).await;
}

async fn turn_ends_recover_after_exhausted_reads(kind: crate::tasks::tests::ReadKind, timeouts: bool) {
    let Some(fx) = Fixture::start().await else { return };
    let attempts = fx.attempts();
    let (events, incoming) = Events::channel();
    let check = async {
        assert!(fx.before.settled().wait(BOUND).await);
        let (task, fence, thread) = fx.started("Recover the turn end", "m1").await;
        let (other, _, other_thread) = fx.started("Another turn still goes on", "m1").await;
        #[cfg(unix)]
        let harness = {
            let harness = fx.pool.run(&thread, crate::harness::Prompt::new("ready")).await.unwrap().harness;
            let process = crate::harness::native::current_process();
            let selected = fx.pool.watch_background_from(
                &thread,
                harness,
                Some((std::slice::from_ref(&process), Some(fence))),
                |left| left,
                Arc::new(|_| {}),
            );
            assert_eq!(selected, Some(vec![process]));
            harness
        };
        #[cfg(not(unix))]
        let harness = 0;
        let before = fx.stores.read_calls(kind);
        if timeouts {
            fx.stores.slow_reads(kind, Duration::from_secs(4), 4);
        } else {
            fx.stores.fail_reads(kind, "503", 4);
        }
        let end = || Event::TurnEnded {
            thread: thread.clone(),
            started: SystemTime::now(),
            wake: None,
            end: TurnEnd::Ended,
            background: Vec::new(),
            harness,
        };
        events.send(end());
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            Duration::from_secs(20),
            "the first two reads failed",
            async || fx.stores.read_calls(kind) >= before + 2,
        )
        .await;
        assert!(fx.sent().is_empty(), "an exhausted read must not become no attempt");
        assert_eq!(fx.stores.last(&task).await.unwrap().unwrap().state, TaskState::Active);
        #[cfg(unix)]
        assert!(fx.pool.keep_background_watch(&thread, harness, Some(fence)));
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            Duration::from_secs(20),
            "the retry failed twice too",
            async || fx.stores.read_calls(kind) >= before + 4,
        )
        .await;
        assert!(fx.sent().is_empty(), "the attempt is not lost when the retry is exhausted");
        assert_eq!(fx.stores.last(&task).await.unwrap().unwrap().state, TaskState::Active);
        #[cfg(unix)]
        assert!(fx.pool.keep_background_watch(&thread, harness, Some(fence)));
        events.send(Event::TurnEnded {
            thread: other_thread.clone(),
            started: SystemTime::now(),
            wake: None,
            end: TurnEnd::Ended,
            background: Vec::new(),
            harness: 0,
        });
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            Duration::from_secs(20),
            "both turn ends recover",
            async || fx.sent().len() >= 2,
        )
        .await;
        let sent = fx.sent();
        assert_eq!(sent.iter().filter(|wake| wake.thread_id == thread).count(), 1, "{sent:?}");
        assert_eq!(sent.iter().filter(|wake| wake.thread_id == other_thread).count(), 1, "{sent:?}");
        let history = fx.stores.task(&task).await.unwrap().unwrap();
        assert_eq!(history.task.state, TaskState::Active);
        assert_eq!(
            history
                .events
                .iter()
                .filter(|(_, e)| e.fence == Some(fence)
                    && matches!(&e.change, TaskChange::Noted { note } if note == REMINDED))
                .count(),
            1
        );
        assert_eq!(fx.stores.last(&other).await.unwrap().unwrap().state, TaskState::Active);
    };
    tokio::select! {
        () = attempts.run(incoming) => unreachable!("the attempts run until dropped"),
        () = check => {}
    }
}

#[tokio::test]
async fn slow_turn_ends_do_not_block_reception_or_recovery_of_other_threads() {
    crate::sync::boxed(slow_turn_ends_are_independent).await;
}

async fn slow_turn_ends_are_independent() {
    let Some(fx) = Fixture::start().await else { return };
    let attempts = fx.attempts();
    let (events, incoming) = Events::channel();
    let check = async {
        assert!(fx.before.settled().wait(BOUND).await);
        let (one, _, thread_one) = fx.started("A slow turn", "m1").await;
        let (two, _, thread_two) = fx.started("Another slow turn", "m1").await;
        let (healthy, _, healthy_thread) = fx.started("A healthy turn", "m1").await;
        fx.stores.slow_history(&one, Duration::from_secs(4), 2);
        fx.stores.slow_history(&two, Duration::from_secs(4), 2);
        let end = |thread: &ThreadId| Event::TurnEnded {
            thread: thread.clone(),
            started: SystemTime::now(),
            wake: None,
            end: TurnEnd::Ended,
            background: Vec::new(),
            harness: 0,
        };
        events.send(end(&thread_one));
        events.send(end(&thread_two));
        ants_test_support::eventually_every(Duration::from_millis(10), BOUND, "both reads started", async || {
            fx.stores.history_calls(&one) >= 1 && fx.stores.history_calls(&two) >= 1
        })
        .await;
        events.send(end(&thread_one));
        events.send(end(&healthy_thread));
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            Duration::from_secs(2),
            "the healthy turn is received while two others are reading",
            async || fx.sent().iter().any(|wake| wake.thread_id == healthy_thread),
        )
        .await;
        assert_eq!(fx.task(&healthy).await.task.state, TaskState::Active);
        assert_eq!(fx.stores.history_calls(&one), 1);
        assert_eq!(fx.stores.history_calls(&two), 1);
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            Duration::from_secs(20),
            "all threads recover in order",
            async || {
                fx.sent().len() >= 3
                    && fx.stores.history_calls(&one) >= 4
                    && fx.stores.history_calls(&two) >= 3
                    && fx.stores.last(&one).await.unwrap().unwrap().state == TaskState::Stalled
            },
        )
        .await;
        let sent = fx.sent();
        assert_eq!(sent.iter().filter(|wake| wake.thread_id == healthy_thread).count(), 1);
        assert_eq!(sent.iter().filter(|wake| wake.thread_id == thread_one).count(), 1);
        assert_eq!(sent.iter().filter(|wake| wake.thread_id == thread_two).count(), 1);
        assert_eq!(fx.task(&one).await.task.state, TaskState::Stalled);
        assert_eq!(fx.task(&two).await.task.state, TaskState::Active);
    };
    tokio::select! {
        () = attempts.run(incoming) => unreachable!("the attempts run until dropped"),
        () = check => {}
    }
}

#[tokio::test]
async fn a_fresh_turn_end_cannot_overtake_one_in_backoff_on_its_thread() {
    crate::sync::boxed(fresh_turn_ends_wait_behind_failed_ones).await;
}

async fn fresh_turn_ends_wait_behind_failed_ones() {
    let Some(fx) = Fixture::start().await else { return };
    let attempts = fx.attempts();
    let (events, incoming) = Events::channel();
    let check = async {
        assert!(fx.before.settled().wait(BOUND).await);
        let (task, fence, thread) = fx.started("The earlier capped turn", "m1").await;
        let (_, _, healthy) = fx.started("Another thread still goes on", "m1").await;
        fx.stores.fail_history(&task, "503", 4);
        let end = |thread: &ThreadId, end| Event::TurnEnded {
            thread: thread.clone(),
            started: SystemTime::now(),
            wake: None,
            end,
            background: Vec::new(),
            harness: 0,
        };
        events.send(end(&thread, TurnEnd::Capped("earlier cap".to_owned())));
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the earlier event exhausted its two reads",
            async || fx.stores.history_calls(&task) >= 2,
        )
        .await;
        events.send(end(&thread, TurnEnd::Ended));
        events.send(end(&healthy, TurnEnd::Ended));
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the healthy event is received while the capped event backs off",
            async || fx.sent().iter().any(|wake| wake.thread_id == healthy),
        )
        .await;
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the earlier capped event settles before the fresh event",
            async || fx.stores.last(&task).await.unwrap().unwrap().state == TaskState::Stalled,
        )
        .await;
        let history = fx.task(&task).await;
        assert_eq!(history.task.reason.as_deref(), Some("the turn was cut: earlier cap"));
        assert!(history.events.iter().any(|(_, e)| e.fence == Some(fence)
            && matches!(&e.change, TaskChange::Stalled { reason, .. } if reason == "the turn was cut: earlier cap")));
        assert!(!history.events.iter().any(
            |(_, e)| e.fence == Some(fence) && matches!(&e.change, TaskChange::Noted { note } if note == REMINDED)
        ));
        assert!(!fx.sent().iter().any(|wake| wake.thread_id == thread), "{:?}", fx.sent());
    };
    tokio::select! {
        () = attempts.run(incoming) => unreachable!("the attempts run until dropped"),
        () = check => {}
    }
}

#[tokio::test]
async fn a_turn_that_declared_or_that_a_human_or_a_steering_message_cut_needs_nothing_more() {
    let Some(fx) = Fixture::start().await else { return };
    let (parked, fence, on_parked) = fx.started("Parked", "m1").await;
    applied(fx.ask(&parked, fence, TaskChange::WaitSet { wait: person_wait() }).await);
    let (closed, fence, on_closed) = fx.started("Closed", "m1").await;
    let op =
        TaskOp::Change { task: closed.clone(), change: TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() } };
    let mut link = TaskRequest::new(&Requester::Ant(p("dev-b")), op);
    link.thread_id = Some(on_closed.clone());
    link.fence = Some(fence);
    applied(fx.keeping.ask(&link).await.unwrap());
    let done = TaskChange::closed(ants_proto::Resolution::Done, "merged", None);
    applied(fx.ask(&closed, fence, done).await);
    let (running, _, on_running) = fx.started("Running", "m1").await;

    let attempts = fx.attempts();
    attempts.turn_ended(&on_parked, SystemTime::now(), None, TurnEnd::Ended, &[], 0).await;
    attempts.turn_ended(&on_closed, SystemTime::now(), None, TurnEnd::Ended, &[], 0).await;
    attempts.turn_ended(&on_running, SystemTime::now(), None, TurnEnd::Steered, &[], 0).await;
    attempts.turn_ended(&on_running, SystemTime::now(), None, TurnEnd::Cancelled, &[], 0).await;

    assert!(fx.sent().is_empty(), "no prompt: {:?}", fx.sent());
    assert_eq!(fx.task(&parked).await.task.state, TaskState::Waiting);
    assert_eq!(fx.task(&closed).await.task.state, TaskState::Done);
    let running = fx.task(&running).await;
    assert_eq!((running.task.state, running.events.len()), (TaskState::Active, 2), "created and started, nothing more");
}

#[tokio::test]
async fn a_turn_whose_declared_wait_fired_before_its_end_was_handled_declared_and_the_next_did_not() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Wait on quang", "m1").await;
    let started = SystemTime::now() - std::time::Duration::from_millis(5);
    applied(fx.ask(&task, fence, TaskChange::WaitSet { wait: person_wait() }).await);
    let answered =
        TaskChange::WaitFired { outcome: ants_proto::WaitOutcome::Answered, output: None, answered_by: None };
    applied(fx.ask(&task, fence, answered).await);

    // The turn that declared the wait ends only now, its wait answered meanwhile: it declared.
    fx.attempts().turn_ended(&thread, started, None, TurnEnd::Ended, &[], 0).await;
    assert!(fx.sent().is_empty(), "no prompt for a turn that declared: {:?}", fx.sent());

    // The turn taking the task up again, prompted after the wait was asked for, declares nothing: prompted once more.
    fx.attempts().turn_ended(&thread, SystemTime::now(), None, TurnEnd::Ended, &[], 0).await;
    let sent = fx.sent();
    assert_eq!(sent.len(), 1, "one more prompt: {sent:?}");
    assert!(sent[0].text.contains("ended with nothing declared"), "{}", sent[0].text);
}

#[tokio::test]
async fn a_turn_prompted_before_the_live_attempt_started_was_of_the_attempt_before() {
    let Some(fx) = Fixture::start().await else { return };
    // The turn's prompt, then, before its end is handled, an attempt that begins meanwhile (released and taken up again
    // by the same ant, on the same thread, as the dispatcher would).
    let started = SystemTime::now() - Duration::from_secs(1);
    let (task, _, thread) = fx.started("Taken up again", "m1").await;

    fx.attempts().turn_ended(&thread, started, None, TurnEnd::Ended, &[], 0).await;
    assert!(fx.sent().is_empty(), "no prompt for the attempt before: {:?}", fx.sent());
    let history = fx.task(&task).await;
    assert_eq!((history.task.state, history.events.len()), (TaskState::Active, 2), "created and started, nothing more");
}

#[tokio::test]
async fn a_turn_a_limit_cut_marks_its_task_stalled_with_the_limit() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, _, thread) = fx.started("Long build", "m1").await;

    fx.attempts()
        .turn_ended(
            &thread,
            SystemTime::now(),
            None,
            TurnEnd::Capped("Prompt time limit reached (1800s)".to_owned()),
            &[],
            0,
        )
        .await;

    let task = fx.task(&task).await.task;
    assert_eq!(task.state, TaskState::Stalled);
    assert_eq!(task.reason.as_deref(), Some("the turn was cut: Prompt time limit reached (1800s)"));
    assert!(fx.sent().is_empty());
}

#[tokio::test]
async fn an_attempt_whose_daemon_is_gone_ends_lost_and_starts_again_on_its_thread_naming_its_branch() {
    let Some(fx) = Fixture::start().await else { return };
    // Started by dev-b's daemon on m2, which recorded its branch and was then killed.
    let (task, fence, thread) = fx.started("Port the slider", "m2").await;
    let branch = Branch { name: "ants/dev-b/slider".to_owned(), unpushed: true };
    applied(fx.ask(&task, fence, TaskChange::AttemptBranch { branch }).await);
    let old_run = "run-old".parse().unwrap();
    let mut link = TaskRequest::new(
        &Requester::Ant(p("dev-b")),
        TaskOp::Change { task: task.clone(), change: TaskChange::AttemptTrailRun { run: old_run } },
    );
    link.fence = Some(fence);
    link.thread_id = Some(thread.clone());
    applied(fx.keeping.ask(&link).await.unwrap());

    // dev-b taken over on m1, no daemon in the colony: the attempt is lost at once.
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    let attempt = history.task.attempt.as_ref().unwrap();
    assert_eq!(attempt.ended.as_ref().unwrap().end, AttemptEnd::Lost);
    assert_eq!((history.task.state, history.task.misses), (TaskState::Open, 1));
    assert!(history.task.assignee.as_ref().is_some_and(|a| a.is_ant(&p("dev-b"))), "its assignee kept");

    // A change under the ended attempt is refused.
    match fx.ask(&task, fence, TaskChange::WaitSet { wait: person_wait() }).await {
        Some(TaskOutcome::Refused { refusal: TaskRefusal::Stale { .. } | TaskRefusal::NoLiveAttempt { .. } }) => {}
        other => panic!("{other:?} rather than refused: the attempt ended"),
    }

    // The dispatcher of the daemon taking dev-b over starts it again on the same thread.
    let dispatcher = crate::tasks::dispatch::follow::Dispatcher {
        ant: dev_b(),
        js: &fx.js,
        reading: crate::stream::reading::Reading::daemon(false),
        stores: fx.stores.clone(),
        keeping: fx.keeping.clone(),
        machine: "m1".parse().unwrap(),
        settings: crate::tasks::dispatch::Settings::default(),
        pause: crate::pause::Pause::new(false),
        wakes: fx.wakes.clone(),
        trails: crate::colony::settings::TrailSwitches::default(),
        ledger: None,
        retry: Duration::from_millis(200),
        entries: None,
        channels: crate::chanadm::nats_admin(fx.client.clone(), fx.js.clone()),
        starts: Default::default(),
    };
    tokio::select! {
        () = dispatcher.run(Default::default) => unreachable!(),
        _ = fx.sent.until(1) => {}
    }
    let wake = &fx.sent()[0];
    assert_eq!(wake.thread_id, thread, "on the same thread");
    assert!(wake.text.contains("branch ants/dev-b/slider, which holds commits its remote lacks"), "{}", wake.text);
    let history = fx.task(&task).await;
    let attempt = history.task.live_attempt().unwrap();
    assert!(attempt.fence > fence);
    assert_eq!((&attempt.thread, attempt.machine.as_str()), (&thread, "m1"));
    assert!(attempt.lacks_trail(), "the replacement has no trail evidence");
    assert!(history.events.iter().any(|(_, e)| {
        e.fence == Some(fence)
            && matches!(&e.change, TaskChange::AttemptTrailRun { run } if run.to_string() == "run-old")
    }));
    let named = crate::tasks::gate::AttemptGate::of(Some(&fx.stores), dev_b(), wake).await.unwrap().unwrap();
    let ordinary = Envelope::on_thread(thread.clone(), p("dev-b"), p("dev-b"), "fresh turn");
    let fresh = crate::tasks::gate::AttemptGate::of(Some(&fx.stores), dev_b(), &ordinary).await.unwrap().unwrap();
    assert_eq!((named.fence, fresh.fence), (attempt.fence, attempt.fence));
    assert!(fresh.refusal(true).await.unwrap().contains("requires a trail"));
    link.id = ants_proto::Uuid::now_v7();
    assert!(matches!(
        fx.keeping.ask(&link).await.unwrap(),
        Some(TaskOutcome::Refused { refusal: TaskRefusal::Stale { live: Some(live), .. } }) if live == attempt.fence
    ));
}

#[tokio::test]
async fn an_attempt_of_a_daemon_still_live_is_left_to_it_and_taken_once_it_is_gone() {
    let Some(mut fx) = Fixture::start().await else { return };
    let (task, _, _) = fx.started("Port the slider", "m2").await;
    let colony = bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap();
    let mut theirs = ants_test_support::colony_entry("dev-b", "m2");
    theirs.instance = "run-m2".to_owned();
    fx.before = lost::Before {
        colony: Some(colony.clone()),
        entry: Some(theirs.clone()),
        window: Duration::from_millis(250),
        ..lost::Before::none("run-m1")
    };

    // m2's daemon still beats: its heartbeat, simulated, goes on until the attempts are settled, the first beat
    // that the watch sees being what settles them.
    let beating = async {
        loop {
            colony.put(theirs.key(), serde_json::to_vec(&theirs).unwrap().into()).await.unwrap();
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    let attempts = fx.attempts();
    tokio::select! {
        () = attempts.settle_held() => {}
        () = beating => unreachable!(),
    }
    drop(attempts);
    assert!(fx.task(&task).await.task.live_attempt().is_some(), "left to the live daemon");

    // It beats no more: the window passes, in real time, with no beat.
    fx.attempts().settle_held().await;
    assert_eq!(fx.task(&task).await.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
}

#[tokio::test]
async fn a_named_attempt_is_retried_after_its_stopping_daemon_heartbeats_then_exits() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-m2").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("The stopping daemon still beats", "m1").await;
    fx.stop_in_order().await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!(note.fences, [fence]);
    let colony = bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap();
    let mut theirs = ants_test_support::colony_entry("dev-b", "m1");
    theirs.instance = "run-m2".to_owned();
    let ours = ants_test_support::colony_entry("dev-b", "m1");
    let stops = lost::StopNotes::read(notes.clone(), &ours).await;
    fx.before = lost::Before {
        colony: Some(colony.clone()),
        entry: Some(theirs.clone()),
        window: Duration::from_millis(250),
        stops,
        ..lost::Before::none("run-m1")
    };
    let (heartbeat, beats) = watch::channel(true);
    let beating = async {
        loop {
            if !*beats.borrow() {
                break;
            }
            colony.put(theirs.key(), serde_json::to_vec(&theirs).unwrap().into()).await.unwrap();
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    let (_sender, events) = Events::channel();
    let attempts = fx.attempts();
    let observe = async {
        let mut settled = fx.before.settled.subscribe();
        tokio::time::timeout(BOUND, settled.wait_for(|settled| *settled))
            .await
            .expect("initial takeover observed a heartbeat")
            .unwrap();
        assert!(fx.task(&task).await.task.live_attempt().is_some(), "the heartbeat leaves the attempt live");
        assert!(fx.before.takeover_pending(), "the named attempt stays queued after the heartbeat");
        assert!(notes.get(&key).await.unwrap().is_some(), "the heartbeat keeps the note for takeover");
        heartbeat.send_replace(false);
        ants_test_support::eventually_every(
            Duration::from_millis(20),
            BOUND,
            "the attempts loop takes over after exit",
            async || fx.task(&task).await.task.live_attempt().is_none(),
        )
        .await;
        ants_test_support::eventually_every(
            Duration::from_millis(20),
            BOUND,
            "the attempts loop clears the retry",
            async || !fx.before.takeover_pending(),
        )
        .await;
        ants_test_support::eventually_every(
            Duration::from_millis(20),
            BOUND,
            "the attempts loop deletes the note once takeover settles",
            async || notes.get(&key).await.unwrap().is_none(),
        )
        .await;
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = async { tokio::join!(beating, observe); } => {}
    }
    let history = fx.task(&task).await;
    let attempt = history.task.attempt.unwrap();
    assert_eq!((attempt.fence, attempt.thread), (fence, thread));
    assert_eq!(attempt.ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!((history.task.state, history.task.misses), (TaskState::Open, 0));
    assert!(notes.get(&key).await.unwrap().is_none(), "the note goes once takeover settles");
}

impl Fixture {
    /// The dispatcher of dev-b's daemon on m1.
    fn dispatcher(&self) -> crate::tasks::dispatch::follow::Dispatcher<'_> {
        crate::tasks::dispatch::follow::Dispatcher {
            ant: dev_b(),
            js: &self.js,
            reading: crate::stream::reading::Reading::daemon(false),
            stores: self.stores.clone(),
            keeping: self.keeping.clone(),
            machine: "m1".parse().unwrap(),
            settings: crate::tasks::dispatch::Settings::default(),
            pause: crate::pause::Pause::new(false),
            wakes: self.wakes.clone(),
            trails: crate::colony::settings::TrailSwitches::default(),
            ledger: None,
            retry: Duration::from_millis(200),
            entries: None,
            channels: crate::chanadm::nats_admin(self.client.clone(), self.js.clone()),
            starts: self.before.starts.clone(),
        }
    }

    /// Serve dev-b on m1 as daemon run `instance`, reading the stop note the run before left, as a daemon starting does.
    async fn serve_as(&mut self, instance: &str) {
        let mut ours = ants_test_support::colony_entry("dev-b", "m1");
        ours.instance = instance.to_owned();
        let notes = bus::ensure_attempts(&self.js, None, &p("dev-b")).await.unwrap();
        let stops = lost::StopNotes::read(notes, &ours).await;
        self.before = lost::Before { stops, ..lost::Before::none(instance) };
    }

    /// Stop the daemon run serving dev-b in order: it leaves its stop note, naming the live attempts m1 started.
    async fn stop_in_order(&self) {
        let fences = self.attempts().stop_cuts().await;
        self.before.stopping(fences).await;
    }

    /// Dispatch until `n` wakes were sent in all.
    async fn dispatch_until(&self, n: usize) {
        let dispatcher = self.dispatcher();
        tokio::select! {
            () = dispatcher.run(Default::default) => unreachable!(),
            _ = self.sent.until(n) => {}
        }
    }
}

#[tokio::test]
async fn attempts_a_restart_and_two_reload_drains_cut_end_interrupted_with_no_miss_and_start_once_again() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, mut fence, thread) = fx.started("Port the slider", "m1").await;

    // A restart, then two config reloads whose drains pass their grace: each daemon run leaves its note as its stop
    // begins, mid-prompt, and the run after it takes the attempt over.
    for (n, next) in ["run-2", "run-3", "run-4"].into_iter().enumerate() {
        fx.stop_in_order().await;
        fx.serve_as(next).await;
        fx.attempts().settle_held().await;
        let history = fx.task(&task).await;
        let ended = history.task.attempt.as_ref().unwrap().ended.as_ref().map(|e| e.end);
        assert_eq!(ended, Some(AttemptEnd::Interrupted), "cut by stop {n}");
        assert_eq!((history.task.state, history.task.misses), (TaskState::Open, 0), "no miss at stop {n}");

        Box::pin(fx.dispatch_until(n + 1)).await;
        quiet().await;
        assert_eq!(fx.sent().len(), n + 1, "one start wake per stop, no duplicate turn");
        let attempt = fx.task(&task).await.task.attempt.unwrap();
        assert!(attempt.is_live() && attempt.fence > fence, "one live attempt again after stop {n}");
        assert_eq!(attempt.thread, thread, "on the same thread");
        fence = attempt.fence;
    }
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    assert_eq!(notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap(), None, "the note goes once settled");

    // The daemon run-4 crashes, leaving no note: the attempt is lost, and counts.
    fx.serve_as("run-5").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!((history.task.state, history.task.misses), (TaskState::Open, 1), "a crash still counts");
}

#[tokio::test]
async fn an_attempt_another_machine_started_is_not_named_by_the_stop_note_and_ends_lost_and_counts() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (elsewhere, _, _) = fx.started("Started on m2", "m2").await;
    fx.stop_in_order().await;

    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&elsewhere).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_ready_row_with_a_failed_takeover_lookup_is_not_claimed_by_an_orderly_stop() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("A stale Ready row hides the crashed attempt", "m1").await;
    let running = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    let mut ready = running.clone();
    ready.fence = None;
    ready.reason = DueReason::Ready;
    fx.stores.queue.put(ready.key(), serde_json::to_vec(&ready).unwrap()).await.unwrap();
    fx.serve_as("run-2").await;
    fx.stores.fail_reads(crate::tasks::tests::ReadKind::History, "503 initial Ready task history", 2);
    fx.attempts().settle_held().await;
    assert_eq!(fx.before.takeover_fence(&thread), Some(None));
    assert!(fx.before.unsettled.lock().unwrap().as_ref().unwrap().is_empty());
    fx.stores.queue.put(running.key(), serde_json::to_vec(&running).unwrap()).await.unwrap();
    assert!(!fx.attempts().stop_cuts().await.contains(&fence));
    fx.before.stopping(Vec::new()).await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(!note.fences.contains(&fence));
    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_failed_loss_with_a_missing_queue_row_is_recovered_across_restart() {
    Box::pin(loss_missing_takeover_queue(true, None)).await;
}

#[tokio::test]
async fn a_separate_loss_with_a_missing_queue_row_is_recovered_across_restart() {
    Box::pin(loss_missing_takeover_queue(false, None)).await;
}

#[tokio::test]
async fn a_separate_loss_with_a_missing_index_and_queue_row_is_recovered_across_restart() {
    Box::pin(loss_missing_takeover_queue(false, Some(""))).await;
}

#[tokio::test]
async fn a_separate_loss_with_a_malformed_index_and_missing_queue_row_is_recovered_across_restart() {
    Box::pin(loss_missing_takeover_queue(false, Some("not an index"))).await;
}

#[tokio::test]
async fn a_separate_loss_missing_from_a_valid_index_and_queue_row_is_recovered_across_restart() {
    Box::pin(loss_missing_takeover_queue(false, Some("[]"))).await;
}

#[tokio::test]
async fn a_separate_loss_published_after_an_empty_scan_with_a_failed_index_is_recovered() {
    Box::pin(separate_loss_after_empty_scan(true)).await;
}

#[tokio::test]
async fn a_separate_loss_published_after_an_empty_scan_with_a_failed_index_and_present_queue_row_is_recovered() {
    Box::pin(separate_loss_after_empty_scan(false)).await;
}

async fn separate_loss_after_empty_scan(missing_row: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    assert!(fx.before.stops.losses_scanned.load(std::sync::atomic::Ordering::SeqCst));
    let (task, fence, thread) = fx.started("A loss is published after an empty scan", "m1").await;
    let row = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    if missing_row {
        fx.stores.queue.delete(row.key()).await.unwrap();
    } else {
        assert!(fx.stores.due_checked(dev_b()).await.unwrap().iter().any(|d| d.task == task));
    }
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let index = format!("{key}.fences");
    let separate = format!("{key}.lost.{fence}");
    fx.before.stops.fail_key(&index, 6);
    let mut note = separate_stop(fence);
    note.fences.clear();
    note.lost.push(fence);
    assert!(fx.before.stops.put_lost(&note, fence).await.is_err());
    assert!(notes.get(&separate).await.unwrap().is_some());
    assert!(notes.get(&index).await.unwrap().is_none());
    let (_sender, events) = Events::channel();
    let attempts = fx.attempts();
    let observe = async {
        ants_test_support::eventually_every(
            Duration::from_millis(20),
            BOUND,
            "the empty loss scan refreshed and found the new loss",
            async || {
                let takeover = fx.before.takeover_fence(&thread) == Some(Some(fence));
                if missing_row {
                    return takeover;
                }
                let history = fx.task(&task).await;
                if history.task.live_attempt().is_none() {
                    return true;
                }
                if takeover {
                    assert_eq!(history.task.misses, 0);
                    return true;
                }
                false
            },
        )
        .await;
        if missing_row {
            assert!(fx.task(&task).await.task.live_attempt().is_some());
            assert_eq!(fx.task(&task).await.task.misses, 0);
            fx.stores.queue.put(row.key(), serde_json::to_vec(&row).unwrap()).await.unwrap();
        }
        ants_test_support::eventually_every(
            Duration::from_millis(20),
            BOUND,
            "the loss after an empty scan settled",
            async || {
                !fx.before.takeover_pending()
                    && fx.task(&task).await.task.live_attempt().is_none()
                    && notes.get(&separate).await.unwrap().is_none()
            },
        )
        .await;
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = observe => {}
    }
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
    assert!(notes.get(&separate).await.unwrap().is_none());
    assert!(notes.get(&index).await.unwrap().is_none());
}

async fn loss_missing_takeover_queue(primary: bool, index_value: Option<&str>) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("A failed loss loses its queue row", "m1").await;
    let row = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    fx.serve_as("run-2").await;
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(Arc::default())]);
    fx.attempts().settle_held().await;
    assert_eq!(fx.before.takeover_fence(&thread), Some(Some(fence)));
    fx.stop_in_order().await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.lost.{fence}");
    assert!(notes.get(&separate).await.unwrap().is_some());
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!(note.lost, [fence]);
    assert!(note.fences.is_empty());
    if !primary {
        notes.delete(&key).await.unwrap();
    }
    let index = format!("{key}.fences");
    let other = fence + 1;
    let other_key = format!("{}.lost.{other}", ants_proto::stop_note_key(&p("dev-a")));
    if let Some(value) = index_value {
        if value.is_empty() {
            notes.delete(&index).await.unwrap();
        } else {
            notes.put(&index, value.as_bytes().to_vec()).await.unwrap();
        }
        let mut note = separate_stop(other);
        note.fences.clear();
        note.lost.push(other);
        notes.put(&other_key, serde_json::to_vec(&note).unwrap()).await.unwrap();
    }
    fx.stores.queue.delete(row.key()).await.unwrap();
    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    assert_eq!(fx.before.takeover_fence(&thread), Some(Some(fence)));
    assert_eq!(fx.task(&task).await.task.live_attempt().unwrap().fence, fence);
    assert_eq!(fx.task(&task).await.task.misses, 0);
    assert!(notes.get(&separate).await.unwrap().is_some());
    assert_eq!(notes.get(&key).await.unwrap().is_some(), primary);
    if index_value.is_some() {
        assert!(!fx.before.named.lock().unwrap().contains_key(&other));
        assert!(notes.get(&other_key).await.unwrap().is_some());
    }
    fx.stores.queue.put(row.key(), serde_json::to_vec(&row).unwrap()).await.unwrap();
    fx.attempts().retry_takeover().await;
    fx.attempts().retry_named().await;
    fx.before.forget_stop().await;
    assert!(!fx.before.takeover_pending());
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
    assert!(notes.get(&key).await.unwrap().is_none());
    assert!(notes.get(&separate).await.unwrap().is_none());
    if index_value.is_some() {
        assert!(notes.get(&index).await.unwrap().is_none());
        assert!(notes.get(&other_key).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn a_dead_letter_or_lost_session_ends_the_attempt_lost_even_under_a_stop_note_naming_it() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, _, thread) = fx.started("Port the slider", "m1").await;
    fx.stop_in_order().await;
    fx.serve_as("run-2").await;

    fx.attempts().handle(&Event::gone(thread)).await;

    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_stop_inside_the_takeover_window_names_no_attempt_of_a_crashed_run_which_still_counts() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, _, _) = fx.started("Port the slider", "m1").await;

    // run-1 crashes, leaving no note and its colony entry live: run-2 starts, waits out the window for run-1's
    // attempt, and is stopped in order inside it, before it settles that attempt.
    let mut crashed = ants_test_support::colony_entry("dev-b", "m1");
    crashed.instance = "run-1".to_owned();
    fx.serve_as("run-2").await;
    fx.before.colony = Some(bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap());
    fx.before.entry = Some(crashed);
    fx.before.window = Duration::from_secs(30);
    let attempts = fx.attempts();
    tokio::select! {
        () = attempts.settle_held() => unreachable!("the window is still running"),
        () = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            fx.stop_in_order().await;
        } => {}
    }
    drop(attempts);
    assert!(fx.task(&task).await.task.live_attempt().is_some(), "left to the window");

    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost, "the crash is no stop's");
    assert_eq!(history.task.misses, 1, "a crash still counts");
}

#[tokio::test]
async fn a_due_list_unread_as_the_daemon_starts_settles_nothing_keeps_the_note_before_and_its_stop_names_its_starts() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, _) = fx.started("Port the slider", "m1").await;
    fx.stop_in_order().await;

    // run-2 starts with the keeper's due list unreadable: it keeps reading, settling nothing meanwhile.
    fx.serve_as("run-2").await;
    fx.js.delete_stream(format!("KV_{}", ants_proto::TASK_QUEUE_BUCKET)).await.unwrap();
    let settling = tokio::time::timeout(Duration::from_secs(2), fx.attempts().settle_held()).await;
    assert!(settling.is_err() && !*fx.before.settled.borrow(), "nothing settles while the due list is unread");
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    assert!(notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap().is_some(), "the note before is kept");
    assert!(fx.task(&task).await.task.live_attempt().is_some());

    // An attempt run-2 starts is named by its stop all the same, with the one the note before named, and none
    // starts once the stop began.
    let start = fx.before.starts.begin().expect("a start before the stop");
    start.started(fence + 100);
    drop(start);
    let mut cut = fx.attempts().stop_cuts().await;
    cut.sort_unstable();
    assert_eq!(cut, vec![fence, fence + 100]);
    assert!(fx.before.starts.begin().is_none(), "no start once the stop began");
}

#[tokio::test]
async fn a_start_the_keeper_answers_while_the_stop_waits_is_named_by_the_stop_note() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let start = fx.before.starts.begin().expect("a start before the stop");
    let attempts = fx.attempts();
    let answered = async {
        // Later than the keeper's read alone takes, the stop still waiting for the start.
        tokio::time::sleep(Duration::from_millis(500)).await;
        start.started(4242);
        drop(start);
    };
    let (cut, ()) = tokio::join!(attempts.stop_cuts(), answered);
    assert_eq!(cut, vec![4242], "the start answered while the stop waited is named");
}

#[tokio::test]
async fn a_pending_start_keeps_separate_evidence_when_the_primary_is_unread_and_is_interrupted_when_stored() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let assigned = create(&human(), "Late start", |d| d.assignee = Some(ants_proto::Assignee::Ant { ant: p("dev-b") }));
    let (task, _) = applied(fx.lead.ask(&assigned).await.unwrap());
    let change = TaskChange::AttemptStarted {
        ant: p("dev-b"),
        thread: ThreadId::generate(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let request = TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change });
    let mut start = fx.before.starts.begin().unwrap();
    start.track(&task, &request);
    start.pending(&task, &request);
    drop(start);
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.request");
    let stops = lost::StopNotes { kv: Some(notes.clone()), key, ..Default::default() };
    stops.fail(1, 0);
    assert!(stops.read_once().await.is_err());
    fx.before.stops = stops;
    fx.before.stopping(Vec::new()).await;
    assert!(notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap().is_none());
    assert!(notes.get(&separate).await.unwrap().is_some());

    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    applied(fx.keeping.ask(&request).await.unwrap());
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
    assert!(notes.get(&separate).await.unwrap().is_none());
}

#[tokio::test]
async fn a_pending_start_keeps_a_heartbeating_predecessors_attempt_live_until_takeover() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let assigned = create(&human(), "A live predecessor owns its pending start", |d| {
        d.assignee = Some(ants_proto::Assignee::Ant { ant: p("dev-b") });
    });
    let (task, _) = applied(fx.lead.ask(&assigned).await.unwrap());
    let thread = ThreadId::generate();
    let change = TaskChange::AttemptStarted {
        ant: p("dev-b"),
        thread: thread.clone(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let request = TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change });
    let mut start = fx.before.starts.begin().unwrap();
    start.track(&task, &request);
    start.pending(&task, &request);
    drop(start);
    fx.stop_in_order().await;
    fx.serve_as("run-2").await;
    let (_, fence) = applied(fx.keeping.ask(&request).await.unwrap());
    let colony = bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap();
    let mut theirs = ants_test_support::colony_entry("dev-b", "m1");
    theirs.instance = "run-1".to_owned();
    fx.before.colony = Some(colony.clone());
    fx.before.entry = Some(theirs.clone());
    fx.before.window = Duration::from_millis(250);
    let heartbeat = async {
        loop {
            colony.put(theirs.key(), serde_json::to_vec(&theirs).unwrap().into()).await.unwrap();
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    let attempts = fx.attempts();
    tokio::select! {
        () = attempts.settle_held() => {}
        () = heartbeat => unreachable!(),
    }
    drop(attempts);
    let history = fx.task(&task).await;
    assert_eq!(history.task.live_attempt().unwrap().fence, fence);
    assert_eq!(history.task.misses, 0);
    assert!(fx.before.stops.known_pending().iter().any(|pending| pending.request == request.id));
    assert_eq!(fx.before.takeover_fence(&thread), Some(Some(fence)));
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
    assert!(fx.before.stops.known_pending().iter().all(|pending| !fx.before.stops.unresolved(pending)));
}

#[tokio::test]
async fn a_replacement_attempt_with_another_request_is_lost_even_while_the_prior_start_is_unresolved() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let assigned =
        create(&human(), "Replaced start", |d| d.assignee = Some(ants_proto::Assignee::Ant { ant: p("dev-b") }));
    let (task, _) = applied(fx.lead.ask(&assigned).await.unwrap());
    let start = |task: &TaskId| {
        let change = TaskChange::AttemptStarted {
            ant: p("dev-b"),
            thread: ThreadId::generate(),
            machine: "m1".parse().unwrap(),
            trails: Default::default(),
            channel: None,
            focus_seq: None,
        };
        TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change })
    };
    let old = start(&task);
    let mut pending = fx.before.starts.begin().unwrap();
    pending.track(&task, &old);
    pending.pending(&task, &old);
    drop(pending);
    fx.stop_in_order().await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!(note.pending.len(), 1);
    assert_eq!(note.pending[0].request, old.id);
    assert!(note.pending[0].expires > chrono::Utc::now());

    let replacement = start(&task);
    assert_ne!(replacement.id, old.id);
    let (_, replacement_fence) = applied(fx.keeping.ask(&replacement).await.unwrap());
    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().ended.as_ref().unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, replacement_fence);
    assert_eq!(history.task.misses, 1);
    assert!(notes.get(&key).await.unwrap().is_some(), "the old request is still unresolved");

    let mut expiring = fx.before.stops.known().unwrap().0;
    expiring.pending[0].expires = chrono::Utc::now() - chrono::TimeDelta::seconds(1);
    let revision = fx.before.stops.known().unwrap().1;
    assert!(notes.update(&key, serde_json::to_vec(&expiring).unwrap(), revision).await.unwrap());
    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().ended.as_ref().unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1, "expiry and a later daemon never count the replacement twice");
    assert!(notes.get(&key).await.unwrap().is_none());
}

#[tokio::test]
async fn a_transient_stop_note_read_is_unknown_until_retried_and_never_charges_the_orderly_stop() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, _, _) = fx.started("Port the slider", "m1").await;
    fx.stop_in_order().await;

    let mut ours = ants_test_support::colony_entry("dev-b", "m1");
    ours.instance = "run-2".to_owned();
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let stops = lost::StopNotes { kv: Some(notes), key: ants_proto::stop_note_key(&p("dev-b")), ..Default::default() };
    stops.fail(2, 0);
    assert!(stops.read_once().await.is_err());
    fx.before = lost::Before { stops, ..lost::Before::none("run-2") };
    let attempts = fx.attempts();
    tokio::select! {
        () = attempts.settle_held() => panic!("the stop note is still unread"),
        () = tokio::time::sleep(Duration::from_millis(100)) => {}
    }
    assert!(fx.task(&task).await.task.live_attempt().is_some());
    attempts.settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
}

#[tokio::test]
async fn an_unread_prior_stop_is_preserved_and_separate_fences_reach_the_next_daemon() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (previous, prior_fence, _) = fx.started("Interrupted before", "m1").await;
    fx.stop_in_order().await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let prior = notes.get(&key).await.unwrap().unwrap();

    let mut ours = ants_test_support::colony_entry("dev-b", "m1");
    ours.instance = "run-2".to_owned();
    let stops = lost::StopNotes { kv: Some(notes.clone()), key, ..Default::default() };
    stops.fail(100, 2);
    assert!(stops.read_once().await.is_err());
    fx.before = lost::Before { stops, ..lost::Before::none("run-2") };
    let (current, current_fence, _) = fx.started("Interrupted while unread", "m1").await;
    let start = fx.before.starts.begin().unwrap();
    start.started(current_fence);
    drop(start);
    fx.stop_in_order().await;
    assert_eq!(notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap().unwrap(), prior);
    assert!(notes.get(format!("{}.{current_fence}", ants_proto::stop_note_key(&p("dev-b")))).await.unwrap().is_some());

    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    for (task, fence) in [(previous, prior_fence), (current, current_fence)] {
        let history = fx.task(&task).await;
        assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
        assert_eq!(history.task.misses, 0);
        if fence == current_fence {
            assert!(notes.get(format!("{}.{fence}", ants_proto::stop_note_key(&p("dev-b")))).await.unwrap().is_none());
        }
    }
    assert!(notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap().is_none());
}

#[tokio::test]
async fn a_startup_retry_after_stop_collection_still_preserves_the_prior_note_and_names_current_fences() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (prior, _, _) = fx.started("Interrupted before", "m1").await;
    fx.stop_in_order().await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let prior_note = notes.get(&key).await.unwrap().unwrap();

    let stops = lost::StopNotes { kv: Some(notes.clone()), key, ..Default::default() };
    stops.fail(100, 0);
    assert!(stops.read_once().await.is_err());
    fx.before = lost::Before { stops, ..lost::Before::none("run-2") };
    let (current, fence, _) = fx.started("Interrupted while unread", "m1").await;
    let start = fx.before.starts.begin().unwrap();
    start.started(fence);
    drop(start);
    let fences = fx.attempts().stop_cuts().await;
    assert_eq!(fences, vec![fence], "the primary note was not collected before its timeout");
    fx.before.stops.fail(0, 0);
    fx.before.stops.read_once().await.unwrap();
    assert!(fx.before.stops.known().is_some(), "a startup retry now knows the primary note");
    fx.before.stopping(fences).await;
    assert_eq!(notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap().unwrap(), prior_note);

    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    for task in [prior, current] {
        let history = fx.task(&task).await;
        assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
        assert_eq!(history.task.misses, 0);
    }
}

#[tokio::test]
async fn concurrent_orderly_stops_merge_their_fences_without_overwriting_the_newer_note() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (old, old_fence, _) = fx.started("Earlier orderly stop", "m1").await;
    fx.stop_in_order().await;

    fx.serve_as("run-2").await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let mut ours = ants_test_support::colony_entry("dev-b", "m1");
    ours.instance = "run-3".to_owned();
    let stops = lost::StopNotes::read(notes.clone(), &ours).await;
    let other = lost::Before { stops, ..lost::Before::none("run-3") };
    let (first, first_fence, _) = fx.started("First concurrent stop", "m1").await;
    let (second, second_fence, _) = fx.started("Second concurrent stop", "m1").await;
    let start = fx.before.starts.begin().unwrap();
    start.started(first_fence);
    drop(start);
    let start = other.starts.begin().unwrap();
    start.started(second_fence);
    drop(start);
    let (_, initial) = notes.lookup_last(&key).await.unwrap();
    let fences = fx.attempts().stop_cuts().await;
    assert_eq!(fences, vec![old_fence, first_fence]);
    other.stopping(vec![second_fence]).await;
    assert_ne!(notes.lookup_last(&key).await.unwrap().1, initial);
    fx.before.stopping(fences).await;

    let stored: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!(stored.instance, "run-2");
    assert_eq!(stored.fences, vec![old_fence, first_fence, second_fence]);
    fx.serve_as("run-4").await;
    fx.attempts().settle_held().await;
    for task in [old, first, second] {
        let history = fx.task(&task).await;
        assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
        assert_eq!(history.task.misses, 0);
    }
}

#[tokio::test]
async fn a_failed_takeover_reread_keeps_separate_evidence_and_the_fence_unsettled_for_the_next_daemon() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, _) = fx.started("Interrupted before", "m1").await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let stops = lost::StopNotes { kv: Some(notes.clone()), key, ..Default::default() };
    stops.fail(1, 0);
    assert!(stops.read_once().await.is_err());
    fx.before = lost::Before { stops, ..lost::Before::none("run-1") };
    fx.before.stopping(vec![fence]).await;
    let separate = format!("{}.{fence}", ants_proto::stop_note_key(&p("dev-b")));
    assert!(notes.get(&separate).await.unwrap().is_some());

    fx.serve_as("run-2").await;
    let mut theirs = ants_test_support::colony_entry("dev-b", "m1");
    theirs.instance = "run-1".to_owned();
    fx.before.colony = Some(bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap());
    fx.before.entry = Some(theirs);
    fx.before.window = Duration::from_millis(500);
    let baseline = fx.stores.history_calls(&task);
    let fault = async {
        tokio::time::timeout(BOUND, async {
            while fx.stores.history_calls(&task) == baseline {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        fx.stores.fail_reads(crate::tasks::tests::ReadKind::Queue, "503 task queue", 2);
    };
    let attempts = fx.attempts();
    let ((), ()) = tokio::join!(attempts.settle_held(), fault);
    drop(attempts);
    assert!(notes.get(&separate).await.unwrap().is_some(), "the failed reread must not delete the evidence");
    assert!(fx.before.unsettled.lock().unwrap().as_ref().unwrap().contains(&fence));
    assert!(fx.task(&task).await.task.live_attempt().is_some());

    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
    assert!(notes.get(&separate).await.unwrap().is_none());
}

#[tokio::test]
async fn a_failed_takeover_reread_retries_and_counts_the_crash_on_the_same_daemon() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, _) = fx.started("A failed takeover reread retries", "m1").await;
    fx.serve_as("run-2").await;
    let mut theirs = ants_test_support::colony_entry("dev-b", "m1");
    theirs.instance = "run-1".to_owned();
    fx.before.colony = Some(bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap());
    fx.before.entry = Some(theirs);
    fx.before.window = Duration::from_millis(500);
    let baseline = fx.stores.history_calls(&task);
    let fault = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the initial attempt was read",
            async || fx.stores.history_calls(&task) > baseline,
        )
        .await;
        fx.stores.fail_reads(crate::tasks::tests::ReadKind::Queue, "503 task queue", 2);
    };
    let (_sender, events) = Events::channel();
    let attempts = fx.attempts();
    let observe = async {
        fault.await;
        ants_test_support::eventually_every(Duration::from_millis(10), BOUND, "the takeover was queued", async || {
            fx.before.takeover_pending()
        })
        .await;
        assert!(fx.before.unsettled.lock().unwrap().as_ref().unwrap().contains(&fence));
        assert!(fx.task(&task).await.task.live_attempt().is_some());
        fx.until_within(BOUND, async || {
            let history = fx.task(&task).await;
            (history.task.attempt.as_ref().unwrap().ended.as_ref().is_some()).then_some(())
        })
        .await
        .expect("the same daemon retries the failed takeover");
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the takeover retry settled",
            async || !fx.before.takeover_pending(),
        )
        .await;
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = observe => {}
    }
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
    assert!(!fx.before.takeover_pending());
}

#[tokio::test]
async fn an_initial_takeover_lookup_retries_and_counts_the_crash_on_the_same_daemon() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, _) = fx.started("An initial takeover lookup retries", "m1").await;
    fx.serve_as("run-2").await;
    fx.stores.fail_history(&task, "503 initial task history", 2);
    let (_sender, events) = Events::channel();
    let attempts = fx.attempts();
    let observe = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the initial takeover was queued",
            async || fx.before.takeover_pending(),
        )
        .await;
        assert!(fx.before.unsettled.lock().unwrap().as_ref().unwrap().contains(&fence));
        assert!(fx.task(&task).await.task.live_attempt().is_some());
        fx.until_within(BOUND, async || {
            let history = fx.task(&task).await;
            (history.task.attempt.as_ref().unwrap().ended.as_ref().is_some()).then_some(())
        })
        .await
        .expect("the same daemon retries the initial takeover");
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = observe => {}
    }
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_named_stop_fence_without_a_queue_row_is_found_in_the_task_log() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("The queue loses the named attempt", "m1").await;
    fx.stop_in_order().await;
    let row = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    fx.stores.queue.delete(row.key()).await.unwrap();
    assert!(!fx.stores.due_checked(dev_b()).await.unwrap().iter().any(|d| d.task == task));
    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.as_ref().unwrap().thread, thread);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
    assert!(!fx.before.takeover_pending());
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    assert!(notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap().is_none());
    let row = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    assert_eq!(row.reason, DueReason::Ready);
}

#[tokio::test]
async fn a_queue_row_lost_during_the_takeover_window_keeps_the_primary_stop_until_restored() {
    Box::pin(disappearing_takeover_queue(true, false, false)).await;
}

#[tokio::test]
async fn a_queue_row_lost_before_a_queued_retry_keeps_the_primary_stop_until_restored() {
    Box::pin(disappearing_takeover_queue(false, false, false)).await;
}

#[tokio::test]
async fn a_queue_row_lost_before_a_queued_retry_keeps_separate_stop_evidence_until_restored() {
    Box::pin(disappearing_takeover_queue(false, true, false)).await;
}

#[tokio::test]
async fn a_separate_takeover_restarts_while_its_queue_row_is_missing_and_wakes_after_restoration() {
    Box::pin(disappearing_takeover_queue(false, true, true)).await;
}

#[tokio::test]
async fn a_missing_queue_row_is_settled_when_the_task_log_confirms_a_replacement() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old, thread) = fx.started("A missing row must not own a replacement", "m1").await;
    let row = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    fx.serve_as("run-2").await;
    fx.stores.fail_history(&task, "503 initial task history", 2);
    fx.attempts().settle_held().await;
    assert!(fx.before.takeover.lock().unwrap().get(&thread).is_some_and(|(fence, _)| *fence == Some(old)));
    assert!(matches!(fx.ask(&task, old, TaskChange::AttemptInterrupted).await, Some(TaskOutcome::Applied { .. })));
    let replacement = restart_on(&fx, &task, &thread).await;
    fx.stores.queue.delete(row.key()).await.unwrap();
    fx.attempts().retry_takeover().await;
    assert!(!fx.before.takeover_pending());
    let history = fx.task(&task).await;
    assert_eq!(history.task.live_attempt().unwrap().fence, replacement);
    assert_eq!(history.task.misses, 0);
}

async fn disappearing_takeover_queue(window: bool, separate: bool, restart_missing: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("The queue disappears after takeover saw the attempt", "m1").await;
    let row = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let evidence = if separate { format!("{key}.{fence}") } else { key.clone() };
    if separate {
        notes.put(&evidence, serde_json::to_vec(&separate_stop(fence)).unwrap()).await.unwrap();
    } else {
        fx.stop_in_order().await;
    }
    fx.serve_as("run-2").await;
    if window {
        let mut theirs = ants_test_support::colony_entry("dev-b", "m1");
        theirs.instance = "run-1".to_owned();
        fx.before.colony = Some(bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap());
        fx.before.entry = Some(theirs);
        fx.before.window = Duration::from_millis(500);
        let attempts = fx.attempts();
        let remove = async {
            ants_test_support::eventually_every(
                Duration::from_millis(10),
                BOUND,
                "the old fence entered the window",
                async || fx.before.unsettled.lock().unwrap().as_ref().is_some_and(|fences| fences.contains(&fence)),
            )
            .await;
            fx.stores.queue.delete(row.key()).await.unwrap();
        };
        tokio::join!(attempts.settle_held(), remove);
    } else {
        fx.stores.fail_history(&task, "503 initial task history", 2);
        fx.attempts().settle_held().await;
        assert!(fx.before.takeover.lock().unwrap().get(&thread).is_some_and(|(old, _)| *old == Some(fence)));
        fx.stores.queue.delete(row.key()).await.unwrap();
        fx.attempts().retry_takeover().await;
        fx.attempts().retry_named().await;
    }
    assert!(!fx.stores.due_checked(dev_b()).await.unwrap().iter().any(|d| d.task == task));
    assert!(fx.before.takeover.lock().unwrap().get(&thread).is_some_and(|(old, _)| *old == Some(fence)));
    assert!(notes.get(&evidence).await.unwrap().is_some(), "queue absence must not erase the orderly stop");
    assert_eq!(fx.task(&task).await.task.live_attempt().unwrap().fence, fence);
    assert_eq!(fx.task(&task).await.task.misses, 0);

    if restart_missing {
        let index = format!("{key}.fences");
        assert_eq!(
            serde_json::from_slice::<Vec<u64>>(&notes.get(&index).await.unwrap().unwrap()).unwrap(),
            [fence],
            "the separate fence is discoverable without the queue"
        );
        fx.serve_as("run-3").await;
        fx.attempts().settle_held().await;
        assert!(fx.before.takeover.lock().unwrap().get(&thread).is_some_and(|(old, _)| *old == Some(fence)));
        assert_eq!(fx.task(&task).await.task.live_attempt().unwrap().fence, fence);
        assert_eq!(fx.task(&task).await.task.misses, 0);
        assert!(notes.get(&evidence).await.unwrap().is_some());
    }

    if restart_missing {
        Box::pin(restore_after_startup(&fx, &row, &task)).await;
    } else {
        fx.stores.queue.put(row.key(), serde_json::to_vec(&row).unwrap()).await.unwrap();
        if window || separate {
            fx.serve_as("run-3").await;
            fx.attempts().settle_held().await;
        } else {
            fx.attempts().retry_takeover().await;
        }
    }
    assert!(!fx.before.takeover_pending());
    fx.before.forget_stop().await;
    assert!(notes.get(&evidence).await.unwrap().is_none(), "settling clears the evidence only after the change");
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
    if restart_missing {
        assert!(notes.get(format!("{key}.fences")).await.unwrap().is_none());
        Box::pin(fx.dispatch_until(1)).await;
        let history = fx.task(&task).await;
        let replacement = history.task.live_attempt().unwrap();
        assert_ne!(replacement.fence, fence);
        assert_eq!(replacement.thread, thread);
        assert_eq!(history.task.misses, 0);
        assert_eq!(fx.sent().len(), 1, "one replacement wake");
    }
}

async fn restore_after_startup(fx: &Fixture, row: &TaskDue, task: &TaskId) {
    fx.before.settled.send_replace(false);
    let (_sender, events) = Events::channel();
    let attempts = fx.attempts();
    let observe = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the restarted daemon settled startup with the row still missing",
            async || *fx.before.settled.borrow(),
        )
        .await;
        assert!(fx.before.takeover_pending());
        assert!(!fx.stores.due_checked(dev_b()).await.unwrap().iter().any(|d| d.task == *task));
        fx.stores.queue.put(row.key(), serde_json::to_vec(row).unwrap()).await.unwrap();
        fx.until_within(BOUND, async || {
            let history = fx.task(task).await;
            history.task.attempt.as_ref().unwrap().ended.as_ref().map(|_| ())
        })
        .await
        .expect("the same restarted daemon retries after restoration");
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the restored takeover cleaned up",
            async || !fx.before.takeover_pending(),
        )
        .await;
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = observe => {}
    }
}

fn separate_stop(fence: u64) -> lost::StopNote {
    lost::StopNote {
        machine: "m1".to_owned(),
        instance: "run-1".to_owned(),
        at: chrono::Utc::now(),
        fences: vec![fence],
        lost: Vec::new(),
        gone: Vec::new(),
        pending: Vec::new(),
    }
}

#[tokio::test]
async fn gone_keeps_a_missing_queue_row_with_primary_stop_evidence_and_counts_the_loss() {
    Box::pin(gone_missing_takeover_queue(false)).await;
}

#[tokio::test]
async fn gone_keeps_a_missing_queue_row_with_separate_stop_evidence_and_counts_the_loss() {
    Box::pin(gone_missing_takeover_queue(true)).await;
}

#[tokio::test]
async fn gone_keeps_a_named_primary_fence_before_startup_recovery_has_queued_it() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("Gone races startup recovery of a named fence", "m1").await;
    let row = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    fx.stop_in_order().await;
    fx.stores.queue.delete(row.key()).await.unwrap();
    fx.serve_as("run-2").await;
    let event = Event::gone(thread.clone());
    assert!(!fx.attempts().handle(&event).await);
    assert!(fx.before.gone_at(&thread).is_some());
    assert!(!fx.before.takeover_pending());
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

async fn gone_missing_takeover_queue(separate: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("Gone with a missing takeover queue row", "m1").await;
    let row = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    if separate {
        notes.put(format!("{key}.{fence}"), serde_json::to_vec(&separate_stop(fence)).unwrap()).await.unwrap();
    } else {
        fx.stop_in_order().await;
    }
    fx.serve_as("run-2").await;
    fx.stores.fail_history(&task, "503 initial task history", 2);
    fx.attempts().settle_held().await;
    assert_eq!(fx.before.takeover_fence(&thread), Some(Some(fence)));
    fx.stores.queue.delete(row.key()).await.unwrap();
    let event = Event::gone(thread.clone());
    assert!(!fx.attempts().handle(&event).await, "missing projection is not authoritative absence");
    assert!(fx.before.gone_at(&thread).is_some());
    assert!(notes.get(format!("{key}.gone.{thread}")).await.unwrap().is_some());
    fx.attempts().retry_takeover().await;
    assert!(fx.before.gone_at(&thread).is_some());
    assert_eq!(fx.task(&task).await.task.live_attempt().unwrap().fence, fence);
    fx.stores.queue.put(row.key(), serde_json::to_vec(&row).unwrap()).await.unwrap();
    fx.attempts().retry_takeover().await;
    assert!(fx.attempts().handle(&event).await);
    assert!(!fx.before.takeover_pending());
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
    assert!(fx.before.gone_at(&thread).is_none());
    assert!(notes.get(format!("{key}.gone.{thread}")).await.unwrap().is_none());
}

#[tokio::test]
async fn a_malformed_separate_fence_index_does_not_block_known_valid_evidence() {
    Box::pin(separate_index_failure(true)).await;
}

#[tokio::test]
async fn a_failed_separate_fence_index_does_not_block_known_valid_evidence() {
    Box::pin(separate_index_failure(false)).await;
}

async fn separate_index_failure(malformed: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("A known separate note survives index failure", "m1").await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let index = format!("{key}.fences");
    notes.put(format!("{key}.{fence}"), serde_json::to_vec(&separate_stop(fence)).unwrap()).await.unwrap();
    if malformed {
        notes.put(&index, b"not an index".to_vec()).await.unwrap();
    }
    fx.serve_as("run-2").await;
    if !malformed {
        fx.before.stops.fail_key(&index, 20);
    }
    fx.attempts().settle_held().await;
    assert!(!fx.before.takeover_pending());
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
    assert!(notes.get(&index).await.unwrap().is_none());
    assert!(notes.get(format!("{key}.{fence}")).await.unwrap().is_none());
    Box::pin(fx.dispatch_until(1)).await;
    let replacement = fx.task(&task).await.task.live_attempt().unwrap().clone();
    assert_ne!(replacement.fence, fence);
    assert_eq!(replacement.thread, thread);
    assert_eq!(fx.sent().len(), 1);
}

#[tokio::test]
async fn a_takeover_retry_does_not_adopt_the_replacement_its_dispatcher_started() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old, thread) = fx.started("A takeover must not own its replacement", "m1").await;
    fx.serve_as("run-2").await;
    fx.stores.fail_history(&task, "503 initial task history", 2);
    let (_sender, events) = Events::channel();
    let attempts = fx.attempts();
    let observe = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the old takeover was queued",
            async || fx.before.takeover.lock().unwrap().get(&thread).is_some_and(|(fence, _)| *fence == Some(old)),
        )
        .await;
        assert!(matches!(fx.ask(&task, old, TaskChange::AttemptInterrupted).await, Some(TaskOutcome::Applied { .. })));
        Box::pin(fx.dispatch_until(1)).await;
        let replacement = fx.task(&task).await.task.attempt.unwrap();
        assert_ne!(replacement.fence, old);
        assert_eq!(replacement.thread, thread);
        assert!(replacement.is_live());
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the old takeover was released",
            async || !fx.before.takeover_pending(),
        )
        .await;
        let history = fx.task(&task).await;
        assert_eq!(history.task.attempt.as_ref().unwrap().fence, replacement.fence);
        assert!(history.task.live_attempt().is_some());
        assert_eq!(history.task.misses, 0);
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = observe => {}
    }
}

#[tokio::test]
async fn a_ready_row_takeover_retry_leaves_an_already_recorded_replacement_live() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old, thread) = fx.started("A Ready row cannot own the dispatcher's replacement", "m1").await;
    assert!(matches!(fx.ask(&task, old, TaskChange::AttemptInterrupted).await, Some(TaskOutcome::Applied { .. })));
    let ready = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    assert_eq!(ready.fence, None);
    fx.serve_as("run-2").await;
    fx.stores.fail_reads(crate::tasks::tests::ReadKind::History, "503 Ready row task history", 2);
    fx.attempts().settle_held().await;
    assert!(fx.before.takeover.lock().unwrap().get(&thread).is_some_and(|(fence, _)| fence.is_none()));

    let fence = restart_on(&fx, &task, &thread).await;
    let start = fx.before.starts.begin().unwrap();
    start.started(fence);
    drop(start);
    fx.stores.queue.put(ready.key(), serde_json::to_vec(&ready).unwrap()).await.unwrap();
    fx.attempts().retry_takeover().await;
    assert!(!fx.before.takeover_pending());
    let history = fx.task(&task).await;
    assert_eq!(history.task.live_attempt().unwrap().fence, fence);
    assert_eq!(history.task.misses, 0);
}

#[tokio::test]
async fn takeover_leaves_a_replacement_live_while_its_dispatcher_is_awaiting_the_keeper() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old, thread) = fx.started("The dispatcher's in-flight replacement is not lost", "m1").await;
    assert!(matches!(fx.ask(&task, old, TaskChange::AttemptInterrupted).await, Some(TaskOutcome::Applied { .. })));
    let ready = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    assert_eq!(ready.fence, None);
    fx.serve_as("run-2").await;
    fx.stores.fail_reads(crate::tasks::tests::ReadKind::History, "503 Ready row task history", 2);
    fx.attempts().settle_held().await;
    assert!(fx.before.takeover.lock().unwrap().get(&thread).is_some_and(|(fence, _)| fence.is_none()));

    let requested = Arc::default();
    let release = Arc::new(tokio::sync::Notify::new());
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Blocked(Arc::clone(&requested), Arc::clone(&release))]);
    let dispatcher = fx.dispatcher();
    let observe = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the dispatcher tracked its in-flight request",
            async || !requested.lock().unwrap().is_empty(),
        )
        .await;
        let request = requested.lock().unwrap().first().unwrap().clone();
        let (_, fence) = applied(fx.lead.ask(&request).await.unwrap());
        let history = fx.task(&task).await;
        assert_eq!(history.task.live_attempt().unwrap().fence, fence);
        assert!(history.events.iter().any(|(at, event)| *at == fence && event.request == Some(request.id)));
        assert_eq!(fx.sent().len(), 0, "the dispatcher still awaits the keeper and has recorded no fence");
        fx.stores.queue.put(ready.key(), serde_json::to_vec(&ready).unwrap()).await.unwrap();
        fx.attempts().settle_held().await;
        let history = fx.task(&task).await;
        assert_eq!(history.task.live_attempt().unwrap().fence, fence);
        assert_eq!(history.task.misses, 0);
        fx.attempts().retry_takeover().await;
        assert!(!fx.before.takeover_pending());
        let history = fx.task(&task).await;
        assert_eq!(history.task.live_attempt().unwrap().fence, fence);
        assert_eq!(history.task.misses, 0);
        release.notify_one();
    };
    tokio::select! {
        () = dispatcher.run(Default::default) => panic!("the dispatcher is still running"),
        () = observe => {}
    }
}

#[tokio::test]
async fn takeover_after_the_window_leaves_the_dispatchers_in_flight_replacement_live() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old, thread) = fx.started("The window cannot own an in-flight replacement", "m1").await;
    fx.serve_as("run-2").await;
    let mut theirs = ants_test_support::colony_entry("dev-b", "m1");
    theirs.instance = "run-1".to_owned();
    fx.before.colony = Some(bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap());
    fx.before.entry = Some(theirs);
    fx.before.window = Duration::from_secs(2);
    let requested = Arc::default();
    let release = Arc::new(tokio::sync::Notify::new());
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Blocked(Arc::clone(&requested), Arc::clone(&release))]);
    let dispatcher = fx.dispatcher();
    let attempts = fx.attempts();
    let observe = Box::pin(async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the old fence entered the window",
            async || fx.before.unsettled.lock().unwrap().as_ref().is_some_and(|fences| fences.contains(&old)),
        )
        .await;
        let mut end = TaskRequest::new(
            &Requester::Ant(p("dev-b")),
            TaskOp::Change { task: task.clone(), change: TaskChange::AttemptInterrupted },
        );
        end.fence = Some(old);
        assert!(matches!(fx.lead.ask(&end).await.unwrap(), Some(TaskOutcome::Applied { .. })));
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the dispatcher tracked its replacement",
            async || !requested.lock().unwrap().is_empty(),
        )
        .await;
        let request = requested.lock().unwrap().first().unwrap().clone();
        let (_, fence) = applied(fx.lead.ask(&request).await.unwrap());
        let history = fx.task(&task).await;
        assert_eq!(history.task.live_attempt().unwrap().fence, fence);
        assert_eq!(history.task.live_attempt().unwrap().thread, thread);
        assert_eq!(history.task.misses, 0);
        assert!(
            fx.before.unsettled.lock().unwrap().as_ref().is_some_and(|fences| fences.contains(&old)),
            "the replacement is stored before the takeover window ends"
        );
        fence
    });
    let ((), fence) = tokio::time::timeout(
        BOUND,
        Box::pin(async {
            tokio::select! {
                () = dispatcher.run(Default::default) => panic!("the dispatcher is still running"),
                outcome = async { tokio::join!(attempts.settle_held(), observe) } => outcome,
            }
        }),
    )
    .await
    .expect("the window settles while the dispatcher's start is in flight");
    release.notify_one();
    let history = fx.task(&task).await;
    assert_eq!(history.task.live_attempt().unwrap().fence, fence);
    assert_eq!(history.task.misses, 0);
}

#[tokio::test]
async fn a_takeover_retry_refreshes_absent_separate_stop_evidence_after_an_initial_lookup_failure() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, _) = fx.started("The separate stop arrives after the initial lookup fails", "m1").await;
    fx.serve_as("run-2").await;
    fx.stores.fail_history(&task, "503 initial task history", 2);
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.{fence}");
    let (_sender, events) = Events::channel();
    let attempts = fx.attempts();
    let observe = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the initial takeover was queued after reading absent separate evidence",
            async || fx.before.takeover_pending(),
        )
        .await;
        assert_eq!(fx.before.stops.fences.lock().unwrap().get(&fence), Some(&None));
        assert!(fx.task(&task).await.task.live_attempt().is_some());
        assert!(notes.get(&separate).await.unwrap().is_none());
        let note = lost::StopNote {
            machine: "m1".to_owned(),
            instance: "run-1".to_owned(),
            at: chrono::Utc::now(),
            fences: vec![fence],
            lost: Vec::new(),
            gone: Vec::new(),
            pending: Vec::new(),
        };
        notes.put(&separate, serde_json::to_vec(&note).unwrap()).await.unwrap();
        assert!(notes.get(&key).await.unwrap().is_none(), "only separate evidence names the fence");
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the takeover retry settled",
            async || !fx.before.takeover_pending(),
        )
        .await;
        assert!(fx.before.named_before(fence), "the retry refreshed the separate evidence");
        assert!(notes.get(&separate).await.unwrap().is_none(), "the settled fence's evidence was cleaned up");
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = observe => {}
    }
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
}

#[tokio::test]
async fn a_failed_primary_refresh_does_not_block_events_or_other_takeover_retries() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (first, _, _) = fx.started("First queued takeover", "m1").await;
    let (second, _, _) = fx.started("Second queued takeover", "m1").await;
    fx.before.stopping(vec![999999]).await;
    fx.serve_as("run-2").await;
    assert!(fx.before.stops.known().is_some());
    fx.stores.fail_history(&first, "503 initial task history", 2);
    fx.stores.fail_history(&second, "503 initial task history", 2);
    let (sender, events) = Events::channel();
    let attempts = fx.attempts();
    let observe = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "both takeovers were queued",
            async || fx.before.takeover.lock().unwrap().len() == 2,
        )
        .await;
        let (one, two) = (fx.stores.history_calls(&first), fx.stores.history_calls(&second));
        fx.before.stops.fail(100, 0);
        let (other, _, thread) = fx.started("An unrelated event progresses", "m1").await;
        sender.send(Event::gone(thread));
        fx.until_within(BOUND, async || {
            let history = fx.task(&other).await;
            (history.task.attempt.as_ref().unwrap().ended.as_ref().is_some()).then_some(())
        })
        .await
        .expect("an unrelated event progresses during sustained primary failures");
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "both queued takeovers retried",
            async || fx.stores.history_calls(&first) > one && fx.stores.history_calls(&second) > two,
        )
        .await;
        assert!(fx.before.stops.read_once().await.is_err(), "primary faults remain in effect");
        assert!(fx.before.stops.known().is_some(), "the prior primary evidence stays known");
        assert!(fx.before.takeover_pending());
        assert_eq!(fx.task(&other).await.task.misses, 1);
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = observe => {}
    }
}

#[tokio::test]
async fn a_malformed_separate_stop_does_not_block_new_takeover_retries() {
    Box::pin(malformed_takeover_evidence(false)).await;
}

#[tokio::test]
async fn a_malformed_separate_loss_does_not_block_new_takeover_retries() {
    Box::pin(malformed_takeover_evidence(true)).await;
}

#[tokio::test]
async fn a_malformed_separate_gone_does_not_block_initial_or_retried_takeovers() {
    Box::pin(malformed_gone_takeover(false)).await;
}

#[tokio::test]
async fn a_separate_gone_for_another_thread_does_not_block_initial_or_retried_takeovers() {
    Box::pin(malformed_gone_takeover(true)).await;
}

async fn malformed_gone_takeover(wrong_thread: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (first, _, thread) = fx.started("Malformed Gone evidence", "m1").await;
    fx.serve_as("run-2").await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let separate = format!("{}.gone.{thread}", ants_proto::stop_note_key(&p("dev-b")));
    let value = if wrong_thread {
        serde_json::to_vec(&lost::GoneThread { thread: ThreadId::generate(), at: chrono::Utc::now() }).unwrap()
    } else {
        b"not a Gone event".to_vec()
    };
    notes.put(&separate, value).await.unwrap();
    let (other, _, _) = fx.started("Another initial takeover progresses", "m1").await;
    let attempts = fx.attempts();
    tokio::time::timeout(BOUND, attempts.settle_held())
        .await
        .expect("initial takeover did not block on malformed Gone");
    assert!(fx.task(&first).await.task.live_attempt().is_some());
    assert_eq!(fx.task(&other).await.task.misses, 1);
    assert!(fx.before.takeover_pending());

    let (_sender, events) = Events::channel();
    let observe = async {
        let (other, _, thread) = fx.started("Another retry progresses", "m1").await;
        let fence = fx.task(&other).await.task.live_attempt().unwrap().fence;
        fx.before.retry_takeover(&thread, Some(fence), true);
        ants_test_support::eventually_every(Duration::from_millis(10), BOUND, "the other retry settled", async || {
            fx.task(&other).await.task.live_attempt().is_none()
        })
        .await;
        assert_eq!(fx.task(&other).await.task.misses, 1);
        assert!(fx.task(&first).await.task.live_attempt().is_some());
        assert!(fx.before.takeover_pending());
        notes.delete(&separate).await.unwrap();
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the repaired takeover settled",
            async || fx.task(&first).await.task.live_attempt().is_none(),
        )
        .await;
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = observe => {}
    }
    assert_eq!(fx.task(&first).await.task.misses, 1);
    assert_eq!(fx.task(&first).await.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
}

async fn malformed_takeover_evidence(loss: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (first, fence, _) = fx.started("Malformed takeover evidence", "m1").await;
    fx.serve_as("run-2").await;
    fx.stores.fail_history(&first, "503 initial task history", 2);
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = if loss { format!("{key}.lost.{fence}") } else { format!("{key}.{fence}") };
    let (_sender, events) = Events::channel();
    let attempts = fx.attempts();
    let observe = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the initial takeover queued",
            async || fx.before.takeover_pending(),
        )
        .await;
        notes.put(&separate, b"not a stop note".to_vec()).await.unwrap();
        let baseline = fx.stores.history_calls(&first);
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the malformed fence retried",
            async || fx.stores.history_calls(&first) > baseline,
        )
        .await;
        let (other, _, thread) = fx.started("Another takeover progresses", "m1").await;
        fx.before.retry_takeover(&thread, Some(fx.task(&other).await.task.live_attempt().unwrap().fence), true);
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the other takeover settled",
            async || fx.task(&other).await.task.live_attempt().is_none(),
        )
        .await;
        assert_eq!(fx.task(&other).await.task.misses, 1);
        assert!(
            fx.task(&first).await.task.live_attempt().is_some(),
            "malformed evidence never settles the first fence"
        );
        assert!(fx.before.takeover_pending(), "the first takeover stays queued while its evidence is malformed");
        assert!(notes.get(&separate).await.unwrap().is_some());
        notes.delete(&separate).await.unwrap();
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the repaired takeover settled",
            async || !fx.before.takeover_pending(),
        )
        .await;
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = observe => {}
    }
    let history = fx.task(&first).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_failed_task_lookup_or_interruption_write_keeps_the_previous_stop_note() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, _, _) = fx.started("Port the slider", "m1").await;
    fx.stop_in_order().await;

    fx.serve_as("run-2").await;
    fx.stores.fail_history(&task, "503 task history", 2);
    fx.attempts().settle_held().await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    assert!(
        notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap().is_some(),
        "task lookup failed: note stays"
    );
    assert!(fx.task(&task).await.task.live_attempt().is_some());

    fx.serve_as("run-3").await;
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(Arc::default())]);
    fx.attempts().settle_held().await;
    assert!(notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap().is_some(), "write failed: note stays");
    assert!(fx.task(&task).await.task.live_attempt().is_some());

    fx.serve_as("run-4").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
    assert!(notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap().is_none());
}

#[tokio::test]
async fn a_failed_loss_write_keeps_the_crashed_fence_unsettled_through_an_orderly_replacement_stop() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, _) = fx.started("Crashed before the loss write", "m1").await;

    fx.serve_as("run-2").await;
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(Arc::default())]);
    fx.attempts().settle_held().await;
    assert!(fx.before.unsettled.lock().unwrap().as_ref().unwrap().contains(&fence));
    assert!(fx.task(&task).await.task.live_attempt().is_some());
    fx.stop_in_order().await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(!note.fences.contains(&fence), "an orderly replacement must not claim the failed loss");

    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn an_unanswered_loss_write_that_was_stored_settles_the_crashed_fence() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, _) = fx.started("Crashed with the loss stored", "m1").await;

    fx.serve_as("run-2").await;
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Lost]);
    fx.attempts().settle_held().await;
    assert!(!fx.before.unsettled.lock().unwrap().as_ref().unwrap().contains(&fence));
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_failed_gone_loss_is_not_claimed_by_an_orderly_stop_and_counts_on_the_next_daemon() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("Dead letter before loss write", "m1").await;
    let start = fx.before.starts.begin().unwrap();
    start.started(fence);
    drop(start);
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(Arc::default())]);
    assert!(!fx.attempts().handle(&Event::gone(thread)).await);
    assert!(fx.before.unsettled.lock().unwrap().as_ref().unwrap().contains(&fence));
    assert!(fx.task(&task).await.task.live_attempt().is_some());
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.lost.{fence}");
    assert!(notes.get(&separate).await.unwrap().is_some());

    fx.stop_in_order().await;
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(!note.fences.contains(&fence), "an orderly stop cannot claim the failed Gone loss");
    assert!(note.lost.contains(&fence));

    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
    assert!(notes.get(&separate).await.unwrap().is_none());
}

#[tokio::test]
async fn separate_gone_loss_overrides_an_older_stop_note_naming_the_fence() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("Dead letter after earlier stop evidence", "m1").await;
    fx.stop_in_order().await;
    fx.serve_as("run-2").await;
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(Arc::default())]);
    assert!(!fx.attempts().handle(&Event::gone(thread)).await);
    fx.stop_in_order().await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(!note.fences.contains(&fence), "the earlier stop cannot override a failed Gone loss");
    assert!(note.lost.contains(&fence));

    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_separate_gone_loss_survives_a_failed_stop_publication_and_overrides_the_older_note() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("Dead letter with an unread replacement stop", "m1").await;
    fx.stop_in_order().await;
    fx.serve_as("run-2").await;
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(Arc::default())]);
    assert!(!fx.attempts().handle(&Event::gone(thread)).await);
    fx.before.stops.fail(0, 5);
    fx.stop_in_order().await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(note.fences.contains(&fence), "the old primary note must be preserved when publication fails");
    assert!(notes.get(format!("{key}.lost.{fence}")).await.unwrap().is_some());

    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_failed_gone_loss_overrides_an_unresolved_start_for_the_same_request() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("Dead letter for an unanswered start", "m1").await;
    let history = fx.task(&task).await;
    let request = history.events.iter().find_map(|(at, event)| {
        (*at == fence && matches!(event.change, TaskChange::AttemptStarted { .. })).then_some(event.request.unwrap())
    });
    let request = request.unwrap();
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let pending =
        lost::Pending { task: task.clone(), request, expires: chrono::Utc::now() + chrono::TimeDelta::minutes(5) };
    let prior = lost::StopNote {
        machine: "m1".to_owned(),
        instance: "run-1".to_owned(),
        at: chrono::Utc::now(),
        fences: Vec::new(),
        lost: Vec::new(),
        gone: Vec::new(),
        pending: vec![pending],
    };
    notes.put(&key, serde_json::to_vec(&prior).unwrap()).await.unwrap();
    fx.serve_as("run-2").await;
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(Arc::default())]);
    assert!(!fx.attempts().handle(&Event::gone(thread)).await);
    fx.stop_in_order().await;

    fx.serve_as("run-3").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
    assert!(notes.get(&key).await.unwrap().is_none());
}

#[tokio::test]
async fn a_gone_event_with_a_failed_queue_lookup_survives_an_orderly_stop_and_counts_once() {
    Box::pin(gone_lookup_failure(false)).await;
}

#[tokio::test]
async fn a_gone_event_with_a_failed_history_lookup_survives_even_when_the_stop_cannot_read_it() {
    Box::pin(gone_lookup_failure(true)).await;
}

async fn gone_lookup_failure(history: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("Dead letter with an unavailable attempt lookup", "m1").await;
    let start = fx.before.starts.begin().unwrap();
    start.started(fence);
    drop(start);
    if history {
        fx.stores.fail_history(&task, "503 task history", 4);
    } else {
        fx.stores.fail_reads(crate::tasks::tests::ReadKind::Queue, "503 task queue", 2);
    }
    assert!(!fx.attempts().handle(&Event::gone(thread.clone())).await);
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.gone.{thread}");
    assert!(notes.get(&separate).await.unwrap().is_some());
    fx.stop_in_order().await;
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(note.gone.iter().any(|gone| gone.thread == thread));
    if !history {
        assert!(!note.fences.contains(&fence), "the recovered lookup must exclude the genuine loss");
        assert!(note.lost.contains(&fence));
    }

    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
    assert!(notes.get(&separate).await.unwrap().is_none());
}

#[tokio::test]
async fn a_gone_event_retries_a_transient_lookup_and_settles_the_loss_on_the_same_daemon() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, _, thread) = fx.started("Dead letter with a retryable lookup", "m1").await;
    fx.stores.fail_reads(crate::tasks::tests::ReadKind::Queue, "503 task queue", 2);
    let event = Event::gone(thread);
    assert!(!fx.attempts().handle(&event).await);
    assert!(fx.attempts().handle(&event).await);
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_gone_recorded_during_a_slow_lookup_overrides_concurrent_takeover_of_the_prior_stop() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("The Gone races takeover", "m1").await;
    fx.stop_in_order().await;
    fx.serve_as("run-2").await;
    fx.stores.slow_history(&task, Duration::from_millis(700), 1);
    let event = Event::gone(thread.clone());
    let attempts = fx.attempts();
    let race = async {
        let baseline = fx.stores.history_calls(&task);
        let gone = attempts.handle(&event);
        tokio::pin!(gone);
        tokio::select! {
            () = ants_test_support::eventually_every(Duration::from_millis(10), BOUND, "the Gone lookup entered", async || {
                fx.stores.history_calls(&task) > baseline
            }) => {}
            _ = &mut gone => panic!("the Gone lookup did not wait"),
        }
        assert!(fx.before.gone_at(&thread).is_some(), "Gone is recorded before its lookup finishes");
        attempts.settle_held().await;
        assert!(gone.await);
    };
    tokio::join!(race);
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_gone_published_while_interruption_is_committing_wins_and_counts_once() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("The Gone races the interruption commit", "m1").await;
    fx.stop_in_order().await;
    fx.serve_as("run-2").await;
    let gate = crate::tasks::keeper::tests::Gate::default();
    fx.keeping.gate_interruptions(gate.clone()).await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.lost.{fence}");
    let gone = format!("{key}.gone.{thread}");
    let attempts = fx.attempts();
    let settling = attempts.settle_held();
    tokio::pin!(settling);
    tokio::select! {
        () = gate.entered.notified() => {}
        () = &mut settling => panic!("the interruption did not reach the commit gate"),
    }
    let event = Event::gone(thread.clone());
    let handling = attempts.handle(&event);
    tokio::pin!(handling);
    tokio::select! {
        () = ants_test_support::eventually_every(Duration::from_millis(10), BOUND, "the competing Gone durably recorded its loss", async || {
            notes.get(&separate).await.unwrap().is_some() && notes.get(&gone).await.unwrap().is_some()
        }) => {}
        _ = &mut handling => panic!("the competing loss did not wait for the keeper"),
    }
    assert!(fx.task(&task).await.task.live_attempt().is_some());
    gate.release.add_permits(1);
    tokio::join!(settling, handling);
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
    assert!(notes.get(&separate).await.unwrap().is_none());
    assert!(notes.get(&gone).await.unwrap().is_none());
}

#[tokio::test]
async fn the_keeper_honors_primary_loss_and_gone_when_separate_evidence_is_unavailable() {
    for loss in [false, true] {
        let Some(mut fx) = Fixture::start().await else { return };
        fx.serve_as("run-1").await;
        fx.attempts().settle_held().await;
        let (task, fence, thread) = fx.started("The primary note preserves a loss", "m1").await;
        fx.stop_in_order().await;
        let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
        let key = ants_proto::stop_note_key(&p("dev-b"));
        let mut note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
        if loss {
            note.lost.push(fence);
        } else {
            note.gone.push(lost::GoneThread { thread: thread.clone(), at: chrono::Utc::now() });
        }
        notes.put(&key, serde_json::to_vec(&note).unwrap()).await.unwrap();
        assert!(matches!(
            fx.ask(&task, fence, TaskChange::AttemptInterrupted).await,
            Some(TaskOutcome::Applied { .. })
        ));
        let history = fx.task(&task).await;
        assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
        assert_eq!(history.task.misses, 1);
        assert!(notes.get(format!("{key}.lost.{fence}")).await.unwrap().is_none());
        assert!(notes.get(format!("{key}.gone.{thread}")).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn a_pending_start_with_malformed_loss_retries_without_blocking_another_takeover() {
    Box::pin(pending_malformed_evidence(false)).await;
}

#[tokio::test]
async fn a_pending_start_with_malformed_gone_retries_without_blocking_another_takeover() {
    Box::pin(pending_malformed_evidence(true)).await;
}

async fn pending_malformed_evidence(gone: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let assigned = create(&human(), "Pending with bad evidence", |d| {
        d.assignee = Some(ants_proto::Assignee::Ant { ant: p("dev-b") });
    });
    let (task, _) = applied(fx.lead.ask(&assigned).await.unwrap());
    let thread = ThreadId::generate();
    let change = TaskChange::AttemptStarted {
        ant: p("dev-b"),
        thread: thread.clone(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let request = TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change });
    let mut start = fx.before.starts.begin().unwrap();
    start.track(&task, &request);
    start.pending(&task, &request);
    drop(start);
    fx.stop_in_order().await;
    let (_, fence) = applied(fx.keeping.ask(&request).await.unwrap());
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = if gone { format!("{key}.gone.{thread}") } else { format!("{key}.lost.{fence}") };
    notes.put(&separate, b"not stop evidence".to_vec()).await.unwrap();
    fx.serve_as("run-2").await;
    let (other, _, _) = fx.started("Another takeover while pending evidence is malformed", "m1").await;
    let (_sender, events) = Events::channel();
    let attempts = fx.attempts();
    let observe = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the other takeover settled",
            async || fx.task(&other).await.task.live_attempt().is_none(),
        )
        .await;
        assert_eq!(fx.task(&other).await.task.misses, 1);
        assert!(fx.task(&task).await.task.live_attempt().is_some());
        assert!(fx.before.stops.known_pending().iter().any(|pending| fx.before.stops.unresolved(pending)));
        notes.delete(&separate).await.unwrap();
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the pending start recovered",
            async || fx.task(&task).await.task.live_attempt().is_none(),
        )
        .await;
    };
    tokio::select! {
        () = attempts.run(events) => panic!("the attempts loop is still running"),
        () = observe => {}
    }
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
}

#[tokio::test]
async fn a_queued_gone_event_never_ends_a_replacement_started_after_it_on_the_same_thread() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, old_fence, thread) = fx.started("The old attempt is gone", "m1").await;
    let event = Event::gone(thread.clone());
    fx.stores.fail_reads(crate::tasks::tests::ReadKind::Queue, "503 task queue", 2);
    assert!(!fx.attempts().handle(&event).await);
    assert!(matches!(
        fx.ask(&task, old_fence, TaskChange::AttemptInterrupted).await,
        Some(TaskOutcome::Applied { .. })
    ));
    let fence = restart_on(&fx, &task, &thread).await;
    assert!(fx.attempts().handle(&event).await, "the event for the old attempt is settled, not retried");
    let history = fx.task(&task).await;
    assert_eq!(history.task.live_attempt().unwrap().fence, fence);
    assert_eq!(history.task.misses, 0);
}

#[tokio::test]
async fn a_confirmed_absence_clears_gone_evidence_so_an_orderly_stop_names_the_next_attempt() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old_fence, thread) = fx.started("The old attempt ends while Gone is queued", "m1").await;
    assert!(matches!(
        fx.ask(&task, old_fence, TaskChange::AttemptInterrupted).await,
        Some(TaskOutcome::Applied { .. })
    ));
    let event = Event::gone(thread.clone());
    fx.stores.fail_reads(crate::tasks::tests::ReadKind::Queue, "503 task queue", 2);
    assert!(!fx.attempts().handle(&event).await);
    fx.before.stopping(Vec::new()).await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.gone.{thread}");
    assert!(notes.get(&separate).await.unwrap().is_some());
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(note.gone.iter().any(|gone| gone.thread == thread));
    assert!(fx.attempts().handle(&event).await);
    assert!(notes.get(&separate).await.unwrap().is_none());
    assert!(!fx.before.stops.gone.lock().unwrap().contains_key(&thread));
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(note.gone.is_empty());

    let fence = restart_on(&fx, &task, &thread).await;
    let start = fx.before.starts.begin().unwrap();
    start.started(fence);
    drop(start);
    fx.stop_in_order().await;
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(note.fences.contains(&fence));
    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
}

#[tokio::test]
async fn a_gone_event_at_the_replacement_start_is_stale_for_its_thread() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, old_fence, thread) = fx.started("The old attempt ends at the same timestamp", "m1").await;
    assert!(matches!(
        fx.ask(&task, old_fence, TaskChange::AttemptInterrupted).await,
        Some(TaskOutcome::Applied { .. })
    ));
    let fence = restart_on(&fx, &task, &thread).await;
    let history = fx.task(&task).await;
    let at = history.task.live_attempt().unwrap().started_at;
    assert!(fx.attempts().handle(&Event::Gone { thread, at }).await);
    let history = fx.task(&task).await;
    assert_eq!(history.task.live_attempt().unwrap().fence, fence);
    assert_eq!(history.task.misses, 0);
}

#[tokio::test]
async fn an_orderly_stop_racing_a_gone_loss_cannot_claim_it_even_when_separate_storage_fails() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, fence, thread) = fx.started("The stop races the genuine loss", "m1").await;
    let start = fx.before.starts.begin().unwrap();
    start.started(fence);
    drop(start);
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.lost.{fence}");
    fx.before.stops.fail_key(&separate, 3);
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(Arc::default())]);
    let event = Event::gone(thread);
    let attempts = fx.attempts();
    let handling = attempts.handle(&event);
    let stopping = async {
        ants_test_support::eventually_every(Duration::from_millis(10), BOUND, "the Gone loss was marked", async || {
            fx.before.stops.lost.lock().unwrap().contains(&fence)
        })
        .await;
        fx.stop_in_order().await;
    };
    let (settled, ()) = tokio::join!(handling, stopping);
    assert!(!settled);
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(!note.fences.contains(&fence));
    assert!(note.lost.contains(&fence));

    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn a_gone_event_retries_a_stale_queue_fence_for_a_replacement_on_the_same_thread() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, old_fence, thread) = fx.started("The queue lags the replacement", "m1").await;
    let old = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    assert!(matches!(
        fx.ask(&task, old_fence, TaskChange::AttemptInterrupted).await,
        Some(TaskOutcome::Applied { .. })
    ));
    let fence = restart_on(&fx, &task, &thread).await;
    let current =
        crate::tasks::queue::candidate(&fx.task(&task).await.task, &Default::default(), chrono::Utc::now()).unwrap();
    fx.stores.queue.put(old.key(), serde_json::to_vec(&old).unwrap()).await.unwrap();
    let event = Event::gone(thread);
    assert!(!fx.attempts().handle(&event).await, "old queue evidence is not confirmed absence");
    assert_eq!(fx.task(&task).await.task.live_attempt().unwrap().fence, fence);
    fx.stores.queue.put(current.key(), serde_json::to_vec(&current).unwrap()).await.unwrap();
    assert!(fx.attempts().handle(&event).await);
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn takeover_reconstructs_a_replacement_hidden_by_a_stale_fence_at_startup() {
    Box::pin(stale_fenced_queue_replacement(false)).await;
}

#[tokio::test]
async fn takeover_reconstructs_a_replacement_hidden_by_a_stale_fence_after_the_window() {
    Box::pin(stale_fenced_queue_replacement(true)).await;
}

async fn stale_fenced_queue_replacement(window: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old, thread) = fx.started("A stale fence hides the replacement", "m1").await;
    let stale = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    assert_eq!(stale.fence, Some(old));
    fx.serve_as("run-2").await;
    if window {
        let mut theirs = ants_test_support::colony_entry("dev-b", "m1");
        theirs.instance = "run-1".to_owned();
        fx.before.colony = Some(bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap());
        fx.before.entry = Some(theirs);
        fx.before.window = Duration::from_millis(500);
    }
    let replace = async {
        if window {
            ants_test_support::eventually_every(
                Duration::from_millis(10),
                BOUND,
                "the old fence entered the window",
                async || fx.before.unsettled.lock().unwrap().as_ref().is_some_and(|fences| fences.contains(&old)),
            )
            .await;
        }
        assert!(matches!(fx.ask(&task, old, TaskChange::AttemptInterrupted).await, Some(TaskOutcome::Applied { .. })));
        let fence = restart_on(&fx, &task, &thread).await;
        fx.stores.queue.put(stale.key(), serde_json::to_vec(&stale).unwrap()).await.unwrap();
        assert!(!fx.attempts().handle(&Event::gone(thread.clone())).await, "the stale fence is not confirmed absence");
        assert_eq!(fx.task(&task).await.task.live_attempt().unwrap().fence, fence);
        let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
        let key = format!("{}.gone.{thread}", ants_proto::stop_note_key(&p("dev-b")));
        assert!(notes.get(&key).await.unwrap().is_some(), "the genuine loss is preserved");
        fence
    };
    let fence = if window {
        let attempts = fx.attempts();
        let ((), fence) = tokio::join!(attempts.settle_held(), replace);
        fence
    } else {
        let fence = Box::pin(replace).await;
        fx.attempts().settle_held().await;
        fence
    };
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = format!("{}.gone.{thread}", ants_proto::stop_note_key(&p("dev-b")));
    assert!(notes.get(&key).await.unwrap().is_none(), "settling clears the handled event");
}

#[tokio::test]
async fn a_ready_queue_row_lagging_a_replacement_is_not_confirmed_gone_absence() {
    Box::pin(ready_queue_lagging_a_replacement(false)).await;
}

#[tokio::test]
async fn a_ready_queue_row_stays_stale_through_the_takeover_window() {
    Box::pin(ready_queue_lagging_a_replacement(true)).await;
}

#[tokio::test]
async fn a_replacement_reconstructed_after_the_takeover_window_reads_its_separate_stop_note() {
    Box::pin(replacement_after_the_window_reads_stop_note(false)).await;
}

#[tokio::test]
async fn a_replacement_reconstructed_after_the_takeover_window_reads_the_newer_primary_stop_note() {
    Box::pin(replacement_after_the_window_reads_stop_note(true)).await;
}

async fn replacement_after_the_window_reads_stop_note(primary: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old, thread) = fx.started("The Ready row hides a later replacement", "m1").await;
    assert!(matches!(fx.ask(&task, old, TaskChange::AttemptInterrupted).await, Some(TaskOutcome::Applied { .. })));
    let ready = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    assert_eq!(ready.reason, DueReason::Ready);
    assert_eq!(ready.fence, None);
    let before = restart_on(&fx, &task, &thread).await;
    fx.stores.queue.put(ready.key(), serde_json::to_vec(&ready).unwrap()).await.unwrap();

    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let note = |fence| lost::StopNote {
        machine: "m1".to_owned(),
        instance: "run-1".to_owned(),
        at: chrono::Utc::now(),
        fences: vec![fence],
        lost: Vec::new(),
        gone: Vec::new(),
        pending: Vec::new(),
    };
    if primary {
        notes.put(&key, serde_json::to_vec(&note(before)).unwrap()).await.unwrap();
    }
    fx.serve_as("run-2").await;
    if primary {
        assert_eq!(fx.before.stops.known().unwrap().0.fences, vec![before]);
    }
    let mut theirs = ants_test_support::colony_entry("dev-b", "m1");
    theirs.instance = "run-1".to_owned();
    fx.before.colony = Some(bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap());
    fx.before.entry = Some(theirs);
    fx.before.window = Duration::from_millis(500);
    let attempts = fx.attempts();
    let replacement = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            BOUND,
            "the old fence entered the window",
            async || fx.before.unsettled.lock().unwrap().as_ref().is_some_and(|fences| fences.contains(&before)),
        )
        .await;
        assert!(matches!(
            fx.ask(&task, before, TaskChange::AttemptInterrupted).await,
            Some(TaskOutcome::Applied { .. })
        ));
        let fence = restart_on(&fx, &task, &thread).await;
        assert_ne!(fence, before);
        fx.stores.queue.put(ready.key(), serde_json::to_vec(&ready).unwrap()).await.unwrap();
        assert!(notes.get(format!("{key}.{fence}")).await.unwrap().is_none());
        if primary {
            notes.put(&key, serde_json::to_vec(&note(fence)).unwrap()).await.unwrap();
            assert!(notes.get(format!("{key}.{fence}")).await.unwrap().is_none(), "only the primary note names it");
        } else {
            assert!(notes.get(&key).await.unwrap().is_none(), "only the replacement's separate note exists");
            notes.put(format!("{key}.{fence}"), serde_json::to_vec(&note(fence)).unwrap()).await.unwrap();
        }
        fence
    };
    let ((), fence) = tokio::join!(attempts.settle_held(), replacement);
    drop(attempts);
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
    if primary {
        assert!(fx.before.named_before(before), "the earlier primary fence is merged, not forgotten");
    }
    assert!(notes.get(format!("{}.{fence}", ants_proto::stop_note_key(&p("dev-b")))).await.unwrap().is_none());
}

async fn ready_queue_lagging_a_replacement(window: bool) {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old_fence, thread) = fx.started("The Ready row lags the replacement", "m1").await;
    assert!(matches!(
        fx.ask(&task, old_fence, TaskChange::AttemptInterrupted).await,
        Some(TaskOutcome::Applied { .. })
    ));
    let ready = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    assert_eq!(ready.reason, DueReason::Ready);
    assert_eq!(ready.thread.as_ref(), Some(&thread));
    assert_eq!(ready.fence, None);
    let fence = restart_on(&fx, &task, &thread).await;
    let start = fx.before.starts.begin().unwrap();
    start.started(fence);
    drop(start);
    fx.stores.queue.put(ready.key(), serde_json::to_vec(&ready).unwrap()).await.unwrap();
    let event = Event::gone(thread.clone());
    assert!(!fx.attempts().handle(&event).await, "a Ready row is not confirmed absence if the log holds a replacement");
    assert!(fx.before.gone_at(&thread).is_some());
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.gone.{thread}");
    assert!(notes.get(&separate).await.unwrap().is_some());
    fx.before.stopping(Vec::new()).await;
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(note.gone.iter().any(|gone| gone.thread == thread));

    fx.stop_in_order().await;
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(note.fences.contains(&fence), "the stop also names the dispatcher's start while the queue lags");
    fx.serve_as("run-2").await;
    if window {
        let mut before = ants_test_support::colony_entry("dev-b", "m1");
        before.instance = "run-1".to_owned();
        fx.before.colony = Some(bus::ensure_colony(&fx.js, COLONY_TTL).await.unwrap());
        fx.before.entry = Some(before);
        fx.before.window = Duration::from_millis(100);
    }
    let still_ready = fx.stores.due_checked(dev_b()).await.unwrap().into_iter().find(|d| d.task == task).unwrap();
    assert_eq!(still_ready.reason, DueReason::Ready);
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn an_unanswered_old_loss_cannot_clear_newer_gone_evidence_for_the_replacement() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old_fence, thread) = fx.started("The old loss is still unanswered", "m1").await;
    let held = fx.attempts().held_on(&thread).await.unwrap();
    let old = Event::gone(thread.clone());
    let Event::Gone { at: old_at, .. } = old else { unreachable!() };
    assert!(matches!(
        fx.ask(&task, old_fence, TaskChange::AttemptInterrupted).await,
        Some(TaskOutcome::Applied { .. })
    ));
    let fence = restart_on(&fx, &task, &thread).await;
    let Event::Gone { at, .. } = Event::gone(thread.clone()) else { unreachable!() };
    assert!(at > old_at);
    fx.before.failed_gone(&thread, at).await;
    fx.before.stopping(Vec::new()).await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.gone.{thread}");
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(Arc::default())]);
    assert!(fx.attempts().end_lost_at(&held, Some(old_at)).await);
    assert_eq!(fx.before.gone_at(&thread), Some(at));
    assert!(notes.get(&separate).await.unwrap().is_some());
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(note.gone.iter().any(|gone| gone.thread == thread && gone.at == at));
    fx.stop_in_order().await;
    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

#[tokio::test]
async fn end_lost_with_a_stale_held_snapshot_does_not_select_the_replacements_gone_evidence() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, old_fence, thread) = fx.started("The stale snapshot must not own newer evidence", "m1").await;
    let held = fx.attempts().held_on(&thread).await.unwrap();
    assert!(matches!(
        fx.ask(&task, old_fence, TaskChange::AttemptInterrupted).await,
        Some(TaskOutcome::Applied { .. })
    ));
    let fence = restart_on(&fx, &task, &thread).await;
    let Event::Gone { at, .. } = Event::gone(thread.clone()) else { unreachable!() };
    fx.before.failed_gone(&thread, at).await;
    fx.before.stopping(Vec::new()).await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let separate = format!("{key}.gone.{thread}");
    fx.keeping.fail_next([crate::tasks::keeper::tests::Fault::Unanswered(Arc::default())]);
    assert!(fx.attempts().end_lost(&held).await);
    assert_eq!(fx.before.gone_at(&thread), Some(at), "the stale held snapshot cannot select the new event");
    assert!(notes.get(&separate).await.unwrap().is_some());
    let note: lost::StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert!(note.gone.iter().any(|gone| gone.thread == thread && gone.at == at));
    fx.stop_in_order().await;
    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    let history = fx.task(&task).await;
    assert_eq!(history.task.attempt.as_ref().unwrap().fence, fence);
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    assert_eq!(history.task.misses, 1);
}

async fn restart_on(fx: &Fixture, task: &TaskId, thread: &ThreadId) -> u64 {
    let change = TaskChange::AttemptStarted {
        ant: p("dev-b"),
        thread: thread.clone(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let request = TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change });
    applied(fx.keeping.ask(&request).await.unwrap()).1
}

#[tokio::test]
async fn transient_stop_note_publishes_retry_until_stored() {
    let Some(mut fx) = Fixture::start().await else { return };
    fx.serve_as("run-1").await;
    fx.attempts().settle_held().await;
    let (task, _, _) = fx.started("Port the slider", "m1").await;
    fx.before.stops.fail(0, 2);
    fx.stop_in_order().await;
    let notes = bus::ensure_attempts(&fx.js, None, &p("dev-b")).await.unwrap();
    assert!(notes.get(ants_proto::stop_note_key(&p("dev-b"))).await.unwrap().is_some());
    fx.serve_as("run-2").await;
    fx.attempts().settle_held().await;
    assert_eq!(fx.task(&task).await.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Interrupted);
}

#[tokio::test]
async fn a_message_never_answered_ends_the_attempt_on_its_thread_lost() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, _, thread) = fx.started("Port the slider", "m1").await;
    let (_, other_fence, other) = fx.started("Another", "m1").await;

    fx.attempts().handle(&Event::gone(thread)).await;

    assert_eq!(fx.task(&task).await.task.attempt.unwrap().ended.unwrap().end, AttemptEnd::Lost);
    let attempts = fx.attempts();
    let held = attempts.held_on(&other).await.expect("the other attempt live");
    assert_eq!(held.fence, other_fence);
}

#[test]
fn fit_makes_one_line_within_the_bound() {
    assert_eq!(fit("a\tb\nc"), "a b c");
    let long = "x".repeat(MAX_TASK_FIELD + 10);
    let cut = fit(&long);
    assert_eq!(cut.chars().count(), MAX_TASK_FIELD);
    assert!(cut.ends_with('…'));
}
