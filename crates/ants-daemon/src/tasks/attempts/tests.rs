//! Tests of the attempts as a daemon keeps them, over a server with the task board: a turn ending with nothing
//! declared prompts the ant once more, then marks the task stalled, once per attempt even across a restart; a turn
//! that declared, or that a human or a steering message cut, needs nothing, even when its wait fired before its end
//! was handled, and neither does one prompted before the live attempt started; a capped one stalls; an attempt whose
//! daemon is gone ends lost, a change under it is refused, and the dispatcher starts the task again on its thread,
//! naming the branch the lost attempt recorded; an attempt of another daemon still live is left to it; a message never
//! answered ends the attempt on its thread lost.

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
        retry: Duration::from_millis(200),
        entries: None,
        channels: crate::chanadm::nats_admin(fx.client.clone(), fx.js.clone()),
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
async fn a_message_never_answered_ends_the_attempt_on_its_thread_lost() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, _, thread) = fx.started("Port the slider", "m1").await;
    let (_, other_fence, other) = fx.started("Another", "m1").await;

    fx.attempts().handle(&Event::Gone { thread }).await;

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
