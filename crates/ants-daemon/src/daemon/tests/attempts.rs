//! The attempts at tasks as the ant's inbox ends their turns, with a stub Claude Code. A running check parks the task.
//! Claude delivers its status notice, and observed process exit fires the wait. A child that outlives a timeout keeps
//! the wait armed and protects the harness; a harness stopped while the check runs fails the wait and wakes the ant,
//! saying so. A wait on the check the ant declares during the turn is watched from the turn's end the same way: the
//! check's end seen by the pool fires it, and a harness stopped meanwhile fails it. A harness stopped after the turn
//! ended but before its end is handled is told as killing the check, never as nothing running, even once a new harness
//! runs on the thread. A wait on a script started with `&` fires as that script ends, whatever else the turn left
//! running ends before, and one naming no command seen running says so rather than that it ended.
//! A person reply resumes the same session with decisions recorded from another thread. An old delivery and
//! unrelated replies leave a later person wait armed. A notice of the harness's own turn that fails to send, or is
//! delivered only after the pool's wake resumed the attempt, leaves that recorded wake the one resume: delivered late,
//! it takes the turn the CLI ran already and is not counted as a turn ending with nothing declared.

use std::sync::Mutex;

use ants_proto::{
    Envelope, Requester, TaskChange, TaskId, TaskOp, TaskRequest, TaskState, WaitKind, WaitOutcome, WaitSpec,
};
use ants_test_support::StubCli;

use super::own_turns::{
    answering, backgrounding, backgrounding_as, backgrounding_with_timeout, command_completion, pool, pool_sinking,
    pool_with_cap,
};
use super::*;
use crate::tasks::attempts::{self, Attempts, Event, Events};
use crate::tasks::keeper::Keeping;
use crate::tasks::keeper::tests::{applied, create, human, with_board};

/// dev-a's task with its attempt started on thread `thread`, and what its attempts are kept with beside the inbox.
struct Attempted {
    task: TaskId,
    thread: ThreadId,
    stores: crate::tasks::Stores,
    keeping: Keeping,
    wakes: crate::provider::wake::OwnWakes,
    /// What the wakes from ants sent dev-a.
    sent: Arc<Mutex<Vec<Envelope>>>,
    before: attempts::lost::Before,
}

impl Attempted {
    /// A task of the board assigned to dev-a, its attempt started on a new thread; the turns of `bus` told to its
    /// attempts, arriving where returned.
    async fn on(bus: &mut Bus) -> (Self, tokio::sync::mpsc::UnboundedReceiver<Event>) {
        with_board(&bus.js).await;
        let (sender, events) = Events::channel();
        bus.attempts = sender;
        (Self::new_on_board(bus).await, events)
    }

    async fn new_on_board(bus: &Bus) -> Self {
        let keeping = Keeping::local(bus.client.clone(), bus.js.clone(), None);
        let assigned = create(&human(), "Run the checks", |d| {
            d.assignee = Some(ants_proto::Assignee::Ant { ant: bus.dev.clone() });
        });
        let lead = crate::tasks::keeper::Asker::local(bus.client.clone(), &bus.js, None).await.unwrap();
        let (task, _) = applied(lead.ask(&assigned).await.unwrap());
        let thread = ThreadId::generate();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let kept = sent.clone();
        let outbox: crate::mcp::Outbox = Arc::new(move |envelope: Envelope| {
            let kept = kept.clone();
            Box::pin(async move {
                kept.locked().push(envelope);
                Ok(())
            })
        });
        let wakes =
            crate::provider::wake::OwnWakes::of(&bus.dev, &bus.js, outbox, SessionStore::memory(), bus.markers.clone());
        let stores = crate::tasks::Stores::served(&bus.js, None, &bus.dev).await.unwrap();
        let before = attempts::lost::Before::none("test-run");
        Self { task, thread, stores, keeping, wakes, sent, before }
    }

    fn attempts<'a>(&'a self, bus: &'a Bus, pool: &'a Pool) -> Attempts<'a> {
        Attempts {
            ant: &bus.dev,
            stores: self.stores.clone(),
            keeping: self.keeping.clone(),
            machine: "test-machine".parse().unwrap(),
            wakes: self.wakes.clone(),
            pool,
            events: bus.attempts.clone(),
            command_wait: attempts::COMMAND_WAIT,
            before: &self.before,
        }
    }

    /// [`Attempted::start`], once the attempts' loop settled those held as the daemon started.
    async fn start_settled(&self, ant: &UserId) {
        assert!(self.before.settled().wait(WAIT).await, "the attempts held as the daemon started are not settled");
        self.start(ant).await;
    }

    /// Start the attempt, as the dispatcher does.
    async fn start(&self, ant: &UserId) {
        self.start_with_trails(ant, Default::default()).await;
    }

    async fn start_with_trails(&self, ant: &UserId, trails: ants_proto::AttemptTrails) {
        let machine = "test-machine".parse().unwrap();
        let start = TaskChange::AttemptStarted {
            ant: ant.clone(),
            thread: self.thread.clone(),
            machine,
            trails,
            channel: None,
            focus_seq: None,
        };
        let change = TaskOp::Change { task: self.task.clone(), change: start };
        applied(self.keeping.ask(&TaskRequest::new(&Requester::Ant(ant.clone()), change)).await.unwrap());
    }

    /// Declare, as the ant under the attempt's fence, a wait on the background command `on`, as `task_wait` does.
    async fn declare_command_wait(&self, ant: &UserId, on: &str) {
        self.declare_wait(ant, WaitKind::Command, on).await;
    }

    /// Declare, as the ant under the attempt's fence, a wait of `kind` on `on`, as `task_wait` does.
    async fn declare_wait(&self, ant: &UserId, kind: WaitKind, on: &str) {
        let fence = self.task().await.live_attempt().unwrap().fence;
        let deadline = chrono::Utc::now() + chrono::TimeDelta::hours(1);
        let wait =
            WaitSpec { review_target: None, kind, on: (kind != WaitKind::Time).then(|| on.to_owned()), deadline };
        let change = TaskOp::Change { task: self.task.clone(), change: TaskChange::WaitSet { wait } };
        let mut request = TaskRequest::new(&Requester::Ant(ant.clone()), change);
        request.fence = Some(fence);
        request.thread_id = Some(self.thread.clone());
        applied(self.keeping.ask(&request).await.unwrap());
    }

    async fn note(&self, ant: &UserId, thread: ThreadId, note: &str) {
        let change = TaskChange::Noted { note: note.to_owned() };
        let mut request =
            TaskRequest::new(&Requester::Ant(ant.clone()), TaskOp::Change { task: self.task.clone(), change });
        request.thread_id = Some(thread);
        applied(self.keeping.ask(&request).await.unwrap());
    }

    async fn task(&self) -> ants_proto::Task {
        self.stores.task(&self.task).await.unwrap().unwrap().task
    }

    /// Whether the attempt's log holds the one more prompt for a declaration, or a stall.
    async fn reminded_or_stalled(&self) -> bool {
        let history = self.stores.task(&self.task).await.unwrap().unwrap();
        history.events.iter().any(|(_, e)| match &e.change {
            TaskChange::Noted { note } => note == attempts::REMINDED,
            TaskChange::Stalled { .. } => true,
            _ => false,
        })
    }

    /// Until the task is in `state`.
    async fn until(&self, state: TaskState) -> ants_proto::Task {
        eventually_every(Duration::from_millis(20), WAIT, &format!("the task is not {state:?}"), async || {
            self.task().await.state == state
        })
        .await;
        self.task().await
    }

    async fn until_sent(&self, n: usize) -> Vec<Envelope> {
        eventually_every(Duration::from_millis(20), WAIT, &format!("fewer than {n} wakes sent"), async || {
            self.sent.locked().len() >= n
        })
        .await;
        self.sent.locked().clone()
    }

    /// Until the attempts' loop handled the turn end the daemon sent before: events are handled in turn, so a pull
    /// request linked as the task's result, told by an event queued behind it, shows it done.
    async fn until_handled(&self, bus: &Bus) {
        let url = format!("https://anthub.example/ants/pulls/{}", Uuid::new_v4().as_u128());
        bus.attempts.send(Event::Published { thread: self.thread.clone(), url: url.clone() });
        eventually_every(Duration::from_millis(20), WAIT, "the attempts' loop is not through its events", async || {
            crate::tasks::waits::checker::pull_request::is_result(&self.task().await, &url)
        })
        .await;
    }
}

async fn fired_wake(attempted: &Attempted, bus: &Bus) -> (Envelope, String) {
    attempted.start_settled(&bus.dev).await;
    let fence = attempted.task().await.live_attempt().unwrap().fence;
    let wait = WaitSpec {
        review_target: None,
        kind: WaitKind::Time,
        on: None,
        deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
    };
    let change = |change| {
        let mut request =
            TaskRequest::new(&Requester::Ant(bus.dev.clone()), TaskOp::Change { task: attempted.task.clone(), change });
        request.fence = Some(fence);
        request
    };
    applied(attempted.keeping.ask(&change(TaskChange::WaitSet { wait })).await.unwrap());
    let fire = TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None };
    applied(attempted.keeping.ask(&change(fire)).await.unwrap());
    let task = attempted.task().await;
    let id = task.wait.as_ref().unwrap().wake_id(&attempted.task);
    let envelope =
        Envelope::on_thread(attempted.thread.clone(), bus.dev.clone(), bus.dev.clone(), "hold:\nsilent-cancel")
            .woken_by(crate::provider::ANTS)
            .waking(id.clone());
    (envelope, id)
}

async fn admitted_unstarted(progress: &crate::tasks::wake_progress::Progress, id: &str) -> ants_proto::WakeRecord {
    eventually_every(Duration::from_millis(10), WAIT, "the wake was not admitted without output", async || {
        progress.get(id).await.unwrap().is_some_and(|r| r.admitted_at.is_some())
    })
    .await;
    let record = progress.get(id).await.unwrap().unwrap();
    assert!(record.started_at.is_none(), "{record:?}");
    record
}

async fn second_stall_answer(
    bus: &Bus,
    inboxes: (&mut async_nats::Subscriber, &mut async_nats::Subscriber, &mut async_nats::Subscriber),
    log: &Arc<Mutex<fake::Log>>,
    gate: &Arc<Semaphore>,
    second: Envelope,
    seq: u64,
) {
    let (to_lead, to_boss, to_human) = inboxes;
    let thread = &second.thread_id;
    let carried = second.escalation.as_deref().unwrap().clone();
    let answer = second
        .reply(carried.leader.clone(), "the leader's second answer", Role::Ant)
        .unwrap()
        .with_escalation(Some(carried));
    let answer_seq = bus::publish_json(&bus.js, answer.subject(), &answer, None).await.unwrap();
    eventually_every(Duration::from_millis(10), WAIT, "the second answer is queued, not prompted", async || {
        let listed = queue_with(bus, QueueRequest::new(bus.dev.clone(), ants_test_support::human())).await;
        listed.messages.iter().any(|m| m.id == answer.id && !m.running)
    })
    .await;
    let pending = bus.ledger.pending(thread).await.unwrap().unwrap();
    assert_eq!((pending.renewed_by, pending.deadline), (Some(answer.id), None));
    assert!(!bus.ledger.deadlines().await.unwrap().contains_key(thread));
    assert_eq!(log.locked().prompted, 1);
    assert!(mark_of(bus, &answer).await.is_none(), "still withdrawable while queued: {answer_seq}");
    // The original deadline is past, but the same prompt still runs and the answer is still queued.
    assert!(timeout(Duration::from_secs(3), to_boss.next()).await.is_err());
    assert!(timeout(QUIET, to_human.next()).await.is_err());
    assert_eq!(bus.ledger.pending(thread).await.unwrap().unwrap().escalation.level, 1);
    let seq_again = bus::publish_json(&bus.js, answer.subject(), &answer, None).await.unwrap();
    eventually_every(Duration::from_millis(10), WAIT, "the duplicate is queued behind the original", async || {
        let listed = queue_with(bus, QueueRequest::new(bus.dev.clone(), ants_test_support::human())).await;
        listed.messages.iter().filter(|m| m.id == answer.id && !m.running).count() == 2
    })
    .await;
    gate.add_permits(1);
    let recovery = timeout(Duration::from_secs(5), next_envelope(to_lead))
        .await
        .unwrap_or_else(|_| panic!("no recovery: {:?}", log.locked().prompts));
    assert_eq!(recovery.notice, Some(NoticeKind::Stalled));
    let reply = timeout(Duration::from_secs(5), next_envelope(to_lead))
        .await
        .unwrap_or_else(|_| panic!("no answer: {:?}", log.locked().prompts));
    assert!(reply.text.ends_with("the leader's second answer"), "{}", reply.text);
    assert_eq!(reply.turn_budget, 2, "the queued answer kept the admission's fresh budget");
    for seq in [seq, answer_seq, seq_again] {
        let acked = timeout(Duration::from_secs(5), bus.until_acked(seq)).await;
        assert!(acked.is_ok(), "sequence {seq}: {:?}; pending {}", bus.consumer().await, bus.unacked().await);
    }
}

async fn reply_to(subscriber: &mut async_nats::Subscriber, id: ants_proto::Uuid) -> Envelope {
    timeout(WAIT, async {
        loop {
            let envelope = next_envelope(subscriber).await;
            if envelope.in_reply_to == Some(id) {
                break envelope;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no reply to {id}"))
}

#[tokio::test]
async fn a_queued_leader_answer_settles_a_second_stall_on_an_ordinary_task_attempt() {
    for before_second in [true, false] {
        let Some((mut bus, mut to_human)) = Bus::start().await else { return };
        let (attempted, _) = Attempted::on(&mut bus).await;
        attempted.start(&bus.dev).await;
        let [lead, boss] = ants(["lead", "boss"]);
        bus.chain = Chain {
            escalate_to: vec![lead.clone()],
            after: Some(Duration::from_secs(3)),
            turn_budget: 3,
            ..Chain::default()
        };
        bus.put_colony(&lead, std::slice::from_ref(&boss)).await;
        let [mut to_lead, mut to_boss] = inboxes(&bus, &[lead.clone(), boss.clone()]).await;
        bus.limits = PromptLimits {
            timeout: None,
            stall_report: Some(Duration::from_secs(1)),
            stall_cancel: Some(Duration::from_secs(60)),
            ..PromptLimits::default()
        };
        let (launch, log, gate) = fake::launch();
        let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
        let thread = &attempted.thread;
        let (original, seq) = bus.send_from("dev-b".parse().unwrap(), thread, "hold:\ntools 1 hold-again").await;
        let ctrl_c = Arc::new(Semaphore::new(0));
        let check = async {
            let first = next_envelope(&mut to_lead).await;
            let first_id = first.id;
            let carried = first.escalation.as_deref().unwrap().clone();
            let answer = first
                .reply(lead.clone(), "the leader's answer", Role::Ant)
                .unwrap()
                .with_escalation(Some(carried.clone()));
            let deadline = bus.ledger.pending(thread).await.unwrap().unwrap().deadline.unwrap();
            if before_second {
                let seq = bus::publish_json(&bus.js, answer.subject(), &answer, None).await.unwrap();
                eventually_every(
                    Duration::from_millis(10),
                    WAIT,
                    "the leader's answer is queued, not prompted",
                    async || {
                        let listed =
                            queue_with(&bus, QueueRequest::new(bus.dev.clone(), ants_test_support::human())).await;
                        listed.messages.iter().any(|m| m.id == answer.id && !m.running)
                    },
                )
                .await;
                let pending = bus.ledger.pending(thread).await.unwrap().unwrap();
                assert_eq!((pending.renewed_by, pending.deadline), (Some(answer.id), None));
                assert_eq!(log.locked().prompted, 1);
                assert!(mark_of(&bus, &answer).await.is_none(), "queued, not taken up: {seq}");
            }

            gate.add_permits(1);
            let recovery = next_envelope(&mut to_lead).await;
            assert_eq!(recovery.notice, Some(NoticeKind::Stalled));
            assert!(recovery.text.contains("made progress again"), "{}", recovery.text);
            assert!(bus.ledger.pending(thread).await.unwrap().is_none());
            let second = next_envelope(&mut to_lead).await;
            assert_ne!(second.id, first_id);
            let second_carried = second
                .escalation
                .as_deref()
                .unwrap_or_else(|| panic!("{second:?}; prompts: {:?}", log.locked().prompts));
            assert_eq!((second_carried.level, &second_carried.leader), (1, &lead));
            let pending = bus.ledger.pending(thread).await.unwrap().unwrap();
            assert!(pending.deadline.is_some());
            assert!(pending.deadline.unwrap() > deadline);
            assert!(pending.renewed_by.is_none(), "recovery ended the first report");

            if before_second {
                // The same prompt is still running. Its later silence starts another report, not a climb.
                assert_eq!(log.locked().prompted, 1);
                assert!(timeout(QUIET, to_boss.next()).await.is_err());
                gate.add_permits(1);
                bus.until_acked(seq).await;
                let recovery = next_envelope(&mut to_lead).await;
                assert_eq!(recovery.notice, Some(NoticeKind::Stalled));
                let reply = next_envelope(&mut to_lead).await;
                assert!(reply.text.ends_with("the leader's answer"), "{}", reply.text);
                assert_eq!(reply.turn_budget, 2, "the queued answer kept the admission's fresh budget");
            } else {
                second_stall_answer(&bus, (&mut to_lead, &mut to_boss, &mut to_human), &log, &gate, second, seq).await;
            }
            assert_eq!(log.locked().prompted, 2);
            assert!(log.locked().prompts[0].contains(&original.text));
            assert!(timeout(QUIET, to_boss.next()).await.is_err());
            ctrl_c.add_permits(1);
        };
        tokio::join!(bus.serve(&pool, &ctrl_c), check);
        assert_eq!(bus.unacked().await, 0);
    }
}

#[tokio::test]
async fn withdrawing_a_queued_stall_answer_restores_the_report_for_a_later_live_answer() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    let (attempted, _) = Attempted::on(&mut bus).await;
    attempted.start(&bus.dev).await;
    let [lead, boss] = ants(["lead", "boss"]);
    bus.chain = Chain {
        escalate_to: vec![lead.clone()],
        after: Some(Duration::from_secs(30)),
        turn_budget: 3,
        ..Chain::default()
    };
    bus.put_colony(&lead, std::slice::from_ref(&boss)).await;
    let [mut to_lead, mut to_boss] = inboxes(&bus, &[lead.clone(), boss.clone()]).await;
    bus.limits = PromptLimits {
        timeout: None,
        stall_report: Some(Duration::from_secs(1)),
        stall_cancel: Some(Duration::from_secs(60)),
        ..PromptLimits::default()
    };
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let thread = &attempted.thread;
    let (_, original_seq) = bus.send_from("dev-b".parse().unwrap(), thread, "hold:\nordinary").await;
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let report = next_envelope(&mut to_lead).await;
        let carried = report.escalation.as_deref().unwrap().clone();
        let deadline = bus.ledger.pending(thread).await.unwrap().unwrap().deadline.unwrap();
        let answer = |text| report.reply(lead.clone(), text, Role::Ant).unwrap().with_escalation(Some(carried.clone()));
        let (withdrawn, live) = (answer("withdraw while queued"), answer("live after withdrawal"));
        let queued = async |message: &Envelope| {
            let seq = bus::publish_json(&bus.js, message.subject(), message, None).await.unwrap();
            eventually_every(Duration::from_millis(10), WAIT, "the leader's answer to queue", async || {
                let listed = queue_with(&bus, QueueRequest::new(bus.dev.clone(), ants_test_support::human())).await;
                listed.messages.iter().any(|m| m.id == message.id && !m.running)
            })
            .await;
            seq
        };
        let withdrawn_seq = queued(&withdrawn).await;
        let pending = bus.ledger.pending(thread).await.unwrap().unwrap();
        assert_eq!((pending.renewed_by, pending.deadline), (Some(withdrawn.id), None));

        let human = ants_test_support::human();
        let withdrawal = async || {
            crate::delivery::attempts::withdraw(&bus.markers, &bus.dev, &withdrawn.id, &human, None).await.unwrap()
        };
        assert!(withdrawal().await.is_none());
        eventually_every(
            Duration::from_millis(10),
            WAIT,
            "the withdrawn queued answer to restore the report",
            async || {
                let pending = bus.ledger.pending(thread).await.unwrap().unwrap();
                pending.renewed_by.is_none() && pending.deadline == Some(deadline)
            },
        )
        .await;
        let pending = bus.ledger.pending(thread).await.unwrap().unwrap();
        assert_eq!((pending.renewed_by, pending.deadline), (None, Some(deadline)), "the only answer was withdrawn");
        assert_eq!(bus.ledger.deadlines().await.unwrap().get(thread), Some(&deadline));
        assert_eq!(log.locked().prompted, 1, "the original prompt still runs");

        let live_seq = queued(&live).await;
        let pending = bus.ledger.pending(thread).await.unwrap().unwrap();
        assert_eq!((pending.renewed_by, pending.deadline), (Some(live.id), None));
        assert!(!bus.ledger.deadlines().await.unwrap().contains_key(thread));
        assert!(matches!(withdrawal().await, Some(ants_proto::MessageMark::Withdrawn { .. })));
        let pending = bus.ledger.pending(thread).await.unwrap().unwrap();
        assert_eq!((pending.renewed_by, pending.deadline), (Some(live.id), None), "a stale withdrawal cannot undo it");
        assert!(timeout(QUIET, to_boss.next()).await.is_err());

        gate.add_permits(1);
        let notice = reply_to(&mut to_human, withdrawn.id).await;
        assert_eq!((notice.in_reply_to, notice.notice), (Some(withdrawn.id), Some(NoticeKind::Withdrawn)));
        assert_eq!(notice.to, human);
        bus.until_acked(withdrawn_seq).await;
        let reply = reply_to(&mut to_lead, live.id).await;
        assert!(reply.text.ends_with("live after withdrawal"), "{}", reply.text);
        assert_eq!(reply.turn_budget, 2);
        bus.until_acked(original_seq).await;
        bus.until_acked(live_seq).await;
        assert_eq!(log.locked().prompted, 2, "the withdrawn answer never prompted");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve_timed(&pool, &ctrl_c, Duration::from_millis(100), Duration::from_secs(10)), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_wake_steered_before_output_starts_when_its_takeover_progresses_and_the_takeover_ends_normally() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let progress = crate::tasks::wake_progress::Progress::new(bus.markers.clone(), bus.dev.clone());
    let ctrl_c = Arc::new(Semaphore::new(0));
    let (_trace, steered) = observe_retry("ants_daemon::daemon::prompt", "cancelling the prompt", None);
    let check = async {
        let (wake, id) = fired_wake(&attempted, &bus).await;
        bus::publish(&bus.js, &wake).await.unwrap();
        admitted_unstarted(&progress, &id).await;
        bus.send_ant_steering(&attempted.thread, "tools 1\nhold-again\nsilent-end").await;
        timeout(WAIT, steered.notified()).await.expect("the steering message to cut the wake");
        gate.add_permits(1);
        let record = until_wake_started(&progress, &id).await;
        assert!(record.admitted_at.is_some() && record.admitted_at <= record.started_at);
        assert_eq!(record.reconcile_attempts, 0);
        assert!(!attempted.reminded_or_stalled().await, "the steered turn itself needs no declaration");
        let task = attempted.task().await;
        bus.workload.wake_telemetry(Some(ants_proto::WakeTelemetry {
            version: 1,
            truncated: false,
            wakes: vec![record],
            queue: None,
        }));
        let mut worker = ants_test_support::colony_entry(bus.dev.as_str(), "m");
        bus.workload.stamp(&mut worker);
        let resume = ants_client::tasks::Resume::of(&task, &[worker], chrono::Utc::now()).unwrap();
        assert_eq!(resume.state, ants_client::tasks::ResumeState::Started);
        assert!(resume.turn_started_at.is_some());
        assert!(resume.label(chrono::Utc::now()).contains("resume started"));
        gate.add_permits(1);
        attempted.until_sent(1).await;
        assert!(attempted.reminded_or_stalled().await, "the takeover that declared nothing needs the reminder");
        assert_eq!(log.locked().cancelled, 0);
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
}

#[tokio::test]
async fn a_silent_takeover_neither_starts_its_steered_wake_nor_bypasses_the_turn_end_rule() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let progress = crate::tasks::wake_progress::Progress::new(bus.markers.clone(), bus.dev.clone());
    let ctrl_c = Arc::new(Semaphore::new(0));
    let (_trace, steered) = observe_retry("ants_daemon::daemon::prompt", "cancelling the prompt", None);
    let check = async {
        let (wake, id) = fired_wake(&attempted, &bus).await;
        bus::publish(&bus.js, &wake).await.unwrap();
        admitted_unstarted(&progress, &id).await;
        bus.send_ant_steering(&attempted.thread, "hold:\nsilent-cancel").await;
        timeout(WAIT, steered.notified()).await.expect("the steering message to cut the wake");
        gate.add_permits(1);
        until("the takeover to reach the harness", || log.locked().prompted == 2).await;
        assert!(progress.get(&id).await.unwrap().unwrap().started_at.is_none());
        assert!(!attempted.reminded_or_stalled().await);
        gate.add_permits(1);
        attempted.until_sent(1).await;
        assert!(attempted.reminded_or_stalled().await);
        assert!(progress.get(&id).await.unwrap().unwrap().started_at.is_none());
        bus.send(&attempted.thread, "silent-cancel").await;
        attempted.until(TaskState::Stalled).await;
        assert_eq!(attempted.sent.locked().len(), 1, "only the one reminder, then a stall");
        assert!(progress.get(&id).await.unwrap().unwrap().started_at.is_none());
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
}

#[tokio::test]
async fn a_start_wake_held_for_a_shared_daily_cap_runs_once_after_reset() {
    crate::sync::boxed(|| task_wake_held_for_daily_cap(false)).await;
}

#[tokio::test]
async fn a_fired_wait_wake_held_for_a_shared_daily_cap_runs_once_after_reset() {
    crate::sync::boxed(|| task_wake_held_for_daily_cap(true)).await;
}

async fn task_wake_held_for_daily_cap(fired: bool) {
    let Some((mut bus, _)) = Bus::start().await else { return };
    bus.retry_delay = Duration::from_millis(100);
    let (_guard, retried) =
        observe_retry("ants_daemon::daemon::prompt", "the held task wake already escalated its daily spend cap", None);
    let (attempted, _events) = Attempted::on(&mut bus).await;
    attempted.start(&bus.dev).await;
    let teams = crate::teams::open(&bus.js, None).await.unwrap();
    let (_, revision) = crate::teams::read_checked(&teams).await.unwrap();
    assert!(crate::teams::write(&teams, &ants_proto::TeamDirectory::default(), revision).await.unwrap());
    let fence = attempted.task().await.live_attempt().unwrap().fence;
    let id = if fired {
        attempted.declare_wait(&bus.dev, WaitKind::Time, "reset").await;
        let change = TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None };
        let mut request =
            TaskRequest::new(&Requester::Ant(bus.dev.clone()), TaskOp::Change { task: attempted.task.clone(), change });
        request.fence = Some(fence);
        applied(attempted.keeping.ask(&request).await.unwrap());
        let task = attempted.task().await;
        crate::tasks::waits::wake_id(&task.id, fence, task.wait.as_ref().unwrap())
    } else {
        crate::tasks::dispatch::start_wake_id(&attempted.task, fence)
    };
    let kv = crate::bus::ensure_sessions(&bus.js, None, &bus.dev)
        .await
        .unwrap()
        .whole_bucket(ants_proto::SESSIONS_BUCKET)
        .await
        .unwrap();
    let member = "dev-b".parse().unwrap();
    let members = crate::limits::caps::Members::new(vec![bus.dev.clone(), member]);
    let pool = crate::limits::caps::Pool {
        template: "worker".to_owned(),
        daily_tokens: Some(1),
        daily_cost: None,
        members: members.clone(),
    };
    bus.ledger = Arc::new(Ledger::kv(kv.clone(), bus.dev.clone(), Caps::default()).with_pool(Some(pool)));
    let other = Ledger::kv(kv, "dev-b".parse().unwrap(), Caps::default());
    other.record(&ThreadId::generate(), &crate::harness::Spend::Tokens(1)).await.unwrap();
    assert!(bus.ledger.daily_reached().await.unwrap().is_some());
    let progress = crate::tasks::wake_progress::Progress::new(bus.markers.clone(), bus.dev.clone());
    progress.note(&id, crate::tasks::wake_progress::Stage::Queued, chrono::Utc::now()).await;
    let wake = Envelope::on_thread(attempted.thread.clone(), bus.dev.clone(), bus.dev.clone(), "run the capped task")
        .woken_by(crate::provider::ANTS)
        .waking(id.clone());
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(gated_fake(launch), SessionStore::memory(), 2, IDLE);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let seq = bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();
        eventually_every(Duration::from_millis(20), WAIT, "the cap was not observed on the wake", async || {
            progress
                .get(&id)
                .await
                .unwrap()
                .is_some_and(|r| r.capacity_hold == Some(ants_proto::WakeCapacityHold::SpendCap))
        })
        .await;
        let held = progress.get(&id).await.unwrap().unwrap();
        assert!(held.queued_at.is_some() && held.delivered_at.is_some());
        assert!(held.admitted_at.is_none() && held.started_at.is_none());
        assert_eq!(held.reconcile_attempts, 0);
        assert_eq!(bus.unacked().await, 1);
        assert!(!bus.marked(seq).await, "no prompt or turn spent for the capped wake");
        assert_eq!(log.locked().prompted, 0);
        assert!(attempted.task().await.live_attempt().is_some());
        eventually_every(Duration::from_millis(20), WAIT, "the cap was not escalated", async || {
            bus.ledger.cap_wake_escalated(&attempted.thread, &id).await.unwrap()
        })
        .await;
        assert_cap_retries(&bus, &attempted.thread, &retried).await;
        let (_, ordinary) = bus.send(&attempted.thread, "ordinary message on the capped thread").await;
        eventually_every(
            Duration::from_millis(20),
            WAIT,
            "the ordinary message was not acked behind the wake",
            async || {
                let info = bus.consumer().await;
                info.delivered.stream_sequence >= ordinary && info.num_ack_pending == 1
            },
        )
        .await;
        // The pool's new UTC day has no spend: a changed member models that reset without waiting for wall midnight.
        members.replace(&crate::limits::caps::Members::new(vec![bus.dev.clone()]));
        bus.until_acked(seq).await;
        bus.until_acked(ordinary).await;
        let started = until_wake_started(&progress, &id).await;
        assert!(started.admitted_at.is_some() && started.capacity_hold.is_none());
        assert_eq!(started.reconcile_attempts, 0);
        {
            let log = log.locked();
            assert_eq!(log.prompted, 1, "the same wake prompted once");
            assert!(log.prompts[0].contains("[ants message from dev-a]\nrun the capped task"), "{}", log.prompts[0]);
        }
        assert!(attempted.task().await.live_attempt().is_some());
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}

async fn assert_cap_retries(bus: &Bus, thread: &ThreadId, retried: &tokio::sync::Notify) {
    let reminder = bus.ledger.reminder(thread).await.unwrap().unwrap();
    let mut entry = ants_test_support::colony_entry("dev-a", "test");
    bus.workload.stamp(&mut entry);
    let cap = entry.spend_cap.unwrap();
    assert!(cap.since <= chrono::Utc::now() && cap.until > cap.since);
    for _ in 0..2 {
        tokio::time::timeout(WAIT, retried.notified()).await.expect("a retry of the same capped wake");
    }
    assert_eq!(bus.ledger.reminder(thread).await.unwrap().unwrap().at, reminder.at);
}

#[tokio::test]
async fn a_task_wake_waiting_for_a_slot_rechecks_the_shared_cap_before_starting() {
    crate::sync::boxed(a_task_wake_rechecks_the_shared_cap).await;
}

async fn a_task_wake_rechecks_the_shared_cap() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    bus.retry_delay = Duration::from_millis(100);
    let (attempted, _events) = Attempted::on(&mut bus).await;
    attempted.start(&bus.dev).await;
    let fence = attempted.task().await.live_attempt().unwrap().fence;
    let id = crate::tasks::dispatch::start_wake_id(&attempted.task, fence);
    let kv = crate::bus::ensure_sessions(&bus.js, None, &bus.dev)
        .await
        .unwrap()
        .whole_bucket(ants_proto::SESSIONS_BUCKET)
        .await
        .unwrap();
    let member = "dev-b".parse().unwrap();
    let members = crate::limits::caps::Members::new(vec![bus.dev.clone(), member]);
    let pool_cap = crate::limits::caps::Pool {
        template: "worker".to_owned(),
        daily_tokens: None,
        daily_cost: Some(2.0),
        members: members.clone(),
    };
    bus.ledger = Arc::new(Ledger::kv(kv.clone(), bus.dev.clone(), Caps::default()).with_pool(Some(pool_cap)));
    let other = Ledger::kv(kv, "dev-b".parse().unwrap(), Caps::default());
    other
        .record(
            &ThreadId::generate(),
            &crate::harness::Spend::Cost {
                session: agent_client_protocol::v1::schema::SessionId::new("peer"),
                total: 1.0,
            },
        )
        .await
        .unwrap();
    let progress = crate::tasks::wake_progress::Progress::new(bus.markers.clone(), bus.dev.clone());
    progress.note(&id, crate::tasks::wake_progress::Stage::Queued, chrono::Utc::now()).await;
    let wake = Envelope::on_thread(attempted.thread.clone(), bus.dev.clone(), bus.dev.clone(), "run task B")
        .woken_by(crate::provider::ANTS)
        .waking(id.clone());
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(gated_fake(launch), SessionStore::memory(), 1, IDLE);
    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        let (_, a_seq) = bus.send(&ThreadId::generate(), "hold cost 1 hold-again").await;
        until("A to take the sole harness", || log.locked().prompted == 1).await;
        assert!(bus.ledger.daily_reached().await.unwrap().is_none());
        let b_seq = bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();
        eventually_every(Duration::from_millis(20), WAIT, "B did not wait for the sole slot", async || {
            bus.marked(b_seq).await
                && progress.get(&id).await.unwrap().is_some_and(|w| {
                    w.capacity_hold == Some(ants_proto::WakeCapacityHold::PoolAtCapacity) && w.admitted_at.is_none()
                })
        })
        .await;
        assert_eq!(log.locked().prompted, 1, "B has not prompted");
        gate.add_permits(1);
        eventually_every(Duration::from_millis(20), WAIT, "A did not reach the shared daily cap", async || {
            bus.ledger.daily_reached().await.unwrap().is_some()
        })
        .await;
        gate.add_permits(1);
        bus.until_acked(a_seq).await;
        eventually_every(Duration::from_millis(20), WAIT, "B did not give back its slot at the cap", async || {
            let held = progress.get(&id).await.unwrap().unwrap();
            !bus.marked(b_seq).await
                && held.capacity_hold == Some(ants_proto::WakeCapacityHold::SpendCap)
                && held.admitted_at.is_none()
                && held.started_at.is_none()
        })
        .await;
        assert_eq!(bus.unacked().await, 1, "only B remains unacked");
        assert_eq!(log.locked().prompted, 1, "B never started a harness or prompted while capped");
        assert!(attempted.task().await.live_attempt().is_some());
        eventually_every(Duration::from_millis(20), WAIT, "B's cap was not escalated", async || {
            bus.ledger.cap_wake_escalated(&attempted.thread, &id).await.unwrap()
        })
        .await;
        assert!(!attempted.reminded_or_stalled().await);
        members.replace(&crate::limits::caps::Members::new(vec![bus.dev.clone()]));
        bus.until_acked(b_seq).await;
        let started = until_wake_started(&progress, &id).await;
        assert!(started.admitted_at.is_some() && started.capacity_hold.is_none());
        assert_eq!(log.locked().prompted, 2, "B prompted exactly once after the reset");
        assert!(log.locked().prompts[1].contains("run task B"), "{}", log.locked().prompts[1]);
        assert!(attempted.task().await.live_attempt().is_some());
        assert!(!attempted.reminded_or_stalled().await);
        stop.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &stop), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_task_attempt_read_timeout_waits_without_spending_a_delivery_attempt() {
    let stall = super::super::holds::Stall::default();
    let timeout = anyhow::Error::new(crate::tasks::gate::ReadTimedOut("reading the live attempts"));
    let why = stall.of(&timeout, Duration::ZERO, async || panic!("no hub probe for a gate read timeout")).await;
    assert_eq!(why, Some(super::super::holds::Stalled::TaskAttempt));
    assert_eq!(stall.of(&timeout, Duration::ZERO, async || panic!("no hub probe")).await, why);
    for message in ["503", "429", "no answer reading"] {
        let transient = anyhow::anyhow!("{message}");
        assert_eq!(
            stall.of(&transient, Duration::ZERO, async || panic!("no hub probe for a task read")).await,
            Some(super::super::holds::Stalled::TaskAttempt),
            "{message}"
        );
    }
    let hard = anyhow::anyhow!("invalid queue entry");
    assert_eq!(stall.of(&hard, Duration::ZERO, async || true).await, None);
    let hard = anyhow::anyhow!("invalid queue entry for dev-503");
    assert_eq!(stall.of(&hard, Duration::ZERO, async || true).await, None);
    for id in ["sq-a.503", "sq-a.429"] {
        let hard = anyhow::anyhow!("invalid task {id}");
        assert_eq!(stall.of(&hard, Duration::ZERO, async || true).await, None);
    }
}

#[tokio::test]
async fn an_ordinary_lead_digest_recovers_from_a_slow_queue_without_reprompting_or_dead_lettering() {
    crate::sync::boxed(|| ordinary_digest_recovers(false, None)).await;
}

#[tokio::test]
async fn an_ordinary_lead_digest_recovers_from_a_slow_queue_with_only_a_plain_fallback() {
    crate::sync::boxed(|| ordinary_digest_recovers(true, None)).await;
}

#[tokio::test]
async fn an_ordinary_lead_digest_recovers_from_direct_kv_errors_with_only_a_plain_fallback() {
    crate::sync::boxed(|| ordinary_digest_recovers(true, Some("503"))).await;
}

async fn ordinary_digest_recovers(plain_fallback: bool, failure: Option<&'static str>) {
    use crate::tasks::tests::ReadKind;

    let Some((mut bus, _replies)) = Bus::start().await else { return };
    let (attempted, _events) = Attempted::on(&mut bus).await;
    let stores = &attempted.stores;
    let home = bus._server.dir().join("digest-gate");
    std::fs::create_dir_all(&home).unwrap();
    let outbox = crate::mcp::jetstream_outbox(bus.js.clone());
    let colony = crate::mcp::jetstream_colony(bus.js.clone());
    let notes = Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone()));
    let mcp = Mcp::start(bus.dev.clone(), &home, outbox, colony, notes, bus.humans.clone(), None).await.unwrap();
    mcp.with_tasks(crate::mcp::TaskAccess::new(stores.clone(), attempted.keeping.clone()));
    bus.mcp = Some(mcp);
    bus.store_every = Duration::from_millis(100);

    let digest = crate::tasks::leads::Digest {
        notes: Vec::new(),
        items: vec![crate::tasks::leads::Item {
            concern: crate::tasks::leads::Concern::Held,
            task: attempted.task.clone(),
            priority: 2,
            episode: None,
            change: None,
            line: "waiting for its assignee".to_owned(),
        }],
    };
    let wake = Envelope::on_thread(
        crate::tasks::leads::digest_thread(&bus.dev),
        bus.dev.clone(),
        bus.dev.clone(),
        digest.text(),
    )
    .woken_by(crate::provider::ANTS)
    .waking(digest.wake_id(&bus.dev));
    let (launch, log, _) = fake::launch();
    let (spare, spare_log, _) = fake::launch();
    let pool = if plain_fallback {
        log.locked().knobs.signed_out = true;
        Pool::new(launch, SessionStore::memory(), 2, IDLE)
            .with_fallbacks(vec![("spare".to_owned(), spare.named("spare"))])
    } else {
        Pool::new(launch, SessionStore::memory(), 2, IDLE)
    };
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        if plain_fallback {
            bus.send(&ThreadId::generate(), "establish the outage").await;
            until("the fallback answered", || !spare_log.locked().answered.is_empty()).await;
        }
        let before = stores.read_calls(ReadKind::Queue);
        let own_prompts = log.locked().prompted;
        let spare_prompts = spare_log.locked().prompts.len();
        if let Some(failure) = failure {
            stores.fail_reads(ReadKind::Queue, failure, 2);
        } else {
            stores.slow_reads(ReadKind::Queue, Duration::from_secs(4), 2);
        }
        let seq = bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();
        until("the gate's retry began", || stores.read_calls(ReadKind::Queue) >= before + 2).await;
        assert_eq!(log.locked().prompted, own_prompts);
        assert_eq!(spare_log.locked().prompts.len(), spare_prompts);
        bus.until_acked(seq).await;
        assert_eq!(
            stores.read_calls(ReadKind::Queue) - before,
            if plain_fallback { 4 } else { 3 },
            "the inbox retried once after the gate's own retry, then a plain fallback's turn also resolved the gate"
        );
        assert_eq!(log.locked().prompted - own_prompts, usize::from(!plain_fallback), "recovery never prompts twice");
        assert_eq!(spare_log.locked().prompts.len() - spare_prompts, usize::from(plain_fallback));
        assert_eq!(bus.metrics.dead_letters(), 0);
        assert!(dead::list(&bus.stream).await.unwrap().is_empty());
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn a_definitive_gate_failure_stays_closed_on_a_plain_fallback() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, _) = Attempted::on(&mut bus).await;
    let home = bus._server.dir().join("digest-gate-definitive");
    std::fs::create_dir_all(&home).unwrap();
    let mcp = Mcp::start(
        bus.dev.clone(),
        &home,
        crate::mcp::jetstream_outbox(bus.js.clone()),
        crate::mcp::jetstream_colony(bus.js.clone()),
        Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone())),
        bus.humans.clone(),
        None,
    )
    .await
    .unwrap();
    mcp.with_tasks(crate::mcp::TaskAccess::new(attempted.stores.clone(), attempted.keeping.clone()));
    bus.mcp = Some(mcp);
    let (launch, log, _) = fake::launch();
    let (spare, spare_log, _) = fake::launch();
    log.locked().knobs.signed_out = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE)
        .with_fallbacks(vec![("spare".to_owned(), spare.named("spare"))]);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.send(&ThreadId::generate(), "establish the outage").await;
        until("the fallback answered", || !spare_log.locked().answered.is_empty()).await;
        let row = attempted.stores.due(&bus.dev).await.unwrap().pop().unwrap();
        attempted.stores.queue.put(&row.key(), b"invalid queue row".to_vec()).await.unwrap();
        let digest = Envelope::on_thread(
            crate::tasks::leads::digest_thread(&bus.dev),
            bus.dev.clone(),
            bus.dev.clone(),
            "an ordinary digest",
        );
        let seq = bus::publish_json(&bus.js, digest.subject(), &digest, None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(spare_log.locked().prompts.len(), 1, "the plain fallback cannot run without gate evidence");
        assert_eq!(bus.unacked().await, 1, "the digest waits without a delivery attempt: {seq}");
        assert_eq!(bus.metrics.dead_letters(), 0);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn an_unsupported_harness_stalls_a_required_attempt_and_acks_its_wake_without_running() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, _events) = Attempted::on(&mut bus).await;
    attempted.start(&bus.dev).await;
    let fence = attempted.task().await.live_attempt().unwrap().fence;
    let home = bus._server.dir().join("trail-gate");
    std::fs::create_dir_all(&home).unwrap();
    let outbox = crate::mcp::jetstream_outbox(bus.js.clone());
    let colony = crate::mcp::jetstream_colony(bus.js.clone());
    let notes = Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone()));
    let mcp = Mcp::start(bus.dev.clone(), &home, outbox, colony, notes, bus.humans.clone(), None).await.unwrap();
    mcp.with_tasks(crate::mcp::TaskAccess::new(attempted.stores.clone(), attempted.keeping.clone()));
    bus.mcp = Some(mcp);
    let wake = Envelope::on_thread(attempted.thread.clone(), bus.dev.clone(), bus.dev.clone(), "Start the task.")
        .woken_by(crate::provider::ANTS)
        .waking(crate::tasks::dispatch::start_wake_id(&attempted.task, fence));
    let seq = bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.until_acked(seq).await;
        let history = attempted.stores.task(&attempted.task).await.unwrap().unwrap();
        assert_eq!(history.task.state, TaskState::Stalled);
        assert!(history.task.live_attempt().is_none());
        let (_, event) = history.events.last().unwrap();
        assert_eq!(event.fence, Some(fence));
        assert!(
            matches!(&event.change, TaskChange::Stalled { reason, .. } if reason.contains("cannot enforce the trail gate") && reason.contains("copilot-sdk")),
            "{event:?}"
        );
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().starts, 0);
}

#[tokio::test]
async fn a_required_attempt_waits_unprompted_while_only_a_fallback_without_the_gate_answers() {
    crate::sync::boxed(|| required_attempt_waits_on_plain_fallback(false)).await;
}

#[tokio::test]
async fn a_required_wake_waits_and_recovers_when_its_queue_row_is_missing_and_only_a_plain_fallback_answers() {
    crate::sync::boxed(|| required_attempt_waits_on_plain_fallback(true)).await;
}

async fn required_attempt_waits_on_plain_fallback(missing_queue: bool) {
    let Some((mut bus, _replies)) = Bus::start().await else { return };
    let (attempted, _events) = Attempted::on(&mut bus).await;
    attempted.start(&bus.dev).await;
    let fence = attempted.task().await.live_attempt().unwrap().fence;
    if missing_queue {
        let row =
            attempted.stores.due(&bus.dev).await.unwrap().into_iter().find(|row| row.task == attempted.task).unwrap();
        attempted.stores.queue.delete(row.key()).await.unwrap();
        assert!(attempted.stores.due(&bus.dev).await.unwrap().iter().all(|row| row.task != attempted.task));
    }
    let home = bus._server.dir().join("trail-gate-held");
    std::fs::create_dir_all(&home).unwrap();
    let outbox = crate::mcp::jetstream_outbox(bus.js.clone());
    let colony = crate::mcp::jetstream_colony(bus.js.clone());
    let notes = Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone()));
    let mcp = Mcp::start(bus.dev.clone(), &home, outbox, colony, notes, bus.humans.clone(), None).await.unwrap();
    mcp.with_tasks(crate::mcp::TaskAccess::new(attempted.stores.clone(), attempted.keeping.clone()));
    bus.mcp = Some(mcp);
    let wake = Envelope::on_thread(attempted.thread.clone(), bus.dev.clone(), bus.dev.clone(), "Start the task.")
        .woken_by(crate::provider::ANTS)
        .waking(crate::tasks::dispatch::start_wake_id(&attempted.task, fence));
    let (launch, log, _) = fake::launch();
    let (spare, spare_log, _) = fake::launch();
    log.locked().knobs.signed_out = true;
    let pool = Pool::new(gated_fake(launch), SessionStore::memory(), 2, IDLE)
        .with_fallbacks(vec![("spare".to_owned(), spare.named("spare"))]);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        // A message of another thread shows the outage: the fallback answers it.
        let (_, ordinary) = bus.send(&ThreadId::generate(), "a").await;
        until("the fallback answered", || !spare_log.locked().answered.is_empty()).await;
        until("the own harness is signed out", || bus.workload.signed_out().is_some()).await;
        bus.until_acked(ordinary).await;
        let seq = bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();
        eventually_every(Duration::from_millis(20), WAIT, "the wake waits in hand", async || {
            let info = bus.consumer().await;
            info.delivered.stream_sequence >= seq && info.num_ack_pending == 1
        })
        .await;
        let history = attempted.stores.task(&attempted.task).await.unwrap().unwrap();
        assert_eq!(
            history.task.state,
            TaskState::Active,
            "the plain fallback does not stall the attempt: {:?}",
            history.events.last()
        );
        assert!(history.task.live_attempt().is_some());
        assert_eq!(
            spare_log.locked().answered.len(),
            1,
            "the fallback that cannot enforce the gate answered only the message of the other thread"
        );
        assert_eq!(bus.unacked().await, 1, "the wake waits in hand, as {seq} unacked");
        assert_eq!(log.locked().prompted, 0, "the signed-out own harness never prompted the wake");
        log.locked().knobs.signed_out = false;
        bus.until_acked(seq).await;
        assert_eq!(spare_log.locked().answered.len(), 1, "the plain fallback never prompts the wake");
        assert_eq!(log.locked().prompts.len(), 1, "the own harness prompts the wake exactly once");
        assert!(log.locked().prompts[0].contains("Start the task."), "{:?}", log.locked().prompts);
        let history = attempted.stores.task(&attempted.task).await.unwrap().unwrap();
        assert_eq!(history.task.state, TaskState::Active);
        assert!(history.task.live_attempt().is_some());
        assert!(!history.events.iter().any(|(_, event)| matches!(event.change, TaskChange::Stalled { .. })));
        assert_eq!(bus.metrics.dead_letters(), 0);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn the_wake_of_an_attempt_notes_the_task_its_thread_works_on_for_the_worktrees() {
    let Some(repo) = crate::test_support::repo("attempt-worktree-task") else { return };
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, _events) = Attempted::on(&mut bus).await;
    attempted.start(&bus.dev).await;
    let fence = attempted.task().await.live_attempt().unwrap().fence;
    let home = bus._server.dir().join("worktree-task");
    std::fs::create_dir_all(&home).unwrap();
    let outbox = crate::mcp::jetstream_outbox(bus.js.clone());
    let colony = crate::mcp::jetstream_colony(bus.js.clone());
    let notes = Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone()));
    let mcp = Mcp::start(bus.dev.clone(), &home, outbox, colony, notes, bus.humans.clone(), None).await.unwrap();
    mcp.with_tasks(crate::mcp::TaskAccess::new(attempted.stores.clone(), attempted.keeping.clone()));
    bus.mcp = Some(mcp);
    let wake = Envelope::on_thread(attempted.thread.clone(), bus.dev.clone(), bus.dev.clone(), "Start the task.")
        .woken_by(crate::provider::ANTS)
        .waking(crate::tasks::dispatch::start_wake_id(&attempted.task, fence));
    let seq = bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();
    let (launch, _, _) = fake::launch();
    let worktrees = Worktrees::find(&bus.dev, &repo, &home.join("ant")).await.unwrap();
    let state = worktrees.state().clone();
    let pool = Pool::new(launch.in_dir(repo.clone()), SessionStore::memory(), 2, IDLE).with_worktrees(worktrees);
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.until_acked(seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(state.snapshot().task_of(&attempted.thread), Some(&attempted.task));
    let saved = crate::worktrees::state::State::read(&home.join("ant")).unwrap().expect("saved at once");
    assert_eq!(saved.task_of(&attempted.thread), Some(&attempted.task));
    assert!(saved.worktrees[&attempted.thread].task_checked);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_claude_completion_notice_delivers_exit_status_and_process_exit_fires_the_wait() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let dir = ants_test_support::scratch_dir("attempt-check").canonicalize().unwrap();
    let cli = StubCli::new(&dir, "claude");
    cli.script(None, &backgrounding(&dir, 3));
    let pool = pool(&bus, &cli, &dir);
    let mut to_itself = bus.client.subscribe(subject::inbox(&bus.dev, &bus.dev)).await.unwrap();
    bus.client.flush().await.unwrap();
    let t1 = attempted.thread.clone();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&t1, "Run the checks in the background.").await;
        let started = next_envelope(&mut replies).await;
        assert_eq!(started.text, "Started the checks.");
        let parked = attempted.until(TaskState::Waiting).await;
        let wait = parked.wait.as_ref().unwrap();
        assert_eq!(wait.kind, WaitKind::Command, "parked by the daemon on the turn's background command");
        assert!(wait.on.as_deref().is_some_and(|on| on.contains("pid")), "{wait:?}");
        std::fs::write(dir.join("done"), "").unwrap();

        let woken = next_envelope(&mut to_itself).await;
        assert_eq!(woken.thread_id, t1);
        assert!(woken.text.contains("exit code 3"), "the check's exit status: {}", woken.text);
        let passed = next_envelope(&mut replies).await;
        assert_eq!(passed.text, "The checks passed.");
        eventually_every(Duration::from_millis(20), WAIT, "no wake after the check exited", async || {
            pool.evict_idle(std::time::Instant::now());
            !attempted.sent.locked().is_empty()
        })
        .await;
        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::Fired);
        let sent = attempted.until_sent(1).await;
        assert_eq!(sent[0].thread_id, t1);
        assert!(sent[0].text.contains("background commands"), "{}", sent[0].text);
        // The healthy own turn is left as it was: no reminder, no stall, the pool's wake the only one.
        attempted.until_handled(&bus).await;
        assert_eq!(attempted.sent.locked().len(), 1);
        assert!(!attempted.reminded_or_stalled().await);
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_own_turn_notice_that_fails_to_send_leaves_the_pool_s_recorded_wake_to_resume_the_attempt() {
    Box::pin(an_own_turn_notice_held_or_lost(false)).await;
}

#[tokio::test]
async fn an_own_turn_notice_delivered_after_the_pool_s_wake_runs_no_new_turn_and_counts_as_no_silent_turn() {
    Box::pin(an_own_turn_notice_held_or_lost(true)).await;
}

/// The message of the turn Claude Code runs of its own as the check ends is held, delivered only after the pool's wake
/// resumed the attempt, when `late`, else it fails to send. Either way the pool's wake, with its record, resumes the
/// attempt once; delivered late, the message takes the turn the CLI ran already, prompting no new one, and its end is
/// not taken for a second turn ending with nothing declared.
async fn an_own_turn_notice_held_or_lost(late: bool) {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let dir = ants_test_support::scratch_dir("attempt-notice-held").canonicalize().unwrap();
    let cli = StubCli::new(&dir, "claude");
    let mut blocks = backgrounding(&dir, 0);
    blocks.push(answering("Resumed.").remove(2));
    cli.script(None, &blocks);
    let held = Arc::new(Mutex::new(Vec::new()));
    let kept = held.clone();
    let outbox: crate::mcp::Outbox = Arc::new(move |envelope: Envelope| {
        kept.locked().push(envelope);
        Box::pin(async move { if late { Ok(()) } else { anyhow::bail!("the hub is unreachable") } })
    });
    let owners = crate::records::owners::Owners::new(bus.js.clone());
    let pool = pool_sinking(&cli, &dir, 2, bus.own_turns.sink(bus.dev.clone(), outbox, owners));
    let mut to_itself = bus.client.subscribe(subject::inbox(&bus.dev, &bus.dev)).await.unwrap();
    bus.client.flush().await.unwrap();
    let t1 = attempted.thread.clone();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&t1, "Run the checks in the background.").await;
        assert_eq!(next_envelope(&mut replies).await.text, "Started the checks.");
        attempted.until(TaskState::Waiting).await;
        std::fs::write(dir.join("done"), "").unwrap();
        until("the CLI's own turn was handed over", || !held.locked().is_empty()).await;

        eventually_every(Duration::from_millis(20), WAIT, "no wake after the check exited", async || {
            pool.evict_idle(std::time::Instant::now());
            !attempted.sent.locked().is_empty()
        })
        .await;
        let fired = attempted.until(TaskState::Active).await;
        let wait = fired.wait.unwrap();
        assert_eq!(wait.fired.as_ref().unwrap().outcome, WaitOutcome::Fired);
        let wake = attempted.until_sent(1).await.remove(0);
        let id = crate::tasks::waits::wake_id(&attempted.task, wait.fence, &wait);
        assert_eq!(wake.wake_id(), Some(id.as_str()), "the wake of the fired wait");
        let progress = crate::tasks::wake_progress::Progress::new(bus.markers.clone(), bus.dev.clone());
        // The wake's record is stamped queued once the wake is sent, after the send the test saw.
        eventually_every(Duration::from_millis(20), WAIT, "the wake's record was never stamped queued", async || {
            progress.get(&id).await.unwrap().is_some_and(|r| r.queued_at.is_some())
        })
        .await;
        let record = progress.get(&id).await.unwrap().expect("the wake has its record");
        assert!(record.started_at.is_none(), "{record:?}");

        // The wake prompts the ant, whose turn declares nothing: it is prompted once more.
        bus::publish_json(&bus.js, wake.subject(), &wake, None).await.unwrap();
        eventually_every(Duration::from_millis(20), WAIT, "the wake's turn never started", async || {
            progress.get(&id).await.unwrap().is_some_and(|r| r.started_at.is_some())
        })
        .await;
        let sent = attempted.until_sent(2).await;
        assert_eq!(
            sent[1].wake_id(),
            Some(crate::tasks::dispatch::remind_wake_id(&attempted.task, wait.fence).as_str())
        );

        if late {
            let notice = held.locked().remove(0);
            bus::publish_json(&bus.js, notice.subject(), &notice, None).await.unwrap();
            let passed = next_envelope(&mut replies).await;
            assert_eq!((passed.text.as_str(), passed.in_reply_to), ("The checks passed.", Some(notice.id)));
        } else {
            let lost = held.locked()[0].id;
            while let Ok(Some(msg)) = timeout(Duration::from_millis(300), to_itself.next()).await {
                let envelope: Envelope = serde_json::from_slice(&msg.payload).unwrap();
                assert_ne!(envelope.id, lost, "the notice was never sent");
            }
        }
        attempted.until_handled(&bus).await;
        let task = attempted.task().await;
        assert_eq!(task.state, TaskState::Active, "the late notice is no second silent turn");
        assert_eq!(attempted.sent.locked().len(), 2, "the wait's wake and the one reminder, nothing more");
        assert_eq!(cli.received(2).len(), 3, "the initialize, the prompt and the wake: no prompt for the late notice");
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_harness_stopped_while_the_check_runs_fails_the_wait_and_wakes_the_ant_saying_so() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let dir = ants_test_support::scratch_dir("attempt-stopped").canonicalize().unwrap();
    let cli = StubCli::new(&dir, "claude");
    cli.script(None, &backgrounding(&dir, 0));
    let pool = pool(&bus, &cli, &dir);
    let t1 = attempted.thread.clone();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&t1, "Run the checks in the background.").await;
        assert_eq!(next_envelope(&mut replies).await.text, "Started the checks.");
        attempted.until(TaskState::Waiting).await;
        let restarted = pool.restart();
        assert_eq!(restarted.stopped, 1, "the idle harness stopped, its check still running");

        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::CannotFire);
        let sent = attempted.until_sent(1).await;
        assert_eq!(sent[0].thread_id, t1);
        assert!(sent[0].text.contains("was stopped while they ran"), "{}", sent[0].text);
        assert!(sent[0].text.contains("scripts/check.sh") || sent[0].text.contains("pid"), "{}", sent[0].text);
        std::fs::write(dir.join("done"), "").unwrap();
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Until file `path` exists and holds something.
async fn until_written(path: &std::path::Path) {
    let what = format!("{} was not written", path.display());
    eventually_every(Duration::from_millis(20), WAIT, &what, async || {
        std::fs::metadata(path).is_ok_and(|m| m.len() > 0)
    })
    .await;
}

#[tokio::test]
async fn a_wait_declared_on_a_running_check_fires_as_the_pool_sees_the_check_end_with_no_turn_of_the_cli_s_own() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let dir = ants_test_support::scratch_dir("attempt-declared").canonicalize().unwrap();
    let cli = StubCli::new(&dir, "claude");
    let gate = dir.join("declared");
    cli.script(None, &backgrounding_as(&dir, None, Some(&gate)));
    let pool = pool(&bus, &cli, &dir);
    let t1 = attempted.thread.clone();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&t1, "Run the checks in the background.").await;
        // During the turn, the check running: the ant declares the wait on it.
        until_written(&dir.join("check.pid")).await;
        attempted.declare_command_wait(&bus.dev, "scripts/check.sh").await;
        std::fs::write(&gate, "").unwrap();
        assert_eq!(next_envelope(&mut replies).await.text, "Started the checks.");
        assert_eq!(attempted.task().await.state, TaskState::Waiting);
        attempted.until_handled(&bus).await;

        std::fs::write(dir.join("done"), "").unwrap();
        until_made(&dir.join("ended")).await;
        eventually_every(Duration::from_millis(20), WAIT, "no wake once the check ended", async || {
            // The eviction tick, which tells the watches of work that ended; the harness is kept, not idle long.
            assert_eq!(pool.evict_idle(std::time::Instant::now()), 0);
            !attempted.sent.locked().is_empty()
        })
        .await;
        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::Fired);
        let sent = attempted.until_sent(1).await;
        assert_eq!(sent.len(), 1, "one wake: {sent:?}");
        assert_eq!(sent[0].thread_id, t1);
        assert!(sent[0].text.contains("for exit status"), "{}", sent[0].text);
        assert!(sent[0].text.contains("scripts/check.sh"), "{}", sent[0].text);
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_harness_stopped_while_a_declared_wait_s_check_runs_fails_the_wait_and_wakes_the_ant_saying_so() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let dir = ants_test_support::scratch_dir("attempt-declared-stopped").canonicalize().unwrap();
    let cli = StubCli::new(&dir, "claude");
    let gate = dir.join("declared");
    cli.script(None, &backgrounding_as(&dir, Some(0), Some(&gate)));
    let pool = pool(&bus, &cli, &dir);
    let t1 = attempted.thread.clone();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&t1, "Run the checks in the background.").await;
        until_written(&dir.join("check.pid")).await;
        attempted.declare_command_wait(&bus.dev, "scripts/check.sh").await;
        std::fs::write(&gate, "").unwrap();
        assert_eq!(next_envelope(&mut replies).await.text, "Started the checks.");
        attempted.until_handled(&bus).await;
        let restarted = pool.restart();
        assert_eq!(restarted.stopped, 1, "the idle harness stopped, its check still running");

        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::CannotFire);
        let sent = attempted.until_sent(1).await;
        assert_eq!(sent[0].thread_id, t1);
        assert!(sent[0].text.contains("was stopped while they ran"), "{}", sent[0].text);
        std::fs::write(dir.join("done"), "").unwrap();
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_wait_on_a_script_started_with_an_ampersand_fires_as_the_script_ends_not_before_the_other_s_own_turn() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let dir = ants_test_support::scratch_dir("attempt-ampersand").canonicalize().unwrap();
    let cli = StubCli::new(&dir, "claude");
    let gate = dir.join("declared");
    let at = dir.display();
    std::fs::create_dir(dir.join("scripts")).unwrap();
    let check = format!(
        "echo $$ > '{at}/check.pid'\nwhile [ ! -f '{at}/done' ]; do sleep 0.05; done\n: > '{at}/ended'\nexit 3\n"
    );
    std::fs::write(dir.join("scripts/check.sh"), check).unwrap();
    // The other command, which ends before the check does, once the test lets it.
    let sibling = format!(
        "echo $$ > '{at}/sibling.pid'\nwhile [ ! -f '{at}/sibling-done' ]; do sleep 0.05; done\n: > '{at}/sibling-ended'\n"
    );
    std::fs::write(dir.join("scripts/sibling.sh"), sibling).unwrap();
    let mut blocks = backgrounding_as(&dir, None, Some(&gate));
    // The other command's end is told by a turn of Claude Code's own, while the script waited on still runs.
    blocks[2].extend(command_completion(&dir.join("sibling.pid"), "b2", "Sibling command", 0, "Sibling finished."));
    let started = blocks[2].iter_mut().find(|line| line.starts_with("!bg ")).unwrap();
    // As an agent does it in a command of its own process group, whose shell exits at once, beside another command
    // that ends first.
    *started = format!(
        "!sh cd '{at}' && perl -MPOSIX -e 'POSIX::setsid() or die; exec @ARGV' sh -c \"(sh scripts/check.sh > log 2>&1; \
         echo exit \\$? >> log) > /dev/null 2>&1 & sh scripts/sibling.sh > /dev/null 2>&1 &\""
    );
    cli.script(None, &blocks);
    let pool = pool(&bus, &cli, &dir);
    let t1 = attempted.thread.clone();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&t1, "Run the checks in the background.").await;
        until_written(&dir.join("check.pid")).await;
        until_written(&dir.join("sibling.pid")).await;
        attempted.declare_command_wait(&bus.dev, "scripts/check.sh").await;
        std::fs::write(&gate, "").unwrap();
        assert_eq!(next_envelope(&mut replies).await.text, "Started the checks.");

        // Long past the idle time, with both commands still running.
        attempted.until_handled(&bus).await;
        assert_eq!(pool.evict_idle(std::time::Instant::now() + IDLE * 2), 0, "kept while the script runs");
        assert_eq!(attempted.task().await.state, TaskState::Waiting, "the script runs");
        assert!(attempted.sent.locked().is_empty(), "{:?}", attempted.sent.locked());

        // The other command ends first, told by a turn of Claude Code's own, which must not fire the wait on the
        // script nor stop protecting the harness running it.
        std::fs::write(dir.join("sibling-done"), "").unwrap();
        until_made(&dir.join("sibling-ended")).await;
        assert_eq!(next_envelope(&mut replies).await.text, "Sibling finished.");
        attempted.until_handled(&bus).await;
        // A real wait: nothing marks the eviction tick having seen the other command gone, so it ticks over a while.
        for _ in 0..3 {
            pool.evict_idle(std::time::Instant::now());
            tokio::time::sleep(QUIET).await;
        }
        assert_eq!(pool.evict_idle(std::time::Instant::now() + IDLE * 2), 0, "the script still protects the harness");
        assert_eq!(attempted.task().await.state, TaskState::Waiting, "the other command ended, not the script");
        assert!(attempted.sent.locked().is_empty(), "{:?}", attempted.sent.locked());

        std::fs::write(dir.join("done"), "").unwrap();
        until_made(&dir.join("ended")).await;
        eventually_every(Duration::from_millis(20), WAIT, "no wake once the script ended", async || {
            pool.evict_idle(std::time::Instant::now());
            !attempted.sent.locked().is_empty()
        })
        .await;
        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::Fired);
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_claude_timeout_notice_leaves_the_wait_armed_until_the_selected_child_exits() {
    if !ants_test_support::have("perl") {
        return;
    }
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let dir = ants_test_support::scratch_dir("attempt-timeout-child").canonicalize().unwrap();
    let cli = StubCli::new(&dir, "claude");
    let gate = dir.join("declared");
    cli.script(None, &backgrounding_with_timeout(&dir, &gate));
    let pool = pool_with_cap(&bus, &cli, &dir, 1);
    let mut to_itself = bus.client.subscribe(subject::inbox(&bus.dev, &bus.dev)).await.unwrap();
    bus.client.flush().await.unwrap();
    let thread = attempted.thread.clone();

    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&thread, "Run the checks in the background.").await;
        for name in ["check", "child", "sibling"] {
            until_written(&dir.join(format!("{name}.pid"))).await;
        }
        attempted.declare_command_wait(&bus.dev, "selected.sh").await;
        std::fs::write(&gate, "").unwrap();
        assert_eq!(next_envelope(&mut replies).await.text, "Started the checks.");
        attempted.until_handled(&bus).await;

        let wait = attempted.task().await.wait.unwrap();
        assert!(wait.is_armed());
        let running = pool.background().await;
        let observed = |name| {
            let pid = std::fs::read_to_string(dir.join(name)).unwrap().trim().parse::<i32>().unwrap();
            running.iter().find(|process| process.pid == pid).unwrap()
        };
        let launcher = observed("check.pid");
        let child = observed("child.pid");
        std::fs::write(dir.join("timeout"), "").unwrap();
        let notice = next_envelope(&mut to_itself).await;
        assert!(notice.text.contains("timed out"), "{}", notice.text);
        assert_eq!(next_envelope(&mut replies).await.text, "The launcher timed out.");
        attempted.until_handled(&bus).await;
        eventually_every(Duration::from_millis(20), WAIT, "the launcher is still running", async || !launcher.runs())
            .await;
        assert!(child.runs(), "the child outlived the launcher");
        let task = attempted.task().await;
        assert_eq!(task.state, TaskState::Waiting, "the timeout left the child running");
        assert_eq!(task.wait.as_ref(), Some(&wait), "the original wait stays armed");
        assert_eq!(pool.evict_idle(std::time::Instant::now() + IDLE * 2), 0, "the child keeps the harness");

        {
            let (report, mut capacity) = tokio::sync::watch::channel(None);
            let other = ThreadId::generate();
            let wake =
                pool.run_for(&other, crate::harness::Prompt::new("resume other task"), None, None, Some(report), None);
            tokio::pin!(wake);
            // The notice turn can still hold the slot briefly after its reply, before the watch holds it alone.
            let watched = capacity.wait_for(|hold| *hold == Some(ants_proto::WakeCapacityHold::WatchedBackground));
            tokio::select! {
                result = timeout(WAIT, watched) => {
                    result.expect("the watch never held the slot on its own").unwrap();
                }
                _ = &mut wake => panic!("the other wake took the watched harness"),
            }
        }

        std::fs::write(dir.join("child-done"), "").unwrap();
        eventually_every(Duration::from_millis(20), WAIT, "no wake after the selected child exited", async || {
            pool.evict_idle(std::time::Instant::now());
            !attempted.sent.locked().is_empty()
        })
        .await;
        let task = attempted.until(TaskState::Active).await;
        assert_eq!(task.wait.unwrap().fired.unwrap().outcome, WaitOutcome::Fired);
        attempted.until_sent(1).await;
        pool.evict_idle(std::time::Instant::now());
        attempted.until_handled(&bus).await;
        assert_eq!(attempted.sent.locked().len(), 1);
        assert!(pool.background().await.iter().any(|job| job.command.contains("sibling.sh")));
        std::fs::write(dir.join("sibling-done"), "").unwrap();
        stop.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &stop), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_wait_naming_no_command_seen_running_says_so_and_watches_no_other() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let dir = ants_test_support::scratch_dir("attempt-unseen").canonicalize().unwrap();
    let cli = StubCli::new(&dir, "claude");
    let gate = dir.join("declared");
    cli.script(None, &backgrounding_as(&dir, None, Some(&gate)));
    let pool = pool(&bus, &cli, &dir);
    let t1 = attempted.thread.clone();
    serve_attempt_tools(&mut bus, &attempted, &dir).await;
    let pool = Arc::new(pool);
    bus.mcp.as_ref().unwrap().with_pool(&pool);

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&t1, "Run the checks in the background.").await;
        until_written(&dir.join("check.pid")).await;
        let text = crate::mcp::tests::refused_command_wait(bus.mcp.as_ref().unwrap(), &t1, "npm test").await;
        assert!(text.contains("does not track") && text.contains("`time` wait instead"), "{text}");
        assert!(attempted.task().await.wait.is_none(), "refusal changed no task state");
        assert!(!attempted.reminded_or_stalled().await);
        crate::mcp::tests::wait_on_command(bus.mcp.as_ref().unwrap(), &t1, "scripts/check.sh").await;
        assert_eq!(attempted.task().await.wait.unwrap().kind, WaitKind::Command);
        attempted.declare_command_wait(&bus.dev, "npm test").await;
        std::fs::write(&gate, "").unwrap();
        assert_eq!(next_envelope(&mut replies).await.text, "Started the checks.");

        let sent = attempted.until_sent(1).await;
        assert!(sent[0].text.contains("does not see running: npm test"), "{}", sent[0].text);
        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::CannotFire, "never read as ended");
        assert!(!attempted.reminded_or_stalled().await);
        std::fs::write(dir.join("done"), "").unwrap();
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Until file `path` exists.
async fn until_made(path: &std::path::Path) {
    let what = format!("{} was not made", path.display());
    eventually_every(Duration::from_millis(20), WAIT, &what, async || path.exists()).await;
}

#[tokio::test]
async fn a_harness_stopped_before_the_turn_s_end_is_handled_wakes_the_ant_saying_its_check_was_killed() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, mut events) = Attempted::on(&mut bus).await;
    let dir = ants_test_support::scratch_dir("attempt-stopped-early").canonicalize().unwrap();
    let cli = StubCli::new(&dir, "claude");
    cli.script(None, &backgrounding_as(&dir, None, None));
    let pool = pool(&bus, &cli, &dir);
    let t1 = attempted.thread.clone();

    // The turn's end reaches the attempts only once the pool restarted, its harness idle: stopped before the end is
    // handled, as a restart during a working turn stops it as the turn's lease drops.
    let (relay, relayed) = Events::channel();
    let relaying = async {
        while let Some(event) = events.recv().await {
            if matches!(event, Event::TurnEnded { .. }) {
                assert_eq!(pool.restart().stopped, 1, "the idle harness stopped, its check still running");
            }
            relay.send(event);
        }
        std::future::pending::<()>().await;
    };
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&t1, "Run the checks in the background.").await;
        assert_eq!(next_envelope(&mut replies).await.text, "Started the checks.");

        // The wake follows the wait's firing.
        let sent = attempted.until_sent(1).await;
        let fired = attempted.task().await;
        assert_eq!(fired.state, TaskState::Active);
        let wait = fired.wait.unwrap();
        assert_eq!(wait.kind, WaitKind::Command);
        assert_eq!(wait.fired.unwrap().outcome, WaitOutcome::CannotFire);
        assert_eq!(sent.len(), 1, "one wake, no prompt for a declaration: {sent:?}");
        assert_eq!(sent[0].thread_id, t1);
        assert!(sent[0].text.contains("was stopped while they ran"), "{}", sent[0].text);
        assert!(sent[0].text.contains("(pid "), "the killed commands named: {}", sent[0].text);
        std::fs::write(dir.join("done"), "").unwrap();
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(relayed) => unreachable!("the attempts are kept until dropped"),
        () = relaying => unreachable!("the relay runs until dropped"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_harness_stopped_and_another_started_on_the_thread_before_the_turn_s_end_is_handled_tells_the_check_killed() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, mut events) = Attempted::on(&mut bus).await;
    let dir = ants_test_support::scratch_dir("attempt-replaced-early").canonicalize().unwrap();
    let cli = StubCli::new(&dir, "claude");
    cli.script(None, &backgrounding_as(&dir, None, None));
    let pool = pool(&bus, &cli, &dir);
    let t1 = attempted.thread.clone();

    // The turn's end reaches the attempts only once the pool restarted and a new harness ran a prompt on the thread:
    // the live harness there is not the one that left the check running.
    let (relay, relayed) = Events::channel();
    let relaying = async {
        while let Some(event) = events.recv().await {
            if matches!(event, Event::TurnEnded { .. }) {
                assert_eq!(pool.restart().stopped, 1, "the idle harness stopped, its check still running");
                cli.script(None, &answering("A new harness."));
                assert_eq!(pool.prompt(&t1, "Anything else?").await.unwrap(), "A new harness.");
                assert_eq!(pool.live(), 1, "the new harness is live on the thread");
            }
            relay.send(event);
        }
        std::future::pending::<()>().await;
    };
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&t1, "Run the checks in the background.").await;
        assert_eq!(next_envelope(&mut replies).await.text, "Started the checks.");

        let sent = attempted.until_sent(1).await;
        let wait = attempted.task().await.wait.unwrap();
        assert_eq!(wait.kind, WaitKind::Command);
        assert_eq!(wait.fired.unwrap().outcome, WaitOutcome::CannotFire, "never read as ended");
        assert_eq!(sent.len(), 1, "one wake, no prompt for a declaration: {sent:?}");
        assert!(sent[0].text.contains("was stopped while they ran"), "{}", sent[0].text);
        std::fs::write(dir.join("done"), "").unwrap();
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(relayed) => unreachable!("the attempts are kept until dropped"),
        () = relaying => unreachable!("the relay runs until dropped"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// alice, a human `bus` knows, whose assistant `pa` her grant names, and `pb`, an ant it does not: both ants carry
/// records of their assistant tokens for alice.
async fn assisted(bus: &mut Bus) -> [UserId; 3] {
    let [alice] = ants(["alice"]);
    assisted_human(bus, alice).await
}

/// `alice`, a human `bus` knows, whose assistant `pa` her grant names, and `pb`, an ant it does not: both ants carry
/// records of their assistant tokens for her.
async fn assisted_human(bus: &mut Bus, alice: UserId) -> [UserId; 3] {
    use ants_proto::AssistantRecord;
    let [pa, pb] = ants(["pa", "pb"]);
    let device = crate::people::humans::TestDevice::default();
    bus.humans = Registry::with(ants_test_support::human(), &["alice"]).verifying_grants(Some(device.account()));
    bus.account = Some(device.account());
    let mut grant =
        ants_proto::AssistantGrant::new(alice.clone(), Some(pa.clone()), chrono::Utc::now(), device.jwt(&alice));
    grant.signature = device.sign(&grant.signed());
    bus.humans.put_record(&grant.key(), Some(&serde_json::to_vec(&grant).unwrap()));
    let devices = jetstream::kv::Config { bucket: ants_proto::DEVICES_BUCKET.to_owned(), ..Default::default() };
    let devices = bus.js.create_key_value(devices).await.unwrap();
    for ant in [&pa, &pb] {
        let record = AssistantRecord { jwt: device.assistant_jwt(ant, &alice) };
        devices.put(ants_proto::assistant_record_key(ant), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    }
    [alice, pa, pb]
}

/// A person wait on a human is answered by the human's own message on the attempt's thread, and by one its assistant
/// sends for the human while the grant stands, as a channel post or an answer to a question is when the human acts
/// through an assistant; a claim to send for the human by an ant the grant does not name answers nothing.
#[tokio::test]
async fn a_person_wait_is_answered_by_an_assistant_s_message_for_the_human_not_by_a_forged_claim() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let (launch, _log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let [alice, pa, pb] = assisted(&mut bus).await;
    let t1 = attempted.thread.clone();
    let for_alice = |from: &UserId, text: &str| {
        let mut envelope = Envelope::on_thread(t1.clone(), from.clone(), bus.dev.clone(), text);
        envelope.on_behalf_of = Some(alice.clone());
        envelope
    };

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start(&bus.dev).await;
        attempted.declare_wait(&bus.dev, WaitKind::Person, alice.as_str()).await;
        assert_eq!(attempted.task().await.state, TaskState::Waiting);
        let forged = for_alice(&pb, "pb says so");
        bus::publish_json(&bus.js, forged.subject(), &forged, None).await.unwrap();
        ants_test_support::quiet_for(Duration::from_millis(500), "the forged claim, taken, would end the wait").await;
        let task = attempted.task().await;
        assert_eq!(task.state, TaskState::Waiting, "a claim by an ant the grant does not name answers nothing");
        assert!(task.wait.is_some_and(|w| w.is_armed()));

        let honoured = for_alice(&pa, "alice says so");
        bus::publish_json(&bus.js, honoured.subject(), &honoured, None).await.unwrap();
        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::Answered);
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
}

/// The board's owner answers a person wait on anyone of the board only in a message of the owner's own: the owner's
/// assistant acts under its own name, so its message for the owner, direct or posted on the attempt's thread, ends
/// no wait on another person. The owner's own post there, @mentioning another member, does, naming the owner.
#[tokio::test]
async fn the_owner_s_assistant_answers_no_wait_on_another_while_the_owner_s_post_mentioning_another_does() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let (launch, _log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let owner = ants_test_support::human();
    let [_, pa, _] = assisted_human(&mut bus, owner.clone()).await;
    let (ops, _replies) = bus.channel("ops", &["dev-a", "dev-b", "pa"]).await;
    let thread = attempted.thread.clone();
    let for_owner = Some(owner.clone());

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start(&bus.dev).await;
        attempted.declare_wait(&bus.dev, WaitKind::Person, "dev-b").await;
        let mut direct = Envelope::on_thread(thread.clone(), pa.clone(), bus.dev.clone(), "the owner says go ahead");
        direct.on_behalf_of = for_owner.clone();
        bus::publish_json(&bus.js, direct.subject(), &direct, None).await.unwrap();
        let posted = ChannelPost::on_thread(ops.clone(), thread.clone(), pa.clone(), "@dev-a the owner says go ahead");
        bus.post(&posted.on_behalf(for_owner.clone())).await;
        ants_test_support::quiet_for(Duration::from_millis(500), "the assistant's message, taken, would end the wait")
            .await;
        let task = attempted.task().await;
        assert_eq!(task.state, TaskState::Waiting, "the owner's assistant answers for no one");
        assert!(task.wait.is_some_and(|w| w.is_armed()));

        let own = ChannelPost::on_thread(ops.clone(), thread.clone(), owner.clone(), "@dev-b no need, go ahead");
        bus.post(&own).await;
        let fired = attempted.until(TaskState::Active).await.wait.unwrap().fired.unwrap();
        assert_eq!(fired.outcome, WaitOutcome::Answered);
        assert_eq!(fired.supplier.as_ref(), Some(&owner), "the firing names the owner who answered");
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
}

/// Who dev-a's attempt waits on in [`a_person_wait_ends_with_the_post`].
#[derive(Clone, Copy, PartialEq)]
enum Waited {
    /// A human of the bus, posting itself.
    Human,
    /// A human whose assistant `pa` posts for it.
    Assisted,
    /// An ant, dev-b.
    Ant,
}

/// dev-a's attempt waits on the person `waited`, a human of the bus or an ant; a post of `waited` on the attempt's channel
/// thread, `key` (given the channel and the thread), ends the wait as answered once posts that are no key left it
/// armed: a human's post on another thread, and an ant's on the attempt's thread, @mentioning dev-a.
async fn a_person_wait_ends_with_the_post(who: Waited, text: &str) {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (waited, key_from, forger) = match who {
        Waited::Assisted => {
            let [alice, pa, pb] = assisted(&mut bus).await;
            (alice, pa, Some(pb))
        }
        Waited::Human => (ants_test_support::human(), ants_test_support::human(), None),
        Waited::Ant => ("dev-b".parse().unwrap(), "dev-b".parse().unwrap(), None),
    };
    let (ops, _replies) = bus.channel("ops", &["dev-a", "dev-b", "pa", "pb"]).await;
    let thread = attempted.thread.clone();
    let behalf = (who == Waited::Assisted).then(|| waited.clone());

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start(&bus.dev).await;
        attempted.declare_wait(&bus.dev, WaitKind::Person, waited.as_str()).await;
        let other_ant: UserId = if who == Waited::Ant { "pa" } else { "dev-b" }.parse().unwrap();
        let elsewhere = ChannelPost::new(ops.clone(), waited.clone(), "another thread").on_behalf(behalf.clone());
        bus.post(&elsewhere).await;
        let by_an_ant = ChannelPost::on_thread(ops.clone(), thread.clone(), other_ant, "@dev-a not the person");
        let mut last = bus.post(&by_an_ant).await;
        if let Some(pb) = &forger {
            let forged =
                ChannelPost::on_thread(ops.clone(), thread.clone(), pb.clone(), text).on_behalf(behalf.clone());
            last = bus.post(&forged).await;
        }
        // In particular, finish the other ant's prompt before the key can steer it.
        bus.until_posts_acked(last).await;
        let task = attempted.task().await;
        assert_eq!(task.state, TaskState::Waiting, "a post that is no key of the wait ends nothing");
        assert!(task.wait.is_some_and(|w| w.is_armed()));
        assert_eq!(log.locked().prompts.len(), 1, "only the ant's mention prompted, not the other posts");

        let key = ChannelPost::on_thread(ops.clone(), thread.clone(), key_from.clone(), text).on_behalf(behalf.clone());
        let seq = bus.post(&key).await;
        bus.until_posts_acked(seq).await;
        assert_eq!(log.locked().prompts.len(), 2, "the waited person's post prompted the ant");
        assert!(log.locked().prompts[1].contains(text), "the key itself prompted");
        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::Answered);
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
}

/// Any post of the waited human on the attempt's thread is a key, however it is addressed: mentioning nobody on a
/// thread the ant did not start (a thread of a task another ant, or none, started is not the ant's to triage), or
/// mentioning another member.
#[tokio::test]
async fn a_human_s_channel_post_mentioning_nobody_on_the_attempt_s_thread_ends_a_person_wait() {
    Box::pin(a_person_wait_ends_with_the_post(Waited::Human, "go ahead")).await;
}

#[tokio::test]
async fn a_human_s_channel_post_mentioning_another_member_on_the_attempt_s_thread_ends_a_person_wait() {
    Box::pin(a_person_wait_ends_with_the_post(Waited::Human, "@dev-b go ahead")).await;
}

/// A person wait names an ant too: its unmentioned post on the attempt's thread is a key.
#[tokio::test]
async fn a_waited_ant_s_channel_post_mentioning_nobody_on_the_attempt_s_thread_ends_a_person_wait() {
    Box::pin(a_person_wait_ends_with_the_post(Waited::Ant, "done, go ahead")).await;
}

#[tokio::test]
async fn a_person_reply_resumes_with_an_approval_recorded_from_another_thread() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let navi: UserId = "navi".parse().unwrap();
    let impa: UserId = "impa".parse().unwrap();
    let other = ThreadId::generate();
    let send = async |thread: &ThreadId, from: &UserId, text: &str| {
        let message = Envelope::on_thread(thread.clone(), from.clone(), bus.dev.clone(), text);
        bus::publish_json(&bus.js, message.subject(), &message, None).await.unwrap()
    };
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        assert!(attempted.before.settled().wait(WAIT).await);
        let trails = ants_proto::AttemptTrails::Exempt { by: ants_proto::TrailExemption::Ant };
        attempted.start_with_trails(&bus.dev, trails).await;
        let start = send(&attempted.thread, &ants_test_support::human(), "hold: consider both rulings").await;
        eventually_every(Duration::from_millis(20), WAIT, "first task prompt", async || log.locked().prompted == 1)
            .await;
        attempted.declare_wait(&bus.dev, WaitKind::Person, navi.as_str()).await;
        gate.add_permits(1);
        bus.until_acked(start).await;

        let approval = "Architecture approved for text file previews";
        let off_thread = send(&other, &impa, approval).await;
        bus.until_acked(off_thread).await;
        attempted.note(&bus.dev, other, approval).await;
        assert_eq!(attempted.task().await.state, TaskState::Waiting);
        let resumed = send(&attempted.thread, &navi, "hold: design approved").await;
        let active = attempted.until(TaskState::Active).await;
        assert_eq!(active.wait.as_ref().unwrap().fired.as_ref().unwrap().outcome, WaitOutcome::Answered);
        eventually_every(Duration::from_millis(20), WAIT, "resumed task prompt", async || log.locked().prompted == 3)
            .await;
        {
            let log = log.locked();
            assert_eq!(log.new_sessions, 2, "both prompts of the task used its existing session");
            let prompt = &log.prompts[2];
            assert!(prompt.contains("Recent task notes") && prompt.contains(approval), "{prompt}");
            assert!(prompt.contains("hold: design approved"), "{prompt}");
            assert!(prompt.contains(&format!("task show {}", attempted.task)), "{prompt}");
            assert!(!log.prompts[1].contains("Recent task notes"), "the approval thread has no task context");
        }
        let change = TaskChange::closed(ants_proto::Resolution::Done, approval.to_owned(), None);
        let mut request =
            TaskRequest::new(&Requester::Ant(bus.dev.clone()), TaskOp::Change { task: attempted.task.clone(), change });
        request.fence = Some(active.live_attempt().unwrap().fence);
        request.thread_id = Some(attempted.thread.clone());
        applied(attempted.keeping.ask(&request).await.unwrap());
        gate.add_permits(1);
        bus.until_acked(resumed).await;
        assert_eq!(attempted.task().await.state, TaskState::Done);
        assert!(attempted.sent.locked().is_empty());
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
}

#[tokio::test]
async fn a_new_person_wait_stays_armed_when_a_message_from_before_it_is_first_delivered() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let impa: UserId = "impa".parse().unwrap();
    let send = async |thread: &ThreadId, from: &UserId, text: &str| {
        let message = Envelope::on_thread(thread.clone(), from.clone(), bus.dev.clone(), text);
        bus::publish_json(&bus.js, message.subject(), &message, None).await.unwrap()
    };
    attempted.start(&bus.dev).await;
    let approval = "Impa approved the earlier design";
    let old = send(&attempted.thread, &impa, approval).await;
    attempted.declare_wait(&bus.dev, WaitKind::Person, impa.as_str()).await;
    attempted.note(&bus.dev, ThreadId::generate(), approval).await;
    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.until_acked(old).await;
        assert_eq!(log.locked().prompted, 1, "the old delivery reached the harness");
        let unrelated = send(&ThreadId::generate(), &impa, "Reply on another thread").await;
        bus.until_acked(unrelated).await;
        // Neither the person waited on nor the board's owner (`ants_test_support::human()`).
        let navi: UserId = "navi".parse().unwrap();
        let wrong = send(&attempted.thread, &navi, "Reply from someone else").await;
        bus.until_acked(wrong).await;
        attempted.until_handled(&bus).await;
        let parked = attempted.task().await;
        assert!(parked.wait.unwrap().is_armed());

        let fresh = send(&attempted.thread, &impa, "Answer to the new question").await;
        bus.until_acked(fresh).await;
        let active = attempted.until(TaskState::Active).await;
        assert_eq!(active.wait.unwrap().fired.unwrap().outcome, WaitOutcome::Answered);
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
}

/// An assistant's post for the human, mentioning nobody, is a key while the grant stands; one of an ant the grant does
/// not name, claiming the same, is not.
#[tokio::test]
async fn an_assistant_s_channel_post_for_the_human_on_the_attempt_s_thread_ends_a_person_wait() {
    Box::pin(a_person_wait_ends_with_the_post(Waited::Assisted, "alice says go ahead")).await;
}

/// The human's answer to a question the ant asked on the attempt's thread is a key.
#[tokio::test]
async fn a_human_s_answer_to_a_question_on_the_attempt_s_thread_ends_a_person_wait() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let (launch, _log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let human = ants_test_support::human();
    let ship = ants_proto::Question::new("Ship it?", &["yes".to_owned(), "not yet".to_owned()], false).unwrap();
    let questions = ants_proto::Questions::new(vec![ship.headed("Ship")]).unwrap();
    let asked = Envelope::asking(attempted.thread.clone(), bus.dev.clone(), human.clone(), questions);
    let picked = Envelope::answering(&asked, human.clone(), vec![ants_proto::Pick::option(1)]).unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        attempted.start(&bus.dev).await;
        attempted.declare_wait(&bus.dev, WaitKind::Person, human.as_str()).await;
        bus::publish_json(&bus.js, picked.subject(), &picked, None).await.unwrap();
        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::Answered);
        ctrl_c.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &ctrl_c), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
}

async fn serve_attempt_tools(bus: &mut Bus, attempted: &Attempted, home: &std::path::Path) {
    let mcp = Mcp::start(
        bus.dev.clone(),
        home,
        crate::mcp::jetstream_outbox(bus.js.clone()),
        crate::mcp::jetstream_colony(bus.js.clone()),
        Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone())),
        bus.humans.clone(),
        None,
    )
    .await
    .unwrap();
    mcp.with_tasks(crate::mcp::TaskAccess::new(attempted.stores.clone(), attempted.keeping.clone()));
    bus.mcp = Some(mcp);
}

/// Observe that the short-lived launcher has gone and the job it forked is still present.
fn assert_reparented(dir: &std::path::Path, n: usize, pid: i32) {
    let launcher = std::fs::read_to_string(dir.join(format!("launcher.{n}"))).unwrap();
    let status = std::process::Command::new("ps").args(["-o", "ppid=", "-p", &pid.to_string()]).output().unwrap();
    assert!(status.status.success(), "job {pid} must still be alive");
    let parent = String::from_utf8(status.stdout).unwrap();
    assert_ne!(parent.trim().parse::<i32>().unwrap(), launcher.trim().parse::<i32>().unwrap());
}

#[tokio::test]
async fn a_copilot_stall_cancels_a_known_attached_command_without_reporting_it_unseen() {
    Box::pin(copilot_stall_command(true)).await;
}

#[tokio::test]
async fn a_copilot_stall_keeps_watching_a_known_attached_command_that_survives() {
    Box::pin(copilot_stall_command(false)).await;
}

async fn copilot_stall_command(kill: bool) {
    use crate::harness::native::StallCopilot;

    if !ants_test_support::have("perl") {
        return;
    }
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (attempted, events) = Attempted::on(&mut bus).await;
    let gates = bus._server.dir().join("copilot-stall");
    std::fs::create_dir(&gates).unwrap();
    serve_attempt_tools(&mut bus, &attempted, &gates).await;
    let copilot = StallCopilot::new(&gates, kill);
    let pool = Arc::new(Pool::new(copilot.launch(&gates), SessionStore::memory(), 1, IDLE));
    bus.mcp.as_ref().unwrap().with_pool(&pool);
    bus.limits.stall_report = None;
    bus.limits.stall_cancel = Some(Duration::from_secs(3));
    let stopping = Arc::new(Semaphore::new(0));

    let check = async {
        attempted.start_settled(&bus.dev).await;
        bus.send(&attempted.thread, "start an attached shell").await;
        until("Copilot receives the prompt", || !copilot.prompts().is_empty()).await;
        std::fs::write(gates.join("start"), "").unwrap();
        until_written(&gates.join("pid")).await;
        let pid = std::fs::read_to_string(gates.join("pid")).unwrap().trim().parse::<i32>().unwrap();
        let selector = format!("(pid {pid})");
        crate::mcp::tests::wait_on_command(bus.mcp.as_ref().unwrap(), &attempted.thread, &selector).await;
        assert_eq!(attempted.task().await.state, TaskState::Waiting);
        let reply = next_envelope(&mut replies).await;
        assert!(reply.text.contains("No progress for 3s; the prompt was cancelled"), "{}", reply.text);
        attempted.until_handled(&bus).await;
        if kill {
            until_written(&gates.join("signal")).await;
            assert_eq!(std::fs::read_to_string(gates.join("signal")).unwrap().trim(), "TERM");
        } else {
            assert!(!gates.join("signal").exists());
            assert_eq!(attempted.task().await.state, TaskState::Waiting);
            std::fs::write(gates.join("finish"), "").unwrap();
            until_written(&gates.join("finished")).await;
            eventually_every(Duration::from_millis(20), WAIT, "the surviving command ends", async || {
                pool.evict_idle(std::time::Instant::now());
                !attempted.sent.locked().is_empty()
            })
            .await;
        }
        let task = attempted.until(TaskState::Active).await;
        let outcome = if kill { WaitOutcome::CannotFire } else { WaitOutcome::Fired };
        assert_eq!(task.wait.unwrap().fired.unwrap().outcome, outcome);
        let sent = attempted.until_sent(1).await;
        assert_eq!(sent.len(), 1);
        if kill {
            assert!(sent[0].text.contains("seen running when the wait was declared"), "{}", sent[0].text);
            assert!(
                sent[0].text.contains("prompt was cancelled") && !sent[0].text.contains("does not see running"),
                "{}",
                sent[0].text
            );
        } else {
            assert!(
                sent[0].text.contains("ended") && !sent[0].text.contains("does not see running"),
                "{}",
                sent[0].text
            );
        }
        stopping.add_permits(1);
    };
    let kept = attempted.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &stopping), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
}

#[tokio::test]
async fn a_fired_wake_waits_behind_a_copilot_watchdog_and_a_legitimate_detached_job() {
    use crate::harness::native::ParkedCopilot;
    use ants_proto::WakeCapacityHold;

    if !ants_test_support::have("perl") {
        return;
    }
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (review, events) = Attempted::on(&mut bus).await;
    let holders = [Attempted::new_on_board(&bus).await, Attempted::new_on_board(&bus).await];
    let gates = bus._server.dir().join("copilot-capacity");
    std::fs::create_dir(&gates).unwrap();
    serve_attempt_tools(&mut bus, &review, &gates).await;
    let copilot = ParkedCopilot::new(&gates);
    let pool = Arc::new(Pool::new(copilot.launch(&gates), SessionStore::memory(), 2, IDLE));
    bus.mcp.as_ref().unwrap().with_pool(&pool);
    let stopping = Arc::new(Semaphore::new(0));
    let publisher = crate::provider::wake::OwnWakes::of(
        &bus.dev,
        &bus.js,
        crate::mcp::jetstream_outbox(bus.js.clone()),
        SessionStore::memory(),
        bus.markers.clone(),
    );
    let progress = publisher.progress();

    let check = async {
        review.start_settled(&bus.dev).await;
        review.declare_wait(&bus.dev, WaitKind::PullRequest, "https://anthub.quangle.net/quang/solid-squid#239").await;
        let mut children = Vec::new();
        for (idx, holder) in holders.iter().enumerate() {
            let n = idx + 1;
            let prompt = format!("run holder {n}");
            holder.start(&bus.dev).await;
            bus.send(&holder.thread, &prompt).await;
            until("Copilot receives the holder prompt", || copilot.prompts().iter().any(|text| text.contains(&prompt)))
                .await;
            std::fs::write(gates.join(format!("start.{n}")), "").unwrap();
            until_written(&gates.join(format!("pid.{n}"))).await;
            let pid: i32 = std::fs::read_to_string(gates.join(format!("pid.{n}"))).unwrap().trim().parse().unwrap();
            assert_reparented(&gates, n, pid);
            children.push(pid);
            crate::mcp::tests::wait_on_command(bus.mcp.as_ref().unwrap(), &holder.thread, &format!("(pid {pid})"))
                .await;
            std::fs::write(gates.join(format!("idle.{n}")), "").unwrap();
            assert_eq!(next_envelope(&mut replies).await.thread_id, holder.thread);
            holder.until_handled(&bus).await;
            assert_eq!(holder.task().await.state, TaskState::Waiting);
        }

        let fence = review.task().await.live_attempt().unwrap().fence;
        let change = TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None };
        let op = TaskOp::Change { task: review.task.clone(), change };
        let mut request = TaskRequest::new(&Requester::Ant(bus.dev.clone()), op);
        request.fence = Some(fence);
        request.thread_id = Some(review.thread.clone());
        applied(review.keeping.ask(&request).await.unwrap());
        let id = review.task().await.wait.unwrap().wake_id(&review.task);
        publisher.wake(&id, review.thread.clone(), "resume the review").await.unwrap();
        let wake_seq = bus.stream.get_info().await.unwrap().state.last_sequence;

        eventually_every(Duration::from_millis(10), WAIT, "the delivered wake sees watched Bash work", async || {
            progress.get(&id).await.unwrap().is_some_and(|wake| {
                wake.delivered_at.is_some() && wake.capacity_hold == Some(WakeCapacityHold::WatchedBackground)
            })
        })
        .await;
        // Both jobs must retain their slots beyond the ordinary grace period for unwatched background work.
        tokio::time::sleep(crate::pool::KEEP_FOR + Duration::from_millis(100)).await;
        let held = progress.get(&id).await.unwrap().unwrap();
        assert_eq!(held.capacity_hold, Some(WakeCapacityHold::WatchedBackground));
        assert!(held.queued_at.is_some() && held.admitted_at.is_none() && held.started_at.is_none());
        assert_eq!(held.reconcile_attempts, 0);
        let queue = queue_with(&bus, QueueRequest::new(bus.dev.clone(), ants_test_support::human())).await;
        let queued = queue.messages.iter().find(|message| message.seq.get() == wake_seq).unwrap();
        assert!(!queued.running && queued.harness_wait == Some(WakeCapacityHold::WatchedBackground));
        assert_eq!(copilot.prompts().len(), 2);
        let running = pool.background().await;
        assert!(children.iter().all(|pid| running.iter().any(|job| job.pid == *pid)));
        assert_eq!(std::fs::read_to_string(gates.join("report.out")).unwrap(), "");

        std::fs::write(gates.join("release.1"), "").unwrap();
        eventually_every(Duration::from_millis(10), WAIT, "the released slot admits the review wake", async || {
            pool.evict_idle(std::time::Instant::now());
            progress.get(&id).await.unwrap().is_some_and(|wake| wake.admitted_at.is_some())
        })
        .await;
        let admitted = progress.get(&id).await.unwrap().unwrap();
        assert!(admitted.started_at.is_none() && admitted.capacity_hold.is_none());
        std::fs::write(gates.join("review-output"), "").unwrap();
        bus.until_acked(wake_seq).await;
        let picked_up = until_wake_started(&progress, &id).await;
        assert!(picked_up.started_at.is_some() && admitted.admitted_at <= picked_up.started_at);
        assert_eq!(copilot.prompts().iter().filter(|text| text.contains("resume the review")).count(), 1);
        assert_eq!(std::fs::read_to_string(gates.join("completed.1")).unwrap().trim(), "finished");
        assert!(pool.background().await.iter().any(|job| job.pid == children[1]));
        std::fs::write(gates.join("release.2"), "").unwrap();
        until_written(&gates.join("completed.2")).await;
        assert_eq!(std::fs::read_to_string(gates.join("report.out")).unwrap().trim(), "legitimate result");
        stopping.add_permits(1);
    };
    let kept = review.attempts(&bus, &pool);
    tokio::select! {
        ((), ()) = async { tokio::join!(bus.serve(&pool, &stopping), check) } => {}
        () = kept.run(events) => unreachable!("the attempts are kept until dropped"),
    }
}
