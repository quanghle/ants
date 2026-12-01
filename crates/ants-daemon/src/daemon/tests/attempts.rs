//! The attempts at tasks as the ant's inbox ends their turns, with a stub Claude Code: a turn ending with nothing
//! declared on a running check parks the task on it, and the check's end, told by the CLI's own turn, wakes the ant on
//! the attempt's thread with its exit status; a harness stopped while the check runs fails the wait and wakes the ant,
//! saying so.

use std::sync::Mutex;

use ants_proto::{Envelope, Requester, TaskChange, TaskId, TaskOp, TaskRequest, TaskState, WaitKind, WaitOutcome};
use ants_test_support::StubCli;

use super::own_turns::{backgrounding, pool};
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
        let (sender, events) = Events::channel();
        bus.attempts = sender;
        let before = attempts::lost::Before::none("test-run");
        (Self { task, thread, stores, keeping, wakes, sent, before }, events)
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

    /// Start the attempt, as the dispatcher does, once the attempts' loop settled those held as it started.
    async fn start(&self, ant: &UserId) {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let machine = "test-machine".parse().unwrap();
        let start = TaskChange::AttemptStarted { ant: ant.clone(), thread: self.thread.clone(), machine };
        let change = TaskOp::Change { task: self.task.clone(), change: start };
        applied(self.keeping.ask(&TaskRequest::new(&Requester::Ant(ant.clone()), change)).await.unwrap());
    }

    async fn task(&self) -> ants_proto::Task {
        self.stores.task(&self.task).await.unwrap().unwrap().task
    }

    /// Until the task is in `state`.
    async fn until(&self, state: TaskState) -> ants_proto::Task {
        let mut task = self.task().await;
        let deadline = tokio::time::Instant::now() + WAIT;
        while task.state != state {
            assert!(tokio::time::Instant::now() < deadline, "the task is {:?}, not {state:?}", task.state);
            tokio::time::sleep(Duration::from_millis(50)).await;
            task = self.task().await;
        }
        task
    }

    async fn until_sent(&self, n: usize) -> Vec<Envelope> {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let sent = self.sent.locked().clone();
            if sent.len() >= n {
                return sent;
            }
            assert!(tokio::time::Instant::now() < deadline, "{} wakes sent, not {n}", sent.len());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test]
async fn a_turn_ending_on_a_running_check_parks_the_task_and_the_check_s_end_wakes_the_ant_with_its_exit_status() {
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
        attempted.start(&bus.dev).await;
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
        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::Fired);
        let passed = next_envelope(&mut replies).await;
        assert_eq!(passed.text, "The checks passed.");
        // That turn declared nothing either, with nothing running: the ant is prompted once more.
        let sent = attempted.until_sent(1).await;
        assert_eq!(sent[0].thread_id, t1);
        assert!(sent[0].text.contains("ended with nothing declared"), "{}", sent[0].text);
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
        attempted.start(&bus.dev).await;
        bus.send(&t1, "Run the checks in the background.").await;
        assert_eq!(next_envelope(&mut replies).await.text, "Started the checks.");
        attempted.until(TaskState::Waiting).await;
        let restarted = pool.restart();
        assert_eq!(restarted.stopped, 1, "the idle harness stopped, its check still running");

        let fired = attempted.until(TaskState::Active).await;
        assert_eq!(fired.wait.unwrap().fired.unwrap().outcome, WaitOutcome::CannotFire);
        let sent = attempted.until_sent(1).await;
        assert_eq!(sent[0].thread_id, t1);
        assert!(sent[0].text.contains("was stopped while they ran, killing them"), "{}", sent[0].text);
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
