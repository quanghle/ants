//! Tests of the dispatcher's loop over a server: a task assigned to an idle ant starts its attempt, the keeper's, and
//! wakes the ant from ants on the attempt's thread, with no message sent by anyone; of two daemons pulling one pool task
//! one attempt starts and one ant is woken, and an ant joining a team pulls from its pool within a retry, nothing else
//! changing on the queue; an ant with nothing due, or paused, is sent nothing; a fired wait wakes the
//! ant again on its attempt's thread, once, one that cannot fire too, a turn declaring nothing after it waking nothing
//! more, and one the person waited on answered wakes it not at all; input the board's owner supplies for another wakes
//! it naming both; and a start
//! refused on a paused board leaves the board's tasks unstarted until it reads unpaused, within a retry, its queue entry
//! unchanged; an attempt started while the colony's settings or the ant's own key say trails optional is exempt,
//! closed done with neither a trail run nor a reason; and a new thread starts in the channel its board names, the ant
//! joined by the channel manager and its top-level post stored before the wake, or, the channel missing, is an
//! ordinary one, the wake and the task's log saying why; an ant whose own harness is held, signed out, limited or
//! failing, starts attempts when a fallback is up that takes them, one enforcing the trail gate any, one not only an
//! attempt needing no trail, and none otherwise, the tasks needing a trail behind it passed over without using up the steps
//! of a take-up; a start names the policy's sequence of its entry, and a stale entry of a task the board's focus holds
//! is passed over, the keeper deleting it; a start whose answer is lost or late, or never comes until the request
//! expired unstored, starts one attempt and wakes the ant once; an assignment the queue's watch never tells of starts
//! its attempt within a retry, and one made while the hub's JetStream is out of a leaf's reach starts once it is back.
//! A start the keeper stores once the daemon's stop began wakes no ant on that daemon and ends interrupted, not lost.

use ants_proto::{
    Assignee, AttemptTrails, DueReason, Envelope, MilestoneOp, Requester, Resolution, TaskChange, TaskDue, TaskId,
    TaskOp, TaskOutcome, TaskRequest, TrailExemption, TrailRule, WaitKind, WaitOutcome, WaitSpec,
};
use ants_test_support::{NatsServer, colony_entry, user as p};

use super::super::Fallbacks;
use super::*;
use crate::bus;
use crate::pool::SessionStore;
use crate::tasks::attempts::lost::{Before, StopNote, StopNotes};
use crate::tasks::attempts::tests::{Sent, quiet};
use crate::tasks::keeper::Asker;
use crate::tasks::keeper::tests::{Fault, add_board, applied, bus_with_board, create, create_on, human};
use ants_client::tasks::TaskHistory;

/// How often the dispatchers of the tests read the queue again at least: short, so that what they do on a retry, and
/// what they leave undone within a [`quiet`] moment, takes many of them.
const RETRY: Duration = Duration::from_millis(20);

/// One ant's daemon: its connection, its keeper of its own, its dispatcher's settings, its wakes and what they sent.
struct Daemon {
    ant: UserId,
    client: async_nats::Client,
    js: jetstream::Context,
    stores: Stores,
    keeping: Keeping,
    settings: Settings,
    trails: crate::colony::settings::TrailSwitches,
    wakes: OwnWakes,
    sent: Sent,
    /// What holds its harness, and the fallbacks answering meanwhile, as the dispatcher reads it.
    hold: std::cell::Cell<Hold>,
    /// The attempts its dispatcher starts, which its stop waits for and names.
    starts: crate::tasks::attempts::lost::Starts,
}

impl Daemon {
    /// The daemon of `ant` over `server`, with `capabilities`, keeping the log itself.
    async fn of(server: &NatsServer, ant: &str, capabilities: &[&str]) -> Self {
        Self::through(&server.url, None, ant, capabilities).await
    }

    /// The daemon of `ant` on the server at `url`, reaching JetStream in `domain`.
    async fn through(url: &str, domain: Option<&ants_proto::JsDomain>, ant: &str, capabilities: &[&str]) -> Self {
        let (client, js) = bus::connect(url, None, domain, &p(ant), "test").await.unwrap();
        let sent = Sent::default();
        let marks = bus::ensure_attempts(&js, domain, &p(ant)).await.unwrap();
        let wakes = OwnWakes::of(&p(ant), &js, sent.outbox(), SessionStore::memory(), marks);
        let capabilities = capabilities.iter().map(|c| (*c).to_owned()).collect();
        let stores = Stores::served(&js, domain, &p(ant)).await.expect("a bus keeping the task queue");
        let keeping = Keeping::local(client.clone(), js.clone(), domain.cloned());
        let settings = Settings { capabilities, ..Settings::default() };
        let trails = crate::colony::settings::TrailSwitches::default();
        Self {
            ant: p(ant),
            client,
            js,
            stores,
            keeping,
            settings,
            trails,
            wakes,
            sent,
            hold: std::cell::Cell::default(),
            starts: crate::tasks::attempts::lost::Starts::default(),
        }
    }

    /// Run its dispatcher, paused or not as `pause` says, while `body` runs.
    fn running<'a, T>(
        &'a self,
        pause: &crate::pause::Pause,
        body: impl Future<Output = T> + 'a,
    ) -> std::pin::Pin<Box<dyn Future<Output = T> + 'a>> {
        let pause = pause.clone();
        Box::pin(async move { self.run_while(pause, body).await })
    }

    async fn run_while<T>(&self, pause: crate::pause::Pause, body: impl Future<Output = T>) -> T {
        let dispatcher = self.dispatcher(pause);
        tokio::select! {
            () = dispatcher.run(|| self.hold.get()) => unreachable!("the dispatcher runs until dropped"),
            out = body => out,
        }
    }

    fn dispatcher(&self, pause: crate::pause::Pause) -> Dispatcher<'_> {
        Dispatcher {
            ant: &self.ant,
            js: &self.js,
            reading: crate::stream::reading::Reading::daemon(false),
            stores: self.stores.clone(),
            keeping: self.keeping.clone(),
            machine: "m1".parse().unwrap(),
            settings: self.settings.clone(),
            pause,
            wakes: self.wakes.clone(),
            trails: self.trails.clone(),
            ledger: None,
            retry: RETRY,
            entries: None,
            channels: crate::chanadm::nats_admin(self.client.clone(), self.js.clone()),
            starts: self.starts.clone(),
        }
    }

    fn attempts<'a>(&'a self, before: &'a Before, pool: &'a crate::pool::Pool) -> crate::tasks::attempts::Attempts<'a> {
        crate::tasks::attempts::Attempts {
            ant: &self.ant,
            stores: self.stores.clone(),
            keeping: self.keeping.clone(),
            machine: "m1".parse().unwrap(),
            wakes: self.wakes.clone(),
            pool,
            events: crate::tasks::attempts::Events::default(),
            command_wait: Duration::from_secs(60),
            before,
        }
    }

    fn sent(&self) -> Vec<Envelope> {
        self.sent.all()
    }

    /// Wait for its wakes to have sent `n` envelopes.
    async fn until_sent(&self, n: usize) -> Vec<Envelope> {
        self.sent.until(n).await
    }
}

/// Ask `asker` to make `ask`: the task it changed.
async fn make(asker: &Asker, ask: TaskRequest) -> TaskId {
    applied(asker.ask(&ask).await.unwrap()).0
}

fn assigned_to(ant: &str, title: &str) -> TaskRequest {
    create(&human(), title, |d| d.assignee = Some(Assignee::Ant { ant: p(ant) }))
}

async fn fire_time_wait(keeper: &Asker, ant: &Daemon, task: &TaskId) -> String {
    fire_wait(keeper, ant, task, WaitKind::Time).await
}

async fn fire_wait(keeper: &Asker, ant: &Daemon, task: &TaskId, kind: WaitKind) -> String {
    let fence = ant.stores.last(task).await.unwrap().unwrap().live_attempt().unwrap().fence;
    let change = |change| {
        let mut request =
            TaskRequest::new(&Requester::Ant(ant.ant.clone()), TaskOp::Change { task: task.clone(), change });
        request.fence = Some(fence);
        request
    };
    let deadline = chrono::Utc::now() + chrono::TimeDelta::minutes(1);
    let on = (kind == WaitKind::Command).then(|| "scripts/check.sh".to_owned());
    let wait = WaitSpec { kind, on, deadline, review_target: None };
    make(keeper, change(TaskChange::WaitSet { wait })).await;
    make(keeper, change(TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None })).await;
    let record = ant.stores.last(task).await.unwrap().unwrap();
    waits::wake_id(task, fence, record.wait.as_ref().unwrap())
}

fn recording_outbox(js: &jetstream::Context, sent: &Sent) -> crate::mcp::Outbox {
    let publish = crate::mcp::jetstream_outbox(js.clone());
    let capture = sent.outbox();
    Arc::new(move |envelope: Envelope| {
        let (publish, capture) = (publish.clone(), capture.clone());
        Box::pin(async move {
            publish(envelope.clone()).await?;
            capture(envelope).await
        })
    })
}

fn running() -> crate::pause::Pause {
    crate::pause::Pause::new(false)
}

#[tokio::test]
async fn an_assignment_to_an_idle_ant_starts_its_attempt_and_wakes_it() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    let task = dev_b
        .running(&running(), async {
            quiet().await;
            assert!(!dev_b.keeping.is_open(), "nothing due, no keeper of its own opened");
            let task = make(&keeper, assigned_to("dev-b", "Port the slider")).await;
            dev_b.until_sent(1).await;
            quiet().await;
            task
        })
        .await;

    assert!(dev_b.keeping.is_open(), "opened by the first start");
    let sent = dev_b.sent();
    assert_eq!(sent.len(), 1, "one wake: {sent:?}");
    let wake = &sent[0];
    assert_eq!((&wake.from, &wake.to, wake.wake_provider()), (&p("dev-b"), &p("dev-b"), Some("ants")));
    assert!(wake.text.contains(task.as_str()) && wake.text.contains("Port the slider"), "{}", wake.text);
    assert!(wake.text.contains(crate::tasks::note::TURN_END_RULE));
    assert_eq!(wake.turn_budget, ants_proto::DEFAULT_TURN_BUDGET, "a fresh turn budget");
    let history = stores.task(&task).await.unwrap().unwrap();
    let attempt = history.task.live_attempt().expect("a live attempt");
    assert_eq!((&attempt.ant, &attempt.thread), (&p("dev-b"), &wake.thread_id), "the wake is on the attempt's thread");
    assert_eq!(history.task.attempts, 1);
    let held: Vec<_> = stores.due(&p("dev-b")).await.unwrap().into_iter().map(|d| d.reason).collect();
    assert_eq!(held, vec![DueReason::Running]);
}

#[tokio::test]
async fn dispatch_disabled_leaves_an_assigned_ready_review_unstarted_without_a_wake() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let mut dev_b = Daemon::of(&server, "dev-b", &[]).await;
    dev_b.settings.on = false;
    let review = create(&human(), "Review the slider", |d| {
        d.assignee = Some(Assignee::Ant { ant: p("dev-b") });
        d.kind = ants_proto::TaskKind::Review;
    });
    let task = dev_b
        .running(&running(), async {
            quiet().await;
            let task = make(&keeper, review).await;
            quiet().await;
            task
        })
        .await;
    assert!(dev_b.sent().is_empty(), "disabled dispatch sends no task wake");
    let record = stores.task(&task).await.unwrap().unwrap();
    assert!(record.task.live_attempt().is_none());
    assert_eq!(stores.due(&p("dev-b")).await.unwrap()[0].reason, DueReason::Ready);
}

#[tokio::test]
async fn a_shared_daily_cap_holds_new_work_but_an_existing_fired_wait_wakes() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;
    let kv = bus::ensure_sessions(&js, None, &dev_b.ant)
        .await
        .unwrap()
        .whole_bucket(ants_proto::SESSIONS_BUCKET)
        .await
        .unwrap();
    let member = p("dev-a");
    let members = crate::limits::caps::Members::new(vec![dev_b.ant.clone(), member.clone()]);
    let pool = crate::limits::caps::Pool {
        template: "worker".to_owned(),
        daily_tokens: Some(1),
        daily_cost: None,
        members: members.clone(),
    };
    let ledger = crate::limits::caps::Ledger::kv(kv.clone(), dev_b.ant.clone(), crate::limits::caps::Caps::default())
        .with_pool(Some(pool));
    let other = crate::limits::caps::Ledger::kv(kv, member.clone(), crate::limits::caps::Caps::default());
    other.record(&ThreadId::generate(), &crate::harness::Spend::Tokens(1)).await.unwrap();
    assert!(ledger.daily_reached().await.unwrap().is_some());
    let mut dispatcher = dev_b.dispatcher(running());
    dispatcher.ledger = Some(&ledger);
    let task = make(&keeper, assigned_to("dev-b", "held by cap")).await;
    dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Gating });
    tokio::select! {
        () = dispatcher.run(|| dev_b.hold.get()) => unreachable!(),
        () = async {
            quiet().await;
            assert!(dev_b.sent().is_empty());
            assert!(dev_b.stores.last(&task).await.unwrap().unwrap().live_attempt().is_none());
            assert_eq!(dev_b.hold.get().for_attempt(AttemptTrails::Required), None);
            members.replace(&crate::limits::caps::Members::new(vec![dev_b.ant.clone()]));
            dev_b.until_sent(1).await;
            members.replace(&crate::limits::caps::Members::new(vec![dev_b.ant.clone(), member]));
            let wake = fire_time_wait(&keeper, &dev_b, &task).await;
            // The wake can still be published for an already-live attempt, while a new task stays unclaimed.
            dev_b.until_sent(2).await;
            assert_eq!(dev_b.sent()[1].wake_id(), Some(wake.as_str()));
            let next = make(&keeper, assigned_to("dev-b", "also held")).await;
            quiet().await;
            assert!(dev_b.stores.last(&next).await.unwrap().unwrap().live_attempt().is_none());
        } => {}
    }
}

#[tokio::test]
async fn a_capped_limited_ant_keeps_the_fallbacks_trail_gate_for_existing_wakes() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;
    let ledger = crate::limits::caps::Ledger::memory(
        dev_b.ant.clone(),
        crate::limits::caps::Caps { daily_tokens: Some(1), ..crate::limits::caps::Caps::default() },
    );
    let mut dispatcher = dev_b.dispatcher(running());
    dispatcher.ledger = Some(&ledger);
    let task = make(&keeper, assigned_to("dev-b", "already live")).await;
    dev_b
        .running(&running(), async {
            dev_b.until_sent(1).await;
        })
        .await;
    let wake = fire_time_wait(&keeper, &dev_b, &task).await;
    ledger.record(&ThreadId::generate(), &crate::harness::Spend::Tokens(1)).await.unwrap();
    dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Plain });
    tokio::select! {
        () = dispatcher.run(|| dev_b.hold.get()) => unreachable!(),
        () = async {
            quiet().await;
            assert_eq!(dev_b.sent().len(), 1);
            assert!(dev_b.sent().iter().all(|sent| sent.wake_id() != Some(wake.as_str())));
            dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Gating });
            dev_b.until_sent(2).await;
            assert_eq!(dev_b.sent()[1].wake_id(), Some(wake.as_str()));
        } => {}
    }
}

/// Assign a task to dev-b, whose first asks of its keeper go as `faults` say, `meanwhile` running beside its
/// dispatcher with the requests no keeper answered: once dev-b was woken once and a quiet moment passed, the task's
/// history and the requests of its `attempt_started` records.
async fn started_through(
    server: &NatsServer,
    faults: impl FnOnce(&Arc<std::sync::Mutex<Vec<TaskRequest>>>) -> Vec<Fault>,
    meanwhile: impl AsyncFnOnce(&Asker, &Arc<std::sync::Mutex<Vec<TaskRequest>>>),
) -> (TaskHistory, Vec<uuid::Uuid>) {
    let (client, js) = bus_with_board(server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(server, "dev-b", &[]).await;
    let unanswered = Arc::default();
    dev_b.keeping.fail_next(faults(&unanswered));

    let task = dev_b
        .running(&running(), async {
            let task = make(&keeper, assigned_to("dev-b", "Port the slider")).await;
            meanwhile(&keeper, &unanswered).await;
            dev_b.until_sent(1).await;
            quiet().await;
            task
        })
        .await;

    let history = stores.task(&task).await.unwrap().unwrap();
    let starts = history
        .events
        .iter()
        .filter(|(_, e)| matches!(e.change, TaskChange::AttemptStarted { .. }))
        .map(|(_, e)| e.request.unwrap())
        .collect();
    let sent = dev_b.sent();
    assert_eq!(sent.len(), 1, "one wake: {sent:?}");
    let attempt = history.task.live_attempt().expect("a live attempt");
    assert_eq!(attempt.thread, sent[0].thread_id, "the wake is on the attempt's thread");
    assert_eq!(history.task.attempts, 1, "one attempt");
    (history, starts)
}

#[tokio::test]
async fn a_start_stored_with_its_answer_lost_wakes_the_ant_once() {
    let Some(server) = NatsServer::start() else { return };
    let (_, starts) = Box::pin(started_through(&server, |_| vec![Fault::Lost], async |_, _| {})).await;
    assert_eq!(starts.len(), 1, "stored once");
}

#[tokio::test]
async fn a_start_answered_late_is_stored_once_and_wakes_the_ant_once() {
    let Some(server) = NatsServer::start() else { return };
    let late = async |keeper: &Asker, unanswered: &Arc<std::sync::Mutex<Vec<TaskRequest>>>| {
        let request = loop {
            if let Some(request) = unanswered.lock().unwrap().first().cloned() {
                break request;
            }
            tokio::time::sleep(RETRY).await;
        };
        // The keeper stores the start after dev-b stopped waiting for its answer, or has it again from dev-b first.
        applied(keeper.ask(&request).await.unwrap());
    };
    let faults = |held: &Arc<_>| vec![Fault::Unanswered(Arc::clone(held))];
    let (history, starts) = Box::pin(started_through(&server, faults, late)).await;
    assert_eq!(starts.len(), 1, "stored once");
    let (fence, event) = history.events.iter().find(|(_, e)| e.request == Some(starts[0])).unwrap();
    assert_eq!(history.task.live_attempt().unwrap().fence, *fence, "{event:?}");
}

#[tokio::test]
async fn a_start_unanswered_until_it_expired_unstored_starts_afresh_once() {
    let Some(server) = NatsServer::start() else { return };
    let held = std::cell::RefCell::new(None);
    let faults = |unanswered: &Arc<_>| {
        *held.borrow_mut() = Some(Arc::clone(unanswered));
        vec![Fault::Unanswered(Arc::clone(unanswered)), Fault::Expired]
    };
    let (_, starts) = Box::pin(started_through(&server, faults, async |_, _| {})).await;
    let asked = held.into_inner().unwrap().lock().unwrap().clone();
    assert_eq!(asked.len(), 1, "the first start went unanswered");
    assert_eq!(starts.len(), 1, "one start stored");
    assert_ne!(starts[0], asked[0].id, "a fresh request, the expired one never stored");
}

#[tokio::test]
async fn a_start_left_unanswered_as_the_daemon_stops_wakes_no_ant_there_however_the_keeper_stores_it() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;
    let unanswered = Arc::default();
    dev_b.keeping.fail_next(vec![Fault::Unanswered(Arc::clone(&unanswered))]);
    let dispatcher = dev_b.dispatcher(running());
    let mut memory = Memory::default();
    let task = make(&keeper, assigned_to("dev-b", "Port the slider")).await;
    dispatcher.take_up(&[], &Hold::default, &mut memory).await.unwrap();
    let request = unanswered.lock().unwrap().first().cloned().expect("one start left unanswered");
    assert_eq!(memory.pending.len(), 1, "the start is pending before the stop");
    let notes = bus::ensure_attempts(&js, None, &p("dev-b")).await.unwrap();
    let key = ants_proto::stop_note_key(&p("dev-b"));
    let mut ours = colony_entry("dev-b", "m1");
    ours.instance = "run-1".to_owned();
    let stops = StopNotes::read(notes.clone(), &ours).await;
    let before = Before { stops, starts: dev_b.starts.clone(), ..Before::none("run-1") };
    let (launch, _, _) = crate::pool::fake::launch();
    let pool = crate::pool::Pool::new(launch, SessionStore::memory(), 1, Duration::from_secs(60));
    let fences =
        tokio::time::timeout(Duration::from_secs(10), dev_b.attempts(&before, &pool).stop_cuts()).await.unwrap();
    assert!(fences.is_empty(), "the queue had no attempt when the stop read it");
    before.stopping(fences).await;
    let note: StopNote = serde_json::from_slice(&notes.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!(note.pending.len(), 1);
    assert_eq!((note.pending[0].task.clone(), note.pending[0].request), (task.clone(), request.id));
    assert!(dev_b.starts.stopping());
    dispatcher.take_up(&[], &Hold::default, &mut memory).await.unwrap();
    assert!(dev_b.sent().is_empty(), "no wake on the stopping daemon: {:?}", dev_b.sent());
    assert_eq!(memory.pending.len(), 1, "the stop leaves the start pending");

    ours.instance = "run-2".to_owned();
    let stops = StopNotes::read(notes.clone(), &ours).await;
    let next = Before { stops, ..Before::none("run-2") };
    dev_b.attempts(&next, &pool).settle_held().await;
    assert!(notes.get(&key).await.unwrap().is_some(), "the pending start keeps the note even before it is stored");

    // The keeper stores it after the stop's queue read and after the next daemon started. No wake on the stopping
    // daemon; the next daemon must find it in the task log and end it interrupted, not lost.
    applied(keeper.ask(&request).await.unwrap());
    dispatcher.take_up(&[], &Hold::default, &mut memory).await.unwrap();
    assert!(dev_b.sent().is_empty(), "no wake on the stopping daemon: {:?}", dev_b.sent());
    assert!(memory.pending.is_empty(), "the task log settled the stopping daemon's pending start");
    let (_, events) = tokio::sync::mpsc::unbounded_channel();
    let next_attempts = dev_b.attempts(&next, &pool);
    tokio::select! {
        () = next_attempts.run(events) => unreachable!(),
        () = async {
            tokio::time::timeout(crate::tasks::attempts::tests::BOUND, async {
                loop {
                    let history = stores.task(&task).await.unwrap().unwrap();
                    if history.task.attempt.as_ref().unwrap().ended.is_some()
                        && notes.get(&key).await.unwrap().is_none()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }).await.unwrap();
        } => {}
    }
    let history = stores.task(&task).await.unwrap().unwrap();
    assert_eq!(history.task.attempts, 1, "stored once, by the keeper");
    assert_eq!(history.task.attempt.unwrap().ended.unwrap().end, ants_proto::AttemptEnd::Interrupted);
    assert_eq!(history.task.misses, 0);
    assert!(notes.get(&key).await.unwrap().is_none());
}

#[tokio::test]
async fn two_daemons_pulling_one_pool_task_start_one_attempt() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let teams = crate::teams::open(&js, None).await.unwrap();
    let (mut directory, last) = crate::teams::read_checked(&teams).await.unwrap();
    directory.add(&p("backend"), &p("dev-c")).unwrap();
    assert!(crate::teams::write(&teams, &directory, last).await.unwrap());
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &["rust"]).await;
    let dev_c = Daemon::of(&server, "dev-c", &["Rust"]).await;

    let pulled = async {
        // Both dispatchers are following their queues when the task comes.
        quiet().await;
        let task = make(&keeper, create(&human(), "Pool work", |d| d.area = Some("rust".to_owned()))).await;
        tokio::select! {
            _ = dev_b.until_sent(1) => {}
            _ = dev_c.until_sent(1) => {}
        }
        // The other, if it started one too, has done so within a quiet moment.
        quiet().await;
        task
    };
    let task = dev_b.running(&running(), dev_c.running(&running(), pulled)).await;

    let (b, c) = (dev_b.sent().len(), dev_c.sent().len());
    assert_eq!(b + c, 1, "one ant woken: dev-b {b}, dev-c {c}");
    let history = stores.task(&task).await.unwrap().unwrap();
    assert_eq!(history.task.attempts, 1, "one attempt");
    let winner = if b == 1 { "dev-b" } else { "dev-c" };
    assert_eq!(history.task.live_attempt().unwrap().ant, p(winner));
}

#[tokio::test]
async fn an_ant_with_nothing_due_or_paused_is_sent_nothing() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &["rust"]).await;

    let mine = dev_b
        .running(&crate::pause::Pause::new(true), async {
            // Another ant's task, and pool tasks of an area dev-b lacks or of none: nothing for dev-b.
            make(&keeper, assigned_to("dev-a", "Not mine")).await;
            make(&keeper, create(&human(), "Go work", |d| d.area = Some("go".to_owned()))).await;
            make(&keeper, create(&human(), "No area", |_| {})).await;
            quiet().await;
            assert!(dev_b.sent().is_empty(), "nothing due, nothing sent: {:?}", dev_b.sent());
            // Its own task, while paused: nothing either.
            let mine = make(&keeper, assigned_to("dev-b", "Mine")).await;
            quiet().await;
            mine
        })
        .await;
    assert!(dev_b.sent().is_empty(), "nothing sent while paused: {:?}", dev_b.sent());
    assert_eq!(stores.task(&mine).await.unwrap().unwrap().task.attempts, 0);

    // Resumed, it starts its own task, and only that.
    let sent = dev_b.running(&running(), dev_b.until_sent(1)).await;
    assert!(sent[0].text.contains(mine.as_str()), "{}", sent[0].text);
}

#[tokio::test]
async fn a_fired_wait_wakes_the_ant_again_on_its_thread_once() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    dev_b
        .running(&running(), async {
            let task = make(&keeper, assigned_to("dev-b", "Await CI")).await;
            let started = dev_b.until_sent(1).await;
            let fence = stores.task(&task).await.unwrap().unwrap().task.live_attempt().unwrap().fence;
            let change = |change: TaskChange| {
                let mut ask =
                    TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change });
                ask.fence = Some(fence);
                ask
            };
            let deadline = chrono::Utc::now() + chrono::TimeDelta::hours(1);
            let wait = WaitSpec { review_target: None, kind: WaitKind::CiRun, on: Some("ci-7".to_owned()), deadline };
            make(&keeper, change(TaskChange::WaitSet { wait })).await;
            quiet().await;
            assert_eq!(dev_b.sent().len(), 1, "parked, nothing to wake");
            make(
                &keeper,
                change(TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None }),
            )
            .await;
            let sent = dev_b.until_sent(2).await;
            assert_eq!(sent[1].thread_id, started[0].thread_id, "on the attempt's thread");
            assert!(sent[1].text.contains("ci run ci-7") && sent[1].text.contains("it happened"), "{}", sent[1].text);
            assert!(sent[1].text.contains("Await CI") && sent[1].text.contains(crate::tasks::note::TURN_END_RULE));
            quiet().await;
            assert_eq!(dev_b.sent().len(), 2, "woken once for the firing");
            // A wait on a person that the person answered: the answer is the ant's prompt, so no wake follows.
            let wait = WaitSpec { review_target: None, kind: WaitKind::Person, on: Some("human".to_owned()), deadline };
            make(&keeper, change(TaskChange::WaitSet { wait })).await;
            make(
                &keeper,
                change(TaskChange::WaitFired { outcome: WaitOutcome::Answered, output: None, answered_by: None }),
            )
            .await;
            quiet().await;
            assert_eq!(dev_b.sent().len(), 2, "no wake for an answer: {:?}", dev_b.sent());
        })
        .await;
}

/// The 0.14.0 rehearsal's loop (ants-pt2): a wait that cannot fire wakes the ant once, and a turn declaring nothing
/// after it wakes nothing more, however often the queue is read again; only the wait armed again, a new firing, wakes
/// again, which is why the keeper refuses arming again a wait on another origin than the forge's.
#[tokio::test]
async fn a_wait_that_cannot_fire_wakes_once_and_a_turn_declaring_nothing_wakes_nothing_more() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    dev_b
        .running(&running(), async {
            let task = make(&keeper, assigned_to("dev-b", "Await a pull request")).await;
            dev_b.until_sent(1).await;
            let fence = stores.task(&task).await.unwrap().unwrap().task.live_attempt().unwrap().fence;
            let change = |change: TaskChange| {
                let mut ask =
                    TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change });
                ask.fence = Some(fence);
                ask
            };
            let deadline = chrono::Utc::now() + chrono::TimeDelta::hours(1);
            let on = Some("https://forge.elsewhere.example/acme/app#1".to_owned());
            let cannot = || TaskChange::WaitFired {
                outcome: WaitOutcome::CannotFire,
                output: Some("elsewhere".into()),
                answered_by: None,
            };
            make(
                &keeper,
                change(TaskChange::WaitSet {
                    wait: WaitSpec { review_target: None, kind: WaitKind::PullRequest, on: on.clone(), deadline },
                }),
            )
            .await;
            make(&keeper, change(cannot())).await;
            let sent = dev_b.until_sent(2).await;
            assert!(sent[1].text.contains("it can no longer happen"), "{}", sent[1].text);
            // The turn declares nothing: the task stays with its wait fired, and the queue read again wakes nothing.
            for _ in 0..3 {
                quiet().await;
            }
            assert_eq!(dev_b.sent().len(), 2, "woken once for the firing: {:?}", dev_b.sent());
            // Armed again and fired again is another firing: one more wake, and only one.
            make(
                &keeper,
                change(TaskChange::WaitSet {
                    wait: WaitSpec { review_target: None, kind: WaitKind::PullRequest, on, deadline },
                }),
            )
            .await;
            make(&keeper, change(cannot())).await;
            let sent = dev_b.until_sent(3).await;
            assert!(
                sent[1].wake.is_some() && sent[1].wake != sent[2].wake,
                "a wake per firing: {:?}",
                (&sent[1].wake, &sent[2].wake)
            );
            quiet().await;
            assert_eq!(dev_b.sent().len(), 3, "woken once for the second firing: {:?}", dev_b.sent());
        })
        .await;
}

#[tokio::test]
async fn a_fired_wait_is_reconciled_once_across_dispatchers_and_keeps_its_started_receipt() {
    use crate::tasks::wake_progress::Stage;

    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let ant = Daemon::of(&server, "dev-b", &[]).await;
    let task = make(&keeper, assigned_to("dev-b", "Await CI")).await;
    ant.running(&running(), ant.until_sent(1)).await;
    let fence = ant.stores.last(&task).await.unwrap().unwrap().live_attempt().unwrap().fence;
    let change = |change| {
        let mut request =
            TaskRequest::new(&Requester::Ant(ant.ant.clone()), TaskOp::Change { task: task.clone(), change });
        request.fence = Some(fence);
        request
    };
    let wait = WaitSpec {
        review_target: None,
        kind: WaitKind::Time,
        on: None,
        deadline: chrono::Utc::now() + chrono::TimeDelta::minutes(1),
    };
    make(&keeper, change(TaskChange::WaitSet { wait })).await;
    let fire = || change(TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None });
    make(&keeper, fire()).await;
    let sent = ant.running(&running(), ant.until_sent(2)).await;
    let id = sent[1].wake_id().unwrap();
    bus::ensure_stream(&js).await.unwrap();
    bus::publish(&js, &sent[1]).await.unwrap();
    let progress = ant.wakes.progress();
    let now = chrono::Utc::now();
    let old = now - chrono::TimeDelta::minutes(6);
    progress.record(id, Stage::Queued, old).await.unwrap();

    let due = ant.stores.due(&ant.ant).await.unwrap();
    let workload = crate::colony::Workload::default();
    let dispatcher = ant.dispatcher(running());
    dispatcher.observe_wakes(&due, Hold { held: Some(Held::Paused), ..Hold::default() }, &workload).await.unwrap();
    assert_eq!(ant.sent().len(), 2);
    assert_eq!(progress.get(id).await.unwrap().unwrap().reconcile_attempts, 0);
    crate::tasks::keeper::tests::guards::set_paused(&ant.stores, true).await;
    dispatcher.observe_wakes(&due, Hold::default(), &workload).await.unwrap();
    assert_eq!(progress.get(id).await.unwrap().unwrap().reconcile_attempts, 1);
    crate::tasks::keeper::tests::guards::set_paused(&ant.stores, false).await;
    dispatcher.observe_wakes(&due, Hold::default(), &workload).await.unwrap();
    assert_eq!(ant.sent().len(), 2, "the accepted publish is left alone even without delivery evidence");

    let mut resumed = ant.dispatcher(running());
    resumed.observe_wakes(&due, Hold::default(), &workload).await.unwrap();
    assert_eq!(ant.sent().len(), 2, "the replacement dispatcher uses the durable reconciliation receipt");
    let view = || {
        let mut entry = ants_test_support::colony_entry("dev-b", "m1");
        workload.stamp(&mut entry);
        entry.wake_telemetry.unwrap().wakes
    };
    resumed.retry = Duration::from_hours(1);
    resumed.entries = Some(tokio::sync::watch::channel(due.clone()).0);
    let observe_start = async {
        quiet().await;
        progress.record(id, Stage::Delivered, now).await.unwrap();
        progress.record(id, Stage::Admitted, now).await.unwrap();
        progress.record(id, Stage::Started, now).await.unwrap();
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            Duration::from_secs(5),
            "fresh start receipt without a task update or dispatcher timer",
            async || view().first().is_some_and(|wake| wake.started_at == Some(now)),
        )
        .await;
    };
    tokio::select! {
        () = resumed.monitor_wakes(&Hold::default, &workload) => unreachable!("the monitor runs until dropped"),
        () = observe_start => {}
    }
    assert_eq!(view()[0].reconcile_attempts, 1);

    let wait =
        WaitSpec { review_target: None, kind: WaitKind::Time, on: None, deadline: now + chrono::TimeDelta::minutes(1) };
    make(&keeper, change(TaskChange::WaitSet { wait })).await;
    let replaced = ant.stores.due(&ant.ant).await.unwrap();
    resumed.observe_wakes(&replaced, Hold::default(), &workload).await.unwrap();
    assert!(view().is_empty(), "the receipt ceases to be current when a new wait is armed");
    assert!(progress.get(id).await.unwrap().is_none(), "the obsolete record is removed by exact key");
    assert_eq!(ant.sent().len(), 2);
}

#[tokio::test]
async fn overdue_time_and_command_waits_recover_in_order_across_a_disconnect_and_board_pause() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    add_board(&js, "zz").await;
    let mut stream = bus::ensure_stream(&js).await.unwrap();
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let mut ant = Daemon::of(&server, "dev-b", &[]).await;
    ant.settings.max_building = 2;
    let paused = make(&keeper, assigned_to("dev-b", "Wait on the first board")).await;
    let first_start = ant.running(&running(), ant.until_sent(1)).await;
    let task = make(
        &keeper,
        create_on("zz", &human(), "Wait on the second board", |d| {
            d.assignee = Some(Assignee::Ant { ant: ant.ant.clone() });
        }),
    )
    .await;
    let starts = ant.running(&running(), ant.until_sent(2)).await;
    let paused_id = fire_time_wait(&keeper, &ant, &paused).await;
    let id = fire_wait(&keeper, &ant, &task, WaitKind::Command).await;
    crate::tasks::keeper::tests::guards::set_paused(&ant.stores, true).await;
    let marks = bus::ensure_attempts(&js, None, &ant.ant).await.unwrap();
    let capture = Sent::default();
    let captured = capture.outbox();
    let interrupted: crate::mcp::Outbox = Arc::new(move |envelope| {
        let future = captured(envelope);
        Box::pin(async move {
            future.await?;
            anyhow::bail!("publish interrupted before reaching the stream")
        })
    });
    let first = OwnWakes::of(&ant.ant, &js, interrupted, SessionStore::memory(), marks.clone());
    assert!(first.wake(&paused_id, first_start[0].thread_id.clone(), "paused").await.is_err());
    assert!(first.wake(&id, starts[1].thread_id.clone(), "fired").await.is_err());
    let original: Vec<_> = capture.all().into_iter().map(|envelope| envelope.id).collect();
    marks.delete(ants_proto::wake_record_key(&ant.ant, &id)).await.unwrap();
    let stored = stream.info().await.unwrap().state.messages;

    let unavailable = NatsServer::start().expect("a second isolated server");
    let (_, unknown) = bus::connect(&unavailable.url, None, None, &ant.ant, "unavailable hub").await.unwrap();
    let mut due = ant.stores.due(&ant.ant).await.unwrap();
    assert_eq!(due.iter().map(|entry| &entry.task).collect::<Vec<_>>(), [&paused, &task]);
    // A known interruption is immediately eligible. The second wait still exercises discovery after a long hold.
    due[0].since = chrono::Utc::now();
    due[1].since -= chrono::TimeDelta::hours(13);
    let workload = crate::colony::Workload::default();
    let mut disconnected = ant.dispatcher(running());
    disconnected.js = &unknown;
    disconnected.wakes = first;
    disconnected.observe_wakes(&due, Hold::default(), &workload).await.unwrap();
    assert_eq!(capture.all().len(), 2, "the inconclusive probe sent nothing");
    for id in [&paused_id, &id] {
        assert_eq!(disconnected.wakes.progress().get(id).await.unwrap().unwrap().reconcile_attempts, 0);
    }

    let recovered = Sent::default();
    let mut resumed = ant.dispatcher(running());
    resumed.wakes = OwnWakes::of(&ant.ant, &js, recording_outbox(&js, &recovered), SessionStore::memory(), marks);
    resumed.observe_wakes(&due, Hold::default(), &workload).await.unwrap();
    resumed.observe_wakes(&due, Hold::default(), &workload).await.unwrap();
    resumed.observe_wakes(&due, Hold::default(), &workload).await.unwrap();
    let sent: Vec<_> = recovered.all().into_iter().map(|envelope| envelope.id).collect();
    assert_eq!(sent, original, "both live waits resume once in order, including the paused board");
    assert_eq!(stream.info().await.unwrap().state.messages, stored + 2);
    assert_eq!(resumed.wakes.progress().get(&id).await.unwrap().unwrap().reconcile_attempts, 1);
    assert_eq!(resumed.wakes.progress().get(&paused_id).await.unwrap().unwrap().reconcile_attempts, 1);
}

#[tokio::test]
async fn dispatch_after_a_kill_during_publish_reaches_the_next_wait_and_ready_work() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let mut stream = bus::ensure_stream(&js).await.unwrap();
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let mut ant = Daemon::of(&server, "dev-b", &[]).await;
    ant.settings.max_harnesses = 3;
    ant.settings.max_building = 2;
    let first = make(&keeper, assigned_to("dev-b", "First wait")).await;
    ant.running(&running(), ant.until_sent(1)).await;
    let second = make(&keeper, assigned_to("dev-b", "Second wait")).await;
    let starts = ant.running(&running(), ant.until_sent(2)).await;
    let id = fire_time_wait(&keeper, &ant, &first).await;
    let follower = fire_time_wait(&keeper, &ant, &second).await;
    let ready = make(&keeper, assigned_to("dev-b", "Ready work")).await;

    // Cancel after the mark is persisted, while the outbox still has the envelope.
    let blocked = Sent::default();
    let capture = blocked.outbox();
    let interrupted: crate::mcp::Outbox = Arc::new(move |envelope| {
        let future = capture(envelope);
        Box::pin(async move {
            future.await?;
            std::future::pending().await
        })
    });
    let marks = bus::ensure_attempts(&js, None, &ant.ant).await.unwrap();
    let before = OwnWakes::of(&ant.ant, &js, interrupted, SessionStore::memory(), marks.clone());
    let original = tokio::select! {
        _ = before.wake(&id, starts[0].thread_id.clone(), "fired") => unreachable!("outbox blocked"),
        seen = blocked.until(1) => seen[0].id,
    };
    let (record, publish_interrupted) = before.progress().for_recovery(&id).await.unwrap().unwrap();
    assert!(!publish_interrupted && record.queued_at.is_none() && record.reconcile_attempts == 0);
    drop(before);

    let recovered = Sent::default();
    let mut after = ant.dispatcher(running());
    after.retry = super::RETRY;
    after.wakes = OwnWakes::of(&ant.ant, &js, recording_outbox(&js, &recovered), SessionStore::memory(), marks);
    after.entries = Some(tokio::sync::watch::channel(Vec::new()).0);
    let workload = crate::colony::Workload::default();
    let initial_messages = stream.info().await.unwrap().state.messages;
    let check = async {
        recovered.until(3).await;
        quiet().await;
        let [first, second, third]: [Envelope; 3] = recovered.all().try_into().unwrap();
        assert_eq!(first.id, original);
        assert_eq!(first.wake_id(), Some(id.as_str()));
        assert_eq!(second.wake_id(), Some(follower.as_str()));
        assert!(third.text.contains(ready.as_str()));
        assert_eq!(stream.info().await.unwrap().state.messages, initial_messages + 3);
        assert_eq!(after.wakes.progress().get(&id).await.unwrap().unwrap().reconcile_attempts, 1);
    };
    tokio::select! {
        () = after.run_monitored(Hold::default, &workload) => unreachable!("the dispatcher runs until dropped"),
        () = check => {}
    }
}

#[tokio::test]
async fn a_start_observed_during_a_storage_outage_survives_a_quiet_live_turn() {
    use crate::tasks::wake_progress::Stage;

    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let ant = Daemon::of(&server, "dev-b", &[]).await;
    let task = make(&keeper, assigned_to("dev-b", "Await CI")).await;
    ant.running(&running(), ant.until_sent(1)).await;
    let id = fire_time_wait(&keeper, &ant, &task).await;
    let progress = ant.wakes.progress();
    let started = chrono::Utc::now() - chrono::TimeDelta::minutes(6);
    let admitted = started - chrono::TimeDelta::seconds(1);
    progress.record(&id, Stage::Admitted, admitted).await.unwrap();

    let mut stream = js.get_stream(format!("KV_{}", ants_proto::ATTEMPTS_BUCKET)).await.unwrap();
    let mut config = stream.info().await.unwrap().config.clone();
    config.allow_direct = false;
    js.update_stream(&config).await.unwrap();
    assert!(progress.get(&id).await.is_err(), "the initial KV lookup cannot reach the wake record");
    progress.observe_start(&id, started);
    let mut writer = Box::pin(progress.persist_starts());
    assert!(tokio::time::timeout(Duration::from_millis(1250), &mut writer).await.is_err());
    assert!(progress.start_pending(&id));

    config.allow_direct = true;
    js.update_stream(&config).await.unwrap();
    let due = ant.stores.due(&ant.ant).await.unwrap();
    let workload = crate::colony::Workload::default();
    let dispatcher = ant.dispatcher(running());
    dispatcher.observe_wakes(&due, Hold::default(), &workload).await.unwrap();
    let pending = progress.get(&id).await.unwrap().unwrap();
    assert!(pending.started_at.is_none(), "the initial write did not reach storage");
    assert_eq!(pending.reconcile_attempts, 0, "an observed start precludes escalation while its write is pending");

    let stored = async {
        ants_test_support::eventually_every(
            Duration::from_millis(10),
            Duration::from_secs(5),
            "the first observation to be persisted without more harness output",
            async || !progress.start_pending(&id),
        )
        .await;
    };
    tokio::select! {
        () = &mut writer => unreachable!("the start writer runs until dropped"),
        () = stored => {}
    }
    dispatcher.observe_wakes(&due, Hold::default(), &workload).await.unwrap();
    let receipt = progress.get(&id).await.unwrap().unwrap();
    assert_eq!(receipt.started_at, Some(started));
    assert_eq!(receipt.reconcile_attempts, 0);
    assert_eq!(ant.sent().len(), 1, "only the initial attempt start sent a wake");
}

#[tokio::test]
async fn a_lead_supplies_input_under_the_current_attempt_and_wait_and_wakes_it_once() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client.clone(), &js, None).await.unwrap();
    let other_keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    dev_b
        .running(&running(), async {
            let id = make(&keeper, assigned_to("dev-b", "Use the SVG")).await;
            let started = dev_b.until_sent(1).await;
            let fence = stores.last(&id).await.unwrap().unwrap().live_attempt().unwrap().fence;
            let change = |change| {
                let mut ask =
                    TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: id.clone(), change });
                ask.fence = Some(fence);
                ask
            };
            let lead = Requester::Ant(p("dev-a"));
            let input = "assets/draft icon.svg";
            let supply = |by: &Requester, task: &ants_proto::Task| {
                TaskRequest::supply_input(by, task, None, input.to_owned()).unwrap()
            };
            let wait_on = |kind| TaskChange::WaitSet {
                wait: WaitSpec {
                    review_target: None,
                    kind,
                    on: Some(ants_test_support::human().to_string()),
                    deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
                },
            };
            let read = async || stores.last(&id).await.unwrap().unwrap();

            make(&keeper, change(wait_on(WaitKind::Input))).await;
            let stale = supply(&lead, &read().await);
            make(&keeper, change(wait_on(WaitKind::Person))).await;
            let refused = |outcome| assert!(matches!(outcome, Some(TaskOutcome::Refused { .. })), "{outcome:?}");
            refused(keeper.ask(&stale).await.unwrap());
            assert!(read().await.wait.unwrap().is_armed(), "the handoff cannot satisfy a personal reply");

            make(&keeper, change(wait_on(WaitKind::Input))).await;
            refused(other_keeper.ask(&stale).await.unwrap());
            let parked = read().await;
            for by in [Requester::Ant(p("dev-b")), Requester::Ant(p("dev-c")), Requester::Human(p("other"))] {
                let denied = keeper.ask(&supply(&by, &parked)).await.unwrap();
                assert!(matches!(
                    denied,
                    Some(TaskOutcome::Refused { refusal: ants_proto::TaskRefusal::NotAllowed { .. } })
                ));
            }
            let request = supply(&lead, &parked);
            let expired_attempt =
                TaskRequest { id: ants_proto::Uuid::now_v7(), fence: Some(fence + 1), ..request.clone() };
            refused(keeper.ask(&expired_attempt).await.unwrap());
            refused(
                keeper
                    .ask(&change(TaskChange::WaitFired {
                        outcome: WaitOutcome::Deadline,
                        output: None,
                        answered_by: None,
                    }))
                    .await
                    .unwrap(),
            );
            make(&keeper, change(TaskChange::Noted { note: input.to_owned() })).await;
            assert_eq!(dev_b.sent().len(), 1, "the attempted handoffs and note left the task parked");

            let (given, repeated) = tokio::join!(keeper.ask(&request), other_keeper.ask(&request));
            let (given, repeated) = (given.unwrap(), repeated.unwrap());
            assert_eq!(given, repeated, "a repeat gets the first answer even through another keeper");
            assert!(matches!(given, Some(TaskOutcome::Applied { .. })));
            refused(keeper.ask(&TaskRequest { id: ants_proto::Uuid::now_v7(), ..request }).await.unwrap());
            let sent = dev_b.until_sent(2).await;
            assert_eq!(sent[1].thread_id, started[0].thread_id);
            assert!(sent[1].text.contains("Input supplied by dev-a") && sent[1].text.contains(input), "{sent:?}");
            let history = stores.task(&id).await.unwrap().unwrap();
            assert_eq!(history.task.live_attempt().unwrap().fence, fence);
            let supplied: Vec<_> = history
                .events
                .iter()
                .filter(|(_, event)| matches!(&event.change, TaskChange::InputSupplied { .. }))
                .collect();
            assert_eq!(supplied.len(), 1);
            assert_eq!(supplied[0].1.by, p("dev-a"));
            quiet().await;
            assert_eq!(dev_b.sent().len(), 2, "one start and one resumed turn");
        })
        .await;
}

#[tokio::test]
async fn the_board_s_owner_supplies_input_waited_on_another_and_the_wake_and_log_name_both() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    dev_b
        .running(&running(), async {
            let id = make(&keeper, assigned_to("dev-b", "Use the SVG")).await;
            dev_b.until_sent(1).await;
            let fence = stores.last(&id).await.unwrap().unwrap().live_attempt().unwrap().fence;
            let wait = WaitSpec {
                review_target: None,
                kind: WaitKind::Input,
                on: Some("bob".to_owned()),
                deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
            };
            let mut set = TaskRequest::new(
                &Requester::Ant(p("dev-b")),
                TaskOp::Change { task: id.clone(), change: TaskChange::WaitSet { wait } },
            );
            set.fence = Some(fence);
            make(&keeper, set).await;
            let parked = stores.last(&id).await.unwrap().unwrap();
            let supply = |by: Requester| TaskRequest::supply_input(&by, &parked, None, "icon.svg".to_owned()).unwrap();

            let denied = keeper.ask(&supply(Requester::Human(p("carol")))).await.unwrap();
            assert!(
                matches!(denied, Some(TaskOutcome::Refused { refusal: ants_proto::TaskRefusal::NotAllowed { .. } })),
                "{denied:?}"
            );
            assert!(matches!(keeper.ask(&supply(human())).await.unwrap(), Some(TaskOutcome::Applied { .. })));
            let sent = dev_b.until_sent(2).await;
            assert!(sent[1].text.contains("Input supplied by human for bob"), "{sent:?}");
            let history = stores.task(&id).await.unwrap().unwrap();
            let mut answers = ants_proto::AnsweredFor::default();
            let told: Vec<_> = history
                .events
                .iter()
                .filter_map(|(_, e)| answers.next(e).map(|(on, by)| (on.to_owned(), by.clone())))
                .collect();
            assert_eq!(told, vec![("bob".to_owned(), ants_test_support::human())]);
        })
        .await;
}

#[tokio::test]
async fn a_paused_board_starts_nothing_until_resumed_with_its_entry_unchanged() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;
    let mine = make(&keeper, assigned_to("dev-b", "Mine")).await;
    // Open dev-b's keeper now, so that its first repair of the queue comes before the pause, leaving the entry due.
    let nothing = TaskRequest::new(
        &Requester::Ant(p("dev-b")),
        TaskOp::Change { task: "sq-zzz".parse().unwrap(), change: TaskChange::Noted { note: "-".to_owned() } },
    );
    dev_b.keeping.ask(&nothing).await.unwrap();
    crate::tasks::keeper::tests::guards::set_paused(&stores, true).await;

    let unchanged = dev_b
        .running(&running(), async {
            quiet().await;
            assert!(dev_b.sent().is_empty(), "nothing started on a paused board: {:?}", dev_b.sent());
            let entry = stores.due(&p("dev-b")).await.unwrap();
            // Resumed, with nothing in the queue changing, the board read again within a retry starts the task.
            crate::tasks::keeper::tests::guards::set_paused(&stores, false).await;
            dev_b.until_sent(1).await;
            entry
        })
        .await;
    assert_eq!(unchanged.iter().map(|d| (&d.task, d.reason)).collect::<Vec<_>>(), vec![(&mine, DueReason::Ready)]);
    assert_eq!(stores.task(&mine).await.unwrap().unwrap().task.attempts, 1);
}

#[tokio::test]
async fn a_start_names_its_entry_s_focus_and_a_stale_entry_of_a_held_task_is_passed_over_and_deleted() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;
    let scoped = make(&keeper, assigned_to("dev-b", "Scoped")).await;
    let loose = make(&keeper, assigned_to("dev-b", "Loose")).await;
    let before = stores.due(&p("dev-b")).await.unwrap().into_iter().find(|d| d.task == loose).unwrap();
    let ms = |op| TaskRequest::new(&human(), TaskOp::Milestone(op));
    let create = MilestoneOp::Create {
        name: "Now".to_owned(),
        board: "sq".parse().unwrap(),
        release_version: None,
        local_owner: None,
    };
    let Some(TaskOutcome::MilestoneApplied { milestone, .. }) = keeper.ask(&ms(create)).await.unwrap() else {
        panic!()
    };
    let scope = MilestoneOp::ScopeAdd {
        milestone: milestone.clone(),
        tasks: vec![scoped.clone()],
        blocker: false,
        reason: None,
    };
    assert!(matches!(keeper.ask(&ms(scope)).await.unwrap(), Some(TaskOutcome::MilestoneApplied { .. })));
    let activate = MilestoneOp::Activate { milestone, reason: None };
    assert!(matches!(keeper.ask(&ms(activate)).await.unwrap(), Some(TaskOutcome::MilestoneApplied { .. })));
    // Open dev-b's keeper now, so that its first repair of the queue comes before the stale entry is left.
    let nothing = TaskRequest::new(
        &Requester::Ant(p("dev-b")),
        TaskOp::Change { task: "sq-zzz".parse().unwrap(), change: TaskChange::Noted { note: "-".to_owned() } },
    );
    dev_b.keeping.ask(&nothing).await.unwrap();
    let due = stores.due(&p("dev-b")).await.unwrap();
    assert_eq!(due.iter().map(|d| &d.task).collect::<Vec<_>>(), [&scoped], "the focus holds the loose task");
    let entry = due[0].clone();
    assert!(entry.focus_seq > 0);
    // An entry of the loose task a missed write left from before the focus, ranked first.
    let stale = TaskDue { dispatch_rank: 0, ..before };
    stores.queue.put(stale.key(), serde_json::to_vec(&stale).unwrap()).await.unwrap();

    dev_b
        .running(&running(), async {
            dev_b.until_sent(1).await;
            quiet().await;
        })
        .await;
    assert_eq!(dev_b.sent().len(), 1, "one wake: {:?}", dev_b.sent());
    assert_eq!(stores.task(&loose).await.unwrap().unwrap().task.attempts, 0, "the held task is not started");
    let history = stores.task(&scoped).await.unwrap().unwrap();
    let focus_seq = history.events.iter().find_map(|(_, e)| match &e.change {
        TaskChange::AttemptStarted { focus_seq, .. } => Some(*focus_seq),
        _ => None,
    });
    assert_eq!(focus_seq, Some(Some(entry.focus_seq)), "the start names its entry's policy sequence");
    let left: Vec<_> = stores.due(&p("dev-b")).await.unwrap().into_iter().map(|d| (d.task, d.reason)).collect();
    assert_eq!(left, [(scoped, DueReason::Running)], "the refusal deleted the stale entry");
}

/// The trail rule of the attempt `daemon`'s dispatcher starts on a new task assigned to it, which is then closed done
/// under it with neither a trail run nor a reason: whether the keeper took that close. A refused one is closed failed,
/// which is never refused, so the next task starts.
async fn started_and_done(daemon: &Daemon, keeper: &Asker, stores: &Stores, title: &str) -> (AttemptTrails, bool) {
    let before = daemon.sent().len();
    let task = daemon
        .running(&running(), async {
            let task = make(keeper, assigned_to(daemon.ant.as_str(), title)).await;
            daemon.until_sent(before + 1).await;
            task
        })
        .await;
    let attempt = stores.task(&task).await.unwrap().unwrap().task.attempt.expect("an attempt");
    let done = TaskChange::closed(Resolution::Done, "done", None);
    let close = |change| {
        let mut close =
            TaskRequest::new(&Requester::Ant(daemon.ant.clone()), TaskOp::Change { task: task.clone(), change });
        close.fence = Some(attempt.fence);
        close
    };
    let closed = matches!(keeper.ask(&close(done)).await.unwrap(), Some(ants_proto::TaskOutcome::Applied { .. }));
    if !closed {
        let failed = TaskChange::closed(Resolution::Failed, "no", None);
        applied(keeper.ask(&close(failed)).await.unwrap());
    }
    (attempt.trails, closed)
}

#[tokio::test]
async fn a_colony_or_an_ant_saying_trails_optional_starts_attempts_closed_done_without_a_trail() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    js.create_stream(crate::hub::colony_settings_config()).await.unwrap();
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let settings = crate::colony::settings::open(&js, None).await.unwrap();
    let mut dev_b = Daemon::of(&server, "dev-b", &[]).await;
    let reader = crate::colony::settings::Reader::open(&dev_b.js, None).await.unwrap();
    dev_b.trails.colony = Some(reader);

    let (trails, closed) = started_and_done(&dev_b, &keeper, &stores, "Needs a trail").await;
    assert_eq!((trails, closed), (AttemptTrails::Required, false), "required everywhere: done is refused");

    crate::colony::settings::modify(&settings, &p("alice"), |s| s.trails = TrailRule::Optional).await.unwrap();
    let (trails, closed) = started_and_done(&dev_b, &keeper, &stores, "Colony exempt").await;
    assert_eq!(trails, AttemptTrails::Exempt { by: TrailExemption::Colony }, "read at the attempt's start");
    assert!(closed, "an exempt attempt closes done with no trail");

    crate::colony::settings::modify(&settings, &p("alice"), |s| s.trails = TrailRule::Required).await.unwrap();
    dev_b.trails.ant = TrailRule::Optional;
    let (trails, closed) = started_and_done(&dev_b, &keeper, &stores, "Ant exempt").await;
    assert_eq!(trails, AttemptTrails::Exempt { by: TrailExemption::Ant });
    assert!(closed);
}

/// Make the board sq name `channel`.
async fn board_names(stores: &Stores, channel: &str) {
    let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.channel = Some(channel.parse().unwrap());
    stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
}

#[tokio::test]
async fn a_new_thread_starts_in_the_channel_its_board_names_the_ant_joined_by_the_channel_manager() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let ops: ants_proto::ChannelId = "ops".parse().unwrap();
    let stream = bus::ensure_stream(&js).await.unwrap();
    let channels = bus::ensure_channels(&js).await.unwrap();
    let entry = ants_proto::ChannelEntry::new(ops.clone());
    channels.put(entry.key(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let colony = bus::ensure_colony(&js, ants_proto::COLONY_TTL).await.unwrap();
    let listed = ants_test_support::colony_entry("dev-b", "m1");
    colony.put("dev-b", serde_json::to_vec(&listed).unwrap().into()).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    board_names(&stores, "ops").await;
    let manager = tokio::spawn(crate::chanadm::serve(
        client.clone(),
        js.clone(),
        crate::mcp::jetstream_colony(js.clone()),
        crate::people::humans::Registry::new(ants_test_support::human()),
        crate::people::behalf::Records::new(js.clone(), None, None),
        stores.clone(),
    ));
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    let (task, root) = dev_b
        .running(&running(), async {
            let task = make(&keeper, assigned_to("dev-b", "Port the slider")).await;
            dev_b.until_sent(1).await;
            // Stored before the wake went.
            let root = stream.direct_get_last_for_subject(ants_proto::subject::chan(&ops, &p("dev-b"))).await.unwrap();
            (task, serde_json::from_slice::<ants_proto::ChannelPost>(&root.payload).unwrap())
        })
        .await;
    manager.abort();

    let wake = &dev_b.sent()[0];
    assert_eq!((&root.thread_id, root.task.as_ref(), &root.from), (&wake.thread_id, Some(&task), &p("dev-b")));
    assert!(root.mentions.is_empty() && root.text == format!("Working on {task}: Port the slider"), "{root:?}");
    assert!(!wake.text.contains("ordinary"), "{}", wake.text);
    let history = stores.task(&task).await.unwrap().unwrap();
    assert_eq!(history.task.live_attempt().unwrap().thread, wake.thread_id);
    assert_eq!(history.task.thread_channel(&wake.thread_id), Some(&ops), "the channel recorded at the start");
    let joined: ants_proto::ChannelEntry =
        serde_json::from_slice(&channels.get("ops").await.unwrap().unwrap()).unwrap();
    assert_eq!(joined.members, vec![p("dev-b")]);
}

#[tokio::test]
async fn a_board_naming_a_missing_channel_starts_an_ordinary_thread_and_says_why() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    bus::ensure_channels(&js).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    board_names(&stores, "gone").await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    let task = dev_b
        .running(&running(), async {
            let task = make(&keeper, assigned_to("dev-b", "Port the slider")).await;
            dev_b.until_sent(1).await;
            task
        })
        .await;

    let wake = &dev_b.sent()[0];
    let why = format!(
        "The thread of {task} is an ordinary one, not in #gone, which board sq names: the channel does not exist."
    );
    assert!(wake.text.ends_with(&format!("[ants] {why}")), "{}", wake.text);
    let history = stores.task(&task).await.unwrap().unwrap();
    assert_eq!(history.task.thread_channel(&wake.thread_id), None);
    let noted = history.events.iter().any(|(_, e)| matches!(&e.change, TaskChange::Noted { note } if *note == why));
    assert!(noted, "the task's log says why: {:?}", history.events);
}

#[tokio::test]
async fn an_ant_joining_a_team_pulls_from_its_pool_within_a_retry() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let dev_c = Daemon::of(&server, "dev-c", &["rust"]).await;

    dev_c
        .running(&running(), async {
            quiet().await;
            let teams = crate::teams::open(&js, None).await.unwrap();
            let (mut directory, last) = crate::teams::read_checked(&teams).await.unwrap();
            directory.add(&p("backend"), &p("dev-c")).unwrap();
            assert!(crate::teams::write(&teams, &directory, last).await.unwrap());
            make(&keeper, create(&human(), "Pool work", |d| d.area = Some("rust".to_owned()))).await;
            dev_c.until_sent(1).await;
        })
        .await;
}

#[tokio::test]
async fn an_ant_whose_harness_is_held_starts_what_a_fallback_up_takes() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let mut dev_b = Daemon::of(&server, "dev-b", &[]).await;
    dev_b.settings.max_building = 2;
    let task = make(&keeper, assigned_to("dev-b", "Held work")).await;
    let attempts = || async { stores.task(&task).await.unwrap().unwrap().task.attempts };

    for held in [Held::Limited, Held::SignedOut, Held::Failing] {
        dev_b.hold.set(Hold { held: Some(held), fallbacks: Fallbacks::Down });
        dev_b.running(&running(), quiet()).await;
        assert!(dev_b.sent().is_empty(), "{held:?}, no fallback up: nothing sent");
        dev_b.hold.set(Hold { held: Some(held), fallbacks: Fallbacks::Plain });
        dev_b.running(&running(), quiet()).await;
        assert!(dev_b.sent().is_empty(), "{held:?}, no fallback enforcing the gate: a task needing a trail waits");
        assert_eq!(attempts().await, 0, "and no attempt was started for it");
    }

    dev_b.hold.set(Hold { held: Some(Held::Paused), fallbacks: Fallbacks::Gating });
    dev_b.running(&running(), quiet()).await;
    assert!(dev_b.sent().is_empty(), "a pause is not answered by a fallback");

    dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Gating });
    let sent = dev_b.running(&running(), dev_b.until_sent(1)).await;
    assert!(sent[0].text.contains(task.as_str()), "{}", sent[0].text);
    assert_eq!(attempts().await, 1, "started on the fallback enforcing the gate");

    dev_b.trails.ant = TrailRule::Optional;
    let exempt = make(&keeper, assigned_to("dev-b", "Needs no trail")).await;
    dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Down });
    dev_b.running(&running(), quiet()).await;
    assert_eq!(stores.task(&exempt).await.unwrap().unwrap().task.attempts, 0, "no fallback up, nothing starts");
    dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Plain });
    let sent = dev_b.running(&running(), dev_b.until_sent(2)).await;
    assert!(sent[1].text.contains(exempt.as_str()), "a fallback not enforcing the gate takes an attempt needing none");
}

#[tokio::test]
async fn a_task_needing_no_trail_starts_behind_more_tasks_needing_one_than_a_take_up_has_steps() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;
    let mut gated = Vec::new();
    for n in 0..STEPS + 2 {
        gated.push(make(&keeper, assigned_to("dev-b", &format!("Needs a trail {n}"))).await);
    }
    let decision = make(
        &keeper,
        create(&human(), "Needs no trail", |d| {
            d.kind = ants_proto::TaskKind::Decision;
            d.assignee = Some(Assignee::Ant { ant: p("dev-b") });
        }),
    )
    .await;
    dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Plain });
    let sent = dev_b.running(&running(), dev_b.until_sent(1)).await;
    assert!(sent[0].text.contains(decision.as_str()), "{}", sent[0].text);
    for task in gated {
        assert_eq!(stores.task(&task).await.unwrap().unwrap().task.attempts, 0, "{task} waits for a gating fallback");
    }
}

#[tokio::test]
async fn an_assignment_the_queue_s_watch_never_tells_of_starts_its_attempt_within_a_retry() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;
    // A watch up, its heartbeats coming, that tells of no change, as one recreated past what it missed: that of a
    // queue on another server, which nothing writes.
    let elsewhere = NatsServer::start().unwrap();
    let silent = jetstream::new(async_nats::connect(&elsewhere.url).await.unwrap());
    silent.create_key_value(kv::Config { bucket: TASK_QUEUE_BUCKET.into(), ..kv::Config::default() }).await.unwrap();
    let mut dispatcher = dev_b.dispatcher(running());
    dispatcher.js = &silent;

    tokio::select! {
        () = dispatcher.run(|| dev_b.hold.get()) => unreachable!("the dispatcher runs until dropped"),
        () = async {
            quiet().await;
            let task = make(&keeper, assigned_to("dev-b", "Unannounced work")).await;
            let sent = dev_b.until_sent(1).await;
            assert!(sent[0].text.contains(task.as_str()), "{}", sent[0].text);
        } => {}
    }
}

/// A hub (JetStream domain `hub`) and a leaf node whose uplink to it can be cut, as an ant's daemon reaches the hub.
struct Uplink {
    leaf: NatsServer,
    up: u16,
    down: u16,
}

impl Uplink {
    fn write(dir: &std::path::Path, port: u16) {
        let remote = format!("leafnodes {{ remotes: [{{ url: \"nats-leaf://127.0.0.1:{port}\" }}] }}\n");
        std::fs::write(dir.join("uplink.conf"), remote).unwrap();
    }

    /// Point the uplink at the hub, or at a dead port, and wait until the hub's JetStream answers through the leaf,
    /// or nobody does.
    async fn switch(&self, up: bool) {
        Self::write(self.leaf.dir(), if up { self.up } else { self.down });
        let reload = std::process::Command::new("kill").arg("-HUP").arg(self.leaf.pid().to_string()).status();
        assert!(reload.unwrap().success());
        let client = async_nats::connect(&self.leaf.url).await.unwrap();
        ants_test_support::eventually("the uplink to switch", async || {
            let info = client.request("$JS.hub.API.INFO", "".into());
            match tokio::time::timeout(Duration::from_secs(1), info).await {
                Ok(Ok(_)) => up,
                Ok(Err(e)) => !up && e.kind() == async_nats::RequestErrorKind::NoResponders,
                Err(_) => false,
            }
        })
        .await;
    }
}

#[tokio::test]
async fn an_assignment_made_while_the_hub_s_jetstream_is_out_of_reach_starts_its_attempt_once_back() {
    let (up, down) = (ants_test_support::free_port(), ants_test_support::free_port());
    let Some(hub) = NatsServer::spawn_with(|dir| {
        format!(
            "jetstream {{ store_dir: {:?}, domain: hub }}\nleafnodes {{ listen: \"127.0.0.1:{up}\" }}\n",
            dir.join("js")
        )
    }) else {
        return;
    };
    let leaf = NatsServer::spawn_with(|dir| {
        Uplink::write(dir, up);
        format!("jetstream {{ store_dir: {:?}, domain: m1 }}\ninclude \"uplink.conf\"\n", dir.join("js"))
    })
    .unwrap();
    let uplink = Uplink { leaf, up, down };
    uplink.switch(true).await;
    let (client, js) = bus_with_board(&hub).await;
    // Through a leaf, a read of a missing bucket waits out the client's timeout: the wake reads the thread's owner.
    let owners = kv::Config { bucket: ants_proto::OWNERS_BUCKET.into(), ..kv::Config::default() };
    js.create_key_value(owners).await.unwrap();
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let domain: ants_proto::JsDomain = "hub".parse().unwrap();
    let ant = Daemon::through(&uplink.leaf.url, Some(&domain), "dev-b", &[]).await;

    ant.running(&running(), async {
        quiet().await;
        uplink.switch(false).await;
        // Past the watch's missed heartbeats and every retry of a read.
        tokio::time::sleep(Duration::from_secs(20)).await;
        let task = make(&keeper, assigned_to("dev-b", "Assigned during the outage")).await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        uplink.switch(true).await;
        let woken = tokio::time::timeout(Duration::from_secs(30), ant.until_sent(1)).await;
        let woken = woken.expect("the attempt started once the hub was back");
        assert!(woken[0].text.contains(task.as_str()), "{}", woken[0].text);
    })
    .await;
}
