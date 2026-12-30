//! The world of the case: the conductors, each on a current-thread runtime of its own as a daemon is, killed and
//! restarted; what they send, routed to the fake ants answering steps and to the navigators; and what the test
//! delivers back, kept until a conductor takes it, as a stream keeps a message until the daemon acks it once its
//! effects are stored.
//!
//! The sleeps left here are the case's own load, not waits for something to happen: the ants' think time and the
//! navigator's turn, the pace the scout asks and runs start at, the kills and revivals of the conductors, and the
//! pause before a message a conductor failed to take is delivered again. What the case waits for, it awaits.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use agent_client_protocol::v1::schema::McpServer;
use ants_daemon::harness::McpSession;
use ants_daemon::hub;
use ants_daemon::mcp::Mcp;
use ants_daemon::people::humans::Registry;
use ants_daemon::stream::notes::{Notes, NotesStore};
use ants_daemon::trail::{Conducting, Map, StartRun, Trails};
use ants_proto::provider::{Origin, Starter};
use ants_proto::{
    ColonyEntry, CreditSource, Envelope, MapCredit, Navigate, NavigateAction, NotesPost, NoticeKind, RatingOutcome,
    Role, RunId, ThreadId, TrailLimits, TrailSource, UserId, Uuid,
};
use ants_test_support::{NatsServer, scratch_dir};
use chrono::Utc;
use futures::future::BoxFuture;
use rmcp::RoleClient;
use rmcp::model::{CallToolRequestParams, ClientConfig};
use rmcp::service::{ClientLifecycleMode, RunningService, serve_client_with_lifecycle};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use serde_json::{Value, json};
use tokio::runtime::Handle;
use tokio::sync::{OwnedRwLockWriteGuard, RwLock, mpsc, oneshot};
use tokio::task::JoinHandle;

use super::audit::{self, Report};
use super::measure::{Latencies, Memory, ReadProbe};
use super::seed;

/// How long the colony navigator's turn on a wake takes.
const NAVIGATOR_TURN: Duration = Duration::from_millis(20);
/// How often the scout asks `find_trails` while the runs go on.
const FIND_EVERY: Duration = Duration::from_millis(50);
/// `find_trails` asked of the map at rest, before the runs.
const FIND_AT_REST: usize = 20;

/// Who navigates the runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Navigation {
    /// Each conductor its own.
    Conductors,
    /// The colony's navigator, `nav`, every run.
    Colony,
}

/// How much load: seeded records, runs and conductors, and how long the runs may take.
#[derive(Debug, Clone, Copy)]
pub struct Scale {
    pub records: usize,
    pub runs: usize,
    pub seats: usize,
    pub limit: Duration,
}

impl Scale {
    pub fn of(stress: usize) -> Self {
        let m = stress.max(1);
        Self {
            records: if stress == 0 { 1000 } else { 10_000 * stress },
            runs: 20 * m,
            seats: 2 + m,
            limit: Duration::from_secs(60 + 60 * stress as u64),
        }
    }
}

/// A small xorshift generator: the case's randomness, from a seed it prints.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    /// A number below `n`, which is above 0.
    pub fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % n as u64).unwrap()
    }

    fn millis(&mut self, from: u64, to: u64) -> Duration {
        Duration::from_millis(from + self.below(usize::try_from(to - from).unwrap()) as u64)
    }
}

/// What a run's issue turns out to be: where its fork goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Bug,
    Question,
    Chore,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bug => "bug",
            Self::Question => "question",
            Self::Chore => "chore",
        }
    }

    /// The trail the fork goes on to.
    pub fn target(self) -> &'static str {
        match self {
            Self::Bug | Self::Chore => "fix",
            Self::Question => "answer",
        }
    }
}

/// A run of triage the case starts.
#[derive(Debug, Clone)]
pub struct Plan {
    pub issue: String,
    pub seat: usize,
    pub kind: Kind,
    pub autopilot: bool,
    pub detour: bool,
}

impl Plan {
    fn of(n: usize, seats: usize) -> Self {
        Self {
            issue: format!("i-{n}"),
            seat: n % seats,
            kind: [Kind::Bug, Kind::Question, Kind::Chore][n % 3],
            autopilot: n % 4 != 3,
            detour: n.is_multiple_of(5),
        }
    }

    /// Whether autopilot takes its fork: on, with a proven edge (bug) or a pinned one (chore) leaving it.
    pub fn autopiloted(&self) -> bool {
        self.autopilot && self.kind != Kind::Question
    }

    /// The detours its navigator takes before going on.
    pub fn detours(&self) -> usize {
        usize::from(self.detour && !self.autopiloted())
    }

    /// How the credit of its task outcome rates it.
    pub fn task_outcome(&self) -> RatingOutcome {
        if self.kind == Kind::Question { RatingOutcome::Partly } else { RatingOutcome::Worked }
    }
}

/// What a step asks, by the first word of its text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verb {
    Classify,
    Fix,
    Answer,
    Probe,
}

impl Verb {
    fn of(text: &str) -> Option<(Self, String)> {
        let mut words = text.lines().next()?.split_whitespace();
        let verb = match words.next()? {
            "classify" => Self::Classify,
            "fix" => Self::Fix,
            "answer" => Self::Answer,
            "probe" => Self::Probe,
            _ => return None,
        };
        Some((verb, words.next()?.to_owned()))
    }
}

/// A step the conductors sent, by its id.
#[derive(Debug, Clone)]
pub struct StepRecord {
    pub issue: String,
    pub verb: Verb,
    /// How often the step was sent under its id.
    pub sent: u32,
    /// How often a conductor took its reply as the answer.
    pub taken: u32,
    /// How often a conductor did not.
    pub refused: u32,
}

/// What the world saw, for the audit and the report.
#[derive(Default)]
pub struct Records {
    /// The runs started, by the index of their plan.
    pub runs: HashMap<RunId, usize>,
    pub steps: HashMap<Uuid, StepRecord>,
    pub steps_resent: u32,
    /// The messages waking a navigator, by id, of each run in the order sent.
    pub wakes: HashMap<Uuid, RunId>,
    pub wakes_of: HashMap<RunId, Vec<Uuid>>,
    /// A wake sent again under its id, which the bus keeps once.
    pub wakes_resent: u32,
    /// The ids of the messages telling each run's end, and inviting its conductor to rate it.
    pub ends: HashMap<RunId, BTreeSet<Uuid>>,
    pub invites: HashMap<RunId, BTreeSet<Uuid>>,
    /// Messages telling a navigator its navigate was refused.
    pub refusals: Vec<String>,
    /// What each navigate of a conductor navigating its own runs came to, by the wake it answers.
    pub navigated: HashMap<Uuid, Vec<Result<String, String>>>,
    /// What else went wrong as it happened.
    pub problems: Vec<String>,
    /// Messages delivered again to a restarted conductor.
    pub delivered_again: u32,
    pub notices_again: u32,
    /// The latest reply that may make a run fork, by its issue, and the conductor's life it was taken in.
    triggers: HashMap<String, (Instant, u64)>,
    pub wake_latency: Latencies,
    pub autopilot_latency: Latencies,
    pub queue_wait: Latencies,
    pub max_queue: usize,
    pub kills: u32,
    /// `find_trails` first, its daemon keeping none of the map yet, then at rest, then while the runs go.
    pub find_cold: Latencies,
    pub find_at_rest: Latencies,
    pub find_loaded: Latencies,
    races: Vec<JoinHandle<()>>,
}

/// Thread notes in memory, kept across a conductor's restarts as the bus keeps them.
#[derive(Default)]
struct MemoryNotes(Mutex<Vec<NotesPost>>);

impl NotesStore for MemoryNotes {
    fn read<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, anyhow::Result<Notes>> {
        let all = self.0.lock().unwrap();
        let posts: Vec<NotesPost> = all.iter().filter(|post| post.thread_id == *thread).cloned().collect();
        let notes = Notes { posts, last_seq: all.len() as u64 };
        Box::pin(async move { Ok(notes) })
    }

    fn post<'a>(&'a self, post: &'a NotesPost, last_seq: u64) -> BoxFuture<'a, anyhow::Result<bool>> {
        let mut all = self.0.lock().unwrap();
        let posted = all.len() as u64 == last_seq;
        if posted {
            all.push(post.clone());
        }
        Box::pin(async move { Ok(posted) })
    }
}

/// A current-thread runtime on a thread of its own, stopped when dropped.
pub struct RuntimeThread {
    handle: Handle,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl RuntimeThread {
    fn start(name: &str) -> Self {
        let (tx, rx) = std::sync::mpsc::channel();
        let (stop, stopped) = oneshot::channel::<()>();
        let thread = std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
                tx.send(runtime.handle().clone()).unwrap();
                let _ = runtime.block_on(stopped);
            })
            .unwrap();
        Self { handle: rx.recv().unwrap(), stop: Some(stop), thread: Some(thread) }
    }
}

impl Drop for RuntimeThread {
    fn drop(&mut self) {
        let _ = self.stop.take().map(|stop| stop.send(()));
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A conductor: its ant, its runtime, its notes, and the two connections its credits race from.
struct Seat {
    ant: UserId,
    runtime: Handle,
    /// Held to start a run, which a kill waits for, and by a kill until the conductor is back.
    gate: Arc<RwLock<()>>,
    notes: Arc<MemoryNotes>,
    credits: [Map; 2],
}

/// A conductor's daemon, from its start to its kill: its trails and the tasks calling into them.
struct Life {
    trails: Trails,
    tasks: Vec<JoinHandle<()>>,
}

/// What the test delivers to a conductor until taken.
#[derive(Clone)]
enum Item {
    /// A fake ant's reply to the step `step`.
    Reply { step: Uuid, issue: String, verb: Verb, reply: Envelope },
    /// The conductor's own navigate, answering the wake `wake`.
    Navigate { wake: Uuid, by: UserId, answer: Navigate },
    /// The colony navigator's notice answering the wake `wake`.
    Notice { notice: Envelope },
}

/// What delivering an item came to.
enum Delivered {
    Taken(bool),
    Navigated(Result<String, String>),
}

struct Pending {
    item: Item,
    /// The conductor's life it is being delivered in, if any.
    life: Option<u64>,
    deliveries: u32,
}

struct State {
    lives: Vec<Option<Life>>,
    /// Each conductor's life, counted up at each kill.
    generations: Vec<u64>,
    pending: Vec<BTreeMap<u64, Pending>>,
    next: u64,
    rng: Rng,
    records: Records,
}

/// A wake queued for the colony navigator.
struct Queued {
    seat: usize,
    thread: ThreadId,
    answer: Navigate,
    at: Instant,
}

pub struct World {
    main: Handle,
    url: String,
    worker: PathBuf,
    navigation: Navigation,
    plans: Vec<Plan>,
    by_issue: HashMap<String, usize>,
    seats: Vec<Seat>,
    state: Mutex<State>,
    queue: mpsc::UnboundedSender<Queued>,
    queued: AtomicUsize,
    /// Told when a run is recorded started or a message is taken: what [`World::started`] and [`World::settled`] wait for.
    moved: tokio::sync::Notify,
}

fn navigator() -> UserId {
    ants_test_support::user("nav")
}

fn colony_entry(name: &str) -> ColonyEntry {
    let now = Utc::now();
    serde_json::from_value(json!({
        "ant": name, "machine": "m", "instance": "i", "harness": "stub", "capabilities": [],
        "started_at": now, "heartbeat_at": now, "activity": "idle", "handling": 0, "harnesses": 1,
        "version": "0", "perms": 1,
    }))
    .unwrap()
}

/// The issue a wake's journey names as the run's input.
fn input_of(text: &str) -> Option<String> {
    let rest = &text[text.find("Input: ")? + "Input: ".len()..];
    let word = rest.split_whitespace().next()?;
    Some(word.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '-').to_owned())
}

impl World {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Take `envelope`, a message conductor `seat` sent.
    fn sent(self: &Arc<Self>, seat: usize, envelope: Envelope) {
        if envelope.trail_step.is_some() {
            self.step_sent(seat, envelope);
        } else if envelope.text.contains("refused the navigate of") {
            self.state().records.refusals.push(envelope.text);
        } else if envelope.navigates.is_some() {
            self.woken(seat, envelope);
        } else if let Some(end) = envelope.trail_end.as_deref() {
            let mut state = self.state();
            if state.records.ends.entry(end.run.clone()).or_default().insert(envelope.id)
                && state.records.ends[&end.run].len() == 1
            {
                let race = self.main.spawn(self.clone().race_credits(seat, end.run.clone()));
                state.records.races.push(race);
            }
        } else if let Some(run) = &envelope.rating_of {
            self.state().records.invites.entry(run.clone()).or_default().insert(envelope.id);
        }
    }

    /// A step sent: its ant replies after a moment of thought, once per id.
    fn step_sent(self: &Arc<Self>, seat: usize, envelope: Envelope) {
        let Some((verb, issue)) = Verb::of(&envelope.text) else {
            self.state().records.problems.push(format!("a step no fake ant answers: {:?}", envelope.text));
            return;
        };
        let plan = &self.plans[self.by_issue[&issue]];
        let mut state = self.state();
        let state = &mut *state;
        let record = state.records.steps.entry(envelope.id).or_insert_with(|| StepRecord {
            issue: issue.clone(),
            verb,
            sent: 0,
            taken: 0,
            refused: 0,
        });
        record.sent += 1;
        if record.sent > 1 {
            state.records.steps_resent += 1;
            return;
        }
        if matches!(verb, Verb::Fix | Verb::Answer)
            && let Some((at, life)) = state.records.triggers.remove(&issue)
            && life == state.generations[seat]
        {
            state.records.autopilot_latency.push(at.elapsed());
        }
        let text = match verb {
            Verb::Classify => plan.kind.as_str().to_owned(),
            Verb::Fix | Verb::Answer => format!("done {issue}"),
            Verb::Probe => format!("probed {issue}"),
        };
        let reply = envelope.reply(envelope.to.clone(), text, Role::Ant).unwrap();
        let think = state.rng.millis(5, 30);
        let world = self.clone();
        let item = Item::Reply { step: envelope.id, issue, verb, reply };
        self.main.spawn(async move {
            tokio::time::sleep(think).await;
            world.enqueue(seat, item);
        });
    }

    /// A navigator woken: answered once per id, by the conductor itself after a moment, or queued for the colony's.
    fn woken(self: &Arc<Self>, seat: usize, envelope: Envelope) {
        let wake = envelope.navigates.as_deref().unwrap();
        let (run, since) = (wake.run.clone(), wake.since);
        let expected = match self.navigation {
            Navigation::Conductors => self.seats[seat].ant.clone(),
            Navigation::Colony => navigator(),
        };
        let mut state = self.state();
        let state = &mut *state;
        if envelope.to != expected {
            state.records.problems.push(format!("run {run} woke {}, not its navigator {expected}", envelope.to));
        }
        if state.records.wakes.insert(envelope.id, run.clone()).is_some() {
            state.records.wakes_resent += 1;
            return;
        }
        let woken = state.records.wakes_of.entry(run.clone()).or_default();
        woken.push(envelope.id);
        let earlier = woken.len() - 1;
        let Some(issue) = input_of(&envelope.text).filter(|issue| self.by_issue.contains_key(issue)) else {
            state.records.problems.push(format!("a wake of run {run} names no issue: {}", envelope.text));
            return;
        };
        if let Some((at, life)) = state.records.triggers.remove(&issue)
            && life == state.generations[seat]
        {
            state.records.wake_latency.push(at.elapsed());
        }
        let plan = &self.plans[self.by_issue[&issue]];
        let answer = if plan.detour && earlier == 0 {
            Navigate {
                run,
                since,
                action: NavigateAction::Detour,
                trail: Some("probe".parse().unwrap()),
                at: None,
                state: Some(json!({"issue": issue})),
                outcome: None,
                reason: "probe first".to_owned(),
            }
        } else {
            Navigate {
                run,
                since,
                action: NavigateAction::Go,
                trail: Some(plan.kind.target().parse().unwrap()),
                at: None,
                state: None,
                outcome: None,
                reason: format!("a {} goes to {}", plan.kind.as_str(), plan.kind.target()),
            }
        };
        match self.navigation {
            Navigation::Conductors => {
                let think = state.rng.millis(5, 30);
                let item = Item::Navigate { wake: envelope.id, by: expected, answer };
                let world = self.clone();
                self.main.spawn(async move {
                    tokio::time::sleep(think).await;
                    world.enqueue(seat, item);
                });
            }
            Navigation::Colony => {
                let depth = self.queued.fetch_add(1, Ordering::SeqCst) + 1;
                state.records.max_queue = state.records.max_queue.max(depth);
                let queued = Queued { seat, thread: envelope.thread_id.clone(), answer, at: Instant::now() };
                self.queue.send(queued).unwrap();
            }
        }
    }

    /// The colony navigator: one wake at a time, a turn each, its answer a notice to the run's conductor.
    async fn navigate_colony(self: Arc<Self>, mut queue: mpsc::UnboundedReceiver<Queued>) {
        while let Some(queued) = queue.recv().await {
            self.queued.fetch_sub(1, Ordering::SeqCst);
            self.state().records.queue_wait.push(queued.at.elapsed());
            tokio::time::sleep(NAVIGATOR_TURN).await;
            let conductor = self.seats[queued.seat].ant.clone();
            let text = format!("[ants] nav navigates run {}: {}", queued.answer.run, queued.answer.action);
            let notice = Envelope::on_thread(queued.thread, navigator(), conductor, text)
                .with_owner(Some(ants_test_support::human()))
                .as_notice(NoticeKind::Navigate);
            let notice = Envelope { navigate: Some(Box::new(queued.answer)), ..notice };
            self.enqueue(queued.seat, Item::Notice { notice });
        }
    }

    /// Keep `item` for conductor `seat` until taken, delivering it now if the conductor is up.
    fn enqueue(self: &Arc<Self>, seat: usize, item: Item) {
        let mut state = self.state();
        let state = &mut *state;
        let key = state.next;
        state.next += 1;
        let life = state.generations[seat];
        let trails = state.lives[seat].as_ref().map(|life| life.trails.clone());
        let pending = Pending { item: item.clone(), life: trails.as_ref().map(|_| life), deliveries: 0 };
        state.pending[seat].insert(key, pending);
        if let Some(trails) = trails {
            state.pending[seat].get_mut(&key).unwrap().deliveries = 1;
            let task = self.seats[seat].runtime.spawn(self.clone().deliver(seat, life, trails, key, item));
            state.lives[seat].as_mut().unwrap().tasks.push(task);
        }
    }

    /// Deliver `item`, kept under `key`, to conductor `seat` in its life `life` until it takes it.
    async fn deliver(self: Arc<Self>, seat: usize, life: u64, trails: Trails, key: u64, item: Item) {
        loop {
            let delivered = match &item {
                Item::Reply { reply, .. } => trails.take(reply).await.map(Delivered::Taken),
                Item::Notice { notice } => trails.take(notice).await.map(Delivered::Taken),
                Item::Navigate { by, answer, .. } => {
                    Ok(Delivered::Navigated(trails.navigate(by, answer.clone()).await))
                }
            };
            match delivered {
                Ok(delivered) => return self.taken(seat, life, key, delivered),
                Err(e) => {
                    eprintln!("trail_map: conductor {seat} failed to take a message: {e:#}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    /// Item `key` of conductor `seat` taken in its life `life`, as `delivered` says: no longer kept.
    fn taken(&self, seat: usize, life: u64, key: u64, delivered: Delivered) {
        let mut state = self.state();
        let Some(pending) = state.pending[seat].remove(&key) else { return };
        self.moved.notify_waiters();
        let records = &mut state.records;
        match (pending.item, delivered) {
            (Item::Reply { step, issue, verb, .. }, Delivered::Taken(taken)) => {
                let record = records.steps.get_mut(&step).unwrap();
                if taken {
                    record.taken += 1;
                    if matches!(verb, Verb::Classify | Verb::Probe) {
                        records.triggers.insert(issue, (Instant::now(), life));
                    }
                } else {
                    record.refused += 1;
                }
            }
            (Item::Navigate { wake, .. }, Delivered::Navigated(result)) => {
                records.navigated.entry(wake).or_default().push(result);
            }
            (Item::Notice { .. }, Delivered::Taken(taken)) => {
                if !taken {
                    records.problems.push("a navigator's notice was not taken".to_owned());
                }
            }
            _ => records.problems.push("an item delivered came to what it cannot".to_owned()),
        }
    }

    /// Conductor `seat`'s daemon as it starts: its trails, its runs restored.
    async fn conductor(self: Arc<Self>, seat: usize) -> Trails {
        let ant = self.seats[seat].ant.clone();
        let (client, js) = ants_daemon::bus::connect(&self.url, None, None, &ant, "conductor").await.unwrap();
        let attempts = ants_daemon::bus::ensure_attempts(&js, None, &ant).await.unwrap();
        let world = Arc::downgrade(&self);
        let outbox: ants_daemon::mcp::Outbox = Arc::new(move |envelope: Envelope| {
            if let Some(world) = Weak::upgrade(&world) {
                world.sent(seat, envelope);
            }
            Box::pin(async { Ok(()) })
        });
        let entries = match self.navigation {
            Navigation::Conductors => Vec::new(),
            Navigation::Colony => vec![colony_entry("nav")],
        };
        let entries = Arc::new(entries);
        let colony: ants_daemon::mcp::Colony = Arc::new(move || {
            let entries = entries.clone();
            Box::pin(async move { Ok(entries.to_vec()) })
        });
        let conducting = Conducting {
            js,
            js_domain: None,
            client,
            ant,
            worker: self.worker.clone(),
            trails_dir: None,
            humans: Registry::new(ants_test_support::human()),
            colony,
            outbox,
            attempts,
            workers: ants_daemon::trail::DEFAULT_WORKERS,
            notes: self.seats[seat].notes.clone(),
            saves: ants_daemon::trail::SaveThrough::Bucket,
            pause: ants_daemon::pause::Pause::new(false),
        };
        let trails = Trails::new(conducting).await.unwrap();
        trails.restore().await;
        trails
    }

    /// Start conductor `seat`'s daemon, delivering what it has not taken yet.
    async fn revive(self: &Arc<Self>, seat: usize) {
        let runtime = &self.seats[seat].runtime;
        let trails = runtime.spawn(self.clone().conductor(seat)).await.unwrap();
        let mut state = self.state();
        let state = &mut *state;
        let life = state.generations[seat];
        let serving = trails.clone();
        let mut tasks = vec![runtime.spawn(async move { serving.serve().await })];
        for (key, pending) in state.pending[seat].iter_mut().filter(|(_, pending)| pending.life.is_none()) {
            pending.life = Some(life);
            if pending.deliveries > 0 {
                state.records.delivered_again += 1;
                state.records.notices_again += u32::from(matches!(pending.item, Item::Notice { .. }));
            }
            pending.deliveries += 1;
            tasks.push(runtime.spawn(self.clone().deliver(seat, life, trails.clone(), *key, pending.item.clone())));
        }
        state.lives[seat] = Some(Life { trails, tasks });
    }

    /// Kill conductor `seat`'s daemon at once: its tasks stopped wherever they are, what it was taking kept to
    /// deliver again. Returns the gate, held until the conductor is revived.
    async fn kill(self: &Arc<Self>, seat: usize) -> OwnedRwLockWriteGuard<()> {
        let gate = self.seats[seat].gate.clone().write_owned().await;
        let life = {
            let mut state = self.state();
            state.generations[seat] += 1;
            state.records.kills += 1;
            for pending in state.pending[seat].values_mut() {
                pending.life = None;
            }
            state.lives[seat].take()
        };
        if let Some(Life { trails, tasks }) = life {
            for task in &tasks {
                task.abort();
            }
            for task in tasks {
                let _ = task.await;
            }
            let _ = self.seats[seat].runtime.spawn(async move { drop(trails) }).await;
        }
        gate
    }

    /// Start the run of plan `index` on its conductor, which no kill interrupts.
    async fn start(self: Arc<Self>, index: usize) {
        let plan = &self.plans[index];
        let seat = plan.seat;
        let _gate = self.seats[seat].gate.clone().read_owned().await;
        let trails = self.state().lives[seat].as_ref().expect("a conductor up while its gate is open").trails.clone();
        let human = ants_test_support::human();
        let start = StartRun {
            trail: TrailSource::Saved("triage".parse().unwrap()),
            args: json!(plan.issue),
            owner: Some(human.clone()),
            origin: Origin { by: Starter::Human { user: human }, channel: None },
            untrusted_task: false,
            thread: ThreadId::generate(),
            limits: TrailLimits { autopilot: plan.autopilot, ..TrailLimits::DEFAULT },
            spends_from: None,
            work_branch: None,
        };
        let started = self.seats[seat].runtime.spawn(async move { trails.start(start).await }).await.unwrap();
        let run = started.unwrap_or_else(|e| panic!("starting the run of {}: {e}", plan.issue));
        self.state().records.runs.insert(run, index);
        self.moved.notify_waiters();
    }

    /// The index of the plan `run` was started for, once recorded.
    async fn started(&self, run: &RunId) -> usize {
        loop {
            let moved = self.moved.notified();
            tokio::pin!(moved);
            // Enabled before the look, so a run recorded in between wakes it.
            moved.as_mut().enable();
            if let Some(index) = self.state().records.runs.get(run) {
                return *index;
            }
            moved.await;
        }
    }

    /// Race the credits of `run`, ended on conductor `seat`: its own ratings and its task's outcome, from two
    /// connections at once. The task's should stand.
    async fn race_credits(self: Arc<Self>, seat: usize, run: RunId) {
        let index = self.started(&run).await;
        let plan = &self.plans[index];
        let conductor = &self.seats[seat].ant;
        let credit = |outcome: RatingOutcome, source: CreditSource| MapCredit {
            conductor: conductor.clone(),
            run: run.clone(),
            outcome,
            source,
            by: conductor.clone(),
            task: Some(format!("handle {}", plan.issue)),
            why: Some(format!("a racing {source} credit")),
            at: Utc::now(),
        };
        let [a, b] = &self.seats[seat].credits;
        let credits = [
            credit(RatingOutcome::Worked, CreditSource::Own),
            credit(plan.task_outcome(), CreditSource::Task),
            credit(RatingOutcome::Failed, CreditSource::Own),
            credit(RatingOutcome::Partly, CreditSource::Own),
        ];
        let (own, task, failed, partly) = tokio::join!(
            a.put_credit(&credits[0]),
            b.put_credit(&credits[1]),
            b.put_credit(&credits[2]),
            a.put_credit(&credits[3]),
        );
        for put in [own, task, failed, partly] {
            if let Err(e) = put {
                self.state().records.problems.push(format!("crediting run {run}: {e:#}"));
            }
        }
    }

    /// Whether every run planned started and ended.
    fn all_ended(&self) -> bool {
        let state = self.state();
        state.records.runs.len() == self.plans.len()
            && state.records.runs.keys().all(|run| state.records.ends.contains_key(run))
    }

    /// Wait until nothing is left to deliver and no credit is racing, for up to `limit`; false when it passed.
    async fn settled(&self, limit: Duration) -> bool {
        let until = tokio::time::Instant::now() + limit;
        loop {
            let moved = self.moved.notified();
            tokio::pin!(moved);
            moved.as_mut().enable();
            if self.state().pending.iter().all(BTreeMap::is_empty) {
                break;
            }
            if tokio::time::timeout_at(until, moved).await.is_err() {
                return false;
            }
        }
        // Every run ended, so every race started.
        let races = std::mem::take(&mut self.state().records.races);
        for race in races {
            match tokio::time::timeout_at(until, race).await {
                Ok(raced) => raced.expect("a credit race ended without panicking"),
                Err(_) => return false,
            }
        }
        true
    }

    /// What is left: the runs not ended, and what each conductor has not taken.
    fn left(&self) -> String {
        let state = self.state();
        let ended: Vec<&usize> = state
            .records
            .runs
            .iter()
            .filter(|(run, _)| state.records.ends.contains_key(*run))
            .map(|(_, i)| i)
            .collect();
        let open: Vec<&str> = (0..self.plans.len())
            .filter(|index| !ended.contains(&index))
            .map(|index| self.plans[index].issue.as_str())
            .collect();
        let pending: Vec<usize> = state.pending.iter().map(BTreeMap::len).collect();
        format!("runs not ended: {open:?}; messages not taken by each conductor: {pending:?}")
    }

    /// The runs not ended, as their headers and sessions tell, and what the world saw of them.
    async fn stuck(&self, js: &async_nats::jetstream::Context) -> String {
        let runs =
            ants_daemon::records::direct_kv::DirectKv::new(js, None, ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
        let open: Vec<(RunId, usize)> = {
            let state = self.state();
            let records = &state.records;
            records
                .runs
                .iter()
                .filter(|(run, _)| !records.ends.contains_key(*run))
                .map(|(r, i)| (r.clone(), *i))
                .collect()
        };
        let mut told = vec![self.left()];
        for (run, index) in open {
            let plan = &self.plans[index];
            let conductor = &self.seats[plan.seat].ant;
            let header = runs.get(ants_proto::trail_run_key(conductor, &run)).await.unwrap();
            let session = runs.get(ants_proto::trail_session_key(conductor, &run)).await.unwrap();
            let header: Option<Value> = header.map(|h| serde_json::from_slice(&h).unwrap());
            let session: Option<Value> = session.map(|s| serde_json::from_slice(&s).unwrap());
            let state = self.state();
            let wakes = state.records.wakes_of.get(&run).cloned().unwrap_or_default();
            let navigated: Vec<_> = wakes.iter().map(|wake| state.records.navigated.get(wake).cloned()).collect();
            let steps: Vec<_> = state
                .records
                .steps
                .values()
                .filter(|step| step.issue == plan.issue)
                .map(|step| (step.verb, step.sent, step.taken, step.refused))
                .collect();
            let field = |value: &Option<Value>, name: &str| value.as_ref().map(|v| v[name].clone());
            told.push(format!(
                "{plan:?} run {run}: wakes {wakes:?} answered {navigated:?}; steps {steps:?}; state {:?}; navigation \
                 {:?}; detours {:?}; pending {:?}; refusals {:?}",
                field(&header, "state"),
                field(&header, "navigation"),
                field(&header, "detours"),
                field(&session, "pending"),
                state.records.refusals,
            ));
        }
        told.join("\n")
    }
}

/// The scout: an ant conducting nothing, asking `find_trails` of the map over MCP.
struct Scout {
    mcp: Mcp,
    client: RunningService<RoleClient, ClientConfig>,
    _turn: Box<dyn std::any::Any + Send + Sync>,
    _trails: Trails,
}

impl Scout {
    async fn start(url: &str, dir: &Path) -> Self {
        let ant = ants_test_support::user("scout");
        let (client, js) = ants_daemon::bus::connect(url, None, None, &ant, "scout").await.unwrap();
        let attempts = ants_daemon::bus::ensure_attempts(&js, None, &ant).await.unwrap();
        let outbox: ants_daemon::mcp::Outbox = Arc::new(|_| Box::pin(async { Ok(()) }));
        let colony: ants_daemon::mcp::Colony = Arc::new(|| Box::pin(async { Ok(Vec::new()) }));
        let notes = Arc::new(MemoryNotes::default());
        let trails = Trails::new(Conducting {
            js,
            js_domain: None,
            client,
            ant: ant.clone(),
            worker: PathBuf::from(env!("CARGO_BIN_EXE_ants-node")),
            trails_dir: None,
            humans: Registry::new(ants_test_support::human()),
            colony: colony.clone(),
            outbox: outbox.clone(),
            attempts,
            workers: ants_daemon::trail::DEFAULT_WORKERS,
            notes: notes.clone(),
            saves: ants_daemon::trail::SaveThrough::Bucket,
            pause: ants_daemon::pause::Pause::new(false),
        })
        .await
        .unwrap();
        let humans = Registry::new(ants_test_support::human());
        let mcp = Mcp::start(ant.clone(), &dir.join("home"), outbox, colony, notes, humans, None).await.unwrap();
        mcp.with_trails(trails.clone());
        let human = ants_test_support::human();
        let asked = Envelope::new(human.clone(), ant, "where next").with_owner(Some(human));
        let turn = Box::new(mcp.begin(&asked));
        let session =
            McpSession { thread: &asked.thread_id, dir: Path::new("/"), harness: "test", model: None, http: true };
        let [McpServer::Http(server)] = &mcp.servers()(&session)[..] else { panic!("one HTTP server") };
        let token = server.headers[0].value.strip_prefix("Bearer ").unwrap();
        let config = StreamableHttpClientTransportConfig::with_uri(server.url.as_str()).auth_header(token);
        let lifecycle = ClientLifecycleMode::Discover { preferred_versions: vec![ants_daemon::mcp::MCP_VERSION] };
        let transport = StreamableHttpClientTransport::from_config(config);
        let client = serve_client_with_lifecycle(ClientConfig::default(), transport, lifecycle).await.unwrap();
        Self { mcp, client, _turn: turn, _trails: trails }
    }

    /// Ask `find_trails` from `from`: how long it took. Panics on a failure.
    async fn find(&self, from: &str) -> Duration {
        let Value::Object(args) = json!({"from": from}) else { unreachable!() };
        let asked = Instant::now();
        let result =
            self.client.call_tool(CallToolRequestParams::new("find_trails").with_arguments(args)).await.unwrap();
        let took = asked.elapsed();
        let text: String = result.content.iter().filter_map(|c| c.as_text()).map(|t| t.text.as_str()).collect();
        let edges =
            text.starts_with("Edges of the trail map leaving") || text.starts_with("No edge of the trail map leaves");
        assert!(result.is_error != Some(true) && edges, "{text}");
        let _ = &self.mcp;
        took
    }
}

/// The places the scout asks from: the fork's, and the synthetic ones in turn.
fn scouted(n: usize) -> String {
    if n.is_multiple_of(2) {
        "triage@classify".to_owned()
    } else {
        let place = n / 2;
        seed::synthetic_place(place % seed::SYNTHETIC_TRAILS, place % seed::WAYPOINTS).to_string()
    }
}

/// The case: seed the map, run the runs under kills, audit, and report.
#[expect(clippy::too_many_lines, reason = "one case against one server, each phase building on the ones before")]
pub async fn run(server: &NatsServer, scale: Scale, navigation: Navigation) -> Report {
    let started = Instant::now();
    let memory = Memory::start();
    let seed_value = std::env::var("ANTS_STRESS_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or_else(|| u64::from(Utc::now().timestamp_subsec_nanos()));
    println!("trail_map: {navigation:?}, {scale:?}, seed {seed_value} (ANTS_STRESS_SEED replays it)");
    let mut rng = Rng::new(seed_value);
    let human = ants_test_support::human();
    let (_, js) = ants_daemon::bus::connect(&server.url, None, None, &human, "init").await.unwrap();
    for config in [
        hub::trails_config(),
        hub::trail_runs_config(),
        hub::trail_tips_config(),
        hub::trail_ratings_config(),
        hub::trail_map_config(),
        hub::colony_settings_config(),
    ] {
        js.create_stream(config).await.unwrap();
    }
    if navigation == Navigation::Colony {
        let kv = ants_daemon::colony::settings::open(&js, None).await.unwrap();
        ants_daemon::colony::settings::modify(&kv, &human, |settings| settings.navigator = Some(navigator()))
            .await
            .unwrap();
    }
    seed::save_trails(&js).await;
    let seeding = Instant::now();
    let seeded = seed::seed_map(&js, scale.records, &mut rng).await;
    println!("trail_map: seeded {} records in {:?}", seeded.records, seeding.elapsed());
    memory.phase("once seeded");

    let dir = scratch_dir("trail-stress");
    let mut runtimes = Vec::new();
    let mut seats = Vec::new();
    for seat in 0..scale.seats {
        let ant = ants_test_support::user(&format!("c{seat}"));
        let runtime = RuntimeThread::start(&format!("conductor-{seat}"));
        let mut credits = Vec::new();
        for _ in 0..2 {
            let (_, js) = ants_daemon::bus::connect(&server.url, None, None, &ant, "credits").await.unwrap();
            credits.push(Map::new(&js, None, ant.clone()).await.unwrap());
        }
        let credits: [Map; 2] = credits.try_into().unwrap_or_else(|_| unreachable!());
        let handle = runtime.handle.clone();
        runtimes.push(runtime);
        seats.push(Seat { ant, runtime: handle, gate: Arc::default(), notes: Arc::default(), credits });
    }
    let plans: Vec<Plan> = (0..scale.runs).map(|n| Plan::of(n, scale.seats)).collect();
    let by_issue = plans.iter().enumerate().map(|(index, plan)| (plan.issue.clone(), index)).collect();
    let (queue, queued) = mpsc::unbounded_channel();
    let world = Arc::new(World {
        main: Handle::current(),
        url: server.url.clone(),
        worker: PathBuf::from(env!("CARGO_BIN_EXE_ants-node")),
        navigation,
        plans,
        by_issue,
        seats,
        state: Mutex::new(State {
            lives: (0..scale.seats).map(|_| None).collect(),
            generations: vec![0; scale.seats],
            pending: (0..scale.seats).map(|_| BTreeMap::new()).collect(),
            next: 0,
            rng: Rng::new(seed_value ^ 0x9e37_79b9_7f4a_7c15),
            records: Records::default(),
        }),
        queue,
        queued: AtomicUsize::new(0),
        moved: tokio::sync::Notify::new(),
    });
    let navigating = tokio::spawn(world.clone().navigate_colony(queued));
    for seat in 0..scale.seats {
        world.revive(seat).await;
    }
    memory.phase("once the conductors started");
    let read = ReadProbe::measure(&js).await;

    // The scout asks find_trails of the map at rest, then on and on while the runs go.
    let scout_runtime = RuntimeThread::start("scout");
    let scouting = Arc::new(AtomicBool::new(true));
    let (rested, rest) = oneshot::channel();
    let scout = scout_runtime.handle.spawn({
        let (world, scouting, url, dir) = (world.clone(), scouting.clone(), server.url.clone(), dir.clone());
        async move {
            let scout = Scout::start(&url, &dir).await;
            for n in 0..FIND_AT_REST {
                let took = scout.find(&scouted(n)).await;
                let mut state = world.state();
                if n == 0 { state.records.find_cold.push(took) } else { state.records.find_at_rest.push(took) }
            }
            let _ = rested.send(());
            let mut n = 0;
            while scouting.load(Ordering::SeqCst) {
                let took = scout.find(&scouted(n)).await;
                world.state().records.find_loaded.push(took);
                n += 1;
                tokio::time::sleep(FIND_EVERY).await;
            }
        }
    });
    rest.await.expect("the scout asks find_trails at rest");
    memory.phase("once the scout read the map at rest");

    let running = Instant::now();
    let starting = tokio::spawn({
        let world = world.clone();
        let pauses: Vec<Duration> = (0..scale.runs).map(|_| rng.millis(0, 60)).collect();
        async move {
            let mut starts = Vec::new();
            for (index, pause) in pauses.into_iter().enumerate() {
                tokio::time::sleep(pause).await;
                starts.push(tokio::spawn(world.clone().start(index)));
            }
            for start in starts {
                start.await.unwrap();
            }
        }
    });
    while !world.all_ended() {
        if running.elapsed() >= scale.limit {
            panic!("the runs did not end in {:?}: {}", scale.limit, world.stuck(&js).await);
        }
        tokio::time::sleep(rng.millis(50, 400)).await;
        if world.all_ended() {
            break;
        }
        let seat = rng.below(scale.seats);
        let gate = world.kill(seat).await;
        tokio::time::sleep(rng.millis(10, 150)).await;
        world.revive(seat).await;
        drop(gate);
    }
    starting.await.unwrap();
    let ran = running.elapsed();
    memory.phase("once the runs ended");
    assert!(world.settled(Duration::from_secs(60)).await, "nothing settles: {}", world.left());
    scouting.store(false, Ordering::SeqCst);
    scout.await.unwrap();
    drop(scout_runtime);

    let records = {
        let mut state = world.state();
        for life in state.lives.iter_mut().filter_map(Option::take) {
            for task in life.tasks {
                task.abort();
            }
        }
        std::mem::take(&mut state.records)
    };
    navigating.abort();
    drop(runtimes);
    let memory = memory.stop();
    let conductors: Vec<UserId> = world.seats.iter().map(|seat| seat.ant.clone()).collect();
    let report =
        audit::audit(&js, &world.plans, &conductors, navigation, scale, &seeded, records, ran, read, memory).await;
    std::fs::remove_dir_all(&dir).unwrap();
    println!("trail_map: {navigation:?} took {:?} in all", started.elapsed());
    report
}
