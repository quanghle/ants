//! Live harness sessions, one per active thread: capped, stopped when idle, and resumed with session/load.
//!
//! Threads run concurrently, each in its own harness. A harness with a prompt in flight is never stopped, so when the
//! cap is reached and every live harness is busy, a new thread waits for one to finish. While memory is low
//! (`crate::limits::pressure`) idle harnesses stop at once and the cap is lowered. An idle harness with work running in
//! the background ([`Session::background`]), as a long check its agent waits on, is kept past the idle timeout while
//! that runs, up to [`Pool::keeping_background_for`], and is the last stopped to stay within the cap. What runs is read
//! again before a harness is stopped for either. That work can be watched for an attempt parked on it
//! ([`Pool::watch_background`]): told as it ends, or as its harness stops first. A harness with watched work is not
//! stopped for another thread's prompt, which waits, up to the same limit and a day; a human's message takes it when no
//! other can go. Nor is one with background work for [`KEEP_FOR`] after its turn, before which an attempt parks on it.
//!
//! With more threads busy than the cap, the idle harness of a thread with more messages in hand
//! ([`Pool::set_in_hand`]) is kept for its next one, up to [`BURST`] prompts back to back and for [`KEEP_FOR`] after
//! each, rather than stopped for another thread's: otherwise nearly every prompt would start a harness and stop one.
//!
//! A prompt runs on the ant's own harness or on one of its fallbacks (`crate::limits::fallback`). A thread whose live
//! harness is another one's moves to a new harness once that one is idle, and a session that last ran in another
//! harness, as stored beside it, is not resumed: the new one starts over from the thread's history.
//!
//! A session stays in the directory it was created in, stored beside it: the ant's workdir, or the thread's git
//! worktree ([`Worktrees`]). A thread whose stored session worked in the workdir stays there when threads get worktrees,
//! as its session started while the repository had no commit or worktrees were off, until that session expires. A
//! stored session whose directory the thread no longer works in, as with worktrees turned off or the workdir changed,
//! is not resumed: a new one starts over from the thread's history, told where the earlier one worked. Nor is one from
//! before the ant moved to this machine ([`Pool::arrived_on`]).
//!
//! A restart ([`Pool::restart`]) stops the idle harnesses at once and each busy one once its prompts end; the thread's
//! next prompt starts a new harness, which resumes its session.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use agent_client_protocol::v1::schema::SessionId;
use ants_proto::provider::{EventKind, Rebuilt};
use ants_proto::{ThreadId, UserId, Uuid, session_key};
use anyhow::{Context as _, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::checkouts::Checkouts;
use crate::colony::Workload;
use crate::harness::{Background, Launch, Prompt, Reply, Session, Work};
use crate::limits::fallback::OnFallback;
use crate::limits::pressure;
use crate::provider::events::Lifecycle;
use crate::records::direct_kv::{DirectKv, Lookup};
use crate::stream::history::Rebuild;
use crate::sync::MutexExt as _;
use crate::worktrees::sweep::SessionState;
use crate::worktrees::{Branch, WorktreeFailed, Worktrees};

/// Most prompts a thread with messages in hand runs back to back on its harness while other threads wait for one.
pub const BURST: usize = 8;

/// Longest the idle harness of a thread with messages in hand is kept for its next prompt while other threads wait, and
/// one with background work for an attempt to park on it.
pub const KEEP_FOR: Duration = Duration::from_secs(5);

/// Longest the idle harness of an attempt parked on background work is kept for it while other threads wait, when that
/// work is kept for as long as it runs.
const PARKED_MAX: Duration = Duration::from_hours(24);

/// How long what the harnesses run in the background, read again, stands while threads wait for one to stop.
const REREAD_AFTER: Duration = Duration::from_secs(1);

/// A thread's stored session, the harness it ran in and the directory it was created in, so a restarted daemon
/// resumes it only in that harness and there.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stored {
    pub session: SessionId,
    pub harness: String,
    /// The directory the session was created in: the thread works there for as long as the session is stored.
    pub cwd: PathBuf,
    /// Set by a clone order for a session it could not fork: the clone's first session of the thread starts over,
    /// seeded from the thread's history ([`Rebuild::Cloned`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cloned: bool,
    /// The order the ant had last moved to another machine on, if any ([`ants_proto::Arrived::order`]): a session from
    /// before a later move stayed behind, so the thread's next one starts over ([`Rebuild::Arrived`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arrived: Option<Uuid>,
}

/// Where the session of every thread is kept, so a stopped harness or a restarted daemon resumes it.
#[derive(Clone)]
pub enum SessionStore {
    /// The KV bucket [`ants_proto::SESSIONS_BUCKET`], under the ant's own keys, as JSON [`Stored`].
    Kv { kv: Box<DirectKv>, ant: UserId },
    /// In this process only, shared by clones.
    Memory(Arc<Mutex<HashMap<ThreadId, Stored>>>),
}

impl SessionStore {
    pub fn kv(kv: DirectKv, ant: UserId) -> Self {
        Self::Kv { kv: Box::new(kv), ant }
    }

    pub fn memory() -> Self {
        Self::Memory(Arc::default())
    }

    /// The session the thread last ran in, if any, and its harness.
    pub async fn get(&self, thread: &ThreadId) -> Result<Option<Stored>> {
        match self {
            Self::Kv { kv, ant } => {
                let key = session_key(ant, thread);
                let Some(value) = kv.get(&key).await.context("reading the session of the thread")? else {
                    return Ok(None);
                };
                serde_json::from_slice(&value)
                    .with_context(|| {
                        format!(
                            "unreadable stored session in {} at {key}; migrate or remove the record before continuing",
                            ants_proto::SESSIONS_BUCKET
                        )
                    })
                    .map(Some)
            }
            Self::Memory(map) => Ok(map.locked().get(thread).cloned()),
        }
    }

    /// Forget the thread's session, as a failed clone order does with those it stored.
    pub async fn delete(&self, thread: &ThreadId) -> Result<()> {
        match self {
            Self::Kv { kv, ant } => kv.delete(session_key(ant, thread)).await,
            Self::Memory(map) => {
                map.locked().remove(thread);
                Ok(())
            }
        }
    }

    pub async fn put(&self, thread: &ThreadId, stored: Stored) -> Result<()> {
        match self {
            Self::Kv { kv, ant } => {
                kv.put(session_key(ant, thread), serde_json::to_vec(&stored)?)
                    .await
                    .context("storing the session of the thread")?;
            }
            Self::Memory(map) => {
                map.locked().insert(thread.clone(), stored);
            }
        }
        Ok(())
    }
}

struct Live {
    /// The watch of its last turn's background work, for an attempt parked on it ([`Pool::watch_background`]). First,
    /// so that it is dropped before the session, while the work it watches still runs.
    watch: Option<background::Watch>,
    session: Arc<Session>,
    /// The directory its harness works in.
    cwd: PathBuf,
    /// The fallback it runs, `None` for the ant's own harness.
    fallback: Option<usize>,
    /// Whether it runs a review's prompts ([`Launch::for_review`]).
    review: bool,
    /// The required task attempt whose gate the harness was opened with, if any.
    trail_fence: Option<u64>,
    last_used: Instant,
    /// Prompts in flight. A busy harness is never stopped.
    busy: usize,
    /// The pool's [`Pool::restarts`] when the harness started: a restart since stops it once it is idle.
    restarts: u64,
    /// Prompts it ran since it started or its thread last had no message in hand.
    turns: usize,
    /// The number the pool gave it as it started ([`Pool::harnesses`]).
    number: u64,
    /// Whether it is idle past the idle timeout, kept while its last turn's background work runs.
    kept: bool,
}

struct DeclaredBackground {
    harness: u64,
    on: Option<String>,
    processes: Vec<Background>,
}

impl Live {
    fn background(&self) -> Vec<Background> {
        let mut left = self.session.background();
        if let Some(watch) = &self.watch {
            for process in watch.running() {
                if !left.iter().any(|known| (known.pid, known.start) == (process.pid, process.start)) {
                    left.push(process.clone());
                }
            }
        }
        left
    }
}

enum Slot {
    /// The harness is starting; it already counts against the cap.
    Starting,
    Ready(Live),
}

impl Slot {
    /// Whether the harness is starting, has a prompt in flight, or has background work watched or still running.
    fn working(&self) -> bool {
        match self {
            Self::Starting => true,
            Self::Ready(live) => live.busy > 0 || live.watch.is_some() || live.session.has_known_background(),
        }
    }
}

pub(crate) type CapacityReporter = tokio::sync::watch::Sender<Option<ants_proto::WakeCapacityHold>>;

/// The inbox's checks once a prompt that waited has a slot, before its harness starts.
pub(crate) struct Admission<'a> {
    pub checkout_succeeded: Option<&'a (dyn Fn() + Send + Sync)>,
    pub before_start: Option<&'a (dyn Fn() -> futures::future::BoxFuture<'a, Result<()>> + Send + Sync)>,
}

enum Claim {
    /// The session, the directory its harness works in, and the harness's number.
    Live(Arc<Session>, PathBuf, u64),
    Start,
    /// A harness must stop for it: first read again what these run in the background.
    Reread(Vec<Work>),
    /// Until a harness frees, starts or stops, or until the time given, when an idle one is no longer kept.
    Wait(Option<Instant>, Option<ants_proto::WakeCapacityHold>),
}

pub struct Pool {
    launch: Launch,
    /// The fallbacks, by name, in order.
    fallbacks: Vec<(String, Launch)>,
    store: SessionStore,
    max_live: usize,
    idle_after: Duration,
    /// How long after its last prompt an idle harness is kept at most while its last turn's background work runs;
    /// None for as long as that runs.
    background_for: Option<Duration>,
    slots: Mutex<HashMap<ThreadId, Slot>>,
    /// Commands seen when a live turn declared a wait: kept through a harness stop until that turn's end is handled.
    declared_background: Mutex<HashMap<ThreadId, DeclaredBackground>>,
    /// The threads with messages in hand ([`Pool::set_in_hand`]). Locked after [`Pool::slots`], never before.
    in_hand: Mutex<HashSet<ThreadId>>,
    /// When what the idle harnesses run in the background was last read for one to stop.
    reread: Mutex<Option<Instant>>,
    /// Signalled when a harness becomes free, starts or stops.
    changed: Notify,
    /// The git worktrees of threads, swept for those nothing would be lost by removing ([`crate::worktrees::sweep`]).
    worktrees: Option<Arc<Worktrees>>,
    /// Each thread works in its worktree, instead of the shared workdir.
    isolate: bool,
    /// The checkouts of reviews: a thread with some works among them.
    checkouts: Option<Checkouts>,
    /// The `[ants]` line telling a thread its worktree was made again ([`crate::worktrees::Recreated::line`]), kept until the thread's
    /// first prompt after that reaches a harness.
    recreated: Mutex<HashMap<ThreadId, String>>,
    /// Background work interrupted by the cap, until the thread's next successful prompt.
    interrupted: Mutex<HashMap<ThreadId, String>>,
    /// Told the agent each harness starts with, and whether memory is low, for the colony.
    workload: Option<Arc<Workload>>,
    /// Watches for low memory, with the cap while it is low.
    pressure: Option<(Mutex<pressure::Gauge>, usize)>,
    /// Whether memory was low at the latest check.
    memory_low: AtomicBool,
    /// How many restarts were asked for ([`Pool::restart`]).
    restarts: AtomicU64,
    /// How many harnesses started: each takes the next number, which tells it from the thread's harness before and
    /// after it.
    harnesses: AtomicU64,
    /// Told of the sessions lost and rebuilt, and of the threads whose session expired.
    lifecycle: Option<Lifecycle>,
    /// The order the ant last moved to another machine on; None also while that is not known.
    arrived: Option<Uuid>,
    /// Holds a thread's prompt while its worktree is made, which is no silence of its harness ([`Pool::holding`]).
    held: Option<crate::limits::held::Held>,
}

/// What a [`Pool::restart`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Restarting {
    /// The idle harnesses stopped at once.
    pub stopped: usize,
    /// The threads whose harness is busy or starting, which stops once its prompts end.
    pub working: Vec<ThreadId>,
}

impl Pool {
    /// How the pool starts harnesses.
    pub fn launch(&self) -> &Launch {
        &self.launch
    }

    /// Where the sessions of threads are kept.
    pub fn store(&self) -> &SessionStore {
        &self.store
    }

    /// At most `max_live` harnesses (at least one); each stops after `idle_after` without a prompt. Sessions are
    /// looked up in `store` when a thread's harness starts, so only live threads are held in memory.
    pub fn new(launch: Launch, store: SessionStore, max_live: usize, idle_after: Duration) -> Self {
        Self {
            launch,
            fallbacks: Vec::new(),
            store,
            max_live: max_live.max(1),
            idle_after,
            background_for: Some(crate::harness::DEFAULT_PROMPT_TIMEOUT),
            slots: Mutex::default(),
            declared_background: Mutex::default(),
            in_hand: Mutex::default(),
            reread: Mutex::default(),
            changed: Notify::new(),
            worktrees: None,
            isolate: false,
            checkouts: None,
            recreated: Mutex::default(),
            interrupted: Mutex::default(),
            workload: None,
            pressure: None,
            memory_low: AtomicBool::new(false),
            restarts: AtomicU64::new(0),
            harnesses: AtomicU64::new(0),
            lifecycle: None,
            arrived: None,
            held: None,
        }
    }

    /// Run prompts on `fallbacks`, by name, when asked to ([`Pool::run_on`]).
    #[must_use]
    pub fn with_fallbacks(self, fallbacks: Vec<(String, Launch)>) -> Self {
        Self { fallbacks, ..self }
    }

    /// Keep an idle harness whose last turn left work running in the background ([`Session::background`]) while that
    /// runs, for up to `limit` after its last prompt, the default prompt timeout unless set; None for as long as it runs.
    #[must_use]
    pub fn keeping_background_for(self, limit: Option<Duration>) -> Self {
        Self { background_for: limit, ..self }
    }

    pub fn fallback_count(&self) -> usize {
        self.fallbacks.len()
    }

    /// Whether fallback `index` enforces the trail gate of a task attempt (`Harness::enforces_trail_gate`).
    pub fn fallback_enforces_gate(&self, index: usize) -> bool {
        self.launch_on(Some(index)).is_ok_and(Launch::enforces_trail_gate)
    }

    /// The names of the fallbacks, in order.
    pub fn fallbacks(&self) -> Vec<String> {
        self.fallbacks.iter().map(|(name, _)| name.clone()).collect()
    }

    /// While `probe` tells of low memory by `settings`, stop idle harnesses at once and run at most
    /// [`pressure::Settings::max_harnesses`], checking at each [`Pool::evict_idle`]. Nothing when `settings` are off.
    #[must_use]
    pub(crate) fn with_memory_pressure(self, settings: pressure::Settings, probe: pressure::Probe) -> Self {
        if settings.is_off() {
            return self;
        }
        let cap = settings.max_harnesses.clamp(1, self.max_live);
        Self { pressure: Some((Mutex::new(pressure::Gauge::new(settings, probe)), cap)), ..self }
    }

    /// Tell `workload` the agent each harness starts with ([`Workload::set_agent`]).
    #[must_use]
    pub fn reporting_to(self, workload: Arc<Workload>) -> Self {
        workload.set_wake_capacity(self.max_live);
        Self { workload: Some(workload), ..self }
    }

    /// Tell `lifecycle` of the sessions lost and rebuilt, and of the threads whose worktree goes as their session
    /// expired.
    #[must_use]
    pub fn with_lifecycle(self, lifecycle: Option<Lifecycle>) -> Self {
        Self { lifecycle, ..self }
    }

    /// The ant last moved to another machine on the order `arrived`, if any: sessions from before start over.
    #[must_use]
    pub fn arrived_on(self, arrived: Option<Uuid>) -> Self {
        Self { arrived, ..self }
    }

    /// Hold a thread's prompt in `held` while it waits for its worktree to be made, git's own time limits bounding
    /// that, so the watch for silence counts only the harness's time.
    #[must_use]
    pub(crate) fn holding(self, held: crate::limits::held::Held) -> Self {
        Self { held: Some(held), ..self }
    }

    /// Each thread works in its own git worktree ([`Worktrees`]).
    #[must_use]
    pub fn with_worktrees(self, worktrees: Worktrees) -> Self {
        Self { worktrees: Some(Arc::new(worktrees)), isolate: true, ..self }
    }

    /// A thread under review works among its checkouts ([`Checkouts::workdir`]), not in its worktree or the workdir.
    #[must_use]
    pub fn with_checkouts(self, checkouts: Checkouts) -> Self {
        Self { checkouts: Some(checkouts), ..self }
    }

    /// The checkouts of reviews.
    pub fn checkouts(&self) -> Option<&Checkouts> {
        self.checkouts.as_ref()
    }

    /// Threads share the workdir, and the worktrees left from when each had its own are pruned
    /// ([`Worktrees::left_behind`]).
    #[must_use]
    pub fn with_worktrees_left_behind(self, worktrees: Worktrees) -> Self {
        Self { worktrees: Some(Arc::new(worktrees)), isolate: false, ..self }
    }

    /// Whether work is in flight on the thread: a message of it in hand, its harness starting, a prompt running or
    /// background work watched or still running. Its worktree is never removed meanwhile ([`crate::worktrees::sweep`]).
    pub(crate) fn working(&self, thread: &ThreadId) -> bool {
        if let Some(work) = self.idle_work(thread) {
            drop(work.running());
        }
        let slots = self.slots();
        let in_hand = self.in_hand.locked();
        in_hand.contains(thread) || slots.get(thread).is_some_and(Slot::working)
    }

    /// Refresh what an idle session left running before the sweep takes the worktree lock.
    pub(crate) async fn refresh_background(&self, thread: &ThreadId) {
        if let Some(work) = self.idle_work(thread) {
            work.reread().await;
            drop(work.running());
        }
    }

    fn idle_work(&self, thread: &ThreadId) -> Option<Work> {
        match self.slots().get(thread) {
            Some(Slot::Ready(live)) if live.busy == 0 && live.watch.is_none() => Some(live.session.work()),
            _ => None,
        }
    }

    /// Stop the thread's idle harness, which a removal of its worktree would leave with a directory gone. False, with
    /// the harness left alone, when work is in flight. Uses the recorded background work while the sweep holds the
    /// worktree lock. The sweep refreshes it before taking that lock ([`Pool::refresh_background`]).
    pub(crate) fn release_idle(&self, thread: &ThreadId) -> bool {
        let mut slots = self.slots();
        let in_hand = self.in_hand.locked();
        if in_hand.contains(thread) || slots.get(thread).is_some_and(Slot::working) {
            return false;
        }
        drop(in_hand);
        if slots.remove(thread).is_some() {
            drop(slots);
            tracing::info!(%thread, "stopping idle harness: its worktree is removed");
            self.changed.notify_waiters();
        }
        true
    }

    /// The processes of the thread's idle harness itself and its helpers: not commands it started for a turn.
    pub(crate) async fn harnesses(&self, thread: &ThreadId) -> Option<Vec<(i32, u64)>> {
        let work = match self.slots().get(thread) {
            Some(Slot::Ready(live)) if live.busy == 0 => Some(live.session.work()),
            _ => None,
        };
        match work {
            Some(work) => work.harnesses().await,
            None => Some(Vec::new()),
        }
    }

    /// What the pool knows of the thread's session, for the sweep of worktrees: a live harness or a stored session
    /// keeps it, a store that cannot be read leaves it unknown.
    pub(crate) async fn session_of(&self, thread: &ThreadId) -> SessionState {
        if self.slots().contains_key(thread) {
            return SessionState::Kept { at: None };
        }
        match &self.store {
            SessionStore::Memory(map) => {
                if map.locked().contains_key(thread) {
                    SessionState::Kept { at: None }
                } else {
                    SessionState::Gone
                }
            }
            SessionStore::Kv { kv, ant } => match kv.lookup_stored(session_key(ant, thread)).await {
                Ok((Lookup::Value(_), _, at)) => SessionState::Kept { at: at.map(chrono::DateTime::from) },
                Ok((Lookup::NoValue, ..)) => SessionState::Gone,
                Ok((Lookup::NoBucket, ..)) => SessionState::Unknown,
                Err(e) => {
                    tracing::warn!(%thread, error = format!("{e:#}"), "reading the session of the thread");
                    SessionState::Unknown
                }
            },
        }
    }

    /// Tell that the thread's session expired, as its worktree goes ([`Lifecycle`]).
    pub(crate) async fn tell_expired(&self, thread: &ThreadId) {
        if let Some(lifecycle) = &self.lifecycle {
            lifecycle.emit(EventKind::ThreadExpired, Some(thread)).await;
        }
    }

    /// Whether the thread has a session: a live harness or one stored. A store that cannot be read counts as one.
    pub async fn has_session(&self, thread: &ThreadId) -> bool {
        self.slots().contains_key(thread) || !matches!(self.store.get(thread).await, Ok(None))
    }

    /// The thread's branch, when the thread works in its own worktree and the branch holds commits not in the
    /// repository's `HEAD` ([`Worktrees::ahead`]).
    pub async fn branch_ahead(&self, thread: &ThreadId) -> Option<Branch> {
        self.worktrees()?.ahead(thread).await
    }

    /// The thread's branch as an attempt at a task records it ([`Worktrees::attempt_branch`]), if threads work in
    /// worktrees of their own.
    pub async fn attempt_branch(&self, thread: &ThreadId) -> Option<ants_proto::Branch> {
        self.worktrees()?.attempt_branch(thread).await
    }

    /// The worktrees threads work in, if each works in its own.
    pub fn worktrees(&self) -> Option<&Worktrees> {
        self.worktrees.as_deref().filter(|_| self.isolate)
    }

    /// [`Pool::worktrees`], shared.
    pub fn shared_worktrees(&self) -> Option<Arc<Worktrees>> {
        self.worktrees.clone().filter(|_| self.isolate)
    }

    /// The worktrees of the ant's threads, those left behind with worktrees turned off too: what the sweep of worktrees
    /// goes through.
    pub(crate) fn swept_worktrees(&self) -> Option<Arc<Worktrees>> {
        self.worktrees.clone()
    }

    /// Run a prompt in the thread's session, starting or resuming its harness when none is live. Waits while the cap
    /// is reached and every live harness is busy.
    pub async fn prompt(&self, thread: &ThreadId, text: &str) -> Result<String> {
        Ok(self.run(thread, Prompt::new(text)).await?.text)
    }

    /// [`Pool::prompt`] with the prompt's own limits, spend reports and stop.
    pub async fn run(&self, thread: &ThreadId, prompt: Prompt) -> Result<Reply> {
        self.run_on(thread, prompt, None).await
    }

    /// [`Pool::run`] on `fallback`, `None` for the ant's own harness. An error on a fallback carries `OnFallback`.
    pub async fn run_on(&self, thread: &ThreadId, prompt: Prompt, fallback: Option<usize>) -> Result<Reply> {
        self.run_for(thread, prompt, fallback, None, None, None).await
    }

    pub(crate) async fn run_for(
        &self,
        thread: &ThreadId,
        mut prompt: Prompt,
        fallback: Option<usize>,
        attempt: Option<Arc<crate::tasks::gate::AttemptGate>>,
        waiting: Option<CapacityReporter>,
        admission: Option<&Admission<'_>>,
    ) -> Result<Reply> {
        let on = |e: anyhow::Error| match fallback.and_then(|i| Some((i, self.fallbacks.get(i)?))) {
            Some((index, (name, _))) => e.context(OnFallback { index, name: name.clone() }),
            None => e,
        };
        let gate = attempt.filter(|attempt| attempt.required);
        let launch = self.launch_on(fallback)?;
        if let Some(gate) = &gate
            && !launch.enforces_trail_gate()
        {
            return Err(crate::tasks::gate::UnsupportedGate {
                task: gate.task.clone(),
                harness: launch.harness_name().to_owned(),
                fix: launch.gate_fix(),
            }
            .into());
        }
        let review = self.launch.policy().reviewing(thread);
        let (began, human) = (prompt.began.take(), prompt.from_human);
        let prepare = crate::sync::boxed(|| async {
            let lease = self.checkout(thread, fallback, (review, human), (began, waiting), gate, admission).await?;
            if let Some(worktrees) = self.shared_worktrees().filter(|worktrees| worktrees.holds(&lease.cwd)) {
                let thread = thread.clone();
                tokio::spawn(async move { worktrees.touched(&thread).await }).await?;
            }
            Ok(lease)
        });
        let lease = match Prompt::prepare(&mut prompt.stop, prepare).await {
            Ok(lease) => lease.map_err(on)?,
            Err(cut) => return Ok(Reply { cut: Some(cut), ..Reply::default() }),
        };
        if let Some(line) = self.interrupted.locked().get(thread) {
            prompt.text = format!("{line}\n\n{}", prompt.text);
        }
        if let Some(line) = self.recreated.locked().remove(thread) {
            prompt.text = format!("{line}\n\n{}", prompt.text);
        }
        let before = lease.session.id();
        let mut reply = lease.session.run(prompt).await.map_err(on);
        let after = lease.session.id();
        if let Ok(reply) = &mut reply {
            self.interrupted.locked().remove(thread);
            reply.rebuilt = lease.rebuilt || after != before;
            reply.harness = lease.harness;
        }
        if after != before {
            tracing::info!(%thread, session = %after, "the harness moved to a new session");
            if let Some(lifecycle) = &self.lifecycle {
                lifecycle.emit(EventKind::SessionRebuilt { reason: Rebuilt::Overflow }, Some(thread)).await;
            }
            let harness = self.launch_on(fallback)?.harness_name().to_owned();
            let (cwd, arrived) = (lease.cwd.clone(), self.arrived);
            let stored = Stored { session: after, harness, cwd, cloned: false, arrived };
            if let Err(e) = self.store.put(thread, stored).await {
                tracing::warn!(%thread, error = format!("{e:#}"), "storing the session of the thread");
            }
        }
        reply
    }

    /// [`Pool::evict_idle`] now, what the harnesses idle that long run in the background read again first.
    pub async fn check_idle(&self) {
        let now = Instant::now();
        let idle = |live: &Live| now.saturating_duration_since(live.last_used) >= self.idle_after;
        let work = works(&self.slots(), idle);
        for work in work {
            work.reread().await;
        }
        self.evict_idle(Instant::now());
    }

    /// Stop harnesses idle since before `now - idle_after`, or while memory is low every one with no prompt in flight,
    /// least recently used first. One whose last turn left work running in the background is kept while that runs, up
    /// to [`Pool::keeping_background_for`] after its last prompt, unless memory is low. Returns how many stopped. Tells
    /// first the watches of background work that ended ([`Pool::watch_background`]).
    pub fn evict_idle(&self, now: Instant) -> usize {
        if self.check_background() {
            self.changed.notify_waiters();
        }
        let low = self.check_memory();
        let idle_after = if low { Duration::ZERO } else { self.idle_after };
        let mut slots = self.slots();
        let mut idle: Vec<(ThreadId, Instant)> = slots
            .iter_mut()
            .filter_map(|(thread, slot)| match slot {
                Slot::Ready(live) if live.busy == 0 && now.saturating_duration_since(live.last_used) >= idle_after => {
                    (low || !self.keeps_for_background(thread, live, now)).then(|| (thread.clone(), live.last_used))
                }
                _ => None,
            })
            .collect();
        idle.sort_by_key(|(_, last_used)| *last_used);
        for (thread, _) in &idle {
            slots.remove(thread);
            if low {
                tracing::info!(%thread, "stopping idle harness: memory is low");
            } else {
                tracing::info!(%thread, "stopping idle harness");
            }
        }
        drop(slots);
        if !idle.is_empty() {
            self.changed.notify_waiters();
        }
        idle.len()
    }

    /// Whether `live`, the idle harness of `thread`, is kept at `now` for the work its last turn left running in the
    /// background: while that runs, up to [`Pool::keeping_background_for`] after its last prompt. Logs as it starts
    /// and stops being kept.
    fn keeps_for_background(&self, thread: &ThreadId, live: &mut Live, now: Instant) -> bool {
        let idle_for = now.saturating_duration_since(live.last_used);
        if let Some(limit) = self.background_for.filter(|limit| idle_for >= *limit) {
            if live.kept {
                tracing::info!(%thread, ?limit, "the background work of the idle harness ran past the limit");
            }
            return false;
        }
        let left = live.background();
        if left.is_empty() {
            if live.kept {
                tracing::info!(%thread, "the background work of the idle harness ended");
            }
            return false;
        }
        if !live.kept {
            live.kept = true;
            let processes: Vec<String> = left.iter().map(|left| format!("{} {}", left.pid, left.command)).collect();
            tracing::info!(
                %thread,
                processes = processes.join("; "),
                "keeping the idle harness while its last turn's background work runs"
            );
        }
        true
    }

    /// Tell which threads have messages in hand, waiting for a prompt or about to run one: the idle harness of such a
    /// thread is kept for its next prompt ([`BURST`], [`KEEP_FOR`]) rather than stopped for another thread's.
    pub fn set_in_hand(&self, threads: HashSet<ThreadId>) {
        let mut slots = self.slots();
        let mut in_hand = self.in_hand.locked();
        let released = in_hand.iter().any(|thread| !threads.contains(thread));
        for (thread, slot) in slots.iter_mut() {
            if let Slot::Ready(live) = slot
                && !threads.contains(thread)
            {
                live.turns = 0;
            }
        }
        *in_hand = threads;
        drop(in_hand);
        drop(slots);
        if released {
            self.changed.notify_waiters();
        }
    }

    /// Read the memory, if watched: whether it is low, which the colony is told. Recovering wakes the threads waiting
    /// for a harness under the lower cap.
    fn check_memory(&self) -> bool {
        let Some((gauge, cap)) = &self.pressure else { return false };
        let low = gauge.locked().check(chrono::Utc::now(), *cap);
        if let Some(workload) = &self.workload {
            let max_harnesses = u32::try_from(*cap).unwrap_or(u32::MAX);
            workload.set_wake_capacity(if low.is_some() { *cap } else { self.max_live });
            workload.set_memory_low(low.map(|low| ants_proto::MemoryLow {
                since: low.since,
                available: low.available,
                max_harnesses,
            }));
        }
        let was = self.memory_low.swap(low.is_some(), Ordering::Relaxed);
        if was && low.is_none() {
            self.changed.notify_waiters();
        }
        low.is_some()
    }

    /// The most harnesses alive at once now: fewer while memory is low.
    fn cap(&self) -> usize {
        match &self.pressure {
            Some((_, low_cap)) if self.memory_low.load(Ordering::Relaxed) => *low_cap,
            _ => self.max_live,
        }
    }

    /// Stop the idle harnesses at once, and each busy or starting one once its prompts end. A thread's next prompt
    /// starts a new harness, resuming its session, rather than run on one started before.
    pub fn restart(&self) -> Restarting {
        let mut slots = self.slots();
        self.restarts.fetch_add(1, Ordering::Relaxed);
        let idle: Vec<ThreadId> = slots
            .iter()
            .filter(|(_, slot)| matches!(slot, Slot::Ready(live) if live.busy == 0))
            .map(|(thread, _)| thread.clone())
            .collect();
        for thread in &idle {
            slots.remove(thread);
            tracing::info!(%thread, "stopping idle harness: restart");
        }
        let mut working: Vec<ThreadId> = slots.keys().cloned().collect();
        working.sort();
        drop(slots);
        for thread in &working {
            tracing::info!(%thread, "stopping harness once its prompt ends: restart");
        }
        self.changed.notify_waiters();
        Restarting { stopped: idle.len(), working }
    }

    /// A cancelled checkout releases its own starting slot. Evict a busy session before the next checkout
    /// can reuse it, since aborting the task closes its channel asynchronously.
    pub(crate) fn abort_prompt(&self, thread: &ThreadId) {
        let mut slots = self.slots();
        if let Some(Slot::Ready(live)) = slots.get(thread)
            && live.busy > 0
        {
            live.session.abort();
            slots.remove(thread);
        }
    }

    /// Stop every harness and wait for them to exit. Prompts still in flight end with an error.
    pub async fn shutdown(&self) {
        let slots = std::mem::take(&mut *self.slots());
        let sessions = slots.into_values().filter_map(|slot| match slot {
            Slot::Ready(live) => Arc::into_inner(live.session),
            Slot::Starting => None,
        });
        futures::future::join_all(sessions.map(Session::close)).await;
    }

    /// What the live harness of `thread` runs in the background now, including work started by its current turn.
    pub(crate) async fn background_for(&self, thread: &ThreadId) -> (Option<u64>, Vec<Background>) {
        let (harness, work) = match self.slots().get(thread) {
            Some(Slot::Ready(live)) => (live.number, live.session.work()),
            _ => return (None, Vec::new()),
        };
        let found = work.current().await;
        let mut left = match self.slots().get(thread) {
            Some(Slot::Ready(live)) if live.number == harness => live.background(),
            _ => return (Some(harness), found),
        };
        for process in found {
            if !left.iter().any(|known| (known.pid, known.start) == (process.pid, process.start)) {
                left.push(process);
            }
        }
        (Some(harness), left)
    }

    /// Remember the selected commands a live turn's `task_wait` saw. This does not arm the wait: its watch starts at
    /// the turn's end. If cancellation removed them before then, their prior observation still distinguishes that
    /// from an unseen command.
    pub(crate) fn remember_background(
        &self,
        thread: &ThreadId,
        harness: Option<u64>,
        on: Option<&str>,
        background: Vec<Background>,
    ) {
        if let Some(harness) = harness {
            self.declared_background.locked().insert(
                thread.clone(),
                DeclaredBackground { harness, on: on.map(str::to_owned), processes: background },
            );
        }
    }

    pub(crate) fn declared_background(&self, thread: &ThreadId, harness: u64, on: Option<&str>) -> Vec<Background> {
        self.declared_background
            .locked()
            .get(thread)
            .filter(|known| known.harness == harness && known.on.as_deref() == on)
            .map_or_default(|known| known.processes.clone())
    }

    pub(crate) fn forget_declared_background(&self, thread: &ThreadId, harness: u64) {
        let mut known = self.declared_background.locked();
        if known.get(thread).is_some_and(|known| known.harness == harness) {
            known.remove(thread);
        }
    }

    /// What the harnesses run in the background, read again first for those with no prompt in flight.
    pub async fn background(&self) -> Vec<Background> {
        let work = works(&self.slots(), |_| true);
        for work in work {
            work.reread().await;
        }
        let background = |slot: &Slot| match slot {
            Slot::Ready(live) => live.background(),
            Slot::Starting => Vec::new(),
        };
        self.slots().values().flat_map(background).collect()
    }

    pub fn live(&self) -> usize {
        self.slots().values().filter(|slot| matches!(slot, Slot::Ready(_))).count()
    }

    fn slots(&self) -> MutexGuard<'_, HashMap<ThreadId, Slot>> {
        self.slots.locked()
    }

    /// The thread's live session on `fallback`, a review's if `review`, busy until the lease drops; `human` for a
    /// human's message, which may stop a harness kept for an attempt parked on its background work. Tells `began` when
    /// the wait for it is over, before a harness starts.
    async fn checkout(
        &self,
        thread: &ThreadId,
        fallback: Option<usize>,
        (review, human): (bool, bool),
        (began, waiting): (Option<tokio::sync::oneshot::Sender<tokio::time::Instant>>, Option<CapacityReporter>),
        gate: Option<Arc<crate::tasks::gate::AttemptGate>>,
        admission: Option<&Admission<'_>>,
    ) -> Result<Lease<'_>> {
        let tell = |began: Option<tokio::sync::oneshot::Sender<_>>| {
            if let Some(began) = began {
                let _ = began.send(tokio::time::Instant::now());
            }
        };
        let mut waited = false;
        loop {
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();
            match self.claim(thread, fallback, review, human, gate.as_ref().map(|gate| gate.fence)) {
                Claim::Live(session, cwd, harness) => {
                    let lease = Lease { pool: self, thread: thread.clone(), session, cwd, rebuilt: false, harness };
                    if waited && let Some(before) = admission.and_then(|admission| admission.before_start) {
                        before().await?;
                    }
                    tell(began);
                    return Ok(lease);
                }
                Claim::Start => {
                    let _starting = Starting { pool: self, thread, done: false };
                    if waited && let Some(before) = admission.and_then(|admission| admission.before_start) {
                        before().await?;
                    }
                    tell(began);
                    let checkout_succeeded = admission.and_then(|admission| admission.checkout_succeeded);
                    return self.start(thread, fallback, review, gate, checkout_succeeded).await;
                }
                Claim::Reread(work) => {
                    waited = true;
                    for work in work {
                        work.reread().await;
                    }
                    *self.reread.locked() = Some(Instant::now());
                    if self.check_background() {
                        self.changed.notify_waiters();
                    }
                }
                Claim::Wait(until, reason) => {
                    waited = true;
                    if let Some(waiting) = &waiting {
                        waiting.send_if_modified(|known| (*known != reason).then(|| *known = reason).is_some());
                    }
                    if let Some(until) = until {
                        let _ = tokio::time::timeout_at(tokio::time::Instant::from_std(until), changed).await;
                    } else {
                        changed.await;
                    }
                }
            }
        }
    }

    fn claim(
        &self,
        thread: &ThreadId,
        fallback: Option<usize>,
        review: bool,
        human: bool,
        trail_fence: Option<u64>,
    ) -> Claim {
        let mut slots = self.slots();
        let restarts = self.restarts.load(Ordering::Relaxed);
        match slots.get_mut(thread) {
            Some(Slot::Ready(live))
                if live.session.is_alive()
                    && live.fallback == fallback
                    && live.review == review
                    && live.trail_fence == trail_fence
                    && live.restarts == restarts =>
            {
                live.busy += 1;
                live.turns += 1;
                live.kept = false;
                return Claim::Live(live.session.clone(), live.cwd.clone(), live.number);
            }
            // A dead harness with a prompt in flight is about to fail it; take over once it has.
            Some(Slot::Ready(Live { busy: 1.., .. }) | Slot::Starting) => return Claim::Wait(None, None),
            // Dead, idle on another harness or for another kind of prompt, or started before a restart.
            Some(Slot::Ready(_)) => {
                slots.remove(thread);
            }
            None => {}
        }
        let cap = self.cap();
        let now = Instant::now();
        if slots.len() >= cap
            && self.reread.locked().is_none_or(|read| now.saturating_duration_since(read) >= REREAD_AFTER)
        {
            let work = works(&slots, |_| true);
            if !work.is_empty() {
                return Claim::Reread(work);
            }
        }
        while slots.len() >= cap {
            if let Err((until, reason)) = self.evict_least_recently_used(&mut slots, human, now) {
                return Claim::Wait(until, Some(reason));
            }
        }
        slots.insert(thread.clone(), Slot::Starting);
        Claim::Start
    }

    /// Stop the least recently used harness that has no prompt in flight and is not kept: for the next prompt of its
    /// thread, which has messages in hand, for [`BURST`] prompts back to back, each time for [`KEEP_FOR`], or for its
    /// background work ([`Pool::holds`]). One with other background work goes last, and for a `human`'s
    /// message one an attempt is parked on after that. When there is none, fails with when the first kept
    /// one is no longer kept, if any is.
    fn evict_least_recently_used(
        &self,
        slots: &mut HashMap<ThreadId, Slot>,
        human: bool,
        now: Instant,
    ) -> Result<(), (Option<Instant>, ants_proto::WakeCapacityHold)> {
        use ants_proto::WakeCapacityHold;
        let in_hand = self.in_hand.locked();
        let mut oldest: Option<(&ThreadId, (bool, Instant))> = None;
        let mut parked: Option<(&ThreadId, (bool, Instant))> = None;
        let (mut kept_until, mut parked_until) = (None, None);
        let earliest = |known: Option<Instant>, until| Some(known.map_or(until, |known: Instant| known.min(until)));
        for (thread, slot) in slots.iter() {
            let Slot::Ready(live) = slot else { continue };
            if live.busy > 0 {
                continue;
            }
            let until = live.last_used + KEEP_FOR;
            if live.turns < BURST && until > now && in_hand.contains(thread) {
                kept_until = earliest(kept_until, until);
                continue;
            }
            let working =
                live.watch.as_ref().is_some_and(background::Watch::holds) || !live.session.background().is_empty();
            let key = (working, live.last_used);
            let candidate = match self.holds(live, working).filter(|(until, _)| *until > now) {
                Some((until, false)) => {
                    kept_until = earliest(kept_until, until);
                    continue;
                }
                Some((until, true)) => {
                    parked_until = earliest(parked_until, until);
                    &mut parked
                }
                None => &mut oldest,
            };
            if candidate.is_none_or(|(_, oldest)| key < oldest) {
                *candidate = Some((thread, key));
            }
        }
        let last_resort = parked.filter(|_| human && kept_until.is_none());
        let Some((oldest, (working, _))) = oldest.or(last_resort) else {
            let reason = if parked_until.is_some() {
                WakeCapacityHold::WatchedBackground
            } else {
                WakeCapacityHold::PoolAtCapacity
            };
            return Err((kept_until.into_iter().chain(parked_until).min(), reason));
        };
        let oldest = oldest.clone();
        if working && let Some(Slot::Ready(live)) = slots.get(&oldest) {
            let mut notices = self.interrupted.locked();
            let notice = notices.entry(oldest.clone()).or_default();
            notice.push_str("[ants] The daemon stopped this thread's harness to stay within the cap. Background commands running at shutdown may have been killed. Verify results before relying on them.\n");
            for job in live.background() {
                let _ = writeln!(notice, "PID {} {:?}", job.pid, job.command);
            }
            tracing::info!(thread = %oldest, "stopping harness to stay within the cap, with its background work");
        } else {
            tracing::info!(thread = %oldest, "stopping harness to stay within the cap");
        }
        slots.remove(&oldest);
        Ok(())
    }

    /// Until when the idle `live`, `working` in the background, is not stopped for another thread's prompt, and whether
    /// for an attempt parked on that work: up to [`Pool::keeping_background_for`] and [`PARKED_MAX`] after its last
    /// prompt. Else for [`KEEP_FOR`] after it, for an attempt to park. Not while memory is low.
    fn holds(&self, live: &Live, working: bool) -> Option<(Instant, bool)> {
        if !working || self.memory_low.load(Ordering::Relaxed) {
            return None;
        }
        let parked = live.watch.as_ref().is_some_and(background::Watch::holds);
        let limit = if parked { PARKED_MAX } else { KEEP_FOR };
        Some((live.last_used + self.background_for.map_or(limit, |most| most.min(limit)), parked))
    }

    /// The launch of `fallback`, `None` for the ant's own harness.
    fn launch_on(&self, fallback: Option<usize>) -> Result<&Launch> {
        match fallback {
            Some(i) => Ok(&self.fallbacks.get(i).with_context(|| format!("no fallback {i}"))?.1),
            None => Ok(&self.launch),
        }
    }

    /// The directory the thread's session works in, and the one its stored session was created in, `was`, when that is
    /// another: its review's checkouts while it has some, then `was` when that is `workdir`, even when threads get
    /// worktrees, then the thread's worktree when threads get one, else `workdir`.
    async fn directory(
        &self,
        thread: &ThreadId,
        workdir: &Path,
        was: Option<&Path>,
        checkout_succeeded: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(PathBuf, Option<PathBuf>)> {
        if let Some(dir) = self.checkouts.as_ref().and_then(|checkouts| checkouts.workdir(thread)) {
            return Ok((dir, None));
        }
        // A session created among a review's checkouts, since removed, goes on wherever the thread works.
        let reviewed = self.checkouts.as_ref().map(|checkouts| checkouts.review_dir(thread));
        let was = was.filter(|was| reviewed.as_deref() != Some(*was));
        let stays = was.is_some_and(|was| same_dir(was, workdir));
        let dir = match self.shared_worktrees() {
            Some(_) if stays => {
                tracing::info!(%thread, workdir = %workdir.display(), "the thread stays in the shared workdir");
                workdir.to_owned()
            }
            // Never in the workdir other threads share, which the worktree is there to keep them out of.
            Some(worktrees) => {
                if let Some(was) = was {
                    worktrees.gone(thread, was);
                }
                let _held = self.held.as_ref().map(|held| held.hold(thread));
                match worktrees.checkout_for_prompt(thread.clone()).await {
                    Ok(checkout) => {
                        if let Some(succeeded) = checkout_succeeded {
                            succeeded();
                        }
                        if let Some(recreated) = checkout.recreated {
                            self.recreated.locked().insert(thread.clone(), recreated.line());
                        }
                        checkout.cwd
                    }
                    Err(e) => {
                        tracing::warn!(%thread, error = format!("{e:#}"), "the thread's git worktree failed; its message waits");
                        let host = crate::worktrees::HostFailure::of(&e);
                        return Err(e.context(WorktreeFailed(host)));
                    }
                }
            }
            None => workdir.to_owned(),
        };
        let left = was.filter(|was| !same_dir(was, &dir)).map(Path::to_owned);
        Ok((dir, left))
    }

    /// Start the harness of a thread claimed as [`Slot::Starting`] on `fallback`, for a review if `review`, resuming
    /// its stored session unless that last ran in another harness or in a directory the thread no longer works in
    /// ([`Pool::directory`]).
    async fn start(
        &self,
        thread: &ThreadId,
        fallback: Option<usize>,
        review: bool,
        gate: Option<Arc<crate::tasks::gate::AttemptGate>>,
        checkout_succeeded: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Lease<'_>> {
        let mut starting = Starting { pool: self, thread, done: false };
        let restarts = self.restarts.load(Ordering::Relaxed);
        let launch = self.launch_on(fallback)?;
        let reviewing;
        let launch = if review {
            reviewing = launch
                .for_review()
                .with_context(|| format!("not reviewing: {}", launch.unheld_review().unwrap_or_default()))?;
            &reviewing
        } else {
            launch
        };
        let harness = launch.harness_name();
        let stored = self.store.get(thread).await?;
        let moved = stored.as_ref().is_some_and(|stored| stored.harness != harness);
        let cloned = stored.as_ref().is_some_and(|stored| stored.cloned);
        let arrived = self.arrived.is_some() && stored.as_ref().is_some_and(|stored| stored.arrived != self.arrived);
        // Where a session left on another machine worked says nothing about this one.
        let was = stored.as_ref().filter(|_| !arrived).map(|stored| stored.cwd.as_path());
        let (cwd, left) = self.directory(thread, launch.cwd(), was, checkout_succeeded).await?;
        let resume = stored
            .as_ref()
            .filter(|_| !moved && !cloned && !arrived && left.is_none())
            .map(|stored| stored.session.clone());
        let trail_fence = gate.as_ref().map(|gate| gate.fence);
        let launch = launch.for_thread(thread).in_dir(cwd.clone()).with_trail_gate(gate);
        let session = if arrived {
            Session::start_over(&launch, Rebuild::Arrived).await?
        } else if moved {
            Session::start_over(&launch, Rebuild::Moved).await?
        } else if cloned {
            Session::start_over(&launch, Rebuild::Cloned).await?
        } else if let Some(left) = left {
            tracing::info!(%thread, left = %left.display(), cwd = %cwd.display(), "the session starts over in another directory");
            Session::start_over(&launch, Rebuild::Relocated(left)).await?
        } else {
            Session::start(&launch, resume.clone()).await?
        };
        if let Some(workload) = self.workload.as_ref().filter(|_| fallback.is_none()) {
            workload.set_agent(session.agent().cloned());
        }
        match &resume {
            Some(old) if *old == session.id() => tracing::info!(%thread, session = %old, "resumed harness session"),
            _ => tracing::info!(%thread, session = %session.id(), "started harness session"),
        }
        let lost = resume.as_ref().is_some_and(|old| *old != session.id());
        if let Some(lifecycle) = self.lifecycle.as_ref().filter(|_| lost) {
            lifecycle.emit(EventKind::SessionLost, Some(thread)).await;
            lifecycle.emit(EventKind::SessionRebuilt { reason: Rebuilt::Lost }, Some(thread)).await;
        }
        // A session resumed among a review's checkouts keeps the directory it was created in.
        let resumed = resume.is_some() && !lost;
        let created_in = stored.filter(|_| resumed).map_or_else(|| cwd.clone(), |stored| stored.cwd);
        // Stored on every start, so the key of a thread still in use does not age out. Losing it only costs the
        // thread its history after the next stop, so the prompt goes ahead.
        let stored = Stored {
            session: session.id(),
            harness: harness.to_owned(),
            cwd: created_in,
            cloned: false,
            arrived: self.arrived,
        };
        if let Err(e) = self.store.put(thread, stored).await {
            tracing::warn!(%thread, error = format!("{e:#}"), "storing the session of the thread");
        }
        let session = Arc::new(session);
        let (running, last_used) = (session.clone(), Instant::now());
        let number = self.harnesses.fetch_add(1, Ordering::Relaxed) + 1;
        let live = Live {
            watch: None,
            session: running,
            cwd: cwd.clone(),
            fallback,
            review,
            trail_fence,
            last_used,
            busy: 1,
            restarts,
            turns: 1,
            number,
            kept: false,
        };
        self.slots().insert(thread.clone(), Slot::Ready(live));
        starting.done = true;
        Ok(Lease { pool: self, thread: thread.clone(), session, cwd, rebuilt: lost, harness: number })
    }
}

/// What the harnesses of `slots` with no prompt in flight that `of` picks run in the background, to read it again.
fn works(slots: &HashMap<ThreadId, Slot>, of: impl Fn(&Live) -> bool) -> Vec<Work> {
    let idle = slots.values().filter_map(|slot| match slot {
        Slot::Ready(live) if live.busy == 0 && of(live) => Some(live.session.work()),
        _ => None,
    });
    idle.collect()
}

/// Whether `a` and `b` are one directory, however spelled.
fn same_dir(a: &Path, b: &Path) -> bool {
    a == b || matches!((a.canonicalize(), b.canonicalize()), (Ok(a), Ok(b)) if a == b)
}

/// A prompt in flight on a thread's session.
struct Lease<'a> {
    pool: &'a Pool,
    thread: ThreadId,
    session: Arc<Session>,
    /// The directory its harness works in.
    cwd: PathBuf,
    /// Whether the session was started anew, the harness having lost the stored one.
    rebuilt: bool,
    /// The harness's number ([`Pool::harnesses`]).
    harness: u64,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut slots = self.pool.slots();
        if let Some(Slot::Ready(live)) = slots.get_mut(&self.thread)
            && Arc::ptr_eq(&live.session, &self.session)
        {
            live.busy -= 1;
            live.last_used = Instant::now();
            if live.busy == 0 && live.restarts != self.pool.restarts.load(Ordering::Relaxed) {
                tracing::info!(thread = %self.thread, "stopping harness after its prompt: restart");
                slots.remove(&self.thread);
            }
        }
        drop(slots);
        self.pool.changed.notify_waiters();
        if let Some(worktrees) = self.pool.shared_worktrees().filter(|worktrees| worktrees.holds(&self.cwd))
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let thread = self.thread.clone();
            runtime.spawn(async move { worktrees.touched(&thread).await });
        }
    }
}

/// Frees the slot of a harness that failed to start, or whose start was cancelled.
struct Starting<'a> {
    pool: &'a Pool,
    thread: &'a ThreadId,
    done: bool,
}

impl Drop for Starting<'_> {
    fn drop(&mut self) {
        if !self.done {
            let mut slots = self.pool.slots();
            if matches!(slots.get(self.thread), Some(Slot::Starting)) {
                slots.remove(self.thread);
            }
        }
        self.pool.changed.notify_waiters();
    }
}

mod background;
pub use background::{BackgroundEnd, BackgroundTell};

#[cfg(test)]
pub(crate) mod fake;

#[cfg(test)]
mod tests;
