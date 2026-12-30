//! The daemon-wide sweep of the worktrees of threads: which are removed, which are kept and why.
//!
//! One [`Sweeper`] serves the daemon process. Each ant it serves registers itself (`Sweeper::register`) while it
//! serves, and one loop ([`Sweeper::run`]) sweeps every registered ant's worktrees, `INITIAL_SWEEP_DELAY` after start
//! and then every `SWEEP_EVERY`. No sweep overlaps another, and none holds a lock of the worktrees while it measures,
//! fetches or reads the board: only a removal does, checking the worktree again (`Worktrees::remove_verified`).
//!
//! A sweep goes through five steps:
//!
//! 1. **Classify** each worktree on disk. Work in flight on its thread (a message in hand, a harness starting, a prompt
//!    running, background work watched or still running), a live attempt of the thread or of a task another live wait
//!    waits on, and a task lost or stalled that stays with the ant all keep a worktree: never removed, nor evicted for the
//!    cap or the disk floor. So does a board that could not be read: the sweep is closed on any doubt.
//!    A task's ended attempt (the task done or failed, or no longer the ant's), a thread with no task idle for
//!    `NO_TASK_IDLE_AFTER` and a thread whose session expired are removed when nothing would be lost
//!    (`Worktrees::verify`); another thread with no task stays while it is young.
//! 2. **Targets**: while a file system has less free than its floor ([`Settings`]), delete the cargo `target/` directory
//!    of the worktrees of threads with no work in flight, no live attempt and no task staying with the ant (young, idle
//!    or kept for what they hold), the idlest first across the ants on it, the free space read again after each. Only a
//!    real directory the repository ignores and tracks nothing in, in which nothing was written for `target_idle`: a
//!    recent write is the only sign of a build taken, no process listing counts as one. None of an ant whose board
//!    could not be read. The source, the `.git` file and the branch stay. The same floor reclaims Cargo targets in
//!    Copilot review session checkouts when `copilot_sessions` is on and no process of the daemon's user works in the
//!    session or holds a live PID in its `inuse.*` markers (macOS and Linux). External checkouts routed to the default
//!    scratch root go before worktree targets: matching markers, no recent writes or held locks, and no checkout or
//!    target process; a confirmed gone checkout skips only its process scan, and overrides are never swept.
//! 3. **Remove** eligible worktrees, then delete the branches left without a worktree.
//! 4. **Cap**: while an ant's worktrees take more than its `worktree_cap`, remove those of young threads with nothing to
//!    lose, the idlest first.
//! 5. **Floor**: while a file system is still below its floor, the same across every ant of the daemon whose worktrees
//!    are on it, the free space read again after each removal.
//!
//! What a sweep found is kept for `ants doctor` in each ant's `worktrees.json` ([`super::state`]).

mod board;
mod link;
mod scratch;
mod sessions;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use ants_proto::{Link, Task, TaskId, ThreadId, UserId};
use anyhow::bail;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer};

pub use self::board::{Board, Queue};
pub use self::link::{Answers, Link as ThreadsLink, SessionState, Threads, channel};
use super::disk;
use super::state::{DiskFloor, Kind, Worktree};
use super::verify::{Evidence, PrChecks};
use super::{Fetched, Outcome, Verdict, Worktrees, processes};
use crate::sync::MutexExt as _;

/// How long after start the first sweep waits, so the ants of a daemon register, connect and settle the attempts they
/// held before it looks at their worktrees.
pub const INITIAL_SWEEP_DELAY: Duration = Duration::from_secs(30);

/// How often worktrees are swept.
pub const SWEEP_EVERY: Duration = Duration::from_mins(15);

/// How long a thread with no task is left idle before its worktree goes, its session kept.
pub const NO_TASK_IDLE_AFTER: Duration = Duration::from_hours(7 * 24);

/// The default share of a file system that must stay free, in whole percent: build outputs and then worktrees go,
/// idlest first, while less is.
pub const DEFAULT_DISK_FLOOR_PERCENT: u8 = 15;

/// The default of how long nothing must be written in a worktree's `target/` before the sweep deletes it for room.
pub const DEFAULT_TARGET_IDLE: Duration = Duration::from_hours(1);

/// The `[worktree_sweep]` table of the config file: the floor the free space of the worktrees' disk is held at, and how
/// long a build output stays unwritten before it may go for room.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    /// The share of the file system kept free, in whole percent.
    pub disk_floor_percent: u8,
    /// Bytes kept free besides the share, when set: the floor is whichever asks more.
    #[serde(deserialize_with = "size")]
    pub disk_floor: Option<u64>,
    /// How long nothing must be written in a worktree's `target/` before it is deleted for room.
    #[serde(deserialize_with = "ants_proto::duration::deserialize")]
    pub target_idle: Duration,
    /// Also reclaim Cargo outputs in the machine user's Copilot review sessions; off unless explicitly enabled.
    pub copilot_sessions: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            disk_floor_percent: DEFAULT_DISK_FLOOR_PERCENT,
            disk_floor: None,
            target_idle: DEFAULT_TARGET_IDLE,
            copilot_sessions: false,
        }
    }
}

impl Settings {
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.disk_floor_percent > 99 {
            bail!("[worktree_sweep] disk_floor_percent is {}; it takes 0 to 99", self.disk_floor_percent);
        }
        if self.disk_floor == Some(0) {
            bail!("[worktree_sweep] disk_floor is 0; it must be above 0 when set");
        }
        if self.target_idle.is_zero() {
            bail!("[worktree_sweep] target_idle is 0; a build output must be left unwritten for some time");
        }
        Ok(())
    }

    /// The floor the free space is held at.
    pub fn floor(&self) -> disk::Floor {
        disk::Floor { percent: self.disk_floor_percent, bytes: self.disk_floor }
    }

    /// The strictest floor and longest idle time; external sessions are permitted only when all agree.
    #[must_use]
    pub fn strictest(self, other: Self) -> Self {
        Self {
            disk_floor_percent: self.disk_floor_percent.max(other.disk_floor_percent),
            disk_floor: self.disk_floor.max(other.disk_floor),
            target_idle: self.target_idle.max(other.target_idle),
            copilot_sessions: self.copilot_sessions && other.copilot_sessions,
        }
    }
}

fn size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    crate::monitoring::storage::deserialize_size(deserializer).map(Some)
}

/// How long a size measured stands, for a thread with no work since.
const SIZE_STANDS: chrono::Duration = chrono::Duration::hours(1);

/// What an ant gives the sweeper to sweep its worktrees.
pub(crate) struct Ant {
    pub ant: UserId,
    pub worktrees: Arc<Worktrees>,
    /// What the ant's harness pool answers.
    pub threads: Arc<dyn Threads>,
    /// The task board and a key of the connection it is read over, so ants of one connection share one read of the queue
    /// in a sweep; none on a bus without it, where no thread has a task.
    pub board: Option<(String, Arc<dyn Board>)>,
    /// How a pull request the task does not record merged is checked.
    pub checks: Option<PrChecks>,
    /// The ant's `worktree_cap`, in bytes.
    pub cap: u64,
    /// The file's `[worktree_sweep]` table.
    pub sweep: Settings,
}

/// The sweeper of the daemon's worktrees; clones share it.
#[derive(Clone)]
pub struct Sweeper(Arc<Shared>);

#[derive(Default)]
struct Shared {
    ants: Mutex<Vec<(u64, Arc<Ant>)>>,
    next: AtomicU64,
    /// Held for the length of a sweep, so none overlaps another.
    sweeping: tokio::sync::Mutex<()>,
    /// What reads the space of a file system, the system's unless a test stands one in.
    space: Option<SpaceOf>,
    /// What reads process directories, the system's unless a test stands one in.
    processes: Option<ProcessScan>,
    /// The Copilot review sessions whose checkouts may hold cargo outputs, when their home exists.
    sessions: Option<Sessions>,
    /// The default scratch root; an explicitly overridden shell target root is never swept.
    scratch: Option<PathBuf>,
}

type SpaceOf = Arc<dyn Fn(&Path) -> std::io::Result<disk::Space> + Send + Sync>;
type ProcessScan = Arc<dyn Fn(&Path, &[(i32, u64)]) -> std::io::Result<Option<i32>> + Send + Sync>;
type UsingSessions = Arc<dyn Fn(&Path) -> std::io::Result<HashSet<OsString>> + Send + Sync>;
type SessionPid = Arc<dyn Fn(u32) -> std::io::Result<bool> + Send + Sync>;

struct Sessions {
    root: PathBuf,
    using: Option<UsingSessions>,
    pid: Option<SessionPid>,
}

impl Default for Sweeper {
    fn default() -> Self {
        Self(Arc::new(Shared {
            sessions: std::env::home_dir().map(|home| Sessions {
                root: home.join(".copilot/session-state"),
                using: None,
                pid: None,
            }),
            scratch: scratch::root(),
            ..Shared::default()
        }))
    }
}

/// An ant registered with the sweeper, until dropped.
pub struct Registration {
    shared: Weak<Shared>,
    id: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.upgrade() {
            shared.ants.locked().retain(|(id, _)| *id != self.id);
        }
    }
}

/// What a sweep did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// The worktrees removed, by ant and thread.
    pub removed: Vec<(UserId, ThreadId)>,
    /// The worktrees whose `target/` was deleted for room, by ant and thread.
    pub targets: Vec<(UserId, ThreadId)>,
    /// The cargo outputs deleted from checkouts in Copilot review sessions.
    pub session_targets: Vec<PathBuf>,
    /// External Cargo outputs deleted from the default scratch target root.
    pub scratch_targets: Vec<PathBuf>,
}

impl Sweeper {
    /// A sweeper reading the space of file systems with `space`, which a test controls.
    #[cfg(test)]
    pub(crate) fn reading_space(space: impl Fn(&Path) -> std::io::Result<disk::Space> + Send + Sync + 'static) -> Self {
        let shared = Shared { space: Some(Arc::new(space)), ..Shared::default() };
        #[cfg(windows)]
        let shared = Shared { processes: Some(Arc::new(|_, _| Ok(None))), ..shared };
        Self(Arc::new(shared))
    }

    /// A sweeper reading process directories with `scan`, which a test controls.
    #[cfg(test)]
    pub(crate) fn with_processes(
        mut self,
        scan: impl Fn(&Path, &[(i32, u64)]) -> std::io::Result<Option<i32>> + Send + Sync + 'static,
    ) -> Self {
        Arc::get_mut(&mut self.0).unwrap().processes = Some(Arc::new(scan));
        self
    }

    /// A sweeper that also looks at Copilot sessions under `root`; `using` stands in for the host's process table.
    #[cfg(test)]
    fn with_sessions(
        self,
        root: PathBuf,
        using: impl Fn(&Path) -> std::io::Result<HashSet<OsString>> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(Shared {
            space: self.0.space.clone(),
            processes: self.0.processes.clone(),
            sessions: Some(Sessions { root, using: Some(Arc::new(using)), pid: None }),
            scratch: self.0.scratch.clone(),
            ..Shared::default()
        }))
    }

    #[cfg(test)]
    fn with_scratch(self, root: PathBuf) -> Self {
        Self(Arc::new(Shared {
            space: self.0.space.clone(),
            processes: self.0.processes.clone(),
            sessions: self.0.sessions.as_ref().map(|sessions| Sessions {
                root: sessions.root.clone(),
                using: sessions.using.clone(),
                pid: sessions.pid.clone(),
            }),
            scratch: Some(root),
            ..Shared::default()
        }))
    }

    #[cfg(test)]
    fn with_session_pid(self, pid: impl Fn(u32) -> std::io::Result<bool> + Send + Sync + 'static) -> Self {
        let sessions = self.0.sessions.as_ref().map(|sessions| Sessions {
            root: sessions.root.clone(),
            using: sessions.using.clone(),
            pid: Some(Arc::new(pid) as SessionPid),
        });
        Self(Arc::new(Shared {
            space: self.0.space.clone(),
            processes: self.0.processes.clone(),
            sessions,
            scratch: self.0.scratch.clone(),
            ..Shared::default()
        }))
    }

    /// Sweep the worktrees of `ant` with the others', until the registration is dropped. Registered again, as after a
    /// reload, the ant is swept once: the newest registration of an ant is the one that counts.
    pub(crate) fn register(&self, ant: Ant) -> Registration {
        let id = self.0.next.fetch_add(1, Ordering::Relaxed);
        self.0.ants.locked().push((id, Arc::new(ant)));
        Registration { shared: Arc::downgrade(&self.0), id }
    }

    /// Sweep every `SWEEP_EVERY`, the first after `INITIAL_SWEEP_DELAY`. Never returns.
    pub async fn run(&self) -> Infallible {
        tokio::time::sleep(INITIAL_SWEEP_DELAY).await;
        let mut tick = tokio::time::interval(SWEEP_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let report = self.sweep_once().await;
            if !report.removed.is_empty()
                || !report.targets.is_empty()
                || !report.session_targets.is_empty()
                || !report.scratch_targets.is_empty()
            {
                let (removed, targets, session_targets, scratch_targets) = (
                    report.removed.len(),
                    report.targets.len(),
                    report.session_targets.len(),
                    report.scratch_targets.len(),
                );
                tracing::info!(removed, targets, session_targets, scratch_targets, "swept the worktrees of threads");
            }
        }
    }

    /// The registered ants, the newest registration of each.
    fn registered(&self) -> Vec<Arc<Ant>> {
        let mut ants: Vec<Arc<Ant>> = Vec::new();
        for (_, ant) in self.0.ants.locked().iter().rev() {
            if ants.iter().all(|seen| seen.ant != ant.ant) {
                ants.push(ant.clone());
            }
        }
        ants.reverse();
        ants
    }

    /// One sweep of every registered ant's worktrees, after any other ends.
    pub async fn sweep_once(&self) -> Report {
        let _sweeping = self.0.sweeping.lock().await;
        let ants = self.registered();
        let mut sweep = Sweep::new(
            &ants,
            self.0.space.clone(),
            self.0.processes.clone(),
            self.0.sessions.as_ref(),
            self.0.scratch.as_deref(),
        );
        sweep.classify().await;
        sweep.measure().await;
        sweep.reclaim_targets().await;
        sweep.reclaim().await;
        sweep.enforce_caps().await;
        sweep.reclaim_targets().await;
        sweep.enforce_floor().await;
        sweep.persist().await;
        Report {
            removed: sweep.removed,
            targets: sweep.targets,
            session_targets: sweep.session_targets,
            scratch_targets: sweep.scratch_targets,
        }
    }
}

/// What a worktree is to the sweep.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Class {
    /// Work is in flight, or a live attempt or wait needs it.
    Live,
    /// Its task is lost or stalled and stays with the ant for the next attempt.
    Owned,
    /// Not known to be safe: why.
    Unsure(String),
    /// Removed once nothing would be lost by it.
    Idle(&'static str),
    /// A thread with no task, idle for less than `NO_TASK_IDLE_AFTER`, its session alive: removed only to make room.
    Young,
    /// Checked and kept: what would be lost.
    Kept(String),
}

struct Row {
    ant: usize,
    thread: ThreadId,
    path: PathBuf,
    task: Option<Task>,
    last_active: DateTime<Utc>,
    size: u64,
    size_at: Option<DateTime<Utc>>,
    class: Class,
    gone: bool,
}

struct Sweep<'a> {
    ants: &'a [Arc<Ant>],
    now: DateTime<Utc>,
    rows: Vec<Row>,
    /// The queue of each connection, read once: or why it could not be.
    queues: HashMap<String, Result<Queue, String>>,
    /// Fetch once per registration. Ants sharing a repository can have different Git credentials.
    fetched: HashMap<usize, Fetched>,
    /// Owners can fetch separately but share one warning per repository and remote.
    warned: HashMap<PathBuf, HashSet<String>>,
    /// The pull requests the tasks of each ant link, or none when a task could not be read.
    linked: Vec<Option<HashSet<String>>>,
    floors: Vec<Option<DiskFloor>>,
    removed: Vec<(UserId, ThreadId)>,
    targets: Vec<(UserId, ThreadId)>,
    session_targets: Vec<PathBuf>,
    scratch_targets: Vec<PathBuf>,
    space: Option<SpaceOf>,
    processes: Option<ProcessScan>,
    sessions: Option<&'a Sessions>,
    scratch: Option<&'a Path>,
}

/// The ants whose worktrees are on one file system, and the settings held there: the strictest of theirs.
struct Volume {
    ants: Vec<usize>,
    settings: Settings,
}

impl<'a> Sweep<'a> {
    fn new(
        ants: &'a [Arc<Ant>],
        space: Option<SpaceOf>,
        processes: Option<ProcessScan>,
        sessions: Option<&'a Sessions>,
        scratch: Option<&'a Path>,
    ) -> Self {
        Self {
            space,
            processes,
            sessions,
            scratch,
            ants,
            now: Utc::now(),
            rows: Vec::new(),
            queues: HashMap::new(),
            fetched: HashMap::new(),
            warned: HashMap::new(),
            linked: vec![Some(HashSet::new()); ants.len()],
            floors: vec![None; ants.len()],
            removed: Vec::new(),
            targets: Vec::new(),
            session_targets: Vec::new(),
            scratch_targets: Vec::new(),
        }
    }

    /// Classify the worktrees on disk of every ant.
    async fn classify(&mut self) {
        for index in 0..self.ants.len() {
            let ant = self.ants[index].clone();
            let threads = ant.worktrees.threads();
            if threads.is_empty() {
                continue;
            }
            let backfill = self.backfill(&ant, &threads).await;
            let state = ant.worktrees.state().snapshot();
            for thread in threads {
                let known = state.worktrees.get(&thread);
                let (task_id, checked) = (known.and_then(|w| w.task.clone()), known.is_some_and(|w| w.task_checked));
                let recorded = known.and_then(|w| w.last_active_at);
                let sized = known.and_then(|w| Some((w.size_bytes?, w.size_at?)));
                let path = ant.worktrees.path(&thread);
                let mtime = || std::fs::metadata(&path).and_then(|m| m.modified()).ok().map(DateTime::<Utc>::from);
                let mut row = Row {
                    ant: index,
                    thread: thread.clone(),
                    path: path.clone(),
                    task: None,
                    last_active: recorded.or_else(mtime).unwrap_or(self.now),
                    size: 0,
                    size_at: None,
                    class: Class::Live,
                    gone: false,
                };
                if let Some((bytes, at)) = sized {
                    let stands = self.now - at < SIZE_STANDS && recorded.is_none_or(|active| at >= active);
                    if stands {
                        (row.size, row.size_at) = (bytes, Some(at));
                    }
                }
                row.class = match (checked, &backfill) {
                    (false, Err(why)) if ant.board.is_some() => {
                        self.note_unread(index);
                        Class::Unsure(why.clone())
                    }
                    _ => self.classify_thread(&ant, &mut row, task_id.as_ref()).await,
                };
                if row.class == Class::Live {
                    // Work may have changed what it takes since it was measured.
                    (row.size, row.size_at) = (0, None);
                }
                self.rows.push(row);
            }
        }
    }

    /// Look for the task of the threads of `ant` the state file never looked a task up for, among all the tasks, once:
    /// the file is missing or from before the file was kept. Err: why they could not be looked up.
    async fn backfill(&mut self, ant: &Ant, threads: &[ThreadId]) -> Result<(), String> {
        let state = ant.worktrees.state();
        let snapshot = state.snapshot();
        let unchecked: Vec<&ThreadId> =
            threads.iter().filter(|t| !snapshot.worktrees.get(*t).is_some_and(|w| w.task_checked)).collect();
        let Some((_, board)) = ant.board.as_ref().filter(|_| !unchecked.is_empty()) else { return Ok(()) };
        let found = board.threads_of(&ant.ant).await.map_err(|e| format!("could not read the tasks: {e:#}"))?;
        let by_thread: HashMap<&ThreadId, &TaskId> = found.iter().map(|(thread, task)| (thread, task)).collect();
        for thread in unchecked {
            match by_thread.get(thread) {
                Some(task) => drop(state.record_task(thread, task)),
                None => state.note_new(thread),
            }
        }
        state.save_or_warn().await;
        Ok(())
    }

    /// What the worktree of `row` is to the sweep, given the task the state file noted for its thread.
    async fn classify_thread(&mut self, ant: &Ant, row: &mut Row, task_id: Option<&TaskId>) -> Class {
        let thread = row.thread.clone();
        match ant.threads.working(&thread).await {
            Some(false) => {}
            Some(true) => return Class::Live,
            None => return Class::Unsure("its ant's harness pool could not be asked".to_owned()),
        }
        let mut task = None;
        let mut queue = None;
        if let Some((key, board)) = &ant.board {
            let read = match self.queues.get(key) {
                Some(read) => read.clone(),
                None => {
                    let read = board.queue().await.map(|entries| Queue::of(&entries)).map_err(|e| format!("{e:#}"));
                    self.queues.insert(key.clone(), read.clone());
                    read
                }
            };
            match read {
                Ok(read) => queue = Some(read),
                Err(why) => {
                    self.note_unread(row.ant);
                    return Class::Unsure(format!("could not read the task queue: {why}"));
                }
            }
            if queue.as_ref().is_some_and(|q| q.attempts.contains(&(ant.ant.clone(), thread.clone()))) {
                return Class::Live;
            }
            if let Some(id) = task_id {
                match board.task(id).await {
                    Ok(found) => task = found,
                    Err(e) => {
                        self.note_unread(row.ant);
                        return Class::Unsure(format!("could not read task {id}: {e:#}"));
                    }
                }
            }
        }
        if let Some(task) = task {
            let class = task_class(ant, &thread, &task, queue.as_ref());
            for link in &task.links {
                if let (Link::PullRequest { url, .. }, Some(linked)) = (link, &mut self.linked[row.ant]) {
                    linked.insert(url.clone());
                }
            }
            row.task = Some(task);
            return class;
        }
        match ant.threads.session(&thread).await {
            SessionState::Gone => Class::Idle("its session expired"),
            SessionState::Unknown => Class::Unsure("its session could not be read".to_owned()),
            SessionState::Kept { at } => {
                row.last_active = row.last_active.max(at.unwrap_or(row.last_active));
                let idle = (self.now - row.last_active).to_std().unwrap_or_default();
                if idle >= NO_TASK_IDLE_AFTER { Class::Idle("idle for 7 days") } else { Class::Young }
            }
        }
    }

    /// Note that a task of `ant` could not be read, so the pull requests the tasks link are not all known, nor is any
    /// worktree of the ant's known to be free of a live attempt: none loses its `target/`.
    fn note_unread(&mut self, ant: usize) {
        self.linked[ant] = None;
    }

    /// Measure the worktrees whose size is not known to stand.
    async fn measure(&mut self) {
        for row in &mut self.rows {
            if row.size_at.is_some() {
                continue;
            }
            match disk::measure(row.path.clone()).await {
                Ok(usage) => (row.size, row.size_at) = (usage.bytes, Some(self.now)),
                Err(e) => tracing::warn!(thread = %row.thread, error = %e, "measuring a thread's worktree"),
            }
        }
    }

    /// Remove the worktrees of ended attempts, idle threads and expired sessions that nothing would be lost by, and
    /// delete the branches left without a worktree.
    async fn reclaim(&mut self) {
        for i in 0..self.rows.len() {
            if matches!(self.rows[i].class, Class::Idle(_)) {
                self.remove(i).await;
            }
        }
        for ant in self.ants {
            ant.worktrees
                .prune_orphans(async |thread: &ThreadId| match ant.threads.session(thread).await {
                    SessionState::Gone => {
                        ant.threads.expired(thread).await;
                        true
                    }
                    _ => false,
                })
                .await;
        }
    }

    /// Check the worktree of row `i` and remove it when nothing would be lost, else keep it, saying why. True when it
    /// was removed.
    async fn remove(&mut self, i: usize) -> bool {
        let ant = self.ants[self.rows[i].ant].clone();
        let thread = self.rows[i].thread.clone();
        let owner = self.rows[i].ant;
        let fetched = match self.fetched.get(&owner) {
            Some(fetched) => fetched.clone(),
            None => {
                let env = ant.checks.as_ref().map(|checks| &checks.env);
                let warned = self.warned.entry(ant.worktrees.common().to_owned()).or_default();
                let fetched = ant.worktrees.fetch_remotes_with(env, warned).await;
                self.fetched.insert(owner, fetched.clone());
                fetched
            }
        };
        let evidence = Evidence { fetched: &fetched, task: self.rows[i].task.as_ref(), checks: ant.checks.as_ref() };
        let verified = match ant.worktrees.verify(&thread, &evidence).await {
            Verdict::Safe(verified) => verified,
            Verdict::Kept(why) => {
                tracing::info!(ant = %ant.ant, %thread, why, "keeping the thread's worktree: it holds work");
                self.rows[i].class = Class::Kept(why);
                return false;
            }
        };
        let harnesses = ant.threads.harnesses(&thread).await;
        let check = match harnesses {
            Some(harnesses) => self.processes_in(&self.rows[i].path, &harnesses).await,
            None => Err(processes::unavailable("its ant's harness processes could not be asked")),
        };
        if let Err(why) = check {
            tracing::info!(ant = %ant.ant, %thread, why, "keeping the thread's worktree");
            self.rows[i].class = Class::Kept(why);
            return false;
        }
        ant.threads.refresh_background(&thread).await;
        let harnesses = Mutex::new(None);
        let scan = self.processes.clone();
        let release = async |thread: &ThreadId| {
            *harnesses.locked() = ant.threads.harnesses(thread).await;
            let available = harnesses.locked().is_some();
            if available { ant.threads.release(thread).await } else { true }
        };
        let guard = async |path: &Path| {
            let harnesses = harnesses.locked().clone();
            let Some(harnesses) = harnesses else {
                return Err(processes::unavailable("its ant's harness processes could not be asked"));
            };
            scan_processes(path, &harnesses, scan).await
        };
        match ant.worktrees.remove_verified(&thread, &verified, release, guard).await {
            Ok(Outcome::Removed) => {
                ant.worktrees.state().forget_worktree(&thread);
                if ant.threads.session(&thread).await == SessionState::Gone {
                    ant.threads.expired(&thread).await;
                }
                self.rows[i].gone = true;
                self.removed.push((ant.ant.clone(), thread));
                true
            }
            Ok(Outcome::Kept(why)) => {
                tracing::info!(ant = %ant.ant, %thread, why, "keeping the thread's worktree");
                self.rows[i].class = Class::Kept(why);
                false
            }
            Err(e) => {
                tracing::warn!(ant = %ant.ant, %thread, error = format!("{e:#}"), "removing the thread's worktree");
                self.rows[i].class = Class::Kept(format!("could not be removed: {e:#}"));
                false
            }
        }
    }

    /// Check outside the worktree lock, as well as immediately before deleting it under both locks.
    async fn processes_in(&self, path: &Path, harnesses: &[(i32, u64)]) -> Result<(), String> {
        scan_processes(path, harnesses, self.processes.clone()).await
    }

    /// The rows still to evict for room, of the ants `of` tells, the idlest thread first.
    fn evictable(&self, of: impl Fn(usize) -> bool) -> Vec<usize> {
        let mut rows: Vec<usize> = (0..self.rows.len())
            .filter(|&i| !self.rows[i].gone && self.rows[i].class == Class::Young && of(self.rows[i].ant))
            .collect();
        rows.sort_by_key(|&i| {
            (self.rows[i].last_active, self.ants[self.rows[i].ant].ant.clone(), self.rows[i].thread.clone())
        });
        rows
    }

    fn total(&self, ant: usize) -> u64 {
        self.rows.iter().filter(|row| row.ant == ant && !row.gone).map(|row| row.size).sum()
    }

    /// Remove the worktrees of young threads, the idlest first, of each ant whose worktrees take more than its cap,
    /// until they do not.
    async fn enforce_caps(&mut self) {
        for index in 0..self.ants.len() {
            let cap = self.ants[index].cap;
            if self.total(index) <= cap {
                continue;
            }
            for i in self.evictable(|ant| ant == index) {
                if self.total(index) <= cap {
                    break;
                }
                self.remove(i).await;
            }
        }
    }

    /// The file systems the ants' worktrees are on; an ant whose disk cannot be read is left out, with a warning.
    fn volumes(&self) -> Vec<Volume> {
        let mut volumes: HashMap<String, Volume> = HashMap::new();
        for (index, ant) in self.ants.iter().enumerate() {
            match space_at(self.space.as_ref(), ant.worktrees.dir()) {
                Ok(space) => {
                    let volume =
                        volumes.entry(space.volume).or_insert_with(|| Volume { ants: Vec::new(), settings: ant.sweep });
                    volume.ants.push(index);
                    volume.settings = volume.settings.strictest(ant.sweep);
                }
                Err(e) => tracing::warn!(ant = %ant.ant, error = %e, "reading the free space of the worktrees' disk"),
            }
        }
        volumes.into_values().collect()
    }

    /// What reads the space of `volume` again.
    fn reader(&self, volume: &Volume) -> impl Fn() -> std::io::Result<disk::Space> + use<> {
        let (probe, source) = (self.ants[volume.ants[0]].clone(), self.space.clone());
        move || space_at(source.as_ref(), probe.worktrees.dir())
    }

    /// Delete the `target/` of the worktrees of threads with nothing live, the idlest first across the ants on a file
    /// system below its floor, until it is not, reading its free space again after each.
    async fn reclaim_targets(&mut self) {
        for volume in self.volumes() {
            let read = self.reader(&volume);
            let floor = volume.settings.floor();
            let Ok(mut space) = read() else { continue };
            if !floor.breached(&space) {
                continue;
            }
            self.reclaim_scratch_targets(&volume, &read, &mut space).await;
            let mut rows: Vec<usize> = (0..self.rows.len())
                .filter(|&i| volume.ants.contains(&self.rows[i].ant) && self.target_may_go(i))
                .collect();
            rows.sort_by_key(|&i| {
                (self.rows[i].last_active, self.ants[self.rows[i].ant].ant.clone(), self.rows[i].thread.clone())
            });
            for i in rows {
                if !floor.breached(&space) {
                    break;
                }
                if !self.reclaim_target(i, volume.settings.target_idle).await {
                    continue;
                }
                match read() {
                    Ok(again) => space = again,
                    Err(e) => {
                        tracing::warn!(error = %e, "reading the free space of the worktrees' disk again");
                        break;
                    }
                }
            }
            if floor.breached(&space) {
                self.reclaim_session_targets(&volume, &read, &mut space).await;
            }
        }
    }

    /// Scratch outputs are ahead of worktree outputs, but never a worktree itself; only the default root is swept.
    async fn reclaim_scratch_targets(
        &mut self,
        volume: &Volume,
        read: &impl Fn() -> std::io::Result<disk::Space>,
        space: &mut disk::Space,
    ) {
        let Some(root) = self.scratch else { return };
        if !volume.settings.floor().breached(space) {
            return;
        }
        match space_at(self.space.as_ref(), root) {
            Ok(at) if at.volume == space.volume => {}
            Ok(_) => return,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) => {
                tracing::warn!(root = %root.display(), error = %e, "reading the disk of scratch Cargo targets");
                return;
            }
        }
        let candidates = match tokio::task::spawn_blocking({
            let root = root.to_owned();
            move || scratch::targets(&root)
        })
        .await
        {
            Ok(Ok(candidates)) => candidates,
            result => {
                tracing::warn!(root = %root.display(), error = ?result, "listing scratch Cargo targets");
                return;
            }
        };
        for target in candidates {
            if !volume.settings.floor().breached(space) {
                break;
            }
            if self.scratch_targets.contains(&target.path) {
                continue;
            }
            let scan = self.processes.clone();
            let (root, path) = (root.to_owned(), target.path.clone());
            let checkout = target.checkout.clone();
            let idle = volume.settings.target_idle;
            let at = path.clone();
            let deleted = tokio::task::spawn_blocking(move || {
                if !scratch::valid(&root, &target)? || disk::cargo_idle(&at, idle)?.is_none() {
                    return Ok(false);
                }
                let working = |at: &Path| match &scan {
                    Some(scan) => scan(at, &[]),
                    None => processes::in_worktree(at, &[]),
                };
                let checkout_in_use = || -> std::io::Result<bool> {
                    match scratch::checkout_present(&checkout)? {
                        Some(scratch::Checkout::Present) => Ok(working(&checkout)?.is_some()),
                        Some(scratch::Checkout::Gone) => Ok(false),
                        None => Ok(true),
                    }
                };
                if checkout_in_use()? || working(&at)?.is_some() {
                    return Ok(false);
                }
                scratch::delete(&at, idle, || {
                    Ok(!scratch::valid(&root, &target)? || checkout_in_use()? || working(&at)?.is_some())
                })
            })
            .await;
            match deleted {
                Ok(Ok(true)) => {
                    tracing::info!(target = %path.display(), "deleted a scratch Cargo target for room");
                    self.scratch_targets.push(path);
                }
                Ok(Ok(false)) => continue,
                result => {
                    tracing::warn!(target = %path.display(), error = ?result, "deleting a scratch Cargo target");
                    continue;
                }
            }
            match read() {
                Ok(again) => *space = again,
                Err(e) => {
                    tracing::warn!(error = %e, "reading the free space of the worktrees' disk again");
                    break;
                }
            }
        }
    }

    /// Copilot review checkouts are outside the ants' worktrees: only their Cargo outputs can go, when their sessions
    /// have no process, and only on a file system whose registered ants give us a floor.
    async fn reclaim_session_targets(
        &mut self,
        volume: &Volume,
        read: &impl Fn() -> std::io::Result<disk::Space>,
        space: &mut disk::Space,
    ) {
        let Some(sessions) = self.sessions.filter(|_| volume.settings.copilot_sessions) else { return };
        let root = &sessions.root;
        let using = sessions.using.clone().unwrap_or_else(|| Arc::new(sessions::using));
        let pid = sessions.pid.clone().unwrap_or_else(|| Arc::new(sessions::pid_alive));
        let volume_space = match space_at(self.space.as_ref(), root) {
            Ok(space) => space,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) => {
                tracing::warn!(root = %root.display(), error = %e, "reading the disk of the Copilot sessions");
                return;
            }
        };
        if volume_space.volume != space.volume {
            return;
        }
        let candidates = match tokio::task::spawn_blocking({
            let root = root.clone();
            move || sessions::targets(&root)
        })
        .await
        {
            Ok(Ok(candidates)) => candidates,
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => return,
            Ok(Err(e)) => {
                tracing::warn!(root = %root.display(), error = %e, "listing Copilot session cargo outputs");
                return;
            }
            Err(e) => {
                tracing::warn!(root = %root.display(), error = %e, "listing Copilot session cargo outputs");
                return;
            }
        };
        if candidates.is_empty() {
            return;
        }
        let Some(mut used) = sessions::processes(root, &using).await else { return };
        for (session, checkout, target) in candidates {
            if !volume.settings.floor().breached(space) {
                break;
            }
            if used.contains(&session) || self.session_targets.contains(&target) {
                continue;
            }
            if sessions::held(&root.join(&session), &pid) {
                continue;
            }
            let idle = volume.settings.target_idle;
            if !sessions::safe(root, &session, &checkout, &target, idle).await {
                continue;
            }
            // The first process table may have been read before another checkout's target finished deleting.
            let Some(current) = sessions::processes(root, &using).await else { return };
            used = current;
            if used.contains(&session) || sessions::held(&root.join(&session), &pid) {
                continue;
            }
            if !sessions::safe(root, &session, &checkout, &target, idle).await {
                continue;
            }
            let (root, using, pid, session_again, checkout_again) =
                (root.clone(), using.clone(), pid.clone(), session.clone(), checkout.clone());
            let verified = target.clone();
            let deleted = tokio::task::spawn_blocking(move || {
                disk::delete_build_output_if(&verified, idle, || {
                    if !sessions::checkout(&root, &session_again, &checkout_again)? {
                        return Ok(true);
                    }
                    let used = using(&root)?;
                    Ok(used.contains(&session_again)
                        || !sessions::checkout(&root, &session_again, &checkout_again)?
                        || sessions::locked(&root.join(&session_again), pid.as_ref())?)
                })
            })
            .await;
            match deleted {
                Ok(Ok(true)) => {
                    tracing::info!(target = %target.display(), "deleted a Copilot session's cargo target/ for room");
                    self.session_targets.push(target);
                }
                Ok(Ok(false)) => continue,
                result => {
                    tracing::warn!(target = %target.display(), error = ?result, "deleting a Copilot session's cargo target/");
                    continue;
                }
            }
            match read() {
                Ok(again) => *space = again,
                Err(e) => {
                    tracing::warn!(error = %e, "reading the free space of the worktrees' disk again");
                    break;
                }
            }
        }
    }

    /// Whether the worktree of row `i` may lose its `target/`: no work in flight, no live attempt and no task staying
    /// with the ant, as the board told for an ant whose board was read in full.
    fn target_may_go(&self, i: usize) -> bool {
        let row = &self.rows[i];
        let class = matches!(row.class, Class::Young | Class::Idle(_) | Class::Kept(_));
        !row.gone && class && (self.ants[row.ant].board.is_none() || self.linked[row.ant].is_some())
    }

    /// Delete the `target/` of the worktree of row `i` when nothing in it was written for `idle` and its thread has no
    /// work in flight now. True when deleted.
    async fn reclaim_target(&mut self, i: usize, idle: Duration) -> bool {
        let ant = self.ants[self.rows[i].ant].clone();
        let (thread, path) = (self.rows[i].thread.clone(), self.rows[i].path.clone());
        let Some(target) = build_output(&path).await else { return false };
        let probe = target.clone();
        let walk = tokio::task::spawn_blocking(move || disk::cargo_idle(&probe, idle)).await;
        if !matches!(walk, Ok(Ok(Some(_)))) {
            tracing::debug!(ant = %ant.ant, %thread, "keeping the worktree's target/: written to lately");
            return false;
        }
        // What an idle session left running is read again first. Releasing it under the worktree lock stops a ready
        // harness from starting work during deletion; later prompts wait for checkout.
        ant.threads.refresh_background(&thread).await;
        let release = async |thread: &ThreadId| ant.threads.release(thread).await;
        match ant.worktrees.delete_build_output(&thread, target.clone(), idle, release).await {
            Ok(true) => {}
            Ok(false) => return false,
            Err(e) => {
                tracing::warn!(ant = %ant.ant, %thread, error = %e, "deleting the worktree's target/");
                return false;
            }
        }
        let before = self.rows[i].size;
        match disk::measure(path).await {
            Ok(usage) => (self.rows[i].size, self.rows[i].size_at) = (usage.bytes, Some(self.now)),
            Err(_) => (self.rows[i].size, self.rows[i].size_at) = (0, None),
        }
        let freed = before.saturating_sub(self.rows[i].size);
        tracing::info!(ant = %ant.ant, %thread, target = %target.display(), freed, "deleted the worktree's target/ for room");
        let now = self.now;
        ant.worktrees.state().change(|file| {
            file.worktrees.entry(thread.clone()).or_default().target_reclaimed_at = Some(now);
            ((), true)
        });
        self.targets.push((ant.ant.clone(), thread));
        true
    }

    /// Remove the worktrees of young threads, the idlest first across the ants on a file system below its floor, until
    /// it is not, reading its free space again after each.
    async fn enforce_floor(&mut self) {
        for volume in self.volumes() {
            let read = self.reader(&volume);
            let floor = volume.settings.floor();
            let Ok(mut space) = read() else { continue };
            if floor.breached(&space) {
                tracing::warn!(
                    free_percent = space.free_percent(),
                    free_bytes = space.free,
                    "the disk of the worktrees is below its floor; removing the idlest worktrees with nothing to lose"
                );
                for i in self.evictable(|ant| volume.ants.contains(&ant)) {
                    if !floor.breached(&space) {
                        break;
                    }
                    if !self.remove(i).await {
                        continue;
                    }
                    // Read again after each removal, as other writers move the free space too: with no reading, the
                    // disk is not known to be short any more, so no worktree goes for it.
                    match read() {
                        Ok(again) => space = again,
                        Err(e) => {
                            tracing::warn!(error = %e, "reading the free space of the worktrees' disk again");
                            break;
                        }
                    }
                }
                // What `ants doctor` is told is the disk as it is when the sweep ends.
                space = read().unwrap_or(space);
            }
            let floor = DiskFloor {
                free_bytes: space.free,
                total_bytes: space.total,
                free_percent: space.free_percent(),
                below_floor: floor.breached(&space),
                floor_percent: Some(floor.percent),
                floor_bytes: floor.bytes,
            };
            for &ant in &volume.ants {
                self.floors[ant] = Some(floor.clone());
            }
        }
    }

    /// Save what the sweep found in each ant's state file.
    async fn persist(&mut self) {
        for (index, ant) in self.ants.iter().enumerate() {
            let rows: Vec<&Row> = self.rows.iter().filter(|row| row.ant == index && !row.gone).collect();
            let on_disk: HashSet<ThreadId> = ant.worktrees.threads().into_iter().collect();
            let state = ant.worktrees.state();
            let snapshot = state.snapshot();
            if rows.is_empty()
                && on_disk.is_empty()
                && snapshot.worktrees.is_empty()
                && snapshot.scratch_targets.is_empty()
                && self.scratch_targets.is_empty()
            {
                continue;
            }
            let total = self.total(index);
            let (now, linked, floor) = (self.now, &self.linked[index], &self.floors[index]);
            let scratch = &self.scratch_targets;
            state.change(|file| {
                file.swept_at = Some(now);
                file.cap_bytes = ant.cap;
                file.total_bytes = total;
                file.over_cap = total > ant.cap;
                file.disk_floor = floor.clone();
                for path in scratch {
                    file.scratch_targets.insert(path.clone(), now);
                }
                for row in &rows {
                    let entry: &mut Worktree = file.worktrees.entry(row.thread.clone()).or_default();
                    entry.branch = Some(ants_proto::worker_branch(&ant.ant, &row.thread));
                    entry.last_active_at.get_or_insert(row.last_active);
                    (entry.size_bytes, entry.size_at) = (Some(row.size), row.size_at);
                    entry.task = row.task.as_ref().map(|task| task.id.clone()).or(entry.task.take());
                    let (kind, why) = match &row.class {
                        Class::Live => (Kind::Live, None),
                        Class::Owned => (Kind::ActiveTask, None),
                        Class::Idle(_) | Class::Young => (Kind::Idle, None),
                        Class::Unsure(why) | Class::Kept(why) => (Kind::KeptUnsaved, Some(why.clone())),
                    };
                    (entry.state, entry.why) = (Some(kind), why);
                }
                // What was seen on disk by an earlier sweep and is gone is forgotten.
                file.worktrees.retain(|thread, worktree| on_disk.contains(thread) || worktree.size_at.is_none());
                file.prune(now, |url| linked.as_ref().is_none_or(|linked| linked.contains(url)));
                ((), true)
            });
            state.save_or_warn().await;
        }
    }
}

/// What a worktree of `task`'s thread is, `queue` being the queue's entries: it stays while a live attempt of the task is
/// the ant's or another live wait waits on the task, and while the task is the ant's to attempt again.
fn task_class(ant: &Ant, thread: &ThreadId, task: &Task, queue: Option<&Queue>) -> Class {
    use ants_proto::{Assignee, TaskState};
    if task.live_attempt().is_some_and(|attempt| attempt.ant == ant.ant && attempt.thread == *thread) {
        return Class::Live;
    }
    if queue.is_some_and(|queue| queue.is_waited_on(task)) {
        return Class::Live;
    }
    let ours = task.assignee == Some(Assignee::Ant { ant: ant.ant.clone() });
    match task.state {
        TaskState::Done | TaskState::Failed => Class::Idle("its task ended"),
        _ if !ours => Class::Idle("its task is no longer the ant's"),
        TaskState::Open | TaskState::Stalled | TaskState::Deferred | TaskState::Active | TaskState::Waiting => {
            Class::Owned
        }
    }
}

/// The cargo `target/` of the worktree at `worktree`, when it may be deleted: a real directory, not a link, inside the
/// worktree, carrying cargo's tag, that the repository ignores and tracks no file in. None otherwise, or when git cannot
/// tell.
pub(super) async fn build_output(worktree: &Path) -> Option<PathBuf> {
    let target = worktree.join("target");
    let meta = std::fs::symlink_metadata(&target).ok()?;
    if !meta.is_dir() {
        return None;
    }
    let (inside, top) = (target.canonicalize().ok()?, worktree.canonicalize().ok()?);
    if inside.parent() != Some(top.as_path()) {
        return None;
    }
    if !disk::cargo_tag(&target) {
        return None;
    }
    crate::process::git(worktree, ["check-ignore", "--quiet", "--no-index", "target/"]).await.ok()?;
    let tracked = crate::process::git(worktree, ["ls-files", "--", "target"]).await.ok()?;
    tracked.trim().is_empty().then_some(target)
}

/// The space of the file system `path` is on, as `source` reads it, else the system.
fn space_at(source: Option<&SpaceOf>, path: &Path) -> std::io::Result<disk::Space> {
    match source {
        Some(space) => space(path),
        None => disk::space(path),
    }
}

async fn scan_processes(path: &Path, harnesses: &[(i32, u64)], scan: Option<ProcessScan>) -> Result<(), String> {
    let (path, harnesses) = (path.to_owned(), harnesses.to_vec());
    let found = tokio::task::spawn_blocking(move || match scan {
        Some(scan) => scan(&path, &harnesses),
        None => processes::in_worktree(&path, &harnesses),
    })
    .await
    .map_err(std::io::Error::other)
    .and_then(std::convert::identity);
    processes::checked(found)
}
