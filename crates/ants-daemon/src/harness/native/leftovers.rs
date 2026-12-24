//! What a native CLI leaves running: the processes it started, Claude Code's background commands among them, which
//! run in process groups of their own and outlive it, as a lease keeper's `bd heartbeat` loop would.
//!
//! On Unix the CLI's descendants are walked while it runs: at the end of each of its turns ([`Runs::turn_ended`]) and
//! last as it is released ([`Leftovers::walk`]). Each run of a CLI is tagged in its environment ([`TAG`]: the daemon's
//! process and the run's serial), which what it starts inherits. Released ([`Leftovers::release`]: the session closed,
//! the CLI exited or was killed), the descendants walked and every process of the daemon's user tagged with a run that
//! is gone get SIGTERM, to their process group where they lead one, then SIGKILL after [`unix::GRACE`]. A run is gone
//! once released, or once its daemon's process is: the daemon's start sweeps those too ([`sweep_at_start`]), with the
//! descendants a daemon gone walked, which it kept a record of ([`record`]), so what was reparented when the CLI or the
//! daemon died first ends there at the latest. A run of another daemon still running is never swept, nor the daemon
//! itself and its ancestors. macOS hides the environment of its own programs (`sh`, `sleep`, `perl`) from other
//! processes, so there only processes of other programs are found by their tag, and the others by a walk made before
//! the CLI died.
//!
//! The end of a turn also tells what the turn left running in the background ([`Background`]): the processes descended
//! from the CLI, or tagged with its run, outside the CLI's process group, which its MCP servers stay in, with those the
//! tagged ones descend from and what they all started. A command started detached (`nohup`, a session of its own)
//! descends from no CLI by then, and while only macOS's own programs run in it, as a script waiting for a lock, no tag
//! of it can be read either: there what lost its parent, hides its environment, started since the turn before ended and
//! works in the session's directory counts too (`unix::Detached`). That is a guess: it keeps a harness, and ends no
//! process. What runs is read again as a harness is about to be stopped, idle or to make room ([`Runs::reread`]).
//! The CLI's own helpers never count, nor what they start ([`Helpers`]): its stdio MCP servers, as the `ants mcp`
//! bridge, and the programs its protocol names, as codex's code mode host, which codex runs in process groups of
//! their own for as long as the session lives.
//!
//! On Windows each CLI runs in a job object that kills what is left in it once closed, at the release. The end of a
//! turn lists the processes in it, but the CLI and console hosts, not running as the turn began or that the turn before
//! left running (`job::Turns`): what the turn left running in the background.

#[cfg(any(windows, test))]
mod job;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(unix)]
mod record;
#[cfg(all(test, unix))]
pub(super) mod tests;
#[cfg(windows)]
mod windows;

#[cfg(any(unix, windows))]
use std::sync::{Arc, Mutex, Weak};

use agent_client_protocol::v1::schema::McpServer;
use tokio::process::{Child, Command};

use crate::harness::background::Background;
#[cfg(any(unix, windows))]
use crate::sync::MutexExt as _;

/// The most of a process's command line logged as it is ended or told as left running in the background.
#[cfg(any(unix, windows))]
const COMMAND_HEAD: usize = 120;

#[cfg(all(test, unix))]
pub(crate) use unix::GRACE;
#[cfg(unix)]
pub(crate) use unix::TAG;

/// What a run of a native CLI leaves to end at its release: on Unix its tag and the descendants walked, on Windows
/// its job object. Dropped unreleased, it is released at once, blocking for up to [`unix::GRACE`] on Unix.
pub(crate) struct Leftovers {
    /// The harness's name, to log with what ends.
    name: String,
    /// The CLI's process ID, once started.
    #[cfg(unix)]
    pid: Option<u32>,
    /// None once released.
    #[cfg(unix)]
    run: Option<unix::Run>,
    /// The CLI's process and the descendants walked, shared with the [`Runs`] it is watched by.
    #[cfg(unix)]
    watch: Arc<Mutex<unix::Watch>>,
    /// Shared with the [`Runs`] it is watched by.
    #[cfg(windows)]
    job: Option<Arc<windows::Job>>,
}

impl Leftovers {
    /// Ready `command`, the CLI of harness `name`, to be released with what it starts: on Unix tagged with a new run.
    pub(crate) fn tag(name: &str, command: &mut Command) -> Self {
        #[cfg(unix)]
        let (run, watch) = {
            let run = unix::Run::new();
            command.env(TAG, run.tag());
            let watch = unix::Watch::new(run.tag());
            (run, watch)
        };
        #[cfg(not(unix))]
        let _ = command;
        Self {
            name: name.to_owned(),
            #[cfg(unix)]
            pid: None,
            #[cfg(unix)]
            run: Some(run),
            #[cfg(unix)]
            watch,
            #[cfg(windows)]
            job: None,
        }
    }

    /// Follow `child`, the CLI started: on Windows in a job object of its own.
    pub(crate) fn follow(&mut self, child: &Child) {
        #[cfg(unix)]
        {
            self.pid = child.id();
            self.watch.locked().follow(self.pid);
        }
        #[cfg(windows)]
        {
            self.job = windows::Job::of(&self.name, child).map(Arc::new);
        }
    }

    /// Have `runs` walk the CLI's descendants at the end of each of its turns ([`Runs::turn_ended`]).
    pub(crate) fn watched_by(&self, runs: &Runs) {
        #[cfg(unix)]
        runs.watches.locked().push(Arc::downgrade(&self.watch));
        #[cfg(windows)]
        if let Some(job) = &self.job {
            runs.jobs.locked().push(Arc::downgrade(job));
        }
        #[cfg(not(any(unix, windows)))]
        let _ = runs;
    }

    /// Walk the CLI's descendants while it still runs, adding them to those to end at the release.
    pub(crate) async fn walk(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.pid.and_then(|pid| i32::try_from(pid).ok()) {
            let watch = self.watch.clone();
            let walking = move || unix::merge(&mut watch.locked().tree, unix::descendants(pid));
            let _ = tokio::task::spawn_blocking(walking).await;
        }
    }

    /// [`Self::walk`], blocking, where no runtime runs.
    pub(crate) fn walk_blocking(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.pid.and_then(|pid| i32::try_from(pid).ok()) {
            unix::merge(&mut self.watch.locked().tree, unix::descendants(pid));
        }
    }

    /// End what the CLI left running, now it ended: the descendants walked and, on Unix, what is tagged with a run
    /// that is gone, this one included.
    pub(crate) async fn release(self) {
        #[cfg(unix)]
        {
            let mut leftovers = self;
            if let Some(run) = leftovers.run.take() {
                let (name, watch) = (std::mem::take(&mut leftovers.name), leftovers.watch.clone());
                let _ = tokio::task::spawn_blocking(move || unix::release(&name, run, &watch)).await;
            }
        }
        #[cfg(not(unix))]
        drop(self);
    }
}

impl Drop for Leftovers {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(run) = self.run.take() {
            self.walk_blocking();
            unix::release(&self.name, run, &self.watch);
        }
    }
}

/// The runs of the CLI processes started for one harness, shared by the clones of its [`super::Cli`]: what each
/// started is walked at the end of each turn ([`Runs::turn_ended`]).
#[derive(Debug, Clone, Default)]
pub(crate) struct Runs {
    #[cfg(unix)]
    watches: Arc<Mutex<Vec<Weak<Mutex<unix::Watch>>>>>,
    #[cfg(unix)]
    detached: Arc<Mutex<unix::Detached>>,
    #[cfg(unix)]
    helpers: Arc<Mutex<Helpers>>,
    #[cfg(windows)]
    jobs: Arc<Mutex<Vec<Weak<windows::Job>>>>,
    #[cfg(windows)]
    turns: Arc<Mutex<job::Turns>>,
}

impl Runs {
    /// The CLI runs `programs`, by the name of their executable, as helpers of its own ([`Helpers`]).
    pub(crate) fn helped_by(&self, programs: &[&str]) {
        #[cfg(unix)]
        self.helpers.locked().programs.extend(programs.iter().map(|&program| program.to_owned()));
        #[cfg(not(unix))]
        let _ = programs;
    }

    /// A session of the CLI is given `servers`: its stdio ones are helpers of the CLI's ([`Helpers`]).
    pub(crate) fn serves(&self, servers: &[McpServer]) {
        #[cfg(unix)]
        {
            let mut helpers = self.helpers.locked();
            for server in servers {
                if let McpServer::Stdio(stdio) = server {
                    let command = (program_name(&stdio.command.to_string_lossy()).to_owned(), stdio.args.join(" "));
                    if !helpers.commands.contains(&command) {
                        helpers.commands.push(command);
                    }
                }
            }
        }
        #[cfg(not(unix))]
        let _ = servers;
    }

    /// The session works in `dir`, where what its turns start detached is looked for.
    pub(crate) fn work_in(&self, dir: &std::path::Path) {
        #[cfg(unix)]
        self.detached.locked().work_in(dir);
        #[cfg(not(unix))]
        let _ = dir;
    }

    /// The idle harness's own processes, not commands it started for a turn. The sweep ignores only these when
    /// looking for processes working in a checkout it is about to remove.
    pub(crate) fn harnesses(&self) -> Vec<(i32, u64)> {
        #[cfg(unix)]
        {
            let watches = self.watched();
            let roots: Vec<_> = watches.iter().filter_map(|watch| watch.locked().cli).collect();
            if roots.is_empty() {
                return Vec::new();
            }
            let table = unix::os::table();
            let helpers = self.helpers.locked();
            let mut found = Vec::new();
            for root in roots {
                found.push((root.pid, root.start));
                if !table.iter().any(|process| process.is(&root)) {
                    continue;
                }
                let children = unix::descendants_in(&table, root.pid);
                let mut own = std::collections::HashSet::new();
                let mut helping = std::collections::HashSet::new();
                for child in &children {
                    if child.pgid == root.pgid {
                        own.insert(child.pid);
                    }
                    if helpers.are(&unix::os::command(child.pid, &mut Vec::new())) {
                        own.insert(child.pid);
                        helping.insert(child.pid);
                    }
                }
                // Descendants of a known helper are also the harness's, not work of a turn.
                for child in children {
                    if helping.contains(&child.ppid) {
                        own.insert(child.pid);
                        helping.insert(child.pid);
                    }
                }
                found.extend(table.iter().filter(|p| own.contains(&p.pid)).map(|p| (p.pid, p.start)));
            }
            found
        }
        #[cfg(not(unix))]
        Vec::new()
    }

    /// As a turn began: on Windows, what a CLI's job object holds is noted, what starts in it from now on being the
    /// turn's (`job::Turns`).
    pub(crate) fn turn_started(&self) {
        #[cfg(unix)]
        self.detached.locked().turn_started();
        #[cfg(windows)]
        {
            let jobs: Vec<_> = self.jobs.locked().iter().filter_map(Weak::upgrade).collect();
            for job in jobs {
                job.turn_started();
            }
        }
    }

    /// As a turn ended: walk the descendants of each CLI still running, so that its release ends those it left running
    /// even once it died first, and record them for a daemon started after this one died ([`record`]). Returns what
    /// the turn left running in the background, outside the CLI's process group; on Windows, what its CLIs' job
    /// objects hold that the turn started or the turn before left running (`job::Turns`).
    pub(crate) async fn turn_ended(&self) -> Vec<Background> {
        #[cfg(unix)]
        {
            let watches = self.watched();
            if watches.is_empty() {
                return Vec::new();
            }
            let (detached, helpers) = (self.detached.clone(), self.helpers.clone());
            let walking = move || {
                let background = unix::turn_ended(&watches, &detached, &helpers.locked());
                drop(watches);
                record::save();
                background
            };
            tokio::task::spawn_blocking(walking).await.unwrap_or_default()
        }
        #[cfg(windows)]
        {
            let jobs: Vec<_> = {
                let mut jobs = self.jobs.locked();
                jobs.retain(|job| job.strong_count() > 0);
                jobs.iter().filter_map(Weak::upgrade).collect()
            };
            let turns = self.turns.clone();
            let listing = move || {
                let listed = jobs.iter().map(|job| job.listed()).collect();
                drop(jobs);
                turns.locked().ended(listed)
            };
            tokio::task::spawn_blocking(listing).await.unwrap_or_default()
        }
        #[cfg(not(any(unix, windows)))]
        Vec::new()
    }

    /// What runs in the background now, between turns: on Unix what [`Self::turn_ended`] would tell, but for what was
    /// started detached since the last turn ended and shows no tag. Nothing elsewhere, where what the last turn's end
    /// told stands.
    pub(crate) async fn reread(&self) -> Vec<Background> {
        #[cfg(unix)]
        {
            let watches = self.watched();
            if watches.is_empty() {
                return Vec::new();
            }
            let (detached, helpers) = (self.detached.clone(), self.helpers.clone());
            let reading = move || unix::running(&watches, &detached, &helpers.locked());
            tokio::task::spawn_blocking(reading).await.unwrap_or_default()
        }
        #[cfg(not(unix))]
        Vec::new()
    }

    /// What runs during the current turn: detached Unix jobs in its workdir, or the current Windows job snapshot.
    pub(crate) async fn current(&self) -> Vec<Background> {
        #[cfg(unix)]
        {
            let watches = self.watched();
            if watches.is_empty() {
                return Vec::new();
            }
            let (detached, helpers) = (self.detached.clone(), self.helpers.clone());
            let reading = move || unix::current(&watches, &detached, &helpers.locked());
            tokio::task::spawn_blocking(reading).await.unwrap_or_default()
        }
        #[cfg(windows)]
        {
            let jobs: Vec<_> = self.jobs.locked().iter().filter_map(Weak::upgrade).collect();
            let turns = self.turns.clone();
            let listing = move || {
                let listed = jobs.iter().map(|job| job.listed()).collect();
                turns.locked().current(listed)
            };
            tokio::task::spawn_blocking(listing).await.unwrap_or_default()
        }
        #[cfg(not(any(unix, windows)))]
        Vec::new()
    }

    /// The runs not released.
    #[cfg(unix)]
    fn watched(&self) -> Vec<Arc<Mutex<unix::Watch>>> {
        let mut watches = self.watches.locked();
        watches.retain(|watch| watch.strong_count() > 0);
        watches.iter().filter_map(Weak::upgrade).collect()
    }
}

/// The processes selected by a command wait and those attributable to them.
pub(crate) struct ProcessWatch {
    left: Vec<Background>,
    #[cfg(unix)]
    groups: std::collections::HashMap<i32, u64>,
}

impl ProcessWatch {
    pub(crate) fn new(selected: &[Background], snapshot: &[Background]) -> Self {
        #[cfg(not(unix))]
        let _ = snapshot;
        let watch = Self {
            left: selected.to_vec(),
            #[cfg(unix)]
            groups: std::collections::HashMap::new(),
        };
        #[cfg(unix)]
        let watch = {
            let mut watch = watch;
            unix::seed_watch(&mut watch, snapshot);
            watch
        };
        watch
    }

    pub(crate) fn refresh(&mut self) {
        if self.left.is_empty() {
            return;
        }
        #[cfg(unix)]
        unix::refresh_watch(self);
        #[cfg(not(unix))]
        self.left.retain(Background::runs);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.left.is_empty()
    }

    pub(crate) fn running(&self) -> impl Iterator<Item = &Background> {
        self.left.iter().filter(|process| process.runs())
    }
}

/// Whether process `pid`, started at `start` in the platform's unit, still runs; false where the process table is not
/// read.
pub(crate) fn runs(pid: i32, start: u64) -> bool {
    #[cfg(unix)]
    {
        unix::os::process(pid).is_some_and(|process| process.start == start)
    }
    #[cfg(windows)]
    {
        windows::process(pid).is_some_and(|process| process.start == start)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (pid, start);
        false
    }
}

/// The platform's start time for a still-running process, to distinguish a reused PID.
#[cfg(all(test, unix))]
pub(crate) fn process_start(pid: i32) -> Option<u64> {
    unix::os::process(pid).map(|process| process.start)
}

#[cfg(all(test, unix))]
pub(crate) fn current_process() -> Background {
    let daemon = &*unix::DAEMON;
    Background { pid: daemon.pid, start: daemon.start, command: "test process".to_owned(), lineage: None }
}

/// The whole command line of process `pid`, empty where it is not read.
pub(crate) fn command_line(pid: i32) -> String {
    #[cfg(unix)]
    {
        unix::os::command(pid, &mut Vec::new())
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        String::new()
    }
}

/// Whether process `pid` ended: it is gone, or a zombie its parent has not reaped yet, as dash leaves a background
/// job until it next waits for a command.
#[cfg(all(test, unix))]
pub(crate) fn ended(pid: i32) -> bool {
    unix::os::process(pid).is_none()
}

/// What a CLI runs for itself rather than for a turn, wherever it runs it: never background work, nor what it starts.
#[cfg(unix)]
#[derive(Debug, Default)]
struct Helpers {
    /// The names of their executables, as a protocol names them ([`super::Native::HELPERS`]).
    programs: Vec<String>,
    /// The name of the executable and the arguments, joined by spaces, of each stdio MCP server of its sessions.
    commands: Vec<(String, String)>,
}

#[cfg(unix)]
impl Helpers {
    /// Whether `command`, a whole command line, its arguments joined by spaces, is one of them.
    fn are(&self, command: &str) -> bool {
        let (program, args) = command.split_once(' ').unwrap_or((command, ""));
        let program = program_name(program);
        self.programs.iter().any(|helper| helper == program)
            || self.commands.iter().any(|(helper, helper_args)| helper == program && helper_args == args)
    }
}

/// The name of the executable `program` runs, without its directory.
#[cfg(unix)]
fn program_name(program: &str) -> &str {
    program.rsplit('/').next().unwrap_or(program)
}

/// `command` cut to its first [`COMMAND_HEAD`] characters.
#[cfg(any(unix, windows))]
fn head(mut command: String) -> String {
    if let Some((end, _)) = command.char_indices().nth(COMMAND_HEAD) {
        command.truncate(end);
    }
    command
}

/// End, in the background, what runs of native CLIs left running whose daemon is gone, as the daemon starts: what is
/// tagged with their runs and the descendants such a daemon recorded walking them ([`record`]); once per process.
pub(crate) fn sweep_at_start() {
    #[cfg(unix)]
    {
        static SWEPT: std::sync::Once = std::sync::Once::new();
        SWEPT.call_once(|| {
            tokio::task::spawn_blocking(|| {
                let Some(dir) = record::dir() else { return unix::end("", &[]) };
                let (recorded, records) = record::of_daemons_gone(&dir);
                unix::end("", &recorded);
                record::remove(&records);
            });
        });
    }
}

#[cfg(unix)]
mod unix {
    use std::collections::{BTreeSet, HashMap, HashSet};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, LazyLock, Mutex, Weak};
    use std::time::{Duration, Instant};

    use rustix::process::{Pid, Signal};

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    pub(super) use self::other as os;
    use super::Helpers;
    #[cfg(target_os = "linux")]
    pub(super) use super::linux as os;
    #[cfg(target_os = "macos")]
    pub(super) use super::macos as os;
    use crate::harness::background::Background;
    use crate::sync::MutexExt as _;

    /// The environment variable tagging a run of a native CLI and what it starts: `<pid>.<start>.<serial>`, the
    /// daemon's process ID and start time, and the run's serial in it.
    pub(crate) const TAG: &str = "ANTS_SESSION";

    /// How long a process left running has to exit once sent SIGTERM before it is sent SIGKILL.
    pub(crate) const GRACE: Duration = Duration::from_secs(2);

    /// How often the processes sent SIGTERM are looked for while they have their grace.
    const POLL: Duration = Duration::from_millis(50);

    /// A process as the process table lists it.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct Proc {
        pub pid: i32,
        pub ppid: i32,
        pub pgid: i32,
        pub uid: u32,
        /// When it started, in a unit of the platform's: with the pid, which process it is.
        pub start: u64,
    }

    impl Proc {
        /// Whether it is `other`'s process, by pid and start.
        pub(super) fn is(&self, other: &Proc) -> bool {
            self.pid == other.pid && self.start == other.start
        }
    }

    /// A daemon's process: its pid and start time.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(super) struct Daemon {
        pub pid: i32,
        pub start: u64,
    }

    /// A run of a native CLI: its daemon's process and its serial there.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) struct Tag {
        pub daemon: Daemon,
        pub serial: u64,
    }

    impl Tag {
        pub(super) fn parse(value: &str) -> Option<Self> {
            let mut parts = value.splitn(3, '.');
            let pid = parts.next()?.parse().ok()?;
            let start = parts.next()?.parse().ok()?;
            let serial = parts.next()?.parse().ok()?;
            Some(Self { daemon: Daemon { pid, start }, serial })
        }

        pub(super) fn value(self) -> String {
            format!("{}.{}.{}", self.daemon.pid, self.daemon.start, self.serial)
        }
    }

    /// This daemon's process.
    pub(super) static DAEMON: LazyLock<Daemon> = LazyLock::new(|| {
        let pid = rustix::process::getpid().as_raw_nonzero().get();
        Daemon { pid, start: os::process(pid).map_or(0, |me| me.start) }
    });

    static SERIAL: AtomicU64 = AtomicU64::new(1);

    /// The serials of this daemon's runs not released.
    static LIVE: Mutex<BTreeSet<u64>> = Mutex::new(BTreeSet::new());

    /// The runs of this daemon not released, for its record ([`super::record`]).
    pub(super) static WATCHES: Mutex<Vec<Weak<Mutex<Watch>>>> = Mutex::new(Vec::new());

    /// A run of a native CLI, live until dropped.
    #[derive(Debug)]
    pub(super) struct Run(u64);

    impl Run {
        pub(super) fn new() -> Self {
            let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
            LIVE.locked().insert(serial);
            Self(serial)
        }

        pub(super) fn tag(&self) -> String {
            Tag { daemon: *DAEMON, serial: self.0 }.value()
        }
    }

    impl Drop for Run {
        fn drop(&mut self) {
            LIVE.locked().remove(&self.0);
        }
    }

    /// A run of a native CLI as walked: its tag, the CLI's process once listed, and its descendants walked, those to
    /// end at the release.
    #[derive(Debug)]
    pub(super) struct Watch {
        pub tag: String,
        pub cli: Option<Proc>,
        pub tree: Vec<Proc>,
    }

    impl Watch {
        /// The run tagged `tag`, kept in this daemon's record while not released.
        pub(super) fn new(tag: String) -> Arc<Mutex<Self>> {
            let watch = Arc::new(Mutex::new(Self { tag, cli: None, tree: Vec::new() }));
            let mut watches = WATCHES.locked();
            watches.retain(|watch| watch.strong_count() > 0);
            watches.push(Arc::downgrade(&watch));
            watch
        }

        /// Follow the CLI, process `pid` once started, by pid and start: a walk of a pid since reused finds nothing.
        pub(super) fn follow(&mut self, pid: Option<u32>) {
            self.cli = pid.and_then(|pid| i32::try_from(pid).ok()).and_then(os::process);
        }
    }

    /// End what the run `watch` of harness `name` left running, `run` released first ([`end`]), and drop it from this
    /// daemon's record.
    pub(super) fn release(name: &str, run: Run, watch: &Mutex<Watch>) {
        let tree = {
            let mut watch = watch.locked();
            watch.cli = None;
            std::mem::take(&mut watch.tree)
        };
        drop(run);
        end(name, &tree);
        super::record::save();
    }

    /// Whether the run `tag` names is gone, its daemon running as one of `running`.
    pub(super) fn gone(tag: Tag, running: &HashSet<Daemon>) -> bool {
        if tag.daemon == *DAEMON { !LIVE.locked().contains(&tag.serial) } else { !running.contains(&tag.daemon) }
    }

    /// Add the processes of `walked` to `tree`, unless already in it.
    pub(super) fn merge(tree: &mut Vec<Proc>, walked: Vec<Proc>) {
        for process in walked {
            if !tree.iter().any(|known| known.is(&process)) {
                tree.push(process);
            }
        }
    }

    /// The processes descended from `root`.
    pub(super) fn descendants(root: i32) -> Vec<Proc> {
        descendants_in(&os::table(), root)
    }

    /// The processes of `table` descended from `root`.
    pub(super) fn descendants_in(table: &[Proc], root: i32) -> Vec<Proc> {
        let mut children: HashMap<i32, Vec<&Proc>> = HashMap::new();
        for process in table {
            children.entry(process.ppid).or_default().push(process);
        }
        let (mut found, mut seen) = (Vec::new(), HashSet::from([root]));
        let mut next = vec![root];
        while let Some(pid) = next.pop() {
            for &child in children.get(&pid).into_iter().flatten() {
                if seen.insert(child.pid) {
                    found.push(*child);
                    next.push(child.pid);
                }
            }
        }
        found
    }

    /// Start with the selected commands and their descendants in the turn's process listing. The snapshot can still
    /// establish ancestry when a launcher has already exited by the time the wait is armed.
    pub(super) fn seed_watch(watch: &mut super::ProcessWatch, snapshot: &[Background]) {
        extend_watch(
            watch,
            snapshot
                .iter()
                .map(|process| {
                    let (ppid, pgid) = process.lineage.unwrap_or_default();
                    Proc { pid: process.pid, ppid, pgid, uid: 0, start: process.start }
                })
                .collect(),
            |pid| snapshot.iter().find(|process| process.pid == pid).unwrap().command.clone(),
        );
    }

    pub(super) fn refresh_watch(watch: &mut super::ProcessWatch) {
        let uid = rustix::process::getuid().as_raw();
        let table = os::table().into_iter().filter(|p| p.uid == uid).collect();
        let mut buffer = Vec::new();
        extend_watch(watch, table, |pid| command(pid, &mut buffer));
    }

    fn extend_watch(watch: &mut super::ProcessWatch, table: Vec<Proc>, mut command: impl FnMut(i32) -> String) {
        let by_pid: HashMap<i32, Proc> = table.into_iter().map(|p| (p.pid, p)).collect();
        // A reused leader PID no longer identifies the old group.
        watch.groups.retain(|pid, start| by_pid.get(pid).is_none_or(|p| p.start == *start));
        watch.left.retain(|p| by_pid.get(&p.pid).is_some_and(|current| current.start == p.start));
        let mut seen: HashSet<i32> = watch.left.iter().map(|p| p.pid).collect();
        let mut next: Vec<Proc> = seen.iter().filter_map(|pid| by_pid.get(pid).copied()).collect();
        let mut children: HashMap<i32, Vec<Proc>> = HashMap::new();
        let mut groups: HashMap<i32, Vec<Proc>> = HashMap::new();
        for &process in by_pid.values() {
            children.entry(process.ppid).or_default().push(process);
            groups.entry(process.pgid).or_default().push(process);
        }
        // A group can still have members after its leader exits. Only follow a group from a tracked leader.
        for (&pid, &start) in &watch.groups {
            next.extend(groups.remove(&pid).into_iter().flatten().filter(|p| p.start >= start));
        }
        while let Some(process) = next.pop() {
            if seen.insert(process.pid) {
                watch.left.push(background(process, command(process.pid)));
            }
            next.extend(children.remove(&process.pid).into_iter().flatten().filter(|p| p.start >= process.start));
            if process.pgid == process.pid {
                watch.groups.insert(process.pid, process.start);
                next.extend(groups.remove(&process.pid).into_iter().flatten().filter(|p| p.start >= process.start));
            }
        }
        watch.groups.retain(|pid, _| watch.left.iter().any(|p| by_pid.get(&p.pid).is_some_and(|p| p.pgid == *pid)));
    }

    fn background(process: Proc, command: String) -> Background {
        Background { pid: process.pid, start: process.start, command, lineage: Some((process.ppid, process.pgid)) }
    }

    /// What the turns of a session started detached and shows no tag, as found at their ends.
    #[derive(Debug, Default)]
    pub(super) struct Detached {
        /// Where the session works, as the process table names it: none for `/`, where much else works.
        dir: Option<PathBuf>,
        /// The latest start, in the unit of [`Proc::start`], of a process listed as the last turn ended.
        since: u64,
        /// The latest process when the current turn began, so it sees only its own detached work before it ends.
        started: u64,
        found: Vec<Proc>,
    }

    impl Detached {
        pub(super) fn work_in(&mut self, dir: &Path) {
            self.dir = dir.canonicalize().ok().filter(|dir| dir.parent().is_some());
        }

        pub(super) fn turn_started(&mut self) {
            self.started = os::table().iter().map(|process| process.start).max().unwrap_or_default();
        }

        /// As a turn ended: find in `table` what it started detached and shows no tag, its CLI started at `cli`.
        fn turn_ended(&mut self, table: &[Proc], cli: u64, buffer: &mut Vec<u8>) {
            let since = self.since.max(cli);
            self.since = table.iter().map(|process| process.start).max().unwrap_or_default();
            self.started = 0;
            self.find(table, since, buffer);
        }

        fn find(&mut self, table: &[Proc], since: u64, buffer: &mut Vec<u8>) {
            let Some(dir) = &self.dir else { return };
            let uid = rustix::process::getuid().as_raw();
            let lost = table.iter().filter(|process| process.ppid == 1 && process.uid == uid && process.start >= since);
            let found =
                lost.filter(|process| os::hidden_dir(process.pid, buffer).is_some_and(|at| at.starts_with(dir)));
            merge(&mut self.found, found.copied().collect());
        }
    }

    /// At a turn's end: for each run of `watches` whose CLI still runs, its descendants walked, added to its tree in
    /// place of those no longer running. Returns what the turn left running in the background ([`running_in`]).
    pub(super) fn turn_ended(
        watches: &[Arc<Mutex<Watch>>],
        detached: &Mutex<Detached>,
        helpers: &Helpers,
    ) -> Vec<Background> {
        let table = os::table();
        let mut first: Option<u64> = None;
        for watch in watches {
            let mut watch = watch.locked();
            let Some(cli) = watch.cli.filter(|cli| listed(&table, cli)) else { continue };
            watch.tree.retain(|process| listed(&table, process));
            merge(&mut watch.tree, descendants_in(&table, cli.pid));
            first = Some(first.map_or(cli.start, |first| first.min(cli.start)));
        }
        let Some(first) = first else { return Vec::new() };
        let mut buffer = Vec::new();
        let mut detached = detached.locked();
        detached.turn_ended(&table, first, &mut buffer);
        running_in(&table, watches, &mut detached, helpers, &mut buffer)
    }

    /// What the runs of `watches` have running in the background now ([`running_in`]).
    pub(super) fn running(
        watches: &[Arc<Mutex<Watch>>],
        detached: &Mutex<Detached>,
        helpers: &Helpers,
    ) -> Vec<Background> {
        running_in(&os::table(), watches, &mut detached.locked(), helpers, &mut Vec::new())
    }

    /// Also find work started detached by the current turn, without committing its snapshot to the turn's end.
    pub(super) fn current(
        watches: &[Arc<Mutex<Watch>>],
        detached: &Mutex<Detached>,
        helpers: &Helpers,
    ) -> Vec<Background> {
        let table = os::table();
        let mut detached = detached.locked();
        let since = detached.started.max(detached.since);
        let mut buffer = Vec::new();
        if detached.started != 0 {
            detached.find(&table, since, &mut buffer);
        }
        running_in(&table, watches, &mut detached, helpers, &mut buffer)
    }

    fn listed(table: &[Proc], process: &Proc) -> bool {
        table.iter().any(|listed| listed.is(process))
    }

    /// The processes of `table` running in the background for the runs of `watches` whose CLI still runs: of the
    /// daemon's user and outside the CLI's process group, those descended from the CLI, from a process tagged with the
    /// run or one that descends from, or from one found `detached`; neither the CLI's `helpers` nor what they started.
    fn running_in(
        table: &[Proc],
        watches: &[Arc<Mutex<Watch>>],
        detached: &mut Detached,
        helpers: &Helpers,
        buffer: &mut Vec<u8>,
    ) -> Vec<Background> {
        detached.found.retain(|process| listed(table, process));
        let runs: Vec<(Proc, String)> = watches
            .iter()
            .filter_map(|watch| {
                let watch = watch.locked();
                Some((watch.cli.filter(|cli| listed(table, cli))?, watch.tag.clone()))
            })
            .collect();
        if runs.is_empty() {
            return Vec::new();
        }
        let uid = rustix::process::getuid().as_raw();
        let by_pid: HashMap<i32, &Proc> = table.iter().map(|process| (process.pid, process)).collect();
        // `pid` and the processes it descends from, but the first.
        let line = |pid: i32| {
            let parent = |pid: &i32| by_pid.get(pid).map(|process| process.ppid).filter(|&ppid| ppid > 1);
            std::iter::successors(Some(pid), parent).take(table.len())
        };
        let daemon: HashSet<i32> = line(DAEMON.pid).collect();
        let ours: Vec<&Proc> = table.iter().filter(|process| process.uid == uid && process.pid > 1).collect();
        let tags: Vec<(i32, String)> =
            ours.iter().filter_map(|process| Some((process.pid, os::tag(process.pid, buffer)?))).collect();
        let mut helping: HashMap<i32, bool> = HashMap::new();
        let mut is_helper = |pid: i32, buffer: &mut Vec<u8>| {
            *helping.entry(pid).or_insert_with(|| helpers.are(&os::command(pid, buffer)))
        };
        let mut background: Vec<Background> = Vec::new();
        for (cli, tag) in &runs {
            let mut roots: HashSet<i32> = detached.found.iter().map(|process| process.pid).collect();
            roots.insert(cli.pid);
            for (pid, _) in tags.iter().filter(|(_, tagged)| tagged == tag) {
                roots.extend(line(*pid).take_while(|pid| *pid != cli.pid && !daemon.contains(pid)));
            }
            for process in &ours {
                if process.pid != cli.pid
                    && process.pgid != cli.pgid
                    && !background.iter().any(|known| known.pid == process.pid)
                    && line(process.pid).any(|pid| roots.contains(&pid))
                    && !line(process.pid)
                        .take_while(|pid| *pid != cli.pid && !daemon.contains(pid))
                        .any(|pid| is_helper(pid, buffer))
                {
                    let command = command(process.pid, buffer);
                    background.push(self::background(**process, command));
                }
            }
        }
        background
    }

    /// The command line of process `pid`, at most [`super::COMMAND_HEAD`] characters of it.
    fn command(pid: i32, buffer: &mut Vec<u8>) -> String {
        super::head(os::command(pid, buffer))
    }

    /// The processes to end: those of `tree` still running and those of the daemon's user tagged with a run that is
    /// gone, neither the daemon nor its ancestors.
    pub(super) fn leftovers(tree: &[Proc]) -> Vec<Proc> {
        let table = os::table();
        let uid = rustix::process::getuid().as_raw();
        let running: HashSet<Daemon> =
            table.iter().map(|process| Daemon { pid: process.pid, start: process.start }).collect();
        let by_pid: HashMap<i32, &Proc> = table.iter().map(|process| (process.pid, process)).collect();
        let mut spared = HashSet::from([DAEMON.pid]);
        let mut pid = DAEMON.pid;
        while let Some(parent) = by_pid.get(&pid).map(|process| process.ppid).filter(|&ppid| spared.insert(ppid)) {
            pid = parent;
        }
        let mut buffer = Vec::new();
        table
            .iter()
            .filter(|process| process.uid == uid && process.pid > 1 && !spared.contains(&process.pid))
            .filter(|process| {
                tree.iter().any(|walked| walked.is(process))
                    || os::tag(process.pid, &mut buffer)
                        .and_then(|tag| Tag::parse(&tag))
                        .is_some_and(|tag| gone(tag, &running))
            })
            .copied()
            .collect()
    }

    /// End the processes left running ([`leftovers`]), those of `tree` among them, logging each with harness `name`
    /// (none when sweeping at the daemon's start): SIGTERM to each, to its process group where it leads one, then
    /// SIGKILL to those still running after [`GRACE`].
    pub(super) fn end(name: &str, tree: &[Proc]) {
        let ending = leftovers(tree);
        if ending.is_empty() {
            return;
        }
        let mut buffer = Vec::new();
        for process in &ending {
            let command = command(process.pid, &mut buffer);
            if name.is_empty() {
                tracing::info!(
                    pid = process.pid,
                    command,
                    "ending a process left by a harness session of a daemon gone"
                );
            } else {
                tracing::info!(
                    harness = name,
                    pid = process.pid,
                    command,
                    "ending a process left by a harness session"
                );
            }
            signal(process, Signal::TERM);
        }
        let deadline = Instant::now() + GRACE;
        let mut running = ending;
        loop {
            running.retain(|process| os::process(process.pid).is_some_and(|now| now.start == process.start));
            if running.is_empty() || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(POLL);
        }
        for process in &running {
            tracing::debug!(pid = process.pid, "killing a process left by a harness session, still running");
            signal(process, Signal::KILL);
        }
    }

    /// Send `signal` to `process` and, where it leads one, its process group, unless the daemon's.
    fn signal(process: &Proc, signal: Signal) {
        let Some(pid) = Pid::from_raw(process.pid) else { return };
        if process.pgid == process.pid && process.pgid != rustix::process::getpgrp().as_raw_nonzero().get() {
            let _ = rustix::process::kill_process_group(pid, signal);
        }
        let _ = rustix::process::kill_process(pid, signal);
    }

    /// Where the process table is not read: nothing is found left running.
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    mod other {
        use super::Proc;

        pub(super) fn table() -> Vec<Proc> {
            Vec::new()
        }

        pub(super) fn process(_: i32) -> Option<Proc> {
            None
        }

        pub(super) fn tag(_: i32, _: &mut Vec<u8>) -> Option<String> {
            None
        }

        pub(super) fn command(_: i32, _: &mut Vec<u8>) -> String {
            String::new()
        }

        pub(super) fn hidden_dir(_: i32, _: &mut Vec<u8>) -> Option<std::path::PathBuf> {
            None
        }
    }

    #[cfg(test)]
    mod watch_tests {
        use super::*;

        fn process(pid: i32, ppid: i32, pgid: i32, start: u64) -> Proc {
            Proc { pid, ppid, pgid, start, uid: 0 }
        }

        #[test]
        fn the_watch_follows_a_reparented_group_and_ignores_a_reused_leader() {
            let leader = process(10, 9, 10, 100);
            let child = process(11, 10, 10, 101);
            let sibling = process(20, 9, 20, 102);
            let listing = [leader, child, sibling].map(|p| background(p, p.pid.to_string()));
            let mut watch = super::super::ProcessWatch::new(&listing[..1], &listing);
            assert_eq!(watch.left.len(), 2);

            let child = Proc { ppid: 1, ..child };
            let grandchild = process(12, 11, 10, 103);
            extend_watch(&mut watch, vec![child, grandchild, sibling], |pid| pid.to_string());
            assert_eq!(watch.left.iter().map(|p| p.pid).collect::<HashSet<_>>(), HashSet::from([11, 12]));

            let reused_leader = process(10, 1, 10, 200);
            let reused_child = process(11, 10, 10, 201);
            extend_watch(&mut watch, vec![reused_leader, reused_child, sibling], |pid| pid.to_string());
            assert!(watch.is_empty());
        }
    }
}
