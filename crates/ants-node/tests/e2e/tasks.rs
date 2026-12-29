//! A task board under load, on a server with credentials: boards of three teams, their ants served by several daemons
//! whose stub harnesses work each task through the task tools as its title plans it (done, failed, released, parked on
//! a time, another task, background commands, a person or reviews), two humans assigning, deferring, closing and
//! reopening tasks meanwhile and answering the waits on them, every daemon and `ants keeper`, which keeps the log, each
//! killed (SIGKILL) and restarted twice mid-run, `ants signer` running beside it. Every task, the keeper's reviews too,
//! ends closed, each change asked stored at most once and as its requester was answered; no two ants work one task at
//! once; every fired wait reaches its ant; each task's log replays to its last record; the queue empties; and the
//! keeper answers the humans within [`KEEPER_BOUND`] while it runs. Each daemon's private memory is sampled and
//! reported (a debug build is no measure of the release footprint, so it is reported, not held to the 10 MB limit).
//!
//! By default 12 ants on 2 daemons and 150 tasks, which runs in a few minutes. `ANTS_STRESS=N` serves 12×N ants on N+1
//! daemons and creates 150×N tasks.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ants_daemon::sync::MutexExt as _;
use ants_daemon::tasks::{Stores, attempts, keeper};
use ants_proto::{
    Assignee, BoardPrefix, DepKind, Dependency, Requester, Resolution, Task, TaskChange, TaskDraft, TaskEvent, TaskId,
    TaskOp, TaskOutcome, TaskRequest, TaskState, UserId, Uuid, WaitKind, WaitOutcome,
};
use ants_test_support::{NatsServer, wait_until};

use super::{Daemon, link_self, run};

#[path = "tasks/stub.rs"]
pub mod stub;

/// How long the keeper may take to answer a human's change while it runs: a change is a few reads and one write of
/// the log, and the queue's entries; ten seconds is when a requester gives up on the keeper (`TASKADM_WAIT`), so half
/// of that leaves every answer well inside it however the machine is loaded.
const KEEPER_BOUND: Duration = Duration::from_secs(5);
/// How long after a wait fires its ant must have been woken, unless its attempt ended meanwhile.
const WAKE_BOUND: Duration = Duration::from_secs(45);
/// The boards, each of a team: the first two with a review policy.
const BOARDS: [(&str, &str, bool); 3] = [("sa", "crew-a", true), ("sb", "crew-b", true), ("sc", "crew-c", false)];
/// The humans: `alice` answers the waits on her and fixes stalls, both change tasks at random.
const HUMANS: [&str; 2] = ["alice", "bob"];

#[expect(clippy::too_many_lines, reason = "one scenario: the colony, the load, the kills, the drain, then the checks")]
pub fn a_loaded_task_board_closes_each_task_once() {
    let stress: usize = std::env::var("ANTS_STRESS").ok().and_then(|n| n.parse().ok()).unwrap_or(0);
    let scale = stress.max(1);
    let (ant_count, daemon_count, task_count) = (12 * scale, scale + 1, 150 * scale);
    let colony = Colony::new();
    let Some(server) = NatsServer::spawn_with(|nats_dir| {
        colony.ok(colony.base(&["auth", "init"]));
        std::fs::copy(colony.auth.join("server.conf"), nats_dir.join("server.conf")).unwrap();
        format!("jetstream {{ store_dir: {:?} }}\ninclude \"server.conf\"\n", nats_dir.join("js"))
    }) else {
        return;
    };
    let colony = Colony { url: server.url.clone(), ..colony };
    let ants: Vec<String> = (0..ant_count).map(|i| format!("s-{i:03}")).collect();
    for human in HUMANS {
        colony.ok(colony.base(&["auth", "user", human, "--human", "--out", &colony.creds(human)]));
    }
    for ant in &ants {
        colony.ok(colony.base(&["auth", "user", ant, "--out", &colony.creds(ant)]));
    }
    colony.ok(colony.user("alice", &["init"]));
    colony.ok(colony.base(&["auth", "keeper", "--out", &colony.creds("keeper")]));

    let signer = colony.signer(1);
    let keeper = Arc::new(Mutex::new(colony.keeper(1)));
    let daemons: Arc<Mutex<Vec<Daemon>>> =
        Arc::new(Mutex::new((0..daemon_count).map(|d| colony.daemon(d, daemon_count, &ants, 1)).collect()));
    let logs = {
        let colony = colony.clone();
        move || colony.logs()
    };
    wait_until(Duration::from_secs(60 + 30 * stress as u64), Duration::from_millis(500), || {
        let served = colony.served();
        let all = ants.iter().all(|ant| served.contains(ant));
        all.then_some(()).ok_or_else(|| format!("{} of {} ants in the colony\n{}", served.len(), ants.len(), logs()))
    });

    // The teams, each with every third ant, the first leading; a board for each, the first two reviewed by their team.
    let teams: Vec<Vec<String>> =
        (0..BOARDS.len()).map(|t| ants.iter().skip(t).step_by(BOARDS.len()).cloned().collect()).collect();
    for ((prefix, team, reviewed), members) in BOARDS.iter().zip(&teams) {
        let mut create = vec!["team", "create", team, "--lead", &members[0]];
        for member in &members[1..] {
            create.extend(["--member", member]);
        }
        colony.ok(colony.user("alice", &create));
        let review = format!("code=team:{team}");
        let mut board = vec!["board", "create", prefix, "--title", "Stress", "--team", team];
        if *reviewed {
            board.extend(["--review", &review]);
        }
        colony.ok(colony.user("alice", &board));
    }
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let human = |who: &str| runtime.block_on(Human::connect(&colony, who));
    let alice = human("alice");
    probe_keeper(&runtime, &alice, Duration::from_secs(30));
    let footprint = Footprint::new(&daemons);
    footprint.sample("idle");

    // The tasks, as alice asks for them.
    let started = Instant::now();
    let asked = Arc::new(Mutex::new(Vec::<Asked>::new()));
    let created = runtime.block_on(create_tasks(&alice, &teams, task_count, &asked));
    let ids: Vec<TaskId> = created.iter().map(|(id, _)| id.clone()).collect();
    println!("created {} tasks in {:.1?}", ids.len(), started.elapsed());

    // The load: the humans' changes, alice's answers and fixes, the kills, the footprint's samples.
    let stop_chaos = Arc::new(AtomicBool::new(false));
    let stop_all = Arc::new(AtomicBool::new(false));
    let counts = Arc::new(Mutex::new(Churn::default()));
    let windows = Arc::new(Mutex::new(Vec::<(i64, i64)>::new()));
    let kills = Arc::new(Mutex::new(Vec::<(String, i64)>::new()));
    let mut threads = Vec::new();
    for (n, who) in HUMANS.iter().enumerate() {
        let (colony, ids, teams, asked, counts) =
            (colony.clone(), ids.clone(), teams.clone(), asked.clone(), counts.clone());
        let (stop_chaos, who) = (stop_chaos.clone(), (*who).to_owned());
        threads.push(std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let human = runtime.block_on(Human::connect(&colony, &who));
            let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ ((n as u64 + 1) * 0x1234_5678));
            while !stop_chaos.load(Ordering::Relaxed) {
                // The pace of the load itself: a human changing a task now and then, at random, not a wait for
                // something to happen.
                std::thread::sleep(Duration::from_millis(150 + rng.below(250)));
                let id = &ids[usize::try_from(rng.below(ids.len() as u64)).unwrap()];
                runtime.block_on(human.meddle(id, &teams, &mut rng, &counts, &asked));
            }
        }));
    }
    {
        let (colony, stop_all, asked) = (colony.clone(), stop_all.clone(), asked.clone());
        threads.push(std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let alice = runtime.block_on(Human::connect(&colony, "alice"));
            let mut answered = BTreeSet::new();
            let mut rng = Rng(42);
            while !stop_all.load(Ordering::Relaxed) {
                // Alice's reaction time to the waits on her and the stalls: she reads the board now and then as a
                // person does, a pace of the scenario, over subprocess daemons telling her nothing.
                std::thread::sleep(Duration::from_millis(300));
                let Ok(tasks) = runtime.block_on(alice.all_tasks()) else { continue };
                for task in tasks {
                    alice.answer(&colony, &task, &mut answered);
                    if task.state == TaskState::Stalled {
                        runtime.block_on(alice.unstall(&task, &teams, &mut rng, &asked));
                    }
                }
            }
        }));
    }
    let killer = {
        let (colony, keeper, daemons, windows, kills, ants) =
            (colony.clone(), keeper.clone(), daemons.clone(), windows.clone(), kills.clone(), ants.clone());
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let alice = runtime.block_on(Human::connect(&colony, "alice"));
            let mut runs = vec![1; daemon_count];
            let mut keeper_run = 1;
            for round in 0..2 {
                for d in 0..daemon_count {
                    // The schedule of the kills, which are to land mid-run: the load goes on for this long between
                    // one and the next, so that each restarted daemon has served tasks before it is killed again.
                    std::thread::sleep(Duration::from_secs(5));
                    let mut held = daemons.locked();
                    let killed = stub::now_ms();
                    held[d].kill();
                    kills.locked().extend(ants.iter().skip(d).step_by(daemon_count).map(|ant| (ant.clone(), killed)));
                    runs[d] += 1;
                    held[d] = colony.daemon(d, daemon_count, &ants, runs[d]);
                    drop(held);
                    if d == daemon_count / 2 {
                        // The same schedule: the keeper goes down while the daemon restarted is still catching up.
                        std::thread::sleep(Duration::from_secs(3));
                        let killed = stub::now_ms();
                        keeper.locked().kill();
                        keeper_run += 1;
                        *keeper.locked() = colony.keeper(keeper_run);
                        probe_keeper(&runtime, &alice, Duration::from_secs(60));
                        windows.locked().push((killed, stub::now_ms()));
                    }
                }
                println!("kill round {} done", round + 1);
            }
        })
    };
    let sampler = {
        let (footprint, stop_all) = (footprint.clone(), stop_all.clone());
        std::thread::spawn(move || {
            while !stop_all.load(Ordering::Relaxed) {
                footprint.sample("loaded");
                // The interval of the samples.
                std::thread::sleep(Duration::from_secs(3));
            }
        })
    };
    killer.join().unwrap();
    // The load goes on this long after the last restart, which the daemons and the keeper must take as they catch up.
    std::thread::sleep(Duration::from_secs(5));
    stop_chaos.store(true, Ordering::Relaxed);
    println!("load and kills over at {:.1?}", started.elapsed());

    // The drain: every task closed, the keeper's reviews too, with no attempt live.
    let limit = Duration::from_secs(300 + 300 * stress as u64);
    let drained = wait_until(limit, Duration::from_secs(2), || {
        let tasks = runtime.block_on(alice.all_tasks()).map_err(|e| format!("{e:#}"))?;
        let open: Vec<&Task> = tasks.iter().filter(|t| !t.state.is_closed() || t.live_attempt().is_some()).collect();
        if open.is_empty() && tasks.len() >= ids.len() {
            return Ok(tasks);
        }
        Err(format!("{} of {} tasks not closed:\n{}\n{}", open.len(), tasks.len(), describe(&open), logs()))
    });
    println!("drained at {:.1?}", started.elapsed());
    // A quiet moment with the humans still at work: nothing closed is reopened, no ant is woken again; absence of
    // an event can only be shown by waiting.
    std::thread::sleep(Duration::from_secs(3));
    stop_all.store(true, Ordering::Relaxed);
    for thread in threads {
        thread.join().unwrap();
    }
    sampler.join().unwrap();

    // The checks.
    let turns = read_turns(&colony.dir);
    let histories = runtime.block_on(alice.histories(&drained));
    let asked = asked.locked().clone();
    let windows = windows.locked().clone();
    let kills = kills.locked().clone();
    let mut problems = Vec::new();
    check_logs(&histories, &mut problems);
    check_answers(&histories, &asked, &mut problems);
    check_closes(&histories, &turns, &kills, &mut problems);
    check_fences(&histories, &turns, &mut problems);
    check_wakes(&histories, &turns, &kills, &mut problems);
    check_reminders(&histories, &turns, &kills, &mut problems);
    check_keeper(&asked, &turns, &windows, &mut problems);
    let holders: Vec<UserId> = ants
        .iter()
        .map(String::as_str)
        .chain(BOARDS.iter().map(|(_, team, _)| *team))
        .chain(HUMANS)
        .map(|name| name.parse().unwrap())
        .collect();
    for holder in &holders {
        let due = runtime.block_on(alice.stores.due(holder)).unwrap();
        if !due.is_empty() {
            problems.push(format!("{holder} still has {} queue entries once all closed: {due:?}", due.len()));
        }
    }
    for (d, daemon) in daemons.locked().iter().enumerate() {
        if !daemon.running() {
            problems.push(format!("daemon {d} exited"));
        }
    }
    if !keeper.locked().running() {
        problems.push("ants keeper exited".to_owned());
    }
    if !signer.running() {
        problems.push("ants signer exited".to_owned());
    }
    report(&histories, &turns, &asked, &windows, &counts.locked(), &footprint);
    assert!(problems.is_empty(), "{} problems:\n{}\n{}", problems.len(), problems.join("\n"), logs());
    drop(server);
    let _ = std::fs::remove_dir_all(&colony.dir);
}

/// The scenario's directory, auth directory and server: the `ants` commands of its humans, ants, daemons, signer and
/// keeper.
#[derive(Clone)]
pub(super) struct Colony {
    pub(super) dir: PathBuf,
    pub(super) auth: PathBuf,
    pub(super) bin: PathBuf,
    pub(super) url: String,
}

impl Colony {
    fn new() -> Self {
        Self::named("tasks-stress")
    }

    /// A colony in a scratch directory named after `name`, with the stub harness on its PATH.
    pub(super) fn named(name: &str) -> Self {
        let dir = ants_test_support::scratch_dir(name);
        let (auth, bin) = (dir.join("auth"), dir.join("bin"));
        std::fs::create_dir_all(&bin).unwrap();
        link_self(&bin, "copilot");
        Self { dir, auth, bin, url: String::new() }
    }

    /// `ants ARGS…` with the colony's auth directory.
    pub(super) fn base(&self, args: &[&str]) -> Command {
        let mut command = super::routed(args);
        command.args(args).env("ANTS_AUTH_DIR", &self.auth);
        command
    }

    /// The path of `who`'s credentials.
    pub(super) fn creds(&self, who: &str) -> String {
        self.auth.join(format!("{who}.creds")).to_str().unwrap().to_owned()
    }

    /// `ants ARGS…` as `who` on the server.
    pub(super) fn user(&self, who: &str, args: &[&str]) -> Command {
        let mut command = self.base(args);
        command.env("ANTS_NATS_URL", &self.url).env("ANTS_CREDS", self.creds(who));
        command
    }

    /// Run `command`, which must succeed.
    pub(super) fn ok(&self, command: Command) -> String {
        let out = run(command);
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    /// `ants signer`, its log `signer.RUN.log`.
    pub(super) fn signer(&self, run: usize) -> Daemon {
        let config = self.dir.join("signer.toml");
        std::fs::write(&config, "").unwrap();
        let mut command = self.base(&["signer", "--config", config.to_str().unwrap()]);
        command.env("ANTS_NATS_URL", &self.url).env("RUST_LOG", "info");
        Daemon::spawn(&mut command, self.dir.join(format!("signer.{run}.log")))
    }

    /// The service keeper for task reads, separate from the standalone keeper exercised by the stress scenario.
    pub(super) fn service(&self, run: usize) -> Daemon {
        self.ok(self.base(&["auth", "server"]));
        let keys: serde_json::Value = serde_json::from_str(&self.ok(self.base(&["auth", "keys", "--json"]))).unwrap();
        let account = keys["bus"].as_str().unwrap();
        let service = self.dir.join("service.toml");
        std::fs::write(&service, format!("[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{account}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"", self.dir.join("service-state").display(), self.url, self.auth.join("server.creds").display())).unwrap();
        let log = self.dir.join(format!("service.{run}.log"));
        Daemon::spawn(&mut super::service_command(&service), log)
    }

    /// `ants keeper` with its own credentials and no auth directory, its log `keeper.RUN.log`.
    fn keeper(&self, run: usize) -> Daemon {
        let mut command = self.user("keeper", &["keeper"]);
        command.env_remove("ANTS_AUTH_DIR").env("RUST_LOG", "info");
        Daemon::spawn(&mut command, self.dir.join(format!("keeper.{run}.log")))
    }

    /// Daemon `d` of `count`, serving every `count`-th of `ants` from the `d`-th, its log `daemon-D.RUN.log`.
    fn daemon(&self, d: usize, count: usize, ants: &[String], run: usize) -> Daemon {
        let served: Vec<&str> = ants.iter().skip(d).step_by(count).map(String::as_str).collect();
        let tasks = self.dir.clone().into_os_string();
        self.serve(&format!("daemon-{d}"), &served, (stub::TASKS_ENV, &tasks), run)
    }

    /// A daemon serving `ants`, its stub harnesses told by `env` what to do, its log `NAME.RUN.log`.
    pub(super) fn serve(&self, name: &str, ants: &[&str], env: (&str, &std::ffi::OsStr), run: usize) -> Daemon {
        self.serve_with(name, ants, env, run, "work")
    }

    /// A daemon serving `ants` with `capability`, or no pool work when it is empty.
    pub(super) fn serve_with(
        &self,
        name: &str,
        ants: &[&str],
        env: (&str, &std::ffi::OsStr),
        run: usize,
        capability: &str,
    ) -> Daemon {
        let mut config = "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"alice\"\n\
                          provider = \"none\"\n"
            .to_owned();
        for ant in ants {
            let (workdir, home) = (self.dir.join("work").join(ant), self.dir.join("homes").join(ant));
            std::fs::create_dir_all(&workdir).unwrap();
            std::fs::create_dir_all(&home).unwrap();
            let capabilities = if capability.is_empty() { String::new() } else { format!("\"{capability}\"") };
            let _ = write!(
                config,
                "\n[[ant]]\nname = \"{ant}\"\nworkdir = {workdir:?}\nhome = {home:?}\ncreds = {:?}\n\
                 capabilities = [{capabilities}]\ntrails = \"optional\"\nworktrees = false\nmax_harnesses = 4\n",
                self.creds(ant),
            );
        }
        let path = self.dir.join(format!("{name}.toml"));
        std::fs::write(&path, config).unwrap();
        let mut command = self.base(&["--nats", &self.url, "daemon", "--config", path.to_str().unwrap()]);
        command
            .env("PATH", &self.bin)
            .env("HOME", self.dir.join("homes"))
            .env("RUST_LOG", "info")
            .env(env.0, env.1)
            .env("ANTS_TEST_PROMPT_DELAY_MS", "1000");
        Daemon::spawn(&mut command, self.dir.join(format!("{name}.{run}.log")))
    }

    /// The ants in the colony.
    pub(super) fn served(&self) -> BTreeSet<String> {
        let colony = self.user("alice", &["colony", "--json"]).output().unwrap();
        String::from_utf8_lossy(&colony.stdout)
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter_map(|entry| entry["ant"].as_str().map(str::to_owned))
            .collect()
    }

    /// The last lines of every log of the daemons, the signer and the keeper.
    pub(super) fn logs(&self) -> String {
        let mut names: Vec<_> = std::fs::read_dir(&self.dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".log"))
            .collect();
        names.sort();
        let mut all = String::new();
        for name in names {
            let log = std::fs::read_to_string(self.dir.join(&name)).unwrap_or_default();
            let _ = write!(all, "--- {name}\n{}", super::flood::tail(&log, 25));
        }
        all
    }
}

/// A human's connection, as a client of the keeper.
struct Human {
    who: UserId,
    client: async_nats::Client,
    stores: Stores,
}

/// A change a human asked for: its request's id, what it changed and when, and the keeper's answer.
#[derive(Debug, Clone)]
struct Asked {
    id: Uuid,
    task: Option<TaskId>,
    what: &'static str,
    start_ms: i64,
    end_ms: i64,
    outcome: Option<TaskOutcome>,
}

/// How often the humans changed each task, to keep the churn bounded.
#[derive(Debug, Default)]
struct Churn {
    closes: HashMap<TaskId, u32>,
    reopens: HashMap<TaskId, u32>,
    asked: BTreeMap<&'static str, u32>,
}

impl Human {
    async fn connect(colony: &Colony, who: &str) -> Self {
        let user: UserId = who.parse().unwrap();
        let creds = PathBuf::from(colony.creds(who));
        let (client, js) = ants_daemon::bus::connect(&colony.url, Some(&creds), None, &user, "e2e").await.unwrap();
        let stores = Stores::open(&js, None).await.unwrap();
        Self { who: user, client, stores }
    }

    /// Ask the keeper for `op` as this human, recorded in `asked`: its answer.
    async fn ask(&self, op: TaskOp, what: &'static str, asked: &Mutex<Vec<Asked>>) -> Option<TaskOutcome> {
        let request = TaskRequest::new(&Requester::Human(self.who.clone()), op);
        let start_ms = stub::now_ms();
        let outcome = keeper::request(&self.client, &request).await.ok().flatten();
        let task = request.task().cloned();
        let entry = Asked { id: request.id, task, what, start_ms, end_ms: stub::now_ms(), outcome: outcome.clone() };
        asked.locked().push(entry);
        outcome
    }

    async fn change(&self, task: &TaskId, change: TaskChange, what: &'static str, asked: &Mutex<Vec<Asked>>) {
        self.ask(TaskOp::Change { task: task.clone(), change }, what, asked).await;
    }

    /// Every task of every board, as the last record of its key holds it.
    async fn all_tasks(&self) -> anyhow::Result<Vec<Task>> {
        let mut all = Vec::new();
        for (prefix, ..) in BOARDS {
            let board: BoardPrefix = prefix.parse()?;
            all.extend(self.stores.board_tasks(&board).await?.tasks.into_iter().map(|stored| stored.task));
        }
        Ok(all)
    }

    /// The history of each of `tasks`.
    async fn histories(&self, tasks: &[Task]) -> Vec<History> {
        let mut histories = Vec::new();
        for task in tasks {
            let history = self.stores.task(&task.id).await.unwrap().expect("a task read has a history");
            histories.push(History { task: history.task, events: history.events });
        }
        histories
    }

    /// One change of `id` a human might make, as the task stands: an open task assigned elsewhere or deferred, a
    /// deferred one undeferred, one worked on closed, a closed one reopened, each at most once per task.
    async fn meddle(
        &self,
        id: &TaskId,
        teams: &[Vec<String>],
        rng: &mut Rng,
        churn: &Mutex<Churn>,
        asked: &Mutex<Vec<Asked>>,
    ) {
        let Ok(Some(task)) = self.stores.last(id).await else { return };
        let roll = rng.below(100);
        let members = team_of(teams, id);
        let (change, what) = match task.state {
            TaskState::Open if roll < 40 => {
                let to = if roll < 10 {
                    None
                } else {
                    let ant = &members[usize::try_from(rng.below(members.len() as u64)).unwrap()];
                    Some(Assignee::Ant { ant: ant.parse().unwrap() })
                };
                (TaskChange::Assigned { to, recoverable: false }, "assign")
            }
            TaskState::Open if roll < 70 => {
                let until = chrono::Utc::now() + chrono::TimeDelta::seconds(2 + i64::try_from(rng.below(3)).unwrap());
                (TaskChange::Deferred { until }, "defer")
            }
            TaskState::Deferred if roll < 50 => (TaskChange::Undeferred, "undefer"),
            TaskState::Active | TaskState::Waiting if roll < 25 => {
                if churn.locked().closes.get(id).copied().unwrap_or(0) >= 1 {
                    return;
                }
                let reason = "closed by a human".to_owned();
                let verdict = (task.kind == ants_proto::TaskKind::Review).then_some(ants_proto::ReviewVerdict::Approve);
                (TaskChange::closed(Resolution::Done, reason, verdict), "close")
            }
            TaskState::Done | TaskState::Failed if roll < 30 => {
                if churn.locked().reopens.get(id).copied().unwrap_or(0) >= 1 {
                    return;
                }
                (TaskChange::Reopened { reason: Some("not quite".to_owned()) }, "reopen")
            }
            _ => return,
        };
        {
            let mut churn = churn.locked();
            *churn.asked.entry(what).or_default() += 1;
            match what {
                "close" => *churn.closes.entry(id.clone()).or_default() += 1,
                "reopen" => *churn.reopens.entry(id.clone()).or_default() += 1,
                _ => {}
            }
        }
        self.change(id, change, what, asked).await;
    }

    /// Assign a stalled task again to an ant of its board's team, as its lead or a human would.
    async fn unstall(&self, task: &Task, teams: &[Vec<String>], rng: &mut Rng, asked: &Mutex<Vec<Asked>>) {
        let members = team_of(teams, &task.id);
        let ant = &members[usize::try_from(rng.below(members.len() as u64)).unwrap()];
        let to = Some(Assignee::Ant { ant: ant.parse().unwrap() });
        self.change(&task.id, TaskChange::Assigned { to, recoverable: false }, "unstall", asked).await;
    }

    /// Answer a task waiting on this human, once per wait, on the attempt's thread.
    fn answer(&self, colony: &Colony, task: &Task, answered: &mut BTreeSet<(TaskId, i64)>) {
        let Some(wait) = task.wait.as_ref().filter(|w| w.is_armed() && w.kind == WaitKind::Person) else { return };
        let Some(attempt) = task.live_attempt() else { return };
        if task.state != TaskState::Waiting || wait.on.as_deref() != Some(self.who.as_str()) {
            return;
        }
        if !answered.insert((task.id.clone(), wait.set_at.timestamp_micros())) {
            return;
        }
        let (thread, to) = (attempt.thread.to_string(), format!("@{}", attempt.ant));
        let out = run(colony.user(self.who.as_str(), &["ask", "--thread", &thread, &to, "go", "on"]));
        if !out.status.success() {
            eprintln!("answering {}: {}", task.id, String::from_utf8_lossy(&out.stderr));
        }
    }
}

/// The members of the team of `task`'s board.
fn team_of<'a>(teams: &'a [Vec<String>], task: &TaskId) -> &'a [String] {
    let at = BOARDS.iter().position(|(prefix, ..)| *prefix == task.board().as_str()).unwrap();
    &teams[at]
}

/// Wait until the keeper answers alice, on `runtime`, for up to `limit`: a note on a task no board has, refused.
fn probe_keeper(runtime: &tokio::runtime::Runtime, alice: &Human, limit: Duration) {
    let task: TaskId = "zz-none".parse().unwrap();
    wait_until(limit, Duration::from_millis(200), || {
        let change = TaskChange::Noted { note: "probe".to_owned() };
        let request =
            TaskRequest::new(&Requester::Human(alice.who.clone()), TaskOp::Change { task: task.clone(), change });
        let wait = Duration::from_secs(2);
        match runtime.block_on(keeper::request_within(&alice.client, &request, wait)) {
            Ok(Some(_)) => Ok(()),
            other => Err(format!("the keeper does not answer: {other:?}")),
        }
    });
}

/// A small generator of numbers, so that the humans' changes need no crate.
struct Rng(u64);

impl Rng {
    /// A number below `n`.
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n.max(1)
    }
}

/// Create `count` tasks as `alice` on the boards of `teams`, each titled with the plan its ant follows: their ids and
/// plans. One in four goes to its team's pool, the others to the team's ants in turn; one in five is blocked by the
/// task created three before it, one in eight is a child of the board's task before it.
async fn create_tasks(
    alice: &Human,
    teams: &[Vec<String>],
    count: usize,
    asked: &Mutex<Vec<Asked>>,
) -> Vec<(TaskId, String)> {
    let mut created: Vec<(TaskId, String)> = Vec::new();
    let mut last_top: Vec<Option<TaskId>> = vec![None; BOARDS.len()];
    for i in 0..count {
        let b = i % BOARDS.len();
        let (prefix, team, reviewed) = BOARDS[b];
        let plan = match i % 10 {
            2 => format!("wait-time {}", 2 + i % 3),
            3 if i >= 5 => format!("wait-task {}", created[i - 5].0),
            4 => "wait-command".to_owned(),
            5 => "wait-person alice".to_owned(),
            6 if reviewed => "review".to_owned(),
            7 => "release".to_owned(),
            8 => "fail".to_owned(),
            _ => "done".to_owned(),
        };
        let mut draft = TaskDraft::new(format!("stress {i}: {plan}"), u8::try_from(i % 5).unwrap());
        draft.area = Some("work".to_owned());
        draft.assignee = match i % 8 {
            3 => Some(Assignee::Team { team: team.parse().unwrap() }),
            7 => None,
            _ => Some(Assignee::Ant { ant: teams[b][(i / BOARDS.len()) % teams[b].len()].parse().unwrap() }),
        };
        let parent = if i % 8 == 6 { last_top[b].clone() } else { None };
        // Blocked by its own parent would be a cycle: a parent waits on its children.
        if i % 5 == 4 && i >= 3 && parent.as_ref() != Some(&created[i - 3].0) {
            draft.deps.push(Dependency { kind: DepKind::Blocks, on: created[i - 3].0.clone() });
        }
        let is_top = parent.is_none();
        let op = TaskOp::Create { board: prefix.parse().unwrap(), parent, draft };
        let id = match alice.ask(op, "create", asked).await {
            Some(TaskOutcome::Applied { task, .. }) => task,
            other => panic!("creating task {i}: {other:?}"),
        };
        if is_top {
            last_top[b] = Some(id.clone());
        }
        created.push((id, plan));
    }
    created
}

/// A task and every event of its log.
struct History {
    task: Task,
    events: Vec<(u64, TaskEvent)>,
}

/// Every turn of the stub harnesses, oldest first.
pub(super) fn read_turns(dir: &Path) -> Vec<stub::Turn> {
    let mut turns: Vec<stub::Turn> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("turns."))
        .flat_map(|e| {
            let text = std::fs::read_to_string(e.path()).unwrap();
            text.lines().map(|line| serde_json::from_str(line).unwrap()).collect::<Vec<_>>()
        })
        .collect();
    turns.sort_by_key(|t| t.start_ms);
    turns
}

/// Whether `event` ends the live attempt it finds.
fn ends_attempt(event: &TaskEvent) -> bool {
    matches!(
        event.change,
        TaskChange::AttemptLost
            | TaskChange::AttemptInterrupted
            | TaskChange::Released { .. }
            | TaskChange::Stalled { .. }
            | TaskChange::Closed { .. }
    )
}

/// Each log replays to the task its last record holds, and each ends closed.
fn check_logs(histories: &[History], problems: &mut Vec<String>) {
    for History { task, events } in histories {
        match Task::fold(events.iter().map(|(seq, event)| (*seq, event))) {
            Ok(Some(replayed)) if replayed == *task => {}
            Ok(replayed) => {
                problems.push(format!("{} replays to {replayed:?}, its last record holds {task:?}", task.id));
            }
            Err(refusal) => problems.push(format!("{} does not replay: {refusal}", task.id)),
        }
        if !task.state.is_closed() {
            problems.push(format!("{} ends {}", task.id, task.state.as_str()));
        }
    }
}

/// Each request is stored at most once, and each human was answered as the log has it: applied when stored, else not.
fn check_answers(histories: &[History], asked: &[Asked], problems: &mut Vec<String>) {
    let mut stored: HashMap<Uuid, Vec<(TaskId, u64)>> = HashMap::new();
    for History { task, events } in histories {
        for (seq, event) in events {
            if let Some(request) = event.request {
                stored.entry(request).or_default().push((task.id.clone(), *seq));
            }
        }
    }
    for (request, records) in &stored {
        if records.len() > 1 {
            problems.push(format!("request {request} is stored {} times: {records:?}", records.len()));
        }
    }
    for entry in asked {
        let in_log = stored.contains_key(&entry.id);
        match &entry.outcome {
            Some(TaskOutcome::Applied { .. }) if !in_log => {
                problems.push(format!("{} of {:?} was answered applied but is not in the log", entry.what, entry.task));
            }
            Some(outcome @ (TaskOutcome::Refused { .. } | TaskOutcome::Changed { .. })) if in_log => {
                problems.push(format!("{} of {:?} is in the log but was answered {outcome:?}", entry.what, entry.task));
            }
            _ => {}
        }
    }
}

/// When a declaration started and ended (ms), and whether it was told applied.
type Span = (i64, i64, bool);

/// The task a successful declaration's answer names: `Task X is …`.
fn declared_task(text: &str) -> Option<&str> {
    text.strip_prefix("Task ")?.split(' ').next()
}

/// Every close an ant's declaration was told of is in the log, once, and every close an ant asked for in the log was
/// a declaration of its turns: one told applied, or one no keeper answered in time, or one whose turn a kill of the
/// ant's daemon cut before it could hear the answer.
fn check_closes(histories: &[History], turns: &[stub::Turn], kills: &[(String, i64)], problems: &mut Vec<String>) {
    let mut logged: HashMap<(&str, &str), Vec<i64>> = HashMap::new();
    for History { task, events } in histories {
        for (_, event) in events {
            let by_ant = event.request.is_some() && !HUMANS.contains(&event.by.as_str());
            if by_ant && matches!(event.change, TaskChange::Closed { .. }) {
                logged.entry((event.by.as_str(), task.id.as_str())).or_default().push(event.at.timestamp_millis());
            }
        }
    }
    // Each declaration's start and end, and whether it was told applied.
    let mut asked: HashMap<(&str, &str), Vec<Span>> = HashMap::new();
    for turn in turns {
        for call in turn.calls.iter().filter(|c| c.tool == "task_done") {
            let silent = call.text.contains("no keeper answered") || call.text.contains("was not asked");
            let task = if call.ok { declared_task(&call.text) } else { turn.task.as_deref() };
            if let Some(task) = task.filter(|_| call.ok || silent) {
                let end = call.at_ms + i64::try_from(call.ms).unwrap();
                asked.entry((turn.ant.as_str(), task)).or_default().push((call.at_ms, end, call.ok));
            }
        }
    }
    let slack = 1500;
    for (&(ant, task), calls) in &asked {
        for &(start, end, ok) in calls {
            let found = logged
                .get(&(ant, task))
                .is_some_and(|at| at.iter().any(|&at| at >= start - slack && at <= end + slack));
            if ok && !found {
                problems.push(format!("{ant} was told {task} closed at {start} ms, which the log does not hold"));
            }
        }
    }
    for (&(ant, task), closes) in &logged {
        let calls = asked.get(&(ant, task)).map_or(&[][..], Vec::as_slice);
        for &at in closes {
            let declared = calls.iter().any(|&(start, end, _)| at >= start - slack && at <= end + 30_000);
            let cut = kills.iter().any(|(killed, kill)| killed == ant && *kill >= at - slack && *kill <= at + 10_000);
            if !declared && !cut {
                problems.push(format!("{ant} closed {task} at {at} ms with no declaration of its turns"));
            }
        }
    }
}

/// No two ants work one task at once: every wake starting an attempt reaches the ant whose attempt it starts, once,
/// and no two turns of different ants on one task overlap with both declarations applied.
fn check_fences(histories: &[History], turns: &[stub::Turn], problems: &mut Vec<String>) {
    let by_id: HashMap<String, &History> = histories.iter().map(|h| (h.task.id.to_string(), h)).collect();
    for turn in turns.iter().filter(|t| t.kind == stub::Kind::Start) {
        let Some(history) = turn.task.as_ref().and_then(|t| by_id.get(t)) else {
            problems.push(format!("{} was woken for {:?}, which no board has", turn.ant, turn.task));
            continue;
        };
        let started = history.events.iter().any(|(_, e)| {
            matches!(&e.change, TaskChange::AttemptStarted { ant, .. } if ant.as_str() == turn.ant)
                && e.at.timestamp_millis() <= turn.start_ms + 1000
        });
        if !started {
            problems.push(format!("{} was woken to start {:?} with no attempt of its own", turn.ant, turn.task));
        }
    }
    // Each attempt's start wake prompts its ant once: a wake redelivered after a restart, its attempt ended lost and
    // the next one started, is dropped unprompted.
    let mut starts: HashMap<(&str, &str), usize> = HashMap::new();
    for turn in turns.iter().filter(|t| t.kind == stub::Kind::Start) {
        if let Some(task) = &turn.task {
            *starts.entry((turn.ant.as_str(), task.as_str())).or_default() += 1;
        }
    }
    for ((ant, task), prompted) in starts {
        let Some(history) = by_id.get(task) else { continue };
        let started = history
            .events
            .iter()
            .filter(|(_, e)| matches!(&e.change, TaskChange::AttemptStarted { ant: a, .. } if a.as_str() == ant))
            .count();
        if prompted > started {
            problems
                .push(format!("{ant} was woken {prompted} times to start {task}, which it started {started} times"));
        }
    }
    let applied = |turn: &stub::Turn| turn.calls.iter().any(|c| c.ok && c.tool != "task");
    let mut on_task: HashMap<&str, Vec<&stub::Turn>> = HashMap::new();
    for turn in turns.iter().filter(|t| applied(t)) {
        if let Some(task) = turn.calls.iter().find(|c| c.ok).and_then(|c| declared_task(&c.text)) {
            on_task.entry(task).or_default().push(turn);
        }
    }
    for (task, turns) in on_task {
        for (i, a) in turns.iter().enumerate() {
            for b in &turns[i + 1..] {
                if a.ant != b.ant && a.start_ms < b.end_ms && b.start_ms < a.end_ms {
                    problems.push(format!("{} and {} declared on {task} in overlapping turns", a.ant, b.ant));
                }
            }
        }
    }
}

/// Every wait that fired reaches its ant: the attempt's next change is the ant's own, after a turn it was woken to
/// (or prompted by the answer), or the attempt ends otherwise within [`WAKE_BOUND`].
fn check_wakes(histories: &[History], turns: &[stub::Turn], kills: &[(String, i64)], problems: &mut Vec<String>) {
    for History { task, events } in histories {
        let mut attempt: Option<(u64, String)> = None;
        for (k, (seq, event)) in events.iter().enumerate() {
            if let TaskChange::AttemptStarted { ant, .. } = &event.change {
                attempt = Some((*seq, ant.to_string()));
            }
            let TaskChange::WaitFired { outcome, .. } = &event.change else { continue };
            let Some((fence, ant)) = attempt.clone() else { continue };
            let fired = event.at.timestamp_millis();
            // The attempt's next step: a declaration of its ant (not a note, such as the daemon's prompt for one, nor
            // a branch recorded), its end, or a new attempt.
            let next = events[k + 1..].iter().find(|(_, e)| {
                (e.fence == Some(fence)
                    && e.by.as_str() == ant
                    && !matches!(e.change, TaskChange::Noted { .. } | TaskChange::AttemptBranch { .. }))
                    || ends_attempt(e)
                    || matches!(e.change, TaskChange::AttemptStarted { .. })
            });
            let Some((_, next)) = next else {
                problems.push(format!("{}: the wait fired at {} reached no one", task.id, event.at));
                continue;
            };
            let until = next.at.timestamp_millis();
            let woken = turns.iter().any(|t| {
                t.ant == ant
                    && t.start_ms + 1000 >= fired
                    && t.start_ms <= until
                    && match outcome {
                        WaitOutcome::Answered => t.kind == stub::Kind::Message,
                        _ => t.kind == stub::Kind::Resume && t.task.as_deref() == Some(task.id.as_str()),
                    }
            });
            // A turn a kill of the ant's daemon cut wrote no journal line, though it may just have declared.
            let cut =
                kills.iter().any(|(killed, kill)| *killed == ant && *kill + 1000 >= fired && *kill <= until + 1000);
            // The ant's own declaration, or the daemon's turn-end rule acting for it, comes of a turn.
            let own = next.fence == Some(fence)
                && next.by.as_str() == ant
                && !matches!(
                    next.change,
                    TaskChange::AttemptLost | TaskChange::AttemptInterrupted | TaskChange::AttemptStarted { .. }
                );
            if woken || cut {
                continue;
            }
            if own {
                problems.push(format!(
                    "{}: {ant} {} it after its wait fired ({outcome:?}) with no turn woken for it",
                    task.id,
                    next.change.name()
                ));
            } else if until - fired > i64::try_from(WAKE_BOUND.as_millis()).unwrap() {
                problems.push(format!(
                    "{}: the wait fired ({outcome:?}) and no turn followed within {} ms, until {}",
                    task.id,
                    until - fired,
                    next.change.name()
                ));
            }
        }
    }
}

/// The daemon prompts an ant once more only after a turn of the attempt that declared nothing: every turn of the stub
/// declares, so each such prompt follows a turn whose declaration failed, or one a kill cut.
fn check_reminders(histories: &[History], turns: &[stub::Turn], kills: &[(String, i64)], problems: &mut Vec<String>) {
    for History { task, events } in histories {
        let mut attempt: Option<(u64, String, i64)> = None;
        for (seq, event) in events {
            if let TaskChange::AttemptStarted { ant, .. } = &event.change {
                attempt = Some((*seq, ant.to_string(), event.at.timestamp_millis()));
            }
            let TaskChange::Noted { note } = &event.change else { continue };
            let Some((fence, ant, began)) = attempt.as_ref().filter(|_| note == attempts::REMINDED) else {
                continue;
            };
            let at = event.at.timestamp_millis();
            let failed = turns.iter().any(|t| {
                t.ant == *ant && t.start_ms + 1000 >= *began && t.end_ms <= at + 1000 && !t.calls.iter().any(|c| c.ok)
            });
            let cut = kills.iter().any(|(killed, kill)| killed == ant && *kill + 1000 >= *began && *kill <= at);
            if !failed && !cut && event.fence == Some(*fence) {
                problems.push(format!("{}: {ant} was prompted once more though each of its turns declared", task.id));
            }
        }
    }
}

/// Whether the span `start..end` (ms) meets a window when the keeper was down.
fn in_window(windows: &[(i64, i64)], start: i64, end: i64) -> bool {
    let grace = 3000;
    windows.iter().any(|&(down, up)| start <= up + grace && end >= down)
}

/// The keeper answers each human's change within [`KEEPER_BOUND`] while it runs, and each ant's declaration within its
/// wait.
fn check_keeper(asked: &[Asked], turns: &[stub::Turn], windows: &[(i64, i64)], problems: &mut Vec<String>) {
    let bound = i64::try_from(KEEPER_BOUND.as_millis()).unwrap();
    for entry in asked.iter().filter(|a| !in_window(windows, a.start_ms, a.end_ms)) {
        let took = entry.end_ms - entry.start_ms;
        if entry.outcome.is_none() || took > bound {
            problems.push(format!(
                "the keeper answered {} of {:?} in {took} ms ({:?}), bound {bound} ms",
                entry.what, entry.task, entry.outcome
            ));
        }
    }
    for turn in turns {
        for call in turn.calls.iter().filter(|c| c.text.contains("no keeper answered")) {
            let start = call.at_ms;
            let end = start + i64::try_from(call.ms).unwrap();
            if !in_window(windows, start, end) {
                problems.push(format!(
                    "{}'s {} on {:?} got no answer outside the keeper's restarts",
                    turn.ant, call.tool, turn.task
                ));
            }
        }
    }
}

/// The figures of the run, printed: tasks, events, attempts, waits, turns, the keeper's answers and the footprint.
fn report(
    histories: &[History],
    turns: &[stub::Turn],
    asked: &[Asked],
    windows: &[(i64, i64)],
    churn: &Churn,
    footprint: &Footprint,
) {
    let events: usize = histories.iter().map(|h| h.events.len()).sum();
    let mut changes: BTreeMap<&str, usize> = BTreeMap::new();
    let mut fired: BTreeMap<String, usize> = BTreeMap::new();
    for History { events, .. } in histories {
        for (_, event) in events {
            *changes.entry(event.change.name()).or_default() += 1;
            if let TaskChange::WaitFired { outcome, .. } = &event.change {
                *fired.entry(format!("{outcome:?}")).or_default() += 1;
            }
        }
    }
    let reviews = histories.iter().filter(|h| h.task.review.is_some()).count();
    println!("tasks: {} ({reviews} reviews), events: {events}", histories.len());
    println!("changes: {changes:?}");
    println!("waits fired: {fired:?}");
    println!("turns: {}, human changes asked: {:?}", turns.len(), churn.asked);
    let mut took: Vec<i64> = asked
        .iter()
        .filter(|a| a.outcome.is_some() && !in_window(windows, a.start_ms, a.end_ms))
        .map(|a| a.end_ms - a.start_ms)
        .collect();
    took.sort_unstable();
    let at = |q: f64| took.get(((took.len() as f64 - 1.0) * q) as usize).copied().unwrap_or_default();
    println!(
        "keeper, {} human requests: p50 {} ms, p99 {} ms, max {} ms; restarts {windows:?}",
        took.len(),
        at(0.5),
        at(0.99),
        at(1.0)
    );
    let mut calls: Vec<u64> = turns.iter().flat_map(|t| t.calls.iter().filter(|c| c.ok).map(|c| c.ms)).collect();
    calls.sort_unstable();
    let at = |q: f64| calls.get(((calls.len() as f64 - 1.0) * q) as usize).copied().unwrap_or_default();
    println!("tool calls applied, {}: p50 {} ms, p99 {} ms, max {} ms", calls.len(), at(0.5), at(0.99), at(1.0));
    println!("footprint (private memory of each daemon, debug build): {}", footprint.summary());
}

/// The private memory of the daemons, sampled: the largest of each phase.
#[derive(Clone)]
struct Footprint {
    daemons: Arc<Mutex<Vec<Daemon>>>,
    peaks: Arc<Mutex<BTreeMap<(String, usize), u64>>>,
}

impl Footprint {
    fn new(daemons: &Arc<Mutex<Vec<Daemon>>>) -> Self {
        Self { daemons: daemons.clone(), peaks: Arc::default() }
    }

    /// Sample each daemon's private memory as of `phase`.
    fn sample(&self, phase: &str) {
        let pids: Vec<u32> = self.daemons.locked().iter().map(Daemon::pid).collect();
        for (d, pid) in pids.into_iter().enumerate() {
            let Some(kb) = private_kb(pid) else { continue };
            let mut peaks = self.peaks.locked();
            let peak = peaks.entry((phase.to_owned(), d)).or_default();
            *peak = (*peak).max(kb);
        }
    }

    fn summary(&self) -> String {
        let peaks = self.peaks.locked();
        if peaks.is_empty() {
            return "not measured on this system".to_owned();
        }
        peaks
            .iter()
            .map(|((phase, d), kb)| format!("daemon {d} {phase} {:.1} MB", *kb as f64 / 1024.0))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// The private memory of process `pid` in KB: RssAnon on Linux, the physical footprint `top` shows on macOS.
pub(super) fn private_kb(pid: u32) -> Option<u64> {
    if cfg!(target_os = "linux") {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        let line = status.lines().find(|l| l.starts_with("RssAnon:"))?;
        return line.split_whitespace().nth(1)?.parse().ok();
    }
    if cfg!(target_os = "macos") {
        let out = Command::new("top").args(["-l", "1", "-pid", &pid.to_string(), "-stats", "pid,mem"]).output().ok()?;
        let text = String::from_utf8_lossy(&out.stdout);
        let mem = text.lines().find_map(|l| {
            let mut words = l.split_whitespace();
            (words.next()? == pid.to_string()).then(|| words.next().map(str::to_owned))?
        })?;
        let mem = mem.trim_end_matches(['+', '-']);
        let (number, unit) = mem.split_at(mem.len() - 1);
        let number: f64 = number.parse().ok()?;
        let kb = match unit {
            "K" => number,
            "M" => number * 1024.0,
            "G" => number * 1024.0 * 1024.0,
            _ => return None,
        };
        return Some(kb as u64);
    }
    None
}

/// The tasks of `open`, one line each: state, assignee, attempt, wait and reason.
fn describe(open: &[&Task]) -> String {
    open.iter()
        .take(20)
        .map(|t| {
            format!(
                "  {} [{}] {:?} attempt {:?} wait {:?} misses {} reason {:?}: {}",
                t.id,
                t.state.as_str(),
                t.assignee.as_ref().map(ToString::to_string),
                t.attempt.as_ref().map(|a| (a.ant.to_string(), a.fence, a.ended.as_ref().map(|e| e.end))),
                t.wait.as_ref().map(|w| (w.kind, w.on.clone(), w.fired.as_ref().map(|f| f.outcome))),
                t.misses,
                t.reason,
                t.title
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}
