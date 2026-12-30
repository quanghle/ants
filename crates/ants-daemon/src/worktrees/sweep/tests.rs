//! What a sweep of worktrees removes and keeps, against real repositories and stand-ins for the board and the ants'
//! harness pools: every row of the eligibility table (work in flight, live attempt, another wait on the task, a task
//! lost or stalled, an ended attempt, an idle thread with no task, an expired session), an idle harness stopped before
//! its worktree goes and a busy one that keeps it, the per-ant cap and the machine floor evicting the idlest first and
//! stopping at what is live or unsaved, a board that cannot be read keeping every worktree, and the file kept for
//! `ants doctor`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use ants_proto::{
    Assignee, Attempt, AttemptTrails, DueReason, Machine, Task, TaskDraft, TaskDue, TaskId, TaskKind, TaskState,
    WaitKind, WaitSpec,
};
use ants_test_support::user;
use futures::future::BoxFuture;

use super::*;
use crate::test_support::{commit, repo, run};
use crate::worktrees::state::{FILE, State};

fn thread(name: &str) -> ThreadId {
    name.parse().unwrap()
}

fn ago(days: i64) -> DateTime<Utc> {
    Utc::now() - chrono::Duration::days(days)
}

/// What stands in for an ant's harness pool.
#[derive(Default)]
struct Pool {
    working: Mutex<HashSet<ThreadId>>,
    sessions: Mutex<HashMap<ThreadId, SessionState>>,
    released: Mutex<Vec<ThreadId>>,
    expired: Mutex<Vec<ThreadId>>,
    refreshed: Mutex<Option<(ThreadId, tokio::sync::oneshot::Sender<()>)>>,
    harnesses: Mutex<HashMap<ThreadId, Vec<(i32, u64)>>>,
    unavailable_harnesses: Mutex<HashSet<ThreadId>>,
    /// A harness that starts work between the check and the removal: refuses to be released.
    busy_at_release: Mutex<HashSet<ThreadId>>,
    deaf: std::sync::atomic::AtomicBool,
}

impl Threads for Pool {
    fn working<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, Option<bool>> {
        let deaf = self.deaf.load(Ordering::Relaxed);
        Box::pin(async move { (!deaf).then(|| self.working.locked().contains(thread)) })
    }

    fn refresh_background<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let send = self.refreshed.locked().take_if(|(wanted, _)| wanted == thread);
            if let Some((_, send)) = send {
                let _ = send.send(());
            }
        })
    }

    fn release<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.released.locked().push(thread.clone());
            !self.busy_at_release.locked().contains(thread)
        })
    }

    fn harnesses<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, Option<Vec<(i32, u64)>>> {
        if self.unavailable_harnesses.locked().contains(thread) {
            return Box::pin(async { None });
        }
        let harnesses = self.harnesses.locked().get(thread).cloned().unwrap_or_default();
        Box::pin(async { Some(harnesses) })
    }

    fn session<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, SessionState> {
        let session = self.sessions.locked().get(thread).copied().unwrap_or(SessionState::Kept { at: None });
        Box::pin(async move { session })
    }

    fn expired<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, ()> {
        self.expired.locked().push(thread.clone());
        Box::pin(async {})
    }
}

impl Pool {
    fn work_on(&self, thread: &str) {
        self.working.locked().insert(thread.parse().unwrap());
    }

    fn expire(&self, thread: &str) {
        self.sessions.locked().insert(thread.parse().unwrap(), SessionState::Gone);
    }
}

/// What stands in for the task board.
#[derive(Default)]
struct FakeBoard {
    queue: Mutex<Vec<TaskDue>>,
    tasks: Mutex<HashMap<TaskId, Task>>,
    threads_of: Mutex<Vec<(ThreadId, TaskId)>>,
    /// Reads fail while set.
    down: std::sync::atomic::AtomicBool,
    queue_reads: AtomicUsize,
    backfills: AtomicUsize,
}

impl Board for FakeBoard {
    fn queue(&self) -> BoxFuture<'_, anyhow::Result<Vec<TaskDue>>> {
        self.queue_reads.fetch_add(1, Ordering::Relaxed);
        Box::pin(async {
            anyhow::ensure!(!self.down.load(Ordering::Relaxed), "the bus is out of reach");
            Ok(self.queue.locked().clone())
        })
    }

    fn task<'a>(&'a self, id: &'a TaskId) -> BoxFuture<'a, anyhow::Result<Option<Task>>> {
        Box::pin(async {
            anyhow::ensure!(!self.down.load(Ordering::Relaxed), "the bus is out of reach");
            Ok(self.tasks.locked().get(id).cloned())
        })
    }

    fn threads_of<'a>(&'a self, _: &'a UserId) -> BoxFuture<'a, anyhow::Result<Vec<(ThreadId, TaskId)>>> {
        self.backfills.fetch_add(1, Ordering::Relaxed);
        Box::pin(async {
            anyhow::ensure!(!self.down.load(Ordering::Relaxed), "the bus is out of reach");
            Ok(self.threads_of.locked().clone())
        })
    }
}

impl FakeBoard {
    fn put(&self, task: &Task) {
        self.tasks.locked().insert(task.id.clone(), task.clone());
    }

    fn enter(&self, task: &Task, holder: &str, thread: Option<&str>, reason: DueReason, wait: Option<WaitSpec>) {
        self.queue.locked().push(TaskDue {
            task: task.id.clone(),
            holder: Assignee::Ant { ant: user(holder) },
            reason,
            priority: task.priority,
            created_at: task.created_at,
            kind: task.kind,
            area: None,
            thread: thread.map(self::thread),
            since: Utc::now(),
            fence: Some(1),
            wait,
            dispatch_rank: 0,
            focus_seq: 0,
        });
    }
}

fn task(id: &str, state: TaskState, assignee: Option<&str>) -> Task {
    let mut task = TaskDraft::new("Ship it", 2).task(id.parse().unwrap(), &user("dev-a"), Utc::now()).unwrap();
    task.state = state;
    task.assignee = assignee.map(|ant| Assignee::Ant { ant: user(ant) });
    task
}

fn attempt(ant: &str, thread: &str) -> Attempt {
    Attempt {
        fence: 1,
        ant: user(ant),
        thread: self::thread(thread),
        machine: Machine::from_hostname("m1"),
        started_at: Utc::now(),
        branch: None,
        ended: None,
        trails: AttemptTrails::Required,
        trail_runs: Vec::new(),
        no_trail: None,
    }
}

/// An ant of the sweeper: its worktrees in `repo`, its pool stand-in and the board it reads.
struct Rig {
    ant: UserId,
    home: PathBuf,
    worktrees: Arc<Worktrees>,
    pool: Arc<Pool>,
    registration: Option<Registration>,
}

impl Rig {
    async fn new(sweeper: &Sweeper, repo: &Path, name: &str, board: Option<Arc<FakeBoard>>, cap: u64) -> Self {
        let ant = user(name);
        let home = repo.parent().unwrap().join(format!("home-{name}"));
        let worktrees = Arc::new(Worktrees::find(&ant, repo, &home).await.unwrap());
        let pool = Arc::new(Pool::default());
        let mut rig = Self { ant, home, worktrees, pool, registration: None };
        rig.register(sweeper, board, cap, Settings::default());
        rig
    }

    /// Register the ant with `sweeper` again, with `settings`: the newest registration counts.
    fn register(&mut self, sweeper: &Sweeper, board: Option<Arc<FakeBoard>>, cap: u64, settings: Settings) {
        self.registration = Some(sweeper.register(Ant {
            ant: self.ant.clone(),
            worktrees: self.worktrees.clone(),
            threads: self.pool.clone(),
            board: board.map(|board| ("bus".to_owned(), board as Arc<dyn Board>)),
            checks: None,
            cap,
            sweep: settings,
        }));
    }

    /// A worktree of `thread`, last worked in `days` ago, as `ants-vd4` would have it.
    async fn worktree(&self, thread: &str, days: i64) -> PathBuf {
        let thread = self::thread(thread);
        self.worktrees.checkout(&thread).await.unwrap();
        self.worktrees.state().touch(&thread, ago(days));
        self.home.join("worktrees").join(thread.as_str())
    }

    /// The worktree of `thread` for the task `id`, as a wake of its attempt noted.
    async fn task_worktree(&self, thread: &str, task: &Task) -> PathBuf {
        let path = self.worktree(thread, 0).await;
        self.worktrees.works_on(&self.thread(thread), &task.id).await;
        path
    }

    fn thread(&self, name: &str) -> ThreadId {
        self::thread(name)
    }

    fn exists(&self, thread: &str) -> bool {
        self.home.join("worktrees").join(thread).exists()
    }

    fn state(&self) -> State {
        State::read(&self.home).unwrap().expect("a sweep saved the state")
    }

    fn kept(&self, thread: &str) -> (Kind, Option<String>) {
        let state = self.state();
        let worktree = &state.worktrees[&self.thread(thread)];
        (worktree.state.expect("a state"), worktree.why.clone())
    }
}

struct Fx {
    repo: PathBuf,
    sweeper: Sweeper,
}

/// A repository ignoring `target/`, whose worktrees get a megabyte of it with `weigh`, and a sweeper on a disk with
/// half of it free, not the host's: a host short of its floor would else evict every worktree of the tests.
fn fixture(name: &str) -> Option<Fx> {
    let repo = repo(name)?;
    std::fs::write(repo.join(".gitignore"), "target/\n").unwrap();
    run(&repo, &["add", ".gitignore"]);
    commit(&repo, "ignore target");
    Some(Fx { repo, sweeper: roomy_disk() })
}

fn roomy_disk() -> Sweeper {
    Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 50 }))
}

fn weigh(worktree: &Path) {
    std::fs::create_dir_all(worktree.join("target")).unwrap();
    std::fs::write(worktree.join("target/big"), vec![7u8; 1 << 20]).unwrap();
    std::fs::write(worktree.join("target/CACHEDIR.TAG"), "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
}

fn removed(report: &Report) -> Vec<String> {
    let mut removed: Vec<String> = report.removed.iter().map(|(ant, thread)| format!("{ant}/{thread}")).collect();
    removed.sort();
    removed
}

#[tokio::test]
async fn a_thread_with_work_in_flight_keeps_its_worktree_whatever_else_says() {
    let Some(fx) = fixture("sweep-in-flight") else { return };
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, 1).await;
    rig.worktree("busy", 30).await;
    rig.worktree("gone", 30).await;
    rig.pool.expire("busy");
    rig.pool.expire("gone");
    rig.pool.work_on("busy");
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/gone"], "an expired session, but work is in flight on the other");
    assert!(rig.exists("busy") && !rig.exists("gone"));
    assert_eq!(rig.kept("busy").0, Kind::Live);
    assert!(rig.state().over_cap, "what is live alone takes more than the cap");
    assert_eq!(*rig.pool.expired.locked(), [thread("gone")]);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn the_worktree_of_a_live_attempt_or_a_task_another_wait_waits_on_stays() {
    let Some(fx) = fixture("sweep-live") else { return };
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), 1).await;
    // Done tasks, whose worktrees go but for what holds them.
    let (running, waited, reviewed, ended) = (
        task("ants-1", TaskState::Done, Some("dev-a")),
        task("ants-2", TaskState::Done, Some("dev-a")),
        task("ants-3.1", TaskState::Done, Some("dev-a")),
        task("ants-4", TaskState::Done, Some("dev-a")),
    );
    let mut with_attempt = running.clone();
    with_attempt.state = TaskState::Active;
    with_attempt.attempt = Some(attempt("dev-a", "t1"));
    let mut review = reviewed.clone();
    review.kind = TaskKind::Review;
    for (thread, task) in [("t1", &with_attempt), ("t2", &waited), ("t3", &review), ("t4", &ended)] {
        board.put(task);
        rig.task_worktree(thread, task).await;
    }
    // t1 is in the queue as running; t2's task is waited on by another attempt; t3's review by its parent's wait.
    board.enter(&with_attempt, "dev-a", Some("t1"), DueReason::Running, None);
    let other = task("ants-9", TaskState::Waiting, Some("dev-b"));
    let wait = |kind, on: Option<&str>| WaitSpec {
        review_target: None,
        kind,
        on: on.map(str::to_owned),
        deadline: Utc::now(),
    };
    board.enter(&other, "dev-b", Some("x"), DueReason::Parked, Some(wait(WaitKind::Task, Some("ants-2"))));
    let parent = task("ants-3", TaskState::Waiting, Some("dev-b"));
    board.enter(&parent, "dev-b", Some("y"), DueReason::Parked, Some(wait(WaitKind::Review, Some("abc"))));
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/t4"]);
    assert_eq!([rig.exists("t1"), rig.exists("t2"), rig.exists("t3")], [true; 3]);
    assert_eq!(rig.kept("t1").0, Kind::Live);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_task_lost_or_stalled_stays_with_its_ant_and_an_ended_attempt_goes_when_nothing_is_lost() {
    let Some(fx) = fixture("sweep-tasks") else { return };
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), 1).await;
    let tasks = [
        ("open", task("ants-1", TaskState::Open, Some("dev-a"))),
        ("stalled", task("ants-2", TaskState::Stalled, Some("dev-a"))),
        ("deferred", task("ants-3", TaskState::Deferred, Some("dev-a"))),
        ("done", task("ants-4", TaskState::Done, Some("dev-a"))),
        ("failed", task("ants-5", TaskState::Failed, Some("dev-a"))),
        ("moved", task("ants-6", TaskState::Open, Some("dev-b"))),
        ("dirty", task("ants-7", TaskState::Done, Some("dev-a"))),
    ];
    for (thread, task) in &tasks {
        board.put(task);
        let path = rig.task_worktree(thread, task).await;
        if *thread == "dirty" {
            std::fs::write(path.join("notes"), "unsaved").unwrap();
        }
    }
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/done", "dev-a/failed", "dev-a/moved"]);
    for thread in ["open", "stalled", "deferred"] {
        assert!(rig.exists(thread), "{thread}: kept for the ant's next attempt, even past the cap");
        assert_eq!(rig.kept(thread).0, Kind::ActiveTask);
    }
    let (kind, why) = rig.kept("dirty");
    assert_eq!(kind, Kind::KeptUnsaved);
    assert!(why.unwrap().contains("1 uncommitted change"), "an ended attempt with work in it is kept, and said why");
    assert!(rig.state().over_cap);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_thread_with_no_task_goes_after_seven_idle_days_keeping_its_session_or_with_its_session() {
    let Some(fx) = fixture("sweep-idle") else { return };
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    rig.worktree("week", 8).await;
    rig.worktree("young", 6).await;
    rig.worktree("expired", 1).await;
    rig.pool.expire("expired");
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/expired", "dev-a/week"]);
    assert_eq!(*rig.pool.expired.locked(), [thread("expired")], "only the thread whose session is gone is told");
    assert!(rig.exists("young"));
    assert_eq!(rig.kept("young").0, Kind::Idle);
    let removed_state = rig.state().removed;
    assert!(removed_state.contains_key(&thread("week")), "noted for making the worktree again");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

const DEFAULT_CAP: u64 = 100 << 30;

#[tokio::test]
async fn an_idle_harness_is_stopped_before_its_worktree_goes_and_a_busy_one_keeps_it() {
    let Some(fx) = fixture("sweep-release") else { return };
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    rig.worktree("idle", 9).await;
    rig.worktree("late", 9).await;
    rig.pool.busy_at_release.locked().insert(thread("late"));
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/idle"]);
    let mut released = rig.pool.released.locked().clone();
    released.sort();
    assert_eq!(released, [thread("idle"), thread("late")], "asked under the worktree's lock, as a removal begins");
    assert!(rig.exists("late"));
    let (kind, why) = rig.kept("late");
    assert_eq!((kind, why.as_deref()), (Kind::KeptUnsaved, Some("work began on the thread")));
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn pruned_checkouts_still_need_remote_proof_and_obey_idle_and_cap_rules() {
    let Some(fx) = fixture("sweep-pruned") else { return };
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, 3 << 19).await;
    for (name, days) in [("week", 8), ("young", 2), ("busy", 9), ("dirty", 10)] {
        let path = rig.worktree(name, days).await;
        let git = std::fs::read_to_string(path.join(".git")).unwrap();
        std::fs::remove_dir_all(git.strip_prefix("gitdir:").unwrap().trim()).unwrap();
    }
    rig.pool.work_on("busy");
    std::fs::write(rig.home.join("worktrees/dirty/notes"), "work").unwrap();
    assert!(removed(&fx.sweeper.sweep_once().await).is_empty());

    run(&fx.repo, &["init", "--quiet", "--bare", "../origin.git"]);
    run(&fx.repo, &["remote", "add", "origin", "../origin.git"]);
    run(&fx.repo, &["push", "--quiet", "origin", "main"]);
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/week"]);
    std::fs::write(rig.home.join("worktrees/busy/big"), vec![7u8; 2 << 20]).unwrap();
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/young"]);
    assert!(rig.exists("busy") && rig.exists("dirty"));
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_cap_exceeded_removes_the_idlest_young_worktrees_and_stops_at_what_is_live_or_unsaved() {
    let Some(fx) = fixture("sweep-cap") else { return };
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), 3 << 19).await;
    // About 1.5 MiB allowed: two worktrees of a megabyte each are too many, the idlest goes.
    for (name, days) in [("newest", 1), ("middle", 2), ("oldest", 3)] {
        weigh(&rig.worktree(name, days).await);
    }
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/middle", "dev-a/oldest"], "the idlest first, until under the cap");
    assert!(!rig.state().over_cap && rig.exists("newest"));

    // What is unsaved or live stays: nothing is removed for the cap, which is then said to be exceeded.
    let rig = rig.worktree_set(&["unsaved", "owned", "live"], 4).await;
    let path = rig.home.join("worktrees/unsaved");
    std::fs::write(path.join("notes"), "unsaved").unwrap();
    let owned = task("ants-1", TaskState::Open, Some("dev-a"));
    board.put(&owned);
    rig.worktrees.works_on(&thread("owned"), &owned.id).await;
    rig.pool.work_on("live");
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/newest"], "the one young worktree left, nothing it holds being lost");
    assert!(rig.exists("unsaved") && rig.exists("owned") && rig.exists("live"));
    assert!(rig.state().over_cap);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

impl Rig {
    /// Worktrees of the threads `names`, each of a megabyte, idle `days`.
    async fn worktree_set(self, names: &[&str], days: i64) -> Self {
        for name in names {
            weigh(&self.worktree(name, days).await);
        }
        self
    }
}

#[tokio::test]
async fn a_disk_below_its_floor_removes_the_idlest_worktrees_across_ants_until_it_is_not() {
    let Some(mut fx) = fixture("sweep-floor") else { return };
    let homes: Arc<Mutex<Vec<PathBuf>>> = Arc::default();
    let counted = homes.clone();
    // 10 % free, and 3 % more for each worktree gone of the 6 made: 15 % takes two removals.
    fx.sweeper = Sweeper::reading_space(move |_| {
        let left: usize = counted
            .locked()
            .iter()
            .map(|home| std::fs::read_dir(home.join("worktrees")).map_or(0, Iterator::count))
            .sum();
        let gone = 6 - left as u64;
        Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 + 3 * gone })
    });
    let board = Arc::new(FakeBoard::default());
    let a = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), DEFAULT_CAP).await;
    let b = Rig::new(&fx.sweeper, &fx.repo, "dev-b", None, DEFAULT_CAP).await;
    homes.locked().extend([a.home.clone(), b.home.clone()]);
    // From the idlest: a unsaved, a live, b's, a's, b's, a's.
    let unsaved = a.worktree("unsaved", 6).await;
    std::fs::write(unsaved.join("notes"), "unsaved").unwrap();
    a.worktree("live", 6).await;
    a.pool.work_on("live");
    b.worktree("b1", 5).await;
    a.worktree("a1", 4).await;
    b.worktree("b2", 3).await;
    a.worktree("a2", 2).await;
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/a1", "dev-b/b1"], "the idlest across the ants, which stops at 15 % free");
    assert!(a.exists("unsaved") && a.exists("live") && b.exists("b2") && a.exists("a2"));
    let floor = a.state().disk_floor.unwrap();
    assert_eq!((floor.free_percent, floor.below_floor), (16, false));
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn floor_eviction_stops_when_the_free_space_cannot_be_read_again() {
    let Some(mut fx) = fixture("sweep-floor-blind") else { return };
    let home: Arc<Mutex<Option<PathBuf>>> = Arc::default();
    let watched = home.clone();
    // Short of the floor, readable while all four worktrees stand and unreadable once one is gone.
    fx.sweeper = Sweeper::reading_space(move |_| {
        let left =
            watched.locked().as_ref().map_or(4, |home| std::fs::read_dir(home.join("worktrees")).unwrap().count());
        if left < 4 {
            Err(std::io::Error::other("no reading"))
        } else {
            Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 5 })
        }
    });
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    *home.locked() = Some(rig.home.clone());
    let rig = rig.worktree_set(&["w1", "w2", "w3", "w4"], 3).await;
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report).len(), 1, "one removal, then the disk is no longer known to be short");
    assert_eq!(std::fs::read_dir(rig.home.join("worktrees")).unwrap().count(), 3);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_floor_that_cannot_be_reached_is_said_and_removes_only_what_nothing_is_lost_by() {
    let Some(mut fx) = fixture("sweep-floor-short") else { return };
    fx.sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 2 }));
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    rig.worktree("young", 1).await;
    let live = rig.worktree("live", 9).await;
    rig.pool.work_on("live");
    std::fs::write(live.join("notes"), "work").unwrap();
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/young"]);
    assert!(rig.exists("live"));
    let floor = rig.state().disk_floor.unwrap();
    assert_eq!((floor.free_percent, floor.below_floor), (2, true), "still below, for `ants doctor` to warn");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
struct Detached {
    _output: std::io::BufReader<std::process::ChildStdout>,
    child: std::process::Child,
    input: Option<std::process::ChildStdin>,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Detached {
    fn in_dir(dir: &Path) -> Self {
        Self::spawn(dir, false)
    }

    fn spawn(dir: &Path, non_dumpable: bool) -> Self {
        use std::io::{BufRead, BufReader};
        use std::process::{Command, Stdio};

        let mut command = Command::new("sh");
        command.args(["-c", "printf 'ready\\n'; read -r line"]).current_dir(dir);
        #[cfg(target_os = "linux")]
        if non_dumpable {
            command = Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "worktrees::sweep::tests::a_same_user_non_dumpable_process_is_skipped_but_an_ordinary_process_is_still_seen",
                    "--nocapture",
                ])
                .env("ANTS_TEST_WORKTREE_NON_DUMPABLE", "1")
                .current_dir(dir);
        }
        #[cfg(not(target_os = "linux"))]
        assert!(!non_dumpable);
        command.stdin(Stdio::piped()).stdout(Stdio::piped());
        let mut child = command.spawn().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(output.read_line(&mut line).unwrap(), 0, "the child exited without being ready");
            if line == "ready\n" {
                break;
            }
        }
        let input = child.stdin.take();
        Self { _output: output, child, input }
    }

    fn pid(&self) -> i32 {
        i32::try_from(self.child.id()).unwrap()
    }

    fn finish(&mut self) {
        use std::io::Write as _;

        self.input.take().unwrap().write_all(b"done\n").unwrap();
        assert!(self.child.wait().unwrap().success());
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Drop for Detached {
    fn drop(&mut self) {
        if self.input.is_some() {
            self.finish();
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn a_detached_process_keeps_a_no_task_checkout_below_the_floor_until_it_ends() {
    let Some(mut fx) = fixture("sweep-detached-floor") else { return };
    fx.sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }));
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    let path = rig.worktree("young", 1).await;
    let other = rig.worktree("other", 2).await;
    let nested = path.join("sub");
    let mut detached = Detached::in_dir(&nested);
    let _sibling = Detached::in_dir(&other);
    // The other checkout is itself in use; its process must not protect this one once its process ends.
    assert!(removed(&fx.sweeper.sweep_once().await).is_empty());
    assert!(path.exists() && other.exists());
    let (kind, why) = rig.kept("young");
    assert_eq!(kind, Kind::KeptUnsaved);
    assert_eq!(why.as_deref(), Some(format!("process {} is working in the checkout", detached.pid()).as_str()));
    assert!(rig.state().worktrees[&thread("young")].why.is_some());

    detached.finish();
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/young"]);
    assert!(!path.exists() && other.exists());
    drop(_sibling);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_same_user_non_dumpable_process_is_skipped_but_an_ordinary_process_is_still_seen() {
    if std::env::var_os("ANTS_TEST_WORKTREE_NON_DUMPABLE").is_some() {
        use std::io::{BufRead, BufReader, Write};

        // SAFETY: PR_SET_DUMPABLE takes one integer argument; this is after exec, which would reset it.
        assert_eq!(unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) }, 0);
        println!("\nready");
        std::io::stdout().flush().unwrap();
        let mut line = String::new();
        BufReader::new(std::io::stdin()).read_line(&mut line).unwrap();
        assert_eq!(line, "done\n");
        return;
    }
    let Some(fx) = fixture("sweep-non-dumpable") else { return };
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    let path = rig.worktree("idle", 8).await;
    let other = rig.worktree("other", 8).await;
    let mut hidden = Detached::spawn(&other, true);
    assert!(hidden.child.try_wait().unwrap().is_none());
    use std::os::unix::fs::MetadataExt as _;
    assert_eq!(std::fs::metadata(format!("/proc/{}", hidden.pid())).unwrap().uid(), rustix::process::getuid().as_raw());
    let cwd = std::fs::read_link(format!("/proc/{}/cwd", hidden.pid()));
    if rustix::process::getuid().as_raw() != 0 || cwd.is_err() {
        assert_eq!(
            cwd.expect_err("the same user's non-dumpable cwd is hidden").kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }
    assert_eq!(crate::worktrees::processes::in_worktree(&path, &[]).unwrap(), None);
    let mut ordinary = Detached::in_dir(&path.join("sub"));
    assert_eq!(crate::worktrees::processes::in_worktree(&path, &[]).unwrap(), Some(ordinary.pid()));
    ordinary.finish();
    hidden.finish();
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn detached_processes_keep_ended_idle_and_expired_checkouts_and_only_the_idle_harness_is_excluded() {
    let Some(fx) = fixture("sweep-detached-eligibility") else { return };
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), 1).await;
    let done = task("ants-1", TaskState::Done, Some("dev-a"));
    board.put(&done);
    let ended = rig.task_worktree("ended", &done).await;
    let idle = rig.worktree("idle", 8).await;
    let expired = rig.worktree("expired", 1).await;
    rig.pool.expire("expired");
    let mut ended = Detached::in_dir(&ended);
    let mut idle = Detached::in_dir(&idle);
    let mut expired = Detached::in_dir(&expired);
    assert!(removed(&fx.sweeper.sweep_once().await).is_empty());
    for name in ["ended", "idle", "expired"] {
        assert_eq!(rig.kept(name).0, Kind::KeptUnsaved);
        assert!(rig.kept(name).1.unwrap().contains("is working in the checkout"));
    }
    ended.finish();
    idle.finish();
    expired.finish();
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/ended", "dev-a/expired", "dev-a/idle"]);

    let harness = rig.worktree("harness", 8).await;
    let mut own = Detached::in_dir(&harness);
    let start = crate::harness::native::process_start(own.pid()).unwrap();
    rig.pool.harnesses.locked().insert(thread("harness"), vec![(own.pid(), start)]);
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/harness"], "the idle harness itself does not count");
    own.finish();
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn a_detached_process_keeps_a_checkout_under_the_cap_until_it_ends() {
    let Some(fx) = fixture("sweep-detached-cap") else { return };
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, 1).await;
    let path = rig.worktree("young", 1).await;
    let mut detached = Detached::in_dir(&path);
    assert!(fx.sweeper.sweep_once().await.removed.is_empty());
    assert!(path.exists());
    assert!(rig.kept("young").1.unwrap().contains("is working in the checkout"));
    detached.finish();
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/young"]);
    assert!(!path.exists());
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn unreadable_processes_keep_the_checkout_and_a_second_check_repeats_under_the_lock() {
    let Some(mut fx) = fixture("sweep-processes-unreadable") else { return };
    let reads = Arc::new(AtomicUsize::new(0));
    let scanned = reads.clone();
    fx.sweeper = fx.sweeper.with_processes(move |_, _| {
        let read = scanned.fetch_add(1, Ordering::Relaxed);
        if read == 0 {
            Err(std::io::Error::other("process listing unavailable"))
        } else if read == 2 {
            Ok(Some(321))
        } else {
            Ok(None)
        }
    });
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    let path = rig.worktree("idle", 8).await;
    assert!(removed(&fx.sweeper.sweep_once().await).is_empty());
    assert!(path.exists());
    assert!(rig.kept("idle").1.unwrap().contains("process listing unavailable"));
    assert!(!rig.state().removed.contains_key(&thread("idle")));
    assert!(removed(&fx.sweeper.sweep_once().await).is_empty(), "the second read sees a process that just started");
    assert!(path.exists());
    assert_eq!(rig.kept("idle").1.as_deref(), Some("process 321 is working in the checkout"));
    assert!(!rig.state().removed.contains_key(&thread("idle")), "a final guard failure rolls back recreation state");
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/idle"]);
    assert_eq!(reads.load(Ordering::Relaxed), 5);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn unavailable_harness_processes_keep_the_checkout_and_recover_without_releasing_it() {
    let Some(fx) = fixture("sweep-harness-processes-unavailable") else { return };
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    let path = rig.worktree("idle", 8).await;
    rig.pool.unavailable_harnesses.locked().insert(thread("idle"));
    assert!(fx.sweeper.sweep_once().await.removed.is_empty());
    assert!(path.exists());
    assert!(rig.kept("idle").1.unwrap().contains("harness processes could not be asked"));
    assert!(rig.pool.released.locked().is_empty());
    rig.pool.unavailable_harnesses.locked().clear();
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/idle"]);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_board_that_cannot_be_read_keeps_every_worktree() {
    let Some(fx) = fixture("sweep-down") else { return };
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), 1).await;
    let done = task("ants-1", TaskState::Done, Some("dev-a"));
    board.put(&done);
    rig.task_worktree("ended", &done).await;
    rig.worktree("idle", 30).await;
    rig.pool.expire("idle");
    board.down.store(true, Ordering::Relaxed);
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), Vec::<String>::new(), "no worktree goes on a bus that cannot be read");
    for thread in ["ended", "idle"] {
        let (kind, why) = rig.kept(thread);
        assert_eq!(kind, Kind::KeptUnsaved);
        assert!(why.unwrap().contains("could not read the task queue"), "{thread}");
    }
    assert_eq!(board.queue_reads.load(Ordering::Relaxed), 1, "read once for the two threads");

    board.down.store(false, Ordering::Relaxed);
    rig.pool.deaf.store(true, Ordering::Relaxed);
    assert!(fx.sweeper.sweep_once().await.removed.is_empty(), "nor when the ant's pool cannot be asked");
    rig.pool.deaf.store(false, Ordering::Relaxed);
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/ended", "dev-a/idle"], "all goes once it can be");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn the_tasks_of_worktrees_never_looked_up_are_read_once() {
    let Some(fx) = fixture("sweep-backfill") else { return };
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), DEFAULT_CAP).await;
    let (done, open) = (task("ants-1", TaskState::Done, Some("dev-a")), task("ants-2", TaskState::Open, Some("dev-a")));
    board.put(&done);
    board.put(&open);
    // As left by a daemon from before the state file: worktrees on disk, nothing known of them.
    for name in ["ended", "owned", "plain"] {
        rig.worktree(name, 0).await;
        rig.worktrees.state().forget_worktree(&thread(name));
    }
    *board.threads_of.locked() = vec![(thread("ended"), done.id.clone()), (thread("owned"), open.id.clone())];
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/ended"]);
    assert_eq!(board.backfills.load(Ordering::Relaxed), 1);
    let state = rig.state();
    assert_eq!(state.task_of(&thread("owned")), Some(&open.id));
    assert!(state.worktrees[&thread("plain")].task_checked && state.task_of(&thread("plain")).is_none());

    rig.worktree("fresh", 0).await;
    fx.sweeper.sweep_once().await;
    assert_eq!(board.backfills.load(Ordering::Relaxed), 1, "a worktree made since is known to have no task");

    board.down.store(true, Ordering::Relaxed);
    rig.worktrees.state().forget_worktree(&thread("fresh"));
    fx.sweeper.sweep_once().await;
    let (kind, why) = rig.kept("fresh");
    assert_eq!(kind, Kind::KeptUnsaved);
    assert!(why.unwrap().contains("could not read the tasks"));
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn ants_of_one_connection_share_the_queue_read_and_a_dropped_registration_is_swept_no_more() {
    let Some(fx) = fixture("sweep-shared") else { return };
    let board = Arc::new(FakeBoard::default());
    let a = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), DEFAULT_CAP).await;
    let mut b = Rig::new(&fx.sweeper, &fx.repo, "dev-b", Some(board.clone()), DEFAULT_CAP).await;
    let done = task("ants-1", TaskState::Done, Some("dev-a"));
    board.put(&done);
    a.task_worktree("a1", &done).await;
    b.task_worktree("b1", &done).await;
    drop(b.registration.take());
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(removed(&report), ["dev-a/a1"]);
    assert!(b.exists("b1"), "the ant that stopped serving is left alone");
    b.registration = Some(fx.sweeper.register(Ant {
        ant: b.ant.clone(),
        worktrees: b.worktrees.clone(),
        threads: b.pool.clone(),
        board: Some(("bus".to_owned(), board.clone() as Arc<dyn Board>)),
        checks: None,
        cap: DEFAULT_CAP,
        sweep: Settings::default(),
    }));
    let reads = board.queue_reads.load(Ordering::Relaxed);
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-b/b1"]);
    assert_eq!(board.queue_reads.load(Ordering::Relaxed), reads + 1);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_branch_left_without_a_worktree_goes_once_its_session_is_gone_and_the_file_tells_what_was_found() {
    let Some(fx) = fixture("sweep-orphans") else { return };
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, 5 << 20).await;
    for name in ["orphan", "alive"] {
        std::fs::remove_dir_all(rig.worktree(name, 0).await).unwrap();
    }
    run(&fx.repo, &["branch", "ants/dev-a/hand"]);
    rig.pool.expire("orphan");
    let kept = rig.worktree("kept", 1).await;
    weigh(&kept);
    std::fs::write(kept.join("notes"), "unsaved").unwrap();
    rig.pool.expire("kept");
    fx.sweeper.sweep_once().await;
    let branches = run(&fx.repo, &["branch", "--list", "ants/*", "--format=%(refname:short)"]);
    assert_eq!(branches.lines().collect::<Vec<_>>(), ["ants/dev-a/alive", "ants/dev-a/hand", "ants/dev-a/kept"]);
    let state = rig.state();
    assert!(state.swept_at.is_some() && state.cap_bytes == 5 << 20);
    let worktree = &state.worktrees[&thread("kept")];
    assert!(worktree.size_bytes.unwrap() >= 1 << 20 && worktree.size_at.is_some());
    assert_eq!(state.total_bytes, worktree.size_bytes.unwrap());
    assert_eq!(worktree.state, Some(Kind::KeptUnsaved));
    assert_eq!(worktree.why.as_deref(), Some("1 uncommitted change (1 untracked)"));
    assert_eq!(worktree.branch.as_deref(), Some("ants/dev-a/kept"));
    let text = std::fs::read_to_string(rig.home.join(FILE)).unwrap();
    assert!(text.contains("kept_unsaved"), "{text}");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_size_measured_stands_for_an_hour_while_no_work_came_and_is_measured_again_otherwise() {
    let Some(fx) = fixture("sweep-sizes") else { return };
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    weigh(&rig.worktree("a", 1).await);
    fx.sweeper.sweep_once().await;
    let first = rig.state().worktrees[&thread("a")].clone();
    let big = first.size_bytes.unwrap();
    assert!(big >= 1 << 20);
    std::fs::remove_file(rig.home.join("worktrees/a/target/big")).unwrap();
    fx.sweeper.sweep_once().await;
    assert_eq!(rig.state().worktrees[&thread("a")].size_bytes, Some(big), "the size stands");
    assert_eq!(rig.state().worktrees[&thread("a")].size_at, first.size_at);
    rig.worktrees.state().touch(&thread("a"), Utc::now());
    fx.sweeper.sweep_once().await;
    assert!(rig.state().worktrees[&thread("a")].size_bytes.unwrap() < big, "work since: measured again");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn the_sweeper_asks_a_real_pool_through_its_channel_and_stops_idle_harnesses_before_their_worktrees_go() {
    use crate::pool::{Pool as RealPool, SessionStore, fake};

    let Some(fx) = fixture("sweep-pool") else { return };
    let ant = user("dev-a");
    let home = fx.repo.parent().unwrap().join("home");
    let (launch, log, _) = fake::launch();
    let store = SessionStore::memory();
    let worktrees = Worktrees::find(&ant, &fx.repo, &home).await.unwrap();
    let pool = RealPool::new(launch.in_dir(fx.repo.clone()), store.clone(), 4, std::time::Duration::from_secs(60))
        .with_worktrees(worktrees);
    let board = Arc::new(FakeBoard::default());
    let (link, answers) = channel();
    let _registration = fx.sweeper.register(Ant {
        ant: ant.clone(),
        worktrees: pool.swept_worktrees().unwrap(),
        threads: Arc::new(link),
        board: Some(("bus".to_owned(), board.clone() as Arc<dyn Board>)),
        checks: None,
        cap: DEFAULT_CAP,
        sweep: Settings::default(),
    });
    let done = task("ants-1", TaskState::Done, Some("dev-a"));
    board.put(&done);
    for name in ["t1", "t2", "t3"] {
        pool.swept_worktrees().unwrap().works_on(&thread(name), &done.id).await;
        pool.prompt(&thread(name), "work").await.unwrap();
    }
    // t1 has a message in hand; t2 and t3 idle harnesses, whose prompts ended.
    pool.set_in_hand(HashSet::from([thread("t1")]));
    assert_eq!((pool.live(), log.locked().starts), (3, 3));
    let report = tokio::select! {
        report = fx.sweeper.sweep_once() => report,
        () = answers.serve(&pool) => unreachable!("the channel stays open"),
    };
    assert_eq!(removed(&report), ["dev-a/t2", "dev-a/t3"], "t1 has a message in hand");
    assert_eq!(pool.live(), 1, "the idle harnesses stopped with their worktrees");
    assert!(home.join("worktrees/t1").is_dir() && !home.join("worktrees/t2").exists());
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn shared_repository_fetches_with_each_owners_environment() {
    let Some(fx) = fixture("sweep-owner-env") else { return };
    let mut a = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, 0).await;
    let b = Rig::new(&fx.sweeper, &fx.repo, "dev-b", None, 0).await;
    a.worktree("first", 30).await;
    b.worktree("second", 30).await;
    run(&fx.repo, &["clone", "--bare", ".", "../upstream.git"]);
    run(&fx.repo, &["remote", "add", "origin", "../missing.git"]);
    let env = [
        ("GIT_CONFIG_COUNT".to_owned(), "1".to_owned()),
        ("GIT_CONFIG_KEY_0".to_owned(), "url.../upstream.git.insteadOf".to_owned()),
        ("GIT_CONFIG_VALUE_0".to_owned(), "../missing.git".to_owned()),
    ]
    .into();
    a.registration = Some(fx.sweeper.register(Ant {
        ant: a.ant.clone(),
        worktrees: a.worktrees.clone(),
        threads: a.pool.clone(),
        board: None,
        checks: Some(PrChecks { env, ..Default::default() }),
        cap: 0,
        sweep: Settings::default(),
    }));
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/first"]);
    assert!(b.exists("second"));
    let why = b.kept("second").1.unwrap();
    assert!(why.starts_with("could not fetch remote origin (") && why.contains("missing.git"), "{why}");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

/// Serve the bare repository `dir` at `/r` over Git's dumb HTTP protocol to clients authenticating as `ant` with
/// password `secret`, answering 401 to the others. Returns the repository's URL.
fn serve_with_password(dir: PathBuf) -> String {
    use std::io::{BufRead as _, BufReader, Write as _};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request = String::new();
            let _ = reader.read_line(&mut request);
            let path = request.split_whitespace().nth(1).unwrap_or("/").split('?').next().unwrap_or("/").to_owned();
            let mut authorized = false;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                authorized |= line.trim_end().eq_ignore_ascii_case("authorization: Basic YW50OnNlY3JldA==");
            }
            let file = path.strip_prefix("/r/").map(|path| dir.join(path)).filter(|file| file.is_file());
            let (status, body) = match file {
                _ if !authorized => ("401 Unauthorized\r\nWWW-Authenticate: Basic realm=\"git\"", Vec::new()),
                Some(file) => ("200 OK", std::fs::read(file).unwrap()),
                None => ("404 Not Found", Vec::new()),
            };
            let head = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
            let _ = stream.write_all(head.as_bytes()).and_then(|()| stream.write_all(&body));
        }
    });
    format!("{url}/r")
}

#[tokio::test]
async fn a_remote_whose_credential_helper_needs_the_owners_environment_is_fetched_with_it() {
    let Some(fx) = fixture("sweep-owner-credentials") else { return };
    let mut a = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, 0).await;
    let b = Rig::new(&fx.sweeper, &fx.repo, "dev-b", None, 0).await;
    a.worktree("first", 30).await;
    b.worktree("second", 30).await;
    let upstream = fx.repo.parent().unwrap().join("upstream.git");
    run(&fx.repo, &["clone", "--quiet", "--bare", ".", upstream.to_str().unwrap()]);
    run(&upstream, &["update-server-info"]);
    let url = serve_with_password(upstream);
    run(&fx.repo, &["remote", "add", "origin", &url]);
    // As `anthub setup` writes it: the helper answers only with the ant's credentials in its environment. The reset
    // keeps the machine's helpers, as a keychain, out of the test.
    let key = format!("credential.{}.helper", url.trim_end_matches("/r"));
    run(&fx.repo, &["config", "--add", &key, ""]);
    let helper = r#"!f() { if test "$1" = get && test -n "$FORGE_TOKEN"; then echo username=ant; echo "password=$FORGE_TOKEN"; fi; }; f"#;
    run(&fx.repo, &["config", "--add", &key, helper]);
    a.registration = Some(fx.sweeper.register(Ant {
        ant: a.ant.clone(),
        worktrees: a.worktrees.clone(),
        threads: a.pool.clone(),
        board: None,
        checks: Some(PrChecks { env: [("FORGE_TOKEN".to_owned(), "secret".to_owned())].into(), ..Default::default() }),
        cap: 0,
        sweep: Settings::default(),
    }));
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/first"]);
    assert!(b.exists("second"));
    let why = b.kept("second").1.unwrap();
    assert!(why.starts_with("could not fetch remote origin (git fetch "), "{why}");
    assert!(why.contains("unable to get password from user"), "Git's error is kept: {why}");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn the_first_sweep_counts_a_fast_forward_even_when_another_remote_fails() {
    let Some(fx) = fixture("sweep-fast-forward") else { return };
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    let path = rig.worktree("pushed", 10).await;
    run(&fx.repo, &["clone", "--bare", ".", "../origin.git"]);
    run(&fx.repo, &["remote", "add", "origin", "../origin.git"]);
    run(&fx.repo, &["remote", "add", "forgejo", "../missing.git"]);
    run(&fx.repo, &["fetch", "--quiet", "origin"]);
    commit(&path, "advance main upstream");
    // Push by path so origin/main advances only on the sweep's fetch.
    run(&fx.repo, &["push", "--quiet", "../origin.git", "ants/dev-a/pushed:main"]);
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/pushed"]);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_failed_remote_does_not_block_sweeping_pushed_worktrees() {
    let Some(fx) = fixture("sweep-partial-fetch") else { return };
    let a = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    let b = Rig::new(&fx.sweeper, &fx.repo, "dev-b", None, DEFAULT_CAP).await;
    let path = a.worktree("pushed", 10).await;
    b.worktree("idle", 10).await;
    run(&fx.repo, &["clone", "--bare", ".", "../origin.git"]);
    run(&fx.repo, &["remote", "add", "origin", "../origin.git"]);
    run(&fx.repo, &["remote", "add", "forgejo", "../missing.git"]);
    commit(&path, "pushed work");
    run(&fx.repo, &["push", "--quiet", "origin", "ants/dev-a/pushed"]);

    let log = fx.repo.parent().unwrap().join("sweep.log");
    let subscriber =
        tracing_subscriber::fmt().with_writer(Arc::new(std::fs::File::create(&log).unwrap())).without_time().finish();
    let guard = ants_test_support::capture_logs(subscriber);
    let warnings = || std::fs::read_to_string(&log).unwrap().matches("fetching a remote to check worktrees").count();
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/pushed", "dev-b/idle"]);
    assert_eq!(warnings(), 1);

    a.worktree("first", 10).await;
    b.worktree("second", 10).await;
    std::fs::remove_dir_all(fx.repo.parent().unwrap().join("origin.git")).unwrap();
    assert!(removed(&fx.sweeper.sweep_once().await).is_empty());
    assert!(a.exists("first") && b.exists("second"));
    assert_eq!(warnings(), 3, "one new warning for each failed remote");
    drop(guard);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

/// Make what `path` holds look last written two hours ago, `path` itself included.
fn cool(path: &Path) {
    let old = std::time::SystemTime::now() - Duration::from_hours(2);
    let mut pending = vec![path.to_owned()];
    while let Some(at) = pending.pop() {
        if at.is_dir() {
            pending.extend(std::fs::read_dir(&at).unwrap().map(|entry| entry.unwrap().path()));
        }
        let file = std::fs::File::open(&at).unwrap();
        file.set_times(std::fs::FileTimes::new().set_modified(old)).unwrap();
    }
}

/// A disk 10 % free, 3 % more for each of `watched` whose `target/` is gone.
fn freed_by_targets(watched: &Arc<Mutex<Vec<PathBuf>>>) -> Sweeper {
    let watched = watched.clone();
    Sweeper::reading_space(move |_| {
        let gone = watched.locked().iter().filter(|w| std::fs::symlink_metadata(w.join("target")).is_err()).count();
        Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 + 3 * gone as u64 })
    })
}

fn targets(report: &Report) -> Vec<String> {
    report.targets.iter().map(|(ant, thread)| format!("{ant}/{thread}")).collect()
}

fn scratch_target(root: &Path, checkout: &Path) -> PathBuf {
    std::fs::create_dir_all(checkout).unwrap();
    let name = format!("{}-{:08x}", checkout.file_name().unwrap().to_str().unwrap(), super::scratch::hash(checkout));
    let target = root.join(name);
    std::fs::create_dir_all(&target).unwrap();
    std::fs::write(target.join(".ants-checkout"), format!("{}\n", checkout.display())).unwrap();
    std::fs::write(target.join("CACHEDIR.TAG"), "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
    std::fs::write(target.join("output"), "build output").unwrap();
    target
}

#[tokio::test]
async fn scratch_targets_go_before_worktrees_in_newest_write_order_and_stop_at_the_floor() {
    let Some(fx) = fixture("sweep-scratch-order") else { return };
    let base = fx.repo.parent().unwrap();
    let root = base.join("scratch");
    let (old, new, warm, live) = (base.join("old"), base.join("new"), base.join("warm"), base.join("live"));
    let old = scratch_target(&root, &old);
    let new = scratch_target(&root, &new);
    let warm = scratch_target(&root, &warm);
    let live = scratch_target(&root, &live);
    cool(&old);
    cool(&new);
    cool(&live);
    let age = std::time::SystemTime::now() - Duration::from_mins(90);
    std::fs::File::open(&new).unwrap().set_times(std::fs::FileTimes::new().set_modified(age)).unwrap();
    let free = Arc::new(AtomicUsize::new(50));
    let disk = free.clone();
    let first = old.clone();
    let sweeper = Sweeper::reading_space(move |_| {
        let at = if first.exists() { disk.load(Ordering::Relaxed) } else { 50 };
        Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: at as u64 })
    })
    .with_scratch(root.clone())
    .with_processes(move |path, _| Ok((path.file_name().unwrap() == "live").then_some(42)));
    let rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    let worktree = rig.worktree("young", 1).await;
    weigh(&worktree);
    cool(&worktree.join("target"));
    assert!(sweeper.sweep_once().await.scratch_targets.is_empty());
    free.store(10, Ordering::Relaxed);
    let report = sweeper.sweep_once().await;
    assert_eq!(report.scratch_targets, std::slice::from_ref(&old));
    assert!(!old.exists() && new.exists() && warm.exists() && live.exists() && worktree.join("target").exists());
    assert!(root.exists());
    assert_eq!(rig.state().scratch_targets.get(&old), Some(&rig.state().swept_at.unwrap()));
    std::fs::remove_dir_all(base).unwrap();
}

#[tokio::test]
async fn scratch_targets_protect_live_checkout_processes_locks_links_and_unreadable_or_invalid_children() {
    let Some(fx) = fixture("sweep-scratch-safety") else { return };
    let base = fx.repo.parent().unwrap();
    let root = base.join("scratch");
    let good = scratch_target(&root, &base.join("good"));
    let live = scratch_target(&root, &base.join("live"));
    let invalid = scratch_target(&root, &base.join("invalid"));
    let lock = scratch_target(&root, &base.join("lock"));
    let untagged = scratch_target(&root, &base.join("untagged"));
    for target in [&good, &live, &invalid, &lock, &untagged] {
        cool(target);
    }
    std::fs::write(invalid.join(".ants-checkout"), "/wrong\n").unwrap();
    std::fs::remove_file(untagged.join("CACHEDIR.TAG")).unwrap();
    let lock_file = std::fs::File::create(lock.join(".cargo-lock")).unwrap();
    lock_file.lock().unwrap();
    let file = root.join("file");
    std::fs::write(&file, "file").unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&good, root.join("linked")).unwrap();
        std::os::unix::fs::symlink(&good, root.join("symlink")).unwrap();
    }
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_scratch(root.clone())
        .with_processes(move |path, _| if path.file_name().unwrap() == "live" { Ok(Some(42)) } else { Ok(None) });
    let _rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    let report = sweeper.sweep_once().await;
    assert_eq!(report.scratch_targets, std::slice::from_ref(&good));
    assert!(live.exists() && invalid.exists() && lock.exists() && untagged.exists() && file.exists() && root.exists());
    #[cfg(unix)]
    assert!(std::fs::symlink_metadata(root.join("linked")).unwrap().is_symlink());
    std::fs::remove_dir_all(base).unwrap();
}

#[tokio::test]
async fn scratch_target_processes_arriving_or_failing_before_deletion_keep_the_target() {
    let Some(fx) = fixture("sweep-scratch-process") else { return };
    let base = fx.repo.parent().unwrap();
    let root = base.join("scratch");
    let target = scratch_target(&root, &base.join("checkout"));
    cool(&target);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_scratch(root.clone())
        .with_processes(move |_, _| if seen.fetch_add(1, Ordering::Relaxed) >= 2 { Ok(Some(42)) } else { Ok(None) });
    let _rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    assert!(sweeper.sweep_once().await.scratch_targets.is_empty());
    assert!(target.exists());
    let failing = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_scratch(root)
        .with_processes(|_, _| Err(std::io::Error::other("processes unavailable")));
    let _rig = Rig::new(&failing, &fx.repo, "dev-b", None, DEFAULT_CAP).await;
    assert!(failing.sweep_once().await.scratch_targets.is_empty());
    assert!(target.exists());
    std::fs::remove_dir_all(base).unwrap();
}

#[tokio::test]
async fn a_scratch_target_interrupted_after_removing_the_tag_is_reclaimed_on_the_next_sweep() {
    let Some(fx) = fixture("sweep-scratch-interrupted") else { return };
    let base = fx.repo.parent().unwrap();
    let root = base.join("scratch");
    let target = scratch_target(&root, &base.join("checkout"));
    let warm = scratch_target(&root, &base.join("warm"));
    let invalid = scratch_target(&root, &base.join("invalid"));
    for path in [&target, &warm, &invalid] {
        std::fs::remove_file(path.join("output")).unwrap();
        std::fs::remove_file(path.join("CACHEDIR.TAG")).unwrap();
    }
    std::fs::write(invalid.join("unknown"), "not a marker-only interruption").unwrap();
    cool(&target);
    cool(&invalid);
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_scratch(root.clone())
        .with_processes(|_, _| Ok(None));
    let rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    assert_eq!(sweeper.sweep_once().await.scratch_targets, std::slice::from_ref(&target));
    assert!(!target.exists() && warm.exists() && invalid.exists());
    assert!(rig.state().scratch_targets.contains_key(&target));
    std::fs::remove_dir_all(base).unwrap();
}

#[tokio::test]
async fn gone_scratch_checkouts_are_reclaimed_but_warm_locked_live_and_replaced_paths_stay() {
    let Some(fx) = fixture("sweep-scratch-gone") else { return };
    let base = fx.repo.parent().unwrap();
    let root = base.join("scratch");
    let paths = ["gone", "warm", "locked", "live", "file", "linked", "interrupted", "unreadable"];
    let targets = paths.map(|name| (name, base.join(name), scratch_target(&root, &base.join(name))));
    for (_, _, target) in &targets {
        cool(target);
    }
    for (name, checkout, target) in &targets {
        if *name == "warm" {
            std::fs::write(target.join("recent"), "a recent write").unwrap();
        } else if *name == "interrupted" {
            std::fs::remove_file(target.join("output")).unwrap();
            std::fs::remove_file(target.join("CACHEDIR.TAG")).unwrap();
        } else if *name == "unreadable" {
            std::fs::remove_dir(checkout).unwrap();
            std::fs::write(checkout, "not a directory").unwrap();
            continue;
        }
        std::fs::remove_dir(checkout).unwrap();
    }
    std::fs::write(&targets[4].1, "replaced by a file").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(base.join("missing"), &targets[5].1).unwrap();
    let locks = std::fs::File::create(targets[2].2.join(".cargo-lock")).unwrap();
    locks.lock().unwrap();
    cool(&targets[2].2);
    cool(&targets[6].2);
    let live_target = targets[3].2.clone();
    let checkouts = targets.iter().map(|(_, checkout, _)| checkout.clone()).collect::<HashSet<_>>();
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_scratch(root)
        .with_processes(move |path, _| {
            assert!(!checkouts.contains(path), "a gone checkout must not be scanned: {}", path.display());
            Ok((path == live_target).then_some(42))
        });
    let _rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    let report = sweeper.sweep_once().await;
    assert!(report.scratch_targets.contains(&targets[0].2));
    assert!(report.scratch_targets.contains(&targets[6].2));
    #[cfg(not(unix))]
    assert!(report.scratch_targets.contains(&targets[5].2));
    assert!(!targets[0].2.exists() && !targets[6].2.exists());
    for index in [1, 2, 3, 4, 7] {
        assert!(targets[index].2.exists(), "{}", targets[index].0);
    }
    #[cfg(unix)]
    assert!(targets[5].2.exists());
    std::fs::remove_dir_all(base).unwrap();
}

#[tokio::test]
async fn a_gone_scratch_checkout_returning_before_deletion_rechecks_its_process() {
    let Some(fx) = fixture("sweep-scratch-returning") else { return };
    let base = fx.repo.parent().unwrap();
    let root = base.join("scratch");
    let checkout = base.join("checkout");
    let target = scratch_target(&root, &checkout);
    cool(&target);
    std::fs::remove_dir(&checkout).unwrap();
    let seen = checkout.clone();
    let at = target.clone();
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_scratch(root)
        .with_processes(move |path, _| {
            if path == at {
                if !seen.exists() {
                    std::fs::create_dir(&seen).unwrap();
                }
                Ok(None)
            } else if path == seen {
                Ok(Some(42))
            } else {
                panic!("unexpected process scan: {}", path.display());
            }
        });
    let _rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    assert!(sweeper.sweep_once().await.scratch_targets.is_empty());
    assert!(checkout.is_dir() && target.is_dir());
    std::fs::remove_dir_all(base).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_scratch_checkout_lookup_error_other_than_not_found_keeps_its_target() {
    let Some(fx) = fixture("sweep-scratch-lookup-error") else { return };
    let base = fx.repo.parent().unwrap();
    let root = base.join("scratch");
    let checkout = base.join("parent/checkout");
    let target = scratch_target(&root, &checkout);
    cool(&target);
    std::fs::remove_dir_all(checkout.parent().unwrap()).unwrap();
    std::fs::write(checkout.parent().unwrap(), "not a directory").unwrap();
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_scratch(root)
        .with_processes(|_, _| panic!("lookup errors must prevent process checks"));
    let _rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    assert!(sweeper.sweep_once().await.scratch_targets.is_empty());
    assert!(target.exists());
    std::fs::remove_dir_all(base).unwrap();
}

#[tokio::test]
async fn copilot_session_targets_go_only_below_the_floor_and_preserve_source_history_and_live_sessions() {
    let Some(fx) = fixture("sweep-session-targets") else { return };
    let root = fx.repo.parent().unwrap().join("sessions");
    let checkout = root.join("idle/files/checkout");
    let live = root.join("live/files/checkout");
    let recent = root.join("recent/files/checkout");
    let tracked = root.join("tracked/files/checkout");
    let untagged = root.join("untagged/files/checkout");
    let no_git = root.join("no-git/files/checkout");
    let linked = root.join("linked/files/checkout");
    for path in [&checkout, &live, &recent, &tracked, &untagged, &no_git, &linked] {
        #[cfg(not(unix))]
        if path == &linked {
            continue;
        }
        std::fs::create_dir_all(path).unwrap();
        if path != &no_git {
            run(path, &["init", "--quiet", "--initial-branch=main"]);
            std::fs::write(path.join(".gitignore"), "target/\n").unwrap();
            if path == &tracked {
                std::fs::write(path.join(".gitignore"), "").unwrap();
            }
            run(path, &["add", ".gitignore"]);
            commit(path, "ignore output");
        }
        weigh(path);
        cool(&path.join("target"));
        if path == &untagged {
            std::fs::write(path.join("target/CACHEDIR.TAG"), "other tool").unwrap();
        } else if path == &tracked {
            run(path, &["add", "-f", "target/big"]);
        } else if path == &recent {
            std::fs::write(path.join("target/new"), "recent").unwrap();
        }
    }
    for path in [&checkout, &live] {
        let session = path.parent().unwrap().parent().unwrap();
        std::fs::write(session.join("history"), "history").unwrap();
        std::fs::write(session.join("files/notes"), "notes").unwrap();
        std::fs::write(path.join("source"), "source").unwrap();
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        std::fs::remove_dir_all(linked.join("target")).unwrap();
        symlink(checkout.join("target"), linked.join("target")).unwrap();
    }
    let free = Arc::new(AtomicUsize::new(50));
    let size = free.clone();
    let probes = Arc::new(AtomicUsize::new(0));
    let calls = probes.clone();
    let process = Arc::new(Mutex::new(HashSet::from([OsString::from("live")])));
    let used = process.clone();
    let sweeper = Sweeper::reading_space(move |_| {
        Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: size.load(Ordering::Relaxed) as u64 })
    })
    .with_sessions(root.clone(), move |_| {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok(used.locked().clone())
    });
    let mut rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    free.store(10, Ordering::Relaxed);
    assert!(sweeper.sweep_once().await.session_targets.is_empty(), "external targets stay untouched when not enabled");
    assert!(checkout.join("target").exists());
    assert_eq!(probes.load(Ordering::Relaxed), 0, "off returns before reading external processes");
    free.store(50, Ordering::Relaxed);
    rig.register(&sweeper, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    free.store(10, Ordering::Relaxed);
    let report = sweeper.sweep_once().await;
    assert_eq!(report.session_targets, [checkout.join("target")]);
    assert!(!checkout.join("target").exists());
    assert!(live.join("target").exists() && recent.join("target").exists() && tracked.join("target").exists());
    assert!(untagged.join("target").exists() && no_git.join("target").exists());
    assert_eq!(std::fs::read_to_string(checkout.join("source")).unwrap(), "source");
    assert_eq!(std::fs::read_to_string(root.join("idle/history")).unwrap(), "history");
    assert_eq!(std::fs::read_to_string(root.join("idle/files/notes")).unwrap(), "notes");
    assert_eq!(std::fs::read_to_string(root.join("live/history")).unwrap(), "history");
    assert!(checkout.join(".git").exists());
    #[cfg(unix)]
    assert!(std::fs::symlink_metadata(linked.join("target")).unwrap().is_symlink());
    process.locked().clear();
    assert_eq!(sweeper.sweep_once().await.session_targets, [live.join("target")]);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_process_arriving_or_failing_while_reclaiming_keeps_the_copilot_target() {
    let Some(fx) = fixture("sweep-session-race") else { return };
    let root = fx.repo.parent().unwrap().join("sessions");
    let checkout = root.join("session/files/checkout");
    std::fs::create_dir_all(&checkout).unwrap();
    run(&checkout, &["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(checkout.join(".gitignore"), "target/\n").unwrap();
    run(&checkout, &["add", ".gitignore"]);
    commit(&checkout, "ignore target");
    weigh(&checkout);
    cool(&checkout.join("target"));
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_sessions(root.clone(), move |_| {
            if seen.fetch_add(1, Ordering::Relaxed) >= 2 {
                Ok(HashSet::from([OsString::from("session")]))
            } else {
                Ok(HashSet::new())
            }
        });
    let mut rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    rig.register(&sweeper, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    assert!(sweeper.sweep_once().await.session_targets.is_empty(), "the process starts during deletion checks");
    assert!(checkout.join("target").exists());
    let failing = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_sessions(root, |_| Err(std::io::Error::other("process table failed")));
    let mut rig = Rig::new(&failing, &fx.repo, "dev-b", None, DEFAULT_CAP).await;
    rig.register(&failing, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    assert!(failing.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn copilot_permission_needs_all_registrations_in_either_order() {
    let Some(fx) = fixture("sweep-session-permission") else { return };
    let root = fx.repo.parent().unwrap().join("sessions");
    let checkout = root.join("session/files/checkout");
    std::fs::create_dir_all(&checkout).unwrap();
    run(&checkout, &["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(checkout.join(".gitignore"), "target/\n").unwrap();
    run(&checkout, &["add", ".gitignore"]);
    commit(&checkout, "ignore target");
    weigh(&checkout);
    cool(&checkout.join("target"));
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_sessions(root.clone(), move |_| {
            seen.fetch_add(1, Ordering::Relaxed);
            Ok(HashSet::new())
        });
    let a = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    let b = Rig::new(&sweeper, &fx.repo, "dev-b", None, DEFAULT_CAP).await;
    let mut b = b;
    b.register(&sweeper, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let mut a = a;
    a.register(&sweeper, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    b.register(&sweeper, None, DEFAULT_CAP, Settings::default());
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    b.register(&sweeper, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    assert_eq!(sweeper.sweep_once().await.session_targets, [checkout.join("target")]);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_live_copilot_lock_keeps_a_session_even_without_a_process_in_its_directory() {
    let Some(fx) = fixture("sweep-session-live-lock") else { return };
    let root = fx.repo.parent().unwrap().join("sessions");
    let checkout = root.join("session/files/checkout");
    std::fs::create_dir_all(&checkout).unwrap();
    run(&checkout, &["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(checkout.join(".gitignore"), "target/\n").unwrap();
    run(&checkout, &["add", ".gitignore"]);
    commit(&checkout, "ignore target");
    weigh(&checkout);
    cool(&checkout.join("target"));
    let lock = root.join("session/inuse.42.lock");
    std::fs::write(&lock, "42").unwrap();
    let state = Arc::new(AtomicUsize::new(1));
    let observed = state.clone();
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_sessions(root.clone(), |_| Ok(HashSet::new()))
        .with_session_pid(move |pid| {
            assert_eq!(pid, 42);
            match observed.load(Ordering::Relaxed) {
                1 => Ok(true),
                2 => Err(std::io::Error::other("cannot judge PID")),
                _ => Ok(false),
            }
        });
    let mut rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    rig.register(&sweeper, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    state.store(2, Ordering::Relaxed);
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    state.store(0, Ordering::Relaxed);
    assert_eq!(sweeper.sweep_once().await.session_targets, [checkout.join("target")]);
    assert!(lock.exists(), "the session and its lock are never removed");
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_live_copilot_marker_appearing_during_the_final_process_scan_keeps_the_target() {
    let Some(fx) = fixture("sweep-session-final-marker") else { return };
    let root = fx.repo.parent().unwrap().join("sessions");
    let checkout = root.join("session/files/checkout");
    std::fs::create_dir_all(&checkout).unwrap();
    run(&checkout, &["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(checkout.join(".gitignore"), "target/\n").unwrap();
    run(&checkout, &["add", ".gitignore"]);
    commit(&checkout, "ignore target");
    weigh(&checkout);
    cool(&checkout.join("target"));
    let marker = root.join(format!("session/inuse.{}.hold", std::process::id()));
    let written = marker.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_sessions(root.clone(), move |_| {
            if calls.fetch_add(1, Ordering::Relaxed) == 2 {
                std::fs::write(&written, "not opened by the sweep").unwrap();
            }
            Ok(HashSet::new())
        });
    let mut rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    rig.register(&sweeper, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(marker.exists());
    assert!(checkout.join("target").exists());
    std::fs::remove_file(marker).unwrap();
    let lock = root.join(format!("session/inuse.{}.lock", std::process::id()));
    std::fs::write(&lock, "not opened by the sweep").unwrap();
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    std::fs::remove_file(lock).unwrap();
    let invalid = root.join("session/inuse.invalid.hold");
    std::fs::write(&invalid, "").unwrap();
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    std::fs::remove_file(invalid).unwrap();
    assert_eq!(sweeper.sweep_once().await.session_targets, [checkout.join("target")]);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_checkout_replaced_during_the_final_process_scan_never_loses_an_outside_target() {
    use std::os::unix::fs::symlink;
    let Some(fx) = fixture("sweep-session-replaced") else { return };
    let root = fx.repo.parent().unwrap().join("sessions");
    let checkout = root.join("session/files/checkout");
    let outside = fx.repo.parent().unwrap().join("outside");
    for path in [&checkout, &outside] {
        std::fs::create_dir_all(path).unwrap();
        run(path, &["init", "--quiet", "--initial-branch=main"]);
        std::fs::write(path.join(".gitignore"), "target/\n").unwrap();
        run(path, &["add", ".gitignore"]);
        commit(path, "ignore target");
        weigh(path);
        cool(&path.join("target"));
    }
    let moved = fx.repo.parent().unwrap().join("moved");
    let calls = Arc::new(AtomicUsize::new(0));
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_sessions(root.clone(), move |_| {
            if calls.fetch_add(1, Ordering::Relaxed) == 2 {
                std::fs::rename(&checkout, &moved).unwrap();
                symlink(&outside, &checkout).unwrap();
            }
            Ok(HashSet::new())
        });
    let mut rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    rig.register(&sweeper, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(std::fs::symlink_metadata(root.join("session/files/checkout")).unwrap().is_symlink());
    assert!(fx.repo.parent().unwrap().join("moved/target/big").exists());
    assert!(fx.repo.parent().unwrap().join("outside/target/big").exists());
    assert!(fx.repo.parent().unwrap().join("outside/target/CACHEDIR.TAG").exists());
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn copilot_targets_require_the_registered_volume_and_an_unheld_cargo_lock() {
    let Some(fx) = fixture("sweep-session-volume-lock") else { return };
    let root = fx.repo.parent().unwrap().join("sessions");
    let checkout = root.join("session/files/checkout");
    std::fs::create_dir_all(&checkout).unwrap();
    run(&checkout, &["init", "--quiet", "--initial-branch=main"]);
    std::fs::write(checkout.join(".gitignore"), "target/\n").unwrap();
    run(&checkout, &["add", ".gitignore"]);
    commit(&checkout, "ignore target");
    weigh(&checkout);
    let lock = checkout.join("target/debug/.cargo-lock");
    std::fs::create_dir_all(lock.parent().unwrap()).unwrap();
    let held = std::fs::File::create(&lock).unwrap();
    held.lock().unwrap();
    cool(&checkout.join("target"));
    let sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }))
        .with_sessions(root.clone(), |_| Ok(HashSet::new()));
    let mut rig = Rig::new(&sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    rig.register(&sweeper, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    assert!(sweeper.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    held.unlock().unwrap();
    let external = root.clone();
    let different = Sweeper::reading_space(move |path| {
        let volume = if path == external { "other" } else { "disk" };
        Ok(disk::Space { volume: volume.to_owned(), total: 100, free: 10 })
    })
    .with_sessions(root.clone(), |_| Ok(HashSet::new()));
    let mut rig = Rig::new(&different, &fx.repo, "dev-b", None, DEFAULT_CAP).await;
    rig.register(&different, None, DEFAULT_CAP, Settings { copilot_sessions: true, ..Settings::default() });
    assert!(different.sweep_once().await.session_targets.is_empty());
    assert!(checkout.join("target").exists());
    assert_eq!(sweeper.sweep_once().await.session_targets, [checkout.join("target")]);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn targets_go_before_normal_removals_and_again_before_floor_eviction() {
    let Some(mut fx) = fixture("sweep-target-order") else { return };
    let watched: Arc<Mutex<Vec<PathBuf>>> = Arc::default();
    fx.sweeper = freed_by_targets(&watched);
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), DEFAULT_CAP).await;
    let done = task("ants-1", TaskState::Done, Some("dev-a"));
    board.put(&done);
    let ended = rig.task_worktree("ended", &done).await;
    let idle = rig.worktree("idle", 8).await;
    let young = rig.worktree("young", 1).await;
    for worktree in [&ended, &idle] {
        weigh(worktree);
        cool(&worktree.join("target"));
    }
    watched.locked().extend([ended, idle]);
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(targets(&report), ["dev-a/idle", "dev-a/ended"], "both targets before normal removals");
    assert_eq!(removed(&report), ["dev-a/ended", "dev-a/idle"], "normal removals still happen");
    assert!(young.exists());

    let watched = Arc::new(Mutex::new(Vec::<PathBuf>::new()));
    let observed = watched.clone();
    let reads = Arc::new(AtomicUsize::new(0));
    let count = reads.clone();
    fx.sweeper = Sweeper::reading_space(move |_| {
        let n = count.fetch_add(1, Ordering::Relaxed);
        let gone = observed.locked().iter().filter(|w| !w.join("target").exists()).count();
        Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: if n < 3 { 50 } else { 10 + 10 * gone as u64 } })
    });
    rig.pool.released.locked().clear();
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-b", None, DEFAULT_CAP).await;
    let candidate = rig.worktree("candidate", 2).await;
    weigh(&candidate);
    cool(&candidate.join("target"));
    watched.locked().push(candidate.clone());
    rig.worktree("newer", 1).await;
    let report = fx.sweeper.sweep_once().await;
    assert_eq!(targets(&report), ["dev-b/candidate"], "the second pass sees the disk fall below its floor");
    assert!(report.removed.is_empty(), "the target recovered the floor before eviction");
    assert!(candidate.exists() && !candidate.join("target").exists());
    assert_eq!(*rig.pool.released.locked(), [thread("candidate")]);
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn a_write_while_waiting_for_the_worktree_lock_keeps_the_target() {
    let Some(mut fx) = fixture("sweep-target-late-write") else { return };
    fx.sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }));
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), DEFAULT_CAP).await;
    let done = task("ants-1", TaskState::Done, Some("dev-a"));
    board.put(&done);
    let path = rig.task_worktree("late", &done).await;
    std::fs::write(path.join("notes"), "unsaved").unwrap();
    weigh(&path);
    cool(&path.join("target"));
    let (send, recv) = tokio::sync::oneshot::channel();
    *rig.pool.refreshed.locked() = Some((thread("late"), send));
    let held = rig.worktrees.changing.alone().await;
    let late = path.join("target/new");
    let (report, ()) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(fx.sweeper.sweep_once(), async move {
            tokio::time::timeout(Duration::from_secs(10), recv).await.unwrap().unwrap();
            std::fs::write(late, "a build starts while the sweep waits").unwrap();
            drop(held);
        })
    })
    .await
    .unwrap();
    assert!(report.targets.is_empty() && report.removed.is_empty());
    assert!(path.join("target/big").exists() && path.join("target/new").exists() && path.join("notes").exists());
    assert!(rig.state().worktrees[&thread("late")].target_reclaimed_at.is_none());
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[test]
fn cargo_lock_holder() {
    use std::io::{Read, Write};
    let Some(path) = std::env::var_os("ANTS_TEST_CARGO_LOCK") else { return };
    let file = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
    file.lock().unwrap();
    std::io::stdout().write_all(b"cargo-lock-held\n").unwrap();
    std::io::stdout().flush().unwrap();
    std::io::stdin().read_exact(&mut [0]).unwrap();
}

#[tokio::test]
async fn cargo_tag_locks_interrupted_deletion_and_harness_release_keep_targets_safe() {
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};
    let Some(mut fx) = fixture("sweep-target-cargo") else { return };
    fx.sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }));
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), DEFAULT_CAP).await;
    let done = task("ants-1", TaskState::Done, Some("dev-a"));
    board.put(&done);
    let path = rig.task_worktree("ended", &done).await;
    std::fs::write(path.join("notes"), "unsaved").unwrap();
    weigh(&path);
    let target = path.join("target");
    std::fs::remove_file(target.join("CACHEDIR.TAG")).unwrap();
    cool(&target);
    assert!(targets(&fx.sweeper.sweep_once().await).is_empty());
    assert!(target.exists(), "no cargo tag means not ours to delete");
    std::fs::write(target.join("CACHEDIR.TAG"), "Signature: wrong\n").unwrap();
    cool(&target);
    assert!(targets(&fx.sweeper.sweep_once().await).is_empty());
    std::fs::write(target.join("CACHEDIR.TAG"), "Signature: 8a477f597d28d172789f06886806bc55\n").unwrap();
    std::fs::create_dir_all(target.join("debug")).unwrap();
    let lock = target.join("debug/.cargo-lock");
    std::fs::write(&lock, "").unwrap();
    cool(&target);
    let mut holder = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "worktrees::sweep::tests::cargo_lock_holder", "--nocapture"])
        .env("ANTS_TEST_CARGO_LOCK", &lock)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(holder.stdout.take().unwrap());
    let mut line = String::new();
    loop {
        line.clear();
        assert_ne!(output.read_line(&mut line).unwrap(), 0, "the lock holder exited before taking cargo's lock");
        if line.contains("cargo-lock-held") {
            break;
        }
    }
    assert!(targets(&fx.sweeper.sweep_once().await).is_empty(), "another process holds cargo's lock");
    assert!(target.exists());
    holder.stdin.as_mut().unwrap().write_all(b"1").unwrap();
    assert!(holder.wait().unwrap().success());
    std::fs::remove_file(&lock).unwrap();

    rig.pool.busy_at_release.locked().insert(thread("ended"));
    cool(&target);
    assert!(targets(&fx.sweeper.sweep_once().await).is_empty(), "release refused: work started on a ready harness");
    assert!(target.exists());
    rig.pool.busy_at_release.locked().clear();
    // An interrupted deletion left the tag and a remaining entry for the next sweep to finish.
    std::fs::remove_file(target.join("big")).unwrap();
    cool(&target);
    assert!(target.join("CACHEDIR.TAG").exists());
    assert_eq!(targets(&fx.sweeper.sweep_once().await), ["dev-a/ended"], "the next sweep finishes a partial deletion");
    assert!(!target.exists() && path.join("notes").exists());
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn only_an_ignored_untacked_top_level_cargo_target_goes() {
    let Some(mut fx) = fixture("sweep-target-directory") else { return };
    fx.sweeper = Sweeper::reading_space(|_| Ok(disk::Space { volume: "disk".to_owned(), total: 100, free: 10 }));
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), DEFAULT_CAP).await;
    let done = task("ants-1", TaskState::Done, Some("dev-a"));
    board.put(&done);
    let path = rig.task_worktree("ended", &done).await;
    std::fs::write(path.join("notes"), "unsaved").unwrap();
    let nested = path.join("nested");
    std::fs::create_dir(&nested).unwrap();
    weigh(&nested);
    cool(&nested.join("target"));
    assert!(targets(&fx.sweeper.sweep_once().await).is_empty());
    assert!(nested.join("target/CACHEDIR.TAG").exists());
    std::fs::write(path.join(".gitignore"), "nested/\n").unwrap();
    weigh(&path);
    let target = path.join("target");
    std::fs::write(path.join(".gitignore"), "nested/\n!target/\n").unwrap();
    cool(&target);
    assert!(targets(&fx.sweeper.sweep_once().await).is_empty(), "git must ignore target");
    std::fs::write(path.join(".gitignore"), "nested/\ntarget/\n").unwrap();
    run(&path, &["add", "--force", "target/big"]);
    cool(&target);
    assert!(targets(&fx.sweeper.sweep_once().await).is_empty(), "git tracks a file inside target");
    run(&path, &["rm", "--cached", "--quiet", "target/big"]);
    cool(&target);
    assert_eq!(targets(&fx.sweeper.sweep_once().await), ["dev-a/ended"]);
    assert!(!target.exists() && nested.join("target/CACHEDIR.TAG").exists());
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn reclaims_the_target_dir_of_ended_worktrees_oldest_first_and_only_when_cold() {
    let Some(mut fx) = fixture("sweep-targets") else { return };
    let watched: Arc<Mutex<Vec<PathBuf>>> = Arc::default();
    fx.sweeper = freed_by_targets(&watched);
    let board = Arc::new(FakeBoard::default());
    let rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", Some(board.clone()), DEFAULT_CAP).await;
    let (done, open) = (task("ants-1", TaskState::Done, Some("dev-a")), task("ants-2", TaskState::Open, Some("dev-a")));
    board.put(&done);
    board.put(&open);
    // The idlest are the ones that must keep their target/: live, a task staying with the ant, a link, a warm build.
    let live = rig.worktree("live", 9).await;
    rig.pool.work_on("live");
    let owned = rig.worktree("owned", 8).await;
    rig.worktrees.works_on(&thread("owned"), &open.id).await;
    let linked = rig.worktree("linked", 7).await;
    let warm = rig.worktree("warm", 6).await;
    // An ended attempt holding unsaved work, kept, then two young threads.
    let kept = rig.worktree("kept", 5).await;
    rig.worktrees.works_on(&thread("kept"), &done.id).await;
    std::fs::write(kept.join("notes"), "unsaved").unwrap();
    let young1 = rig.worktree("young1", 4).await;
    let young2 = rig.worktree("young2", 3).await;
    for worktree in [&live, &owned, &warm, &kept, &young1, &young2] {
        weigh(worktree);
    }
    let outside = fx.repo.parent().unwrap().join("outside");
    weigh(&outside);
    std::os::unix::fs::symlink(outside.join("target"), linked.join("target")).unwrap();
    for worktree in [&live, &owned, &kept, &young1, &young2, &outside] {
        cool(&worktree.join("target"));
    }
    watched.locked().extend([&live, &owned, &linked, &warm, &kept, &young1, &young2].map(|w| w.to_path_buf()));

    let report = fx.sweeper.sweep_once().await;
    let targets: Vec<String> = report.targets.iter().map(|(ant, thread)| format!("{ant}/{thread}")).collect();
    assert_eq!(targets, ["dev-a/kept", "dev-a/young1"], "the idlest cold ones, until the floor holds at 16 %");
    assert_eq!(removed(&report), Vec::<String>::new(), "a disk freed by build outputs evicts no worktree");
    for worktree in [&live, &owned, &warm, &young2] {
        assert!(worktree.join("target/big").exists(), "{}", worktree.display());
    }
    assert!(outside.join("target/big").exists() && linked.join("target").is_symlink(), "a link is not followed");
    assert!(!kept.join("target").exists() && !young1.join("target").exists());
    assert!(kept.join("notes").exists() && kept.join(".git").is_file(), "the source stays");
    run(&fx.repo, &["rev-parse", "--verify", "--quiet", "refs/heads/ants/dev-a/kept"]);
    let state = rig.state();
    let kept_state = &state.worktrees[&thread("kept")];
    assert!(kept_state.target_reclaimed_at.is_some() && kept_state.size_bytes.unwrap() < 1 << 20);
    assert_eq!(kept_state.state, Some(Kind::KeptUnsaved));
    assert!(state.worktrees[&thread("young2")].target_reclaimed_at.is_none());

    // Nothing at all goes while the board cannot be read.
    weigh(&young1);
    cool(&young1.join("target"));
    board.down.store(true, Ordering::Relaxed);
    let report = fx.sweeper.sweep_once().await;
    assert_eq!((report.targets.len(), report.removed.len()), (0, 0), "no build output goes on an unread board");
    assert!(young1.join("target/big").exists() && young2.join("target/big").exists());
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn the_floor_holds_on_a_size_or_a_share_whichever_is_more() {
    let Some(mut fx) = fixture("sweep-floor-size") else { return };
    let home: Arc<Mutex<Option<PathBuf>>> = Arc::default();
    let watched = home.clone();
    // 200 GiB, 40 GiB of it free (20 %), and 20 GiB more for each worktree gone of the two.
    fx.sweeper = Sweeper::reading_space(move |_| {
        let left =
            watched.locked().as_ref().map_or(2, |home| std::fs::read_dir(home.join("worktrees")).unwrap().count());
        let gone = 2 - left as u64;
        Ok(disk::Space { volume: "disk".to_owned(), total: 200 << 30, free: (40 + 20 * gone) << 30 })
    });
    let mut rig = Rig::new(&fx.sweeper, &fx.repo, "dev-a", None, DEFAULT_CAP).await;
    *home.locked() = Some(rig.home.clone());
    rig.worktree("idlest", 2).await;
    rig.worktree("newest", 1).await;
    assert_eq!(removed(&fx.sweeper.sweep_once().await), Vec::<String>::new(), "20 % free holds the share alone");
    let floor = rig.state().disk_floor.unwrap();
    assert_eq!((floor.below_floor, floor.floor_percent, floor.floor_bytes), (false, Some(15), None));

    let settings = Settings { disk_floor: Some(50 << 30), ..Settings::default() };
    rig.register(&fx.sweeper, None, DEFAULT_CAP, settings);
    assert_eq!(removed(&fx.sweeper.sweep_once().await), ["dev-a/idlest"], "40 GiB is under 50 GiB");
    let floor = rig.state().disk_floor.unwrap();
    assert_eq!((floor.below_floor, floor.free_bytes, floor.floor_bytes), (false, 60 << 30, Some(50 << 30)));
    std::fs::remove_dir_all(fx.repo.parent().unwrap()).unwrap();
}
