//! Ants moved between two machines, each with a daemon and host credentials of its own, beside `ants signer` and
//! `ants keeper`: a move that fails leaves the ant served where it was, one goes on over a kill of either daemon at
//! each of its steps, and an ant moves back to where it came from, also when that machine served no other.
//!
//! `ANTS_STRESS=N` then moves an ant N times away and back, the daemons killed at various moments of the steps.

use std::cell::Cell;
use std::collections::HashSet;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::{MACHINES_BUCKET, MoveStep, Moves, UserId, moves_key};
use ants_test_support::{NatsServer, ants_command, have, scratch_dir};

use super::{ANTS, Daemon, link_self};

#[path = "moves/leaf.rs"]
pub mod leaf;

/// The top of a machine's config file.
const CONFIG: &str = "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"alice\"\n";
/// How long a move may take, its daemons killed at each step.
const MOVE: Duration = Duration::from_mins(5);

pub fn ants_move_between_machines_and_back() {
    if !have("git") {
        return;
    }
    let dir = scratch_dir("moves").canonicalize().unwrap();
    let mut team = Team::new(dir.clone());
    let Some(server) = NatsServer::spawn_with(|nats_dir| {
        team.ok(&["auth", "init"]);
        std::fs::copy(dir.join("team/server.conf"), nats_dir.join("server.conf")).unwrap();
        format!("jetstream {{ store_dir: {:?} }}\ninclude \"server.conf\"\n", nats_dir.join("js"))
    }) else {
        return;
    };
    team.url.clone_from(&server.url);
    team.ok(&["auth", "user", "alice", "--human", "--admin", "--out", dir.join("alice.creds").to_str().unwrap()]);
    team.ok(&["init"]);
    let _signer = team.signer("");
    let _keeper = team.keeper();
    let mut m1 = Machine::new(&team, "m1", &["dev-a", "dev-c"]);
    let mut m2 = Machine::new(&team, "m2", &["dev-b"]);

    // Work only m1 has, in the worktree of a thread.
    let thread = team.ask("dev-a", None);
    let worktree = m1.home("dev-a").join("worktrees").join(&thread);
    std::fs::write(worktree.join("half.txt"), "half").unwrap();
    git(&worktree, &["add", "half.txt"]);
    git(&worktree, &["commit", "--quiet", "-m", "half"]);
    std::fs::write(worktree.join("draft.txt"), "draft").unwrap();
    std::fs::write(m1.home("dev-a").join("notes.txt"), "kept").unwrap();

    // A file where its new home goes, which the check there lets pass as no directory holding files, but which cannot
    // make room for the restored home: the move fails, and m1 serves the ant on.
    std::fs::create_dir_all(m2.home("dev-a").parent().unwrap()).unwrap();
    std::fs::write(m2.home("dev-a"), "other").unwrap();
    let moved = team.moving("dev-a", &mut m1, &mut m2, |_, _| ());
    assert!(moved.as_ref().is_err_and(|e| e.contains("making room at")), "{moved:?}\n{}", team.logs());
    team.ask("dev-a", Some(&thread));
    assert!(worktree.join("draft.txt").exists() && m1.lists("dev-a") && !m2.lists("dev-a"));
    assert!(m2.home("dev-a").is_file() && !m2.creds("dev-a").exists());
    std::fs::remove_file(m2.home("dev-a")).unwrap();

    // Each daemon is killed at each step.
    let said = team.moving("dev-a", &mut m1, &mut m2, |machine, _| machine.restart_after(|_| ())).unwrap();
    assert!(said.contains("dev-a moved from m1 to m2"), "{said}\n{}", team.logs());
    team.ask("dev-a", Some(&thread));
    assert_eq!(std::fs::read_to_string(m2.home("dev-a").join("notes.txt")).unwrap(), "kept");
    assert!(m2.lists("dev-a") && !m1.lists("dev-a") && !m1.creds("dev-a").exists() && !m1.home("dev-a").exists());
    let left = m1.left("dev-a");
    let [left] = &left[..] else { panic!("{left:?}") };
    let work = format!("Left on m1: {} on branch ants/dev-a/{thread}", left.join("worktrees").join(&thread).display());
    assert!(said.contains(&work) && left.join("worktrees").join(&thread).join("draft.txt").exists(), "{said}");
    let status = git(&left.join("worktrees").join(&thread), &["status", "--porcelain"]);
    assert_eq!(status, "?? draft.txt\n", "the worktree works where it is now");

    // Back on m1, the thread goes on from what its branch holds there.
    let said = team.moving("dev-a", &mut m2, &mut m1, |machine, _| machine.restart_after(|_| ())).unwrap();
    assert!(said.contains("dev-a moved from m2 to m1"), "{said}\n{}", team.logs());
    team.ask("dev-a", Some(&thread));
    assert_eq!(std::fs::read_to_string(m1.home("dev-a").join("notes.txt")).unwrap(), "kept");
    // `ask --wait` ends at the first reply on the thread. m2, killed by this move after replying to the last ask but
    // before acking it, leaves that message to be delivered again to m1, which sends the recorded reply ahead of
    // prompting this ask's message in the thread's worktree.
    let remade = || worktree.join("half.txt").exists() && !worktree.join("draft.txt").exists();
    let deadline = Instant::now() + Duration::from_mins(2);
    while !remade() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(remade(), "{}", team.logs());
    assert!(m1.lists("dev-a") && !m2.lists("dev-a") && m2.left("dev-a").len() == 1 && left.is_dir());

    let stress: u64 = std::env::var("ANTS_STRESS").ok().and_then(|n| n.parse().ok()).unwrap_or(0);
    let moment = Cell::new(0);
    for round in 0..2 * stress {
        let (from, to) = if round % 2 == 0 { (&mut m1, &mut m2) } else { (&mut m2, &mut m1) };
        let said = team.moving("dev-a", from, to, |machine, _| {
            moment.set(moment.get() + 1);
            // The scenario: the machine is restarted at a different moment of the move each time.
            std::thread::sleep(Duration::from_millis(
                [0, 10, 40, 90, 200, 450, 1000, 2000, 3050, 3150, 3300][moment.get() % 11],
            ));
            machine.restart_after(|_| ());
        });
        assert!(said.is_ok(), "{said:?}\n{}", team.logs());
        team.ask("dev-a", Some(&thread));
        assert!(to.lists("dev-a") && !from.lists("dev-a") && !from.creds("dev-a").exists(), "{}", team.logs());
        assert!(!from.home("dev-a").exists() && !to.home("dev-a").join("leaving").exists(), "{}", team.logs());
    }

    // The only ant of m2 moves away and back.
    let said = team.moving("dev-b", &mut m2, &mut m1, |_, _| ()).unwrap();
    assert!(said.contains("dev-b moved from m2 to m1") && m2.daemon.running(), "{said}\n{}", team.logs());
    team.ask("dev-b", None);
    let said = team.moving("dev-b", &mut m1, &mut m2, |_, _| ()).unwrap();
    assert!(said.contains("dev-b moved from m1 to m2"), "{said}\n{}", team.logs());
    team.ask("dev-b", None);
    drop((m1, m2, server));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The bus's team: its auth directory, with alice, its admin.
#[derive(Clone)]
struct Team {
    dir: PathBuf,
    url: String,
    /// The hub's JetStream domain, when its machines run leaf nodes.
    domain: Option<&'static str>,
}

impl Team {
    fn new(dir: PathBuf) -> Self {
        std::fs::create_dir_all(dir.join("bin")).unwrap();
        link_self(&dir.join("bin"), "copilot");
        let origin = dir.join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        git(&origin, &["init", "--quiet", "--initial-branch", "main"]);
        git(&origin, &["commit", "--quiet", "--allow-empty", "-m", "first"]);
        Self { dir, url: String::new(), domain: None }
    }

    /// `ants ARGS…` as alice.
    fn ants(&self, args: &[&str]) -> Command {
        let mut command = super::routed(args);
        command.args(args).env("ANTS_AUTH_DIR", self.dir.join("team"));
        if !self.url.is_empty() {
            command.env("ANTS_NATS_URL", &self.url);
        }
        if args[0] != "auth" {
            command.env("ANTS_CREDS", self.dir.join("alice.creds"));
        }
        command.envs(self.domain.map(|domain| ("ANTS_JS_DOMAIN", domain)));
        command
    }

    fn ok(&self, args: &[&str]) -> String {
        // Read as it runs: the answer, echoing a history, may fill a pipe `run` would leave unread.
        let out = self.ants(args).output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "ants {args:?}: {stderr}\n{}", self.logs());
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    /// `ants signer`, its config file holding `text`.
    fn signer(&self, text: &str) -> Daemon {
        let config = self.dir.join("signer.toml");
        std::fs::write(&config, text).unwrap();
        let mut signer = self.ants(&["signer", "--config", config.to_str().unwrap()]);
        signer.env_remove("ANTS_CREDS").env("RUST_LOG", "info");
        let signer = Daemon::spawn(&mut signer, self.dir.join("signer.log"));
        self.ok(&["auth", "server"]);
        let keys: serde_json::Value = serde_json::from_str(&self.ok(&["auth", "keys", "--json"])).unwrap();
        let account = keys["bus"].as_str().unwrap();
        let config = self.dir.join("service.toml");
        let domain = self.domain.map_or_else(String::new, |domain| format!("js_domain = \"{domain}\"\n"));
        std::fs::write(&config, format!("[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{account}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"\n{domain}", self.dir.join("service-state").display(), self.url, self.dir.join("team/server.creds").display())).unwrap();
        let log = self.dir.join("service.log");
        let child = super::service_command(&config)
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(log).unwrap())
            .spawn()
            .unwrap();
        *signer.extra.borrow_mut() = Some(child);
        signer
    }

    /// `ants keeper`, with its own credentials and no auth directory.
    fn keeper(&self) -> Daemon {
        let creds = self.dir.join("keeper.creds");
        self.ok(&["auth", "keeper", "--out", creds.to_str().unwrap()]);
        let mut keeper = self.ants(&["keeper"]);
        keeper.env_remove("ANTS_AUTH_DIR").env("ANTS_CREDS", &creds).env("RUST_LOG", "info");
        Daemon::spawn(&mut keeper, self.dir.join("keeper.log"))
    }

    /// Have `ant` answer, on `thread` or a new one: the thread.
    fn ask(&self, ant: &str, thread: Option<&str>) -> String {
        let to = format!("@{ant}");
        // A message delivered to a daemon killed since is delivered again after 60 s.
        let mut args = vec!["ask", "--wait", "--timeout", "100s"];
        args.extend(thread.iter().flat_map(|thread| ["--thread", thread]));
        let said = self.ok(&[&args[..], &[&to, "hello"]].concat());
        assert!(said.contains("stub: "), "{said}");
        said.lines().find_map(|line| line.strip_prefix("thread ")).expect(&said).to_owned()
    }

    /// Move `ant`, `at` being called with each machine and step once its record is at it: what `ants ant move` says.
    fn moving(
        &self,
        ant: &str,
        from: &mut Machine,
        to: &mut Machine,
        at: impl Fn(&mut Machine, MoveStep),
    ) -> Result<String, String> {
        let (started, workdir) = (Instant::now(), to.workdir());
        let mut order = self.ants(&["ant", "move", ant, "--to", &to.name, "--wait", "5m", "--workdir"]);
        order.arg(workdir).stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut order = order.spawn().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let machines = runtime.block_on(async {
            let (creds, alice): (_, UserId) = (self.dir.join("alice.creds"), "alice".parse().unwrap());
            let (_, js) = ants_daemon::bus::connect(&self.url, Some(&creds), None, &alice, "e2e").await.unwrap();
            DirectKv::whole(&js, None, MACHINES_BUCKET).await.unwrap()
        });
        let mut seen = HashSet::new();
        while order.try_wait().unwrap().is_none() {
            assert!(started.elapsed() < MOVE, "the move goes on\n{}", self.logs());
            for machine in [&mut *from, &mut *to] {
                // A read a busy machine left unanswered is made again: the move has its own limit.
                let Ok(Some(moves)) = runtime.block_on(machines.get(moves_key(&machine.name.parse().unwrap()))) else {
                    continue;
                };
                let moves: Moves = serde_json::from_slice(&moves).unwrap();
                let Some(record) = moves.moves.iter().find(|record| !record.step.ended()) else { continue };
                if seen.insert((machine.name.clone(), record.step.as_str())) {
                    at(machine, record.step);
                }
            }
            // A tight poll, to see every step of the move as it passes.
            std::thread::sleep(Duration::from_millis(5));
        }
        println!("{ant} from {} to {} in {:.1?}: {seen:?}", from.name, to.name, started.elapsed());
        let out = order.wait_with_output().unwrap();
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        if out.status.success() { Ok(text(&out.stdout)) } else { Err(text(&out.stderr)) }
    }

    /// The last lines of every log.
    fn logs(&self) -> String {
        let mut logs: Vec<PathBuf> =
            std::fs::read_dir(&self.dir).unwrap().flatten().map(|entry| entry.path()).collect();
        logs.retain(|path| path.extension().is_some_and(|extension| extension == "log"));
        logs.sort();
        let mut all = String::new();
        for path in logs {
            let log = std::fs::read_to_string(&path).unwrap_or_default();
            let _ = write!(all, "--- {}\n{}", path.display(), super::flood::tail(&log, 40));
        }
        all
    }
}

/// A machine of the team, with a user's home directory and a daemon of its own.
struct Machine {
    name: String,
    /// The user's home directory.
    dir: PathBuf,
    daemon: Daemon,
    runs: usize,
    url: String,
}

impl Machine {
    /// The machine `name`, serving `ants`.
    fn new(team: &Team, name: &str, ants: &[&str]) -> Self {
        let dir = Self::prepare(team, name);
        let tables: String = ants.iter().map(|ant| Self::table(team, &dir, ant)).collect();
        Self::serve(name, dir, &team.url, &format!("{CONFIG}{tables}"))
    }

    /// The user's home directory on the machine `name`, with host credentials and a checkout to work in.
    fn prepare(team: &Team, name: &str) -> PathBuf {
        let dir = team.dir.join(name);
        let auth = dir.join(".config/ants/auth");
        for dir in [&auth, &dir.join(".ants")] {
            std::fs::create_dir_all(dir).unwrap();
        }
        team.ok(&["auth", "host", name, "--out", auth.join("host.creds").to_str().unwrap()]);
        git(&team.dir, &["clone", "--quiet", "origin", &format!("{name}/work")]);
        dir
    }

    /// Issue the credentials of `ant` on the machine at `dir`: its table there.
    fn table(team: &Team, dir: &Path, ant: &str) -> String {
        let (creds, workdir) = (dir.join(format!(".config/ants/auth/{ant}.creds")), dir.join("work"));
        team.ok(&["auth", "user", ant, "--out", creds.to_str().unwrap()]);
        format!("\n[[ant]]\nname = {ant:?}\nworkdir = {workdir:?}\ncreds = {creds:?}\nworktrees = true\n")
    }

    /// Serve the config file `config` on the machine `name` at `dir`, whose server is at `url`.
    fn serve(name: &str, dir: PathBuf, url: &str, config: &str) -> Self {
        std::fs::write(dir.join(".ants/config.toml"), config).unwrap();
        let daemon = Self::start(&dir, url, 0);
        Self { name: name.to_owned(), dir, daemon, runs: 1, url: url.to_owned() }
    }

    fn start(dir: &Path, url: &str, run: usize) -> Daemon {
        let path = std::env::var_os("PATH").unwrap_or_default();
        let path = std::iter::once(dir.with_file_name("bin")).chain(std::env::split_paths(&path));
        let path: OsString = std::env::join_paths(path).unwrap();
        let mut command = ants_command(ANTS);
        command
            .args(["--nats", url, "daemon"])
            .env("HOME", dir)
            .env("USERPROFILE", dir)
            .env("PATH", path)
            .env("RUST_LOG", "info");
        Daemon::spawn(&mut command, dir.with_extension(format!("{run}.log")))
    }

    /// Kill the daemon and start it anew after `change`.
    fn restart_after(&mut self, change: impl FnOnce(&Self)) {
        self.daemon.kill();
        change(self);
        self.daemon = Self::start(&self.dir, &self.url, self.runs);
        self.runs += 1;
    }

    fn workdir(&self) -> PathBuf {
        self.dir.join("work")
    }

    fn home(&self, ant: &str) -> PathBuf {
        self.dir.join(".ants/agents").join(ant)
    }

    fn creds(&self, ant: &str) -> PathBuf {
        self.dir.join(format!(".config/ants/auth/{ant}.creds"))
    }

    /// Whether the config file lists `ant`, its name in a comment included.
    fn lists(&self, ant: &str) -> bool {
        std::fs::read_to_string(self.dir.join(".ants/config.toml")).unwrap().contains(&format!("{ant:?}"))
    }

    /// The old homes of `ant`.
    fn left(&self, ant: &str) -> Vec<PathBuf> {
        let homes = std::fs::read_dir(self.dir.join(".ants/agents")).unwrap().flatten();
        let left = format!("{ant}.moved-");
        homes.filter(|home| home.file_name().to_string_lossy().starts_with(&left)).map(|home| home.path()).collect()
    }
}

/// What `git ARGS…` in `dir` prints.
fn git(dir: &Path, args: &[&str]) -> String {
    let user = ["-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"];
    let out = Command::new("git").args(user).args(args).current_dir(dir).output().unwrap();
    assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8_lossy(&out.stdout).into_owned()
}
