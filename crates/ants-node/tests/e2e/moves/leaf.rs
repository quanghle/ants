//! An ant moved between two machines behind leaf nodes of their own, whose uplinks are renewed on the way: one a manager
//! added from a template keeps its team, channel, memories and threads, answers on the machine it moved to and moves
//! back, its worktree staying behind. What it answered with its machine's uplink down reaches the hub, and neither an
//! uplink dropped during the transfer or the adoption, nor `ants renew` of the uplink's credentials then, nor a daemon
//! killed at either end does more than delay the move: one machine at a time serves the ant, and each message sent to it
//! meanwhile is answered once. An ant at work and one whose attempt at a task waits are refused and go on.
//!
//! `ANTS_STRESS=1` has the uplink down during the adoption for longer than the daemon waits for `ants signer` (2 min).

use std::io::Read as _;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use ants_test_support::{NatsServer, ants_command, free_port, have, scratch_dir, wait_until};
use serde_json::{Value, json};

use super::super::leaf::Proxy;
use super::super::tasks::stub::{TASKS_ENV, TOOLS_ENV};
use super::super::{Killed, count_tokens, wait_answered};
use super::{ANTS, CONFIG, Machine, Team};

/// How long a wait of the scenario may take, the computer running it loaded.
const LONG: Duration = Duration::from_mins(5);
const LOOK: Duration = Duration::from_millis(200);
/// The bytes of a file in the home of the ant that moves, so that its transfer takes a while.
const BULK: u64 = 32 * 1024 * 1024;

#[expect(clippy::too_many_lines, reason = "one scenario: the machines, the refused moves, the move there and back")]
pub fn an_ant_moves_between_leaf_machines_and_back() {
    if !have("git") {
        return;
    }
    let dir = scratch_dir("leaf-moves").canonicalize().unwrap();
    let mut team = Team::new(dir.clone());
    team.domain = Some("hub");
    let uplinks = free_port();
    let Some(hub) = NatsServer::spawn_with(|nats_dir| {
        team.ok(&["auth", "init"]);
        std::fs::copy(dir.join("team/server.conf"), nats_dir.join("server.conf")).unwrap();
        format!(
            "server_name: hub\njetstream {{ store_dir: {:?}, domain: hub }}\ninclude \"server.conf\"\n\
             resolver {{ type: full, dir: {:?} }}\nfeature_flags {{ js_api_reply_v2: true }}\n\
             leafnodes {{ listen: \"127.0.0.1:{uplinks}\", no_advertise: true }}\n",
            nats_dir.join("js"),
            nats_dir.join("jwt"),
        )
    }) else {
        return;
    };
    team.url.clone_from(&hub.url);
    team.ok(&["auth", "user", "alice", "--human", "--admin", "--out", dir.join("alice.creds").to_str().unwrap()]);
    team.ok(&["init"]);
    // A prompt of these ants marks that it runs, then waits for the release.
    let [docs, busy] = ["lead-docs", "dev-b"].map(|ant| Gate(dir.join(format!("{ant}.gate"))));
    docs.open();
    let template = format!(
        "\n[[ant_template]]\nname = \"worker\"\nmanagers = [\"lead\"]\nmax_ants = 2\nworkdirs = [{:?}]\n\
         harnesses = [\"copilot\"]\nworktrees = true\nwhoami = \"Write the docs.\"\n\
         env = {{ {TOOLS_ENV} = \"1\", ANTS_TEST_PROMPT_GATE = {:?} }}\n",
        dir.join("m1/work"),
        docs.0,
    );
    let mut signer = team.signer(&format!("{CONFIG}{template}"));
    let _keeper = team.keeper();
    let ants = [
        ("lead", format!("{{ {TOOLS_ENV} = \"1\" }}")),
        ("dev-b", format!("{{ ANTS_TEST_PROMPT_GATE = {:?} }}", busy.0)),
        ("dev-w", format!("{{ {TASKS_ENV} = {dir:?} }}")),
    ];
    let m1 = Leaf::new(&team, "m1", uplinks, &ants, &template);
    let mut m2 = Leaf::new(&team, "m2", uplinks, &[("dev-c", "{}".to_owned())], "");

    let request = json!({ "name": "lead-docs", "template": "worker", "reason": "the docs" });
    let added = team.call("lead", "request_ant", &request);
    assert!(m1.machine.lists("lead-docs"), "{added}\n{}", team.logs());
    team.ok(&["team", "create", "docs", "--lead", "lead", "--member", "lead-docs", "--member", "dev-w"]);
    team.ok(&["channel", "create", "ops", "--member", "lead-docs"]);
    let memory = json!({ "kind": "fact", "title": "The codeword", "body": "The codeword is marmalade." });
    let remembered = team.call("lead-docs", "sense_remember", &memory);
    let thread = remembered.lines().find_map(|line| line.strip_prefix("thread ")).expect(&remembered).to_owned();
    let worktree = m1.machine.home("lead-docs").join("worktrees").join(&thread);
    std::fs::write(worktree.join("draft.txt"), "draft").unwrap();
    let mut bulk = Vec::new();
    std::fs::File::open("/dev/urandom").unwrap().take(BULK).read_to_end(&mut bulk).unwrap();
    std::fs::write(m1.machine.home("lead-docs").join("bulk"), &bulk).unwrap();

    // Refused once the 2 minutes are over that an ant gets to go idle, the other one moving meanwhile.
    team.ok(&["ask", "@dev-b", "tok-busy"]);
    busy.reached(&team);
    team.ok(&["board", "create", "doc", "--title", "Docs", "--team", "docs"]);
    let created =
        team.ok(&["task", "create", "park: wait-time 1200", "--board", "doc", "--assign", "ant:dev-w", "--no-trail"]);
    let task = created.split_whitespace().nth(1).expect(&created).to_owned();
    let parked = || -> Value { serde_json::from_str(&team.ok(&["task", "show", &task, "--json"])).unwrap() };
    let attempt = wait_until(LONG, LOOK, || {
        let shown = parked();
        let waiting = shown["task"]["state"] == "waiting";
        waiting.then(|| shown["task"]["attempt"].clone()).ok_or_else(|| format!("{shown}\n{}", team.logs()))
    });
    let refused = ["dev-b", "dev-w"].map(|ant| team.moves(ant, &m2));

    // Answered while the hub hears nothing of m1: the hub takes the answer before the ant leaves.
    docs.close();
    let sending = Sending::start(&team, "away");
    docs.reached(&team);
    m1.uplink.cut();
    docs.open();
    let moving = team.moves("lead-docs", &m2);
    team.reaches("lead-docs", |target| target["step"] == "checking");
    m1.uplink.restore();
    // The transfer goes on where the uplink of m1 dropped.
    let auth = m2.machine.dir.join(".config/ants/auth");
    let fetched = || {
        let staged = std::fs::read_dir(&auth).unwrap().flatten().map(|entry| entry.path().join("package"));
        staged.filter_map(|package| package.metadata().ok()).map(|package| package.len()).sum::<u64>()
    };
    wait_until(LONG, Duration::from_millis(20), || {
        let some = fetched() > 0;
        some.then_some(()).ok_or_else(|| format!("no transfer\n{}", team.logs()))
    });
    m1.drops_uplink(&team);
    let before = fetched();
    assert!((1..BULK).contains(&before), "{before} bytes fetched\n{}", team.logs());
    signer.kill();
    m1.uplink.restore();
    // The daemon of m2 is killed as it adopts the ant, then waits for the signer with uplink credentials that `ants
    // renew` gives another key, and the uplink is down as the signer comes back.
    team.reaches("lead-docs", |target| target["step"] == "adopting");
    m2.machine.restart_after(|_| ());
    team.reaches("lead-docs", |target| target["error"].as_str().is_some_and(|e| e.contains("ants signer")));
    let renewed = m2.renews_uplink(&team);
    m2.uplink.cut();
    signer = team.signer(&format!("{CONFIG}{template}"));
    // The scenario: the uplink stays cut for a set time, past the signer's start and, in a stress run, the ack wait.
    std::thread::sleep(Duration::from_secs(if std::env::var_os("ANTS_STRESS").is_some() { 130 } else { 5 }));
    m2.uplink.restore();
    let said = moved(moving).unwrap_or_else(|e| panic!("{e}\n{}", team.logs()));
    let mut tokens = sending.stop(&["m1", "m2"]);
    assert!(said.starts_with("lead-docs moved from m1 to m2"), "{said}");
    assert!(m2.claims().contains(&renewed), "{renewed} stays the uplink's key\n{}", team.logs());
    assert!(!m2.machine.daemon.log().contains("package anew"), "{}", team.logs());

    // What it is and knows moved with it.
    let left = m1.machine.left("lead-docs");
    let [left] = &left[..] else { panic!("{left:?}\n{}", team.logs()) };
    let left = left.join("worktrees").join(&thread);
    assert!(left.join("draft.txt").exists() && !m1.machine.home("lead-docs").exists());
    let work = format!("Left on m1: {} on branch ants/lead-docs/{thread} with uncommitted changes", left.display());
    assert!(said.contains(&work), "{work} in {said}");
    assert_eq!(std::fs::read(m2.machine.home("lead-docs").join("bulk")).unwrap(), bulk);
    team.keeps_all(&thread);
    assert!(m2.carries("lead-docs") && !m1.carries("lead-docs"), "{}", team.logs());

    // The ants refused go on where they are.
    for (ant, refused) in ["dev-b", "dev-w"].into_iter().zip(refused) {
        let why = moved(refused).expect_err("a busy ant moves");
        assert!(why.contains(&format!("{ant} did not go idle within 2m")), "{why}\n{}", team.logs());
        assert!(m1.machine.lists(ant) && !m2.machine.lists(ant));
    }
    busy.open();
    tokens.push("tok-busy".to_owned());
    assert_eq!(parked()["task"]["attempt"], attempt);
    assert_eq!(parked()["task"]["state"], "waiting");

    // Back, the daemon it leaves being killed during the transfer, and the uplink of the machine it moves to renewed for
    // another ant.
    let sending = Sending::start(&team, "back");
    let moving = team.moves("lead-docs", &m1);
    team.reaches("lead-docs", |target| target["step"] == "fetching");
    m2.machine.restart_after(|_| ());
    let request = json!({ "name": "lead-more", "template": "worker", "reason": "more docs" });
    let added = team.call("lead", "request_ant", &request);
    assert!(m1.machine.lists("lead-more"), "{added}\n{}", team.logs());
    let said = moved(moving).unwrap_or_else(|e| panic!("{e}\n{}", team.logs()));
    tokens.extend(sending.stop(&["m2", "m1"]));
    assert!(said.starts_with("lead-docs moved from m2 to m1"), "{said}");
    team.keeps_all(&thread);
    assert!(m1.carries("lead-docs") && m1.carries("lead-more") && !m2.carries("lead-docs"), "{}", team.logs());

    let tokens: Vec<&str> = tokens.iter().map(String::as_str).collect();
    let answers = || {
        let mut search = team.ants(&["thread", "search", "--since", "1h", "--limit", "100000", "--json"]);
        count_tokens(&mut search, None, |text| text.split(|c: char| !c.is_ascii_alphanumeric() && c != '-').next())
    };
    let answered = wait_answered(LONG, Duration::from_secs(1), &tokens, answers, || team.logs());
    let twice: Vec<_> = answered.iter().filter(|(_, n)| **n > 1).collect();
    assert!(twice.is_empty(), "answered more than once: {twice:?}\n{}", team.logs());
    drop((signer, m1, m2, hub));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Where the prompts of an ant wait: the stub harness writes the file, then waits for one beside it.
struct Gate(PathBuf);

impl Gate {
    fn open(&self) {
        std::fs::write(self.0.with_extension("release"), "").unwrap();
    }

    fn close(&self) {
        std::fs::remove_file(self.0.with_extension("release")).unwrap();
        std::fs::remove_file(&self.0).unwrap();
    }

    /// Wait until a prompt waits there.
    fn reached(&self, team: &Team) {
        let reached = || self.0.exists().then_some(()).ok_or_else(|| format!("no prompt\n{}", team.logs()));
        wait_until(LONG, LOOK, reached);
    }
}

/// alice sending lead-docs messages, each on a thread of its own, and seeing which machine serves it.
struct Sending {
    stop: Arc<AtomicBool>,
    sent: JoinHandle<(Vec<String>, Vec<String>)>,
}

impl Sending {
    fn start(team: &Team, named: &'static str) -> Self {
        let (team, stop) = (team.clone(), Arc::new(AtomicBool::new(false)));
        let stopped = stop.clone();
        let sent = std::thread::spawn(move || {
            let (mut sent, mut served) = (Vec::new(), Vec::new());
            while !stopped.load(Ordering::Relaxed) {
                let token = format!("tok-{named}-{}", sent.len());
                team.ok(&["ask", "@lead-docs", &token]);
                sent.push(token);
                // A look that fails, the hub's JetStream timing out or finding no responders while an uplink is cut
                // and restored under load, is a look missed: the scenario sees which machine serves the ant by the
                // next one.
                let out = team.ants(&["colony", "--json"]).output().unwrap();
                if out.status.success() {
                    served.extend(String::from_utf8_lossy(&out.stdout).lines().find_map(|line| {
                        let entry: Value = serde_json::from_str(line).unwrap();
                        (entry["ant"] == "lead-docs").then(|| entry["machine"].as_str().unwrap().to_owned())
                    }));
                } else {
                    eprintln!("ants colony --json: {}", String::from_utf8_lossy(&out.stderr));
                }
                // Pacing of the load, not a wait for anything.
                std::thread::sleep(Duration::from_secs(1));
            }
            served.dedup();
            (sent, served)
        });
        Self { stop, sent }
    }

    /// What was sent, `machines` having served the ant one after the other.
    fn stop(self, machines: &[&str]) -> Vec<String> {
        self.stop.store(true, Ordering::Relaxed);
        let (sent, served) = self.sent.join().unwrap();
        // The last one may serve it only since the last look; every one before it was seen, a look that failed
        // missing a sample but not the order.
        let seen = served.len() >= machines.len() - 1 && served.len() <= machines.len();
        assert!(seen && machines.iter().zip(&served).all(|(a, b)| a == b), "{served:?}");
        sent
    }
}

impl Team {
    /// What `ant` answers, asked to call `tool` with `args`.
    fn call(&self, ant: &str, tool: &str, args: &Value) -> String {
        let said = self.ok(&["ask", "--wait", "--timeout", "3m", &format!("@{ant}"), &format!("call {tool} {args}")]);
        assert!(said.contains(&format!("{tool}: ")), "{said}");
        said
    }

    /// Order `ant` to move to `to`.
    fn moves(&self, ant: &str, to: &Leaf) -> Child {
        let workdir = to.machine.workdir();
        let mut order = self.ants(&["ant", "move", ant, "--to", &to.machine.name, "--wait", "8m", "--workdir"]);
        order.arg(workdir).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
    }

    /// Wait until `there` holds of where the move of `ant` stands on the machine it moves to.
    fn reaches(&self, ant: &str, there: impl Fn(&Value) -> bool) {
        wait_until(LONG, Duration::from_millis(50), || {
            let moves = self.ok(&["ant", "moves", "--json"]);
            let reached = moves.lines().any(|line| {
                let one: Value = serde_json::from_str(line).unwrap();
                one["ant"] == ant && there(&one["target"])
            });
            reached.then_some(()).ok_or_else(|| format!("{ant} is not there: {moves}\n{}", self.logs()))
        });
    }

    /// Check that lead-docs has its team, channel, memory and the history of `thread`, where it answers.
    fn keeps_all(&self, thread: &str) {
        let on = ["ask", "--wait", "--timeout", "3m", "--thread", thread, "@lead-docs", "and now?"];
        let said = self.ok(&on);
        assert!(said.contains("marmalade") && said.contains("End of the thread's history"), "{said}");
        assert!(self.ok(&["team", "show", "docs"]).contains("lead-docs"));
        let posted = self.ok(&["post", "--wait", "--timeout", "3m", "#ops", "@lead-docs here?"]);
        assert!(posted.contains("stub: "), "{posted}");
        let recalled = self.call("lead-docs", "sense_recall", &json!({ "query": "codeword" }));
        assert!(recalled.contains("marmalade"), "{recalled}");
        let colony = self.ok(&["colony", "--json"]);
        assert!(colony.contains("Write the docs."), "{colony}");
    }
}

/// What `ants ant move`, started as `order`, says once it ends.
fn moved(order: Child) -> Result<String, String> {
    let out = order.wait_with_output().unwrap();
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    if out.status.success() { Ok(text(&out.stdout)) } else { Err(text(&out.stderr)) }
}

/// A machine whose leaf node its daemon runs, its uplink going through a proxy.
struct Leaf {
    machine: Machine,
    uplink: Proxy,
}

impl Leaf {
    /// The machine `name`, its uplink going to `port`, serving `ants`, each with the `env` of its table, with `more` in
    /// its config file.
    fn new(team: &Team, name: &str, port: u16, ants: &[(&str, String)], more: &str) -> Self {
        let dir = Machine::prepare(team, name);
        let tables = ants.iter().map(|(ant, env)| format!("{}env = {env}\n", Machine::table(team, &dir, ant)));
        let tables: String = tables.chain([more.to_owned()]).collect();
        let mut leaf = vec!["auth", "leaf", name];
        leaf.extend(ants.iter().flat_map(|(ant, _)| ["--ant", ant]));
        team.ok(&leaf);
        let auth = dir.join(".config/ants/auth");
        let uplinks = ["", ".store", ".system"].map(|kind| format!("leaf-{name}{kind}.creds"));
        for file in uplinks.iter().map(String::as_str).chain(["server.conf"]) {
            std::fs::copy(team.dir.join("team").join(file), auth.join(file)).unwrap();
        }

        let uplink = Proxy::start(port);
        let (listen, hub) = (format!("127.0.0.1:{}", free_port()), format!("nats-leaf://127.0.0.1:{}", uplink.port));
        let mut configure = ants_command(ANTS);
        configure.args(["leaf", "config", name, "--uplink", &hub, "--listen", &listen]);
        configure.env("HOME", &dir).env("USERPROFILE", &dir).env("ANTS_JS_DOMAIN", "hub");
        let out = configure.output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let (url, conf) = (format!("nats://{listen}"), dir.join(".config/ants/leaf.conf"));
        let server =
            format!("machine = {name:?}\nnats = {url:?}\njs_domain = \"hub\"\n\n[nats_server]\nconfig = {conf:?}\n");
        let this = Self { machine: Machine::serve(name, dir, &url, &format!("{CONFIG}{server}{tables}")), uplink };
        // The leaf node connects to the hub in the background.
        wait_until(LONG, LOOK, || {
            let out = team.ants(&["leaf", "outbox", name, "--leaf-config", conf.to_str().unwrap()]).output().unwrap();
            let failed = || format!("ants leaf outbox: {}\n{}", String::from_utf8_lossy(&out.stderr), team.logs());
            out.status.success().then_some(()).ok_or_else(failed)
        });
        this
    }

    fn uplink_creds(&self) -> PathBuf {
        self.machine.dir.join(format!(".config/ants/auth/leaf-{}.creds", self.machine.name))
    }

    /// The claims of the uplink's credentials.
    fn claims(&self) -> String {
        let creds = std::fs::read_to_string(self.uplink_creds()).unwrap();
        let claims = creds.lines().find_map(|line| line.split('.').nth(1)).unwrap();
        String::from_utf8(data_encoding::BASE64URL_NOPAD.decode(claims.as_bytes()).unwrap()).unwrap()
    }

    /// Whether the uplink's credentials carry `ant`.
    fn carries(&self, ant: &str) -> bool {
        self.claims().contains(&format!("\"ants.inbox.{ant}.{ant}\""))
    }

    /// Have `ants renew` renew the uplink's credentials: their new key.
    fn renews_uplink(&self, team: &Team) -> String {
        let _approving = Killed(team.ants(&["enroll", "renew", "--auto"]).stdout(Stdio::null()).spawn().unwrap());
        let mut renew = team.ants(&["renew", self.uplink_creds().to_str().unwrap()]);
        let out = renew.env("HOME", &self.machine.dir).env("USERPROFILE", &self.machine.dir).output().unwrap();
        let said = String::from_utf8_lossy(&out.stdout);
        let key = said.lines().find_map(|line| line.split_once(", key ")).map(|(_, key)| key.to_owned());
        key.unwrap_or_else(|| panic!("{said}{}\n{}", String::from_utf8_lossy(&out.stderr), team.logs()))
    }

    /// Cut the uplink, returning once the leaf node noticed.
    fn drops_uplink(&self, team: &Team) {
        let closed = || self.machine.daemon.log().matches("Leafnode connection closed").count();
        let before = closed();
        self.uplink.cut();
        let noticed = || (closed() > before).then_some(()).ok_or_else(|| format!("still up\n{}", team.logs()));
        wait_until(LONG, LOOK, noticed);
    }
}

impl Drop for Leaf {
    /// Stop the leaf node too, which a killed daemon leaves running.
    fn drop(&mut self) {
        self.machine.daemon.kill();
        let lock = std::fs::read_to_string(self.machine.dir.join(".config/ants/leaf.conf.lock")).unwrap_or_default();
        for pid in lock.split_whitespace().filter_map(|word| word.strip_prefix("server=")) {
            let _ = Command::new("kill").arg(pid).status();
        }
    }
}
