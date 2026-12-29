//! A nats-server with credentials that dies and comes back, under a daemon connected to it or to a leaf node of it.
//! Every connection of the daemon (its ants', an assistant's among them, and the machine's host's), of `ants signer`
//! and of `ants keeper` takes up what it did, asking for nothing its credentials deny, and the ants answer on. When the server lost the
//! consumers the ants' messages come through, the daemon creates them again, and each message is answered once: those
//! answered before, those sent while the consumers were gone and those sent after.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use ants_test_support::{NatsServer, free_port, remove_scratch, scratch_dir, wait_until};

use super::leaf::{Users, answers};
use super::{Daemon, Killed, WAIT, link_self, read_log, run, wait_answered};

/// How long the connections are watched once the ants answer: past the first retries of what failed while the server
/// was starting, and past the missed heartbeats by which a reader notices that its consumer went silent.
const SETTLED: Duration = Duration::from_secs(10);

pub fn a_restarted_server_is_asked_for_nothing_denied() {
    let Some(mut colony) = Colony::start("restart", false) else { return };
    let check = |colony: &Colony, when: &str| {
        for ant in ["@dev-a", "@pa"] {
            wait_until(WAIT, Duration::from_secs(1), || {
                let out = run(colony.alice(&["ask", "--wait", "--timeout", "20s", ant, "hi"]));
                let said = String::from_utf8_lossy(&out.stderr).into_owned();
                out.status.success().then_some(()).ok_or_else(|| format!("{ant} {when}: {said}\n{}", colony.logs()))
            });
        }
        ants_test_support::quiet_for_blocking(SETTLED, "a connection that went wrong shows within it");
        assert!(colony.serving.iter().all(Daemon::running), "exited {when}\n{}", colony.logs());
        colony.assert_nothing_denied(when);
    };
    check(&colony, "before the restart");
    colony.kill_hub();
    colony.hub.start_again();
    check(&colony, "after the restart");
    colony.remove();
}

pub fn lost_consumers_are_created_again() {
    consumers_lost("lost", false);
}

pub fn consumers_lost_behind_a_leaf_node_are_created_again() {
    consumers_lost("lost-leaf", true);
}

/// The hub dies and comes back without the consumers of dev-a, which its daemon, connected to a leaf node of the hub
/// with `behind_leaf`, creates again.
fn consumers_lost(name: &str, behind_leaf: bool) {
    let Some(mut colony) = Colony::start(name, behind_leaf) else { return };
    let ask = |colony: &Colony, token: &str| ok(colony.alice(&["ask", "@dev-a", token]));
    let answered = |colony: &Colony, tokens: &[&str]| {
        let answers = || answers(&colony.users, &colony.hub.url);
        wait_answered(WAIT * 2, Duration::from_secs(1), tokens, answers, || colony.logs())
    };
    let (before, gap, after) = ("tok-ax00001", "tok-ax00002", "tok-ax00003");
    ask(&colony, before);
    answered(&colony, &[before]);

    colony.leaf = None;
    colony.kill_hub();
    let consumers = colony.consumers();
    assert_eq!(consumers.len(), 3, "dev-a's inbox, channel and done consumers: {consumers:?}");
    for consumer in &consumers {
        std::fs::remove_dir_all(consumer).unwrap();
    }
    colony.hub.start_again();
    ask(&colony, gap);
    if behind_leaf {
        colony.leaf = Some(colony.start_leaf());
    }
    answered(&colony, &[before, gap]);
    ask(&colony, after);
    answered(&colony, &[before, gap, after]);
    ants_test_support::quiet_for_blocking(SETTLED, "a connection that went wrong shows within it");
    let mut counts: Vec<_> = answered(&colony, &[before, gap, after]).into_iter().collect();
    counts.sort();
    let once = [before, gap, after].map(|token| (token.to_owned(), 1));
    assert_eq!(counts, once, "each answered once\n{}", colony.logs());
    assert_eq!(colony.consumers(), consumers, "each created again\n{}", colony.logs());
    colony.assert_nothing_denied("after the loss");
    colony.remove();
}

/// A hub with credentials, and a daemon of the ant dev-a and the assistant pa, `ants signer` and `ants keeper`,
/// connected to it.
struct Colony {
    dir: PathBuf,
    users: Users,
    hub: NatsServer,
    leaf: Option<Killed>,
    serving: Vec<Daemon>,
}

impl Colony {
    /// None without nats-server. With `behind_leaf` the daemon's connections are to a leaf node of the hub.
    fn start(name: &str, behind_leaf: bool) -> Option<Self> {
        let dir = scratch_dir(name);
        let users = Users(dir.clone());
        let leafnodes = free_port();
        let hub = NatsServer::spawn_on(free_port(), |conf| {
            ok(users.base(&["auth", "init"]));
            std::fs::copy(dir.join("team").join("server.conf"), conf.join("server.conf")).unwrap();
            format!(
                "jetstream {{ store_dir: {:?}, domain: hub }}\ninclude \"server.conf\"\nlog_file: {:?}\n\
                 leafnodes {{ listen: \"127.0.0.1:{leafnodes}\", no_advertise: true }}\n\
                 feature_flags {{ js_api_reply_v2: true }}\n",
                conf.join("js"),
                dir.join("server.log")
            )
        })?;
        let mut colony = Self { dir, users, hub, leaf: None, serving: Vec::new() };
        colony.issue();
        let url = if behind_leaf { colony.configure_leaf(leafnodes) } else { colony.hub.url.clone() };
        colony.serve(&url);
        Some(colony)
    }

    fn creds(&self, who: &str) -> String {
        self.dir.join(format!("{who}.creds")).to_str().unwrap().to_owned()
    }

    fn issue(&self) {
        ok(self.users.base(&["auth", "user", "alice", "--human", "--out", &self.creds("alice")]));
        ok(self.users.base(&["auth", "user", "dev-a", "--out", &self.creds("dev-a")]));
        ok(self.users.base(&["auth", "user", "pa", "--assistant-of", "alice", "--out", &self.creds("pa")]));
        ok(self.users.base(&["auth", "host", "m1", "--out", &self.creds("host")]));
        ok(self.users.base(&["auth", "keeper", "--out", &self.creds("keeper")]));
        ok(self.alice(&["init"]));
    }

    /// Configure and start a leaf node of the hub's `leafnodes` port: its URL.
    fn configure_leaf(&mut self, leafnodes: u16) -> String {
        let leaf_creds = self.creds("leaf-m1");
        ok(self.users.base(&["auth", "leaf", "m1", "--ant", "dev-a", "--ant", "pa", "--out", &leaf_creds]));
        let (uplink, listen) = (format!("nats-leaf://127.0.0.1:{leafnodes}"), format!("127.0.0.1:{}", free_port()));
        let conf = self.dir.join("leaf.conf").to_str().unwrap().to_owned();
        let args = ["leaf", "config", "m1", "--uplink", &uplink, "--uplink-creds", &leaf_creds];
        ok(self.users.base(&[&args[..], &["--listen", &listen, "--out", &conf]].concat()));
        self.leaf = Some(self.start_leaf());
        format!("nats://{listen}")
    }

    fn start_leaf(&self) -> Killed {
        let mut leaf = Command::new("nats-server");
        leaf.arg("-c").arg(self.dir.join("leaf.conf")).stdout(Stdio::null()).stderr(Stdio::null());
        Killed(leaf.spawn().unwrap())
    }

    /// Start `ants signer` and `ants keeper` on the hub and the daemon connected to `url`.
    fn serve(&mut self, url: &str) {
        let mut config = format!(
            "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"alice\"\nmachine = \"m1\"\n\
             nats = {url:?}\njs_domain = \"hub\"\n\n[host]\ncreds = {:?}\n",
            self.creds("host")
        );
        for ant in ["dev-a", "pa"] {
            let (home, creds) = (self.dir.join(ant), self.creds(ant));
            std::fs::create_dir_all(&home).unwrap();
            let _ =
                write!(config, "\n[[ant]]\nname = {ant:?}\nworkdir = {home:?}\nhome = {home:?}\ncreds = {creds:?}\n");
        }
        let bin = self.dir.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        link_self(&bin, "copilot");
        for (what, config, url) in [("signer", "", self.hub.url.as_str()), ("daemon", &config, url)] {
            let file = self.dir.join(format!("{what}.toml"));
            std::fs::write(&file, config).unwrap();
            let mut command = self.users.base(&[what, "--config", file.to_str().unwrap()]);
            command.env("ANTS_NATS_URL", url).env("PATH", &bin).env("HOME", &self.dir).env("RUST_LOG", "info");
            self.serving.push(Daemon::spawn(&mut command, self.dir.join(format!("{what}.log"))));
        }
        let mut keeper = self.users.base(&["--creds", &self.creds("keeper"), "keeper"]);
        keeper
            .env_remove("ANTS_AUTH_DIR")
            .env("ANTS_NATS_URL", &self.hub.url)
            .env("HOME", &self.dir)
            .env("RUST_LOG", "info");
        self.serving.push(Daemon::spawn(&mut keeper, self.dir.join("keeper.log")));
    }

    /// `ants` as alice, on the hub.
    fn alice(&self, args: &[&str]) -> Command {
        self.users.user("alice", &self.hub.url, args)
    }

    fn logs(&self) -> String {
        self.serving.iter().map(|s| super::flood::tail(&s.log(), 60)).collect::<Vec<_>>().join("\n---\n")
    }

    /// Kill the hub, so it ends no pull request as a server shutting down does.
    fn kill_hub(&mut self) {
        assert!(Command::new("kill").args(["-KILL", &self.hub.pid().to_string()]).status().unwrap().success());
        self.hub.stop();
    }

    fn assert_nothing_denied(&self, when: &str) {
        let log = read_log(&self.dir.join("server.log"));
        let denied: Vec<_> = log.lines().filter(|line| line.contains("Violation")).collect();
        assert!(denied.is_empty(), "denied {when}:\n{}", denied.join("\n"));
    }

    /// The directories of dev-a's consumers in the hub's store.
    fn consumers(&self) -> Vec<PathBuf> {
        let dirs = |dir: &Path| -> Vec<PathBuf> {
            std::fs::read_dir(dir).into_iter().flatten().map(|entry| entry.unwrap().path()).collect()
        };
        let streams = dirs(&self.hub.dir().join("js").join("jetstream")).into_iter().map(|a| a.join("streams"));
        let consumers = streams.flat_map(|s| dirs(&s)).flat_map(|stream| dirs(&stream.join("obs")));
        let mut own: Vec<_> = consumers
            .filter(|c| ["inbox-dev-a", "chan-dev-a", "done-dev-a"].map(Path::new).iter().any(|n| c.ends_with(n)))
            .collect();
        own.sort();
        own
    }

    fn remove(self) {
        drop(self.serving);
        drop(self.leaf);
        remove_scratch(&self.dir);
    }
}

fn ok(command: Command) {
    let out = run(command);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}
