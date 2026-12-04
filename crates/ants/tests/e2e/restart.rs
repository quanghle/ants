//! A nats-server with credentials that dies and comes back: every connection of the daemon on it (its ants', an
//! assistant's among them, and the machine's host's) and of `ants signer` takes up what it did, asking for nothing its
//! credentials deny, and the ants answer on.

use std::fmt::Write as _;
use std::process::Command;
use std::time::Duration;

use ants_test_support::{NatsServer, free_port, remove_scratch, scratch_dir, wait_until};

use super::leaf::Users;
use super::{Daemon, WAIT, link_self, read_log, run};

/// How long the connections are watched once the ants answer: past the first retries of what failed while the server
/// was starting, and past the missed heartbeats by which a reader notices that its consumer went silent.
const SETTLED: Duration = Duration::from_secs(6);

pub fn a_restarted_server_is_asked_for_nothing_denied() {
    let dir = scratch_dir("restart");
    let users = Users(dir.clone());
    let ok = |command: Command| {
        let out = run(command);
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    };
    let server_log = dir.join("server.log");
    let Some(mut server) = NatsServer::spawn_on(free_port(), |conf| {
        ok(users.base(&["auth", "init"]));
        std::fs::copy(dir.join("team").join("server.conf"), conf.join("server.conf")).unwrap();
        let store = conf.join("js");
        format!(
            "jetstream {{ store_dir: {store:?}, domain: hub }}\ninclude \"server.conf\"\nlog_file: {server_log:?}\n"
        )
    }) else {
        return;
    };
    let creds = |who: &str| dir.join(format!("{who}.creds")).to_str().unwrap().to_owned();
    ok(users.base(&["auth", "user", "alice", "--human", "--out", &creds("alice")]));
    ok(users.base(&["auth", "user", "dev-a", "--out", &creds("dev-a")]));
    ok(users.base(&["auth", "user", "pa", "--assistant-of", "alice", "--out", &creds("pa")]));
    ok(users.base(&["auth", "host", "m1", "--out", &creds("host")]));
    ok(users.user("alice", &server.url, &["init"]));

    let mut config = format!(
        "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"alice\"\nmachine = \"m1\"\n\
         nats = {:?}\njs_domain = \"hub\"\n\n[host]\ncreds = {:?}\n",
        server.url,
        creds("host")
    );
    for ant in ["dev-a", "pa"] {
        let home = dir.join(ant);
        std::fs::create_dir_all(&home).unwrap();
        let creds = creds(ant);
        let _ = write!(config, "\n[[ant]]\nname = {ant:?}\nworkdir = {home:?}\nhome = {home:?}\ncreds = {creds:?}\n");
    }
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    link_self(&bin, "copilot");
    let serve = |what: &str, config: &str| {
        let file = dir.join(format!("{what}.toml"));
        std::fs::write(&file, config).unwrap();
        let mut command = users.base(&[what, "--config", file.to_str().unwrap()]);
        command.env("ANTS_NATS_URL", &server.url).env("PATH", &bin).env("HOME", &dir).env("RUST_LOG", "info");
        Daemon::spawn(&mut command, dir.join(format!("{what}.log")))
    };
    let serving = [serve("signer", ""), serve("daemon", &config)];
    let url = server.url.clone();
    let check = |when: &str| {
        let logs = || serving.each_ref().map(|s| super::flood::tail(&s.log(), 60)).join("\n---\n");
        for ant in ["@dev-a", "@pa"] {
            wait_until(WAIT, Duration::from_secs(1), || {
                let out = run(users.user("alice", &url, &["ask", "--wait", "--timeout", "20s", ant, "hi"]));
                let said = String::from_utf8_lossy(&out.stderr).into_owned();
                out.status.success().then_some(()).ok_or_else(|| format!("{ant} {when}: {said}\n{}", logs()))
            });
        }
        std::thread::sleep(SETTLED);
        assert!(serving.iter().all(Daemon::running), "the daemon or the signer exited {when}\n{}", logs());
        let log = read_log(&server_log);
        let denied: Vec<_> = log.lines().filter(|line| line.contains("Violation")).collect();
        assert!(denied.is_empty(), "denied {when}:\n{}", denied.join("\n"));
    };
    check("before the restart");

    // Killed, so it ends no pull request as a server shutting down does.
    assert!(Command::new("kill").args(["-KILL", &server.pid().to_string()]).status().unwrap().success());
    server.stop();
    server.start_again();
    check("after the restart");
    drop(serving);
    remove_scratch(&dir);
}
