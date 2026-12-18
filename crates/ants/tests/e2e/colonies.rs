//! Two colonies on one machine and one hub, each served by a daemon of its own: same-named ants and built-in ants keep their
//! files apart through `homes` and `auth_dir`, and a daemon refuses credentials of another colony, mixed or half
//! written, at start and at every reload, serving on as before.

use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ants_daemon::sync::MutexExt as _;
use ants_test_support::NatsServer;

use super::churn::{answers, write_in_pieces};
use super::{Fixture, run};

/// `ants ARGS…` for the daemon and commands of the colony on `server` run as the user whose home is `home`.
fn as_user(fixture: &Fixture, home: &Path, args: &[&str]) -> Command {
    let mut command = fixture.ants(args);
    command.env("HOME", home);
    command
}

/// The daemon of the colony of `fixture`, serving the file `config` of the user of `home`.
fn daemon(fixture: &Fixture, home: &Path, config: &Path, log: &str) -> super::Daemon {
    let mut command = as_user(fixture, home, &["daemon", "--config", config.to_str().unwrap()]);
    command.env("PATH", &fixture.bin).env("RUST_LOG", "info");
    fixture.spawn_daemon(&mut command, log)
}

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .map_or_default(|entries| entries.flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect());
    names.sort();
    names
}

/// One server trusting the operators of two colonies, each with the accounts `ants auth init` made in the directory
/// named, as a hub shared by two colonies does: the accounts of both in one resolver, the system account the first's.
fn hub_of(colonies: &[&Path]) -> String {
    let texts: Vec<String> =
        colonies.iter().map(|dir| std::fs::read_to_string(dir.join("server.conf")).unwrap()).collect();
    let lines = |prefix: &'static str| {
        texts.iter().flat_map(move |text| text.lines().filter(move |line| line.starts_with(prefix)).map(str::to_owned))
    };
    let operators: Vec<String> =
        lines("operator: ").map(|line| format!("{:?}", line.trim_start_matches("operator: "))).collect();
    let accounts: Vec<String> = texts
        .iter()
        .flat_map(|text| {
            text.lines().filter(|line| line.starts_with("  A") && line.contains(": ey")).map(str::to_owned)
        })
        .collect();
    format!(
        "max_control_line: 65536\noperator: [{}]\n{}\nresolver: MEMORY\nresolver_preload: {{\n{}\n}}\n",
        operators.join(", "),
        lines("system_account: ").next().unwrap(),
        accounts.join("\n"),
    )
}

/// Two daemons of one user serve `dev-a`, the user `human` and the built-in messenger each, for two colonies on one
/// hub: the second colony's files go where its `homes` and `auth_dir` say, none to the first's, and neither answers
/// for the other.
pub fn two_colonies_on_a_machine_share_no_file_or_socket() {
    let ants = |home: &Path, args: &[&str]| {
        let mut command = ants_test_support::ants_command(super::ANTS);
        command.args(args).env("HOME", home);
        command
    };
    let ok = |command: Command| {
        let output = run(command);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    };
    let Some(hub) = NatsServer::start_with(|dir| {
        let home = dir.join("user");
        std::fs::create_dir_all(&home).unwrap();
        let (first, second) = (home.join(".config/ants/auth"), home.join(".config/ants/colonies/two"));
        for colony in [&first, &second] {
            ok(ants(&home, &["auth", "init", "--dir", colony.to_str().unwrap()]));
        }
        hub_of(&[&first, &second])
    }) else {
        return;
    };
    let home = hub.dir().join("user");
    let colonies = [("one", home.join(".config/ants/auth")), ("two", home.join(".config/ants/colonies/two"))];
    let (one, two) = (Fixture::new("colony-one", &hub, "copilot"), Fixture::new("colony-two", &hub, "copilot"));
    let workdir = one.dir.join("work");
    std::fs::create_dir_all(&workdir).unwrap();
    for ((_, auth), fixture) in colonies.iter().zip([&one, &two]) {
        let dir = auth.to_str().unwrap();
        ok(ants(&home, &["auth", "user", "human", "--human", "--dir", dir]));
        let creds = auth.join("dev-a.creds");
        ok(ants(&home, &["auth", "user", "dev-a", "--dir", dir, "--out", creds.to_str().unwrap()]));
        ok(ants(&home, &["auth", "builtin", "messenger", "--dir", dir]));
        ok(ants(&home, &["auth", "builtin", "sage", "--dir", dir]));
        let human = auth.join("human.creds");
        let init = run(as_user(fixture, &home, &["--creds", human.to_str().unwrap(), "init"]));
        assert!(init.status.success(), "ants init: {}", String::from_utf8_lossy(&init.stderr));
    }
    let config = |extra: &str, creds: &Path| {
        format!(
            "harness = \"copilot\"\nhuman = \"human\"\n{extra}\n[[ant]]\nname = \"dev-a\"\nworkdir = {workdir:?}\ncreds = {:?}\n",
            creds.join("dev-a.creds")
        )
    };
    let (first_config, second_config) = (home.join(".ants/config.toml"), home.join(".ants/colonies/two/config.toml"));
    std::fs::create_dir_all(second_config.parent().unwrap()).unwrap();
    std::fs::write(&first_config, config("", &colonies[0].1)).unwrap();
    let own = "auth_dir = \"~/.config/ants/colonies/two\"\nhomes = \"~/.ants/colonies/two/agents\"\n";
    std::fs::write(&second_config, config(own, &colonies[1].1)).unwrap();

    let first_daemon = daemon(&one, &home, &first_config, "daemon.log");
    let second_daemon = daemon(&two, &home, &second_config, "daemon.log");
    for (((_, auth), fixture), colony) in colonies.iter().zip([&one, &two]).zip([&first_daemon, &second_daemon]) {
        let human = auth.join("human.creds");
        for who in ["dev-a", "system-messenger", "system-sage"] {
            let out = run(as_user(
                fixture,
                &home,
                &["--creds", human.to_str().unwrap(), "ask", "--wait", &format!("@{who}"), "hello"],
            ));
            let said = String::from_utf8_lossy(&out.stdout).into_owned();
            assert!(
                out.status.success() && said.contains(&format!("{who}: stub:")),
                "{who}: {said}{}\ndaemon log:\n{}",
                String::from_utf8_lossy(&out.stderr),
                colony.log()
            );
        }
    }

    let (agents, own_agents) = (home.join(".ants/agents"), home.join(".ants/colonies/two/agents"));
    assert_eq!(
        entries(&agents),
        ["dev-a", "system-messenger", "system-sage"],
        "the first colony's homes, the second's not among them"
    );
    assert_eq!(entries(&own_agents), ["dev-a", "system-messenger", "system-sage"], "the second colony's own");
    for ant in ["dev-a", "system-messenger", "system-sage"] {
        for homes in [&agents, &own_agents] {
            let files = entries(&homes.join(ant));
            assert_eq!(files, ["answered", "lifecycle"], "{ant} of {} keeps its files in its home", homes.display());
        }
    }
    #[cfg(unix)]
    for ant in ["dev-a", "system-messenger", "system-sage"] {
        let sockets: Vec<_> =
            [&agents, &own_agents].map(|homes| ants_daemon::mcp::socket_address(&homes.join(ant)).unwrap()).into();
        assert_ne!(sockets[0], sockets[1], "{ant} of each colony listens on a socket of its own");
        for (socket, homes) in sockets.iter().zip([&agents, &own_agents]) {
            let beside = socket.starts_with(homes.join(ant));
            assert!(beside || socket.to_string_lossy().ends_with(".sock"), "{ant}: {}", socket.display());
        }
    }
    assert!(first_daemon.running() && second_daemon.running(), "{}\n{}", first_daemon.log(), second_daemon.log());
    drop(hub);
    let _ = std::fs::remove_dir_all(&one.dir);
    let _ = std::fs::remove_dir_all(&two.dir);
}

/// A daemon refuses credentials of two accounts or a half-written file at start, and at a reload keeps serving the ants
/// as before; once the file is whole it reloads again.
#[expect(
    clippy::too_many_lines,
    reason = "one scenario: the server, the daemon, then each refusal and recovery in turn"
)]
pub fn credentials_of_another_colony_or_half_written_are_refused_and_the_ants_stay() {
    if !cfg!(unix) {
        return; // SIGHUP
    }
    let ants = |home: &Path, args: &[&str]| {
        let mut command = ants_test_support::ants_command(super::ANTS);
        command.args(args).env("HOME", home);
        command
    };
    let ok = |command: Command| {
        let output = run(command);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    };
    let Some(server) = NatsServer::start_with(|dir| {
        ok(ants(dir, &["auth", "init"]));
        "include \".config/ants/auth/server.conf\"".to_owned()
    }) else {
        return;
    };
    let home = server.dir().to_owned();
    let (human, ours) = (home.join(".config/ants/auth/human.creds"), home.join("dev-a.creds"));
    ok(ants(&home, &["auth", "user", "human", "--human"]));
    ok(ants(&home, &["auth", "user", "dev-a", "--out", ours.to_str().unwrap()]));
    let fixture = Fixture::new("colony-guard", &server, "copilot");
    let dir = &fixture.dir;
    let init = run(as_user(&fixture, &home, &["--creds", human.to_str().unwrap(), "init"]));
    assert!(init.status.success(), "ants init: {}", String::from_utf8_lossy(&init.stderr));
    // The credentials of a user of another colony, whose account is not this server's.
    let (other, theirs) = (dir.join("other"), dir.join("dev-b.creds"));
    ok(ants(&home, &["auth", "init", "--dir", other.to_str().unwrap()]));
    ok(ants(&home, &["auth", "user", "dev-b", "--dir", other.to_str().unwrap(), "--out", theirs.to_str().unwrap()]));

    let whole = std::fs::read_to_string(&ours).unwrap();
    let workdir = dir.join("work");
    std::fs::create_dir_all(&workdir).unwrap();
    let ant = |name: &str, creds: &Path| {
        format!("\n[[ant]]\nname = \"{name}\"\nworkdir = {workdir:?}\ncreds = {:?}\n", creds.display())
    };
    let top = "harness = \"copilot\"\nhuman = \"human\"\nmessenger = false\nsage = \"none\"\n";
    let config = dir.join("config.toml");
    let mixed = dir.join("mixed.toml");
    std::fs::write(&mixed, format!("{top}{}{}", ant("dev-a", &ours), ant("dev-b", &theirs))).unwrap();
    let refused = run(as_user(&fixture, &home, &["daemon", "--config", mixed.to_str().unwrap()]));
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        !refused.status.success()
            && stderr.contains("2 bus accounts")
            && stderr.contains("one daemon serves one colony"),
        "{stderr}"
    );

    std::fs::write(&config, format!("{top}{}", ant("dev-a", &ours))).unwrap();
    let serving = daemon(&fixture, &home, &config, "daemon.log");
    serving.wait_log("serving inbox", 1);
    let ask = || {
        let out =
            run(as_user(&fixture, &home, &["--creds", human.to_str().unwrap(), "ask", "--wait", "@dev-a", "hello"]));
        assert!(out.status.success(), "ants ask: {}\n{}", String::from_utf8_lossy(&out.stderr), serving.log());
        let said = String::from_utf8_lossy(&out.stdout).into_owned();
        assert!(said.contains("dev-a: stub:"), "{said}\n{}", serving.log());
    };
    ask();
    let failed = "reload failed; serving the ants as before";

    // Half written: the file read mid-write, as an edit or a renewal leaves it for a moment.
    std::fs::write(&ours, &whole[..whole.len() / 2]).unwrap();
    serving.signal("-HUP");
    serving.wait_log(failed, 1);
    assert!(serving.log().contains("half-written file"), "{}", serving.log());
    assert!(serving.running(), "{}", serving.log());
    ask();

    // Whole again.
    std::fs::write(&ours, &whole).unwrap();
    serving.signal("-HUP");
    serving.wait_log("config reloaded", 1);

    // Under traffic: messages to dev-a answered once each while its credentials file is rewritten in pieces, as a
    // renewal does, with a reload in the middle of every write.
    let (stop, sent) = (Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(Vec::new())));
    let sender = {
        let (stop, sent, fixture, home, human, log) =
            (stop.clone(), sent.clone(), fixture.clone(), home.clone(), human.clone(), serving.log.clone());
        std::thread::spawn(move || {
            let mut n = 0;
            while !stop.load(Ordering::Relaxed) {
                let token = format!("tok-1x{n:05}");
                let args = ["--creds", human.to_str().unwrap(), "ask", "--wait", "@dev-a", &token];
                let out = run(as_user(&fixture, &home, &args));
                assert!(
                    out.status.success(),
                    "ants ask {token}: {}\ndaemon log:\n{}",
                    String::from_utf8_lossy(&out.stderr),
                    super::read_log(&log)
                );
                sent.locked().push(token);
                n += 1;
                // Pacing of the load, not a wait for anything.
                std::thread::sleep(Duration::from_millis(100));
            }
        })
    };
    let hup = || serving.signal("-HUP");
    for _ in 0..8 {
        write_in_pieces(&ours, &whole, &hup);
        hup();
        // Pacing of the churn: reloads close behind each other, not one waited for.
        std::thread::sleep(Duration::from_millis(150));
        assert!(serving.running(), "{}", serving.log());
    }
    std::fs::write(&ours, &whole).unwrap();
    hup();
    stop.store(true, Ordering::Relaxed);
    sender.join().unwrap();
    let log = serving.log();
    assert!(log.matches(failed).count() > 1 && log.contains("half-written file"), "no reload read it torn: {log}");
    let by = |args: &[&str]| {
        let mut all = vec!["--creds", human.to_str().unwrap()];
        all.extend_from_slice(args);
        as_user(&fixture, &home, &all)
    };
    let counted = answers(&by);
    let sent = sent.locked().clone();
    assert!(!sent.is_empty(), "the sender asked nothing");
    for token in &sent {
        assert_eq!(counted.get(token), Some(&1), "{token} answered once: {counted:?}\n{log}");
    }
    let reloaded = serving.log().matches("config reloaded").count();
    serving.signal("-HUP");
    serving.wait_log("config reloaded", reloaded + 1);
    ask();

    // Another colony's ant listed.
    std::fs::write(&config, format!("{top}{}{}", ant("dev-a", &ours), ant("dev-b", &theirs))).unwrap();
    let refused = serving.log().matches(failed).count();
    serving.signal("-HUP");
    serving.wait_log(failed, refused + 1);
    assert!(serving.log().contains("2 bus accounts"), "{}", serving.log());
    ask();
    drop(serving);
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}
