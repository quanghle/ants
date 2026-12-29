//! Tests of the user services: launchd and systemd reloads and restarts, service states, the logrotate agent, the
//! units' restart policy, units reading back what was installed, installing, and the manual commands.

use super::*;
use std::sync::{Arc, Mutex};

use ants_daemon::sync::MutexExt as _;

/// Services of `manager` under `home`, answering commands with `answer` and noting them in the log returned.
fn fake(manager: Manager, home: &Path, answer: impl Fn(&str) -> Ran + 'static) -> (Services, Arc<Mutex<Vec<String>>>) {
    let log = Arc::new(Mutex::new(Vec::new()));
    let noted = log.clone();
    let run = move |args: &[&str]| {
        let command = args.join(" ");
        noted.locked().push(command.clone());
        Ok(answer(&command))
    };
    (Services { manager: Some(manager), home: home.to_owned(), run: Box::new(run), colony: None }, log)
}

fn ok(stdout: &str) -> Ran {
    Ran { ok: true, stdout: stdout.to_owned(), stderr: String::new() }
}

fn failed(stderr: &str) -> Ran {
    Ran { ok: false, stdout: String::new(), stderr: stderr.to_owned() }
}

fn install(path: PathBuf, text: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

#[test]
fn launchd_reloads_or_restarts_the_running_agent_of_the_file_only() {
    let home = ants_test_support::scratch_dir("service-launchd").canonicalize().unwrap();
    let config = home.join("a & b/config.toml");
    let (mut services, log) = fake(Manager::Launchd, &home, |_| ok(""));
    assert_eq!(services.apply(Service::Daemon, Action::Reload, &config), Outcome::Unmanaged, "not installed");
    assert!(log.locked().is_empty());

    let plist = |file: &str| format!("<array>\n\t<string>/bin/ants</string>\n\t<string>{file}</string>\n</array>");
    let agents = home.join("Library/LaunchAgents");
    install(agents.join("ants.daemon.plist"), &plist(&format!("{}.bak", home.join("a &amp; b/config.toml").display())));
    assert_eq!(services.apply(Service::Daemon, Action::Reload, &config), Outcome::Unmanaged, "another file");
    install(agents.join("ants.daemon.plist"), &plist(&home.join("a &amp; b/config.toml").display().to_string()));

    let (mut services, log) = services_answering(&home, "\tstate = running\n\tpid = 4242\n");
    assert_eq!(
        services.apply(Service::Daemon, Action::Reload, &config),
        Outcome::Done("launchctl kill SIGHUP gui/501/ants.daemon".to_owned())
    );
    assert_eq!(
        *log.locked(),
        ["id -u", "launchctl print gui/501/ants.daemon", "launchctl kill SIGHUP gui/501/ants.daemon"]
    );

    let leaf = home.join("leaf.conf");
    install(agents.join("ants.nats.plist"), &plist(&leaf.display().to_string()));
    assert_eq!(
        services.apply(Service::Nats, Action::Restart, &leaf),
        Outcome::Done("launchctl kickstart -k gui/501/ants.nats".to_owned())
    );

    let (mut services, log) = services_answering(&home, "\tstate = not running\n");
    assert_eq!(services.apply(Service::Nats, Action::Restart, &leaf), Outcome::NotRunning);
    assert_eq!(log.locked().last().unwrap(), "launchctl print gui/501/ants.nats", "nothing restarted");
    std::fs::remove_dir_all(&home).unwrap();

    fn services_answering(home: &Path, print: &'static str) -> (Services, Arc<Mutex<Vec<String>>>) {
        fake(Manager::Launchd, home, move |command| match command {
            "id -u" => ok("501\n"),
            c if c.starts_with("launchctl print") => ok(print),
            _ => ok(""),
        })
    }
}

#[test]
fn systemd_reloads_or_restarts_the_active_unit_of_the_file_and_reports_a_failure() {
    let home = ants_test_support::scratch_dir("service-systemd").canonicalize().unwrap();
    let config = home.join("100%/config.toml");
    let units = home.join(".config/systemd/user");
    let exec = format!("ExecStart=\"/bin/ants\" daemon --config \"{}\"\n", home.join("100%%/config.toml").display());
    install(units.join("ants-daemon.service"), &exec);

    let (mut services, log) = fake(Manager::Systemd, &home, |_| ok(""));
    assert_eq!(
        services.apply(Service::Daemon, Action::Reload, &config),
        Outcome::Done("systemctl --user reload ants-daemon".to_owned())
    );
    assert_eq!(
        *log.locked(),
        ["systemctl --user is-active --quiet ants-daemon", "systemctl --user reload ants-daemon"]
    );
    assert_eq!(services.apply(Service::Nats, Action::Restart, &config), Outcome::Unmanaged);

    let (mut services, _) = fake(Manager::Systemd, &home, |command| match command {
        "systemctl --user is-active --quiet ants-daemon" => ok(""),
        _ => failed("Job failed.\n"),
    });
    assert_eq!(
        services.apply(Service::Daemon, Action::Restart, &config),
        Outcome::Failed("systemctl --user restart ants-daemon".to_owned(), "Job failed.".to_owned())
    );
    let (mut services, log) = fake(Manager::Systemd, &home, |_| failed(""));
    assert_eq!(services.apply(Service::Daemon, Action::Reload, &config), Outcome::NotRunning);
    assert_eq!(log.locked().len(), 1);
    std::fs::remove_dir_all(&home).unwrap();
}

#[test]
fn the_state_of_a_service_names_the_command_starting_it() {
    let home = ants_test_support::scratch_dir("service-state").canonicalize().unwrap();
    let config = home.join("config.toml");
    let (mut services, _) = fake(Manager::Systemd, &home, |_| ok(""));
    assert_eq!(services.state(Service::Daemon, &config), State::NotInstalled);
    let units = home.join(".config/systemd/user");
    install(units.join("ants-daemon.service"), "ExecStart=\"/bin/ants\" daemon --config \"/elsewhere.toml\"\n");
    assert_eq!(services.state(Service::Daemon, &config), State::Other(units.join("ants-daemon.service")));
    let exec = format!("ExecStart=\"/bin/ants\" daemon --config \"{}\"\n", config.display());
    install(units.join("ants-daemon.service"), &exec);
    assert_eq!(services.state(Service::Daemon, &config), State::Running);
    let (mut services, _) = fake(Manager::Systemd, &home, |_| failed(""));
    assert_eq!(
        services.state(Service::Daemon, &config),
        State::Stopped("systemctl --user start ants-daemon".to_owned())
    );

    let plist = format!("<array>\n\t<string>/bin/ants</string>\n\t<string>{}</string>\n</array>", config.display());
    install(home.join("Library/LaunchAgents/ants.daemon.plist"), &plist);
    let (mut services, _) = fake(Manager::Launchd, &home, |command| match command {
        "id -u" => ok("501\n"),
        _ => failed("Could not find service"),
    });
    let bootstrap =
        format!("launchctl bootstrap gui/501 {}", home.join("Library/LaunchAgents/ants.daemon.plist").display());
    assert_eq!(services.state(Service::Daemon, &config), State::Stopped(bootstrap));
    std::fs::remove_dir_all(&home).unwrap();
}

#[test]
fn the_logrotate_agent_copies_and_truncates_logs_over_the_cap_in_place() {
    use std::io::Write;
    let plist = include_str!("../../../../contrib/launchd/ants.logrotate.plist");
    let script = plist.split("<string>-c</string>").nth(1).unwrap();
    let script = script.split_once("<string>").unwrap().1.split_once("</string>").unwrap().0;
    let script = script.replace("&gt;", ">").replace("&lt;", "<").replace("&amp;", "&");
    let logs = ants_test_support::scratch_dir("service-logrotate");
    let rotate = || {
        let mut sh = Command::new("sh");
        assert!(sh.args(["-c", &script, "ants-logrotate"]).arg(&logs).args(["100", "2"]).status().unwrap().success());
    };
    let gunzip = |name: &str| {
        let out = Command::new("gzip").arg("-dc").arg(logs.join(name)).output().unwrap();
        String::from_utf8(out.stdout).unwrap()
    };
    let read = |name: &str| std::fs::read_to_string(logs.join(name)).unwrap();
    // As launchd opens StandardOutPath: in append mode, held across rotations.
    let mut daemon = std::fs::OpenOptions::new().create(true).append(true).open(logs.join("daemon.log")).unwrap();
    std::fs::write(logs.join("nats.log"), "short\n").unwrap();
    std::fs::write(logs.join("notes.txt"), "x".repeat(200)).unwrap();

    for round in ["a", "b", "c"] {
        daemon.write_all(format!("{round}\n").repeat(60).as_bytes()).unwrap();
        rotate();
        daemon.write_all(format!("after {round}\n").as_bytes()).unwrap();
    }
    assert_eq!(read("daemon.log"), "after c\n", "written on through the same file, from its start");
    assert_eq!(gunzip("daemon.log.1.gz"), format!("after b\n{}", "c\n".repeat(60)));
    assert_eq!(gunzip("daemon.log.2.gz"), format!("after a\n{}", "b\n".repeat(60)));
    assert!(!logs.join("daemon.log.3.gz").exists(), "two copies kept");
    assert_eq!(read("nats.log"), "short\n");
    assert!(!logs.join("nats.log.1.gz").exists() && !logs.join("notes.txt.1.gz").exists());
    std::fs::remove_dir_all(&logs).unwrap();
}

#[test]
fn a_unit_reads_back_the_arguments_input_and_environment_install_units_wrote() {
    let systemd = "# ExecStart=\"/not/this\"\n[Service]\nExecStart=\"/opt/a b/ants\" bridge connect \\\n    \
                       --token-file \"/home/q/100%%/token\" \\\n    \"https://hub.example/bridge\"\n\
                       Environment=NO_COLOR=1\nEnvironment=\"SSL_CERT_FILE=/etc/ca b.pem\"\n\
                       StandardInput=file:/home/q/100%%/tunnel\n";
    let unit = systemd_unit(systemd);
    assert_eq!(
        unit.args,
        ["/opt/a b/ants", "bridge", "connect", "--token-file", "/home/q/100%/token", "https://hub.example/bridge"]
    );
    assert_eq!(unit.flag("--token-file"), Some("/home/q/100%/token"));
    assert_eq!((unit.env("NO_COLOR"), unit.env("SSL_CERT_FILE")), (Some("1"), Some("/etc/ca b.pem")));
    assert_eq!(unit.stdin.as_deref(), Some(Path::new("/home/q/100%/tunnel")));

    let plist = "<key>ProgramArguments</key>\n<array>\n\t<string>/bin/devtunnel</string>\n\t\
                     <string>connect</string>\n\t<string>a&amp;b</string>\n</array>\n<key>StandardInPath</key>\n\
                     <string>/t&lt;1&gt;</string>\n<key>EnvironmentVariables</key>\n<dict>\n\t<key>NO_COLOR</key>\n\t\
                     <string>1</string>\n</dict>\n<key>StandardOutPath</key>\n<string>/log</string>\n";
    let unit = plist_unit(plist);
    assert_eq!(unit.args, ["/bin/devtunnel", "connect", "a&b"]);
    assert_eq!(unit.stdin.as_deref(), Some(Path::new("/t<1>")));
    assert_eq!(unit.env, [("NO_COLOR".to_owned(), "1".to_owned())]);
}

#[test]
fn install_writes_and_starts_a_missing_unit_and_starts_or_keeps_an_installed_one() {
    let home = ants_test_support::scratch_dir("service-install").canonicalize().unwrap();
    let config = home.join("a & b/config.toml");
    let values = Values {
        ants: "/bin/ants".into(),
        nats_server: "/bin/nats-server".into(),
        path: "/bin:/usr/bin".into(),
        keeper_config: None,
    };
    let launchd = |print: &'static str| {
        fake(Manager::Launchd, &home, move |command| match command {
            "id -u" => ok("501\n"),
            c if c.starts_with("launchctl print") => match print {
                "" => failed("Could not find service"),
                print => ok(print),
            },
            _ => ok(""),
        })
    };
    let plist = home.join("Library/LaunchAgents/ants.daemon.plist");
    let logrotate = home.join("Library/LaunchAgents/ants.logrotate.plist");
    let (mut services, log) = launchd("");
    let bootstrap = format!("launchctl bootstrap gui/501 {}", plist.display());
    assert_eq!(
        services.install(Service::Daemon, &config, &values, true),
        Installed::New(plist.clone(), bootstrap.clone())
    );
    assert!(!plist.exists() && !logrotate.exists(), "a dry run writes nothing");
    assert!(log.locked().iter().all(|c| !c.starts_with("launchctl bootstrap")), "nor starts anything");

    assert_eq!(
        services.install(Service::Daemon, &config, &values, false),
        Installed::New(plist.clone(), bootstrap.clone())
    );
    let text = std::fs::read_to_string(&plist).unwrap();
    assert!(text.contains("<string>/bin/ants</string>") && text.contains("<string>/bin:/usr/bin</string>"), "{text}");
    assert!(text.contains(&format!("<string>{}</string>", home.join("a &amp; b/config.toml").display())), "{text}");
    assert!(["@ANTS@", "@CONFIG@", "@PATH@", "@LOGS@"].iter().all(|p| !text.contains(p)), "filled in: {text}");
    assert!(
        std::fs::read_to_string(&logrotate).unwrap().contains(&home.join("Library/Logs/ants").display().to_string())
    );
    assert!(log.locked().contains(&bootstrap));
    assert!(log.locked().contains(&format!("launchctl bootstrap gui/501 {}", logrotate.display())));
    assert_eq!(services.state(Service::Daemon, &config), State::Stopped(bootstrap), "found as installed");

    let (mut services, log) = launchd("\tstate = not running\n");
    assert_eq!(
        services.install(Service::Daemon, &config, &values, false),
        Installed::Started("launchctl kickstart gui/501/ants.daemon".to_owned())
    );
    assert!(!log.locked().iter().any(|c| c.starts_with("launchctl bootstrap")), "logrotate kept");
    let (mut services, _) = launchd("\tpid = 7\n");
    assert_eq!(services.install(Service::Daemon, &config, &values, false), Installed::Running);
    assert_eq!(services.install(Service::Daemon, &home.join("other.toml"), &values, false), Installed::Other(plist));

    let (mut services, log) = fake(Manager::Systemd, &home, |command| match command {
        c if c.starts_with("systemctl --user is-active") => failed(""),
        _ => ok(""),
    });
    let conf = home.join("100%/nats.conf");
    let unit = home.join(".config/systemd/user/ants-nats.service");
    let start = "systemctl --user daemon-reload && systemctl --user enable --now ants-nats.service".to_owned();
    assert_eq!(services.install(Service::Nats, &conf, &values, false), Installed::New(unit.clone(), start));
    let text = std::fs::read_to_string(&unit).unwrap();
    assert!(
        text.contains(&format!("ExecStart=\"/bin/nats-server\" -c \"{}\"", home.join("100%%/nats.conf").display()))
    );
    assert_eq!(*log.locked(), ["systemctl --user daemon-reload", "systemctl --user enable --now ants-nats.service"]);
    assert_eq!(services.state(Service::Nats, &conf), State::Stopped("systemctl --user start ants-nats".to_owned()));
    std::fs::remove_dir_all(&home).unwrap();
}

#[cfg(unix)]
#[test]
fn install_leaves_a_v017_unit_untouched_whether_running_or_stopped() {
    for manager in [Manager::Launchd, Manager::Systemd] {
        let home = ants_test_support::scratch_dir("service-old-program").canonicalize().unwrap();
        let config = home.join("config.toml");
        let old = home.join("ants");
        let node = home.join("ants-node");
        let service = home.join("ants-server");
        let values = Values {
            ants: node.clone(),
            nats_server: "/bin/nats-server".into(),
            path: "/bin".into(),
            keeper_config: None,
        };
        let (mut services, _) = fake(manager, &home, |_| ok("501\n"));
        let old_values = Values { ants: old.clone(), ..values };
        let units = match manager {
            Manager::Launchd => home.join("Library/LaunchAgents"),
            Manager::Systemd => home.join(".config/systemd/user"),
        };
        let unit = match manager {
            Manager::Launchd => units.join("ants.daemon.plist"),
            Manager::Systemd => units.join("ants-daemon.service"),
        };
        assert!(matches!(services.install(Service::Daemon, &config, &old_values, false), Installed::New(..)));
        let original = std::fs::read_to_string(&unit).unwrap();
        let values = Values {
            ants: node.clone(),
            nats_server: "/bin/nats-server".into(),
            path: "/bin".into(),
            keeper_config: None,
        };
        for running in [false, true] {
            let (mut services, log) = fake(manager, &home, move |command| match command {
                "id -u" => ok("501\n"),
                c if c.starts_with("launchctl print") || c.starts_with("systemctl --user is-active") => {
                    if running {
                        ok("\tpid = 7\n")
                    } else {
                        failed("not running")
                    }
                }
                _ => ok(""),
            });
            assert_eq!(
                services.install(Service::Daemon, &config, &values, false),
                Installed::Different { unit: unit.clone(), program: Some(old.clone()), expected: node.clone() }
            );
            assert_eq!(
                services.install(Service::Daemon, &config, &values, true),
                Installed::Different { unit: unit.clone(), program: Some(old.clone()), expected: node.clone() }
            );
            assert!(log.locked().iter().all(|c| c == "id -u"), "{:?}", log.locked());
            assert_eq!(std::fs::read_to_string(&unit).unwrap(), original);
        }
        assert!(same_program(&node, &node));
        let alias = home.join("alias");
        std::fs::write(&node, "").unwrap();
        std::os::unix::fs::symlink(&node, &alias).unwrap();
        assert!(same_program(&alias, &node));
        assert!(!same_program(&old, &node));
        let (mut services, _) = fake(manager, &home, |_| ok("501\n"));
        let values = Values {
            ants: service.clone(),
            nats_server: "/bin/nats-server".into(),
            path: "/bin".into(),
            keeper_config: None,
        };
        assert!(matches!(services.install(Service::Server, &config, &values, false), Installed::New(..)));
        assert_eq!(services.unit(Service::Server).unwrap().args[0], service.to_str().unwrap());
        let (mut services, _) = fake(manager, &home, |_| ok("501\n"));
        let nats_conf = home.join("nats.conf");
        let old_nats = home.join("old-nats-server");
        let new_nats = home.join("nats-server");
        let old_values = Values { nats_server: old_nats.clone(), ..values };
        assert!(matches!(services.install(Service::Nats, &nats_conf, &old_values, false), Installed::New(..)));
        let values = Values { ants: service, nats_server: new_nats.clone(), path: "/bin".into(), keeper_config: None };
        assert!(matches!(
            services.install(Service::Nats, &nats_conf, &values, false),
            Installed::Different { program: Some(program), expected, .. }
                if program == old_nats && expected == new_nats
        ));
        std::fs::remove_dir_all(&home).unwrap();
    }
}

#[test]
fn a_colonys_daemon_and_nats_server_are_units_of_their_own_beside_the_machines() {
    let home = ants_test_support::scratch_dir("service-colony").canonicalize().unwrap();
    let work = home.join(".ants/colonies/work/config.toml");
    let values = Values {
        ants: "/bin/ants".into(),
        nats_server: "/bin/nats-server".into(),
        path: "/bin:/usr/bin".into(),
        keeper_config: None,
    };
    let launchd = |colony: Option<&str>| {
        let (services, log) = fake(Manager::Launchd, &home, |command| match command {
            "id -u" => ok("501\n"),
            c if c.starts_with("launchctl print") => failed("Could not find service"),
            _ => ok(""),
        });
        (services.colony(colony), log)
    };
    let (mut services, log) = launchd(Some("work"));
    let plist = home.join("Library/LaunchAgents/ants.daemon.work.plist");
    let bootstrap = format!("launchctl bootstrap gui/501 {}", plist.display());
    assert_eq!(
        services.install(Service::Daemon, &work, &values, false),
        Installed::New(plist.clone(), bootstrap.clone())
    );
    let text = std::fs::read_to_string(&plist).unwrap();
    assert!(text.contains("<string>ants.daemon.work</string>"), "its own label: {text}");
    assert!(!text.contains("<string>ants.daemon</string>"), "{text}");
    let logs = home.join("Library/Logs/ants/work");
    assert!(text.contains(&format!("<string>{}/daemon.log</string>", logs.display())), "its own logs: {text}");
    assert!(logs.is_dir(), "created");
    assert!(log.locked().contains(&bootstrap));
    assert!(!home.join("Library/LaunchAgents/ants.daemon.plist").exists(), "the machine's own is untouched");
    assert_eq!(services.state(Service::Daemon, &work), State::Stopped(bootstrap));
    assert_eq!(
        services.by_hand(Service::Daemon, Action::Reload).unwrap(),
        "launchctl kill SIGHUP gui/$(id -u)/ants.daemon.work"
    );
    assert_eq!(
        services.removal(Service::Nats).unwrap(),
        format!(
            "(launchctl bootout gui/$(id -u)/ants.nats.work || test $? -eq 3) && rm {}",
            home.join("Library/LaunchAgents/ants.nats.work.plist").display()
        )
    );
    assert_eq!(
        services.by_hand(Service::Webhook, Action::Restart).unwrap(),
        "launchctl kickstart -k gui/$(id -u)/ants.webhook",
        "the services of the machine have no colony"
    );
    let (mut machine, _) = launchd(None);
    assert_eq!(machine.state(Service::Daemon, &work), State::NotInstalled, "the colony's unit is not the machine's");

    let (services, log) = fake(Manager::Systemd, &home, |command| match command {
        c if c.starts_with("systemctl --user is-active") => failed(""),
        _ => ok(""),
    });
    let mut services = services.colony(Some("work"));
    let unit = home.join(".config/systemd/user/ants-daemon@work.service");
    let start = "systemctl --user daemon-reload && systemctl --user enable --now ants-daemon@work.service".to_owned();
    assert_eq!(services.install(Service::Daemon, &work, &values, false), Installed::New(unit.clone(), start));
    let text = std::fs::read_to_string(&unit).unwrap();
    assert!(text.contains("Wants=ants-nats@work.service") && text.contains("After=ants-nats@work.service"), "{text}");
    assert!(text.contains(&format!("daemon --config \"{}\"", work.display())), "{text}");
    assert_eq!(
        *log.locked(),
        ["systemctl --user daemon-reload", "systemctl --user enable --now ants-daemon@work.service"]
    );
    assert_eq!(
        services.state(Service::Daemon, &work),
        State::Stopped("systemctl --user start ants-daemon@work".to_owned())
    );
    assert_eq!(
        manual_for(Service::Daemon, Action::Reload, Some("work")),
        "macOS: launchctl kill SIGHUP gui/$(id -u)/ants.daemon.work, Linux: systemctl --user reload ants-daemon@work"
    );
    std::fs::remove_dir_all(&home).unwrap();
}

/// `scripts/install-units.sh --colony` writes the units of a colony's daemon, nats-server and signer under names of their
/// own and leaves the machine's other services as they are, as [`Services::install`] does for the daemon and nats-server.
#[cfg(unix)]
#[test]
fn install_units_names_a_colonys_units_after_it() {
    let dir = ants_test_support::scratch_dir("service-units").canonicalize().unwrap();
    let units = dir.join("units");
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/install-units.sh");
    let run_in = |locale: &str, args: &[&str]| {
        let out = std::process::Command::new("sh")
            .env("LC_ALL", locale)
            .arg(script)
            .args([
                "--out",
                units.to_str().unwrap(),
                "--ants",
                "/bin/sh",
                "--ants-server",
                "/bin/sh",
                "--nats-server",
                "/bin/sh",
            ])
            .args(["--config", "/c/work/config.toml", "--nats-conf", "/c/work/leaf.conf"])
            .args(args)
            .output()
            .unwrap();
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let run = |args: &[&str]| run_in("C", args);
    let launchd = std::env::consts::OS == "macos";
    let written = |ok: (bool, String, String)| {
        assert!(ok.0, "{}", ok.2);
        let mut names: Vec<String> =
            ok.1.lines().map(|line| Path::new(line).file_name().unwrap().to_string_lossy().into_owned()).collect();
        names.sort();
        names
    };
    let read = |name: &str| std::fs::read_to_string(units.join(name)).unwrap();

    let names = written(run(&["--colony", "work", "--signer"]));
    if launchd {
        assert_eq!(
            names,
            ["ants.daemon.work.plist", "ants.logrotate.plist", "ants.nats.work.plist", "ants.signer.work.plist"]
        );
        let daemon = read("ants.daemon.work.plist");
        assert!(
            daemon.contains("<string>ants.daemon.work</string>") && !daemon.contains("<string>ants.daemon</string>")
        );
        assert!(daemon.contains("Library/Logs/ants/work/daemon.log"), "{daemon}");
        assert!(read("ants.nats.work.plist").contains("<string>ants.nats.work</string>"));
        let signer = read("ants.signer.work.plist");
        assert!(signer.contains("<string>ants.signer.work</string>"), "{signer}");
        assert!(
            signer.contains("<string>--colony</string>\n\t\t<string>work</string>"),
            "acts in its colony: {signer}"
        );
        let rotate = read("ants.logrotate.plist");
        assert!(rotate.contains("Library/Logs/ants</string>") && !rotate.contains("ants/work"), "{rotate}");
    } else if std::env::consts::OS == "linux" {
        assert_eq!(names, ["ants-daemon@work.service", "ants-nats@work.service", "ants-signer@work.service"]);
        let daemon = read("ants-daemon@work.service");
        assert!(daemon.contains("Wants=ants-nats@work.service") && daemon.contains("After=ants-nats@work.service"));
        assert!(daemon.contains("daemon --config \"/c/work/config.toml\""), "{daemon}");
        let signer = read("ants-signer@work.service");
        assert!(signer.contains("After=ants-nats@work.service"), "{signer}");
        assert!(
            signer.contains("signer --colony \"work\" --config \"/c/work/config.toml\""),
            "acts in its colony: {signer}"
        );
    } else {
        return;
    }

    written(run(&["--signer"]));
    let machines_signer = read(if launchd { "ants.signer.plist" } else { "ants-signer.service" });
    assert!(!machines_signer.contains("--colony") && !machines_signer.contains("@COLONY@"), "{machines_signer}");
    let machine = written(run(&[]));
    assert!(machine.iter().all(|name| !name.contains("work") && !name.contains('@')), "the machine's own: {machine:?}");
    let locales: &[&str] = if launchd { &["C", "en_US.UTF-8"] } else { &["C"] };
    for &locale in locales {
        written(run_in(locale, &["--colony", "9-work_2"]));
        for name in ["Work", "wOrk", "é", "wü", "a/b", "-x"] {
            let (ok, _, err) = run_in(locale, &["--colony", name]);
            assert!(!ok && err.contains("--colony"), "{locale} {name}: {err}");
        }
    }
    let (ok, _, err) = run(&["--colony", "w", "--webhook"]);
    assert!(!ok && err.contains("--colony"), "--colony with --webhook: {err}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[cfg(unix)]
#[test]
fn install_units_uses_the_node_and_service_binaries_for_their_roles() {
    let dir = ants_test_support::scratch_dir("service-unit-roles").canonicalize().unwrap();
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/install-units.sh");
    let run = |args: &[&str]| {
        std::process::Command::new("sh")
            .arg(script)
            .args(["--out", dir.to_str().unwrap(), "--nats-server", "/bin/sh"])
            .args(args)
            .output()
            .unwrap()
    };
    let out = run(&[
        "--node",
        "/bin/sh",
        "--server",
        "/usr/bin/true",
        "--bridge",
        "https://hub.example/bridge",
        "--bridge-serve",
        "--channel-manager",
        "/channel.creds",
        "--signer",
        "--webhook",
        "--server-service",
    ]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let launchd = std::env::consts::OS == "macos";
    let filename = |name: &str| if launchd { format!("ants.{name}.plist") } else { format!("ants-{name}.service") };
    let program = |text: &str| {
        if launchd {
            text.lines()
                .skip_while(|line| !line.contains("<key>ProgramArguments</key>"))
                .find_map(|line| line.trim().strip_prefix("<string>")?.strip_suffix("</string>"))
                .unwrap()
                .to_owned()
        } else {
            text.lines().find_map(|line| line.strip_prefix("ExecStart=")).unwrap().split('"').nth(1).unwrap().to_owned()
        }
    };
    let daemon = std::fs::read_to_string(dir.join(filename("daemon"))).unwrap();
    assert_eq!(program(&daemon), "/bin/sh");
    for name in ["server", "signer", "channels", "webhook", "bridge", "bridge-serve"] {
        let text = std::fs::read_to_string(dir.join(filename(name))).unwrap();
        assert_eq!(program(&text), "/usr/bin/true");
    }
    let server = std::fs::read_to_string(dir.join(filename("server"))).unwrap();
    assert!(
        server.contains("serve") && server.contains(if launchd { "KeepAlive" } else { "RestartForceExitStatus=75" }),
        "{server}"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

#[cfg(unix)]
#[test]
fn install_units_renders_an_isolated_keeper_without_nats_or_a_daemon() {
    let home = ants_test_support::scratch_dir("service-isolated-keeper").canonicalize().unwrap();
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/install-units.sh");
    let creds = home.join("keeper.creds");
    std::fs::write(&creds, "").unwrap();
    let launchd = std::env::consts::OS == "macos";
    if !launchd && std::env::consts::OS != "linux" {
        return;
    }
    let run = |args: &[&str], render: bool| {
        let mut cmd = std::process::Command::new("sh");
        cmd.env("HOME", &home).env("PATH", "/usr/bin:/bin").arg(script);
        if render {
            cmd.args(["--out", home.join("units").to_str().unwrap()]);
        }
        cmd.args(["--ants-server", "/bin/sh"]).args(args).output().unwrap()
    };
    for args in [
        vec!["--keeper-only", creds.to_str().unwrap(), "--no-tasks"],
        vec!["--no-daemon", "--no-nats", "--keeper", creds.to_str().unwrap(), "--no-tasks"],
    ] {
        let out = run(&args, true);
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let names: Vec<_> = std::fs::read_dir(home.join("units"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        let mut expected = vec![if launchd { "ants.keeper.plist" } else { "ants-keeper.service" }.to_owned()];
        if launchd {
            expected.push("ants.logrotate.plist".to_owned());
        }
        expected.sort();
        let mut names = names;
        names.sort();
        assert_eq!(names, expected);
        let unit = std::fs::read_to_string(home.join("units").join(&expected[0])).unwrap();
        assert!(unit.contains("--no-tasks") && !unit.contains("@IF_"), "{unit}");
        assert!(!unit.contains("ants-nats") && !unit.contains("ants.nats"), "{unit}");
        if launchd {
            assert!(unit.contains(creds.to_str().unwrap()), "{unit}");
        } else {
            assert!(unit.contains(&format!("--creds \"{}\"", creds.display())), "{unit}");
        }
        std::fs::remove_dir_all(home.join("units")).unwrap();
    }
    let out = run(&["--keeper-only", home.join("missing.creds").to_str().unwrap()], false);
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("no keeper credentials"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = run(&["--no-nats", "--no-daemon"], true);
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--no-nats needs"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = run(&["--keeper-only", creds.to_str().unwrap(), "--no-tasks", "--nats-conf", "/no/leaf.conf"], true);
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--no-nats and --nats-conf"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn the_manual_commands_cover_both_managers() {
    assert_eq!(
        manual(Service::Nats, Action::Restart),
        "macOS: launchctl kickstart -k gui/$(id -u)/ants.nats, Linux: systemctl --user restart ants-nats"
    );
    assert_eq!(
        manual(Service::Daemon, Action::Reload),
        "macOS: launchctl kill SIGHUP gui/$(id -u)/ants.daemon, Linux: systemctl --user reload ants-daemon"
    );
}

/// The units of contrib/`dir` with `extension`, by file name.
fn contrib_units(dir: &str, extension: &str) -> Vec<(String, String)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../contrib").join(dir);
    let mut units: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == extension))
        .map(|path| (path.file_name().unwrap().to_string_lossy().into_owned(), std::fs::read_to_string(&path).unwrap()))
        .collect();
    units.sort();
    units
}

/// A stray SIGTERM, on which the services exit cleanly, must not leave one down: only a stop through the service
/// manager keeps it stopped.
#[test]
fn every_long_running_unit_starts_its_program_again_after_any_exit() {
    let plists = contrib_units("launchd", "plist");
    assert!(plists.iter().any(|(name, _)| name == "ants.nats.plist") && plists.len() > 5, "{plists:?}");
    for (name, plist) in &plists {
        let keep_alive = plist.split_once("<key>KeepAlive</key>").map(|(_, after)| after.trim_start());
        if *name == format!("{LOGROTATE}.plist") {
            assert_eq!(keep_alive, None, "{name} runs at load and hourly");
        } else {
            assert!(keep_alive.is_some_and(|v| v.starts_with("<true/>")), "{name}: KeepAlive true");
        }
    }
    let units = contrib_units("systemd", "service");
    assert!(units.iter().any(|(name, _)| name == "ants-nats.service") && units.len() > 5, "{units:?}");
    for (name, unit) in &units {
        let restart: Vec<_> = unit.lines().filter(|l| l.starts_with("Restart=")).collect();
        assert_eq!(restart, ["Restart=always"], "{name}");
    }
}

/// The keeper's unit runs `ants keeper` with its credentials, as install-units.sh --keeper writes it, and one of a
/// colony named also names the colony, under a label and unit of its own.
#[test]
fn the_keeper_runs_with_its_credentials_and_a_colony_s_names_the_colony() {
    let home = ants_test_support::scratch_dir("service-keeper").canonicalize().unwrap();
    let creds = home.join(".config/ants/auth/keeper.creds");
    let values = Values {
        ants: "/bin/ants".into(),
        nats_server: "/bin/nats-server".into(),
        path: "/bin:/usr/bin".into(),
        keeper_config: None,
    };
    let launchd = |colony: Option<&str>| {
        let (services, _) = fake(Manager::Launchd, &home, |command| match command {
            "id -u" => ok("501\n"),
            c if c.starts_with("launchctl print") => failed("Could not find service"),
            _ => ok(""),
        });
        services.colony(colony)
    };
    let plist = home.join("Library/LaunchAgents/ants.keeper.plist");
    assert!(
        matches!(launchd(None).install(Service::Keeper, &creds, &values, false), Installed::New(p, _) if p == plist)
    );
    let unit = launchd(None).unit(Service::Keeper).unwrap();
    assert_eq!(&unit.args[..4], ["/bin/ants", "keeper", "--creds", creds.to_str().unwrap()]);
    assert_eq!(unit.flag("--config"), Some(ants_daemon::config::default_path().unwrap().to_str().unwrap()));
    assert!(matches!(launchd(None).state(Service::Keeper, &creds), State::Stopped(_)), "found as installed");

    let plist = home.join("Library/LaunchAgents/ants.keeper.work.plist");
    let installed = launchd(Some("work")).install(Service::Keeper, &creds, &values, false);
    assert!(matches!(installed, Installed::New(p, _) if p == plist));
    let text = std::fs::read_to_string(&plist).unwrap();
    assert!(text.contains("<string>ants.keeper.work</string>") && !text.contains("@IF_"), "{text}");
    let unit = launchd(Some("work")).unit(Service::Keeper).unwrap();
    assert_eq!(&unit.args[..6], ["/bin/ants", "keeper", "--colony", "work", "--creds", creds.to_str().unwrap()]);
    assert!(unit.flag("--config").is_some());

    for colony in [None, Some("work")] {
        let (services, _) = fake(Manager::Systemd, &home, |command| match command {
            c if c.starts_with("systemctl --user is-active") => failed(""),
            _ => ok(""),
        });
        let mut services = services.colony(colony);
        assert!(matches!(services.install(Service::Keeper, &creds, &values, false), Installed::New(..)));
        let name = colony.map_or_else(|| "ants-keeper".to_owned(), |c| format!("ants-keeper@{c}"));
        let text = std::fs::read_to_string(home.join(format!(".config/systemd/user/{name}.service"))).unwrap();
        assert!(!text.contains("@IF_") && text.matches("ExecStart=").count() == 1, "{text}");
        let colony_arg = colony.map_or_default(|c| format!(" --colony \"{c}\""));
        assert!(text.contains(&format!("keeper{colony_arg} --creds \"{}\"", creds.display())), "{text}");
        let nats = colony.map_or_else(|| "ants-nats".to_owned(), |c| format!("ants-nats@{c}"));
        assert!(text.contains(&format!("After={nats}.service")), "{text}");
    }
    assert_eq!(
        manual_for(Service::Keeper, Action::Restart, Some("work")),
        "macOS: launchctl kickstart -k gui/$(id -u)/ants.keeper.work, Linux: systemctl --user restart ants-keeper@work"
    );
    std::fs::remove_dir_all(&home).unwrap();
}
