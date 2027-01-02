//! The service exposes hub commands without exposing the worker daemon.

use std::process::Command;

#[cfg(unix)]
mod keeper_bus {
    use std::io::ErrorKind;
    use std::net::TcpListener;
    use std::path::Path;
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};

    pub struct Running(Child);
    impl Drop for Running {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    pub fn listener() -> TcpListener {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    }
    pub fn url(listener: &TcpListener) -> String {
        format!("nats://{}", listener.local_addr().unwrap())
    }
    pub fn reached(listener: &TcpListener) -> bool {
        match listener.accept() {
            Ok(_) => true,
            Err(error) if error.kind() == ErrorKind::WouldBlock => false,
            Err(error) => panic!("accept: {error}"),
        }
    }
    pub fn wait(child: &mut Running, listener: &TcpListener) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            assert!(child.0.try_wait().unwrap().is_none(), "keeper stopped before reaching the bus");
            if reached(listener) {
                return;
            }
            assert!(Instant::now() < deadline, "keeper did not reach {}", url(listener));
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    pub fn start(home: &Path, args: &[&str], env: &[(&str, &str)]) -> Running {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ants-server"));
        command
            .args(args)
            .env("HOME", home)
            .env_remove("ANTS_CONFIG")
            .env_remove("ANTS_NATS_URL")
            .env_remove("ANTS_JS_DOMAIN")
            .env_remove("ANTS_CREDS")
            .env_remove("ANTS_COLONY")
            .stderr(Stdio::null());
        for (key, value) in env {
            command.env(key, value);
        }
        Running(command.spawn().unwrap())
    }
}

#[test]
fn service_help_and_operator_flags_keep_their_names() {
    let run = |args: &[&str]| Command::new(env!("CARGO_BIN_EXE_ants-server")).args(args).output().unwrap();
    let help = run(&["--help"]);
    assert!(help.status.success());
    let help = String::from_utf8(help.stdout).unwrap();
    assert!(help.contains("signer") && help.contains("serve") && help.contains("--nats"), "{help}");
    assert!(!help.contains("  daemon ") && !help.contains("  harness "), "{help}");
    let help = run(&["--nats", "nats://127.0.0.1:4222", "--help"]);
    assert!(help.status.success());
    assert!(String::from_utf8(help.stdout).unwrap().contains("host"));
    let version = run(&["--version"]);
    assert!(String::from_utf8(version.stdout).unwrap().starts_with("ants-server "));
    let signer = run(&["signer", "--help"]);
    assert!(signer.status.success());
    assert!(String::from_utf8(signer.stdout).unwrap().contains("--config"));
    let keeper = run(&["keeper", "--help"]);
    assert!(keeper.status.success());
    let keeper = String::from_utf8(keeper.stdout).unwrap();
    assert!(keeper.contains("--colony") && keeper.contains("ANTS_COLONY") && keeper.contains("profile"), "{keeper}");
    let auth = run(&["auth", "revoke", "--help"]);
    assert!(auth.status.success(), "{auth:?}");
    let auth = String::from_utf8(auth.stdout).unwrap();
    assert!(auth.contains("--key") && auth.contains("--earlier"), "{auth}");
    let daemon = run(&["daemon", "--help"]);
    assert!(!daemon.status.success());
}

#[cfg(unix)]
#[test]
fn service_setup_and_doctor_use_a_sibling_node_worker_when_ants_are_configured() {
    use std::path::Path;

    let dir = ants_test_support::scratch_dir("service-node-worker").canonicalize().unwrap();
    let home = dir.join("home");
    let binaries = dir.join("binaries");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&binaries).unwrap();
    let service = binaries.join("ants-server");
    let actual = Path::new(env!("CARGO_BIN_EXE_ants-server"));
    std::fs::hard_link(actual, &service).or_else(|_| std::fs::copy(actual, &service).map(|_| ())).unwrap();
    let config = dir.join("config.toml");
    std::fs::write(&config, "harness = 'copilot'\n[[ant]]\nname = 'dev-a'\nworkdir = '.'\n").unwrap();
    let run = |command: &str| {
        let mut cmd = Command::new(&service);
        cmd.args(["--nats", "nats://127.0.0.1:1", command, "--config"]);
        cmd.arg(&config);
        if command == "setup" {
            cmd.args(["--no-services", "--no-harness", "--no-completions", "--human", "alice"]);
        } else {
            cmd.args(["--no-harness", "--json"]);
        }
        cmd.env("HOME", &home).env("PATH", &binaries).env_remove("ANTS_COLONY").env_remove("ANTS_CONFIG");
        cmd.output().unwrap()
    };
    let checks = |out: &std::process::Output| {
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .collect::<Vec<_>>()
    };
    for command in ["setup", "doctor"] {
        let out = run(command);
        assert!(!out.status.success(), "{command}: {out:?}");
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(text.contains("install ants-node"), "{command}: {out:?}");
        assert!(!text.contains("not an ants-server command"), "{command}: {out:?}");
    }
    let node = binaries.join("ants-node");
    let real_node = actual.ancestors().skip(1).map(|dir| dir.join("ants-node")).find(|node| node.is_file());
    if let Some(real_node) = real_node {
        std::os::unix::fs::symlink(real_node, &node).unwrap();
    } else {
        ants_test_support::executable(
            &node,
            "#!/bin/sh\n[ \"$#\" = 1 ] && [ \"$1\" = subprocess ] || exit 42\nread -r request || exit 43\nprintf '%s\\n' '{\"refused\":{\"error\":\"probe\"}}'\n",
        );
    }
    let doctor = run("doctor");
    let found = checks(&doctor);
    let worker = found.iter().find(|check| check["check"] == "trail worker").unwrap();
    assert_eq!(worker["status"], "ok", "{worker}");
    assert!(worker["detail"].as_str().unwrap().contains(node.to_str().unwrap()), "{worker}");
    assert!(!found.iter().any(|check| ["ants", "daemon service", "harness"].iter().any(|n| check["check"] == *n)));
    let setup = run("setup");
    let text = String::from_utf8_lossy(&setup.stdout);
    assert!(setup.status.success(), "{setup:?}");
    assert!(text.contains(&format!("ok    trail worker: `{} subprocess`", node.display())), "{setup:?}");
    assert!(!text.contains("not an ants-server command"), "{setup:?}");
    std::fs::write(&config, "messenger = false\n").unwrap();
    let doctor = run("doctor");
    assert!(checks(&doctor).iter().all(|check| check["check"] != "trail worker"), "{doctor:?}");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn channel_serve_accepts_nested_global_options() {
    let run = |args: &[&str]| Command::new(env!("CARGO_BIN_EXE_ants-server")).args(args).output().unwrap();
    let options: &[&[&str]] = &[
        &["--nats", "nats://localhost:4222"],
        &["--nats=nats://localhost:4222"],
        &["--colony=foo"],
        &["--colony", "foo"],
        &["--creds", "missing.creds", "--js-domain=hub"],
    ];
    for options in options {
        let mut args = vec!["channel"];
        args.extend_from_slice(options);
        args.extend(["serve", "--help"]);
        let output = run(&args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        let help = String::from_utf8(output.stdout).unwrap();
        assert!(help.contains("--upgrade-check"), "{help}");
    }
    let output = run(&["channel", "--nats", "nats://localhost:4222", "list", "--help"]);
    assert!(!output.status.success(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stderr).contains("only channel serve"), "{output:?}");
}

#[cfg(unix)]
#[test]
fn keeper_reaches_the_bus_named_by_its_config_unless_a_flag_or_environment_sets_it() {
    use keeper_bus::{listener, reached, start, url, wait};

    let dir = ants_test_support::scratch_dir("keeper-config-bus");
    let home = dir.join("home");
    std::fs::create_dir_all(home.join(".ants")).unwrap();
    let default = listener();
    let explicit = listener();
    let config = dir.join("keeper.toml");
    std::fs::write(home.join(".ants/config.toml"), format!("nats = '{}'\n", url(&default))).unwrap();
    std::fs::write(&config, format!("nats = '{}'\n", url(&explicit))).unwrap();
    let mut child = start(&home, &["keeper", "--config", config.to_str().unwrap()], &[]);
    wait(&mut child, &explicit);
    assert!(!reached(&default), "the keeper must not try the default config's bus");
    drop(child);

    let mut child = start(&home, &["--nats", &url(&default), "keeper", "--config", config.to_str().unwrap()], &[]);
    wait(&mut child, &default);
    assert!(!reached(&explicit), "the flag must override the keeper config");
    drop(child);

    let mut child =
        start(&home, &["keeper", "--config", config.to_str().unwrap()], &[("ANTS_NATS_URL", &url(&default))]);
    wait(&mut child, &default);
    assert!(!reached(&explicit), "the environment must override the keeper config");
    drop(child);
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn keeper_reaches_its_named_colony_profile_bus_even_when_its_config_is_missing_or_names_another_bus() {
    use keeper_bus::{listener, reached, start, url, wait};

    let dir = ants_test_support::scratch_dir("keeper-colony-config-bus");
    let home = dir.join("home");
    std::fs::create_dir_all(home.join(".ants")).unwrap();
    let default = listener();
    let work = listener();
    let wrong = listener();
    let config = dir.join("keeper.toml");
    let auth = dir.join("auth");
    let creds = home.join(".ants/keeper.creds");
    ants_operator::auth::init(&auth).unwrap();
    ants_operator::auth::issue_keeper(&auth, None, &creds).unwrap();
    std::fs::write(
        home.join(".ants/config.toml"),
        format!(
            "nats = '{}'\n[colonies.work]\nnats = '{}'\ncreds = 'keeper.creds'\njs_domain = 'work'\n",
            url(&default),
            url(&work)
        ),
    )
    .unwrap();
    let args = ["keeper", "--colony", "work", "--creds", creds.to_str().unwrap(), "--config", config.to_str().unwrap()];
    for text in [Some(format!("nats = '{}'\n", url(&wrong))), Some(String::new()), None] {
        if let Some(text) = text {
            std::fs::write(&config, text).unwrap();
        } else {
            std::fs::remove_file(&config).unwrap();
        }
        let mut child = start(&home, &args, &[]);
        wait(&mut child, &work);
        assert!(!reached(&default), "a named colony must not try the machine's bus");
        assert!(!reached(&wrong), "a named colony must not try the work config's bus");
        drop(child);
    }

    let mut child = start(&home, &["keeper", "--config", config.to_str().unwrap()], &[("ANTS_COLONY", "work")]);
    wait(&mut child, &work);
    assert!(!reached(&default));
    drop(child);

    let mut child = start(
        &home,
        &["--nats", &url(&wrong), "keeper", "--colony", "work", "--config", config.to_str().unwrap()],
        &[],
    );
    wait(&mut child, &wrong);
    assert!(!reached(&work), "the flag must override the named colony profile");
    drop(child);

    let mut child = start(&home, &args, &[("ANTS_NATS_URL", &url(&wrong))]);
    wait(&mut child, &wrong);
    assert!(!reached(&work), "the environment must override the named colony profile");
    drop(child);
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn service_setup_routes_registration_to_the_independent_cli() {
    let dir = ants_test_support::scratch_dir("service-completions");
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let service = dir.join("ants-server");
    std::fs::hard_link(env!("CARGO_BIN_EXE_ants-server"), &service).unwrap();
    let calls = dir.join("calls");
    ants_test_support::executable(
        &bin.join("ants"),
        "#!/bin/sh\nif [ \"$1\" = '--help' ]; then printf '%s\\n' '--server'; exit 0; fi\nprintf '%s\\n' \"$@\" >> \"$CALLS\"\nprintf 'mock independent registration\\n'\n",
    );
    let setup = |dry_run, no_completions| {
        let mut command = Command::new(&service);
        command
            .args([
                "--nats",
                "nats://127.0.0.1:1",
                "setup",
                "--harness",
                "codex",
                "--human",
                "test",
                "--no-services",
                "--no-harness",
            ])
            .arg("--config")
            .arg(dir.join("config.toml"))
            .env("HOME", &dir)
            .env("PATH", &bin)
            .env("CALLS", &calls)
            .env("SHELL", "/bin/bash");
        if dry_run {
            command.arg("--dry-run");
        }
        if no_completions {
            command.arg("--no-completions");
        }
        command.output().unwrap()
    };
    let preview = setup(true, false);
    assert!(preview.status.success(), "{}", String::from_utf8_lossy(&preview.stderr));
    let stdout = String::from_utf8_lossy(&preview.stdout);
    assert!(stdout.contains("would  completions:") && stdout.contains("completions --install bash"), "{stdout}");
    assert!(!calls.exists());
    let out = setup(false, false);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("done   completions: mock independent registration"), "{stdout}");
    assert_eq!(std::fs::read_to_string(&calls).unwrap(), "completions\n--install\nbash\n");
    let skipped = setup(true, true);
    assert!(skipped.status.success(), "{}", String::from_utf8_lossy(&skipped.stderr));
    assert!(String::from_utf8_lossy(&skipped.stdout).contains("skip   completions: --no-completions"));
    assert_eq!(std::fs::read_to_string(&calls).unwrap(), "completions\n--install\nbash\n");
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(all(unix, feature = "host"))]
#[test]
fn hosted_signer_and_operator_are_service_commands() {
    let run = |args: &[&str]| Command::new(env!("CARGO_BIN_EXE_ants-server")).args(args).output().unwrap();
    let host = run(&["--colony", "missing", "host", "signer", "--help"]);
    assert!(host.status.success(), "{}", String::from_utf8_lossy(&host.stderr));
    let help = String::from_utf8(host.stdout).unwrap();
    assert!(help.contains("--config") && help.contains("rotate-kek"), "{help}");
    let host = run(&["host", "operator", "--help"]);
    assert!(host.status.success(), "{}", String::from_utf8_lossy(&host.stderr));
    assert!(String::from_utf8(host.stdout).unwrap().contains("init-offline"));
}
