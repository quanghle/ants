//! The service exposes hub commands without exposing the worker daemon.

use std::process::Command;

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
    let daemon = run(&["daemon", "--help"]);
    assert!(!daemon.status.success());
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
