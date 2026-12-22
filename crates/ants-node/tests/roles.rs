//! The node exposes worker commands and retains the daemon's lean parser and operator flags.

use std::process::Command;

#[test]
fn node_help_and_daemon_keep_operator_flags() {
    let run = |args: &[&str]| Command::new(env!("CARGO_BIN_EXE_ants-node")).args(args).output().unwrap();
    let help = run(&["--help"]);
    assert!(help.status.success());
    let help = String::from_utf8(help.stdout).unwrap();
    assert!(help.contains("daemon") && help.contains("leaf") && help.contains("harness"), "{help}");
    assert!(!help.contains("  signer ") && !help.contains("  webhook "), "{help}");
    let version = run(&["--version"]);
    assert!(String::from_utf8(version.stdout).unwrap().starts_with("ants-node "));
    let daemon = run(&["--nats", "nats://127.0.0.1:4222", "daemon", "--help"]);
    assert!(daemon.status.success());
    let daemon = String::from_utf8(daemon.stdout).unwrap();
    assert!(daemon.contains("--config") && daemon.contains("--upgrade-check"), "{daemon}");
    let host = run(&["host", "operator", "init-offline"]);
    assert!(!host.status.success());
    assert!(String::from_utf8(host.stderr).unwrap().contains("unrecognized subcommand"));
}

#[test]
fn the_node_refuses_service_commands_but_keeps_legacy_user_aliases() {
    let run = |args: &[&str]| Command::new(env!("CARGO_BIN_EXE_ants-node")).args(args).output().unwrap();
    for command in ["signer", "init", "auth", "enroll", "bridge", "webhook", "serve", "keeper", "db"] {
        let output = run(&["--nats", "nats://127.0.0.1:4222", command, "--help"]);
        assert!(!output.status.success(), "{command}");
        assert!(String::from_utf8(output.stderr).unwrap().contains("use ants-server"), "{command}");
    }
    let channel = run(&["channel", "serve", "--help"]);
    assert!(!channel.status.success());
    assert!(String::from_utf8(channel.stderr).unwrap().contains("use ants-server"));
    for command in ["ask", "channel", "trail"] {
        let output = run(&[command, "--help"]);
        assert!(output.status.success(), "{command}: {output:?}");
    }
}

#[test]
fn the_node_refuses_channel_serve_after_nested_global_options() {
    let run = |args: &[&str]| Command::new(env!("CARGO_BIN_EXE_ants-node")).args(args).output().unwrap();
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
        assert!(!output.status.success(), "{args:?}: {output:?}");
        assert!(String::from_utf8(output.stderr).unwrap().contains("use ants-server"), "{args:?}");
    }
    let output = run(&["channel", "--nats", "nats://localhost:4222", "list", "--help"]);
    assert!(output.status.success(), "{output:?}");
}
