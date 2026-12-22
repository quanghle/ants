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
