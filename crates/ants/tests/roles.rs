//! The independently installed CLI keeps its own help, version and configuration flags.

use std::process::Command;

#[test]
fn cli_help_and_version_name_the_cli_without_operator_flags() {
    let output = Command::new(env!("CARGO_BIN_EXE_ants")).arg("--help").output().unwrap();
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("--server") && help.contains("--creds") && help.contains("--colony"), "{help}");
    assert!(!help.contains("--nats") && !help.contains("--js-domain"), "{help}");
    let output = Command::new(env!("CARGO_BIN_EXE_ants")).arg("--version").output().unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8(output.stdout).unwrap().starts_with("ants "));
}
