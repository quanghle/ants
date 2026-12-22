//! The service binary's public entry points.

use std::process::Command;

#[test]
fn version_flags_report_the_service_package_version() {
    for flag in ["--version", "-V"] {
        let output = Command::new(env!("CARGO_BIN_EXE_ants-server")).arg(flag).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(String::from_utf8(output.stdout).unwrap(), format!("ants-server {}\n", env!("CARGO_PKG_VERSION")));
    }
}

#[test]
fn help_lists_the_operator_roles_without_a_connection() {
    for flag in ["--help", "-h"] {
        let output = Command::new(env!("CARGO_BIN_EXE_ants-server")).arg(flag).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        let help = String::from_utf8(output.stdout).unwrap();
        assert!(help.contains("service and operator roles") && help.contains("serve") && help.contains("signer"));
    }
}
