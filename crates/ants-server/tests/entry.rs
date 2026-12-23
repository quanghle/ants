//! The service binary's public entry points.

use std::process::Command;

#[cfg(unix)]
fn exit(child: &mut std::process::Child, timeout: std::time::Duration) -> Option<std::process::ExitStatus> {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return Some(status);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    None
}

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

#[test]
fn service_serve_exposes_an_upgrade_check() {
    let output = Command::new(env!("CARGO_BIN_EXE_ants-server")).args(["serve", "--help"]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("--upgrade-check") && help.contains("ANTS_UPGRADE_CHECK"), "{help}");
}

#[cfg(unix)]
#[test]
fn service_restarts_on_exit_75_after_executable_replacement() {
    use std::net::{TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    let dir = ants_test_support::scratch_dir("server-upgrade");
    let binary = dir.join("ants-server");
    std::fs::copy(env!("CARGO_BIN_EXE_ants-server"), &binary).unwrap();
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let config = dir.join("config.toml");
    let colony = nkeys::KeyPair::new_account().public_key();
    std::fs::write(
        &config,
        format!(
            "[server]\nlisten = '127.0.0.1:{port}'\ncolony = '{colony}'\nstate_dir = {:?}\n",
            dir.join("state").to_str().unwrap()
        ),
    )
    .unwrap();
    let mut child =
        Command::new(&binary).args(["serve", "--config"]).arg(&config).args(["--upgrade-check", "1s"]).spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(("127.0.0.1", port)).is_err() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let ready = TcpStream::connect(("127.0.0.1", port)).is_ok();
    if ready {
        let staged = dir.join("new");
        std::fs::copy(env!("CARGO_BIN_EXE_ants-server"), &staged).unwrap();
        std::fs::rename(staged, &binary).unwrap();
    }
    let status = exit(&mut child, Duration::from_secs(10));
    if status.is_none() {
        child.kill().unwrap();
    }
    child.wait().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert!(ready, "service did not listen");
    assert_eq!(status.unwrap().code(), Some(75));
}

#[cfg(unix)]
#[test]
fn review_a_connection_accepted_before_drain_is_closed_without_waiting_for_the_bound() {
    use std::io::Read as _;
    use std::net::{TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    let dir = ants_test_support::scratch_dir("server-drain-connection");
    let binary = dir.join("ants-server");
    std::fs::copy(env!("CARGO_BIN_EXE_ants-server"), &binary).unwrap();
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let config = dir.join("config.toml");
    let colony = nkeys::KeyPair::new_account().public_key();
    std::fs::write(
        &config,
        format!(
            "[server]\nlisten = '127.0.0.1:{port}'\ncolony = '{colony}'\nstate_dir = {:?}\n",
            dir.join("state").to_str().unwrap()
        ),
    )
    .unwrap();
    let mut child =
        Command::new(&binary).args(["serve", "--config"]).arg(&config).args(["--upgrade-check", "1s"]).spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        assert!(child.try_wait().unwrap().is_none(), "service exited before readiness");
        assert!(Instant::now() < deadline, "service did not listen");
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut idle = TcpStream::connect(("127.0.0.1", port)).unwrap();
    idle.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    let staged = dir.join("new");
    std::fs::copy(env!("CARGO_BIN_EXE_ants-server"), &staged).unwrap();
    std::fs::rename(staged, &binary).unwrap();
    let status = exit(&mut child, Duration::from_secs(8));
    if status.is_none() {
        child.kill().unwrap();
    }
    child.wait().unwrap();
    let mut byte = [0];
    let closed = idle.read(&mut byte).is_ok_and(|n| n == 0);
    std::fs::remove_dir_all(dir).unwrap();
    assert!(closed, "idle HTTP connection was not closed by graceful drain");
    assert_eq!(status.unwrap().code(), Some(75));
}
