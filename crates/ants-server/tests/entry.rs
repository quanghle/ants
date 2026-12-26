//! The service binary's public entry points.

use std::process::Command;

#[cfg(unix)]
use std::io::Read as _;

#[cfg(unix)]
struct Server(std::process::Child);

#[cfg(unix)]
impl Drop for Server {
    fn drop(&mut self) {
        if self.0.try_wait().is_ok_and(|status| status.is_none()) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[cfg(unix)]
fn diagnostics(child: &mut Server) -> String {
    let mut log = String::new();
    if let Some(stderr) = child.0.stderr.as_mut() {
        stderr.read_to_string(&mut log).unwrap();
    }
    log
}

#[cfg(unix)]
fn ready(child: &mut Server, port: u16) {
    use std::net::TcpStream;
    use std::time::{Duration, Instant};

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            panic!("service exited before readiness ({status}): {}", diagnostics(child));
        }
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return;
        }
        if Instant::now() >= deadline {
            child.0.kill().unwrap();
            let status = child.0.wait().unwrap();
            panic!("service did not listen on port {port} within 10s ({status}): {}", diagnostics(child));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(unix)]
fn exit(child: &mut Server, timeout: std::time::Duration) -> std::process::ExitStatus {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if let Some(status) = child.0.try_wait().unwrap() {
            return status;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    child.0.kill().unwrap();
    let status = child.0.wait().unwrap();
    panic!(
        "service did not exit 75 after executable replacement within {timeout:?} ({status}): {}",
        diagnostics(child)
    );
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
    use std::net::TcpListener;
    use std::process::Stdio;
    use std::time::Duration;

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
    let mut child = Server(
        Command::new(&binary)
            .args(["serve", "--config"])
            .arg(&config)
            .args(["--upgrade-check", "1s"])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    ready(&mut child, port);
    let staged = dir.join("new");
    std::fs::copy(env!("CARGO_BIN_EXE_ants-server"), &staged).unwrap();
    std::fs::rename(staged, &binary).unwrap();
    let status = exit(&mut child, Duration::from_secs(10));
    let log = diagnostics(&mut child);
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(status.code(), Some(75), "service exited unexpectedly after executable replacement ({status}): {log}");
}

#[cfg(unix)]
#[test]
fn review_a_connection_accepted_before_drain_is_closed_without_waiting_for_the_bound() {
    use std::io::{BufRead as _, BufReader, Write as _};
    use std::net::{TcpListener, TcpStream};
    use std::process::Stdio;
    use std::time::Duration;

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
    let mut child = Server(
        Command::new(&binary)
            .args(["serve", "--config"])
            .arg(&config)
            .args(["--upgrade-check", "1s"])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    ready(&mut child, port);
    let mut idle = TcpStream::connect(("127.0.0.1", port)).unwrap();
    idle.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    idle.write_all(b"OPTIONS /v1/version HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
    let mut response = BufReader::new(&mut idle);
    let mut line = String::new();
    response.read_line(&mut line).unwrap();
    assert_eq!(line, "HTTP/1.1 204 No Content\r\n");
    loop {
        line.clear();
        assert_ne!(response.read_line(&mut line).unwrap(), 0, "service closed before the HTTP headers ended");
        if line == "\r\n" {
            break;
        }
    }
    drop(response);
    let staged = dir.join("new");
    std::fs::copy(env!("CARGO_BIN_EXE_ants-server"), &staged).unwrap();
    std::fs::rename(staged, &binary).unwrap();
    let status = exit(&mut child, Duration::from_secs(8));
    let log = diagnostics(&mut child);
    let mut byte = [0];
    let closed = idle.read(&mut byte).is_ok_and(|n| n == 0);
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(status.code(), Some(75), "service exited unexpectedly after executable replacement ({status}): {log}");
    assert!(closed, "idle HTTP connection was not closed by graceful drain: {log}");
}
