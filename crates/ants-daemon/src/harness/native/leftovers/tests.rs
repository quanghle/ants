//! Ending what native CLIs left running: the processes tagged with a run that is gone, those of a run or a daemon still
//! running spared, the descendants walked of a CLI, tagged or not, at a turn's end too for a CLI that died first, and
//! what a daemon gone recorded; the CLI's own helpers, its stdio MCP servers and the programs its protocol names, are no
//! background work.

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use super::unix::{DAEMON, Daemon, GRACE, Proc, Run, Tag, descendants, end, os};
use super::{Helpers, Leftovers, Runs, TAG, record};

/// The environment variable making [`a_loop_left_running`] loop.
const LOOP: &str = "ANTS_TEST_LOOP";

/// Not a test: the loop [`looping`] starts, a run of this test executable, whose environment macOS lets other
/// processes read, as it does not that of its own programs.
#[test]
#[ignore = "run by the tests of what native CLIs left running"]
fn a_loop_left_running() {
    while std::env::var_os(LOOP).is_some() {
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// The command of a loop running until killed, which macOS lets the daemon read the environment of, with no input
/// nor output.
pub(crate) fn looping() -> Command {
    let test = format!("{}::a_loop_left_running", module_path!().split_once("::").unwrap().1);
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["--exact", &test, "--ignored", "--quiet", "--test-threads=1"]).env(LOOP, "1");
    command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    command
}

/// Whether the environment of process `pid` is read and tagged.
pub(crate) fn tagged(pid: i32) -> bool {
    os::tag(pid, &mut Vec::new()).is_some()
}

/// A child of this test, killed when dropped.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Running {
    /// A loop ([`looping`]) tagged with `tag`, else untagged, once listed.
    fn tagged(tag: Option<&str>) -> Self {
        let mut command = looping();
        match tag {
            Some(tag) => command.env(TAG, tag),
            None => command.env_remove(TAG),
        };
        let running = Self(command.spawn().unwrap());
        running.listed();
        running
    }

    fn pid(&self) -> i32 {
        i32::try_from(self.0.id()).unwrap()
    }

    /// It as listed, once it is.
    fn listed(&self) -> Proc {
        let pid = self.pid();
        ants_test_support::wait_until(Duration::from_secs(10), Duration::from_millis(20), || {
            os::process(pid).ok_or_else(|| format!("{pid} not listed"))
        })
    }

    /// Wait for it to end within the grace period of an end and a second; panics naming `what` otherwise.
    fn ended(&mut self, what: &str) {
        ants_test_support::wait_until(GRACE + Duration::from_secs(1), Duration::from_millis(20), || {
            self.0.try_wait().unwrap().map(drop).ok_or_else(|| format!("{what}: still running"))
        });
    }

    fn runs(&mut self) -> bool {
        self.0.try_wait().unwrap().is_none()
    }
}

#[test]
fn a_tag_names_the_daemon_and_the_run() {
    let tag = Tag { daemon: Daemon { pid: 812, start: 1_764_000_000_123_456 }, serial: 3 };
    assert_eq!(tag.value(), "812.1764000000123456.3");
    assert_eq!(Tag::parse(&tag.value()), Some(tag));
    assert_eq!(Tag::parse("812.17"), None);
    assert_eq!(Tag::parse("a.b.c"), None);
    assert_eq!(DAEMON.pid, i32::try_from(std::process::id()).unwrap());
    assert_ne!(DAEMON.start, 0, "the daemon's start time is read");
}

#[test]
fn what_is_tagged_with_a_run_gone_is_ended_and_what_runs_spared() {
    let run = Run::new();
    let mut live = Running::tagged(Some(&run.tag()));
    let released = Run::new();
    let mut gone = Running::tagged(Some(&released.tag()));
    drop(released);
    let dead_daemon = Tag { daemon: Daemon { pid: i32::MAX, start: 1 }, serial: 1 };
    let mut orphan = Running::tagged(Some(&dead_daemon.value()));
    let daemon = Running::tagged(None);
    let running = Tag { daemon: Daemon { pid: daemon.pid(), start: daemon.listed().start }, serial: 1 };
    let mut other = Running::tagged(Some(&running.value()));
    let mut untagged = Running::tagged(None);

    end("test", &[]);
    gone.ended("a run released");
    orphan.ended("a run of a daemon gone");
    assert!(live.runs(), "a run live is spared");
    assert!(other.runs(), "a run of another daemon is spared");
    assert!(untagged.runs(), "what is untagged is spared");

    drop(run);
    end("test", &[]);
    live.ended("the run released");
}

#[test]
fn the_descendants_walked_of_a_cli_are_ended_though_untagged() {
    let mut cli = Command::new("sh");
    cli.args(["-c", "sh -c 'while :; do sleep 1; done' & echo $!; wait"]).env_remove(TAG);
    let mut cli = Running(cli.stdin(Stdio::null()).stdout(Stdio::piped()).spawn().unwrap());
    let mut line = String::new();
    std::io::BufRead::read_line(&mut std::io::BufReader::new(cli.0.stdout.take().unwrap()), &mut line).unwrap();
    let child: i32 = line.trim().parse().unwrap();
    let walked = ants_test_support::wait_until(Duration::from_secs(10), Duration::from_millis(20), || {
        let walked = descendants(cli.pid());
        if walked.iter().any(|process| process.pid == child) { Ok(walked) } else { Err(format!("{walked:?}")) }
    });
    end("test", &walked);
    cli.ended("the loop ended, and with it the CLI's wait");
    assert!(os::process(child).is_none(), "the loop is gone");
}

#[tokio::test]
async fn what_a_turn_left_running_untagged_ends_at_the_release_though_the_cli_died_first() {
    // Untagged, as macOS shows a `zsh` loop Claude Code left running.
    let mut command = tokio::process::Command::new("sh");
    command.args(["-c", "sh -c 'while :; do sleep 1; done' & echo $!; wait"]);
    let mut leftovers = Leftovers::tag("test", &mut command);
    command.env_remove(TAG).stdin(Stdio::null()).stdout(Stdio::piped()).kill_on_drop(true);
    let mut cli = command.spawn().unwrap();
    leftovers.follow(&cli);
    let runs = Runs::default();
    leftovers.watched_by(&runs);
    let mut line = String::new();
    let mut stdout = tokio::io::BufReader::new(cli.stdout.take().unwrap());
    tokio::io::AsyncBufReadExt::read_line(&mut stdout, &mut line).await.unwrap();
    let child: i32 = line.trim().parse().unwrap();
    let root = i32::try_from(cli.id().unwrap()).unwrap();
    let listed = ants_test_support::wait_until(Duration::from_secs(10), Duration::from_millis(20), || {
        descendants(root)
            .into_iter()
            .find(|process| process.pid == child)
            .ok_or_else(|| "the loop is not listed yet".to_owned())
    });

    assert_eq!(runs.turn_ended().await, Vec::new(), "the loop runs in the CLI's own process group");
    cli.kill().await.unwrap();
    // The CLI is gone and reaped; nothing positive to wait for before the check that nothing ended the loop.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(os::process(child).is_some_and(|now| now.is(&listed)), "the loop outlives its CLI");
    leftovers.release().await;
    assert!(os::process(child).is_none_or(|now| !now.is(&listed)), "the loop is gone");
}

#[test]
fn what_a_daemon_gone_recorded_is_ended_and_its_record_removed() {
    let dir = ants_test_support::scratch_dir("leftovers-record");
    let mut recorded = Running::tagged(None);
    let mut spared = Running::tagged(None);
    let gone = Daemon { pid: i32::MAX, start: 1 };
    record::write(&dir, gone, &record::text(&[recorded.listed()])).unwrap();
    record::write(&dir, *DAEMON, &record::text(&[spared.listed()])).unwrap();
    std::fs::write(dir.join("not-a-record"), "1 2\n").unwrap();

    let (ending, records) = record::of_daemons_gone(&dir);
    assert_eq!(ending, [recorded.listed()], "only what a daemon gone recorded");
    assert_eq!(records, [dir.join(format!("{}.1", i32::MAX))]);
    end("test", &ending);
    record::remove(&records);
    recorded.ended("what the daemon gone recorded");
    assert!(spared.runs(), "what a daemon running recorded is spared");
    assert!(!records[0].exists(), "the record is removed");
    record::write(&dir, *DAEMON, "").unwrap();
    assert!(!dir.join(format!("{}.{}", DAEMON.pid, DAEMON.start)).exists(), "an empty record is none");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn records_are_kept_only_in_a_directory_of_the_users_alone() {
    use std::os::unix::fs::PermissionsExt as _;
    let temp = ants_test_support::scratch_dir("leftovers-records");
    let dir = record::in_temp(&temp).expect("made");
    let base = dir.parent().unwrap().to_owned();
    let mode = |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!((mode(&base), mode(&dir)), (0o700, 0o700));
    std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(record::in_temp(&temp), None, "others may enter it");
    let _ = std::fs::remove_dir_all(temp);
}

#[test]
fn a_cli_s_helpers_are_its_stdio_mcp_servers_and_the_programs_its_protocol_names() {
    use agent_client_protocol::v1::schema::{McpServer, McpServerHttp, McpServerStdio};

    let runs = Runs::default();
    runs.helped_by(&["codex-code-mode-host"]);
    let bridge = McpServerStdio::new("ants", "/Users/a/.ants/bin/ants").args(vec![
        "mcp".into(),
        "--socket".into(),
        "/s/mcp.sock".into(),
    ]);
    runs.serves(&[
        McpServer::Stdio(bridge.clone()),
        McpServer::Http(McpServerHttp::new("web", "http://127.0.0.1:1/mcp")),
    ]);
    runs.serves(&[McpServer::Stdio(bridge)]);
    let helpers = runs.helpers.lock().unwrap();
    assert_eq!(helpers.commands.len(), 1, "a server given again is one helper");
    let are = |command: &str| Helpers::are(&helpers, command);
    assert!(are("/Users/a/.cargo/bin/codex-code-mode-host --listen grpc+stdio://"));
    assert!(are("codex-code-mode-host"));
    assert!(are("/Users/a/.ants/bin/ants mcp --socket /s/mcp.sock"));
    assert!(are("ants mcp --socket /s/mcp.sock"), "the executable found on PATH");
    assert!(!are("/Users/a/.ants/bin/ants mcp --socket /other/mcp.sock"), "another socket's bridge");
    assert!(!are("/Users/a/.ants/bin/ants daemon"));
    assert!(!are("sh scripts/check.sh"));
    assert!(!are(""));
}

const TREE: &str = "ANTS_TEST_HARNESS_TREE";

fn tree_command(test: &str) -> Command {
    let test = format!("{}::{test}", module_path!().split_once("::").unwrap().1);
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", &test, "--ignored", "--quiet", "--test-threads=1", "--nocapture"])
        .env(TREE, "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

#[test]
#[ignore = "run by the real harness process exclusion test"]
fn a_harness_tree_child() {
    if std::env::var_os(TREE).is_some() {
        std::thread::sleep(Duration::from_secs(60));
    }
}

#[test]
#[ignore = "run by the real harness process exclusion test"]
fn a_harness_tree_group_child() {
    use std::os::unix::process::CommandExt as _;
    if std::env::var_os(TREE).is_some() {
        let mut detached = tree_command("a_harness_tree_child").process_group(0).spawn().unwrap();
        println!("group-detached {}", detached.id());
        let _ = detached.wait();
    }
}

#[test]
#[ignore = "run by the real harness process exclusion test"]
fn a_harness_tree_helper() {
    if std::env::var_os(TREE).is_some() {
        let mut child = tree_command("a_harness_tree_child").spawn().unwrap();
        println!("helper-child {}", child.id());
        let _ = child.wait();
    }
}

#[test]
#[ignore = "run by the real harness process exclusion test"]
fn a_harness_tree_root() {
    use std::os::unix::process::CommandExt as _;
    if std::env::var_os(TREE).is_none() {
        return;
    }
    let mut in_group = tree_command("a_harness_tree_group_child").stdout(Stdio::inherit()).spawn().unwrap();
    let mut helper = tree_command("a_harness_tree_helper").stdout(Stdio::inherit()).process_group(0).spawn().unwrap();
    let mut detached = tree_command("a_harness_tree_child").process_group(0).spawn().unwrap();
    println!("in-group {}", in_group.id());
    println!("helper {}", helper.id());
    println!("detached {}", detached.id());
    let _ = (in_group.wait(), helper.wait(), detached.wait());
}

struct TreeProcesses(Vec<i32>);

impl Drop for TreeProcesses {
    fn drop(&mut self) {
        for &pid in &self.0 {
            if let Some(pid) = rustix::process::Pid::from_raw(pid) {
                let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
            }
            for _ in 0..100 {
                if os::process(pid).is_none() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn the_harness_excludes_its_group_and_stdio_helper_descendants_but_not_other_process_groups() {
    use std::collections::HashMap;
    use std::io::{BufRead, BufReader};
    use std::os::unix::process::CommandExt as _;

    use agent_client_protocol::v1::schema::{McpServer, McpServerStdio};

    let dir = ants_test_support::scratch_dir("harness-process-tree");
    let mut command = tree_command("a_harness_tree_root");
    command.current_dir(&dir).stdout(Stdio::piped()).process_group(0);
    let mut root = Running(command.spawn().unwrap());
    let root_pid = root.pid();
    let mut cleanup = TreeProcesses(Vec::new());
    let mut output = BufReader::new(root.0.stdout.take().unwrap());
    let mut pids = HashMap::new();
    while pids.len() < 5 {
        let mut line = String::new();
        assert_ne!(output.read_line(&mut line).unwrap(), 0);
        if let Some((key, value)) = line.trim().split_once(' ')
            && matches!(key, "in-group" | "helper" | "detached" | "helper-child" | "group-detached")
        {
            let pid = value.parse::<i32>().unwrap();
            pids.insert(key.to_owned(), pid);
            cleanup.0.push(pid);
        }
    }
    cleanup.0 =
        [pids["helper-child"], pids["helper"], pids["group-detached"], pids["in-group"], pids["detached"]].into();
    let watch = super::unix::Watch::new("test".to_owned());
    watch.lock().unwrap().follow(Some(root.0.id()));
    let runs = Runs::default();
    runs.watches.lock().unwrap().push(std::sync::Arc::downgrade(&watch));
    let helper = McpServerStdio::new("helper", std::env::current_exe().unwrap()).args(
        [
            "--exact",
            &format!("{}::a_harness_tree_helper", module_path!().split_once("::").unwrap().1),
            "--ignored",
            "--quiet",
            "--test-threads=1",
            "--nocapture",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect(),
    );
    runs.serves(&[McpServer::Stdio(helper)]);
    ants_test_support::wait_until(Duration::from_secs(10), Duration::from_millis(20), || {
        let table = os::table();
        if pids.values().all(|pid| table.iter().any(|process| process.pid == *pid)) {
            Ok(())
        } else {
            Err("the tree has not all been listed".to_owned())
        }
    });
    let own = runs.harnesses();
    let expected = [root_pid, pids["in-group"], pids["helper"], pids["helper-child"]];
    assert!(expected.iter().all(|pid| own.iter().any(|(found, _)| found == pid)), "own: {own:?}; pids: {pids:?}");
    assert!(!own.iter().any(|(pid, _)| *pid == pids["detached"]), "a command in its own group is not the harness");
    assert!(
        !own.iter().any(|(pid, _)| *pid == pids["group-detached"]),
        "a command leaving the CLI group is not the harness"
    );
    let found = crate::worktrees::processes::running(&dir, &own).unwrap().unwrap();
    assert!([pids["detached"], pids["group-detached"]].contains(&found), "found: {found}");
    drop(cleanup);
    drop(root);
    ants_test_support::remove_scratch(&dir);
}
