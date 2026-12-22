//! A real daemon sweeps ended and expired worktrees, preserves unsaved work and live attempts,
//! reports through doctor and recreates a removed worktree on the next message.

#[path = "worktrees/attempts.rs"]
mod attempts;

use std::path::Path;
use std::process::Command;
use std::time::Duration;

use ants_proto::SESSIONS_BUCKET;
use ants_test_support::{NatsServer, have, wait_until};

use super::many::make_repo;
use super::{Fixture, run};

const ANT: &str = "wt-a";
/// A thread id of the retired ant's home.
const RETIRED_THREAD: &str = "01a25e3c-1c42-77dc-abdb-a3255a0891ce";

#[expect(clippy::too_many_lines, reason = "one scenario: the threads, the sweep, doctor, the cap, then the message")]
pub fn worktrees_go_when_nothing_is_lost_and_doctor_names_the_rest() {
    if !have("git") {
        return;
    }
    let Some(server) = NatsServer::start() else { return };
    let fixture = Fixture::new("worktrees", &server, "copilot");
    let dir = &fixture.dir;
    let path = std::env::join_paths(
        std::iter::once(fixture.bin.clone())
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())),
    )
    .unwrap();
    let ants = |args: &[&str]| fixture.ants(args);
    let init = run(ants(&["init"]));
    assert!(init.status.success(), "ants init: {}", String::from_utf8_lossy(&init.stderr));

    let repo = dir.join("repo");
    make_repo(&repo);
    let home = dir.join(".ants").join("agents").join(ANT);
    let config = dir.join("config.toml");
    let write_config = |cap: &str| {
        let text = format!(
            "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"human\"\n\n[[ant]]\nname = \"{ANT}\"\n\
             workdir = {repo:?}\nhome = {home:?}\nmax_harnesses = 4\nworktrees = true\nworktree_cap = \"{cap}\"\n"
        );
        std::fs::write(&config, text).unwrap();
    };
    write_config("100GB");
    let start_daemon = |run: usize| {
        let mut command = ants(&["daemon", "--config"]);
        command.arg(&config).env("PATH", &path);
        fixture.spawn_daemon(&mut command, &format!("daemon.{run}.log"))
    };
    let logs = |run: usize| {
        super::flood::tail(&std::fs::read_to_string(dir.join(format!("daemon.{run}.log"))).unwrap_or_default(), 60)
    };
    let limit = Duration::from_secs(120);
    let daemon = start_daemon(1);
    wait_until(limit, Duration::from_millis(200), || {
        let in_colony = colony_has(&ants, ANT);
        in_colony.then_some(()).ok_or_else(|| format!("the ant is not in the colony\n{}", logs(1)))
    });

    // Three threads, each in a worktree of its own on its own branch.
    let ask = |args: &[&str]| -> (String, String) {
        let all: Vec<&str> = ["ask", "--wait", "--timeout", "60s"].into_iter().chain(args.iter().copied()).collect();
        let out = run(ants(&all));
        assert!(out.status.success(), "ants ask {args:?}: {}", String::from_utf8_lossy(&out.stderr));
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let thread = stdout.lines().find_map(|l| l.strip_prefix("thread ")).expect(&stdout).to_owned();
        (thread, stdout)
    };
    let worktree = |thread: &str| home.join("worktrees").join(thread);
    let (clean, _) = ask(&[&format!("@{ANT}"), "tok-clean"]);
    let (dirty, _) = ask(&[&format!("@{ANT}"), "tok-dirty"]);
    let (unpushed, _) = ask(&[&format!("@{ANT}"), "tok-unpushed"]);
    for thread in [&clean, &dirty, &unpushed] {
        assert!(worktree(thread).join(".git").is_file(), "no worktree for {thread}\n{}", logs(1));
    }
    std::fs::write(worktree(&dirty).join("notes.txt"), "not committed\n").unwrap();
    std::fs::write(worktree(&unpushed).join("work.txt"), "committed, never pushed\n").unwrap();
    git(&worktree(&unpushed), &["add", "work.txt"]);
    git(&worktree(&unpushed), &["commit", "-qm", "work"]);

    // The sessions are gone, so the next sweep may take each worktree that loses nothing.
    daemon.kill();
    let sessions = runtime();
    let controls = sessions.block_on(async {
        let (_, js) =
            ants_daemon::bus::connect(&server.url, None, None, &ants_test_support::human(), "e2e").await.unwrap();
        let sessions = js.get_key_value(SESSIONS_BUCKET).await.unwrap();
        for thread in [&clean, &dirty, &unpushed] {
            sessions.delete(format!("{ANT}.{thread}")).await.unwrap();
        }
        attempts::Attempts::prepare(&repo, &home, &js).await
    });
    // A retired ant's home, as a retirement leaves it holding a worktree it could not remove.
    let retired = dir.join(".ants").join("agents").join("old-ant");
    std::fs::create_dir_all(retired.join("worktrees").join(RETIRED_THREAD)).unwrap();
    std::fs::write(
        retired.join("worktrees.json"),
        format!(
            "{{\"version\":1,\"worktrees\":{{\"{RETIRED_THREAD}\":{{\"task\":\"ants-vd4.1\",\"task_checked\":true,\
             \"size_bytes\":4096,\"state\":\"kept_unsaved\",\"why\":\"1 modified file\"}}}}}}"
        ),
    )
    .unwrap();

    let daemon = start_daemon(2);
    let kept = |thread: &str| {
        let state = read_state(&home);
        let entry = &state["worktrees"][thread];
        (entry["state"] == "kept_unsaved").then(|| entry["why"].as_str().unwrap_or_default().to_owned())
    };
    wait_until(Duration::from_secs(150), Duration::from_millis(500), || {
        let swept = !worktree(&controls.merged).exists()
            && !worktree(&clean).exists()
            && kept(&dirty).is_some()
            && kept(&unpushed).is_some();
        swept.then_some(()).ok_or_else(|| format!("not swept yet: {}\n{}", read_state(&home), logs(2)))
    });
    assert!(!branches(&repo).iter().any(|b| b.ends_with(&controls.merged)));
    assert!(!branches(&repo).iter().any(|b| b.ends_with(&clean)), "the clean thread's branch is left");
    let preserved: [&str; 4] = [&dirty, &unpushed, &controls.running, &controls.parked];
    for thread in preserved {
        assert!(worktree(thread).join(".git").is_file(), "the worktree of {thread} was removed\n{}", logs(2));
        assert!(branches(&repo).iter().any(|b| b.ends_with(thread)), "the branch of {thread} was deleted");
    }
    assert_eq!(std::fs::read_to_string(worktree(&dirty).join("notes.txt")).unwrap(), "not committed\n");
    assert!(worktree(&unpushed).join("work.txt").is_file());

    // `ants doctor` names what is kept, its thread, what would be lost and the disk it takes, and the retired home's.
    let checks = doctor(&fixture, &config);
    let mine = check(&checks, &format!("ant {ANT} worktrees"));
    assert_eq!(mine["status"], "warn", "{mine}");
    let detail = mine["detail"].as_str().unwrap();
    for (thread, lost) in [(&dirty, "1 uncommitted change (1 untracked)"), (&unpushed, "1 commit on")] {
        let at = detail.find(&format!("thread {thread} (no task, ")).unwrap_or_else(|| panic!("{thread} in {detail}"));
        assert!(detail[at..].contains(lost), "{lost:?} after {thread} in {detail}");
    }
    assert!(!detail.contains(&clean), "{detail}");
    assert!(detail.contains("of 100.0 GB cap"), "{detail}");
    assert!(!detail.contains("alone take more than the cap"), "{detail}");
    let fixes = mine["fix"].as_array().unwrap();
    assert!(fixes.iter().any(|f| f.as_str().unwrap().contains(worktree(&dirty).to_str().unwrap())), "{fixes:?}");
    let old = check(&checks, "retired ant old-ant worktrees");
    assert_eq!(old["status"], "warn", "{old}");
    assert!(
        old["detail"]
            .as_str()
            .unwrap()
            .contains(&format!("thread {RETIRED_THREAD} (ants-vd4.1, 4.0 KB): 1 modified file"))
    );
    check(&checks, "worktree disk floor");
    assert!(worktree(&dirty).join("notes.txt").is_file(), "ants doctor changed a worktree");

    // Under a cap those two alone pass, the next daemon's sweep removes nothing more and `ants doctor` says so.
    drop(daemon);
    write_config("1KB");
    let before = read_state(&home)["swept_at"].clone();
    let daemon = start_daemon(3);
    wait_until(Duration::from_secs(150), Duration::from_millis(500), || {
        let state = read_state(&home);
        let again = state["swept_at"] != before && state["over_cap"] == true;
        again.then_some(()).ok_or_else(|| format!("not swept again: {state}\n{}", logs(3)))
    });
    let checks = doctor(&fixture, &config);
    let mine = check(&checks, &format!("ant {ANT} worktrees"));
    assert_eq!(mine["status"], "warn", "{mine}");
    assert!(mine["detail"].as_str().unwrap().contains("alone take more than the cap"), "{mine}");
    assert!(
        mine["fix"].as_array().unwrap().iter().any(|f| f.as_str().unwrap().contains("worktree_cap=SIZE")),
        "{mine}"
    );
    for thread in preserved {
        assert!(worktree(thread).join(".git").is_file(), "the worktree of {thread} was removed\n{}", logs(3));
    }

    // A message on the removed thread: its worktree is made again on the branch it was on, and the prompt says so.
    let (again, reply) = ask(&["--thread", &clean, &format!("@{ANT}"), "tok-again"]);
    assert_eq!(again, clean);
    let recreated = format!("earlier worktree was removed and recreated on branch ants/{ANT}/{clean}");
    assert!(reply.contains(&recreated), "no {recreated:?} in the reply: {reply}\n{}", logs(3));
    assert!(worktree(&clean).join(".git").is_file(), "no worktree again\n{}", logs(3));
    let on = Command::new("git").args(["branch", "--show-current"]).current_dir(worktree(&clean)).output().unwrap();
    assert_eq!(String::from_utf8_lossy(&on.stdout).trim(), format!("ants/{ANT}/{clean}"));
    drop(daemon);
}

/// Whether the colony lists `ant`.
fn colony_has(ants: &impl Fn(&[&str]) -> Command, ant: &str) -> bool {
    let colony = ants(&["colony", "--json"]).output().unwrap();
    String::from_utf8_lossy(&colony.stdout).lines().any(|line| {
        serde_json::from_str::<serde_json::Value>(line).is_ok_and(|entry| entry["ant"].as_str() == Some(ant))
    })
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .args(["-c", "user.name=e2e", "-c", "user.email=e2e@example.com", "-c", "commit.gpgsign=false"])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
}

/// The branches of ants' threads in `repo`.
fn branches(repo: &Path) -> Vec<String> {
    let out = Command::new("git").args(["branch", "--list", "ants/*"]).current_dir(repo).output().unwrap();
    String::from_utf8_lossy(&out.stdout).lines().map(|l| l.trim().to_owned()).filter(|l| !l.is_empty()).collect()
}

/// The sweep's file in `home`, `null` before there is one.
fn read_state(home: &Path) -> serde_json::Value {
    let text = std::fs::read_to_string(home.join("worktrees.json")).unwrap_or_default();
    serde_json::from_str(&text).unwrap_or(serde_json::Value::Null)
}

/// `ants doctor --json` as the machine whose home is the fixture's directory, one object per check.
fn doctor(fixture: &Fixture, config: &Path) -> Vec<serde_json::Value> {
    let mut command = fixture.ants(&["doctor", "--no-harness", "--json", "--config"]);
    command.arg(config).env("HOME", &fixture.dir);
    let out = command.output().unwrap();
    String::from_utf8_lossy(&out.stdout).lines().filter_map(|line| serde_json::from_str(line).ok()).collect()
}

fn check<'a>(checks: &'a [serde_json::Value], name: &str) -> &'a serde_json::Value {
    checks.iter().find(|c| c["check"] == name).unwrap_or_else(|| panic!("no check {name} in {checks:#?}"))
}
