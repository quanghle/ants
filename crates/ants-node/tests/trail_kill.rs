//! A worker killed mid-run: the run keeps its last snapshot and a later resume finishes it.
//!
//! The test learns the resumed worker's pid from the worker itself, which a wrapper writes to a named pipe before it execs
//! `ants`, and kills it with `kill(2)`: the test starts no other child, and nothing blocks the runtime's one thread,
//! which feeds the worker its request. A helper started with captured output, as `pgrep` was, could hand its pipe to
//! the worker spawned at the same instant (macOS sets close-on-exec on a new pipe in a second step), and the test,
//! reading that pipe on the runtime's thread until the worker closed it, never wrote the worker its request.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_proto::CallAnswer;
use ants_test_support::Told;
use ants_trail::{Limits, Run, RunError, Status, Worker, WorkerError};
use serde_json::json;

const SCRIPT: &str = r#"meta = {"name": "busy", "description": "computes after its step", "phases": []}
x = await agent("go")
n = 0
for i in range(1000000):
    n += 1
[x, n]
"#;

/// Longest wait for any one step: far past what each takes, short of a hung check.
const BOUND: Duration = Duration::from_secs(60);

/// A worker that writes its pid to the pipe `told` and becomes `ants subprocess`, keeping that pid.
fn telling_worker(dir: &Path, told: &Path) -> Worker {
    let path = dir.join("telling-worker");
    let body = format!(
        "#!/bin/sh\necho $$ > '{pid}' && exec '{ants}' \"$@\"\n",
        pid = told.display(),
        ants = env!("CARGO_BIN_EXE_ants-node"),
    );
    ants_test_support::executable(&path, &body);
    Worker::new(path)
}

/// Kills, with SIGKILL, the worker that wrote its pid to `told`.
async fn kill_the_worker(told: &mut Told) {
    let Ok(pid) = tokio::time::timeout(BOUND, told.line()).await else {
        panic!("the resumed worker wrote no pid to {} within {BOUND:?}", told.path().display());
    };
    let pid: libc::pid_t = pid.trim().parse().unwrap_or_else(|e| panic!("the worker's pid {pid:?}: {e}"));
    // SAFETY: kill(2) takes plain integers; the pid is the test's own child, not reaped while the resume awaits it.
    let killed = unsafe { libc::kill(pid, libc::SIGKILL) };
    assert_eq!(killed, 0, "killing the worker {pid}: {}", std::io::Error::last_os_error());
}

#[tokio::test]
async fn a_run_whose_worker_was_killed_resumes_from_its_last_snapshot() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("trail_kill-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut told = Told::at(&dir.join("worker.pid"));
    let telling = telling_worker(&dir, told.path());

    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let mut run = Run::new(SCRIPT, None, json!(null), Limits::default()).unwrap();
    let started = tokio::time::timeout(BOUND, run.start(&worker)).await.expect("the run started within the bound");
    let call = started.unwrap().calls[0].call;
    run.answer(call, CallAnswer::Ok(json!("went"))).unwrap();
    let before = serde_json::to_string(run.state()).unwrap();

    let killing = async { tokio::join!(run.resume(&telling), kill_the_worker(&mut told)) };
    let (resumed, ()) =
        tokio::time::timeout(BOUND, killing).await.expect("the resume of the killed worker ended within the bound");
    let Err(RunError::Worker(WorkerError::Crashed { status, .. })) = resumed else {
        panic!("the killed worker crashed: {resumed:?}");
    };
    assert!(status.contains("signal: 9"), "{status}");
    assert_eq!(serde_json::to_string(run.state()).unwrap(), before);
    assert_eq!(run.journal().len(), 1);

    let finished =
        tokio::time::timeout(BOUND, run.resume(&worker)).await.expect("the last resume ended within the bound");
    finished.unwrap();
    assert_eq!(*run.status(), Status::Done { result: json!(["went", 1_000_000]) });
    let _ = std::fs::remove_dir_all(&dir);
}
