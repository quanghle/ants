//! A worker killed mid-run: the run keeps its last snapshot and a later resume finishes it.
//!
//! The test learns the resumed worker's pid from the worker itself, which a wrapper writes to a file before it execs
//! `ants`, and kills it with `kill(2)`: the test starts no other child, and nothing blocks the runtime's one thread,
//! which feeds the worker its request. A helper started with captured output, as `pgrep` was, could hand its pipe to
//! the worker spawned at the same instant (macOS sets close-on-exec on a new pipe in a second step), and the test,
//! reading that pipe on the runtime's thread until the worker closed it, never wrote the worker its request.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_proto::CallAnswer;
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

/// A worker that writes its pid to `pid_file` and becomes `ants subprocess`, keeping that pid.
fn telling_worker(dir: &Path, pid_file: &Path) -> Worker {
    let path = dir.join("telling-worker");
    let body = format!(
        "#!/bin/sh\necho $$ > '{pid}.new' && /bin/mv '{pid}.new' '{pid}' && exec '{ants}' \"$@\"\n",
        pid = pid_file.display(),
        ants = env!("CARGO_BIN_EXE_ants"),
    );
    ants_test_support::executable(&path, &body);
    Worker::new(path)
}

/// Kills, with SIGKILL, the worker that wrote `pid_file`.
async fn kill_the_worker(pid_file: &Path) {
    let told = tokio::time::timeout(BOUND, async {
        loop {
            if let Ok(pid) = std::fs::read_to_string(pid_file) {
                break pid;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    let Ok(pid) = told.await else {
        panic!("the resumed worker wrote no pid to {} within {BOUND:?}", pid_file.display());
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
    let pid_file = dir.join("worker.pid");
    let telling = telling_worker(&dir, &pid_file);

    let worker = Worker::new(env!("CARGO_BIN_EXE_ants"));
    let mut run = Run::new(SCRIPT, None, json!(null), Limits::default()).unwrap();
    let started = tokio::time::timeout(BOUND, run.start(&worker)).await.expect("the run started within the bound");
    let call = started.unwrap().calls[0].call;
    run.answer(call, CallAnswer::Ok(json!("went"))).unwrap();
    let before = serde_json::to_string(run.state()).unwrap();

    let killing = async { tokio::join!(run.resume(&telling), kill_the_worker(&pid_file)) };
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
