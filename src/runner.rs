//! `anthub runner`: takes CI jobs and runs a command, such as `act push`, at each job's commit.

use std::{
    io::{Read, Seek, SeekFrom},
    os::unix::process::CommandExt,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};

use crate::{
    api::{Job, JobResult},
    client::{Connect, git_for},
    jobs::LEASE_MS,
};

/// The end of a job's output that is kept.
const LOG: u64 = 256 << 10;
/// What a job's command keeps of the runner's environment: none of its credentials.
const ENV: [&str; 6] = ["PATH", "HOME", "LANG", "TMPDIR", "DOCKER_HOST", "XDG_RUNTIME_DIR"];

pub fn run(connect: &Connect, command: &str, once: bool) -> Result<()> {
    loop {
        match next(connect, command) {
            Ok(_) if once => return Ok(()),
            Err(e) if once => return Err(e),
            Ok(true) => {}
            Ok(false) => std::thread::sleep(Duration::from_secs(3)),
            Err(e) => {
                tracing::error!("{e:#}");
                std::thread::sleep(Duration::from_secs(10));
            }
        }
    }
}

fn next(connect: &Connect, command: &str) -> Result<bool> {
    let client = connect.client()?;
    let Some(job) = client.post::<Option<Job>>("/api/jobs/claim", &())? else { return Ok(false) };
    tracing::info!("{} {} at {}", job.repo, job.branch, job.sha);
    let (success, log) = work(&client.url, &job, command).unwrap_or_else(|e| (false, format!("{e:#}")));
    tracing::info!("{} {}: {}", job.repo, job.branch, if success { "success" } else { "failure" });
    // The session may have ended during the job.
    let result = JobResult { claim: job.claim, success, log };
    connect.client()?.text("POST", &format!("/api/jobs/{}", job.id), Some(&result))?;
    Ok(true)
}

fn work(url: &str, job: &Job, command: &str) -> Result<(bool, String)> {
    let dir = tempfile::tempdir()?;
    let tree = dir.path().join(&job.repo);
    let from = format!("{url}/{}.git", job.repo);
    let cloned = git_for(url)?.args(["clone", "--quiet", "--no-checkout"]).arg(&from).arg(&tree).status()?;
    ensure!(cloned.success(), "git clone failed");
    let mut fetch = git_for(url)?;
    let fetched = fetch.arg("-C").arg(&tree).args(["fetch", "--quiet", "origin", &job.sha]).status()?;
    ensure!(fetched.success(), "fetching {} failed", job.sha);
    let mut checkout = Command::new("git");
    let checkout = checkout.arg("-C").arg(&tree).args(["checkout", "--quiet", "-B", &job.branch, &job.sha]).status()?;
    ensure!(checkout.success(), "checking {} out failed", job.sha);

    let mut output = tempfile::tempfile()?;
    let mut shell = Command::new("sh");
    shell.arg("-c").arg(command).current_dir(&tree).env_clear().env("CI", "true").process_group(0);
    shell.envs(ENV.iter().filter_map(|name| Some((name, std::env::var_os(name)?))));
    shell.env("ANTHUB_SHA", &job.sha).env("ANTHUB_BRANCH", &job.branch);
    let mut child = shell.stdin(Stdio::null()).stdout(output.try_clone()?).stderr(output.try_clone()?).spawn()?;
    let until = Instant::now() + Duration::from_millis(LEASE_MS.unsigned_abs()) - Duration::from_mins(5);
    let status = loop {
        match child.try_wait()? {
            Some(status) => break Some(status),
            None if Instant::now() > until => break None,
            None => std::thread::sleep(Duration::from_millis(200)),
        }
    };
    // What it left running ends with it.
    let group = format!("-{}", child.id());
    Command::new("kill").args(["-KILL", "--", &group]).stderr(Stdio::null()).status()?;
    child.wait()?;

    let length = output.seek(SeekFrom::End(0))?;
    output.seek(SeekFrom::Start(length.saturating_sub(LOG)))?;
    let mut log = Vec::new();
    output.read_to_end(&mut log)?;
    let mut log = String::from_utf8_lossy(&log).into_owned();
    if status.is_none() {
        log.push_str("\nstopped: it ran too long\n");
    }
    Ok((status.is_some_and(|s| s.success()), log))
}
