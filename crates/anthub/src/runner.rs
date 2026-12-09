//! Execute checks locally or as an authenticated runner.

use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{ErrorKind, Read, Seek, SeekFrom},
    os::unix::process::CommandExt,
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    time::{Duration, Instant},
};

use aho_corasick::{AhoCorasick, MatchKind};
use anyhow::{Context, Result, bail, ensure};

use crate::{
    api::{Job, JobBeat, JobClaim, JobControl, JobResult, now_ms},
    ci_config::{self, CiConfig, Event, secret_name, skips, valid_label},
    client::{Client, Connect, git_for},
    git,
    jobs::{BEAT, CHUNK, SUMMARY, drop_partial_utf8},
};

const ENV: [&str; 6] = ["PATH", "HOME", "LANG", "TMPDIR", "DOCKER_HOST", "XDG_RUNTIME_DIR"];
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const CHECKOUT_TIMEOUT: Duration = Duration::from_mins(5);

const MAX_SECRETS_FILE: u64 = 64 << 10;

pub fn run(connect: &Connect, labels: Vec<String>, once: bool, file: Option<&Path>) -> Result<()> {
    ensure!(
        labels.len() <= 64 && labels.iter().all(|label| valid_label(label)),
        "expected at most 64 valid runner labels"
    );
    let secrets = file.map(read_secrets).transpose()?;
    let request = JobClaim { labels, main_only: secrets.is_some() };
    loop {
        match next(connect, &request, secrets.as_ref()) {
            Ok(_) if once => return Ok(()),
            Err(e) if once => return Err(e),
            Ok(true) => {}
            Ok(false) => std::thread::sleep(Duration::from_secs(3)),
            Err(e) => {
                tracing::error!("{e:#}");
                std::thread::sleep(BEAT);
            }
        }
    }
}

fn read_secrets(path: &Path) -> Result<BTreeMap<String, String>> {
    let mut text = String::new();
    File::open(path)
        .with_context(|| format!("opening secrets file {}", path.display()))?
        .take(MAX_SECRETS_FILE + 1)
        .read_to_string(&mut text)
        .context("reading runner secrets")?;
    ensure!(text.len() as u64 <= MAX_SECRETS_FILE, "runner secrets file is too large");
    let mut secrets = BTreeMap::new();
    for (i, line) in text.lines().enumerate() {
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        let valid = line.split_once('=').filter(|(name, value)| secret_name(name) && !value.contains('\0'));
        let (name, value) = valid.with_context(|| format!("invalid runner secret on line {}", i + 1))?;
        ensure!(secrets.insert(name.into(), value.into()).is_none(), "duplicate runner secret on line {}", i + 1);
    }
    Ok(secrets)
}

fn job_secrets<'a>(job: &Job, secrets: Option<&'a BTreeMap<String, String>>) -> Result<Vec<(&'a str, &'a str)>> {
    if job.event != "main" {
        ensure!(
            job.event == "pull" && secrets.is_none() && job.secrets.is_empty(),
            "refused secrets for a non-main job"
        );
        return Ok(Vec::new());
    }
    job.secrets
        .iter()
        .map(|name| {
            secrets
                .and_then(|all| all.get_key_value(name))
                .map(|(name, value)| (name.as_str(), value.as_str()))
                .with_context(|| format!("runner has no secret named {name:?}"))
        })
        .collect()
}

fn next(connect: &Connect, request: &JobClaim, secrets: Option<&BTreeMap<String, String>>) -> Result<bool> {
    let mut client = connect.client_with_timeout(REQUEST_TIMEOUT)?;
    let Some(job) = client.post::<Option<Job>>("/api/jobs/claim", request)? else { return Ok(false) };
    let description = format!("{}/{} {}/{} at {}", job.repo, job.check, job.shard, job.shards, job.sha);
    tracing::info!("running {description}");
    let path = format!("/api/jobs/{}", job.id);
    let secrets = match job_secrets(&job, secrets) {
        Ok(secrets) => secrets,
        Err(e) => {
            let summary = format!("{e:#}");
            report(connect, &mut client, &path, job.claim, false, format!("{summary}\n"), summary)?;
            return Ok(true);
        }
    };
    let redactor = Redactor::new(secrets.iter().map(|(_, val)| *val))?;
    let dir = tempfile::tempdir()?;
    let tree = dir.path().join("checkout");
    let summary_path = dir.path().join("summary");
    let mut output = Output { file: tempfile::NamedTempFile::new_in(dir.path())?, offset: 0, redactor: &redactor };
    let writer = OpenOptions::new().append(true).open(output.file.path())?;
    let url = client.url.clone();
    let clock = Instant::now();
    let timeout = Duration::from_millis(u64::try_from(job.timeout_ms)?);
    let mut next_beat = clock;
    let mut tick = || {
        if Instant::now() < next_beat {
            return Ok(false);
        }
        next_beat = Instant::now() + BEAT;
        heartbeat(connect, &mut client, &path, &job.claim, output.take(false)?.0)
    };
    let result = checkout(connect, &url, &job, &tree, clock + CHECKOUT_TIMEOUT, &mut tick)?;
    let (success, diagnostic) = match result {
        Outcome::Exited(s) if s.success() => {
            let mut shell = shell(
                &tree,
                &job.run,
                &job.repo,
                &job.sha,
                &job.base,
                &job.event,
                job.pull,
                &job.check,
                job.shard,
                job.shards,
                &summary_path,
            );
            shell.envs(secrets).stdout(writer.try_clone()?).stderr(writer);
            match supervise(&mut shell, Instant::now() + timeout, &mut tick)? {
                Outcome::Exited(s) => (s.success(), ""),
                Outcome::Timeout => (false, "stopped: check timed out"),
                Outcome::Cancelled => {
                    tracing::info!("cancelled {description}");
                    report(connect, &mut client, &path, job.claim, false, String::new(), String::new())?;
                    return Ok(true);
                }
            }
        }
        Outcome::Exited(_) => (false, "git checkout failed"),
        Outcome::Timeout => (false, "stopped: checkout timed out"),
        Outcome::Cancelled => {
            tracing::info!("cancelled {description}");
            report(connect, &mut client, &path, job.claim, false, String::new(), String::new())?;
            return Ok(true);
        }
    };
    let (success, summary, diagnostic) = if diagnostic.is_empty() {
        match read_summary(&summary_path, &redactor) {
            Ok(summary) => (success, summary, String::new()),
            Err(e) => {
                let error = format!("reading CI summary: {e:#}");
                (false, error.clone(), error)
            }
        }
    } else {
        (false, diagnostic.into(), diagnostic.into())
    };
    loop {
        let (mut log, more) = output.take(true)?;
        if more {
            if heartbeat(connect, &mut client, &path, &job.claim, log)? {
                tracing::info!("cancelled {description}");
                report(connect, &mut client, &path, job.claim, false, String::new(), String::new())?;
                break;
            }
        } else {
            if !diagnostic.is_empty() {
                log.push_str(&format!("\n{diagnostic}\n"));
            }
            let control = report(connect, &mut client, &path, job.claim, success, log, summary)?;
            let state = if control.cancel {
                "cancelled"
            } else if success {
                "success"
            } else {
                "failure"
            };
            tracing::info!("{description}: {state}");
            break;
        }
    }
    Ok(true)
}

fn report(
    connect: &Connect,
    client: &mut Client,
    path: &str,
    claim: String,
    success: bool,
    log: String,
    summary: String,
) -> Result<JobControl> {
    renew(connect, client)?;
    client.post(path, &JobResult { claim, success, log, summary })
}

fn renew(connect: &Connect, client: &mut Client) -> Result<()> {
    if client.session.expires_at <= now_ms().unsigned_abs() / 1000 + 30 {
        *client = connect.client_with_timeout(REQUEST_TIMEOUT)?;
    }
    Ok(())
}

fn heartbeat(connect: &Connect, client: &mut Client, path: &str, claim: &str, log: String) -> Result<bool> {
    renew(connect, client)?;
    let control: JobControl = client.post(&format!("{path}/beat"), &JobBeat { claim: claim.into(), log })?;
    Ok(control.cancel)
}

struct Redactor {
    matcher: Option<AhoCorasick>,
    overlap: usize,
}

impl Redactor {
    fn new<'a>(values: impl Iterator<Item = &'a str>) -> Result<Self> {
        let values: Vec<_> = values.filter(|value| !value.is_empty()).collect();
        let matcher = (!values.is_empty())
            .then(|| AhoCorasick::builder().match_kind(MatchKind::LeftmostLongest).build(&values))
            .transpose()?;
        let overlap = matcher.as_ref().map_or(0, |matcher| matcher.max_pattern_len() - 1);
        Ok(Self { matcher, overlap })
    }

    fn prefix(&self, raw: &[u8], limit: usize) -> (String, usize) {
        let mut from = 0;
        let mut redacted = Vec::new();
        if let Some(matcher) = &self.matcher {
            for hit in matcher.find_iter(raw).take_while(|hit| hit.start() < limit) {
                redacted.extend_from_slice(&raw[from..hit.start()]);
                redacted.extend_from_slice(b"***");
                from = hit.end();
            }
        }
        let consumed = from.max(limit);
        redacted.extend_from_slice(&raw[from..consumed]);
        (String::from_utf8_lossy(&redacted).into_owned(), consumed)
    }
}

struct Output<'a> {
    file: tempfile::NamedTempFile,
    offset: u64,
    redactor: &'a Redactor,
}

impl Output<'_> {
    fn take(&mut self, ended: bool) -> Result<(String, bool)> {
        let file = self.file.as_file_mut();
        file.seek(SeekFrom::Start(self.offset))?;
        let mut bytes = Vec::new();
        let max = CHUNK + self.redactor.overlap + 1;
        file.take(max as u64).read_to_end(&mut bytes)?;
        // Leave enough raw lookahead to recognize a secret split across reads or heartbeats.
        let at_eof = ended && bytes.len() < max;
        let mut limit = if at_eof { bytes.len() } else { bytes.len().saturating_sub(self.redactor.overlap) }.min(CHUNK);
        if limit < bytes.len() || !at_eof {
            let mut prefix = bytes[..limit].to_vec();
            drop_partial_utf8(&mut prefix);
            limit = prefix.len();
        }
        let (log, consumed) = self.redactor.prefix(&bytes, limit);
        self.offset += u64::try_from(consumed)?;
        Ok((log, consumed < bytes.len()))
    }
}

fn read_summary(path: &Path, redactor: &Redactor) -> Result<String> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => {}
        Ok(_) => bail!("ANTHUB_SUMMARY is not a regular file"),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(String::new()),
        Err(e) => return Err(e.into()),
    }
    let mut bytes = Vec::new();
    File::open(path)?.take((SUMMARY + redactor.overlap) as u64).read_to_end(&mut bytes)?;
    let (mut summary, _) = redactor.prefix(&bytes, bytes.len().min(SUMMARY));
    summary.truncate(summary.floor_char_boundary(SUMMARY));
    Ok(summary)
}

fn checkout(
    connect: &Connect,
    url: &str,
    job: &Job,
    tree: &Path,
    until: Instant,
    tick: &mut impl FnMut() -> Result<bool>,
) -> Result<Outcome> {
    let mut init = Command::new("git");
    let outcome = supervise(init.args(["init", "--quiet"]).arg(tree), until, tick)?;
    if !matches!(outcome, Outcome::Exited(status) if status.success()) {
        return Ok(outcome);
    }
    let from = format!("{url}/{}.git", job.repo);
    let mut fetch = git_for(url)?;
    fetch
        .arg("-C")
        .arg(tree)
        .args(["fetch", "--quiet", "--no-tags", &from, &job.sha])
        .env("ANTHUB_CREDS", connect.credentials()?.canonicalize()?)
        .env("GIT_TERMINAL_PROMPT", "0");
    if !job.base.is_empty() && job.base != job.sha {
        fetch.arg(&job.base);
    }
    let outcome = supervise(&mut fetch, until, tick)?;
    if !matches!(outcome, Outcome::Exited(status) if status.success()) {
        return Ok(outcome);
    }
    supervise(Command::new("git").arg("-C").arg(tree).args(["checkout", "--quiet", "--detach", &job.sha]), until, tick)
}

#[allow(clippy::too_many_arguments)]
fn shell(
    tree: &Path,
    command: &str,
    repo: &str,
    sha: &str,
    base: &str,
    event: &str,
    pull: i64,
    check: &str,
    shard: i64,
    shards: i64,
    summary: &Path,
) -> Command {
    let mut shell = Command::new("sh");
    shell.arg("-c").arg(command).current_dir(tree).env_clear();
    shell.envs(ENV.iter().filter_map(|name| Some((name, std::env::var_os(name)?))));
    shell
        .env("CI", "true")
        .env("ANTHUB_REPO", repo)
        .env("ANTHUB_SHA", sha)
        .env("ANTHUB_BASE", base)
        .env("ANTHUB_EVENT", event)
        .env("ANTHUB_PULL", if pull == 0 { String::new() } else { pull.to_string() })
        .env("ANTHUB_CHECK", check)
        .env("ANTHUB_SHARD", format!("{shard}/{shards}"))
        .env("ANTHUB_SUMMARY", summary);
    shell
}

enum Outcome {
    Exited(ExitStatus),
    Timeout,
    Cancelled,
}

fn supervise(command: &mut Command, until: Instant, tick: &mut impl FnMut() -> Result<bool>) -> Result<Outcome> {
    let mut child = ProcessGroup(command.stdin(Stdio::null()).process_group(0).spawn()?);
    loop {
        if let Some(status) = child.0.try_wait()? {
            return Ok(Outcome::Exited(status));
        }
        if Instant::now() >= until {
            return Ok(Outcome::Timeout);
        }
        if tick()? {
            return Ok(Outcome::Cancelled);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

struct ProcessGroup(Child);

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        let group = format!("-{}", self.0.id());
        let killed = Command::new("/bin/kill").args(["-KILL", "--", &group]).stderr(Stdio::null()).status();
        if !killed.is_ok_and(|status| status.success()) {
            // A group whose processes already exited is not an error.
            if matches!(self.0.try_wait(), Ok(None))
                && let Err(e) = self.0.kill()
            {
                tracing::error!("killing CI process: {e}");
            }
        }
        if let Err(e) = self.0.wait() {
            tracing::error!("waiting for CI process: {e}");
        }
    }
}

pub fn local(connect: &Connect, name: Option<&str>, shard: Option<&str>, list: bool) -> Result<()> {
    let root = Command::new("git").args(["rev-parse", "--show-toplevel"]).output()?;
    ensure!(root.status.success(), "ci run needs a Git working tree");
    let root = std::path::PathBuf::from(String::from_utf8(root.stdout)?.trim_end_matches('\n'));
    let path = root.join(ci_config::PATH);
    let config = match std::fs::symlink_metadata(&path) {
        Ok(meta) => {
            ensure!(meta.is_file(), "{} must be a regular file", path.display());
            let mut bytes = Vec::new();
            File::open(&path)?.take(ci_config::MAX_SIZE as u64 + 1).read_to_end(&mut bytes)?;
            CiConfig::parse(&bytes).with_context(|| format!("reading {}", path.display()))?
        }
        Err(e) if e.kind() == ErrorKind::NotFound => CiConfig::default(),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    if let Some(name) = name {
        ensure!(config.check.contains_key(name), "no check {name:?} in {}", ci_config::PATH);
    }
    let selection = shard.map(parse_shard).transpose()?;
    let repo = connect.repo().unwrap_or_else(|_| root.file_name().unwrap_or_default().to_string_lossy().into_owned());
    let sha = revision(&root, "HEAD")?;
    let base = revision(&root, "refs/remotes/origin/main")?;
    let paths = if list && !base.is_empty() {
        let changes = Command::new("git")
            .current_dir(&root)
            .args(["diff", "--name-only", "-z", "--no-renames", &base, "--"])
            .output()?;
        let untracked = Command::new("git")
            .current_dir(&root)
            .args(["ls-files", "--others", "--exclude-standard", "-z"])
            .output()?;
        let mut paths = git::paths(changes)?;
        paths.extend(git::paths(untracked)?);
        Some(paths)
    } else {
        None
    };
    let dir = tempfile::tempdir()?;
    let mut failed = Vec::new();
    for (check, spec) in config.check.iter().filter(|(check, _)| name.is_none_or(|name| *check == name)) {
        let shards = i64::from(spec.shards);
        if list {
            let skip = if let Some(paths) = &paths { skips(&spec.skip_globs()?, paths) } else { false };
            let suffix = if skip { " [skipped]" } else { "" };
            println!("{check}: {} ({shards} shard{}){suffix}", spec.runner, if shards == 1 { "" } else { "s" });
            continue;
        }
        let range = if let Some((i, n)) = selection {
            ensure!(n == shards, "{check} has {shards} shards, not {n}");
            i..=i
        } else {
            1..=shards
        };
        for i in range {
            let summary = dir.path().join("summary");
            let event = if spec.when == Event::Pull { "pull" } else { "main" };
            let mut shell = shell(&root, &spec.run, &repo, &sha, &base, event, 0, check, i, shards, &summary);
            let label = format!("{check} {i}/{shards}");
            eprintln!("running {label}");
            let result = supervise(&mut shell, Instant::now() + spec.timeout, &mut || Ok(false))?;
            match result {
                Outcome::Exited(status) if status.success() => {}
                Outcome::Exited(status) => failed.push(format!("{label}: {status}")),
                Outcome::Timeout => failed.push(format!("{label}: timed out")),
                Outcome::Cancelled => unreachable!(),
            }
            match std::fs::remove_file(&summary) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    ensure!(failed.is_empty(), "{}", failed.join("; "));
    Ok(())
}

fn parse_shard(text: &str) -> Result<(i64, i64)> {
    let (shard, count) = text.split_once('/').context("a shard is I/N")?;
    let (shard, count) = (shard.parse()?, count.parse()?);
    ensure!((1..=16).contains(&count) && (1..=count).contains(&shard), "a shard is I/N with 1 <= I <= N <= 16");
    Ok((shard, count))
}

fn revision(root: &Path, revision: &str) -> Result<String> {
    let out = Command::new("git").current_dir(root).args(["rev-parse", "--verify", "--quiet", revision]).output()?;
    match out.status.code() {
        Some(0) => Ok(String::from_utf8(out.stdout)?.trim_end().into()),
        Some(1) => Ok(String::new()),
        _ => bail!("git rev-parse: {}", String::from_utf8_lossy(&out.stderr)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn log_heartbeats_do_not_emit_a_split_secret() {
        let redactor = Redactor::new(["test-secret"].into_iter()).unwrap();
        let mut output = Output { file: tempfile::NamedTempFile::new().unwrap(), offset: 0, redactor: &redactor };
        output.file.write_all(b"ready....................test-").unwrap();
        let before = output.take(false).unwrap().0;
        assert!(before.starts_with("ready"));
        output.file.as_file_mut().seek(SeekFrom::End(0)).unwrap();
        output.file.write_all(b"secret\n").unwrap();
        let (after, more) = output.take(true).unwrap();
        assert!(!more);
        assert_eq!(before + &after, "ready....................***\n");
    }
}
