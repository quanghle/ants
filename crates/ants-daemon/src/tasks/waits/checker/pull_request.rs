//! The wait on a pull request (requirements ants-r0ilb.13 to .15): the saved trail `pr-blocked`
//! (contrib/skills/ants-pr-watch) run as a watcher runs it, its reads in the ant's workdir under the ant's allow rules
//! (unasked on a harness running its tools so), every [`CI_EVERY`] and [`CI_SLOWER`] after [`CI_UNCHANGED`] checks
//! finding it unchanged, as a CI run is checked. A GitHub pull request is read through `gh`, a Forgejo one through its
//! API, with the token in the ant's [`TOKEN_ENV`] when set.
//!
//! The wait names the pull request by its URL, or none for the task's own: the latest linked as the task's result
//! ([`Link::PullRequest`]), which the daemon links as it opens one with `publish = "draft-pr"`; until one is linked the
//! wait follows the task in the log. The first check sets what later ones are compared with; then:
//!
//! - **What blocks it changing** (the trail's output differing) fires the wait, the output going with the firing to the
//!   ant's wake.
//! - **Merged**, a pull request linked as the task's result closes the task as done with the merged commit, under the
//!   attempt's fence, with no turn (choice C4 of ants-h38qy), unless the task's acceptance asks for work after the
//!   merge ([`after_merge`]): then, and for a pull request not the task's result, the merge fires the wait.
//! - **Closed** without a merge fires the wait.
//!
//! A check that fails (`gh` signed out, the server unreachable, no trail `pr-blocked` saved) fires nothing, as a
//! watcher's; the deadline still does. A URL of neither forge, or a daemon that runs no trails, can never fire it.

use std::sync::Arc;
use std::time::Duration;

use ants_proto::{Link, MAX_TASK_REASON, Resolution, Task, TaskChange, WaitOutcome};
use anyhow::{Result, bail};
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};

use super::{CI_EVERY, CI_SLOWER, CI_UNCHANGED, Checker, Look, Memory, Pass, Watched};
use crate::conditions;
use crate::secrets::redact::Redactor;
use crate::sense::TrailChecks;

/// The saved trail a wait on a pull request runs.
pub const TRAIL: &str = "pr-blocked";
/// The longest one check of it runs, as the skill's watcher runs it.
pub const TRAIL_LIMIT: Duration = Duration::from_secs(60);
/// The variable of the ant's environment holding a token that reads a Forgejo repository, passed to the trail by name.
pub const TOKEN_ENV: &str = "FORGEJO_TOKEN";

/// What a wait on a pull request takes of its daemon: what runs the trail, and how its reads run.
#[derive(Clone, Default)]
pub struct PullRequests<'a> {
    /// What runs saved trails; none where the bus keeps no runs, where no wait on a pull request can fire.
    pub(crate) trails: Option<Arc<dyn TrailChecks>>,
    /// The ant's tool allow rules, which the trail's reads run under.
    pub(crate) allow: &'a [String],
    /// Whether the ant's harness runs its tools unasked: then so do the reads, but for a task of untrusted origin.
    pub(crate) unasked: bool,
    /// What the output hides before the task's log keeps it.
    pub(crate) redactor: Redactor,
}

/// The forge a pull request is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Forge {
    /// github.com, read through `gh`.
    GitHub,
    /// Any other host, its API under `/api/v1`, read with `curl`.
    Forgejo,
}

/// A pull request as a wait names it by its URL: `https://github.com/OWNER/REPO/pull/N` or
/// `https://HOST/OWNER/REPO/pulls/N` (Forgejo), whatever follows the number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRef {
    forge: Forge,
    /// `https://HOST`, lowercased.
    origin: String,
    repo: String,
    number: u64,
}

impl PullRef {
    pub fn parse(url: &str) -> Option<Self> {
        let url = url.trim();
        let (scheme, rest) = url.split_once("://")?;
        if !matches!(scheme, "https" | "http") {
            return None;
        }
        let path = rest.split(['?', '#']).next()?;
        let mut parts = path.split('/');
        let host = parts.next()?.to_ascii_lowercase();
        let host_ok = !host.is_empty()
            && !host.starts_with(['-', '.', ':'])
            && host.chars().all(|c| c.is_ascii_alphanumeric() || "-.:".contains(c));
        let (Some(owner), Some(repo), Some(kind), Some(number)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return None;
        };
        let forge = match (host.as_str(), kind) {
            ("github.com" | "www.github.com", "pull") => Forge::GitHub,
            ("github.com" | "www.github.com", _) | (_, "pull") => return None,
            (_, "pulls") => Forge::Forgejo,
            _ => return None,
        };
        let number = number.parse::<u64>().ok().filter(|n| *n > 0)?;
        (host_ok && name(owner) && name(repo)).then(|| {
            let host = if forge == Forge::GitHub { "github.com".to_owned() } else { host };
            Self { forge, origin: format!("{scheme}://{host}"), repo: format!("{owner}/{repo}"), number }
        })
    }

    /// The trail's args for it, naming [`TOKEN_ENV`] for a Forgejo one when `token`.
    pub fn args(&self, token: bool) -> Value {
        match self.forge {
            Forge::GitHub => json!({"pr": self.number, "repo": self.repo}),
            Forge::Forgejo if token => json!({
                "pr": self.number, "repo": self.repo, "api": format!("{}/api/v1", self.origin), "token_env": TOKEN_ENV,
            }),
            Forge::Forgejo => json!({"pr": self.number, "repo": self.repo, "api": format!("{}/api/v1", self.origin)}),
        }
    }
}

/// Whether `part` names an owner or repository as a command may carry it: no shell, no option.
fn name(part: &str) -> bool {
    !part.is_empty()
        && !part.starts_with(['-', '.'])
        && part.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
}

/// How a pull request stands, as the trail tells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Open,
    Merged,
    Closed,
}

/// One check's result as the wait reads it: the trail's `output`, its `state` and, merged, its `commit`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen {
    pub output: String,
    pub state: State,
    pub commit: Option<String>,
}

impl Seen {
    /// The trail's result `{"output": str, "done": bool, "state": str, "commit": str|null}`; a trail saved before it
    /// told its state is read from its output and `done`.
    pub fn read(result: &Value) -> Result<Self> {
        let Some(output) = result.get("output").and_then(Value::as_str) else {
            bail!("the trail returned no output");
        };
        let done = result.get("done").and_then(Value::as_bool).unwrap_or_default();
        let state = match result.get("state").and_then(Value::as_str) {
            Some("open") => State::Open,
            Some("merged") => State::Merged,
            Some("closed") => State::Closed,
            Some(other) => bail!("the trail told the state {other:?}"),
            None if !done => State::Open,
            None if output.trim_end().ends_with(" is merged") => State::Merged,
            None => State::Closed,
        };
        let commit = result.get("commit").and_then(Value::as_str).filter(|c| !c.is_empty() && c.len() <= 64);
        let commit = commit.filter(|c| c.chars().all(|c| c.is_ascii_hexdigit())).map(str::to_owned);
        Ok(Self { output: output.trim_end().to_owned(), state, commit })
    }
}

/// Whether `acceptance` asks for work after the merge: it says "after the merge", "after merging", "after merge" or
/// "post-merge", in any case (choice C4 of ants-h38qy).
pub fn after_merge(acceptance: &str) -> bool {
    let text = acceptance.to_lowercase();
    ["after the merge", "after merging", "after merge", "post-merge"].iter().any(|said| text.contains(said))
}

/// The URL of the pull request a wait on `on` names for `task`: `on`, else the latest linked as its result.
pub fn waited_on(task: &Task, on: Option<&str>) -> Option<String> {
    on.map(str::to_owned).or_else(|| {
        task.links.iter().rev().find_map(|link| match link {
            Link::PullRequest { url, .. } => Some(url.clone()),
            _ => None,
        })
    })
}

/// Whether the pull request at `url` is linked to `task` as its result: the same pull request, whatever its URL's form.
pub fn is_result(task: &Task, url: &str) -> bool {
    let pull = PullRef::parse(url);
    task.links.iter().any(|link| match link {
        Link::PullRequest { url: linked, .. } => {
            linked.trim() == url.trim() || pull.is_some() && PullRef::parse(linked) == pull
        }
        _ => false,
    })
}

/// The link naming the pull request at `url` as a task's result.
pub fn link(url: &str) -> Link {
    let number = PullRef::parse(url).map(|pull| pull.number);
    Link::PullRequest { url: url.trim().to_owned(), number }
}

/// `output` redacted and made fit for the task's log: control characters but line ends made spaces, cut to
/// [`MAX_TASK_REASON`] characters.
fn fit(output: &str, redactor: &Redactor) -> String {
    let shown: String =
        redactor.redact(output).chars().map(|c| if c.is_control() && c != '\n' { ' ' } else { c }).collect();
    if shown.chars().count() <= MAX_TASK_REASON {
        return shown;
    }
    let mut cut: String = shown.chars().take(MAX_TASK_REASON - 1).collect();
    cut.push('…');
    cut
}

impl Checker<'_> {
    /// A wait on a pull request, checked when its time comes.
    pub(super) async fn on_pull_request(
        &self,
        wait: &Watched,
        now: DateTime<Utc>,
        memory: &mut Memory,
        pass: &mut Pass,
    ) -> Result<Look> {
        let Some(task) = self.attempts.stores.last(&wait.task).await? else { return Ok(Look::Waits) };
        let Some(url) = waited_on(&task, wait.wait.on.as_deref()) else {
            // The task's own, none linked yet: the link is heard from the log.
            pass.follow.insert(wait.task.key());
            return Ok(Look::Waits);
        };
        let Some(pull) = PullRef::parse(&url) else {
            let why = format!("{url} is no pull request of GitHub (/pull/N) or Forgejo (/pulls/N)");
            return Ok(Look::Tell(WaitOutcome::CannotFire, why));
        };
        let Some(trails) = self.pull_requests.trails.as_deref() else {
            let why = "this daemon runs no trails, and a pull request is checked by the trail pr-blocked".to_owned();
            return Ok(Look::Tell(WaitOutcome::CannotFire, why));
        };
        let i = match memory.probes.iter().position(|(w, _, _)| w == wait) {
            Some(i) => i,
            None => {
                memory.probes.push((wait.clone(), now, 0));
                memory.probes.len() - 1
            }
        };
        if memory.probes[i].1 > now {
            pass.at(memory.probes[i].1);
            return Ok(Look::Waits);
        }
        let look = match self.pull_request(trails, &pull, task.untrusted, now).await {
            Ok(seen) => decide(wait, &task, &url, seen, &mut memory.seen, &self.pull_requests.redactor),
            Err(e) => {
                tracing::debug!(task = %wait.task, %url, error = format!("{e:#}"), "checking a pull request");
                None
            }
        };
        if let Some(look) = look {
            return Ok(look);
        }
        let (_, next, unchanged) = &mut memory.probes[i];
        *unchanged = unchanged.saturating_add(1);
        let every = if *unchanged >= CI_UNCHANGED { CI_SLOWER } else { CI_EVERY };
        *next = now + TimeDelta::from_std(every).expect("a bounded interval");
        pass.at(*next);
        Ok(Look::Waits)
    }

    /// Run the trail on `pull` as a watcher, its reads as the ant's, held to its allow rules for a task of untrusted
    /// origin.
    async fn pull_request(
        &self,
        trails: &dyn TrailChecks,
        pull: &PullRef,
        untrusted: bool,
        now: DateTime<Utc>,
    ) -> Result<Seen> {
        let config = &self.pull_requests;
        let token = self.env.contains_key(TOKEN_ENV) || std::env::var_os(TOKEN_ENV).is_some();
        let context = conditions::Context {
            workdir: self.workdir,
            env: self.env,
            allow: config.allow,
            unasked: config.unasked && !untrusted,
            items: None,
            now,
        };
        let reads = crate::sense::Reads { context, thread: None };
        let result = crate::sense::check_trail(trails, TRAIL, pull.args(token), TRAIL_LIMIT, &reads).await?;
        Seen::read(&result)
    }
}

/// What `seen`, a check of the pull request at `url`, decides of `wait` of `task`, with `last` the output of each
/// pull request's last check: None while it stands as the last check saw it, the first check setting that.
fn decide(
    wait: &Watched,
    task: &Task,
    url: &str,
    seen: Seen,
    last: &mut Vec<(Watched, String, String)>,
    redactor: &Redactor,
) -> Option<Look> {
    let output = fit(&seen.output, redactor);
    match seen.state {
        State::Merged if is_result(task, url) && !after_merge(&task.acceptance) => {
            let reason = match &seen.commit {
                Some(commit) => format!("pull request {url} merged as commit {commit}"),
                None => format!("pull request {url} merged"),
            };
            Some(Look::Close(reason))
        }
        State::Merged | State::Closed => Some(Look::Tell(WaitOutcome::Fired, output)),
        State::Open => match last.iter_mut().find(|(w, at, _)| w == wait && at == url) {
            Some((_, _, before)) if *before != output => Some(Look::Tell(WaitOutcome::Fired, output)),
            Some(_) => None,
            None => {
                last.push((wait.clone(), url.to_owned(), output));
                None
            }
        },
    }
}

/// The close of a task whose pull request merged, as the ant under its attempt's fence.
pub(super) fn closed(reason: String) -> TaskChange {
    TaskChange::Closed { resolution: Resolution::Done, reason }
}

#[cfg(test)]
mod tests;
