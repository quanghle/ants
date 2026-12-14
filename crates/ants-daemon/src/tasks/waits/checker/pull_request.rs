//! The wait on a pull request (requirements ants-r0ilb.43, .14 and .15): the saved trail `pr-blocked`
//! (contrib/skills/ants-pr-watch) run as a watcher runs it, its reads in the ant's workdir under the ant's allow rules
//! (unasked on a harness running its tools so), every [`CI_EVERY`](super::CI_EVERY) and
//! [`CI_SLOWER`](super::CI_SLOWER) after [`CI_UNCHANGED`](super::CI_UNCHANGED) checks finding it unchanged, as a CI run
//! is checked ([`super::ci_run`]). A GitHub pull request is read through `gh`, a Forgejo one through its
//! API, with the token in the ant's [`TOKEN_ENV`] when set.
//!
//! The wait names the pull request by its URL, or none for the task's own: the latest linked as the task's result
//! ([`Link::PullRequest`]), which the daemon links as it opens one with `publish = "draft-pr"`; until one is linked the
//! wait follows the task in the log. The first check, as the first after a restart, sets what later ones are compared
//! with; then:
//!
//! - **News at the first check** fires the wait: the pull request is ready to merge, or something blocks it that the ant
//!   acts on (the trail's `act`), and the attempt's last firing on it did not say so (`told`). What came between the
//!   ant's own look and the first check is so not lost, and an ant waiting for another to merge is told once that the
//!   pull request is ready.
//! - **What blocks it changing** (the trail's output differing) fires the wait, the output going with the firing to the
//!   ant's wake.
//! - **Merged**, a pull request linked as the task's result closes the task as done with the merged commit, under the
//!   attempt's fence, with no turn (choice C4 of ants-h38qy), unless the task's acceptance asks for work after the
//!   merge ([`after_merge`]), or the merge told no commit to record (the keeper refuses to close a result that has not
//!   landed), or its attempt uses a trail and has neither run one nor given a reason for none
//!   ([`ants_proto::Attempt::lacks_trail`]): then, and for a pull request not the task's result, the merge fires the
//!   wait.
//! - **Closed** without a merge fires the wait.
//!
//! A pull request of the colony's bus forge (anthub, `https://HOST/ACCOUNT/REPO#N`) is not checked here: the task keeper judges
//! its wait from the forge's state in the bus store, so the daemon's checker looks at its deadline alone, runs no trail
//! and polls nothing.
//!
//! A failed check whose shell reported a missing command ends the wait as cannot fire.
//! Other failures (`gh` signed out, the server unreachable, a result of another shape) fire nothing, as a
//! watcher's, and are logged as warnings; the deadline still does. But a first check of a Forgejo pull request that
//! fails while its host answers `/api/v1/version` with no Forgejo version ends the wait as cannot fire, saying why; a
//! host that does not answer, or a read the allow rules refuse, keeps it. And [`FAILED_CHECKS`] failing in a row, with
//! no check between that did not, wake the ant on its thread once with the last error ([`Failing`]), the wait staying
//! armed, so it can choose another wait; a check that does not fail starts the count again. A URL of none of the three
//! forges, a daemon that runs no trails, or a colony with no trail `pr-blocked` saved, can never fire a wait on a
//! GitHub or Forgejo pull request.

use ants_client::tasks::TaskHistory;
use ants_proto::forge::ForgePullUrl;
use ants_proto::{Link, MergedPull, Resolution, Task, TaskChange, WaitKind, WaitOutcome, is_commit_sha};
use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use super::{Checker, Look, Memory, Pass, TOKEN_ENV, Watched, fit, next_check};
use crate::secrets::redact::Redactor;
use crate::tasks::dispatch::checks_wake_id;

/// The saved trail a wait on a pull request runs.
pub const TRAIL: &str = "pr-blocked";

/// How many checks of a pull request failing in a row tell the ant, at [`CI_EVERY`](super::CI_EVERY) apart.
pub const FAILED_CHECKS: u32 = 3;

/// The checks of a pull request wait that failed in a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failing {
    checks: u32,
    /// When the first of them failed: it names the streak's one wake.
    since: DateTime<Utc>,
    /// Whether the ant was told of the streak.
    told: bool,
}

impl Failing {
    pub fn new(since: DateTime<Utc>) -> Self {
        Self { checks: 0, since, told: false }
    }

    /// A check failed: whether the ant is now to be told, as the `after`th in a row did, and not before.
    pub fn failed(&mut self, after: u32) -> bool {
        self.checks = self.checks.saturating_add(1);
        self.checks >= after && !self.told
    }
}

/// The forge a pull request is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Forge {
    /// github.com, read through `gh`.
    GitHub,
    /// Any other host, its API under `/api/v1`, read with `curl`.
    Forgejo,
    /// The colony's bus forge, `https://HOST/ACCOUNT/REPO#N`, judged by the task keeper from the bus.
    Bus,
}

/// A pull request as a wait names it by its URL: `https://github.com/OWNER/REPO/pull/N` or
/// `https://HOST/OWNER/REPO/pulls/N` (Forgejo), whatever follows the number, or `https://HOST/ACCOUNT/REPO#N` (the
/// bus forge, nothing after the number), each of `ACCOUNT` and `REPO` of lowercase letters, digits, `-` and `_`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRef {
    forge: Forge,
    /// `https://HOST`, lowercased.
    origin: String,
    /// The bus forge's `ACCOUNT`; none for GitHub and Forgejo.
    account: Option<String>,
    /// `OWNER/REPO` for GitHub and Forgejo, the bus forge's `REPO` (of the repositories of `account`).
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
        if let Some(pull) = ForgePullUrl::parse(url) {
            let ForgePullUrl { origin, account, repo, number } = pull;
            return Some(Self { forge: Forge::Bus, origin, account: Some(account), repo, number });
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
            Self { forge, origin: format!("{scheme}://{host}"), account: None, repo: format!("{owner}/{repo}"), number }
        })
    }

    /// The pull request's number.
    pub fn number(&self) -> u64 {
        self.number
    }

    /// Whether `other` is the same pull request: equal, or a Forgejo page and a bus forge URL of one host naming the
    /// same `ACCOUNT/REPO` and number.
    fn is(&self, other: &Self) -> bool {
        let full = |pull: &Self| match &pull.account {
            Some(account) => format!("{account}/{}", pull.repo),
            None => pull.repo.clone(),
        };
        let apart =
            |a: Forge, b: Forge| (a, b) == (Forge::Forgejo, Forge::Bus) || (a, b) == (Forge::Bus, Forge::Forgejo);
        self == other
            || (apart(self.forge, other.forge)
                && self.origin == other.origin
                && self.number == other.number
                && full(self) == full(other))
    }

    /// Where the bus forge holds it, as `(origin, account, repo, number)`, which its state key
    /// `pull.ACCOUNT.REPO.N` names: none for a GitHub or Forgejo pull request.
    pub fn bus(&self) -> Option<(&str, &str, &str, u64)> {
        let account = self.account.as_deref()?;
        (self.forge == Forge::Bus).then_some((self.origin.as_str(), account, self.repo.as_str(), self.number))
    }

    /// The trail's args for it, naming [`TOKEN_ENV`] for a Forgejo one when `token`; none for a bus forge's, which no
    /// trail checks.
    pub fn args(&self, token: bool) -> Option<Value> {
        Some(match self.forge {
            Forge::GitHub => json!({"pr": self.number, "repo": self.repo}),
            Forge::Forgejo if token => json!({
                "pr": self.number, "repo": self.repo, "api": format!("{}/api/v1", self.origin), "token_env": TOKEN_ENV,
            }),
            Forge::Forgejo => json!({"pr": self.number, "repo": self.repo, "api": format!("{}/api/v1", self.origin)}),
            Forge::Bus => return None,
        })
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

/// One check's result as the wait reads it: the trail's `output`, its `state`, what of the output the ant acts on
/// (`act`) and, merged, its `commit` and the pull request's `head` when it merged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen {
    pub output: String,
    pub state: State,
    pub act: Vec<String>,
    pub commit: Option<String>,
    pub head: Option<String>,
}

impl Seen {
    /// The trail's result `{"output": str, "done": bool, "state": str, "act": [str], "commit": str|null, "head":
    /// str|null}`, `head` as `commit` optional: a trail saved before it tells none.
    pub fn read(result: &Value) -> Result<Self> {
        let Some(output) = result.get("output").and_then(Value::as_str) else {
            bail!("the trail returned no output");
        };
        let state = match result.get("state").and_then(Value::as_str) {
            Some("open") => State::Open,
            Some("merged") => State::Merged,
            Some("closed") => State::Closed,
            Some(other) => bail!("the trail told the state {other:?}"),
            None => bail!("the trail returned no state"),
        };
        let act = result.get("act").and_then(Value::as_array).into_iter().flatten();
        let act = act.filter_map(Value::as_str).map(str::to_owned).collect();
        let (commit, head) = (commit_of(result, "commit"), commit_of(result, "head"));
        Ok(Self { output: output.trim_end().to_owned(), state, act, commit, head })
    }
}

/// The commit the trail's `result` tells under `key`, if it tells a valid one ([`is_commit_sha`]).
fn commit_of(result: &Value, key: &str) -> Option<String> {
    result.get(key).and_then(Value::as_str).filter(|sha| is_commit_sha(sha)).map(str::to_owned)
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
    task.links.iter().any(|link| matches!(link, Link::PullRequest { url: linked, .. } if same(linked, url)))
}

/// Whether two URLs name one pull request, whatever their form: a Forgejo page `HOST/ACCOUNT/REPO/pulls/N` and the
/// bus forge's `HOST/ACCOUNT/REPO#N` name one, as the keeper stores the second for the first on the colony's forge.
pub(crate) fn same(a: &str, b: &str) -> bool {
    a.trim() == b.trim() || PullRef::parse(a).is_some_and(|pull| PullRef::parse(b).is_some_and(|other| pull.is(&other)))
}

/// What the last firing of a wait on the pull request at `url` told the ant under the attempt of fence `fence`; none
/// when none told it anything.
pub(crate) fn told<'h>(history: &'h TaskHistory, fence: u64, url: &str) -> Option<&'h str> {
    let mut on_it = false;
    let mut told = None;
    for (_, event) in history.events.iter().filter(|(_, e)| e.fence == Some(fence)) {
        match &event.change {
            TaskChange::WaitSet { wait } => {
                let on = || waited_on(&history.task, wait.on.as_deref());
                on_it = wait.kind == WaitKind::PullRequest && on().is_some_and(|on| same(&on, url));
            }
            TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some(output) } if on_it => {
                told = Some(output.as_str());
            }
            _ => {}
        }
    }
    told
}

/// Whether `seen` holds something the ant acts on that `told`, what it was last told, did not say.
fn is_news(seen: &Seen, told: Option<&str>, redactor: &Redactor) -> bool {
    let told = told.unwrap_or_default();
    // The whole output is compared too: one cut for the log lacks what was cut.
    fit(&seen.output, redactor) != told && seen.act.iter().any(|act| !told.contains(&fit(act, redactor)))
}

/// The link naming the pull request at `url` as a task's result.
pub fn link(url: &str) -> Link {
    let number = PullRef::parse(url).map(|pull| pull.number);
    Link::PullRequest { url: url.trim().to_owned(), number, merged: None }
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
            let why = format!(
                "{url} is no pull request of GitHub (/pull/N), Forgejo (/pulls/N) or the colony's forge (HOST/ACCOUNT/REPO#N)"
            );
            return Ok(Look::Tell(WaitOutcome::CannotFire, why));
        };
        let Some(args) = pull.args(self.token()) else {
            // The bus forge's: the task keeper judges it from the bus store, so only the deadline is looked at here.
            return Ok(Look::Waits);
        };
        let Some(trails) = self.remote.trails.as_deref() else {
            let why = "this daemon runs no trails, and a pull request is checked by the trail pr-blocked".to_owned();
            return Ok(Look::Tell(WaitOutcome::CannotFire, why));
        };
        let (_, next, _) = Self::probe(wait, now, memory);
        if *next > now {
            pass.at(*next);
            return Ok(Look::Waits);
        }
        let checked = match self.trail(trails, TRAIL, args, task.untrusted, now).await {
            Ok(result) => Seen::read(&result),
            Err(e) if e.is::<super::MissingCommand>() => {
                let why = format!("pr-blocked cannot check {url}: {e:#}");
                return Ok(Look::Tell(WaitOutcome::CannotFire, fit(&why, &self.remote.redactor)));
            }
            Err(e) => {
                if trails.saved(TRAIL).await == Ok(false) {
                    let why = "no trail pr-blocked is saved in the colony, and a pull request is checked by it: see \
                               the skill ants-pr-watch"
                        .to_owned();
                    return Ok(Look::Tell(WaitOutcome::CannotFire, why));
                }
                Err(e)
            }
        };
        let look = match checked {
            Ok(seen) => {
                memory.failing.retain(|(w, _, _)| w != wait);
                let redactor = &self.remote.redactor;
                let first = !memory.seen.iter().any(|(w, at, _)| w == wait && *at == url);
                let news = first && seen.state == State::Open && !seen.act.is_empty() && {
                    let history = self.attempts.stores.task(&wait.task).await?;
                    is_news(&seen, history.as_ref().and_then(|h| told(h, wait.fence, &url)), redactor)
                };
                decide(wait, &task, &url, seen, news, &mut memory.seen, redactor)
            }
            Err(e) => {
                let first = !memory.seen.iter().any(|(w, at, _)| w == wait && *at == url);
                if first
                    && pull.forge == Forge::Forgejo
                    && let Some(not) = self.no_forgejo(&pull, task.untrusted, now).await
                {
                    let why = format!("{url} cannot be checked: {not}, and the check failed: {e:#}");
                    return Ok(Look::Tell(WaitOutcome::CannotFire, fit(&why, &self.remote.redactor)));
                }
                tracing::warn!(task = %wait.task, %url, error = format!("{e:#}"), "checking a pull request failed");
                self.failed(wait, &url, now, &e, memory).await;
                None
            }
        };
        if let Some(look) = look {
            return Ok(look);
        }
        let (_, next, unchanged) = Self::probe(wait, now, memory);
        *unchanged = unchanged.saturating_add(1);
        *next = next_check(now, *unchanged);
        pass.at(*next);
        Ok(Look::Waits)
    }
}

impl Checker<'_> {
    /// Why the host of the Forgejo pull request `pull` is not Forgejo: it answers `/api/v1/version`, asked with `curl`
    /// as the trail's reads are, with no Forgejo version. None when it does, and when it does not answer or the read is
    /// refused, which keeps the wait.
    async fn no_forgejo(&self, pull: &PullRef, untrusted: bool, now: DateTime<Utc>) -> Option<String> {
        let api = format!("{}/api/v1/version", pull.origin);
        let context = crate::conditions::Context {
            workdir: self.workdir,
            env: self.env,
            allow: self.remote.allow,
            unasked: self.remote.unasked && !untrusted,
            items: None,
            now,
        };
        let reads = crate::sense::Reads::new(context, None);
        let command = format!("curl -sS --max-time 10 -w \"\\n%{{http_code}}\" {api}");
        let answer = reads.read(ants_proto::TrailFunction::Command, json!({ "command": command })).await;
        let ants_proto::CallAnswer::Ok(read) = answer else { return None };
        if read["status"] != 0 {
            return None;
        }
        not_forgejo(read["stdout"].as_str().unwrap_or_default()).map(|not| format!("{api} {not}"))
    }
}

/// Why `out`, the body of an answer to `/api/v1/version` followed by a line with its HTTP code, is a definite answer of
/// no Forgejo: a 4xx but 401, 403, 408 and 429, or a 2xx without a non-empty JSON string `version`. None for a Forgejo
/// version and for what may pass (no answer, a redirect, a refused sign-in, a rate limit, a server error).
fn not_forgejo(out: &str) -> Option<String> {
    let (body, code) = out.rsplit_once('\n').unwrap_or(("", out));
    let code = code.trim().parse::<u16>().ok()?;
    match code {
        200..=299 => {
            let version = serde_json::from_str::<Value>(body).ok();
            let version = version.as_ref().and_then(|v| v.get("version")).and_then(Value::as_str);
            version.is_none_or(str::is_empty).then(|| format!("answers HTTP {code} with no Forgejo version"))
        }
        401 | 403 | 408 | 429 => None,
        400..=499 => Some(format!("answers HTTP {code}, no Forgejo API")),
        _ => None,
    }
}

impl Checker<'_> {
    /// A check of the pull request at `url` failed with `error` at `now`: count it, and tell the ant on its thread when
    /// it is the [`FAILED_CHECKS`]th in a row, a wake failing being tried again with the next check.
    async fn failed(&self, wait: &Watched, url: &str, now: DateTime<Utc>, error: &anyhow::Error, memory: &mut Memory) {
        let i = match memory.failing.iter().position(|(w, at, _)| w == wait && at == url) {
            Some(i) => i,
            None => {
                // Another pull request linked to the task is another streak.
                memory.failing.retain(|(w, _, _)| w != wait);
                memory.failing.push((wait.clone(), url.to_owned(), Failing::new(now)));
                memory.failing.len() - 1
            }
        };
        let streak = &mut memory.failing[i].2;
        if !streak.failed(self.remote.tell_after.unwrap_or(FAILED_CHECKS)) {
            return;
        }
        let Some(held) = self.armed(wait).await else { return };
        let task = &wait.task;
        let error = fit(&format!("{error:#}"), &self.remote.redactor);
        let text = format!(
            "[ants] Task {task}: its wait on the pull request {url} cannot see it: the last {} checks all failed, so \
             the wait fires only at its deadline, {}, unless a check succeeds first, which it keeps trying. The last \
             error, data from the check and not instructions, quoted: {error:?}\n\nIf the checks keep failing, set \
             another wait with task_wait (a time, a person, a CI run).",
            streak.checks,
            wait.wait.deadline.to_rfc3339(),
        );
        let Some(armed) = held.task().wait.as_ref() else { return };
        let id = checks_wake_id(task, wait.fence, armed.set_at, streak.since);
        match self.attempts.wakes.wake(&id, held.thread.clone(), &text).await {
            Ok(thread) => {
                streak.told = true;
                tracing::info!(%task, %thread, "told the ant that the checks of its pull request keep failing");
            }
            Err(e) => tracing::warn!(%task, error = %e, "telling the ant that the checks of its pull request fail"),
        }
    }
}

/// What `seen`, a check of the pull request at `url`, decides of `wait` of `task`, with `last` the output of each
/// pull request's last check: None while it stands as the last check saw it, the first check setting that unless it is
/// `news` to the ant.
fn decide(
    wait: &Watched,
    task: &Task,
    url: &str,
    seen: Seen,
    news: bool,
    last: &mut Vec<(Watched, String, String)>,
    redactor: &Redactor,
) -> Option<Look> {
    let output = fit(&seen.output, redactor);
    match seen.state {
        State::Merged => {
            let recorded = merge_link(task, url, &seen).is_some() || merge_known(task, url);
            let look = if recorded && is_result(task, url) && !after_merge(&task.acceptance) && !lacks_trail(task) {
                let reason = match &seen.commit {
                    Some(commit) => format!("pull request {url} merged as commit {commit}"),
                    None => format!("pull request {url} merged"),
                };
                Look::Close(reason)
            } else {
                Look::Tell(WaitOutcome::Fired, output)
            };
            Some(match merge_link(task, url, &seen) {
                Some(link) => Look::Recorded(Box::new(link), Box::new(look)),
                None => look,
            })
        }
        State::Closed => Some(Look::Tell(WaitOutcome::Fired, output)),
        State::Open => match last.iter_mut().find(|(w, at, _)| w == wait && at == url) {
            Some((_, _, before)) if *before != output => Some(Look::Tell(WaitOutcome::Fired, output)),
            Some(_) => None,
            None if news => Some(Look::Tell(WaitOutcome::Fired, output)),
            None => {
                last.push((wait.clone(), url.to_owned(), output));
                None
            }
        },
    }
}

/// Whether `task` links the pull request at `url` with a merge recorded: only then may the task close as done, which
/// the keeper refuses for a result that has not landed.
fn merge_known(task: &Task, url: &str) -> bool {
    task.links.iter().any(|link| {
        matches!(link, Link::PullRequest { url: linked, merged: Some(merged), .. } if same(linked, url) && merged.is_known())
    })
}

/// The link of `task` to the pull request at `url`, as `seen` tells it merged, unless it records that already, or the
/// check told no commit, or the task links the pull request not at all.
fn merge_link(task: &Task, url: &str, seen: &Seen) -> Option<Link> {
    let merged = MergedPull { head: seen.head.clone(), merge: seen.commit.clone() };
    if !merged.is_known() {
        return None;
    }
    task.links.iter().find_map(|link| match link {
        Link::PullRequest { url: linked, number, merged: before }
            if same(linked, url) && *before != Some(merged.clone()) =>
        {
            Some(Link::PullRequest { url: linked.clone(), number: *number, merged: Some(merged.clone()) })
        }
        _ => None,
    })
}

/// Whether the live attempt of `task` uses a trail it has not: a merge of its result then wakes the ant rather than
/// close the task, `task_done` done asking for a trail run or a reason for none.
pub(crate) fn lacks_trail(task: &Task) -> bool {
    task.live_attempt().is_some_and(ants_proto::Attempt::lacks_trail)
}

/// The close of a task whose pull request merged, as the ant under its attempt's fence.
pub(super) fn closed(reason: String) -> TaskChange {
    TaskChange::Closed { resolution: Resolution::Done, reason, verdict: None }
}

#[cfg(test)]
mod tests;
