//! One loop for the waits the ant declares on its tasks, whatever their number: no timer or task per wait. It takes the
//! ant's parked entries from the dispatcher's reads of the queue ([`Checker::entries`]), and on each change, at the
//! next deadline or check, and as a task they wait on changes in the log, decides each:
//!
//! - **Past its deadline:** it fires `deadline`; a wait on a time fires then as `fired`.
//! - **On a task:** it fires as the task is closed (done or failed), heard from the log by one ordered consumer of the
//!   keys of every task waited on, no polling; it can no longer fire when the log holds no such task, or it is the
//!   waiting task itself.
//! - **On a person:** a message of the person prompting the ant on the attempt's thread fires it as answered
//!   (`waits::prompted`); here, a task assigned to the person among the waiting task's blockers and dotted children
//!   closed since the wait was set fires it, heard from the log as above.
//! - **On a CI run:** a GitHub Actions run named by its URL, checked by the condition checker's `gh` probe
//!   (`crate::conditions`) as sense checks a remote condition, every [`CI_EVERY`], [`CI_SLOWER`] after
//!   [`CI_UNCHANGED`] checks finding it running; it can no longer fire when its reference names no such run.
//! - **On review:** the review tasks the keeper made of the board's policy, heard from the log as above, firing once
//!   each answering this wait is closed, or one is closed as failed, asking for changes, with every verdict.
//! - **On a pull request:** the saved trail `pr-blocked` run as a watcher runs it, firing as what blocks the pull
//!   request changes, as it closes, and as it merges, but for the task's own, whose merge closes the task
//!   ([`pull_request`]).
//!
//! A firing is asked of the keeper as the ant under the attempt's fence (`Attempts::ask`), which the dispatcher then
//! wakes on the attempt's thread. A firing the keeper did not take is asked again after [`RETRY`].

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use ants_proto::{DueReason, TASKS_BUCKET, TaskChange, TaskDue, TaskId, WaitKind, WaitOutcome, WaitSpec};
use anyhow::{Context as _, Result};
use async_nats::jetstream::{self, kv};
use chrono::{DateTime, TimeDelta, Utc};
use futures::{FutureExt as _, StreamExt as _};
use tokio::sync::watch;

use crate::conditions;
use crate::tasks::attempts::Attempts;

pub mod pull_request;

pub use pull_request::PullRequests;

/// How often a CI run waited on is checked while it runs, as sense checks a remote condition.
pub const CI_EVERY: Duration = Duration::from_mins(5);
/// How often it is checked once [`CI_UNCHANGED`] checks found it running.
pub const CI_SLOWER: Duration = Duration::from_mins(30);
/// The checks finding a CI run running after which it is checked every [`CI_SLOWER`].
pub const CI_UNCHANGED: u32 = 10;
/// How long a firing the keeper did not take, a read or a watch that failed, waits before it is tried again.
pub const RETRY: Duration = Duration::from_secs(60);

/// The checker of the waits of one ant's tasks, as its daemon serves it.
pub struct Checker<'a> {
    pub attempts: &'a Attempts<'a>,
    /// The connection the task log is followed on.
    pub js: &'a jetstream::Context,
    /// What the ant holds and is due in the queue, as the dispatcher last read it.
    pub entries: watch::Receiver<Vec<TaskDue>>,
    /// Where the checks' programs run, and their environment: the ant's workdir and `env`.
    pub workdir: &'a Path,
    pub env: &'a BTreeMap<String, String>,
    /// What the waits on pull requests take of the daemon.
    pub pull_requests: PullRequests<'a>,
}

/// A wait the loop watches: its attempt's task and fence, and the wait as the queue names it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Watched {
    task: TaskId,
    fence: u64,
    wait: WaitSpec,
}

impl Watched {
    fn of(due: &TaskDue) -> Option<Self> {
        let wait = due.wait.clone()?;
        let checked = due.reason == DueReason::Parked && wait.kind != WaitKind::Command;
        let fence = due.fence?;
        checked.then(|| Self { task: due.task.clone(), fence, wait })
    }
}

/// What the loop keeps between two passes.
#[derive(Default)]
struct Memory {
    /// The firings asked, not asked again before the time each names.
    asked: Vec<(Watched, DateTime<Utc>)>,
    /// The CI runs and pull requests checked: when next, and how many checks found each unchanged.
    probes: Vec<(Watched, DateTime<Utc>, u32)>,
    /// The output of the last check of each pull request waited on, by its URL.
    seen: Vec<(Watched, String, String)>,
}

/// What one pass decided.
#[derive(Default)]
struct Pass {
    /// The log keys to follow, as filters of the task log's keys.
    follow: BTreeSet<String>,
    /// When to look again, short of a change.
    next: Option<DateTime<Utc>>,
}

impl Pass {
    fn at(&mut self, at: DateTime<Utc>) {
        self.next = Some(self.next.map_or(at, |next| next.min(at)));
    }
}

/// How one wait stands after a look at it.
#[derive(Debug, PartialEq, Eq)]
enum Look {
    /// It fires so.
    Fire(WaitOutcome),
    /// It fires so, with what the check saw.
    Tell(WaitOutcome, String),
    /// The task's pull request merged: the task closes as done, for this reason.
    Close(String),
    /// It waits on.
    Waits,
}

impl Checker<'_> {
    /// Watch the waits until dropped.
    pub async fn run(&self) {
        let mut entries = self.entries.clone();
        let mut memory = Memory::default();
        let mut followed: Option<(BTreeSet<String>, kv::Watch)> = None;
        loop {
            let watched: Vec<Watched> = entries.borrow_and_update().iter().filter_map(Watched::of).collect();
            let mut pass = self.pass(&watched, &mut memory).await;
            let keys = std::mem::take(&mut pass.follow);
            if followed.as_ref().map(|(k, _)| k) != Some(&keys) {
                followed = None;
                if !keys.is_empty() {
                    match self.follow(&keys).await {
                        Ok(watch) => {
                            followed = Some((keys, watch));
                            // A change between the reads and the watch is read again.
                            continue;
                        }
                        Err(e) => {
                            tracing::warn!(error = format!("{e:#}"), "following the tasks waited on in the log");
                            pass.at(Utc::now() + RETRY);
                        }
                    }
                }
            }
            let delay = pass.next.map(|next| (next - Utc::now()).to_std().unwrap_or_default());
            let changed = async {
                match followed.as_mut() {
                    Some((_, watch)) => watch.next().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                result = entries.changed() => {
                    if result.is_err() {
                        // The dispatcher is gone: its daemon is stopping.
                        std::future::pending::<()>().await;
                    }
                }
                () = async { tokio::time::sleep(delay.unwrap_or_default()).await }, if delay.is_some() => {}
                change = changed => {
                    if !matches!(change, Some(Ok(_))) {
                        tracing::debug!("the watch of the tasks waited on ended; following them again");
                        followed = None;
                    }
                    // Changes come in bursts: one pass for all of them.
                    if let Some((_, watch)) = followed.as_mut() {
                        while let Some(Some(Ok(_))) = watch.next().now_or_never() {}
                    }
                }
            }
        }
    }

    /// Look at each wait of `watched`, firing those whose time came.
    async fn pass(&self, watched: &[Watched], memory: &mut Memory) -> Pass {
        let now = Utc::now();
        memory.asked.retain(|(w, _)| watched.contains(w));
        memory.probes.retain(|(w, _, _)| watched.contains(w));
        memory.seen.retain(|(w, _, _)| watched.contains(w));
        let mut pass = Pass::default();
        for wait in watched {
            if let Some((_, again)) = memory.asked.iter().find(|(w, _)| w == wait) {
                pass.at(*again);
                continue;
            }
            let look = match self.look(wait, now, memory, &mut pass).await {
                Ok(look) => look,
                Err(e) => {
                    tracing::warn!(task = %wait.task, error = format!("{e:#}"), "checking a wait; trying again later");
                    pass.at(now + RETRY);
                    Look::Waits
                }
            };
            let change = match look {
                Look::Fire(outcome) => TaskChange::WaitFired { outcome, output: None },
                Look::Tell(outcome, output) => TaskChange::WaitFired { outcome, output: Some(output) },
                Look::Close(reason) => pull_request::closed(reason),
                Look::Waits => {
                    pass.at(wait.wait.deadline);
                    continue;
                }
            };
            self.fire(wait, change).await;
            let again = now + RETRY;
            memory.asked.push((wait.clone(), again));
            pass.at(again);
        }
        pass
    }

    /// How `wait` stands at `now`, the keys of the log it follows and the time of its next check added to `pass`.
    async fn look(&self, wait: &Watched, now: DateTime<Utc>, memory: &mut Memory, pass: &mut Pass) -> Result<Look> {
        if wait.wait.deadline <= now {
            let outcome = if wait.wait.kind == WaitKind::Time { WaitOutcome::Fired } else { WaitOutcome::Deadline };
            return Ok(Look::Fire(outcome));
        }
        let on = wait.wait.on.as_deref().unwrap_or_default();
        match wait.wait.kind {
            WaitKind::Time | WaitKind::Command => Ok(Look::Waits),
            WaitKind::Task => self.on_task(wait, on, pass).await,
            WaitKind::Person => self.on_person(wait, on, pass).await,
            WaitKind::CiRun => Ok(self.on_ci_run(wait, on, now, memory, pass).await),
            WaitKind::PullRequest => Box::pin(self.on_pull_request(wait, now, memory, pass)).await,
            WaitKind::Review => self.on_review(wait, pass).await,
        }
    }

    /// A wait on the reviews of the waiting task: its review children answering this wait, heard from the log, until
    /// each is closed or one asks for changes ([`crate::tasks::reviews::verdict`]).
    async fn on_review(&self, wait: &Watched, pass: &mut Pass) -> Result<Look> {
        let stores = &self.attempts.stores;
        let Some(waiting) = stores.last(&wait.task).await? else { return Ok(Look::Waits) };
        let Some(round) = waiting.wait.as_ref().filter(|w| w.fence == wait.fence).map(|w| w.set_at) else {
            return Ok(Look::Waits);
        };
        let children = stores.descendants(&wait.task).await?;
        if let Some(output) = crate::tasks::reviews::verdict(&wait.task, &children, round) {
            return Ok(Look::Tell(WaitOutcome::Fired, output));
        }
        pass.follow.insert(format!("{}.>", wait.task.key()));
        Ok(Look::Waits)
    }

    /// A wait on the task `on` closing.
    async fn on_task(&self, wait: &Watched, on: &str, pass: &mut Pass) -> Result<Look> {
        let Ok(id) = on.parse::<TaskId>() else { return Ok(Look::Fire(WaitOutcome::CannotFire)) };
        if id == wait.task {
            return Ok(Look::Fire(WaitOutcome::CannotFire));
        }
        let Some(task) = self.attempts.stores.last(&id).await? else {
            return Ok(Look::Fire(WaitOutcome::CannotFire));
        };
        if task.state.is_closed() {
            return Ok(Look::Fire(WaitOutcome::Fired));
        }
        pass.follow.insert(id.key());
        Ok(Look::Waits)
    }

    /// A wait on the person `on`: here, a task assigned to the person among the waiting task's blockers and dotted
    /// children closing since the wait was set.
    async fn on_person(&self, wait: &Watched, on: &str, pass: &mut Pass) -> Result<Look> {
        let stores = &self.attempts.stores;
        let Some(waiting) = stores.last(&wait.task).await? else { return Ok(Look::Waits) };
        let Some(set_at) = waiting.wait.as_ref().filter(|w| w.fence == wait.fence).map(|w| w.set_at) else {
            return Ok(Look::Waits);
        };
        let theirs = |task: &ants_proto::Task| task.assignee.as_ref().is_some_and(|a| a.user().as_str() == on);
        let closed = |task: &ants_proto::Task| task.state.is_closed() && task.updated_at >= set_at;
        for blocker in waiting.blockers() {
            if let Some(task) = stores.last(blocker).await?.filter(|t| theirs(t)) {
                if closed(&task) {
                    return Ok(Look::Fire(WaitOutcome::Fired));
                }
                pass.follow.insert(blocker.key());
            }
        }
        if stores.descendants(&wait.task).await?.iter().any(|t| theirs(t) && closed(t)) {
            return Ok(Look::Fire(WaitOutcome::Fired));
        }
        pass.follow.insert(format!("{}.>", wait.task.key()));
        Ok(Look::Waits)
    }

    /// A wait on the CI run `on`, checked when its time comes.
    async fn on_ci_run(
        &self,
        wait: &Watched,
        on: &str,
        now: DateTime<Utc>,
        memory: &mut Memory,
        pass: &mut Pass,
    ) -> Look {
        let Some((repo, run)) = github_run(on) else { return Look::Fire(WaitOutcome::CannotFire) };
        let i = match memory.probes.iter().position(|(w, _, _)| w == wait) {
            Some(i) => i,
            None => {
                memory.probes.push((wait.clone(), now, 0));
                memory.probes.len() - 1
            }
        };
        let (_, next, unchanged) = &mut memory.probes[i];
        if *next <= now {
            let at = conditions::Run { workdir: self.workdir, env: self.env };
            match conditions::workflow_completed(&repo, run, at).await {
                Ok(true) => return Look::Fire(WaitOutcome::Fired),
                Ok(false) => *unchanged = unchanged.saturating_add(1),
                Err(e) => tracing::debug!(task = %wait.task, run = on, error = format!("{e:#}"), "checking a CI run"),
            }
            let every = if *unchanged >= CI_UNCHANGED { CI_SLOWER } else { CI_EVERY };
            *next = now + TimeDelta::from_std(every).expect("a bounded interval");
        }
        pass.at(*next);
        Look::Waits
    }

    /// Ask `change` of the attempt of `wait`, its firing or the task's close, as the ant under its attempt's fence, if
    /// it is still the attempt's armed wait.
    async fn fire(&self, wait: &Watched, change: TaskChange) {
        let attempts = self.attempts;
        let Some(due) =
            attempts.read_due().await.and_then(|due| due.into_iter().find(|d| Watched::of(d).as_ref() == Some(wait)))
        else {
            return;
        };
        let Some(held) = attempts.held(due).await else { return };
        let armed = held.task().wait.as_ref().is_some_and(|w| w.is_armed() && w.fence == held.fence);
        let name = change.name();
        if armed && attempts.ask(&held, change).await.is_some() {
            tracing::info!(task = %wait.task, kind = wait.wait.kind.as_str(), change = name, "a wait fired");
        }
    }

    /// Follow the keys of the task log matching `filters`, as a signal to look again.
    async fn follow(&self, filters: &BTreeSet<String>) -> Result<kv::Watch> {
        let log = self.js.get_key_value(TASKS_BUCKET).await.context("opening the task log")?;
        #[expect(
            clippy::disallowed_methods,
            reason = "a signal to read the tasks again by direct gets, its values unread"
        )]
        let watch = log.watch_many(filters.iter().cloned()).await.context("watching the task log")?;
        Ok(watch)
    }
}

/// The repository and run of a GitHub Actions run named by its URL, `https://github.com/OWNER/REPO/actions/runs/ID`,
/// with or without its scheme, and whatever follows the id (`/job/N`, `/attempts/N`, a query).
pub fn github_run(on: &str) -> Option<(String, u64)> {
    let rest = on.trim();
    let rest = rest.strip_prefix("https://").or_else(|| rest.strip_prefix("http://")).unwrap_or(rest);
    let rest = rest.strip_prefix("github.com/")?;
    let path = rest.split(['?', '#']).next()?;
    let parts: Vec<&str> = path.split('/').collect();
    let [owner, repo, "actions", "runs", id, ..] = parts.as_slice() else { return None };
    let name = |part: &str| {
        !part.is_empty()
            && !part.starts_with('-')
            && part.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
    };
    if !name(owner) || !name(repo) {
        return None;
    }
    let run = id.parse::<u64>().ok().filter(|run| *run > 0)?;
    Some((format!("{owner}/{repo}"), run))
}

#[cfg(test)]
mod tests;
