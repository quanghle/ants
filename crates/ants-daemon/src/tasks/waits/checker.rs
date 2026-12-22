//! One loop for the waits the ant declares on its tasks, whatever their number: no timer or task per wait. It takes the
//! ant's parked entries from the dispatcher's reads of the queue ([`Checker::entries`]), and on each change, at the
//! next deadline or check, and as a task they wait on changes in the log, decides each:
//!
//! - **Past its deadline:** it fires `deadline`; a wait on a time fires then as `fired`.
//! - **On a task:** it fires as the task is closed (done or failed), heard from the log by one ordered consumer of the
//!   keys of every task waited on, no polling; it can no longer fire when the log holds no such task, or it is the
//!   waiting task itself.
//! - **On a person or missing input:** only the deadline is checked here. A reply on the attempt's thread
//!   (`waits::prompted`) fires the former as answered; an explicit handoff through the keeper fires the latter.
//! - **On a CI run:** the saved trail `ci-run` run as a watcher runs it, given the wait's reference, every
//!   [`CI_EVERY`], [`CI_SLOWER`] after [`CI_UNCHANGED`] checks finding it running, firing as the run ends with its
//!   conclusion ([`ci_run`]).
//! - **On review:** the review tasks the keeper made of the board's policy, heard from the log as above, firing once
//!   each answering this wait is closed, or one is closed as failed, asking for changes, with every verdict.
//! - **On a pull request:** the saved trail `pr-blocked` run as a watcher runs it, firing as what blocks the pull
//!   request changes, as it closes, and as it merges, but for the task's own, whose merge closes the task
//!   ([`pull_request`]); the ant is told on its thread once, with the last error, as the checks keep failing.
//!
//! A firing is asked of the keeper as the ant under the attempt's fence, while the wait is still the task's
//! (`Attempts::ask_of_wait`). The dispatcher wakes the attempt, except that a command deadline uses the same wake
//! path as a command exit. A firing the keeper did not take is asked again after [`RETRY`].

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ants_proto::{
    DueReason, Link, MAX_TASK_REASON, TASKS_BUCKET, TaskChange, TaskDue, TaskId, WaitKind, WaitOutcome, WaitSpec,
};
use anyhow::{Context as _, Result};
use async_nats::jetstream::{self, kv};
use chrono::{DateTime, TimeDelta, Utc};
use futures::{FutureExt as _, StreamExt as _};
use tokio::sync::watch;

use crate::conditions;
use crate::secrets::redact::Redactor;
use crate::sense::TrailChecks;
use crate::tasks::attempts::{Attempts, Held};

pub mod ci_run;
pub mod pull_request;

/// How often a CI run waited on is checked while it runs, as sense checks a remote condition.
pub const CI_EVERY: Duration = Duration::from_mins(5);
/// How often it is checked once [`CI_UNCHANGED`] checks found it running.
pub const CI_SLOWER: Duration = Duration::from_mins(30);
/// The checks finding a CI run running after which it is checked every [`CI_SLOWER`].
pub const CI_UNCHANGED: u32 = 10;
/// How long a firing the keeper did not take, a read or a watch that failed, waits before it is tried again.
pub const RETRY: Duration = Duration::from_secs(60);
/// The longest one check by a saved trail runs, as the skill's watcher runs `pr-blocked`.
pub const TRAIL_LIMIT: Duration = Duration::from_secs(60);
/// The variable of the ant's environment holding a token that reads a forge, passed to a trail by name when set.
pub const TOKEN_ENV: &str = "FORGEJO_TOKEN";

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
    /// What the waits checked by a saved trail take of the daemon.
    pub remote: Remote<'a>,
}

/// What the waits checked by a saved trail (on a pull request, on a CI run) take of their daemon: what runs the trail,
/// and how its reads run.
#[derive(Clone, Default)]
pub struct Remote<'a> {
    /// What runs saved trails; none where the bus keeps no runs, where no such wait can fire.
    pub(crate) trails: Option<Arc<dyn TrailChecks>>,
    /// The ant's tool allow rules, which the trail's reads run under.
    pub(crate) allow: &'a [String],
    /// Whether the ant's harness runs its tools unasked: then so do the reads, but for a task of untrusted origin.
    pub(crate) unasked: bool,
    /// What the output hides before the task's log keeps it.
    pub(crate) redactor: Redactor,
    /// How many checks of a pull request failing in a row tell the ant, [`pull_request::FAILED_CHECKS`] when none.
    pub(crate) tell_after: Option<u32>,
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
        let fence = due.fence?;
        (due.reason == DueReason::Parked).then(|| Self { task: due.task.clone(), fence, wait })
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
    /// The checks of each pull request waited on, by its URL, that failed in a row, since the last one that did not.
    failing: Vec<(Watched, String, pull_request::Failing)>,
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
    /// The task's pull request merged as the link tells: the link is recorded on the task, then the wait goes as the
    /// look says.
    Recorded(Box<Link>, Box<Look>),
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
            if let Some((keys, _)) = &followed {
                for key in keys {
                    tracing::trace!(target: "ants::task_log_watch", key = key.as_str(), ready = true, "waiting for a task log change");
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
                    if let Some(Ok(entry)) = change {
                        tracing::trace!(target: "ants::task_log_watch", key = entry.key.as_str(), ready = false, "received a task log change");
                    } else {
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
        memory.failing.retain(|(w, _, _)| watched.contains(w));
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
            let (record, look) = match look {
                Look::Recorded(link, look) => (Some(*link), *look),
                look => (None, look),
            };
            let change = match look {
                Look::Fire(outcome) => TaskChange::WaitFired { outcome, output: None, answered_by: None },
                Look::Tell(outcome, output) => {
                    TaskChange::WaitFired { outcome, output: Some(output), answered_by: None }
                }
                Look::Close(reason) => pull_request::closed(reason),
                Look::Recorded(..) => unreachable!("a look records one merge"),
                Look::Waits => {
                    pass.at(wait.wait.deadline);
                    continue;
                }
            };
            self.fire(wait, record, change).await;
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
            WaitKind::Time | WaitKind::Command | WaitKind::Person | WaitKind::Input => Ok(Look::Waits),
            WaitKind::Task => self.on_task(wait, on, pass).await,
            WaitKind::CiRun => crate::sync::boxed(|| self.on_ci_run(wait, on, now, memory, pass)).await,
            WaitKind::PullRequest => crate::sync::boxed(|| self.on_pull_request(wait, now, memory, pass)).await,
            WaitKind::Review => self.on_review(wait, pass).await,
        }
    }

    /// A wait on the reviews of the waiting task: its review children answering this wait, heard from the log, until
    /// each is closed or one asks for changes ([`crate::tasks::reviews::verdict`]).
    async fn on_review(&self, wait: &Watched, pass: &mut Pass) -> Result<Look> {
        let stores = &self.attempts.stores;
        let Some(waiting) = stores.last(&wait.task).await? else { return Ok(Look::Waits) };
        if !waiting.wait.as_ref().is_some_and(|w| w.fence == wait.fence) {
            return Ok(Look::Waits);
        }
        let children = stores.descendants(&wait.task).await?;
        let target = crate::tasks::keeper::forge::review_target(&stores.tasks, &waiting).await?;
        if let Some(board) = stores.board(&wait.task.board()).await?
            && let Some(output) =
                crate::tasks::reviews::verdict_for_target(&waiting, &children, target.as_deref(), &board.reviews)
        {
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

    /// Ask `change` of the attempt of `wait`, its firing or the task's close, as the ant under its attempt's fence, if
    /// it is still the attempt's armed wait.
    async fn fire(&self, wait: &Watched, record: Option<Link>, change: TaskChange) {
        let attempts = self.attempts;
        let Some(held) = self.armed(wait).await else { return };
        let spec = &wait.wait;
        if spec.kind == WaitKind::Command {
            super::command_deadline(attempts, &held).await;
            return;
        }
        // Recorded before the firing or close, so a merge leaves its commits on the task; a record the keeper refuses
        // does not hold the firing back.
        let held = match record {
            Some(link) if attempts.ask(&held, TaskChange::Linked { link: link.clone() }).await.is_some() => {
                let Some(held) = attempts.held(held.due.clone()).await else { return };
                held
            }
            _ => held,
        };
        let name = change.name();
        if attempts.ask_of_wait(&held, change).await.is_some() {
            tracing::info!(task = %wait.task, kind = wait.wait.kind.as_str(), change = name, "a wait fired");
        }
    }

    /// The live attempt `wait` belongs to, while `wait` is still its armed wait.
    async fn armed(&self, wait: &Watched) -> Option<Held> {
        let attempts = self.attempts;
        let due = attempts
            .read_due()
            .await
            .and_then(|due| due.into_iter().find(|d| Watched::of(d).as_ref() == Some(wait)))?;
        let held = attempts.held(due).await?;
        let spec = &wait.wait;
        let armed = held.task().wait.as_ref().is_some_and(|w| {
            let same = w.kind == spec.kind && w.on == spec.on && w.deadline == spec.deadline;
            w.is_armed() && w.fence == held.fence && same
        });
        armed.then_some(held)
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

    /// The memory of the checks of `wait` by a trail: when next, and how many found it unchanged; a new wait's first
    /// check is due `now`.
    fn probe<'m>(wait: &Watched, now: DateTime<Utc>, memory: &'m mut Memory) -> &'m mut (Watched, DateTime<Utc>, u32) {
        let i = match memory.probes.iter().position(|(w, _, _)| w == wait) {
            Some(i) => i,
            None => {
                memory.probes.push((wait.clone(), now, 0));
                memory.probes.len() - 1
            }
        };
        &mut memory.probes[i]
    }

    /// Run the saved trail `name` with `args` through `trails` as a watcher, within [`TRAIL_LIMIT`], its reads as the
    /// ant's in its workdir and environment, held to its allow rules for a task of `untrusted` origin.
    async fn trail(
        &self,
        trails: &dyn TrailChecks,
        name: &str,
        args: serde_json::Value,
        untrusted: bool,
        now: DateTime<Utc>,
    ) -> Result<serde_json::Value> {
        let context = conditions::Context {
            workdir: self.workdir,
            env: self.env,
            allow: self.remote.allow,
            unasked: self.remote.unasked && !untrusted,
            items: None,
            now,
        };
        run_trail(trails, name, args, context).await
    }

    /// Whether [`TOKEN_ENV`] is set for the trail's reads: in the ant's `env` or the daemon's environment.
    fn token(&self) -> bool {
        has_token(self.env)
    }
}

/// A failed check whose shell could not find a command. A trail can recover from such a read.
#[derive(Debug)]
struct MissingCommand;

impl std::fmt::Display for MissingCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("checker command not found")
    }
}

/// Run the saved trail `name` with `args` through `trails` as a watcher, within [`TRAIL_LIMIT`], its reads in `context`.
pub(crate) async fn run_trail(
    trails: &dyn TrailChecks,
    name: &str,
    args: serde_json::Value,
    context: conditions::Context<'_>,
) -> Result<serde_json::Value> {
    let reads = crate::sense::Reads::new(context, None);
    let result = crate::sense::check_trail(trails, name, args, TRAIL_LIMIT, &reads).await;
    if reads.missing_command() { result.context(MissingCommand) } else { result }
}

/// Whether [`TOKEN_ENV`] is set for a trail's reads: in the ant's `env` or the daemon's environment.
pub(crate) fn has_token(env: &BTreeMap<String, String>) -> bool {
    env.contains_key(TOKEN_ENV) || std::env::var_os(TOKEN_ENV).is_some()
}

/// When to check again a wait checked by a trail, `unchanged` checks having found it as it was.
fn next_check(now: DateTime<Utc>, unchanged: u32) -> DateTime<Utc> {
    let every = if unchanged >= CI_UNCHANGED { CI_SLOWER } else { CI_EVERY };
    now + TimeDelta::from_std(every).expect("a bounded interval")
}

/// `output` redacted and made fit for the task's log: control characters but line ends made spaces, cut to
/// [`MAX_TASK_REASON`] characters.
pub(crate) fn fit(output: &str, redactor: &Redactor) -> String {
    let shown: String =
        redactor.redact(output).chars().map(|c| if c.is_control() && c != '\n' { ' ' } else { c }).collect();
    if shown.chars().count() <= MAX_TASK_REASON {
        return shown;
    }
    let mut cut: String = shown.chars().take(MAX_TASK_REASON - 1).collect();
    cut.push('…');
    cut
}

#[cfg(test)]
mod tests;
