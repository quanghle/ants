//! The waits of the ant's live attempts as its daemon watches them (requirements ants-r0ilb.43 and .14), with no
//! model, every check by the daemon's condition checker (`crate::conditions`) that sense's reminders and watchers use
//! too, outside sense's triggers and their bound.
//!
//! The wait on background commands (kind `command`): with nothing declared at a turn's end and commands of the turn
//! still running, the daemon parks the task on them itself, as the ant (requirement ants-r0ilb.11), and has the pool
//! watch them ([`Pool::watch_background`]). The wait fires as they end: on the turn the harness then runs of its own,
//! whose message carries their exit status where the harness reports one (Claude Code, Codex), with no wake of its
//! own; else on the pool's eviction tick seeing them gone, waking the ant on the attempt's thread. A harness stopped
//! while they run (a restart, an eviction, the daemon gone) fails the wait (`cannot_fire`) and wakes the ant, saying
//! so. The pool watches the commands from the moment the daemon reads them at the turn's end (`watch`), before the
//! wait is recorded: how they end, told before the wait's record exists, is held and fires the wait once it does
//! (`Watching::arm`), so a stop meanwhile is never taken for their end. A wait of this kind the ant declares with
//! `task_wait` is watched the same way from the end of the turn (`declared`), on the commands its `on` names. The turn's
//! end carries what it left running, read while the turn held the harness: a harness stopped before the end is handled
//! killed those commands, which fails the wait rather than reading as nothing running (`Left::Killed`). The
//! dispatcher leaves the fired waits of this kind to this module ([`is_watched_here`]).
//!
//! One loop ([`checker::Checker`]) checks every armed wait's deadline, including command waits the pool did not see.
//! Past the deadline a wait fires `deadline` (a wait on a time fires then). A command deadline wakes the ant through
//! this module, like a command exit. A person answering on the attempt's thread, or the board's owner for
//! them, fires its wait `answered` as the answer prompts the ant (`prompted`), no wake following. A wait on missing input fires only when supplied
//! explicitly through the keeper or at its deadline. Every other firing is woken by the dispatcher on the
//! attempt's thread, a wait that can no longer fire at once; a wait's wake replaces the wake of the wait before it under
//! the same attempt while that one still waits in the ant's queue ([`wake_id`], [`replaced_wake`]).
//!
//! An ant woken by something other than its wait may set another in its place. The one replaced fires no more: each
//! firing is asked only while the wait it was read with is the task's (`Attempts::ask_of_wait`), and a wait the daemon
//! sets itself never takes the place of one the ant set meanwhile.
//!
//! [`Pool::watch_background`]: crate::pool::Pool::watch_background

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use ants_client::tasks::TaskHistory;
use ants_proto::{
    DueReason, Task, TaskChange, TaskDue, TaskId, ThreadId, UserId, Wait, WaitKind, WaitOutcome, WaitSpec,
};
use chrono::{TimeDelta, Utc};
use serde::Deserialize;

use super::attempts::{Attempts, Event, Events, Held, asked_since, fit};
use super::note::TURN_END_RULE;
use crate::harness::Background;
use crate::pool::{BackgroundEnd, BackgroundTell};
use crate::sync::MutexExt as _;

pub mod checker;

/// How long a wait on background commands lasts when the pool keeps an idle harness for them as long as they run.
const COMMAND_WAIT_MAX: TimeDelta = TimeDelta::days(1);

/// How long a wait the ant declares lasts when it names no deadline, by kind: the `[waits]` table of the config file.
/// A wait on a time names its deadline; one on background commands lasts the ant's `prompt_timeout`
/// ([`Deadlines::with_command`]), as long as the pool keeps an idle harness for them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Deadlines {
    /// A wait on another task closing, and on the reviews of the board's review policy.
    #[serde(deserialize_with = "ants_proto::duration::deserialize")]
    pub task: Duration,
    /// A wait on a pull request.
    #[serde(deserialize_with = "ants_proto::duration::deserialize")]
    pub pull_request: Duration,
    /// A wait on a CI run ending.
    #[serde(deserialize_with = "ants_proto::duration::deserialize")]
    pub ci_run: Duration,
    /// A wait on a person answering or on missing input.
    #[serde(deserialize_with = "ants_proto::duration::deserialize")]
    pub person: Duration,
    /// A wait on background commands: not of the table, but the ant's `prompt_timeout`.
    #[serde(skip)]
    pub command: Duration,
}

impl Default for Deadlines {
    fn default() -> Self {
        Self {
            task: Duration::from_hours(72),
            pull_request: Duration::from_hours(72),
            ci_run: Duration::from_hours(2),
            person: Duration::from_hours(24),
            command: super::attempts::COMMAND_WAIT,
        }
    }
}

impl Deadlines {
    /// How long a wait of `kind` lasts when it names no deadline; None for one that must name it, on a time.
    pub fn of(&self, kind: WaitKind) -> Option<TimeDelta> {
        let wait = match kind {
            WaitKind::Task | WaitKind::Review => self.task,
            WaitKind::PullRequest => self.pull_request,
            WaitKind::CiRun => self.ci_run,
            WaitKind::Person | WaitKind::Input => self.person,
            WaitKind::Command => self.command,
            WaitKind::Time => return None,
        };
        TimeDelta::from_std(wait).ok()
    }

    /// A wait on background commands lasting `prompt_timeout` when set, else 24 h, at most a day: as long as the
    /// daemon's own wait on them, and the pool's keeping of their idle harness.
    #[must_use]
    pub fn with_command(self, prompt_timeout: Option<Duration>) -> Self {
        let command = prompt_timeout.unwrap_or(super::attempts::COMMAND_WAIT).min(super::attempts::COMMAND_WAIT);
        Self { command, ..self }
    }

    /// Refuse a table whose wait would be over at once.
    pub fn validate(&self) -> anyhow::Result<()> {
        let named = [("task", self.task), ("pull_request", self.pull_request), ("ci_run", self.ci_run)];
        for (key, wait) in named.into_iter().chain([("person", self.person)]) {
            if wait.is_zero() {
                anyhow::bail!("[waits] {key} is 0; a wait lasts some time");
            }
        }
        Ok(())
    }
}

/// The id of the wake of the wait `wait` of `task` under the attempt of fence `fence`: one per wait, whichever part
/// of the daemon sends it, the same across restarts and machines.
pub fn wake_id(task: &TaskId, fence: u64, wait: &Wait) -> String {
    debug_assert_eq!(fence, wait.fence);
    wait.wake_id(task)
}

/// The id of the wake of the wait that fired last before the task's current one was set, under the attempt of fence
/// `fence`, which the current one's wake replaces while it still waits in the ant's queue; none when no wait of the
/// attempt fired before. A wait replaced while armed never fired, so it has no wake.
pub fn replaced_wake(history: &TaskHistory, fence: u64) -> Option<String> {
    let mut changes = history.events.iter().rev().filter(|(_, e)| e.fence == Some(fence));
    changes.find(|(_, e)| matches!(e.change, TaskChange::WaitSet { .. }))?;
    changes.find(|(_, e)| matches!(e.change, TaskChange::WaitFired { .. } | TaskChange::InputSupplied { .. }))?;
    changes.find_map(|(seq, event)| match &event.change {
        TaskChange::WaitSet { wait } => {
            let revision = (wait.kind == WaitKind::Input).then_some(*seq);
            Some(Wait::wake_id_for(&history.task.id, fence, event.at, revision))
        }
        _ => None,
    })
}

/// Whether the wait of `task` fired as the person waited on answered, the answer being the ant's prompt: the dispatcher
/// sends no wake for it.
pub fn answered(task: &Task) -> bool {
    task.wait.as_ref().and_then(|w| w.fired.as_ref()).is_some_and(|f| f.outcome == WaitOutcome::Answered)
}

/// Whether the fired wait of `due` is woken by this module, or by the harness's own turn, not by the dispatcher.
pub fn is_watched_here(due: &TaskDue) -> bool {
    due.reason == DueReason::WaitFired && due.wait.as_ref().is_some_and(|w| w.kind == WaitKind::Command)
}

/// The pool's watch of the background commands a turn of `thread` left running, kept before the wait on them is
/// recorded: how they end, as the pool tells it, is held until [`Watching::arm`] gives the wait's token.
pub(super) struct Watching(Arc<Mutex<Arming>>);

/// Where a [`Watching`] stands.
enum Arming {
    /// The wait is not recorded yet; how the commands ended, if the pool told it already.
    Unarmed(Option<BackgroundEnd>),
    /// The wait's record has this token (the stream sequence of its record): ends are sent as
    /// [`Event::Background`].
    Armed(u64),
}

impl Watching {
    /// A watch already told `end`, for commands whose harness is gone: the wait on them fires so once recorded.
    pub(super) fn told(end: BackgroundEnd) -> Self {
        Self(Arc::new(Mutex::new(Arming::Unarmed(Some(end)))))
    }

    /// The wait on the commands is recorded under `token`: how they ended, if the pool told it meanwhile.
    fn arm(&self, token: u64) -> Option<BackgroundEnd> {
        let mut arming = self.0.locked();
        match *arming {
            Arming::Unarmed(Some(end)) => Some(end),
            _ => {
                *arming = Arming::Armed(token);
                None
            }
        }
    }
}

/// What a turn left running in the background, as its end is handled.
pub(super) enum Left {
    /// These commands still run in the thread's live harness, which the pool watches as given.
    Running(Vec<Background>, Watching),
    /// None runs: the turn left none, or they ended.
    Nothing,
    /// The turn left these running, and its harness was stopped since, killing them.
    Killed(Vec<Background>),
}

/// Have the pool watch the background commands the last turn of `thread` left running, those `on` names (all when it
/// names none of them): `turn` is what the turn's end said runs, read while the turn held the harness numbered
/// `harness`, which tells what that harness killed when it was stopped since, a new one perhaps started on the thread.
pub(super) fn watch(
    attempts: &Attempts<'_>,
    thread: &ThreadId,
    turn: &[Background],
    harness: u64,
    on: Option<&str>,
) -> Left {
    let (watching, tell) = watching(&attempts.events, thread);
    match attempts.pool.watch_background(thread, harness, |left| named(on, left), tell) {
        Some(left) if left.is_empty() => Left::Nothing,
        Some(left) => Left::Running(left, watching),
        None => match named(on, turn.to_vec()) {
            killed if killed.is_empty() => Left::Nothing,
            killed => Left::Killed(killed),
        },
    }
}

/// Of `background`, the commands `on` names: by their process id, as the daemon's own wait does ([`on_text`]), or by a
/// part of their command line; all of them when `on` is none. The whole line is read only when no shortened one holds
/// `on`: the shell an agent's command runs in holds the text of all it starts.
fn named(on: Option<&str>, background: Vec<Background>) -> Vec<Background> {
    let Some(on) = on.map(str::trim).filter(|on| !on.is_empty()) else { return background };
    let picked = |names: &dyn Fn(&Background) -> bool| -> Vec<Background> {
        background.iter().filter(|b| names(b)).cloned().collect()
    };
    let short = picked(&|b| b.command.contains(on) || on.contains(&pid_text(b)));
    if !short.is_empty() {
        return short;
    }
    // Windows tells the paths of executables, not command lines, so nothing there says which one `on` names.
    if cfg!(windows) {
        return background;
    }
    picked(&|b| b.command_line().contains(on))
}

/// The turn on the thread of `held`, parked, ended leaving `turn` running in the harness numbered `harness`: when the
/// ant's wait is on background commands, have the pool watch those it names from now, firing it as they end or their
/// harness stops; at once when the harness was stopped since the turn ended, killing them, or when none of them is seen
/// running, which the wake says rather than that they ended, but for those the daemon named by process id.
pub(super) async fn declared(attempts: &Attempts<'_>, held: &Held, turn: &[Background], harness: u64) {
    let Some(token) = armed_on_commands(held) else { return };
    let on = held.task().wait.as_ref().and_then(|w| w.on.clone());
    let task = &held.task().id;
    match watch(attempts, &held.thread, turn, harness, on.as_deref()) {
        Left::Running(background, watching) => {
            // The wait is recorded already: from now on its ends are sent under its token.
            if let Some(end) = watching.arm(token) {
                background_ended(attempts, &held.thread, token, end).await;
                return;
            }
            let watched = on_text(&background);
            tracing::info!(%task, thread = %held.thread, watched, "watching the background commands of a declared wait");
        }
        Left::Nothing if on.as_deref().is_some_and(|on| on.contains(PID)) => {
            background_ended(attempts, &held.thread, token, BackgroundEnd::Ended).await;
        }
        Left::Nothing => end_wait(attempts, &held.thread, token, WaitOutcome::CannotFire, unseen_text).await,
        Left::Killed(_) => background_ended(attempts, &held.thread, token, BackgroundEnd::Stopped).await,
    }
}

/// A watch of the background commands of `thread` not yet armed, and what the pool tells of their end: held until
/// armed, then sent to `events` under the wait's token.
fn watching(events: &Events, thread: &ThreadId) -> (Watching, BackgroundTell) {
    let arming = Arc::new(Mutex::new(Arming::Unarmed(None)));
    let (kept, events, thread) = (arming.clone(), events.clone(), thread.clone());
    let tell: BackgroundTell = Arc::new(move |end| {
        let mut arming = kept.locked();
        match *arming {
            Arming::Armed(token) => events.send(Event::Background { thread: thread.clone(), token, end }),
            Arming::Unarmed(ref mut told) => *told = told.or(Some(end)),
        }
    });
    (Watching(arming), tell)
}

/// Park `held` on `background`, the commands its turn left running, which the pool watches as `watching`.
pub(super) async fn park(attempts: &Attempts<'_>, held: &Held, background: &[Background], watching: Watching) {
    let wait_for = TimeDelta::from_std(attempts.command_wait).unwrap_or(COMMAND_WAIT_MAX).min(COMMAND_WAIT_MAX);
    let wait = WaitSpec { kind: WaitKind::Command, on: Some(on_text(background)), deadline: Utc::now() + wait_for };
    let Some(token) = attempts.ask_of_wait(held, TaskChange::WaitSet { wait }).await else { return };
    tracing::info!(task = %held.task().id, thread = %held.thread, "nothing declared: parked on the turn's background commands");
    // They ended, or the harness stopped, while the wait was being recorded.
    if let Some(end) = watching.arm(token) {
        background_ended(attempts, &held.thread, token, end).await;
    }
}

/// The harness of `thread` started a turn of its own at `at`: fire the attempt's wait on background commands, if one
/// was set before, with no wake, the turn being the ant's prompt.
pub(super) async fn own_turn(attempts: &Attempts<'_>, thread: &ThreadId, at: SystemTime) {
    let Some(held) = attempts.held_on(thread).await else { return };
    if armed_on_commands(&held).is_none() || declared_since(&held, at) {
        return;
    }
    if attempts
        .ask_of_wait(&held, TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None })
        .await
        .is_some()
    {
        tracing::info!(task = %held.task().id, %thread, "the background commands waited on ended: a turn of the harness's own");
    }
}

/// The background work watched under `token` on `thread` ended as `end` says: fire the wait it is the one of, if it
/// is still armed, and wake the ant.
pub(super) async fn background_ended(attempts: &Attempts<'_>, thread: &ThreadId, token: u64, end: BackgroundEnd) {
    match end {
        BackgroundEnd::Ended => end_wait(attempts, thread, token, WaitOutcome::Fired, ended_text).await,
        BackgroundEnd::Stopped => end_wait(attempts, thread, token, WaitOutcome::CannotFire, stopped_text).await,
    }
}

/// End the wait on background commands recorded under `token` on `thread` as `outcome`, if it is still armed, and wake
/// the ant with `text`.
async fn end_wait(
    attempts: &Attempts<'_>,
    thread: &ThreadId,
    token: u64,
    outcome: WaitOutcome,
    text: fn(&Held) -> String,
) {
    let Some(held) = attempts.held_on(thread).await else { return };
    if armed_on_commands(&held) != Some(token) {
        return;
    }
    finish_command_wait(attempts, &held, token, outcome, text).await;
}

/// The daemon running the harness of `held`'s wait on background commands is gone: fail the wait and wake the ant.
pub(super) async fn harness_gone(attempts: &Attempts<'_>, held: &Held) {
    let Some(token) = armed_on_commands(held) else { return };
    finish_command_wait(attempts, held, token, WaitOutcome::CannotFire, stopped_text).await;
}

/// The deadline passed before a wait on background commands reported an end.
pub(super) async fn command_deadline(attempts: &Attempts<'_>, held: &Held) {
    let Some(token) = armed_on_commands(held) else { return };
    finish_command_wait(attempts, held, token, WaitOutcome::Deadline, deadline_text).await;
}

async fn finish_command_wait(
    attempts: &Attempts<'_>,
    held: &Held,
    token: u64,
    outcome: WaitOutcome,
    text: fn(&Held) -> String,
) {
    if attempts.ask_of_wait(held, TaskChange::WaitFired { outcome, output: None, answered_by: None }).await.is_some() {
        wake(attempts, held, token, &text(held)).await;
    }
}

/// A message from `from` prompts the ant on `thread` at `at`: fire the attempt's wait on that person, if one was set
/// there before, as answered, with no wake, the message being the ant's prompt. The board's owner answers a wait on
/// anyone of the board so, the firing naming who answered. A message published before the wait was set answers none.
pub(super) async fn prompted(
    attempts: &Attempts<'_>,
    thread: &ThreadId,
    from: &UserId,
    at: SystemTime,
    published: SystemTime,
) {
    let Some(held) = attempts.held_on(thread).await else { return };
    let Some(on) = held
        .task()
        .wait
        .as_ref()
        .filter(|w| w.is_armed() && w.fence == held.fence && w.kind == WaitKind::Person)
        .and_then(|w| w.on.clone())
    else {
        return;
    };
    let answered_by = if on == from.as_str() {
        None
    } else if owns_board(attempts, held.task(), from).await {
        Some(from.clone())
    } else {
        return;
    };
    let Some((seq, set)) = last_wait_set(&held) else { return };
    if asked_since(set, at) {
        return;
    }
    match attempts.stores.record_time(&held.task().id, *seq).await {
        Ok(Some(set_at)) if published > set_at => {}
        Ok(_) => return,
        Err(error) => {
            tracing::warn!(task = %held.task().id, %error, "reading when the person wait was set");
            return;
        }
    }
    let change = TaskChange::WaitFired { outcome: WaitOutcome::Answered, output: None, answered_by };
    if attempts.ask_of_wait(&held, change).await.is_some() {
        tracing::info!(task = %held.task().id, %thread, %from, %on, "the person waited on, or the board's owner, answered");
    }
}

/// Whether `from` owns the board of `task`.
async fn owns_board(attempts: &Attempts<'_>, task: &Task, from: &UserId) -> bool {
    match attempts.stores.board(&task.id.board()).await {
        Ok(board) => board.is_some_and(|b| b.owner == *from),
        Err(e) => {
            tracing::warn!(task = %task.id, error = format!("{e:#}"), "reading the task's board");
            false
        }
    }
}

/// With `publish = "draft-pr"`, the daemon opened or updated the pull request at `url` of `thread`'s branch: link it to
/// the task of the live attempt there as its result, unless it is already, so a wait on the task's own pull request
/// checks it and its merge closes the task ([`checker::pull_request`]).
pub(super) async fn published(attempts: &Attempts<'_>, thread: &ThreadId, url: &str) {
    let Some(held) = attempts.held_on(thread).await else { return };
    if checker::pull_request::is_result(held.task(), url) {
        return;
    }
    let link = checker::pull_request::link(url);
    if attempts.ask(&held, TaskChange::Linked { link }).await.is_some() {
        tracing::info!(task = %held.task().id, %thread, url, "linked the pull request opened as the task's result");
    }
}

async fn wake(attempts: &Attempts<'_>, held: &Held, token: u64, text: &str) {
    let task = held.task();
    let Some(wait) = task.wait.as_ref() else { return };
    let id = wake_id(&task.id, held.fence, wait);
    let replaces = replaced_wake(&held.history, held.fence);
    tracing::debug!(task = %task.id, token, wake = id, "waking the ant: its wait on background commands ended");
    match attempts.wakes.wake_replacing(&id, held.thread.clone(), text, replaces.as_deref()).await {
        Ok(thread) => {
            tracing::info!(task = %held.task().id, %thread, "woke the ant: its wait on background commands ended");
        }
        Err(e) => {
            tracing::warn!(task = %held.task().id, error = %e, "waking the ant: its wait on background commands ended");
        }
    }
}

/// Whether the ant set `held`'s wait at `at` or later, as in the turn a message or the harness started then, whose
/// event is handled only now. The daemon's own wait is of a turn that ended before, whatever its time: the ends of turns
/// are handled in the order of the other events.
fn declared_since(held: &Held, at: SystemTime) -> bool {
    let own = held.task().wait.as_ref().and_then(|w| w.on.as_deref()).is_some_and(|on| on.contains(PID));
    !own && last_wait_set(held).is_some_and(|(_, event)| asked_since(event, at))
}

fn last_wait_set(held: &Held) -> Option<&(u64, ants_proto::TaskEvent)> {
    held.history.events.iter().rev().find(|(_, e)| matches!(e.change, TaskChange::WaitSet { .. }))
}

/// The stream sequence of the record of `held`'s wait on background commands, while it is armed.
fn armed_on_commands(held: &Held) -> Option<u64> {
    let wait = held.task().wait.as_ref()?;
    if !wait.is_armed() || wait.kind != WaitKind::Command || wait.fence != held.fence {
        return None;
    }
    let set = held.history.events.iter().rev().find(|(_, e)| matches!(e.change, TaskChange::WaitSet { .. }));
    set.map(|(seq, _)| *seq)
}

/// What opens the process id of a command in [`on_text`].
const PID: &str = "(pid ";

fn pid_text(background: &Background) -> String {
    format!("{PID}{})", background.pid)
}

/// What a wait on `background` is on: each command, with its process id.
fn on_text(background: &[Background]) -> String {
    let commands: Vec<String> = background.iter().map(|b| format!("{} {}", b.command.trim(), pid_text(b))).collect();
    fit(&commands.join("; "))
}

fn waited_on(held: &Held) -> String {
    held.task().wait.as_ref().and_then(|w| w.on.clone()).unwrap_or_else(|| "background commands".to_owned())
}

/// The wake of an attempt whose background commands ended with no turn of the harness's own telling how.
fn ended_text(held: &Held) -> String {
    let task = held.task();
    format!(
        "[ants] The background commands task {} waited on ended: {}. The harness reported no exit status; their output \
         tells how they ended. The attempt goes on.\n\n{TURN_END_RULE}",
        task.id,
        waited_on(held)
    )
}

/// The wake of an attempt waiting on background commands none of which was seen running as the turn ended.
fn unseen_text(held: &Held) -> String {
    let task = held.task();
    format!(
        "[ants] Task {} waited on a background command the daemon does not see running: {}. It may have ended already, \
         run under another name, or run unseen; its output tells. If it still runs, wait on it by a part of its command \
         line, or on a time. The attempt goes on.\n\n{TURN_END_RULE}",
        task.id,
        waited_on(held)
    )
}

/// The wake of an attempt whose harness stopped while its background commands ran.
fn stopped_text(held: &Held) -> String {
    let task = held.task();
    format!(
        "[ants] The harness running the background commands task {} waited on was stopped while they ran, killing \
         them: {}. The wait failed, and their end will not be known; run them again if still needed. The attempt goes \
         on.\n\n{TURN_END_RULE}",
        task.id,
        waited_on(held)
    )
}

fn deadline_text(held: &Held) -> String {
    format!(
        "[ants] Task {}'s wait on background commands reached its deadline: {}. No exit status was reported. \
         Check the command's output before retrying. The attempt goes on.\n\n{TURN_END_RULE}",
        held.task().id,
        waited_on(held)
    )
}

#[cfg(test)]
mod tests;
