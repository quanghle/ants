//! The waits of the ant's live attempts as its daemon watches them. Today the wait on background commands (kind
//! `command`): with nothing declared at a turn's end and commands of the turn still running, the daemon parks the task
//! on them itself, as the ant (requirement ants-r0ilb.11), and has the pool watch them ([`Pool::watch_background`]).
//! The wait fires as they end: on the turn the harness then runs of its own, whose message carries their exit status
//! where the harness reports one (Claude Code, Codex), with no wake of its own; else on the pool's eviction tick seeing
//! them gone, waking the ant on the attempt's thread. A harness stopped while they run (a restart, an eviction, the
//! daemon gone) fails the wait (`cannot_fire`) and wakes the ant, saying so. The dispatcher leaves the fired waits of
//! this kind to this module ([`is_watched_here`]).
//!
//! [`Pool::watch_background`]: crate::pool::Pool::watch_background

use ants_proto::{DueReason, TaskChange, TaskDue, ThreadId, WaitKind, WaitOutcome, WaitSpec};
use chrono::{TimeDelta, Utc};

use super::attempts::{Attempts, Held, fit};
use super::note::TURN_END_RULE;
use crate::harness::Background;
use crate::pool::BackgroundEnd;

// TODO(ants-rb3tm.8): the waits on a task, a pull request, a CI run, a person and a time, watched here through the
// condition checker (`crate::sense::scheduler::conditions`), with their deadlines.

/// How long a wait on background commands lasts when the pool keeps an idle harness for them as long as they run.
const COMMAND_WAIT_MAX: TimeDelta = TimeDelta::days(1);

/// Whether the fired wait of `due` is woken by this module, or by the harness's own turn, not by the dispatcher.
pub fn is_watched_here(due: &TaskDue) -> bool {
    due.reason == DueReason::WaitFired && due.wait.as_ref().is_some_and(|w| w.kind == WaitKind::Command)
}

/// Park `held` on `background`, the commands its turn left running, and have the pool watch them.
pub(super) async fn park(attempts: &Attempts<'_>, held: &Held, background: &[Background]) {
    let wait_for = TimeDelta::from_std(attempts.command_wait).unwrap_or(COMMAND_WAIT_MAX).min(COMMAND_WAIT_MAX);
    let wait = WaitSpec { kind: WaitKind::Command, on: Some(on_text(background)), deadline: Utc::now() + wait_for };
    let Some(token) = attempts.ask(held, TaskChange::WaitSet { wait }).await else { return };
    tracing::info!(task = %held.task().id, thread = %held.thread, "nothing declared: parked on the turn's background commands");
    if !attempts.pool.watch_background(&held.thread, token, attempts.events.background_tell()) {
        // They ended, or the harness stopped, between the read and the watch.
        let end = if attempts.pool.background_of(&held.thread).is_empty() {
            BackgroundEnd::Ended
        } else {
            BackgroundEnd::Stopped
        };
        background_ended(attempts, &held.thread, token, end).await;
    }
}

/// The harness of `thread` started a turn of its own: fire the attempt's wait on background commands, if any, with no
/// wake, the turn being the ant's prompt.
pub(super) async fn own_turn(attempts: &Attempts<'_>, thread: &ThreadId) {
    let Some(held) = attempts.held_on(thread).await else { return };
    if armed_on_commands(&held).is_none() {
        return;
    }
    if attempts.ask(&held, TaskChange::WaitFired { outcome: WaitOutcome::Fired }).await.is_some() {
        tracing::info!(task = %held.task().id, %thread, "the background commands waited on ended: a turn of the harness's own");
    }
}

/// The background work watched under `token` on `thread` ended as `end` says: fire the wait it is the one of, if it
/// is still armed, and wake the ant.
pub(super) async fn background_ended(attempts: &Attempts<'_>, thread: &ThreadId, token: u64, end: BackgroundEnd) {
    let Some(held) = attempts.held_on(thread).await else { return };
    if armed_on_commands(&held) != Some(token) {
        return;
    }
    let outcome = match end {
        BackgroundEnd::Ended => WaitOutcome::Fired,
        BackgroundEnd::Stopped => WaitOutcome::CannotFire,
    };
    if attempts.ask(&held, TaskChange::WaitFired { outcome }).await.is_none() {
        return;
    }
    let text = match end {
        BackgroundEnd::Ended => ended_text(&held),
        BackgroundEnd::Stopped => stopped_text(&held),
    };
    wake(attempts, &held, token, &text).await;
}

/// The daemon running the harness of `held`'s wait on background commands is gone: fail the wait and wake the ant.
pub(super) async fn harness_gone(attempts: &Attempts<'_>, held: &Held) {
    let Some(token) = armed_on_commands(held) else { return };
    if attempts.ask(held, TaskChange::WaitFired { outcome: WaitOutcome::CannotFire }).await.is_some() {
        wake(attempts, held, token, &stopped_text(held)).await;
    }
}

async fn wake(attempts: &Attempts<'_>, held: &Held, token: u64, text: &str) {
    let id = format!("task:{}:{}:command:{token}", held.task().id, held.fence);
    match attempts.wakes.wake(&id, held.thread.clone(), text).await {
        Ok(thread) => {
            tracing::info!(task = %held.task().id, %thread, "woke the ant: its wait on background commands ended");
        }
        Err(e) => {
            tracing::warn!(task = %held.task().id, error = %e, "waking the ant: its wait on background commands ended");
        }
    }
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

/// What a wait on `background` is on: each command, with its process id.
fn on_text(background: &[Background]) -> String {
    let commands: Vec<String> = background.iter().map(|b| format!("{} (pid {})", b.command.trim(), b.pid)).collect();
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

#[cfg(test)]
mod tests;
