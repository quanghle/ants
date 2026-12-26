//! The attempts of a daemon's ant as the daemon keeps them alive and ends them (requirements ants-r0ilb.9 to .12 and
//! .23). An attempt lives while the daemon that started it holds its prompt, a background command of its session or
//! an armed wait for it; the daemon learns of each end from what it already hears, with no timer per attempt: a turn
//! ending ([`Event::TurnEnded`]), a message of the thread that can never be answered ([`Event::Gone`]),
//! a message prompting the ant ([`Event::Prompted`]), the background
//! work a wait is on ending or its harness stopping ([`Event::Background`], [`super::waits`]), and the pull request the
//! daemon opens for the thread's branch ([`Event::Published`]), linked as the task's result.
//!
//! At a turn's end on a thread with a live attempt of the ant, nothing more is needed when the ant declared during the
//! turn (`task_done`, `task_release`: no live attempt is left; `task_wait`: the task is parked, a wait on background
//! commands watched from the turn's end, or its wait fired already, which the wait's request, made after the turn's
//! prompt, tells). A fired review wait takes precedence over an earlier turn's end while its own wake has yet to
//! run. Nor is anything needed of a turn prompted before the live attempt started, as its request tells:
//! the turn was of an attempt before, which it ended, and the same ant took the task up again on the same thread. With nothing declared, the daemon records the thread's branch, then parks the
//! task on the background commands the turn left running, as the ant ([`super::waits`]), failing that wait at once
//! when their harness was stopped since; with none running, it prompts the ant once more, naming the task, the rule
//! and the three tools, and a second such ending marks the task stalled (choice C3 of ants-h38qy). The one more prompt
//! is noted in the task's log under the attempt's fence ([`REMINDED`]), so it is one per attempt across restarts.
//!
//! An attempt whose daemon or session is gone ends as lost, and the task is due again to the same ant on its thread
//! ([`lost`]): on the daemon's start and on taking the ant over from another daemon, never one another live daemon
//! holds. Each end the daemon makes records the thread's branch first, and whether it holds commits its remote lacks,
//! which the next attempt's wake names ([`super::dispatch::wake_text`]).
//!
//! Every change is asked of the keeper as the ant through [`Keeping`], under the attempt's fence: a refusal (`Stale`,
//! `NoLiveAttempt`) or a change meanwhile means the attempt ended elsewhere, and is dropped quietly, never asked again.

use std::collections::{HashSet, VecDeque};
use std::time::{Duration, SystemTime};

use ants_client::tasks::TaskHistory;
use ants_proto::{
    DueReason, MAX_TASK_FIELD, Machine, Requester, Task, TaskChange, TaskDue, TaskEvent, TaskOp, TaskOutcome,
    TaskRefusal, TaskRequest, ThreadId, UserId, Wait, WaitKind,
};
use futures::{future::BoxFuture, stream::FuturesUnordered};
use tokio::sync::mpsc;

use super::Stores;
use super::keeper::Keeping;
use super::note::TURN_END_RULE;
use super::waits::Left;
use crate::harness::Background;
use crate::pool::{BackgroundEnd, Pool};
use crate::provider::wake::OwnWakes;

pub mod lost;

/// The note the daemon leaves in a task's log, under the attempt's fence, as it prompts the ant once more for a
/// declaration: a second turn ending with nothing declared under that attempt marks the task stalled.
pub const REMINDED: &str = "[ants] prompted once more for a declaration: the turn ended with nothing declared and \
    nothing running in the background";

/// The reason a task is marked stalled for, the one more prompt having ended with nothing declared either.
pub const STALLED: &str = "a turn ended with nothing declared and nothing running in the background, after one more \
    prompt for a declaration";

/// How long the daemon's wait on background commands lasts with no prompt time limit set.
pub const COMMAND_WAIT: Duration = Duration::from_hours(24);

/// How often a change of a task's wait is asked while other changes of the task come between
/// ([`Attempts::ask_of_wait`]).
const WAIT_TRIES: usize = 10;

/// How often turn-end events whose task evidence remains transiently unavailable are tried again.
const EVENT_RETRY: Duration = Duration::from_secs(1);
/// An empty scoped loss scan is refreshed independently of an index that can stay empty after a failed publication.
const LOSS_SCAN: Duration = Duration::from_secs(5);

/// How long after a review wait fired an earlier turn's end may leave the attempt to the wait's wake
/// ([`Attempts::review_wake_pending`]): past it, the turn-end rule applies as if no wake were coming.
pub(super) const REVIEW_WAKE_GRACE: Duration = Duration::from_hours(1);

/// What the daemon hears of its ant's turns and sessions, for the attempts they hold.
#[derive(Debug)]
pub enum Event {
    /// A turn on the thread, prompted at `started`, ended, as `end` says, leaving `background` running as it ended:
    /// read while the turn held the harness, numbered `harness` by the pool ([`crate::harness::Reply::harness`]), so
    /// a harness stopped before the event is handled, or replaced by a new one on the thread, still tells what it
    /// killed.
    TurnEnded {
        thread: ThreadId,
        started: SystemTime,
        /// The id of the daemon's own wake when it prompted the turn.
        wake: Option<String>,
        end: TurnEnd,
        background: Vec<Background>,
        harness: u64,
    },
    /// The thread's message can never be answered (a dead letter, a context window no session holds): its attempt,
    /// if any, is lost.
    Gone { thread: ThreadId, at: chrono::DateTime<chrono::Utc> },
    /// A message for the person `from`, stored at `published`, prompts the ant on the thread at `at`: sent by `from`
    /// itself, or by `from`'s assistant when `assisted`.
    Prompted { thread: ThreadId, from: UserId, assisted: bool, at: SystemTime, published: SystemTime },
    /// The background work an attempt waits on, watched under `token` (the stream sequence of its wait's record),
    /// ended as `end` says.
    Background { thread: ThreadId, token: u64, end: BackgroundEnd },
    /// With `publish = "draft-pr"`, the daemon opened or updated the pull request at `url` of the thread's branch:
    /// the task of the attempt there links it as its result.
    Published { thread: ThreadId, url: String },
}

impl Event {
    fn thread(&self) -> &ThreadId {
        match self {
            Self::TurnEnded { thread, .. }
            | Self::Gone { thread, .. }
            | Self::Prompted { thread, .. }
            | Self::Background { thread, .. }
            | Self::Published { thread, .. } => thread,
        }
    }

    /// A dead letter or lost session made the message of `thread` unanswerable now.
    pub fn gone(thread: ThreadId) -> Self {
        Self::Gone { thread, at: chrono::Utc::now() }
    }

    /// A message by `from`, sent for the human `on_behalf_of` by an honoured assistant, prompts the ant on `thread` now.
    pub fn prompted(thread: &ThreadId, from: &UserId, on_behalf_of: Option<&UserId>, published: SystemTime) -> Self {
        Self::Prompted {
            thread: thread.clone(),
            from: on_behalf_of.unwrap_or(from).clone(),
            assisted: on_behalf_of.is_some(),
            at: SystemTime::now(),
            published,
        }
    }
}

/// How a turn ended, for the attempt on its thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnEnd {
    /// A turn delivering a harness notice ended.
    HarnessNotice,
    /// It ran to its end, or a restart cut it.
    Ended,
    /// A message steering it cut it: the turn of that message goes on, and its end decides.
    Steered,
    /// A human cancelled it: the human acts next, and the attempt stays as it is.
    Cancelled,
    /// A limit or cap cut it, for this reason: the task is marked stalled with it.
    Capped(String),
}

/// Where the daemon's parts send the [`Event`]s of the ant's attempts; none on a bus without the task board, where
/// sending drops them.
#[derive(Debug, Clone, Default)]
pub struct Events(Option<mpsc::UnboundedSender<Event>>);

impl Events {
    /// The events and where they arrive, for [`Attempts::run`].
    pub fn channel() -> (Self, mpsc::UnboundedReceiver<Event>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        (Self(Some(sender)), receiver)
    }

    pub fn send(&self, event: Event) {
        if let Some(sender) = &self.0 {
            let _ = sender.send(event);
        }
    }
}

/// The attempts of one ant, as its daemon serves it.
pub struct Attempts<'a> {
    pub ant: &'a UserId,
    pub stores: Stores,
    pub keeping: Keeping,
    /// The machine this daemon runs on.
    pub machine: Machine,
    pub wakes: OwnWakes,
    pub pool: &'a Pool,
    /// Where the pool tells of the background work it watches.
    pub events: Events,
    /// How long the daemon's wait on background commands lasts: the longest an idle harness is kept for them.
    pub command_wait: Duration,
    /// Who served the ant before this daemon, as the colony said when it started.
    pub before: &'a lost::Before,
}

/// A live attempt of the ant, as the queue and the task's log hold it.
pub(super) struct Held {
    pub(super) due: TaskDue,
    pub(super) history: TaskHistory,
    pub(super) fence: u64,
    pub(super) thread: ThreadId,
}

struct Turn<'a> {
    started: SystemTime,
    wake: Option<&'a str>,
    end: TurnEnd,
    background: &'a [Background],
    harness: u64,
}

impl Held {
    pub(super) fn task(&self) -> &Task {
        &self.history.task
    }
}

/// What became of a change asked of the keeper.
enum Asked {
    /// It was made: the stream sequence of its record.
    Applied(u64),
    /// The task's last record is no longer the one the request named.
    Changed,
    /// It was refused, or no keeper answered.
    Dropped,
}

impl Attempts<'_> {
    /// End as lost the attempts no daemon holds any more ([`lost`]), then follow `events` until dropped.
    pub async fn run(&self, mut events: mpsc::UnboundedReceiver<Event>) {
        let follow = async {
            let mut pending = VecDeque::new();
            let mut running = HashSet::new();
            let mut work = FuturesUnordered::<BoxFuture<'_, (Event, bool)>>::new();
            let mut retrying = FuturesUnordered::<BoxFuture<'_, ()>>::new();
            let mut closed = false;
            let mut retry = tokio::time::interval_at(tokio::time::Instant::now() + EVENT_RETRY, EVENT_RETRY);
            retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut stops = tokio::time::interval_at(tokio::time::Instant::now() + EVENT_RETRY, EVENT_RETRY);
            stops.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut losses = tokio::time::interval_at(tokio::time::Instant::now() + LOSS_SCAN, LOSS_SCAN);
            losses.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let start = |event: Event| {
                crate::sync::boxed(|| async move {
                    let settled = Box::pin(self.handle(&event)).await;
                    (event, settled)
                })
            };
            loop {
                tokio::select! {
                    event = events.recv(), if !closed => match event {
                        Some(event) => {
                            if running.contains(event.thread())
                                || pending.iter().any(|waiting: &Event| waiting.thread() == event.thread())
                            {
                                pending.push_back(event);
                            } else {
                                running.insert(event.thread().clone());
                                work.push(start(event));
                            }
                        }
                        None => closed = true,
                    },
                    Some((event, settled)) = futures::StreamExt::next(&mut work), if !work.is_empty() => {
                        let thread = event.thread().clone();
                        running.remove(&thread);
                        if !settled {
                            pending.push_front(event);
                        } else if let Some(index) = pending.iter().position(|waiting| waiting.thread() == &thread) {
                            let event = pending.remove(index).unwrap();
                            running.insert(thread);
                            work.push(start(event));
                        }
                    },
                    _ = retry.tick(), if !pending.is_empty() => {
                        for _ in 0..pending.len() {
                            let Some(event) = pending.pop_front() else { break };
                            if running.contains(event.thread()) {
                                pending.push_back(event);
                            } else {
                                running.insert(event.thread().clone());
                                work.push(start(event));
                            }
                        }
                    },
                    () = self.before.takeover_changed.notified() => {}
                    _ = stops.tick(), if self.before.takeover_pending() || self.before.stops.index_pending() || self.before.stops.known_pending().iter().any(|p| self.before.stops.unresolved(p)) => {
                        if retrying.is_empty() {
                            retrying.push(crate::sync::boxed(|| async {
                                self.retry_takeover().await;
                                self.retry_named().await;
                                self.resolve_pending().await;
                                self.before.forget_stop().await;
                            }));
                        }
                    }
                    _ = losses.tick(), if self.before.stops.loss_scan_due() => {
                        if retrying.is_empty() {
                            retrying.push(crate::sync::boxed(|| self.retry_named()));
                        }
                    }
                    Some(()) = futures::StreamExt::next(&mut retrying), if !retrying.is_empty() => {}
                }
                if closed
                    && pending.is_empty()
                    && work.is_empty()
                    && retrying.is_empty()
                    && !self.before.takeover_pending()
                {
                    break;
                }
            }
            std::future::pending::<()>().await;
        };
        tokio::join!(self.settle_held(), follow);
    }

    /// Whether `event` is settled; a turn end whose task evidence remains transiently unavailable stays queued.
    async fn handle(&self, event: &Event) -> bool {
        tracing::debug!(?event, "an event of the ant's attempts");
        match event {
            Event::TurnEnded { thread, started, wake, end, background, harness } => {
                return Box::pin(self.turn_ended(thread, *started, wake.as_deref(), end.clone(), background, *harness))
                    .await;
            }
            Event::Gone { thread, at } => {
                self.before.failed_gone(thread, *at).await;
                match self.held_on_checked(thread).await {
                    Ok(Some(held)) => {
                        if held.task().live_attempt().is_some_and(|a| *at <= a.started_at) {
                            self.before.clear_gone(thread, *at).await;
                            return true;
                        }
                        self.before.failed_loss(held.fence);
                        self.before.leave_loss(held.fence).await;
                        return self.end_lost_at(&held, Some(*at)).await;
                    }
                    Ok(None) => {
                        self.before.clear_gone(thread, *at).await;
                        return true;
                    }
                    Err(e) => {
                        tracing::warn!(%thread, error = format!("{e:#}"), "reading the attempt of a gone thread");
                        if super::transient(&e) {
                            return false;
                        }
                        return true;
                    }
                }
            }
            Event::Prompted { thread, from, assisted, at, published } => {
                super::waits::prompted(self, thread, from, *assisted, *at, *published).await;
            }
            Event::Background { thread, token, end } => {
                super::waits::background_ended(self, thread, *token, *end).await;
            }
            Event::Published { thread, url } => super::waits::published(self, thread, url).await,
        }
        true
    }

    /// Apply the turn-end rule to the live attempt on `thread`, if any, the turn prompted at `started` having ended as
    /// `end` says, leaving `background` running as it ended in the harness numbered `harness`. False when transient
    /// task evidence was unavailable: the event stays queued and its matching background watch stays as it was.
    pub(super) async fn turn_ended(
        &self,
        thread: &ThreadId,
        started: SystemTime,
        wake: Option<&str>,
        end: TurnEnd,
        background: &[Background],
        harness: u64,
    ) -> bool {
        let held = match self.held_on_checked(thread).await {
            Ok(Some(held)) => held,
            Ok(None) => {
                self.pool.keep_background_watch(thread, harness, None);
                self.pool.forget_declared_background(thread, harness);
                return true;
            }
            Err(e) => {
                tracing::warn!(%thread, error = format!("{e:#}"), "reading the attempt of a turn that ended");
                return !super::transient(&e);
            }
        };
        let token = super::waits::armed_on_commands(&held);
        let watch_kept = self.pool.keep_background_watch(thread, harness, token);
        self.turn_of_held(&held, Turn { started, wake, end, background, harness }, watch_kept).await;
        self.pool.forget_declared_background(thread, harness);
        true
    }

    /// Apply the turn-end rule once its live attempt was read, without changing another attempt's watch.
    async fn turn_of_held(&self, held: &Held, turn: Turn<'_>, watch_kept: bool) {
        let Turn { started, wake, end, background, harness } = turn;
        let (thread, token) = (&held.thread, super::waits::armed_on_commands(held));
        // The turn was prompted before the attempt started: it was of an attempt before, which it ended (released,
        // closed, or one a human closed and reopened), and the new attempt's own turns decide.
        let since = |seq: u64, event: &TaskEvent| seq >= held.fence && asked_since(event, started);
        if held.history.events.iter().any(|(seq, e)| *seq == held.fence && since(*seq, e)) {
            return;
        }
        let wait = held.task().wait.as_ref().filter(|w| w.fence == held.fence);
        // The current wait in the log, which may be ahead of the queue.
        if let Some(wait) = wait.filter(|w| !w.is_armed() && w.kind == WaitKind::Review)
            && self.review_wake_pending(held, wait, wake, started).await
        {
            return;
        }
        // The ant declared a wait during the turn, which fired before the turn's end got here: the wake of its firing
        // takes the attempt up again, and the turn declared.
        let waited = |(seq, e): &(u64, TaskEvent)| matches!(e.change, TaskChange::WaitSet { .. }) && since(*seq, e);
        let command_wake_owns_resume = held.task().wait.as_ref().is_some_and(|wait| {
            wait.kind == ants_proto::WaitKind::Command
                && wait
                    .fired
                    .as_ref()
                    .is_some_and(|fired| end == TurnEnd::HarnessNotice || SystemTime::from(fired.at) >= started)
        });
        if held.due.reason == DueReason::WaitFired
            && (command_wake_owns_resume || held.history.events.iter().any(waited))
        {
            return;
        }
        // A parked task can already have a watch from a previous turn. A steered turn leaves it to the turn going on.
        if held.due.reason == DueReason::Parked {
            if end != TurnEnd::Steered
                && !watch_kept
                && let Some(token) = token
            {
                super::waits::declared(self, held, background, harness, token, matches!(end, TurnEnd::Capped(_))).await;
            }
            return;
        }
        match end {
            TurnEnd::Steered | TurnEnd::Cancelled => return,
            TurnEnd::Capped(why) => {
                self.record_branch(held).await;
                let reason = fit(&format!("the turn was cut: {why}"));
                self.ask_of_wait(held, TaskChange::Stalled { reason, focus_seq: None }).await;
                return;
            }
            TurnEnd::Ended | TurnEnd::HarnessNotice => {}
        }
        // Watched before anything else is awaited, so a stop of the harness from here on is seen as one.
        let left = super::waits::watch(self, thread, background, harness, None, None);
        self.record_branch(held).await;
        match left {
            Left::Running(background, watching) => {
                super::waits::park(self, held, &background, harness, watching).await;
            }
            // The harness was stopped since the turn ended, killing what it left running: the wait on it fails.
            Left::Killed(background) => {
                let watching = super::waits::Watching::told(BackgroundEnd::Stopped);
                super::waits::park(self, held, &background, harness, watching).await;
            }
            Left::Nothing if reminded(held) => {
                let change = TaskChange::Stalled { reason: STALLED.to_owned(), focus_seq: None };
                if self.ask_of_wait(held, change).await.is_some() {
                    tracing::info!(task = %held.task().id, %thread, "a second turn ended with nothing declared; stalled");
                }
            }
            Left::Nothing => self.remind(held).await,
        }
    }

    /// Whether the wake of the fired review wait `wait` of `held` is still to take the attempt up, so the end of the
    /// turn started at `started`, prompted by the daemon's own wake `wake` if any, leaves the attempt to it: the turn
    /// is not that wake's, the wait fired within [`REVIEW_WAKE_GRACE`], and the wake was sent after the turn began or
    /// is not sent yet. Unreadable, the turn's end is decided as usual.
    async fn review_wake_pending(&self, held: &Held, wait: &Wait, wake: Option<&str>, started: SystemTime) -> bool {
        let id = super::waits::wake_id(&held.task().id, held.fence, wait);
        if wake == Some(id.as_str()) {
            return false;
        }
        match self.wakes.sent_at(&id).await {
            Ok(sent) => wake_ahead(sent, started, wait.fired.as_ref().map(|f| f.at.into()), SystemTime::now()),
            Err(error) => {
                tracing::warn!(task = %held.task().id, %error, "reading the record of the task's review wake");
                false
            }
        }
    }

    /// Prompt the ant once more for a declaration, noted in the log first so it is the attempt's only one.
    async fn remind(&self, held: &Held) {
        if self.ask_of_wait(held, TaskChange::Noted { note: REMINDED.to_owned() }).await.is_none() {
            return;
        }
        let task = held.task();
        let id = super::dispatch::remind_wake_id(&task.id, held.fence);
        match self.wakes.wake(&id, held.thread.clone(), &remind_text(task)).await {
            Ok(thread) => tracing::info!(task = %task.id, %thread, "prompted the ant once more for a declaration"),
            Err(e) => tracing::warn!(task = %task.id, error = %e, "prompting the ant once more for a declaration"),
        }
    }

    /// End `held` as lost, its branch recorded first: the task is due again to the ant, on its thread. Whether it
    /// ended, including when the keeper stored it without answering.
    pub(super) async fn end_lost(&self, held: &Held) -> bool {
        let at = match super::read_again("the task of a loss before clearing Gone evidence", || {
            self.stores.task(&held.task().id)
        })
        .await
        {
            Ok(Some(history)) => history.task.live_attempt().and_then(|attempt| {
                (attempt.fence == held.fence && attempt.thread == held.thread && attempt.ant == *self.ant)
                    .then(|| self.before.gone_at(&held.thread))
                    .flatten()
                    .filter(|at| *at > attempt.started_at)
            }),
            Ok(None) => None,
            Err(e) => {
                tracing::warn!(task = %held.task().id, error = format!("{e:#}"), "checking the task before clearing Gone evidence");
                None
            }
        };
        self.end_lost_at(held, at).await
    }

    async fn end_lost_at(&self, held: &Held, at: Option<chrono::DateTime<chrono::Utc>>) -> bool {
        self.record_branch(held).await;
        if let Some(sequence) = self.ask(held, TaskChange::AttemptLost).await {
            self.pool.forget_background_watch_before(&held.thread, sequence);
            tracing::info!(task = %held.task().id, thread = %held.thread, fence = held.fence, "the attempt is lost");
            self.before.stops.forget_lost(held.fence).await;
            if let Some(at) = at {
                self.before.clear_gone(&held.thread, at).await;
            }
            return true;
        }
        let ended = self.end_checked(held, "lost").await;
        if ended {
            self.before.stops.forget_lost(held.fence).await;
            if let Some(at) = at {
                self.before.clear_gone(&held.thread, at).await;
            }
        } else {
            self.before.failed_loss(held.fence);
            self.before.leave_loss(held.fence).await;
        }
        ended
    }

    /// End `held` as interrupted by its daemon's orderly stop, its branch recorded first: the task is due again to the
    /// ant, on its thread, and no miss is counted.
    pub(super) async fn end_interrupted(&self, held: &Held) -> bool {
        self.record_branch(held).await;
        if let Some(sequence) = self.ask(held, TaskChange::AttemptInterrupted).await {
            self.pool.forget_background_watch_before(&held.thread, sequence);
            let (task, thread, fence) = (&held.task().id, &held.thread, held.fence);
            tracing::info!(%task, %thread, fence, "the attempt's orderly stop was settled");
            return true;
        }
        self.end_checked(held, "interrupted").await
    }

    async fn end_checked(&self, held: &Held, end: &str) -> bool {
        match self.held_checked(held.due.clone()).await {
            Ok(None) => {
                match super::read_again("the ended attempt's task", || self.stores.task(&held.task().id)).await {
                    Ok(Some(history)) => history.task.live_attempt().is_none_or(|a| a.fence != held.fence),
                    Ok(None) => true,
                    Err(e) => {
                        tracing::warn!(task = %held.task().id, end, error = format!("{e:#}"), "checking the ended attempt in its log");
                        false
                    }
                }
            }
            Ok(Some(current)) => current.fence != held.fence,
            Err(e) => {
                tracing::warn!(task = %held.task().id, end, error = format!("{e:#}"), "checking whether the attempt ended after its change was not answered");
                false
            }
        }
    }

    /// Record the branch of the thread of `held`, and whether it holds commits its remote lacks, when it changed.
    pub(super) async fn record_branch(&self, held: &Held) {
        let Some(branch) = self.pool.attempt_branch(&held.thread).await else { return };
        let recorded = held.task().live_attempt().and_then(|a| a.branch.as_ref());
        if recorded != Some(&branch) {
            self.ask(held, TaskChange::AttemptBranch { branch }).await;
        }
    }

    /// Ask the keeper for `change` of the attempt `held`, as the ant under its fence: the stream sequence of its record,
    /// None when it was not made. A refusal saying the attempt ended, or a change meanwhile, is dropped quietly.
    pub(super) async fn ask(&self, held: &Held, change: TaskChange) -> Option<u64> {
        match self.ask_at(held, change, None).await {
            Asked::Applied(last) => Some(last),
            Asked::Changed | Asked::Dropped => None,
        }
    }

    /// Ask for `change` of `held` as [`Attempts::ask`] does, only while the task's last record is `last` when given.
    async fn ask_at(&self, held: &Held, change: TaskChange, last: Option<u64>) -> Asked {
        let (task, name) = (held.task().id.clone(), change.name());
        let mut request = TaskRequest::new(&Requester::Ant(self.ant.clone()), TaskOp::Change { task, change });
        request.fence = Some(held.fence);
        request.thread_id = Some(held.thread.clone());
        request.last = last;
        let task = &held.task().id;
        match self.keeping.ask(&request).await {
            Ok(Some(TaskOutcome::Applied { last, .. })) => return Asked::Applied(last),
            Ok(Some(TaskOutcome::Refused { refusal })) if ended(&refusal) => {
                tracing::debug!(%task, change = name, %refusal, "the attempt ended elsewhere; dropping the change");
            }
            Ok(Some(TaskOutcome::Refused { refusal })) => {
                tracing::warn!(%task, change = name, %refusal, "the keeper refused a change of the attempt");
            }
            Ok(Some(TaskOutcome::Changed { .. })) => {
                tracing::debug!(%task, change = name, "the task changed meanwhile; the change was not made");
                return Asked::Changed;
            }
            Ok(Some(_)) => {
                tracing::warn!(%task, change = name, "unexpected blocker ledger answer to an attempt change");
            }
            Ok(None) => tracing::warn!(%task, change = name, "no keeper answered a change of the attempt"),
            Err(e) => tracing::warn!(%task, change = name, error = format!("{e:#}"), "asking a change of the attempt"),
        }
        Asked::Dropped
    }

    /// Ask for `change` as [`Attempts::ask`] does, only while the task's wait is the one `held` was read with, armed or
    /// fired, or it still has none: the ant may set another under the same attempt meanwhile, which a firing of the one
    /// before, or a wait the daemon sets itself, must leave alone. Any other change of the task meanwhile has it asked
    /// again, up to [`WAIT_TRIES`] times.
    pub(super) async fn ask_of_wait(&self, held: &Held, change: TaskChange) -> Option<u64> {
        let task = held.task();
        let mut last = held.history.last;
        for _ in 0..WAIT_TRIES {
            match self.ask_at(held, change.clone(), Some(last)).await {
                Asked::Applied(last) => return Some(last),
                Asked::Changed => {}
                Asked::Dropped => return None,
            }
            let now = self.held(held.due.clone()).await?;
            if now.task().wait != task.wait {
                tracing::debug!(task = %task.id, change = change.name(), "another wait was set; dropping the change");
                return None;
            }
            last = now.history.last;
        }
        tracing::warn!(task = %task.id, change = change.name(), "the task kept changing; dropping a change of its wait");
        None
    }

    /// The live attempt of the ant on `thread`, if any.
    pub(super) async fn held_on(&self, thread: &ThreadId) -> Option<Held> {
        match self.held_on_checked(thread).await {
            Ok(held) => held,
            Err(e) => {
                tracing::warn!(%thread, error = format!("{e:#}"), "reading the attempt of a thread");
                None
            }
        }
    }

    async fn held_on_checked(&self, thread: &ThreadId) -> anyhow::Result<Option<Held>> {
        self.held_on_by(thread, false, None).await
    }

    async fn held_on_by(&self, thread: &ThreadId, takeover: bool, known: Option<u64>) -> anyhow::Result<Option<Held>> {
        let due = super::read_again("the ant's tasks", || self.stores.due_checked(self.ant)).await?;
        let Some(entry) = due
            .iter()
            .find(|d| d.fence.is_some() && d.thread.as_ref() == Some(thread))
            .or_else(|| due.iter().find(|d| d.reason == DueReason::Ready && d.thread.as_ref() == Some(thread)))
        else {
            if takeover && let Some(fence) = known {
                return self.missing_held(thread, fence).await;
            }
            if !takeover && let Some(fence) = self.before.takeover_fence(thread) {
                return self.gone_held(thread, fence).await;
            }
            if !takeover {
                return self.named_gone(thread).await;
            }
            return Ok(None);
        };
        if takeover {
            return self.held_for_takeover(entry).await;
        }
        let held = self.held_checked(entry.clone()).await?;
        if held.is_none() {
            let latest =
                super::read_again("the task behind a stale attempt queue entry", || self.stores.task(&entry.task))
                    .await?;
            if latest.as_ref().is_some_and(|history| {
                history
                    .task
                    .live_attempt()
                    .is_some_and(|a| a.ant == *self.ant && a.thread == *thread && Some(a.fence) != entry.fence)
            }) {
                anyhow::bail!("503 task queue names an old attempt or Ready row of {thread}");
            }
        }
        Ok(held)
    }

    async fn held_for_takeover(&self, entry: &TaskDue) -> anyhow::Result<Option<Held>> {
        if entry.fence.is_some()
            && let Some(held) = self.held_checked(entry.clone()).await?
        {
            return Ok(Some(held));
        }
        self.held_replacement(entry).await
    }

    /// The live attempts of the ant.
    pub(super) async fn held_all(&self) -> Vec<Held> {
        let mut held = Vec::new();
        for entry in self.read_due().await.unwrap_or_default().into_iter().filter(|d| d.fence.is_some()) {
            held.extend(self.held(entry).await);
        }
        held
    }

    pub(super) async fn read_due(&self) -> Option<Vec<TaskDue>> {
        match super::read_again("the ant's tasks", || self.stores.due(self.ant)).await {
            Ok(due) => Some(due),
            Err(e) => {
                tracing::warn!(error = format!("{e:#}"), "reading the ant's tasks");
                None
            }
        }
    }

    /// The attempt `due` holds, when the log has it live, of the ant, under the entry's fence.
    pub(super) async fn held(&self, due: TaskDue) -> Option<Held> {
        match self.held_checked(due).await {
            Ok(held) => held,
            Err(e) => {
                tracing::warn!(error = format!("{e:#}"), "reading the task");
                None
            }
        }
    }

    async fn held_checked(&self, due: TaskDue) -> anyhow::Result<Option<Held>> {
        let Some(history) = super::read_again("the task's attempt", || async {
            match due.fence {
                Some(fence) => self.stores.attempt_history(&due.task, fence).await,
                None => self.stores.task(&due.task).await,
            }
        })
        .await?
        else {
            return Ok(None);
        };
        let Some(attempt) = history.task.live_attempt() else { return Ok(None) };
        if Some(attempt.fence) != due.fence
            || attempt.ant != *self.ant
            || due.thread.as_ref().is_some_and(|thread| *thread != attempt.thread)
        {
            return Ok(None);
        }
        let (fence, thread) = (attempt.fence, attempt.thread.clone());
        Ok(Some(Held { due, history, fence, thread }))
    }
}

/// Whether the attempt of `held` was prompted once more for a declaration already ([`REMINDED`]).
fn reminded(held: &Held) -> bool {
    held.history.events.iter().any(|(_, event)| {
        event.fence == Some(held.fence) && matches!(&event.change, TaskChange::Noted { note } if note == REMINDED)
    })
}

/// Whether a wake sent at `sent` (None: not yet) is still to run after the end of a turn started at `started`, as of
/// `now`: only within [`REVIEW_WAKE_GRACE`] of the wait's firing at `fired`, and only if it was sent after the turn
/// began or is not sent yet. Past the grace, a wake never sent, or one whose record a repeat moved later, holds no turn
/// end back.
pub(super) fn wake_ahead(
    sent: Option<SystemTime>,
    started: SystemTime,
    fired: Option<SystemTime>,
    now: SystemTime,
) -> bool {
    let fresh = fired.is_some_and(|fired| now.duration_since(fired).unwrap_or_default() < REVIEW_WAKE_GRACE);
    fresh && sent.is_none_or(|at| at > started)
}

/// Whether `event` was asked for at `started` or later: its request, a version 7 UUID made on the ant's daemon, carries
/// the time it was made by this machine's clock, to the millisecond, as `started` is read.
pub(super) fn asked_since(event: &TaskEvent, started: SystemTime) -> bool {
    let since = started.duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_millis());
    let made = event.request.and_then(|id| id.get_timestamp()).map(|at| {
        let (secs, nanos) = at.to_unix();
        u128::from(secs) * 1000 + u128::from(nanos / 1_000_000)
    });
    made.is_some_and(|made| made >= since)
}

/// Whether `refusal` says the attempt ended elsewhere, or no longer takes the change.
fn ended(refusal: &TaskRefusal) -> bool {
    matches!(refusal, TaskRefusal::Stale { .. } | TaskRefusal::NoLiveAttempt { .. } | TaskRefusal::WrongState { .. })
}

/// `text` in one line of at most [`MAX_TASK_FIELD`] characters, as a reason or what a wait is on takes it: each
/// character not shown in a line made a space, the end cut with `…` when longer.
pub(super) fn fit(text: &str) -> String {
    let line: String = text.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    if line.chars().count() <= MAX_TASK_FIELD {
        return line;
    }
    let mut cut: String = line.chars().take(MAX_TASK_FIELD - 1).collect();
    cut.push('…');
    cut
}

/// The one more prompt for a declaration on `task`.
pub fn remind_text(task: &Task) -> String {
    format!(
        "[ants] The turn on task {} ended with nothing declared and nothing running in the background. Declare where \
         the task stands now: task_done, task_wait or task_release. complete declares nothing; it is not a \
         declaration. A second turn ending with none of them marks the task stalled.\n\nTask {} (P{}): {}\n\n{TURN_END_RULE}",
        task.id, task.id, task.priority, task.title
    )
}

#[cfg(test)]
pub(crate) mod tests;
