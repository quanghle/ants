//! The dispatcher's loop for one ant: it follows the queue's keys of the ant and of the teams it is under by an ordered
//! consumer delivering only changes, as a signal, and on each reads what they hold again ([`Stores::due`]), so it keeps
//! nothing the queue cannot give again; it decides ([`super::next`]), asks the keeper, and wakes. The teams it is under
//! are read again at least every [`RETRY`], as nothing tells of their change, so the pool of a team the ant joined is
//! followed within one. Nothing is decided
//! here locally of who starts a task: every start is the keeper's `attempt_started`, the first of two daemons winning.
//! A start the keeper refuses because the task's board is paused leaves that board's tasks unstarted, its live attempts
//! going on, until the board reads unpaused, read again every [`RETRY`] and at each change of the queue.
//! A start no answer came to may have been stored, its answer late or lost: the task starts nothing more until the
//! task's log shows the attempt that request started, whose ant is then woken once, or the keeper, asked the same
//! request again, answers it, stored once, or answers it expired with no record of it, when the task starts afresh.
//! A task's new thread starts in the channel its board names, the ant added to it by the channel manager when not a
//! member, by the ant's top-level post there before the wake; when it cannot, the thread is an ordinary one and the
//! wake and a note on the task say why.

use std::sync::Arc;
use std::time::Duration;

use ants_proto::{
    Assignee, AttemptTrails, BoardPrefix, CHANNELS_BUCKET, ChannelAdminOutcome, ChannelAdminRequest, ChannelId,
    ChannelPost, DueReason, MAX_TASK_REASON, Machine, Requester, TASK_QUEUE_BUCKET, Task, TaskChange, TaskDue, TaskId,
    TaskOp, TaskOutcome, TaskRefusal, TaskRequest, ThreadId, UserId,
};
use anyhow::{Context as _, Result};
use async_nats::jetstream::{self, kv};
use futures::{FutureExt as _, StreamExt as _};

mod wake_recovery;

use super::{AttemptWake, Held, Hold, Idle, Next, Settings, next, same, start_wake_id, wake_is_current_at, wake_text};
use crate::provider::wake::OwnWakes;
use crate::tasks::Stores;
use crate::tasks::keeper::Keeping;
use crate::tasks::waits;

/// How long the dispatcher waits before trying again what failed to start, or what a hold keeps from starting, and
/// before opening the queue again when its watch failed.
pub const RETRY: Duration = Duration::from_secs(60);

/// The most the dispatcher takes up in one go, before it waits for the next change.
const STEPS: usize = 8;

/// The dispatcher of one ant, as its daemon serves it.
pub struct Dispatcher<'a> {
    pub ant: &'a UserId,
    /// The connection the queue is watched on.
    pub js: &'a jetstream::Context,
    /// How this daemon can verify a wake in the stream.
    pub reading: crate::stream::reading::Reading,
    /// The task stores, of a bus that keeps the task queue ([`Stores::served`]).
    pub stores: Stores,
    /// How attempts are asked of the keeper, shared with the task tools.
    pub keeping: Keeping,
    /// The machine the attempts it starts name.
    pub machine: Machine,
    pub settings: Settings,
    pub pause: crate::pause::Pause,
    pub wakes: OwnWakes,
    /// The colony's and the ant's switches of the trail rule, the colony's read at each attempt's start
    /// ([`super::trail_rule`]).
    pub trails: crate::colony::settings::TrailSwitches,
    /// The ant's own and shared daily caps, read before taking new work.
    pub ledger: Option<&'a crate::limits::caps::Ledger>,
    /// How long it waits before trying again ([`RETRY`]).
    pub retry: Duration,
    /// Where it tells what the ant holds and is due, as each read of the queue finds it, for the checker of its waits
    /// ([`waits::checker::Checker`]).
    pub entries: Option<tokio::sync::watch::Sender<Vec<TaskDue>>>,
    /// How it asks the channel manager to add the ant to the channel of a task's board.
    pub channels: Arc<dyn crate::chanadm::Admin>,
    /// The attempts this daemon run starts, which its stop names ([`crate::tasks::attempts::lost::Starts`]).
    pub starts: crate::tasks::attempts::lost::Starts,
}

/// What the dispatcher remembers between two reads of the queue, none of which decides a start: the fired waits it
/// woke the ant for, the entries it passes over, and the wakes of attempts started that it could not send yet.
#[derive(Default)]
struct Memory {
    /// The fired waits still due the ant was woken for, or that need no wake (answered).
    woken: Vec<TaskDue>,
    /// The entries refused, passed over until they change.
    passed: Vec<TaskDue>,
    /// The wakes of attempts the keeper started that are not sent yet.
    unsent: Vec<Unsent>,
    /// The starts asked of the keeper that no answer settled yet, whose task starts nothing more until they are.
    pending: Vec<PendingStart>,
    /// The boards the keeper refused an attempt on as paused, whose tasks start nothing until read unpaused.
    paused: Vec<BoardPrefix>,
    /// The entries the fallbacks up cannot take, none enforcing the trail gate their attempt needs while the ant's own
    /// harness is held: forgotten at each read of the queue, as the fallbacks up change.
    ungated: Vec<TaskDue>,
}

struct Unsent {
    id: String,
    thread: ThreadId,
    text: String,
    /// The top-level post opening the thread in its board's channel, posted before the wake.
    root: Option<ChannelPost>,
}

/// The thread an attempt starts on.
struct Opening {
    thread: ThreadId,
    /// The thread's top-level post, for a new thread in the channel its board names.
    root: Option<ChannelPost>,
    /// Why a new thread is an ordinary one though its board names a channel.
    outside: Option<String>,
}

/// A start asked of the keeper whose answer did not come: the keeper may have stored it, its answer late or lost. It is
/// settled by the task's log, which names the request of its `attempt_started` record, or by asking the same request
/// again, which the keeper answers with that record or decides once: only its expiry with no record of it in the log
/// lets the task start afresh.
struct PendingStart {
    due: TaskDue,
    request: TaskRequest,
    opening: Opening,
    trails: AttemptTrails,
    /// The task as read before the start, whose wake tells of it.
    task: Task,
    /// The start remains guarded while its keeper answer is unknown, even if the stop no longer waits for that ask.
    start: crate::tasks::attempts::lost::Start,
}

/// How a start asked of the keeper stands.
enum Started {
    /// The keeper stored it, the attempt of this fence.
    At(u64),
    /// It did not start, or not on this thread any more: the step to take.
    Not(Step),
    /// No answer yet.
    Unknown,
}

/// How one step of the dispatcher went.
enum Step {
    /// It took something up: read the queue again.
    Again,
    /// The fallbacks up cannot take what is due, remembered in [`Memory::ungated`] until the queue is read for the next
    /// take-up: read the queue again, the step not counted, as each such entry is skipped once.
    Skipped,
    /// Nothing more to take up until the queue changes, or a retry passes.
    Done,
    /// Something due waits on a hold or a failure: try again after [`Dispatcher::retry`].
    Later,
}

impl Dispatcher<'_> {
    /// Follow the queue, taking up what is due as it comes, until dropped; `held` tells what holds the ant's harness
    /// besides a pause, if anything. A queue that cannot be watched is tried again after [`Dispatcher::retry`].
    pub async fn run(&self, held: impl Fn() -> Hold) {
        let mut memory = Memory::default();
        let mut pause = self.pause.subscribe();
        loop {
            match self.follow(&held, &mut memory, &mut pause).await {
                Ok(()) => tracing::debug!("the ant's teams changed; following the task queue again"),
                Err(e) => {
                    tracing::debug!(error = format!("{e:#}"), "following the task queue");
                    tokio::time::sleep(self.retry).await;
                }
            }
        }
    }

    /// Dispatch tasks and publish their wake progress alongside the worker's inbox.
    pub(crate) async fn run_monitored(&self, held: impl Fn() -> Hold, workload: &crate::colony::Workload) {
        tokio::select! {
            () = self.run(&held) => {}
            () = self.monitor_wakes(&held, workload) => {}
        }
    }

    /// Follow the queue's keys of the ant and of the teams it is under, until those teams change (Ok), or the watch
    /// fails. The teams and the queue are read again at least every [`Dispatcher::retry`]: a watch that stays up yet
    /// tells of nothing, as one recreated past what it missed during an outage, leaves nothing due untaken longer.
    async fn follow(
        &self,
        held: &impl Fn() -> Hold,
        memory: &mut Memory,
        pause: &mut tokio::sync::watch::Receiver<Option<ants_proto::Paused>>,
    ) -> Result<()> {
        let stores = &self.stores;
        let progress = self.wakes.progress();
        let teams = self.teams(stores).await;
        let kv = self.js.get_key_value(TASK_QUEUE_BUCKET).await.context("opening the task queue")?;
        let filters = std::iter::once(self.ant).chain(&teams).map(|holder| format!("{holder}.>"));
        #[expect(
            clippy::disallowed_methods,
            reason = "a signal to read the queue again by direct gets, its values unread"
        )]
        let mut changes = kv.watch_many(filters).await.context("watching the task queue")?;
        loop {
            if let Err(e) = self.take_up(&teams, held, memory).await {
                tracing::warn!(error = format!("{e:#}"), "taking up the ant's tasks");
            }
            // Nothing tells of a change of the teams: they are read again at least every retry, so that a team the
            // ant joined has its pool followed within one.
            if self.teams(stores).await != teams {
                return Ok(());
            }
            let paused = async {
                if pause.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                change = changes.next() => {
                    end_of(change)?;
                    while let Some(change) = changes.next().now_or_never() {
                        end_of(change)?;
                    }
                }
                () = paused => {}
                () = progress.reconciled() => {}
                () = tokio::time::sleep(self.retry) => {}
            }
        }
    }

    /// The teams the ant is under, whose pools it pulls from: none when the directory cannot be read.
    async fn teams(&self, stores: &Stores) -> Vec<UserId> {
        let Some(directory) = crate::teams::read_quickly(&stores.teams).await else { return Vec::new() };
        directory.ancestors(self.ant).into_iter().map(|team| team.team.clone()).collect()
    }

    /// Take up what is due, step by step.
    async fn take_up(&self, teams: &[UserId], held: &impl Fn() -> Hold, memory: &mut Memory) -> Result<()> {
        let stores = &self.stores;
        memory.ungated.clear();
        crate::sync::boxed(|| self.settle_pending(memory)).await;
        if self.starts.stopping() {
            return Ok(());
        }
        self.send_unsent(memory).await;
        self.forget_resumed(memory).await;
        let mut steps = 0;
        while steps < STEPS {
            steps += 1;
            let mut own = stores.due(self.ant).await?;
            if let Some(entries) = &self.entries {
                entries.send_if_modified(|told| (*told != own).then(|| told.clone_from(&own)).is_some());
            }
            let mut pool = Vec::new();
            for team in teams {
                pool.extend(stores.due(team).await?);
            }
            let mut hold = held();
            if self.pause.get().is_some() {
                hold.held = Some(Held::Paused);
            }
            let capped = if let Some(ledger) = self.ledger { ledger.daily_reached().await?.is_some() } else { false };
            let held = if capped && hold.any().is_none() { Some(Held::Capped) } else { hold.any() };
            memory.forget_gone(&own, &pool);
            memory.skip_paused(&mut own);
            memory.skip_paused(&mut pool);
            // A fired wait on background commands is the ant's prompt already, or woken by the attempts' events.
            let woken = |d: &TaskDue| memory.woken.iter().any(|w| same(w, d)) || waits::is_watched_here(d);
            let passed = |d: &TaskDue| {
                memory.passed.iter().chain(&memory.ungated).any(|p| same(p, d))
                    || memory.pending.iter().any(|p| p.due.task == d.task)
            };
            let step = match next(&self.settings, held, &own, &pool, woken, passed) {
                Next::Nothing(Idle::Held(why)) => {
                    let due = own.iter().chain(&pool).any(TaskDue::is_due);
                    tracing::debug!(?why, due, "the ant is held; starting nothing");
                    if due { Step::Later } else { Step::Done }
                }
                Next::Nothing(why) => {
                    tracing::trace!(?why, "nothing to take up");
                    Step::Done
                }
                Next::Resume(due) => self.resume(due, hold, memory).await?,
                Next::Start(due) => crate::sync::boxed(|| self.start(due, hold, memory)).await?,
            };
            match step {
                Step::Again => {}
                Step::Skipped => steps -= 1,
                Step::Done | Step::Later => return Ok(()),
            }
        }
        Ok(())
    }

    /// Wake the ant on the thread of the live attempt of `due`, whose wait fired, the wake replacing the one of the
    /// attempt's wait before while it still waits in the ant's queue; none for a wait the person answered, whose
    /// answer is the ant's prompt.
    async fn resume(&self, due: &TaskDue, hold: Hold, memory: &mut Memory) -> Result<Step> {
        let history = crate::tasks::read_again("a wait's attempt history", || async {
            match due.fence {
                Some(fence) => self.stores.attempt_history(&due.task, fence).await,
                None => self.stores.task(&due.task).await,
            }
        })
        .await?;
        let Some(history) = history else {
            memory.passed.push(due.clone());
            return Ok(Step::Again);
        };
        let fence = due.fence.unwrap_or_default();
        let wait = history.task.wait.as_ref().filter(|w| w.fence == fence && !w.is_armed());
        let Some(wait) = wait else {
            // The log moved on since the queue was read.
            memory.passed.push(due.clone());
            return Ok(Step::Again);
        };
        if waits::answered(&history.task) {
            tracing::debug!(task = %due.task, "the person waited on answered: the answer is the ant's prompt");
            memory.woken.push(due.clone());
            return Ok(Step::Again);
        }
        let Some(thread) = due.thread.clone().or_else(|| self.thread_of(&history.task)) else {
            tracing::warn!(task = %due.task, "a fired wait of an attempt on no thread of the ant; passing it over");
            memory.passed.push(due.clone());
            return Ok(Step::Again);
        };
        let trails = history.task.live_attempt().map_or_default(|a| a.trails);
        if let Some(why) = hold.for_attempt(trails) {
            tracing::debug!(task = %due.task, ?why, "no fallback up enforces the trail gate of the attempt; waking it later");
            memory.ungated.push(due.clone());
            return Ok(Step::Skipped);
        }
        let id = waits::wake_id(&due.task, fence, wait);
        let text = wake_text(due, &history.task, trails);
        let replaces = waits::replaced_wake(&history, fence);
        match self.wakes.wake_replacing(&id, thread, &text, replaces.as_deref()).await {
            Ok(thread) => {
                tracing::info!(task = %due.task, %thread, "woke the ant: its wait fired");
                memory.woken.push(due.clone());
                Ok(Step::Again)
            }
            Err(e) => {
                let reconciled = self
                    .wakes
                    .progress()
                    .get(&id)
                    .await
                    .is_ok_and(|record| record.is_some_and(|record| record.reconcile_attempts != 0));
                if reconciled && !self.wakes.wait_publish_active(&id) {
                    memory.woken.push(due.clone());
                    return Ok(Step::Again);
                }
                tracing::warn!(task = %due.task, error = %e, "waking the ant for its fired wait");
                Ok(Step::Later)
            }
        }
    }

    /// Ask the keeper to start an attempt on `due` as the ant, on the task's thread for it or a new one, then wake
    /// the ant there: a refusal passes it over for the next, no answer leaves it pending ([`PendingStart`]).
    async fn start(&self, due: &TaskDue, hold: Hold, memory: &mut Memory) -> Result<Step> {
        if !self.wakes.has_room() {
            tracing::info!(task = %due.task, "the ant was woken as often as an hour allows; starting the task later");
            return Ok(Step::Later);
        }
        let Some(task) = crate::tasks::read_again("the task to start", || self.stores.last(&due.task)).await? else {
            memory.passed.push(due.clone());
            return Ok(Step::Again);
        };
        let colony = self.trails.colony().await;
        let trails = super::trail_rule(&task, colony, self.trails.ant);
        if let Some(why) = hold.for_attempt(trails) {
            tracing::debug!(task = %due.task, ?why, "no fallback up enforces the trail gate the attempt needs; starting it later");
            memory.ungated.push(due.clone());
            return Ok(Step::Skipped);
        }
        let opening = match self.thread_of(&task) {
            Some(thread) => Opening { thread, root: None, outside: None },
            None => self.open(&due.task, &task).await?,
        };
        let change = TaskChange::AttemptStarted {
            ant: self.ant.clone(),
            thread: opening.thread.clone(),
            machine: self.machine.clone(),
            trails,
            channel: opening.root.as_ref().map(|root| root.channel.clone()),
            focus_seq: Some(due.focus_seq),
        };
        let request =
            TaskRequest::new(&Requester::Ant(self.ant.clone()), TaskOp::Change { task: due.task.clone(), change });
        let Some(mut start) = self.starts.begin() else {
            tracing::debug!(task = %due.task, "the daemon stops; starting no attempt");
            return Ok(Step::Later);
        };
        start.track(&due.task, &request);
        let outcome = self.keeping.ask(&request).await;
        let mut pending = PendingStart { due: due.clone(), request, opening, trails, task, start };
        match self.decide(&pending.due, outcome, memory) {
            Started::At(fence) => {
                pending.start.started(fence);
                pending.start.settled();
                if self.starts.stopping() {
                    Ok(Step::Later)
                } else {
                    Box::pin(self.queue_wake(pending, fence, memory)).await;
                    Ok(if self.send_unsent(memory).await { Step::Again } else { Step::Later })
                }
            }
            Started::Not(step) => {
                pending.start.settled();
                Ok(step)
            }
            Started::Unknown => {
                tracing::warn!(task = %due.task, "no keeper answered starting an attempt; settling it by the task's log");
                pending.start.pending(&due.task, &pending.request);
                memory.pending.push(pending);
                Ok(Step::Later)
            }
        }
    }

    /// How the keeper's answer to a start of `due` leaves it: a refusal passes it over for the next, or tries again
    /// later.
    fn decide(&self, due: &TaskDue, outcome: Result<Option<TaskOutcome>>, memory: &mut Memory) -> Started {
        match outcome {
            Ok(Some(TaskOutcome::Applied { last, .. })) => Started::At(last),
            Ok(Some(TaskOutcome::Refused { refusal: TaskRefusal::BoardPaused { board, .. } })) => {
                tracing::info!(%board, task = %due.task, "the board is paused; starting none of its tasks until resumed");
                memory.paused.push(board);
                Started::Not(Step::Again)
            }
            Ok(Some(TaskOutcome::Refused { refusal })) if passes(&refusal) => {
                tracing::debug!(task = %due.task, %refusal, "the keeper refused the attempt; taking the next task");
                memory.passed.push(due.clone());
                Started::Not(Step::Again)
            }
            Ok(Some(TaskOutcome::Refused { refusal })) => {
                tracing::warn!(task = %due.task, %refusal, "starting an attempt; trying again later");
                Started::Not(Step::Later)
            }
            Ok(Some(TaskOutcome::Changed { .. })) => Started::Not(Step::Again),
            Ok(Some(_)) => {
                tracing::warn!(task = %due.task, "unexpected blocker ledger answer to an attempt start");
                Started::Not(Step::Later)
            }
            Ok(None) => Started::Unknown,
            Err(e) => {
                tracing::warn!(task = %due.task, error = format!("{e:#}"), "starting an attempt");
                Started::Unknown
            }
        }
    }

    /// Settle the starts no answer settled yet, queueing the wakes of those that started.
    async fn settle_pending(&self, memory: &mut Memory) {
        for mut pending in std::mem::take(&mut memory.pending) {
            let stopped = self.starts.stopping();
            let settled = if stopped {
                self.logged(&pending).await.map(|started| started.unwrap_or(Started::Unknown))
            } else {
                self.settle(&pending, memory).await
            };
            match settled {
                Ok(Started::At(fence)) => {
                    pending.start.started(fence);
                    pending.start.settled();
                    if !self.starts.stopping() {
                        Box::pin(self.queue_wake(pending, fence, memory)).await;
                    }
                }
                Ok(Started::Not(_)) => {
                    pending.start.settled();
                }
                Ok(Started::Unknown) => memory.pending.push(pending),
                Err(e) => {
                    tracing::warn!(task = %pending.due.task, error = format!("{e:#}"), "settling an attempt's start");
                    memory.pending.push(pending);
                }
            }
        }
    }

    /// How the start `pending` stands: as the task's log holds it, else as the keeper answers the same request again.
    async fn settle(&self, pending: &PendingStart, memory: &mut Memory) -> Result<Started> {
        if let Some(started) = self.logged(pending).await? {
            return Ok(started);
        }
        let outcome = self.keeping.ask(&pending.request).await;
        if matches!(outcome, Ok(Some(TaskOutcome::Refused { refusal: TaskRefusal::Expired }))) {
            // Expired by the keeper's clock and not stored: unless the log holds it by now, the task may start afresh.
            let started = self.logged(pending).await?;
            if started.is_none() {
                tracing::info!(task = %pending.due.task, "an attempt's start asked with no answer never started");
            }
            return Ok(started.unwrap_or(Started::Not(Step::Again)));
        }
        Ok(match self.decide(&pending.due, outcome, memory) {
            Started::Not(Step::Later) => Started::Unknown,
            started => started,
        })
    }

    /// The attempt the log holds `pending` started, if it does, with no wake when it moved on since.
    async fn logged(&self, pending: &PendingStart) -> Result<Option<Started>> {
        let Some(history) = self.stores.task(&pending.due.task).await? else { return Ok(None) };
        let fence = history.events.iter().find_map(|(seq, event)| {
            let start = matches!(event.change, TaskChange::AttemptStarted { .. });
            (start && event.request == Some(pending.request.id)).then_some(*seq)
        });
        Ok(fence.map(|fence| {
            if wake_is_current_at(&history.task, fence, AttemptWake::Start, None) {
                Started::At(fence)
            } else {
                tracing::info!(task = %pending.due.task, fence, "an attempt started with no answer moved on; not waking it");
                Started::Not(Step::Again)
            }
        }))
    }

    /// Queue the wake of the attempt `pending` started, at `fence`.
    async fn queue_wake(&self, pending: PendingStart, fence: u64, memory: &mut Memory) {
        let PendingStart { due, opening: Opening { thread, root, outside }, trails, task, .. } = pending;
        let channel = root.as_ref().map(|root| root.channel.as_str());
        tracing::info!(task = %due.task, %thread, fence, channel, "started an attempt");
        let mut text = wake_text(&due, &task, trails);
        if let Some(outside) = outside {
            text.push_str("\n\n[ants] ");
            text.push_str(&outside);
            self.note(&due.task, outside).await;
        }
        memory.unsent.push(Unsent { id: start_wake_id(&due.task, fence), thread, text, root });
    }

    /// Send the wakes of the attempts started not sent yet: whether all went. They are kept in memory only: an attempt
    /// whose daemon stopped before its wake went is found lost by the daemon serving the ant next
    /// ([`crate::tasks::attempts::lost`]), and started again on its thread.
    async fn send_unsent(&self, memory: &mut Memory) -> bool {
        if self.starts.stopping() {
            return false;
        }
        let mut kept = Vec::new();
        for mut unsent in std::mem::take(&mut memory.unsent) {
            if let Some(root) = &unsent.root {
                if let Err(e) = crate::bus::store(self.js, root.subject(), root, &root.id.to_string()).await {
                    tracing::warn!(
                        wake = unsent.id,
                        error = format!("{e:#}"),
                        "posting the top-level post of an attempt's thread; trying again later"
                    );
                    kept.push(unsent);
                    continue;
                }
                let thread = &unsent.thread;
                tracing::info!(channel = %root.channel, %thread, "posted the top-level post of a thread");
                unsent.root = None;
            }
            match self.wakes.wake(&unsent.id, unsent.thread.clone(), &unsent.text).await {
                Ok(thread) => tracing::info!(%thread, wake = unsent.id, "woke the ant: an attempt started"),
                Err(e) => {
                    tracing::warn!(wake = unsent.id, error = %e, "waking the ant for its attempt; trying again later");
                    kept.push(unsent);
                }
            }
        }
        memory.unsent = kept;
        memory.unsent.is_empty()
    }

    /// Forget the boards remembered paused that read unpaused now, or gone; one that cannot be read stays paused.
    async fn forget_resumed(&self, memory: &mut Memory) {
        let mut paused = Vec::new();
        for board in std::mem::take(&mut memory.paused) {
            match self.stores.board(&board).await {
                Ok(Some(read)) if read.paused.is_some() => paused.push(board),
                Ok(_) => tracing::info!(%board, "the board is no longer paused; starting its tasks again"),
                Err(_) => paused.push(board),
            }
        }
        memory.paused = paused;
    }

    /// The thread of `task` for the ant, from an attempt before.
    fn thread_of(&self, task: &Task) -> Option<ThreadId> {
        task.thread_for(&Assignee::Ant { ant: self.ant.clone() }).cloned()
    }

    /// The new thread of an attempt at `task`, `id`: in the channel its board names, opened by the ant's top-level post
    /// there, once the ant is a member; or an ordinary one, saying why when the board names a channel.
    async fn open(&self, id: &TaskId, task: &Task) -> Result<Opening> {
        let board = id.board();
        let channel = self.stores.board(&board).await.context("reading the task's board")?.and_then(|b| b.channel);
        let Some(channel) = channel else {
            return Ok(Opening { thread: ThreadId::generate(), root: None, outside: None });
        };
        let text = format!("Working on {id}: {}", task.title);
        let root = ChannelPost::task_root(channel.clone(), self.ant.clone(), id.clone(), text);
        Ok(match self.join(&channel, id, &root.thread_id).await {
            Ok(()) => Opening { thread: root.thread_id.clone(), root: Some(root), outside: None },
            Err(why) => {
                tracing::warn!(task = %id, %channel, why, "starting the task's thread outside its board's channel");
                let outside = format!(
                    "The thread of {id} is an ordinary one, not in #{channel}, which board {board} names: {why}."
                );
                Opening { thread: ThreadId::generate(), root: None, outside: Some(outside) }
            }
        })
    }

    /// Make the ant a member of `channel`, the one the board of `task` names, for the thread `thread`: asked of the
    /// channel manager when it is not one; why not when it cannot.
    async fn join(&self, channel: &ChannelId, task: &TaskId, thread: &ThreadId) -> Result<(), String> {
        let read = async {
            let kv = self.js.get_key_value(CHANNELS_BUCKET).await.context("opening the channels")?;
            crate::channel::load(&kv, channel).await
        };
        match read.await {
            Ok(crate::channel::Stored::Entry(entry, _)) if entry.is_member(self.ant) => return Ok(()),
            Ok(crate::channel::Stored::Entry(..)) => {}
            Ok(crate::channel::Stored::Missing) => return Err("the channel does not exist".to_owned()),
            Ok(crate::channel::Stored::Unreadable(_)) => return Err("the channel's entry is unreadable".to_owned()),
            Err(e) => return Err(format!("the channel could not be read ({e:#})")),
        }
        let request =
            ChannelAdminRequest::join_for_task(channel.clone(), self.ant.clone(), task.clone(), thread.clone());
        match self.channels.request(request).await {
            Ok(Some(reply)) => match reply.outcome {
                ChannelAdminOutcome::Applied { .. } => Ok(()),
                ChannelAdminOutcome::Refused { refusal } => {
                    Err(format!("the channel manager refused to add {} ({refusal})", self.ant))
                }
            },
            Ok(None) => Err(format!("the channel manager did not answer adding {}", self.ant)),
            Err(e) => Err(format!("asking the channel manager to add {} failed ({e:#})", self.ant)),
        }
    }

    /// Note `note` on `task` as the ant, if the keeper takes it: the note is told on the wake too.
    async fn note(&self, task: &TaskId, note: String) {
        let note = note.chars().map(|c| if c.is_control() { ' ' } else { c }).take(MAX_TASK_REASON).collect();
        let change = TaskChange::Noted { note };
        let request =
            TaskRequest::new(&Requester::Ant(self.ant.clone()), TaskOp::Change { task: task.clone(), change });
        let failed = match self.keeping.ask(&request).await {
            Ok(Some(TaskOutcome::Applied { .. } | TaskOutcome::Changed { .. })) => return,
            Ok(Some(TaskOutcome::Refused { refusal })) => refusal.to_string(),
            Ok(Some(_)) => "unexpected blocker ledger answer to a task note".to_owned(),
            Ok(None) => "no keeper answered".to_owned(),
            Err(e) => format!("{e:#}"),
        };
        tracing::warn!(%task, error = failed, "noting why the task's thread is outside its board's channel");
    }
}

impl Memory {
    /// Forget the wakes and passes of entries no longer in `own` or `pool` as they were.
    fn forget_gone(&mut self, own: &[TaskDue], pool: &[TaskDue]) {
        let present = || own.iter().chain(pool);
        self.passed.retain(|p| present().any(|d| same(p, d)));
        self.woken.retain(|w| present().any(|d| same(w, d)));
    }

    /// Leave out of `entries` the tasks due for a new attempt on a board remembered paused: the live attempts there,
    /// their fired waits among them, go on.
    fn skip_paused(&self, entries: &mut Vec<TaskDue>) {
        let new = |d: &TaskDue| matches!(d.reason, DueReason::Ready | DueReason::Pool);
        entries.retain(|d| !(new(d) && self.paused.contains(&d.task.board())));
    }
}

/// Whether a refusal of an attempt passes its entry over for the next: the task is not the ant's to start now, not
/// that the keeper could not decide.
fn passes(refusal: &TaskRefusal) -> bool {
    !matches!(
        refusal,
        TaskRefusal::Busy { .. } | TaskRefusal::Expired | TaskRefusal::NoLog | TaskRefusal::Unreadable { .. }
    )
}

/// Fail on the end of the watch, or its error.
fn end_of(change: Option<Result<kv::Entry, kv::WatcherError>>) -> Result<()> {
    match change {
        Some(Ok(_)) => Ok(()),
        Some(Err(e)) => Err(e).context("watching the task queue"),
        None => anyhow::bail!("the watch of the task queue ended"),
    }
}

#[cfg(test)]
mod tests;
