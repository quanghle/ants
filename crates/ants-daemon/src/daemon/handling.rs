//! Handling one message its thread's turn came for: taking it up unless withdrawn, answering it, and settling a
//! failed attempt as a retry, a hold or a dead letter.

use std::time::SystemTime;

use ants_proto::{ChannelId, Envelope, Hold, Role, State, ThreadId, TrailStart, UserId, WEBHOOK_ALLOW};
use anyhow::Result;
use async_nats::jetstream;

use crate::bus;
use crate::delivery::attempts::{Marker, TakenUp};
use crate::delivery::dead::Attempt;
use crate::harness::SignedOut;
use crate::limits::breaker::StartFailed;
use crate::limits::ratelimit::Limited;
use crate::monitoring::status;
use crate::worktrees::WorktreeFailed;

use super::burial::Letter;
use super::delivery::reply_id;
use super::holds::Stalled;
use super::queue::{Place, Retry, queued_message};
use super::steering::Requeue;
use super::{Handling, InHand, Inbox, Incoming, MAX_ATTEMPTS, MAX_DELIVER, Steered};

/// Who withdrew a message before the ant was prompted with it.
struct Withdrawal {
    by: UserId,
    /// The human an assistant withdrew it for.
    on_behalf_of: Option<UserId>,
    /// Whether the assistant recorded it under a key of its own, the human untold yet.
    recorded: bool,
    /// What the message was held for when it was withdrawn.
    held: Option<Hold>,
}

/// How handling a message ended.
pub(super) enum Handled {
    /// Answered, acked or buried.
    Done,
    /// Failed; its thread waits for the redelivery.
    Retry(Retry),
    /// The harness is signed out: the message, as it arrived, waits in hand for it to be signed in.
    SignedOut(Box<InHand>),
    /// A provider limit: the message, as it arrived, waits in hand for the backoff to pass.
    Limited(Box<InHand>),
    /// A task wake waits in hand for the daily spend cap to renew.
    Capped(Box<InHand>),
    /// The harness keeps failing to start: the message, as it arrived, waits in hand for a check to start it.
    Broken(Box<InHand>),
    /// A fallback turned the message away: it goes, as it arrived, to the next one, or waits like the others.
    Failover(Box<InHand>),
    /// The thread is a task attempt needing a trail while the ant's own harness cannot answer and no fallback up
    /// enforces the gate: the message, as it arrived, waits in hand, spending no attempt, for the own harness or such
    /// a fallback.
    Gated(Box<InHand>),
    /// The message steered its thread's prompt, which did not take it or failed: it waits, as it arrived, for a
    /// prompt of its own, ahead of the others.
    Requeued(Box<InHand>),
    /// Handling failed only for the hub, its store full or out of reach: the message, as it arrived, waits in hand for
    /// it, spending no attempt.
    Stalled(Box<InHand>),
    /// Its thread's git worktree could not be made, so nothing ran: the message, as it arrived, waits in hand, spending
    /// no attempt, until the time given, its thread's later messages behind it ([`Inbox::wait_for_worktree`]).
    NoWorktree(Box<InHand>, tokio::time::Instant),
}

/// Why a message no harness was started for waits in hand ([`Inbox::unstarted`]).
enum Unstarted {
    Broken,
    NoWorktree(tokio::time::Instant),
}

/// What became of a message as it was taken up ([`Inbox::take_up`]).
enum Taken {
    Up,
    Withdrawn(Withdrawal),
    Finished,
}

enum Arrival {
    Prompt,
    Quiet,
    DeclineReview,
}

/// What a message is as ants' own wake of an attempt at a task ([`Inbox::task_wake`]).
enum TaskWake {
    /// A wake whose turn passed, acked unprompted.
    Passed,
    /// Any other message, with the channel of a current wake or a forge notice on a live task's channel thread.
    Current(Option<ChannelId>),
    /// The task evidence was unavailable, so its wake cannot yet be judged.
    Unavailable(anyhow::Error),
}

enum Preflight {
    Ready,
    Passed,
    Gated,
}

impl Inbox<'_> {
    /// Answer one message. A failed attempt is redelivered after a delay, and the last one becomes a dead letter; one
    /// the harness failed for want of signing in, or for a provider limit, or whose thread's git worktree could not be
    /// made ([`Inbox::wait_for_worktree`]), is no attempt, and is handed back to wait,
    /// as is one that failed only for the hub, its store full or out of reach ([`Inbox::stalled_by`]). A reply past
    /// the server's `max_payload` is never worth another prompt: the message becomes a dead letter at once. A delivery
    /// the server made while a copy of the message was in hand is no attempt either ([`super::holds::Uncounted`]).
    /// Returns its thread, and how handling ended.
    pub(super) async fn handle(&self, incoming: Incoming, msg: jetstream::Message) -> (ThreadId, Handled) {
        let seq = msg.info().map(|info| info.stream_sequence);
        let handled = crate::sync::boxed(|| self.handle_delivery(incoming, msg)).await;
        if let (Ok(seq), Handled::Done) = (seq, &handled.1) {
            self.holds.uncounted.forget(seq);
            self.holds.worktree.forget(seq);
        }
        handled
    }

    /// [`Inbox::handle`], but for forgetting the deliveries of the message that were no attempt once it is done.
    async fn handle_delivery(&self, mut incoming: Incoming, msg: jetstream::Message) -> (ThreadId, Handled) {
        let _working = self.workload.working_on(&incoming.envelope);
        let arrived = incoming.clone();
        let thread = incoming.envelope.thread_id.clone();
        let (delivered, seq, stored) = match msg.info() {
            Ok(info) => (info.delivered, info.stream_sequence, info.published.into()),
            Err(e) => {
                self.bury_unanswerable(&msg, &format!("no delivery info: {e}")).await;
                return (thread, Handled::Done);
            }
        };
        crate::sync::boxed(|| self.thread_origin(&mut incoming, seq)).await;
        crate::sync::boxed(|| self.sender_claims(&mut incoming, seq)).await;
        crate::sync::boxed(|| self.owner_landed(&incoming, &msg)).await;
        match crate::sync::boxed(|| self.settled_before(Handling { incoming: &incoming, msg: &msg, seq })).await {
            Ok(true) => return (thread, Handled::Done),
            Ok(false) => {}
            Err(e) => return self.stall(&arrived, msg, &e).await,
        }
        if crate::sync::boxed(|| self.late_taken(Handling { incoming: &incoming, msg: &msg, seq })).await {
            return (thread, Handled::Done);
        }
        match crate::sync::boxed(|| self.preflight(&mut incoming, &msg, seq)).await {
            Ok(Preflight::Ready) => {}
            Ok(Preflight::Passed) => return (thread, Handled::Done),
            Ok(Preflight::Gated) => return (thread, Handled::Gated(Box::new((arrived, msg)))),
            Err(e) => return self.stall(&arrived, msg, &e).await,
        }
        // Deliveries made while a copy was in hand are no attempt, but the server gives none past MAX_DELIVER.
        let (attempt, delivered) = self.attempt_of(seq, delivered);
        // Taken up before anything is done for it, unless a human withdrew it first (`ants withdraw`).
        let result = match crate::sync::boxed(|| self.take_up(&incoming.envelope, stored)).await {
            Ok(Taken::Withdrawn(by)) => self.withdrawn(Handling { incoming: &incoming, msg: &msg, seq }, &by).await,
            Ok(Taken::Finished) => self.done(&msg, seq).await,
            Ok(Taken::Up) => crate::sync::boxed(|| self.take(&mut incoming, &msg, seq, attempt)).await,
            Err(e) => Err(e),
        };
        let Err(e) = result else {
            self.settled_holds();
            return (thread, Handled::Done);
        };
        if let Some(capped) = e.downcast_ref::<super::prompt::CappedWake>() {
            self.hold_daily_wake(Handling { incoming: &incoming, msg: &msg, seq }, &capped.id, &capped.cap).await;
            return (thread, Handled::Capped(Box::new((arrived, msg))));
        }
        if e.is::<Requeue>() {
            return (thread, Handled::Requeued(Box::new((arrived, msg))));
        }
        if self.passed_over(&e, &arrived).await {
            return (thread, Handled::Failover(Box::new((arrived, msg))));
        }
        match self.unstarted(&e, &arrived, seq).await {
            Some(Unstarted::Broken) => return (thread, Handled::Broken(Box::new((arrived, msg)))),
            Some(Unstarted::NoWorktree(until)) => {
                return (thread, Handled::NoWorktree(Box::new((arrived, msg)), until));
            }
            None => {}
        }
        if let Some(signed_out) = e.downcast_ref::<SignedOut>() {
            self.wait_for_sign_in(&arrived, signed_out).await;
            return (thread, Handled::SignedOut(Box::new((arrived, msg))));
        }
        self.holds.sign_in.settled();
        if let Some(limited) = e.downcast_ref::<Limited>() {
            self.wait_out_limit(&arrived, limited).await;
            return (thread, Handled::Limited(Box::new((arrived, msg))));
        }
        self.holds.throttle.settled();
        // On the overdue delivery a message is a dead letter all the same: out of the hub's reach it goes to the
        // machine's outbox.
        let stalled = self.stalled_by(&e).await;
        if let Some(why) = stalled.filter(|why| *why != Stalled::OutOfReach || attempt != Attempt::Overdue) {
            self.wait_for_hub(&arrived, why, &e);
            return (thread, Handled::Stalled(Box::new((arrived, msg))));
        }
        tracing::error!(%thread, error = format!("{e:#}"), "handling message");
        status::state(self.client, self.ant, &thread, State::Failed);
        // A failed last attempt, an overdue one that failed to send its recorded reply or kept answer, or one too large
        // to send: no delivery follows.
        if attempt != Attempt::Early || bus::too_large(&e) {
            let error = if stalled.is_some() { overdue() } else { format!("{e:#}") };
            match self.bury(&incoming, &msg, &error).await {
                Ok(()) => {
                    self.marks.attempts.forget(seq).await;
                    self.marks.attempts.finish(&incoming.envelope).await;
                    return (thread, Handled::Done);
                }
                // Kept on the machine ([`Inbox::bury_letter`]): buried once the hub takes it.
                Err(bury) if self.stalled_by(&bury).await.is_some() => return self.stall(&arrived, msg, &bury).await,
                // The overdue delivery tries again.
                Err(bury) => tracing::warn!(error = format!("{bury:#}"), "dead-lettering"),
            }
        }
        // Withdrawable until its redelivery, unless that only sends the reply it stored again.
        if delivered < MAX_DELIVER
            && !matches!(self.marks.attempts.get(seq, &incoming.envelope).await, Ok(Some(Marker::Replied(_))))
        {
            self.marks.attempts.retrying(&incoming.envelope, None).await;
        }
        bus::nak(&msg, Some(self.pacing.retry_delay)).await;
        self.metrics.retried();
        let retry = (delivered < MAX_DELIVER).then(|| Retry {
            seq,
            // Redelivery may lag behind the delay; past this the thread goes on without the message.
            until: tokio::time::Instant::now() + self.pacing.retry_delay * 3,
            queued: queued_message(&arrived, &msg, Place::Retry),
        });
        (thread, retry.map_or(Handled::Done, Handled::Retry))
    }

    async fn preflight(&self, incoming: &mut Incoming, msg: &jetstream::Message, seq: u64) -> Result<Preflight> {
        let thread = &incoming.envelope.thread_id;
        match crate::sync::boxed(|| self.task_wake(Handling { incoming, msg, seq })).await {
            TaskWake::Passed => return Ok(Preflight::Passed),
            TaskWake::Current(channel) => incoming.task_channel = channel,
            TaskWake::Unavailable(e) => {
                if self.stalled_by(&e).await.is_some() {
                    return Err(e);
                }
                tracing::warn!(%thread, error = format!("{e:#}"), "reading the task of a wake; prompting it");
            }
        }
        match self.gate_held(&incoming.envelope).await {
            Ok(true) => Ok(Preflight::Gated),
            Ok(false) => Ok(Preflight::Ready),
            Err(e) => {
                if self.stalled_by(&e).await.is_some() {
                    return Err(e);
                }
                tracing::warn!(%thread, error = format!("{e:#}"), "the live task attempt cannot be read; holding the trail gate closed");
                Ok(Preflight::Gated)
            }
        }
    }

    /// Whether `arrived`, the message at stream sequence `seq` whose handling failed with `e`, waits in hand because no
    /// harness was started for it: the harness keeps failing to start ([`Inbox::wait_for_repair`]), or its thread's git
    /// worktree could not be made ([`Inbox::wait_for_worktree`]). Notes with the breaker whether the harness started.
    async fn unstarted(&self, e: &anyhow::Error, arrived: &Incoming, seq: u64) -> Option<Unstarted> {
        let thread = &arrived.envelope.thread_id;
        match e.downcast_ref::<StartFailed>() {
            Some(failed) => {
                let hold = self.holds.breaker.failed(thread, &self.redactor.redact(&failed.detail))?;
                self.marks.attempts.release(&arrived.envelope).await;
                self.wait_for_repair(arrived, failed, hold).await;
                Some(Unstarted::Broken)
            }
            // No harness was started: the breaker learns nothing of it.
            None if e.is::<WorktreeFailed>() => {
                self.wait_for_worktree(arrived, seq, e).await.map(Unstarted::NoWorktree)
            }
            None => {
                self.holds.breaker.settled();
                None
            }
        }
    }

    /// The harness answered: the holds that wait for it to are over.
    fn settled_holds(&self) {
        self.holds.sign_in.settled();
        self.holds.throttle.settled();
        self.holds.breaker.settled();
    }

    /// The attempt delivery `delivered` of the message at stream sequence `seq` is, and the deliveries the server counted.
    fn attempt_of(&self, seq: u64, delivered: i64) -> (Attempt, i64) {
        let (counted, delivered) = self.holds.uncounted.standing(seq, delivered);
        (Attempt::of(counted.max(delivered - (MAX_DELIVER - MAX_ATTEMPTS)), MAX_ATTEMPTS), delivered)
    }

    /// Hold `arrived`, whose handling failed with `e` only for the hub ([`Inbox::stalled_by`]), in hand.
    async fn stall(&self, arrived: &Incoming, msg: jetstream::Message, e: &anyhow::Error) -> (ThreadId, Handled) {
        let why = self.stalled_by(e).await.unwrap_or(Stalled::OutOfReach);
        self.wait_for_hub(arrived, why, e);
        (arrived.envelope.thread_id.clone(), Handled::Stalled(Box::new((arrived.clone(), msg))))
    }

    /// Finish `incoming`, the message at stream sequence `seq`, if an earlier delivery of it settled it already: its
    /// reply or dead letter is stored. True if so; an error when its dead letter, kept on the machine, waits for the hub
    /// ([`Inbox::stalled_by`]).
    async fn settled_before(&self, Handling { incoming, msg, seq }: Handling<'_>) -> Result<bool> {
        let envelope = &incoming.envelope;
        let thread = &envelope.thread_id;
        if self.marks.answered.has(envelope).await {
            // Its ack failed, as while a leaf node's uplink is down; its reply is in the stream or on its way there.
            tracing::info!(%thread, "acking a message whose reply is stored already");
            self.settle_blocker_batch(incoming).await?;
            match bus::double_ack(self.client, msg).await {
                Ok(()) => {
                    self.marks.attempts.forget(seq).await;
                    self.marks.attempts.finish(envelope).await;
                    self.marks.answered.forget(envelope).await;
                }
                Err(e) => tracing::warn!(%thread, error = format!("{e:#}"), "acking a message whose reply is stored"),
            }
            return Ok(true);
        }
        let Some(kept) = self.marks.buried.get(envelope).await else { return Ok(false) };
        // Its dead letter went to the machine's outbox while the hub was out of reach, or was kept on the machine while
        // the hub could not store it; the redelivery, or the retry of the message held in hand, finishes it.
        tracing::info!(%thread, "burying a message whose dead letter is kept");
        match self.bury_letter(incoming, msg, &kept.dead, Letter::Kept).await {
            Ok(()) => {
                self.marks.attempts.forget(seq).await;
                self.marks.attempts.finish(envelope).await;
            }
            Err(e) if self.stalled_by(&e).await.is_some() => return Err(e),
            Err(e) => tracing::error!(%thread, error = format!("{e:#}"), "dead-lettering"),
        }
        Ok(true)
    }

    /// Whether `incoming` is a late reply to `ask_ant` that `check_inbox` took while it waited its turn, now acked
    /// unprompted. Failing to tell, it is prompted.
    async fn late_taken(&self, Handling { incoming, msg, seq }: Handling<'_>) -> bool {
        let envelope = &incoming.envelope;
        let Some(mcp) = self.mcp.filter(|_| incoming.late) else { return false };
        let thread = &envelope.thread_id;
        match mcp.late_turn(envelope).await {
            Ok(true) => false,
            Ok(false) => {
                tracing::info!(%thread, from = %envelope.from, "check_inbox took the late reply; not prompting it");
                match self.done(msg, seq).await {
                    Ok(()) => self.marks.attempts.finish(envelope).await,
                    Err(e) => tracing::warn!(%thread, error = format!("{e:#}"), "acking a late reply"),
                }
                true
            }
            Err(e) => {
                tracing::warn!(%thread, error = format!("{e:#}"), "noting the prompt of a late reply");
                false
            }
        }
    }

    /// What `incoming` is as ants' own wake of an attempt at a task. One whose turn passed is acked unprompted: the
    /// attempt is no longer live, or moved past what the wake is for ([`crate::tasks::dispatch::wake_is_current`]).
    /// So goes the start wake of an attempt a stopped daemon held, redelivered once the daemon after it ended that
    /// attempt lost and started the next one on the same thread, whose own wake starts the ant's work: its turn would
    /// act on the next attempt, the task tools finding the task by thread. So goes too a wake the stopped daemon took up,
    /// redelivered with its attempt still live, once the ant acted on it: a start wake or a reminder after the ant set
    /// a wait, a wait's wake after it set another. The wake is judged once the attempts held as the daemon started are
    /// settled ([`crate::tasks::attempts::lost`]), as until then an attempt the daemon before held is still live.
    /// Failing to tell transiently, it waits for evidence; a definitive failure is prompted. A current wake comes with
    /// the channel its thread started in, if it did, where its answer is posted ([`Incoming::task_channel`]). A forge
    /// notice, which can start or join a turn, takes that channel from the ant's live attempt on its thread.
    async fn task_wake(&self, Handling { incoming, msg, seq }: Handling<'_>) -> TaskWake {
        use crate::tasks::attempts::lost::SETTLE_LONGEST;
        let envelope = &incoming.envelope;
        let Some(stores) = &self.tasks else { return TaskWake::Current(None) };
        let wake = envelope.wake_id().filter(|_| envelope.wake_provider() == Some(crate::provider::ANTS));
        let Some((task, fence, what)) = wake.and_then(crate::tasks::dispatch::wake_attempt) else {
            return if incoming.forge_notice() {
                let channel = (incoming.steered == Steered::Joining)
                    .then(|| self.running.steers.task_channel(&envelope.thread_id))
                    .flatten();
                match self.forge_task_channel(stores, &envelope.thread_id).await {
                    Ok(current) => TaskWake::Current(current.or(channel)),
                    Err(e) if channel.is_some() => {
                        tracing::warn!(thread = %envelope.thread_id, error = format!("{e:#}"), "reading the task of a forge notice; keeping the running task wake's channel");
                        TaskWake::Current(channel)
                    }
                    Err(e) => TaskWake::Unavailable(e),
                }
            } else {
                TaskWake::Current(None)
            };
        };
        let thread = &envelope.thread_id;
        if !self.takeover.wait(SETTLE_LONGEST).await {
            tracing::warn!(%thread, %task, "the attempts held as the daemon started are not settled; judging the wake");
        }
        let current = async || -> Result<Option<ants_proto::Task>> {
            let Some(task) = crate::tasks::read_again("the task of a wake", || stores.last(&task)).await? else {
                return Ok(None);
            };
            if !crate::tasks::dispatch::wake_is_current_at(&task, fence, what, None) {
                return Ok(None);
            }
            if what == crate::tasks::dispatch::AttemptWake::Remind
                && task.wait.as_ref().is_some_and(|wait| wait.fence == fence)
            {
                let history =
                    crate::tasks::read_again("the reminder of a wake", || stores.attempt_history(&task.id, fence))
                        .await?;
                if history.is_none_or(|history| !crate::tasks::dispatch::wake_is_current(&history, fence, what)) {
                    return Ok(None);
                }
            }
            Ok(Some(task))
        };
        match current().await {
            Ok(Some(task))
                if task.live_attempt().is_some_and(|attempt| attempt.ant == *self.ant && attempt.thread == *thread) =>
            {
                if let Some(worktrees) = self.pool.worktrees() {
                    worktrees.works_on(thread, &task.id).await;
                }
                return TaskWake::Current(task.thread_channel(thread).cloned());
            }
            Ok(_) => {}
            Err(e) => return TaskWake::Unavailable(e),
        }
        tracing::info!(%thread, %task, fence, wake, "the turn of the wake passed; not prompting it");
        match self.done(msg, seq).await {
            Ok(()) => self.marks.attempts.finish(envelope).await,
            Err(e) => tracing::warn!(%thread, error = format!("{e:#}"), "acking the wake of an attempt that moved on"),
        }
        TaskWake::Passed
    }

    /// The channel recorded for `thread` by a task this ant holds live, if any. The queue identifies the attempt;
    /// the task log verifies its fence and ant before its recorded thread channel is used.
    async fn forge_task_channel(&self, stores: &crate::tasks::Stores, thread: &ThreadId) -> Result<Option<ChannelId>> {
        let due =
            crate::tasks::read_again("the ant's tasks for a forge notice", || stores.due_checked(self.ant)).await?;
        let Some(due) = due.iter().find(|due| {
            due.fence.is_some()
                && due.thread.as_ref() == Some(thread)
                && matches!(
                    due.reason,
                    ants_proto::DueReason::Running | ants_proto::DueReason::Parked | ants_proto::DueReason::WaitFired
                )
        }) else {
            return Ok(None);
        };
        let task = crate::tasks::read_again("the task of a forge notice", || stores.last(&due.task)).await?;
        Ok(task.and_then(|task| {
            let attempt = task.live_attempt()?;
            (attempt.ant == *self.ant && attempt.thread == *thread && Some(attempt.fence) == due.fence)
                .then(|| task.thread_channel(thread).cloned())
                .flatten()
        }))
    }

    /// Handle the message at stream sequence `seq`, taken up: answer it, or bury it when overdue, unless an earlier
    /// attempt left its reply or the harness's answer to send. Marks it finished once it is acked or buried.
    async fn take(&self, incoming: &mut Incoming, msg: &jetstream::Message, seq: u64, attempt: Attempt) -> Result<()> {
        // A reply the hub refused to record with the attempt marker is kept on the machine.
        let marker = match self.marks.answered.unsent(&incoming.envelope).await {
            Some(reply) => Some(Marker::Replied(Box::new(reply))),
            None => self.marks.attempts.get(seq, &incoming.envelope).await?,
        };
        // An overdue message is answered only with what an earlier attempt left: its reply, or the harness's answer.
        if attempt == Attempt::Overdue
            && !matches!(marker, Some(Marker::Replied(_)))
            && self.marks.answered.given(&incoming.envelope).await.is_none()
        {
            match self.bury(incoming, msg, &overdue()).await {
                Ok(()) => {
                    self.marks.attempts.forget(seq).await;
                    self.marks.attempts.finish(&incoming.envelope).await;
                }
                Err(e) if self.stalled_by(&e).await.is_some() => return Err(e),
                Err(e) => {
                    let thread = &incoming.envelope.thread_id;
                    tracing::error!(%thread, error = format!("{e:#}"), "dead-lettering");
                }
            }
            return Ok(());
        }
        if !self.take_blocker_batch(incoming).await? {
            self.done(msg, seq).await?;
            self.marks.attempts.finish(&incoming.envelope).await;
            return Ok(());
        }
        let arrival = crate::sync::boxed(|| self.arrived(incoming)).await?;
        let h = Handling { incoming, msg, seq };
        match arrival {
            Arrival::Prompt => {
                self.thread_started(incoming).await;
                crate::sync::boxed(|| self.answer(h, marker)).await?;
            }
            Arrival::Quiet => {
                self.abandon_blocker_batch(incoming).await?;
                self.done(msg, seq).await?;
            }
            Arrival::DeclineReview => match marker {
                Some(Marker::Replied(reply)) => self.deliver(h, &reply).await?,
                _ => crate::sync::boxed(|| self.decline_review(h, None, "a sage is reviewed by no one")).await?,
            },
        }
        self.marks.attempts.finish(&incoming.envelope).await;
        Ok(())
    }

    /// Mark `envelope` as started right before handling it
    /// ([`Attempts::take_up`](crate::delivery::attempts::Attempts::take_up)), unless it was withdrawn first: by a human
    /// (`ants withdraw`), by an assistant for its human through a daemon of the ant ([`Self::cancel_for`]), or by the
    /// assistant of the message's human, its sender or the one it was sent for, under a key of the assistant's own
    /// while no daemon answered ([`crate::delivery::attempts::record_withdrawal`]), honoured as a cancel request is:
    /// while the human's grant names the assistant.
    async fn take_up(&self, envelope: &Envelope, stored: SystemTime) -> Result<Taken> {
        let held = match self.marks.attempts.take_up(envelope, stored).await? {
            TakenUp::Withdrawn { by, on_behalf_of, held } => {
                return Ok(Taken::Withdrawn(Withdrawal { by, on_behalf_of, recorded: false, held }));
            }
            TakenUp::Finished => {
                tracing::info!(thread = %envelope.thread_id, message = %envelope.id, "acking a message finished before");
                return Ok(Taken::Finished);
            }
            TakenUp::Started(held) => held,
        };
        let sender = Some(&envelope.from).filter(|from| self.humans.is_human(from));
        let mut humans: Vec<&UserId> = sender.into_iter().chain(envelope.on_behalf_of.as_ref()).collect();
        humans.dedup();
        for human in humans {
            let Some(assistant) = self.humans.assistant(human) else { continue };
            let Some((claimed, started)) = self.marks.attempts.withdrawal_by(envelope, &assistant).await? else {
                continue;
            };
            if &claimed != human {
                tracing::warn!(%assistant, %claimed, %human, "ignoring a withdrawal for a human the message is not of");
                continue;
            }
            if self.assisted(&assistant, Some(&claimed), "withdrawal").await.is_none() {
                continue;
            }
            if self.marks.attempts.withdraw_started(envelope, &assistant, &claimed, started, held).await? {
                let on_behalf_of = Some(claimed);
                return Ok(Taken::Withdrawn(Withdrawal { by: assistant, on_behalf_of, recorded: true, held }));
            }
            tracing::warn!(message = %envelope.id, "the mark of a message changed while honouring its withdrawal");
        }
        Ok(Taken::Up)
    }

    /// Ack the message at stream sequence `seq`, which `withdrawal.by` withdrew before the ant was prompted with it, or
    /// retried it after a failed attempt or a hold for a sign-in or a provider limit, once a notice of it is stored on
    /// its thread, so `ants thread show` tells what became of it. The notice answers the sender, as a reply would,
    /// unless no reply can go to it: a webhook's goes to the thread's owner, and one to an ant out of turns, or to a
    /// channel post, an escalation going up to a member of its level or its leader's answer to the stuck ant, or
    /// another conductor's navigator wake, to the human who withdrew it. The human an assistant withdrew a message for by
    /// a record of its own is told too, unless the notice goes to it. What a failed attempt kept on the machine for
    /// the retry, the harness's answer or its reply, is forgotten. The ant goes idle on the thread then, unless the
    /// message joined a prompt running there.
    async fn withdrawn(&self, Handling { incoming, msg, seq }: Handling<'_>, withdrawal: &Withdrawal) -> Result<()> {
        let (by, on_behalf_of) = (&withdrawal.by, withdrawal.on_behalf_of.as_ref());
        let envelope = &incoming.envelope;
        let thread = &envelope.thread_id;
        tracing::info!(%thread, %by, ?on_behalf_of, message = %envelope.id, "acking a withdrawn message unprompted");
        if crate::escalation::leader_answer(self.ant, envelope).is_some() {
            self.escalator.withdrawn_answer(thread, envelope.id).await?;
        }
        let ant = self.ant;
        // A failed attempt leaves its marker, to warn the retry.
        let before = match (withdrawal.held, self.marks.attempts.get(seq, envelope).await) {
            (Some(held), _) => format!("before {ant} retried it after holding it for {held}"),
            (None, Ok(Some(_))) => format!("before {ant} retried it after a failed attempt"),
            (None, Ok(None) | Err(_)) => format!("before {ant} was prompted with it"),
        };
        let text = match on_behalf_of {
            None => format!("[ants] Withdrawn by {by} {before} (ants withdraw)."),
            Some(human) => format!("[ants] Withdrawn by {by} for {human} {before}."),
        };
        // The one who asked for the withdrawal: the human an assistant acted for.
        let by = on_behalf_of.unwrap_or(by);
        let to_human = |to: UserId| {
            let mut notice =
                envelope.follow_up(self.ant.clone(), to, text.clone()).as_notice(ants_proto::NoticeKind::Withdrawn);
            notice.in_reply_to = Some(envelope.id);
            notice
        };
        let blocker = incoming.blocker_batch().is_some();
        // Every message an ant sends on an escalation's thread carries it: only the escalation itself, and its
        // leader's answer to the stuck ant, are the chain's own, whose notice would wake the chain.
        let chain = envelope.escalating || crate::escalation::leader_answer(ant, envelope).is_some();
        let notice = if blocker && by == ant {
            // The sender replaced its own digest. A notice to itself would start a turn for the withdrawn wake.
            None
        } else if blocker || incoming.post.is_some() || chain || self.external_navigation(incoming) {
            Some(to_human(by.clone()))
        } else if envelope.webhook {
            Some(to_human(self.humans.human_owner(envelope.owner.as_ref()).unwrap_or_else(|| by.clone())))
        } else {
            Some(match envelope.reply(self.ant.clone(), text.clone(), self.humans.sender_role(envelope)) {
                Ok(reply) => reply.as_notice(ants_proto::NoticeKind::Withdrawn),
                Err(_) => to_human(by.clone()),
            })
        };
        if let Some(notice) = &notice {
            bus::store(self.js, notice.subject(), notice, &reply_id(self.ant, envelope)).await?;
        }
        if let Some(human) =
            on_behalf_of.filter(|human| withdrawal.recorded && notice.as_ref().is_none_or(|sent| **human != sent.to))
        {
            let (assistant, message) = (&withdrawal.by, envelope.id);
            let text = format!(
                "[ants] {assistant}, as the assistant of {human}, withdrew message {message} from the queue of {ant} \
                 on thread {thread} for {human}."
            );
            let told = Envelope::new(ant.clone(), human.clone(), text)
                .with_owner(Some(human.clone()))
                .as_notice(ants_proto::NoticeKind::Assistant);
            bus::store(self.js, told.subject(), &told, &format!("on-behalf-withdrawn-{message}")).await?;
        }
        self.abandon_blocker_batch(incoming).await?;
        self.done(msg, seq).await?;
        self.marks.answered.forget_kept(envelope).await;
        // A message joining a prompt leaves the thread to it; any other was the thread's turn, which ends here.
        if incoming.steered != Steered::Joining {
            status::state(self.client, self.ant, thread, State::Idle);
        }
        Ok(())
    }

    /// Note the message the ant is about to answer with its escalator: a human's ends the thread's escalation and gives
    /// the thread a fresh allowance, and the escalation leader's answer gives the thread a fresh budget and allowance
    /// once per level ([`Escalator::arrived`](crate::escalation::Escalator::arrived)). The leader's reply that does so
    /// on a thread the ant got stuck on in a channel is answered in that channel, with the fresh budget: the thread's
    /// turns come from its posts. On a trail step's thread, it settles the level before the trail takes and reports it
    /// without prompting the conductor. The message takes the tool rules its thread is narrowed to ([`Inbox::narrow`]).
    /// A review an ant asks of the ant, its sage, goes to the ant's sense ([`crate::sense::Sense::review_received`]),
    /// unless a live ant names the asking ant as its own sage: a sage is reviewed by no one, so the daemon answers with
    /// a decline. Returns how to handle the message: a member's notice that it sent the ant's escalation higher is the
    /// daemon's alone ([`Escalator::took_climb`](crate::escalation::Escalator::took_climb)), and so is the sage's
    /// answer to the review of a dream, unless its findings prompt the ant ([`crate::sense::Sense::review_answer`]),
    /// and so is a schedule's firing that starts a trail run ([`Self::start_scheduled`]).
    async fn arrived(&self, incoming: &mut Incoming) -> Result<Arrival> {
        let sender = self.humans.sender_role(&incoming.envelope);
        // A human() question belongs to the trail: an assistant whose grant no longer stands must not stop its
        // deadline; the question still needs to reach the human.
        let question = incoming
            .envelope
            .escalation
            .as_deref()
            .is_some_and(|e| e.reason == ants_proto::EscalationReason::Question && e.assistant_of.is_some());
        let leader = self.trails.is_some()
            && incoming.post.is_none()
            && !question
            && crate::escalation::leader_answer(self.ant, &incoming.envelope).is_some();
        let mut renewed = incoming.early_answer.unwrap_or(false);
        if leader && incoming.early_answer != Some(true) {
            renewed = self.escalator.arrived(&mut incoming.envelope, sender).await?;
        }
        if let Some(trails) = &self.trails
            && incoming.post.is_none()
            && trails.take(&incoming.envelope).await?
        {
            return Ok(Arrival::Quiet);
        }
        if incoming.post.is_none()
            && incoming.envelope.webhook
            && let Some(start) = &incoming.envelope.trail_start
        {
            self.start_scheduled(&incoming.envelope, start).await?;
            return Ok(Arrival::Quiet);
        }
        if let Some(sense) = self.provider.sense.filter(|_| incoming.post.is_none() && sender == Role::Ant)
            && let Some(prompt) = sense.review_answer(self.ant, &mut incoming.envelope).await?
        {
            return Ok(if prompt { Arrival::Prompt } else { Arrival::Quiet });
        }
        // Only a human asks for a summary.
        if !sender.is_human() {
            incoming.envelope.summary = None;
        }
        if incoming.post.is_none() && !sender.is_human() && self.escalator.took_climb(&incoming.envelope).await? {
            return Ok(Arrival::Quiet);
        }
        if !leader && incoming.early_answer != Some(true) {
            renewed = self.escalator.arrived(&mut incoming.envelope, sender).await?;
        }
        self.narrow(incoming, sender).await?;
        if self.asks_review(incoming) {
            if let Some(reviewed) = self.sage_named(&incoming.envelope.from).await {
                let (thread, from) = (&incoming.envelope.thread_id, &incoming.envelope.from);
                tracing::debug!(%thread, %from, %reviewed, "a live ant names the review requester as its sage");
                return Ok(if incoming.envelope.in_reply_to.is_some() {
                    Arrival::Quiet
                } else {
                    Arrival::DeclineReview
                });
            }
            if let Some(sense) = self.provider.sense {
                sense.review_received(self.ant, &incoming.envelope).await?;
            }
        }
        // Not a message from ask_ant or send_message: an ask_ant call waits for the answer in the leader's inbox.
        if renewed && incoming.post.is_none() && incoming.envelope.in_reply_to.is_some() {
            let pending = self.escalator.ledger().pending(&incoming.envelope.thread_id).await?;
            incoming.resume = pending.and_then(|p| p.channel);
        }
        Ok(Arrival::Prompt)
    }

    /// Start the run a schedule's firing, `envelope`, asks for ([`crate::trail::Trails::start_fired`]). A run that cannot start is
    /// told to the thread's owner, as is a firing reaching an ant that conducts no trails.
    async fn start_scheduled(&self, envelope: &Envelope, start: &TrailStart) -> Result<()> {
        let thread = &envelope.thread_id;
        let started = match &self.trails {
            Some(trails) => trails.start_fired(envelope, start).await,
            None => Err("the bus keeps no trail runs".to_owned()),
        };
        let error = match started {
            Ok(run) => {
                tracing::info!(%thread, %run, start = start.what(), "trail run started by a schedule");
                return Ok(());
            }
            Err(error) => error,
        };
        tracing::warn!(%thread, start = start.what(), %error, "starting a scheduled trail run");
        let ant = self.ant;
        let text = format!("[ants] {ant} could not start a run of {} for {}: {error}", start.what(), envelope.from);
        let mut told = envelope.follow_up(ant.clone(), self.humans.owner_of(envelope), text);
        told.in_reply_to = Some(envelope.id);
        bus::store(self.js, told.subject(), &told, &reply_id(ant, envelope)).await?;
        Ok(())
    }

    /// Set the tool rules of the message, and of its post, to those its thread is narrowed to: a human's message lifts
    /// the narrowing ([`Ledger::reset`](crate::limits::caps::Ledger::reset)) and has none, a thread keeps the first
    /// rules a message brought it, and a webhook's message brings [`WEBHOOK_ALLOW`] when it has none of its own. A run
    /// named as the one the message invites a rating of ([`Envelope::rating_of`]) stays only on the conductor's own
    /// invitation.
    async fn narrow(&self, incoming: &mut Incoming, sender: Role) -> Result<()> {
        let envelope = &mut incoming.envelope;
        if envelope.rating_of.is_some()
            && !matches!(&self.trails, Some(trails) if crate::sync::boxed(|| trails.invites(envelope)).await)
        {
            envelope.rating_of = None;
        }
        let carried = envelope.allow.take();
        if !sender.is_human() {
            let carried = match carried {
                None if envelope.webhook => Some(WEBHOOK_ALLOW.map(str::to_owned).to_vec()),
                carried => carried,
            };
            envelope.allow = self.ledger.narrowed(&envelope.thread_id, carried).await?;
        }
        if let Some(posted) = &mut incoming.post {
            posted.post.allow.clone_from(&envelope.allow);
        }
        Ok(())
    }

    /// Tell the ant's provider of the thread of `incoming` when it has no session yet: a thread new to the ant, or one
    /// whose session expired. Told again, with the same id, when the message is handled again.
    async fn thread_started(&self, incoming: &Incoming) {
        let Some(lifecycle) = self.provider.lifecycle else { return };
        let envelope = &incoming.envelope;
        if self.pool.has_session(&envelope.thread_id).await {
            return;
        }
        let origin = crate::provider::context::origin(envelope, incoming.channel().cloned(), &self.humans.humans());
        lifecycle.thread_started(&envelope.thread_id, &envelope.id.to_string(), origin).await;
    }

    /// Ack the message at stream sequence `seq`, which needs no reply.
    pub(super) async fn done(&self, msg: &jetstream::Message, seq: u64) -> Result<()> {
        bus::double_ack(self.client, msg).await?;
        self.marks.attempts.forget(seq).await;
        Ok(())
    }
}

/// Why a message is a dead letter on the consumer's extra delivery, with no reply recorded.
fn overdue() -> String {
    format!("no outcome after {MAX_ATTEMPTS} attempts: the daemon stopped or the ack wait ran out")
}
