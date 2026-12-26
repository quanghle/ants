//! The messages in hand: the inbox loop that takes them in, queues them on their threads and runs each thread's
//! next one, and lists them for `ants queue`.

use crate::bus::{self, relayed};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Display;
use std::time::Duration;

use ants_proto::{
    ConsumerPlace, EscalationReason, LogSeq, NoReplyWhy, QueueRequest, QueuedMessage, State, StatusUpdate, ThreadId,
    Timeline, TimelineEntry, UserId, Uuid, subject,
};
use anyhow::{Context as _, Result};
use async_nats::jetstream;
use futures::future::{BoxFuture, Fuse, FusedFuture as _, FutureExt as _};
use futures::stream::{FuturesUnordered, Stream, StreamExt as _};

use crate::channel::Channels;
use crate::escalation;
use crate::monitoring::status;

use super::control::{Cancel, Why};
use super::handling::Handled;
use super::window::{Over, THREAD_HEAD};
use super::{EVICT_EVERY, InHand, Inbox, Incoming, Steered, is_post, sleep_until, stream_seq};

/// How long [`Inbox::answer_queue`] waits for each consumer's info, well inside the 5 s `ants queue` waits for an
/// answer.
const QUEUE_READ: Duration = Duration::from_secs(2);

/// How long a second stop still lets the first one leave its stop note, the prompts in flight cut at once: the note
/// most often needs one keeper read and one put, and a note left saves the attempts it names their miss.
pub(super) const LEAVE_FORCED: Duration = Duration::from_secs(2);

/// The messages of one thread in hand: one in flight at most, and those joining its prompt, the rest waiting their
/// turn.
#[derive(Default)]
pub(super) struct Thread {
    waiting: VecDeque<InHand>,
    busy: bool,
    /// The messages joining the prompt in flight ([`Steered::Joining`]), until they are answered or wait again.
    joining: Vec<Joiner>,
    /// Stream sequence of the message in flight.
    in_flight: Option<u64>,
    /// The message in flight, as `ants queue` lists it.
    running: Option<QueuedMessage>,
    /// The task wake the running prompt can hand to a steering message, even through another steer.
    running_wake: Option<String>,
    /// The level and sender of the escalation the message in flight carries, if any ([`superseded`]).
    running_escalation: Option<(u32, UserId)>,
    /// A failed message that is to be redelivered. Until it is back (or the deadline passes) the rest of the thread
    /// waits rather than overtake it.
    retry: Option<Retry>,
    /// The messages told they wait behind others ([`StatusUpdate::Queued`]), to tell when their turn comes.
    queued: HashSet<Uuid>,
    /// The thread is a task attempt needing a trail while only fallbacks that cannot enforce the gate answer for the
    /// ant's own harness ([`Handled::Gated`]): its messages wait in hand until the next [`Ready::All`].
    gated: bool,
    /// The thread's git worktree could not be made ([`Handled::NoWorktree`]): its messages wait in hand until then.
    worktree_wait: Option<tokio::time::Instant>,
    /// A task wake waits for a daily spend cap: retry it without another delivery or a new wake.
    cap_wait: Option<tokio::time::Instant>,
}

/// A message joining the prompt in flight on its thread.
struct Joiner {
    id: Uuid,
    seq: Option<u64>,
    /// Whether the channel consumer handed it over, rather than the inbox.
    post: bool,
    /// The message, as `ants queue` lists it.
    queued: Option<QueuedMessage>,
}

pub(super) struct Retry {
    pub(super) seq: u64,
    pub(super) until: tokio::time::Instant,
    /// The message, as `ants queue` lists it.
    pub(super) queued: Option<QueuedMessage>,
}

/// What a message handed back waits for, first on its thread.
enum Wait {
    SignIn,
    Repair,
    Hub,
}

/// A wait under way, or none.
type Waiting<'a> = Fuse<BoxFuture<'a, ()>>;

/// What the messages handed back wait for ([`Wait`]), each wait under way once at most.
struct Waits<'a> {
    signing_in: Waiting<'a>,
    repairing: Waiting<'a>,
    stalling: Waiting<'a>,
}

impl<'a> Waits<'a> {
    fn new() -> Self {
        let none = Fuse::terminated;
        Self { signing_in: none(), repairing: none(), stalling: none() }
    }

    /// Start waiting for what `wait` names for the messages of `inbox`, unless that wait is under way.
    fn start(&mut self, inbox: &'a Inbox<'_>, wait: Wait) {
        fn begin<'a>(waiting: &mut Waiting<'a>, wait: impl Future<Output = ()> + Send + 'a) {
            if waiting.is_terminated() {
                *waiting = wait.boxed().fuse();
            }
        }
        match wait {
            Wait::SignIn => begin(&mut self.signing_in, inbox.signed_in()),
            Wait::Repair => begin(&mut self.repairing, inbox.repaired()),
            Wait::Hub => begin(&mut self.stalling, inbox.hub_back()),
        }
    }
}

/// The threads whose next message may run after what the inbox loop took in.
enum Ready {
    None,
    Thread(ThreadId),
    All,
}

impl Thread {
    fn completed(&mut self, joiner: Option<Uuid>) {
        match joiner {
            Some(id) => self.joining.retain(|joiner| joiner.id != id),
            None => {
                self.busy = false;
                self.in_flight = None;
                self.running = None;
                self.running_wake = None;
                self.running_escalation = None;
                self.retry = None;
            }
        }
    }

    /// Whether the message with stream sequence `seq` is in flight or waiting. The server redelivers one whose progress
    /// acks were lost, as on a link that went silent for longer than the ack wait.
    fn holds(&self, seq: Option<u64>) -> bool {
        seq.is_some()
            && (self.in_flight == seq
                || self.joining.iter().any(|joiner| joiner.seq == seq)
                || self.waiting.iter().any(|(_, msg)| stream_seq(msg) == seq))
    }

    /// How many messages one arriving now waits behind: the one in flight or to be redelivered, those joining it and
    /// those waiting.
    fn ahead(&self) -> usize {
        usize::from(self.busy) + usize::from(self.retry.is_some()) + self.joining.len() + self.waiting.len()
    }

    /// Where a message steering the thread goes among those waiting: after those that steered it before, which `seq`
    /// follows.
    fn steered_at(&self, seq: Option<u64>) -> usize {
        let before = |msg| seq.is_none() || stream_seq(msg) < seq;
        self.waiting.iter().take_while(|(waiting, msg)| waiting.steered != Steered::No && before(msg)).count()
    }
}

/// Where a message in hand stands on its thread.
#[derive(Clone, Copy)]
pub(super) enum Place {
    /// A message handled in flight, not necessarily admitted to a harness yet.
    Handling,
    /// A message joining a prompt already in its harness.
    Joining,
    /// Waiting with `ahead` messages of its thread before it.
    Waiting { ahead: usize },
    /// Awaiting its redelivery after a failed attempt.
    Retry,
}

impl Inbox<'_> {
    /// The requests for the ant's queue, those naming their sender, an assistant's, apart.
    async fn queue_asks(&self) -> impl Stream<Item = async_nats::Message> + Unpin {
        let subjects = [subject::queue(self.ant), subject::queues_by_of(self.ant)];
        match relayed::subscribe_all(self.client, subjects).await {
            Ok(asks) => asks.left_stream(),
            Err(e) => {
                tracing::warn!(error = %e, "serving without ants queue");
                futures::stream::pending().right_stream()
            }
        }
    }

    /// Handle messages, from the inbox and channel posts, until they end or `stop` resolves, then finish the prompts in
    /// flight unless it resolves again. `channels` says which posts are meant for the ant. Once `stop` resolved, taking
    /// no more messages, `leave` runs beside the prompts in flight, a second stop cutting it short too.
    pub(super) async fn serve<S, E, F, L>(
        &self,
        mut messages: S,
        mut channels: Channels,
        idle_timeout: Duration,
        mut stop: impl FnMut() -> F,
        leave: L,
    ) where
        S: Stream<Item = Result<jetstream::Message, E>> + Unpin,
        E: Display,
        F: Future<Output = ()>,
        L: Future<Output = ()>,
    {
        let mut threads: HashMap<ThreadId, Thread> = HashMap::new();
        let mut running = FuturesUnordered::new();
        let (mut evict, mut progress) = (Self::evict_interval(idle_timeout), self.progress());
        let shutdown = stop();
        let finishing = self.finish_buried();
        tokio::pin!(shutdown, finishing);
        let mut evicting: Waiting<'_> = Fuse::terminated();
        let mut waits = Waits::new();
        let mut asks = self.queue_asks().await;
        let mut answering = FuturesUnordered::new();
        let mut paused = self.settings.pause.subscribe();
        let mut drift = self.settings.drift.subscribe();
        let mut widening: Waiting<'_> = Fuse::terminated();
        self.workload.set_accepting(!self.holds_messages(paused.borrow().is_some()));
        self.report_spend_cap().await;
        let stopped = loop {
            let junk_waits = !self.holds.junk.is_empty() && waits.stalling.is_terminated();
            let retry_deadline = threads.values().filter_map(|t| t.retry.as_ref().map(|r| r.until)).min();
            let timed_deadline = threads.values().flat_map(|t| [t.worktree_wait, t.cap_wait]).flatten().min();
            // A fallback was turned away lately: the first to be tried again lets on the messages held for want of one.
            let now = tokio::time::Instant::now();
            let fallback_up = self.holds.failover.next_up(now).filter(|_| self.outage().is_some());
            let limit_deadline = self.holds.throttle.until();
            let mut ready = Ready::None;
            tokio::select! {
                () = &mut shutdown => break true,
                () = &mut finishing => {}
                () = channels.changed() => {}
                // Each tick also has the loop look again at what no event tells, such as a pause from the start.
                _ = evict.tick() => {
                    self.evict_idle(&mut evicting);
                    self.report_spend_cap().await;
                }
                () = &mut evicting => {}
                _ = progress.tick() => self.progressed(&threads).await,
                () = sleep_until(retry_deadline), if retry_deadline.is_some() => {
                    give_up_retries(&mut threads);
                    ready = Ready::All;
                }
                () = sleep_until(timed_deadline), if timed_deadline.is_some() => {
                    end_timed_waits(&mut threads);
                    ready = Ready::All;
                }
                () = &mut waits.signing_in => ready = Ready::All,
                () = &mut waits.repairing => ready = Ready::All,
                () = sleep_until(limit_deadline), if limit_deadline.is_some() => {
                    self.limit_passed();
                    ready = Ready::All;
                }
                () = std::future::ready(()), if junk_waits => waits.start(self, Wait::Hub),
                () = &mut waits.stalling => {
                    // The hub is tried again: so are the burials of the messages never to be answered held for it.
                    crate::sync::boxed(|| self.bury_held_junk()).await;
                    ready = Ready::All;
                }
                Ok(()) = paused.changed() => ready = Ready::All,
                Ok(()) = drift.changed() => self.workload.set_drift(drift.borrow_and_update().clone()),
                () = sleep_until(fallback_up), if fallback_up.is_some() => ready = Ready::All,
                Some(ask) = asks.next() => {
                    if let Some(request) = queue_request(&ask) {
                        answering.push(self.answer_queue(request, in_hand(&threads, self.workload)).boxed());
                    }
                }
                Some(()) = answering.next(), if !answering.is_empty() => {}
                () = &mut widening => {}
                Some((thread, handled, joiner)) = running.next(), if !running.is_empty() => {
                    if let Some(wait) =
                        handed_back(&mut threads, &thread, handled, joiner, &self.holds.stall, self.pacing.retry_delay)
                    {
                        waits.start(self, wait);
                    }
                    ready = Ready::Thread(thread);
                }
                next = messages.next() => match next {
                    None => break false,
                    Some(Err(e)) => tracing::warn!(error = %e, "inbox stream"),
                    Some(Ok(msg)) => {
                        let taken = crate::sync::boxed(|| self.take_in(msg, &mut channels, &mut threads)).await;
                        let Some(thread) = taken else { continue };
                        ready = Ready::Thread(thread);
                    }
                }
            }
            for (incoming, msg) in self.next_turns(&mut threads, ready, &mut paused) {
                let joiner = (incoming.steered == Steered::Joining).then_some(incoming.envelope.id);
                running.push(self.handle(incoming, msg).map(move |(thread, handled)| (thread, handled, joiner)));
            }
            self.report_in_hand(&threads);
            if widening.is_terminated() {
                let held = self.holds_messages(paused.borrow().is_some());
                if let Some(widen) = self.window.fit(if held { Over::default() } else { over(&threads) }) {
                    widening = widen.boxed().fuse();
                }
            }
        };

        self.workload.stop_taking();
        bus::hand_back(messages).await;
        let leave = futures::future::OptionFuture::from(stopped.then_some(leave)).map(drop);
        self.finish(running, stop, threads, asks, answering, leave).await;
    }

    fn evict_interval(idle_timeout: Duration) -> tokio::time::Interval {
        tokio::time::interval(EVICT_EVERY.min(idle_timeout).max(Duration::from_secs(1)))
    }

    /// Keep answering queue requests until the last prompt finishes and `leave` resolves, or a second stop arrives.
    async fn finish<'a, P, F>(
        &'a self,
        mut running: FuturesUnordered<P>,
        mut stop: impl FnMut() -> F,
        mut threads: HashMap<ThreadId, Thread>,
        mut asks: impl Stream<Item = async_nats::Message> + Unpin,
        mut answering: FuturesUnordered<BoxFuture<'a, ()>>,
        leave: impl Future<Output = ()>,
    ) where
        P: Future<Output = (ThreadId, Handled, Option<Uuid>)>,
        F: Future<Output = ()>,
    {
        hand_back_waiting(&mut threads).await;
        if !running.is_empty() {
            tracing::info!(prompts = running.len(), "finishing prompts in flight; Ctrl-C again stops now");
        }
        let force = stop();
        let leaving = leave.fuse();
        tokio::pin!(force, leaving);
        while !running.is_empty() || !leaving.is_terminated() {
            let (thread, handled, joiner) = tokio::select! {
                () = &mut force => {
                    if !running.is_empty() {
                        tracing::warn!("stopping mid-prompt; those messages are redelivered");
                    }
                    if !leaving.is_terminated() && tokio::time::timeout(LEAVE_FORCED, &mut leaving).await.is_err() {
                        tracing::warn!("stopping before the stop note is left; the attempts it cuts end lost");
                    }
                    break;
                }
                () = &mut leaving, if !leaving.is_terminated() => continue,
                Some(ask) = asks.next() => {
                    if let Some(request) = queue_request(&ask) {
                        answering.push(self.answer_queue(request, in_hand(&threads, self.workload)).boxed());
                    }
                    continue;
                }
                Some(()) = answering.next(), if !answering.is_empty() => continue,
                Some(done) = running.next(), if !running.is_empty() => done,
            };
            if let Some(t) = threads.get_mut(&thread) {
                t.completed(joiner);
            }
            // A refused steer has no queue to return to during drain.
            match handled {
                Handled::Done | Handled::Retry(_) => {}
                Handled::Requeued(held)
                | Handled::SignedOut(held)
                | Handled::Limited(held)
                | Handled::Capped(held)
                | Handled::Broken(held)
                | Handled::Failover(held)
                | Handled::Gated(held)
                | Handled::Stalled(held)
                | Handled::NoWorktree(held, _) => {
                    tracing::info!(%thread, "returning a held message during inbox drain");
                    bus::nak(&held.1, None).await;
                }
            }
        }
    }

    /// The messages whose turn has come on the threads `ready` names, in the order they start, those behind them told
    /// where they stand: none while the messages are held ([`Inbox::holds_messages`]). The colony is told of the
    /// pause as `paused` has it.
    fn next_turns(
        &self,
        threads: &mut HashMap<ThreadId, Thread>,
        ready: Ready,
        paused: &mut tokio::sync::watch::Receiver<Option<ants_proto::Paused>>,
    ) -> Vec<InHand> {
        let pause = paused.borrow_and_update().clone();
        let held = self.holds_messages(pause.is_some());
        self.workload.set_paused(pause);
        self.workload.set_accepting(!held);
        if matches!(ready, Ready::All) {
            threads.values_mut().for_each(|t| t.gated = false);
        }
        let ready = match ready {
            Ready::Thread(thread) if !held => vec![thread],
            Ready::All if !held => threads.keys().cloned().collect(),
            _ => Vec::new(),
        };
        let mut turns = Vec::new();
        for thread in ready {
            while let Some((incoming, msg)) = next_turn(threads, thread.clone(), self.ant) {
                if let Some(t) = threads.get_mut(&thread) {
                    self.queue_moved(&thread, t, incoming.envelope.id);
                }
                turns.push((incoming, msg));
            }
        }
        turns
    }

    /// Tell the pool of the threads in hand, and the colony of the harnesses live.
    fn report_in_hand(&self, threads: &HashMap<ThreadId, Thread>) {
        // Not those awaiting a redelivery, which may take a while.
        let in_hand = threads.iter().filter(|(_, t)| t.retry.is_none()).map(|(thread, _)| thread.clone());
        self.pool.set_in_hand(in_hand.collect());
        self.workload.set_harnesses(self.pool.live());
    }

    /// Whether the messages wait in hand: while the harness is signed out, a provider limit holds or the harness keeps
    /// failing to start, unless a fallback answers them, the consumer's limit on them stopping deliveries. A rate
    /// limit is waited out, as is a hub full or out of reach. `paused`, they wait in hand, the consumers not pulled
    /// from.
    fn holds_messages(&self, paused: bool) -> bool {
        paused
            || self.holds.throttle.blocks_fallbacks()
            || self.holds.stall.is_on()
            || self.outage().is_some() && self.fallback(tokio::time::Instant::now()).is_none()
    }

    /// Admit `msg` and queue it on its thread: the thread, or `None` when the message is not to be handled now.
    async fn take_in(
        &self,
        msg: jetstream::Message,
        channels: &mut Channels,
        threads: &mut HashMap<ThreadId, Thread>,
    ) -> Option<ThreadId> {
        let incoming = if is_post(&msg) {
            self.admit_post(&msg, channels).await
        } else {
            crate::sync::boxed(|| self.admit(&msg)).await
        };
        let mut incoming = incoming?;
        let thread = incoming.envelope.thread_id.clone();
        let t = threads.entry(thread.clone()).or_default();
        if t.holds(stream_seq(&msg)) {
            // The copy in hand gets the ack: the server tracks a message by its stream sequence.
            tracing::debug!(%thread, "ignoring a redelivery of a message in hand");
            if let Ok(info) = msg.info() {
                self.holds.uncounted.add(info.stream_sequence, info.delivered);
            }
            return None;
        }
        if t.busy
            && incoming.post.is_none()
            && let Some(carried) = escalation::leader_answer(self.ant, &incoming.envelope)
            && (carried.reason != EscalationReason::Question || carried.assistant_of.is_none())
        {
            // A running prompt can report again or reach its deadline before the answer's turn. Settle only a stall
            // now; leave the message in hand, unstarted and withdrawable, for its own turn.
            if let Err(e) = self.restore_withdrawn_stall_answers(&thread, &t.waiting).await {
                tracing::warn!(%thread, error = format!("{e:#}"), "restoring withdrawn queued stall answers");
                bus::nak(&msg, Some(self.pacing.retry_delay)).await;
                return None;
            }
            let settled = match self.marks.attempts.withdrawn_or_finished(&incoming.envelope).await {
                Ok(settled) => !settled && !self.settled(&incoming.envelope).await,
                Err(e) => {
                    tracing::warn!(%thread, error = format!("{e:#}"), "reading whether the leader's answer was settled");
                    bus::nak(&msg, Some(self.pacing.retry_delay)).await;
                    return None;
                }
            };
            if settled {
                let sender = self.humans.sender_role(&incoming.envelope);
                match self.escalator.queued_stall_answer(&mut incoming.envelope, sender).await {
                    Ok(renewed) => incoming.early_answer = renewed,
                    Err(e) => {
                        tracing::warn!(%thread, error = format!("{e:#}"), "settling the queued leader's answer");
                        bus::nak(&msg, Some(self.pacing.retry_delay)).await;
                        return None;
                    }
                }
            }
        }
        // A delivery again of a message settled already, its ack lost, only waits its turn to be acked.
        let settled = t.busy && self.steers(&incoming) && self.settled(&incoming.envelope).await;
        if t.retry.as_ref().is_some_and(|r| Some(r.seq) == stream_seq(&msg)) {
            t.retry = None;
            t.waiting.push_front((incoming, msg));
        } else if !settled && let Some(steered) = self.steer(&incoming, &thread, t) {
            let at = t.steered_at(None);
            let joins = steered == Steered::Joining;
            let takeover = t.running_wake.clone();
            tracing::info!(%thread, by = %incoming.envelope.from, ahead = at, joins, "a message steers the thread");
            t.waiting.insert(at, (Incoming { steered, takeover, ..incoming }, msg));
            let behind = t.waiting.iter().map(|(waiting, _)| waiting.envelope.id).enumerate().skip(at + 1);
            for (before, message) in behind.filter(|(_, message)| t.queued.contains(message)) {
                status::publish(self.client, self.ant, &thread, StatusUpdate::Queued { message, ahead: before + 1 });
            }
        } else if let Some(at) = superseded(self.ant, &incoming, t) {
            // At most one answer of the leader waits behind the one in flight: the latest.
            let later = stream_seq(&t.waiting[at].1) > stream_seq(&msg);
            let dropped = if later {
                (incoming, msg)
            } else {
                let (message, ahead) = (incoming.envelope.id, t.ahead() - t.waiting.len() + at);
                t.queued.insert(message);
                status::publish(self.client, self.ant, &thread, StatusUpdate::Queued { message, ahead });
                std::mem::replace(&mut t.waiting[at], (incoming, msg))
            };
            t.queued.remove(&dropped.0.envelope.id);
            let by = t.waiting[at].0.envelope.id;
            self.supersede(dropped, by).await;
        } else {
            let (message, ahead) = (incoming.envelope.id, t.ahead());
            t.waiting.push_back((incoming, msg));
            if ahead > 0 {
                t.queued.insert(message);
                status::publish(self.client, self.ant, &thread, StatusUpdate::Queued { message, ahead });
            }
            if self.holds.sign_in.is_out() && self.fallback(tokio::time::Instant::now()).is_none() {
                status::state(self.client, self.ant, &thread, State::SignedOut);
            }
        }
        Some(thread)
    }

    fn evict_idle<'a>(&'a self, evicting: &mut Waiting<'a>) {
        if evicting.is_terminated() {
            *evicting = self.pool.check_idle().boxed().fuse();
        }
    }

    /// The inbox progressed: tell queued messages, and restore any queued leader answer withdrawn directly meanwhile.
    async fn progressed(&self, threads: &HashMap<ThreadId, Thread>) {
        ack_progress(threads, self.holds.junk.messages()).await;
        for (thread, t) in threads {
            if let Err(e) = self.restore_withdrawn_stall_answers(thread, &t.waiting).await {
                tracing::warn!(%thread, error = format!("{e:#}"), "restoring a withdrawn queued stall answer");
            }
        }
    }

    /// A human can withdraw directly in the attempts bucket while the prompt is still running. Reconcile queued
    /// leader answers at admission and while the inbox keeps their deliveries in hand, not only when their turns come.
    async fn restore_withdrawn_stall_answers(&self, thread: &ThreadId, waiting: &VecDeque<InHand>) -> Result<()> {
        for (incoming, _) in waiting {
            let envelope = &incoming.envelope;
            if incoming.post.is_none()
                && escalation::leader_answer(self.ant, envelope).is_some()
                && self.marks.attempts.withdrawn(&envelope.id).await?
            {
                self.escalator.withdrawn_answer(thread, envelope.id).await?;
            }
        }
        Ok(())
    }

    /// Whether an earlier delivery of `envelope` left its reply stored, or its dead letter kept on the machine: the
    /// delivery in hand is acked or buried without a prompt (`Inbox::settled_before`).
    async fn settled(&self, envelope: &ants_proto::Envelope) -> bool {
        self.marks.answered.has(envelope).await || self.marks.buried.get(envelope).await.is_some()
    }

    /// A message that steers ([`Inbox::steers`]) joins the prompt on its thread when the harness takes it into its
    /// turn, else interrupts it, unless an earlier one already did.
    fn steer(&self, incoming: &Incoming, thread: &ThreadId, t: &Thread) -> Option<Steered> {
        let envelope = &incoming.envelope;
        if !t.busy || !self.steers(incoming) {
            return None;
        }
        let first = t.waiting.front().map(|(waiting, _)| waiting.steered);
        if matches!(first, Some(Steered::Interrupted | Steered::Ahead)) {
            return Some(Steered::Ahead);
        }
        if self.running.steers.takes(thread) {
            return Some(Steered::Joining);
        }
        let cancel = Cancel { by: envelope.from.clone(), why: Why::Steer };
        self.running.cancels.cancel(thread, cancel).then_some(Steered::Interrupted)
    }

    /// Whether `incoming` steers the prompt running on its thread rather than wait its turn: a human's message, or
    /// another ant's that starts something rather than answers (no reply, escalation, notice, triage or webhook),
    /// unless marked to wait ([`ants_proto::Envelope::queue`]).
    fn steers(&self, incoming: &Incoming) -> bool {
        let envelope = &incoming.envelope;
        if envelope.queue {
            return false;
        }
        if self.humans.sender_role(envelope).is_human() {
            return true;
        }
        let answers = match &incoming.post {
            Some(posted) => posted.post.in_reply_to.is_some() || posted.triage.is_some(),
            None => envelope.in_reply_to.is_some(),
        };
        !answers
            && !envelope.webhook
            && envelope.escalation.is_none()
            && envelope.notice.is_none()
            && envelope.from != *self.ant
    }

    /// Ack `dropped`, a leader's answer to the ant's escalation waiting on its thread, unprompted: the leader's later
    /// answer `by`, in hand already, takes its place. The thread's timeline tells it went with no reply.
    async fn supersede(&self, (incoming, msg): InHand, by: Uuid) {
        let envelope = &incoming.envelope;
        let thread = &envelope.thread_id;
        tracing::info!(%thread, from = %envelope.from, superseded = %envelope.id, %by, "a later answer supersedes one");
        let reason = Some(format!("superseded by the later answer {by} to the escalation"));
        let entry = TimelineEntry::NoReply { why: NoReplyWhy::Steered, reason, text: String::new() };
        let record = Timeline::new(self.ant.clone(), thread.clone(), envelope.id, vec![entry], 0);
        crate::monitoring::timeline::publish(self.js, &record).await;
        if let Err(e) = bus::double_ack(self.client, &msg).await {
            tracing::warn!(%thread, error = format!("{e:#}"), "acking a superseded answer");
        }
    }

    /// Tell the messages waiting on `thread` where they stand now that `started` left the queue, and `started` that
    /// its turn came if it was told it waits.
    fn queue_moved(&self, thread: &ThreadId, t: &mut Thread, started: Uuid) {
        if t.queued.remove(&started) {
            status::publish(self.client, self.ant, thread, StatusUpdate::Queued { message: started, ahead: 0 });
        }
        for (before, (incoming, _)) in t.waiting.iter().enumerate() {
            let message = incoming.envelope.id;
            t.queued.insert(message);
            status::publish(self.client, self.ant, thread, StatusUpdate::Queued { message, ahead: before + 1 });
        }
    }

    /// Answer a human's [`QueueRequest`], or an assistant's for its human, with `messages`, those in hand, and where the
    /// inbox and channel consumers stand: the messages they have not delivered yet wait in the stream. Each consumer is
    /// read within [`QUEUE_READ`], well inside the wait of `ants queue`, so an unread one leaves its place out of the
    /// answer rather than delay it.
    async fn answer_queue(&self, request: QueueRequest, messages: Vec<QueuedMessage>) {
        let assisted = request.on_behalf_of.as_ref();
        if assisted.is_some() && self.assisted(&request.by, assisted, "queue request").await.is_none() {
            return;
        }
        let place = async |name: String| {
            let read = async {
                let stream = self.js.get_stream_no_info(ants_proto::STREAM).await?;
                let info = stream.consumer_info(&name).await?;
                anyhow::Ok(ConsumerPlace {
                    acked: LogSeq::of_stream(info.ack_floor.stream_sequence),
                    delivered: LogSeq::of_stream(info.delivered.stream_sequence),
                    undelivered: info.num_pending,
                    ack_pending: u64::try_from(info.num_ack_pending).unwrap_or(u64::MAX),
                })
            };
            tokio::time::timeout(QUEUE_READ, read)
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("no answer within {QUEUE_READ:?}")))
                .with_context(|| format!("reading {name}"))
        };
        let (inbox, posts) =
            futures::join!(place(ants_proto::inbox_consumer(self.ant)), place(ants_proto::chan_consumer(self.ant)));
        let inbox = inbox.inspect_err(|e| {
            tracing::warn!(error = format!("{e:#}"), "reading the inbox consumer for ants queue");
        });
        // Missing while the daemon serves no channel posts.
        let posts = posts.inspect_err(|e| {
            tracing::debug!(error = format!("{e:#}"), "reading the channel consumer for ants queue");
        });
        let answer = request.answer(messages, inbox.ok(), posts.ok());
        let payload = serde_json::to_vec(&answer).expect("a queue answer serializes");
        if let Err(e) = self.client.publish(answer.subject(), payload.into()).await {
            tracing::warn!(error = %e, "answering a queue request");
        }
    }
}

impl Inbox<'_> {
    /// Publish the daily cap even when no wake or task queue change tells the daemon about it.
    pub(super) async fn report_spend_cap(&self) {
        match self.ledger.daily_reached().await {
            Ok(cap) => self.workload.set_spend_cap(cap.is_some()),
            Err(e) => tracing::warn!(error = format!("{e:#}"), "reading the ant's daily spend cap for the colony"),
        }
    }
}

/// Tell the server the messages waiting in hand, and `junk` ([`super::holds::Junk`]), are still being worked on, so it
/// does not redeliver them.
async fn ack_progress(threads: &HashMap<ThreadId, Thread>, junk: Vec<jetstream::Message>) {
    for (_, msg) in threads.values().flat_map(|t| &t.waiting) {
        bus::progress(msg).await;
    }
    for msg in &junk {
        bus::progress(msg).await;
    }
}

/// Stop waiting for the failed messages not redelivered by their deadline.
fn give_up_retries(threads: &mut HashMap<ThreadId, Thread>) {
    let now = tokio::time::Instant::now();
    for (thread, t) in threads {
        if t.retry.as_ref().is_some_and(|r| r.until <= now) {
            tracing::warn!(%thread, "failed message not redelivered in time; going on with the thread");
            t.retry = None;
        }
    }
}

/// Let the threads whose git worktree could not be made or whose task wake met a cap try again once their wait is over.
fn end_timed_waits(threads: &mut HashMap<ThreadId, Thread>) {
    let now = tokio::time::Instant::now();
    for t in threads.values_mut() {
        t.worktree_wait = t.worktree_wait.filter(|until| *until > now);
        t.cap_wait = t.cap_wait.filter(|until| *until > now);
    }
}

/// Note how handling the message in flight on `thread`, or the `joiner` of its prompt, ended. Returns what it waits
/// for, first on its thread, if it was handed back.
fn handed_back(
    threads: &mut HashMap<ThreadId, Thread>,
    thread: &ThreadId,
    handled: Handled,
    joiner: Option<Uuid>,
    stall: &super::holds::Stall,
    cap_retry: Duration,
) -> Option<Wait> {
    stall.settled(&handled);
    let t = threads.entry(thread.clone()).or_default();
    t.completed(joiner);
    match handled {
        Handled::Done => None,
        Handled::Retry(retry) => {
            t.retry.get_or_insert(retry);
            None
        }
        Handled::Requeued(held) => {
            let (incoming, msg) = *held;
            let at = t.steered_at(stream_seq(&msg));
            t.waiting.insert(at, (Incoming { steered: Steered::Ahead, ..incoming }, msg));
            None
        }
        Handled::SignedOut(held) => {
            t.waiting.push_front(*held);
            Some(Wait::SignIn)
        }
        Handled::Limited(held) => {
            t.waiting.push_front(*held);
            None
        }
        Handled::Capped(held) => {
            t.waiting.push_front(*held);
            t.cap_wait = Some(tokio::time::Instant::now() + cap_retry);
            None
        }
        Handled::Broken(held) => {
            t.waiting.push_front(*held);
            Some(Wait::Repair)
        }
        Handled::Failover(held) => {
            t.waiting.push_front(*held);
            None
        }
        Handled::Gated(held) => {
            t.waiting.push_front(*held);
            t.gated = true;
            None
        }
        Handled::Stalled(held) => {
            t.waiting.push_front(*held);
            Some(Wait::Hub)
        }
        Handled::NoWorktree(held, until) => {
            t.waiting.push_front(*held);
            t.worktree_wait = Some(until);
            None
        }
    }
}

/// Where the answer `incoming` supersedes another on its thread `t`: the leader's answer to the ant's escalation
/// ([`escalation::leader_answer`]) arriving while another answer of the same leader at the same level is in flight and
/// a third waits its turn. Of the two waiting, the one later in the stream stays. Answers behind any other message,
/// such as the one the ant got stuck on, each wait their turn: the first renews the escalation, the next climbs.
fn superseded(ant: &UserId, incoming: &Incoming, t: &Thread) -> Option<usize> {
    let answer = |incoming: &Incoming| {
        let envelope = &incoming.envelope;
        let level = escalation::leader_answer(ant, envelope).filter(|_| incoming.post.is_none())?.level;
        Some((level, envelope.from.clone()))
    };
    let this = answer(incoming).filter(|this| t.busy && t.running_escalation.as_ref() == Some(this))?;
    t.waiting.iter().position(|(waiting, _)| waiting.steered == Steered::No && answer(waiting).as_ref() == Some(&this))
}

/// The thread's next message to prompt, unless one is in flight, being answered by the prompt it joined, or waiting
/// for a redelivery; a message joining the prompt in flight starts at once. Forgets a thread with nothing left in hand.
fn next_turn(threads: &mut HashMap<ThreadId, Thread>, thread: ThreadId, ant: &UserId) -> Option<InHand> {
    let Entry::Occupied(mut entry) = threads.entry(thread) else { return None };
    let t = entry.get_mut();
    if t.retry.is_some() || t.gated || t.worktree_wait.is_some() {
        return None;
    }
    let ordinary = if t.cap_wait.is_some() {
        if t.busy {
            return None;
        }
        let ordinary = t.waiting.iter().position(|(incoming, _)| {
            let e = &incoming.envelope;
            e.wake_provider() != Some(crate::provider::ANTS)
                || e.wake_id().is_none_or(|id| crate::tasks::dispatch::wake_attempt(id).is_none())
        });
        let at = ordinary?;
        Some(at)
    } else {
        None
    };
    let joins = t.waiting.front().is_some_and(|(waiting, _)| waiting.steered == Steered::Joining);
    if t.busy && joins {
        let (incoming, msg) = t.waiting.pop_front()?;
        let queued = queued_message(&incoming, &msg, Place::Joining);
        t.joining.push(Joiner { id: incoming.envelope.id, seq: stream_seq(&msg), post: is_post(&msg), queued });
        return Some((incoming, msg));
    }
    if t.busy || !t.joining.is_empty() {
        return None;
    }
    let next = match ordinary {
        Some(at) => t.waiting.remove(at),
        None => t.waiting.pop_front(),
    };
    match next {
        Some((incoming, msg)) => {
            // The prompt it was to join ended before it started.
            let steered = if incoming.steered == Steered::Joining { Steered::Ahead } else { incoming.steered };
            let incoming = Incoming { steered, ..incoming };
            t.busy = true;
            t.in_flight = stream_seq(&msg);
            t.running = queued_message(&incoming, &msg, Place::Handling);
            let envelope = &incoming.envelope;
            t.running_wake = crate::tasks::wake_progress::envelope_id(envelope, ant)
                .map(str::to_owned)
                .or_else(|| incoming.takeover.clone());
            t.running_escalation = envelope.escalation.as_ref().map(|e| (e.level, envelope.from.clone()));
            Some((incoming, msg))
        }
        None => {
            entry.remove();
            None
        }
    }
}

/// The messages in hand that wait on their thread, joining its prompt or queued, behind its first [`THREAD_HEAD`],
/// for the window to widen by ([`super::window`]): while held ([`Inbox::holds_messages`]) the messages wait in the
/// window as it is.
fn over(threads: &HashMap<ThreadId, Thread>) -> Over {
    let mut over = Over::default();
    for t in threads.values() {
        let mut head = usize::from(t.busy);
        let joining = t.joining.iter().map(|joiner| joiner.post);
        let waiting = t.waiting.iter().map(|(_, msg)| is_post(msg));
        for post in joining.chain(waiting) {
            if head < THREAD_HEAD {
                head += 1;
            } else if post {
                over.posts += 1;
            } else {
                over.inbox += 1;
            }
        }
    }
    over
}

/// The messages in hand on every thread, as `ants queue` lists them, by stream sequence.
fn in_hand(threads: &HashMap<ThreadId, Thread>, workload: &crate::colony::Workload) -> Vec<QueuedMessage> {
    let mut messages: Vec<_> = threads
        .values()
        .flat_map(|t| {
            let before = usize::from(t.busy) + usize::from(t.retry.is_some()) + t.joining.len();
            let waiting = t.waiting.iter().enumerate();
            let waiting = waiting.filter_map(move |(at, (incoming, msg))| {
                queued_message(incoming, msg, Place::Waiting { ahead: before + at })
            });
            let retry = t.retry.as_ref().and_then(|r| r.queued.clone());
            let retry = retry.map(|queued| QueuedMessage { ahead: usize::from(t.busy), ..queued });
            let joining = t.joining.iter().filter_map(|joiner| joiner.queued.clone());
            let running = t.running.clone().map(|mut message| {
                if let Some((running, hold)) = workload.prompt_place(&message.thread_id, message.id) {
                    message.running = running;
                    message.harness_wait = hold;
                }
                message
            });
            running.into_iter().chain(joining).chain(retry).chain(waiting)
        })
        .collect();
    messages.sort_by_key(|m| m.seq);
    messages
}

pub(super) fn queued_message(incoming: &Incoming, msg: &jetstream::Message, place: Place) -> Option<QueuedMessage> {
    let envelope = &incoming.envelope;
    let (running, ahead) = match place {
        Place::Joining => (true, 0),
        Place::Handling => (false, 0),
        Place::Waiting { ahead } => (false, ahead),
        Place::Retry => (false, 0),
    };
    Some(QueuedMessage {
        id: envelope.id,
        thread_id: envelope.thread_id.clone(),
        from: envelope.from.clone(),
        channel: incoming.post.as_ref().map(|posted| posted.post.channel.clone()),
        sent_at: envelope.sent_at,
        seq: LogSeq::of_stream(stream_seq(msg)?),
        running,
        harness_wait: None,
        ahead,
        redelivery: matches!(place, Place::Retry),
    })
}

/// The queue request in `msg`, unless it is malformed or names another ant than its subject.
fn queue_request(msg: &async_nats::Message) -> Option<QueueRequest> {
    let request: QueueRequest = match serde_json::from_slice(&msg.payload) {
        Ok(request) => request,
        Err(e) => {
            tracing::warn!(subject = %msg.subject, error = %e, "ignoring a malformed queue request");
            return None;
        }
    };
    if let Err(e) = request.check_subject(&msg.subject) {
        tracing::warn!(error = %e, "ignoring a forged queue request");
        return None;
    }
    tracing::info!(by = %request.by, "listing the messages in hand");
    Some(request)
}

/// Hand the messages waiting on `threads` back at once rather than after the ack wait, oldest first.
async fn hand_back_waiting(threads: &mut HashMap<ThreadId, Thread>) {
    let mut waiting: Vec<_> = threads
        .values_mut()
        .flat_map(|t| {
            t.retry = None;
            t.waiting.drain(..)
        })
        .map(|(_, msg)| msg)
        .collect();
    waiting.sort_by_key(stream_seq);
    for msg in &waiting {
        bus::nak(msg, None).await;
    }
}
