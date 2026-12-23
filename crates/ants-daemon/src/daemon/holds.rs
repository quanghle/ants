//! Holding the messages while the ant's own harness cannot answer, signed out, limited or failing to start: the
//! humans told, the fallbacks that answer meanwhile, and the checks that let the messages go on; and while the hub
//! cannot take what they need, its JetStream store full or out of reach.

use std::time::Duration;

use ants_proto::State;
use async_nats::jetstream;

use crate::bus;
use crate::harness::{self, SignedOut};
use crate::limits::breaker::{self, Breaker, StartFailed};
use crate::limits::fallback::{Failover, OnFallback, OutageNotice};
use crate::limits::ratelimit::{self, Limited, Throttle};
use crate::limits::signin::{self, SignIn};
use crate::monitoring::status;
use crate::sync::MutexExt as _;
use crate::tasks::dispatch::{Fallbacks, Held, Hold};
use crate::worktrees::HostFailure;

use super::{Inbox, Incoming, mcp_sign_in, own_turn};

/// What holds the messages while the ant's own harness cannot answer, and the sign-ins to MCP servers to tell.
#[derive(Default)]
pub(super) struct Holds {
    /// Whether the harness is signed out, holding the messages.
    pub(super) sign_in: SignIn,
    /// Whether the harness keeps failing to start, holding the messages.
    pub(super) breaker: Breaker,
    /// Whether messages wait out a provider limit.
    pub(super) throttle: Throttle,
    /// Which fallbacks answer while the harness is signed out, out of quota, without its model or failing to start.
    pub(super) failover: Failover,
    /// The sign-ins to MCP servers the harness's sessions made as they opened, until told.
    pub(super) mcp_sign_ins: mcp_sign_in::Untold,
    /// The turns of its own the harness runs, until the prompts of their messages take them.
    pub(super) own_turns: own_turn::OwnTurns,
    /// Whether messages wait in hand for the hub to store what they need, holding the messages.
    pub(super) stall: Stall,
    /// The messages never to be answered whose dead letter waits in hand for the hub.
    pub(super) junk: Junk,
    /// The deliveries of messages in hand that were no attempt.
    pub(super) uncounted: Uncounted,
    /// The messages in hand whose thread's git worktree could not be made.
    pub(super) worktree: NoWorktree,
    /// Whether the daemon's first orderly stop began: the dispatcher starts no attempt from then, so none starts after
    /// the stop note ([`crate::tasks::attempts::lost`]) is left without it.
    pub(super) stopping: std::sync::atomic::AtomicBool,
}

impl Holds {
    /// What holds the ant's harness from a task now, besides a pause, and which fallbacks answer meanwhile, so that the
    /// dispatcher starts none, or only those a fallback can take ([`crate::tasks::dispatch::Hold`]): signed out, a
    /// provider limit not yet over, or failing to start. A rate limit is waited out by every prompt, none going to a
    /// fallback.
    pub(super) fn task_hold(&self, count: usize, enforces_gate: impl Fn(usize) -> bool) -> Hold {
        let held = if self.sign_in.is_out() {
            Some(Held::SignedOut)
        } else if self.throttle.is_held() {
            Some(Held::Limited)
        } else if self.breaker.is_open() {
            Some(Held::Failing)
        } else {
            None
        };
        let now = tokio::time::Instant::now();
        let fallbacks =
            if held.is_none() || self.throttle.blocks_fallbacks() || self.failover.pick(count, now, |_| true).is_none()
            {
                Fallbacks::Down
            } else if self.failover.pick(count, now, enforces_gate).is_some() {
                Fallbacks::Gating
            } else {
                Fallbacks::Plain
            };
        Hold { held, fallbacks }
    }
}

/// Messages never to be answered ([`Inbox::bury_unanswerable`]) whose dead letter the hub could not take, its store
/// full or out of reach, each with why it is buried: held in hand, spending no delivery, until the hub is tried again
/// ([`Inbox::hub_back`]).
#[derive(Default)]
pub(super) struct Junk(std::sync::Mutex<Vec<HeldJunk>>);

struct HeldJunk {
    msg: jetstream::Message,
    error: String,
    /// Whether its dead letter is in the machine's outbox, and counted: only the hub's copy and the message's
    /// termination are left.
    kept: bool,
}

impl Junk {
    /// Hold `msg`, buried for `error`, its dead letter `kept` in the machine's outbox or nowhere yet.
    fn hold(&self, msg: &jetstream::Message, error: &str, kept: bool) {
        self.0.locked().push(HeldJunk { msg: msg.clone(), error: error.to_owned(), kept });
    }

    /// Let go of the delivery held of the message `msg` is of, if any, `msg` being buried in its place: whether its
    /// dead letter is in the machine's outbox already.
    pub(super) fn release(&self, msg: &jetstream::Message) -> bool {
        let mut held = self.0.locked();
        let seq = super::stream_seq(msg);
        let kept = held.iter().any(|junk| junk.kept && super::stream_seq(&junk.msg) == seq);
        held.retain(|junk| super::stream_seq(&junk.msg) != seq);
        kept
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.locked().is_empty()
    }

    /// The messages held, to tell the server they are still being worked on.
    pub(super) fn messages(&self) -> Vec<jetstream::Message> {
        self.0.locked().iter().map(|junk| junk.msg.clone()).collect()
    }

    /// The messages held, each with why it is buried, to bury them again.
    fn held(&self) -> Vec<(jetstream::Message, String)> {
        self.0.locked().iter().map(|junk| (junk.msg.clone(), junk.error.clone())).collect()
    }
}

/// The deliveries the server made of messages while a copy was in hand, their progress acks lost, as while the hub was
/// out of reach for longer than the ack wait: nats-server counts each, but none is an attempt. By stream sequence, the
/// delivery counts the server gave them, until the message is done with.
#[derive(Default)]
pub(super) struct Uncounted(std::sync::Mutex<std::collections::HashMap<u64, Vec<i64>>>);

impl Uncounted {
    /// Note delivery `delivered` of the message at stream sequence `seq`, which came while a copy of it was in hand.
    pub(super) fn add(&self, seq: u64, delivered: i64) {
        self.0.locked().entry(seq).or_default().push(delivered);
    }

    /// Of delivery `delivered` of the message at stream sequence `seq`: the attempt it is, the deliveries before it
    /// that were no attempt left out, and the most deliveries the server counted of the message.
    pub(super) fn standing(&self, seq: u64, delivered: i64) -> (i64, i64) {
        let uncounted = self.0.locked();
        let made = uncounted.get(&seq).map_or(&[][..], Vec::as_slice);
        let before = made.iter().filter(|&&made| made < delivered).count() as i64;
        (delivered - before, made.iter().copied().fold(delivered, i64::max))
    }

    /// Forget the message at stream sequence `seq`, done with.
    pub(super) fn forget(&self, seq: u64) {
        self.0.locked().remove(&seq);
    }
}

/// How often a message waits in hand, spending no attempt, for its thread's git worktree that could not be made, before
/// each failure spends an attempt as any other: about an hour and a half with the default retry delay.
pub(super) const WORKTREE_HOLDS: u32 = 12;

/// The failures to make its thread's git worktree after which the thread's owner is told that the message waits: as
/// many as would have spent its deliveries.
pub(super) const WORKTREE_TELL: u32 = super::MAX_DELIVER as u32;

/// The longest a message waits for its thread's git worktree to be tried again.
pub(super) const WORKTREE_WAIT_MAX: Duration = Duration::from_mins(10);

/// By stream sequence, how often each message in hand found its thread's git worktree could not be made, until the
/// message is done with ([`Inbox::wait_for_worktree`]). Host failures are counted apart and told once across threads.
#[derive(Default)]
pub(super) struct NoWorktree(std::sync::Mutex<WorktreeFailures>);

#[derive(Default)]
struct WorktreeFailures {
    messages: std::collections::HashMap<u64, (u32, u32, ants_proto::ThreadId)>,
    /// Host failures told since a checkout last succeeded, and the live messages still failing for each thread.
    told: std::collections::HashSet<HostFailure>,
    hosts: std::collections::HashMap<HostFailure, HostHolds>,
}

struct HostHolds {
    since: chrono::DateTime<chrono::Utc>,
    threads: std::collections::HashMap<ants_proto::ThreadId, std::collections::HashSet<u64>>,
}

impl Default for HostHolds {
    fn default() -> Self {
        Self { since: chrono::Utc::now(), threads: Default::default() }
    }
}

impl NoWorktree {
    /// Note that the worktree of the message at stream sequence `seq` failed again: how often it has for its kind,
    /// and whether a host failure has not been told since a checkout last succeeded.
    pub(super) fn failed(
        &self,
        seq: u64,
        thread: &ants_proto::ThreadId,
        host: Option<HostFailure>,
    ) -> (u32, bool, Option<chrono::DateTime<chrono::Utc>>) {
        let mut failures = self.0.locked();
        let WorktreeFailures { messages, told, hosts } = &mut *failures;
        let (ordinary, on_host, _) = messages.entry(seq).or_insert_with(|| (0, 0, thread.clone()));
        let Some(host) = host else {
            *ordinary = ordinary.saturating_add(1);
            return (*ordinary, false, None);
        };
        *on_host = on_host.saturating_add(1);
        let held = hosts.entry(host).or_default();
        held.threads.entry(thread.clone()).or_default().insert(seq);
        let tell = told.insert(host);
        (*on_host, tell, Some(held.since))
    }

    fn untold(&self, host: HostFailure) {
        self.0.locked().told.remove(&host);
    }

    /// A checkout succeeded: another occurrence can be told once no thread still fails for that host condition.
    pub(super) fn checkout_succeeded(&self, thread: &ants_proto::ThreadId) {
        let mut failures = self.0.locked();
        let WorktreeFailures { told, hosts, .. } = &mut *failures;
        hosts.retain(|host, held| {
            held.threads.remove(thread);
            if !held.threads.is_empty() {
                return true;
            }
            told.remove(host);
            false
        });
    }

    /// Forget the message at stream sequence `seq`, done with.
    pub(super) fn forget(&self, seq: u64) {
        let mut failures = self.0.locked();
        let WorktreeFailures { messages, told, hosts } = &mut *failures;
        let Some((_, _, thread)) = messages.remove(&seq) else { return };
        hosts.retain(|host, held| {
            if let Some(sequences) = held.threads.get_mut(&thread) {
                sequences.remove(&seq);
                if sequences.is_empty() {
                    held.threads.remove(&thread);
                }
            }
            if !held.threads.is_empty() {
                return true;
            }
            told.remove(host);
            false
        });
    }
}

/// How long a message waits after its `failed`th failure to have its thread's git worktree made: `base` doubled after
/// each failure, up to `max`. None once it has waited [`WORKTREE_HOLDS`] times: the failure spends an attempt.
pub(super) fn worktree_wait(failed: u32, base: Duration, max: Duration) -> Option<Duration> {
    (failed <= WORKTREE_HOLDS).then(|| base.saturating_mul(1 << failed.saturating_sub(1).min(16)).min(max))
}

/// What of the hub a message waits for in hand, its handling having failed only for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stalled {
    /// JetStream refused to store for want of room ([`bus::store_refused`]).
    StoreFull,
    /// JetStream did not answer ([`bus::OutOfReach`]).
    OutOfReach,
    /// Blocker delivery must wait for the keeper to finish a batch operation.
    BlockerKeeper,
    /// The task board could not resolve a turn's attempt in time: never prompt without knowing its trail gate.
    TaskAttempt,
}

impl std::fmt::Display for Stalled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::StoreFull => "the hub's JetStream store is full",
            Self::OutOfReach => "the hub is out of reach",
            Self::BlockerKeeper => "the task keeper could not complete blocker digest delivery",
            Self::TaskAttempt => "the task board could not read the live attempt in time",
        })
    }
}

/// Whether messages wait in hand for the hub, and for what; and what of it the log told last.
#[derive(Default)]
pub(super) struct Stall(
    std::sync::Mutex<(Option<Stalled>, Option<Stalled>)>,
    /// When a handling last found the hub out of reach.
    std::sync::Mutex<Option<tokio::time::Instant>>,
);

/// How long after a handling found the hub out of reach, besides the pause between tries, the leaf node's uplink may
/// still be settling: JetStream answers a request while a publish to its stream finds no responders yet.
const UPLINK_SETTLES: Duration = Duration::from_secs(5);

impl Stall {
    pub(super) fn is_on(&self) -> bool {
        self.0.locked().0.is_some()
    }

    /// Note that messages wait for `why`: true when the log has not told so since a message was last handled.
    fn on(&self, why: Stalled) -> bool {
        let mut stall = self.0.locked();
        stall.0 = Some(why);
        stall.1.replace(why) != Some(why)
    }

    fn off(&self) {
        self.0.locked().0 = None;
    }

    /// What of the hub a message's handling failed for with `e`, if only for it ([`Inbox::stalled_by`]); `in_reach`
    /// tells whether the hub's JetStream answers, `settles` how long after one that did not it may still be settling.
    pub(super) async fn of(
        &self,
        e: &anyhow::Error,
        settles: Duration,
        in_reach: impl AsyncFnOnce() -> bool,
    ) -> Option<Stalled> {
        if e.is::<crate::tasks::gate::ReadTimedOut>() {
            return Some(Stalled::TaskAttempt);
        }
        if bus::store_refused(e) {
            return Some(Stalled::StoreFull);
        }
        if bus::hub_out_of_reach(e) || bus::unanswered(e) && !in_reach().await {
            *self.1.locked() = Some(tokio::time::Instant::now());
            return Some(Stalled::OutOfReach);
        }
        if crate::tasks::transient(e) {
            return Some(Stalled::TaskAttempt);
        }
        // A publish that finds no responders on the stream while JetStream answers: a stream missing, or the uplink,
        // back since a handling found the hub out of reach, not yet carrying the publish.
        let outage = *self.1.locked();
        (bus::unrouted(e) && outage.is_some_and(|at| at.elapsed() <= settles)).then_some(Stalled::OutOfReach)
    }

    /// Note how a message's handling ended: once one is done, the next stall is told again.
    pub(super) fn settled(&self, handled: &super::handling::Handled) {
        if matches!(handled, super::handling::Handled::Done) {
            self.0.locked().1 = None;
        }
    }
}

impl Inbox<'_> {
    /// What of the hub handling a message failed for with `e`, if only for it: JetStream refusing to store for want of
    /// room, or not answering, which a request every user's credentials allow confirms ([`bus::in_reach`]); a stream
    /// missing though JetStream answers is an ordinary failure, unless it follows within a moment a handling that found
    /// the hub out of reach, as the first publish after a leaf node's uplink is back may ([`Stall::of`]).
    pub(super) async fn stalled_by(&self, e: &anyhow::Error) -> Option<Stalled> {
        if e.is::<super::blocker_delivery::BlockerKeeperUnavailable>() {
            return Some(Stalled::BlockerKeeper);
        }
        let settles = self.pacing.store_every + UPLINK_SETTLES;
        self.holds.stall.of(e, settles, async || bus::in_reach(self.js).await).await
    }

    /// Hold the messages, `incoming` having failed only for `why`, with `e`: none is prompted until the hub is tried
    /// again ([`Self::hub_back`]), and none spends an attempt meanwhile.
    pub(super) fn wait_for_hub(&self, incoming: &Incoming, why: Stalled, e: &anyhow::Error) {
        let thread = &incoming.envelope.thread_id;
        status::state(self.client, self.ant, thread, State::Idle);
        let error = format!("{e:#}");
        if self.holds.stall.on(why) {
            tracing::warn!(%thread, %error, "{why}; messages wait in hand, spending no attempt, until it takes them");
        } else {
            tracing::info!(%thread, %error, "{why}; the message waits in hand");
        }
    }

    /// Wait `store_every`, then let the messages held for the hub go on: the first to fail for it again holds them
    /// again.
    pub(super) async fn hub_back(&self) {
        tokio::time::sleep(self.pacing.store_every).await;
        tracing::info!("trying the messages waiting for the hub again");
        self.holds.stall.off();
    }

    /// Hold `msg`, never to be answered, whose dead letter for `error` the hub could not take for `why`, as `detail`
    /// says: `kept` in the machine's outbox, or nowhere yet.
    pub(super) fn hold_junk(&self, msg: &jetstream::Message, error: &str, kept: bool, why: Stalled, detail: &str) {
        self.holds.junk.hold(msg, error, kept);
        if self.holds.stall.on(why) {
            tracing::warn!(error = detail, "{why}; messages wait in hand, spending no attempt, until it takes them");
        } else {
            tracing::info!(error = detail, "{why}; the dead letter of a message never to be answered waits in hand");
        }
    }

    /// Bury again the messages never to be answered held for the hub ([`Self::hold_junk`]).
    pub(super) async fn bury_held_junk(&self) {
        for (msg, error) in self.holds.junk.held() {
            self.bury_unanswerable(&msg, &error).await;
        }
    }

    pub(super) fn task_hold(&self) -> Hold {
        if self.workload.draining() || self.holds.stopping.load(std::sync::atomic::Ordering::Relaxed) {
            return Hold { held: Some(Held::Paused), fallbacks: Fallbacks::Down };
        }
        self.holds.task_hold(self.pool.fallback_count(), |i| self.pool.fallback_enforces_gate(i))
    }

    /// Why the ant's own harness cannot answer now, if it cannot: messages go to a fallback meanwhile, if one is up.
    pub(super) fn outage(&self) -> Option<&'static str> {
        if self.holds.sign_in.is_out() {
            Some("signed out")
        } else if self.holds.breaker.is_open() {
            Some("failing to start")
        } else {
            self.holds.throttle.outage()
        }
    }

    /// The fallback messages go to at `now`: the first not passed over, while the ant's own harness cannot answer.
    pub(super) fn fallback(&self, now: tokio::time::Instant) -> Option<usize> {
        self.fallback_for(now, false)
    }

    /// The fallback a message goes to at `now`, as [`Self::fallback`], that enforces the trail gate when `gated`, the
    /// message being a turn of a task attempt that needs a trail.
    pub(super) fn fallback_for(&self, now: tokio::time::Instant, gated: bool) -> Option<usize> {
        self.outage()?;
        let suits = |i| !gated || self.pool.fallback_enforces_gate(i);
        self.holds.failover.pick(self.pool.fallback_count(), now, suits)
    }

    /// Whether the message waits in hand: the ant's own harness cannot answer, a fallback is up but none that enforces
    /// the trail gate, and its thread is a task attempt needing a trail, which a fallback without the gate would turn
    /// away as unsupported and stall the task. A task wake names its attempt even when its queue row is missing. With
    /// no fallback up the messages are held already ([`Inbox::holds_messages`]), and the own harness is tried with
    /// every fallback passed over.
    pub(super) async fn gate_held(&self, envelope: &ants_proto::Envelope) -> anyhow::Result<bool> {
        let now = tokio::time::Instant::now();
        if self.fallback(now).is_none() || self.fallback_for(now, true).is_some() {
            return Ok(false);
        }
        let Some(mcp) = self.mcp else { return Ok(false) };
        let thread = &envelope.thread_id;
        let held = mcp.requires_trail(envelope).await?;
        if held {
            tracing::info!(%thread, "the attempt needs a trail and no fallback up enforces its gate; its messages wait");
        }
        Ok(held)
    }

    /// How long the fallback `e` came from is passed over, when it turned the prompt away: signed out, limited or
    /// failing to start.
    fn turned_away(&self, e: &anyhow::Error) -> Option<Duration> {
        if let Some(limited) = e.downcast_ref::<Limited>() {
            return Some(limited.retry_after.unwrap_or(self.pacing.fallback_retry));
        }
        (e.is::<SignedOut>() || e.is::<StartFailed>()).then_some(self.pacing.fallback_retry)
    }

    /// Where a notice of an outage `incoming` met goes, naming `fallbacks`.
    pub(super) fn outage_notice<'a>(&'a self, incoming: &'a Incoming, fallbacks: &'a [String]) -> OutageNotice<'a> {
        OutageNotice {
            ant: self.ant,
            envelope: &incoming.envelope,
            post: incoming.post.is_some(),
            machine: self.machine,
            fallbacks,
            humans: self.humans,
        }
    }

    /// The ant's own harness answers again: no fallback serves.
    fn back_on_own(&self) {
        if self.holds.failover.clear() {
            tracing::info!("the harness answers again; fallbacks stand down");
        }
        self.workload.set_fallback(None);
    }

    /// Hold the messages, `incoming` having found the harness signed out, show that in the colony entry, and tell its
    /// thread's owner, else the default human, how to sign it in, unless told already since the harness last worked.
    /// The notice goes to the human directly: no ant up the chain can sign the harness in.
    pub(super) async fn wait_for_sign_in(&self, incoming: &Incoming, signed_out: &SignedOut) {
        let thread = &incoming.envelope.thread_id;
        status::state(self.client, self.ant, thread, State::SignedOut);
        let tell = self.holds.sign_in.out();
        if let Some(since) = self.holds.sign_in.out_since() {
            let sign_in = signed_out.sign_in.clone();
            self.workload.set_signed_out(Some(ants_proto::SignInNeeded { since, sign_in }));
        }
        let Some(since) = tell else {
            tracing::info!(%thread, error = %signed_out, "harness signed out; the message waits");
            return;
        };
        tracing::warn!(%thread, error = %signed_out, "harness signed out; messages wait until it is signed in");
        let fallbacks = self.pool.fallbacks();
        let notice = signin::notice(&self.outage_notice(incoming, &fallbacks), signed_out, self.pacing.sign_in_every);
        let id = format!("sign-in-{}-{since}", self.ant);
        if let Err(e) = bus::publish_json(self.js, notice.subject(), &notice, Some(&id)).await {
            tracing::warn!(%thread, error = format!("{e:#}"), "telling a human to sign the harness in");
            self.holds.sign_in.untold();
        }
    }

    /// Check the harness every `sign_in_every` until a handshake with it succeeds, then clear the colony entry's
    /// signed-out state and let the messages go on.
    pub(super) async fn signed_in(&self) {
        loop {
            tokio::time::sleep(self.pacing.sign_in_every).await;
            let checked = harness::handshake(self.pool.launch()).await;
            match checked.readiness {
                harness::Readiness::Ready { agent } => {
                    tracing::info!(%agent, "harness signed in; answering the waiting messages");
                    self.holds.sign_in.back();
                    self.workload.set_signed_out(None);
                    if self.outage().is_none() {
                        self.back_on_own();
                    }
                    return;
                }
                harness::Readiness::SignedOut { detail } => {
                    tracing::debug!(%detail, "harness still signed out");
                }
                harness::Readiness::Missing => tracing::warn!("harness not installed; messages wait"),
                harness::Readiness::Failed { detail } => {
                    tracing::warn!(%detail, "checking the signed-out harness failed; messages wait");
                }
            }
        }
    }

    /// Hold the messages, `incoming` having met a provider limit, for the backoff, and show that in the colony entry.
    /// A rate limit passes quietly; an exhausted quota is told to the thread's owner, else the default human, once
    /// until a message gets past a limit, and so is a model not available, which is told once more, to be escalated,
    /// if it stays so past its limit.
    pub(super) async fn wait_out_limit(&self, incoming: &Incoming, limited: &Limited) {
        let thread = &incoming.envelope.thread_id;
        status::state(self.client, self.ant, thread, State::Idle);
        let hold = self.holds.throttle.hit(limited, &self.pacing.backoffs);
        self.workload.set_limited(Some(hold.shown.clone()));
        let until = hold.reported_until;
        if limited.kind == ants_proto::LimitKind::OpenFiles {
            tracing::warn!(%thread, error = %limited, %until, "the daemon is out of open files; messages wait");
            return;
        }
        if limited.kind == ants_proto::LimitKind::ModelUnavailable {
            self.wait_for_model(incoming, limited, &hold).await;
            return;
        }
        if !hold.tell {
            tracing::info!(%thread, error = %limited, %until, "provider limit; messages wait");
            return;
        }
        tracing::warn!(%thread, error = %limited, %until, "provider quota exhausted; messages wait");
        let fallbacks = self.pool.fallbacks();
        let max = self.pacing.backoffs.quota.max;
        let notice = ratelimit::notice(&self.outage_notice(incoming, &fallbacks), limited, &hold, max);
        let id = format!("quota-{}-{}", self.ant, hold.shown.since.timestamp_millis());
        if let Err(e) = bus::publish_json(self.js, notice.subject(), &notice, Some(&id)).await {
            tracing::warn!(%thread, error = format!("{e:#}"), "telling a human of the exhausted quota");
            self.holds.throttle.untold();
        }
    }

    /// The notices of a hold for a model not available, `hold` being the hit that `limited` made: one on the thread when
    /// the hold starts, and one carrying an escalation when it has lasted past its limit.
    async fn wait_for_model(&self, incoming: &Incoming, limited: &Limited, hold: &ratelimit::Hold) {
        let thread = &incoming.envelope.thread_id;
        let until = hold.reported_until;
        if !hold.tell && !hold.escalate {
            tracing::info!(%thread, error = %limited, %until, "model not available; messages wait");
            return;
        }
        let fallbacks = self.pool.fallbacks();
        let max = self.pacing.backoffs.model.max;
        let since = hold.shown.since.timestamp_millis();
        for (escalate, due, kind) in [(false, hold.tell, "model"), (true, hold.escalate, "model-lasts")] {
            if !due {
                continue;
            }
            tracing::warn!(%thread, error = %limited, %until, escalate, "model not available; messages wait");
            let to = self.outage_notice(incoming, &fallbacks);
            let mut notice = ratelimit::model_notice(&to, limited, hold, max, escalate);
            self.redactor.redact_string(&mut notice.text);
            let id = format!("{kind}-{}-{since}", self.ant);
            if let Err(e) = bus::publish_json(self.js, notice.subject(), &notice, Some(&id)).await {
                tracing::warn!(%thread, error = format!("{e:#}"), "telling of the model not available");
                if escalate {
                    self.holds.throttle.unescalated();
                } else {
                    self.holds.throttle.untold();
                }
            }
        }
    }

    /// Hold the messages, `incoming` having found the harness failing to start once too often ([`Breaker::failed`]),
    /// show that in the colony entry, and tell its thread's owner, else the default human, how to check the harness,
    /// unless told already since a message last got past its start. The notice goes to the human directly, carrying a
    /// level-0 escalation so it is pushed: no ant up the chain can mend the harness.
    pub(super) async fn wait_for_repair(&self, incoming: &Incoming, failed: &StartFailed, hold: breaker::Hold) {
        let thread = &incoming.envelope.thread_id;
        status::state(self.client, self.ant, thread, State::Idle);
        self.workload.set_failing(Some(hold.shown.clone()));
        if !hold.tell {
            tracing::info!(%thread, error = %failed, "harness failing to start; the message waits");
            return;
        }
        tracing::warn!(%thread, error = %failed, "harness keeps failing to start; messages wait until a check starts it");
        let fallbacks = self.pool.fallbacks();
        let mut notice = breaker::notice(&self.outage_notice(incoming, &fallbacks), failed, self.pacing.sign_in_every);
        self.redactor.redact_string(&mut notice.text);
        let id = format!("harness-{}-{}", self.ant, hold.shown.since.timestamp_millis());
        if let Err(e) = bus::publish_json(self.js, notice.subject(), &notice, Some(&id)).await {
            tracing::warn!(%thread, error = format!("{e:#}"), "telling a human the harness fails to start");
            self.holds.breaker.untold();
        }
    }

    /// Hold `incoming`, the message at stream sequence `seq`, whose prompt failed with `e` only because its thread's
    /// git worktree could not be made ([`crate::worktrees::WorktreeFailed`]): nothing ran, so it waits in hand,
    /// spending no attempt, and is tried again after a backoff ([`worktree_wait`]). Its thread's owner, else the default
    /// human, is told once it has failed [`WORKTREE_TELL`] times. Returns when it is tried again; None once it has
    /// waited [`WORKTREE_HOLDS`] times, an ordinary failure then spending an attempt. A host failure is held without
    /// spending attempts until a checkout succeeds, and told once across the ant's threads.
    pub(super) async fn wait_for_worktree(
        &self,
        incoming: &Incoming,
        seq: u64,
        e: &anyhow::Error,
    ) -> Option<tokio::time::Instant> {
        let thread = &incoming.envelope.thread_id;
        let host = e.downcast_ref::<crate::worktrees::WorktreeFailed>().and_then(|failed| failed.0);
        let (failed, tell_host, since) = self.holds.worktree.failed(seq, thread, host);
        let error = self.redactor.redact(&format!("{e:#}")).into_owned();
        let at = if host.is_some() { failed.min(WORKTREE_HOLDS) } else { failed };
        let Some(wait) = worktree_wait(at, self.pacing.retry_delay, self.pacing.worktree_wait_max) else {
            tracing::warn!(%thread, failed, %error, "the thread's git worktree keeps failing; the message spends attempts");
            return None;
        };
        self.marks.attempts.release(&incoming.envelope).await;
        status::state(self.client, self.ant, thread, State::Idle);
        tracing::warn!(%thread, failed, ?wait, %error, "the thread's git worktree failed; the message waits unspent");
        if tell_host || failed == WORKTREE_TELL && host.is_none() {
            let (ant, machine) = (self.ant, self.machine);
            let text = if let Some(host) = host {
                let fix = match host {
                    HostFailure::Storage => format!("Free disk space or increase the disk quota on {machine}"),
                    HostFailure::Permission => format!("Restore the permissions to create worktrees on {machine}"),
                    HostFailure::ReadOnly => format!("Make the worktrees' filesystem writable on {machine}"),
                    HostFailure::Resources => format!("Free process resources on {machine}"),
                    HostFailure::Io => format!("Check the worktrees' filesystem on {machine}"),
                };
                format!(
                    "[ants] {ant} could not make a git worktree on {machine} ({error}). Messages wait without spending \
                     attempts, and are tried again at most {max} apart, until a checkout succeeds. {fix}, or withdraw \
                     the messages (`ants doctor` checks the worktrees' disk).",
                    max = ants_proto::duration::format(self.pacing.worktree_wait_max),
                )
            } else {
                format!(
                    "[ants] {ant} could not make the git worktree of this thread on {machine} {failed} times ({error}). \
                 The message waits, spending no attempts, and is tried again, at most {max} apart; after {remaining} \
                 more failures each further one spends an attempt. Free disk space on {machine}, or see to what keeps \
                 the thread's worktree from being made (`ants doctor` checks the worktrees' disk), or withdraw the \
                 message.",
                    max = ants_proto::duration::format(self.pacing.worktree_wait_max),
                    remaining = WORKTREE_HOLDS.saturating_sub(failed),
                )
            };
            let notice = self.outage_notice(incoming, &[]).with_text(text).as_notice(ants_proto::NoticeKind::Worktree);
            let id = match host {
                Some(host) => format!(
                    "worktree-host-{}-{}-{}-{}",
                    self.ant,
                    self.machine,
                    host.key(),
                    since.expect("a host failure has a start").timestamp_millis()
                ),
                None => format!("worktree-{}-{}", self.ant, incoming.envelope.id),
            };
            if let Err(e) = bus::publish_json(self.js, notice.subject(), &notice, Some(&id)).await {
                tracing::warn!(%thread, error = format!("{e:#}"), "telling a human the thread's worktree keeps failing");
                if let Some(host) = host {
                    self.holds.worktree.untold(host);
                }
            }
        }
        Some(tokio::time::Instant::now() + wait)
    }

    /// Check the harness every `sign_in_every`, starting it as for a thread ([`harness::probe`]), until it starts or
    /// says it is signed out or limited, then clear the colony entry's failing state and let the messages go on.
    pub(super) async fn repaired(&self) {
        loop {
            tokio::time::sleep(self.pacing.sign_in_every).await;
            match harness::probe(self.pool.launch()).await {
                Ok(()) => tracing::info!("harness started; answering the waiting messages"),
                Err(e) if e.is::<SignedOut>() || e.is::<Limited>() => {
                    tracing::info!(error = %e, "harness started; trying the waiting messages again");
                }
                Err(e) => {
                    let error = format!("{e:#}");
                    tracing::warn!(error, "harness still fails to start; messages wait");
                    self.workload.set_failing(self.holds.breaker.still_failing(&self.redactor.redact(&error)));
                    continue;
                }
            }
            self.holds.breaker.closed();
            self.workload.set_failing(None);
            if self.outage().is_none() {
                self.back_on_own();
            }
            return;
        }
    }

    /// Update the colony entry after the next deadline and let the queue reconsider waiting messages.
    pub(super) fn limit_passed(&self) {
        self.workload.set_limited(self.holds.throttle.lift());
    }

    /// Whether a fallback turned the message away with `e`, which then goes to the next one up.
    pub(super) async fn passed_over(&self, e: &anyhow::Error, arrived: &Incoming) -> bool {
        let (Some(on), Some(retry)) = (e.downcast_ref::<OnFallback>(), self.turned_away(e)) else {
            return false;
        };
        let thread = &arrived.envelope.thread_id;
        tracing::warn!(%thread, error = format!("{e:#}"), "fallback turned the message away; passing it over");
        let now = tokio::time::Instant::now();
        self.holds.failover.down(on.index, now + retry);
        if e.is::<StartFailed>() {
            self.marks.attempts.release(&arrived.envelope).await;
        }
        if let Some(outage) = self.outage()
            && self.fallback(now).is_none()
            && self.holds.failover.exhausted()
        {
            self.tell_fallbacks_passed_over(e, on, arrived, outage, now).await;
        }
        true
    }

    /// Tell the owner of the thread `arrived` came on, else the default human, that every fallback is passed over
    /// while the ant's own harness is `outage`, the last, `on`, having turned the message away with `e`.
    async fn tell_fallbacks_passed_over(
        &self,
        e: &anyhow::Error,
        on: &OnFallback,
        arrived: &Incoming,
        outage: &str,
        now: tokio::time::Instant,
    ) {
        let thread = &arrived.envelope.thread_id;
        tracing::warn!(%thread, "every fallback is turned away; messages wait");
        let why = if e.is::<SignedOut>() {
            "signed out"
        } else if e.is::<StartFailed>() {
            "failing to start"
        } else {
            "limited"
        };
        let detail: Vec<String> = e.chain().map(ToString::to_string).filter(|c| *c != on.to_string()).collect();
        let detail = self.redactor.redact(&detail.join(": ")).into_owned();
        let next = self.holds.failover.next_up(now).map(|at| {
            chrono::Utc::now() + chrono::Duration::from_std(at.saturating_duration_since(now)).unwrap_or_default()
        });
        let own = self.pool.launch().harness_name();
        let fallbacks = self.pool.fallbacks();
        let to = self.outage_notice(arrived, &fallbacks);
        let notice = crate::limits::fallback::exhausted_notice(&to, (own, outage), (&on.name, why, &detail), next);
        let id = format!("fallbacks-{}-{}", self.ant, chrono::Utc::now().timestamp_millis());
        if let Err(e) = bus::publish_json(self.js, notice.subject(), &notice, Some(&id)).await {
            tracing::warn!(%thread, error = format!("{e:#}"), "telling a human every fallback is turned away");
            self.holds.failover.untold();
        }
    }

    /// Record which backend answered: the colony names a fallback, and the reply's notice says why it answered.
    pub(super) fn served_by(&self, fallback: Option<usize>) -> Option<String> {
        let Some(name) = fallback.and_then(|i| self.pool.fallbacks().into_iter().nth(i)) else {
            self.back_on_own();
            return None;
        };
        let since = self.holds.failover.served();
        self.workload.set_fallback(Some(ants_proto::ServingFallback { name: name.clone(), since }));
        let why = self.outage().unwrap_or("unavailable");
        let own = self.pool.launch().harness_name();
        Some(format!("[ants] Answered by fallback {name}, harness {own} being {why}."))
    }
}
