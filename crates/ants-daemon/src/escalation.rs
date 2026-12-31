//! Escalations up the thread's origin chain.
//!
//! What an ant cannot settle on a thread (its turn budget spent, a limit or cap reached, its thread notes out of
//! turns, a dead letter) goes to the thread's origin chain before any human: every member gets it, the first one
//! leads. The origin is the ant that created the thread with a channel post, when another ant did (its creator
//! leads level 0 in the stuck ant's place, [`Escalation::new_from`]), else the stuck ant: level 1 is the origin's
//! `escalate_to`.
//! The members coordinate in the thread's notes; only the leader resolves it, by answering the ant on the
//! thread, or escalates it further. The leader's answer gives the thread a fresh turn budget and allowance once per
//! level ([`Escalator::arrived`]); on a channel thread, the ant's answer to it goes back to the channel with that
//! budget ([`Pending::channel`]). The next escalation goes one level higher, to the leader's own chain, which the
//! colony publishes and the chains bucket keeps once the leader is offline ([`crate::records::chains`]). With no chain, a chain
//! that loops back or past `max_escalation_hops`, it goes to the thread's owner, else the default human, as it did
//! before chains. Only a human's message ends an escalation.
//!
//! A chain goes through the forest of teams as the escalation is sent ([`forest`]): a team in `escalate_to` stands for
//! its lead, and an ant on a team with no `escalate_to` escalates to its team's lead, which climbs to the lead above
//! it, and so on to the top lead, whose chain goes to the thread's owner.
//!
//! Each level that goes up a chain posts to the thread's notes with a fresh turn budget, so the members have turns
//! to coordinate there even when the notes ran out. A member's prompt says who leads ([`group_note`]); the leader's
//! reply goes to the stuck ant, a non-leader's to the thread notes. A member that sends the escalation one level
//! higher also tells the stuck ant, whose daemon takes that level as the thread's ([`Escalator::took_climb`]).
//!
//! Without an answer from the leader within `escalate_after`, the stuck ant sends it one level higher
//! ([`Escalator::deadlines`]). The thread's escalation lives with its spend in `ants_sessions` ([`Pending`]), so
//! restarts keep its level and deadline.
//!
//! What would reach a human goes first to the human's assistant, when one stands for it and can act
//! (`AssistantFirst`): one level up, led by the assistant alone ([`Escalation::to_assistant`]). The assistant settles
//! it by answering the stuck ant on the thread, or acting for its human, or passes it on to its human with the escalate
//! tool, which sends the stuck ant the escalation one level up, led by the human ([`Escalation::passed_on`]); the
//! stuck ant's daemon then sends it to the human ([`Escalator::took_climb`]), as it does without an answer from the
//! assistant within `escalate_after`. An ask_human question goes the same way ([`Escalator::ask_first`]): the human
//! gets it as a question once passed on; should the ant get stuck while the assistant has its question, the stuck
//! escalation takes the question's place, with the question in its text. While the assistant cannot act, it all goes
//! to the human directly; a human's message still ends it at any point.
//!
//! An escalation that reaches a human carries the escalation, so `ants webhook serve` pushes it, and without a
//! human's message on the thread by `escalation_reminder` the same human gets a reminder on the thread, carrying it
//! too, then a day later and three days after that, the last ([`Reminder`]). The reminder is kept with the
//! thread's spend and its due time in the deadlines, so the daemon serving the ant sends it, once, across restarts.
//! No more go out once the human marked the thread done after the latest, read the escalation or a reminder, or muted
//! the thread; while the human snoozed the thread, the next one waits for the snooze to end ([`crate::records::heed`]).

use std::sync::Arc;
use std::time::Duration;

use ants_proto::{
    ChannelId, DEFAULT_MAX_ESCALATION_HOPS, DEFAULT_TURN_BUDGET, Envelope, Escalation, EscalationReason, Hop, JsDomain,
    NotesPost, OwnerBecause, Role, TeamDirectory, ThreadId, UserId,
};
use anyhow::Result;
use futures::future::BoxFuture;
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

use crate::bus;
use crate::limits::caps::{Ended, Ledger, Pending, Reminder, Sent, StallReport, today};
use crate::mcp::Colony;
use crate::monitoring::status;
use crate::people::assistant_first::AssistantFirst;
use crate::people::humans::Registry;
use crate::records::chains::Chains;
use crate::records::heed::Heed;
use crate::records::links;

mod deadlines;
pub mod forest;
mod route;
mod step;
mod text;
mod time;

pub use route::{Route, carried_by, group, leader_answer, members_at, route};
use step::{
    Fresh, Step, chain_of, next_step, passes_on, repeats, settled_question, supersede, superseded, waiting,
    waits_for_turns,
};
use text::{chain_text, join, notes_text, owner_text, summary, what_passes, why_text};
pub use text::{fit, group_note};
use time::{millis, now_ms};

/// Default of `escalate_after`: as long as a prompt may run by default.
pub const DEFAULT_ESCALATE_AFTER: Duration = Duration::from_mins(30);
/// Default of `escalation_reminder`: how long an escalation that reached a human waits for a human's message before
/// the first reminder.
pub const DEFAULT_ESCALATION_REMINDER: Duration = Duration::from_hours(4);

/// Stores an envelope under a message id, resolving once JetStream has it, with the hub stream's sequence of it when
/// the hub stored it rather than the machine's outbox.
pub type Sender = Arc<dyn Fn(Envelope, String) -> BoxFuture<'static, Result<Option<u64>>> + Send + Sync>;

/// Stores through JetStream ([`bus::store_acked`]), cut to fit the server's `max_payload` ([`fit`]), first recording
/// the link to a channel thread the envelope passes on, if any ([`links::pass_on`]), then tells of the escalation or
/// question on the ant's status (`status::escalated`).
pub fn jetstream_sender(js: async_nats::jetstream::Context) -> Sender {
    Arc::new(move |envelope, id| {
        let js = js.clone();
        Box::pin(async move {
            let envelope = fit(envelope, bus::max_payload(&js.client()));
            links::passing_on(&js, &envelope).await;
            let ack = bus::store_acked(&js, envelope.subject(), &envelope, &id).await?;
            status::escalated(&js.client(), &envelope);
            Ok(ack.map(|ack| ack.sequence))
        })
    })
}

/// Reads the team directory a chain goes through ([`forest`]): None when the bus keeps none, or it breaks the rules or
/// cannot be read in time, the chain then going as `escalate_to` names it.
pub type Teams = Arc<dyn Fn() -> BoxFuture<'static, Option<TeamDirectory>> + Send + Sync>;

/// Reads the team directory of `js` ([`crate::teams::read_quickly`]).
pub fn jetstream_teams(js: async_nats::jetstream::Context, js_domain: Option<JsDomain>) -> Teams {
    Arc::new(move || {
        let (js, js_domain) = (js.clone(), js_domain.clone());
        Box::pin(async move {
            match crate::teams::open(&js, js_domain.as_ref()).await {
                Ok(kv) => crate::teams::read_quickly(&kv).await,
                Err(e) => {
                    tracing::warn!(error = format!("{e:#}"), "opening the team directory");
                    None
                }
            }
        })
    })
}

/// Stores a post to thread notes under a message id, resolving once JetStream has it.
pub type NotesSender = Arc<dyn Fn(NotesPost, String) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// Stores posts to thread notes through JetStream ([`bus::store`]).
pub fn jetstream_notes_sender(js: async_nats::jetstream::Context) -> NotesSender {
    Arc::new(move |post, id| {
        let js = js.clone();
        Box::pin(async move { bus::store(&js, post.subject(), &post, &id).await.map(drop) })
    })
}

/// The ant's escalation chain and its limits, from the config file.
#[derive(Debug, Clone, PartialEq)]
pub struct Chain {
    /// Who gets the ant's escalations, the first one leading; empty sends them to the thread's owner.
    pub escalate_to: Vec<UserId>,
    /// Levels an escalation climbs before it goes to the thread's owner.
    pub max_hops: u32,
    /// Turns a thread gets from a human's message, a webhook's or schedule's, and a leader's answer to an escalation:
    /// whatever budget their sender stamped, the receiving ant's config decides the fresh one. At least 1.
    pub turn_budget: u32,
    /// How long an escalation waits for its leader before going one level higher; None waits for good.
    pub after: Option<Duration>,
    /// How long an escalation that reached a human waits for a human's message before a reminder; None never reminds.
    pub remind: Option<Duration>,
    /// The human who also gets what reaches a human while that one is away: stamped on the escalations and tool
    /// requests, for that human's notifications to relay.
    pub stand_in: Option<UserId>,
}

impl Default for Chain {
    fn default() -> Self {
        Self {
            escalate_to: Vec::new(),
            max_hops: DEFAULT_MAX_ESCALATION_HOPS,
            turn_budget: DEFAULT_TURN_BUDGET,
            after: Some(DEFAULT_ESCALATE_AFTER),
            remind: Some(DEFAULT_ESCALATION_REMINDER),
            stand_in: None,
        }
    }
}

/// What the ant cannot settle on a thread.
#[derive(Debug, Clone)]
pub struct Stuck {
    pub reason: EscalationReason,
    /// The tool request awaiting a decision, for [`EscalationReason::Approval`].
    pub request_id: Option<Uuid>,
    /// What the thread's owner, else the default human, gets when the escalation goes there: a message from the
    /// ant on the stuck thread. Up a chain, every member gets its text after the escalation's.
    pub notice: Envelope,
    /// Message id, the same for every attempt, so a retry stores nothing twice; each chain member's copy adds its name.
    pub id: String,
    /// The escalation the message the ant got stuck on carries, if any.
    pub carried: Option<Escalation>,
    /// The channel of the post the ant got stuck on, if it was one; else that of the thread's escalation.
    pub channel: Option<ChannelId>,
    /// Stuck on a cap 00:00 UTC renews, a daily or pool one (the `daily` of [`crate::limits::caps::Limit`]).
    pub daily: bool,
    pub stall_report: Option<Box<StallReport>>,
    /// The original stall report that this terminal cap replaces.
    pub(crate) replaces_report: Option<String>,
    /// Stuck on its leader's answer to the thread's escalation, its prompt stalled or cut short: the escalation keeps
    /// its level and sends nothing, the leader told by the reply to its answer if one is sent.
    pub answer: bool,
}

impl Stuck {
    /// `notice` about `reason`, under message id `id`, from the ant stuck on `about`, which may carry an
    /// escalation.
    pub fn new(reason: EscalationReason, notice: Envelope, id: String, about: Option<&Envelope>) -> Self {
        let carried = about.and_then(|e| e.escalation.as_deref().cloned());
        let stall_report = id
            .ends_with(STALLED_ID)
            .then(|| Box::new(StallReport { id: id.clone(), earlier: Vec::new(), queued_answer: None }));
        Self {
            reason,
            request_id: None,
            notice,
            stall_report,
            id,
            carried,
            channel: None,
            daily: false,
            replaces_report: None,
            answer: false,
        }
    }

    /// Where the thread's escalation stands once `escalation` went out for it to `to`, about `summary`, under its
    /// message id.
    fn pending(&self, escalation: Escalation, to: Vec<UserId>, deadline: Option<i64>, summary: String) -> Pending {
        let (channel, sent) = (self.channel.clone(), Some(Sent::now(&self.id)));
        Pending {
            channel,
            sent,
            stall_report: self.stall_report.clone(),
            ..Pending::of(escalation, to, deadline, &self.notice, summary)
        }
    }
}

/// Where an escalation went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Escalated {
    /// Up a chain, to every ant of `to`, `leader` first.
    Chain { level: u32, leader: UserId, to: Vec<UserId> },
    /// To this human, the thread's owner or the default one.
    Owner(UserId),
    /// To the assistant of the human it would have reached, before that human.
    Assistant { assistant: UserId, human: UserId },
}

impl std::fmt::Display for Escalated {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Chain { level, leader, to } => {
                write!(f, "{} at level {level}, led by {leader}", join(to))
            }
            Self::Owner(human) => write!(f, "{human}"),
            Self::Assistant { assistant, human } => write!(f, "{assistant}, the assistant of {human}"),
        }
    }
}

/// Sends an ant's escalations up its chain and keeps where each thread's stands.
pub struct Escalator {
    ant: UserId,
    chain: Chain,
    colony: Colony,
    /// The chains kept past the colony, for a leader that is offline.
    chains: Option<Chains>,
    /// The team directory chains go through; None takes them as `escalate_to` names them.
    teams: Option<Teams>,
    humans: Registry,
    ledger: Arc<Ledger>,
    send: Sender,
    /// Gives the thread's notes a fresh budget as an escalation goes up a level; None leaves the notes as they are.
    notes: Option<NotesSender>,
    /// Finds the assistant that gets first what would reach a human; None sends it to the human.
    assistants: Option<AssistantFirst>,
    /// Looks up what the human an escalation reached did about it, before each reminder; None reminds regardless.
    heed: Option<Heed>,
    /// Held while an escalation is decided and stored, so two on one thread do not climb from the same level.
    busy: Mutex<()>,
    /// A deadline was set.
    deadline_set: Notify,
}

/// The end of the message id of the report of a prompt showing no progress.
pub(crate) const STALLED_ID: &str = "-stalled";

impl Escalator {
    /// Escalations of `ant` up `chain`, the chains of others read from `colony`, kept in `ledger`.
    pub fn new(ant: UserId, chain: Chain, colony: Colony, humans: Registry, ledger: Arc<Ledger>, send: Sender) -> Self {
        let (busy, deadline_set) = (Mutex::default(), Notify::new());
        Self {
            ant,
            chain,
            colony,
            chains: None,
            teams: None,
            humans,
            ledger,
            send,
            notes: None,
            assistants: None,
            heed: None,
            busy,
            deadline_set,
        }
    }

    /// Send what would reach a human to the assistant `assistants` finds for it first.
    #[must_use]
    pub fn with_assistants(self, assistants: AssistantFirst) -> Self {
        Self { assistants: Some(assistants), ..self }
    }

    /// Look up through `heed`, before each reminder, what the human did about the escalation: one marked done, read or
    /// muted sends no more; one snoozed waits for the snooze to end.
    #[must_use]
    pub fn with_heed(self, heed: Heed) -> Self {
        Self { heed: Some(heed), ..self }
    }

    /// The fresh turn budget of the ant's threads ([`Chain::turn_budget`]).
    pub fn turn_budget(&self) -> u32 {
        self.chain.turn_budget
    }

    /// Follow the chain of a leader missing from the colony through `chains`.
    #[must_use]
    pub fn with_chains(mut self, chains: Chains) -> Self {
        self.chains = Some(chains);
        self
    }

    /// Take each chain through the forest of teams `teams` reads ([`forest::chain`]).
    #[must_use]
    pub fn with_teams(self, teams: Teams) -> Self {
        Self { teams: Some(teams), ..self }
    }

    /// Post to the thread's notes through `notes` as each escalation goes up a level, with a fresh budget.
    #[must_use]
    pub fn with_notes(self, notes: NotesSender) -> Self {
        Self { notes: Some(notes), ..self }
    }

    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    /// When an escalation going out now goes one level higher without its leader's answer, in Unix milliseconds;
    /// None when it waits for good.
    fn deadline(&self) -> Option<i64> {
        self.chain.after.map(|after| now_ms() + millis(after))
    }

    /// Escalate `stuck`, the ant's issue on the thread of its notice, one level up and return where it went. The
    /// first escalation of a thread goes to its origin chain: that of the thread's creator the notice names, when
    /// another ant, else the ant's own. One that carries an escalation, met while working
    /// on it for another ant, goes one level above it, to its leader's chain. A thread whose escalation was
    /// answered by its leader goes one level higher too; one still waiting for its leader goes to the same members
    /// again, unless the ant is stuck for want of turns again on another message (`step::repeats`): it waits then,
    /// sending nothing. So it does when the prompt of the leader's answer stalled or was cut short ([`Stuck::answer`]).
    /// The escalation is stored before it is sent, so a retry sends the same messages.
    pub async fn escalate(&self, stuck: Stuck) -> Result<Escalated> {
        self.escalate_explained(stuck).await.map(|(escalated, _)| escalated)
    }

    /// [`Escalator::escalate`], also returning why the escalation went to the thread's owner rather than up a chain,
    /// when it went there just now.
    pub async fn escalate_explained(&self, stuck: Stuck) -> Result<(Escalated, Option<String>)> {
        let _busy = self.busy.lock().await;
        let thread = stuck.notice.thread_id.clone();
        let pending = match self.ledger.pending(&thread).await? {
            Some(asked) if superseded(&asked, stuck.reason) => {
                let pending = supersede(asked, &stuck);
                self.ledger.set_pending(&thread, Some(pending.clone())).await?;
                Some(pending)
            }
            pending => pending,
        };
        let channel = stuck.channel.clone().or_else(|| pending.as_ref().and_then(|p| p.channel.clone()));
        let stuck = Stuck { channel, ..stuck };
        if let (Some(id), Some(current)) = (&stuck.replaces_report, pending.as_ref())
            && (current.is_stall_report(id) || current.sent.as_ref().is_some_and(|sent| sent.id == stuck.id))
        {
            let mut terminal = current.clone();
            terminal.escalation.reason = stuck.reason;
            terminal.escalation.request_id = stuck.request_id;
            terminal.stall_report = None;
            terminal.summary = summary(&stuck.notice.text);
            let mut stuck = stuck;
            if terminal.at_owner() {
                stuck.notice.to = self
                    .ledger
                    .escalation_recipient(&thread)
                    .await?
                    .unwrap_or_else(|| self.humans.owner_or_default(terminal.owner.as_ref()));
            }
            return self.send_pending(terminal, &stuck).await;
        }
        let origin = self.humans.ant_creator(stuck.notice.creator.as_ref());
        let fresh = Fresh {
            ant: &self.ant,
            origin: origin.as_ref(),
            thread: &thread,
            reason: stuck.reason,
            answer: stuck.answer,
        };
        let step = next_step(fresh, stuck.request_id, &stuck.id, stuck.carried.as_ref(), pending.as_ref());
        tracing::info!(%thread, reason = stuck.reason.as_str(), ?step, "escalating");
        match step {
            Step::Again(pending) if !pending.at_owner() && !self.assistant_leads(&pending.escalation).await => {
                let summary = stuck.notice.text.clone();
                self.climb(pending.escalation, &summary, &stuck, true).await
            }
            Step::Wait(pending) => {
                tracing::info!(%thread, reason = stuck.reason.as_str(), "the leader's answer was cut; not escalated");
                Ok((waiting(*pending, &stuck), None))
            }
            Step::Again(pending) if repeats(&pending, &stuck, &today()) => {
                tracing::info!(%thread, reason = stuck.reason.as_str(), "the thread's escalation waits; not sent again");
                Ok((waiting(*pending, &stuck), None))
            }
            Step::Again(pending) => {
                let report = if stuck.stall_report.as_ref().is_some_and(|report| pending.is_stall_report(&report.id)) {
                    pending.stall_report.clone()
                } else {
                    stuck.stall_report.clone()
                };
                let pending = Pending { stall_report: report, ..*pending };
                self.send_pending(pending, &stuck).await
            }
            Step::Climb(from) => {
                let summary = stuck.notice.text.clone();
                self.climb(*from, &summary, &stuck, pending.is_some()).await
            }
        }
    }

    /// Store the escalation before delivery so a retry sends to the same recipients under the same id.
    async fn send_pending(&self, mut pending: Pending, stuck: &Stuck) -> Result<(Escalated, Option<String>)> {
        pending.sent = Some(Sent::now(&stuck.id));
        self.ledger.set_pending(&stuck.notice.thread_id, Some(pending.clone())).await?;
        if pending.at_owner() {
            return self.to_owner(&pending.escalation, None, stuck).await;
        }
        self.to_chain(&pending.escalation, &pending.to, &stuck.notice.text, stuck).await?;
        Ok((chain_of(&pending.escalation, pending.to), None))
    }

    /// End the thread's escalation if it went out under message id `id` and is still the thread's, as one that was
    /// only to be heard while it lasted, such as the report of a prompt showing no progress: the allowance the thread
    /// has is left alone. Those it reached are told `recovered` in a [`ants_proto::NoticeKind::Stalled`] notice, if
    /// there is one. Returns whether it ended one.
    pub async fn withdraw(&self, thread: &ThreadId, id: &str, recovered: Option<&str>) -> Result<bool> {
        let _busy = self.busy.lock().await;
        let Some(pending) = self.ledger.end_sent(thread, id).await?.escalation else { return Ok(false) };
        let Some(text) = recovered else { return Ok(true) };
        let mut reached =
            if pending.at_owner() { vec![self.humans.owner_or_default(pending.owner.as_ref())] } else { pending.to };
        if let Some(report) = pending.stall_report {
            for to in report.earlier {
                if !reached.contains(&to) {
                    reached.push(to);
                }
            }
        }
        for to in reached {
            let mut notice = Envelope::on_thread(thread.clone(), self.ant.clone(), to.clone(), text.to_owned())
                .as_notice(ants_proto::NoticeKind::Stalled);
            if self.humans.is_human(&to) {
                notice = notice.with_owner(Some(to.clone()));
            }
            match (self.send)(notice, format!("{id}-recovered-{to}")).await {
                Ok(_) => tracing::info!(%thread, %to, "told that a reported prompt recovered"),
                Err(e) => {
                    tracing::warn!(%thread, %to, error = format!("{e:#}"), "telling that a reported prompt recovered");
                }
            }
        }
        Ok(true)
    }

    /// End the thread's escalation if it is the report of a prompt showing no progress ([`Self::withdraw`]) that no
    /// prompt closes any more, as one left by a daemon that stopped while the prompt was reported. Returns whether it
    /// ended one.
    pub async fn withdraw_stale_report(&self, thread: &ThreadId) -> Result<bool> {
        let id = {
            let _busy = self.busy.lock().await;
            let pending = self.ledger.pending(thread).await?;
            pending.and_then(|p| p.stall_report).map(|report| report.id)
        };
        match id {
            Some(id) => self.withdraw(thread, &id, None).await,
            None => Ok(false),
        }
    }

    /// A message the ant is about to answer, from a `sender` in that role: a human's ends the thread's escalation and
    /// gives the thread a fresh allowance. One from the leader of the thread's escalation, carrying it, is the leader's
    /// answer: the first one at the escalation's level gives the thread a fresh allowance and `envelope` a fresh turn
    /// budget, and stops the deadline. Returns whether it did; a delivery of the same message again does again.
    pub async fn arrived(&self, envelope: &mut Envelope, sender: Role) -> Result<bool> {
        let thread = envelope.thread_id.clone();
        if sender.is_human() {
            let ended = self.ledger.reset(&thread).await?;
            if ended.any() {
                tracing::info!(%thread, from = %envelope.from, "a human ended the thread's escalation");
                self.tell_answered(envelope, ended).await;
            }
            return Ok(false);
        }
        let Some(carried) = envelope.escalation.as_deref().cloned() else { return Ok(false) };
        if carried.thread_id != thread || !carried.is_leader(&envelope.from) {
            return Ok(false);
        }
        let _busy = self.busy.lock().await;
        self.renew_answer(envelope, &carried, false).await
    }

    /// The leader's answer to the pending stall report, at admission behind a running prompt: `None` for an
    /// unrelated escalation, `Some(false)` when another answer already settled this level. The trail's own
    /// assistant questions are not stall reports. Only the report is settled; its message still waits its turn.
    pub async fn queued_stall_answer(&self, envelope: &mut Envelope, sender: Role) -> Result<Option<bool>> {
        let Some(carried) = leader_answer(&self.ant, envelope).filter(|e| e.reason == EscalationReason::Cap).cloned()
        else {
            return Ok(None);
        };
        if sender.is_human() {
            return Ok(None);
        }
        let _busy = self.busy.lock().await;
        let pending = self.ledger.pending(&envelope.thread_id).await?;
        if !pending.is_some_and(|p| p.stall_report.is_some() && p.escalation.level == carried.level) {
            return Ok(None);
        }
        Ok(Some(self.renew_answer(envelope, &carried, true).await?))
    }

    /// Renew the escalation the leader's `envelope` answers, under the escalator's lock.
    async fn renew_answer(&self, envelope: &mut Envelope, carried: &Escalation, queued: bool) -> Result<bool> {
        let thread = &envelope.thread_id;
        if carried.stuck == self.ant {
            // The leader of a level a member climbed to, should its notice not have come first.
            self.ledger.climbed(thread, carried, members_at(carried).to_vec(), None).await?;
        }
        let renewed = if queued {
            self.ledger.renew_queued(thread, &envelope.from, envelope.id).await?
        } else {
            self.ledger.renew(thread, &envelope.from, envelope.id).await?
        };
        if renewed {
            tracing::info!(%thread, leader = %envelope.from, "the leader answered the escalation; fresh budget");
            envelope.turn_budget = self.chain.turn_budget;
        }
        Ok(renewed)
    }

    /// `answer` was withdrawn before its turn: restore only its queued renewal of the current stall report.
    pub async fn withdrawn_answer(&self, thread: &ThreadId, answer: Uuid) -> Result<bool> {
        let _busy = self.busy.lock().await;
        let restored = self.ledger.restore_queued(thread, answer).await?;
        if restored {
            self.deadline_set.notify_one();
        }
        Ok(restored)
    }

    /// Tell the human the thread's escalation `ended` had reached, if it reached one, that another human answered it
    /// with `envelope`: the stand-in it went to while that human was away, say. On a thread of its own, as
    /// [`crate::approvals`] tells of a tool request decided by another human; failing to, it only warns.
    async fn tell_answered(&self, envelope: &Envelope, ended: Ended) {
        let reached = match (ended.reminder, ended.reached, ended.escalation) {
            (Some(reminder), _, _) => reminder.to,
            (None, Some(reached), _) => reached,
            (None, None, Some(pending)) if pending.at_owner() => self.humans.owner_or_default(pending.owner.as_ref()),
            _ => return,
        };
        if reached == envelope.from || !self.humans.is_human(&reached) {
            return;
        }
        let (ant, thread, from) = (&self.ant, &envelope.thread_id, &envelope.from);
        let text = format!(
            "[ants] {from} answered the escalation of {ant} on thread {thread} in place of {reached}: {}",
            summary(&envelope.text),
        );
        let notice = Envelope::new(ant.clone(), reached.clone(), text)
            .with_owner(Some(reached))
            .as_notice(ants_proto::NoticeKind::InPlace);
        let to = notice.to.clone();
        match (self.send)(notice, format!("answered-{ant}-{}", envelope.id)).await {
            Ok(_) => tracing::info!(%thread, %to, %from, "told of the answer of another human"),
            Err(e) => tracing::warn!(%thread, %to, error = format!("{e:#}"), "telling of the answer of another human"),
        }
    }

    /// Whether `envelope` tells the ant that a member sent the ant's own escalation one level higher: it
    /// carries that escalation on the stuck thread, from someone other than its leader. A level above the thread's
    /// becomes the thread's, with a fresh deadline, so the next escalation climbs from there. Such a message is for
    /// the daemon, not the harness.
    pub async fn took_climb(&self, envelope: &Envelope) -> Result<bool> {
        let Some(carried) = envelope.escalation.as_deref() else { return Ok(false) };
        let thread = &envelope.thread_id;
        if self.passes_on(envelope) {
            self.passed_on(envelope, carried).await?;
            return Ok(true);
        }
        if carried.thread_id != *thread
            || carried.reason == EscalationReason::Approval
            || carried.stuck != self.ant
            || envelope.from == self.ant
            || carried.is_leader(&envelope.from)
            || self.humans.is_human(&carried.leader)
        {
            return Ok(false);
        }
        let _busy = self.busy.lock().await;
        let deadline = self.deadline();
        if self.ledger.climbed(thread, carried, members_at(carried).to_vec(), deadline).await? {
            tracing::info!(%thread, by = %envelope.from, level = carried.level, "a member escalated the thread higher");
            if deadline.is_some() {
                self.deadline_set.notify_one();
            }
        }
        Ok(true)
    }

    /// Whether `envelope` passes an escalation of the ant, a question asked first of a human's assistant included, on
    /// from that assistant to its human, for [`Escalator::took_climb`] to send on.
    pub fn passes_on(&self, envelope: &Envelope) -> bool {
        let Some(carried) = envelope.escalation.as_deref() else { return false };
        self.humans.is_human(&carried.leader) && passes_on(&self.ant, envelope, carried)
    }

    /// `envelope` from the assistant leading the thread's escalation passes it on to its human, the leader of
    /// `carried`: the escalation goes to that human, unless it is no longer the assistant's to pass on.
    async fn passed_on(&self, envelope: &Envelope, carried: &Escalation) -> Result<()> {
        let thread = &envelope.thread_id;
        let _busy = self.busy.lock().await;
        let pending = self.ledger.pending(thread).await?.filter(|p| {
            p.escalation.assistant_of.as_ref() == Some(&carried.leader)
                && p.escalation.is_leader(&envelope.from)
                && !p.at_owner()
        });
        let Some(pending) = pending else {
            tracing::info!(%thread, from = %envelope.from, "ignoring a pass-on of an escalation no longer the assistant's");
            return Ok(());
        };
        let (assistant, human) = (&envelope.from, &carried.leader);
        let what = what_passes(&pending);
        let text = format!(
            "[ants] {assistant}, the assistant of {human}, passes {what} of {} on thread {thread} on to {human}: {}\n\n{}",
            self.ant, envelope.text, pending.summary
        );
        let stuck =
            self.passing_on(&pending, text, format!("passed-{}-{thread}-{}", self.ant, pending.escalation.level));
        let (escalated, _) = self.climb(pending.escalation.clone(), &pending.summary, &stuck, true).await?;
        tracing::info!(%thread, %assistant, %escalated, "the assistant passed the escalation on");
        Ok(())
    }

    /// What the thread's escalation `pending`, led by an assistant, sends its human with `text` under message id `id`.
    fn passing_on(&self, pending: &Pending, text: String, id: String) -> Stuck {
        let escalation = &pending.escalation;
        let human =
            escalation.assistant_of.clone().unwrap_or_else(|| self.humans.owner_or_default(pending.owner.as_ref()));
        let mut stuck = self.following(escalation.thread_id.clone(), pending, human, text, id);
        stuck.notice.question = pending.question.as_deref().cloned();
        stuck
    }

    /// What sends the escalation `pending` of `thread` on with `text` to `human`, under message id `id`: a message
    /// from the ant on the thread, as the thread's owner and creator have it, carrying no question.
    fn following(&self, thread: ThreadId, pending: &Pending, human: UserId, text: String, id: String) -> Stuck {
        let escalation = &pending.escalation;
        let notice = Envelope::on_thread(thread, self.ant.clone(), human, text)
            .with_owner(pending.owner.clone())
            .with_creator(pending.creator.clone())
            .with_origin_thread(pending.origin_thread.clone());
        Stuck {
            reason: escalation.reason,
            request_id: escalation.request_id,
            notice,
            id: match &pending.stall_report {
                Some(report) => format!("{}-{id}", report.id),
                None => id,
            },
            stall_report: pending.report_for_climb(),
            carried: None,
            channel: pending.channel.clone(),
            daily: false,
            replaces_report: None,
            answer: false,
        }
    }

    /// Ask `notice`, an ask_human question to a human, of that human's assistant first, when one stands for it and can
    /// act, and the thread has no escalation going but a question settled: the question is the thread's escalation
    /// then, going on to the human without the assistant's answer within `escalate_after`. Returns the assistant;
    /// None leaves the question for the caller to send to the human.
    pub async fn ask_first(&self, notice: &Envelope) -> Result<Option<UserId>> {
        let Some(assistants) = &self.assistants else { return Ok(None) };
        let (thread, human) = (&notice.thread_id, &notice.to);
        let _busy = self.busy.lock().await;
        if self.ledger.pending(thread).await?.is_some_and(|p| !settled_question(&p)) {
            return Ok(None);
        }
        let Some(assistant) = assistants.of(human, &self.ant).await else { return Ok(None) };
        let escalation = Escalation::new(self.ant.clone(), thread.clone(), EscalationReason::Question)
            .to_assistant(assistant.clone(), human.clone());
        let deadline = self.deadline();
        let pending = Pending::of(escalation.clone(), vec![assistant.clone()], deadline, notice, summary(&notice.text));
        self.ledger.set_pending(thread, Some(pending)).await?;
        if deadline.is_some() {
            self.deadline_set.notify_one();
        }
        let text = chain_text(&escalation, std::slice::from_ref(&assistant), &notice.text);
        let mut asked = Envelope { to: assistant.clone(), text, question: None, ..notice.clone() };
        asked.escalation = Some(Box::new(escalation));
        (self.send)(asked, format!("question-{}", notice.id)).await?;
        tracing::info!(%thread, %human, %assistant, "asked the human's assistant first");
        Ok(Some(assistant))
    }

    /// Whether the assistant leading `escalation`, if one does, still stands for its human and can act.
    async fn assistant_leads(&self, escalation: &Escalation) -> bool {
        let (Some(human), Some(assistants)) = (&escalation.assistant_of, &self.assistants) else { return true };
        assistants.of(human, &self.ant).await.as_ref() == Some(&escalation.leader)
    }

    /// The assistant of the human `stuck` would reach that gets `from`'s escalation first, if any: not a tool
    /// request's, which [`crate::approvals`] sends, nor one the assistant had already.
    async fn assistant_first(&self, from: &Escalation, stuck: &Stuck) -> Option<(UserId, UserId)> {
        let assistants = self.assistants.as_ref()?;
        if from.reason == EscalationReason::Approval || from.assistant_of.is_some() {
            return None;
        }
        let human = &stuck.notice.to;
        let assistant = assistants.of(human, &self.ant).await?;
        (!from.is_visited(&assistant)).then(|| (assistant, human.clone()))
    }

    /// Send the escalation `from` one level up, keeping `summary` for the escalations that follow it up. `had_pending`
    /// says whether the thread had an escalation already. A member climbing another ant's escalation sets no
    /// deadline: the stuck ant's daemon keeps it ([`Escalator::took_climb`]).
    async fn climb(
        &self,
        from: Escalation,
        summary: &str,
        stuck: &Stuck,
        had_pending: bool,
    ) -> Result<(Escalated, Option<String>)> {
        let thread = &stuck.notice.thread_id;
        let chain = self.chain_of(&from.leader).await;
        let summary = text::summary(summary);
        let mut hop = from.up(&chain, self.chain.max_hops);
        if matches!(hop, Hop::Owner(_))
            && let Some((assistant, human)) = self.assistant_first(&from, stuck).await
        {
            hop = Hop::Chain { escalation: Box::new(from.to_assistant(assistant.clone(), human)), to: vec![assistant] };
        }
        match hop {
            Hop::Chain { escalation, to } => {
                let ours = escalation.stuck == self.ant;
                let deadline = self.deadline().filter(|_| ours);
                // Before the escalation is stored: a retry stores the post again under the same id. An assistant
                // settles alone, with no group to coordinate in the notes.
                if let Some(notes) = self.notes.as_ref().filter(|_| escalation.assistant_of.is_none()) {
                    let post = NotesPost::new(thread.clone(), self.ant.clone(), notes_text(&escalation, &to));
                    notes(post, format!("{}/notes", stuck.id)).await?;
                }
                let pending = stuck.pending((*escalation).clone(), to.clone(), deadline, summary);
                self.ledger.set_pending(thread, Some(pending)).await?;
                if deadline.is_some() {
                    self.deadline_set.notify_one();
                }
                self.to_chain(&escalation, &to, &stuck.notice.text, stuck).await?;
                Ok((chain_of(&escalation, to), None))
            }
            Hop::Owner(because) => {
                let from = match because {
                    OwnerBecause::PassedOn => from.passed_on().unwrap_or(from),
                    _ => from,
                };
                if from.level > 0 || had_pending || waits_for_turns(stuck.reason) {
                    let pending = stuck.pending(from.clone(), Vec::new(), None, summary);
                    self.ledger.set_pending(thread, Some(pending)).await?;
                }
                self.to_owner(&from, Some(because), stuck).await
            }
        }
    }

    /// Send `escalation` to every ant of `to`, with `summary`. Another ant's escalation goes to it as well, first,
    /// so its daemon follows the level ([`Escalator::took_climb`]).
    async fn to_chain(&self, escalation: &Escalation, to: &[UserId], summary: &str, stuck: &Stuck) -> Result<()> {
        let allow = match &stuck.notice.allow {
            Some(allow) => Some(allow.clone()),
            None => self.ledger.narrowed(&escalation.thread_id, None).await?,
        };
        let to_member = |member: &UserId, text: String| {
            Envelope::on_thread(escalation.thread_id.clone(), self.ant.clone(), member.clone(), text)
                .with_owner(stuck.notice.owner.clone())
                .with_creator(stuck.notice.creator.clone())
                .with_origin_thread(stuck.notice.origin_thread.clone())
                .with_escalation(Some(escalation.clone()))
                .with_allow(allow.clone())
                .as_escalation()
        };
        if escalation.stuck != self.ant {
            let (thread, leader) = (&escalation.thread_id, &escalation.leader);
            let text = format!(
                "[ants] {} escalated thread {thread} to level {}: sent to {}; {leader} leads.",
                self.ant,
                escalation.level,
                join(to)
            );
            (self.send)(to_member(&escalation.stuck, text), format!("{}-{}", stuck.id, escalation.stuck)).await?;
        }
        let text = chain_text(escalation, to, summary);
        for target in to {
            let mut envelope = to_member(target, text.clone());
            envelope.in_reply_to = stuck.notice.in_reply_to;
            (self.send)(envelope, format!("{}-{target}", stuck.id)).await?;
        }
        Ok(())
    }

    /// Send the notice of `stuck` to the thread's owner, else the default human, with `escalation`, and `because` it
    /// did not go up a chain, which it returns. The human gets a reminder after [`Chain::remind`] without a human's
    /// message on the thread; with no reminder, the ledger keeps whom it reached alone, for
    /// [`Escalator::tell_answered`]. A tool request's escalation keeps neither: [`crate::approvals`] tells of its
    /// decision.
    async fn to_owner(
        &self,
        escalation: &Escalation,
        because: Option<OwnerBecause>,
        stuck: &Stuck,
    ) -> Result<(Escalated, Option<String>)> {
        let mut notice = stuck.notice.clone();
        if let Some(why) = because.as_ref().and_then(|because| owner_text(escalation, because)) {
            notice.text = format!("{}\n\n{why}", notice.text);
        }
        let escalation = &Escalation { stand_in: self.chain.stand_in.clone(), ..escalation.clone() };
        let human = notice.to.clone();
        let why = because.map(|because| why_text(escalation, &because));
        if stuck.reason == EscalationReason::Question && notice.question.is_some() {
            // Asked of the human as the question it is, which the human answers as any ask_human question.
            (self.send)(Envelope { escalation: None, ..notice }, stuck.id.clone()).await?;
            return Ok((Escalated::Owner(human), why));
        }
        let notice = notice.with_escalation(Some(escalation.clone()));
        let remind = self.chain.remind.filter(|_| escalation.reason != EscalationReason::Approval);
        if let Some(remind) = remind {
            let now = now_ms();
            let held = stuck.daily
                && self
                    .ledger
                    .reminder(&notice.thread_id)
                    .await?
                    .is_some_and(|old| old.to == human && old.escalation == *escalation && old.at > now);
            if !held {
                let reminder = Reminder {
                    escalation: escalation.clone(),
                    to: human.clone(),
                    owner: notice.owner.clone(),
                    creator: notice.creator.clone(),
                    origin_thread: notice.origin_thread.clone(),
                    summary: summary(&notice.text),
                    since: now,
                    at: now + millis(remind),
                    sent: 0,
                    seqs: Vec::new(),
                };
                self.ledger.arm_reminder(&notice.thread_id, reminder).await?;
            }
            self.deadline_set.notify_one();
        } else if escalation.reason != EscalationReason::Approval {
            self.ledger.reached_human(&notice.thread_id, human.clone()).await?;
        }
        let thread = notice.thread_id.clone();
        if let Some(seq) = (self.send)(notice, stuck.id.clone()).await?.filter(|_| remind.is_some()) {
            self.ledger.reached_at(&thread, seq).await?;
        }
        Ok((Escalated::Owner(human), why))
    }

    /// The chain of `leader`: its escalate_to ([`Escalator::escalate_to_of`]) through the forest of teams
    /// ([`forest::chain`]).
    async fn chain_of(&self, leader: &UserId) -> Vec<UserId> {
        let escalate_to = self.escalate_to_of(leader).await;
        let teams = match &self.teams {
            Some(teams) => teams().await,
            None => None,
        };
        forest::chain(leader, &escalate_to, teams.as_ref())
    }

    /// The escalate_to of `leader`: the ant's own, else what the colony lists, else the chain kept for it once its
    /// colony entry expired, else none.
    async fn escalate_to_of(&self, leader: &UserId) -> Vec<UserId> {
        if *leader == self.ant {
            return self.chain.escalate_to.clone();
        }
        match (self.colony)().await {
            Ok(entries) => {
                if let Some(entry) = entries.into_iter().find(|e| e.ant == *leader) {
                    return entry.escalate_to;
                }
            }
            Err(e) => tracing::warn!(%leader, error = format!("{e:#}"), "reading the colony"),
        }
        let Some(chains) = &self.chains else { return Vec::new() };
        match chains(leader.clone()).await {
            Ok(chain) => chain.unwrap_or_default(),
            Err(e) => {
                tracing::warn!(%leader, error = format!("{e:#}"), "reading the chains; the escalation goes to the owner");
                Vec::new()
            }
        }
    }
}

#[cfg(test)]
mod tests;
