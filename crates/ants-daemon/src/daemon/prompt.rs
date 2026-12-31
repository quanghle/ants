//! Prompting the harness with a message: running the prompt ([`text`]) with its status, spend ([`measured`]) and
//! cancels, and the notices its reply carries, escalating what the ant cannot settle.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::time::Duration;

use agent_client_protocol::v1::schema::StopReason;
use ants_proto::{
    Envelope, Error as ProtoError, EscalationReason, Hold, Humans, NoReplyWhy, NoticeKind, PromptEnd, Stage, State,
    StatusUpdate, SummaryRequest, ThreadId, UserId,
};
use anyhow::Result;
use async_nats::jetstream;

use crate::bus;
use crate::channel::{Context, Earlier};
use crate::delivery::attempts::{Given, GivenFiles, Marker, Reply};
use crate::escalation::{STALLED_ID, Stuck};
use crate::files::Attached;
use crate::harness::native::AntsUnreachable;
use crate::harness::{Prompt, SignedOut, Spend, Steering};
use crate::limits::breaker::StartFailed;
use crate::limits::caps::{AskedStep, Limit};
use crate::limits::fallback::OnFallback;
use crate::limits::files;
use crate::limits::overflow::ContextOverflow;
use crate::limits::ratelimit::Limited;
use crate::monitoring::metrics::PromptOutcome;
use crate::monitoring::status::{self, Status};
use crate::sync::MutexExt as _;
use crate::tasks::attempts::Event;
use crate::tasks::gate::UnsupportedGate;
use crate::worktrees::{Branch, WorktreeFailed};

use super::control::{Cancel, Cancellable, Why};
use super::delivery::{fit_to, reply_room};
use super::steering::{Join, next_join, steer};
use super::{Handling, Inbox, Incoming, Steered};

mod measured;
mod mentions;
mod stall;
pub(super) mod text;

use measured::{Measured, stored_every};
use stall::{Stall, Stalled};

fn task_wake(envelope: &Envelope) -> Option<&str> {
    envelope
        .wake_id()
        .filter(|_| envelope.wake_provider() == Some(crate::provider::ANTS))
        .filter(|id| crate::tasks::dispatch::wake_attempt(id).is_some())
}

/// How many steers wait at most for the harness to take them into the running prompt.
const STEERS: usize = 8;

/// The daemon's ends of what a prompt is run with: what it streams back, and what stops and steers it.
struct Taps {
    spend: tokio::sync::mpsc::UnboundedReceiver<Spend>,
    /// Stops the prompt, once, with why.
    stop: Option<tokio::sync::oneshot::Sender<String>>,
    steer_stop: Option<tokio::sync::oneshot::Sender<String>>,
    updates: tokio::sync::mpsc::Receiver<StatusUpdate>,
    /// Fires as the prompt starts in a session whose harness takes steers.
    ready: futures::future::Fuse<tokio::sync::oneshot::Receiver<()>>,
    steer: tokio::sync::mpsc::Sender<crate::harness::Steer>,
}

/// What a prompt streamed, taken in as it comes: its status, told on the thread, its tool calls, kept for the
/// timeline, and its plan, which the briefs of the ant's other threads show.
struct Streamed<'a> {
    status: Status<'a>,
    calls: crate::monitoring::timeline::Collector<'a>,
    /// Holds the prompt in flight for the ant's sense, when sense is its provider.
    in_flight: Option<crate::sense::Prompting>,
    /// Whether a tool call started, so tools may have run; streamed text, such as a harness's error, runs nothing.
    worked: bool,
}

impl Streamed<'_> {
    fn take(&mut self, update: StatusUpdate) {
        self.worked |= matches!(update, StatusUpdate::Tool { .. });
        let planned = matches!(update, StatusUpdate::Plan { .. });
        self.calls.push(&update, chrono::Utc::now());
        if planned && let (Some(in_flight), Some(plan)) = (&self.in_flight, self.calls.plan()) {
            in_flight.planned(plan);
        }
        self.status.push(update);
    }
    fn drain(&mut self, updates: &mut tokio::sync::mpsc::Receiver<StatusUpdate>, stall: &mut Stall) -> bool {
        let mut went_on = false;
        while let Ok(update) = updates.try_recv() {
            went_on |= stall.saw(&update);
            self.take(update);
        }
        went_on
    }
}

/// What came of running a prompt.
pub(super) struct Ran {
    pub(super) reply: Result<crate::harness::Reply>,
    /// The human's cancel of the prompt, if one came.
    pub(super) cancelled_by: Option<Cancel>,
    /// Whether the cancel cut the prompt short.
    pub(super) cut_by_cancel: bool,
    /// Whether a tool call started, so tools may have run.
    pub(super) worked: bool,
    /// The report to replace when the cancellation limit is escalated.
    pub(super) terminal_report: Option<String>,
    /// The cap the prompt's spend reached.
    pub(super) reached: Option<Limit>,
    /// The spend still to record.
    pub(super) spend: tokio::sync::mpsc::UnboundedReceiver<Spend>,
    /// The fallback the prompt ran on, `None` for the ant's own harness.
    pub(super) fallback: Option<usize>,
    pub(super) measured: Measured,
    /// The messages that joined the prompt, in order: the last one gets its answer.
    pub(super) joined: Vec<Join>,
    /// The turn as the message the prompt started with began it, once a joining message takes the answer.
    pub(super) began: Option<Began>,
}

/// When a turn began, and the daemon's own wake that prompted it, if one did.
pub(super) struct Began {
    pub(super) started: std::time::SystemTime,
    pub(super) wake: Option<String>,
}

impl Began {
    pub(super) fn of(envelope: &ants_proto::Envelope, started: std::time::SystemTime) -> Self {
        let wake = envelope.wake_id().filter(|_| envelope.wake_provider() == Some(crate::provider::ANTS));
        Self { started, wake: wake.map(str::to_owned) }
    }
}

/// A task wake held for a daily cap: it spends no turn and waits in hand for the cap to renew.
#[derive(Debug)]
pub(super) struct CappedWake {
    pub(super) id: String,
    pub(super) cap: Limit,
}

impl std::fmt::Display for CappedWake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a task wake waits for the daily spend cap")
    }
}

impl std::error::Error for CappedWake {}

/// The senders of the narrowed messages warned of, so a harness running its tools unasked is warned of once per webhook
/// or schedule, or ant passing a narrowing on, rather than on each prompt.
#[derive(Default)]
pub(super) struct Unnarrowed(pub(super) std::sync::Mutex<HashSet<UserId>>);

impl Unnarrowed {
    /// The most senders kept; past it, the set starts over.
    pub(super) const MAX: usize = 1024;

    /// Whether `sender` was not warned of yet, noting it so.
    pub(super) fn first(&self, sender: &UserId) -> bool {
        let mut warned = self.0.locked();
        if warned.contains(sender) {
            return false;
        }
        if warned.len() >= Self::MAX {
            warned.clear();
        }
        warned.insert(sender.clone())
    }
}

/// The turn of `incoming`, the message its thread handles now, on the ant's MCP server ([`crate::mcp::Mcp::begin`]).
async fn begin_turn(
    mcp: &crate::mcp::Mcp,
    incoming: &Incoming,
    msg: &jetstream::Message,
    seq: u64,
) -> Result<crate::mcp::Turn> {
    let carried = incoming.attached().into_iter().map(|(handle, _)| handle).collect();
    let post = incoming.post.as_ref().map(|posted| (posted.post.clone(), seq));
    Ok(mcp.begin_checked(&incoming.envelope).await?.carrying(carried, crate::files::stored(msg)).answering(post))
}

impl Inbox<'_> {
    /// Hold an ants task wake for a daily cap, telling its lead once per wake and UTC day and retrying a failed send.
    pub(super) async fn hold_daily_wake(&self, handling: Handling<'_>, id: &str, cap: &Limit) {
        let Handling { incoming, seq, .. } = handling;
        let thread = &incoming.envelope.thread_id;
        self.workload.set_spend_cap(true);
        if let Some(progress) = self.wake_progress {
            progress
                .note(
                    id,
                    crate::tasks::wake_progress::Stage::Capacity(Some(ants_proto::WakeCapacityHold::SpendCap)),
                    chrono::Utc::now(),
                )
                .await;
        }
        self.marks.attempts.release(&incoming.envelope).await;
        let escalated = async {
            if !self.ledger.cap_wake_escalated(thread, id).await? {
                self.escalate_cap(incoming, cap, seq).await?;
                self.ledger.note_cap_wake_escalated(thread, id).await?;
            } else {
                tracing::debug!(%thread, wake = id, "the held task wake already escalated its daily spend cap");
            }
            Ok::<(), anyhow::Error>(())
        };
        if let Err(e) = escalated.await {
            tracing::warn!(%thread, wake = id, error = format!("{e:#}"), "the held task wake's daily spend cap escalation failed; retrying");
        }
    }

    /// Settle where the thread of `incoming` came from, stored before its session can call the provider's tools,
    /// whether it starts a prompt or joins one ([`crate::mcp::Mcp::settle_origin`]).
    async fn settle_origin(&self, incoming: &Incoming) -> Result<()> {
        match self.mcp {
            Some(mcp) => mcp.settle_origin(&incoming.envelope, incoming.channel()).await,
            None => Ok(()),
        }
    }

    /// The `[ants]` lines for the thread's branch holding new commits, and for publishing it.
    async fn branch_notices(
        &self,
        envelope: &Envelope,
        msg: &jetstream::Message,
        cancelled: bool,
    ) -> [Option<String>; 2] {
        let thread = &envelope.thread_id;
        let mut publishing = self.publisher.zip(self.pool.worktrees());
        if publishing.is_some()
            && let Some(attempt) = self.mcp.and_then(|mcp| mcp.task_attempt(thread))
            && attempt.refusal(false).await.is_some()
        {
            publishing = None;
        }
        if let Some((publisher, worktrees)) = publishing {
            publisher.note_opening(worktrees, thread, &envelope.text).await;
        }
        let branch = self.pool.branch_ahead(thread).await;
        let branch_notice = branch.as_ref().map(Branch::holds_line);
        // What a human cancelled is not published.
        let publish_notice = match (publishing, &branch) {
            (Some((publisher, worktrees)), Some(branch)) if !cancelled => {
                let policy = self.pool.launch().policy();
                let published = self.acking(msg, Box::pin(publisher.publish(worktrees, branch, policy))).await;
                published.map(|(notice, url)| {
                    if let Some(url) = url {
                        self.attempts.send(Event::Published { thread: thread.clone(), url });
                    }
                    notice
                })
            }
            _ => None,
        };
        [branch_notice, publish_notice]
    }

    /// Add the prompt just completed to the ant's identity record, telling the ant's sense of the record when the ant
    /// reached its next stage; a failure only warns.
    async fn count_prompt(&self) {
        let Some(identity) = self.provider.identity else { return };
        let record = match identity.count_prompt().await {
            Ok(Some(record)) => record,
            Ok(None) => return,
            Err(e) => {
                tracing::warn!(error = format!("{e:#}"), "counting the prompt in the ant's identity");
                return;
            }
        };
        if let Some(sense) = self.provider.sense
            && Stage::of(record.prompts.saturating_sub(1)) != record.stage()
            && let Err(e) = sense.grown(self.ant, &record).await
        {
            tracing::warn!(error = format!("{e:#}"), "noting the ant's growth in its sense data");
        }
    }

    /// Tell the task attempts of the thread that the message, published when its stream says, was prompted, by its
    /// sender or by an honoured assistant for a human (admission cleared a forged claim).
    fn note_prompted(&self, envelope: &Envelope, msg: &jetstream::Message) {
        match msg.info() {
            Ok(info) => {
                let (from, on_behalf_of) = (&envelope.from, envelope.on_behalf_of.as_ref());
                self.attempts.send(Event::prompted(&envelope.thread_id, from, on_behalf_of, info.published.into()));
            }
            Err(error) => tracing::warn!(
                thread = %envelope.thread_id,
                %error,
                "no stream time for the prompted message: a person wait it would answer stays armed"
            ),
        }
    }

    /// Answer the message at stream sequence `seq`, given what an earlier attempt at it left. Every attempt after one
    /// that started, whether it failed or was cut off, is told that tools may already have run; one whose reply was
    /// recorded is not prompted again. Another ant's reply to the ant's own message, and a turn ended by `complete`,
    /// are answered with no reply ([`Inbox::end_unanswered`]); the former is prompted even with no turns left.
    pub(super) async fn answer(
        &self,
        h @ Handling { incoming, msg, seq }: Handling<'_>,
        marker: Option<Marker>,
    ) -> Result<()> {
        let envelope = &incoming.envelope;
        let thread = &envelope.thread_id;
        let cut_off = match marker {
            Some(Marker::Replied(reply)) => {
                tracing::info!(%thread, "sending the reply an earlier attempt recorded");
                return self.deliver(h, &reply).await;
            }
            Some(Marker::Started) => true,
            None => false,
        };
        // A post's thread has the turns its posts since left, which other members' replies may have spent.
        let humans = self.humans.humans();
        let read = match &incoming.post {
            Some(posted) => Some(self.read_thread(&posted.post, seq, &humans).await?),
            None => None,
        };
        // The harness answered an earlier attempt, whose reply a later step failed to make or record.
        if let Some(given) = self.marks.answered.given(envelope).await {
            tracing::info!(%thread, "sending the answer the harness gave an earlier attempt");
            return crate::sync::boxed(|| self.send_given(h, read, given, true)).await;
        }
        // Answered with no reply, so it spends no turn.
        let own = self.replies_to_own(incoming, read.as_ref());
        let spent = self.turns_spent(incoming, read.as_ref(), &humans);
        if crate::sync::boxed(|| self.out_of_turns(h, spent && !own)).await? {
            return Ok(());
        }
        self.settle_origin(incoming).await?;
        let joining = incoming.steered == Steered::Joining;
        let _turn = match self.mcp.filter(|_| !joining) {
            Some(mcp) => Some(begin_turn(mcp, incoming, msg, seq).await?),
            None => None,
        };
        if !cut_off {
            // Durable before the harness can run anything.
            self.marks.attempts.start(seq, envelope).await?;
        }
        if let Some(why) = self.unheld_review(incoming) {
            return crate::sync::boxed(|| self.decline_review(h, read, &why)).await;
        }

        tracing::info!(%thread, from = %envelope.from, cut_off, own, "prompting");
        self.note_prompted(envelope, msg);
        if !joining {
            status::publish(
                self.client,
                self.ant,
                thread,
                StatusUpdate::HarnessWait { message: envelope.id, hold: None },
            );
        }

        // A message joining a running prompt takes over the turn of the message it started with.
        let started = std::time::SystemTime::now();
        let harness_notice = self.holds.own_turns.contains(envelope, self.ant);
        self.warn_unnarrowed(incoming);
        let _narrowed = self.narrow_turn(envelope, joining);
        let _asking = self.approvals.filter(|_| !joining).map(|approvals| approvals.begin(envelope));
        let text =
            crate::sync::boxed(|| self.prompt_for(incoming, read.as_ref(), &humans, cut_off, own.then_some(spent)))
                .await;
        let (text, _checkouts) = crate::sync::boxed(|| self.review_checkouts(incoming, msg, joining, text)).await;
        // The answer of a prompt a message joined is sent while the turn of the one it started with lasts.
        let mut _answering = None;
        let run = if joining {
            let Some((ran, answering)) = self.joined(h, own, cut_off, text).await? else {
                return Ok(());
            };
            _answering = Some(answering);
            (ran, None)
        } else {
            let flush =
                tokio::time::interval_at(tokio::time::Instant::now() + status::FLUSH_EVERY, status::FLUSH_EVERY);
            let ran = crate::sync::boxed(|| self.run_prompt(h, text, flush)).await;
            let (ran, notice) = crate::sync::boxed(|| self.one_recipient(h, own, ran)).await;
            if !ran.joined.is_empty() {
                return crate::sync::boxed(|| self.hand_on(h, own, ran, cut_off, started)).await;
            }
            (ran, notice)
        };
        crate::sync::boxed(|| self.answer_ran(h, read, run, (started, harness_notice), cut_off, own)).await
    }

    /// Finish the turn with the result of its prompt, while the caller still holds the turn's guards.
    async fn answer_ran(
        &self,
        h @ Handling { incoming, msg, .. }: Handling<'_>,
        read: Option<Context>,
        (ran, mentions_notice): (Ran, Option<String>),
        (started, harness_notice): (std::time::SystemTime, bool),
        cut_off: bool,
        own: bool,
    ) -> Result<()> {
        let envelope = &incoming.envelope;
        let thread = &envelope.thread_id;
        let Ran {
            reply,
            cancelled_by,
            cut_by_cancel,
            worked,
            terminal_report,
            mut reached,
            spend,
            fallback,
            mut measured,
            began,
            ..
        } = ran;
        // While the turn lasts: it ends with `_turn`.
        let completed = self.completed(incoming);
        let asked = self.asked(incoming).await;
        let reply = match reply {
            // What a human cancelled is answered as it stands, never tried again.
            Err(e) if cancelled_by.is_some() => {
                tracing::warn!(%thread, error = format!("{e:#}"), "cancelled prompt failed");
                crate::harness::Reply::default()
            }
            Err(e) => return crate::sync::boxed(|| self.failed_answer(h, read, e, cut_off, worked, &measured)).await,
            Ok(reply) => reply,
        };
        self.count_prompt().await;
        let fallback_notice = self.served_by(fallback);
        crate::sync::boxed(|| self.record_ended(envelope, spend, &mut reached, &mut measured)).await;

        // A human's cancel is no limit: the reply tells of it, and nothing is escalated for it.
        let cut = reply.cut.is_some() && !cut_by_cancel;
        let mut limit = limit_of(reply.cut.filter(|_| !cut_by_cancel), reached);
        if let Some(limit) = &mut limit {
            limit.terminal_report = terminal_report;
        }
        let unanswered =
            unanswered(completed, asked, own, self.unowned_wake(incoming), self.external_navigation(incoming));
        self.note_end(thread, &measured, end_of(cancelled_by.as_ref(), &limit, &unanswered), reply.rebuilt).await;
        let end = turn_end(cancelled_by.as_ref(), limit.as_ref(), harness_notice);
        let (background, harness) = (reply.background.clone(), reply.harness);
        // A joining message that took the answer ends the turn of the message the prompt started with.
        let Began { started, wake } = began.unwrap_or_else(|| Began::of(envelope, started));
        self.attempts.send(Event::TurnEnded { thread: thread.clone(), started, wake, end, background, harness });
        let limit_notice =
            limit.as_ref().map(|l| format!("[ants] {l}{}", if cut { "; the prompt was cancelled." } else { "." }));
        let [branch_notice, publish_notice] =
            crate::sync::boxed(|| self.branch_notices(envelope, msg, cancelled_by.is_some())).await;
        let cancel_notice = cancelled_by.map(|cancel| cancel.notice(self.ant));
        let cut_short = match (&limit, &cancel_notice) {
            (Some(limit), _) if cut => Some(limit.why.clone()),
            (_, Some(cancelled)) if cut_by_cancel => {
                Some(cancelled.trim_start_matches("[ants] ").trim_end_matches('.').to_owned())
            }
            _ => None,
        };
        let notice = [fallback_notice, limit_notice, cancel_notice, branch_notice, publish_notice, mentions_notice];
        let notice = notice.into_iter().flatten().collect::<Vec<_>>().join("\n");
        let text = [reply.text, notice].into_iter().filter(|t| !t.is_empty()).collect::<Vec<_>>().join("\n\n");
        let given = Given { cut: cut_short, ..self.given(thread, &text, limit, unanswered, measured.tokens) };
        crate::sync::boxed(|| self.send_given(h, read, given, false)).await
    }

    fn given(
        &self,
        thread: &ThreadId,
        text: &str,
        limit: Option<Limit>,
        unanswered: Option<(NoReplyWhy, Option<String>)>,
        tokens: u64,
    ) -> Given {
        let text = fit_to(self.redactor.redact(text).into_owned(), reply_room(self.client));
        // Taken while the turn lasts, and kept with the answer, so a retry's reply carries them too.
        let title = self.mcp.and_then(|mcp| mcp.take_title(thread)).map(|t| self.redactor.redact(&t).into_owned());
        let files = self.mcp.and_then(|mcp| mcp.take_reply_files(thread));
        let files = files.map(|(dir, paths)| GivenFiles { dir, paths, stored: None });
        Given { text, limit, unanswered, cut: None, tokens, title, files }
    }

    async fn failed_answer(
        &self,
        h @ Handling { incoming, .. }: Handling<'_>,
        read: Option<Context>,
        error: anyhow::Error,
        cut_off: bool,
        worked: bool,
        measured: &Measured,
    ) -> Result<()> {
        let thread = &incoming.envelope.thread_id;
        if let (Some(unsupported), Some(mcp)) = (error.downcast_ref::<UnsupportedGate>(), self.mcp) {
            let reason = unsupported.to_string();
            mcp.stall_unsupported(thread, &reason).await.map_err(anyhow::Error::msg)?;
            self.note_failed(thread, measured, &error, false).await;
            let given = Given {
                text: format!("[ants] {reason}"),
                limit: None,
                unanswered: unanswered(
                    None,
                    None,
                    false,
                    self.unowned_wake(incoming),
                    self.external_navigation(incoming),
                ),
                cut: None,
                tokens: 0,
                title: None,
                files: None,
            };
            return crate::sync::boxed(|| self.send_given(h, read, given, false)).await;
        }
        self.note_failed(thread, measured, &error, worked).await;
        self.prompt_failed(h, error, cut_off, worked).await
    }

    /// Answer `incoming` with `given`, the answer its harness gave, `kept` on the machine by an earlier attempt or not:
    /// end the turn with no reply, or make the reply, escalate the limit the prompt reached, record the reply and
    /// deliver it. A step failing before the reply is recorded keeps the answer on the machine ([`Answered::keep_given`](
    /// crate::delivery::attempts::Answered::keep_given)), so the retry sends it rather than prompting again, with the
    /// files the turn attached as the failed reply stored them.
    pub(super) async fn send_given(
        &self,
        h @ Handling { incoming, seq, .. }: Handling<'_>,
        read: Option<Context>,
        mut given: Given,
        kept: bool,
    ) -> Result<()> {
        let envelope = &incoming.envelope;
        let files = given.files.clone();
        let reply = match crate::sync::boxed(|| self.reply_of(h, read, &mut given)).await {
            Ok(reply) => reply,
            Err(e) => {
                if (!kept || given.files != files)
                    && let Err(keep) = self.marks.answered.keep_given(envelope, &given).await
                {
                    tracing::warn!(thread = %envelope.thread_id, error = format!("{keep:#}"), "keeping the answer");
                }
                return Err(e);
            }
        };
        let Some(reply) = reply else {
            if kept {
                self.marks.answered.forget_given(envelope).await;
            }
            return Ok(());
        };
        // From here on a redelivery sends this reply rather than prompting again. Out of the hub's reach, as while a
        // leaf node's uplink is down, the reply still goes to the machine's outbox, and `answered` keeps it from being
        // prompted again.
        self.record_reply(seq, envelope, &reply).await;
        if kept {
            self.marks.answered.forget_given(envelope).await;
        }
        // The answer to a trail step a turn asked a human about ([`Inbox::asked_step`]) replies to the step instead.
        if let Reply::Message(message) = &reply
            && let Some(step) = message.in_reply_to.filter(|to| *to != envelope.id)
            && let Err(e) = self.ledger.step_answered(&envelope.thread_id, step).await
        {
            tracing::warn!(thread = %envelope.thread_id, error = format!("{e:#}"), "forgetting the step asked about");
        }
        self.deliver(h, &reply).await
    }

    /// The reply of `given`, the harness's answer to `incoming`, with the limit the prompt reached escalated; `None`
    /// when the turn ends with no reply, or the answer went up the chain or nowhere instead, and the message is done
    /// with. The files of `given` are left as the reply stored them.
    async fn reply_of(
        &self,
        h @ Handling { incoming, seq, .. }: Handling<'_>,
        read: Option<Context>,
        given: &mut Given,
    ) -> Result<Option<Reply>> {
        let envelope = &incoming.envelope;
        let Given { text, limit, unanswered, cut, tokens, title, files: _ } = given.clone();
        if let Some(unanswered) = unanswered {
            if unanswered.0 == NoReplyWhy::Asked {
                self.step_asked(incoming, unanswered.1.as_deref()).await?;
            }
            self.end_unanswered(h, unanswered, text, limit.as_ref()).await?;
            return Ok(None);
        }
        if let Some(why) = cut
            && envelope.trail_step.is_some()
            && incoming.post.is_none()
        {
            // An answer cut short answers no step, whatever it says: the step's call raises in the script at once, as
            // for a step turned away, rather than the script reading a verdict the prompt never finished.
            let (thread, conductor) = (&envelope.thread_id, &envelope.from);
            tracing::info!(%thread, %conductor, why, "a trail step's prompt was cut short");
            let text =
                format!("[ants] {why}; {} does not answer the step: its prompt was cut short.\n\n{text}", self.ant);
            let text = fit_to(text, reply_room(self.client));
            let notice = envelope.step_notice(self.ant.clone(), NoticeKind::Unanswered, text);
            self.close_terminal_report(&envelope.thread_id, limit.as_ref()).await;
            return Ok(Some(Reply::Message(Box::new(notice))));
        }
        let reply =
            crate::sync::boxed(|| self.reply_for(h, read, (text, title), &mut given.files, limit.as_ref())).await?;
        let Some(mut reply) = reply else {
            self.close_terminal_report(&envelope.thread_id, limit.as_ref()).await;
            return Ok(None);
        };
        if let Reply::Message(message) = &mut reply {
            message.summary = envelope.summary.clone().map(|s| SummaryRequest { tokens: Some(tokens), ..s });
        }
        // Before the reply is recorded, so a redelivery that only resends the reply still escalates; its message id
        // keeps a second escalation out of the stream.
        if let Some(limit) = limit.as_ref()
            && !self.humans.sender_role(envelope).is_human()
        {
            self.escalate_cut(incoming, limit, seq).await?;
        } else {
            self.close_terminal_report(&envelope.thread_id, limit.as_ref()).await;
        }
        Ok(Some(reply))
    }

    async fn close_terminal_report(&self, thread: &ThreadId, limit: Option<&Limit>) {
        if let Some(id) = limit.and_then(|limit| limit.terminal_report.as_ref()) {
            self.recovered(thread, Reported { id: id.clone(), human: None }, None).await;
        }
    }

    /// Record `reply` to `envelope`, the message at stream sequence `seq`, with its attempt marker, so a redelivery
    /// sends it rather than prompting again; refused, as while the hub's store is full, it is kept on the machine
    /// instead, for the retry to send.
    pub(super) async fn record_reply(&self, seq: u64, envelope: &Envelope, reply: &Reply) {
        let thread = &envelope.thread_id;
        if let Err(e) = self.marks.attempts.replied(seq, envelope, reply).await {
            tracing::warn!(%thread, error = format!("{e:#}"), "recording the reply");
            if let Err(e) = self.marks.answered.keep_unsent(envelope, reply).await {
                tracing::warn!(%thread, error = format!("{e:#}"), "keeping the reply");
            }
        }
    }

    /// Narrow the tool rules on the thread of `envelope` to those it carries while the returned guard is held, unless
    /// it joins a running prompt, whose rules hold. The turn of a run's rating invitation, which the inbox checked
    /// ([`Envelope::rating_of`]), rates the run whatever the thread's rules, and the turn of a message waking a run's
    /// navigator ([`Envelope::navigates`]) answers the run with navigate.
    fn narrow_turn(&self, envelope: &Envelope, joining: bool) -> Option<crate::permission::Narrowing> {
        let policy = self.pool.launch().policy();
        let narrowed = (!joining).then(|| policy.narrow(&envelope.thread_id, envelope.allow.as_deref()));
        if envelope.rating_of.is_some() {
            // The tool rule letting the invitation rate the run on a narrowed thread.
            policy.widen(&envelope.thread_id, &format!("other:{}", crate::mcp::RATE_TRAIL));
        }
        if envelope.navigates.is_some() {
            // The tool rule letting the navigator answer the run on a narrowed thread: its conductor checks the answer.
            policy.widen(&envelope.thread_id, &format!("other:{}", crate::mcp::NAVIGATE));
        }
        narrowed
    }

    /// Warn, once per sender, that the tool rules a message not joining a prompt narrows the thread to do not reach a
    /// harness running its tools unasked. A review's do ([`crate::harness::Launch::for_review`]).
    fn warn_unnarrowed(&self, incoming: &Incoming) {
        let (envelope, launch) = (&incoming.envelope, self.pool.launch());
        if incoming.steered != Steered::Joining
            && envelope.allow.as_deref().is_some_and(|allow| !crate::harness::allows_all(allow))
            && !ants_proto::is_review(envelope.allow.as_deref())
            && launch.bypasses_permissions()
            && self.running.unnarrowed.first(&envelope.from)
        {
            tracing::warn!(
                thread = %envelope.thread_id,
                from = %envelope.from,
                harness = launch.harness_name(),
                "the thread's tool rules are narrowed, but the harness runs its tools unasked: the narrowing does not \
                 apply to them (warned once per sender)"
            );
        }
    }

    /// Settle the message at stream sequence `seq` after its prompt failed with `e`, which is returned unless the
    /// failure was escalated. `worked` says whether tools may have run.
    pub(super) async fn prompt_failed(
        &self,
        Handling { incoming, msg, seq }: Handling<'_>,
        e: anyhow::Error,
        cut_off: bool,
        worked: bool,
    ) -> Result<()> {
        let envelope = &incoming.envelope;
        // The machine out of open files is no fault of the message: it waits as for a provider limit.
        let e = match files::held(self.pool.launch().harness_name(), &e).filter(|_| !e.is::<OnFallback>()) {
            Some(held) => anyhow::Error::new(held),
            None => e,
        };
        // Nothing ran: the harness turned the prompt away for want of signing in, so the attempt never started, and
        // the message can be withdrawn while it waits.
        if e.is::<SignedOut>() && !cut_off && !worked {
            self.marks.attempts.forget(seq).await;
            self.marks.attempts.release(envelope).await;
            return Err(e);
        }
        // Nothing ran: the harness did not start, or its thread's worktree could not be made. Its retry, or the message
        // held for the harness to start, carries no cut-off warning.
        if e.is::<StartFailed>() || e.is::<WorktreeFailed>() {
            if !cut_off {
                self.marks.attempts.forget(seq).await;
            }
            return Err(e);
        }
        // A provider limit spends no attempt. The marker stays when tools may have run, to warn the retry.
        if e.is::<Limited>() && !cut_off && !worked {
            self.marks.attempts.forget(seq).await;
            self.marks.attempts.release(envelope).await;
            return Err(e);
        }
        if e.is::<CappedWake>() {
            if !cut_off && !worked {
                self.marks.attempts.forget(seq).await;
                self.marks.attempts.release(envelope).await;
            }
            return Err(e);
        }
        // Held for a sign-in or a provider limit after tools may have run: withdrawable until its retry, as after a
        // failed attempt. A fallback turning it away hands it on at once instead.
        if e.is::<SignedOut>() || e.is::<Limited>() {
            if !e.is::<OnFallback>() {
                let held = if e.is::<SignedOut>() { Hold::SignIn } else { Hold::ProviderLimit };
                self.marks.attempts.retrying(envelope, Some(held)).await;
            }
            return Err(e);
        }
        // Not even a new session holds the prompt, or reaches the ants tools the ant answers with: no further attempt
        // can, so the owner decides.
        if e.is::<ContextOverflow>() || e.is::<AntsUnreachable>() {
            let reason =
                if e.is::<ContextOverflow>() { EscalationReason::ContextWindow } else { EscalationReason::Harness };
            self.attempts.send(Event::gone(envelope.thread_id.clone()));
            self.escalate(incoming, &e.to_string(), reason, seq, None).await?;
            self.abandon_blocker_batch(incoming).await?;
            bus::double_ack(self.client, msg).await?;
            self.marks.attempts.forget(seq).await;
            status::state(self.client, self.ant, &envelope.thread_id, State::Failed);
            return Ok(());
        }
        Err(e)
    }

    /// The thread of `post`, its later human posts with the ant's fresh budget ([`Inbox::fresh_budgets`]).
    async fn read_thread(&self, post: &ants_proto::ChannelPost, seq: u64, humans: &Humans) -> Result<Context> {
        let mut read = self.threads.context(post, seq, Earlier::Unseen, humans).await?;
        self.fresh_budgets(&mut read.later, humans);
        Ok(read)
    }

    /// Whether the thread of `incoming` has no turns left for its answer, given what was read of a post's thread.
    fn turns_spent(&self, incoming: &Incoming, read: Option<&Context>, humans: &Humans) -> bool {
        let envelope = &incoming.envelope;
        let spent = match (&incoming.post, read) {
            (Some(posted), Some(read)) => posted.post.reply(self.ant.clone(), "", &read.later, humans).err(),
            _ => envelope.reply(self.ant.clone(), "", self.humans.sender_role(envelope)).err(),
        };
        matches!(spent, Some(ProtoError::BudgetExhausted(_)))
    }

    /// Escalates the thread instead of prompting when it has no turns (`spent`) or allowance left; true if so. A trail
    /// step is not escalated but turned away, its conductor told ([`Inbox::step_unanswered`]).
    async fn out_of_turns(&self, h @ Handling { incoming, msg, seq }: Handling<'_>, spent: bool) -> Result<bool> {
        let envelope = &incoming.envelope;
        let thread = &envelope.thread_id;
        let step = envelope.trail_step.is_some() && incoming.post.is_none();
        if spent {
            if step {
                self.step_unanswered(h, "Turn budget spent: the step's thread has no turns left").await?;
                return Ok(true);
            }
            // Out of turns: escalate the thread instead of spending another prompt.
            self.escalate(incoming, "Turn budget spent", EscalationReason::TurnBudget, seq, None).await?;
            self.abandon_blocker_batch(incoming).await?;
            bus::double_ack(self.client, msg).await?;
            self.marks.attempts.forget(seq).await;
            return Ok(true);
        }
        match self.ledger.reached(thread).await {
            Ok(Some(cap)) if step => {
                self.step_unanswered(h, &cap.why).await?;
                Ok(true)
            }
            Ok(Some(cap)) => {
                let task_wake = task_wake(envelope);
                let cap = if !cap.daily && task_wake.is_some() {
                    match self.ledger.daily_reached().await {
                        Ok(Some(daily)) => daily,
                        Ok(None) => cap,
                        Err(e) => {
                            tracing::warn!(%thread, error = format!("{e:#}"), "reading the task wake's daily spend cap");
                            cap
                        }
                    }
                } else {
                    cap
                };
                if cap.daily
                    && let Some(id) = task_wake
                {
                    return Err(CappedWake { id: id.to_owned(), cap }.into());
                }
                // Out of allowance: the same, until a human or the escalation's leader answers, or a daily cap's day ends.
                self.escalate_cap(incoming, &cap, seq).await?;
                self.abandon_blocker_batch(incoming).await?;
                bus::double_ack(self.client, msg).await?;
                self.marks.attempts.forget(seq).await;
                Ok(true)
            }
            Ok(None) => {
                if let Some(progress) = self.wake_progress
                    && let Some(id) = progress.envelope_id(envelope)
                {
                    progress.note(id, crate::tasks::wake_progress::Stage::SpendClear, chrono::Utc::now()).await;
                }
                Ok(false)
            }
            Err(e) => {
                tracing::warn!(%thread, error = format!("{e:#}"), "reading what the thread spent");
                Ok(false)
            }
        }
    }

    /// Ack `incoming`, a trail step at stream sequence `seq`, unprompted, once its conductor is told that the ant does
    /// not answer it, for `why`, in an [`NoticeKind::Unanswered`] notice ([`Envelope::step_notice`]): the step's call
    /// raises in the script at once, which an escalation would leave waiting. The notice takes the step's reply id, so
    /// a redelivery tells once.
    async fn step_unanswered(&self, Handling { incoming, msg, seq }: Handling<'_>, why: &str) -> Result<()> {
        let envelope = &incoming.envelope;
        tracing::info!(thread = %envelope.thread_id, conductor = %envelope.from, why, "turning a trail step away");
        let text = format!("[ants] {why}; {} does not answer the step.", self.ant);
        let notice = envelope.step_notice(self.ant.clone(), NoticeKind::Unanswered, text);
        bus::store(self.js, notice.subject(), &notice, &super::delivery::reply_id(self.ant, envelope)).await?;
        bus::double_ack(self.client, msg).await?;
        self.marks.attempts.forget(seq).await;
        Ok(())
    }

    /// Whether the session called `complete` in the turn on `incoming`, and why: never for a message always answered,
    /// which the tool refuses, so one taken anyway is ignored; the stuck ant may complete its own escalation's answer.
    fn completed(&self, incoming: &Incoming) -> Option<crate::mcp::Completed> {
        let completed = self.mcp?.take_completed(&incoming.envelope.thread_id)?;
        if let Some(what) = self.always_answered(incoming, true) {
            let thread = &incoming.envelope.thread_id;
            tracing::warn!(%thread, what, "ignoring complete on a message always answered; replying");
            return None;
        }
        Some(completed)
    }

    /// Whom the session asked with ask_human in the turn on `incoming`, when that ends the turn with no reply: on a
    /// trail step, and on a later message of the step's thread while the step waits for the answer after the human's
    /// ([`Inbox::asked_step`]), which asked again.
    async fn asked(&self, incoming: &Incoming) -> Option<UserId> {
        let whom = self.mcp?.take_asked(&incoming.envelope.thread_id)?;
        if incoming.post.is_some() {
            return None;
        }
        if incoming.envelope.trail_step.is_some() {
            return Some(whom);
        }
        match self.asked_step(incoming).await {
            Ok(asked) => asked.map(|_| whom),
            Err(e) => {
                let thread = &incoming.envelope.thread_id;
                tracing::warn!(%thread, error = format!("{e:#}"), "reading the trail step a turn asked about");
                None
            }
        }
    }

    /// Tell the conductor of `incoming`, a trail step whose turn asked a human as `reason` says, that the step waits
    /// on the human, kept with the thread's spend so that the answer once the human answered goes to the conductor
    /// ([`Inbox::reply_for`]). A later message's turn asking again leaves the step waiting as it is.
    async fn step_asked(&self, incoming: &Incoming, reason: Option<&str>) -> Result<()> {
        let envelope = &incoming.envelope;
        if envelope.trail_step.is_none() {
            return Ok(());
        }
        let step = AskedStep { conductor: envelope.from.clone(), step: envelope.id, turn_budget: envelope.turn_budget };
        self.ledger.step_asked(&envelope.thread_id, step).await?;
        let asked = reason.unwrap_or("asked a human");
        let text = format!("[ants] {} {asked} and answers the step once answered.", self.ant);
        let notice = envelope.step_notice(self.ant.clone(), NoticeKind::Asked, text);
        bus::store(self.js, notice.subject(), &notice, &format!("asked-{}", envelope.id)).await?;
        Ok(())
    }

    /// The prompt `text` for the message handled, the daemon's ends of it, and its measures, which begin once its
    /// brief and channel note are read.
    async fn tapped(&self, Handling { incoming, msg, seq }: Handling<'_>, text: String) -> (Prompt, Taps, Measured) {
        let envelope = &incoming.envelope;
        let (spend_tx, spend) = tokio::sync::mpsc::unbounded_channel();
        let (stop_tx, stop) = tokio::sync::oneshot::channel();
        let (steer_stop_tx, steer_stop) = tokio::sync::oneshot::channel();
        let (progress_tx, updates) = tokio::sync::mpsc::channel(status::BUFFER);
        let history = self.history_of(incoming, seq);
        let (brief, channel) = tokio::join!(self.briefing(incoming), self.channel_note(incoming));
        let (ready_tx, ready) = tokio::sync::oneshot::channel();
        let (steer_tx, steers) = tokio::sync::mpsc::channel(STEERS);
        let (measured, began) = Measured::new(envelope.id);
        let prompt = Prompt {
            text,
            from: Some(envelope.from.to_string()),
            from_human: self.humans.sender_role(envelope).is_human(),
            limits: self.settings.limits,
            spend: Some(spend_tx),
            stop: Some(stop),
            steer_stop: Some(steer_stop),
            progress: Some(progress_tx),
            first_output: Some(measured.first_output.clone()),
            history: Some(history.history()),
            attachments: Attached::new(self.js.clone(), incoming.attached(), crate::files::stored(msg)),
            steering: Some(Steering { ready: ready_tx, steers }),
            brief,
            channel,
            team: self.teams.clone().map(|kv| crate::teams::Note { kv, ant: self.ant.clone() }),
            work: self.tasks.clone().map(|stores| {
                Box::new(crate::tasks::note::Work {
                    stores,
                    ant: self.ant.clone(),
                    thread: envelope.thread_id.clone(),
                    sense: self.provider.sense.is_some(),
                })
            }),
            began: Some(began),
            own_turn: self.holds.own_turns.take(envelope, self.ant),
        };
        let ready = futures::FutureExt::fuse(ready);
        (
            prompt,
            Taps { spend, stop: Some(stop_tx), steer_stop: Some(steer_stop_tx), updates, ready, steer: steer_tx },
            measured,
        )
    }

    fn start_stream<'a>(&'a self, envelope: &'a Envelope) -> (Streamed<'a>, tokio::time::Interval) {
        let thread = &envelope.thread_id;
        let in_flight = self
            .provider
            .sense
            .map(|sense| sense.prompting(self.ant, thread, &envelope.from, &self.redactor.redact(&envelope.text)));
        let streamed = Streamed {
            status: Status::new(self.client, self.ant, thread, self.redactor),
            calls: crate::monitoring::timeline::Collector::new(self.ant, thread, envelope.id, self.redactor),
            in_flight,
            worked: false,
        };
        let every = self.pacing.timeline_every;
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        (streamed, tick)
    }

    async fn finish_stream(&self, thread: &ThreadId, streamed: &mut Streamed<'_>) {
        if let (Some(lifecycle), Some(plan)) = (self.provider.lifecycle, streamed.calls.plan()) {
            lifecycle.thread_planned(thread, plan).await;
        }
        streamed.status.flush();
        while let Some(record) = streamed.calls.take() {
            crate::monitoring::timeline::store(self.js, record);
        }
    }

    /// Run the prompt `text` for `incoming`, streaming its status, recording its spend, renewing the message's ack wait
    /// and cancelling it on request or at a cap.
    #[expect(clippy::too_many_lines, reason = "keep the prompt select loop and the lifetime of its guards together")]
    async fn run_prompt(&self, handling: Handling<'_>, text: String, mut flush: tokio::time::Interval) -> Ran {
        let Handling { incoming, msg, seq } = handling;
        let envelope = &incoming.envelope;
        let thread = &envelope.thread_id;
        let (mut streamed, mut tick) = self.start_stream(envelope);
        let (prompt, taps, mut measured) = self.tapped(handling, text).await;
        let Taps { mut spend, stop: stop_tx, steer_stop, mut updates, mut ready, steer: steer_tx } = taps;
        let mut joins = None;
        let mut taking = futures::stream::FuturesUnordered::new();
        let mut joined = Vec::new();
        let interrupt_tools = self.mcp.and_then(|mcp| mcp.tool_interruption(thread));
        let (cancellable, mut cancel) =
            self.running.cancels.register(thread, Some(envelope.id), stop_tx, steer_stop, interrupt_tools);
        let mut reached = None;
        let prompting = self.metrics.prompting();
        let (mut stall, mut held) = self.watching_stall(thread).await;
        self.workload.held(thread, envelope.id, held.is_held());
        let mut reported = None;
        let attempt = self.mcp.and_then(|mcp| mcp.task_attempt(thread));
        let fallback = self.prompt_fallback(thread, attempt.as_deref());
        let (mut wake, waiting) =
            WakePrompt::new(self.wake_progress, self.workload, envelope, incoming.takeover.as_deref());
        let checkout_succeeded = || self.holds.worktree.checkout_succeeded(thread);
        let before_start = || {
            let id = task_wake(envelope);
            Box::pin(async move {
                if let Some(id) = id {
                    match self.ledger.daily_reached().await {
                        Ok(Some(cap)) => return Err(CappedWake { id: id.to_owned(), cap }.into()),
                        Ok(None) => {}
                        Err(e) => {
                            tracing::warn!(%thread, error = format!("{e:#}"), "reading the task wake's daily spend cap after waiting for a slot");
                            self.marks.attempts.forget(seq).await;
                            self.marks.attempts.release(envelope).await;
                            return Err(e.context("reading the task wake's daily spend cap after waiting for a slot"));
                        }
                    }
                }
                Ok(())
            }) as futures::future::BoxFuture<'_, Result<()>>
        };
        let admission = crate::pool::Admission {
            checkout_succeeded: Some(&checkout_succeeded),
            before_start: task_wake(envelope).map(|_| &before_start as _),
        };
        let run = self.pool.run_for(thread, prompt, fallback, attempt, waiting, Some(&admission));
        let prompt = self.telling_mcp_sign_ins(incoming, run);
        let mut prompt = Box::pin(prompt);
        let (mut stop_deadline, mut stall_cut) = (None, None);
        let mut progress = self.progress();
        let reply = loop {
            tokio::select! {
                r = &mut prompt => break r,
                event = wake.event(&mut measured) => wake.record(event, &mut measured, &mut stall, self.client, self.ant).await,
                Some(update) = updates.recv() => {
                    if stall::shows_progress(&update) {
                        self.workload.progressed(thread, envelope.id);
                    }
                    if stall.saw(&update) {
                        self.workload.set_silent(thread, envelope.id, None);
                        if let Some(report) = reported.take() {
                            self.recovered(thread, report, Some("made progress again")).await;
                        }
                    }
                    streamed.take(update);
                }
                _ = flush.tick() => streamed.status.flush_settled(),
                () = stored_every(&streamed.calls, &mut tick) => {
                    if let Some(record) = streamed.calls.take() {
                        crate::monitoring::timeline::store(self.js, record);
                    }
                }
                Ok(()) = &mut ready => joins = Some(self.running.steers.register(thread, incoming.task_channel.clone())),
                Some(join) = next_join(&mut joins) => taking.extend(steer(&steer_tx, join, envelope)),
                Some((took, join)) = futures::StreamExt::next(&mut taking) => self.took(took, join, &mut joined),
                () = super::sleep_until(stop_deadline) => {
                    tracing::warn!(%thread, "prompt ignored cancellation, aborting the harness");
                    self.pool.abort_prompt(thread);
                    break Err(anyhow::anyhow!("harness unresponsive during cancellation"));
                }
                Ok(()) = cancel.changed() => {
                    let state = cancel.borrow_and_update().clone();
                    stop_deadline = stop_deadline.or(state.stop_deadline);
                    if let Some(by) = &state.first {
                        if state.cut_by_cancel || matches!(by.why, Why::Steer | Why::Restart) {
                            self.workload.set_silent(thread, envelope.id, None);
                        }
                        tracing::info!(%thread, by = %by.by, why = ?by.why, "cancelling the prompt");
                    }
                }
                Some(spent) = spend.recv() => {
                    if let Some(cap) = self.record(envelope, &spent, &mut measured).await {
                        cancellable.stop(cap.why.clone());
                        reached = Some(cap);
                    }
                }
                _ = progress.tick() => bus::progress(msg).await,
                () = held.changed() => {
                    stall.hold(held.is_held());
                    self.workload.held(thread, envelope.id, held.is_held());
                },
                stalled = stall.next(), if reached.is_none() && stop_deadline.is_none() => match stalled {
                    Stalled::Report(after, n) => {
                        self.workload.set_silent(thread, envelope.id, Some(wall_time_of(stall.last_progress())));
                        reported = self.report_stall(incoming, seq, after, n).await;
                    },
                    Stalled::Cancel(after) => {
                        self.workload.set_silent(thread, envelope.id, None);
                        stall_cut = self.stop_stalled(thread, after, &cancellable, &mut stop_deadline);
                    }
                },
            }
            wake.observe_start(&measured, streamed.worked);
        };
        drop(prompt);
        let state = cancel.borrow_and_update().clone();
        let stall_cut = stall_cut.filter(|reason| !steered(&state) || ended_by_limit(&reply, reason));
        let cancelled_for_stall = stall_cut.is_some();
        let cut_by_cancel = state.cut_by_cancel && !cancelled_for_stall;
        let (reply, cancelled_by) = match stall_cut {
            Some(reason) => (Ok(crate::harness::Reply { cut: Some(reason), ..reply.unwrap_or_default() }), None),
            None => (reply, state.first),
        };
        let went_on = streamed.drain(&mut updates, &mut stall);
        if went_on {
            self.workload.progressed(thread, envelope.id);
        }
        self.workload.set_silent(thread, envelope.id, None);
        let terminal_report = match reported {
            Some(Reported { id, human: None }) if cancelled_for_stall && !went_on => Some(id),
            Some(report) => {
                self.report_ended(thread, report, &stall, &reply, went_on).await;
                None
            }
            None => None,
        };
        let cancelled = cancelled_by.as_ref().filter(|_| cut_by_cancel);
        let capped_wake = reply.as_ref().is_err_and(anyhow::Error::is::<CappedWake>);
        let outcome = attempt_outcome(cancelled, reached.is_some(), &reply);
        wake.finish(
            &mut measured,
            streamed.worked || matches!(outcome, PromptOutcome::Succeeded),
            self.client,
            self.ant,
        )
        .await;
        measured.end(&streamed.calls);
        if !capped_wake {
            self.metrics.prompt_ended(outcome, measured.took, measured.time_to_first_output());
        }
        self.finish_stream(thread, &mut streamed).await;
        drop(steer_tx);
        self.joins_ended(joins, taking, &mut joined).await;
        drop((cancellable, prompting, held));
        Ran {
            reply,
            cancelled_by,
            cut_by_cancel,
            terminal_report,
            worked: streamed.worked,
            reached,
            spend,
            fallback,
            measured,
            joined,
            began: None,
        }
    }

    fn prompt_fallback(&self, thread: &ThreadId, attempt: Option<&crate::tasks::gate::AttemptGate>) -> Option<usize> {
        let gated = attempt.is_some_and(|attempt| attempt.required);
        let fallback = self.fallback_for(tokio::time::Instant::now(), gated);
        if let Some(i) = fallback {
            tracing::info!(%thread, fallback = self.pool.fallbacks().get(i).map(String::as_str), "prompting a fallback");
        }
        fallback
    }

    /// The history of the thread of `incoming` before stream sequence `seq`, for a harness rebuilding a lost session.
    fn history_of(&self, incoming: &Incoming, seq: u64) -> crate::stream::history::Thread {
        crate::stream::history::Thread {
            js: self.js.clone(),
            ant: self.ant.clone(),
            thread: incoming.envelope.thread_id.clone(),
            channel: incoming.channel().cloned(),
            before: seq,
            reading: self.reading,
            home: Some(self.settings.home.to_owned()),
        }
    }

    /// Escalate the thread for `reason` up its origin chain, in the end to its owner, else the default human
    /// ([`Escalator::escalate`](crate::escalation::Escalator::escalate)): `why` it needs a decision, and the message or
    /// post it was on, and an `unposted` answer. Its message id, from the stream sequence `seq` of the message, keeps a
    /// redelivery from escalating twice.
    pub(super) async fn escalate(
        &self,
        incoming: &Incoming,
        why: &str,
        reason: EscalationReason,
        seq: u64,
        unposted: Option<&str>,
    ) -> Result<()> {
        let stuck = self.stuck(incoming, why, reason, self.escalation_id(seq), unposted);
        self.escalate_stuck(incoming, why, stuck).await
    }

    /// The message id of the escalation for the message at stream sequence `seq`.
    fn escalation_id(&self, seq: u64) -> String {
        format!("escalation-{}-{seq}", self.ant)
    }

    /// Close the report of a prompt that ended with `reply`: whoever got it is told, unless the prompt was cut or
    /// cancelled for its silence, that the prompt `went_on` or ended.
    async fn report_ended(
        &self,
        thread: &ThreadId,
        report: Reported,
        stall: &Stall,
        reply: &Result<crate::harness::Reply>,
        went_on: bool,
    ) {
        let ended = reply.as_ref().is_ok_and(|reply| reply.cut.is_none()) && !stall.cancelled();
        let went = if went_on { "made progress again" } else { "ended" };
        self.recovered(thread, report, (ended || went_on).then_some(went)).await;
    }

    /// The watch for silence of a prompt starting on `thread`, and what holds the prompt meanwhile. A report left by an
    /// earlier prompt, which no prompt closes any more, is closed.
    async fn watching_stall(&self, thread: &ThreadId) -> (Stall, crate::limits::held::Watch) {
        if let Err(e) = self.escalator.withdraw_stale_report(thread).await {
            tracing::warn!(%thread, error = format!("{e:#}"), "closing a report left by an earlier prompt");
        }
        let (mut stall, held) = (Stall::new(self.settings.limits), self.running.held.watch(thread));
        stall.hold(held.is_held());
        (stall, held)
    }

    /// Stop a silent prompt even if harness startup has yet to consume the stop.
    fn stop_stalled(
        &self,
        thread: &ThreadId,
        after: Duration,
        cancellable: &Cancellable<'_>,
        deadline: &mut Option<tokio::time::Instant>,
    ) -> Option<String> {
        let reason = format!("No progress for {}", ants_proto::duration::format(after));
        if !cancellable.stop(reason.clone()) {
            return None;
        }
        tracing::warn!(%thread, "the prompt shows no progress; cancelling it");
        *deadline = Some(super::control::prompt_stop_deadline());
        if let Some(interrupt) = self.mcp.and_then(|mcp| mcp.tool_interruption(thread)) {
            interrupt.send_replace(true);
        }
        Some(reason)
    }

    /// Tell that the prompt shows no progress for `after`: the human whose thread it is, in a notice, else the ant's
    /// escalation chain, and so the thread. The prompt goes on, and is cancelled after `stall_cancel` without
    /// progress, if the ant cancels such prompts. A failure only warns, and tells of nothing.
    async fn report_stall(&self, incoming: &Incoming, seq: u64, after: Duration, n: u64) -> Option<Reported> {
        let envelope = &incoming.envelope;
        let thread = &envelope.thread_id;
        let silent = ants_proto::duration::format(after);
        let mut why = format!("The prompt shows no progress for {silent} (no tool call started or changed, no text)");
        if let Some(cancel) = self.settings.limits.stall_cancel.filter(|cancel| *cancel > after) {
            let _ = write!(why, "; it is cancelled after {}", ants_proto::duration::format(cancel));
        }
        let id = format!("{}-{n}{STALLED_ID}", self.escalation_id(seq));
        if self.humans.sender_role(envelope).is_human() {
            let human = self.humans.owner_of(envelope);
            let text = format!("[ants] {}: {why}.", self.ant);
            self.tell_stalled(thread, human.clone(), text, &id).await?;
            return Some(Reported { id, human: Some(human) });
        }
        let stuck = self.stuck(incoming, &why, EscalationReason::Cap, id.clone(), None);
        let stuck = Stuck { answer: self.answers_escalation(incoming), ..stuck };
        match self.escalate_stuck(incoming, &why, stuck).await {
            Ok(()) => Some(Reported { id, human: None }),
            Err(e) => {
                tracing::warn!(%thread, error = format!("{e:#}"), "escalating a stalled prompt");
                None
            }
        }
    }

    /// Tell `human`, on `thread`, `text` in a notice stored under `id`; None, with a warning, if it is not stored.
    async fn tell_stalled(&self, thread: &ThreadId, human: UserId, text: String, id: &str) -> Option<()> {
        let notice = Envelope::on_thread(thread.clone(), self.ant.clone(), human.clone(), text)
            .with_owner(Some(human))
            .as_notice(NoticeKind::Stalled);
        match bus::store(self.js, notice.subject(), &notice, id).await {
            Ok(_) => Some(()),
            Err(e) => {
                tracing::warn!(%thread, error = format!("{e:#}"), "telling a human of a stalled prompt");
                None
            }
        }
    }

    /// End what the report of a prompt `report` told: the escalation it was, closed so that it neither climbs, nor
    /// reminds nor holds back the thread's later ones, and the human it told. What the prompt did since, `went` (made
    /// progress again, ended), is told to whoever got the report, if anything is.
    async fn recovered(&self, thread: &ThreadId, report: Reported, went: Option<&str>) {
        let told = went.map(|went| {
            format!(
                "[ants] The prompt of {} on thread {thread} {went} after it was reported; no decision is needed.",
                self.ant
            )
        });
        match report.human {
            Some(human) => {
                if let Some(text) = told {
                    self.tell_stalled(thread, human, text, &format!("{}-recovered", report.id)).await;
                }
            }
            None => {
                if let Err(e) = self.escalator.withdraw(thread, &report.id, told.as_deref()).await {
                    tracing::warn!(%thread, error = format!("{e:#}"), "closing the report of a stalled prompt");
                }
            }
        }
    }

    /// [`Self::escalate`] for `cap`, the limit or cap the thread reached ([`EscalationReason::Cap`]), telling the
    /// escalation whether 00:00 UTC renews it.
    pub(super) async fn escalate_cap(&self, incoming: &Incoming, cap: &Limit, seq: u64) -> Result<()> {
        let stuck = self.stuck(incoming, &cap.why, EscalationReason::Cap, self.escalation_id(seq), None);
        self.escalate_stuck(
            incoming,
            &cap.why,
            Stuck { daily: cap.daily, replaces_report: cap.terminal_report.clone(), ..stuck },
        )
        .await
    }

    /// [`Self::escalate_cap`] for `cap`, which cut the prompt of `incoming` short. The leader's answer to the ant's
    /// escalation so cut, as one stalled, sends nothing up ([`Stuck::answer`]): its reply, if any, tells the leader.
    pub(super) async fn escalate_cut(&self, incoming: &Incoming, cap: &Limit, seq: u64) -> Result<()> {
        let stuck = self.stuck(incoming, &cap.why, EscalationReason::Cap, self.escalation_id(seq), None);
        let stuck = Stuck {
            daily: cap.daily,
            replaces_report: cap.terminal_report.clone(),
            answer: self.answers_escalation(incoming),
            ..stuck
        };
        self.escalate_stuck(incoming, &cap.why, stuck).await
    }

    /// Whether `incoming` is the leader's answer to the ant's escalation on its thread.
    fn answers_escalation(&self, incoming: &Incoming) -> bool {
        incoming.post.is_none() && crate::escalation::leader_answer(self.ant, &incoming.envelope).is_some()
    }

    async fn escalate_stuck(&self, incoming: &Incoming, why: &str, stuck: Stuck) -> Result<()> {
        let escalated = crate::sync::boxed(|| self.escalator.escalate(stuck)).await?;
        tracing::info!(thread = %incoming.envelope.thread_id, why, %escalated, "escalated");
        Ok(())
    }

    /// What the ant stuck on `incoming` for `reason` escalates ([`Self::escalate`]).
    fn stuck(
        &self,
        incoming: &Incoming,
        why: &str,
        reason: EscalationReason,
        id: String,
        unposted: Option<&str>,
    ) -> Stuck {
        let envelope = &incoming.envelope;
        let human = self.humans.owner_of(envelope);
        let last = match &incoming.post {
            Some(posted) => format!("Last post from {} in #{}", envelope.from, posted.post.channel),
            None => format!("Last message from {}", envelope.from),
        };
        let mut text = format!("{why}; needs a decision. {last}:\n{}", envelope.text);
        if let Some(answer) = unposted {
            let _ = write!(text, "\n\nUnposted answer from {}:\n{answer}", self.ant);
        }
        let mut notice = envelope.follow_up(self.ant.clone(), human, text);
        notice.in_reply_to = Some(envelope.id);
        let stuck = Stuck::new(reason, notice, id, Some(envelope));
        let channel = incoming.post.as_ref().map(|posted| posted.post.channel.clone());
        Stuck { channel, ..stuck }
    }
}

/// What the report of a prompt showing no progress told, and under which message id.
struct Reported {
    id: String,
    /// The human it went to in a notice rather than up the chain, when the thread is a human's.
    human: Option<UserId>,
}

/// Why a turn that ended sends no reply, if it sends none: the session asked a human answering a trail step, called
/// `complete`, the message was another ant's reply to the ant's `own`, a provider's wake on a thread no human owns
/// (`unowned`), or another conductor's wake for `navigation`, whose answer is the `navigate` tool.
fn unanswered(
    completed: Option<crate::mcp::Completed>,
    asked: Option<UserId>,
    own: bool,
    unowned: bool,
    navigation: bool,
) -> Option<(NoReplyWhy, Option<String>)> {
    match (completed, asked) {
        (_, Some(whom)) => Some((NoReplyWhy::Asked, Some(format!("asked {whom}")))),
        (Some(completed), None) => Some((NoReplyWhy::Completed, completed.reason)),
        (None, None) if own => Some((NoReplyWhy::ReplyToOwn, None)),
        (None, None) if navigation => Some((NoReplyWhy::Navigation, None)),
        (None, None) => unowned.then_some((NoReplyWhy::Unowned, None)),
    }
}

/// How a prompt that ran to its end ended: cancelled by a human or its conductor (not a steering message or restart), cut by a limit
/// or cap, else with no reply or replied.
fn end_of<T, U>(cancelled_by: Option<&Cancel>, limit: &Option<T>, unanswered: &Option<U>) -> PromptEnd {
    if cancelled_by.is_some_and(|cancel| matches!(cancel.why, Why::Cancel | Why::CancelFor(_) | Why::Trail)) {
        PromptEnd::Cancelled
    } else if limit.is_some() {
        PromptEnd::Capped
    } else if unanswered.is_some() {
        PromptEnd::NoReply
    } else {
        PromptEnd::Replied
    }
}

/// Whether a steer was the first to interrupt the prompt.
fn steered(state: &super::control::Cancellation) -> bool {
    state.first.as_ref().is_some_and(|first| first.why == Why::Steer)
}

/// Whether the stop a limit sent for `reason` ended the prompt. Startup and the check before dispatch return it
/// as the cut, and an aborted harness fails. A steer that cut the prompt first keeps its own end.
fn ended_by_limit(reply: &Result<crate::harness::Reply>, reason: &str) -> bool {
    reply.as_ref().map_or(true, |reply| reply.cut.as_deref() == Some(reason))
}

fn attempt_outcome(cancelled: Option<&Cancel>, capped: bool, reply: &Result<crate::harness::Reply>) -> PromptOutcome {
    match (cancelled.map(|cancel| &cancel.why), reply) {
        (Some(Why::Cancel | Why::CancelFor(_) | Why::Trail), _) => PromptOutcome::Cancelled,
        (Some(Why::Steer | Why::Restart), _) => PromptOutcome::Interrupted,
        (_, _) if capped => PromptOutcome::Capped,
        (_, Ok(reply)) if reply.cut.is_some() => PromptOutcome::Capped,
        (_, Ok(reply)) => match reply.stop_reason {
            Some(StopReason::EndTurn) => PromptOutcome::Succeeded,
            Some(StopReason::MaxTokens | StopReason::MaxTurnRequests) => PromptOutcome::Capped,
            Some(StopReason::Cancelled) => PromptOutcome::Interrupted,
            _ => PromptOutcome::Failed,
        },
        (_, Err(_)) => PromptOutcome::Failed,
    }
}

/// How a turn that ran to its end ended, for the attempt on its thread: cancelled by a human or its conductor, cut by a steering message,
/// cut by a limit or cap, else ended (a restart's cut included, which the turn-end rule takes as any other end).
fn turn_end(
    cancelled_by: Option<&Cancel>,
    limit: Option<&Limit>,
    harness_notice: bool,
) -> crate::tasks::attempts::TurnEnd {
    use crate::tasks::attempts::TurnEnd;
    match (cancelled_by.map(|cancel| &cancel.why), limit) {
        (Some(Why::Cancel | Why::CancelFor(_) | Why::Trail), _) => TurnEnd::Cancelled,
        (Some(Why::Steer), _) => TurnEnd::Steered,
        (_, Some(limit)) => TurnEnd::Capped(limit.to_string()),
        (_, None) if harness_notice => TurnEnd::HarnessNotice,
        (Some(Why::Restart) | None, None) => TurnEnd::Ended,
    }
}

/// The limit a prompt was `cut` short for, if any, else the cap its spend `reached`: the cap it was cut for keeps
/// whether 00:00 UTC renews it.
fn limit_of(cut: Option<String>, reached: Option<Limit>) -> Option<Limit> {
    match (cut, reached) {
        (Some(cut), Some(cap)) if cut == cap.why => Some(cap),
        (cut, reached) => cut.map(Limit::of_prompt).or(reached),
    }
}

struct WakePrompt<'a> {
    progress: Option<&'a crate::tasks::wake_progress::Progress>,
    wake: Option<&'a str>,
    takeover: Option<&'a str>,
    workload: &'a crate::colony::Workload,
    envelope: &'a Envelope,
    capacity: Option<tokio::sync::watch::Receiver<Option<ants_proto::WakeCapacityHold>>>,
    admission_seen: bool,
    start_seen: bool,
}

enum WakeEvent {
    Capacity(Option<ants_proto::WakeCapacityHold>),
    Admitted(tokio::time::Instant),
}

impl<'a> WakePrompt<'a> {
    fn new(
        progress: Option<&'a crate::tasks::wake_progress::Progress>,
        workload: &'a crate::colony::Workload,
        envelope: &'a Envelope,
        takeover: Option<&'a str>,
    ) -> (Self, Option<crate::pool::CapacityReporter>) {
        let wake = progress.and_then(|progress| progress.envelope_id(envelope));
        let (sender, capacity) = tokio::sync::watch::channel(None);
        (
            Self {
                progress,
                wake,
                takeover,
                workload,
                envelope,
                capacity: Some(capacity),
                admission_seen: false,
                start_seen: false,
            },
            Some(sender),
        )
    }

    async fn event(&mut self, measured: &mut Measured) -> Option<WakeEvent> {
        if self.admission_seen {
            return std::future::pending().await;
        }
        let admission = loop {
            let Some(capacity) = self.capacity.as_mut() else { break (&mut measured.harnessed).await };
            tokio::select! {
                result = &mut measured.harnessed => break result,
                changed = capacity.changed() => {
                    if changed.is_ok() {
                        return Some(WakeEvent::Capacity(*capacity.borrow_and_update()));
                    }
                    self.capacity = None;
                }
            }
        };
        self.admission_seen = true;
        admission.ok().map(WakeEvent::Admitted)
    }

    async fn record(
        &self,
        event: Option<WakeEvent>,
        measured: &mut Measured,
        stall: &mut Stall,
        client: &async_nats::Client,
        ant: &UserId,
    ) {
        use crate::tasks::wake_progress::Stage;
        match event {
            Some(WakeEvent::Capacity(hold)) => {
                self.workload.waiting_for(&self.envelope.thread_id, self.envelope.id, hold);
                if hold.is_some() {
                    status::publish(
                        client,
                        ant,
                        &self.envelope.thread_id,
                        StatusUpdate::HarnessWait { message: self.envelope.id, hold },
                    );
                }
                if let (Some(progress), Some(id)) = (self.progress, self.wake) {
                    progress.note(id, Stage::Capacity(hold), chrono::Utc::now()).await;
                }
            }
            Some(WakeEvent::Admitted(at)) => {
                stall.admit(at);
                self.admitted(measured, at, client, ant).await;
            }
            None => {}
        }
    }

    async fn admitted(
        &self,
        measured: &mut Measured,
        at: tokio::time::Instant,
        client: &async_nats::Client,
        ant: &UserId,
    ) {
        measured.admitted(at);
        self.workload.admitted(&self.envelope.thread_id, self.envelope.id);
        status::state(client, ant, &self.envelope.thread_id, State::Working);
        if let (Some(progress), Some(id)) = (self.progress, self.wake) {
            progress.note(id, crate::tasks::wake_progress::Stage::Admitted, wall_time_of(at)).await;
        }
    }

    async fn finish(&mut self, measured: &mut Measured, worked: bool, client: &async_nats::Client, ant: &UserId) {
        self.observe_start(measured, worked);
        if !self.admission_seen
            && let Ok(at) = measured.harnessed.try_recv()
        {
            self.admitted(measured, at, client, ant).await;
        }
    }

    fn observe_start(&mut self, measured: &Measured, worked: bool) {
        let Some(progress) = self.progress.filter(|_| !self.start_seen) else { return };
        if self.wake.is_none() && self.takeover.is_none() {
            return;
        }
        if let Some(at) = measured.first_progress(worked) {
            self.start_seen = true;
            if let Some(id) = self.wake {
                progress.observe_start(id, at);
            }
            if let Some(id) = self.takeover.filter(|id| Some(*id) != self.wake) {
                progress.observe_start(id, at);
            }
        }
    }
}

fn wall_time_of(at: tokio::time::Instant) -> chrono::DateTime<chrono::Utc> {
    chrono::Utc::now() - chrono::TimeDelta::from_std(at.elapsed()).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn restart_bounds_teardown_without_replacing_an_unread_interruption() {
        use crate::daemon::control::Cancels;
        use crate::tasks::attempts::TurnEnd;

        for (first, second, expected) in [
            (Why::Cancel, Why::Cancel, TurnEnd::Cancelled),
            (Why::Cancel, Why::Restart, TurnEnd::Cancelled),
            (Why::Steer, Why::Restart, TurnEnd::Steered),
            (Why::Restart, Why::Steer, TurnEnd::Ended),
            (Why::Restart, Why::Cancel, TurnEnd::Ended),
        ] {
            let cancels = Cancels::default();
            let thread = ThreadId::generate();
            let (_guard, mut rx) = cancels.register(&thread, None, None, None, None);
            let send = |why| cancels.cancel(&thread, Cancel { by: "alice".parse().unwrap(), why });
            let before = tokio::time::Instant::now();
            assert!(send(first));
            assert!(send(second));
            rx.changed().await.unwrap();
            let state = rx.borrow_and_update().clone();
            assert_eq!(turn_end(state.first.as_ref(), None, false), expected);
            let deadline = state.stop_deadline.expect("explicit stop armed the deadline");
            assert!(deadline <= tokio::time::Instant::now() + std::time::Duration::from_secs(2));
            assert!(deadline > before);
            assert!(send(Why::Restart));
            assert_eq!(rx.borrow().stop_deadline, Some(deadline));
        }
    }

    #[tokio::test]
    async fn steering_interrupts_only_after_dispatch_but_an_explicit_cancel_stops_preparation() {
        let cancels = super::super::control::Cancels::default();
        let thread = ThreadId::generate();
        let (stop, mut prepare) = tokio::sync::oneshot::channel();
        let (steer_stop, steer) = tokio::sync::oneshot::channel();
        let (_guard, mut state) = cancels.register(&thread, None, Some(stop), Some(steer_stop), None);
        let send = |why| cancels.cancel(&thread, Cancel { by: "alice".parse().unwrap(), why });
        assert!(send(Why::Steer));
        assert!(matches!(prepare.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)));
        assert_eq!(steer.await.unwrap(), "Cancelled by alice");
        assert!(send(Why::Cancel));
        assert_eq!(prepare.try_recv().unwrap(), "Cancelled by alice");
        let state = state.borrow_and_update();
        assert_eq!(state.first.as_ref().unwrap().why, Why::Steer);
        assert!(state.stop_deadline.is_some());
    }

    #[tokio::test]
    async fn a_limit_still_stops_a_steered_prompt_but_not_a_cancelled_one() {
        let cancels = super::super::control::Cancels::default();
        let thread = ThreadId::generate();
        let send = |why| cancels.cancel(&thread, Cancel { by: "alice".parse().unwrap(), why });
        let (stop, mut prepare) = tokio::sync::oneshot::channel();
        let (steer_stop, _steer) = tokio::sync::oneshot::channel();
        let (guard, _state) = cancels.register(&thread, None, Some(stop), Some(steer_stop), None);
        assert!(send(Why::Steer));
        assert!(guard.stop("No progress for 2s".to_owned()), "a steer leaves the stop to the limit");
        assert_eq!(prepare.try_recv().unwrap(), "No progress for 2s");
        drop(guard);

        let (stop, _prepare) = tokio::sync::oneshot::channel();
        let (guard, _state) = cancels.register(&thread, None, Some(stop), None, None);
        assert!(send(Why::Cancel));
        assert!(!guard.stop("No progress for 2s".to_owned()), "an explicit cancel took the stop first");
    }

    #[test]
    fn only_a_normal_unlimited_harness_end_counts_as_success() {
        for (reason, outcome) in [
            (StopReason::EndTurn, PromptOutcome::Succeeded),
            (StopReason::Refusal, PromptOutcome::Failed),
            (StopReason::MaxTokens, PromptOutcome::Capped),
            (StopReason::Cancelled, PromptOutcome::Interrupted),
        ] {
            let reply = Ok(crate::harness::Reply { stop_reason: Some(reason), ..Default::default() });
            assert_eq!(attempt_outcome(None, false, &reply), outcome);
        }
    }

    #[test]
    fn a_prompt_cut_for_a_daily_cap_escalates_a_cap_midnight_renews() {
        let daily = Limit { why: "Daily token cap of dev-a reached".to_owned(), daily: true, terminal_report: None };
        assert_eq!(limit_of(Some(daily.why.clone()), Some(daily.clone())), Some(daily.clone()));
        assert_eq!(limit_of(None, Some(daily.clone())), Some(daily.clone()), "reached as the prompt ended");
        let timeout = "Prompt time limit reached (1800s)".to_owned();
        let cut = limit_of(Some(timeout.clone()), Some(daily)).unwrap();
        assert_eq!((cut.why, cut.daily), (timeout, false), "the prompt's own limit cut it first");
        assert_eq!(limit_of(None, None), None);
    }
}
