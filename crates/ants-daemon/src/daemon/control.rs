//! What humans and admins ask of the running ant besides messages: cancelling its prompt (`ants cancel`), an
//! assistant's cancel or withdrawal for its human, restarting its harnesses, reading a snapshot of it for a clone and reading or signing in its MCP servers.

use crate::bus::relayed;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use ants_proto::{Acting, CancelReply, CancelRequest, DueReason, MessageMark, ThreadId, UserId, Uuid, subject};
use anyhow::Result;
use futures::stream::StreamExt as _;

use crate::admin::restart::Restarted;
use crate::bus;
use crate::sync::MutexExt as _;

use super::{IDLE_CHECK, Inbox};

/// The prompt running on each thread, and where to send the human who cancels it.
#[derive(Clone, Default)]
pub(crate) struct Cancels(Arc<Mutex<Prompts>>);

/// Bound remembered stops whose messages started but whose prompts never registered, as after a daemon restart.
const MAX_PENDING_STEPS: usize = 1024;

#[derive(Default)]
struct Prompts {
    active: HashMap<ThreadId, ActivePrompt>,
    steps: HashMap<ThreadId, (Uuid, Cancel)>,
}

struct ActivePrompt {
    message: Option<Uuid>,
    state: tokio::sync::watch::Sender<Cancellation>,
    interrupt_tools: Option<tokio::sync::watch::Sender<bool>>,
    stop: Option<tokio::sync::oneshot::Sender<String>>,
    steer_stop: Option<tokio::sync::oneshot::Sender<String>>,
}

/// The first interruption determines the attempt outcome. An explicit cancel or restart independently bounds teardown.
#[derive(Clone, Default)]
pub(crate) struct Cancellation {
    pub(super) first: Option<Cancel>,
    pub(super) cut_by_cancel: bool,
    pub(super) stop_deadline: Option<tokio::time::Instant>,
}

/// A cancel of a running prompt: a human's, or a steering message's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Cancel {
    pub(super) by: UserId,
    pub(super) why: Why,
}

/// What a prompt is cancelled for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Why {
    /// `ants cancel`.
    Cancel,
    /// A cancel request of an assistant for this human, whose grant names it.
    CancelFor(UserId),
    /// A message steering the thread, which it takes next.
    Steer,
    /// An admin's order to restart the ant's harnesses now ([`crate::admin::restart`]).
    Restart,
    /// The conductor stopped the trail run this prompt's step answers.
    Trail,
}

impl Cancel {
    /// The `[ants]` line ending the cancelled prompt's reply.
    pub(super) fn notice(&self, ant: &UserId) -> String {
        let by = &self.by;
        match &self.why {
            Why::Cancel => format!("[ants] The prompt was cancelled by {by} (ants cancel)."),
            Why::CancelFor(human) => format!("[ants] The prompt was cancelled by {by}, the assistant of {human}."),
            Why::Steer => format!("[ants] {by} interrupted the prompt to steer {ant} with a new message."),
            Why::Restart => {
                format!(
                    "[ants] The prompt was cancelled by {by} to restart {ant}'s harnesses (ants ant restart --now)."
                )
            }
            Why::Trail => format!("[ants] The prompt was cancelled by {by} because its trail run stopped."),
        }
    }
}

/// Allow the connection its 30 s to return partial output before forcing teardown.
pub(super) fn prompt_stop_deadline() -> tokio::time::Instant {
    let grace = if cfg!(test) { 2 } else { 35 };
    tokio::time::Instant::now() + std::time::Duration::from_secs(grace)
}

impl Cancels {
    /// Make the prompt about to run on `thread` cancellable until the guard drops; the cancels arrive on the receiver.
    pub(crate) fn register<'a>(
        &'a self,
        thread: &ThreadId,
        message: Option<Uuid>,
        stop: Option<tokio::sync::oneshot::Sender<String>>,
        steer_stop: Option<tokio::sync::oneshot::Sender<String>>,
        interrupt_tools: Option<tokio::sync::watch::Sender<bool>>,
    ) -> (Cancellable<'a>, tokio::sync::watch::Receiver<Cancellation>) {
        let (tx, rx) = tokio::sync::watch::channel(Cancellation::default());
        let mut prompts = self.0.locked();
        let pending = prompts.steps.get(thread).filter(|(id, _)| Some(*id) == message).map(|(_, by)| by.clone());
        if pending.is_some() {
            prompts.steps.remove(thread);
        }
        prompts.active.insert(thread.clone(), ActivePrompt { message, state: tx, stop, steer_stop, interrupt_tools });
        drop(prompts);
        if let Some(cancel) = pending
            && let Some(message) = message
        {
            self.cancel_step(thread, message, &cancel.by);
        }
        (Cancellable { cancels: self, thread: thread.clone() }, rx)
    }

    /// Cancel the prompt running on `thread`, if one is; one cancelled already stays so.
    pub(super) fn cancel(&self, thread: &ThreadId, cancel: Cancel) -> bool {
        let mut cancels = self.0.locked();
        let Some(ActivePrompt { state: tx, stop, steer_stop, interrupt_tools, .. }) = cancels.active.get_mut(thread)
        else {
            return false;
        };
        tx.send_if_modified(|state| {
            let arm = cancel.why != Why::Steer && state.stop_deadline.is_none();
            if arm {
                state.stop_deadline = Some(prompt_stop_deadline());
                if let Some(interrupt) = interrupt_tools {
                    interrupt.send_replace(true);
                }
            }
            let first = state.first.is_none();
            let signal = if arm {
                stop.take()
            } else if first && cancel.why == Why::Steer && stop.is_some() {
                steer_stop.take()
            } else {
                None
            };
            if let Some(signal) = signal {
                let _ = signal.send(format!("Cancelled by {}", cancel.by));
                state.cut_by_cancel |= first;
            }
            if first {
                state.first = Some(cancel);
            }
            first || arm
        });
        !tx.is_closed()
    }

    /// Cancel the prompt of this step if running; remember a stop racing its registration only when its mark says it
    /// started, so a queued step is withdrawn instead and a later, unrelated turn is not cut.
    pub(crate) fn cancel_step(&self, thread: &ThreadId, message: Uuid, by: &UserId) -> bool {
        let cancels = self.0.locked();
        if !cancels.active.get(thread).is_some_and(|active| active.message.is_none_or(|id| id == message)) {
            return false;
        }
        drop(cancels);
        self.cancel(thread, Cancel { by: by.clone(), why: Why::Trail })
    }

    pub(crate) fn remember_step(&self, thread: &ThreadId, message: Uuid, by: &UserId) {
        let mut cancels = self.0.locked();
        if cancels.active.get(thread).is_some_and(|active| active.message.is_none_or(|id| id == message)) {
            drop(cancels);
            self.cancel_step(thread, message, by);
        } else if !cancels.active.contains_key(thread) {
            if cancels.steps.len() >= MAX_PENDING_STEPS {
                let evicted = cancels.steps.keys().next().cloned();
                if let Some(evicted) = evicted {
                    cancels.steps.remove(&evicted);
                }
            }
            cancels.steps.insert(thread.clone(), (message, Cancel { by: by.clone(), why: Why::Trail }));
        }
    }
}

pub(crate) struct Cancellable<'a> {
    cancels: &'a Cancels,
    thread: ThreadId,
}

impl Cancellable<'_> {
    /// Return whether this limit won the stop. A steer leaves the stop to a limit so it can still end a prompt
    /// during harness startup.
    pub(super) fn stop(&self, why: String) -> bool {
        if let Some(active) = self.cancels.0.locked().active.get_mut(&self.thread)
            && active.state.borrow().first.as_ref().is_none_or(|first| first.why == Why::Steer)
            && let Some(stop) = active.stop.take()
        {
            let _ = stop.send(why);
            true
        } else {
            false
        }
    }
}

impl Drop for Cancellable<'_> {
    fn drop(&mut self) {
        self.cancels.0.locked().active.remove(&self.thread);
    }
}

impl Inbox<'_> {
    /// Answer the humans' cancel requests ([`CancelRequest`]) for as long as the daemon serves, cancelling the prompt
    /// running on the thread each one names, and the assistants' for their humans, which may withdraw a message instead.
    pub(super) async fn hear_cancels(&self) {
        let subjects = [subject::cancel_of(self.ant), subject::cancels_by_of(self.ant)];
        let mut requests = match relayed::subscribe_all(self.client, subjects).await {
            Ok(requests) => requests,
            Err(e) => {
                tracing::warn!(error = %e, "serving without ants cancel");
                return std::future::pending().await;
            }
        };
        while let Some(msg) = requests.next().await {
            let request: CancelRequest = match serde_json::from_slice(&msg.payload) {
                Ok(request) => request,
                Err(e) => {
                    tracing::warn!(subject = %msg.subject, error = %e, "ignoring a malformed cancel request");
                    continue;
                }
            };
            if let Err(e) = request.check_subject(&msg.subject) {
                tracing::warn!(error = %e, "ignoring a forged cancel request");
                continue;
            }
            let answer = if request.on_behalf_of.is_some() || request.withdraw.is_some() {
                let Some(human) = self.assisted(&request.by, request.on_behalf_of.as_ref(), "cancel request").await
                else {
                    continue;
                };
                match self.cancel_for(&request, &human).await {
                    Ok(answer) => answer,
                    Err(e) => {
                        tracing::warn!(by = %request.by, error = format!("{e:#}"), "withdrawing a message");
                        continue;
                    }
                }
            } else {
                let cancelled = self
                    .running
                    .cancels
                    .cancel(&request.thread_id, Cancel { by: request.by.clone(), why: Why::Cancel });
                if !cancelled {
                    tracing::info!(thread = %request.thread_id, by = %request.by, "no prompt to cancel");
                }
                request.answer(cancelled)
            };
            let payload = serde_json::to_vec(&answer).expect("a cancel answer serializes");
            if let Err(e) = self.client.publish(answer.subject(), payload.into()).await {
                tracing::warn!(error = %e, "answering a cancel request");
            }
        }
        std::future::pending::<()>().await;
    }

    /// The human `by`, an assistant, makes `what` for, when it claims `on_behalf_of` and the human's grant names it:
    /// a request on a subject naming its sender is an assistant's for its human, or none.
    pub(super) async fn assisted(&self, by: &UserId, on_behalf_of: Option<&UserId>, what: &str) -> Option<UserId> {
        match self.behalf.acting(self.humans, by, on_behalf_of).await {
            Acting::For(human) => Some(human),
            Acting::Forged(human) => {
                tracing::warn!(%by, %human, "ignoring a {what} for a human whose grant does not name its sender");
                None
            }
            Acting::Own => {
                tracing::warn!(%by, "ignoring a {what} naming its sender but no human it acts for");
                None
            }
        }
    }

    /// Cancel the prompt, or withdraw the message, `request` asks for, for `human` its assistant acts for, and tell the
    /// human when done: an assistant's withdrawal repeated is answered as done again, untold.
    async fn cancel_for(&self, request: &CancelRequest, human: &UserId) -> Result<CancelReply> {
        let (by, thread, ant) = (&request.by, &request.thread_id, self.ant);
        let (answer, text) = match request.withdraw {
            Some(message) => {
                let found = self.marks.attempts.withdraw(&message, by, Some(human)).await?;
                match found {
                    None => {
                        self.escalator.withdrawn_answer(thread, message).await?;
                        tracing::info!(%thread, %by, %human, %message, "withdrew a message for an assistant's human");
                        let text = format!(
                            "[ants] {by}, as the assistant of {human}, withdrew message {message} from the queue of \
                             {ant} on thread {thread} for {human}."
                        );
                        (request.answer(true), Some(text))
                    }
                    Some(MessageMark::Withdrawn { by: was, on_behalf_of: Some(for_human), .. })
                        if &was == by && &for_human == human =>
                    {
                        self.escalator.withdrawn_answer(thread, message).await?;
                        (request.answer(true), None)
                    }
                    Some(mark) => (request.found(mark), None),
                }
            }
            None => {
                let cancel = Cancel { by: by.clone(), why: Why::CancelFor(human.clone()) };
                let cancelled = self.running.cancels.cancel(thread, cancel);
                tracing::info!(%thread, %by, %human, cancelled, "cancel request of an assistant for its human");
                let text = format!(
                    "[ants] {by}, as the assistant of {human}, cancelled the prompt of {ant} on thread {thread} for \
                     {human}."
                );
                (request.answer(cancelled), cancelled.then_some(text))
            }
        };
        if let Some(text) = text {
            let notice = crate::people::behalf::report(ant.clone(), human, text);
            let id = format!("on-behalf-{}", request.id);
            if let Err(e) = bus::store(self.js, notice.subject(), &notice, &id).await {
                tracing::warn!(%human, error = format!("{e:#}"), "telling the human of its assistant's act");
            }
        }
        Ok(answer)
    }

    /// Restart the ant's harnesses on each admin order to ([`crate::admin::restart`]) for as long as the daemon serves:
    /// the idle ones stop at once, the working ones once their prompt ends, cancelled first on an order to restart now.
    pub(super) async fn hear_restarts(&self) {
        let mut listening = self.restarts.listen(self.ant, Some(self.client));
        loop {
            let request = listening.next().await;
            let restarting = self.pool.restart();
            let cancel = Cancel { by: request.by.clone(), why: Why::Restart };
            let cancelled = if request.now {
                restarting.working.iter().filter(|thread| self.running.cancels.cancel(thread, cancel.clone())).count()
            } else {
                0
            };
            let restarted =
                Restarted { stopped: restarting.stopped, after_prompt: restarting.working.len(), cancelled };
            tracing::info!(
                by = %request.by,
                now = request.now,
                stopped = restarted.stopped,
                after_prompt = restarted.after_prompt,
                cancelled,
                "restarting the harnesses"
            );
            let _ = request.done.send(restarted);
        }
    }

    /// Carry out the orders about the MCP servers of the ant's harness ([`crate::admin::mcp`]) for as long as the daemon
    /// serves, with sessions of their own on a thread of their own, whose MCP servers are those of any thread.
    pub(super) async fn hear_mcp(&self) {
        let probe = ThreadId::generate();
        crate::admin::mcp::serve(self.restarts.listen_mcp(self.ant), || self.pool.launch().for_thread(&probe)).await;
    }

    /// Tell what keeps the ant busy, and release it to leave this machine ([`crate::leaving`]), for as long as the daemon
    /// serves. Once it is released, `released` is notified and the ant stays held paused until its inbox is served no
    /// more.
    pub(super) async fn hear_leaving(&self, released: &tokio::sync::Notify) {
        let marker = crate::leaving::Marker::new(self.settings.home);
        let mut listening = self.restarts.listen_leaving(self.ant);
        loop {
            let mut asked = listening.next().await;
            let Some(release) = asked.release else {
                let _ = asked.done.send(self.busy().await);
                continue;
            };
            let _held = self.settings.pause.hold(&release.by);
            let idle = async {
                let since = Instant::now();
                loop {
                    let busy = self.busy().await;
                    if busy.is_none() || since.elapsed() >= release.within {
                        return busy;
                    }
                    tokio::time::sleep(IDLE_CHECK).await;
                }
            };
            let busy = tokio::select! {
                busy = idle => busy.or_else(|| marker.write(release.order).err().map(|e| format!("{e:#}"))),
                () = asked.done.closed() => continue,
            };
            let idle = busy.is_none();
            let _ = asked.done.send(busy);
            if idle {
                released.notify_one();
                std::future::pending::<()>().await;
            }
        }
    }

    /// What keeps the ant from leaving, if anything: a message it answers, a live attempt at a task, running or parked,
    /// or a command its harness left running.
    async fn busy(&self) -> Option<String> {
        if self.workload.handling() > 0 {
            return Some("it answers a message".to_owned());
        }
        if let Some(tasks) = &self.tasks {
            match tasks.due(self.ant).await {
                Ok(due) => {
                    if let Some(held) = due.iter().find(|due| due.fence.is_some()) {
                        let does = if held.reason == DueReason::Running { "works on" } else { "waits on" };
                        return Some(format!("it {does} task {}", held.task));
                    }
                }
                Err(e) => return Some(format!("its tasks could not be read: {e:#}")),
            }
        }
        let left = self.pool.background().await.into_iter().next()?;
        Some(format!("a command of its harness runs in the background: {}", left.command))
    }

    /// Read a snapshot of the ant for each clone of it asked ([`crate::clone`]) for as long as the daemon serves: once
    /// the ant is paused and handles no message, so the snapshot is of one point in time.
    pub(super) async fn hear_clones(&self) {
        let mut listening = self.restarts.listen_clones(self.ant);
        loop {
            let mut request = listening.next().await;
            let snapshot = async {
                while self.settings.pause.get().is_none() || self.workload.handling() > 0 {
                    tokio::time::sleep(IDLE_CHECK).await;
                }
                tracing::info!(new = %request.new, "reading a snapshot of the ant for a clone");
                let source = crate::clone::Source {
                    js: self.js,
                    ant: self.ant,
                    home: self.settings.home,
                    store: self.pool.store(),
                    origins: self.mcp.and_then(crate::mcp::Mcp::origin_store),
                    identity: self.provider.identity,
                    launch: Some(self.pool.launch().clone()),
                    reading: self.reading,
                };
                let root = async |thread: &ThreadId| match self.threads.root(thread, u64::MAX).await {
                    Ok(channel) => channel,
                    Err(e) => {
                        tracing::warn!(%thread, error = format!("{e:#}"), "looking for the channel of a thread");
                        None
                    }
                };
                source.snapshot(&request.new, root).await
            };
            tokio::select! {
                snapshot = snapshot => {
                    let _ = request.done.send(snapshot);
                }
                () = request.done.closed() => {}
            }
        }
    }
}
