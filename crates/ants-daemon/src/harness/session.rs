//! A live harness holding one ACP session, the prompts run through it and the one-off uses of a harness.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema::{ForkSessionRequest, InitializeRequest, SessionId, StopReason};
use agent_client_protocol::{Agent, Client};
use ants_proto::{HarnessAgent, StatusUpdate};
use anyhow::{Context as _, Result, anyhow, bail};
use tokio::sync::{mpsc, oneshot};
use tracing::instrument::WithSubscriber as _;

use super::background::{Background, Work};
use super::connection::serve;
use super::sign_in::HANDSHAKE_TIMEOUT;
use super::{Launch, SignedOut};
use crate::files::Attached;
use crate::limits::breaker::StartFailed;
use crate::provider::brief::Briefing;
use crate::stream::history::{History, Rebuild};
use crate::sync::MutexExt as _;

/// Wall-clock time a prompt may run by default.
pub const DEFAULT_PROMPT_TIMEOUT: Duration = ants_proto::ant_defaults::PROMPT_TIMEOUT;
/// Tool calls a prompt may start by default.
pub const DEFAULT_MAX_TOOL_CALLS: usize = ants_proto::ant_defaults::MAX_TOOL_CALLS;
/// How long a prompt may report no progress before the ant's escalation chain is told, by default.
pub const DEFAULT_STALL_REPORT: Duration = ants_proto::ant_defaults::STALL_REPORT;
/// How long a prompt may report no progress before it is cancelled, by default.
pub const DEFAULT_STALL_CANCEL: Duration = ants_proto::ant_defaults::STALL_CANCEL;

/// How long [`Session::close`] waits for the harness to finish a prompt still running and exit before killing it.
const CLOSE_GRACE: Duration = Duration::from_secs(10);

/// Limits every prompt runs under, whatever the harness. A prompt that reaches one is cancelled with `session/cancel`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromptLimits {
    /// Wall-clock time from sending the prompt, tool requests waiting for the human included.
    pub timeout: Option<Duration>,
    /// Tool calls the prompt may start; the one past it cancels the prompt.
    pub max_tool_calls: Option<usize>,
    /// Time without progress (a tool call starting or changing status, text, a thought or a plan) after which the
    /// ant's escalation chain is told the prompt stalled; the prompt goes on. The daemon enforces it
    /// ([`crate::daemon`]), not the harness's connection.
    pub stall_report: Option<Duration>,
    /// Time without progress after which the prompt is cancelled.
    pub stall_cancel: Option<Duration>,
}

impl Default for PromptLimits {
    fn default() -> Self {
        Self {
            timeout: Some(DEFAULT_PROMPT_TIMEOUT),
            max_tool_calls: Some(DEFAULT_MAX_TOOL_CALLS),
            stall_report: Some(DEFAULT_STALL_REPORT),
            stall_cancel: Some(DEFAULT_STALL_CANCEL),
        }
    }
}

/// Spend a harness reports, for the caps in [`crate::limits::caps`].
#[derive(Debug, Clone, PartialEq)]
pub enum Spend {
    /// Cumulative cost of the session so far, from ACP `usage_update`.
    Cost { session: SessionId, total: f64 },
    /// Tokens one prompt used, from its ACP prompt response.
    Tokens(u64),
}

/// One prompt to run, and what bounds it.
pub struct Prompt {
    pub text: String,
    /// Who sent the message prompted with, named in the header that opens it whenever instructions, a brief or a
    /// thread's history come first in the prompt.
    pub from: Option<String>,
    /// Whether a human sent it: its thread then takes a harness even from one kept for the command an attempt is parked
    /// on, as a last resort ([`crate::pool`]).
    pub from_human: bool,
    pub limits: PromptLimits,
    /// Receives the spend the harness reports while the prompt runs, and a cost reported between prompts when the
    /// next one starts.
    pub spend: Option<mpsc::UnboundedSender<Spend>>,
    /// Cancels the prompt, with the reason sent.
    pub stop: Option<oneshot::Receiver<String>>,
    /// An automatic steer interrupts only after dispatch.
    pub(crate) steer_stop: Option<oneshot::Receiver<String>>,
    /// Receives the reply text, thoughts, tool calls and plan as the harness streams them. An update that finds the
    /// channel full is dropped rather than hold up the harness.
    pub progress: Option<mpsc::Sender<StatusUpdate>>,
    /// The first nonempty reply text that is not a harness error or retry notice, even when progress is dropped.
    pub first_output: Option<Arc<OnceLock<tokio::time::Instant>>>,
    /// The thread's history, read only when the prompt runs in a session that lost the thread's context.
    pub history: Option<History>,
    /// The files attached to the message prompted with, read as the prompt runs: as images after the text for a
    /// harness taking them, else named at the end of the text ([`Attached::show`]).
    pub attachments: Option<Attached>,
    /// Steers the prompt with more messages while it runs, should the harness take them ([`Steering`]).
    pub steering: Option<Steering>,
    /// Asks the ant's provider for its brief, only when the prompt is the first of a session that started, was loaded
    /// or was rebuilt ([`Briefing`]).
    pub brief: Option<Briefing>,
    /// What the channel of the prompt's thread is for, added to the prompt only when it is the first of a session
    /// that started, was loaded or was rebuilt, as the brief is: a session keeps the description it started with.
    pub channel: Option<String>,
    /// The note of the ant's team, read and added to the prompt only when it is the first of a session, as the brief
    /// is, before the channel's description: a session keeps the note it started with.
    pub team: Option<crate::teams::Note>,
    /// What tells the ant its work note, read and added to the prompt only when it is the first of a session, after the
    /// team note: the task in hand on the thread, the rest of the ant's queue and the turn-end rule.
    pub work: Option<Box<crate::tasks::note::Work>>,
    /// Receives when the prompt got its thread's harness, once any wait for a free one is over: before the harness
    /// starts, when it must.
    pub began: Option<oneshot::Sender<tokio::time::Instant>>,
    /// The turn the harness started of its own that the prompt takes ([`crate::harness::OwnTurn`]), the harness then
    /// prompted with `text` only when it no longer runs that turn.
    pub own_turn: Option<String>,
}

/// Messages added to a running prompt, for a harness that takes them into its turn (`_ants/steer`).
pub struct Steering {
    /// Fires as the prompt starts in a session whose harness takes steers; with none, `steers` is never read.
    pub ready: oneshot::Sender<()>,
    pub steers: mpsc::Receiver<Steer>,
}

/// A message to add to the running prompt, and where to answer whether the prompt took it: refused once the prompt
/// ends or is cancelled, as when the harness turns it away.
pub struct Steer {
    pub text: String,
    pub accepted: oneshot::Sender<bool>,
}

impl Prompt {
    /// Wait for preparation or a stop. A dropped sender leaves preparation running.
    pub(crate) async fn prepare<T>(
        stop: &mut Option<oneshot::Receiver<String>>,
        work: impl Future<Output = T>,
    ) -> Result<T, String> {
        let Some(receiver) = stop.as_mut() else { return Ok(work.await) };
        tokio::pin!(work);
        tokio::select! {
            biased;
            reason = receiver => match reason {
                Ok(reason) => Err(reason),
                Err(_) => {
                    *stop = None;
                    Ok(work.await)
                }
            },
            done = &mut work => Ok(done),
        }
    }

    /// `text` under the default limits.
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            from: None,
            from_human: false,
            limits: PromptLimits::default(),
            spend: None,
            stop: None,
            steer_stop: None,
            progress: None,
            first_output: None,
            history: None,
            attachments: None,
            steering: None,
            brief: None,
            channel: None,
            team: None,
            work: None,
            began: None,
            own_turn: None,
        }
    }
}

/// What a prompt came back with.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reply {
    pub text: String,
    /// Why the prompt was cancelled, if it was.
    pub cut: Option<String>,
    /// Why the harness says the prompt stopped, when it returned a response.
    pub stop_reason: Option<StopReason>,
    /// Whether the thread's session was rebuilt for the prompt: lost, or outgrown and started anew ([`crate::pool`]).
    pub rebuilt: bool,
    /// What the prompt's turn left running in the background as it ended ([`Background`]), read before the thread's
    /// harness can be stopped: what a turn's end tells the attempt on its thread (`crate::tasks::attempts`).
    pub background: Vec<Background>,
    /// The number the pool gave the harness that ran the prompt, which no other harness of the pool takes
    /// ([`crate::pool::Pool::watch_background`]); 0 for a prompt run apart from a pool.
    pub harness: u64,
}

pub(super) struct Turn {
    pub(super) prompt: Prompt,
    pub(super) reply: oneshot::Sender<Result<Reply>>,
}

/// A live harness holding one ACP session. Dropping it stops the harness once a running prompt is done.
pub struct Session {
    /// A prompt that outgrows the model's context window moves the harness to a new session.
    id: Arc<Mutex<SessionId>>,
    turns: mpsc::Sender<Turn>,
    task: tokio::task::JoinHandle<()>,
    cleanup: mpsc::Receiver<()>,
    agent: Option<HarnessAgent>,
    /// What runs in the background.
    background: Work,
}

tokio::task_local! {
    static CLEANUP: mpsc::Sender<()>;
}

pub(super) fn cleanup_guard() -> Option<mpsc::Sender<()>> {
    CLEANUP.try_with(Clone::clone).ok()
}

/// Carry the session through the blocking pool where the process starts.
pub(super) fn with_cleanup<T>(work: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let guard = cleanup_guard();
    move || match guard {
        Some(guard) => CLEANUP.sync_scope(guard, work),
        None => work(),
    }
}

/// A process dropped as the connection ends still needs the runtime to reap it and release its descendants.
/// Keep the session's channel open until the cleanup (including any nested cleanup) finishes.
pub(super) fn reap(runtime: &tokio::runtime::Handle, work: impl Future<Output = ()> + Send + 'static) {
    if let Some(guard) = cleanup_guard() {
        runtime.spawn(CLEANUP.scope(guard, work));
    } else {
        runtime.spawn(work);
    }
}

impl Session {
    /// Start a harness and open a session in it: `resume` through session/load when the harness can, else a new one.
    /// A failure other than for want of signing in or a provider limit is a [`StartFailed`] one.
    pub(crate) async fn start(launch: &Launch, resume: Option<SessionId>) -> Result<Self> {
        Self::open(launch, resume, None).await
    }

    /// Start a harness in a new session whose first prompt is seeded with the thread's history for `why`.
    pub async fn start_over(launch: &Launch, why: Rebuild) -> Result<Self> {
        Self::open(launch, None, Some(why)).await
    }

    async fn open(launch: &Launch, resume: Option<SessionId>, rebuild: Option<Rebuild>) -> Result<Self> {
        let (opened_tx, opened) = oneshot::channel();
        let (turns, turns_rx) = mpsc::channel(1);
        let id = Arc::new(Mutex::new(SessionId::new("")));
        if let Some(runs) = &launch.runs {
            runs.work_in(&launch.cwd);
        }
        let background = Work::of(launch.runs.clone());
        let shared = (id.clone(), background.clone());
        let (guard, cleanup) = mpsc::channel(1);
        let connection = serve(launch.clone(), resume, rebuild, shared, opened_tx, turns_rx);
        let task = tokio::spawn(CLEANUP.scope(guard, connection).with_current_subscriber());
        // Given up on before the session opens (a timed-out probe), the harness stops.
        let mut abort = AbortOnDrop(Some(task.abort_handle()));
        let opened =
            opened.await.unwrap_or_else(|_| Err(anyhow!("{} exited before opening a session", launch.harness)));
        abort.0 = None;
        let agent = opened.map_err(|e| {
            if e.is::<SignedOut>() || e.is::<crate::limits::ratelimit::Limited>() {
                return e;
            }
            StartFailed { harness: launch.harness.name.clone(), detail: format!("{e:#}") }.into()
        })?;
        Ok(Self { id, turns, task, cleanup, agent, background })
    }

    /// The agent the harness runs, as it named itself in `initialize`; None when it did not.
    pub fn agent(&self) -> Option<&HarnessAgent> {
        self.agent.as_ref()
    }

    /// The session the harness holds now.
    pub fn id(&self) -> SessionId {
        self.id.locked().clone()
    }

    /// What the last prompt's turn left running in the background that still runs ([`Background`]), with what was read
    /// to run since: a command a CLI runs in the background, such as a long check the agent waits on.
    pub fn background(&self) -> Vec<Background> {
        self.background.running()
    }

    /// Whether background work is still recorded, without querying the processes.
    pub(crate) fn has_known_background(&self) -> bool {
        self.background.has_known()
    }

    /// What runs in the background, to read it again.
    pub(crate) fn work(&self) -> Work {
        self.background.clone()
    }

    /// False once the harness has exited or a prompt failed; the session can then only be resumed in a new one.
    pub fn is_alive(&self) -> bool {
        !self.turns.is_closed()
    }

    /// Run one prompt under the default limits and return the agent's reply text.
    pub async fn prompt(&self, text: &str) -> Result<String> {
        Ok(self.run(Prompt::new(text)).await?.text)
    }

    /// Run one prompt.
    pub async fn run(&self, prompt: Prompt) -> Result<Reply> {
        let (reply, answer) = oneshot::channel();
        self.turns.send(Turn { prompt, reply }).await.map_err(|_| anyhow!("harness session ended"))?;
        answer.await.map_err(|_| anyhow!("harness exited mid-prompt"))?
    }

    pub(crate) fn abort(&self) {
        self.task.abort();
    }

    /// Stop the harness and wait for it to exit, killing it after `CLOSE_GRACE`: a prompt abandoned mid-way, as on
    /// a second stop, does not keep the daemon running.
    pub async fn close(mut self) {
        drop(self.turns);
        match tokio::time::timeout(CLOSE_GRACE, &mut self.task).await {
            Ok(Err(e)) => tracing::warn!(error = %e, "harness task"),
            Ok(Ok(())) => {}
            Err(_) => {
                tracing::warn!("the harness did not exit; killing it");
                self.task.abort();
                let _ = self.task.await;
            }
        }
        // Allow Claude's transcript flush and the subsequent descendant cleanup, even after an abort.
        if tokio::time::timeout(Duration::from_secs(15), self.cleanup.recv()).await.is_err() {
            tracing::warn!("timed out waiting for harness process cleanup");
        }
    }
}

/// Aborts a task when dropped, unless emptied first.
struct AbortOnDrop(Option<tokio::task::AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

/// Check that the harness of `launch` starts as it does for a thread, with the ant's settings but no MCP servers: start
/// it, open a new session within the handshake's time and stop it. Prompts nothing.
pub async fn probe(launch: &Launch) -> Result<()> {
    let started = tokio::time::timeout(HANDSHAKE_TIMEOUT, Session::start(launch, None)).await;
    let session = started.map_err(|_| StartFailed {
        harness: launch.harness.name.clone(),
        detail: format!("no session within {HANDSHAKE_TIMEOUT:?}"),
    })??;
    session.close().await;
    Ok(())
}

/// Run one prompt in a fresh session, and return the agent's reply text.
pub async fn prompt_once(launch: &Launch, text: &str) -> Result<String> {
    let session = Session::start(launch, None).await?;
    let reply = session.prompt(text).await;
    session.close().await;
    reply
}

/// Fork `session` with ACP's session/fork into a new session working in the launch's directory, with no MCP servers
/// (a later session/load offers them): the new session's id, or none when the harness does not advertise forking.
pub async fn fork(launch: &Launch, session: &SessionId) -> Result<Option<SessionId>> {
    let transport = launch.transport().await;
    let connect = Client.v1().name("ants").connect_with(transport, async |cx: ConnectionTo<Agent>| {
        let init = cx.send_request(InitializeRequest::new(ProtocolVersion::V1)).block_task().await?;
        if init.agent_capabilities.session_capabilities.fork.is_none() {
            return Ok(None);
        }
        let fork = ForkSessionRequest::new(session.clone(), launch.cwd.clone());
        Ok(Some(cx.send_request(fork).block_task().await?.session_id))
    });
    match tokio::time::timeout(HANDSHAKE_TIMEOUT, connect).await {
        Ok(forked) => forked.with_context(|| format!("{} session/fork of {session}", launch.harness)),
        Err(_) => bail!("{}: no session/fork answer within {HANDSHAKE_TIMEOUT:?}", launch.harness),
    }
}
