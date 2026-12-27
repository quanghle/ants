//! The live view of the ants shared by the full-screen commands such as `ants dash`: what is read and followed with
//! the CLI's own connection ([`Feed`]), as `ants thread`, `ants watch` and `ants tools list --follow` read it, what
//! was read of it ([`State`], [`History`]), the answers to tool requests, and the terminal drawn on ([`Screen`]).

mod state;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ants_client::entry::{Entry, Kind};
use ants_client::text::spelling;
use ants_daemon::bus::{self, relayed};
use ants_daemon::stream::reading::{self, Reading};
use ants_proto::{ApprovalRequest, ColonyEntry, STREAM, StatusEvent, ThreadId, ThreadMarks, UserId, Verdict, subject};
use anyhow::{Context as _, Result};
use async_nats::connection::State as Connection;
use async_nats::jetstream::{self, consumer};
use chrono::Utc;
use futures::future::{AbortHandle, Abortable, LocalBoxFuture};
use futures::stream::{FuturesUnordered, SelectAll};
use futures::{FutureExt as _, StreamExt as _};
use tokio::sync::mpsc;

pub use self::state::{History, State};
use crate::ants::colony;
use crate::threads::thread::{self, Parser};
use crate::threads::thread_meta;
use crate::tools::{self, Update};
pub use ants_tui::Link;
pub use ants_tui::screen::{Screen, bracket_pastes, keyboard, warning};

/// Log lines held while a screen opens, and written once it is restored.
pub struct HeldLogs(());

impl HeldLogs {
    pub fn hold() -> Self {
        crate::messages::progress::hold_logs();
        Self(())
    }
}

impl Drop for HeldLogs {
    fn drop(&mut self) {
        release_logs();
    }
}

fn release_logs() {
    for line in crate::messages::progress::release_logs() {
        eprintln!("{line}");
    }
}

pub fn screen() -> Result<Screen> {
    Screen::open_with(crate::messages::progress::hold_logs, release_logs)
}

pub fn chat_screen() -> Result<Screen> {
    Screen::open_telling_keys_apart_with(
        crate::tty::kitty_keyboard(),
        crate::messages::progress::hold_logs,
        release_logs,
    )
}

/// How often the stream is read for what was stored without being heard, such as a leaf node's sourced messages, and
/// following the tool requests starts again after it ended.
const REREAD: Duration = Duration::from_secs(5);
/// How often the colony is read.
const COLONY_EVERY: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub struct Snapshot {
    pub entries: Vec<ColonyEntry>,
    /// A heartbeat expiring after the read began may already have been renewed.
    pub started: chrono::DateTime<Utc>,
}

/// Bound the whole snapshot, including fallback, even when individual requests keep making progress.
async fn colony_snapshot(read: impl Future<Output = Result<Vec<ColonyEntry>>>) -> Result<Snapshot> {
    let started = Utc::now();
    let deadline = tokio::time::Instant::now() + COLONY_EVERY * 2;
    let entries = tokio::time::timeout_at(deadline, read).await.context("colony snapshot timed out")??;
    // Timeout polls a ready read first, even when the runtime resumed past the deadline.
    anyhow::ensure!(tokio::time::Instant::now() < deadline, "colony snapshot timed out");
    Ok(Snapshot { entries, started })
}

/// Connect as `name` for a live view of what `nats`'s human reads in the window `since`: the feed, and the state to
/// take its events into, with the threads the human archived or left idle to be left out.
pub async fn open(nats: &crate::connection::Nats<'_>, name: &str, since: Duration) -> Result<(Feed, State)> {
    let (client, js) = nats.connect(name).await?;
    start(nats, client, js, since).await
}

/// [`open`] on the connection `client` and `js` that `nats` made.
pub async fn start(
    nats: &crate::connection::Nats<'_>,
    client: async_nats::Client,
    js: jetstream::Context,
    since: Duration,
) -> Result<(Feed, State)> {
    let state = state(nats, &js, since).await?;
    let keyring = crate::people::sealed::Keyring::load(nats, &js).await.map(Arc::new);
    let behalf = Arc::new(crate::people::behalf::Checker::new(nats, &js));
    Ok((Feed::new(client, js, since).await?.opening(keyring).checking(behalf), state))
}

/// The state of a live view of the window `since`, with the threads the human archived or left idle to be left out.
pub async fn state(nats: &crate::connection::Nats<'_>, js: &jetstream::Context, since: Duration) -> Result<State> {
    let marks = async { thread_meta::open(nats, js).await?.marks().await };
    state_with(&nats.me.id, marks.await, since)
}

/// [`state()`] of `me`, whose `marks` were read, or why they were not.
pub fn state_with(me: &UserId, marks: Result<ThreadMarks>, since: Duration) -> Result<State> {
    let auto_archive = crate::defaults::auto_archive()?;
    let marks = marks.unwrap_or_else(|e| {
        tracing::warn!("not leaving archived threads out: {e:#}");
        ThreadMarks::default()
    });
    let mut state = State::new(me.clone(), since);
    (state.marks, state.auto_archive) = (marks, auto_archive);
    Ok(state)
}

/// What the [`Feed`] read or heard.
#[derive(Debug)]
pub enum Event {
    /// The hub's JetStream answered stream info, possibly reporting an error.
    HubReached(Result<()>),
    /// The hub's JetStream did not answer stream info.
    HubUnanswered,
    /// Messages read from the stream since the last read, or why reading failed.
    Stored(Result<Vec<Entry>>),
    /// An ant's progress on a thread.
    Status(StatusEvent),
    /// Following the tool requests started (again): it reports the pending ones anew.
    Following,
    /// Word from following the tool requests.
    Approval(Update),
    /// Following the tool requests ended, and why if it failed; it starts again after a while.
    FollowEnded(Result<()>),
    /// The colony read, or why reading it failed.
    Colony(Result<Snapshot>),
    /// The history of a thread, as [`Feed::load_history`] asked.
    History(ThreadId, Result<Vec<Entry>>),
    /// The outcome of [`Feed::decide`] or [`Feed::allow_all`]: the line saying so, or why the decision was not stored.
    Decided(Result<String>),
}

/// What a timeline record holding an end with no reply has in its JSON.
const NO_REPLY: &[u8] = br#""no_reply""#;

type StreamInfo = LocalBoxFuture<'static, Result<u64, jetstream::context::GetStreamError>>;
type Tail = LocalBoxFuture<'static, (Parser, Result<(Vec<Entry>, u64)>)>;
type HistoryRead = LocalBoxFuture<'static, Option<(ThreadId, Result<Vec<Entry>>)>>;

async fn last_sequence(js: &jetstream::Context) -> Result<u64, jetstream::context::GetStreamError> {
    Ok(js.get_stream(STREAM).await?.cached_info().state.last_sequence)
}

/// Read the live stream once, including stream info.
#[cfg(test)]
pub(crate) async fn tail(
    js: jetstream::Context,
    parser: Parser,
    after: Option<u64>,
    since: Duration,
    timelines: bool,
) -> (Parser, Result<(Vec<Entry>, u64)>) {
    match last_sequence(&js).await.context("opening the ANTS stream") {
        Ok(last) => read_tail(js, parser, last, after, since, timelines).await,
        Err(e) => (parser, Err(e)),
    }
}

/// Read the messages stored after sequence `after`, or else those of the window `since`, with `parser`, which keeps
/// the threads of the tool requests read for their decisions and opens sealed messages. Returns them and the sequence
/// read up to. With `timelines`, tool calls and ends with no reply stored after `after` are included as entries too
/// ([`thread::timeline_entries`]); the first read, of the window, brings only the ends, parsing only records that may
/// hold one.
fn read_tail(
    js: jetstream::Context,
    mut parser: Parser,
    mut last: u64,
    after: Option<u64>,
    since: Duration,
    timelines: bool,
) -> Tail {
    async move {
        let read = async {
            let start = match after {
                Some(after) if after >= last => return Ok((Vec::new(), after)),
                Some(after) => consumer::DeliverPolicy::ByStartSequence { start_sequence: after + 1 },
                None => thread::window(since),
            };
            let mut read = Vec::new();
            reading::read_back_messages(&js, "", Reading::Gets, subject::ALL, start, |seq, stored, msg| {
                last = last.max(seq);
                read.push((seq, stored, msg));
                ControlFlow::Continue(())
            })
            .await
            .context("reading the stream")?;
            let mut entries = Vec::new();
            for (seq, stored, msg) in read {
                let (subject, payload) = (msg.subject.as_str(), &msg.payload[..]);
                if subject::parse_timeline(subject).is_some() {
                    if timelines && after.is_some() {
                        entries.extend(thread::timeline_entries(seq, subject, payload));
                    } else if timelines && payload.windows(NO_REPLY.len()).any(|w| w == NO_REPLY) {
                        let ends = thread::timeline_entries(seq, subject, payload).into_iter();
                        entries.extend(ends.filter(|e| e.kind == Kind::NoReply));
                    }
                } else {
                    entries.extend(parser.read(seq, stored.into(), subject, payload).await);
                }
            }
            Ok((entries, last))
        }
        .await;
        (parser, read)
    }
    .boxed_local()
}

/// An unanswered read is retried or refreshed independently; only stream info controls the connection banner.
pub(crate) fn read_error(what: &str, e: &anyhow::Error) -> Option<String> {
    if bus::unanswered(e) {
        tracing::debug!("{what}: {e:#}");
        None
    } else {
        Some(format!("{what}: {e:#}"))
    }
}

/// Why `verdict` cannot answer `request`, in the state it was last known in; None when it can.
pub fn refusal(request: &ApprovalRequest, state: &tools::State, verdict: Verdict) -> Option<String> {
    let id = tools::qualified(request);
    if *state != tools::State::Pending {
        Some(format!("request {id} is answered already"))
    } else if !request.options.contains(&verdict) {
        Some(format!("{} is not offered for request {id}", spelling(verdict)))
    } else {
        None
    }
}

/// Store `verdict` on `request` as `ants tools approve` or `reject` does, a decision stored first winning; returns the
/// line saying so, with the allow rule an approval suggests.
async fn decide(js: jetstream::Context, request: ApprovalRequest, verdict: Verdict, by: UserId) -> Result<String> {
    let stream = js.get_stream(STREAM).await.context("opening the ANTS stream")?;
    let (seq, request) = tools::find(&stream, &tools::qualified(&request)).await?;
    let answer = tools::Answer { seq, request: &request, verdict, by: &by, now: Utc::now() };
    let decision = tools::answer_request(&js, &stream, &answer).await?;
    let mut text = format!("answered request {}/{}: {}", decision.ant, decision.request_id, spelling(verdict));
    if verdict != Verdict::Reject
        && let Ok(Some(suggestion)) = tools::suggestion(&stream, seq, &request).await
    {
        text = format!("{text}; {}", tools::suggestion_text(&request, &suggestion));
    }
    Ok(text)
}

/// Allow each of `requests` once by `by`, in turn, as [`decide`] does, those answered elsewhere first counted; returns
/// the one line saying how many were allowed, already answered or failed, an error only when none was allowed and some
/// failed.
async fn allow_all(js: jetstream::Context, requests: Vec<ApprovalRequest>, by: UserId) -> Result<String> {
    let stream = js.get_stream(STREAM).await.context("opening the ANTS stream")?;
    let (mut allowed, mut answered, mut failed) = (0, 0, Vec::new());
    for request in &requests {
        let outcome = async {
            let (seq, request) = tools::find(&stream, &tools::qualified(request)).await?;
            if tools::state(&js, &stream, seq, &request, Utc::now()).await? != tools::State::Pending {
                return Ok(false);
            }
            let verdict = Verdict::AllowOnce;
            let answer = tools::Answer { seq, request: &request, verdict, by: &by, now: Utc::now() };
            match tools::answer_request(&js, &stream, &answer).await {
                Ok(_) => Ok(true),
                // Answered elsewhere between the check and the decision, the first decision winning.
                Err(_) if tools::state(&js, &stream, seq, &request, Utc::now()).await? != tools::State::Pending => {
                    Ok(false)
                }
                Err(e) => Err(e),
            }
        };
        match outcome.await {
            Ok(true) => allowed += 1,
            Ok(false) => answered += 1,
            Err(e) => failed.push(format!("{}: {e:#}", tools::qualified(request))),
        }
    }
    allowed_line(requests.first(), (allowed, answered, failed))
}

/// The line of [`allow_all`]'s outcome on the requests of `oldest`'s ant and kind: allowed, already answered and
/// failed, an error when none was allowed and some failed.
fn allowed_line(
    oldest: Option<&ApprovalRequest>,
    (allowed, answered, failed): (usize, usize, Vec<String>),
) -> Result<String> {
    let (ant, kind) = oldest.map_or(("", ""), |r| (r.ant.as_str(), r.tool.kind.as_str()));
    let total = allowed + answered + failed.len();
    let mut text = format!("allowed once {allowed} of {total} {kind} requests of {ant}");
    if answered > 0 {
        let _ = write!(text, "; {answered} answered already");
    }
    if !failed.is_empty() {
        let _ = write!(text, "; {} failed: {}", failed.len(), failed.join("; "));
        if allowed == 0 {
            anyhow::bail!(text);
        }
    }
    Ok(text)
}

/// Await `work` while there is one; it is taken once done.
pub(crate) async fn maybe<T>(work: &mut Option<LocalBoxFuture<'static, T>>) -> T {
    match work {
        Some(work) => work.await,
        None => std::future::pending().await,
    }
}

/// What the live view hears: the status events, every subject the stream stores, and the leaf outboxes it sources from.
/// Not all of `ants.>`: the buckets' republished changes ([`subject::ALL_KV_REPUBLISHED`]) are no traffic of its, and
/// hearing each would read the stream's tail again.
const TRAFFIC: [&str; 10] = [
    "ants.status.>",
    subject::ALL_INBOXES,
    subject::ALL_NOTES,
    subject::ALL_APPROVALS,
    subject::DEAD_ALL,
    subject::ALL_CHANNELS,
    subject::ALL_TIMELINE,
    subject::ALL_ADMIN_ORDERS,
    ants_proto::OUTBOX_SUBJECTS,
    subject::ALL_TRAIL_PROGRESS,
];

/// The live view's connection and its reads in flight: the ants traffic heard, the stream read for what was stored,
/// the tool requests followed, the colony read every while, each wanted thread's history and the decision asked for.
pub struct Feed {
    client: async_nats::Client,
    js: jetstream::Context,
    since: Duration,
    traffic: SelectAll<relayed::Heard>,
    updates: mpsc::UnboundedSender<Update>,
    updated: mpsc::UnboundedReceiver<Update>,
    rereads: tokio::time::Interval,
    colonies: tokio::time::Interval,
    /// What opens sealed messages between two humans, for the reads of the stream and of a thread's history.
    keyring: Option<Arc<crate::people::sealed::Keyring>>,
    /// What checks the `on_behalf_of` of an assistant's messages, for the reads of the stream and of a thread's
    /// history; without it, every such claim is forged.
    behalf: Option<Arc<crate::people::behalf::Checker>>,
    /// Keeps `behalf`'s checks fresh while the feed lives ([`crate::people::behalf::Checker::follow`]).
    _following: Option<crate::people::behalf::Following>,
    /// The stream info that starts the live read and tells whether the hub answered.
    stream_info: Option<StreamInfo>,
    /// The parser for the next read of the stream, None while the messages are being read.
    parser: Option<Parser>,
    tail: Option<Tail>,
    /// Something was heard that may have been stored.
    tail_wanted: bool,
    /// The stream sequence read up to, once the threads were read.
    stored_seq: Option<u64>,
    /// Whether reads of the stream after the first bring the tool calls of timeline records.
    timelines: bool,
    history: FuturesUnordered<HistoryRead>,
    history_handles: HashMap<ThreadId, AbortHandle>,
    decision: Option<LocalBoxFuture<'static, Result<String>>>,
    follow: Option<LocalBoxFuture<'static, Result<()>>>,
    /// When following the tool requests may start again.
    follow_at: Instant,
    colony: Option<LocalBoxFuture<'static, Result<Snapshot>>>,
}

impl Feed {
    /// Follow the ants traffic on `client`, to read the stream from the window `since` on: the status events, and what
    /// the stream stores or sources from a leaf's outbox ([`TRAFFIC`]).
    pub async fn new(client: async_nats::Client, js: jetstream::Context, since: Duration) -> Result<Self> {
        let traffic = relayed::subscribe_all(&client, TRAFFIC).await.context("following ants traffic")?;
        let (updates, updated) = mpsc::unbounded_channel();
        Ok(Self {
            client,
            js,
            since,
            traffic,
            updates,
            updated,
            rereads: tokio::time::interval(REREAD),
            colonies: tokio::time::interval(COLONY_EVERY),
            keyring: None,
            behalf: None,
            _following: None,
            stream_info: None,
            parser: Some(Parser::default()),
            tail: None,
            tail_wanted: true,
            stored_seq: None,
            timelines: false,
            history: FuturesUnordered::new(),
            history_handles: HashMap::new(),
            decision: None,
            follow: None,
            follow_at: Instant::now(),
            colony: None,
        })
    }

    /// Have reads of the stream after the first bring the tool calls and ends with no reply stored on timelines, as
    /// entries of kind tool and no reply, and the first the ends only (`tail`).
    pub fn with_timelines(mut self) -> Self {
        self.timelines = true;
        self
    }

    /// Open sealed messages between two humans with `keyring`.
    pub fn opening(mut self, keyring: Option<Arc<crate::people::sealed::Keyring>>) -> Self {
        self.parser = Some(Parser::opening(keyring.clone()).checking(self.behalf.clone()));
        self.keyring = keyring;
        self
    }

    /// Check the `on_behalf_of` of an assistant's messages with `behalf`, kept fresh while the feed lives.
    pub fn checking(mut self, behalf: Arc<crate::people::behalf::Checker>) -> Self {
        self.parser = Some(Parser::opening(self.keyring.clone()).checking(Some(behalf.clone())));
        self._following = Some(behalf.follow());
        self.behalf = Some(behalf);
        self
    }

    /// What checks the `on_behalf_of` of an assistant's messages, if anything.
    pub fn behalf(&self) -> Option<Arc<crate::people::behalf::Checker>> {
        self.behalf.clone()
    }

    /// What opens sealed messages, if anything.
    pub fn keyring(&self) -> Option<Arc<crate::people::sealed::Keyring>> {
        self.keyring.clone()
    }

    pub fn js(&self) -> &jetstream::Context {
        &self.js
    }

    /// Whether the client is connected to its server. Through a leaf node, stream info checks the hub beyond it.
    pub fn connected(&self) -> bool {
        self.client.connection_state() == Connection::Connected
    }

    /// The next thing read or heard. Cancel-safe, so it can race the terminal's keys; awaiting it again picks up
    /// where it left off.
    pub async fn next(&mut self) -> Event {
        loop {
            let connected = self.connected();
            if connected && self.tail_wanted && self.parser.is_some() && self.stream_info.is_none() {
                self.tail_wanted = false;
                let js = self.js.clone();
                self.stream_info = Some(async move { last_sequence(&js).await }.boxed_local());
            }
            if connected && self.follow.is_none() && Instant::now() >= self.follow_at {
                self.follow_tools();
                return Event::Following;
            }
            tokio::select! {
                Some(msg) = self.traffic.next() => {
                    if let Some(event) = self.heard(&msg) {
                        return Event::Status(event);
                    }
                }
                Some(update) = self.updated.recv() => return Event::Approval(update),
                _ = self.rereads.tick() => self.tail_wanted = true,
                _ = self.colonies.tick() => self.read_colony(),
                info = maybe(&mut self.stream_info) => {
                    self.stream_info = None;
                    match info {
                        Ok(last) => {
                            let parser = self.parser.take().expect("stream info starts with a parser ready");
                            self.tail = Some(read_tail(
                                self.js.clone(), parser, last, self.stored_seq, self.since, self.timelines,
                            ));
                            return Event::HubReached(Ok(()));
                        }
                        Err(error) => {
                            let answered = matches!(error.kind(), jetstream::context::GetStreamErrorKind::JetStream(_));
                            let error = anyhow::Error::from(error).context("opening the ANTS stream");
                            return if answered {
                                Event::HubReached(Err(error))
                            } else if bus::unanswered(&error) {
                                Event::HubUnanswered
                            } else {
                                Event::Stored(Err(error))
                            };
                        }
                    }
                }
                (parser, read) = maybe(&mut self.tail) => {
                    self.tail = None;
                    self.parser = Some(parser);
                    let read = read.map(|(entries, last)| {
                        self.stored_seq = Some(self.stored_seq.unwrap_or_default().max(last));
                        entries
                    });
                    return Event::Stored(read);
                }
                Some(read) = self.history.next() => {
                    if let Some((thread, read)) = read {
                        self.history_handles.remove(&thread);
                        return Event::History(thread, read);
                    }
                }
                outcome = maybe(&mut self.decision) => {
                    self.decision = None;
                    return Event::Decided(outcome);
                }
                followed = maybe(&mut self.follow) => {
                    self.follow = None;
                    self.follow_at = Instant::now() + REREAD;
                    return Event::FollowEnded(followed);
                }
                read = maybe(&mut self.colony) => {
                    self.colony = None;
                    return Event::Colony(read);
                }
            }
        }
    }

    /// Take in `msg`, heard on the ants traffic: a status event, or else a hint that the stream has more to read.
    fn heard(&mut self, msg: &async_nats::Message) -> Option<StatusEvent> {
        if ants_proto::subject::is_status(&msg.subject) {
            ants_client::requests::status_on(&msg.subject, &msg.payload)
        } else {
            self.tail_wanted = true;
            None
        }
    }

    /// Follow the tool requests, sending their updates to `updated`.
    fn follow_tools(&mut self) {
        let (client, js, updates) = (self.client.clone(), self.js.clone(), self.updates.clone());
        let follow = async move {
            tools::follow(&client, &js, |update| {
                let _ = updates.send(update.clone());
                Ok(())
            })
            .await
        };
        self.follow = Some(follow.boxed_local());
    }

    fn read_colony(&mut self) {
        if self.colony.is_none() {
            let js = self.js.clone();
            self.colony = Some(async move { colony_snapshot(colony::read(&js)).await }.boxed_local());
        }
    }

    /// Read the history of `thread`, replacing only an older read of that same thread; with `tools`, with the tool
    /// calls its ants stored on their timelines ([`thread::history`]).
    pub fn load_history(&mut self, thread: ThreadId, tools: bool) {
        if let Some(old) = self.history_handles.remove(&thread) {
            old.abort();
        }
        let (handle, registration) = AbortHandle::new_pair();
        self.history_handles.insert(thread.clone(), handle);
        let (js, parser) = (self.js.clone(), Parser::opening(self.keyring.clone()).checking(self.behalf.clone()));
        let read = async move {
            let activity = if tools { thread::Activity::Calls } else { thread::Activity::None };
            let read = thread::history_with(&js, &thread, None, activity, parser).await;
            (thread, read)
        }
        .boxed_local();
        self.history.push(async move { Abortable::new(read, registration).await.ok() }.boxed_local());
    }

    /// Store `verdict` on `request` by `by`, the first decision winning, as `ants tools approve` and `reject` do.
    pub fn decide(&mut self, request: ApprovalRequest, verdict: Verdict, by: UserId) {
        self.decision = Some(decide(self.js.clone(), request, verdict, by).boxed_local());
    }

    /// Allow each of `requests` once by `by`, in turn, in the one decision slot: the first decision winning per
    /// request, one outcome for them all ([`Event::Decided`]).
    pub fn allow_all(&mut self, requests: Vec<ApprovalRequest>, by: UserId) {
        self.decision = Some(allow_all(self.js.clone(), requests, by).boxed_local());
    }

    /// Read again what may have missed changes: the stream, the tool requests and the colony.
    pub fn refresh(&mut self) {
        self.follow = None;
        self.follow_at = Instant::now();
        self.tail_wanted = true;
        self.colony = None;
        self.read_colony();
    }
}
