//! What ants serves its providers: wake requests ([`ants_proto::provider::method::WAKE`]), each a message to the ant
//! from its provider. The ant's daemon sends it as the ant, to the ant itself, marked with the provider's name
//! ([`Envelope::provider`]): on the thread the request names, which must be one the ant has a session for, else on a
//! new one. A request's id is remembered for [`WAKE_DEDUP`] in [`ants_proto::ATTEMPTS_BUCKET`], so a repeat sends
//! nothing and names the same thread, across restarts and the machines serving the ant. The message carries a fresh
//! turn budget, so it spends none of its thread's turns; it renews no spending allowance, and an ant is woken at most
//! [`WAKES_PER_HOUR`] times an hour. A request replacing an earlier one withdraws that one's message first, and a
//! watcher's wake names the message only when the withdrawal won ([`ants_proto::WatchWake::replaces`]).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use ants_proto::provider::{BoxFuture, Host, MAX_WAKE_TEXT, RpcError, WAKE_DEDUP, WakeRequest, Woken};
use ants_proto::{Envelope, MAX_WATCH_OUTPUT, MessageMark, ThreadId, UserId, WatchWake};
use async_nats::jetstream;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::definition::ANTS;
use crate::mcp::Outbox;
use crate::pool::SessionStore;
use crate::records::direct_kv::{DirectKv, Lookup};
use crate::records::owners::Owners;
use crate::sync::MutexExt as _;
use crate::tasks::dispatch::{AttemptWake, wake_attempt};
use crate::tasks::wake_progress::{Progress, Stage};

/// The most wake requests that wake an ant within an hour; repeats of one already sent do not count.
pub const WAKES_PER_HOUR: usize = 60;

const HOUR: Duration = Duration::from_hours(1);

/// The ants a process serves, each with what wakes it ([`serve`]); clones share them.
#[derive(Clone, Default)]
pub struct Wakers(Arc<Mutex<BTreeMap<UserId, Arc<Waker>>>>);

/// What ants serves a provider: wake requests for the ants of the process that have it as their provider.
pub struct Ants {
    /// The provider's name, once connected.
    name: OnceLock<String>,
    served: Wakers,
}

impl Ants {
    /// Wake requests for the ants `served` lists.
    pub fn new(served: Wakers) -> Self {
        Self { name: OnceLock::new(), served }
    }

    /// Take the provider, connected, as named `name`.
    pub fn named(&self, name: &str) {
        let _ = self.name.set(name.to_owned());
    }
}

impl Host for Ants {
    fn wake(&self, request: WakeRequest) -> BoxFuture<'_, Result<Woken, RpcError>> {
        Box::pin(async move {
            let Some(provider) = self.name.get() else {
                return Err(unavailable("the provider is not connected yet"));
            };
            let waker = self.served.0.locked().get(&request.ant).cloned();
            let Some(waker) = waker else {
                return Err(unavailable(&format!("ant {} is not served here", request.ant)));
            };
            waker.wake(provider, request).await
        })
    }
}

/// While it lives, the ant's daemon takes wake requests from the ant's provider, if it has one, and wakes the ant
/// itself ([`serve`]).
pub struct Serving {
    /// Where the waker is registered for the ant's provider; None for an ant with no provider.
    served: Option<Wakers>,
    waker: Arc<Waker>,
}

impl Serving {
    /// What ants wakes the ant with itself, within the same hourly cap as its provider's wakes.
    pub fn own(&self) -> OwnWakes {
        OwnWakes(self.waker.clone())
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        let Some(served) = &self.served else { return };
        let mut served = served.0.locked();
        if served.get(&self.waker.ant).is_some_and(|w| Arc::ptr_eq(w, &self.waker)) {
            served.remove(&self.waker.ant);
        }
    }
}

/// Take the wake requests of `ant`'s provider among `providers`, if it has one, with what its daemon serves it with: the
/// outbox it sends as the ant through, its sessions, and `marks`, its keys of [`ants_proto::ATTEMPTS_BUCKET`]; and
/// wake the ant as ants itself ([`Serving::own`]), provider or none.
pub async fn serve(
    providers: &super::Providers,
    ant: &UserId,
    js: &jetstream::Context,
    outbox: Outbox,
    sessions: SessionStore,
    marks: DirectKv,
) -> Serving {
    let provider = providers.of(ant).await;
    let name = provider.as_ref().map(ants_proto::provider::Connected::name);
    let waker = Arc::new(Waker::new(ant.clone(), name, outbox, sessions, marks, Owners::new(js.clone())));
    if provider.is_none() {
        return Serving { served: None, waker };
    }
    register(providers.wakers(), waker)
}

fn register(served: &Wakers, waker: Arc<Waker>) -> Serving {
    served.0.locked().insert(waker.ant.clone(), waker.clone());
    Serving { served: Some(served.clone()), waker }
}

/// What ants wakes an ant with itself: a message from the ant to itself named `ants` ([`Envelope::provider`]), with
/// a fresh turn budget, counted in the same hourly cap as its provider's wakes; clones share it.
#[derive(Clone)]
pub struct OwnWakes(Arc<Waker>);

impl OwnWakes {
    /// When the wake with this id was last recorded, once it is known sent: its record says so, or its message was
    /// taken up, as when the record of the send failed after the publish. None while it is not, or once the record is
    /// gone.
    pub(crate) async fn sent_at(&self, id: &str) -> Result<Option<SystemTime>, RpcError> {
        let waker = &self.0;
        let Some((mark, at)) = waker.read_mark(&mark_key(&waker.ant, ANTS, id)).await?.0 else { return Ok(None) };
        if mark.sent {
            return Ok(Some(at));
        }
        let message_key = ants_proto::message_mark_key(&waker.ant, &mark.message);
        Ok(waker.marks.get(&message_key).await.map_err(storing)?.map(|_| at))
    }

    /// Whether a sent own wake was withdrawn without being taken up; a retry can use a fresh id.
    pub(crate) async fn withdrawn(&self, id: &str) -> Result<bool, RpcError> {
        let waker = &self.0;
        let Some(mark) = waker.mark(&mark_key(&waker.ant, ANTS, id)).await?.0 else { return Ok(false) };
        let message_key = ants_proto::message_mark_key(&waker.ant, &mark.message);
        let Some(value) = waker.marks.get(&message_key).await.map_err(storing)? else { return Ok(false) };
        let message: MessageMark = serde_json::from_slice(&value).map_err(|e| storing(e.into()))?;
        Ok(matches!(message, MessageMark::Withdrawn { .. }))
    }

    /// The message reserved for an own wake, including one whose send is still being retried.
    pub(crate) async fn message(&self, id: &str) -> Result<Option<Uuid>, RpcError> {
        let waker = &self.0;
        let (mark, _) = waker.mark(&mark_key(&waker.ant, ANTS, id)).await?;
        Ok(mark.map(|mark| mark.message))
    }

    /// Whether the ant took up a message of any of its own wakes, even if it later finished or is retrying.
    pub(crate) async fn message_taken_up(&self, message: Uuid) -> Result<bool, RpcError> {
        let waker = &self.0;
        let key = ants_proto::message_mark_key(&waker.ant, &message);
        let Some(value) = waker.marks.get(&key).await.map_err(storing)? else { return Ok(false) };
        let mark: MessageMark = serde_json::from_slice(&value).map_err(|e| storing(e.into()))?;
        Ok(matches!(mark, MessageMark::Started { .. } | MessageMark::Retrying { .. } | MessageMark::Finished { .. }))
    }

    /// Wake the ant with `text` on `thread`, which may be one it holds no session of yet, a new one: the thread the
    /// wake went to. `id` makes it idempotent as a provider's request id does, across restarts and the machines
    /// serving the ant: a repeat within [`WAKE_DEDUP`] sends nothing and names the thread of the first.
    pub async fn wake(&self, id: &str, thread: ThreadId, text: &str) -> Result<ThreadId, RpcError> {
        self.wake_replacing(id, thread, text, None).await
    }

    /// [`OwnWakes::wake`], withdrawing first the message of the own wake `replaces`, if any, while it still waits in
    /// the ant's queue, as a wait's wake replaces its earlier one.
    pub async fn wake_replacing(
        &self,
        id: &str,
        thread: ThreadId,
        text: &str,
        replaces: Option<&str>,
    ) -> Result<ThreadId, RpcError> {
        self.wake_replacing_outcome(id, thread, text, replaces).await.map(|(thread, _)| thread)
    }

    /// As [`Self::wake_replacing`], also reporting whether the earlier message was still waiting.
    pub(crate) async fn wake_replacing_outcome(
        &self,
        id: &str,
        thread: ThreadId,
        text: &str,
        replaces: Option<&str>,
    ) -> Result<(ThreadId, Option<Replaced>), RpcError> {
        let wait_wake = is_wait_wake(id);
        let publishing = if wait_wake {
            Some(self.0.begin_wait_publish(id).ok_or_else(|| unavailable("the wait wake publish is in progress"))?)
        } else {
            None
        };
        let request = WakeRequest {
            ant: self.0.ant.clone(),
            thread: Some(thread),
            text: text.to_owned(),
            id: id.to_owned(),
            replaces: replaces.map(str::to_owned),
            watcher: None,
        };
        if wake_attempt(id).is_some() {
            self.progress().discover(id).await;
        }
        let woken = self.0.wake_as(ANTS, request, false).await;
        // Let the wake monitor acquire the publish guard when the interruption receipt wakes it.
        drop(publishing);
        if woken.is_err()
            && wait_wake
            && let Ok((Some((mark, _)), _)) = self.0.read_mark(&mark_key(&self.0.ant, ANTS, id)).await
            && !mark.sent
        {
            self.progress().note(id, Stage::Interrupted, chrono::Utc::now()).await;
        }
        woken.map(|(woken, replaced)| (woken.thread, replaced))
    }

    /// Withdraw an own wake still queued, without sending another wake; a wake already taken up is left alone.
    pub(crate) async fn withdraw_own(&self, id: &str) -> Result<Replaced, RpcError> {
        self.0.withdraw(ANTS, id).await.ok_or_else(|| unavailable("the own wake could not be withdrawn"))
    }

    pub(crate) fn progress(&self) -> Progress {
        self.0.progress.clone()
    }

    pub(crate) fn wait_publish_active(&self, id: &str) -> bool {
        self.0.publishing_waits.locked().contains(id)
    }

    /// Retry a confirmed absent envelope within the stream's deduplication window. Claim the retry only at the
    /// point of publishing. Return whether reconciliation is complete, with transient read failures returned as
    /// errors.
    pub(crate) async fn recover_wait(
        &self,
        id: &str,
        thread: ThreadId,
        text: &str,
        replaces: Option<&str>,
        (js, reading): (&jetstream::Context, crate::stream::reading::Reading),
        claim_retry: impl AsyncFnOnce() -> anyhow::Result<bool>,
    ) -> Result<bool, RpcError> {
        let Some(_publishing) = self.0.begin_wait_publish(id) else { return Ok(false) };
        let key = mark_key(&self.0.ant, ANTS, id);
        let (mark, _) = self.0.read_mark(&key).await?;
        let request = WakeRequest {
            ant: self.0.ant.clone(),
            thread: Some(thread.clone()),
            text: text.to_owned(),
            id: id.to_owned(),
            replaces: replaces.map(str::to_owned),
            watcher: None,
        };
        let Some((mark, stored_at)) = mark else {
            if self.progress().get(id).await.map_err(storing)?.is_some_and(|wake| {
                wake.queued_at.is_some() || wake.delivered_at.is_some() || wake.admitted_at.is_some()
            }) {
                return Ok(true);
            }
            if claim_retry().await.map_err(storing)? {
                self.0.wake_as(ANTS, request, false).await?;
                return Ok(true);
            }
            return Ok(false);
        };
        let recent = mark.message.get_timestamp().is_some_and(|at| {
            let (secs, nanos) = at.to_unix();
            let made = SystemTime::UNIX_EPOCH + Duration::new(secs, nanos);
            SystemTime::now().duration_since(made).is_ok_and(|age| age < crate::bus::DUPLICATE_WINDOW / 2)
        });
        if !recent || mark.thread != thread {
            return Ok(true);
        }
        let message_key = ants_proto::message_mark_key(&self.0.ant, &mark.message);
        if self.0.marks.get(&message_key).await.map_err(storing)?.is_some() {
            return Ok(true);
        }
        // An unsent mark was stored before any publish. A sent mark may have been updated after the publish.
        let since = if mark.sent { stored_at - Duration::from_mins(1) } else { stored_at };
        let stored = tokio::time::timeout(
            Duration::from_secs(10),
            crate::stream::reading::task_wake_stored(js, reading, &self.0.ant, since, mark.message),
        )
        .await
        .map_err(|_| unavailable("timed out verifying the original wake"))?
        .map_err(storing)?;
        if let Some(at) = stored {
            self.progress().note(id, Stage::Queued, at.into()).await;
            return Ok(true);
        }
        if mark.sent {
            // An accepted wake may still be in the leaf outbox.
            return Ok(true);
        }
        // A delivery can have reached the inbox while the stream read was underway.
        if self.0.marks.get(message_key).await.map_err(storing)?.is_some()
            || self
                .progress()
                .get(id)
                .await
                .map_err(storing)?
                .is_some_and(|wake| wake.delivered_at.is_some() || wake.admitted_at.is_some())
        {
            return Ok(true);
        }
        if claim_retry().await.map_err(storing)? {
            self.0.send(ANTS, &key, mark, &request).await?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Whether a new wake would be within [`WAKES_PER_HOUR`] now.
    pub fn has_room(&self) -> bool {
        self.0.has_room()
    }

    /// The own wakes of `ant` apart from a daemon's [`Serving`], as a test of crate `ants` makes them: sending through
    /// `outbox`, its sessions in `sessions` and its marks in `marks`.
    pub fn of(ant: &UserId, js: &jetstream::Context, outbox: Outbox, sessions: SessionStore, marks: DirectKv) -> Self {
        Self(Arc::new(Waker::new(ant.clone(), None, outbox, sessions, marks, Owners::new(js.clone()))))
    }
}

/// What wakes one ant.
struct Waker {
    ant: UserId,
    /// The name of the ant's provider, the one provider that wakes it; None for an ant with no provider.
    provider: Option<String>,
    outbox: Outbox,
    sessions: SessionStore,
    marks: DirectKv,
    progress: Progress,
    owners: Owners,
    /// Wait publishes whose local publisher has yet to finish.
    publishing_waits: Mutex<BTreeSet<String>>,
    /// When the ant was woken within the last hour.
    woken: Mutex<VecDeque<Instant>>,
}

struct WaitPublish<'a> {
    active: &'a Mutex<BTreeSet<String>>,
    id: &'a str,
}

impl Drop for WaitPublish<'_> {
    fn drop(&mut self) {
        self.active.locked().remove(self.id);
    }
}

fn is_wait_wake(id: &str) -> bool {
    wake_attempt(id).is_some_and(|(_, _, what)| matches!(what, AttemptWake::Wait { .. } | AttemptWake::Input { .. }))
}

/// A wake request's record in [`ants_proto::ATTEMPTS_BUCKET`], under [`mark_key`].
#[derive(Debug, Serialize, Deserialize)]
struct Mark {
    thread: ThreadId,
    /// The id of its message ([`Envelope::id`]).
    message: Uuid,
    /// Whether the message was stored: until it is, a repeat of the request sends it again, under the same id.
    sent: bool,
    /// What withdrawing the message of the request it replaces did, once tried, so a repeat sends the same message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replaced: Option<Replaced>,
}

/// What became of the message of the request a wake request replaces ([`WakeRequest::replaces`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum Replaced {
    /// This daemon withdrew it, message `message`, from the ant's queue before the ant took it up.
    Withdrawn { message: Uuid },
    /// It goes on: taken up already, withdrawn by someone else, or no message of the provider's known.
    Kept,
}

impl Waker {
    fn new<'a>(
        ant: UserId,
        provider: impl Into<Option<&'a str>>,
        outbox: Outbox,
        sessions: SessionStore,
        marks: DirectKv,
        owners: Owners,
    ) -> Self {
        let provider = provider.into().map(str::to_owned);
        let progress = Progress::new(marks.clone(), ant.clone());
        Self {
            ant,
            provider,
            outbox,
            sessions,
            marks,
            progress,
            owners,
            publishing_waits: Mutex::default(),
            woken: Mutex::default(),
        }
    }

    fn begin_wait_publish<'a>(&'a self, id: &'a str) -> Option<WaitPublish<'a>> {
        self.publishing_waits.locked().insert(id.to_owned()).then(|| WaitPublish { active: &self.publishing_waits, id })
    }

    /// Wake the ant as `provider` asks with `request`.
    async fn wake(&self, provider: &str, request: WakeRequest) -> Result<Woken, RpcError> {
        if self.provider.as_deref() != Some(provider) {
            return Err(invalid(&format!("ant {} has another provider than {provider}", self.ant)));
        }
        self.wake_as(provider, request, true).await.map(|(woken, _)| woken)
    }

    /// Wake the ant as `by`, a provider or [`ANTS`], with `request`, checking that a thread it names is one the ant
    /// has a session for when `known_thread`.
    async fn wake_as(
        &self,
        by: &str,
        request: WakeRequest,
        known_thread: bool,
    ) -> Result<(Woken, Option<Replaced>), RpcError> {
        if request.id.is_empty() {
            return Err(invalid("a wake request needs an id"));
        }
        if request.text.trim().is_empty() {
            return Err(invalid("a wake request needs a text"));
        }
        if request.text.len() > MAX_WAKE_TEXT {
            return Err(invalid(&format!("the text of a wake request is limited to {MAX_WAKE_TEXT} bytes")));
        }
        if let Some(watcher) = &request.watcher {
            check_watcher(watcher)?;
        }
        let key = mark_key(&self.ant, by, &request.id);
        // A second try finds the mark of a request with the same id that took the key meanwhile.
        for _ in 0..2 {
            let (mark, last) = self.mark(&key).await?;
            if let Some(mark) = mark {
                if by == ANTS && !mark.sent && is_wait_wake(&request.id) {
                    return Err(unavailable("the prior wait wake publish is awaiting reconciliation"));
                }
                return self.send(by, &key, mark, &request).await;
            }
            if let Some(thread) = request.thread.as_ref().filter(|_| known_thread) {
                self.check_thread(thread).await?;
            }
            self.count()?;
            let thread = request.thread.clone().unwrap_or_else(ThreadId::generate);
            let mark = Mark { thread, message: Uuid::now_v7(), sent: false, replaced: None };
            let value = serde_json::to_vec(&mark).map_err(|e| RpcError::internal(&e.to_string()))?;
            if self.marks.update(&key, value, last).await.map_err(storing)? {
                return self.send(by, &key, mark, &request).await;
            }
        }
        Err(unavailable("the request's record kept changing"))
    }

    /// The mark under `key`, unless older than [`WAKE_DEDUP`], and the stream sequence of the key's last message.
    async fn mark(&self, key: &str) -> Result<(Option<Mark>, u64), RpcError> {
        let (mark, last) = self.read_mark(key).await?;
        let recent = mark.and_then(|(mark, at)| {
            (SystemTime::now().duration_since(at).unwrap_or_default() < WAKE_DEDUP).then_some(mark)
        });
        Ok((recent, last))
    }

    async fn read_mark(&self, key: &str) -> Result<(Option<(Mark, SystemTime)>, u64), RpcError> {
        let (found, last, stored) = self.marks.lookup_stored(key).await.map_err(storing)?;
        let value = match found {
            Lookup::Value(value) => value,
            Lookup::NoValue => return Ok((None, last)),
            Lookup::NoBucket => return Err(unavailable("the attempts bucket is missing")),
        };
        let stored = stored.ok_or_else(|| unavailable("the original wake mark has no stored timestamp"))?;
        let mark = serde_json::from_slice(&value).map_err(|e| storing(e.into()))?;
        Ok((Some((mark, stored)), last))
    }

    /// Refuse `thread` unless the ant has a session for it.
    async fn check_thread(&self, thread: &ThreadId) -> Result<(), RpcError> {
        match self.sessions.get(thread).await {
            Ok(Some(_)) => Ok(()),
            Ok(None) => Err(RpcError::new(
                RpcError::UNKNOWN_THREAD,
                format!("thread {thread} is no thread of ant {}", self.ant),
            )),
            Err(e) => Err(storing(e)),
        }
    }

    /// Whether a new wake would be within [`WAKES_PER_HOUR`] now.
    fn has_room(&self) -> bool {
        let now = Instant::now();
        self.woken.locked().iter().filter(|at| now.duration_since(**at) < HOUR).count() < WAKES_PER_HOUR
    }

    /// Count a wake against [`WAKES_PER_HOUR`], refusing it past them.
    fn count(&self) -> Result<(), RpcError> {
        let now = Instant::now();
        let mut woken = self.woken.locked();
        while woken.front().is_some_and(|at| now.duration_since(*at) >= HOUR) {
            woken.pop_front();
        }
        if woken.len() >= WAKES_PER_HOUR {
            return Err(unavailable(&format!("ant {} was woken {WAKES_PER_HOUR} times within the hour", self.ant)));
        }
        woken.push_back(now);
        Ok(())
    }

    /// Send the message of `mark`, the request's of `by` under `key`, unless it was sent, and record it sent: after
    /// withdrawing the message of the request it replaces, unless a try before did, the outcome recorded with it.
    async fn send(
        &self,
        by: &str,
        key: &str,
        mut mark: Mark,
        request: &WakeRequest,
    ) -> Result<(Woken, Option<Replaced>), RpcError> {
        let thread = mark.thread.clone();
        if mark.sent {
            return Ok((Woken { thread }, mark.replaced));
        }
        let mut replaced = mark.replaced;
        if let (None, Some(earlier)) = (replaced, &request.replaces) {
            replaced = self.withdraw(by, earlier).await;
            if replaced.is_some() {
                mark.replaced = replaced;
                if let Err(e) = self.put_mark(key, &mark).await {
                    tracing::warn!(%thread, error = e.message, "recording the replaced wake");
                }
            }
        }
        let watcher = request.watcher.clone().map(|watcher| WatchWake {
            replaces: match replaced {
                Some(Replaced::Withdrawn { message }) => Some(message),
                Some(Replaced::Kept) | None => None,
            },
            ..watcher
        });
        let owner = match &request.thread {
            Some(thread) => self.owners.recorded(thread, &self.ant).await.unwrap_or_else(|e| {
                tracing::warn!(%thread, error = format!("{e:#}"), "reading the thread's owner for a wake");
                None
            }),
            None => None,
        };
        let envelope = Envelope::on_thread(thread.clone(), self.ant.clone(), self.ant.clone(), request.text.clone())
            .with_owner(owner)
            .woken_by(by)
            .waking(request.id.clone())
            .watching(watcher);
        // Under the mark's id, the stream drops it as a duplicate if an earlier try stored it.
        let envelope = Envelope { id: mark.message, ..envelope };
        (self.outbox)(envelope).await.map_err(|e| unavailable(&format!("sending the wake: {e:#}")))?;
        tracing::info!(%thread, provider = by, id = request.id, "woke the ant");
        crate::monitoring::metrics::ant(&self.ant).woken();
        if let Err(e) = self.put_mark(key, &Mark { sent: true, ..mark }).await {
            tracing::warn!(%thread, error = e.message, "recording the wake sent");
        }
        // Queued is evidence the stream holds the wake, so it follows the send: stamped before, a failed publish
        // would look queued to recovery. A daemon stopping in between leaves the stamp to delivery or recovery,
        // which date it from the stream.
        if by == ANTS && crate::tasks::dispatch::wake_attempt(&request.id).is_some() {
            self.progress.note(&request.id, Stage::Queued, chrono::Utc::now()).await;
        }
        Ok((Woken { thread }, replaced))
    }

    async fn put_mark(&self, key: &str, mark: &Mark) -> Result<(), RpcError> {
        let value = serde_json::to_vec(mark).map_err(|e| RpcError::internal(&e.to_string()))?;
        self.marks.put(key, value).await.map_err(storing)
    }
}

impl Waker {
    /// Withdraw the message of `by`'s wake request `id` while it waits in the ant's queue, as a later wake replacing
    /// it is about to be sent: one taken up already goes on. Withdrawn only when this daemon's mark won (or, on a
    /// repeat, had won: the mark it put is found); none when it could not tell.
    async fn withdraw(&self, by: &str, id: &str) -> Option<Replaced> {
        let key = mark_key(&self.ant, by, id);
        let earlier = match self.mark(&key).await {
            Ok((Some(mark), _)) if mark.sent => mark,
            Ok(_) => return Some(Replaced::Kept),
            Err(e) => {
                tracing::warn!(id, error = e.message, "reading the replaced wake");
                return None;
            }
        };
        let withdrawn = Replaced::Withdrawn { message: earlier.message };
        match crate::delivery::attempts::withdraw(&self.marks, &self.ant, &earlier.message, &self.ant, None).await {
            Ok(None) => {
                tracing::info!(thread = %earlier.thread, id, "withdrew the replaced wake");
                Some(withdrawn)
            }
            Ok(Some(MessageMark::Withdrawn { by, on_behalf_of: None, .. })) if by == self.ant => Some(withdrawn),
            Ok(Some(_)) => Some(Replaced::Kept),
            Err(e) => {
                tracing::warn!(id, error = format!("{e:#}"), "withdrawing the replaced wake");
                None
            }
        }
    }
}

/// Refuse a watcher's part of a wake request that is malformed or carries more output than a wake does.
fn check_watcher(watcher: &WatchWake) -> Result<(), RpcError> {
    if watcher.id.is_empty() || watcher.title.trim().is_empty() {
        return Err(invalid("a watcher's wake needs the watcher's id and title"));
    }
    if watcher.output.as_ref().is_some_and(|output| output.len() > MAX_WATCH_OUTPUT) {
        return Err(invalid(&format!("a watcher's output in a wake is limited to {MAX_WATCH_OUTPUT} bytes")));
    }
    if watcher.id.len() + watcher.title.len() > MAX_WAKE_TEXT {
        return Err(invalid(&format!("a watcher's id and title are limited to {MAX_WAKE_TEXT} bytes")));
    }
    Ok(())
}

/// Key in [`ants_proto::ATTEMPTS_BUCKET`] of the mark of `provider`'s wake request `id` for `ant`: under the ant's own
/// keys, the provider and id hashed into one token.
fn mark_key(ant: &UserId, provider: &str, id: &str) -> String {
    let named = [provider.as_bytes(), b"\0", id.as_bytes()].concat();
    let hash = ring::digest::digest(&ring::digest::SHA256, &named);
    format!("{ant}.wake.{}", data_encoding::HEXLOWER.encode(hash.as_ref()))
}

fn invalid(detail: &str) -> RpcError {
    RpcError::invalid_params(detail)
}

fn unavailable(why: &str) -> RpcError {
    RpcError::new(RpcError::UNAVAILABLE, format!("unavailable: {why}"))
}

fn storing(e: anyhow::Error) -> RpcError {
    unavailable(&format!("{e:#}"))
}

#[cfg(test)]
mod tests;
