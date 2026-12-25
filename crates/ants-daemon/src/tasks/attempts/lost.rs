//! The attempts of the ant that no daemon holds any more, ended as lost as a daemon starts serving the ant
//! (requirement ants-r0ilb.10): those this daemon's machine started, whose daemon is this one's predecessor, and
//! those of another machine whose daemon is gone, the ant taken over. The colony tells whether another daemon may
//! still be live ([`Before`]): when its entry, read before this daemon entered the colony, names another daemon run
//! on the attempt's machine, the attempt is left alone for a window ([`TAKEOVER_WINDOW`]) and ended only when that
//! daemon puts no entry within it, as a live daemon does every [`ants_proto::COLONY_HEARTBEAT`].
//!
//! Lost too is an attempt the dispatcher started whose wake never went: the attempt runs with no prompt, and the daemon
//! after finds it here. A running attempt (or one whose wait on background commands fired) ends lost, and the
//! dispatcher starts the task again on the same thread; one parked on background commands has its wait failed, the
//! harness running them being gone with its daemon, and the ant is woken saying so ([`super::super::waits`]). An
//! attempt parked on anything else keeps its wait, which is watched wherever the ant is served.
//!
//! An attempt its daemon's orderly stop cut ends interrupted rather than lost, and counts no miss
//! (docs/spec/tasks.md, Attempts): as its first stop begins (a stop request, Ctrl-C, SIGTERM, a config reload's drain,
//! the ant moved or leaving the machine), a daemon leaves a [`StopNote`] under the ant's own keys of
//! [`ants_proto::ATTEMPTS_BUCKET`], before the prompts in flight finish, so a kill past a service manager's stop timeout
//! still leaves it. The note names the attempts the stop cuts by their fences, the stream sequences of their starts in
//! the task log, rather than by a time, so no two clocks are compared and a note left before a later crash names no
//! attempt started since. It names only attempts the stopping daemon started or settled, or that the note it found
//! named: never one a crashed run left that it has not settled yet, whose crash still counts. The daemon after reads it as it starts, ends as interrupted the attempts it names, and
//! deletes it once they are settled. An unread prior note is never overwritten: separate evidence under each known
//! fence survives for the next daemon to read from the due list or, for a loss, from the live attempts in the task
//! log. An unanswered start is named by task and request as
//! well: the task log can still tell its fence when the keeper stores it after the stop read the queue. With no note,
//! as after a crash or a kill before any stop began, the attempt ends lost.
//!
//! Until this is settled, window included, the inbox holds back ants' own wakes of attempts at tasks ([`Settled`]): the
//! start wake of an attempt the daemon before held, redelivered to this one, finds that attempt still live until it is
//! ended here, and would prompt the ant for it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ants_proto::{
    Attempt, COLONY_BUCKET, COLONY_HEARTBEAT, COLONY_TTL, ColonyEntry, DueReason, Machine, TaskId, ThreadId, Uuid,
    WaitKind,
};
use async_nats::jetstream::{self, kv};
use chrono::{DateTime, Utc};
use futures::StreamExt as _;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use super::{Attempts, Held};
use crate::bus::relayed::GuardedKv as _;
use crate::records::direct_kv::{DirectKv, Entry, Lookup};

/// How long a daemon leaves the attempts of another live daemon, as the colony said when it started, before it ends
/// them as lost, unless that daemon puts its entry meanwhile: an entry's lifetime and a heartbeat more.
pub const TAKEOVER_WINDOW: Duration = COLONY_TTL.saturating_add(COLONY_HEARTBEAT);

/// The longest the inbox holds back a wake of an attempt for the attempts held as the daemon started to be settled
/// ([`Settled`]): the window, and as long again for the keeper's answers. Past it, the wake goes on as if settled.
pub const SETTLE_LONGEST: Duration = TAKEOVER_WINDOW.saturating_mul(2);

/// What a daemon leaves as its first orderly stop begins: the attempts its machine started before it are cut by the
/// stop, not lost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopNote {
    /// The machine of the daemon stopping, as its colony entry names it: for the log only, a fence naming one attempt
    /// wherever it started.
    pub machine: String,
    /// The daemon run stopping ([`ColonyEntry::instance`]).
    pub instance: String,
    /// When its stop began, by its clock: for the log only.
    pub at: DateTime<Utc>,
    /// The fences of the live attempts that daemon's machine started, as its stop began: those the stop cuts.
    pub fences: Vec<u64>,
    /// Fences known lost by a dead letter or session, never cut by a later orderly stop.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lost: Vec<u64>,
    /// Threads whose Gone event could not identify its attempt, so the next daemon can still find it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gone: Vec<GoneThread>,
    /// Starts asked but not answered when the stop collected its fences, which the keeper may still store.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending: Vec<Pending>,
}

/// A Gone event whose attempt could not yet be read; it cannot apply to an attempt started after it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct GoneThread {
    pub thread: ThreadId,
    pub at: DateTime<Utc>,
}

impl StopNote {
    fn merge_gone(&self, gone: &mut BTreeMap<ThreadId, DateTime<Utc>>) {
        for g in &self.gone {
            let at = gone.entry(g.thread.clone()).or_insert(g.at);
            *at = (*at).max(g.at);
        }
    }

    fn covers(
        &self,
        instance: &str,
        own: &BTreeSet<u64>,
        lost: &BTreeSet<u64>,
        gone: &BTreeMap<ThreadId, DateTime<Utc>>,
        pending: &BTreeSet<Pending>,
    ) -> bool {
        self.instance == instance
            && own.is_subset(&self.fences.iter().copied().collect())
            && lost.is_subset(&self.lost.iter().copied().collect())
            && gone.iter().all(|(thread, at)| self.gone.iter().any(|g| g.thread == *thread && g.at >= *at))
            && pending.is_subset(&self.pending.iter().cloned().collect())
    }
}

/// An unanswered start: its task's log can still name the fence for this exact request until it expires.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Pending {
    /// The task whose history names the request's attempt start.
    pub task: TaskId,
    /// The exact request the dispatcher asked of the keeper.
    pub request: Uuid,
    /// The keeper can store this request only before this time.
    pub expires: DateTime<Utc>,
}

/// The longest the first stop waits on each read for the live attempts its [`StopNote`] names: past it, the note
/// names those known, and an unread prior note is preserved rather than overwritten.
pub const STOP_NOTE_READ: Duration = Duration::from_secs(5);

/// The retry of a transient stop-note read or publish; reads at startup grow to this maximum.
const NOTE_AGAIN: Duration = Duration::from_millis(200);
const NOTE_LONGEST: Duration = Duration::from_secs(30);
const NOTE_PUTS: usize = 3;

/// The longest the first stop waits for the dispatcher's starts in flight ([`Starts`]): the longest the keeper is
/// asked one ([`ants_proto::TASKADM_WAIT`]) and a margin. An unanswered start is durably named by request, so it can
/// still be found if the keeper stores it after the stop read the queue.
pub const STARTS_WAIT: Duration = ants_proto::TASKADM_WAIT.saturating_add(Duration::from_secs(2));

/// How long the attempts' loop waits before reading the ant's due list again, as it starts, when the keeper failed
/// to tell it: it doubles up to [`READ_DUE_LONGEST`].
const READ_DUE_AGAIN: Duration = Duration::from_millis(500);
const READ_DUE_LONGEST: Duration = Duration::from_secs(30);

/// The attempts this daemon run's dispatcher starts, shared with its stop: each start in flight is waited for, as
/// long as the keeper is asked one ([`STARTS_WAIT`]); each fence started and each unanswered request is named by the
/// [`StopNote`], so no start the stop races goes unnamed, and none starts once the stop began.
#[derive(Clone, Default)]
pub struct Starts(Arc<StartsShared>);

#[derive(Default)]
struct StartsShared {
    stopping: std::sync::atomic::AtomicBool,
    in_flight: Mutex<usize>,
    idle: tokio::sync::Notify,
    fences: Mutex<BTreeSet<u64>>,
    pending: Mutex<BTreeMap<(TaskId, Uuid), DateTime<Utc>>>,
}

/// A start of an attempt in flight ([`Starts::begin`]), until dropped.
pub struct Start {
    starts: Starts,
    in_flight: bool,
    pending: Option<(TaskId, Uuid)>,
}

impl Starts {
    /// Begin starting an attempt: none once the stop began.
    pub fn begin(&self) -> Option<Start> {
        let mut in_flight = self.0.in_flight.lock().expect("the starts' lock");
        if self.0.stopping.load(std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        *in_flight += 1;
        Some(Start { starts: self.clone(), in_flight: true, pending: None })
    }

    /// Whether the stop began, so no new start or wake is taken.
    pub fn stopping(&self) -> bool {
        self.0.stopping.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Start no more attempts, then wait for those in flight: what this run started since is [`Starts::fences`].
    pub(crate) async fn stop(&self) {
        loop {
            let idle = self.0.idle.notified();
            {
                let in_flight = self.0.in_flight.lock().expect("the starts' lock");
                self.0.stopping.store(true, std::sync::atomic::Ordering::SeqCst);
                if *in_flight == 0 {
                    return;
                }
            }
            idle.await;
        }
    }

    fn fences(&self) -> Vec<u64> {
        self.0.fences.lock().expect("the starts' lock").iter().copied().collect()
    }

    fn owns(&self, held: &Held) -> bool {
        if self.0.fences.lock().expect("the starts' lock").contains(&held.fence) {
            return true;
        }
        let pending = self.0.pending.lock().expect("the starts' lock");
        held.history.events.iter().any(|(fence, event)| {
            *fence == held.fence
                && event.task == held.task().id
                && event.request.is_some_and(|request| pending.contains_key(&(event.task.clone(), request)))
                && matches!(&event.change, ants_proto::TaskChange::AttemptStarted { thread, .. } if *thread == held.thread)
        })
    }

    fn pending(&self) -> Vec<Pending> {
        self.0
            .pending
            .lock()
            .expect("the starts' lock")
            .iter()
            .map(|((task, request), expires)| Pending { task: task.clone(), request: *request, expires: *expires })
            .collect()
    }

    fn released(&self) {
        let mut in_flight = self.0.in_flight.lock().expect("the starts' lock");
        *in_flight -= 1;
        if *in_flight == 0 {
            self.0.idle.notify_waiters();
        }
    }
}

impl Start {
    /// The attempt of `fence` started.
    pub fn started(&self, fence: u64) {
        self.starts.0.fences.lock().expect("the starts' lock").insert(fence);
    }

    /// The keeper gave no answer: retain the request for the stop note, but no longer hold the stop for this ask.
    pub fn pending(&mut self, task: &TaskId, request: &ants_proto::TaskRequest) {
        self.track(task, request);
        if self.in_flight {
            self.starts.released();
            self.in_flight = false;
        }
    }

    /// Record the request while asking, so even an ask still in flight at the stop's bound leaves durable evidence.
    pub fn track(&mut self, task: &TaskId, request: &ants_proto::TaskRequest) {
        self.pending = Some((task.clone(), request.id));
        self.starts.0.pending.lock().expect("the starts' lock").insert((task.clone(), request.id), request.expires_at);
    }

    /// The keeper settled this start, with a fence or no attempt to wait for.
    pub fn settled(&mut self) {
        if let Some(key) = self.pending.take() {
            self.starts.0.pending.lock().expect("the starts' lock").remove(&key);
        }
    }
}

impl Drop for Start {
    fn drop(&mut self) {
        if self.in_flight {
            self.starts.released();
        }
    }
}

/// Where the daemon leaves its [`StopNote`], and the note the daemon before left.
#[derive(Default)]
pub struct StopNotes {
    /// The ant's keys of [`ants_proto::ATTEMPTS_BUCKET`]; none where it could not be opened.
    pub kv: Option<DirectKv>,
    /// The key of the ant's note ([`ants_proto::stop_note_key`]).
    pub key: String,
    /// This daemon's machine.
    pub machine: String,
    /// The note read as this daemon started, and its stream sequence; unknown until a failed read succeeds.
    pub before: Mutex<NoteRead>,
    /// Fences named by primary notes observed by this daemon, including ones a newer note no longer names.
    pub(super) primary: Mutex<BTreeSet<(u64, String)>>,
    /// The separate evidence read for fences when a prior note could not be read by a stopping daemon; absence can
    /// change while a takeover is retried.
    pub(super) fences: Mutex<BTreeMap<u64, Option<(StopNote, u64)>>>,
    /// Separate fences discoverable without the queue; none until this run has read their index.
    pub(super) indexed: Mutex<Option<BTreeSet<u64>>>,
    pub(super) index_write: tokio::sync::Mutex<()>,
    /// Fences whose loss this daemon knows, including the prior note and separate loss evidence.
    pub(super) lost: Mutex<BTreeSet<u64>>,
    /// Losses settled in this run, not to seed again from an older note that was already read.
    pub(super) settled_losses: Mutex<BTreeSet<u64>>,
    /// The task log is scanned once, then followed incrementally; failures are always retried.
    pub(super) losses_scanned: AtomicBool,
    pub(super) loss_scan: tokio::sync::Mutex<()>,
    /// The last task-log sequence and the live attempts whose own separate loss keys can be checked again.
    pub(super) loss_cursor: Mutex<Option<u64>>,
    pub(super) loss_candidates: Mutex<BTreeMap<TaskId, u64>>,
    pub(super) gone: Mutex<BTreeMap<ThreadId, DateTime<Utc>>>,
    /// Separate unanswered starts read for the tasks held, and requests already resolved by this daemon.
    pub(super) pending: Mutex<BTreeMap<TaskId, Vec<Pending>>>,
    pub(super) resolved: Mutex<BTreeSet<(TaskId, Uuid)>>,
    /// The primary note was unread when this stop collected its fences, even if a startup retry learns it later.
    pub(super) preserve: AtomicBool,
    #[cfg(test)]
    pub(super) faults: Arc<Mutex<NoteFaults>>,
}

#[derive(Default)]
pub enum NoteRead {
    #[default]
    Unread,
    Known(Option<(StopNote, u64)>),
}

impl NoteRead {
    fn known(&self) -> Option<&Option<(StopNote, u64)>> {
        match self {
            Self::Unread => None,
            Self::Known(note) => Some(note),
        }
    }
}

#[cfg(test)]
#[derive(Default)]
pub(super) struct NoteFaults {
    read: usize,
    put: usize,
    keys: BTreeMap<String, usize>,
}

fn loss_key(stop: &str, fence: u64) -> String {
    format!("{stop}.lost.{fence}")
}

fn gone_key(stop: &str, thread: &ThreadId) -> String {
    format!("{stop}.gone.{thread}")
}

/// Whether a durable loss competes with an orderly interruption of `attempt`: an exact loss fence or a Gone event
/// recorded after it started, separately or in the primary note. The keeper checks before committing an interruption.
pub(in crate::tasks) async fn loss_evidence(kv: &DirectKv, attempt: &Attempt) -> anyhow::Result<bool> {
    let stop = ants_proto::stop_note_key(&attempt.ant);
    match kv.lookup(loss_key(&stop, attempt.fence)).await? {
        Lookup::Value(value) => {
            let note = serde_json::from_slice::<StopNote>(&value)?;
            anyhow::ensure!(
                note.lost.contains(&attempt.fence),
                "the separate loss does not name fence {}",
                attempt.fence
            );
            return Ok(true);
        }
        Lookup::NoValue | Lookup::NoBucket => {}
    }
    match kv.lookup(gone_key(&stop, &attempt.thread)).await? {
        Lookup::Value(value) => {
            let gone = serde_json::from_slice::<GoneThread>(&value)?;
            anyhow::ensure!(gone.thread == attempt.thread, "the separate Gone event names another thread");
            if gone.at > attempt.started_at {
                return Ok(true);
            }
        }
        Lookup::NoValue | Lookup::NoBucket => {}
    }
    match kv.lookup(&stop).await? {
        Lookup::Value(value) => {
            let note = serde_json::from_slice::<StopNote>(&value)?;
            Ok(note.lost.contains(&attempt.fence)
                || note.gone.iter().any(|gone| gone.thread == attempt.thread && gone.at > attempt.started_at))
        }
        Lookup::NoValue | Lookup::NoBucket => Ok(false),
    }
}

impl StopNotes {
    /// The note of the ant of `ours` in `kv`, read before this daemon enters the colony.
    pub async fn read(kv: DirectKv, ours: &ColonyEntry) -> Self {
        let key = ants_proto::stop_note_key(&ours.ant);
        let stops = Self { kv: Some(kv), key, machine: ours.machine.clone(), ..Self::default() };
        if let Err(e) = stops.read_once().await {
            tracing::warn!(
                error = format!("{e:#}"),
                "reading the stop note the daemon before left; keeping it unknown"
            );
        }
        stops
    }

    pub(super) async fn read_once(&self) -> anyhow::Result<()> {
        let Some(kv) = &self.kv else { return Ok(()) };
        #[cfg(test)]
        let fault = {
            let mut faults = self.faults.lock().expect("the stop note faults' lock");
            let fault = faults.read > 0;
            faults.read = faults.read.saturating_sub(1);
            fault
        };
        #[cfg(test)]
        if fault {
            anyhow::bail!("503 reading stop note");
        }
        let (found, seq) = kv.lookup_last(&self.key).await?;
        let note = match found {
            Lookup::Value(value) => Some((serde_json::from_slice::<StopNote>(&value)?, seq)),
            Lookup::NoValue => None,
            Lookup::NoBucket => anyhow::bail!("no bucket for the stop note"),
        };
        if let Some((note, _)) = &note {
            self.lost.lock().expect("the lost fences' lock").extend(&note.lost);
            self.primary
                .lock()
                .expect("the primary stop fences' lock")
                .extend(note.fences.iter().map(|fence| (*fence, note.instance.clone())));
            for gone in &note.gone {
                self.remember_gone(&gone.thread, gone.at);
            }
        }
        let mut before = self.before.lock().expect("the stop note lock");
        *before = NoteRead::Known(note);
        Ok(())
    }

    async fn refresh(&self) -> bool {
        match super::super::read_again("the primary stop note during takeover", || self.read_once()).await {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(
                    error = format!("{e:#}"),
                    "refreshing the primary stop note; keeping the takeover for retry"
                );
                false
            }
        }
    }

    /// Keep a failed read unknown until it succeeds; never adopt attempts as lost while it is unknown.
    async fn before(&self) -> Option<(StopNote, u64)> {
        let mut again = NOTE_AGAIN;
        loop {
            match &*self.before.lock().expect("the stop note lock") {
                NoteRead::Known(note) => return note.clone(),
                NoteRead::Unread => {}
            }
            self.kv.as_ref()?;
            if let Err(e) = self.read_once().await {
                tracing::warn!(
                    ?again,
                    error = format!("{e:#}"),
                    "the stop note is still unread; trying again before settling attempts"
                );
                tokio::time::sleep(again).await;
                again = again.saturating_mul(2).min(NOTE_LONGEST);
            }
        }
    }

    /// The stop note if it was read, distinct from an unknown read to callers that may choose not to wait.
    pub fn known(&self) -> Option<(StopNote, u64)> {
        self.before.lock().expect("the stop note lock").known().cloned().flatten()
    }

    fn fence_key(&self, fence: u64) -> String {
        format!("{}.{fence}", self.key)
    }

    fn fences_key(&self) -> String {
        format!("{}.fences", self.key)
    }

    fn lost_key(&self, fence: u64) -> String {
        loss_key(&self.key, fence)
    }

    fn gone_key(&self, thread: &ThreadId) -> String {
        gone_key(&self.key, thread)
    }

    fn remember_gone(&self, thread: &ThreadId, at: DateTime<Utc>) {
        let mut gone = self.gone.lock().expect("the gone threads' lock");
        let known = gone.entry(thread.clone()).or_insert(at);
        *known = (*known).max(at);
    }

    fn gone_at(&self, thread: &ThreadId) -> Option<DateTime<Utc>> {
        self.gone.lock().expect("the gone threads' lock").get(thread).copied()
    }

    fn gone_list(&self) -> Vec<GoneThread> {
        self.gone
            .lock()
            .expect("the gone threads' lock")
            .iter()
            .map(|(thread, at)| GoneThread { thread: thread.clone(), at: *at })
            .collect()
    }

    async fn read_gone(&self, thread: &ThreadId) -> anyhow::Result<()> {
        let Some(kv) = &self.kv else { return Ok(()) };
        let (found, _) = kv.lookup_last(self.gone_key(thread)).await?;
        match found {
            Lookup::Value(value) => {
                let gone = serde_json::from_slice::<GoneThread>(&value)?;
                anyhow::ensure!(gone.thread == *thread, "the separate Gone event names another thread");
                self.remember_gone(thread, gone.at);
            }
            Lookup::NoValue => {}
            Lookup::NoBucket => anyhow::bail!("no bucket for the separate Gone event"),
        }
        Ok(())
    }

    async fn put_gone(&self, gone: &GoneThread) -> anyhow::Result<()> {
        let Some(kv) = &self.kv else { return Ok(()) };
        let key = self.gone_key(&gone.thread);
        let id = Uuid::now_v7().to_string();
        for try_number in 0..NOTE_PUTS {
            let (found, seq) = match kv.lookup_last(&key).await {
                Ok(found) => found,
                Err(e) if try_number + 1 < NOTE_PUTS => {
                    tracing::warn!(error = format!("{e:#}"), "reading a separate Gone event; trying again");
                    tokio::time::sleep(NOTE_AGAIN).await;
                    continue;
                }
                Err(e) => return Err(e),
            };
            match found {
                Lookup::Value(value) => {
                    let prior = serde_json::from_slice::<GoneThread>(&value)?;
                    anyhow::ensure!(prior.thread == gone.thread, "the separate Gone event names another thread");
                    if prior.at >= gone.at {
                        return Ok(());
                    }
                }
                Lookup::NoValue => {}
                Lookup::NoBucket => anyhow::bail!("no bucket for the separate Gone event"),
            }
            if self.put_fault() {
                if try_number + 1 == NOTE_PUTS {
                    anyhow::bail!("503 writing separate Gone event");
                }
            } else {
                match kv.update_as(&key, serde_json::to_vec(gone)?, seq, &format!("{id}-{seq}")).await {
                    Ok(true) => return Ok(()),
                    Ok(false) => {}
                    Err(e) if try_number + 1 == NOTE_PUTS => return Err(e),
                    Err(e) => tracing::warn!(error = format!("{e:#}"), "writing a separate Gone event; trying again"),
                }
            }
            if try_number + 1 < NOTE_PUTS {
                tokio::time::sleep(NOTE_AGAIN).await;
            }
        }
        anyhow::bail!("the separate Gone event kept changing")
    }

    async fn forget_gone(&self, thread: &ThreadId, through: DateTime<Utc>) {
        {
            let mut gone = self.gone.lock().expect("the gone threads' lock");
            if gone.get(thread).is_some_and(|at| *at <= through) {
                gone.remove(thread);
            }
        }
        let Some(kv) = &self.kv else { return };
        let key = self.gone_key(thread);
        if let Err(e) = async {
            let (found, seq) = kv.lookup_last(&key).await?;
            if let Lookup::Value(value) = found {
                let gone = serde_json::from_slice::<GoneThread>(&value)?;
                if gone.at <= through {
                    kv.delete_expecting(&key, seq, None).await?;
                }
            }
            Ok::<(), anyhow::Error>(())
        }
        .await
        {
            tracing::debug!(%thread, error = %e, "deleting a separate Gone event");
        }
        if let Err(e) = self.clear_primary_gone(thread, through, kv).await {
            tracing::debug!(%thread, error = %e, "clearing a Gone event from the primary stop note");
        }
    }

    async fn clear_primary_gone(&self, thread: &ThreadId, through: DateTime<Utc>, kv: &DirectKv) -> anyhow::Result<()> {
        let id = Uuid::now_v7().to_string();
        for try_number in 0..NOTE_PUTS {
            let (found, seq) = kv.lookup_last(&self.key).await?;
            let Lookup::Value(value) = found else { return Ok(()) };
            let mut note = serde_json::from_slice::<StopNote>(&value)?;
            if !note.gone.iter().any(|gone| gone.thread == *thread && gone.at <= through) {
                return Ok(());
            }
            note.gone.retain(|gone| gone.thread != *thread || gone.at > through);
            match kv.update_as(&self.key, serde_json::to_vec(&note)?, seq, &format!("{id}-{seq}")).await {
                Ok(true) => {
                    let (found, next) = kv.lookup_last(&self.key).await?;
                    let mut before = self.before.lock().expect("the stop note lock");
                    if let NoteRead::Known(Some((known, known_seq))) = &mut *before
                        && *known_seq == seq
                        && let Lookup::Value(value) = found
                        && serde_json::from_slice::<StopNote>(&value)? == note
                    {
                        *known = note;
                        *known_seq = next;
                    }
                    return Ok(());
                }
                Ok(false) => {}
                Err(e) if try_number + 1 == NOTE_PUTS => return Err(e),
                Err(e) => {
                    tracing::warn!(error = format!("{e:#}"), "clearing a Gone event from the stop note; trying again");
                }
            }
            if try_number + 1 < NOTE_PUTS {
                tokio::time::sleep(NOTE_AGAIN).await;
            }
        }
        anyhow::bail!("the stop note kept changing")
    }

    fn is_lost(&self, fence: u64) -> bool {
        self.lost.lock().expect("the lost fences' lock").contains(&fence)
    }

    fn pending_key(&self) -> String {
        format!("{}.request", self.key)
    }

    /// Read separate evidence for `fence` when the primary note does not name it. A failed read is never absence;
    /// a successful absence is refreshed on retry, as a stopping daemon can publish evidence after the first read.
    async fn read_fence(&self, fence: u64) -> anyhow::Result<()> {
        let Some(kv) = &self.kv else { return Ok(()) };
        if self.fences.lock().expect("the stop fences' lock").get(&fence).is_some_and(Option::is_some) {
            return Ok(());
        }
        let key = self.fence_key(fence);
        let (found, seq) = kv.lookup_last(&key).await?;
        let note = match found {
            Lookup::Value(value) => {
                let note = serde_json::from_slice::<StopNote>(&value)?;
                if !note.fences.contains(&fence) {
                    anyhow::bail!("the separate stop note does not name fence {fence}");
                }
                Some((note, seq))
            }
            Lookup::NoValue => None,
            Lookup::NoBucket => anyhow::bail!("no bucket for the separate stop note"),
        };
        self.fences
            .lock()
            .expect("the stop fences' lock")
            .entry(fence)
            .and_modify(|old| {
                if old.is_none() {
                    *old = note.clone();
                }
            })
            .or_insert(note);
        Ok(())
    }

    async fn fence(&self, fence: u64) {
        let mut again = NOTE_AGAIN;
        while let Err(e) = self.read_fence(fence).await {
            tracing::warn!(fence, ?again, error = format!("{e:#}"), "reading the separate stop note; trying again");
            tokio::time::sleep(again).await;
            again = again.saturating_mul(2).min(NOTE_LONGEST);
        }
    }

    fn named_fence(&self, fence: u64, instance: &str) -> bool {
        self.fences
            .lock()
            .expect("the stop fences' lock")
            .get(&fence)
            .and_then(Option::as_ref)
            .is_some_and(|(note, _)| note.instance != instance)
    }

    fn primary_fence(&self, fence: u64, instance: &str) -> bool {
        self.primary
            .lock()
            .expect("the primary stop fences' lock")
            .iter()
            .any(|(named, owner)| *named == fence && *owner != instance)
    }

    /// Keep a fence separately when the prior primary note is unread. Its key is never reused for another attempt;
    /// a later daemon reads it by the fence in the due list, without overwriting any older stop's evidence.
    async fn put_fence(&self, note: &StopNote, fence: u64) -> anyhow::Result<()> {
        let note =
            StopNote { fences: vec![fence], lost: Vec::new(), gone: Vec::new(), pending: Vec::new(), ..note.clone() };
        let value = serde_json::to_vec(&note)?;
        let key = self.fence_key(fence);
        self.put_separate(&key, value).await?;
        self.index_fence(fence, true).await
    }

    async fn read_index(&self, tasks: &DirectKv) -> anyhow::Result<()> {
        let Some(kv) = &self.kv else { return Ok(()) };
        let scan = self.scan_losses(tasks).await;
        let _write = self.index_write.lock().await;
        let (found, _) = kv.lookup_last(self.fences_key()).await?;
        let fences = match found {
            Lookup::Value(value) => match serde_json::from_slice::<BTreeSet<u64>>(&value) {
                Ok(fences) => fences,
                Err(e) => {
                    tracing::warn!(
                        error = format!("{e:#}"),
                        "the separate stop fence index is malformed; known fences can repair it"
                    );
                    BTreeSet::new()
                }
            },
            Lookup::NoValue => BTreeSet::new(),
            Lookup::NoBucket => anyhow::bail!("no bucket for the separate stop fence index"),
        };
        *self.indexed.lock().expect("the indexed stop fences' lock") = Some(fences);
        scan
    }

    async fn scan_losses(&self, tasks: &DirectKv) -> anyhow::Result<()> {
        let _scan = self.loss_scan.lock().await;
        if self.losses_scanned.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.discover_losses(tasks).await?;
        self.losses_scanned.store(true, Ordering::SeqCst);
        Ok(())
    }

    pub(super) async fn refresh_losses(&self, tasks: &DirectKv) {
        if self.kv.is_none() {
            return;
        }
        let _scan = self.loss_scan.lock().await;
        match self.discover_losses(tasks).await {
            Ok(()) => self.losses_scanned.store(true, Ordering::SeqCst),
            Err(e) => tracing::warn!(error = format!("{e:#}"), "refreshing separate losses; keeping them for retry"),
        }
    }

    async fn discover_losses(&self, tasks: &DirectKv) -> anyhow::Result<()> {
        let ant = self.key.strip_suffix(".stopping").ok_or_else(|| anyhow::anyhow!("invalid stop note key"))?;
        let ant: ants_proto::UserId = ant.parse()?;
        let cursor = *self.loss_cursor.lock().expect("the loss scan cursor's lock");
        let (mut next, records) = match cursor {
            Some(after) => {
                let entries = tasks.entries_after(">", after).await?;
                let next = entries.iter().map(Entry::seq).max().unwrap_or(after);
                let records = entries
                    .into_iter()
                    .filter_map(|entry| match entry {
                        Entry::Put { seq, key, value, .. } => Some(ants_client::tasks::KeyMessage { seq, key, value }),
                        Entry::Relayed { .. } => None,
                    })
                    .collect::<Vec<_>>();
                (next, records)
            }
            None => {
                let lasts = tasks.lasts(">").await?;
                (lasts.upto, lasts.messages)
            }
        };
        {
            let mut candidates = self.loss_candidates.lock().expect("the loss candidates' lock");
            for message in records {
                if ants_client::tasks::is_milestone_key(&message.key) {
                    continue;
                }
                next = next.max(message.seq);
                if message.value.is_none() {
                    if let Ok(task) = TaskId::from_key(&message.key) {
                        candidates.remove(&task);
                    }
                    continue;
                }
                match ants_client::tasks::read_record(&message) {
                    Ok(record) => {
                        let id = record.task.id.clone();
                        if let Some(attempt) = record.task.live_attempt().filter(|attempt| attempt.ant == ant) {
                            candidates.insert(id, attempt.fence);
                        } else {
                            candidates.remove(&id);
                        }
                    }
                    Err(e) => {
                        tracing::warn!(key = %message.key, error = ?e, "reading a task for separate loss recovery");
                    }
                }
            }
        }
        *self.loss_cursor.lock().expect("the loss scan cursor's lock") = Some(next);
        let fences =
            self.loss_candidates.lock().expect("the loss candidates' lock").values().copied().collect::<Vec<_>>();
        let mut first = None;
        for fence in fences {
            if let Err(e) = self.read_loss(fence).await {
                tracing::warn!(fence, error = format!("{e:#}"), "reading a candidate's separate loss");
                if first.is_none() {
                    first = Some(e);
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    fn indexed(&self) -> Option<BTreeSet<u64>> {
        self.indexed.lock().expect("the indexed stop fences' lock").clone()
    }

    pub(super) fn index_pending(&self) -> bool {
        self.kv.is_some() && (self.indexed().is_none() || !self.losses_scanned.load(Ordering::SeqCst))
    }

    pub(super) fn loss_scan_due(&self) -> bool {
        self.kv.is_some() && self.losses_scanned.load(Ordering::SeqCst)
    }

    async fn index_fence(&self, fence: u64, add: bool) -> anyhow::Result<()> {
        let Some(kv) = &self.kv else { return Ok(()) };
        let _write = self.index_write.lock().await;
        let key = self.fences_key();
        let id = Uuid::now_v7().to_string();
        for try_number in 0..NOTE_PUTS {
            #[cfg(test)]
            if self.index_fault(&key) {
                if try_number + 1 == NOTE_PUTS {
                    anyhow::bail!("503 writing separate stop fence index");
                }
                tokio::time::sleep(NOTE_AGAIN).await;
                continue;
            }
            let (found, seq) = match kv.lookup_last(&key).await {
                Ok(found) => found,
                Err(e) if try_number + 1 == NOTE_PUTS => return Err(e),
                Err(e) => {
                    tracing::warn!(error = format!("{e:#}"), "reading the separate stop fence index; trying again");
                    tokio::time::sleep(NOTE_AGAIN).await;
                    continue;
                }
            };
            let (mut fences, malformed) = match found {
                Lookup::Value(value) => match serde_json::from_slice::<BTreeSet<u64>>(&value) {
                    Ok(fences) => (fences, false),
                    Err(e) => {
                        tracing::warn!(error = format!("{e:#}"), "repairing a malformed separate stop fence index");
                        (BTreeSet::new(), true)
                    }
                },
                Lookup::NoValue => (BTreeSet::new(), false),
                Lookup::NoBucket => anyhow::bail!("no bucket for the separate stop fence index"),
            };
            let changed = if add { fences.insert(fence) } else { fences.remove(&fence) };
            if changed || malformed {
                let result = if fences.is_empty() {
                    kv.delete_expecting(&key, seq, None).await
                } else {
                    kv.update_as(&key, serde_json::to_vec(&fences)?, seq, &format!("{id}-{seq}")).await
                };
                match result {
                    Ok(true) => {}
                    Ok(false) => {
                        if try_number + 1 < NOTE_PUTS {
                            tokio::time::sleep(NOTE_AGAIN).await;
                            continue;
                        }
                        anyhow::bail!("the separate stop fence index kept changing");
                    }
                    Err(e) if try_number + 1 == NOTE_PUTS => return Err(e),
                    Err(e) => {
                        tracing::warn!(error = format!("{e:#}"), "writing the separate stop fence index; trying again");
                        tokio::time::sleep(NOTE_AGAIN).await;
                        continue;
                    }
                }
            }
            *self.indexed.lock().expect("the indexed stop fences' lock") = Some(fences);
            return Ok(());
        }
        anyhow::bail!("the separate stop fence index kept changing")
    }

    pub(super) async fn put_lost(&self, note: &StopNote, fence: u64) -> anyhow::Result<()> {
        let note =
            StopNote { fences: Vec::new(), lost: vec![fence], gone: Vec::new(), pending: Vec::new(), ..note.clone() };
        self.put_separate(&self.lost_key(fence), serde_json::to_vec(&note)?).await?;
        self.index_fence(fence, true).await
    }

    async fn read_loss(&self, fence: u64) -> anyhow::Result<()> {
        let Some(kv) = &self.kv else { return Ok(()) };
        if self.is_lost(fence) {
            return Ok(());
        }
        let (found, _) = kv.lookup_last(self.lost_key(fence)).await?;
        match found {
            Lookup::Value(value) => {
                let note = serde_json::from_slice::<StopNote>(&value)?;
                if !note.lost.contains(&fence) {
                    anyhow::bail!("the separate loss does not name fence {fence}");
                }
                self.lost.lock().expect("the lost fences' lock").insert(fence);
                if let Err(e) = self.index_fence(fence, true).await {
                    tracing::warn!(
                        fence,
                        error = format!("{e:#}"),
                        "indexing a separate loss; the known loss still settles"
                    );
                }
            }
            Lookup::NoValue => {}
            Lookup::NoBucket => anyhow::bail!("no bucket for the separate loss"),
        }
        Ok(())
    }

    async fn loss(&self, fence: u64) {
        let mut again = NOTE_AGAIN;
        while let Err(e) = self.read_loss(fence).await {
            tracing::warn!(fence, ?again, error = format!("{e:#}"), "reading a separate loss; trying again");
            tokio::time::sleep(again).await;
            again = again.saturating_mul(2).min(NOTE_LONGEST);
        }
    }

    pub(super) async fn forget_lost(&self, fence: u64) {
        self.settled_losses.lock().expect("the settled loss fences' lock").insert(fence);
        if self.indexed().is_some_and(|fences| fences.contains(&fence))
            && let Err(e) =
                super::super::read_again("forgetting a separate loss fence", || self.index_fence(fence, false)).await
        {
            tracing::warn!(
                fence,
                error = format!("{e:#}"),
                "forgetting a separate loss fence; it can be recovered again"
            );
        }
        let Some(kv) = &self.kv else { return };
        let key = self.lost_key(fence);
        if let Err(e) = async {
            let (found, seq) = kv.lookup_last(&key).await?;
            if matches!(found, Lookup::Value(_)) {
                kv.delete_expecting(&key, seq, None).await?;
            }
            Ok::<(), anyhow::Error>(())
        }
        .await
        {
            tracing::debug!(fence, error = %e, "deleting a separate loss");
        }
    }

    fn known_losses(&self) -> BTreeSet<u64> {
        let lost = self.lost.lock().expect("the lost fences' lock");
        let settled = self.settled_losses.lock().expect("the settled loss fences' lock");
        lost.difference(&settled).copied().collect()
    }

    async fn put_separate(&self, key: &str, value: Vec<u8>) -> anyhow::Result<()> {
        let Some(kv) = &self.kv else { return Ok(()) };
        let mut try_number = 0;
        loop {
            #[cfg(test)]
            let fault = self.put_fault_for(key);
            #[cfg(not(test))]
            let fault = false;
            let result = if fault {
                Err(anyhow::anyhow!("503 writing separate stop note"))
            } else {
                kv.create(key, value.clone()).await
            };
            match result {
                Ok(_) => return Ok(()),
                Err(e) => {
                    try_number += 1;
                    if try_number == NOTE_PUTS {
                        return Err(e);
                    }
                    tracing::warn!(
                        key,
                        try_number,
                        error = format!("{e:#}"),
                        "leaving a separate stop note; trying again"
                    );
                    tokio::time::sleep(NOTE_AGAIN).await;
                }
            }
        }
    }

    async fn put_pending(&self, note: &StopNote) -> anyhow::Result<()> {
        let Some(kv) = &self.kv else { return Ok(()) };
        let key = self.pending_key();
        let id = Uuid::now_v7().to_string();
        let mut pending = BTreeSet::from_iter(note.pending.iter().cloned());
        let mut note = note.clone();
        for try_number in 0..NOTE_PUTS {
            let (found, seq) = match kv.lookup_last(&key).await {
                Ok(found) => found,
                Err(e) if try_number + 1 < NOTE_PUTS => {
                    tracing::warn!(error = format!("{e:#}"), "reading separate pending starts; trying again");
                    tokio::time::sleep(NOTE_AGAIN).await;
                    continue;
                }
                Err(e) => return Err(e),
            };
            match found {
                Lookup::Value(value) => {
                    let prior = serde_json::from_slice::<StopNote>(&value)?;
                    if prior.instance == note.instance && pending.is_subset(&prior.pending.iter().cloned().collect()) {
                        return Ok(());
                    }
                    pending.extend(prior.pending);
                }
                Lookup::NoValue => {}
                Lookup::NoBucket => anyhow::bail!("no bucket for the separate pending start"),
            }
            note.pending = pending.iter().cloned().collect();
            if self.put_fault() {
                if try_number + 1 == NOTE_PUTS {
                    anyhow::bail!("503 writing separate pending start");
                }
            } else {
                match kv.update_as(&key, serde_json::to_vec(&note)?, seq, &format!("{id}-{seq}")).await {
                    Ok(true) => return Ok(()),
                    Ok(false) => {}
                    Err(e) if try_number + 1 == NOTE_PUTS => return Err(e),
                    Err(e) => tracing::warn!(error = format!("{e:#}"), "writing separate pending starts; trying again"),
                }
            }
            if try_number + 1 < NOTE_PUTS {
                tokio::time::sleep(NOTE_AGAIN).await;
            }
        }
        anyhow::bail!("the separate pending start kept changing")
    }

    async fn read_pending(&self) -> anyhow::Result<()> {
        let Some(kv) = &self.kv else { return Ok(()) };
        let key = self.pending_key();
        let (found, _) = kv.lookup_last(&key).await?;
        let pending = match found {
            Lookup::Value(value) => {
                let note = serde_json::from_slice::<StopNote>(&value)?;
                note.pending
            }
            Lookup::NoValue => Vec::new(),
            Lookup::NoBucket => anyhow::bail!("no bucket for the separate pending start"),
        };
        let mut tasks = self.pending.lock().expect("the stop requests' lock");
        tasks.clear();
        for pending in pending {
            tasks.entry(pending.task.clone()).or_default().push(pending);
        }
        Ok(())
    }

    async fn load_pending(&self) {
        let mut again = NOTE_AGAIN;
        while let Err(e) = self.read_pending().await {
            tracing::warn!(?again, error = format!("{e:#}"), "reading separate pending starts; trying again");
            tokio::time::sleep(again).await;
            again = again.saturating_mul(2).min(NOTE_LONGEST);
        }
    }

    pub(super) fn known_pending(&self) -> BTreeSet<Pending> {
        let primary = self.known().into_iter().flat_map(|(note, _)| note.pending);
        let separate =
            self.pending.lock().expect("the stop requests' lock").values().flatten().cloned().collect::<Vec<_>>();
        primary.chain(separate).collect()
    }

    pub(super) fn unresolved(&self, pending: &Pending) -> bool {
        !self.resolved.lock().expect("the stop requests' lock").contains(&(pending.task.clone(), pending.request))
    }

    fn resolve(&self, pending: &Pending) {
        self.resolved.lock().expect("the stop requests' lock").insert((pending.task.clone(), pending.request));
    }

    async fn forget_pending(&self) {
        let Some(kv) = &self.kv else { return };
        let key = self.pending_key();
        if let Err(e) = async {
            let (found, seq) = kv.lookup_last(&key).await?;
            if let Lookup::Value(value) = found {
                let note = serde_json::from_slice::<StopNote>(&value)?;
                if note.pending.iter().any(|pending| self.unresolved(pending)) {
                    return Ok(());
                }
                kv.delete_expecting(&key, seq, None).await?;
            }
            Ok::<(), anyhow::Error>(())
        }
        .await
        {
            tracing::debug!(error = %e, "deleting separate pending starts");
        }
    }

    async fn forget_fence(&self, fence: u64) {
        let Some(kv) = &self.kv else { return };
        if !self.fences.lock().expect("the stop fences' lock").contains_key(&fence)
            && let Err(e) = self.read_fence(fence).await
        {
            tracing::debug!(fence, error = format!("{e:#}"), "reading a separate stop note for deletion");
            return;
        }
        let Some((_, seq)) = self.fences.lock().expect("the stop fences' lock").get(&fence).cloned().flatten() else {
            return;
        };
        if let Err(e) = kv.delete_expecting(self.fence_key(fence), seq, None).await {
            tracing::debug!(fence, error = %e, "deleting a separate stop note");
        }
    }

    fn put_fault(&self) -> bool {
        #[cfg(test)]
        {
            let mut faults = self.faults.lock().expect("the stop note faults' lock");
            let fault = faults.put > 0;
            faults.put = faults.put.saturating_sub(1);
            fault
        }
        #[cfg(not(test))]
        false
    }

    #[cfg(test)]
    fn put_fault_for(&self, key: &str) -> bool {
        let mut faults = self.faults.lock().expect("the stop note faults' lock");
        let keyed = faults.keys.get_mut(key);
        if let Some(left) = keyed
            && *left > 0
        {
            *left -= 1;
            return true;
        }
        let fault = faults.put > 0;
        faults.put = faults.put.saturating_sub(1);
        fault
    }

    #[cfg(test)]
    fn index_fault(&self, key: &str) -> bool {
        let mut faults = self.faults.lock().expect("the stop note faults' lock");
        if let Some(left) = faults.keys.get_mut(key)
            && *left > 0
        {
            *left -= 1;
            return true;
        }
        false
    }

    #[cfg(test)]
    pub(crate) fn fail(&self, read: usize, put: usize) {
        let mut faults = self.faults.lock().expect("the stop note faults' lock");
        faults.read = read;
        faults.put = put;
    }

    #[cfg(test)]
    pub(super) fn fail_key(&self, key: &str, put: usize) {
        self.faults.lock().expect("the stop note faults' lock").keys.insert(key.to_owned(), put);
    }
}

/// Who served the ant before this daemon, as the colony said before it entered: another daemon run's entry, if any
/// was live.
pub struct Before {
    /// The colony, to watch for that daemon's next entry; none when it could not be opened.
    pub colony: Option<kv::Store>,
    /// The entry of another daemon run, live as this daemon started.
    pub entry: Option<ColonyEntry>,
    /// This daemon run's instance.
    pub instance: String,
    /// How long to watch for that daemon's next entry ([`TAKEOVER_WINDOW`]).
    pub window: Duration,
    /// Set once the attempts held as this daemon started are settled, by the attempts' loop ([`Attempts::run`]).
    pub settled: watch::Sender<bool>,
    /// The note of an orderly stop the daemon before left, and where this one leaves its own.
    pub stops: StopNotes,
    /// The fences of the live attempts held as this daemon started that it has not settled, left to a live daemon or
    /// awaiting the window: its own stop cuts none of them. None until read.
    pub(crate) unsettled: Mutex<Option<BTreeSet<u64>>>,
    /// Threads whose takeover lookup or change failed, or whose named attempts were left to a live daemon; with the
    /// last fence known and whether to wait for that daemon's window initially.
    pub(crate) takeover: Mutex<BTreeMap<ThreadId, (Option<u64>, bool)>>,
    /// Primary or separate fences with no queue projection, and their authoritative task/thread when found.
    pub(crate) named: Mutex<BTreeMap<u64, Option<(TaskId, ThreadId)>>>,
    /// Wakes the attempts loop when a takeover failure queues a retry while its timer was disabled.
    pub(crate) takeover_changed: tokio::sync::Notify,
    /// The attempts this run's dispatcher starts.
    pub starts: Starts,
}

/// Whether the daemon settled the attempts of the ant held as it started, ended lost or left to a live daemon
/// ([`Before::settled`]); settled from the start where nothing is to settle, as on a bus without the task board.
#[derive(Debug, Clone, Default)]
pub struct Settled(Option<watch::Receiver<bool>>);

impl Settled {
    /// Wait until the attempts are settled, at most `longest`: whether they are.
    pub async fn wait(&self, longest: Duration) -> bool {
        let Some(mut settled) = self.0.clone() else { return true };
        let wait = async move {
            if settled.wait_for(|settled| *settled).await.is_err() {
                tracing::debug!("the attempts' loop ended before settling the attempts held; taking them as settled");
            }
        };
        tokio::time::timeout(longest, wait).await.is_ok()
    }
}

impl Before {
    /// What the colony says of the daemon serving the ant before this one, whose entry is `ours`, read before this
    /// daemon enters it.
    pub async fn read(js: &jetstream::Context, ours: &ColonyEntry, stops: StopNotes) -> Self {
        let colony = js.get_key_value(COLONY_BUCKET).await.ok();
        let mut entry = None;
        if let Some(colony) = &colony {
            match colony.guarded_get(ours.key()).await {
                Ok(Some(value)) => entry = serde_json::from_slice::<ColonyEntry>(&value).ok(),
                Ok(None) => {}
                Err(e) => tracing::debug!(error = %e, "reading the ant's colony entry before entering"),
            }
        }
        let entry = entry.filter(|e| e.instance != ours.instance);
        Self { colony, entry, stops, ..Self::none(&ours.instance) }
    }

    /// No daemon before: every attempt held is this daemon's to end.
    pub fn none(instance: &str) -> Self {
        let (settled, _) = watch::channel(false);
        let (colony, entry, stops, unsettled) = (None, None, StopNotes::default(), Mutex::new(None));
        let (instance, window, starts) = (instance.to_owned(), TAKEOVER_WINDOW, Starts::default());
        Self {
            colony,
            entry,
            instance,
            window,
            settled,
            stops,
            unsettled,
            takeover: Mutex::default(),
            named: Mutex::default(),
            takeover_changed: tokio::sync::Notify::new(),
            starts,
        }
    }

    /// Leave the note that this daemon's orderly stop begins now, cutting the live attempts of `fences`
    /// ([`StopNote`]), retrying transient failures.
    pub async fn stopping(&self, fences: Vec<u64>) {
        let StopNotes { kv: Some(kv), key, machine, .. } = &self.stops else { return };
        let (machine, instance) = (machine.clone(), self.instance.clone());
        let (lost, gone) =
            (self.stops.lost.lock().expect("the lost fences' lock").iter().copied().collect(), self.stops.gone_list());
        let mut note =
            StopNote { machine, instance, at: Utc::now(), fences, lost, gone, pending: self.starts.pending() };
        note.fences.retain(|fence| !note.lost.contains(fence));
        if self.stops.preserve.load(Ordering::SeqCst)
            || self.stops.before.lock().expect("the stop note lock").known().is_none()
        {
            self.separate(&note).await;
            return;
        }
        let id = ants_proto::Uuid::now_v7().to_string();
        let mut current = self.stops.known().map(|(note, seq)| (Some(note), seq));
        let (mut own, mut lost) =
            (BTreeSet::from_iter(note.fences.iter().copied()), BTreeSet::from_iter(note.lost.iter().copied()));
        let mut gone = BTreeMap::from_iter(note.gone.iter().map(|g| (g.thread.clone(), g.at)));
        let mut pending = BTreeSet::from_iter(note.pending.iter().cloned());
        for try_number in 0..NOTE_PUTS {
            if current.is_none() {
                match kv.lookup_last(key).await {
                    Ok((Lookup::Value(value), seq)) => match serde_json::from_slice::<StopNote>(&value) {
                        Ok(found) => current = Some((Some(found), seq)),
                        Err(e) => {
                            tracing::warn!(error = format!("{e:#}"), "reading the latest stop note before publishing");
                            self.separate(&note).await;
                            return;
                        }
                    },
                    Ok((Lookup::NoValue, seq)) => current = Some((None, seq)),
                    Ok((Lookup::NoBucket, _)) => {
                        tracing::warn!("no bucket for the latest stop note before publishing");
                        self.separate(&note).await;
                        return;
                    }
                    Err(e) => {
                        tracing::warn!(
                            try_number,
                            error = format!("{e:#}"),
                            "reading the latest stop note before publishing"
                        );
                        if try_number + 1 < NOTE_PUTS {
                            tokio::time::sleep(NOTE_AGAIN).await;
                            continue;
                        }
                        self.separate(&note).await;
                        return;
                    }
                }
            }
            let (prior, seq) = current.as_ref().expect("the current revision was read");
            if let Some(prior) = prior {
                if prior.covers(&note.instance, &own, &lost, &gone, &pending) {
                    return;
                }
                own.extend(prior.fences.iter().copied());
                lost.extend(prior.lost.iter().copied());
                prior.merge_gone(&mut gone);
                pending.extend(prior.pending.iter().cloned());
            }
            note.fences = own.difference(&lost).copied().collect();
            note.lost = lost.iter().copied().collect();
            note.gone = gone.iter().map(|(thread, at)| GoneThread { thread: thread.clone(), at: *at }).collect();
            note.pending = pending.iter().cloned().collect();
            let value = serde_json::to_vec(&note).expect("a stop note serializes");
            let fault = self.stops.put_fault();
            let result = if fault {
                Err(anyhow::anyhow!("503 writing stop note"))
            } else {
                kv.update_as(key, value, *seq, &format!("{id}-{seq}")).await
            };
            match result {
                Ok(true) => {
                    tracing::debug!("left the note that the daemon stops in order");
                    return;
                }
                Ok(false) => {
                    tracing::debug!("the stop note changed while publishing; merging its fences");
                    current = None;
                }
                Err(e) => {
                    tracing::warn!(
                        try_number,
                        error = format!("{e:#}"),
                        "leaving the note that the daemon stops in order"
                    );
                }
            }
            if try_number + 1 < NOTE_PUTS {
                tokio::time::sleep(NOTE_AGAIN).await;
            }
        }
        self.separate(&note).await;
    }

    async fn separate(&self, note: &StopNote) {
        futures::future::join_all(note.fences.iter().map(|&fence| async move {
            if let Err(e) = self.stops.put_fence(note, fence).await {
                tracing::warn!(
                    fence,
                    error = format!("{e:#}"),
                    "leaving a separate stop note; preserving the primary note"
                );
            }
        }))
        .await;
        for &fence in &note.lost {
            if let Err(e) = self.stops.put_lost(note, fence).await {
                tracing::warn!(fence, error = format!("{e:#}"), "leaving a separate loss");
            }
        }
        for gone in &note.gone {
            if let Err(e) = self.stops.put_gone(gone).await {
                tracing::warn!(thread = %gone.thread, error = format!("{e:#}"), "leaving a separate Gone event");
            }
        }
        if !note.pending.is_empty() {
            let note = StopNote { fences: Vec::new(), lost: Vec::new(), gone: Vec::new(), ..note.clone() };
            if let Err(e) = self.stops.put_pending(&note).await {
                tracing::warn!(error = format!("{e:#}"), "leaving separate pending starts");
            }
        }
    }

    /// Whether `attempt` was cut by the orderly stop of the daemon before: its note names it.
    fn interrupted(&self, attempt: &Attempt) -> bool {
        self.named_before(attempt.fence)
    }

    /// Whether the note of the daemon before names the attempt of `fence`.
    pub(super) fn named_before(&self, fence: u64) -> bool {
        !self.stops.is_lost(fence)
            && (self
                .stops
                .known()
                .is_some_and(|(note, _)| note.instance != self.instance && note.fences.contains(&fence))
                || self.stops.named_fence(fence, &self.instance)
                || self.stops.primary_fence(fence, &self.instance))
    }

    pub(super) fn failed_loss(&self, fence: u64) {
        self.stops.lost.lock().expect("the lost fences' lock").insert(fence);
        self.unsettle([fence], false);
    }

    pub(super) async fn leave_loss(&self, fence: u64) {
        let note = StopNote {
            machine: self.stops.machine.clone(),
            instance: self.instance.clone(),
            at: Utc::now(),
            fences: Vec::new(),
            lost: vec![fence],
            gone: Vec::new(),
            pending: Vec::new(),
        };
        if let Err(e) = self.stops.put_lost(&note, fence).await {
            tracing::warn!(fence, error = format!("{e:#}"), "leaving a separate loss; the orderly stop will try again");
        }
    }

    pub(super) async fn failed_gone(&self, thread: &ThreadId, at: DateTime<Utc>) {
        self.stops.remember_gone(thread, at);
        let gone = GoneThread { thread: thread.clone(), at };
        if let Err(e) = self.stops.put_gone(&gone).await {
            tracing::warn!(%thread, error = format!("{e:#}"), "leaving a separate Gone event; the orderly stop will try again");
        }
    }

    pub(super) async fn clear_gone(&self, thread: &ThreadId, through: DateTime<Utc>) {
        self.stops.forget_gone(thread, through).await;
    }

    pub(super) fn gone_for(&self, held: &Held) -> bool {
        held.task().live_attempt().is_some_and(|a| self.stops.gone_at(&held.thread).is_some_and(|at| at > a.started_at))
    }

    pub(super) fn gone_at(&self, thread: &ThreadId) -> Option<DateTime<Utc>> {
        self.stops.gone_at(thread)
    }

    pub(super) async fn read_gone(&self, held: &Held) -> bool {
        if self.gone_for(held) {
            return true;
        }
        if let Err(e) =
            super::super::read_again("a held attempt's separate Gone event", || self.stops.read_gone(&held.thread))
                .await
        {
            tracing::warn!(thread = %held.thread, error = format!("{e:#}"), "reading a separate Gone event; keeping the takeover for retry");
            return false;
        }
        if let Some(started) = held.task().live_attempt().map(|a| a.started_at)
            && self.stops.gone_at(&held.thread).is_some_and(|at| at <= started)
        {
            self.clear_gone(&held.thread, started).await;
        }
        true
    }

    pub(super) async fn recognize_gone(&self, held: &Held) {
        if self.gone_for(held) && !self.stops.is_lost(held.fence) {
            self.failed_loss(held.fence);
            self.leave_loss(held.fence).await;
        }
    }

    fn pending_at(&self, held: &Held) -> bool {
        let task = &held.task().id;
        let mut all =
            self.stops.pending.lock().expect("the stop requests' lock").get(task).cloned().unwrap_or_default();
        if let Some((note, _)) = self.stops.known()
            && note.instance != self.instance
        {
            all.extend(note.pending.into_iter().filter(|pending| pending.task == *task));
        }
        all.iter().filter(|pending| self.stops.unresolved(pending)).any(|pending| {
            held.history.events.iter().any(|(fence, event)| {
                *fence == held.fence
                    && event.request == Some(pending.request)
                    && matches!(event.change, ants_proto::TaskChange::AttemptStarted { .. })
            })
        })
    }

    /// Whether this daemon's stop cuts the live attempt of `fence` its machine started: one it started or settled, or
    /// one it has not settled yet that the note of the daemon before names, as that stop cut it already. Not one
    /// whose daemon may have crashed, still awaiting the window, nor one left to a live daemon.
    fn cuts(&self, fence: u64, thread: Option<&ThreadId>) -> bool {
        if self.stops.is_lost(fence) {
            return false;
        }
        if thread.is_some_and(|thread| self.takeover_fence(thread) == Some(None)) {
            return self.named_before(fence);
        }
        let unsettled = self.unsettled.lock().expect("the unsettled fences' lock");
        match unsettled.as_ref() {
            Some(unsettled) if !unsettled.contains(&fence) => true,
            _ => self.named_before(fence),
        }
    }

    /// Mark the attempts of `fences`, held as this daemon started, unsettled; or, with `settled`, settled.
    fn unsettle(&self, fences: impl IntoIterator<Item = u64>, settled: bool) {
        let mut unsettled = self.unsettled.lock().expect("the unsettled fences' lock");
        let unsettled = unsettled.get_or_insert_default();
        for fence in fences {
            if settled {
                unsettled.remove(&fence);
            } else {
                unsettled.insert(fence);
            }
        }
    }

    pub(super) fn retry_takeover(&self, thread: &ThreadId, fence: Option<u64>, initial: bool) {
        let mut takeover = self.takeover.lock().expect("the takeover retries' lock");
        let old = takeover.get(thread);
        let fence = match (old.and_then(|old| old.0), fence) {
            (Some(old), Some(fence)) => Some(old.max(fence)),
            (old, fence) => old.or(fence),
        };
        if old.is_none_or(|old| old.0 != fence || old.1 != initial) {
            takeover.insert(thread.clone(), (fence, initial));
            self.takeover_changed.notify_one();
        }
    }

    fn track_window(&self, held: &[Held]) {
        for held in held {
            if self.named_before(held.fence) {
                self.retry_takeover(&held.thread, Some(held.fence), true);
            }
        }
    }

    pub(super) fn takeover_pending(&self) -> bool {
        !self.takeover.lock().expect("the takeover retries' lock").is_empty() || self.named_pending()
    }

    pub(super) fn takeover_fence(&self, thread: &ThreadId) -> Option<Option<u64>> {
        self.takeover.lock().expect("the takeover retries' lock").get(thread).map(|(fence, _)| *fence)
    }

    fn named_pending(&self) -> bool {
        !self.named.lock().expect("the named fences' lock").is_empty()
    }

    /// Delete the note the daemon before left, its attempts settled, unless another was left since.
    pub(super) async fn forget_stop(&self) {
        if self.takeover_pending() || self.stops.known_pending().iter().any(|pending| self.stops.unresolved(pending)) {
            return;
        }
        let (StopNotes { kv: Some(kv), key, .. }, Some((_, seq))) = (&self.stops, self.stops.known()) else { return };
        if let Err(e) = kv.delete_expecting(key, seq, None).await {
            tracing::debug!(error = %e, "deleting the stop note the daemon before left");
        }
    }

    /// Whether the attempts held as this daemon started are settled yet, for the inbox.
    pub fn settled(&self) -> Settled {
        Settled(Some(self.settled.subscribe()))
    }

    /// Whether another daemon run on `machine` may still hold its attempts: its entry was live as this one started.
    fn may_hold(&self, machine: &Machine) -> bool {
        self.entry.as_ref().is_some_and(|entry| entry.machine == machine.as_str())
    }

    /// Whether the daemon of [`Before::entry`] puts no entry within the window: it is gone.
    async fn gone(&self) -> bool {
        let (Some(colony), Some(entry)) = (&self.colony, &self.entry) else { return true };
        let mut puts = match colony.guarded_watch(entry.key()).await {
            Ok(puts) => puts,
            Err(e) => {
                tracing::warn!(error = %e, "watching the ant's colony entry; leaving the attempts of the daemon before");
                return false;
            }
        };
        let theirs = async {
            while let Some(put) = puts.next().await {
                let Ok(put) = put else { continue };
                if serde_json::from_slice::<ColonyEntry>(&put.value).is_ok_and(|e| e.instance != self.instance) {
                    return;
                }
            }
            std::future::pending::<()>().await;
        };
        tokio::time::timeout(self.window, theirs).await.is_err()
    }
}

impl Attempts<'_> {
    /// End as lost the attempts of the ant no daemon holds any more ([`Attempts::take_held`]), then tell the inbox they
    /// are settled ([`Before::settled`]).
    pub(crate) async fn settle_held(&self) {
        self.before.stops.before().await;
        if self.before.stops.index_pending() {
            self.load_index().await;
        }
        self.before.stops.load_pending().await;
        self.resolve_pending().await;
        let settled = Box::pin(self.take_held()).await;
        if settled {
            self.before.forget_stop().await;
        }
        self.before.settled.send_replace(true);
    }

    /// Resolve an unanswered start from the task's log, even when the keeper stored it after the stop read the queue.
    pub(super) async fn resolve_pending(&self) {
        let pending = self.before.stops.known_pending();
        futures::future::join_all(pending.into_iter().map(|pending| self.resolve_one_pending(pending))).await;
    }

    async fn resolve_one_pending(&self, pending: Pending) {
        if !self.before.stops.unresolved(&pending) {
            return;
        }
        let history = match super::super::read_again("a pending stop's task", || self.stores.task(&pending.task)).await
        {
            Ok(Some(history)) => history,
            Ok(None) => {
                if pending.expires <= Utc::now() {
                    self.before.stops.resolve(&pending);
                }
                return;
            }
            Err(e) => {
                tracing::warn!(task = %pending.task, error = format!("{e:#}"), "reading a pending start of the daemon before");
                return;
            }
        };
        let fence = history.events.iter().find_map(|(fence, event)| {
            (event.request == Some(pending.request)
                && matches!(event.change, ants_proto::TaskChange::AttemptStarted { .. }))
            .then_some(*fence)
        });
        let Some(fence) = fence else {
            if pending.expires <= Utc::now() {
                self.before.stops.resolve(&pending);
                self.before.stops.forget_pending().await;
            }
            return;
        };
        let Some(attempt) = history.task.live_attempt().filter(|a| a.ant == *self.ant && a.fence == fence) else {
            self.before.stops.resolve(&pending);
            self.before.stops.forget_pending().await;
            return;
        };
        if self.before.may_hold(&attempt.machine) && !self.before.gone().await {
            self.before.retry_takeover(&attempt.thread, Some(fence), true);
            return;
        }
        let Some(due) = super::super::queue::candidate(&history.task, &Default::default(), Utc::now()) else {
            return;
        };
        let held = Held { due, thread: attempt.thread.clone(), fence, history };
        if !self.before.read_gone(&held).await {
            return;
        }
        self.before.recognize_gone(&held).await;
        if let Err(e) =
            super::super::read_again("a pending start's separate loss", || self.before.stops.read_loss(fence)).await
        {
            tracing::warn!(
                fence,
                error = format!("{e:#}"),
                "reading a pending start's separate loss; keeping it for retry"
            );
            return;
        }
        let ended = if self.before.stops.is_lost(fence) {
            self.end_lost(&held).await
        } else {
            self.end_interrupted(&held).await
        };
        if ended {
            self.before.stops.resolve(&pending);
            self.before.stops.forget_pending().await;
        }
    }

    /// End as lost the attempts of the ant no daemon holds any more: at once those of a daemon the colony did not
    /// show live as this one started, after [`Before::window`] those of one it did, unless it is still live.
    async fn take_held(&self) -> bool {
        let due = self.read_due_until_told().await;
        self.before.unsettle(due.iter().filter_map(|due| due.fence), false);
        let mut held = Vec::new();
        let mut settled = true;
        let entries: Vec<_> = due
            .into_iter()
            .filter(|d| d.fence.is_some() || (d.reason == DueReason::Ready && d.thread.is_some()))
            .collect();
        let initial = futures::future::join_all(entries.iter().map(|entry| self.held_initial(entry))).await;
        for (entry, result) in entries.iter().cloned().zip(initial) {
            match result {
                Ok(Some(attempt)) => {
                    if self.before.starts.owns(&attempt) {
                        continue;
                    }
                    self.before.recognize_gone(&attempt).await;
                    if !self.before.named_before(attempt.fence)
                        && !self.before.stops.is_lost(attempt.fence)
                        && self.before.pending_at(&attempt)
                    {
                        settled = false;
                        continue;
                    }
                    held.push(attempt);
                }
                Ok(None) => {
                    if let Some(fence) = entry.fence {
                        self.forget_held(fence).await;
                    }
                }
                Err(e) => {
                    tracing::warn!(error = format!("{e:#}"), "reading a held attempt before settling its stop note");
                    if let Some(thread) = &entry.thread {
                        self.before.retry_takeover(thread, entry.fence, true);
                    }
                    settled = false;
                }
            }
        }
        let (later, now): (Vec<Held>, Vec<Held>) = held
            .into_iter()
            .partition(|held| held.task().live_attempt().is_some_and(|a| self.before.may_hold(&a.machine)));
        for held in &now {
            let done = self.adopt_held(held).await;
            if !done {
                self.before.retry_takeover(&held.thread, Some(held.fence), false);
            }
            settled &= done;
        }
        self.before.track_window(&later);
        settled &= self.recover_named(&entries).await;
        if later.is_empty() {
            return settled;
        }
        tracing::info!(
            attempts = later.len(),
            window = ?self.before.window,
            "another daemon served the ant as this one started; watching whether it is gone before taking its attempts"
        );
        if !self.before.gone().await {
            tracing::info!("the daemon before is live; leaving its attempts to it");
            for held in later.iter().filter(|held| self.before.named_before(held.fence)) {
                self.before.retry_takeover(&held.thread, Some(held.fence), true);
                settled = false;
            }
            return settled;
        }
        for old in &later {
            // Read again: the attempt may have moved on while the window ran.
            match self.held_on_by(&old.thread, true, Some(old.fence)).await {
                Ok(Some(held)) => {
                    if self.before.starts.owns(&held) {
                        self.forget_replaced(old.fence, held.fence).await;
                        self.before.takeover.lock().expect("the takeover retries' lock").remove(&old.thread);
                        continue;
                    }
                    let done = self.adopt_held(&held).await;
                    if done {
                        self.forget_replaced(old.fence, held.fence).await;
                        self.before.takeover.lock().expect("the takeover retries' lock").remove(&old.thread);
                    } else {
                        self.before.retry_takeover(&held.thread, Some(held.fence), false);
                    }
                    settled &= done;
                }
                Ok(None) => {
                    self.forget_held(old.fence).await;
                    self.before.takeover.lock().expect("the takeover retries' lock").remove(&old.thread);
                }
                Err(e) => {
                    tracing::warn!(thread = %old.thread, error = format!("{e:#}"), "reading a held attempt after the takeover window");
                    self.before.retry_takeover(&old.thread, Some(old.fence), false);
                    settled = false;
                }
            }
        }
        settled
    }

    async fn held_initial(&self, entry: &ants_proto::TaskDue) -> anyhow::Result<Option<Held>> {
        if let Some(fence) = entry.fence
            && !self.read_held_fence(fence).await
        {
            anyhow::bail!("503 reading stop evidence for fence {fence}");
        }
        let Some(held) = self.held_for_takeover(entry).await? else { return Ok(None) };
        if self.before.starts.owns(&held) {
            if let Some(fence) = entry.fence
                && fence != held.fence
            {
                self.forget_held(fence).await;
            }
            return Ok(Some(held));
        }
        if entry.fence != Some(held.fence) {
            self.before.unsettle([held.fence], false);
            if !self.read_held_fence(held.fence).await {
                self.before.retry_takeover(&held.thread, Some(held.fence), true);
                anyhow::bail!("503 reading stop evidence for fence {}", held.fence);
            }
            if let Some(fence) = entry.fence {
                self.forget_held(fence).await;
            }
        }
        if !self.before.read_gone(&held).await {
            anyhow::bail!("503 reading separate Gone evidence for thread {}", held.thread);
        }
        Ok(Some(held))
    }

    pub(super) async fn retry_takeover(&self) {
        let pending = self.before.takeover.lock().expect("the takeover retries' lock").clone();
        futures::future::join_all(pending.into_iter().map(|(thread, (old, initial))| async move {
            let held = match self.held_on_by(&thread, true, old).await {
                Ok(held) => held,
                Err(e) => {
                    tracing::warn!(%thread, error = format!("{e:#}"), "retrying a held attempt after the takeover window");
                    return;
                }
            };
            if let Some(held) = held {
                if self.before.starts.owns(&held) {
                    if let Some(old) = old
                        && old != held.fence
                    {
                        self.forget_held(old).await;
                    }
                    self.before.takeover.lock().expect("the takeover retries' lock").remove(&thread);
                    return;
                }
                if initial && held.task().live_attempt().is_some_and(|a| self.before.may_hold(&a.machine)) {
                    if !self.before.gone().await {
                        return;
                    }
                    self.before.retry_takeover(&thread, Some(held.fence), false);
                }
                if !self.before.stops.refresh().await {
                    return;
                }
                if !self.before.named_before(held.fence)
                    && !self.before.stops.is_lost(held.fence)
                    && self.before.pending_at(&held)
                {
                    return;
                }
                if !self.adopt_held(&held).await {
                    self.before.retry_takeover(&thread, Some(held.fence), false);
                    return;
                }
                if let Some(old) = old
                    && old != held.fence
                {
                    self.forget_held(old).await;
                }
            } else if let Some(old) = old {
                self.forget_held(old).await;
            }
            self.before.takeover.lock().expect("the takeover retries' lock").remove(&thread);
        }))
        .await;
    }

    pub(super) async fn retry_named(&self) {
        self.before.stops.refresh_losses(&self.stores.tasks).await;
        if !self.before.named_pending()
            && !self.before.stops.index_pending()
            && self.before.stops.known_losses().is_empty()
            && self
                .before
                .stops
                .known()
                .is_none_or(|(note, _)| note.instance == self.before.instance || note.fences.is_empty())
        {
            return;
        }
        let due = match super::super::read_again("the ant's tasks for named stop fences", || {
            self.stores.due_checked(self.ant)
        })
        .await
        {
            Ok(due) => due,
            Err(e) => {
                tracing::warn!(
                    error = format!("{e:#}"),
                    "reading the queue for named stop fences; keeping them for retry"
                );
                return;
            }
        };
        self.recover_named(&due).await;
    }

    async fn recover_named(&self, due: &[ants_proto::TaskDue]) -> bool {
        self.load_index().await;
        let separate = self.before.stops.indexed().unwrap_or_default();
        let separate = &separate;
        let pending =
            {
                let mut named = self.before.named.lock().expect("the named fences' lock");
                let primary =
                    self.before.stops.known().into_iter().flat_map(|(note, _)| {
                        if note.instance != self.before.instance { note.fences } else { Vec::new() }
                    });
                for fence in primary.chain(separate.iter().copied()).chain(self.before.stops.known_losses()) {
                    named.entry(fence).or_default();
                }
                named.clone()
            };
        let results = futures::future::join_all(pending.into_iter().map(|(fence, identity)| async move {
            if !self.before.stops.is_lost(fence)
                && due.iter().any(|entry| entry.fence == Some(fence) && entry.thread.is_some())
            {
                return (fence, None, true);
            }
            if self
                .before
                .takeover
                .lock()
                .expect("the takeover retries' lock")
                .values()
                .any(|(old, _)| *old == Some(fence))
            {
                return (fence, identity, false);
            }
            let identity = match self.named_identity(fence, identity).await {
                Ok(Some(identity)) => identity,
                Ok(None) => return (fence, None, false),
                Err(e) => {
                    tracing::warn!(fence, error = format!("{e:#}"), "reading a named stop fence; keeping it for retry");
                    return (fence, None, false);
                }
            };
            let (task, thread) = &identity;
            let history =
                match super::super::read_again("the task of a named stop fence", || self.stores.task(task)).await {
                    Ok(Some(history)) => history,
                    Ok(None) => {
                        self.forget_held(fence).await;
                        return (fence, Some(identity), true);
                    }
                    Err(e) => {
                        tracing::warn!(
                            fence,
                            error = format!("{e:#}"),
                            "reading the task of a named stop fence; keeping it for retry"
                        );
                        return (fence, Some(identity), false);
                    }
                };
            let Some(attempt) = history.task.live_attempt() else {
                self.forget_held(fence).await;
                return (fence, Some(identity), true);
            };
            if attempt.fence != fence || attempt.ant != *self.ant || attempt.thread != *thread {
                self.forget_held(fence).await;
                return (fence, Some(identity), true);
            }
            if self.before.stops.is_lost(fence)
                || (separate.contains(&fence) && !self.before.stops.primary_fence(fence, &self.before.instance))
            {
                self.before.retry_takeover(thread, Some(fence), false);
                return (fence, Some(identity), true);
            }
            if self.before.may_hold(&attempt.machine) && !self.before.gone().await {
                return (fence, Some(identity), false);
            }
            let Some(due) = super::super::queue::candidate(&history.task, &Default::default(), Utc::now()) else {
                return (fence, Some(identity), true);
            };
            let held = Held { due, thread: thread.clone(), fence, history };
            let done = self.adopt_held(&held).await;
            (fence, Some(identity), done)
        }))
        .await;
        let mut named = self.before.named.lock().expect("the named fences' lock");
        for (fence, identity, done) in &results {
            if *done {
                named.remove(fence);
            } else if let Some(identity) = identity {
                named.insert(*fence, Some(identity.clone()));
            }
        }
        results.iter().all(|(_, _, done)| *done)
    }

    async fn load_index(&self) {
        if let Err(e) = super::super::read_again("the separate stop fence index", || {
            self.before.stops.read_index(&self.stores.tasks)
        })
        .await
        {
            tracing::warn!(error = format!("{e:#}"), "reading the separate stop fence index; keeping it for retry");
        }
    }

    /// A known takeover fence with no queue row: only authoritative absence or a replacement settles it; a live
    /// attempt at that fence keeps its evidence and retry until the projection returns.
    pub(super) async fn missing_held(&self, thread: &ThreadId, fence: u64) -> anyhow::Result<Option<Held>> {
        let Some((task, started_on)) = self.named_identity(fence, None).await? else {
            anyhow::bail!("503 the task of takeover fence {fence} is not in the log yet");
        };
        if started_on != *thread {
            return Ok(None);
        }
        let Some(history) =
            super::super::read_again("the task of a takeover with no queue row", || self.stores.task(&task)).await?
        else {
            return Ok(None);
        };
        if history.task.live_attempt().is_some_and(|a| a.fence == fence && a.ant == *self.ant && a.thread == *thread) {
            anyhow::bail!("503 task queue lost the live takeover fence {fence}");
        }
        Ok(None)
    }

    /// Gone must not clear evidence for a live takeover whose row disappeared; a replacement can be checked directly
    /// against the event's time, without mistaking it for the old fence.
    pub(super) async fn gone_held(&self, thread: &ThreadId, fence: Option<u64>) -> anyhow::Result<Option<Held>> {
        let Some(fence) = fence else {
            anyhow::bail!("503 task queue lost the thread of a pending takeover");
        };
        let Some((task, started_on)) = self.named_identity(fence, None).await? else {
            anyhow::bail!("503 the task of takeover fence {fence} is not in the log yet");
        };
        if started_on != *thread {
            return Ok(None);
        }
        let Some(history) =
            super::super::read_again("the task of a Gone takeover with no queue row", || self.stores.task(&task))
                .await?
        else {
            return Ok(None);
        };
        let Some(attempt) = history.task.live_attempt().filter(|a| a.ant == *self.ant && a.thread == *thread) else {
            return Ok(None);
        };
        if attempt.fence == fence {
            anyhow::bail!("503 task queue lost the live takeover fence {fence}");
        }
        let Some(due) = super::super::queue::candidate(&history.task, &Default::default(), Utc::now()) else {
            return Ok(None);
        };
        Ok(Some(Held { due, thread: thread.clone(), fence: attempt.fence, history }))
    }

    pub(super) async fn named_gone(&self, thread: &ThreadId) -> anyhow::Result<Option<Held>> {
        if self.before.stops.index_pending() {
            super::super::read_again("the separate stop fence index for Gone", || {
                self.before.stops.read_index(&self.stores.tasks)
            })
            .await?;
        }
        let primary = self
            .before
            .stops
            .known()
            .into_iter()
            .flat_map(|(note, _)| if note.instance != self.before.instance { note.fences } else { Vec::new() });
        let named = self.before.named.lock().expect("the named fences' lock").clone();
        let fences = primary
            .chain(self.before.stops.indexed().unwrap_or_default())
            .chain(named.keys().copied())
            .collect::<BTreeSet<_>>();
        for fence in fences.into_iter().rev() {
            let Some((_, started_on)) = self.named_identity(fence, named.get(&fence).cloned().flatten()).await? else {
                anyhow::bail!("503 the task of named stop fence {fence} is not in the log yet");
            };
            if started_on == *thread {
                return self.gone_held(thread, Some(fence)).await;
            }
        }
        Ok(None)
    }

    async fn named_identity(
        &self,
        fence: u64,
        known: Option<(TaskId, ThreadId)>,
    ) -> anyhow::Result<Option<(TaskId, ThreadId)>> {
        if known.is_some() {
            return Ok(known);
        }
        let mut found = None;
        self.stores
            .tasks
            .each_through(">", ants_client::requests::Position::from_seq(fence), Some(fence), |entry| {
                if let crate::records::direct_kv::Entry::Put { seq, key, value: Some(value), .. } = entry
                    && seq == fence
                {
                    found = Some((key, value));
                }
            })
            .await?;
        let Some((key, value)) = found else { return Ok(None) };
        let record = ants_proto::TaskRecord::read(&value, &key, fence)?;
        let ants_proto::TaskChange::AttemptStarted { ant, thread, .. } = record.event.change else {
            anyhow::bail!("the named stop fence {fence} is not an attempt start");
        };
        anyhow::ensure!(ant == *self.ant, "the named stop fence {fence} belongs to another ant");
        Ok(Some((record.task.id, thread)))
    }

    async fn adopt_held(&self, held: &Held) -> bool {
        if self.before.starts.owns(held) {
            return true;
        }
        self.before.unsettle([held.fence], false);
        if !self.read_held_fence(held.fence).await {
            return false;
        }
        if !self.before.read_gone(held).await {
            return false;
        }
        self.before.recognize_gone(held).await;
        let done = self.adopt(held).await;
        if done {
            self.forget_held(held.fence).await;
        }
        done
    }

    async fn read_held_fence(&self, fence: u64) -> bool {
        if !self.before.stops.refresh().await {
            return false;
        }
        if !self.before.named_before(fence)
            && let Err(e) =
                super::super::read_again("a held attempt's separate stop note", || self.before.stops.read_fence(fence))
                    .await
        {
            tracing::warn!(
                fence,
                error = format!("{e:#}"),
                "reading a held attempt's separate stop note; keeping the takeover for retry"
            );
            return false;
        }
        if self.before.stops.named_fence(fence, &self.before.instance)
            && let Err(e) = super::super::read_again("indexing a held attempt's separate stop note", || {
                self.before.stops.index_fence(fence, true)
            })
            .await
        {
            tracing::warn!(
                fence,
                error = format!("{e:#}"),
                "indexing a held attempt's separate stop note; the known evidence still settles"
            );
        }
        if let Err(e) =
            super::super::read_again("a held attempt's separate loss", || self.before.stops.read_loss(fence)).await
        {
            tracing::warn!(
                fence,
                error = format!("{e:#}"),
                "reading a held attempt's separate loss; keeping the takeover for retry"
            );
            return false;
        }
        true
    }

    async fn forget_held(&self, fence: u64) {
        self.before.unsettle([fence], true);
        self.before.named.lock().expect("the named fences' lock").remove(&fence);
        self.before.stops.forget_fence(fence).await;
        if (self.before.stops.indexed().is_some_and(|fences| fences.contains(&fence))
            || self.before.stops.named_fence(fence, &self.before.instance))
            && let Err(e) = super::super::read_again("forgetting a separate stop fence", || {
                self.before.stops.index_fence(fence, false)
            })
            .await
        {
            tracing::warn!(
                fence,
                error = format!("{e:#}"),
                "forgetting a separate stop fence; it can be recovered again"
            );
        }
        self.before.stops.forget_lost(fence).await;
    }

    async fn forget_replaced(&self, old: u64, current: u64) {
        if old != current {
            self.forget_held(old).await;
        }
    }

    /// Read a stale queue row's task when it may lag its live replacement; reconstruct the attempt's due row
    /// from the log rather than treating the row as confirmed absence.
    pub(super) async fn held_replacement(&self, entry: &ants_proto::TaskDue) -> anyhow::Result<Option<Held>> {
        let Some(history) = super::super::read_again("a queued task that may already have an attempt", || {
            self.stores.task(&entry.task)
        })
        .await?
        else {
            return Ok(None);
        };
        let Some(attempt) =
            history.task.live_attempt().filter(|a| a.ant == *self.ant && entry.thread.as_ref() == Some(&a.thread))
        else {
            return Ok(None);
        };
        let (fence, thread) = (attempt.fence, attempt.thread.clone());
        let due = super::super::queue::candidate(&history.task, &Default::default(), Utc::now())
            .expect("a live attempt has a due row");
        Ok(Some(Held { due, history, fence, thread }))
    }

    /// Take over the attempt `held`, whose daemon is gone.
    async fn adopt(&self, held: &Held) -> bool {
        let on_commands = held.due.wait.as_ref().is_some_and(|w| w.kind == WaitKind::Command);
        match held.due.reason {
            DueReason::Running => self.end_cut(held).await,
            DueReason::WaitFired if on_commands => self.end_cut(held).await,
            DueReason::Parked if on_commands => {
                super::super::waits::harness_gone(self, held).await;
                true
            }
            _ => true,
        }
    }
}

impl Attempts<'_> {
    /// The ant's due list, read again until the keeper tells it: until then nothing held is settled, the note before
    /// is kept and the inbox holds back wakes ([`Settled`]).
    async fn read_due_until_told(&self) -> Vec<ants_proto::TaskDue> {
        let mut again = READ_DUE_AGAIN;
        loop {
            if let Some(due) = self.read_due().await {
                return due;
            }
            tracing::warn!(?again, "reading the ant's due list as the daemon starts; reading it again");
            tokio::time::sleep(again).await;
            again = again.saturating_mul(2).min(READ_DUE_LONGEST);
        }
    }

    /// End the attempt `held`, whose daemon is gone: interrupted when that daemon's orderly stop cut it, else lost.
    async fn end_cut(&self, held: &Held) -> bool {
        self.before.recognize_gone(held).await;
        match held.task().live_attempt() {
            Some(attempt) if self.before.interrupted(attempt) => self.end_interrupted(held).await,
            _ => self.end_lost(held).await,
        }
    }
}

impl Attempts<'_> {
    /// The fences of the attempts of the ant this daemon's stop cuts, for its [`StopNote`], the dispatcher starting
    /// none from now: those this run started ([`Starts`]), the starts in flight waited for within [`STARTS_WAIT`], the
    /// live ones its machine started that it settled (`Before::cuts`), read from the keeper within [`STOP_NOTE_READ`],
    /// and those the note of the daemon before names that this one has not settled.
    pub async fn stop_cuts(&self) -> Vec<u64> {
        if tokio::time::timeout(STARTS_WAIT, self.before.starts.stop()).await.is_err() {
            tracing::warn!("an attempt's start was not answered in time; the stop note may not name it");
        }
        let before = tokio::time::timeout(STOP_NOTE_READ, self.before.stops.before()).await.unwrap_or_else(|_| {
            self.before.stops.preserve.store(true, Ordering::SeqCst);
            tracing::warn!("the previous stop note is still unread; this stop preserves it and names its own starts");
            None
        });
        let held = tokio::time::timeout(STOP_NOTE_READ, self.held_all()).await.unwrap_or_else(|_| {
            tracing::warn!("the keeper did not tell the live attempts in time; the stop note names those known");
            Vec::new()
        });
        let gone = futures::future::join_all(held.iter().map(|held| async move {
            self.before.read_gone(held).await;
            self.before.recognize_gone(held).await;
        }));
        if tokio::time::timeout(STOP_NOTE_READ, gone).await.is_err() {
            tracing::warn!("the separate Gone events are still unread; the stop names those known by thread");
        }
        let here = held
            .into_iter()
            .filter_map(|held| {
                held.task().live_attempt().filter(|a| a.machine == self.machine).map(|a| (a.fence, a.thread.clone()))
            })
            .collect::<BTreeMap<_, _>>();
        let prior = before.as_ref().map_or_else(Vec::new, |(note, _)| note.fences.clone());
        let losses = here.keys().chain(&prior).copied().collect::<BTreeSet<_>>();
        let here_ref = &here;
        let reads = futures::future::join_all(losses.into_iter().map(|fence| async move {
            if here_ref.contains_key(&fence) && !self.before.named_before(fence) {
                self.before.stops.fence(fence).await;
            }
            self.before.stops.loss(fence).await;
        }));
        if tokio::time::timeout(STOP_NOTE_READ, reads).await.is_err() {
            tracing::warn!(
                "the separate stop notes or losses are still unread; the stop cannot name those held fences"
            );
        }
        let mut fences: BTreeSet<u64> = self.before.starts.fences().into_iter().collect();
        fences.retain(|fence| !self.before.stops.is_lost(*fence));
        fences.extend(
            here.iter()
                .map(|(&fence, thread)| (fence, Some(thread)))
                .chain(prior.iter().map(|&fence| (fence, None)))
                .filter(|(fence, thread)| self.before.cuts(*fence, *thread))
                .map(|(fence, _)| fence),
        );
        fences.into_iter().collect()
    }
}
