//! What the daemon is doing, as its colony entry shows it.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use ants_proto::{
    Activity, ColonyEntry, DailySpendCap, HarnessAgent, HarnessFailing, HarnessLimit, MemoryLow, Paused,
    ServingFallback, SignInNeeded, SilentPrompt, ThreadId, Uuid, WakeQueue, WakeQueueTurn,
};
use chrono::{DateTime, Days, Utc};
use tokio::sync::Notify;

use crate::sync::MutexExt as _;

/// What the daemon is doing, shared by the inbox loop and the heartbeats: the messages being handled, the live
/// harnesses, the agent the latest harness start named, whether the harness is signed out, held back by a provider
/// limit or failing to start, the fallback answering meanwhile, whether memory is low, whether the ant is paused, its
/// drift, the profile it published and why sense keeps none of its data.
#[derive(Debug, Default)]
pub struct Workload {
    handling: AtomicUsize,
    harnesses: AtomicUsize,
    shown: Mutex<Shown>,
    running: Mutex<BTreeMap<(ThreadId, Uuid), Running>>,
    /// When the last message handled ended.
    worked: Mutex<Option<DateTime<Utc>>>,
    /// Wakes the heartbeats when the ant turns idle or working, its harness signed out or in or started with another
    /// agent, a provider limit starts or ends, the harness's start failures hold messages or no longer do, a fallback
    /// starts or stops answering, memory turns low or recovers, the ant is paused or resumed, or its drift, profile or
    /// why sense keeps none of its data changes, so the colony shows it before the next beat.
    changed: Notify,
}

#[derive(Debug)]
struct Running {
    wake: Option<String>,
    progress_at: Option<DateTime<Utc>>,
    held_since: Option<DateTime<Utc>>,
    capacity: Option<ants_proto::WakeCapacityHold>,
    silent: Option<DateTime<Utc>>,
}

fn oldest_silent(running: &BTreeMap<(ThreadId, Uuid), Running>) -> Option<SilentPrompt> {
    running
        .iter()
        .filter_map(|((thread, message), turn)| turn.silent.map(|since| (since, thread, message)))
        .min_by(|(a, at, am), (b, bt, bm)| a.cmp(b).then_with(|| at.cmp(bt)).then_with(|| am.cmp(bm)))
        .map(|(since, thread, _)| SilentPrompt { since, thread: thread.clone() })
}

/// The fields of a [`ColonyEntry`] a [`Workload`] holds as they are shown, each named as in the entry.
#[derive(Debug, Default, Clone)]
struct Shown {
    draining: Option<ants_proto::Unserved>,
    /// None until the inbox first reports, so a starting daemon is not shown as taking no work.
    accepting: Option<bool>,
    stopping: Option<DateTime<Utc>>,
    refusing_since: Option<DateTime<Utc>>,
    agent: Option<HarnessAgent>,
    signed_out: Option<SignInNeeded>,
    limited: Option<HarnessLimit>,
    spend_cap: Option<DailySpendCap>,
    failing: Option<HarnessFailing>,
    fallback: Option<ServingFallback>,
    memory_low: Option<MemoryLow>,
    paused: Option<Paused>,
    drift: Vec<String>,
    profile: Option<String>,
    sense_unkept: Option<String>,
    wake_telemetry: Option<ants_proto::WakeTelemetry>,
    wake_capacity: Option<u32>,
    wake_stall: Option<u64>,
}

impl Shown {
    /// Write every field into `entry`.
    fn stamp(self, entry: &mut ColonyEntry) {
        let Self {
            draining,
            accepting,
            stopping,
            refusing_since,
            agent,
            signed_out,
            limited,
            spend_cap,
            failing,
            fallback,
            memory_low,
            paused,
            drift,
            profile,
            sense_unkept,
            wake_telemetry,
            wake_capacity: _,
            wake_stall: _,
        } = self;
        entry.accepting = if draining.is_some() { Some(false) } else { accepting };
        entry.stopping = stopping;
        entry.refusing_since = (accepting == Some(false)).then_some(refusing_since).flatten();
        if draining.is_some() {
            entry.unserved = draining;
        }
        entry.agent = agent;
        entry.signed_out = signed_out;
        entry.limited = limited;
        entry.spend_cap = spend_cap;
        entry.failing = failing;
        entry.fallback = fallback;
        entry.memory_low = memory_low;
        entry.paused = paused;
        entry.drift = drift;
        entry.profile = profile;
        entry.sense_unkept = sense_unkept;
        entry.wake_telemetry = wake_telemetry;
    }
}

impl Workload {
    pub(crate) fn wake_telemetry(&self, telemetry: Option<ants_proto::WakeTelemetry>) {
        self.set(|s| &mut s.wake_telemetry, telemetry);
    }

    pub(crate) fn set_wake_capacity(&self, capacity: usize) {
        self.set(|s| &mut s.wake_capacity, Some(u32::try_from(capacity).unwrap_or(u32::MAX)));
    }

    pub(crate) fn set_wake_stall(&self, stall: Option<std::time::Duration>) {
        let ms = stall.map(|limit| u64::try_from(limit.as_millis()).unwrap_or(u64::MAX));
        self.set(|s| &mut s.wake_stall, ms);
    }

    pub(crate) fn drain(&self, status: ants_proto::Unserved) {
        self.set(|s| &mut s.draining, Some(status));
    }

    /// Whether the inbox takes new work, noting since when it takes none.
    pub(crate) fn set_accepting(&self, accepting: bool) {
        let mut shown = self.shown.locked();
        if shown.accepting != Some(accepting) {
            shown.accepting = Some(accepting);
            shown.refusing_since = (!accepting).then(Utc::now);
            self.changed.notify_one();
        }
    }

    /// The inbox takes no more work as the daemon stops, from now on.
    pub(crate) fn stop_taking(&self) {
        self.set_accepting(false);
        self.set(|s| &mut s.stopping, Some(Utc::now()));
    }

    #[cfg(test)]
    pub(crate) fn taking_stopped(&self) -> bool {
        self.shown.locked().stopping.is_some()
    }

    pub(crate) fn draining(&self) -> bool {
        self.shown.locked().draining.is_some()
    }

    /// Count a message as handled until the returned guard drops.
    pub fn working(&self) -> Working<'_> {
        self.start(None, None, None)
    }

    /// Count `envelope` as handled, naming its task wake when it is the daemon's own.
    pub(crate) fn working_on(&self, envelope: &ants_proto::Envelope) -> Working<'_> {
        let wake = envelope
            .wake_id()
            .filter(|_| envelope.wake_provider() == Some(crate::provider::ANTS))
            .filter(|id| crate::tasks::dispatch::wake_attempt(id).is_some())
            .map(str::to_owned);
        self.start(Some(envelope.thread_id.clone()), Some(envelope.id), wake)
    }

    fn start(&self, thread: Option<ThreadId>, message: Option<Uuid>, wake: Option<String>) -> Working<'_> {
        let key = thread.zip(message);
        if let Some(key) = &key {
            self.running.locked().insert(
                key.clone(),
                Running { wake, progress_at: None, held_since: None, capacity: None, silent: None },
            );
        }
        if self.handling.fetch_add(1, Ordering::Relaxed) == 0 {
            self.changed.notify_one();
        }
        Working { workload: self, key }
    }

    /// The pool admitted the prompt, so it can hold a later wake behind it.
    pub(crate) fn admitted(&self, thread: &ThreadId, message: Uuid) {
        if let Some(turn) = self.running.locked().get_mut(&(thread.clone(), message)) {
            turn.progress_at.get_or_insert_with(Utc::now);
            turn.capacity = None;
        }
    }

    /// The pool's latest hold on `message`, cleared when a harness takes it.
    pub(crate) fn waiting_for(&self, thread: &ThreadId, message: Uuid, capacity: Option<ants_proto::WakeCapacityHold>) {
        if let Some(turn) = self.running.locked().get_mut(&(thread.clone(), message))
            && turn.progress_at.is_none()
        {
            turn.capacity = capacity;
        }
    }

    /// Whether `message` reached a harness and what holds it if it has not; none for a message no longer handled.
    pub(crate) fn prompt_place(
        &self,
        thread: &ThreadId,
        message: Uuid,
    ) -> Option<(bool, Option<ants_proto::WakeCapacityHold>)> {
        let running = self.running.locked();
        let turn = running.get(&(thread.clone(), message))?;
        Some((turn.progress_at.is_some(), turn.capacity))
    }

    /// The harness made progress: a tool call's start or change, text, a thought or a plan.
    pub(crate) fn progressed(&self, thread: &ThreadId, message: Uuid) {
        let mut running = self.running.locked();
        let old = oldest_silent(&running);
        if let Some(turn) = running.get_mut(&(thread.clone(), message)) {
            turn.progress_at = Some(Utc::now());
            turn.capacity = None;
            turn.silent = None;
        }
        if old != oldest_silent(&running) {
            self.changed.notify_one();
        }
    }

    /// The prompt on `thread` passed its stall report; `None` clears only this message, never another on the thread.
    pub(crate) fn set_silent(&self, thread: &ThreadId, message: Uuid, since: Option<DateTime<Utc>>) {
        let mut running = self.running.locked();
        let old = oldest_silent(&running);
        if let Some(turn) = running.get_mut(&(thread.clone(), message)) {
            turn.silent = since;
        }
        if old != oldest_silent(&running) {
            self.changed.notify_one();
        }
    }

    /// Exclude only the time the daemon holds the prompt, including overlapping holds.
    pub(crate) fn held(&self, thread: &ThreadId, message: Uuid, held: bool) {
        let mut running = self.running.locked();
        let old = oldest_silent(&running);
        if let Some(turn) = running.get_mut(&(thread.clone(), message)) {
            if held {
                turn.held_since.get_or_insert_with(Utc::now);
            } else if let Some(since) = turn.held_since.take() {
                let now = Utc::now();
                if let Some(progress) = turn.progress_at.as_mut() {
                    *progress += now - since.max(*progress);
                }
                if let Some(silent) = turn.silent.as_mut() {
                    *silent += now - since.max(*silent);
                }
            }
        }
        if old != oldest_silent(&running) {
            self.changed.notify_one();
        }
    }

    pub fn set_harnesses(&self, live: usize) {
        self.harnesses.store(live, Ordering::Relaxed);
    }

    /// Set the field of [`Shown`] that `field` picks to `value`, waking the heartbeats if that changes it.
    fn set<T: PartialEq>(&self, field: impl FnOnce(&mut Shown) -> &mut T, value: T) {
        let mut shown = self.shown.locked();
        let current = field(&mut shown);
        if *current != value {
            *current = value;
            self.changed.notify_one();
        }
    }

    /// Note the agent a harness just started with named itself as, `None` when it did not name itself.
    pub fn set_agent(&self, agent: Option<HarnessAgent>) {
        self.set(|shown| &mut shown.agent, agent);
    }

    pub fn agent(&self) -> Option<HarnessAgent> {
        self.shown.locked().agent.clone()
    }

    /// Note the harness as signed out, or with `None` as signed in.
    pub fn set_signed_out(&self, signed_out: Option<SignInNeeded>) {
        self.set(|shown| &mut shown.signed_out, signed_out);
    }

    pub fn signed_out(&self) -> Option<SignInNeeded> {
        self.shown.locked().signed_out.clone()
    }

    /// Note the provider limit messages wait out, or with `None` that they no longer wait.
    pub fn set_limited(&self, limited: Option<HarnessLimit>) {
        self.set(|shown| &mut shown.limited, limited);
    }

    pub fn limited(&self) -> Option<HarnessLimit> {
        self.shown.locked().limited.clone()
    }

    /// Note the ant's own or shared daily spend cap, retaining when it was first seen for this UTC day.
    pub fn set_spend_cap(&self, reached: bool) {
        let now = Utc::now();
        let cap = reached.then(|| {
            let until = now.date_naive().and_hms_opt(0, 0, 0).expect("midnight").and_utc() + Days::new(1);
            DailySpendCap { since: now, until }
        });
        let mut shown = self.shown.locked();
        if shown.spend_cap.as_ref().is_some_and(|old| cap.as_ref().is_some_and(|new| old.until == new.until)) {
            return;
        }
        if shown.spend_cap != cap {
            shown.spend_cap = cap;
            self.changed.notify_one();
        }
    }

    /// Note that the harness's start failures hold the messages, or with `None` that they no longer do.
    pub fn set_failing(&self, failing: Option<HarnessFailing>) {
        self.set(|shown| &mut shown.failing, failing);
    }

    pub fn failing(&self) -> Option<HarnessFailing> {
        self.shown.locked().failing.clone()
    }

    /// Note the fallback answering for the ant's own harness, or with `None` that the ant's own answers again.
    pub fn set_fallback(&self, fallback: Option<ServingFallback>) {
        self.set(|shown| &mut shown.fallback, fallback);
    }

    pub fn fallback(&self) -> Option<ServingFallback> {
        self.shown.locked().fallback.clone()
    }

    /// Note that memory is low, or with `None` that it is not. Only turning low or recovering wakes the heartbeats.
    pub fn set_memory_low(&self, low: Option<MemoryLow>) {
        let mut shown = self.shown.locked();
        let changed = shown.memory_low.is_some() != low.is_some();
        shown.memory_low = low;
        if changed {
            self.changed.notify_one();
        }
    }

    pub fn memory_low(&self) -> Option<MemoryLow> {
        self.shown.locked().memory_low.clone()
    }

    /// Note the ant as paused, or with `None` as resumed.
    pub fn set_paused(&self, paused: Option<Paused>) {
        self.set(|shown| &mut shown.paused, paused);
    }

    pub fn paused(&self) -> Option<Paused> {
        self.shown.locked().paused.clone()
    }

    /// Note the fields of the ant's shared settings its machine's config sets otherwise.
    pub fn set_drift(&self, drift: Vec<String>) {
        self.set(|shown| &mut shown.drift, drift);
    }

    pub fn drift(&self) -> Vec<String> {
        self.shown.locked().drift.clone()
    }

    /// Note the profile the ant's confirmed persona holds, or with `None` that it holds none.
    pub fn set_profile(&self, profile: Option<String>) {
        self.set(|shown| &mut shown.profile, profile);
    }

    pub fn profile(&self) -> Option<String> {
        self.shown.locked().profile.clone()
    }

    /// Note why sense, the ant's provider, keeps none of its data here, or with `None` that it keeps them.
    pub fn set_sense_unkept(&self, why: Option<String>) {
        self.set(|shown| &mut shown.sense_unkept, why);
    }

    pub fn sense_unkept(&self) -> Option<String> {
        self.shown.locked().sense_unkept.clone()
    }

    pub fn handling(&self) -> usize {
        self.handling.load(Ordering::Relaxed)
    }

    /// When the last message handled ended; none before the first.
    pub fn worked(&self) -> Option<DateTime<Utc>> {
        *self.worked.locked()
    }

    pub fn harnesses(&self) -> usize {
        self.harnesses.load(Ordering::Relaxed)
    }

    pub fn activity(&self) -> Activity {
        if self.handling() == 0 { Activity::Idle } else { Activity::Working }
    }

    /// Write the current workload into `entry`.
    pub fn stamp(&self, entry: &mut ColonyEntry) {
        let count = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
        entry.activity = self.activity();
        entry.handling = count(self.handling());
        entry.harnesses = count(self.harnesses());
        let shown = self.shown.locked().clone();
        let capacity = shown.wake_capacity;
        let stall = shown.wake_stall;
        shown.stamp(entry);
        entry.silent = oldest_silent(&self.running.locked());
        self.stamp_queue(entry, capacity, stall);
    }

    fn stamp_queue(&self, entry: &mut ColonyEntry, capacity: Option<u32>, stall_report_ms: Option<u64>) {
        if let Some(telemetry) = &mut entry.wake_telemetry {
            telemetry.queue = Some(WakeQueue {
                capacity,
                stall_report_ms,
                running: self
                    .running
                    .locked()
                    .iter()
                    .filter_map(|((thread, _), turn)| {
                        Some(WakeQueueTurn {
                            thread: thread.clone(),
                            wake: turn.wake.clone(),
                            progress_at: turn.progress_at?,
                            held: turn.held_since.is_some(),
                        })
                    })
                    .collect(),
            });
        }
    }

    /// Whether `entry` shows the current activity and every field a change of which wakes the heartbeats; the counts
    /// of messages in hand and of harnesses are not compared.
    pub(super) fn shown_by(&self, entry: &ColonyEntry) -> bool {
        let mut stamped = entry.clone();
        let shown = self.shown.locked().clone();
        let capacity = shown.wake_capacity;
        let stall = shown.wake_stall;
        shown.stamp(&mut stamped);
        stamped.silent = oldest_silent(&self.running.locked());
        self.stamp_queue(&mut stamped, capacity, stall);
        entry.activity == self.activity() && stamped == *entry
    }

    /// Resolves once something the colony shows changed: at once if it did since the last wait.
    pub(super) async fn changed(&self) {
        self.changed.notified().await;
    }
}

/// A message being handled, counted in its [`Workload`] while alive.
pub struct Working<'a> {
    workload: &'a Workload,
    key: Option<(ThreadId, Uuid)>,
}

impl Drop for Working<'_> {
    fn drop(&mut self) {
        let workload = self.workload;
        if let Some(key) = &self.key {
            let mut running = workload.running.locked();
            let old = oldest_silent(&running);
            running.remove(key);
            if old != oldest_silent(&running) {
                workload.changed.notify_one();
            }
        }
        *workload.worked.locked() = Some(Utc::now());
        if workload.handling.fetch_sub(1, Ordering::Relaxed) == 1 {
            workload.changed.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::colony::tests::entry;

    #[test]
    fn a_daily_cap_names_its_first_observation_and_expires_at_utc_midnight() {
        let workload = Workload::default();
        let mut stamped = entry("dev-a", &[]);
        workload.set_spend_cap(true);
        workload.stamp(&mut stamped);
        let cap = stamped.spend_cap.clone().unwrap();
        assert_eq!(cap.until.time(), chrono::NaiveTime::MIN);
        assert!(cap.since < cap.until && cap.until - cap.since <= chrono::TimeDelta::days(1));
        assert!(workload.shown_by(&stamped));
        workload.set_spend_cap(true);
        workload.stamp(&mut stamped);
        assert_eq!(stamped.spend_cap, Some(cap));
        workload.set_spend_cap(false);
        assert!(!workload.shown_by(&stamped));
        workload.stamp(&mut stamped);
        assert_eq!(stamped.spend_cap, None);
    }

    #[test]
    fn drain_health_and_wake_evidence_share_the_heartbeat() {
        let workload = Workload::default();
        let mut stamped = entry("dev-a", &[]);
        let telemetry = ants_proto::WakeTelemetry { version: 1, truncated: false, wakes: Vec::new(), queue: None };
        workload.wake_telemetry(Some(telemetry.clone()));
        let since = Utc::now();
        let drain = ants_proto::Unserved {
            since,
            error: "draining for config reload".to_owned(),
            retry_at: since + chrono::TimeDelta::minutes(5),
            reload: Some(ants_proto::ReloadDrain { requested: None }),
        };
        workload.drain(drain.clone());
        workload.stamp(&mut stamped);
        assert_eq!(
            stamped.wake_telemetry,
            Some(ants_proto::WakeTelemetry {
                queue: Some(WakeQueue { capacity: None, stall_report_ms: None, running: Vec::new() }),
                ..telemetry
            })
        );
        assert_eq!(stamped.unserved.as_ref(), Some(&drain));
        assert!(workload.shown_by(&stamped));

        workload.wake_telemetry(None);
        assert!(!workload.shown_by(&stamped));
        workload.stamp(&mut stamped);
        assert!(stamped.wake_telemetry.is_none());
        assert_eq!(stamped.unserved, Some(drain));
    }

    #[test]
    fn a_prompt_keeps_its_first_harness_progress_when_admission_is_observed_later() {
        let workload = Workload::default();
        let thread = ThreadId::generate();
        let envelope = ants_proto::Envelope::on_thread(
            thread.clone(),
            ants_test_support::human(),
            ants_test_support::user("dev-a"),
            "go",
        );
        let working = workload.working_on(&envelope);
        assert_eq!(workload.prompt_place(&thread, envelope.id), Some((false, None)));
        workload.waiting_for(&thread, envelope.id, Some(ants_proto::WakeCapacityHold::PoolAtCapacity));
        assert_eq!(
            workload.prompt_place(&thread, envelope.id),
            Some((false, Some(ants_proto::WakeCapacityHold::PoolAtCapacity)))
        );
        workload.progressed(&thread, envelope.id);
        assert_eq!(workload.prompt_place(&thread, envelope.id), Some((true, None)));
        let latest = workload.running.locked().get(&(thread.clone(), envelope.id)).unwrap().progress_at;
        workload.admitted(&thread, envelope.id);
        assert_eq!(workload.running.locked().get(&(thread.clone(), envelope.id)).unwrap().progress_at, latest);
        drop(working);
        assert_eq!(workload.prompt_place(&thread, envelope.id), None);
    }

    #[test]
    fn silent_prompts_publish_the_oldest_by_message_clear_on_progress_and_notify_the_next_heartbeat() {
        let workload = Workload::default();
        let mut stamped = entry("dev-a", &[]);
        let (one, two): (ThreadId, ThreadId) = ("a".parse().unwrap(), "b".parse().unwrap());
        let envelope = |thread: &ThreadId| {
            ants_proto::Envelope::on_thread(
                thread.clone(),
                ants_test_support::human(),
                ants_test_support::user("dev-a"),
                "go",
            )
        };
        let (first, second, third) = (envelope(&one), envelope(&two), envelope(&one));
        let (first_work, second_work, third_work) =
            (workload.working_on(&first), workload.working_on(&second), workload.working_on(&third));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "starting work wakes");
        let (older, newer) = (Utc::now() - chrono::TimeDelta::minutes(10), Utc::now());
        workload.set_silent(&two, second.id, Some(newer));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some());
        workload.stamp(&mut stamped);
        assert_eq!(stamped.silent, Some(SilentPrompt { since: newer, thread: two.clone() }));
        workload.set_silent(&one, first.id, Some(older));
        workload.set_silent(&one, third.id, Some(older));
        workload.stamp(&mut stamped);
        assert_eq!(stamped.silent, Some(SilentPrompt { since: older, thread: one.clone() }));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "a new oldest wakes");
        workload.set_silent(&one, first.id, None);
        assert!(workload.shown_by(&stamped), "a second message on the same thread remains silent");
        workload.progressed(&one, third.id);
        assert!(!workload.shown_by(&stamped), "the next oldest is due");
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some());
        workload.stamp(&mut stamped);
        assert_eq!(stamped.silent, Some(SilentPrompt { since: newer, thread: two }));
        workload.set_silent(&one, third.id, None);
        assert!(workload.shown_by(&stamped), "clearing an old message cannot clear another's silence");
        drop(second_work);
        assert!(!workload.shown_by(&stamped), "dropping a silent prompt clears it");
        workload.stamp(&mut stamped);
        assert_eq!(stamped.silent, None);
        drop((first_work, third_work));
    }

    #[test]
    fn held_time_moves_a_silent_prompt_without_losing_its_heartbeat_order() {
        let workload = Workload::default();
        let mut stamped = entry("dev-a", &[]);
        let (one, two): (ThreadId, ThreadId) = ("a".parse().unwrap(), "b".parse().unwrap());
        let envelope = |thread: &ThreadId| {
            ants_proto::Envelope::on_thread(
                thread.clone(),
                ants_test_support::human(),
                ants_test_support::user("dev-a"),
                "go",
            )
        };
        let (first, second) = (envelope(&one), envelope(&two));
        let (_first, _second) = (workload.working_on(&first), workload.working_on(&second));
        let old = Utc::now() - chrono::TimeDelta::hours(1);
        workload.set_silent(&one, first.id, Some(old));
        workload.set_silent(&two, second.id, Some(old + chrono::TimeDelta::minutes(5)));
        workload.held(&one, first.id, true);
        workload.held(&one, first.id, true);
        workload.stamp(&mut stamped);
        assert_eq!(stamped.silent.as_ref().unwrap().thread, one);
        workload.held(&one, first.id, false);
        workload.stamp(&mut stamped);
        assert!(stamped.silent.as_ref().unwrap().since >= old);
        assert_eq!(stamped.silent.as_ref().unwrap().thread, one);
        let newer = old + chrono::TimeDelta::minutes(10);
        workload.set_silent(&one, first.id, Some(newer));
        workload.stamp(&mut stamped);
        assert_eq!(stamped.silent, Some(SilentPrompt { since: old + chrono::TimeDelta::minutes(5), thread: two }));
    }

    #[test]
    fn wake_queue_tracks_threads_once_and_keeps_progress_until_the_last_handler_ends() {
        let workload = Workload::default();
        let mut stamped = entry("dev-a", &[]);
        workload.set_wake_capacity(2);
        workload.wake_telemetry(Some(ants_proto::WakeTelemetry {
            version: 1,
            truncated: false,
            wakes: Vec::new(),
            queue: None,
        }));
        let thread = ThreadId::generate();
        let other = ThreadId::generate();
        let envelope = |thread: &ThreadId, wake: Option<&str>| {
            let e = ants_proto::Envelope::on_thread(
                thread.clone(),
                ants_test_support::user("dev-a"),
                ants_test_support::user("dev-a"),
                String::new(),
            );
            match wake {
                Some(wake) => e.woken_by(crate::provider::ANTS).waking(wake.to_owned()),
                None => e,
            }
        };
        let first_envelope = envelope(&thread, Some("task:sq-run:3:start"));
        let second_envelope = envelope(&thread, None);
        let first = workload.working_on(&first_envelope);
        let second = workload.working_on(&second_envelope);
        workload.stamp(&mut stamped);
        let queue = stamped.wake_telemetry.as_ref().unwrap().queue.as_ref().unwrap();
        assert_eq!(queue.capacity, Some(2));
        assert!(queue.running.is_empty(), "slot waiters are not running work");
        workload.admitted(&thread, first_envelope.id);
        workload.admitted(&thread, second_envelope.id);
        workload.stamp(&mut stamped);
        let queue = stamped.wake_telemetry.as_ref().unwrap().queue.as_ref().unwrap();
        assert_eq!(queue.running.len(), 2);
        assert!(queue.running.iter().any(|turn| turn.wake.as_deref() == Some("task:sq-run:3:start")));
        assert!(queue.running.iter().any(|turn| turn.wake.is_none()));
        workload.progressed(&other, first_envelope.id);
        workload.stamp(&mut stamped);
        let queue = stamped.wake_telemetry.as_ref().unwrap().queue.as_ref().unwrap();
        assert_eq!(queue.running.len(), 2);
        workload.progressed(&thread, first_envelope.id);
        workload.stamp(&mut stamped);
        let latest = stamped
            .wake_telemetry
            .as_ref()
            .unwrap()
            .queue
            .as_ref()
            .unwrap()
            .running
            .iter()
            .find(|turn| turn.wake.is_none())
            .unwrap()
            .progress_at;
        assert!(workload.shown_by(&stamped));
        drop(first);
        workload.stamp(&mut stamped);
        assert_eq!(stamped.wake_telemetry.as_ref().unwrap().queue.as_ref().unwrap().running[0].progress_at, latest);
        drop(second);
        workload.stamp(&mut stamped);
        assert!(stamped.wake_telemetry.as_ref().unwrap().queue.as_ref().unwrap().running.is_empty());
        assert!(workload.shown_by(&stamped));
        let held = workload.working_on(&first_envelope);
        workload.admitted(&thread, first_envelope.id);
        workload.held(&thread, first_envelope.id, true);
        workload.stamp(&mut stamped);
        assert!(stamped.wake_telemetry.as_ref().unwrap().queue.as_ref().unwrap().running[0].held);
        workload.held(&thread, first_envelope.id, false);
        workload.stamp(&mut stamped);
        assert!(!stamped.wake_telemetry.as_ref().unwrap().queue.as_ref().unwrap().running[0].held);
        drop(held);
    }

    #[test]
    fn readiness_is_unreported_until_the_inbox_reports_and_a_stop_is_marked() {
        let workload = Workload::default();
        let mut stamped = entry("dev-a", &[]);
        workload.stamp(&mut stamped);
        assert_eq!((stamped.accepting, stamped.stopping), (None, None), "a starting daemon says nothing yet");
        workload.set_accepting(true);
        workload.stamp(&mut stamped);
        assert_eq!((stamped.accepting, stamped.stopping, stamped.refusing_since), (Some(true), None, None));
        workload.set_accepting(false);
        workload.stamp(&mut stamped);
        let refusing = stamped.refusing_since.expect("since when it takes no work");
        workload.stop_taking();
        workload.stamp(&mut stamped);
        assert_eq!((stamped.accepting, stamped.refusing_since), (Some(false), Some(refusing)), "kept while refusing");
        assert!(stamped.stopping.is_some(), "a stop is marked, not left as taking no work");
    }

    #[test]
    fn workload_counts_messages_in_hand_and_signals_turns() {
        let workload = Workload::default();
        let mut stamped = entry("dev-a", &[]);
        workload.set_harnesses(2);
        workload.stamp(&mut stamped);
        assert_eq!((stamped.activity, stamped.handling, stamped.harnesses), (Activity::Idle, 0, 2));

        let first = workload.working();
        let second = workload.working();
        workload.stamp(&mut stamped);
        assert_eq!((stamped.activity, stamped.handling), (Activity::Working, 2));
        drop(first);
        assert_eq!(workload.activity(), Activity::Working);
        drop(second);
        assert_eq!(workload.activity(), Activity::Idle);

        // Turning working and turning idle each leave a wakeup, which a later waiter takes at once.
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some());

        let out = SignInNeeded { since: Utc::now(), sign_in: Some("copilot login".to_owned()) };
        workload.set_signed_out(Some(out.clone()));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "signing out shows at once");
        workload.set_signed_out(Some(out.clone()));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_none(), "nothing new");
        workload.stamp(&mut stamped);
        assert_eq!(stamped.signed_out, Some(out));
        workload.set_signed_out(None);
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "signing in shows at once");
        workload.stamp(&mut stamped);
        assert_eq!(stamped.signed_out, None);

        let agent = HarnessAgent { name: "copilot".to_owned(), version: "1.0.3".to_owned() };
        workload.set_agent(Some(agent.clone()));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "a new agent shows at once");
        workload.set_agent(Some(agent.clone()));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_none(), "the same agent again");
        workload.stamp(&mut stamped);
        assert_eq!(stamped.agent, Some(agent));

        let now = Utc::now();
        let limited = HarnessLimit { kind: ants_proto::LimitKind::Quota, since: now, until: now };
        workload.set_limited(Some(limited.clone()));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "a limit shows at once");
        workload.stamp(&mut stamped);
        assert_eq!(stamped.limited, Some(limited));
        workload.set_limited(None);
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "its end too");

        let fallback = ServingFallback { name: "claude:opus".to_owned(), since: now };
        workload.set_fallback(Some(fallback.clone()));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "a fallback shows at once");
        workload.stamp(&mut stamped);
        assert_eq!(stamped.fallback, Some(fallback));

        let low = MemoryLow { since: now, available: 900 << 20, max_harnesses: 1 };
        workload.set_memory_low(Some(low.clone()));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "low memory shows at once");
        let lower = MemoryLow { available: 800 << 20, ..low };
        workload.set_memory_low(Some(lower.clone()));
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_none(), "a new reading waits a beat");
        workload.stamp(&mut stamped);
        assert_eq!(stamped.memory_low, Some(lower));
        workload.set_memory_low(None);
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "recovering too");

        let profile = Some("Good for Rust daemons.".to_owned());
        workload.set_profile(profile.clone());
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "a profile shows at once");
        workload.set_profile(profile.clone());
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_none(), "the same profile again");
        workload.stamp(&mut stamped);
        assert_eq!(stamped.profile, profile);
        workload.set_profile(None);
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "its drop too");
        workload.stamp(&mut stamped);
        assert_eq!(stamped.profile, None);

        let why = Some("no host credentials".to_owned());
        workload.set_sense_unkept(why.clone());
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_some(), "sense keeping none shows");
        workload.set_sense_unkept(why.clone());
        assert!(futures::FutureExt::now_or_never(workload.changed.notified()).is_none(), "the same reason again");
        workload.stamp(&mut stamped);
        assert_eq!(stamped.sense_unkept, why);
        workload.set_sense_unkept(None);
        workload.stamp(&mut stamped);
        assert_eq!(stamped.sense_unkept, None);
    }
}
