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

use std::time::Duration;

use ants_proto::{COLONY_BUCKET, COLONY_HEARTBEAT, COLONY_TTL, ColonyEntry, DueReason, Machine, WaitKind};
use async_nats::jetstream::{self, kv};
use futures::StreamExt as _;

use super::{Attempts, Held};
use crate::bus::relayed::GuardedKv as _;

/// How long a daemon leaves the attempts of another live daemon, as the colony said when it started, before it ends
/// them as lost, unless that daemon puts its entry meanwhile: an entry's lifetime and a heartbeat more.
pub const TAKEOVER_WINDOW: Duration = COLONY_TTL.saturating_add(COLONY_HEARTBEAT);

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
}

impl Before {
    /// What the colony says of the daemon serving the ant before this one, whose entry is `ours`, read before this
    /// daemon enters it.
    pub async fn read(js: &jetstream::Context, ours: &ColonyEntry) -> Self {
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
        Self { colony, entry, instance: ours.instance.clone(), window: TAKEOVER_WINDOW }
    }

    /// No daemon before: every attempt held is this daemon's to end.
    pub fn none(instance: &str) -> Self {
        Self { colony: None, entry: None, instance: instance.to_owned(), window: TAKEOVER_WINDOW }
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
    /// End as lost the attempts of the ant no daemon holds any more: at once those of a daemon the colony did not
    /// show live as this one started, after [`Before::window`] those of one it did, unless it is still live.
    pub(super) async fn settle_held(&self) {
        let (later, now): (Vec<Held>, Vec<Held>) = self
            .held_all()
            .await
            .into_iter()
            .partition(|held| held.task().live_attempt().is_some_and(|a| self.before.may_hold(&a.machine)));
        for held in &now {
            self.adopt(held).await;
        }
        if later.is_empty() {
            return;
        }
        tracing::info!(
            attempts = later.len(),
            window = ?self.before.window,
            "another daemon served the ant as this one started; watching whether it is gone before taking its attempts"
        );
        if !self.before.gone().await {
            tracing::info!("the daemon before is live; leaving its attempts to it");
            return;
        }
        for held in &later {
            // Read again: the attempt may have moved on while the window ran.
            if let Some(held) = self.held_on(&held.thread).await {
                self.adopt(&held).await;
            }
        }
    }

    /// Take over the attempt `held`, whose daemon is gone.
    async fn adopt(&self, held: &Held) {
        let on_commands = held.due.wait.as_ref().is_some_and(|w| w.kind == WaitKind::Command);
        match held.due.reason {
            DueReason::Running => self.end_lost(held).await,
            DueReason::WaitFired if on_commands => self.end_lost(held).await,
            DueReason::Parked if on_commands => super::super::waits::harness_gone(self, held).await,
            _ => {}
        }
    }
}
