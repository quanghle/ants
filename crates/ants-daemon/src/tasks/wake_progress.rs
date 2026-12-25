//! Durable lifecycle evidence for an ant's task wakes, separate from the inbox's withdrawal and delivery markers.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ants_proto::{Envelope, MAX_WAKE_RECORDS, UserId, WakeCapacityHold, WakeRecord, WakeTelemetry};
use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::dispatch::wake_attempt;
use crate::records::direct_kv::{DirectKv, Lookup};
use crate::sync::MutexExt as _;

#[derive(Clone)]
pub(crate) struct Progress {
    kv: DirectKv,
    ant: UserId,
    changed: Arc<tokio::sync::Notify>,
    reconciled: Arc<tokio::sync::Notify>,
    starts: Arc<PendingStarts>,
}

#[derive(Default)]
struct PendingStarts {
    receipts: Mutex<BTreeMap<String, DateTime<Utc>>>,
    ready: tokio::sync::Notify,
}

#[derive(Deserialize, Serialize)]
struct StoredWake {
    #[serde(flatten)]
    wake: WakeRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_probe_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    publish_interrupted: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Stage {
    Discovered,
    Interrupted,
    Queued,
    Delivered,
    Capacity(Option<WakeCapacityHold>),
    SpendClear,
    Admitted,
    Started,
    Probe,
    Retry,
    Reconciled,
}

pub(crate) fn envelope_id<'a>(envelope: &'a Envelope, ant: &UserId) -> Option<&'a str> {
    if envelope.to != *ant || envelope.wake_provider() != Some(crate::provider::ANTS) {
        return None;
    }
    envelope.wake_id().filter(|id| wake_attempt(id).is_some())
}

impl Progress {
    pub(crate) fn new(kv: DirectKv, ant: UserId) -> Self {
        Self { kv, ant, changed: Arc::default(), reconciled: Arc::default(), starts: Arc::default() }
    }

    pub(crate) async fn changed(&self) {
        self.changed.notified().await;
    }

    pub(super) async fn reconciled(&self) {
        self.reconciled.notified().await;
    }

    pub(super) fn notify_reconciled(&self) {
        self.reconciled.notify_one();
    }

    pub(crate) fn envelope_id<'a>(&self, envelope: &'a Envelope) -> Option<&'a str> {
        envelope_id(envelope, &self.ant)
    }

    pub(crate) async fn note(&self, id: &str, stage: Stage, at: DateTime<Utc>) {
        self.persist(id, stage, at).await;
    }

    async fn persist(&self, id: &str, stage: Stage, at: DateTime<Utc>) -> bool {
        match tokio::time::timeout(Duration::from_secs(1), self.record(id, stage, at)).await {
            Ok(Ok(written)) => {
                if written {
                    tracing::info!(ant = %self.ant, wake = id, ?stage, %at, "task wake progress");
                }
                true
            }
            Ok(Err(e)) => {
                tracing::warn!(wake = id, ?stage, error = %e, "recording task wake progress");
                false
            }
            Err(_) => {
                tracing::warn!(wake = id, ?stage, "timed out recording task wake progress");
                false
            }
        }
    }

    /// Retain the first observation even when storage is unavailable.
    pub(crate) fn observe_start(&self, id: &str, at: DateTime<Utc>) {
        self.starts.receipts.locked().entry(id.to_owned()).or_insert(at);
        self.starts.ready.notify_one();
        self.changed.notify_one();
    }

    pub(super) fn start_pending(&self, id: &str) -> bool {
        self.starts.receipts.locked().contains_key(id)
    }

    /// Persist observations beside the inbox so an outage cannot stall a prompt or lose its first output time.
    pub(crate) async fn persist_starts(&self) {
        const FIRST_RETRY: Duration = Duration::from_secs(1);
        const MAX_RETRY: Duration = Duration::from_secs(30);
        let mut retry = FIRST_RETRY;
        loop {
            let pending = self.starts.receipts.locked().clone();
            if pending.is_empty() {
                retry = FIRST_RETRY;
                self.starts.ready.notified().await;
                continue;
            }
            let mut failed = false;
            for (id, at) in pending {
                if self.persist(&id, Stage::Started, at).await {
                    self.starts.receipts.locked().remove(&id);
                    self.changed.notify_one();
                } else {
                    failed = true;
                }
            }
            if failed {
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(MAX_RETRY);
            }
        }
    }

    pub(crate) async fn discover(&self, id: &str) {
        let indexed = tokio::time::timeout(std::time::Duration::from_secs(1), self.index(id)).await;
        if !matches!(indexed, Ok(Ok(()))) {
            tracing::warn!(wake = id, error = ?indexed, "indexing a task wake");
        }
        self.note(id, Stage::Discovered, Utc::now()).await;
    }

    pub(crate) async fn get(&self, id: &str) -> Result<Option<WakeRecord>> {
        Ok(self.load(id).await?.map(|stored| stored.wake))
    }

    pub(super) async fn for_recovery(&self, id: &str) -> Result<Option<(WakeRecord, bool)>> {
        Ok(self.load(id).await?.map(|stored| (stored.wake, stored.publish_interrupted)))
    }

    async fn load(&self, id: &str) -> Result<Option<StoredWake>> {
        self.kv
            .get(ants_proto::wake_record_key(&self.ant, id))
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
    }

    pub(super) async fn begin_probe(&self, id: &str, now: DateTime<Utc>) -> Result<Option<DateTime<Utc>>> {
        if self.record(id, Stage::Probe, now).await? {
            return Ok(Some(now));
        }
        Ok(self
            .load(id)
            .await?
            .filter(|stored| stored.wake.started_at.is_none() && stored.wake.reconcile_attempts == 0)
            .and_then(|stored| stored.first_probe_at))
    }

    /// Set a stage once. Recording a retry claims the single recovery publish.
    pub(crate) async fn record(&self, id: &str, stage: Stage, at: DateTime<Utc>) -> Result<bool> {
        let Some((task, fence, _)) = wake_attempt(id) else { return Ok(false) };
        let key = ants_proto::wake_record_key(&self.ant, id);
        for _ in 0..4 {
            let (found, last) = self.kv.lookup_last(&key).await?;
            if matches!(stage, Stage::Probe | Stage::Retry | Stage::Reconciled) && self.start_pending(id) {
                return Ok(false);
            }
            let missing = matches!(found, Lookup::NoValue);
            let mut stored: StoredWake = match found {
                Lookup::Value(value) => serde_json::from_slice(&value)?,
                Lookup::NoBucket => bail!("the attempts bucket is missing"),
                Lookup::NoValue => StoredWake {
                    first_probe_at: None,
                    publish_interrupted: false,
                    wake: WakeRecord {
                        task: task.clone(),
                        fence,
                        wake_id: id.to_owned(),
                        queued_at: None,
                        delivered_at: None,
                        admitted_at: None,
                        started_at: None,
                        reconcile_attempts: 0,
                        capacity_hold: None,
                        reconciled_at: None,
                    },
                },
            };
            let wake = &mut stored.wake;
            let stamp = |field: &mut Option<DateTime<Utc>>| {
                if field.is_some_and(|previous| !matches!(stage, Stage::Queued) || previous <= at) {
                    return false;
                }
                *field = Some(at);
                true
            };
            let changed = match stage {
                Stage::Discovered => missing,
                Stage::Interrupted => !std::mem::replace(&mut stored.publish_interrupted, true),
                Stage::Queued => stamp(&mut wake.queued_at),
                Stage::Delivered => stamp(&mut wake.delivered_at),
                Stage::Capacity(reason) => {
                    let changed = wake.admitted_at.is_none() && wake.capacity_hold != reason;
                    if changed {
                        wake.capacity_hold = reason;
                    }
                    changed
                }
                Stage::SpendClear => {
                    if wake.capacity_hold == Some(WakeCapacityHold::SpendCap) {
                        wake.capacity_hold = None;
                        true
                    } else {
                        false
                    }
                }
                Stage::Admitted => {
                    let cleared = wake.capacity_hold.take().is_some();
                    stamp(&mut wake.admitted_at) || cleared
                }
                Stage::Started => stamp(&mut wake.started_at),
                Stage::Probe if wake.started_at.is_none() && wake.reconcile_attempts == 0 => {
                    stamp(&mut stored.first_probe_at)
                }
                Stage::Probe => false,
                Stage::Retry if wake.delivered_at.is_some() || wake.admitted_at.is_some() => false,
                Stage::Retry | Stage::Reconciled if wake.started_at.is_none() => {
                    wake.reconcile_attempts = 1;
                    stamp(&mut wake.reconciled_at)
                }
                Stage::Retry | Stage::Reconciled => false,
            };
            if !changed {
                return Ok(false);
            }
            if self.kv.update(&key, serde_json::to_vec(&stored)?, last).await? {
                if !matches!(stage, Stage::Probe) {
                    self.changed.notify_one();
                }
                return Ok(true);
            }
        }
        bail!("the wake record kept changing")
    }

    pub(crate) async fn indexed(&self) -> Result<Vec<String>> {
        self.kv
            .get(ants_proto::wake_index_key(&self.ant))
            .await?
            .map(|value| serde_json::from_slice(&value).map_err(Into::into))
            .transpose()
            .map(Option::unwrap_or_default)
    }

    /// Remember known keys so obsolete records can be removed by exact key.
    async fn index(&self, id: &str) -> Result<()> {
        self.change_index(|ids| {
            if !ids.iter().any(|known| known == id) {
                if ids.len() >= MAX_WAKE_RECORDS {
                    ids.remove(0);
                }
                ids.push(id.to_owned());
            }
        })
        .await
    }

    pub(crate) async fn forget(&self, obsolete: &[String]) -> Result<()> {
        for id in obsolete {
            let key = ants_proto::wake_record_key(&self.ant, id);
            let (found, last) = self.kv.lookup_last(&key).await?;
            if matches!(found, Lookup::Value(_)) && !self.kv.delete_expecting(key, last, None).await? {
                bail!("the obsolete wake record changed");
            }
        }
        self.change_index(|ids| ids.retain(|id| !obsolete.contains(id))).await
    }

    async fn change_index(&self, change: impl Fn(&mut Vec<String>)) -> Result<()> {
        let key = ants_proto::wake_index_key(&self.ant);
        for _ in 0..4 {
            let (found, last) = self.kv.lookup_last(&key).await?;
            let before: Vec<String> = match found {
                Lookup::Value(value) => serde_json::from_slice(&value)?,
                Lookup::NoBucket => bail!("the attempts bucket is missing"),
                Lookup::NoValue => Vec::new(),
            };
            let mut after = before.clone();
            change(&mut after);
            if before == after {
                return Ok(());
            }
            if self.kv.update(&key, serde_json::to_vec(&after)?, last).await? {
                self.changed.notify_one();
                return Ok(());
            }
        }
        bail!("the wake index kept changing")
    }
}

pub(super) fn snapshot(mut wakes: Vec<WakeRecord>, truncated: bool) -> WakeTelemetry {
    wakes.sort_by(|a, b| {
        a.started_at
            .is_some()
            .cmp(&b.started_at.is_some())
            .then(a.queued_at.cmp(&b.queued_at))
            .then(a.wake_id.cmp(&b.wake_id))
    });
    let truncated = truncated || wakes.len() > MAX_WAKE_RECORDS;
    wakes.truncate(MAX_WAKE_RECORDS);
    WakeTelemetry { version: 1, truncated, wakes, queue: None }
}
