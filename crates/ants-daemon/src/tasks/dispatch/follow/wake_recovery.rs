//! Reconcile and report current task wakes without disturbing in-flight deliveries.

use ants_proto::{DueReason, TaskDue, WakeRecord};
use anyhow::Result;
use chrono::{TimeDelta, Utc};

use super::Dispatcher;
use crate::tasks::dispatch::{AttemptWake, Held, Hold, wake_attempt, wake_is_current, wake_is_current_at, wake_text};
use crate::tasks::waits;
use crate::tasks::wake_progress::{Stage, snapshot};

const WAKE_START: TimeDelta = TimeDelta::minutes(5);
const WAKE_CAPACITY: TimeDelta = TimeDelta::minutes(15);
const WAKE_PROBE_WINDOW: TimeDelta = TimeDelta::minutes(5);

impl Dispatcher<'_> {
    /// Snapshot on a progress or task-queue change, beside dispatch, and revisit overdue wakes periodically.
    pub(super) async fn monitor_wakes(&self, held: &impl Fn() -> Hold, workload: &crate::colony::Workload) {
        let Some(entries) = &self.entries else {
            return std::future::pending().await;
        };
        let progress = self.wakes.progress();
        let mut entries = entries.subscribe();
        loop {
            let _ = entries.borrow_and_update();
            let mut hold = held();
            if self.pause.get().is_some() {
                hold.held = Some(Held::Paused);
            }
            let result = crate::sync::boxed(|| async {
                let due = crate::tasks::read_again("the ant's task queue", || self.stores.due(self.ant)).await?;
                self.observe_wakes(&due, hold, workload).await
            })
            .await;
            if let Err(e) = result {
                workload.wake_telemetry(None);
                tracing::warn!(error = %e, "reconciling task wakes");
            }
            tokio::select! {
                () = progress.changed() => {}
                result = entries.changed() => if result.is_err() { return },
                () = tokio::time::sleep(self.retry) => {}
            }
        }
    }

    pub(super) async fn observe_wakes(
        &self,
        due: &[TaskDue],
        hold: Hold,
        workload: &crate::colony::Workload,
    ) -> Result<()> {
        let progress = self.wakes.progress();
        let indexed = progress.indexed().await?;
        let indexed_full = indexed.len() >= ants_proto::MAX_WAKE_RECORDS;
        let mut obsolete = Vec::new();
        let mut records = Vec::new();
        let mut handled_overdue = false;
        let capped = self.daily_capped(hold).await?;
        workload.set_spend_cap(capped);
        for entry in due.iter().filter(|entry| entry.fence.is_some()) {
            let Some(task) = crate::tasks::read_again("a wake's task", || self.stores.last(&entry.task)).await? else {
                continue;
            };
            let Some(fence) =
                entry.fence.filter(|fence| task.live_attempt().is_some_and(|attempt| attempt.fence == *fence))
            else {
                continue;
            };
            let wait = task.wait.as_ref().filter(|wait| wait.fence == fence);
            let mut ids = indexed
                .iter()
                .filter(|id| wake_attempt(id).is_some_and(|(task, _, _)| task == entry.task))
                .cloned()
                .collect::<Vec<_>>();
            let derived = match wait {
                Some(wait) if !wait.is_armed() && !waits::answered(&task) => {
                    Some(waits::wake_id(&entry.task, fence, wait))
                }
                Some(_) => None,
                None => Some(crate::tasks::dispatch::start_wake_id(&entry.task, fence)),
            };
            if let Some(id) = derived
                && !ids.contains(&id)
            {
                ids.push(id);
            }
            for id in ids {
                let Some((_, found_fence, what)) = wake_attempt(&id) else { continue };
                let current = found_fence == fence
                    && if what == AttemptWake::Remind && wait.is_some() {
                        crate::tasks::read_again("a wake's reminder history", || {
                            self.stores.attempt_history(&entry.task, fence)
                        })
                        .await?
                        .is_some_and(|history| wake_is_current(&history, fence, what))
                    } else {
                        wake_is_current_at(&task, fence, what, None)
                    };
                if !current {
                    obsolete.push(id);
                    continue;
                }
                let now = Utc::now();
                let existing = progress.for_recovery(&id).await?;
                let can_recover = entry.reason == DueReason::WaitFired
                    && matches!(what, AttemptWake::Wait { .. } | AttemptWake::Input { .. })
                    && !waits::answered(&task);
                let (mut record, publish_interrupted) = match existing {
                    Some(record) => record,
                    None if can_recover && now - entry.since >= WAKE_START => {
                        progress.discover(&id).await;
                        let Some(record) = progress.get(&id).await? else { continue };
                        (record, false)
                    }
                    None => continue,
                };
                let trails = task.live_attempt().map_or_default(|a| a.trails);
                if !handled_overdue
                    && self.settings.on
                    && hold.for_attempt(trails).is_none()
                    && !capped
                    && record.capacity_hold != Some(ants_proto::WakeCapacityHold::SpendCap)
                    && self.wakes.has_room()
                    && can_recover
                    && !progress.start_pending(&id)
                    && (overdue(entry, &record, now) || interrupted_publish(&record, publish_interrupted))
                {
                    let (handled, fresh) = self.reconcile(entry, record, what, now).await?;
                    handled_overdue = handled;
                    let Some(fresh) = fresh else { continue };
                    record = fresh;
                }
                records.push(record);
            }
        }
        self.forget_obsolete_wakes(due, indexed, obsolete).await?;
        for record in &mut records {
            if progress.start_pending(&record.wake_id) {
                record.reconcile_attempts = 0;
                record.reconciled_at = None;
            }
        }
        workload.wake_telemetry(Some(snapshot(records, indexed_full)));
        Ok(())
    }

    async fn daily_capped(&self, hold: Hold) -> Result<bool> {
        if hold.held == Some(Held::Capped) {
            return Ok(true);
        }
        match self.ledger {
            Some(ledger) => Ok(ledger.daily_reached().await?.is_some()),
            None => Ok(false),
        }
    }

    async fn forget_obsolete_wakes(
        &self,
        due: &[TaskDue],
        indexed: Vec<String>,
        mut obsolete: Vec<String>,
    ) -> Result<()> {
        // The index is read after the queue. Verify entries absent from that snapshot before deleting them.
        for id in indexed {
            let Some((task, fence, what)) = wake_attempt(&id) else {
                obsolete.push(id);
                continue;
            };
            if due.iter().any(|entry| entry.task == task && entry.fence == Some(fence)) {
                continue;
            }
            if crate::tasks::read_again("an obsolete wake's task", || self.stores.last(&task))
                .await?
                .is_none_or(|task| !wake_is_current_at(&task, fence, what, None))
            {
                obsolete.push(id);
            }
        }
        if !obsolete.is_empty() {
            self.wakes.progress().forget(&obsolete).await?;
        }
        Ok(())
    }

    async fn reconcile(
        &self,
        entry: &TaskDue,
        record: WakeRecord,
        what: AttemptWake,
        now: chrono::DateTime<Utc>,
    ) -> Result<(bool, Option<WakeRecord>)> {
        let progress = self.wakes.progress();
        let fence = record.fence;
        let id = &record.wake_id;
        let current = async || -> Result<bool> {
            Ok(crate::tasks::read_again("a wake to reconcile", || self.stores.last(&entry.task))
                .await?
                .is_some_and(|task| wake_is_current_at(&task, fence, what, None))
                && self.pause.get().is_none()
                && !progress.start_pending(id))
        };
        if !current().await? {
            return Ok((false, Some(record)));
        }
        let Some(fresh) = progress.get(id).await? else { return Ok((false, None)) };
        if fresh.started_at.is_some() || fresh.reconcile_attempts != 0 {
            return Ok((false, Some(fresh)));
        }
        let Some(first_probe_at) = progress.begin_probe(id, now).await? else { return Ok((false, Some(fresh))) };
        let mut conclusive = fresh.delivered_at.is_some() || fresh.admitted_at.is_some();
        if !conclusive
            && let Some(history) =
                crate::tasks::read_again("a wake's attempt history", || self.stores.attempt_history(&entry.task, fence))
                    .await?
            && wake_is_current(&history, fence, what)
            && let Some(thread) = entry.thread.clone().or_else(|| self.thread_of(&history.task))
        {
            let trails = history.task.live_attempt().map_or_default(|a| a.trails);
            let text = wake_text(entry, &history.task, trails);
            let replaces = waits::replaced_wake(&history, fence);
            let claim_retry = async || {
                if !current().await? {
                    return Ok(false);
                }
                progress.record(id, Stage::Retry, Utc::now()).await
            };
            match crate::sync::boxed(|| {
                self.wakes.recover_wait(id, thread, &text, replaces.as_deref(), (self.js, self.reading), claim_retry)
            })
            .await
            {
                Ok(resolved) => conclusive = resolved,
                Err(e) => {
                    tracing::debug!(task = %entry.task, fence, wake = id, error = %e, "checking a fired wait wake");
                }
            }
        }
        // Inconclusive probes can run again after reconnect until the escalation window elapses.
        let expired = now - first_probe_at >= WAKE_PROBE_WINDOW;
        if (conclusive || expired) && current().await? {
            progress.record(id, Stage::Reconciled, Utc::now()).await?;
        }
        let latest = progress.get(id).await?;
        if let Some(wake) = &latest
            && wake.reconcile_attempts != 0
        {
            // The retry has returned. Let dispatch continue behind this wake without waiting for its next poll.
            progress.notify_reconciled();
            tracing::warn!(
                task = %entry.task, fence, wake = id, queued_at = ?wake.queued_at, delivered_at = ?wake.delivered_at,
                admitted_at = ?wake.admitted_at, "reconciled an overdue fired wait wake"
            );
        }
        Ok((true, latest))
    }
}

fn overdue(due: &TaskDue, record: &WakeRecord, now: chrono::DateTime<Utc>) -> bool {
    let (since, threshold) = match (record.admitted_at, record.delivered_at) {
        (Some(at), _) => (at, WAKE_START),
        (None, Some(at)) => (at, WAKE_CAPACITY),
        (None, None) => (record.queued_at.unwrap_or(due.since), WAKE_START),
    };
    record.started_at.is_none() && record.reconcile_attempts == 0 && now - since >= threshold
}

fn interrupted_publish(record: &WakeRecord, publish_interrupted: bool) -> bool {
    publish_interrupted
        && record.reconcile_attempts == 0
        && record.queued_at.is_none()
        && record.delivered_at.is_none()
        && record.admitted_at.is_none()
        && record.started_at.is_none()
}
