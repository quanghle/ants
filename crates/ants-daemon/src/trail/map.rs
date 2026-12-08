//! The trail map as a conductor keeps and reads it, in [`TRAIL_MAP_BUCKET`]: the move entering each leg of its runs,
//! put as the leg starts ([`Trails::record_move`]), and its credit of a run, from its own rating (`rate_trail`) or the
//! outcome of the task attempt the run is linked to ([`Trails::credit`], [`task_credit`]), each put for
//! [`TRAIL_MAP_KEPT`], as are the proposals of its dreams on the map ([`Map::put_proposals`]); and the edges from a place, folded from the whole bucket on each read and ranked
//! ([`Trails::edges_from`]). A failed write is logged, never failing the run; a write again puts the same record, so a
//! restart repeats any.

use ants_client::tasks::TaskHistory;
use ants_proto::{
    CreditSource, JsDomain, MAX_CREDIT_WHY, MAX_MAP_GOAL, MapCredit, MapMove, MapProposals, MapRecord, Place,
    RankedEdge, RatingOutcome, Resolution, TRAIL_MAP_BUCKET, TRAIL_MAP_KEPT, TaskChange, TaskEvent, ThreadId, TrailMap,
    TrailRun, UserId, WaitKind, leg_place, one_line, trail_map_credit_key,
};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream;
use chrono::{DateTime, Utc};

use super::Trails;
use crate::records::direct_kv::DirectKv;
use crate::tasks::reviews::CHANGES_ASKED;

/// The trail map, read and put under the ant's credentials. Cheap to clone.
#[derive(Clone)]
pub struct Map {
    ant: UserId,
    kv: DirectKv,
}

impl Map {
    /// The map in [`TRAIL_MAP_BUCKET`], put as `ant`, without a request: whether the bucket exists shows on the first
    /// read or write. `js_domain` is the domain `js` was made for ([`crate::bus::jetstream`]).
    pub async fn new(js: &jetstream::Context, js_domain: Option<&JsDomain>, ant: UserId) -> Result<Self> {
        Ok(Self { ant, kv: DirectKv::whole(js, js_domain, TRAIL_MAP_BUCKET).await?.past_relays() })
    }

    /// Store `taken`, a move of one of this ant's runs, under its key.
    pub async fn put_move(&self, taken: &MapMove) -> Result<()> {
        if taken.conductor != self.ant {
            bail!("{} records only the moves of its own runs, not {}'s", self.ant, taken.conductor);
        }
        let key = taken.key();
        taken.check_key(&key)?;
        self.kv.put_for(&key, serde_json::to_vec(taken)?, TRAIL_MAP_KEPT).await
    }

    /// The credit this ant gave its run `run` last, if one is stored and reads.
    pub async fn own_credit(&self, run: &ants_proto::RunId) -> Result<Option<MapCredit>> {
        let key = trail_map_credit_key(&self.ant, run);
        let Some(value) = self.kv.get(&key).await? else { return Ok(None) };
        Ok(match MapRecord::read(&key, &value) {
            Some(MapRecord::Credit(credit)) => Some(credit),
            _ => None,
        })
    }

    /// Store `credit`, this ant's of one of its runs, unless the credit stored outweighs it by its source: a run's
    /// task outcome stands over its own rating, whenever either comes. Whether it was stored.
    pub async fn put_credit(&self, credit: &MapCredit) -> Result<bool> {
        if credit.source == CreditSource::Human || credit.conductor != self.ant {
            bail!("{} credits only its own runs, as itself", self.ant);
        }
        credit.check()?;
        if let Some(stored) = self.own_credit(&credit.run).await?
            && stored.source > credit.source
        {
            return Ok(false);
        }
        let key = credit.key();
        self.kv.put_for(&key, serde_json::to_vec(credit)?, TRAIL_MAP_KEPT).await?;
        Ok(true)
    }

    /// Store `proposals`, those of this ant's dreams, under its key, replacing those put before, for [`TRAIL_MAP_KEPT`].
    pub async fn put_proposals(&self, proposals: &MapProposals) -> Result<()> {
        if proposals.ant != self.ant {
            bail!("{} puts only the proposals of its own dreams, not {}'s", self.ant, proposals.ant);
        }
        let key = proposals.key();
        proposals.check_key(&key)?;
        self.kv.put_for(&key, serde_json::to_vec(proposals)?, TRAIL_MAP_KEPT).await
    }

    /// The whole map at `now`.
    pub async fn read(&self, now: DateTime<Utc>) -> Result<TrailMap> {
        let mut map = TrailMap::new(now);
        self.kv.scan(">", |key, value| map.read(key, value)).await.context("reading the trail map")?;
        Ok(map)
    }
}

/// How the end of a task attempt credits the runs linked to it, by the events `events` of the task's history once the attempt of
/// fence `fence` closed it: done worked, or partly when a wait on review fired during the attempt with a review asking
/// for changes; failed failed. None for an attempt that closed nothing (released, lost or stalled). With the reason
/// the close gave.
pub(crate) fn task_credit(events: &[(u64, TaskEvent)], fence: u64) -> Option<(RatingOutcome, String)> {
    let (mut on_review, mut changes, mut closed) = (false, false, None);
    for (_, event) in events.iter().filter(|(seq, _)| *seq >= fence) {
        match &event.change {
            TaskChange::WaitSet { wait } => on_review = wait.kind == WaitKind::Review,
            TaskChange::WaitFired { output, .. } => {
                let asked = output.as_deref().is_some_and(|output| output.contains(CHANGES_ASKED));
                changes |= on_review && asked;
                on_review = false;
            }
            TaskChange::Closed { resolution, reason, .. } if event.fence == Some(fence) => {
                closed = Some((*resolution, reason.clone()));
            }
            _ => {}
        }
    }
    let (resolution, reason) = closed?;
    let outcome = match resolution {
        Resolution::Done if changes => RatingOutcome::Partly,
        Resolution::Done => RatingOutcome::Worked,
        Resolution::Failed => RatingOutcome::Failed,
    };
    Some((outcome, reason))
}

impl Trails {
    /// The trail map, read and put under the ant's credentials.
    pub fn map(&self) -> &Map {
        &self.inner.map
    }

    /// Record on the map the move that entered the leg `run` is on, its last: nothing for a leg at no place
    /// ([`MapMove::of`]). A failure is logged, the run going on.
    pub(super) async fn record_move(&self, run: &TrailRun) {
        let Some(leg) = run.route.len().checked_sub(1) else { return };
        let Some(taken) = MapMove::of(run, leg) else { return };
        if let Err(e) = self.inner.map.put_move(&taken).await {
            tracing::warn!(run = %run.run, leg, error = format!("{e:#}"), "recording a move on the trail map");
        }
    }

    /// Credit `run`, one this ant conducts, as `outcome` from `source`, its own rating or its task's outcome, for
    /// `task`, because of `why`: nothing for a run at no place of the map, nor over a stronger credit stored. Whether
    /// it was stored.
    pub async fn credit(
        &self,
        run: &TrailRun,
        outcome: RatingOutcome,
        source: CreditSource,
        task: Option<&str>,
        why: Option<&str>,
    ) -> Result<bool, String> {
        if !run.route.iter().any(|leg| leg_place(leg).is_some()) {
            return Ok(false);
        }
        let credit = MapCredit {
            conductor: run.conductor.clone(),
            run: run.run.clone(),
            outcome,
            source,
            by: self.inner.ant.clone(),
            task: task.map(|task| one_line(task, MAX_MAP_GOAL)).filter(|task| !task.is_empty()),
            why: why.map(|why| one_line(why, MAX_CREDIT_WHY)).filter(|why| !why.is_empty()),
            at: Utc::now(),
        };
        let stored = self.inner.map.put_credit(&credit).await.map_err(|e| format!("{e:#}"))?;
        tracing::info!(run = %run.run, %outcome, %source, stored, "trail run credited on the map");
        Ok(stored)
    }

    /// Credit each run of this ant's linked to the attempt of fence `fence` at the task `history` tells, as the
    /// attempt's end does ([`task_credit`]): a failure is logged.
    pub(crate) async fn credit_task_runs(&self, history: &TaskHistory, fence: u64) {
        let task = &history.task;
        let Some(attempt) = task.attempt.as_ref().filter(|attempt| attempt.fence == fence) else { return };
        let Some((outcome, reason)) = task_credit(&history.events, fence) else { return };
        let why = format!("task {} closed as {outcome}: {reason}", task.id);
        for id in &attempt.trail_runs {
            let credited = match self.run(id).await {
                Ok(Some(run)) => self.credit(&run, outcome, CreditSource::Task, Some(&task.title), Some(&why)).await,
                Ok(None) => continue,
                Err(e) => Err(e),
            };
            if let Err(e) = credited {
                tracing::warn!(run = %id, task = %task.id, error = e, "crediting a run with its task's outcome");
            }
        }
    }

    /// The edges of the map from `from`, a place or the start (none), of the outcome `outcome`, or of any when none,
    /// ranked for a search on `thread` ([`TrailMap::ranked`]): the map as the bucket holds it now.
    pub async fn edges_from(
        &self,
        from: Option<&Place>,
        outcome: Option<&str>,
        thread: &ThreadId,
    ) -> Result<Vec<RankedEdge>, String> {
        let map = self.inner.map.read(Utc::now()).await.map_err(|e| format!("{e:#}"))?;
        Ok(map.ranked(from, outcome, thread))
    }
}

#[cfg(test)]
mod tests;
