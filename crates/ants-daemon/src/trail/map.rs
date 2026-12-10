//! The trail map as a conductor keeps and reads it, in [`TRAIL_MAP_BUCKET`]: the move entering each leg of its runs,
//! put as the leg starts ([`Trails::record_move`]), and its credit of a run, from its own rating (`rate_trail`) or the
//! outcome of the task attempt the run is linked to ([`Trails::credit`], [`task_credit`]), each put for
//! [`TRAIL_MAP_KEPT`], as are the proposals of its dreams on the map ([`Map::put_proposals`]); and the edges from a
//! place, ranked ([`Trails::edges_from`]), the edges of trails the colony removed left out. A read folds the bucket's
//! records as their writers last put them: kept between reads, a read takes only what was stored since the last
//! ([`Map::read`]), so that a fork, its navigator's wake and `find_trails` do not each read the whole bucket. A failed
//! write is logged, never failing the run; a write again puts the same record, and a run's restore puts the moves of
//! its legs the map lacks ([`Trails::restore_moves`]). A credit is put by compare-and-set, the strongest standing
//! whatever the order.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ants_client::requests::Position;
use ants_client::tasks::TaskHistory;
use ants_proto::{
    CreditSource, JsDomain, MAX_CREDIT_WHY, MAX_MAP_GOAL, MapCredit, MapMove, MapProposals, MapRecord, Place,
    RankedEdge, RatingOutcome, Resolution, TRAIL_MAP_BUCKET, TRAIL_MAP_FADE, TRAIL_MAP_KEPT, TaskChange, TaskEvent,
    ThreadId, TrailMap, TrailRun, UserId, WaitKind, leg_place, one_line, trail_map_credit_key,
};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream;
use chrono::{DateTime, Utc};

use super::Trails;
use crate::records::direct_kv::{DirectKv, Entry, Lookup};
use crate::tasks::reviews::CHANGES_ASKED;

/// How often [`Map::put_credit`] reads a run's credit and decides again while other credits of the run are stored.
const CREDIT_TRIES: usize = 8;

/// How long the map's records are kept after the last read ([`Map::read`]): an idle daemon keeps none.
const FOLD_KEPT: Duration = Duration::from_secs(60);
/// How often a read takes the whole bucket again rather than what was stored since the last: the records the stream
/// removed without a message saying so, past their per-message TTL, go then.
const FOLD_RESCAN: Duration = Duration::from_secs(300);

/// The trail map, read and put under the ant's credentials. Cheap to clone; clones share the records kept between
/// reads.
#[derive(Clone)]
pub struct Map {
    ant: UserId,
    kv: DirectKv,
    fold: Arc<tokio::sync::Mutex<Option<Fold>>>,
}

/// The map's records as their writers last put them, read up to a stream sequence: what [`Map::read`] keeps between
/// reads.
struct Fold {
    /// Each key's record, by the sequence of its last put: the order a read of the whole bucket hands them in.
    records: BTreeMap<u64, Kept>,
    /// The sequence of each key's last put that reads as a record.
    seqs: HashMap<String, u64>,
    /// The last sequence taken.
    upto: u64,
    /// When the whole bucket was read.
    scanned: Instant,
    /// When it was last read.
    used: Instant,
}

/// A record [`Fold`] keeps: a move shared with the maps folded from it ([`TrailMap::add_move`]), as moves are most of
/// the map, or another record.
enum Kept {
    Move(Arc<MapMove>),
    Other(Box<MapRecord>),
}

impl Fold {
    fn new() -> Self {
        let now = Instant::now();
        Self { records: BTreeMap::new(), seqs: HashMap::new(), upto: 0, scanned: now, used: now }
    }

    /// Take `entry`, the next message of the bucket: a put replaces its key's record, or removes it when it does not
    /// read ([`MapRecord::read`]), as does a delete; a message a stream relayed leaves the key as its writer put it.
    fn take(&mut self, entry: Entry) {
        self.upto = self.upto.max(entry.seq());
        let Entry::Put { seq, key, value, .. } = entry else { return };
        if let Some(old) = self.seqs.remove(&key) {
            self.records.remove(&old);
        }
        let kept = match value.and_then(|value| MapRecord::read(&key, &value)) {
            Some(MapRecord::Move(taken)) => Kept::Move(Arc::new(taken)),
            Some(record) => Kept::Other(Box::new(record)),
            None => return,
        };
        self.seqs.insert(key, seq);
        self.records.insert(seq, kept);
    }
}

impl Map {
    /// The map in [`TRAIL_MAP_BUCKET`], put as `ant`, without a request: whether the bucket exists shows on the first
    /// read or write. `js_domain` is the domain `js` was made for ([`crate::bus::jetstream`]).
    pub async fn new(js: &jetstream::Context, js_domain: Option<&JsDomain>, ant: UserId) -> Result<Self> {
        let kv = DirectKv::whole(js, js_domain, TRAIL_MAP_BUCKET).await?.past_relays();
        Ok(Self { ant, kv, fold: Arc::default() })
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

    /// Store the moves of the legs of `run`, one of this ant's, that are at places and that the map lacks: those lost
    /// to a stop between storing the run's header and its move. Reads the run's own records alone, and leaves out a
    /// move faded out of the map at `now` already. How many it stored.
    pub async fn restore_moves(&self, run: &TrailRun, now: DateTime<Utc>) -> Result<usize> {
        let mut stored = BTreeSet::new();
        let filter = format!("{}.{}.*", run.conductor, run.run);
        let read = self.kv.scan(&filter, |key, _| _ = stored.insert(key.to_owned())).await;
        read.context("reading the run's moves")?;
        let mut restored = 0;
        for leg in 0..run.route.len() {
            let Some(taken) = MapMove::of(run, leg) else { continue };
            let faded = (now - taken.at).to_std().is_ok_and(|age| age > TRAIL_MAP_FADE);
            if faded || stored.contains(&taken.key()) {
                continue;
            }
            self.put_move(&taken).await?;
            restored += 1;
        }
        Ok(restored)
    }

    /// The credit this ant gave its run `run` last, if one is stored and reads.
    pub async fn own_credit(&self, run: &ants_proto::RunId) -> Result<Option<MapCredit>> {
        Ok(self.stored_credit(&trail_map_credit_key(&self.ant, run)).await?.0)
    }

    /// The credit stored under `key`, if one reads, and the stream sequence of the key's last message (0 for none),
    /// which [`DirectKv::update_for`] expects.
    async fn stored_credit(&self, key: &str) -> Result<(Option<MapCredit>, u64)> {
        let (found, last) = self.kv.lookup_last(key).await?;
        let credit = match found {
            Lookup::Value(value) => match MapRecord::read(key, &value) {
                Some(MapRecord::Credit(credit)) => Some(credit),
                _ => None,
            },
            Lookup::NoValue => None,
            Lookup::NoBucket => bail!("reading {key}: there is no bucket {TRAIL_MAP_BUCKET}"),
        };
        Ok((credit, last))
    }

    /// Store `credit`, this ant's of one of its runs, unless the credit stored outweighs it by its source: a run's
    /// task outcome stands over its own rating, whenever either comes. A compare-and-set: when another credit of the
    /// run is stored meanwhile, it reads that one and decides again, so the strongest stands whatever the order of
    /// puts at once. Whether it was stored.
    pub async fn put_credit(&self, credit: &MapCredit) -> Result<bool> {
        if credit.source == CreditSource::Human || credit.conductor != self.ant {
            bail!("{} credits only its own runs, as itself", self.ant);
        }
        credit.check()?;
        let key = credit.key();
        let value = serde_json::to_vec(credit)?;
        for _ in 0..CREDIT_TRIES {
            let (stored, last) = self.stored_credit(&key).await?;
            if stored.is_some_and(|stored| stored.source > credit.source) {
                return Ok(false);
            }
            if self.kv.update_for(&key, value.clone(), last, TRAIL_MAP_KEPT).await? {
                return Ok(true);
            }
        }
        bail!("crediting run {}: its credit kept changing", credit.run)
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

    /// The whole map at `now`: the records kept since the last read, with those stored since, or the whole bucket
    /// when none are kept or they were last read whole `FOLD_RESCAN` ago. Reads wait on each other, the later taking
    /// only what the earlier did not. The records are kept `FOLD_KEPT` after the last read.
    pub async fn read(&self, now: DateTime<Utc>) -> Result<TrailMap> {
        let mut kept = self.fold.lock().await;
        let read = match kept.take().filter(|fold| fold.scanned.elapsed() < FOLD_RESCAN) {
            Some(mut fold) => {
                let since = Position::from_seq(fold.upto + 1);
                self.kv.each_from(">", since, |entry| fold.take(entry)).await.map(|()| fold)
            }
            None => {
                let mut fold = Fold::new();
                self.kv.each_from(">", Position::all(), |entry| fold.take(entry)).await.map(|()| fold)
            }
        };
        let mut fold = read.context("reading the trail map")?;
        fold.used = Instant::now();
        let mut map = TrailMap::new(now);
        for kept in fold.records.values() {
            match kept {
                Kept::Move(taken) => map.add_move(taken.clone()),
                Kept::Other(record) => map.add((**record).clone()),
            }
        }
        if kept.replace(fold).is_none() {
            forget_idle(Arc::downgrade(&self.fold));
        }
        Ok(map)
    }
}

/// Drop the records `fold` keeps once no read came for [`FOLD_KEPT`], in the background.
fn forget_idle(fold: std::sync::Weak<tokio::sync::Mutex<Option<Fold>>>) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(FOLD_KEPT).await;
            let Some(fold) = fold.upgrade() else { return };
            let mut kept = fold.lock().await;
            if kept.as_ref().is_some_and(|fold| fold.used.elapsed() < FOLD_KEPT) {
                continue;
            }
            *kept = None;
            return;
        }
    });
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
    /// ranked for a search on `thread` ([`TrailMap::ranked`]): the map as the bucket holds it now, the edges of
    /// removed trails left out ([`Trails::read_map`]).
    pub async fn edges_from(
        &self,
        from: Option<&Place>,
        outcome: Option<&str>,
        thread: &ThreadId,
    ) -> Result<Vec<RankedEdge>, String> {
        Ok(self.read_map().await?.ranked(from, outcome, thread))
    }

    /// The map as the bucket holds it now, told the trails the colony has saved ([`TrailMap::saved`]), so that its
    /// searches leave out the edges of removed trails: what searches and navigators read.
    pub async fn read_map(&self) -> Result<TrailMap, String> {
        let saved = self.inner.saved.colony_names().await?;
        let mut map = self.inner.map.read(Utc::now()).await.map_err(|e| format!("{e:#}"))?;
        if let Some(saved) = saved {
            map.saved(saved);
        }
        Ok(map)
    }

    /// Store the moves of the legs of `run` that the map lacks, as a restore of the run does ([`Map::restore_moves`]):
    /// a failure is logged.
    pub(super) async fn restore_moves(&self, run: &TrailRun) {
        match self.inner.map.restore_moves(run, Utc::now()).await {
            Ok(0) => {}
            Ok(restored) => tracing::info!(run = %run.run, restored, "moves of a trail run restored on the trail map"),
            Err(e) => tracing::warn!(run = %run.run, error = format!("{e:#}"), "restoring the moves of a trail run"),
        }
    }
}

#[cfg(test)]
mod tests;
