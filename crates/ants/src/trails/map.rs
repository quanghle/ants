//! `ants trail credit`: a human's credit of a run on the trail map ([`TRAIL_MAP_BUCKET`]), under a key no ant writes,
//! which outweighs the conductor's own rating of the run and its task's outcome on every move the run took.

use std::fmt::Write as _;

use ants_proto::{
    CreditSource, MAX_CREDIT_WHY, MapCredit, MapRecord, RatingOutcome, TRAIL_MAP_BUCKET, TrailRun, UserId, leg_place,
    subject,
};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream;
use chrono::{DateTime, Utc};

use crate::buckets::latest_in;
use crate::text::{ago, one_line};

/// A human's credit as `ants trail credit` stored it, with the human's credit of the run it replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Credited {
    pub(crate) credit: MapCredit,
    pub(crate) replaced: Option<MapCredit>,
}

/// Credit `run` as `outcome` for the human `by` at `now`, because of `why`: refused for a run that took no trail the
/// colony saved, whose moves the map has none of.
pub(crate) async fn credit(
    js: &jetstream::Context,
    run: &TrailRun,
    outcome: RatingOutcome,
    why: Option<&str>,
    by: &UserId,
    now: DateTime<Utc>,
) -> Result<Credited> {
    if !run.route.iter().any(|leg| leg_place(leg).is_some()) {
        bail!("run {} took no trail the colony saved: the trail map has none of its moves to credit", run.run);
    }
    let why = why.map(str::trim).filter(|why| !why.is_empty());
    if let Some(why) = why
        && why.chars().count() > MAX_CREDIT_WHY
    {
        bail!("--why has {} characters; a credit's reason has at most {MAX_CREDIT_WHY}", why.chars().count());
    }
    let credit = MapCredit {
        conductor: run.conductor.clone(),
        run: run.run.clone(),
        outcome,
        source: CreditSource::Human,
        by: by.clone(),
        task: None,
        why: why.map(|why| one_line(why, MAX_CREDIT_WHY)),
        at: now,
    };
    let kv = js.get_key_value(TRAIL_MAP_BUCKET).await.context("opening ants_trail_map (`ants init` creates it)")?;
    let key = credit.key();
    let filter = subject::kv(TRAIL_MAP_BUCKET, &key);
    let earlier = latest_in(js, TRAIL_MAP_BUCKET, &filter).await.with_context(|| format!("reading {key}"))?;
    let replaced = earlier.into_iter().find_map(|(_, value)| match MapRecord::read(&key, &value) {
        Some(MapRecord::Credit(earlier)) => Some(earlier),
        _ => None,
    });
    kv.put(&key, serde_json::to_vec(&credit)?.into()).await.with_context(|| format!("crediting run {}", run.run))?;
    Ok(Credited { credit, replaced })
}

/// What `ants trail credit` prints of `credited` at `now`.
pub(crate) fn credited(credited: &Credited, now: DateTime<Utc>) -> String {
    let credit = &credited.credit;
    let mut line = format!(
        "credited run {} of {} {} on the trail map: a human's credit, outweighing the conductor's rating and its \
         task's outcome",
        credit.run, credit.conductor, credit.outcome
    );
    if let Some(earlier) = &credited.replaced {
        let _ = write!(line, ", replacing {} by {} {}", earlier.outcome, earlier.by, ago(earlier.at, now));
    }
    line
}
