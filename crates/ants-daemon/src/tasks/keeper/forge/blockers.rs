//! Read-only evidence for a linked, eligible pull request that has stayed unarmed.

use std::collections::BTreeSet;

use ants_proto::forge::{ForgeEpisode, ForgePull};
use ants_proto::{Task, TaskId};
use chrono::{DateTime, TimeDelta, Utc};

use super::canonical;
use super::state::{FRESH, Meta, State};
use crate::tasks::{Stores, leads};

const IDLE_AFTER: TimeDelta = TimeDelta::minutes(10);

/// Consider only a result pull attached to an open task. A forge value alone assigns no board ownership.
pub(super) fn linked_pulls<'a, 't>(
    state: &'a State,
    tasks: impl Iterator<Item = &'t Task>,
) -> Vec<(TaskId, &'a ForgePull)> {
    let Some((_, meta)) = state.active() else { return Vec::new() };
    tasks
        .filter(|task| !task.state.is_closed() && !task.in_triage())
        .filter_map(|task| {
            let url = canonical::linked_pull(task.unlanded_result()?, &meta.base_url)?;
            if !url.origin.eq_ignore_ascii_case(&meta.base_url) {
                return None;
            }
            let pull = state.pull(&url.account, &url.repo, url.number)?;
            episode(pull)?;
            Some((task.id.clone(), pull))
        })
        .collect()
}

fn episode(pull: &ForgePull) -> Option<&ForgeEpisode> {
    if pull.review_status().is_some_and(|status| status.approval_blocked == Some(true)) {
        return None;
    }
    pull.readiness()?.episode.as_ref().filter(|episode| episode.since.is_some())
}

/// The covered age of an exact-head unarmed episode. Absence cannot resolve an incident.
fn covered_age(source: &str, meta: &Meta, pull: &ForgePull, now: DateTime<Utc>) -> Option<TimeDelta> {
    if pull.source != source
        || !pull.base_url.eq_ignore_ascii_case(&meta.base_url)
        || !(TimeDelta::zero()..FRESH).contains(&(now - meta.put_at))
    {
        return None;
    }
    let since = episode(pull)?.since?;
    let covered = if pull.account() == meta.account { meta.covered } else { meta.covered.min(meta.boards_covered?) };
    (since <= covered && covered <= now).then(|| covered - since)
}

fn idle_age(source: &str, meta: &Meta, pull: &ForgePull, now: DateTime<Utc>) -> Option<TimeDelta> {
    covered_age(source, meta, pull, now).filter(|age| *age > IDLE_AFTER)
}

/// Record qualified evidence for boards with responsible leads. Delivery and retirement of an episode require
/// the keeper's durable receipt protocol.
pub(super) async fn observe_idle_pulls(
    stores: &Stores,
    state: &State,
    linked: &[(TaskId, &ForgePull)],
    now: DateTime<Utc>,
) {
    let Some((source, meta)) = state.active() else { return };
    let idle: Vec<_> = linked
        .iter()
        .filter_map(|(task, pull)| idle_age(source, meta, pull, now).map(|age| (task.clone(), age)))
        .collect();
    if idle.is_empty() {
        return;
    }
    let Some(directory) = crate::teams::read_quickly(&stores.teams).await else { return };
    let Ok(boards) = stores.boards().await else { return };
    let led: BTreeSet<_> = boards
        .into_iter()
        .filter(|board| !leads::chain(&directory, &board.team).is_empty())
        .map(|board| board.prefix)
        .collect();
    for (task, age) in idle.into_iter().filter(|(task, _)| led.contains(&task.board())) {
        tracing::trace!(target: "ants::blockers", %task, covered_elapsed_ms = age.num_milliseconds(), "eligible pull request remains unarmed");
    }
}

#[cfg(test)]
mod tests;
