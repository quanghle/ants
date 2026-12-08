//! What humans see of an ant's findings on the trail map ([`map_proposals`]): the daemon puts it in the map's bucket
//! for `ants trail map` to list.

use ants_proto::{MAX_MAP_PROPOSALS, MapProposal, MapProposals, ProposalKind, ProposalState, UserId};
use chrono::{DateTime, Utc};

use super::super::{FindingKind, Judgement, OnMap, get, record};
use crate::store::{Items, StoreError};

/// The proposals on the map of `ant`'s dreams in `items` as humans see them at `at`: its last dream's findings on the
/// map unanswered or deferred, the deferred with the ant's reason, and those on trails humans saved it proposed to
/// humans, in that dream or resting from an earlier one ([`super::super::Rested::proposed`]), with the reason saying
/// how; at most [`MAX_MAP_PROPOSALS`]. None before its first dream.
pub async fn map_proposals(
    items: &dyn Items,
    ant: &UserId,
    at: DateTime<Utc>,
) -> Result<Option<MapProposals>, StoreError> {
    let Some((record, _)) = record(items).await? else { return Ok(None) };
    let Some((dream, _)) = get(items, record.number).await? else { return Ok(None) };
    let mut proposals = Vec::new();
    for finding in &dream.findings {
        let (Some(map), Some(kind)) = (&finding.map, kind(finding.kind)) else { continue };
        let (state, reason, since) = match dream.verdict(&finding.id) {
            None => (ProposalState::Open, None, dream.at),
            Some(verdict) => match verdict.verdict {
                Judgement::Deferred => (ProposalState::Deferred, Some(verdict.reason.clone()), dream.at),
                Judgement::Applied if map.humans => (ProposalState::Proposed, Some(verdict.reason.clone()), verdict.at),
                Judgement::Applied | Judgement::Rejected => continue,
            },
        };
        proposals.push(proposal(finding.id.clone(), kind, map, state, reason, since));
    }
    for rested in &record.rested {
        let Some(proposed) = &rested.proposed else { continue };
        let Some(kind) = kind(proposed.kind) else { continue };
        if proposals.iter().any(|shown| shown.finding == rested.finding) {
            continue;
        }
        let reason = Some(proposed.reason.clone());
        proposals.push(proposal(
            rested.finding.clone(),
            kind,
            &proposed.map,
            ProposalState::Proposed,
            reason,
            rested.at,
        ));
    }
    proposals.truncate(MAX_MAP_PROPOSALS);
    Ok(Some(MapProposals { ant: ant.clone(), dream: dream.number, at, proposals }))
}

fn kind(kind: FindingKind) -> Option<ProposalKind> {
    match kind {
        FindingKind::Pave => Some(ProposalKind::Pave),
        FindingKind::MergePlaces => Some(ProposalKind::MergePlaces),
        FindingKind::UnusedPlaces => Some(ProposalKind::UnusedPlaces),
        _ => None,
    }
}

fn proposal(
    finding: String,
    kind: ProposalKind,
    map: &OnMap,
    state: ProposalState,
    reason: Option<String>,
    since: DateTime<Utc>,
) -> MapProposal {
    MapProposal {
        finding,
        kind,
        places: map.places.clone(),
        summary: map.summary.clone(),
        state,
        reason,
        since,
        humans: map.humans,
    }
}
