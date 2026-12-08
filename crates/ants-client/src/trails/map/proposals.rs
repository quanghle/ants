//! The paving and pruning proposals of the ants' dreams on the trail map, as a human's client lists them beside the
//! edges ([`listed`]): those touching the places shown, the proposals to humans first, with the words each surface
//! tells where one stands in ([`standing`]).

use ants_proto::{MapProposal, Place, ProposalState, TrailMap, UserId};
use serde::{Deserialize, Serialize};

/// A proposal of an ant's dream, as listed: the ant and its dream, and the proposal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposed {
    pub ant: UserId,
    /// The ant's last dream.
    pub dream: u64,
    #[serde(flatten)]
    pub proposal: MapProposal,
}

/// The proposals of the ants' dreams on `map` touching any of `places`, or every one with none: those proposed to
/// humans first, then the open, then the deferred, each group by kind, ant and finding.
pub fn listed(map: &TrailMap, places: Option<&[Place]>) -> Vec<Proposed> {
    let touching = |proposal: &MapProposal| places.is_none_or(|places| places.iter().any(|p| proposal.touches(p)));
    let mut listed: Vec<Proposed> = map
        .proposals()
        .flat_map(|held| {
            held.proposals.iter().filter(|proposal| touching(proposal)).map(|proposal| Proposed {
                ant: held.ant.clone(),
                dream: held.dream,
                proposal: proposal.clone(),
            })
        })
        .collect();
    let rank = |state: ProposalState| match state {
        ProposalState::Proposed => 0,
        ProposalState::Open => 1,
        ProposalState::Deferred => 2,
    };
    listed.sort_by(|a, b| {
        let key = |p: &Proposed| (rank(p.proposal.state), p.proposal.kind, p.ant.clone(), p.proposal.finding.clone());
        key(a).cmp(&key(b))
    });
    listed
}

/// Where a proposal stands, before its age and reason: `open with dev-a`, `deferred by dev-a`, `proposed to humans
/// by nav`; `open with the navigator nav` for one on a trail a human saved.
pub fn standing(proposed: &Proposed) -> String {
    let ant = &proposed.ant;
    let with = if proposed.proposal.humans { format!("the navigator {ant}") } else { ant.to_string() };
    match proposed.proposal.state {
        ProposalState::Open => format!("open with {with}"),
        ProposalState::Deferred => format!("deferred by {with}"),
        ProposalState::Proposed => format!("proposed to humans by {with}"),
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::{MapProposals, MapRecord, ProposalKind};
    use chrono::{DateTime, Utc};

    use super::*;

    fn at() -> DateTime<Utc> {
        "2026-06-01T00:00:00Z".parse().unwrap()
    }

    fn proposal(finding: &str, kind: ProposalKind, places: &[&str], state: ProposalState) -> MapProposal {
        MapProposal {
            finding: finding.to_owned(),
            kind,
            places: places.iter().map(|place| place.parse().unwrap()).collect(),
            summary: format!("summary of {finding}"),
            state,
            reason: (state != ProposalState::Open).then(|| "because".to_owned()),
            since: at(),
            humans: state == ProposalState::Proposed,
        }
    }

    #[test]
    fn proposals_touching_the_places_shown_are_listed_those_to_humans_first() {
        let mut map = TrailMap::new(at());
        let held = |ant: &str, proposals| MapProposals { ant: ant.parse().unwrap(), dream: 3, at: at(), proposals };
        map.add(MapRecord::Proposals(held(
            "dev-a",
            vec![
                proposal("3.1", ProposalKind::UnusedPlaces, &["release@announce"], ProposalState::Deferred),
                proposal("3.2", ProposalKind::Pave, &["triage@fix"], ProposalState::Open),
            ],
        )));
        map.add(MapRecord::Proposals(held(
            "nav",
            vec![proposal("2.1", ProposalKind::MergePlaces, &["triage@fix", "bugfix"], ProposalState::Proposed)],
        )));
        let ids = |listed: &[Proposed]| listed.iter().map(|p| p.proposal.finding.clone()).collect::<Vec<_>>();
        let all = listed(&map, None);
        assert_eq!(ids(&all), ["2.1", "3.2", "3.1"]);
        assert_eq!(standing(&all[0]), "proposed to humans by the navigator nav");
        assert_eq!(standing(&all[1]), "open with dev-a");
        assert_eq!(standing(&all[2]), "deferred by dev-a");
        let fix = ["triage@fix".parse().unwrap()];
        assert_eq!(ids(&listed(&map, Some(&fix))), ["2.1", "3.2"]);
        assert!(listed(&map, Some(&[])).is_empty());

        let json = serde_json::to_value(&all[0]).unwrap();
        assert_eq!(
            (json["ant"].as_str(), json["finding"].as_str(), json["state"].as_str()),
            (Some("nav"), Some("2.1"), Some("proposed"))
        );
    }
}
