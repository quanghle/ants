//! The routes of the map ([`RouteSummary`]): the places each run's counted moves entered, in the order of its legs,
//! folded by route, as a dream reads them to find the routes runs take often with good outcomes.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{Credits, MapEdge, MapMove, TrailMap};
use crate::{Mover, Place, RunId, UserId};

/// A route of the map: the edges a run's counted moves took, in the order of its legs, and what the runs that took
/// that very route say.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RouteSummary {
    /// Its edges, in the order of the legs that took them.
    pub edges: Vec<MapEdge>,
    /// Runs that took it.
    pub runs: u32,
    /// Of those, the runs credited.
    pub credited: u32,
    pub credits: Credits,
    /// Of its runs, those where an ant or a human chose a move between two of its places: a navigator's turn, not the
    /// script's goto() nor the autopilot.
    pub steered: u32,
    /// The conductors of its runs and the ants that made its moves.
    pub ants: BTreeSet<UserId>,
    /// When a run last took it.
    pub last_used: DateTime<Utc>,
}

impl RouteSummary {
    /// The places it enters, in order.
    pub fn places(&self) -> impl Iterator<Item = &Place> {
        self.edges.iter().map(|edge| &edge.to)
    }

    /// Whether it enters `place`.
    pub fn enters(&self, place: &Place) -> bool {
        self.places().any(|entered| entered == place)
    }
}

/// The route as shown: its edges joined, as `start -> triage@classify -[bug]-> fix`.
impl std::fmt::Display for RouteSummary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (n, edge) in self.edges.iter().enumerate() {
            match (n, &edge.from) {
                (0, _) => write!(f, "{edge}")?,
                (_, Some(_)) => match &edge.outcome {
                    Some(outcome) => write!(f, " -[{outcome}]-> {}", edge.to)?,
                    None => write!(f, " -> {}", edge.to)?,
                },
                (_, None) => write!(f, " | start -> {}", edge.to)?,
            }
        }
        Ok(())
    }
}

impl TrailMap {
    /// The routes of the counted moves ([`MapMove::counts`]): each run's moves in the order of its legs, folded by the
    /// edges they took, each route credited with its runs' strongest credits; the most runs first, then by edges.
    pub fn routes(&self) -> Vec<RouteSummary> {
        let mut runs: BTreeMap<(&UserId, &RunId), Vec<&MapMove>> = BTreeMap::new();
        for taken in &self.moves {
            runs.entry((&taken.conductor, &taken.run)).or_default().push(&**taken);
        }
        let mut routes: BTreeMap<Vec<MapEdge>, RouteSummary> = BTreeMap::new();
        for ((conductor, run), mut moves) in runs {
            moves.sort_by_key(|taken| taken.leg);
            let edges: Vec<MapEdge> = moves.iter().map(|taken| taken.edge.clone()).collect();
            let last = moves.iter().map(|taken| taken.at).max().unwrap_or(self.now);
            let route = routes.entry(edges.clone()).or_insert_with(|| RouteSummary {
                edges,
                runs: 0,
                credited: 0,
                credits: Credits::default(),
                steered: 0,
                ants: BTreeSet::new(),
                last_used: last,
            });
            route.runs += 1;
            if let Some(credit) = self.credit(conductor, run) {
                route.credited += 1;
                route.credits.add(credit.outcome, credit.source.weight());
            }
            let steering = |taken: &&MapMove| {
                taken.edge.from.is_some() && matches!(taken.by, Mover::Ant { .. } | Mover::Human { .. })
            };
            if moves.iter().any(steering) {
                route.steered += 1;
            }
            route.ants.insert(conductor.clone());
            route.ants.extend(moves.iter().filter_map(|taken| match &taken.by {
                Mover::Ant { ant } => Some(ant.clone()),
                _ => None,
            }));
            route.last_used = route.last_used.max(last);
        }
        let mut routes: Vec<RouteSummary> = routes.into_values().collect();
        routes.sort_by(|a, b| b.runs.cmp(&a.runs).then_with(|| a.edges.cmp(&b.edges)));
        routes
    }
}
