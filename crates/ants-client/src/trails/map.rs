//! The trail map as a human's client lists it (`ants trail map`, `/trail map` in `ants chat`, the web client): read
//! from the records of [`ants_proto::TRAIL_MAP_BUCKET`] ([`read`]), the edges leaving a place, the run's start or
//! anywhere, each with its id, which names it to pin, ban or unpin, and how its credits went ([`listed`]), with the
//! words each surface tells an edge's record and reasons in ([`record`], [`reason`]); and beside them the paving and
//! pruning proposals of the ants' dreams ([`proposals`]).
//!
//! A human's listing ranks the edges by what their credits say, not by a search's draw: pinned first, banned last, the
//! others by the mean of their Beta(1 + worked + partly/2, 1 + failed + partly/2), so the same map lists the same.

use std::cmp::Ordering;
use std::str::FromStr;

use ants_proto::{EdgeReason, EdgeSummary, MapEdge, Place, TrailMap, TrailName, TrailPlace};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// How the run's start, which edges leave from too, is named where a place is: `start`.
pub const START: &str = "start";

/// The map at `now` of `entries`, the last value of each key of the bucket, keys without the bucket's prefix.
pub fn read<K: AsRef<str>, V: AsRef<[u8]>>(now: DateTime<Utc>, entries: impl IntoIterator<Item = (K, V)>) -> TrailMap {
    let mut map = TrailMap::new(now);
    for (key, value) in entries {
        map.read(key.as_ref(), value.as_ref());
    }
    map
}

/// Where the edges listed leave from: a place, or the run's start, named [`START`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Leaving {
    Start,
    Place(Place),
}

impl Leaving {
    /// The place, none for the start, as [`ants_proto::MapEdge::from`] holds it.
    pub fn place(&self) -> Option<&Place> {
        match self {
            Self::Start => None,
            Self::Place(place) => Some(place),
        }
    }
}

impl FromStr for Leaving {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s == START {
            return Ok(Self::Start);
        }
        s.parse().map(Self::Place).map_err(|e: String| format!("{e}, or {START} for the run's start"))
    }
}

impl std::fmt::Display for Leaving {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Start => f.write_str(START),
            Self::Place(place) => write!(f, "{place}"),
        }
    }
}

/// An edge as listed: what the map knows of it, its id ([`MapEdge::id`]) and the weighted share of its credits that
/// worked.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Listed {
    #[serde(flatten)]
    pub summary: EdgeSummary,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate: Option<f64>,
}

/// The edges of `map` leaving `from`, or every edge with none, of the outcome `outcome` or any: grouped by the place
/// they leave, the start first, then by outcome, each group ranked as a human's listing ranks it.
pub fn listed(map: &TrailMap, from: Option<&Leaving>, outcome: Option<&str>) -> Vec<Listed> {
    let edges = match from {
        Some(from) => map.edges_from(from.place(), outcome),
        None => {
            let mut edges = map.edges();
            edges.retain(|summary| outcome.is_none_or(|outcome| summary.edge.outcome.as_deref() == Some(outcome)));
            edges
        }
    };
    let mut listed: Vec<Listed> = edges
        .into_iter()
        .map(|summary| Listed { id: summary.edge.id(), rate: summary.credits.rate(), summary })
        .collect();
    listed.sort_by(|a, b| {
        let (a, b) = (&a.summary, &b.summary);
        (&a.edge.from, &a.edge.outcome)
            .cmp(&(&b.edge.from, &b.edge.outcome))
            .then_with(|| tier(a).cmp(&tier(b)))
            .then_with(|| mean(b).partial_cmp(&mean(a)).unwrap_or(Ordering::Equal))
            .then_with(|| b.runs.cmp(&a.runs))
            .then_with(|| a.edge.cmp(&b.edge))
    });
    listed
}

/// Pinned first, banned last.
fn tier(summary: &EdgeSummary) -> u8 {
    match (summary.pinned, summary.banned) {
        (_, true) => 2,
        (true, false) => 0,
        (false, false) => 1,
    }
}

/// The mean of the edge's Beta: 1/2 without credits.
fn mean(summary: &EdgeSummary) -> f64 {
    let (alpha, beta) = (summary.credits.alpha(), summary.credits.beta());
    alpha / (alpha + beta)
}

/// Check `place`, a place of the saved trail `trail` described as `description` with the places `places` its meta
/// declares, and `outcome`, one it ended with: refused for a waypoint the trail does not have, or an outcome the place
/// does not declare when it declares any.
pub fn check(
    place: &Place,
    outcome: Option<&str>,
    trail: &TrailName,
    description: &str,
    places: &[TrailPlace],
) -> Result<(), String> {
    if places.is_empty() && place.at.is_none() {
        return Ok(());
    }
    let Some(declared) = places.iter().find(|declared| declared.at == place.at) else {
        let names: Vec<String> =
            ants_proto::trail_places(trail, description, places).into_iter().map(|(p, _)| p.to_string()).collect();
        return Err(format!("{place} is no place of trail {trail}: its places are {}", names.join(", ")));
    };
    match outcome {
        Some(outcome) if !declared.spec.outcomes.is_empty() && !declared.spec.outcomes.contains_key(outcome) => {
            Err(format!("{place} declares no outcome {outcome:?}: it ends with {}", declared.spec.outcome_names()))
        }
        _ => Ok(()),
    }
}

/// The edge of `map` whose id is `id`, as a listing shows it: one a run took or a human marked.
pub fn by_id(map: &TrailMap, id: &str) -> Option<MapEdge> {
    map.edges().into_iter().map(|summary| summary.edge).find(|edge| edge.id() == id)
}

/// Whether `text` reads as an edge's id: 16 lowercase hex digits.
pub fn is_edge_id(text: &str) -> bool {
    text.len() == 16 && text.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// What an edge's record says: `6 runs, 5 credited (8 worked, 1 partly, 1 failed weighted), 85% worked`, `2 runs, none
/// credited`, or `no run took it` for one only marked.
pub fn record(summary: &EdgeSummary) -> String {
    let runs = match summary.runs {
        0 => return "no run took it".to_owned(),
        1 => "1 run".to_owned(),
        n => format!("{n} runs"),
    };
    match summary.credits.rate() {
        Some(rate) if summary.credited > 0 => {
            format!("{runs}, {} credited ({} weighted), {:.0}% worked", summary.credited, summary.credits, rate * 100.0)
        }
        _ => format!("{runs}, none credited"),
    }
}

/// The marks on an edge, as words: `pinned`, `banned`, `retired place`, `removed trail`.
pub fn marks(summary: &EdgeSummary) -> Vec<&'static str> {
    let mut marks = Vec::new();
    if summary.pinned {
        marks.push("pinned");
    }
    if summary.banned {
        marks.push("banned");
    }
    if summary.retired {
        marks.push("retired place");
    }
    if summary.removed {
        marks.push("removed trail");
    }
    marks
}

/// The start of one of an edge's reasons, before its age and text: `fork by dev-a`, `goto by script`.
pub fn reason(reason: &EdgeReason) -> String {
    format!("{} by {}", reason.kind.as_str(), reason.by)
}

pub mod proposals;

#[cfg(test)]
mod tests;
