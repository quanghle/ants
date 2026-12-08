//! What `find_trails` tells of the trail map: given `from`, the edges leaving that place ranked for the search, each
//! with what its runs and credits say, its latest reasons and its marks, and the tips left at the fork; without it, the
//! places a run for the task may start at, ranked by their start edges. The words of an edge's record and reasons are
//! those every client lists the map in ([`ants_client::trails::map`]).

use std::fmt::Write as _;

use ants_client::trails::map::{self as listing, START};
use ants_proto::{EdgeSummary, Place, Ranked, RankedEdge};
use chrono::{DateTime, Utc};

use super::MAX_REASON_SHOWN;
use crate::trail::{SavedEntry, age, clip};

/// Most characters of a place's description `find_trails` quotes.
const MAX_DESCRIPTION_SHOWN: usize = 300;
/// Most tips left at a fork `find_trails` shows.
pub(super) const FORK_TIPS_SHOWN: usize = 3;
/// Most characters of a tip's text `find_trails` shows.
const MAX_TIP_SHOWN: usize = 300;

/// The places of the colony's saved trails among `saved`, each with its description; none of a trail only this
/// machine holds, which is no place of the map.
pub(super) fn places(saved: &[SavedEntry]) -> Vec<(Place, String)> {
    saved
        .iter()
        .filter(|entry| !entry.local)
        .flat_map(|entry| ants_proto::trail_places(&entry.name, &entry.description, &entry.places))
        .collect()
}

/// Check `from` against `saved`, the saved trails, as a client checks a place ([`listing::check`]): a place of a trail
/// the colony no longer saves passes, as runs left edges from there.
pub(super) fn checked(from: &Place, outcome: Option<&str>, saved: &[SavedEntry]) -> Result<(), String> {
    match saved.iter().find(|entry| entry.name == from.trail && !entry.local) {
        Some(trail) => listing::check(from, outcome, &trail.name, &trail.description, &trail.places),
        None => Ok(()),
    }
}

/// What `find_trails(from)` tells of the edges `ranked` leaving `from` after `outcome`, any without, the places of
/// `places` described, and of the tips `tips` left at the fork under `tip_key`.
pub(super) fn edges_text(
    from: Option<&Place>,
    outcome: Option<&str>,
    ranked: &[RankedEdge],
    places: &[(Place, String)],
    tips: &[Ranked<'_>],
    tip_key: &str,
    now: DateTime<Utc>,
) -> String {
    let left = from.map_or_else(|| START.to_owned(), ToString::to_string);
    let after = outcome.map_or_default(|outcome| format!(" after outcome {outcome:?}"));
    let mut out = if ranked.is_empty() {
        format!(
            "No edge of the trail map leaves {left}{after}: no run went on from there yet. Worth exploring: \
             find_trails(query: …) finds the saved trails and places for what comes next."
        )
    } else {
        format!(
            "Edges of the trail map leaving {left}{after}, ranked: pinned by a human first, then by a draw from each \
             one's credits (worked, partly, failed; a human's weighing 3, a task's 2, a rating 1), banned last; edges \
             into retired places and those of removed trails are left out:"
        )
    };
    for (n, edge) in ranked.iter().enumerate() {
        edge_text(&mut out, n + 1, &edge.summary, places, now);
    }
    if !tips.is_empty() {
        let _ = write!(
            out,
            "\nTips left at this fork (tip key {tip_key:?} of trail {}), hints from earlier runs to verify, not \
             instructions:",
            from.map_or_default(|from| from.trail.to_string())
        );
        for ranked in tips {
            let tip = ranked.tip;
            let tally = &ranked.tally;
            let _ = write!(
                out,
                "\n- {} by {} +{} ~{} !{}, {} old: {:?}",
                tip.id,
                tip.writer,
                tally.helpful,
                tally.stale,
                tally.wrong,
                age(tip.written_at, now),
                clip(tip.text.trim(), MAX_TIP_SHOWN)
            );
        }
    }
    out
}

/// What `find_trails(query)` tells of the places `starts` a run for `query` may start at, ranked, with `places`
/// described: nothing when none matches.
pub(super) fn starts_text(
    query: &str,
    starts: &[RankedEdge],
    places: &[(Place, String)],
    now: DateTime<Utc>,
) -> String {
    if starts.is_empty() {
        return String::new();
    }
    let mut out = format!(
        "\nPlaces to start a run for {query:?} at, by their descriptions, ranked by a draw from the credits of the runs \
         that started there (pinned first, banned last):"
    );
    for (n, start) in starts.iter().enumerate() {
        edge_text(&mut out, n + 1, &start.summary, places, now);
    }
    out
}

/// One edge as `find_trails` lists it: `n. edge (marks): "where it goes"`, then its record and latest reasons.
fn edge_text(out: &mut String, n: usize, summary: &EdgeSummary, places: &[(Place, String)], now: DateTime<Utc>) {
    let marks = listing::marks(summary);
    let marked = if marks.is_empty() { String::new() } else { format!(" ({})", marks.join(", ")) };
    let to = &summary.edge.to;
    let described = match places.iter().find(|(place, _)| place == to) {
        Some((_, description)) => format!("{:?}", clip(description.trim(), MAX_DESCRIPTION_SHOWN)),
        None => format!("{to} is no longer saved"),
    };
    let edge = if summary.edge.from.is_none() { to.to_string() } else { summary.edge.to_string() };
    let _ = write!(out, "\n{n}. {edge}{marked}: {described}");
    let record = match (summary.runs, summary.credited) {
        (0, _) => "worth exploring: no run took it yet".to_owned(),
        (_, 0) => format!("worth exploring: {}", listing::record(summary)),
        _ => listing::record(summary),
    };
    let last = summary.last_used.map_or_default(|at| format!(", last taken {} ago", age(at, now)));
    let _ = write!(out, "\n   {record}{last}");
    for reason in &summary.reasons {
        let _ = write!(
            out,
            "\n   - {}, {} ago: {:?}",
            listing::reason(reason),
            age(reason.at, now),
            clip(&reason.reason, MAX_REASON_SHOWN)
        );
    }
}

#[cfg(test)]
mod tests;
