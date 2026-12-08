//! What waking a run's navigator says: the run's compact journey summary ([`journey`]), at most
//! [`MAX_JOURNEY_SUMMARY`] bytes however long its route, which any ant can take the journey over from; the place the
//! run waits at, its description and outcomes, and for a freehand place its instructions ([`place_text`]); where runs
//! and how to answer with `navigate` ([`how_to_answer`]). Where runs went from there and the tips left at that fork are
//! what `find_trails` tells ([`crate::mcp::map_edges`]).

use std::fmt::Write as _;
use std::time::Duration;

use ants_proto::{
    HeldChange, MAX_JOURNEY_SUMMARY, Navigation, NavigationKind, Place, PlaceSpec, RunDetour, TrailRun, one_line,
};
use chrono::{DateTime, Utc};
use serde_json::Value;

use super::super::report::clip;

/// Most bytes of the route a journey summary shows, its latest legs kept.
const ROUTE_BYTES: usize = 1500;
/// Most characters of the run's input a journey summary quotes.
const INPUT_CHARS: usize = 300;
/// Most characters of the state a journey summary quotes.
const STATE_CHARS: usize = 600;
/// Most detours a journey summary tells of, the latest.
const DETOURS: usize = 3;
/// Most characters of a detour's reason or result a journey summary quotes.
const DETOUR_CHARS: usize = 160;

/// The compact journey summary of the run of `header` at `now`, `state` the input the next place would take: the run's
/// start, its route with each move's outcome, mover and reason, its latest detours with their results, the state, and
/// what is left of its limits. At most [`MAX_JOURNEY_SUMMARY`] bytes: the route keeps its latest legs, each quote is
/// cut, and the whole is cut last.
pub(super) fn journey(header: &TrailRun, state: Option<&Value>, now: DateTime<Utc>) -> String {
    let mut out = String::from("Journey so far:");
    let trail = header.first_trail().map_or_else(|| "an inline script".to_owned(), |trail| format!("trail {trail}"));
    let owner = header.owner.as_ref().map_or_else(|| "no one".to_owned(), ToString::to_string);
    let _ = write!(out, "\n- Started on {trail} {}, for {owner}.", ago(header.started_at, now));
    if let Some(first) = header.route.first().filter(|leg| !leg.args.is_null()) {
        let _ = write!(out, " Input: {}", quote(&first.args, INPUT_CHARS));
    }
    let _ = write!(out, "\n- Route ({} legs): {}", header.route.len(), route(header, ROUTE_BYTES));
    let detours: Vec<&RunDetour> = header.detours.iter().rev().take(DETOURS).collect();
    if !detours.is_empty() {
        out.push_str("\n- Latest detours:");
        for detour in detours.into_iter().rev() {
            let trail = detour.trail.as_ref().map_or("inline", |trail| trail.as_str());
            let result = detour.result.as_deref().unwrap_or("under way");
            let _ = write!(
                out,
                "\n  - {trail} by {}: {}. Result: {}",
                detour.by,
                one_line(&detour.reason, DETOUR_CHARS),
                one_line(result, DETOUR_CHARS)
            );
        }
    }
    if let Some(state) = state.filter(|state| !state.is_null()) {
        let _ = write!(out, "\n- State: {}", quote(state, STATE_CHARS));
    }
    let limits = &header.limits;
    let wall = (header.started_at + chrono::Duration::from_std(limits.wall_time()).unwrap_or_default() - now)
        .to_std()
        .unwrap_or_default();
    let _ = write!(
        out,
        "\n- Left: {} of {} steps, {} of {} turns, {} of wall time.",
        limits.steps.saturating_sub(header.steps),
        limits.steps,
        limits.turns.saturating_sub(header.turns),
        limits.turns,
        ants_proto::duration::format(Duration::from_secs(wall.as_secs()))
    );
    cut(&out, MAX_JOURNEY_SUMMARY)
}

/// The run's route in a line, as [`TrailRun::route_text`] shows it, its earliest legs left out past `max` bytes.
fn route(header: &TrailRun, max: usize) -> String {
    let pieces: Vec<String> = header
        .route
        .iter()
        .enumerate()
        .map(|(at, leg)| {
            let mut piece = if at == 0 { String::new() } else { leg.via.arrow() };
            piece.push_str(&leg.entry());
            for detour in header.detours.iter().filter(|detour| usize::try_from(detour.leg).ok() == Some(at)) {
                piece.push_str(&detour.aside());
            }
            piece
        })
        .collect();
    let mut kept = 0;
    let mut size = 0;
    for piece in pieces.iter().rev() {
        if size + piece.len() > max && kept > 0 {
            break;
        }
        size += piece.len();
        kept += 1;
    }
    let left_out = pieces.len() - kept;
    let tail = pieces[left_out..].concat();
    let tail = cut(&tail, max);
    match left_out {
        0 => tail,
        n => format!("… {n} earlier legs{tail}"),
    }
}

/// What waking the navigator says of the place the run waits at: its name, description, the state it takes and its
/// outcomes, and for a freehand place its instructions; for a fork, the outcome it ended with.
pub(super) fn place_text(
    place: &str,
    spec: Option<&PlaceSpec>,
    navigation: &Navigation,
    outcome: Option<&str>,
) -> String {
    let mut out = format!("Place {place}");
    let Some(spec) = spec else {
        out.push('.');
        return out;
    };
    let _ = write!(out, ": {}", spec.description);
    if let Some(takes) = &spec.takes {
        let _ = write!(out, "\nIt takes: {takes}");
    }
    if spec.outcomes.is_empty() {
        out.push_str("\nIt declares no outcomes.");
    } else {
        out.push_str("\nIts outcomes:");
        for (name, meaning) in &spec.outcomes {
            let _ = write!(out, "\n- {name}: {meaning}");
        }
    }
    match navigation.kind {
        NavigationKind::Fork => {
            if let Some(outcome) = outcome {
                let _ = write!(out, "\nThe run forked there with outcome {outcome}.");
            }
        }
        NavigationKind::Freehand => {
            if let Some(freehand) = &spec.freehand {
                let _ = write!(
                    out,
                    "\nA freehand place, which no script runs: work it in this ant's own turns as its instructions say.\
                     \nInstructions:\n{freehand}"
                );
            }
        }
        NavigationKind::Request => {}
    }
    out
}

/// How the navigator answers a run waiting on it for `kind`: with navigate, its reason required; `request` names the
/// route change waiting, `tip_key` where fork tips go.
pub(super) fn how_to_answer(kind: NavigationKind, request: Option<&HeldChange>, tip_key: Option<&str>) -> String {
    let tips = tip_key.map_or_default(|key| {
        format!(
            " leave_tip leaves what this choice taught for later navigators at this fork (tip key {key:?}), and \
             trail_tips searches the tips left there."
        )
    });
    match kind {
        NavigationKind::Request => {
            let asked = request.map_or_else(String::new, |held| {
                format!(
                    "{} asks a {} to {} once step {} is answered: {}\n",
                    held.by,
                    held.change.kind.as_str(),
                    held.change.place(),
                    held.call,
                    held.change.reason
                )
            });
            format!(
                "{asked}Answer with navigate: action \"take\" takes the change as asked; \"refuse\" refuses it, the \
                 script going on with the step's answer; \"finish\" ends the run, `state` its result. Each takes a \
                 `reason`, which the run's route shows."
            )
        }
        NavigationKind::Fork | NavigationKind::Freehand => {
            let freehand = if kind == NavigationKind::Freehand {
                "Work the place first, then answer naming the `outcome` it ended with, one it declares. "
            } else {
                ""
            };
            format!(
                "{freehand}Answer with navigate, giving a `reason`, which the run's route and the map show: action \
                 \"go\" enters a place, saved trail `trail` at waypoint `at` (or a waypoint of the leg's own trail \
                 without `trail`), with `state` as its input, by default the fork's state or the place's input; \
                 \"detour\" runs saved trail `trail` first as a child run, then asks again with its result; \"finish\" \
                 ends the run with `state` as its result. A run enters each place once. find_trails finds saved trails \
                 for what the run needs, and save_trail saves a place none has.{tips}"
            )
        }
    }
}

/// `value` as JSON, a string as it reads, in at most `max` characters on one line.
fn quote(value: &Value, max: usize) -> String {
    let text = match value {
        Value::String(text) => text.clone(),
        value => value.to_string(),
    };
    one_line(&clip(&text, max), max)
}

/// `text` cut to at most `max` bytes, at a character's boundary, an ellipsis marking the cut.
fn cut(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let ellipsis = '…'.len_utf8();
    let mut end = max - ellipsis;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

/// How long ago `then` was, to the minute: `3h ago`, or `under a minute ago`.
fn ago(then: DateTime<Utc>, now: DateTime<Utc>) -> String {
    match (now - then).to_std().unwrap_or_default().as_secs() / 60 {
        0 => "under a minute ago".to_owned(),
        minutes => format!("{} ago", ants_proto::duration::format(Duration::from_secs(minutes * 60))),
    }
}

/// The place a run is at, for telling: `triage@classify`, or `inline`.
pub(super) fn place_name(place: Option<&Place>, entry: &str) -> String {
    place.map_or_else(|| entry.to_owned(), ToString::to_string)
}
