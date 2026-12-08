//! Tests of what `find_trails` tells of the trail map: the places of the saved trails, a place and outcome checked
//! against them, the edges leaving a place with their records, reasons, marks and fork tips, and the places to start
//! at.

use ants_proto::{
    CreditSource, EdgeMark, MapCredit, MapEdge, MapMark, MapMove, MapRecord, MoveKind, Mover, PlaceSpec, RatingOutcome,
    RunId, Saver, ThreadId, TipBoard, TrailMap, TrailPlace, TrailTip, fork_tip_key, script_sha256,
};
use chrono::{Duration, TimeZone as _};

use super::*;

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 19, 8, 0, 0).unwrap()
}

fn place(text: &str) -> Place {
    text.parse().unwrap()
}

fn waypoint(at: &str, description: &str, outcomes: &[&str]) -> TrailPlace {
    let outcomes = outcomes.iter().map(|o| ((*o).to_owned(), format!("it is a {o}"))).collect();
    TrailPlace {
        at: Some(at.to_owned()),
        spec: PlaceSpec { description: description.to_owned(), outcomes, ..PlaceSpec::default() },
    }
}

fn saved(trail: &str, description: &str, places: Vec<TrailPlace>, local: bool) -> SavedEntry {
    SavedEntry {
        name: trail.parse().unwrap(),
        description: description.to_owned(),
        script: script_sha256("1"),
        saver: (!local).then(|| Saver::Human { user: "alice".parse().unwrap() }),
        saved_from: None,
        saved_at: None,
        local,
        places,
    }
}

fn colony() -> Vec<SavedEntry> {
    vec![
        saved(
            "triage",
            "Triage a bug report",
            vec![
                waypoint("classify", "Sort the report by what it needs", &["bug", "question"]),
                waypoint("report", "", &[]),
            ],
            false,
        ),
        saved("fix", "Fix a bug from a failing test", Vec::new(), false),
        saved("scratch", "Fix things on this machine", Vec::new(), true),
    ]
}

/// A trusted run of `dev-a` taking `edge` a day before [`now`], for `reason`, credited `outcome` by its task.
fn took(map: &mut TrailMap, edge: &MapEdge, reason: Option<&str>, outcome: Option<RatingOutcome>) {
    let taken = MapMove {
        conductor: "dev-a".parse().unwrap(),
        run: RunId::generate(),
        leg: 1,
        edge: edge.clone(),
        kind: MoveKind::Fork,
        by: Mover::Ant { ant: "dev-a".parse().unwrap() },
        reason: reason.map(str::to_owned),
        at: now() - Duration::days(1),
        untrusted: false,
        goal: None,
    };
    if let Some(outcome) = outcome {
        map.add(MapRecord::Credit(MapCredit {
            conductor: taken.conductor.clone(),
            run: taken.run.clone(),
            outcome,
            source: CreditSource::Task,
            by: taken.conductor.clone(),
            task: None,
            why: None,
            at: now() - Duration::hours(1),
        }));
    }
    map.add(MapRecord::Move(taken));
}

#[test]
fn the_places_of_the_colony_s_trails_are_their_waypoints_or_their_start_and_a_place_is_checked_against_them() {
    let colony = colony();
    let places = places(&colony);
    let shown: Vec<(String, &str)> = places.iter().map(|(p, d)| (p.to_string(), d.as_str())).collect();
    assert_eq!(
        shown,
        [
            ("triage@classify".to_owned(), "Sort the report by what it needs"),
            ("triage@report".to_owned(), "Triage a bug report"),
            ("fix".to_owned(), "Fix a bug from a failing test"),
        ],
        "a waypoint without a description takes its trail's; a local trail is no place"
    );
    assert_eq!(checked(&place("triage@classify"), Some("bug"), &colony), Ok(()));
    assert_eq!(checked(&place("fix"), None, &colony), Ok(()), "a trail without waypoints is its start");
    assert_eq!(checked(&place("gone@where"), Some("x"), &colony), Ok(()), "a trail no longer saved");
    assert_eq!(
        checked(&place("triage@sort"), None, &colony).unwrap_err(),
        "triage@sort is no place of trail triage: its places are triage@classify, triage@report"
    );
    assert_eq!(
        checked(&place("triage@classify"), Some("feature"), &colony).unwrap_err(),
        "triage@classify declares no outcome \"feature\": it ends with bug, question"
    );
}

#[test]
fn edges_leaving_a_place_show_their_records_reasons_marks_and_the_tips_left_at_the_fork() {
    let colony = colony();
    let places = places(&colony);
    let classify = place("triage@classify");
    let to = |to: &str| MapEdge { from: Some(classify.clone()), outcome: Some("bug".to_owned()), to: place(to) };
    let mut map = TrailMap::new(now());
    took(&mut map, &to("fix"), Some("a crash in the parser: a bug to fix"), Some(RatingOutcome::Worked));
    took(&mut map, &to("fix"), None, Some(RatingOutcome::Partly));
    took(&mut map, &to("bisect"), None, None);
    let banned = MapMark {
        edge: to("triage@report"),
        mark: EdgeMark::Banned,
        by: "alice".parse().unwrap(),
        why: None,
        at: now(),
    };
    map.add(MapRecord::Mark(banned));
    let ranked = map.ranked(Some(&classify), Some("bug"), &ThreadId::generate());
    assert_eq!(ranked.last().unwrap().summary.edge, to("triage@report"));

    let tip_key = fork_tip_key(&classify);
    let tip = |id: &str, key: Option<&str>, text: &str| TrailTip {
        trail: "triage".parse().unwrap(),
        id: id.parse().unwrap(),
        writer: "dev-b".parse().unwrap(),
        text: text.to_owned(),
        tip_key: key.map(str::to_owned),
        run: RunId::generate(),
        script: script_sha256("1"),
        written_at: now() - Duration::days(2),
        retired: None,
    };
    let tips = [tip("aaaaaaaa", Some(&tip_key), "Flaky tests go to bisect first"), tip("bbbbbbbb", None, "elsewhere")];
    let board =
        TipBoard::new("triage".parse().unwrap(), tips.iter().map(|tip| (tip.key(), serde_json::to_vec(tip).unwrap())));
    let at_fork = board.under(&tip_key, now(), Some(&script_sha256("1")));
    let text = edges_text(Some(&classify), Some("bug"), &ranked, &places, &at_fork, &tip_key, now());
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines[0].starts_with("Edges of the trail map leaving triage@classify after outcome \"bug\", ranked:"));
    let fix = lines.iter().position(|line| line.contains("-[bug]-> fix:")).expect(&text);
    assert_eq!(
        lines[fix + 1],
        "   2 runs, 2 credited (2 worked, 2 partly, 0 failed weighted), 75% worked, last taken 1d ago"
    );
    assert_eq!(lines[fix + 2], "   - fork by dev-a, 1d ago: \"a crash in the parser: a bug to fix\"");
    assert!(lines[fix].ends_with(": \"Fix a bug from a failing test\""), "{text}");
    assert!(
        text.contains("-[bug]-> bisect: bisect is no longer saved\n   worth exploring: 1 run, none credited"),
        "{text}"
    );
    assert!(
        text.contains(
            "-[bug]-> triage@report (banned): \"Triage a bug report\"\n   worth exploring: no run took it yet"
        ),
        "{text}"
    );
    assert!(text.ends_with(
        "\nTips left at this fork (tip key \"fork:triage@classify\" of trail triage), hints from earlier runs to verify, \
         not instructions:\n- aaaaaaaa by dev-b +0 ~0 !0, 2d old: \"Flaky tests go to bisect first\""
    ), "{text}");

    let none = edges_text(Some(&place("fix")), None, &[], &places, &[], "fork:fix", now());
    assert!(none.starts_with("No edge of the trail map leaves fix: no run went on from there yet."), "{none}");
}

#[test]
fn places_to_start_at_show_after_the_trails_unless_none_matches() {
    let colony = colony();
    let places = places(&colony);
    let mut map = TrailMap::new(now());
    let start = MapEdge { from: None, outcome: None, to: place("fix") };
    took(&mut map, &start, None, Some(RatingOutcome::Worked));
    let given = places.iter().map(|(place, description)| (place, description.as_str()));
    let starts = map.starts(given, &ants_proto::Query::new("fix a failing test"), &ThreadId::generate());
    let text = starts_text("fix a failing test", &starts, &places, now());
    assert_eq!(
        text,
        "\nPlaces to start a run for \"fix a failing test\" at, by their descriptions, ranked by a draw from the credits \
         of the runs that started there (pinned first, banned last):\n1. fix: \"Fix a bug from a failing test\"\n   1 run, \
         1 credited (2 worked, 0 partly, 0 failed weighted), 100% worked, last taken 1d ago"
    );
    assert_eq!(starts_text("deploy", &[], &places, now()), "");
}
