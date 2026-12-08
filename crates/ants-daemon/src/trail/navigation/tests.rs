//! What waking a run's navigator says: the compact journey summary stays within its bound however long the route, and
//! the wake tells the place, its outcomes and freehand instructions, or a run's goal, whether to explore and the
//! explore budget left, and how to answer with navigate.

use std::collections::BTreeMap;

use ants_proto::{
    ChangeKind, Credits, EdgeSummary, HeldChange, LegVia, MAX_JOURNEY_SUMMARY, MapEdge, MoveKind, Mover, Navigation,
    NavigationKind, Place, PlaceSpec, RankedEdge, RouteChange, RunDetour, RunId, RunState, ThreadId, TrailLimits,
    UserId,
};
use ants_test_support::{trail_leg, trail_run};
use chrono::{DateTime, Duration};
use serde_json::json;

use super::wake::{explore_text, how_to_answer, journey, place_text};

fn ant(name: &str) -> UserId {
    name.parse().unwrap()
}

fn navigation(kind: NavigationKind) -> Navigation {
    Navigation {
        kind,
        navigator: ant("lead"),
        leg: 0,
        call: Some(2),
        since: DateTime::UNIX_EPOCH,
        woken: false,
        detour: None,
    }
}

fn spec() -> PlaceSpec {
    PlaceSpec {
        description: "Sort a bug report".to_owned(),
        takes: Some("the report".to_owned()),
        outcomes: BTreeMap::from([
            ("bug".to_owned(), "a defect to fix".to_owned()),
            ("question".to_owned(), "a question to answer".to_owned()),
        ]),
        freehand: Some("Read the report and decide.".to_owned()),
    }
}

#[test]
fn a_journey_summary_stays_within_its_bound_however_long_the_route() {
    let start = DateTime::UNIX_EPOCH + Duration::days(20_000);
    let mut header = trail_run(&ant("planner"), Some("triage"), RunState::Running, start);
    let long = "é".repeat(5000);
    header.route[0].args = json!({"report": long});
    for n in 1..300 {
        let mut leg = trail_leg(Some(&format!("trail-number-{n}")), start);
        leg.at = Some(format!("waypoint-{n}"));
        leg.via = LegVia {
            kind: MoveKind::Fork,
            by: Mover::Ant { ant: ant("lead") },
            reason: Some(format!("reason {n} {}", "x".repeat(400))),
            outcome: Some("bug".to_owned()),
        };
        header.route.push(leg);
    }
    header.detours = (0..40)
        .map(|n| RunDetour {
            leg: n,
            call: n,
            trail: Some("bisect".parse().unwrap()),
            by: ant("lead"),
            reason: "y".repeat(500),
            run: RunId::generate(),
            nested: false,
            result: Some("z".repeat(2000)),
        })
        .collect();
    let state = json!({"notes": "ü".repeat(10_000)});
    let summary = journey(&header, Some(&state), start + Duration::hours(3));
    assert!(summary.len() <= MAX_JOURNEY_SUMMARY, "{} bytes", summary.len());
    assert!(summary.starts_with("Journey so far:\n- Started on trail triage 3h ago"), "{summary}");
    assert!(summary.contains("Route (300 legs): … "), "{summary}");
    assert!(summary.contains("earlier legs"), "{summary}");
    assert!(summary.contains("trail-number-299@waypoint-299"), "the latest leg is kept: {summary}");
    assert!(!summary.contains("trail-number-1@"), "the earliest legs are left out: {summary}");
    assert!(summary.contains("- Latest detours:"), "{summary}");
    assert_eq!(summary.matches("  - bisect by lead").count(), 3, "{summary}");
}

#[test]
fn a_short_journey_tells_all_of_it() {
    let start = DateTime::UNIX_EPOCH + Duration::days(20_000);
    let mut header = trail_run(&ant("planner"), Some("triage"), RunState::Running, start);
    header.route[0].args = json!({"bug": 7});
    let summary = journey(&header, Some(&json!({"severity": "high"})), start + Duration::minutes(5));
    assert!(summary.contains("Input: {\"bug\":7}"), "{summary}");
    assert!(summary.contains("Route (1 legs): triage"), "{summary}");
    assert!(summary.contains("State: {\"severity\":\"high\"}"), "{summary}");
    assert!(summary.contains("- Left: "), "{summary}");
    assert!(!summary.contains("earlier legs") && !summary.contains("detours"), "{summary}");
}

#[test]
fn the_place_text_tells_its_outcomes_and_a_freehand_place_s_instructions() {
    let fork = place_text("triage@classify", Some(&spec()), &navigation(NavigationKind::Fork), Some("bug"));
    assert!(fork.starts_with("Place triage@classify: Sort a bug report\nIt takes: the report"), "{fork}");
    assert!(fork.contains("- bug: a defect to fix\n- question: a question to answer"), "{fork}");
    assert!(fork.contains("forked there with outcome bug"), "{fork}");
    assert!(!fork.contains("Instructions"), "{fork}");
    let freehand = place_text("triage@classify", Some(&spec()), &navigation(NavigationKind::Freehand), None);
    assert!(freehand.contains("Instructions:\nRead the report and decide."), "{freehand}");
    assert_eq!(place_text("inline", None, &navigation(NavigationKind::Fork), None), "Place inline.");
}

#[test]
fn how_to_answer_names_the_actions_of_each_wait() {
    let fork = how_to_answer(NavigationKind::Fork, None, Some("fork:triage@classify"));
    assert!(fork.contains("\"go\"") && fork.contains("\"detour\"") && fork.contains("\"finish\""), "{fork}");
    assert!(fork.contains("`reason`") && fork.contains("tip key \"fork:triage@classify\""), "{fork}");
    assert!(!fork.contains("outcome"), "{fork}");
    let freehand = how_to_answer(NavigationKind::Freehand, None, None);
    assert!(freehand.starts_with("Work the place first") && freehand.contains("`outcome`"), "{freehand}");
    assert!(!freehand.contains("leave_tip"), "{freehand}");
    let held = HeldChange {
        call: 3,
        by: ant("dev-a"),
        thread: ThreadId::generate(),
        change: RouteChange {
            kind: ChangeKind::Switch,
            trail: Some("fix".parse().unwrap()),
            at: None,
            state: None,
            return_at: None,
            reason: "a bug to fix first".to_owned(),
            run: None,
        },
        answer: None,
    };
    let request = how_to_answer(NavigationKind::Request, Some(&held), None);
    assert!(request.starts_with("dev-a asks a switch to fix once step 3 is answered: a bug to fix first"), "{request}");
    assert!(request.contains("\"take\"") && request.contains("\"refuse\""), "{request}");
}

#[test]
fn a_run_for_a_goal_tells_its_goal_and_that_it_is_at_no_place_yet() {
    let start = DateTime::UNIX_EPOCH + Duration::days(20_000);
    let mut header = trail_run(&ant("planner"), None, RunState::Running, start);
    header.route.clear();
    header.goal = Some("triage the new issues".to_owned());
    header.explored = 1;
    let summary = journey(&header, Some(&json!({"repo": "app"})), start + Duration::minutes(5));
    assert!(summary.contains("- Started for the goal \"triage the new issues\" 5m ago"), "{summary}");
    assert!(summary.contains("- Route: no place yet.") && summary.contains("State: {\"repo\":\"app\"}"), "{summary}");
    assert!(summary.contains(", 1 of 2 explorations."), "{summary}");
    let answer = how_to_answer(NavigationKind::Start, None, None);
    assert!(answer.contains("\"go\" enters the run's first place") && answer.contains("\"finish\""), "{answer}");
    assert!(!answer.contains("\"detour\""), "{answer}");
}

#[test]
fn the_wake_asks_to_explore_where_no_edge_has_a_good_record_and_tells_the_budget_left() {
    let summary = |credited: u32, worked: f64| EdgeSummary {
        edge: MapEdge { from: None, outcome: None, to: Place { trail: "fix".parse().unwrap(), at: None } },
        runs: credited,
        credited,
        credits: Credits { worked, partly: 0.0, failed: f64::from(credited) - worked },
        reasons: Vec::new(),
        last_used: None,
        pinned: false,
        banned: false,
        retired: false,
        removed: false,
    };
    let ranked = |credited, worked| vec![RankedEdge { summary: summary(credited, worked), draw: 0.5 }];
    let limits = TrailLimits::DEFAULT;
    let fresh = explore_text(Some(&[]), &limits, 0);
    assert!(
        fresh.starts_with("No edge from here has a good record (3 credited runs, more than half worked): explore.")
    );
    let budget = "Explore budget: 2 of 2 moves left to places no credited edge of the map leads to from where the run \
                  is; a move past it is refused.";
    assert!(fresh.ends_with(budget), "{fresh}");
    assert!(explore_text(None, &limits, 0).starts_with("No edge from here"), "an unread map asks to explore");
    assert!(explore_text(Some(&ranked(2, 2.0)), &limits, 0).starts_with("No edge"), "2 credited runs are too few");
    assert!(explore_text(Some(&ranked(4, 2.0)), &limits, 0).starts_with("No edge"), "half worked is not more");
    let proven = explore_text(Some(&ranked(3, 2.0)), &limits, 1);
    assert!(proven.starts_with("Explore budget: 1 of 2 moves left"), "{proven}");
    let spent = explore_text(Some(&ranked(3, 2.0)), &limits, 2);
    assert!(spent.starts_with("The run spent its explore budget of 2 moves") && spent.contains("refused"), "{spent}");
}
