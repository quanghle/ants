//! Tests of the trail map as a human's client lists it: read from the bucket's entries, grouped by the place left and
//! ranked by what the credits say, each edge with its id, record and marks, and edges named by id.

use ants_proto::{
    CreditSource, EdgeMark, MapCredit, MapMark, MapMove, MoveKind, Mover, PlaceRetired, RatingOutcome, RunId, UserId,
};
use chrono::TimeDelta;

use super::*;

fn day(n: i64) -> DateTime<Utc> {
    "2026-06-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap() + TimeDelta::days(n)
}

fn user(name: &str) -> UserId {
    name.parse().unwrap()
}

fn edge(from: Option<&str>, outcome: Option<&str>, to: &str) -> MapEdge {
    MapEdge {
        from: from.map(|from| from.parse().unwrap()),
        outcome: outcome.map(str::to_owned),
        to: to.parse().unwrap(),
    }
}

/// The entries of a run taking `edge` and credited `outcome` by its task, if credited.
fn taken(edge: &MapEdge, outcome: Option<RatingOutcome>, reason: Option<&str>) -> Vec<(String, Vec<u8>)> {
    let taken = MapMove {
        conductor: user("dev-a"),
        run: RunId::generate(),
        leg: 1,
        edge: edge.clone(),
        kind: MoveKind::Fork,
        by: Mover::Ant { ant: user("dev-a") },
        reason: reason.map(str::to_owned),
        at: day(1),
        untrusted: false,
        goal: None,
    };
    let mut entries = vec![(taken.key(), serde_json::to_vec(&taken).unwrap())];
    if let Some(outcome) = outcome {
        let credit = MapCredit {
            conductor: taken.conductor.clone(),
            run: taken.run.clone(),
            outcome,
            source: CreditSource::Task,
            by: taken.conductor,
            task: None,
            why: None,
            at: day(2),
        };
        entries.push((credit.key(), serde_json::to_vec(&credit).unwrap()));
    }
    entries
}

fn marked(edge: &MapEdge, mark: EdgeMark) -> (String, Vec<u8>) {
    let mark = MapMark { edge: edge.clone(), mark, by: user("alice"), why: None, at: day(1) };
    (mark.key(), serde_json::to_vec(&mark).unwrap())
}

#[test]
fn a_listing_groups_edges_by_the_place_left_and_ranks_each_group_by_its_credits() {
    let fix = edge(Some("triage@classify"), Some("bug"), "fix");
    let bisect = edge(Some("triage@classify"), Some("bug"), "bisect");
    let ask = edge(Some("triage@classify"), Some("bug"), "ask");
    let drop = edge(Some("triage@classify"), Some("bug"), "drop");
    let wait = edge(Some("triage@classify"), Some("question"), "wait");
    let start = edge(None, None, "triage@classify");
    let mut entries = Vec::new();
    entries.extend(taken(&fix, Some(RatingOutcome::Worked), Some("a crash: a bug to fix")));
    entries.extend(taken(&fix, Some(RatingOutcome::Partly), None));
    entries.extend(taken(&bisect, Some(RatingOutcome::Worked), None));
    entries.extend(taken(&bisect, Some(RatingOutcome::Failed), None));
    entries.extend(taken(&ask, None, None));
    entries.extend(taken(&start, None, None));
    entries.extend(taken(&wait, None, None));
    entries.push(marked(&drop, EdgeMark::Banned));
    entries.push(marked(&ask, EdgeMark::Pinned));
    let retired = PlaceRetired { place: "bisect".parse().unwrap(), by: user("alice"), why: None, at: day(1) };
    entries.push((retired.key(), serde_json::to_vec(&retired).unwrap()));
    entries.push(("dev-a.unreadable.0".to_owned(), b"{".to_vec()));
    let map = read(day(3), entries);

    let shown = |listed: &[Listed]| listed.iter().map(|l| l.summary.edge.to_string()).collect::<Vec<_>>();
    let all = listed(&map, None, None);
    assert_eq!(
        shown(&all),
        [
            "start -> triage@classify",
            "triage@classify -[bug]-> ask",
            "triage@classify -[bug]-> fix",
            "triage@classify -[bug]-> bisect",
            "triage@classify -[bug]-> drop",
            "triage@classify -[question]-> wait",
        ]
    );
    let from: Leaving = "triage@classify".parse().unwrap();
    assert_eq!(shown(&listed(&map, Some(&from), Some("bug"))), shown(&all[1..5]));
    assert_eq!(shown(&listed(&map, Some(&Leaving::Start), None)), ["start -> triage@classify"]);
    assert_eq!(shown(&listed(&map, None, Some("question"))), ["triage@classify -[question]-> wait"]);

    let fix_listed = &all[2];
    assert_eq!(fix_listed.id, fix.id());
    assert_eq!(fix_listed.rate, Some(0.75));
    assert_eq!(record(&fix_listed.summary), "2 runs, 2 credited (2 worked, 2 partly, 0 failed weighted), 75% worked");
    assert_eq!(record(&all[1].summary), "1 run, none credited");
    assert_eq!(record(&all[4].summary), "no run took it");
    assert_eq!(
        (marks(&all[1].summary), marks(&all[3].summary), marks(&all[4].summary)),
        (vec!["pinned"], vec!["retired place"], vec!["banned"])
    );
    let latest = &fix_listed.summary.reasons[0];
    assert_eq!((reason(latest), latest.reason.as_str()), ("fork by dev-a".to_owned(), "a crash: a bug to fix"));

    assert_eq!(by_id(&map, &drop.id()), Some(drop), "an edge only marked is named by its id too");
    assert_eq!(by_id(&map, &edge(None, None, "nowhere").id()), None);
    assert!(is_edge_id(&fix.id()) && !is_edge_id("triage") && !is_edge_id(&fix.id().to_uppercase()));
}

#[test]
fn the_start_is_named_start_and_a_place_as_shown() {
    assert_eq!("start".parse::<Leaving>(), Ok(Leaving::Start));
    let place: Leaving = "triage@classify".parse().unwrap();
    assert_eq!((place.to_string(), Leaving::Start.to_string()), ("triage@classify".to_owned(), "start".to_owned()));
    assert!("Triage".parse::<Leaving>().unwrap_err().ends_with("or start for the run's start"));
}
