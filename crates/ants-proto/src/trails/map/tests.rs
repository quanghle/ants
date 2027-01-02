//! Tests of the trail map: the moves of a run's route, the keys and wire form of its records, how they are read back,
//! how the map folds them (fading, trust, credit weights, pins and bans) and how it ranks the edges from a place,
//! leaving out those into retired places and those of removed trails.

use chrono::TimeDelta;
use serde_json::json;

use super::*;
use crate::provider::{Origin, Starter};
use crate::{LegVia, RunState, TrailLimits, p};

fn day(n: i64) -> DateTime<Utc> {
    "2026-06-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap() + TimeDelta::days(n)
}

fn place(text: &str) -> Place {
    match text.split_once('@') {
        Some((trail, at)) => Place { trail: trail.parse().unwrap(), at: Some(at.to_owned()) },
        None => Place { trail: text.parse().unwrap(), at: None },
    }
}

fn edge(from: Option<&str>, outcome: Option<&str>, to: &str) -> MapEdge {
    MapEdge { from: from.map(place), outcome: outcome.map(str::to_owned), to: place(to) }
}

fn leg(trail: Option<&str>, at: Option<&str>, via: LegVia, started_at: DateTime<Utc>) -> TrailLeg {
    TrailLeg {
        trail: trail.map(|trail| trail.parse().unwrap()),
        local: false,
        at: at.map(str::to_owned),
        phases: Vec::new(),
        script: "1".to_owned(),
        args: json!({}),
        first_call: 0,
        started_at,
        steps: 0,
        via,
        outcome: None,
    }
}

fn run(route: Vec<TrailLeg>, by: Starter) -> TrailRun {
    TrailRun {
        run: RunId::generate(),
        conductor: p("dev-a"),
        route,
        returns: Vec::new(),
        detours: Vec::new(),
        navigation: None,
        goal: None,
        explored: 0,
        owner: None,
        thread: ThreadId::generate(),
        parent: None,
        spends_from: None,
        grants: Vec::new(),
        origin: Origin { by, channel: None },
        untrusted_task: false,
        work_branch: None,
        limits: TrailLimits::default(),
        state: RunState::Running,
        phase: None,
        steps: 0,
        turns: 0,
        started_at: day(0),
        updated_at: day(0),
        ended_at: None,
        last_end_at: None,
        rated_at: None,
        stopped_at: None,
    }
}

fn human_starter() -> Starter {
    Starter::Human { user: p("alice") }
}

/// A move of a run of its own by `conductor`, taking `edge` at `at`.
fn took(conductor: &str, edge: &MapEdge, at: DateTime<Utc>) -> MapMove {
    MapMove {
        conductor: p(conductor),
        run: RunId::generate(),
        leg: 1,
        edge: edge.clone(),
        kind: MoveKind::Goto,
        by: Mover::Script,
        reason: None,
        at,
        untrusted: false,
        goal: None,
    }
}

fn credit(taken: &MapMove, outcome: RatingOutcome, source: CreditSource, at: DateTime<Utc>) -> MapCredit {
    let by = if source == CreditSource::Human { p("alice") } else { taken.conductor.clone() };
    MapCredit {
        conductor: taken.conductor.clone(),
        run: taken.run.clone(),
        outcome,
        source,
        by,
        task: None,
        why: None,
        at,
    }
}

fn mark(edge: &MapEdge, mark: EdgeMark, at: DateTime<Utc>) -> MapMark {
    MapMark { edge: edge.clone(), mark, by: p("alice"), why: None, at }
}

#[test]
fn each_leg_of_a_saved_trail_is_a_move_from_the_place_before_and_an_inline_or_local_leg_is_none() {
    let bug = LegVia {
        kind: MoveKind::Fork,
        by: Mover::Ant { ant: p("dev-a") },
        reason: Some("a crash, so a bug".to_owned()),
        outcome: Some("bug".to_owned()),
    };
    let route = vec![
        leg(Some("triage"), Some("classify"), LegVia::default(), day(0)),
        leg(Some("fix"), None, bug.clone(), day(1)),
        leg(Some("release"), None, LegVia { kind: MoveKind::Goto, ..LegVia::default() }, day(2)),
    ];
    let mut taken = run(route, human_starter());
    let start = MapMove::of(&taken, 0).unwrap();
    assert_eq!(
        (start.edge.clone(), start.kind, start.leg, start.at),
        (edge(None, None, "triage@classify"), MoveKind::Start, 0, day(0))
    );
    let fork = MapMove::of(&taken, 1).unwrap();
    assert_eq!(fork.edge, edge(Some("triage@classify"), Some("bug"), "fix"));
    assert_eq!((fork.kind, &fork.by, fork.reason.as_deref()), (MoveKind::Fork, &bug.by, Some("a crash, so a bug")));
    assert_eq!(fork.key(), format!("dev-a.{}.1", taken.run));
    assert!(!fork.untrusted && fork.counts(day(1)));
    assert_eq!(MapMove::of(&taken, 2).unwrap().edge.to_string(), "fix -> release");
    assert_eq!(MapMove::of(&taken, 3), None, "no such leg");

    taken.route[1].local = true;
    assert_eq!(MapMove::of(&taken, 1), None, "a trail only the conductor's machine has is no place");
    assert_eq!(MapMove::of(&taken, 2).unwrap().edge, edge(None, None, "release"), "entered as at a start");
    taken.route[0].trail = None;
    assert_eq!(MapMove::of(&taken, 0), None, "an inline script is no place");

    let hooked = run(vec![leg(Some("triage"), None, LegVia::default(), day(0))], Starter::Webhook { user: p("hook") });
    let untrusted = MapMove::of(&hooked, 0).unwrap();
    assert!(untrusted.untrusted && !untrusted.counts(day(0)), "an untrusted run's moves count for nothing");
}

#[test]
fn records_read_back_under_their_own_keys_only() {
    let fork = edge(Some("triage@classify"), Some("bug"), "fix");
    let taken = MapMove { reason: Some("bisect first".to_owned()), ..took("dev-a", &fork, day(0)) };
    let value = serde_json::to_value(&taken).unwrap();
    assert_eq!(
        value,
        json!({
            "conductor": "dev-a", "run": taken.run.as_str(), "leg": 1,
            "from": {"trail": "triage", "at": "classify"}, "outcome": "bug", "to": {"trail": "fix"},
            "kind": "goto", "reason": "bisect first", "at": "2026-06-01T00:00:00Z"
        })
    );
    let bytes = serde_json::to_vec(&taken).unwrap();
    assert_eq!(MapRecord::read(&taken.key(), &bytes), Some(MapRecord::Move(taken.clone())));
    let foreign = format!("dev-b.{}.1", taken.run);
    assert_eq!(MapRecord::read(&foreign, &bytes), None, "a move of dev-a's under dev-b's key");

    let own = credit(&taken, RatingOutcome::Worked, CreditSource::Own, day(1));
    assert_eq!(own.key(), format!("dev-a.{}.credit", taken.run));
    let bytes = serde_json::to_vec(&own).unwrap();
    assert_eq!(MapRecord::read(&own.key(), &bytes), Some(MapRecord::Credit(own.clone())));
    let claimed = MapCredit { source: CreditSource::Human, ..own.clone() };
    let bytes = serde_json::to_vec(&claimed).unwrap();
    assert_eq!(MapRecord::read(&own.key(), &bytes), None, "a conductor claims no human's weight");
    let forged = MapCredit { by: p("dev-b"), ..own.clone() };
    assert!(forged.check().is_err(), "a conductor's credit is given by the conductor");

    let human = credit(&taken, RatingOutcome::Failed, CreditSource::Human, day(2));
    assert_eq!(human.key(), format!("_credit.dev-a.{}", taken.run));
    let bytes = serde_json::to_vec(&human).unwrap();
    assert_eq!(MapRecord::read(&human.key(), &bytes), Some(MapRecord::Credit(human)));
    assert_eq!(MapRecord::read(&own.key(), &bytes), None, "a human's credit under the conductor's key");

    let pin = mark(&fork, EdgeMark::Pinned, day(3));
    assert_eq!(pin.key(), format!("_mark.{}", fork.id()));
    assert_eq!(fork.id().len(), 16);
    assert_ne!(fork.id(), edge(Some("triage@classify"), None, "fix").id());
    assert_ne!(fork.id(), edge(None, Some("bug"), "fix").id());
    let bytes = serde_json::to_vec(&pin).unwrap();
    assert_eq!(MapRecord::read(&pin.key(), &bytes), Some(MapRecord::Mark(pin)));
    let other = mark(&edge(None, None, "fix"), EdgeMark::Pinned, day(3)).key();
    assert_eq!(MapRecord::read(&other, &bytes), None, "a mark of another edge's key");

    let bad = MapMove { edge: edge(Some("triage"), Some("two words"), "fix"), ..taken.clone() };
    assert!(bad.check_key(&bad.key()).is_err(), "an outcome is a name");
    let long = MapMove { reason: Some("x".repeat(MAX_MOVE_REASON + 1)), ..taken };
    assert!(long.check_key(&long.key()).is_err());
}

fn proposals(ant: &str, at: DateTime<Utc>, findings: &[&str]) -> MapProposals {
    let proposal = |finding: &&str| MapProposal {
        finding: (*finding).to_owned(),
        kind: ProposalKind::MergePlaces,
        places: vec![place("triage@fix"), place("bugfix")],
        summary: "merge places triage@fix and bugfix".to_owned(),
        state: ProposalState::Open,
        reason: None,
        since: at,
        humans: false,
    };
    MapProposals { ant: p(ant), dream: 3, at, proposals: findings.iter().map(proposal).collect() }
}

#[test]
fn an_ant_s_proposals_read_back_under_its_own_key_the_latest_standing() {
    let first = proposals("dev-a", day(1), &["3.1", "2.4"]);
    assert_eq!(first.key(), "dev-a._dream.proposals");
    let bytes = serde_json::to_vec(&first).unwrap();
    assert_eq!(MapRecord::read(&first.key(), &bytes), Some(MapRecord::Proposals(first.clone())));
    assert_eq!(MapRecord::read("dev-b._dream.proposals", &bytes), None, "dev-a's under dev-b's key");
    for bad in ["3", "3.x", ".1", "3.1.2", " 3.1"] {
        let named = proposals("dev-a", day(1), &[bad]);
        assert!(named.check().is_err(), "{bad:?} is no finding's id");
    }
    let many: Vec<String> = (0..=MAX_MAP_PROPOSALS).map(|n| format!("3.{n}")).collect();
    let many = proposals("dev-a", day(1), &many.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(many.check().is_err());
    let mut long = proposals("dev-a", day(1), &["3.1"]);
    long.proposals[0].reason = Some("x".repeat(MAX_PROPOSAL_TEXT + 1));
    assert!(long.check().is_err());

    let mut map = TrailMap::new(day(2));
    let later = proposals("dev-a", day(2), &[]);
    map.add(MapRecord::Proposals(later));
    map.add(MapRecord::Proposals(first));
    map.add(MapRecord::Proposals(proposals("dev-b", day(1), &["1.1"])));
    let held: Vec<_> = map.proposals().map(|held| (held.ant.as_str(), held.proposals.len())).collect();
    assert_eq!(held, [("dev-a", 0), ("dev-b", 1)], "the later put stands, an empty list among them");
    assert!(map.edges().is_empty(), "no proposal is an edge");
}

#[test]
fn edges_count_trusted_moves_within_ninety_days_and_their_strongest_credits() {
    let now = day(100);
    let fix = edge(Some("triage@classify"), Some("bug"), "fix");
    let mut map = TrailMap::new(now);
    // Fresh enough: credited by its conductor, then by its task, then by a human, the strongest counting.
    let a = MapMove { reason: Some("first".to_owned()), ..took("dev-a", &fix, day(20)) };
    let b = MapMove { reason: Some("second".to_owned()), ..took("dev-b", &fix, day(30)) };
    let c = MapMove { reason: Some("third".to_owned()), ..took("dev-a", &fix, day(40)) };
    let d = MapMove { reason: Some("fourth".to_owned()), ..took("dev-a", &fix, day(50)) };
    let faded = took("dev-a", &fix, day(9));
    let untrusted = MapMove { untrusted: true, ..took("dev-a", &fix, day(60)) };
    let ahead = took("dev-a", &fix, day(101));
    for taken in [&a, &b, &c, &d, &faded, &untrusted, &ahead] {
        map.add(MapRecord::Move(taken.clone()));
    }
    for credit in [
        credit(&a, RatingOutcome::Worked, CreditSource::Task, day(21)),
        credit(&a, RatingOutcome::Failed, CreditSource::Own, day(22)),
        credit(&b, RatingOutcome::Partly, CreditSource::Own, day(31)),
        credit(&c, RatingOutcome::Worked, CreditSource::Own, day(41)),
        credit(&c, RatingOutcome::Failed, CreditSource::Human, day(42)),
        credit(&c, RatingOutcome::Worked, CreditSource::Task, day(43)),
        credit(&faded, RatingOutcome::Worked, CreditSource::Human, day(10)),
        credit(&untrusted, RatingOutcome::Worked, CreditSource::Human, day(61)),
    ] {
        map.add(MapRecord::Credit(credit));
    }
    assert_eq!(map.credit(&a.conductor, &a.run).unwrap().source, CreditSource::Task, "a weaker credit replaces none");
    assert_eq!(map.credit(&c.conductor, &c.run).unwrap().outcome, RatingOutcome::Failed, "the human's");

    let edges = map.edges();
    assert_eq!(edges.len(), 1, "{edges:?}");
    let summary = &edges[0];
    assert_eq!((&summary.edge, summary.runs, summary.credited), (&fix, 4, 3));
    assert_eq!(summary.credits, Credits { worked: 2.0, partly: 1.0, failed: 3.0 });
    assert_eq!((summary.credits.alpha(), summary.credits.beta()), (3.5, 4.5));
    let reasons: Vec<&str> = summary.reasons.iter().map(|r| r.reason.as_str()).collect();
    assert_eq!(reasons, ["fourth", "third", "second"], "the latest three, latest first");
    assert_eq!(summary.last_used, Some(day(50)));
    assert!(!summary.pinned && !summary.banned);

    // Same source again: the later replaces it.
    let mut again = map.clone();
    again.add(MapRecord::Credit(credit(&b, RatingOutcome::Worked, CreditSource::Own, day(32))));
    assert_eq!(again.edges()[0].credits, Credits { worked: 3.0, partly: 0.0, failed: 3.0 });
}

#[test]
fn edges_from_a_place_or_the_start_take_one_outcome_or_any_and_marks_show_without_runs() {
    let now = day(10);
    let mut map = TrailMap::new(now);
    let start = edge(None, None, "triage@classify");
    let bug = edge(Some("triage@classify"), Some("bug"), "fix");
    let question = edge(Some("triage@classify"), Some("question"), "answer");
    let planned = edge(Some("triage@classify"), Some("bug"), "bisect");
    for edge in [&start, &bug, &question] {
        map.add(MapRecord::Move(took("dev-a", edge, day(1))));
    }
    map.add(MapRecord::Mark(mark(&planned, EdgeMark::Banned, day(1))));
    map.add(MapRecord::Mark(mark(&planned, EdgeMark::Pinned, day(2))));
    map.add(MapRecord::Mark(mark(&planned, EdgeMark::Banned, day(0))));

    let to = |edges: Vec<EdgeSummary>| edges.into_iter().map(|e| e.edge.to.to_string()).collect::<Vec<_>>();
    assert_eq!(to(map.edges_from(None, None)), ["triage@classify"]);
    let classify = place("triage@classify");
    assert_eq!(to(map.edges_from(Some(&classify), None)), ["bisect", "fix", "answer"], "by outcome, then place");
    assert_eq!(to(map.edges_from(Some(&classify), Some("bug"))), ["bisect", "fix"]);
    assert_eq!(to(map.edges_from(Some(&place("fix")), None)), Vec::<String>::new());
    let marked = map.edges_from(Some(&classify), Some("bug")).remove(0);
    assert!(marked.pinned && !marked.banned && marked.runs == 0 && marked.last_used.is_none(), "the latest mark");
    assert_eq!(bug.to_string(), "triage@classify -[bug]-> fix");
    assert_eq!(start.to_string(), "start -> triage@classify");
}

#[test]
fn edges_rank_pinned_first_banned_last_and_the_rest_by_a_seeded_draw_of_their_weighted_credits() {
    let now = day(10);
    let classify = place("triage@classify");
    let targets = ["bisect", "fix", "ask", "drop", "wait"];
    let mut map = TrailMap::new(now);
    // fix works for every run; bisect fails; ask is untried.
    for (to, outcome, runs) in [("fix", RatingOutcome::Worked, 6), ("bisect", RatingOutcome::Failed, 6)] {
        for _ in 0..runs {
            let taken = took("dev-a", &edge(Some("triage@classify"), Some("bug"), to), day(1));
            map.add(MapRecord::Credit(credit(&taken, outcome, CreditSource::Task, day(2))));
            map.add(MapRecord::Move(taken));
        }
    }
    map.add(MapRecord::Move(took("dev-a", &edge(Some("triage@classify"), Some("bug"), "ask"), day(1))));
    map.add(MapRecord::Mark(mark(&edge(Some("triage@classify"), Some("bug"), "drop"), EdgeMark::Banned, day(1))));
    map.add(MapRecord::Mark(mark(&edge(Some("triage@classify"), Some("bug"), "wait"), EdgeMark::Pinned, day(1))));

    let order = |thread: &ThreadId| {
        map.ranked(Some(&classify), Some("bug"), thread)
            .into_iter()
            .map(|e| e.summary.edge.to.to_string())
            .collect::<Vec<_>>()
    };
    let mut fix_over_bisect = 0;
    for _ in 0..50 {
        let thread = ThreadId::generate();
        let ranked = order(&thread);
        assert_eq!(ranked.len(), targets.len());
        assert_eq!((ranked[0].as_str(), ranked[4].as_str()), ("wait", "drop"), "{ranked:?}");
        assert_eq!(ranked, order(&thread), "the same search on a thread ranks the same");
        let at = |to: &str| ranked.iter().position(|r| r == to).unwrap();
        fix_over_bisect += usize::from(at("fix") < at("bisect"));
    }
    assert!(fix_over_bisect >= 48, "Beta(7, 1) against Beta(1, 13): {fix_over_bisect} of 50");
}

#[test]
fn places_read_as_shown_and_their_ids_and_fork_tip_keys_name_them() {
    assert_eq!("triage@classify".parse::<Place>(), Ok(place("triage@classify")));
    assert_eq!("fix".parse::<Place>(), Ok(place("fix")));
    for refused in ["Fix", "fix@", "fix@a b", "fix@a.b", "@classify", "fix@x@y"] {
        assert!(refused.parse::<Place>().is_err(), "{refused}");
    }
    let classify = place("triage@classify");
    assert_eq!(place_id(&classify).len(), 16);
    assert_ne!(place_id(&classify), place_id(&place("triage")));
    assert_eq!(trail_map_retired_key(&classify), format!("_retired.{}", place_id(&classify)));
    assert_eq!(fork_tip_key(&classify), "fork:triage@classify");
}

#[test]
fn a_retired_place_shows_marked_but_no_search_ranks_the_edges_into_it_and_a_later_retirement_stands() {
    let now = day(10);
    let fix = place("fix");
    let retired = |at| PlaceRetired { place: fix.clone(), by: p("alice"), why: Some("merged into patch".into()), at };
    let key = retired(day(1)).key();
    let value = serde_json::to_vec(&retired(day(1))).unwrap();
    assert_eq!(MapRecord::read(&key, &value), Some(MapRecord::Retired(retired(day(1)))));
    assert_eq!(MapRecord::read(&trail_map_retired_key(&place("patch")), &value), None, "under its own key only");

    let mut map = TrailMap::new(now);
    map.add(MapRecord::Move(took("dev-a", &edge(Some("triage"), None, "fix"), day(1))));
    map.add(MapRecord::Move(took("dev-a", &edge(Some("triage"), None, "patch"), day(1))));
    map.add(MapRecord::Retired(retired(day(2))));
    map.add(MapRecord::Retired(retired(day(1))));
    assert_eq!(map.retirement(&fix).map(|r| r.at), Some(day(2)), "the later retirement stands");
    let shown: Vec<(String, bool)> =
        map.edges_from(Some(&place("triage")), None).iter().map(|e| (e.edge.to.to_string(), e.retired)).collect();
    assert_eq!(shown, [("fix".to_owned(), true), ("patch".to_owned(), false)]);
    let ranked = map.ranked(Some(&place("triage")), None, &ThreadId::generate());
    assert_eq!(ranked.iter().map(|e| e.summary.edge.to.to_string()).collect::<Vec<_>>(), ["patch"]);
    assert_eq!(map.retired().count(), 1);
}

#[test]
fn the_edges_of_a_removed_trail_show_marked_but_no_search_offers_them_until_it_is_saved_again() {
    let mut map = TrailMap::new(day(10));
    let strong = |map: &mut TrailMap, edge: &MapEdge| {
        for _ in 0..5 {
            let taken = took("dev-a", edge, day(1));
            map.add(MapRecord::Credit(credit(&taken, RatingOutcome::Worked, CreditSource::Task, day(2))));
            map.add(MapRecord::Move(taken));
        }
    };
    for to in ["fix", "bisect"] {
        strong(&mut map, &edge(Some("triage@classify"), Some("bug"), to));
        strong(&mut map, &edge(None, None, to));
    }
    strong(&mut map, &edge(Some("bisect"), None, "fix"));
    let thread = ThreadId::generate();
    let ranked = |map: &TrailMap, from: Option<&str>| -> Vec<String> {
        let from = from.map(place);
        map.ranked(from.as_ref(), None, &thread).iter().map(|e| e.summary.edge.to_string()).collect()
    };
    assert_eq!(ranked(&map, Some("triage@classify")).len(), 2, "untold, every trail counts as saved");
    assert!(map.is_saved(&place("bisect")));

    let mut told = map;
    told.saved(["triage", "fix"].map(|name| name.parse().unwrap()));
    assert!(!told.is_saved(&place("bisect")) && told.is_saved(&place("triage@classify")));
    let removed: Vec<(String, bool)> = told.edges().iter().map(|e| (e.edge.to_string(), e.removed)).collect();
    assert_eq!(
        removed,
        [
            ("start -> bisect".to_owned(), true),
            ("start -> fix".to_owned(), false),
            ("bisect -> fix".to_owned(), true),
            ("triage@classify -[bug]-> bisect".to_owned(), true),
            ("triage@classify -[bug]-> fix".to_owned(), false),
        ],
        "an edge leaving or entering a place of the removed trail"
    );
    assert_eq!(ranked(&told, Some("triage@classify")), ["triage@classify -[bug]-> fix"]);
    assert_eq!(ranked(&told, None), ["start -> fix"]);
    assert_eq!(ranked(&told, Some("bisect")), Vec::<String>::new(), "nor the edges leaving it");
    let edges = told.edges();
    let bisect = edges.iter().find(|e| e.edge.to == place("bisect") && e.edge.from.is_some()).unwrap();
    assert!(!bisect.offered() && bisect.autopilot().is_none() && !bisect.proven(), "{bisect:?}");
    let places = [(place("fix"), "Fix a bug"), (place("bisect"), "Find the commit a bug came with")];
    let given = || places.iter().map(|(place, description)| (place, *description));
    let starts = told.starts(given(), &Query::new("a bug"), &thread);
    assert_eq!(starts.iter().map(|e| e.summary.edge.to.to_string()).collect::<Vec<_>>(), ["fix"]);

    told.saved(["triage", "fix", "bisect"].map(|name| name.parse().unwrap()));
    assert_eq!(ranked(&told, Some("triage@classify")).len(), 2, "saved again, its edges count again");
    assert_eq!(told.starts(given(), &Query::new("a bug"), &thread).len(), 2);
}

#[test]
fn starts_for_a_goal_are_the_places_described_so_ranked_by_their_start_edges() {
    let now = day(10);
    let places = [
        (place("triage@classify"), "Sort a bug report by what its fix needs"),
        (place("fix"), "Fix a bug from a failing test"),
        (place("release"), "Cut a release"),
        (place("bisect"), "Find the commit a bug came with, before a fix"),
        (place("old"), "Fix a bug the old way"),
    ];
    let mut map = TrailMap::new(now);
    for (to, outcome) in [("fix", RatingOutcome::Worked), ("triage@classify", RatingOutcome::Failed)] {
        for _ in 0..6 {
            let taken = took("dev-a", &edge(None, None, to), day(1));
            map.add(MapRecord::Credit(credit(&taken, outcome, CreditSource::Task, day(2))));
            map.add(MapRecord::Move(taken));
        }
    }
    map.add(MapRecord::Mark(mark(&edge(None, None, "bisect"), EdgeMark::Banned, day(1))));
    map.add(MapRecord::Retired(PlaceRetired { place: place("old"), by: p("alice"), why: None, at: day(1) }));
    let query = Query::new("fix a bug");
    let order = |thread: &ThreadId| {
        let given = places.iter().map(|(place, description)| (place, *description));
        map.starts(given, &query, thread).into_iter().map(|e| e.summary.edge.to.to_string()).collect::<Vec<_>>()
    };
    let mut fix_first = 0;
    for _ in 0..50 {
        let thread = ThreadId::generate();
        let ranked = order(&thread);
        assert_eq!(ranked.len(), 3, "release does not match, old is retired: {ranked:?}");
        assert_eq!(ranked[2], "bisect", "banned last");
        assert_eq!(ranked, order(&thread), "the same search on a thread ranks the same");
        fix_first += usize::from(ranked[0] == "fix");
    }
    assert!(fix_first >= 48, "Beta(13, 1) against Beta(1, 13): {fix_first} of 50");
    let ranked =
        map.starts(places.iter().map(|(place, description)| (place, *description)), &query, &ThreadId::generate());
    let fix = ranked.iter().find(|e| e.summary.edge.to == place("fix")).unwrap();
    assert_eq!((fix.summary.runs, fix.summary.credited, fix.summary.edge.from.as_ref()), (6, 6, None));
}

#[test]
fn routes_fold_each_runs_moves_in_leg_order_with_their_credits_steering_and_ants() {
    let now = day(100);
    let start = edge(None, None, "triage@classify");
    let fork = edge(Some("triage@classify"), Some("bug"), "fix");
    let mut map = TrailMap::new(now);
    let mut run_of = |conductor: &str, steered_by: Option<&str>, outcome: Option<RatingOutcome>, at: i64| {
        let first = MapMove { leg: 0, kind: MoveKind::Start, ..took(conductor, &start, day(at)) };
        let by = steered_by.map_or(Mover::Script, |ant| Mover::Ant { ant: p(ant) });
        let second =
            MapMove { run: first.run.clone(), leg: 1, kind: MoveKind::Fork, by, ..took(conductor, &fork, day(at)) };
        if let Some(outcome) = outcome {
            map.add(MapRecord::Credit(credit(&first, outcome, CreditSource::Task, day(at))));
        }
        // Read out of order: the legs order the route.
        map.add(MapRecord::Move(second));
        map.add(MapRecord::Move(first));
    };
    run_of("dev-a", Some("navigator"), Some(RatingOutcome::Worked), 50);
    run_of("dev-b", Some("dev-b"), Some(RatingOutcome::Worked), 60);
    run_of("dev-a", None, Some(RatingOutcome::Failed), 70);
    run_of("dev-a", None, None, 80);
    map.add(MapRecord::Move(took("dev-c", &edge(None, None, "fix"), day(90))));

    let routes = map.routes();
    assert_eq!(routes.len(), 2, "{routes:?}");
    let route = &routes[0];
    assert_eq!(route.edges, [start.clone(), fork.clone()]);
    assert_eq!(route.to_string(), "start -> triage@classify -[bug]-> fix");
    assert_eq!((route.runs, route.credited, route.steered), (4, 3, 2));
    assert_eq!(route.credits, Credits { worked: 4.0, partly: 0.0, failed: 2.0 });
    let ants: Vec<&str> = route.ants.iter().map(UserId::as_str).collect();
    assert_eq!(ants, ["dev-a", "dev-b", "navigator"]);
    assert_eq!(route.last_used, day(80));
    assert!(route.enters(&place("fix")) && !route.enters(&place("triage@report")));
    assert_eq!((routes[1].runs, routes[1].steered, routes[1].to_string().as_str()), (1, 0, "start -> fix"));
}

#[test]
fn a_run_for_a_goal_keeps_it_on_each_of_its_moves() {
    let start = LegVia {
        kind: MoveKind::Start,
        by: Mover::Ant { ant: p("dev-a") },
        reason: Some("triage serves new issues".to_owned()),
        outcome: None,
    };
    let goal = run(vec![leg(Some("triage"), None, start, day(0))], human_starter());
    let goal = TrailRun { goal: Some("triage today's issues".to_owned()), ..goal };
    let taken = MapMove::of(&goal, 0).unwrap();
    assert_eq!((taken.edge.to_string(), taken.goal.as_deref()), ("start -> triage".to_owned(), goal.goal.as_deref()));
    assert_eq!((taken.kind, taken.by.clone()), (MoveKind::Start, Mover::Ant { ant: p("dev-a") }));
    assert_eq!(taken.check_key(&taken.key()), Ok(()));
}

/// The summary of `edge` once its runs were credited with `outcomes`, from `source`.
fn summary(edge: &MapEdge, outcomes: &[RatingOutcome], source: CreditSource) -> EdgeSummary {
    let mut map = TrailMap::new(day(10));
    for outcome in outcomes {
        let taken = took("dev-a", edge, day(9));
        map.add(MapRecord::Credit(credit(&taken, *outcome, source, day(9))));
        map.add(MapRecord::Move(taken));
    }
    map.edges().into_iter().find(|summary| summary.edge == *edge).unwrap_or_else(|| EdgeSummary::new(edge.clone()))
}

#[test]
fn autopilot_takes_a_pinned_edge_or_one_of_five_credited_runs_four_fifths_worked() {
    use RatingOutcome::{Failed, Partly, Worked};
    let bug = edge(Some("triage@classify"), Some("bug"), "fix");
    let strong = summary(&bug, &[Worked, Worked, Worked, Worked, Failed], CreditSource::Own);
    assert_eq!(strong.autopilot().as_deref(), Some("5 credited runs, 80% worked"));
    assert!(strong.proven());
    let few = summary(&bug, &[Worked, Worked, Worked, Worked], CreditSource::Task);
    assert_eq!(few.autopilot(), None, "4 credited runs are too few, however they went");
    assert!(few.proven(), "3 credited runs, more than half worked, are a good record");
    let weak = summary(&bug, &[Worked, Worked, Worked, Partly, Partly, Failed], CreditSource::Own);
    assert_eq!(weak.autopilot(), None, "4 of 6 worked, the partly runs half: 67%");
    let mixed = summary(&bug, &[Worked, Failed, Failed], CreditSource::Own);
    assert!(!mixed.proven(), "a third worked");
    assert!(!summary(&bug, &[], CreditSource::Own).proven());
    let pinned = EdgeSummary { pinned: true, ..summary(&bug, &[], CreditSource::Own) };
    assert_eq!(pinned.autopilot().as_deref(), Some("pinned"));
    assert_eq!(EdgeSummary { banned: true, ..strong.clone() }.autopilot(), None, "never a banned edge");
    assert_eq!(EdgeSummary { retired: true, ..pinned }.autopilot(), None, "never into a retired place");
    assert!(!EdgeSummary { banned: true, ..strong }.proven());
}

#[test]
fn a_start_sharing_more_words_with_the_goal_ranks_above_a_better_credited_one_sharing_two() {
    let mut map = TrailMap::new(day(10));
    for _ in 0..8 {
        let taken = took("dev-a", &edge(None, None, "gate"), day(1));
        map.add(MapRecord::Credit(credit(&taken, RatingOutcome::Worked, CreditSource::Task, day(2))));
        map.add(MapRecord::Move(taken));
    }
    let places =
        [(place("gate"), "Check the pull request"), (place("fix-flaky-test"), "Fix a flaky test of a pull request")];
    let query = Query::new("fix a flaky test: review the pull request run");
    for _ in 0..30 {
        let given = places.iter().map(|(place, description)| (place, *description));
        let starts = map.starts(given, &query, &ThreadId::generate());
        let order: Vec<_> = starts.iter().map(|e| e.summary.edge.to.to_string()).collect();
        assert_eq!(order, ["fix-flaky-test", "gate"]);
    }
}

#[test]
fn a_start_whose_long_description_holds_only_common_words_is_no_closer_than_one_with_the_rare_ones() {
    let mut map = TrailMap::new(day(10));
    for _ in 0..8 {
        let taken = took("dev-a", &edge(None, None, "gate"), day(1));
        map.add(MapRecord::Credit(credit(&taken, RatingOutcome::Worked, CreditSource::Task, day(2))));
        map.add(MapRecord::Move(taken));
    }
    let mut places = vec![
        (place("gate"), "Check the diff, fix and test and run and review it"),
        (place("fix-flaky-test"), "Fix a flaky test, find the race"),
    ];
    for filler in ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"] {
        places.push((place(&format!("{filler}-check")), "fix test run review"));
    }
    let query = Query::new("fix a flaky test: race, run review");
    for _ in 0..30 {
        let given = places.iter().map(|(place, description)| (place, *description));
        let starts = map.starts(given, &query, &ThreadId::generate());
        assert_eq!(starts[0].summary.edge.to.to_string(), "fix-flaky-test");
    }
}

#[test]
fn starts_count_each_place_once_with_its_last_description() {
    let map = TrailMap::new(day(10));
    let gate = place("gate");
    let lint = place("lint");
    let places = [(&gate, "fix test"), (&gate, "fix test"), (&lint, "fix test"), (&lint, "review diff")];
    let starts = map.starts(places, &Query::new("fix test"), &ThreadId::generate());
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].summary.edge.to, gate);
}
