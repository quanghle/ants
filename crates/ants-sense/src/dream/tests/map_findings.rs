//! Tests of the findings on the trail map: paving a freehand place and a route taken often with good outcomes,
//! merging places alike, reporting places no run enters and edges fading out of the map, applying them by saving a
//! trail, those on trails a human saved going to the colony's navigator, which proposes them to humans, how they rest
//! and hold, and what humans see of them.

use std::collections::BTreeMap;

use ants_proto::{
    CreditSource, MapCredit, MapEdge, MapMove, MapRecord, MoveKind, Mover, Place, PlaceRetired, PlaceSpec,
    ProposalKind, ProposalState, RatingOutcome, RunId, SavedTrail, Saver, TrailMap, TrailName, TrailPlace,
};

use super::*;
use crate::dream::map_findings::gather;

fn place(text: &str) -> Place {
    text.parse().unwrap()
}

fn edge(from: Option<&str>, outcome: Option<&str>, to: &str) -> MapEdge {
    MapEdge { from: from.map(place), outcome: outcome.map(str::to_owned), to: place(to) }
}

fn user(name: &str) -> UserId {
    name.parse().unwrap()
}

fn ant_saver(name: &str) -> Saver {
    Saver::Ant { user: user(name) }
}

/// A waypoint `at` described as `description`, declaring `outcomes`, freehand or scripted.
fn waypoint(at: &str, description: &str, outcomes: &[&str], freehand: bool) -> TrailPlace {
    let outcomes: BTreeMap<_, _> =
        outcomes.iter().map(|name| ((*name).to_owned(), format!("{name}, it means"))).collect();
    let freehand = freehand.then(|| "Do it by hand.".to_owned());
    TrailPlace {
        at: Some(at.to_owned()),
        spec: PlaceSpec { description: description.into(), outcomes, freehand, ..PlaceSpec::default() },
    }
}

/// The saved trail `name`, with `places`, saved by `by` at `at`.
fn saved(name: &str, places: Vec<TrailPlace>, by: Saver, at: DateTime<Utc>) -> SavedTrail {
    SavedTrail {
        name: name.parse::<TrailName>().unwrap(),
        description: format!("The {name} trail"),
        phases: Vec::new(),
        places,
        script: String::new(),
        saved_by: by,
        saved_from: None,
        saved_at: at,
    }
}

/// A run by `conductor` taking `moves`, each an edge and who chose it, at `at`, credited `outcome` by its task.
fn run(
    map: &mut TrailMap,
    conductor: &str,
    moves: &[(&MapEdge, Mover)],
    outcome: Option<RatingOutcome>,
    at: DateTime<Utc>,
) {
    let run = RunId::generate();
    for (leg, (edge, by)) in moves.iter().enumerate() {
        let kind = match (leg, by) {
            (0, _) => MoveKind::Start,
            (_, Mover::Script) => MoveKind::Goto,
            _ => MoveKind::Fork,
        };
        map.add(MapRecord::Move(MapMove {
            conductor: user(conductor),
            run: run.clone(),
            leg: u32::try_from(leg).unwrap(),
            edge: (*edge).clone(),
            kind,
            by: by.clone(),
            reason: (!by.is_script()).then(|| "It looked like a bug.".to_owned()),
            at,
            untrusted: false,
            goal: None,
        }));
    }
    if let Some(outcome) = outcome {
        map.add(MapRecord::Credit(MapCredit {
            conductor: user(conductor),
            run,
            outcome,
            source: CreditSource::Task,
            by: user(conductor),
            task: None,
            why: None,
            at,
        }));
    }
}

/// The triage trail a human saved, its classify place scripted and its fix place freehand, and a map of `worked` runs
/// by dev-a that went from classify to fix by a navigator's choice and worked, and `failed` that failed.
fn triage_map(now: DateTime<Utc>, worked: usize, failed: usize) -> ColonyMap {
    let trail = saved(
        "triage",
        vec![
            waypoint("classify", "Classify the issue", &["bug", "question"], false),
            waypoint("fix", "Fix the bug the issue reports", &["fixed"], true),
        ],
        Saver::Human { user: user("alice") },
        now - Duration::days(100),
    );
    let (start, fork) = (edge(None, None, "triage@classify"), edge(Some("triage@classify"), Some("bug"), "triage@fix"));
    let mut map = TrailMap::new(now);
    let outcomes =
        std::iter::repeat_n(RatingOutcome::Worked, worked).chain(std::iter::repeat_n(RatingOutcome::Failed, failed));
    for (n, outcome) in outcomes.enumerate() {
        let navigated = (&fork, Mover::Ant { ant: user("dev-a") });
        run(
            &mut map,
            "dev-a",
            &[(&start, Mover::Script), navigated],
            Some(outcome),
            now - Duration::days(i64::try_from(n).unwrap() + 1),
        );
    }
    ColonyMap::read(&map, vec![trail], None)
}

fn kinds(found: &[Gathered]) -> Vec<(FindingKind, &str)> {
    found.iter().map(|gathered| (gathered.kind, gathered.about.as_str())).collect()
}

#[tokio::test]
async fn a_dream_over_a_map_with_a_repeated_freehand_route_proposes_a_scripted_trail() {
    let (sense, kept) = sense().await;
    let items: Arc<dyn Items> = kept.clone();
    let (writer, now) = (on(9), Utc::now());
    let map = triage_map(now, PAVE_CREDITED as usize + 1, 0);

    let begun = begin(&*items, Start { map: &map, ..start(now, &writer) }).await.unwrap().unwrap();
    let paving: Vec<_> = begun.findings.iter().filter(|finding| finding.kind == FindingKind::Pave).collect();
    let about: Vec<_> = paving.iter().map(|finding| finding.about().unwrap()).collect();
    assert_eq!(about, ["triage@fix", "start -> triage@classify -[bug]-> triage@fix"], "{paving:?}");
    let place = &paving[0].text;
    assert!(
        place.starts_with("Freehand place triage@fix was entered by 6 runs, 6 of them credited (12 worked"),
        "{place}"
    );
    assert!(
        place.contains("save a trail of it under a name of the ant's own with save_trail, as alice saved triage"),
        "{place}"
    );
    let route = &paving[1].text;
    assert!(route.contains("a navigator choosing its moves in 6") && route.contains("goto()"), "{route}");
    assert!(paving.iter().all(|finding| !finding.untrusted && finding.items.is_empty()));
    let shown = paving[0].map.as_ref().unwrap();
    assert_eq!(shown.places, [self::place("triage@fix")]);
    assert!(shown.summary.starts_with("script freehand place triage@fix: 6 runs entered it, 6 credited"), "{shown:?}");
    assert!(!shown.humans);
    let route = paving[1].map.as_ref().unwrap();
    assert_eq!(route.places, [self::place("triage@classify"), self::place("triage@fix")]);
    let open = map_proposals(&*items, &user("dev-a"), now).await.unwrap().unwrap();
    let states: Vec<_> = open.proposals.iter().map(|shown| (shown.kind, shown.state, shown.since)).collect();
    assert_eq!(
        states,
        [(ProposalKind::Pave, ProposalState::Open, now), (ProposalKind::Pave, ProposalState::Open, now)]
    );
    assert_eq!((open.ant.as_str(), open.dream), ("dev-a", 1));

    let other = |ant: &str| gather(&map, &user(ant), now);
    assert!(other("dev-b").is_empty(), "no run of dev-b took it");
    let mixed = triage_map(now, PAVE_CREDITED as usize, 2);
    assert!(gather(&mixed, &user("dev-a"), now).is_empty(), "5 worked of 7: under {PAVE_WORKED}");
    let few = triage_map(now, PAVE_CREDITED as usize - 1, 0);
    assert!(gather(&few, &user("dev-a"), now).is_empty(), "under {PAVE_CREDITED} credited runs");

    // Applied by saving a trail, named in the verdict.
    woken(&*items, 1, &on(1).thread).await.unwrap();
    let id = paving[0].id.clone();
    assert_eq!(ground(&*items, &on(1), Some(&id), Making::Trail).await.unwrap(), None);
    let applied = |trails: serde_json::Value| {
        let verdict = json!({"finding": id, "verdict": "applied", "reason": "Scripted it.", "trails": trails});
        json!({"verdicts": [verdict]})
    };
    let refused = answer(&sense, 1, applied(json!([]))).await;
    assert_eq!(error(&refused), "invalid_arguments");
    assert!(
        refused.text.contains("(pave): a finding applied by saving a trail names the trail saved"),
        "{}",
        refused.text
    );
    trail_saved(&*items, &on(1), &"triage-fix".parse().unwrap(), Some(&id)).await.unwrap();
    assert!(!answer(&sense, 1, applied(json!(["triage-fix"]))).await.is_error);
    let rest =
        json!({"verdicts": [{"finding": paving[1].id, "verdict": "deferred", "reason": "Later."}], "done": true});
    assert!(!answer(&sense, 1, rest).await.is_error);

    // The applied one rests on the same ground; the deferred one comes again, and holds as it was on an unread map.
    let next = now + Duration::hours(24);
    let second = begin(&*items, Start { map: &ColonyMap::UNREAD, ..start(next, &writer) }).await.unwrap().unwrap();
    let again: Vec<_> = second.findings.iter().filter(|finding| finding.kind == FindingKind::Pave).collect();
    assert_eq!(again.iter().map(|finding| finding.id.as_str()).collect::<Vec<_>>(), [paving[1].id.as_str()]);
    let third_map = triage_map(next, 0, 0);
    let third =
        begin(&*items, Start { map: &third_map, ..start(next + Duration::hours(24), &writer) }).await.unwrap().unwrap();
    assert!(third.findings.iter().all(|finding| finding.kind != FindingKind::Pave), "{:?}", third.findings);
}

#[test]
fn places_alike_by_their_descriptions_and_outcomes_are_proposed_for_merging() {
    let now = Utc::now();
    let flaky = |name: &str, at: Option<&str>, description: &str, outcomes: &[&str], by: Saver| {
        let mut place = waypoint(at.unwrap_or("start"), description, outcomes, false);
        place.at = at.map(str::to_owned);
        saved(name, vec![place], by, now - Duration::days(3))
    };
    let trails = vec![
        flaky("fix-flaky", None, "Find and fix a flaky test in the suite", &["fixed", "gave_up"], ant_saver("dev-a")),
        flaky(
            "flaky-tests",
            Some("repair"),
            "Find and fix a flaky test in the test suite",
            &["fixed", "gave_up"],
            ant_saver("dev-b"),
        ),
        flaky(
            "deflake",
            Some("hunt"),
            "Find and fix a flaky test in the suite",
            &["merged", "closed", "left"],
            ant_saver("dev-b"),
        ),
        flaky("release", Some("draft"), "Draft the release notes", &["fixed", "gave_up"], ant_saver("dev-b")),
    ];
    let map = ColonyMap::read(&TrailMap::new(now), trails, None);

    let found = gather(&map, &user("dev-a"), now);
    assert_eq!(
        kinds(&found),
        [(FindingKind::MergePlaces, "fix-flaky,flaky-tests@repair")],
        "outcomes apart, or the descriptions"
    );
    let text = &found[0].text;
    let shown = "Places fix-flaky (\"Find and fix a flaky test in the suite\", outcomes fixed, gave_up, entered by 0 \
                 runs, saved by ant dev-a) and flaky-tests@repair";
    assert!(text.starts_with(shown), "{text}");
    assert!(text.contains("saving fix-flaky anew with save_trail and replace"), "{text}");
    assert_eq!(found[0].count, None);
    let theirs = gather(&map, &user("dev-b"), now);
    assert_eq!(kinds(&theirs), [(FindingKind::MergePlaces, "fix-flaky,flaky-tests@repair")], "each saver once");
    assert!(theirs[0].text.contains("saving flaky-tests anew"), "{}", theirs[0].text);
    assert!(gather(&map, &user("dev-c"), now).is_empty(), "no place of dev-c's");
}

#[test]
fn places_no_run_enters_and_edges_fading_out_of_the_map_are_reported_to_the_trail_s_saver() {
    let now = Utc::now();
    let places = || {
        vec![
            waypoint("draft", "Draft the notes", &[], false),
            waypoint("publish", "Publish the notes", &[], false),
            waypoint("announce", "Announce the release", &[], false),
        ]
    };
    let release = saved("release", places(), ant_saver("dev-a"), now - Duration::days(UNUSED_DAYS + 10));
    let fresh = saved(
        "fresh",
        vec![waypoint("only", "Something new", &[], false)],
        ant_saver("dev-a"),
        now - Duration::days(2),
    );
    let (start, on) = (edge(None, None, "release@draft"), edge(Some("release@draft"), None, "release@publish"));
    let mut map = TrailMap::new(now);
    run(&mut map, "dev-b", &[(&start, Mover::Script)], None, now - Duration::days(5));
    run(
        &mut map,
        "dev-b",
        &[(&start, Mover::Script), (&on, Mover::Script)],
        None,
        now - Duration::days(FADING_DAYS + 10),
    );
    let read = ColonyMap::read(&map, vec![release.clone(), fresh.clone()], None);

    let found = gather(&read, &user("dev-a"), now);
    assert_eq!(kinds(&found), [(FindingKind::UnusedPlaces, "release")], "fresh is too new to tell");
    let text = &found[0].text;
    let told = format!(
        "Trail release, saved by the ant {} days ago: no run entered release@announce within {} days; these edges at \
         its places were last taken long ago and fade out of the map at 90 days: release@draft -> release@publish ({} \
         days).",
        UNUSED_DAYS + 10,
        UNUSED_DAYS + 10,
        FADING_DAYS + 10
    );
    assert!(text.starts_with(&told), "{text}");
    assert!(text.contains("ants trail place retire PLACE") && text.contains("remove_trail"), "{text}");
    assert_eq!(found[0].count, Some(2));
    assert!(gather(&read, &user("dev-b"), now).is_empty(), "only the saver hears of its trail");

    // A place a human retired is pruned already; an edge a human pinned is kept on purpose.
    map.add(MapRecord::Retired(PlaceRetired {
        place: place("release@announce"),
        by: user("alice"),
        why: None,
        at: now,
    }));
    map.add(MapRecord::Mark(ants_proto::MapMark {
        edge: on.clone(),
        mark: ants_proto::EdgeMark::Pinned,
        by: user("alice"),
        why: None,
        at: now,
    }));
    assert!(gather(&ColonyMap::read(&map, vec![release, fresh], None), &user("dev-a"), now).is_empty());
}

#[tokio::test]
async fn a_map_unread_gathers_nothing_and_a_dream_takes_findings_on_the_map_up_to_their_cap() {
    let (_sense, kept) = sense().await;
    let items: Arc<dyn Items> = kept.clone();
    let now = Utc::now();
    assert!(gather(&ColonyMap::UNREAD, &user("dev-a"), now).is_empty());
    let trails: Vec<_> = (0..MAX_MAP_FINDINGS + 2)
        .map(|n| {
            saved(
                &format!("old-{n}"),
                vec![waypoint("only", &format!("Unused {n}"), &[], false)],
                ant_saver("dev-a"),
                now - Duration::days(UNUSED_DAYS),
            )
        })
        .collect();
    let map = ColonyMap::read(&TrailMap::new(now), trails, None);
    let found = gather(&map, &user("dev-a"), now);
    assert_eq!(found.len(), MAX_MAP_FINDINGS + 2);
    assert!(
        found.iter().all(|gathered| gathered.text.contains("no run entered any of its places within")),
        "{}",
        found[0].text
    );
    let writer = on(9);
    let begun = begin(&*items, Start { map: &map, ..start(now, &writer) }).await.unwrap().unwrap();
    let on_map = begun.findings.iter().filter(|finding| finding.kind == FindingKind::UnusedPlaces).count();
    assert_eq!(on_map, MAX_MAP_FINDINGS);
}

/// Two trails alice saved long ago and no run took, `triage`, whose fix place is described as `fix`, and `bugfix`.
fn human_trails(now: DateTime<Utc>, fix: &str) -> Vec<SavedTrail> {
    let alice = || Saver::Human { user: user("alice") };
    let mut start = waypoint("start", "Fix the bug the issue reports", &["fixed"], false);
    start.at = None;
    vec![
        saved("triage", vec![waypoint("fix", fix, &["fixed"], false)], alice(), now - Duration::days(100)),
        saved("bugfix", vec![start], alice(), now - Duration::days(100)),
    ]
}

#[tokio::test]
async fn findings_on_trails_a_human_saved_go_to_the_colony_s_navigator_which_proposes_them_to_humans() {
    let (sense, kept) = sense().await;
    let items: Arc<dyn Items> = kept.clone();
    let (writer, now) = (on(9), Utc::now());
    let alike = "Fix the bug the issue reports";
    let navigated = |trails, navigator: Option<&str>| ColonyMap::read(&TrailMap::new(now), trails, navigator.map(user));

    let map = navigated(human_trails(now, alike), Some("dev-a"));
    let found = gather(&map, &user("dev-a"), now);
    assert_eq!(
        kinds(&found),
        [
            (FindingKind::MergePlaces, "bugfix,triage@fix"),
            (FindingKind::UnusedPlaces, "bugfix"),
            (FindingKind::UnusedPlaces, "triage")
        ]
    );
    for gathered in &found {
        assert!(gathered.text.contains("No ant replaces a trail a human saved"), "{}", gathered.text);
        assert!(!gathered.text.contains("save_trail and replace"), "{}", gathered.text);
        assert!(gathered.map.as_ref().is_some_and(|map| map.humans), "{:?}", gathered.map);
    }
    assert!(found[0].text.contains(", and alice saved triage."), "{}", found[0].text);
    assert!(
        found[2].text.starts_with("Trail triage, saved by alice 100 days ago: no run entered"),
        "{}",
        found[2].text
    );
    let merge = found[0].map.as_ref().unwrap();
    assert_eq!(merge.places, [place("bugfix"), place("triage@fix")]);
    assert_eq!(merge.summary, "merge places bugfix and triage@fix, alike by description and outcomes");
    assert!(gather(&navigated(human_trails(now, alike), None), &user("dev-a"), now).is_empty(), "no navigator");
    assert!(gather(&map, &user("dev-b"), now).is_empty(), "dev-b is not the navigator");

    // The navigator proposes one to humans, naming no trail, and rejects and defers the others.
    let begun = begin(&*items, Start { map: &map, ..start(now, &writer) }).await.unwrap().unwrap();
    let ids: Vec<_> = begun.findings.iter().map(|finding| finding.id.as_str()).collect();
    assert_eq!(ids, ["1.1", "1.2", "1.3"]);
    let open = map_proposals(&*items, &user("dev-a"), now).await.unwrap().unwrap();
    let states: Vec<_> = open.proposals.iter().map(|shown| (shown.finding.as_str(), shown.state)).collect();
    assert_eq!(states, [("1.1", ProposalState::Open), ("1.2", ProposalState::Open), ("1.3", ProposalState::Open)]);
    assert!(open.proposals.iter().all(|shown| shown.humans));
    woken(&*items, 1, &on(1).thread).await.unwrap();
    let how = "Make triage@fix go on to bugfix by goto(), or drop it.";
    let verdicts = json!({"verdicts": [
        {"finding": "1.1", "verdict": "applied", "reason": how},
        {"finding": "1.2", "verdict": "rejected", "reason": "Bugfix stays."},
        {"finding": "1.3", "verdict": "deferred", "reason": "Ask alice first."},
    ], "done": true});
    let answered = answer(&sense, 1, verdicts).await;
    assert!(!answered.is_error, "{answered:?}");
    let shown = map_proposals(&*items, &user("dev-a"), now).await.unwrap().unwrap();
    let states: Vec<_> = shown
        .proposals
        .iter()
        .map(|shown| (shown.finding.as_str(), shown.state, shown.reason.as_deref().unwrap_or_default()))
        .collect();
    assert_eq!(states, [("1.1", ProposalState::Proposed, how), ("1.3", ProposalState::Deferred, "Ask alice first.")]);
    assert_eq!(shown.proposals[0].kind, ProposalKind::MergePlaces);
    assert!(shown.check().is_ok());

    // The proposal holds while it rests: on a map unread, and on one still gathering it, the deferred one offered again.
    let next = |days: i64| now + Duration::hours(24 * days);
    for (days, read) in [(1, false), (2, true)] {
        let map = if read { navigated(human_trails(now, alike), Some("dev-a")) } else { ColonyMap::UNREAD };
        let begun = begin(&*items, Start { map: &map, ..start(next(days), &writer) }).await.unwrap().unwrap();
        let ids: Vec<_> = begun.findings.iter().map(|finding| finding.id.as_str()).collect();
        assert_eq!(ids, ["1.3"], "day {days}");
        let shown = map_proposals(&*items, &user("dev-a"), next(days)).await.unwrap().unwrap();
        let states: Vec<_> = shown.proposals.iter().map(|shown| (shown.finding.as_str(), shown.state)).collect();
        assert_eq!(states, [("1.3", ProposalState::Open), ("1.1", ProposalState::Proposed)], "day {days}");
    }

    // A human rewrote triage@fix: the places no longer alike, the proposal goes.
    let changed = navigated(human_trails(now, "Write the release notes for the version"), Some("dev-a"));
    begin(&*items, Start { map: &changed, ..start(next(3), &writer) }).await.unwrap().unwrap();
    let shown = map_proposals(&*items, &user("dev-a"), next(3)).await.unwrap().unwrap();
    let states: Vec<_> = shown.proposals.iter().map(|shown| (shown.finding.as_str(), shown.state)).collect();
    assert_eq!(states, [("1.3", ProposalState::Open)]);
}
