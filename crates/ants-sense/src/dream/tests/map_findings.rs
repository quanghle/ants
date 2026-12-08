//! Tests of the findings on the trail map: paving a freehand place and a route taken often with good outcomes,
//! merging places alike, reporting places no run enters and edges fading out of the map, applying them by saving a
//! trail, and how they rest and hold.

use std::collections::BTreeMap;

use ants_proto::{
    CreditSource, MapCredit, MapEdge, MapMove, MapRecord, MoveKind, Mover, Place, PlaceRetired, PlaceSpec,
    RatingOutcome, RunId, SavedTrail, Saver, TrailMap, TrailName, TrailPlace,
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
    ColonyMap::read(&map, vec![trail])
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
    let map = ColonyMap::read(&TrailMap::new(now), trails);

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
    let read = ColonyMap::read(&map, vec![release.clone(), fresh.clone()]);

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
    assert!(gather(&ColonyMap::read(&map, vec![release, fresh]), &user("dev-a"), now).is_empty());
}

#[test]
fn a_map_unread_gathers_nothing_and_findings_stop_at_their_cap() {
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
    let found = gather(&ColonyMap::read(&TrailMap::new(now), trails), &user("dev-a"), now);
    assert_eq!(found.len(), MAX_MAP_FINDINGS);
    assert!(
        found.iter().all(|gathered| gathered.text.contains("no run entered any of its places within")),
        "{}",
        found[0].text
    );
}
