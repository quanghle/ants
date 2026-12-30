//! The trail map for humans: `ants trail credit` credits a run of the colony's saved trails, crediting it again
//! replacing the credit, two at once each telling the credit replaced, and a run that took none is refused; `ants trail
//! map` lists the edges, leaving a place or anywhere, with their records, reasons, the places entered and the tips left
//! at the fork, those of a removed trail marked; `ants trail map pin|ban|unpin` marks an edge named by id or by its
//! places, and `ants trail place retire|restore` takes a place off the map's searches and puts it back; the proposals
//! of the ants' dreams show beside the edges, naming the places of removed trails they touch.

use ants_client::trails::map::Leaving;
use ants_proto::{
    CreditSource, MapCredit, MapEdge, MapMove, MapProposal, MapProposals, MapRecord, MoveKind, Mover, Place, PlaceSpec,
    ProposalKind, ProposalState, RatingOutcome, Role, RunId, RunState, SavedTrail, TRAIL_MAP_BUCKET, TRAIL_TIPS_BUCKET,
    TrailPlace, TrailTip, fork_tip_key, script_sha256, trail_map_human_credit_key,
};
use async_nats::jetstream;
use chrono::{TimeDelta, Utc};
use clap::Parser as _;

use super::super::map::{self, EdgeName, MapArgs, MapCommand, PlaceCommand};
use super::super::saved;
use super::{human, p, record, script, write};
use crate::buckets::latest_in;
use crate::cli::{Cli, Command};
use crate::cmd::trail::TrailCommand;
use crate::connection::Nats;
use crate::test_support::Server;

fn place(text: &str) -> Place {
    text.parse().unwrap()
}

fn waypoint(at: &str, outcomes: &[&str]) -> TrailPlace {
    let outcomes = outcomes.iter().map(|o| ((*o).to_owned(), format!("it is a {o}"))).collect();
    let spec = PlaceSpec { description: format!("{at} the report"), outcomes, ..PlaceSpec::default() };
    TrailPlace { at: Some(at.to_owned()), spec }
}

/// Save `name` for the colony as `alice`, with the places `places`.
async fn save(js: &jetstream::Context, name: &str, places: Vec<TrailPlace>) -> SavedTrail {
    let dir = ants_test_support::scratch_dir("trail-map");
    let trail = saved::read(&write(&dir, &format!("{name}.py"), &script(name)), None, &p("alice"), Utc::now()).unwrap();
    let trail = SavedTrail { places, ..trail };
    saved::put(js, &trail).await.unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    trail
}

/// Put `record` under its key of the map as its writer does, with the JetStream context `js`.
async fn put(js: &jetstream::Context, key: &str, record: &impl serde::Serialize) {
    let payload = serde_json::to_vec(record).unwrap();
    js.publish(format!("$KV.{TRAIL_MAP_BUCKET}.{key}"), payload.into()).await.unwrap().await.unwrap();
}

fn edge(from: Option<&str>, outcome: Option<&str>, to: &str) -> MapEdge {
    MapEdge { from: from.map(place), outcome: outcome.map(str::to_owned), to: place(to) }
}

fn named(edge: &str, to: Option<&str>, outcome: Option<&str>) -> EdgeName {
    EdgeName { edge: edge.to_owned(), to: to.map(place), outcome: outcome.map(str::to_owned) }
}

#[test]
fn the_map_takes_a_place_and_an_outcome_or_marks_an_edge_by_id_or_by_its_places() {
    let parsed = |args: &[&str]| Cli::try_parse_from(["ants", "trail"].iter().chain(args)).map(|cli| cli.command);
    let Ok(Some(Command::Trail(TrailCommand::Map { mark: None, args, json: true }))) =
        parsed(&["map", "triage@classify", "--outcome", "bug", "--json"])
    else {
        panic!("not a map listing")
    };
    assert_eq!(args, MapArgs { place: Some("triage@classify".parse().unwrap()), outcome: Some("bug".to_owned()) });
    let Ok(Some(Command::Trail(TrailCommand::Map { args, .. }))) = parsed(&["map", "start"]) else { panic!() };
    assert_eq!(args.place, Some(Leaving::Start));
    let Ok(Some(Command::Trail(TrailCommand::Map { mark: Some(mark), .. }))) =
        parsed(&["map", "pin", "start", "triage@classify", "--why", "triage first"])
    else {
        panic!("not a pin")
    };
    let why = Some("triage first".to_owned());
    assert_eq!(mark, MapCommand::Pin { edge: named("start", Some("triage@classify"), None), why });
    let Ok(Some(Command::Trail(TrailCommand::Map { mark: Some(mark), .. }))) = parsed(&["map", "unpin", "0123abcd"])
    else {
        panic!("not an unpin")
    };
    assert_eq!(mark, MapCommand::Unpin { edge: named("0123abcd", None, None) });
    let Ok(Some(Command::Trail(TrailCommand::Place(retire)))) = parsed(&["place", "retire", "fix", "--why", "merged"])
    else {
        panic!("not a retirement")
    };
    assert_eq!(retire, PlaceCommand::Retire { place: place("fix"), why: Some("merged".to_owned()) });
    for refused in [
        &["map", "pin", "0123abcd", "--outcome", "bug"][..],
        &["map", "Triage"],
        &["map", "fix", "--outcome", "two words"],
        &["map", "fix", "pin"],
        &["place", "retire", "fix@"],
    ] {
        assert!(parsed(refused).is_err(), "{refused:?}");
    }
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one scenario against one server, each step building on the ones before")]
async fn humans_list_the_map_mark_its_edges_and_retire_its_places() {
    let Some(server) = Server::start() else { return };
    let alice = p("alice");
    let js = human(&server, &alice).await;
    let triage = save(&js, "triage", vec![waypoint("classify", &["bug", "question"]), waypoint("report", &[])]).await;
    save(&js, "fix", Vec::new()).await;
    let creds = server.creds_as(&p("dev-a"), Role::Ant);
    let dev_a = Nats::new(&server.url, Some(&creds), None, None).unwrap().connect("test").await.unwrap().1;
    let now = Utc::now();
    let bug_fix = edge(Some("triage@classify"), Some("bug"), "fix");
    for (n, (taken, reason)) in
        [(edge(None, None, "triage@classify"), None), (bug_fix.clone(), Some("a crash"))].into_iter().enumerate()
    {
        let taken = MapMove {
            conductor: p("dev-a"),
            run: RunId::generate(),
            leg: u32::try_from(n).unwrap(),
            edge: taken,
            kind: if n == 0 { MoveKind::Start } else { MoveKind::Fork },
            by: if n == 0 { Mover::Script } else { Mover::Ant { ant: p("dev-a") } },
            reason: reason.map(str::to_owned),
            at: now - TimeDelta::hours(2),
            untrusted: false,
            goal: None,
        };
        put(&dev_a, &taken.key(), &taken).await;
        let credit = MapCredit {
            conductor: p("dev-a"),
            run: taken.run.clone(),
            outcome: RatingOutcome::Worked,
            source: CreditSource::Own,
            by: p("dev-a"),
            task: None,
            why: None,
            at: now - TimeDelta::hours(1),
        };
        put(&dev_a, &credit.key(), &credit).await;
    }
    let classify = place("triage@classify");
    let tip = TrailTip {
        trail: "triage".parse().unwrap(),
        id: "aaaaaaaa".parse().unwrap(),
        writer: p("dev-b"),
        text: "Flaky tests go to bisect first".to_owned(),
        tip_key: Some(fork_tip_key(&classify)),
        run: RunId::generate(),
        script: script_sha256(&triage.script),
        written_at: now - TimeDelta::days(1),
        retired: None,
    };
    let payload = serde_json::to_vec(&tip).unwrap();
    js.publish(format!("$KV.{TRAIL_TIPS_BUCKET}.{}", tip.key()), payload.into()).await.unwrap().await.unwrap();

    let all = map::show(&js, &MapArgs::default(), now).await.unwrap();
    assert_eq!(all.summary(), "2 edges");
    let text = map::render(&all, now);
    let rows: Vec<&str> = text.lines().collect();
    assert!(rows[1].starts_with("EDGE") && rows[2].starts_with("start -> triage@classify  "), "{text}");
    assert!(
        rows[3].starts_with("triage@classify -[bug]-> fix  ") && rows[3].contains("1/0/0  100%    2h ago"),
        "{text}"
    );
    assert!(!text.contains("latest reasons"), "a place's alone: {text}");

    let at_classify = MapArgs { place: Some(Leaving::Place(classify.clone())), outcome: Some("bug".to_owned()) };
    let shown = map::show(&js, &at_classify, now).await.unwrap();
    let text = map::render(&shown, now);
    assert!(text.starts_with("1 edge leaving triage@classify after outcome bug\n"), "{text}");
    assert!(
        text.contains("\nlatest reasons:\n  triage@classify -[bug]-> fix: fork by dev-a 2h ago: a crash\n"),
        "{text}"
    );
    assert!(text.contains("\nplaces entered:\n  fix: Ship fix\n"), "{text}");
    assert!(text.contains("ants trail tips triage --key fork:triage@classify` lists:\n  aaaaaaaa  dev-b  +0 ~0 !0"));
    for (refused, why) in [
        (MapArgs { place: Some("triage@sort".parse().unwrap()), outcome: None }, "triage@sort is no place of trail"),
        (MapArgs { outcome: Some("feature".to_owned()), ..at_classify.clone() }, "declares no outcome \"feature\""),
    ] {
        let error = map::show(&js, &refused, now).await.unwrap_err().to_string();
        assert!(error.contains(why), "{error}");
    }

    let report = named("triage@classify", Some("triage@report"), Some("bug"));
    let pinned =
        map::mark(&js, &report, Some(ants_proto::EdgeMark::Pinned), Some(" first "), &alice, now).await.unwrap();
    let report_edge = edge(Some("triage@classify"), Some("bug"), "triage@report");
    assert_eq!(pinned.mark.as_ref().map(|m| (&m.edge, m.why.as_deref())), Some((&report_edge, Some("first"))));
    assert_eq!(
        map::marked(&pinned, now),
        format!("pinned edge {report_edge} ({}): searches and navigators rank it first", report_edge.id())
    );
    let by_id = named(&bug_fix.id(), None, None);
    map::mark(&js, &by_id, Some(ants_proto::EdgeMark::Banned), None, &alice, now).await.unwrap();
    let later = now + TimeDelta::minutes(5);
    let again = map::mark(&js, &by_id, Some(ants_proto::EdgeMark::Pinned), None, &alice, later).await.unwrap();
    assert!(
        map::marked(&again, later).ends_with(", replacing a ban by alice 5m ago"),
        "{}",
        map::marked(&again, later)
    );
    let shown = map::show(&js, &at_classify, later).await.unwrap();
    assert_eq!(shown.summary(), "2 edges leaving triage@classify after outcome bug, 2 pinned");
    let lifted = map::mark(&js, &by_id, None, None, &alice, later).await.unwrap();
    assert!(
        map::marked(&lifted, later)
            .starts_with(&format!("lifted the pin of edge {bug_fix} ({}), put by alice 0s ago", bug_fix.id())),
        "{}",
        map::marked(&lifted, later)
    );
    for (name, why) in [
        (by_id.clone(), "is neither pinned nor banned"),
        (named("0123456789abcdef", None, None), "no edge of the trail map has id 0123456789abcdef"),
        (named("triage", None, None), "is no edge's id"),
        (named("start", Some("deploy"), None), "deploy is no place of a trail the colony saved"),
        (named("triage@classify", Some("fix"), Some("feature")), "declares no outcome \"feature\""),
    ] {
        let error = map::mark(&js, &name, None, None, &alice, later).await.unwrap_err().to_string();
        assert!(error.contains(why), "{error}");
    }

    let fix = place("fix");
    assert_eq!(map::retire(&js, &fix, Some("merged into triage"), &alice, now).await.unwrap(), None);
    let earlier = map::retire(&js, &fix, None, &alice, later).await.unwrap();
    assert!(map::retired(&fix, earlier.as_ref(), later).ends_with(", retired already by alice 5m ago"));
    let shown = map::show(&js, &MapArgs::default(), later).await.unwrap();
    assert!(shown.summary().ends_with("; 1 place retired"), "{}", shown.summary());
    let text = map::render(&shown, later);
    assert!(text.contains("retired place") && text.ends_with("\n  fix, by alice 0s ago\n"), "{text}");
    let restored = map::restore(&js, &fix).await.unwrap();
    assert!(map::restored(&restored, later).starts_with("restored place fix, retired by alice"));
    assert!(map::restore(&js, &fix).await.unwrap_err().to_string().contains("place fix is not retired"));
    let error = map::retire(&js, &place("deploy"), None, &alice, now).await.unwrap_err().to_string();
    assert!(error.contains("deploy is no place of a trail the colony saved"), "{error}");
    let error = map::retire(&js, &place("triage@sort"), None, &alice, now).await.unwrap_err().to_string();
    assert!(error.contains("triage@sort is no place of trail triage"), "{error}");
}

#[tokio::test]
async fn humans_see_the_proposals_of_the_ants_dreams_touching_the_places_shown() {
    let Some(server) = Server::start() else { return };
    let js = human(&server, &p("alice")).await;
    save(&js, "triage", vec![waypoint("classify", &["bug"]), waypoint("report", &[])]).await;
    save(&js, "fix", Vec::new()).await;
    let now = Utc::now();
    let ant = async |name: &str| {
        let creds = server.creds_as(&p(name), Role::Ant);
        Nats::new(&server.url, Some(&creds), None, None).unwrap().connect("test").await.unwrap().1
    };
    let (dev_a, nav) = (ant("dev-a").await, ant("nav").await);
    let start = MapMove {
        conductor: p("dev-a"),
        run: RunId::generate(),
        leg: 0,
        edge: edge(None, None, "triage@classify"),
        kind: MoveKind::Start,
        by: Mover::Script,
        reason: None,
        at: now - TimeDelta::hours(2),
        untrusted: false,
        goal: None,
    };
    put(&dev_a, &start.key(), &start).await;
    let proposal = |finding: &str, kind, places: &[&str], state, reason: Option<&str>| MapProposal {
        finding: finding.to_owned(),
        kind,
        places: places.iter().map(|at| place(at)).collect(),
        summary: format!("summary of {finding}"),
        state,
        reason: reason.map(str::to_owned),
        since: now - TimeDelta::hours(3),
        humans: state == ProposalState::Proposed,
    };
    let paving = MapProposals {
        ant: p("dev-a"),
        dream: 4,
        at: now,
        proposals: vec![proposal("4.1", ProposalKind::Pave, &["triage@classify"], ProposalState::Open, None)],
    };
    put(&dev_a, &paving.key(), &paving).await;
    let how = Some("Make triage@report go on to fix by goto().");
    let merging = MapProposals {
        ant: p("nav"),
        dream: 2,
        at: now,
        proposals: vec![proposal(
            "2.1",
            ProposalKind::MergePlaces,
            &["triage@report", "fix"],
            ProposalState::Proposed,
            how,
        )],
    };
    put(&nav, &merging.key(), &merging).await;

    let all = map::show(&js, &MapArgs::default(), now).await.unwrap();
    assert_eq!(all.summary(), "1 edge; 2 proposals");
    let text = map::render(&all, now);
    let listed = "\n\npaving and pruning proposals of the ants' dreams:\n  merge_places: summary of 2.1\n    proposed to \
                  humans by the navigator nav 3h ago, finding 2.1: Make triage@report go on to fix by goto().\n  pave: \
                  summary of 4.1\n    open with dev-a 3h ago, finding 4.1\nonly the ant answers its finding";
    assert!(text.contains(listed), "{text}");
    assert!(text.ends_with("or `ants trail map pin EDGE`\n"), "{text}");
    for (from, shown) in [("start", vec!["4.1"]), ("triage@report", vec!["2.1"]), ("fix", vec!["2.1"])] {
        let args = MapArgs { place: Some(from.parse().unwrap()), outcome: None };
        let shown_from = map::show(&js, &args, now).await.unwrap();
        let ids: Vec<_> = shown_from.proposals.iter().map(|p| p.proposal.finding.as_str()).collect();
        assert_eq!(ids, shown, "leaving {from}");
    }
    let none = MapArgs { place: None, outcome: Some("bug".to_owned()) };
    let shown = map::show(&js, &none, now).await.unwrap();
    assert_eq!(shown.summary(), "no edges on the trail map after outcome bug");

    // A proposal touching a place of a removed trail still shows, naming that place.
    let dir = ants_test_support::scratch_dir("trail-map-proposals-removed");
    saved::remove(&js, &dir, &"fix".parse().unwrap()).await.unwrap();
    let text = map::render(&map::show(&js, &MapArgs::default(), now).await.unwrap(), now);
    let merge =
        "finding 2.1: Make triage@report go on to fix by goto().\n    of removed trails: fix\n  pave: summary of 4.1\n";
    assert!(text.contains(merge), "{text}");
    let selected = map::show(&js, &MapArgs { place: Some("fix".parse().unwrap()), outcome: None }, now).await.unwrap();
    let text = map::render(&selected, now);
    assert!(text.contains("summary of 2.1"), "{text}");
    assert!(text.contains("of removed trails: fix"), "{text}");
    assert!(!text.contains("place fix:"), "{text}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_human_credits_a_run_on_the_map_and_crediting_it_again_replaces_the_credit() {
    let Some(server) = Server::start() else { return };
    let alice = p("alice");
    let js = human(&server, &alice).await;
    let now = Utc::now();
    let run = record(&p("dev-a"), Some("deploy"), RunState::Done { result: serde_json::json!(1) }, now);

    let first =
        map::credit(&js, None, &run, RatingOutcome::Partly, Some("  slow\nbut shipped "), &alice, now).await.unwrap();
    let expected = MapCredit {
        conductor: p("dev-a"),
        run: run.run.clone(),
        outcome: RatingOutcome::Partly,
        source: CreditSource::Human,
        by: alice.clone(),
        task: None,
        why: Some("slow but shipped".to_owned()),
        at: now,
    };
    assert_eq!((&first.credit, &first.replaced), (&expected, &None));
    let line = map::credited(&first, now);
    assert!(line.starts_with(&format!("credited run {} of dev-a partly on the trail map: a human's credit", run.run)));

    let later = now + TimeDelta::minutes(5);
    let again = map::credit(&js, None, &run, RatingOutcome::Worked, None, &p("bob"), later).await.unwrap();
    assert_eq!(again.replaced.as_ref(), Some(&expected));
    assert!(
        map::credited(&again, later).ends_with(", replacing partly by alice 5m ago"),
        "{}",
        map::credited(&again, later)
    );
    let key = trail_map_human_credit_key(&p("dev-a"), &run.run);
    let stored = latest_in(&js, TRAIL_MAP_BUCKET, &format!("$KV.{TRAIL_MAP_BUCKET}.{key}")).await.unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(MapRecord::read(&key, &stored[0].1), Some(MapRecord::Credit(again.credit)));

    let inline = record(&p("dev-a"), None, RunState::Done { result: serde_json::json!(1) }, now);
    let refused = map::credit(&js, None, &inline, RatingOutcome::Worked, None, &alice, now).await.unwrap_err();
    assert!(refused.to_string().contains("took no trail the colony saved"), "{refused}");
    let long = "x".repeat(501);
    let refused = map::credit(&js, None, &run, RatingOutcome::Worked, Some(&long), &alice, now).await.unwrap_err();
    assert!(refused.to_string().contains("--why has 501 characters"), "{refused}");
}

#[tokio::test]
async fn two_humans_crediting_a_run_at_once_each_tell_the_credit_their_own_replaced() {
    let Some(server) = Server::start() else { return };
    let (alice, bob) = (p("alice"), p("bob"));
    let js = human(&server, &alice).await;
    let now = Utc::now();
    for round in 0..5 {
        let run = record(&p("dev-a"), Some("deploy"), RunState::Done { result: serde_json::json!(1) }, now);
        let (a, b) = tokio::join!(
            map::credit(&js, None, &run, RatingOutcome::Worked, None, &alice, now),
            map::credit(&js, None, &run, RatingOutcome::Failed, None, &bob, now),
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        let key = trail_map_human_credit_key(&p("dev-a"), &run.run);
        let found = latest_in(&js, TRAIL_MAP_BUCKET, &format!("$KV.{TRAIL_MAP_BUCKET}.{key}")).await.unwrap();
        let Some(MapRecord::Credit(stored)) = MapRecord::read(&key, &found[0].1) else { panic!("no credit") };
        let (first, last) = if stored == a.credit { (b, a) } else { (a, b) };
        assert_eq!(last.credit, stored, "round {round}");
        assert_eq!(last.replaced, Some(first.credit), "round {round}: the credit stored last replaced the other");
        assert_eq!(first.replaced, None, "round {round}");
    }
}

#[tokio::test]
async fn the_edges_of_a_removed_trail_list_marked_and_its_removal_tells_them() {
    let Some(server) = Server::start() else { return };
    let js = human(&server, &p("alice")).await;
    save(&js, "triage", Vec::new()).await;
    save(&js, "fix", Vec::new()).await;
    let creds = server.creds_as(&p("dev-a"), Role::Ant);
    let dev_a = Nats::new(&server.url, Some(&creds), None, None).unwrap().connect("test").await.unwrap().1;
    let now = Utc::now();
    for (leg, taken) in [edge(None, None, "triage"), edge(Some("triage"), None, "fix")].into_iter().enumerate() {
        let taken = MapMove {
            conductor: p("dev-a"),
            run: RunId::generate(),
            leg: u32::try_from(leg).unwrap(),
            edge: taken,
            kind: MoveKind::Goto,
            by: Mover::Script,
            reason: None,
            at: now - TimeDelta::hours(1),
            untrusted: false,
            goal: None,
        };
        put(&dev_a, &taken.key(), &taken).await;
    }
    assert_eq!(map::show(&js, &MapArgs::default(), now).await.unwrap().summary(), "2 edges");

    let dir = ants_test_support::scratch_dir("trail-map-removed");
    saved::remove(&js, &dir, &"fix".parse().unwrap()).await.unwrap();
    let edges = map::trail_edges(&js, &"fix".parse().unwrap(), now).await;
    assert_eq!(edges, 1);
    assert_eq!(
        map::removed_edges(edges),
        "; searches and navigators no longer offer its 1 edge on the trail map, which fade within 90 days and count \
         again once a trail of that name is saved"
    );
    assert_eq!(map::removed_edges(0), "", "nothing told of a trail without edges");
    let shown = map::show(&js, &MapArgs::default(), now).await.unwrap();
    assert_eq!(shown.summary(), "2 edges, 1 of removed trails");
    let text = map::render(&shown, now);
    let row = text.lines().find(|row| row.starts_with("triage -> fix")).unwrap();
    assert!(row.ends_with("removed trail"), "{text}");
    let at_triage = MapArgs { place: Some(Leaving::Place(place("triage"))), outcome: None };
    let text = map::render(&map::show(&js, &at_triage, now).await.unwrap(), now);
    assert!(text.contains("\nplaces entered:\n  fix: no longer saved"), "{text}");

    save(&js, "fix", Vec::new()).await;
    assert_eq!(map::show(&js, &MapArgs::default(), now).await.unwrap().summary(), "2 edges", "saved again");
    std::fs::remove_dir_all(&dir).unwrap();
}
