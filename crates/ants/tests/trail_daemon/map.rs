//! The trail map as the conductor keeps it: a move per leg of a run of the colony's saved trails, recorded as the leg
//! starts, and the conductor's `rate_trail` crediting the run's moves; and `find_trails` over MCP given `from`, a place
//! or the start, and `outcome`, ranking the edges leaving it with their records and reasons, refusing an outcome the
//! place does not declare, a place its trail lacks and an outcome without a place, the edges of a removed trail left out
//! until it is saved again; and a restored run putting the move a stop lost between storing its header and its move.

use ants_proto::{CreditSource, MapRecord, MoveKind, Place, RatingOutcome, TRAIL_MAP_BUCKET, trail_map_move_key};

use super::children::human_origin;
use super::*;

/// A script of the trail `name`, then `body`.
fn trail(name: &str, body: &str) -> String {
    format!("meta = {{\"name\": \"{name}\", \"description\": \"a test\", \"phases\": []}}\n{body}")
}

fn place(trail: &str) -> Place {
    Place { trail: trail.parse().unwrap(), at: None }
}

#[tokio::test]
async fn each_leg_of_a_run_is_a_move_on_the_map_and_rating_the_run_credits_them() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let triage = "bug = await agent(\"what broke?\", ant=\"dev\")\nawait goto(\"fix\", state={\"bug\": bug})\n";
    save_for_colony(&server, "triage", &trail("triage", triage)).await;
    save_for_colony(&server, "fix", &trail("fix", "await agent(f\"fix {args['bug']}\", ant=\"dev\")\n")).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let thread = ThreadId::generate();
    let run = lead.start_saved("triage", human_origin(), TrailLimits::default(), thread.clone()).await;
    for answer in ["crash", "patched"] {
        let step = lead.step().await;
        assert!(lead.reply(&step, answer).await);
    }
    assert_eq!(lead.result(&run).await, json!("patched"));

    let map = DirectKv::whole(&lead.js, None, TRAIL_MAP_BUCKET).await.unwrap();
    let mut moves = Vec::new();
    for leg in 0..2 {
        let key = trail_map_move_key(&ant("lead"), &run, leg);
        let value = map.get(&key).await.unwrap().unwrap_or_else(|| panic!("no move {key}"));
        match MapRecord::read(&key, &value) {
            Some(MapRecord::Move(taken)) => moves.push(taken),
            other => panic!("{other:?}"),
        }
    }
    let header = lead.header(&run).await;
    let taken: Vec<(String, MoveKind)> = moves.iter().map(|m| (m.edge.to_string(), m.kind)).collect();
    let kinds: Vec<MoveKind> = header.route.iter().map(|leg| leg.via.kind).collect();
    assert_eq!(taken, [("start -> triage".to_owned(), kinds[0]), ("triage -> fix".to_owned(), kinds[1])]);
    assert_eq!(kinds[0], MoveKind::Start);
    assert!(moves.iter().all(|m| !m.untrusted && m.conductor == ant("lead")));
    let from_triage = lead.trails.edges_from(Some(&place("triage")), None, &thread).await.unwrap();
    assert_eq!(from_triage.len(), 1);
    assert_eq!((from_triage[0].summary.runs, from_triage[0].summary.credited), (1, 0), "not credited yet");

    let dir = scratch_dir("trail-map-credit");
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let human = ants_test_support::human();
    let asked = Envelope::new(human.clone(), ant("lead"), "rate it").with_owner(Some(human));
    let _turn = mcp.begin(&asked);
    let client = mcp_client(&mcp, &asked.thread_id).await;
    let args = json!({"run": run.as_str(), "outcome": "partly", "task": "fix a crash", "why": "needed a hand"});
    let (ok, text) = call(&client, "rate_trail", args).await;
    assert!(ok, "{text}");
    let credit = lead.trails.map().own_credit(&run).await.unwrap().expect("credited");
    assert_eq!((credit.outcome, credit.source), (RatingOutcome::Partly, CreditSource::Own));
    assert_eq!((credit.task.as_deref(), credit.why.as_deref()), (Some("fix a crash"), Some("needed a hand")));
    let from_triage = lead.trails.edges_from(Some(&place("triage")), None, &thread).await.unwrap();
    let summary = &from_triage[0].summary;
    assert_eq!((summary.credited, summary.credits.partly, summary.last_used), (1, 1.0, Some(moves[1].at)));

    // Once the colony removes fix, searches and navigators no longer offer the edges into it, kept on the map.
    let saved = DirectKv::new(&lead.js, None, ants_proto::TRAILS_BUCKET).await.unwrap();
    saved.delete("fix").await.unwrap();
    assert!(lead.trails.edges_from(Some(&place("triage")), None, &thread).await.unwrap().is_empty());
    let read = lead.trails.read_map().await.unwrap();
    assert!(read.edges().iter().any(|summary| summary.edge.to == place("fix") && summary.removed));
    let (ok, text) = call(&client, "find_trails", json!({"from": "triage"})).await;
    assert!(ok && text.starts_with("No edge of the trail map leaves triage"), "{text}");
    save_for_colony(&server, "fix", &trail("fix", "await agent(f\"fix {args['bug']}\", ant=\"dev\")\n")).await;
    assert_eq!(lead.trails.edges_from(Some(&place("triage")), None, &thread).await.unwrap().len(), 1, "saved again");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_restored_run_puts_the_move_a_stop_lost_after_its_header() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    save_for_colony(&server, "fix", &trail("fix", "await agent(\"fix it\", ant=\"dev\")\n")).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let run = lead.start_saved("fix", human_origin(), TrailLimits::default(), ThreadId::generate()).await;
    let step = lead.step().await;
    let map = DirectKv::whole(&lead.js, None, TRAIL_MAP_BUCKET).await.unwrap();
    let key = trail_map_move_key(&ant("lead"), &run, 0);
    assert!(map.get(&key).await.unwrap().is_some(), "the move recorded as the leg started");
    // As if the daemon stopped after storing the run's header, before its move.
    map.delete(&key).await.unwrap();
    drop(lead);

    let again = conductor(&server, &ants_binary(), Vec::new()).await;
    eventually("the restore puts the move again", async || map.get(&key).await.unwrap().is_some()).await;
    let value = map.get(&key).await.unwrap().unwrap();
    let Some(MapRecord::Move(taken)) = MapRecord::read(&key, &value) else { panic!("no move under {key}") };
    assert_eq!((taken.edge.to_string(), taken.kind), ("start -> fix".to_owned(), MoveKind::Start));
    assert!(again.reply(&step, "fixed").await);
    assert_eq!(again.result(&run).await, json!("fixed"));
}

const TRIAGE: &str = r#"meta = {
    "name": "triage",
    "description": "Triages an issue",
    "phases": [],
    "waypoints": {
        "classify": {
            "description": "Tells a bug from a question",
            "outcomes": {"bug": "the code misbehaves", "question": "how to use it"},
        },
        "answer": {"description": "Answers a question"},
    },
}

async def classify(issue):
    kind = await agent(f"what is {issue}?", ant="dev")
    if kind == "bug":
        await goto("fix", state=issue, outcome="bug", reason="a crash to fix")
    await goto(at="answer", state=issue, outcome="question", reason="asks how to use it")

async def answer(issue):
    return await agent(f"answer {issue}", ant="dev")
"#;

#[tokio::test]
async fn find_trails_from_a_place_ranks_the_edges_leaving_it_after_an_outcome() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    save_for_colony(&server, "triage", TRIAGE).await;
    save_for_colony(&server, "fix", &trail("fix", "await agent(f\"fix {args}\", ant=\"dev\")\n")).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let mut runs = Vec::new();
    for (kind, done) in [("bug", "patched"), ("question", "answered")] {
        let run = lead.start_saved("triage", human_origin(), TrailLimits::default(), ThreadId::generate()).await;
        for answer in [kind, done] {
            let step = lead.step().await;
            assert!(lead.reply(&step, answer).await);
        }
        assert_eq!(lead.result(&run).await, json!(done));
        runs.push(run);
    }

    let dir = scratch_dir("trail-map-find");
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let human = ants_test_support::human();
    let asked = Envelope::new(human.clone(), ant("lead"), "where next").with_owner(Some(human));
    let _turn = mcp.begin(&asked);
    let client = mcp_client(&mcp, &asked.thread_id).await;
    let args = json!({"run": runs[0].as_str(), "outcome": "worked", "task": "fix a crash", "why": "fixed"});
    let (ok, text) = call(&client, "rate_trail", args).await;
    assert!(ok, "{text}");

    let (ok, text) = call(&client, "find_trails", json!({"from": "triage@classify", "outcome": "bug"})).await;
    assert!(ok, "{text}");
    assert!(text.starts_with("Edges of the trail map leaving triage@classify after outcome \"bug\", ranked"), "{text}");
    assert!(text.contains("\n1. triage@classify -[bug]-> fix: \"a test\""), "the edge and the place it enters: {text}");
    assert!(text.contains("1 run, 1 credited") && text.contains("100% worked"), "its record: {text}");
    assert!(text.contains(": \"a crash to fix\""), "its latest reason: {text}");
    assert!(!text.contains("-[question]->"), "an edge after another outcome: {text}");

    let (ok, text) = call(&client, "find_trails", json!({"from": "triage@classify"})).await;
    assert!(ok && text.contains("-[bug]-> fix") && text.contains("-[question]-> triage@answer"), "{text}");
    assert!(text.contains("\"Answers a question\"") && text.contains("1 run, none credited"), "{text}");

    let (ok, text) = call(&client, "find_trails", json!({"from": "start", "limit": 1})).await;
    assert!(ok && text.starts_with("Edges of the trail map leaving start"), "{text}");
    assert!(text.contains("\n1. triage@classify: \"Tells a bug from a question\"\n   2 runs"), "{text}");

    let (ok, text) = call(&client, "find_trails", json!({"from": "triage@answer"})).await;
    assert!(ok && text.starts_with("No edge of the trail map leaves triage@answer"), "{text}");

    for (args, refused) in [
        (
            json!({"from": "triage@classify", "outcome": "chore"}),
            "declares no outcome \"chore\": it ends with bug, question",
        ),
        (json!({"from": "triage@report"}), "triage@report is no place of trail triage"),
        (json!({"query": "triage issues", "outcome": "bug"}), "`outcome` narrows the edges leaving a place"),
    ] {
        let (ok, text) = call(&client, "find_trails", args.clone()).await;
        assert!(!ok && text.contains(refused), "{args}: {text}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
