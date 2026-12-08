//! The trail map as the conductor keeps it: a move per leg of a run of the colony's saved trails, recorded as the leg
//! starts, and the conductor's `rate_trail` crediting the run's moves.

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
    std::fs::remove_dir_all(&dir).unwrap();
}
