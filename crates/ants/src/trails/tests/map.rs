//! `ants trail credit`: a human credits a run of the colony's saved trails on the trail map, crediting it again
//! replacing the credit, and a run that took none is refused.

use ants_proto::{
    CreditSource, MapCredit, MapRecord, RatingOutcome, RunState, TRAIL_MAP_BUCKET, trail_map_human_credit_key,
};
use chrono::{TimeDelta, Utc};

use super::super::map;
use super::{human, p, record};
use crate::buckets::latest_in;
use crate::test_support::Server;

#[tokio::test]
async fn a_human_credits_a_run_on_the_map_and_crediting_it_again_replaces_the_credit() {
    let Some(server) = Server::start() else { return };
    let alice = p("alice");
    let js = human(&server, &alice).await;
    let now = Utc::now();
    let run = record(&p("dev-a"), Some("deploy"), RunState::Done { result: serde_json::json!(1) }, now);

    let first = map::credit(&js, &run, RatingOutcome::Partly, Some("  slow\nbut shipped "), &alice, now).await.unwrap();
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
    let again = map::credit(&js, &run, RatingOutcome::Worked, None, &p("bob"), later).await.unwrap();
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
    let refused = map::credit(&js, &inline, RatingOutcome::Worked, None, &alice, now).await.unwrap_err();
    assert!(refused.to_string().contains("took no trail the colony saved"), "{refused}");
    let long = "x".repeat(501);
    let refused = map::credit(&js, &run, RatingOutcome::Worked, Some(&long), &alice, now).await.unwrap_err();
    assert!(refused.to_string().contains("--why has 501 characters"), "{refused}");
}
