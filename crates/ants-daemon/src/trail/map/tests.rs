//! The conductor's side of the trail map: how a task attempt's end credits its runs, and the moves and credits it puts
//! on a throwaway bus, a stronger credit standing over a weaker one whenever either comes and only its own written,
//! as are the proposals of its dreams.

use ants_proto::{
    EdgeMark, MapEdge, MapMark, MoveKind, Mover, RunId, TaskId, WaitOutcome, WaitSpec, trail_map_human_credit_key,
};
use ants_test_support::NatsServer;
use chrono::TimeDelta;

use super::*;
use crate::bus;

fn user(name: &str) -> UserId {
    name.parse().unwrap()
}

fn event(fence: Option<u64>, change: TaskChange) -> TaskEvent {
    let task: TaskId = "sq-a".parse().unwrap();
    TaskEvent { task, by: user("dev-a"), at: Utc::now(), fence, request: None, change }
}

fn wait(kind: WaitKind) -> TaskChange {
    TaskChange::WaitSet { wait: WaitSpec { kind, on: None, deadline: Utc::now() + TimeDelta::days(1) } }
}

fn fired(output: &str) -> TaskChange {
    TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some(output.to_owned()) }
}

fn closed(resolution: Resolution) -> TaskChange {
    TaskChange::Closed { resolution, reason: "merged as #7".to_owned(), verdict: None }
}

#[test]
fn an_attempt_closed_done_credits_worked_or_partly_after_changes_asked_and_failed_failed() {
    let changes = "sq-a.1 code by dev-c: changes asked: rename it";
    let approved = "sq-a.1 code by dev-c: approved";
    // The attempt of fence 5, after an earlier one whose wait on review fired with changes asked.
    let attempt = |then: Vec<TaskChange>| -> Vec<(u64, TaskEvent)> {
        let mut events = vec![(3, event(Some(1), wait(WaitKind::Review))), (4, event(Some(1), fired(changes)))];
        events.push((5, event(None, TaskChange::Noted { note: "started again".to_owned() })));
        events.extend(then.into_iter().zip(6..).map(|(change, seq)| (seq, event(Some(5), change))));
        events
    };
    let credit = |then: Vec<TaskChange>| task_credit(&attempt(then), 5).map(|(outcome, _)| outcome);

    assert_eq!(
        task_credit(&attempt(vec![closed(Resolution::Done)]), 5),
        Some((RatingOutcome::Worked, "merged as #7".to_owned()))
    );
    assert_eq!(credit(vec![closed(Resolution::Failed)]), Some(RatingOutcome::Failed));
    let reviewed = |output: &str| vec![wait(WaitKind::Review), fired(output), closed(Resolution::Done)];
    assert_eq!(
        credit(reviewed(approved)),
        Some(RatingOutcome::Worked),
        "the review of an earlier attempt is not this one's"
    );
    assert_eq!(credit(reviewed(changes)), Some(RatingOutcome::Partly));
    let other = vec![wait(WaitKind::Time), fired(changes), closed(Resolution::Done)];
    assert_eq!(credit(other), Some(RatingOutcome::Worked), "only a wait on review asks for changes");
    let released = TaskChange::Released { reason: "not mine".to_owned(), to: None };
    assert_eq!(credit(vec![released]), None, "an attempt that closed nothing credits nothing");
    let by_another = vec![(6, event(Some(9), closed(Resolution::Done)))];
    assert_eq!(task_credit(&by_another, 5), None, "a close under another attempt");
}

#[tokio::test]
async fn a_conductor_puts_its_own_moves_and_credits_the_stronger_standing() {
    let Some(server) = NatsServer::start() else { return };
    let (_, js) = bus::connect(&server.url, None, None, &user("dev-a"), "test").await.unwrap();
    js.create_stream(crate::hub::trail_map_config()).await.unwrap();
    let map = Map::new(&js, None, user("dev-a")).await.unwrap();
    let run = RunId::generate();
    let to = Place { trail: "deploy".parse().unwrap(), at: None };
    let edge = MapEdge { from: None, outcome: None, to: to.clone() };
    let taken = MapMove {
        conductor: user("dev-a"),
        run: run.clone(),
        leg: 0,
        edge: edge.clone(),
        kind: MoveKind::Start,
        by: Mover::Script,
        reason: None,
        at: Utc::now(),
        untrusted: false,
        goal: None,
    };
    map.put_move(&taken).await.unwrap();
    map.put_move(&taken).await.unwrap();
    let others = MapMove { conductor: user("dev-b"), ..taken.clone() };
    assert!(map.put_move(&others).await.is_err(), "the moves of another's run");

    let credit = |outcome, source, by: &str| MapCredit {
        conductor: user("dev-a"),
        run: run.clone(),
        outcome,
        source,
        by: user(by),
        task: Some("deploy the site".to_owned()),
        why: None,
        at: Utc::now(),
    };
    assert!(map.put_credit(&credit(RatingOutcome::Partly, CreditSource::Own, "dev-a")).await.unwrap());
    assert!(map.put_credit(&credit(RatingOutcome::Failed, CreditSource::Own, "dev-a")).await.unwrap(), "rated again");
    assert!(map.put_credit(&credit(RatingOutcome::Worked, CreditSource::Task, "dev-a")).await.unwrap());
    assert!(!map.put_credit(&credit(RatingOutcome::Failed, CreditSource::Own, "dev-a")).await.unwrap(), "weaker");
    assert_eq!(
        map.own_credit(&run).await.unwrap().map(|c| (c.outcome, c.source)),
        Some((RatingOutcome::Worked, CreditSource::Task))
    );
    assert!(map.put_credit(&credit(RatingOutcome::Failed, CreditSource::Human, "alice")).await.is_err(), "no human's");

    // A human's credit and mark, as `ants trail credit` and the map's pins put them, stand over the conductor's.
    let human = credit(RatingOutcome::Failed, CreditSource::Human, "alice");
    let kv = js.get_key_value(TRAIL_MAP_BUCKET).await.unwrap();
    kv.put(trail_map_human_credit_key(&user("dev-a"), &run), serde_json::to_vec(&human).unwrap().into()).await.unwrap();
    let pin = MapMark { edge: edge.clone(), mark: EdgeMark::Pinned, by: user("alice"), why: None, at: Utc::now() };
    kv.put(pin.key(), serde_json::to_vec(&pin).unwrap().into()).await.unwrap();
    kv.put(format!("dev-a.{run}.7"), b"not a move".to_vec().into()).await.unwrap();

    // The proposals of its dreams, its own only, the later put replacing the earlier.
    let proposals = |ant: &str, findings: &[&str]| MapProposals {
        ant: user(ant),
        dream: 2,
        at: Utc::now(),
        proposals: findings
            .iter()
            .map(|finding| ants_proto::MapProposal {
                finding: (*finding).to_owned(),
                kind: ants_proto::ProposalKind::UnusedPlaces,
                places: vec![to.clone()],
                summary: "prune trail deploy".to_owned(),
                state: ants_proto::ProposalState::Open,
                reason: None,
                since: Utc::now(),
                humans: false,
            })
            .collect(),
    };
    map.put_proposals(&proposals("dev-a", &["2.1", "2.2"])).await.unwrap();
    map.put_proposals(&proposals("dev-a", &["2.2"])).await.unwrap();
    assert!(map.put_proposals(&proposals("dev-b", &["2.1"])).await.is_err(), "the proposals of another's dreams");
    assert!(map.put_proposals(&proposals("dev-a", &["two"])).await.is_err(), "no finding's id");

    let read = map.read(Utc::now()).await.unwrap();
    let edges = read.edges_from(None, None);
    assert_eq!(edges.len(), 1, "{edges:?}");
    assert_eq!((edges[0].runs, edges[0].credited, edges[0].pinned), (1, 1, true));
    assert_eq!(edges[0].credits.failed, 3.0, "the human's credit, weighing 3");
    let shown: Vec<_> = read.proposals().flat_map(|held| held.proposals.iter().map(|p| p.finding.as_str())).collect();
    assert_eq!(shown, ["2.2"]);
}
