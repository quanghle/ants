//! The conductor's side of the trail map: how a task attempt's end credits its runs, and the moves and credits it puts
//! on a throwaway bus, a stronger credit standing over a weaker one whenever either comes, at once too, and only its own
//! written, as are the proposals of its dreams; a read taking what was stored since the last, folding as a read of the
//! whole bucket; and a restore putting the moves of a run's legs the map lacks.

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
    TaskChange::WaitSet {
        wait: WaitSpec { review_target: None, kind, on: None, deadline: Utc::now() + TimeDelta::days(1) },
    }
}

fn fired(output: &str) -> TaskChange {
    TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some(output.to_owned()), answered_by: None }
}

fn closed(resolution: Resolution) -> TaskChange {
    TaskChange::closed(resolution, "merged as #7", None)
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

#[tokio::test]
async fn credits_put_at_once_leave_the_strongest_standing_whatever_the_order() {
    let Some(server) = NatsServer::start() else { return };
    let (_, js) = bus::connect(&server.url, None, None, &user("dev-a"), "test").await.unwrap();
    js.create_stream(crate::hub::trail_map_config()).await.unwrap();
    let map = Map::new(&js, None, user("dev-a")).await.unwrap();
    let credit = |run: &RunId, outcome, source| MapCredit {
        conductor: user("dev-a"),
        run: run.clone(),
        outcome,
        source,
        by: user("dev-a"),
        task: None,
        why: None,
        at: Utc::now(),
    };
    for round in 0..10 {
        let run = RunId::generate();
        let task = credit(&run, RatingOutcome::Worked, CreditSource::Task);
        let own = credit(&run, RatingOutcome::Failed, CreditSource::Own);
        let (task_stored, own_stored) = if round % 2 == 0 {
            tokio::join!(map.put_credit(&task), map.put_credit(&own))
        } else {
            let (own_stored, task_stored) = tokio::join!(map.put_credit(&own), map.put_credit(&task));
            (task_stored, own_stored)
        };
        assert!(task_stored.unwrap(), "round {round}: the task's credit is stored");
        own_stored.unwrap();
        let stood = map.own_credit(&run).await.unwrap().map(|c| (c.outcome, c.source));
        assert_eq!(stood, Some((RatingOutcome::Worked, CreditSource::Task)), "round {round}");
    }
}

#[tokio::test]
async fn a_restore_puts_the_moves_of_a_run_s_legs_the_map_lacks_and_no_other() {
    use ants_proto::RunState::Running;
    use ants_test_support::{trail_leg, trail_run};
    let Some(server) = NatsServer::start() else { return };
    let (_, js) = bus::connect(&server.url, None, None, &user("dev-a"), "test").await.unwrap();
    js.create_stream(crate::hub::trail_map_config()).await.unwrap();
    let map = Map::new(&js, None, user("dev-a")).await.unwrap();
    let now = Utc::now();
    let started = now - TimeDelta::minutes(5);
    let mut run = trail_run(&user("dev-a"), Some("triage"), Running, started);
    run.route.push(trail_leg(None, started));
    run.route.push(trail_leg(Some("fix"), started));
    let other = trail_run(&user("dev-a"), Some("fix"), Running, started);
    map.put_move(&MapMove::of(&other, 0).unwrap()).await.unwrap();
    map.put_move(&MapMove::of(&run, 0).unwrap()).await.unwrap();

    assert_eq!(map.restore_moves(&run, now).await.unwrap(), 1, "leg 2's move; leg 1 is at no place");
    assert_eq!(map.restore_moves(&run, now).await.unwrap(), 0, "nothing again");
    let read = map.read(now).await.unwrap();
    let edges: Vec<(String, u32)> = read.edges().iter().map(|s| (s.edge.to_string(), s.runs)).collect();
    assert_eq!(
        edges,
        [("start -> fix".to_owned(), 2), ("start -> triage".to_owned(), 1)],
        "leg 2 enters the map as a start does, after an inline leg; the other run's move stays its own"
    );

    let mut faded = trail_run(&user("dev-a"), Some("fix"), Running, started);
    faded.route[0].started_at = now - TimeDelta::days(91);
    assert_eq!(map.restore_moves(&faded, now).await.unwrap(), 0, "a move faded out of the map already");
    let others = trail_run(&user("dev-b"), Some("fix"), Running, started);
    assert!(map.restore_moves(&others, now).await.is_err(), "another's run");
}

#[tokio::test]
async fn a_read_takes_what_was_stored_since_the_last_and_folds_as_a_read_of_the_whole_bucket() {
    let Some(server) = NatsServer::start() else { return };
    let (_, js) = bus::connect(&server.url, None, None, &user("dev-a"), "test").await.unwrap();
    js.create_stream(crate::hub::trail_map_config()).await.unwrap();
    let map = Map::new(&js, None, user("dev-a")).await.unwrap();
    let kv = js.get_key_value(TRAIL_MAP_BUCKET).await.unwrap();
    let taken = |run: &RunId, to: &str| MapMove {
        conductor: user("dev-a"),
        run: run.clone(),
        leg: 0,
        edge: MapEdge { from: None, outcome: None, to: Place { trail: to.parse().unwrap(), at: None } },
        kind: MoveKind::Start,
        by: Mover::Script,
        reason: Some(format!("start at {to}")),
        at: Utc::now(),
        untrusted: false,
        goal: None,
    };
    let summaries = |read: &TrailMap| {
        read.edges().into_iter().map(|e| (e.edge.to.to_string(), e.runs, e.pinned)).collect::<Vec<_>>()
    };
    let (first, second) = (RunId::generate(), RunId::generate());
    map.put_move(&taken(&first, "deploy")).await.unwrap();
    let edge = taken(&first, "lint").edge;
    let pin = MapMark { edge, mark: EdgeMark::Pinned, by: user("alice"), why: None, at: Utc::now() };
    kv.put(pin.key(), serde_json::to_vec(&pin).unwrap().into()).await.unwrap();
    let read = map.read(Utc::now()).await.unwrap();
    assert_eq!(summaries(&read), [("deploy".to_owned(), 1, false), ("lint".to_owned(), 0, true)]);

    // A move put again, a move of another run, a record no longer reading over a move, and a pin lifted.
    map.put_move(&taken(&second, "deploy")).await.unwrap();
    map.put_move(&taken(&second, "deploy")).await.unwrap();
    kv.put(format!("dev-a.{first}.0"), b"not a move".to_vec().into()).await.unwrap();
    kv.delete(pin.key()).await.unwrap();
    let kept = map.read(Utc::now()).await.unwrap();
    let whole = Map::new(&js, None, user("dev-a")).await.unwrap().read(Utc::now()).await.unwrap();
    assert_eq!(summaries(&kept), [("deploy".to_owned(), 1, false)]);
    assert_eq!(summaries(&kept), summaries(&whole), "as a read of the whole bucket folds it");
    map.put_move(&taken(&first, "lint")).await.unwrap();
    let again = map.read(Utc::now()).await.unwrap();
    assert_eq!(summaries(&again), [("deploy".to_owned(), 1, false), ("lint".to_owned(), 1, false)]);
}
