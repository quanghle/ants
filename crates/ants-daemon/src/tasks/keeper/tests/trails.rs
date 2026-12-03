//! Tests of the keeper's trail rule: `task_done` done under an attempt that uses a trail is refused, naming
//! find_trails and run_trail, until the attempt's ant links a trail run under its fence (the change the trail runner
//! asks for as a run starts from the attempt's thread) or gives a reason for none, which the attempt keeps; failed is
//! never refused.

use super::*;

/// `change` of `task` asked by dev-b under the attempt of fence `fence`.
fn under(task: &TaskId, change: TaskChange, fence: u64) -> TaskRequest {
    let mut request = super::change(&ant("dev-b"), task, change);
    request.fence = Some(fence);
    request
}

fn done(no_trail: Option<&str>) -> TaskChange {
    TaskChange::Closed {
        resolution: Resolution::Done,
        reason: "done".to_owned(),
        verdict: None,
        no_trail: no_trail.map(str::to_owned),
    }
}

fn refused(outcome: Option<TaskOutcome>) -> TaskRefusal {
    match outcome {
        Some(TaskOutcome::Refused { refusal }) => refusal,
        other => panic!("{other:?} rather than refused"),
    }
}

#[tokio::test]
async fn done_waits_for_a_trail_run_linked_under_the_attempt_or_a_reason_for_none() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();

    let (task, fence) = started_on(&asker, &stores, "Built with a trail").await;
    let refusal = refused(asker.ask(&under(&task, done(None), fence)).await.unwrap());
    assert_eq!(refusal, TaskRefusal::TrailNeeded { task: task.clone() });
    let run = || TaskChange::AttemptTrailRun { run: "run-7".parse().unwrap() };
    let mut by_lead = change(&ant("dev-a"), &task, run());
    by_lead.fence = Some(fence);
    assert!(matches!(refused(asker.ask(&by_lead).await.unwrap()), TaskRefusal::NotAllowed { .. }), "the ant's own");
    applied(asker.ask(&under(&task, run(), fence)).await.unwrap());
    applied(asker.ask(&under(&task, done(None), fence)).await.unwrap());
    let attempt = stores.task(&task).await.unwrap().unwrap().task.attempt.unwrap();
    assert_eq!(attempt.trail_runs, vec!["run-7".parse().unwrap()]);
    let stale = refused(asker.ask(&under(&task, run(), fence)).await.unwrap());
    assert!(matches!(stale, TaskRefusal::Stale { .. } | TaskRefusal::NoLiveAttempt { .. }), "{stale:?}");

    let (skipped, fence) = started_on(&asker, &stores, "A one-line fix").await;
    applied(asker.ask(&under(&skipped, done(Some("a one-line typo fix")), fence)).await.unwrap());
    let attempt = stores.task(&skipped).await.unwrap().unwrap().task.attempt.unwrap();
    assert_eq!(attempt.no_trail.map(|n| n.reason).as_deref(), Some("a one-line typo fix"));

    let (failed, fence) = started_on(&asker, &stores, "Cannot be done").await;
    let failure = TaskChange::Closed {
        resolution: Resolution::Failed,
        reason: "the API is gone".to_owned(),
        verdict: None,
        no_trail: None,
    };
    applied(asker.ask(&under(&failed, failure, fence)).await.unwrap());
}
