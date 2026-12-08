//! Tests of the keeper's trail rule: `task_done` done under an attempt that uses a trail is refused, naming
//! find_trails and run_trail, until the attempt's ant links a trail run under its fence (the change the trail runner
//! asks for as a run starts from the attempt's thread) or records a reason for none (`attempt_no_trail`, on its own thread), which the attempt keeps; failed is
//! never refused.

use super::*;

/// `change` of `task` asked by dev-b under the attempt of fence `fence`.
fn under(task: &TaskId, change: TaskChange, fence: u64) -> TaskRequest {
    let mut request = super::change(&ant("dev-b"), task, change);
    request.fence = Some(fence);
    request.thread_id = Some(thread());
    request
}

fn done() -> TaskChange {
    TaskChange::Closed { resolution: Resolution::Done, reason: "done".to_owned(), verdict: None }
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
    let refusal = refused(asker.ask(&under(&task, done(), fence)).await.unwrap());
    assert_eq!(refusal, TaskRefusal::TrailNeeded { task: task.clone() });
    let run = || TaskChange::AttemptTrailRun { run: "run-7".parse().unwrap() };
    let mut by_lead = change(&ant("dev-a"), &task, run());
    by_lead.fence = Some(fence);
    by_lead.thread_id = Some(thread());
    assert!(matches!(refused(asker.ask(&by_lead).await.unwrap()), TaskRefusal::NotAllowed { .. }), "the ant's own");
    let mut elsewhere = under(&task, run(), fence);
    elsewhere.thread_id = Some(ants_proto::ThreadId::generate());
    assert!(
        matches!(refused(asker.ask(&elsewhere).await.unwrap()), TaskRefusal::Invalid { why } if why.contains("only from its attempt's thread"))
    );
    applied(asker.ask(&under(&task, run(), fence)).await.unwrap());
    applied(asker.ask(&under(&task, done(), fence)).await.unwrap());
    let attempt = stores.task(&task).await.unwrap().unwrap().task.attempt.unwrap();
    assert_eq!(attempt.trail_runs, vec!["run-7".parse().unwrap()]);
    let stale = refused(asker.ask(&under(&task, run(), fence)).await.unwrap());
    assert!(matches!(stale, TaskRefusal::Stale { .. } | TaskRefusal::NoLiveAttempt { .. }), "{stale:?}");

    let (skipped, fence) = started_on(&asker, &stores, "A one-line fix").await;
    let skip = |reason: &str| TaskChange::AttemptNoTrail { reason: reason.to_owned() };
    for reason in ["  ", &"x".repeat(501)] {
        let invalid = refused(asker.ask(&under(&skipped, skip(reason), fence)).await.unwrap());
        assert!(matches!(invalid, TaskRefusal::Invalid { .. }), "{invalid:?}");
    }
    let mut elsewhere = under(&skipped, skip("a one-line typo fix"), fence);
    elsewhere.thread_id = None;
    assert!(matches!(refused(asker.ask(&elsewhere).await.unwrap()), TaskRefusal::Invalid { .. }));
    applied(asker.ask(&under(&skipped, skip("a one-line typo fix"), fence)).await.unwrap());
    let skipped_task = stores.task(&skipped).await.unwrap().unwrap().task;
    assert_eq!(
        skipped_task.live_attempt().unwrap().no_trail.as_ref().map(|n| n.reason.as_str()),
        Some("a one-line typo fix")
    );
    applied(asker.ask(&under(&skipped, done(), fence)).await.unwrap());

    let (failed, fence) = started_on(&asker, &stores, "Cannot be done").await;
    let failure =
        TaskChange::Closed { resolution: Resolution::Failed, reason: "the API is gone".to_owned(), verdict: None };
    applied(asker.ask(&under(&failed, failure, fence)).await.unwrap());
}
