//! Tests of the keeper's trail rule: `task_done` done under an attempt that uses a trail is refused, naming
//! find_trails and run_trail, until the attempt's ant links a trail run under its fence (the change the trail runner
//! asks for as a run starts from the attempt's thread) or, at a task of untrusted origin only, records a reason for
//! none (`attempt_no_trail`, on its own thread), which the attempt keeps; a trusted attempt's skip is refused; failed
//! is never refused.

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
async fn done_waits_for_a_trail_run_linked_under_the_attempt_and_a_trusted_one_records_no_skip() {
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
    let refusal = refused(asker.ask(&under(&skipped, skip("a one-line typo fix"), fence)).await.unwrap());
    assert!(
        matches!(&refusal, TaskRefusal::Invalid { why } if why.contains("run_trail") && why.contains("goal")),
        "a trusted attempt records no skip: {refusal:?}"
    );
    let refusal = refused(asker.ask(&under(&skipped, done(), fence)).await.unwrap());
    assert_eq!(refusal, TaskRefusal::TrailNeeded { task: skipped.clone() }, "and is still held to a run");
    assert!(stores.task(&skipped).await.unwrap().unwrap().task.live_attempt().unwrap().no_trail.is_none());

    let (failed, fence) = started_on(&asker, &stores, "Cannot be done").await;
    let failure =
        TaskChange::Closed { resolution: Resolution::Failed, reason: "the API is gone".to_owned(), verdict: None };
    applied(asker.ask(&under(&failed, failure, fence)).await.unwrap());
}

#[tokio::test]
async fn an_attempt_at_a_task_of_untrusted_origin_may_still_record_why_no_saved_trail_serves() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();

    let hook = create(&Requester::Webhook(p("ci")), "Red CI on main", |_| {});
    let (task, _) = applied(asker.ask(&hook).await.unwrap());
    applied(asker.ask(&change(&ant("dev-a"), &task, TaskChange::Accepted)).await.unwrap());
    let take = TaskChange::Assigned { recoverable: false, to: Some(Assignee::Ant { ant: p("dev-b") }) };
    applied(asker.ask(&change(&ant("dev-a"), &task, take)).await.unwrap());
    let (_, fence) = applied(asker.ask(&change(&ant("dev-b"), &task, started("dev-b"))).await.unwrap());

    let skip = || TaskChange::AttemptNoTrail { reason: "no saved trail reads a CI log".to_owned() };
    let mut elsewhere = under(&task, skip(), fence);
    elsewhere.thread_id = None;
    assert!(matches!(refused(asker.ask(&elsewhere).await.unwrap()), TaskRefusal::Invalid { .. }), "no thread");
    applied(asker.ask(&under(&task, skip(), fence)).await.unwrap());
    let kept = stores.task(&task).await.unwrap().unwrap().task.live_attempt().unwrap().no_trail.clone().unwrap();
    assert!(kept.untrusted, "marked untrusted");
    applied(asker.ask(&under(&task, done(), fence)).await.unwrap());
}
