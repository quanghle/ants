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
    TaskChange::closed(Resolution::Done, "done", None)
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
    let failure = TaskChange::closed(Resolution::Failed, "the API is gone", None);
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

#[tokio::test]
async fn a_reopened_review_on_the_same_thread_requires_its_replacement_attempt_s_own_trail() {
    use ants_proto::{ReviewRule, ReviewVerdict, TaskKind, TaskState, WaitKind, WaitOutcome, WaitSpec};

    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews = vec![ReviewRule { aspect: "code".into(), by: Assignee::Ant { ant: p("dev-b") }, alternate: None }];
    stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let request = create(&human(), "Make a change", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-a") }));
    let (parent, _) = applied(asker.ask(&request).await.unwrap());
    let mut start = started("dev-a");
    if let TaskChange::AttemptStarted { thread, .. } = &mut start {
        *thread = ants_proto::ThreadId::generate();
    }
    let (_, parent_fence) = applied(asker.ask(&change(&ant("dev-a"), &parent, start)).await.unwrap());
    let park = |head| {
        let wait = WaitSpec {
            review_target: None,
            kind: WaitKind::Review,
            on: Some(head),
            deadline: Utc::now() + chrono::TimeDelta::hours(1),
        };
        let mut request = change(&ant("dev-a"), &parent, TaskChange::WaitSet { wait });
        request.fence = Some(parent_fence);
        request
    };
    applied(asker.ask(&park("aaa1111".into())).await.unwrap());
    let task = stores.descendants(&parent).await.unwrap().pop().unwrap().id;
    assert_eq!(stores.last(&task).await.unwrap().unwrap().kind, TaskKind::Review);
    let (_, old_fence) = applied(asker.ask(&change(&ant("dev-b"), &task, started("dev-b"))).await.unwrap());
    let run = |id: &str| TaskChange::AttemptTrailRun { run: id.parse().unwrap() };
    let close = |verdict| TaskChange::closed(Resolution::Done, "reviewed", Some(verdict));
    applied(asker.ask(&under(&task, run("run-1"), old_fence)).await.unwrap());
    applied(asker.ask(&under(&task, close(ReviewVerdict::Changes), old_fence)).await.unwrap());
    let mut fired = change(
        &ant("dev-a"),
        &parent,
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None },
    );
    fired.fence = Some(parent_fence);
    applied(asker.ask(&fired).await.unwrap());
    applied(asker.ask(&park("bbb2222".into())).await.unwrap());
    let reopened = stores.last(&task).await.unwrap().unwrap();
    assert_eq!((reopened.state, reopened.verdict), (TaskState::Open, None));
    assert_eq!(reopened.review.unwrap().head.as_deref(), Some("bbb2222"));
    let (_, fresh_fence) = applied(asker.ask(&change(&ant("dev-b"), &task, started("dev-b"))).await.unwrap());
    assert_ne!(fresh_fence, old_fence);
    assert_eq!(
        refused(asker.ask(&under(&task, close(ReviewVerdict::Approve), fresh_fence)).await.unwrap()),
        TaskRefusal::TrailNeeded { task: task.clone() }
    );
    assert!(
        matches!(refused(asker.ask(&under(&task, run("run-2"), old_fence)).await.unwrap()), TaskRefusal::Stale { live: Some(live), .. } if live == fresh_fence)
    );
    assert!(
        matches!(refused(asker.ask(&under(&task, close(ReviewVerdict::Approve), old_fence)).await.unwrap()), TaskRefusal::Stale { live: Some(live), .. } if live == fresh_fence)
    );
    let mut elsewhere = under(&task, run("run-2"), fresh_fence);
    elsewhere.thread_id = Some(ants_proto::ThreadId::generate());
    assert!(matches!(refused(asker.ask(&elsewhere).await.unwrap()), TaskRefusal::Invalid { .. }));
    assert!(stores.last(&task).await.unwrap().unwrap().attempt.unwrap().lacks_trail());
    applied(asker.ask(&under(&task, run("run-2"), fresh_fence)).await.unwrap());
    applied(asker.ask(&under(&task, close(ReviewVerdict::Approve), fresh_fence)).await.unwrap());
    let history = stores.task(&task).await.unwrap().unwrap();
    assert_eq!((history.task.state, history.task.verdict), (TaskState::Done, Some(ReviewVerdict::Approve)));
    let links = history
        .events
        .iter()
        .filter_map(|(_, e)| match &e.change {
            TaskChange::AttemptTrailRun { run } => Some((e.fence, run.clone())),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(links, [(Some(old_fence), "run-1".parse().unwrap()), (Some(fresh_fence), "run-2".parse().unwrap())]);
    assert!(
        history
            .events
            .iter()
            .any(|(_, e)| matches!(&e.change, TaskChange::Closed { verdict: Some(ReviewVerdict::Changes), .. } if e.fence == Some(old_fence)))
    );
}
