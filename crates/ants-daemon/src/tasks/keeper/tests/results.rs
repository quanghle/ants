//! The keeper's rule for a result pull request: a close as done of a task whose latest linked pull request recorded no
//! merge is refused for an ant that manages no board, after the trail rule and the checks of the reason, and a lead's
//! or a human's goes through with its reason marked as an override; a merge recorded on the latest pull request, one
//! that carried the commits of an earlier one, ordinary failure and a task without a pull request close as ever;
//! inherited open results survive onward closure and newer links until handed off or abandoned.

use ants_proto::{Link, MergedPull};

use super::*;

const PR: &str = "https://hub.example/quang/ants#7";

fn pull(url: &str, merged: Option<&str>) -> TaskChange {
    let merged = merged.map(|merge| MergedPull { head: None, merge: Some(merge.to_owned()) });
    TaskChange::Linked { link: Link::PullRequest { url: url.to_owned(), number: None, merged } }
}

fn done(reason: &str) -> TaskChange {
    TaskChange::closed(Resolution::Done, reason.to_owned(), None)
}

/// `change` of `task` asked by dev-b under the attempt of fence `fence`, from its thread.
fn under(task: &TaskId, change: TaskChange, fence: u64) -> TaskRequest {
    let mut request = super::change(&ant("dev-b"), task, change);
    request.fence = Some(fence);
    request.thread_id = Some(thread());
    request
}

/// A task of dev-b with a live attempt that met its trail rule and links `links` in order.
async fn linking(asker: &Asker, stores: &Stores, title: &str, links: &[(&str, Option<&str>)]) -> (TaskId, u64) {
    let (task, fence) = started_on(asker, stores, title).await;
    let run = TaskChange::AttemptTrailRun { run: "run-7".parse().unwrap() };
    applied(asker.ask(&under(&task, run, fence)).await.unwrap());
    for (url, merged) in links {
        applied(asker.ask(&under(&task, pull(url, *merged), fence)).await.unwrap());
    }
    (task, fence)
}

#[tokio::test]
async fn done_with_the_result_pull_request_unlanded_is_refused_to_an_ant_and_an_override_for_a_lead_or_a_human() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();

    let (task, fence) = linking(&asker, &stores, "Open pull request", &[(PR, None)]).await;
    let refusal = super::refusal(asker.ask(&under(&task, done("PR opened"), fence)).await.unwrap());
    assert_eq!(refusal, TaskRefusal::ResultUnlanded { task: task.clone(), url: PR.to_owned() });
    let blank = super::refusal(asker.ask(&under(&task, done("  "), fence)).await.unwrap());
    assert!(matches!(blank, TaskRefusal::Invalid { .. }), "the reason is checked before the rule: {blank:?}");
    assert!(!stores.task(&task).await.unwrap().unwrap().task.state.is_closed());

    let (untrailed, fence) = started_on(&asker, &stores, "No trail run yet").await;
    applied(asker.ask(&under(&untrailed, pull(PR, None), fence)).await.unwrap());
    let refusal = super::refusal(asker.ask(&under(&untrailed, done("PR opened"), fence)).await.unwrap());
    assert_eq!(refusal, TaskRefusal::TrailNeeded { task: untrailed }, "the trail rule comes first");

    let mut by_lead = change(&ant("dev-a"), &task, done("carried by #9"));
    by_lead.thread_id = Some(thread());
    let refusal = super::refusal(asker.ask(&by_lead).await.unwrap());
    assert!(matches!(refusal, TaskRefusal::Invalid { why } if why.contains("still live")));
    let (successor, _) = linking(&asker, &stores, "Successor", &[(PR, None)]).await;
    let handoff = TaskChange::ResultResponsibility {
        url: PR.to_owned(),
        action: ants_proto::ResultAction::Handoff { task: successor.clone() },
    };
    applied(asker.ask(&change(&ant("dev-a"), &task, handoff)).await.unwrap());
    by_lead.id = ants_proto::Uuid::now_v7();
    applied(asker.ask(&by_lead).await.unwrap());
    let closed = stores.task(&task).await.unwrap().unwrap().task;
    assert_eq!(closed.state, TaskState::Done);
    assert_eq!(closed.reason, Some(format!("override: result pull request {PR} not landed; carried by #9")));
    assert_eq!(closed.result_responsibility.unwrap().handoff, Some(successor.clone()));
    let early = super::refusal(asker.ask(&change(&human(), &successor, done("early"))).await.unwrap());
    assert!(matches!(early, TaskRefusal::Invalid { why } if why.contains("still live")));
    let abandon = TaskChange::ResultResponsibility {
        url: PR.to_owned(),
        action: ants_proto::ResultAction::Abandon { reason: "explicit abandonment".to_owned() },
    };
    applied(asker.ask(&change(&human(), &successor, abandon)).await.unwrap());
    applied(asker.ask(&change(&human(), &successor, done("explicitly abandoned"))).await.unwrap());

    let (task, _) = linking(&asker, &stores, "Closed by a human", &[(PR, None)]).await;
    let (target, _) = linking(&asker, &stores, "Human successor", &[(PR, None)]).await;
    applied(
        asker
            .ask(&change(
                &human(),
                &task,
                TaskChange::ResultResponsibility {
                    url: PR.to_owned(),
                    action: ants_proto::ResultAction::Handoff { task: target },
                },
            ))
            .await
            .unwrap(),
    );
    applied(asker.ask(&change(&human(), &task, done("abandoned PR"))).await.unwrap());
    let closed = stores.task(&task).await.unwrap().unwrap().task;
    assert_eq!(closed.reason, Some(format!("override: result pull request {PR} not landed; abandoned PR")));
}

#[tokio::test]
async fn done_closes_as_ever_when_the_latest_pull_request_landed_or_there_is_none_or_it_fails() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let other = "https://hub.example/quang/ants#8";

    let (landed, fence) = linking(&asker, &stores, "Landed", &[(PR, Some("f00dcafe"))]).await;
    applied(asker.ask(&under(&landed, done("merged"), fence)).await.unwrap());
    assert_eq!(stores.task(&landed).await.unwrap().unwrap().task.reason, Some("merged".to_owned()));

    let (carried, fence) = linking(&asker, &stores, "Carried", &[(PR, None), (other, Some("f00dcafe"))]).await;
    applied(asker.ask(&under(&carried, done("carried by #8"), fence)).await.unwrap());

    let (follow_up, fence) = linking(&asker, &stores, "Follow-up", &[(PR, Some("f00dcafe")), (other, None)]).await;
    let refusal = super::refusal(asker.ask(&under(&follow_up, done("one more"), fence)).await.unwrap());
    assert_eq!(refusal, TaskRefusal::ResultUnlanded { task: follow_up.clone(), url: other.to_owned() });

    let (plain, fence) = linking(&asker, &stores, "No pull request", &[]).await;
    applied(asker.ask(&under(&plain, done("done elsewhere"), fence)).await.unwrap());

    let (failed, fence) = linking(&asker, &stores, "Abandoned", &[(PR, None)]).await;
    let failure = TaskChange::closed(Resolution::Failed, "closed", None);
    applied(asker.ask(&under(&failed, failure, fence)).await.unwrap());
}

#[tokio::test]
async fn handoff_replay_holds_and_successors_keep_ownership() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (original, _) = linking(&asker, &stores, "Original", &[(PR, None)]).await;
    let (successor, _) = linking(&asker, &stores, "Successor", &[(PR, None)]).await;
    let (last, _) = linking(&asker, &stores, "Last", &[(PR, None)]).await;
    let (plain, _) = linking(&asker, &stores, "No result", &[]).await;
    let (unassigned, _) =
        applied(asker.ask(&create(&human(), "No owner", |draft| draft.assignee = None)).await.unwrap());
    applied(asker.ask(&change(&human(), &unassigned, pull(PR, None))).await.unwrap());
    let handoff = |target: &TaskId| TaskChange::ResultResponsibility {
        url: PR.to_owned(),
        action: ants_proto::ResultAction::Handoff { task: target.clone() },
    };
    for target in [&plain, &unassigned] {
        let refusal = super::refusal(asker.ask(&change(&human(), &original, handoff(target))).await.unwrap());
        assert!(
            matches!(refusal, TaskRefusal::Invalid { why } if why.contains("named owner") && why.contains("same latest"))
        );
    }

    let request = change(&human(), &original, handoff(&successor));
    applied(asker.ask(&request).await.unwrap());
    assert_eq!(
        applied(asker.ask(&request).await.unwrap()),
        (original.clone(), stores.task(&original).await.unwrap().unwrap().last)
    );
    let cycle = super::refusal(asker.ask(&change(&human(), &successor, handoff(&original))).await.unwrap());
    assert!(matches!(cycle, TaskRefusal::Invalid { why } if why.contains("cycle")));
    let hold = TaskChange::ResultResponsibility {
        url: PR.to_owned(),
        action: ants_proto::ResultAction::Hold {
            reason: "after parent lands".to_owned(),
            until: Utc::now() + chrono::TimeDelta::hours(1),
        },
    };
    applied(asker.ask(&change(&human(), &successor, hold)).await.unwrap());
    let current = stores.task(&successor).await.unwrap().unwrap().task;
    assert!(current.result_responsibility().unwrap().hold.is_some());
    applied(asker.ask(&change(&human(), &original, done("handoff"))).await.unwrap());
    let early = super::refusal(asker.ask(&change(&human(), &successor, done("early"))).await.unwrap());
    assert!(matches!(early, TaskRefusal::Invalid { why } if why.contains("still live")));
    applied(asker.ask(&change(&human(), &successor, handoff(&last))).await.unwrap());
    applied(asker.ask(&change(&human(), &successor, done("onward"))).await.unwrap());
    let closed = stores.task(&successor).await.unwrap().unwrap().task;
    assert!(closed.result_responsibility().unwrap().hold.is_some());
    assert_eq!(closed.result_responsibility().unwrap().handoff, Some(last));
}

#[tokio::test]
async fn incoming_results_survive_new_links_failures_and_replay_until_onward_handoff() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let second = "https://hub.example/quang/ants#8";
    let newest = "https://hub.example/quang/ants#9";
    let (a, _) = linking(&asker, &stores, "A", &[(PR, None)]).await;
    let (b, fence) = linking(&asker, &stores, "B", &[(PR, None)]).await;
    let (c, _) = linking(&asker, &stores, "C", &[(second, None)]).await;
    let (d, _) = linking(&asker, &stores, "D", &[(PR, None)]).await;
    let (e, _) = linking(&asker, &stores, "E", &[(second, None)]).await;
    let handoff = |url: &str, target: &TaskId| TaskChange::ResultResponsibility {
        url: url.to_owned(),
        action: ants_proto::ResultAction::Handoff { task: target.clone() },
    };
    applied(asker.ask(&change(&human(), &a, handoff(PR, &b))).await.unwrap());
    applied(asker.ask(&change(&human(), &a, done("handoff"))).await.unwrap());
    applied(asker.ask(&under(&b, pull(second, None), fence)).await.unwrap());
    applied(asker.ask(&change(&human(), &c, handoff(second, &b))).await.unwrap());
    applied(asker.ask(&change(&human(), &c, done("handoff"))).await.unwrap());
    applied(asker.ask(&under(&b, pull(newest, Some("f00dcafe")), fence)).await.unwrap());
    for (url, merged) in [(newest, Some("f00dcafe")), (second, None), (PR, None)] {
        let TaskChange::Linked { link } = pull(url, merged) else { unreachable!() };
        applied(asker.ask(&under(&b, TaskChange::Unlinked { link }, fence)).await.unwrap());
    }
    let failure = TaskChange::closed(Resolution::Failed, "ordinary failure", None);
    let refused = super::refusal(asker.ask(&under(&b, failure.clone(), fence)).await.unwrap());
    assert!(matches!(refused, TaskRefusal::Invalid { why } if why.contains(PR)));
    let refused = super::refusal(asker.ask(&under(&b, done("merged latest"), fence)).await.unwrap());
    assert!(matches!(refused, TaskRefusal::Invalid { why } if why.contains(PR)));
    let onward = change(&human(), &b, handoff(PR, &d));
    applied(asker.ask(&onward).await.unwrap());
    assert_eq!(applied(asker.ask(&onward).await.unwrap()).0, b);
    let refused = super::refusal(asker.ask(&under(&b, failure.clone(), fence)).await.unwrap());
    assert!(matches!(refused, TaskRefusal::Invalid { why } if why.contains(second)));
    applied(asker.ask(&change(&human(), &b, handoff(second, &e))).await.unwrap());
    applied(asker.ask(&under(&b, failure, fence)).await.unwrap());
    let stored = stores.task(&b).await.unwrap().unwrap().task;
    assert_eq!(stored.state, TaskState::Failed);
    assert_eq!(stored.result_for(PR).unwrap().handoff, Some(d));
    assert_eq!(stored.result_for(second).unwrap().handoff, Some(e));

    let (source, _) = linking(&asker, &stores, "Source", &[(PR, None)]).await;
    let (target, target_fence) = linking(&asker, &stores, "Target", &[(PR, None)]).await;
    applied(asker.ask(&change(&human(), &source, handoff(PR, &target))).await.unwrap());
    applied(asker.ask(&change(&human(), &source, done("handoff"))).await.unwrap());
    let TaskChange::Linked { link } = pull(PR, None) else { unreachable!() };
    applied(asker.ask(&under(&target, TaskChange::Unlinked { link }, target_fence)).await.unwrap());
    let abandon = TaskChange::ResultResponsibility {
        url: PR.to_owned(),
        action: ants_proto::ResultAction::Abandon { reason: "explicitly abandoned".to_owned() },
    };
    applied(asker.ask(&change(&human(), &target, abandon)).await.unwrap());
    applied(
        asker.ask(&under(&target, TaskChange::closed(Resolution::Failed, "failed", None), target_fence)).await.unwrap(),
    );
}
