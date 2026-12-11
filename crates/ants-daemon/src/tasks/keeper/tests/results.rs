//! The keeper's rule for a result pull request: a close as done of a task whose latest linked pull request recorded no
//! merge is refused for an ant that manages no board, after the trail rule and the checks of the reason, and a lead's
//! or a human's goes through with its reason marked as an override; a merge recorded on the latest pull request, one
//! that carried the commits of an earlier one, a close as failed and a task with no pull request close as ever.

use ants_proto::{Link, MergedPull};

use super::*;

const PR: &str = "https://hub.example/quang/ants#7";

fn pull(url: &str, merged: Option<&str>) -> TaskChange {
    let merged = merged.map(|merge| MergedPull { head: None, merge: Some(merge.to_owned()) });
    TaskChange::Linked { link: Link::PullRequest { url: url.to_owned(), number: None, merged } }
}

fn done(reason: &str) -> TaskChange {
    TaskChange::Closed { resolution: Resolution::Done, reason: reason.to_owned(), verdict: None }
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
    applied(asker.ask(&by_lead).await.unwrap());
    let closed = stores.task(&task).await.unwrap().unwrap().task;
    assert_eq!(closed.state, TaskState::Done);
    assert_eq!(closed.reason, Some(format!("override: result pull request {PR} not landed; carried by #9")));

    let (task, _) = linking(&asker, &stores, "Closed by a human", &[(PR, None)]).await;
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
    let failure = TaskChange::Closed { resolution: Resolution::Failed, reason: "closed".to_owned(), verdict: None };
    applied(asker.ask(&under(&failed, failure, fence)).await.unwrap());
}
