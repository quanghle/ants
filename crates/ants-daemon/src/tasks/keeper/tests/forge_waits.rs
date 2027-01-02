//! Tests of the keeper's waits on the forge, read from the bucket `ants_forge_state` (docs/design/forge-waits.md): a wait
//! made after its event, one parked while the forge puts its keys again, a keeper restarted, a restore that moves a
//! pull request's state backwards and leaves keys of its lost source, a check run still in the forge's outbox, a pull
//! request merged that closes the task linked to it, one that is the result of several tasks closing each as it lands
//! and waking each as it closes unlanded, a review on the forge that closes its review task, a review left on the open
//! pull request when one linked after it closed unlanded or the forge does not know, one it has yet to publish waited
//! for, and what the doctor reads of them: the newest announcement and how old it is, and the tasks parked on the
//! forge; and links to its pull requests made before it announced itself, stored again as it names them with their
//! merges recorded.

use std::time::Duration;

use ants_client::tasks::StoredTask;
use ants_proto::{
    FORGE_STATE_BUCKET, Link, MergedPull, ReviewRule, ReviewVerdict, Task, TaskKind, WaitKind, WaitOutcome, WaitSpec,
};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

use super::*;
use crate::hub::{Finding, Object, Problem};

const BASE: &str = "https://hub.example";

fn enforced_author() -> Option<NatsServer> {
    let rights = ants_proto::Permissions::for_user(&p("dev-b"), ants_proto::Role::Ant);
    NatsServer::start_with(|_| {
        format!(
            r#"authorization {{
                users: [
                    {{ user: "setup", password: "setup" }},
                    {{ user: "dev-b", password: "dev-b", permissions: {{ publish: {:?}, subscribe: {:?} }} }}
                ]
            }}
            no_auth_user: setup
            "#,
            rights.publish, rights.subscribe
        )
    })
}

/// Make the bucket, as `ants init` does.
async fn with_forge_state(js: &jetstream::Context) {
    crate::hub::apply(js, &Finding { object: Object::ForgeState, problem: Problem::Missing }).await.unwrap();
    crate::hub::apply(js, &Finding { object: Object::ForgeCursors, problem: Problem::Missing }).await.unwrap();
}

async fn put(js: &jetstream::Context, key: &str, value: &Value) {
    let subject = format!("$KV.{FORGE_STATE_BUCKET}.{key}");
    js.publish(subject, serde_json::to_vec(value).unwrap().into()).await.unwrap().await.unwrap();
}

async fn policy(stores: &Stores, rules: &[(&str, &str)]) {
    let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews = rules
        .iter()
        .map(|(aspect, reviewer)| ReviewRule {
            aspect: (*aspect).to_owned(),
            by: Assignee::Ant { ant: p(reviewer) },
            alternate: None,
        })
        .collect();
    stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
}

fn standing_pull(number: u64, head: &str, requests: &[(&str, &str)]) -> Value {
    let reviews =
        requests.iter().map(|(who, sha)| json!({"reviewer":who,"verdict":"changes","sha":sha})).collect::<Vec<_>>();
    let mut pull = pull_value("s1", number, "open", &[], json!(reviews));
    pull["head"] = json!(head);
    pull["review_status"] =
        json!({"head":head,"draft":false,"approval_blocked":true,"approved":false,"changes_requested":true});
    pull
}

#[tokio::test]
async fn standing_reviewers_are_asked_once_and_count_after_policy_approves() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Answer blocking reviewers").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let h1 = "1111111111111111111111111111111111111111";
    let h2 = "2222222222222222222222222222222222222222";
    let h3 = "3333333333333333333333333333333333333333";
    announce(&colony.js, "s1", Utc::now()).await;
    let mut pull = standing_pull(443, h2, &[("quang/boss", h1), ("quang/dev-c", h1), ("quang/other", h2)]);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(h2)).await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 3);
    let standing = children.iter().filter(|r| r.review.as_ref().unwrap().standing.is_some()).collect::<Vec<_>>();
    assert_eq!(standing.len(), 2);
    assert_eq!(colony.task_now(&task).await.wait.unwrap().standing.len(), 2);
    colony.restart().await;
    colony.keeper.repair().await.unwrap();
    assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 3);
    let policy = children.iter().find(|r| r.review.as_ref().unwrap().standing.is_none()).unwrap();
    let close = TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve));
    applied(Some(colony.keeper.answer(&change(&ant("dev-a"), &policy.id, close)).await.unwrap()));
    let children = colony.stores.descendants(&task).await.unwrap();
    let board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    assert!(crate::tasks::reviews::verdict_for(&colony.task_now(&task).await, &children, &board.reviews).is_none());
    for child in standing {
        let close = TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve));
        let who = child.assignee.as_ref().unwrap();
        let who = match who {
            Assignee::Ant { ant } => Requester::Ant(ant.clone()),
            Assignee::Human { human } => Requester::Human(human.clone()),
            _ => unreachable!(),
        };
        applied(Some(colony.keeper.answer(&change(&who, &child.id, close)).await.unwrap()));
    }

    let children = colony.stores.descendants(&task).await.unwrap();
    assert!(crate::tasks::reviews::verdict_for(&colony.task_now(&task).await, &children, &board.reviews).is_some());
    let mut pull = standing_pull(443, h3, &[("quang/boss", h2), ("quang/dev-c", h2)]);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(h3)).await;
    let again = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(again.len(), 3);
    assert!(
        again
            .iter()
            .filter(|r| r.review.as_ref().unwrap().standing.is_some())
            .all(|r| r.state == TaskState::Open && r.review.as_ref().unwrap().head.as_deref() == Some(h3))
    );
}

#[tokio::test]
async fn standing_reviewer_unavailable_is_reported_without_stopping_policy() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Report a blocking reviewer").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let head = "2222222222222222222222222222222222222222";
    let old = "1111111111111111111111111111111111111111";
    announce(&colony.js, "s1", Utc::now()).await;
    put(
        &colony.js,
        "pull.quang.ants.443",
        &standing_pull(443, head, &[("quang/boss", old), ("foreign/dev-c", old), ("quang/dev-c", "abc")]),
    )
    .await;
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    let waiting = colony.task_now(&task).await;
    let wait = waiting.wait.unwrap();
    assert!(wait.standing.is_empty());
    assert_eq!(wait.gaps.len(), 3);
    assert!(wait.gaps.iter().any(|gap| matches!(gap, ants_proto::ReviewGap::Reviewer { reviewer, reason } if reviewer.to_string() == "quang/boss" && reason.contains("last pusher"))));
    assert!(wait.gaps.iter().any(|gap| matches!(gap, ants_proto::ReviewGap::Reviewer { reviewer, reason } if reviewer.to_string() == "foreign/dev-c" && reason.contains("foreign"))));
    assert!(
        wait.gaps
            .iter()
            .any(|gap| matches!(gap, ants_proto::ReviewGap::Reviewer { reason, .. } if reason.contains("unknown")))
    );
    assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 1);
    let blockers =
        crate::tasks::keeper::forge::first_review::store::projections(&colony.stores, None, Some(&task)).await.unwrap();
    assert!(blockers.iter().any(|blocker| blocker.cause_code == "reviewer_unavailable"
        && blocker.cause.contains("quang/boss")
        && blocker.cause.contains("foreign/dev-c")));
}

#[tokio::test]
async fn standing_reviewer_gaps_keep_old_requests_and_replace_current_requests_in_the_wake() {
    for (current, older) in [("foreign/dev-c", "quang/other"), ("quang/other", "foreign/dev-c")] {
        let Some(server) = NatsServer::start() else { return };
        let colony = Colony::start(&server).await;
        policy(&colony.stores, &[("code", "dev-a")]).await;
        let (task, fence) = colony.task("Gap then current changes").await;
        colony.link(&task, fence, &pull_url(443)).await;
        announce(&colony.js, "s1", Utc::now()).await;
        probe_pull(&colony, &[(current, "changes", H1), (older, "changes", H1)], "open").await;
        colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
        let wait = colony.task_now(&task).await.wait.unwrap();
        assert!(wait.standing.is_empty());
        assert_eq!(wait.gaps.len(), 2);
        let gap = |who: &str| {
            wait.gaps
                .iter()
                .find_map(|gap| match gap {
                    ants_proto::ReviewGap::Reviewer { reviewer, reason } if reviewer.to_string() == who => {
                        Some(reason.clone())
                    }
                    _ => None,
                })
                .unwrap()
        };
        let current_gap = gap(current);
        let older_gap = gap(older);
        if current == "foreign/dev-c" {
            assert!(current_gap.contains("foreign reviewer"), "{current_gap}");
        } else {
            assert!(current_gap.contains("last pusher"), "{current_gap}");
        }
        assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 1);

        probe_pull(&colony, &[(current, "changes", H2), (older, "changes", H1)], "open").await;
        colony.judged().await;
        let mut wait = change(
            &ant("dev-b"),
            &task,
            TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("done".into()), answered_by: None },
        );
        wait.fence = Some(fence);
        applied(Some(colony.keeper.answer(&wait).await.unwrap()));
        let output = colony.fired(&task).await.1;
        let current_line =
            format!("reviewer {current}: asked for changes at this head: answer them and push a new head");
        let older_line = format!("reviewer {older}: {older_gap}");
        assert!(output.lines().any(|line| line == current_line), "{output}");
        assert!(output.lines().any(|line| line == older_line), "{output}");
        for who in [current, older] {
            assert_eq!(
                output.lines().filter(|line| line.starts_with(&format!("reviewer {who}:"))).count(),
                1,
                "{output}"
            );
        }
        assert!(!output.contains(&current_gap), "{output}");
        assert!(output.contains("forge record covers"), "{output}");
        assert!(output.ends_with("\ndone"), "{output}");
        assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn standing_policy_reviewer_gets_one_child() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "boss")]).await;
    let (task, fence) = colony.task("Policy reviewer also blocks").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let head = "2222222222222222222222222222222222222222";
    let old = "1111111111111111111111111111111111111111";
    announce(&colony.js, "s1", Utc::now()).await;
    let mut pull = standing_pull(443, head, &[("quang/boss", old)]);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].assignee, Some(Assignee::Ant { ant: p("boss") }));
    assert!(children[0].review.as_ref().unwrap().standing.is_none());
    assert!(colony.task_now(&task).await.wait.unwrap().standing.is_empty());
}

#[tokio::test]
async fn standing_wake_names_policy_approval_unknowns_and_coverage() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Wake evidence").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let head = "2222222222222222222222222222222222222222";
    let old = "1111111111111111111111111111111111111111";
    announce(&colony.js, "s1", Utc::now()).await;
    let mut pull = standing_pull(443, head, &[("quang/dev-a", old), ("quang/dev-c", "abc")]);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    let policy = colony.stores.descendants(&task).await.unwrap().remove(0);
    let close = TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve));
    applied(Some(colony.keeper.answer(&change(&ant("dev-a"), &policy.id, close)).await.unwrap()));
    let mut wait = change(
        &ant("dev-b"),
        &task,
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("done".into()), answered_by: None },
    );
    wait.fence = Some(fence);
    applied(Some(colony.keeper.answer(&wait).await.unwrap()));
    let output = colony.fired(&task).await.1;
    assert!(
        output.contains("quang/dev-a: approved on the board only: post the verdict on the pull request"),
        "{output}"
    );
    assert!(!output.contains("quang/dev-a: not asked"), "{output}");
    assert!(output.contains("quang/dev-c: unknown"), "{output}");
    assert!(output.contains("forge record covers"), "{output}");
}

async fn standing_same_head_wake(during: bool, replaced: bool) {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a"), ("design", "dev-d")]).await;
    let (task, fence) = colony.task("Changes at the head").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    let requests = if during { &[][..] } else { &[("quang/dev-c", "changes", H2), ("quang/boss", "changes", H2)][..] };
    probe_pull(&colony, requests, "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    if during {
        probe_pull(&colony, &[("quang/dev-c", "changes", H2)], "open").await;
        colony.judged().await;
    }
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 2, "a request at the head asks no re-review");
    assert!(children.iter().all(|child| child.review.as_ref().unwrap().standing.is_none()));
    assert!(colony.task_now(&task).await.wait.unwrap().standing.is_empty());
    let assignees = children.iter().map(|child| child.assignee.as_ref().unwrap().clone()).collect::<Vec<_>>();
    assert!(assignees.contains(&Assignee::Ant { ant: p("dev-a") }));
    assert!(assignees.contains(&Assignee::Ant { ant: p("dev-d") }));
    for child in &children {
        let Assignee::Ant { ant } = child.assignee.as_ref().unwrap() else { panic!("unassigned policy review") };
        let close = TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve));
        applied(Some(colony.keeper.answer(&change(&Requester::Ant(ant.clone()), &child.id, close)).await.unwrap()));
    }
    let board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    let children = colony.stores.descendants(&task).await.unwrap();
    let verdict = crate::tasks::reviews::verdict_for(&colony.task_now(&task).await, &children, &board.reviews).unwrap();
    if replaced {
        probe_pull(&colony, &[("quang/dev-c", "approve", H2)], "open").await;
        colony.judged().await;
    }
    let mut wait = change(
        &ant("dev-b"),
        &task,
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some(verdict), answered_by: None },
    );
    wait.fence = Some(fence);
    applied(Some(colony.keeper.answer(&wait).await.unwrap()));
    let output = colony.fired(&task).await.1;
    assert!(output.contains("dev-a: approve"), "{output}");
    assert!(output.contains("dev-d: approve"), "{output}");
    assert!(output.contains("forge record covers"), "{output}");
    if replaced {
        assert!(!output.contains("quang/dev-c"), "{output}");
    } else {
        assert!(
            output.contains("quang/dev-c: asked for changes at this head: answer them and push a new head"),
            "{output}"
        );
        assert!(!output.contains("quang/dev-c: not asked"), "{output}");
        if !during {
            assert!(
                output.contains("reviewer quang/boss: asked for changes at this head: answer them and push a new head"),
                "{output}"
            );
        }
    }
    assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 2, "a re-review was created");
}

#[tokio::test]
async fn standing_wake_names_an_outside_request_at_the_head_before_the_wait() {
    standing_same_head_wake(false, false).await;
}

#[tokio::test]
async fn standing_wake_names_an_outside_request_at_the_head_during_the_wait() {
    standing_same_head_wake(true, false).await;
}

#[tokio::test]
async fn standing_wake_omits_an_outside_request_at_the_head_replaced_by_an_approval() {
    standing_same_head_wake(true, true).await;
}

#[tokio::test]
async fn standing_wake_names_a_policy_board_approval_for_a_request_at_the_head() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Policy reviewer asked for changes at the head").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-a", "changes", H2)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 1);
    let close = TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve));
    applied(Some(colony.keeper.answer(&change(&ant("dev-a"), &children[0].id, close)).await.unwrap()));
    let mut wait = change(
        &ant("dev-b"),
        &task,
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("done".into()), answered_by: None },
    );
    wait.fence = Some(fence);
    applied(Some(colony.keeper.answer(&wait).await.unwrap()));
    let output = colony.fired(&task).await.1;
    assert!(
        output.contains("quang/dev-a: approved on the board only: post the verdict on the pull request"),
        "{output}"
    );
    assert!(!output.contains("asked for changes at this head"), "{output}");
}

async fn standing_unaskable_wake(current: bool) {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("An unaskable reviewer answers").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    let reviewers = ["foreign/dev-c", "quang/boss"];
    let mut pull = standing_pull(443, H2, &[(reviewers[0], H1), (reviewers[1], H1), ("foreign/dev-d", H1)]);
    pull["last_pusher"] = json!("quang/boss");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let gaps = colony.task_now(&task).await.wait.unwrap().gaps;
    assert_eq!(gaps.len(), 3, "{gaps:?}");
    for reviewer in reviewers {
        assert!(gaps.iter().any(|gap| matches!(gap, ants_proto::ReviewGap::Reviewer { reviewer: member, .. } if member.to_string() == reviewer)), "{gaps:?}");
    }
    assert!(gaps.iter().any(|gap| matches!(gap, ants_proto::ReviewGap::Reviewer { reviewer, reason } if reviewer.to_string() == "foreign/dev-c" && reason.contains("foreign reviewer"))), "{gaps:?}");
    assert!(gaps.iter().any(|gap| matches!(gap, ants_proto::ReviewGap::Reviewer { reviewer, reason } if reviewer.to_string() == "quang/boss" && reason.contains("last pusher"))), "{gaps:?}");
    if current {
        let mut pull = standing_pull(443, H2, &[(reviewers[0], H2), (reviewers[1], H2), ("foreign/dev-d", H1)]);
        pull["last_pusher"] = json!("quang/boss");
        put(&colony.js, "pull.quang.ants.443", &pull).await;
        colony.judged().await;
    }
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 1, "an unaskable reviewer gets no re-review");
    assert!(children[0].review.as_ref().unwrap().standing.is_none());
    assert!(colony.task_now(&task).await.wait.unwrap().standing.is_empty());
    let close = TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve));
    applied(Some(colony.keeper.answer(&change(&ant("dev-a"), &children[0].id, close)).await.unwrap()));
    let mut wait = change(
        &ant("dev-b"),
        &task,
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("done".into()), answered_by: None },
    );
    wait.fence = Some(fence);
    applied(Some(colony.keeper.answer(&wait).await.unwrap()));
    let output = colony.fired(&task).await.1;
    let lines = output.lines().collect::<Vec<_>>();
    let gap_order = gaps.iter().filter_map(|gap| match gap {
        ants_proto::ReviewGap::Reviewer { reviewer, .. } => Some(reviewer.to_string()),
        ants_proto::ReviewGap::Aspect { .. } => None,
    });
    let output_order = lines
        .iter()
        .filter_map(|line| line.strip_prefix("reviewer ")?.split_once(':').map(|(reviewer, _)| reviewer))
        .collect::<Vec<_>>();
    assert_eq!(output_order, gap_order.collect::<Vec<_>>(), "{output}");
    for reviewer in reviewers {
        let prefix = format!("reviewer {reviewer}:");
        assert_eq!(lines.iter().filter(|line| line.starts_with(&prefix)).count(), 1, "{output}");
        if current {
            assert!(
                output.contains(&format!("{prefix} asked for changes at this head: answer them and push a new head")),
                "{output}"
            );
            assert!(!output.contains("foreign reviewer: ask foreign/dev-c"), "{output}");
            assert!(!output.contains("last pusher boss"), "{output}");
        } else {
            assert!(output.contains("foreign reviewer: ask foreign/dev-c"), "{output}");
            assert!(output.contains("last pusher boss"), "{output}");
        }
    }
    assert!(output.contains("reviewer foreign/dev-d: foreign reviewer"), "{output}");
    assert_eq!(lines.iter().filter(|line| line.starts_with("forge record covers")).count(), 1, "{output}");
    assert!(lines.iter().position(|line| line.starts_with("forge record covers")).unwrap() > 2, "{output}");
    assert!(!output.contains("ready to merge"), "{output}");
}

#[tokio::test]
async fn standing_wake_replaces_gaps_for_unaskable_reviewers_asking_at_the_head_during_the_wait() {
    standing_unaskable_wake(true).await;
}

#[tokio::test]
async fn standing_wake_keeps_gaps_for_unaskable_reviewers_whose_requests_remain_at_an_older_head() {
    standing_unaskable_wake(false).await;
}

async fn standing_unaskable_gap_wake(record: &str) {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("An unaskable reviewer's old gap").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    let old = [("foreign/dev-c", "changes", H1), ("foreign/dev-d", "changes", H1)];
    probe_pull(&colony, &old, "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let wait = colony.task_now(&task).await.wait.unwrap();
    let gap = |who: &str| {
        wait.gaps
            .iter()
            .find_map(|gap| match gap {
                ants_proto::ReviewGap::Reviewer { reviewer, reason } if reviewer.to_string() == who => {
                    Some(format!("reviewer {who}: {reason}"))
                }
                _ => None,
            })
            .unwrap()
    };
    let resolved = gap("foreign/dev-c");
    let standing = gap("foreign/dev-d");
    assert!(resolved.contains("foreign reviewer: ask foreign/dev-c"), "{resolved}");
    assert_eq!(wait.gaps.len(), 2);
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    match record {
        "approve" | "same origin case" | "other origin" => {
            let mut pull = standing_pull(443, H2, &[("foreign/dev-d", H1)]);
            pull["last_pusher"] = json!("quang/other");
            pull["reviews"]
                .as_array_mut()
                .unwrap()
                .push(json!({"reviewer":"foreign/dev-c","verdict":"approve","sha":H2}));
            let base = match record {
                "same origin case" => "https://HUB.EXAMPLE",
                "other origin" => "https://other.example",
                _ => BASE,
            };
            if base != BASE {
                pull["base_url"] = json!(base);
                pull["url"] = json!(format!("{base}/quang/ants#443"));
            }
            put(&colony.js, "pull.quang.ants.443", &pull).await;
        }
        "dismiss" => probe_pull(&colony, &[old[1]], "open").await,
        "missing" => {
            colony.js.get_key_value(FORGE_STATE_BUCKET).await.unwrap().purge("pull.quang.ants.443").await.unwrap();
        }
        "other head" => {
            let mut pull = standing_pull(443, H1, &[("foreign/dev-c", H1), ("foreign/dev-d", H1)]);
            pull["last_pusher"] = json!("quang/other");
            put(&colony.js, "pull.quang.ants.443", &pull).await;
        }
        "stale source" => {
            let mut pull = standing_pull(443, H2, &[("foreign/dev-c", H1), ("foreign/dev-d", H1)]);
            pull["source"] = json!("s2");
            put(&colony.js, "pull.quang.ants.443", &pull).await;
        }
        "unknown head" => probe_pull(&colony, &[("foreign/dev-c", "changes", "abc"), old[1]], "open").await,
        _ => panic!("unexpected record {record}"),
    }
    let mut firing = change(
        &ant("dev-b"),
        &task,
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("done".into()), answered_by: None },
    );
    firing.fence = Some(fence);
    applied(Some(colony.keeper.answer(&firing).await.unwrap()));
    let output = colony.fired(&task).await.1;
    let lines = output.lines().collect::<Vec<_>>();
    if matches!(record, "approve" | "dismiss" | "same origin case") {
        assert!(!lines.iter().any(|line| line.starts_with("reviewer foreign/dev-c:")), "{output}");
        assert!(output.contains("forge record covers"), "{output}");
    } else {
        assert_eq!(lines.iter().filter(|line| **line == resolved.as_str()).count(), 1, "{output}");
        if record == "unknown head" {
            assert!(output.contains("forge record covers"), "{output}");
        } else {
            assert!(output.contains("blocking reviewers unknown"), "{output}");
            if record == "other origin" {
                assert!(output.contains("the forge record is from another origin"), "{output}");
            }
        }
    }
    assert_eq!(lines.iter().filter(|line| **line == standing.as_str()).count(), 1, "{output}");
    assert!(output.ends_with("\ndone"), "{output}");
    assert_eq!(colony.task_now(&task).await.wait.unwrap().gaps, wait.gaps);
}

#[tokio::test]
async fn standing_wake_omits_an_unaskable_reviewer_who_approves_during_the_wait() {
    standing_unaskable_gap_wake("approve").await;
}

#[tokio::test]
async fn standing_wake_omits_an_unaskable_reviewer_whose_request_is_dismissed_during_the_wait() {
    standing_unaskable_gap_wake("dismiss").await;
}

#[tokio::test]
async fn standing_wake_keeps_unaskable_reviewer_gaps_when_the_forge_record_is_missing() {
    standing_unaskable_gap_wake("missing").await;
}

#[tokio::test]
async fn standing_wake_keeps_unaskable_reviewer_gaps_when_the_forge_record_is_at_another_head() {
    standing_unaskable_gap_wake("other head").await;
}

#[tokio::test]
async fn standing_wake_keeps_unaskable_reviewer_gaps_when_the_forge_record_is_from_a_stale_source() {
    standing_unaskable_gap_wake("stale source").await;
}

#[tokio::test]
async fn standing_wake_keeps_unaskable_reviewer_gaps_when_the_forge_record_is_from_another_origin() {
    standing_unaskable_gap_wake("other origin").await;
}

#[tokio::test]
async fn standing_wake_accepts_fresh_evidence_when_the_forge_record_origin_differs_only_in_case() {
    standing_unaskable_gap_wake("same origin case").await;
}

#[tokio::test]
async fn standing_wake_keeps_an_unaskable_reviewer_gap_when_its_head_is_unknown() {
    standing_unaskable_gap_wake("unknown head").await;
}

#[tokio::test]
async fn standing_wake_matches_an_unaskable_reviewer_gap_across_an_account_rename() {
    for (name, verdict, sha) in [
        ("foreign/dev-c", "changes", H1),
        ("elsewhere/dev-c", "changes", H1),
        ("foreign/dev-c", "changes", "abc"),
        ("elsewhere/dev-c", "approve", H2),
    ] {
        let Some(server) = NatsServer::start() else { return };
        let mut colony = Colony::start(&server).await;
        policy(&colony.stores, &[("code", "dev-a")]).await;
        let (task, fence) = colony.task("An unaskable reviewer renamed during the wait").await;
        colony.link(&task, fence, &pull_url(443)).await;
        announce(&colony.js, "s1", Utc::now()).await;
        probe_pull(&colony, &[("foreign/dev-c", "changes", H1)], "open").await;
        colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
        let wait = colony.task_now(&task).await.wait.unwrap();
        let reason = wait
            .gaps
            .iter()
            .find_map(|gap| match gap {
                ants_proto::ReviewGap::Reviewer { reviewer, reason } if reviewer.to_string() == "foreign/dev-c" => {
                    Some(reason.clone())
                }
                _ => None,
            })
            .unwrap();
        assert!(reason.contains("foreign reviewer: ask foreign/dev-c"), "{reason}");
        colony.judging.abort();
        let _ = (&mut colony.judging).await;
        put(&colony.js, "rename.foreign", &json!({"source":"s1","old":"foreign","new":"elsewhere"})).await;
        probe_pull(&colony, &[(name, verdict, sha)], "open").await;
        let mut firing = change(
            &ant("dev-b"),
            &task,
            TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("done".into()), answered_by: None },
        );
        firing.fence = Some(fence);
        applied(Some(colony.keeper.answer(&firing).await.unwrap()));
        let output = colony.fired(&task).await.1;
        let lines = output.lines().filter(|line| line.starts_with("reviewer ")).collect::<Vec<_>>();
        if verdict == "changes" {
            assert_eq!(lines, [format!("reviewer elsewhere/dev-c: {reason}")], "{output}");
        } else {
            assert!(lines.is_empty(), "{output}");
        }
        assert!(!output.contains("not asked"), "{output}");
        assert!(!output.contains("blocking review evidence unknown"), "{output}");
        assert!(output.contains("forge record covers"), "{output}");
    }
}

#[tokio::test]
async fn standing_wake_reports_missing_forge_evidence_without_a_listed_reviewer() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Unknown wake evidence").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let head = "2222222222222222222222222222222222222222";
    announce(&colony.js, "s1", colony.covered_just_after(&task).await - chrono::TimeDelta::seconds(1)).await;
    let mut pull = standing_pull(443, head, &[]);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    colony.js.get_key_value(FORGE_STATE_BUCKET).await.unwrap().purge("pull.quang.ants.443").await.unwrap();
    assert!(colony.task_now(&task).await.wait.unwrap().is_armed());
    let mut wait = change(
        &ant("dev-b"),
        &task,
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("done".into()), answered_by: None },
    );
    wait.fence = Some(fence);
    applied(Some(colony.keeper.answer(&wait).await.unwrap()));
    let output = colony.fired(&task).await.1;
    assert!(output.contains("blocking reviewers unknown"), "{output}");
}

#[tokio::test]
async fn standing_wake_has_no_forge_notice_for_external_pulls_with_or_without_an_announcement() {
    for url in ["https://github.com/acme/app/pull/7", "https://forgejo.example/acme/app/pulls/7"] {
        for announced in [false, true] {
            let Some(server) = NatsServer::start() else { return };
            let colony = Colony::start(&server).await;
            policy(&colony.stores, &[("code", "dev-a")]).await;
            let (task, fence) = colony.task("A pull request off the colony forge").await;
            colony.link(&task, fence, url).await;
            if announced {
                announce(&colony.js, "s1", Utc::now()).await;
            }
            colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
            let children = colony.stores.descendants(&task).await.unwrap();
            assert_eq!(children.len(), 1);
            assert_eq!(children[0].review.as_ref().unwrap().pull_request.as_deref(), Some(url));
            assert!(children[0].review.as_ref().unwrap().standing.is_none());
            let mut wait = change(
                &ant("dev-b"),
                &task,
                TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("done".into()), answered_by: None },
            );
            wait.fence = Some(fence);
            applied(Some(colony.keeper.answer(&wait).await.unwrap()));
            assert_eq!(colony.fired(&task).await.1, "done", "{url}, announced={announced}");
        }
    }
}

#[tokio::test]
async fn standing_wake_reports_the_colony_forge_announcement_missing_after_the_wait() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("The colony forge announcement goes missing").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    colony.js.get_key_value(FORGE_STATE_BUCKET).await.unwrap().purge("meta.s1").await.unwrap();
    let mut wait = change(
        &ant("dev-b"),
        &task,
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("done".into()), answered_by: None },
    );
    wait.fence = Some(fence);
    applied(Some(colony.keeper.answer(&wait).await.unwrap()));
    let output = colony.fired(&task).await.1;
    assert_eq!(
        output,
        format!("blocking reviewers unknown at {}: the forge announcement is missing\ndone", pull_url(443))
    );
}

#[tokio::test]
async fn standing_reviewer_late_evidence_is_asked_then_closed_on_dismissal() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Late blocking reviewer").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let head = "2222222222222222222222222222222222222222";
    let old = "1111111111111111111111111111111111111111";
    announce(&colony.js, "s1", Utc::now()).await;
    let mut pull = standing_pull(443, head, &[]);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 1);
    pull = standing_pull(443, head, &[("quang/boss", old)]);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.keeper.repair().await.unwrap();
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 2);
    let standing = children.iter().find(|child| child.review.as_ref().unwrap().standing.is_some()).unwrap();
    assert_eq!(standing.assignee, Some(Assignee::Ant { ant: p("boss") }));
    pull = standing_pull(443, head, &[]);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.keeper.repair().await.unwrap();
    let standing = colony
        .stores
        .descendants(&task)
        .await
        .unwrap()
        .into_iter()
        .find(|child| child.review.as_ref().unwrap().standing.is_some())
        .unwrap();
    assert!(standing.state.is_closed());
}

#[tokio::test]
async fn standing_reviewer_unasked_report_moves_with_the_round() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Move unavailable reviewers").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let old = "1111111111111111111111111111111111111111";
    let head = "2222222222222222222222222222222222222222";
    announce(&colony.js, "s1", Utc::now()).await;
    let mut pull = standing_pull(443, head, &[("foreign/dev-c", old)]);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    assert!(colony.first_review(&task).await["unasked"]["gaps"].to_string().contains("foreign/dev-c"));
    let mut pull = standing_pull(444, head, &[("foreign/dev-d", old)]);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.444", &pull).await;
    colony.link(&task, fence, &pull_url(444)).await;
    assert_eq!(
        crate::tasks::keeper::forge::review_target(&colony.stores.tasks, &colony.task_now(&task).await).await.unwrap(),
        Some(pull_url(444))
    );
    assert!(
        colony
            .task_now(&task)
            .await
            .wait
            .as_ref()
            .is_some_and(|w| w.is_armed() && w.review_target == Some(pull_url(443))),
        "{:?}",
        colony.task_now(&task).await.wait
    );
    let mut old_pull = standing_pull(443, head, &[("foreign/dev-c", old)]);
    old_pull["last_pusher"] = json!("quang/other");
    old_pull["state"] = json!("closed");
    put(&colony.js, "pull.quang.ants.443", &old_pull).await;
    colony.keeper.repair().await.unwrap();
    colony.judged().await;
    let unasked = colony.first_review(&task).await["unasked"].clone();
    assert_eq!(unasked["url"], pull_url(444), "{}", colony.first_review(&task).await);
    assert!(unasked["gaps"].to_string().contains("foreign/dev-d"), "{unasked}");
    assert!(!unasked["gaps"].to_string().contains("foreign/dev-c"), "{unasked}");
}

async fn missing(colony: &Colony, task: &TaskId, number: u64) -> Value {
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let mut value = pull_value("s1", number, "open", &[], json!([]));
    value["head"] = head.into();
    value["review_status"] = json!({"head":head,"draft":false,"approval_blocked":true,"approved":false,
        "changes_requested":false,"lost_approval":false,"approval_only":false});
    announce(&colony.js, "s1", colony.covered_just_after(task).await).await;
    put(&colony.js, &format!("pull.quang.ants.{number}"), &value).await;
    value
}

#[tokio::test]
async fn automatic_review_and_explicit_wait_share_children_in_either_order() {
    for explicit_first in [false, true] {
        let Some(server) = NatsServer::start() else { return };
        let mut colony = Colony::start(&server).await;
        policy(&colony.stores, &[("code", "dev-a"), ("design", "dev-c")]).await;
        let (task, fence) = colony.task("Share automatic and explicit review").await;
        colony.link(&task, fence, &pull_url(443)).await;
        if explicit_first {
            colony.judging.abort();
            let _ = (&mut colony.judging).await;
        }
        let value = missing(&colony, &task, 443).await;
        let head = value["head"].as_str().unwrap();
        if explicit_first {
            colony.park(&task, fence, WaitKind::Review, Some(head)).await;
            colony.restart().await;
        }
        colony.review_until(&task, 2, "covered").await;
        let first = colony.stores.descendants(&task).await.unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(
            first.iter().map(|r| r.review.as_ref().unwrap().aspect.as_str()).collect::<Vec<_>>(),
            ["code", "design"]
        );
        if !explicit_first {
            assert!(colony.task_now(&task).await.wait.is_none());
            colony.park(&task, fence, WaitKind::Review, Some(head)).await;
        }
        let wait = colony.task_now(&task).await.wait.unwrap();
        assert!(wait.is_armed());
        let children = colony.stores.descendants(&task).await.unwrap();
        assert_eq!(children.iter().map(|r| &r.id).collect::<Vec<_>>(), first.iter().map(|r| &r.id).collect::<Vec<_>>());
        assert!(children.iter().all(|r| r.review.as_ref().unwrap().round
            == first.iter().find(|old| old.id == r.id).unwrap().review.as_ref().unwrap().round));
        colony.restart().await;
        colony.judged().await;
        assert_eq!(colony.stores.descendants(&task).await.unwrap(), children);
        assert_eq!(colony.task_now(&task).await.wait.as_ref(), Some(&wait));
    }
}

#[tokio::test]
async fn automatic_review_reserves_retained_team_peers_before_named_rules_in_either_order() {
    for named_first in [false, true] {
        let Some(server) = NatsServer::start() else { return };
        let mut colony = Colony::start(&server).await;
        let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
        let team = ReviewRule { aspect: "code".into(), by: Assignee::Team { team: p("backend") }, alternate: None };
        board.reviews = vec![team];
        colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
        let (task, fence) = colony.task("Reserve an existing team peer").await;
        colony.link(&task, fence, &pull_url(443)).await;
        missing(&colony, &task, 443).await;
        colony.judged().await;
        let child = colony.stores.descendants(&task).await.unwrap().remove(0);
        assert_eq!(child.assignee, Some(Assignee::Ant { ant: p("dev-a") }));
        let named = ReviewRule { aspect: "design".into(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None };
        board.reviews =
            if named_first { vec![named, board.reviews.remove(0)] } else { vec![board.reviews.remove(0), named] };
        colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
        colony.restart().await;
        colony.judged().await;
        let record = colony.first_review(&task).await;
        assert_eq!(record["assessment"]["disposition"], "gap");
        assert!(record["dispatch_obstacles"]["design"]["reason"].as_str().unwrap().contains("distinct"), "{record}");
        assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn automatic_review_uses_the_pool_when_all_eligible_team_peers_have_dispatch_off() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".into(), by: Assignee::Team { team: p("backend") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let entries = bus::ensure_colony(&colony.js, ants_proto::COLONY_TTL).await.unwrap();
    let mut disabled = ants_test_support::colony_entry("dev-a", "m1");
    disabled.dispatch = Some(false);
    entries.put("dev-a", serde_json::to_vec(&disabled).unwrap().into()).await.unwrap();
    let (task, fence) = colony.task("Automatically pool a disabled reviewer").await;
    colony.link(&task, fence, &pull_url(443)).await;
    missing(&colony, &task, 443).await;
    colony.review_until(&task, 1, "covered").await;
    let child = colony.stores.descendants(&task).await.unwrap().pop().unwrap();
    assert!(child.assignee.is_none());
    assert!(child.area.is_none());
    assert_eq!(due_of(&colony.stores, "backend", &child.id).await, Some(DueReason::Pool));
    assert!(entry_of(&colony.stores, "dev-a", &child.id).await.is_none());
    assert!(colony.first_review(&task).await["dispatch_obstacles"].as_object().unwrap().is_empty());
}

#[tokio::test]
async fn a_live_reviewer_who_pushes_is_released_to_the_pool_when_no_peer_is_free() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let mut directory = forest();
    assert!(directory.add(&p("backend"), &p("dev-c")).unwrap());
    let last = colony.stores.teams.lookup_last(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().1;
    assert!(crate::teams::write(&colony.stores.teams, &directory, last).await.unwrap());
    dispatch(&colony, "dev-a", false).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".into(), by: Assignee::Team { team: p("backend") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (task, fence) = colony.task("Release a reviewer who pushes").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let old_head = "1111111111111111111111111111111111111111";
    let new_head = "2222222222222222222222222222222222222222";
    let mut pull = pull_value("s1", 443, "open", &[], json!([]));
    pull["head"] = json!(old_head);
    announce(&colony.js, "s1", colony.covered_just_after(&task).await).await;
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(old_head)).await;
    let review = colony.stores.descendants(&task).await.unwrap().pop().unwrap();
    assert_eq!(review.assignee, Some(Assignee::Ant { ant: p("dev-c") }));
    let start = change(&ant("dev-c"), &review.id, started("dev-c"));
    let (_, review_fence) = applied(Some(colony.keeper.answer(&start).await.unwrap()));
    assert_eq!(due_of(&colony.stores, "dev-c", &review.id).await, Some(DueReason::Running));

    pull["head"] = json!(new_head);
    pull["last_pusher"] = json!("quang/dev-c");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.keeper.repair().await.unwrap();
    colony.park(&task, fence, WaitKind::Review, Some(new_head)).await;
    let pooled = colony.task_now(&review.id).await;
    assert_eq!(pooled.id, review.id);
    assert_eq!(pooled.state, TaskState::Open);
    assert_eq!(pooled.assignee, None);
    assert_eq!(pooled.live_attempt(), None);
    assert_eq!(pooled.attempt.as_ref().unwrap().fence, review_fence);
    assert_eq!(pooled.attempt.as_ref().unwrap().ended.as_ref().unwrap().end, ants_proto::AttemptEnd::Released);
    assert_eq!(pooled.review.as_ref().unwrap().head.as_deref(), Some(new_head));
    assert!(pooled.reason.as_deref().is_some_and(|reason| reason.contains("last pusher")));
    let log = colony.stores.task(&review.id).await.unwrap().unwrap();
    assert!(log.events.iter().any(|(_, event)| matches!(&event.change, TaskChange::Released { to: None, reason }
        if reason.contains("last pusher"))));
    assert_eq!(due_of(&colony.stores, "backend", &review.id).await, Some(DueReason::Pool));
    assert!(entry_of(&colony.stores, "dev-c", &review.id).await.is_none());
    assert!(colony.task_now(&task).await.wait.unwrap().is_armed());
    colony.keeper.repair().await.unwrap();
    assert_eq!(colony.stores.task(&review.id).await.unwrap().unwrap().events.len(), log.events.len());
}

#[tokio::test]
async fn automatic_review_does_not_rewrite_same_head_for_timer_or_alias_and_wait_satisfies_it() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Keep one logical round").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let value = missing(&colony, &task, 443).await;
    let head = value["head"].as_str().unwrap();
    colony.judged().await;
    let child = colony.stores.descendants(&task).await.unwrap().remove(0);
    let before = colony.stores.task(&child.id).await.unwrap().unwrap().events.len();
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    assert_eq!(colony.stores.task(&child.id).await.unwrap().unwrap().events.len(), before);
    colony.park(&task, fence, WaitKind::Time, None).await;
    colony.judged().await;
    assert_eq!(colony.stores.task(&child.id).await.unwrap().unwrap().events.len(), before);
    assert!(ants_proto::same_review_pull(&pull_url(443), &format!("{BASE}/quang/ants/pulls/443")));
    let alias = format!("{BASE}/quang/ants/pulls/443");
    let change = TaskChange::ReviewAsked {
        head: Some(head.to_owned()),
        pull_request: Some(alias),
        reviewer: None,
        round: child.review.as_ref().unwrap().round,
    };
    let mut child = child;
    child.state = TaskState::Done;
    child.verdict = Some(ReviewVerdict::Approve);
    let event = ants_proto::TaskEvent {
        task: child.id.clone(),
        by: p("dev-a"),
        at: Utc::now(),
        fence: None,
        request: None,
        change,
    };
    let same = Task::apply(Some(&child), &event).unwrap();
    assert_eq!(same.state, TaskState::Done);
    assert_eq!(same.verdict, Some(ReviewVerdict::Approve));
    let board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    assert!(
        crate::tasks::reviews::verdict_at(&task, &[same], Utc::now(), Some(head), Some(&pull_url(443)), &board.reviews)
            .is_some()
    );
}

#[tokio::test]
async fn automatic_review_reopens_for_a_different_result_at_the_same_head() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Review the new result at the same head").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let first = missing(&colony, &task, 443).await;
    let head = first["head"].as_str().unwrap();
    colony.judged().await;
    let child = colony.stores.descendants(&task).await.unwrap().remove(0);
    let close = change(
        &ant("dev-a"),
        &child.id,
        TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve)),
    );
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    let closed = colony.task_now(&child.id).await;
    assert_eq!(closed.verdict, Some(ReviewVerdict::Approve));
    let board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    assert!(
        crate::tasks::reviews::verdict_at(
            &task,
            std::slice::from_ref(&closed),
            Utc::now(),
            Some(head),
            Some(&pull_url(443)),
            &board.reviews
        )
        .is_some()
    );
    assert!(
        crate::tasks::reviews::verdict_at(
            &task,
            std::slice::from_ref(&closed),
            Utc::now(),
            Some(head),
            Some(&pull_url(435)),
            &board.reviews
        )
        .is_none()
    );
    colony.link(&task, fence, &pull_url(435)).await;
    let second = missing(&colony, &task, 435).await;
    assert_eq!(first["head"], second["head"]);
    colony.judged().await;
    let after = colony.task_now(&child.id).await;
    assert_eq!(after.state, TaskState::Open);
    assert_eq!(after.verdict, None);
    assert_eq!(after.review.as_ref().unwrap().pull_request, Some(pull_url(435)));
    assert_eq!(after.review.as_ref().unwrap().head.as_deref(), Some(head));
    assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 1);
    let log = colony.stores.task(&child.id).await.unwrap().unwrap();
    assert_eq!(
        log.events.iter().filter(|(_, event)| matches!(event.change, TaskChange::ReviewAsked { .. })).count(),
        1
    );
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    colony.judged().await;
    assert_eq!(colony.task_now(&task).await.wait.as_ref().unwrap().kind, WaitKind::Review);
    assert!(colony.task_now(&task).await.wait.as_ref().unwrap().is_armed());
}

#[tokio::test]
async fn automatic_review_repairs_a_partial_round_after_restart() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Repair a partial round").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let value = missing(&colony, &task, 443).await;
    let head = value["head"].as_str().unwrap();
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 1);
    let first = &children[0];
    policy(&colony.stores, &[("code", "dev-a"), ("design", "dev-c")]).await;
    colony.restart().await;
    colony.review_until(&task, 2, "covered").await;
    let after = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(after.len(), 2);
    assert_eq!(after[0].id, first.id);
    assert_eq!(after[1].review.as_ref().unwrap().aspect, "design");
}

#[tokio::test]
async fn automatic_review_reconciles_a_second_parent_repaired_during_the_first_append() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    let (mut a, af) = colony.task("First parent").await;
    let (mut b, bf) = colony.task("Second parent").await;
    colony.link(&a, af, &pull_url(443)).await;
    colony.link(&b, bf, &pull_url(435)).await;
    let mut a_value = missing(&colony, &a, 443).await;
    let mut b_value = missing(&colony, &b, 435).await;
    if a > b {
        std::mem::swap(&mut a, &mut b);
        std::mem::swap(&mut a_value, &mut b_value);
    }
    let clear = |id: TaskId| {
        let mut draft = TaskDraft::new("Review code".to_owned(), 2);
        draft.kind = TaskKind::Review;
        draft.assignee = Some(Assignee::Ant { ant: p("dev-a") });
        draft.deps = vec![Dependency { on: b.clone(), kind: DepKind::ParentChild }];
        draft.review = Some(Box::new(ants_proto::ReviewOf {
            standing: None,
            aspect: "code".to_owned(),
            head: Some(b_value["head"].as_str().unwrap().to_owned()),
            pull_request: Some(b_value["url"].as_str().unwrap().to_owned()),
            round: Utc::now(),
        }));
        let event = ants_proto::TaskEvent {
            task: id.clone(),
            by: p("dev-b"),
            at: Utc::now(),
            fence: None,
            request: None,
            change: TaskChange::Created { draft },
        };
        let task = Task::apply(None, &event).unwrap();
        crate::tasks::keeper::milestones::Put {
            key: id.key(),
            key_last: 0,
            payload: serde_json::to_vec(&ants_proto::TaskRecord { event, task }).unwrap(),
        }
    };
    let a_child = a.child(1).unwrap();
    let b_child = b.child(1).unwrap();
    assert_eq!(a_value["head"], b_value["head"]);
    *colony.keeper.review_rival.lock().unwrap() = Some((a_child, clear(b_child.clone())));
    let (k, js) = (colony.keeper.clone(), colony.js.clone());
    colony.judging =
        tokio::spawn(async move { Box::pin(forge::serve(&k, &js, None, forge::ANNOUNCEMENT_GRACE)).await });
    colony.judged().await;
    let children = colony.stores.descendants(&b).await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].id, b_child);
}

#[tokio::test]
async fn automatic_review_preserves_unrelated_waits_and_dispatches_past_an_ineligible_aspect() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("blocked", "dev-b"), ("code", "dev-a")]).await;
    let (task, fence) = colony.task("Keep the timer").await;
    colony.link(&task, fence, &pull_url(443)).await;
    colony.park(&task, fence, WaitKind::Time, None).await;
    let wait = colony.task_now(&task).await.wait.clone();
    missing(&colony, &task, 443).await;
    colony.review_until(&task, 1, "gap").await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].review.as_ref().unwrap().aspect, "code");
    let record = colony.first_review(&task).await;
    assert_eq!(record["assessment"]["disposition"], "gap");
    assert!(record["dispatch_obstacles"]["blocked"]["reason"].as_str().unwrap().contains("eligible"));
    assert_eq!(colony.task_now(&task).await.wait, wait);
    colony.restart().await;
    colony.judged().await;
    assert_eq!(colony.first_review(&task).await["dispatch_obstacles"], record["dispatch_obstacles"]);
    assert_eq!(colony.stores.descendants(&task).await.unwrap(), children);
    assert_eq!(colony.task_now(&task).await.wait, wait);
    policy(&colony.stores, &[("blocked", "dev-c"), ("code", "dev-a")]).await;
    colony.review_until(&task, 2, "covered").await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 2);
    assert_eq!(colony.first_review(&task).await["assessment"]["disposition"], "covered");
    assert_eq!(colony.task_now(&task).await.wait, wait);
}

#[tokio::test]
async fn automatic_review_recovers_when_a_policy_appears() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    let (task, fence) = colony.task("A board without a review policy").await;
    colony.link(&task, fence, &pull_url(443)).await;
    missing(&colony, &task, 443).await;
    colony.review_until(&task, 0, "gap").await;
    let before = colony.first_review(&task).await;
    assert_eq!(before["assessment"]["reason"], "no_policy");
    assert!(before["dispatch_obstacles"]["policy"]["reason"].as_str().unwrap().contains("--review ASPECT=WHO"));
    assert!(colony.stores.descendants(&task).await.unwrap().is_empty());
    colony.restart().await;
    colony.judged().await;
    assert_eq!(colony.first_review(&task).await["dispatch_obstacles"], before["dispatch_obstacles"]);
    assert!(colony.stores.descendants(&task).await.unwrap().is_empty());
    policy(&colony.stores, &[("code", "dev-a")]).await;
    colony.review_until(&task, 1, "covered").await;
    assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 1);
    let after = colony.first_review(&task).await;
    assert_eq!(after["episode"], before["episode"]);
    assert_eq!(after["assessment"]["disposition"], "covered");
    assert!(after["dispatch_obstacles"].as_object().unwrap().is_empty());
}

#[tokio::test]
async fn automatic_review_excludes_the_named_pusher_and_honors_a_board_pause() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("pusher", "boss"), ("code", "dev-a")]).await;
    let (task, fence) = colony.task("Named pusher and paused board").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.paused = Some(ants_proto::BoardPause { by: p("human"), at: Utc::now() });
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    missing(&colony, &task, 443).await;
    colony.judged().await;
    assert_eq!(colony.first_review(&task).await["assessment"]["disposition"], "held");
    assert!(colony.stores.descendants(&task).await.unwrap().is_empty());
    board.paused = None;
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    colony.judged().await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].review.as_ref().unwrap().aspect, "code");
    let record = colony.first_review(&task).await;
    assert_eq!(record["assessment"]["disposition"], "gap");
    assert!(record["dispatch_obstacles"]["pusher"]["reason"].as_str().unwrap().contains("last pusher"));
    assert!(colony.task_now(&task).await.wait.is_none());
}

#[tokio::test]
async fn automatic_review_requires_a_verified_pusher_and_never_retries_a_failed_child() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Pusher and failed review").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let mut value = missing(&colony, &task, 443).await;
    value.as_object_mut().unwrap().remove("last_pusher");
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.judged().await;
    assert!(colony.stores.descendants(&task).await.unwrap().is_empty());
    let obstacle = colony.first_review(&task).await;
    assert!(obstacle["dispatch_obstacles"]["code"]["reason"].as_str().unwrap().contains("last pusher"));
    value["last_pusher"] = "quang/boss".into();
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.judged().await;
    let child = colony.stores.descendants(&task).await.unwrap().remove(0);
    let close = change(&human(), &child.id, TaskChange::closed(Resolution::Failed, "not made", None));
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    colony.judged().await;
    let failed = colony.first_review(&task).await;
    assert_eq!(failed["assessment"]["missing"][0]["reason"], "failed_review");
    assert!(failed["dispatch_obstacles"]["code"]["reason"].as_str().unwrap().contains("authorized reopening"));
    colony.restart().await;
    colony.judged().await;
    let again = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].state, TaskState::Failed);
    let refused = colony.refused_wait(&task, fence, WaitKind::Review, value["head"].as_str().unwrap()).await;
    assert!(refused.contains("authorized reopening"), "{refused}");
    assert!(colony.task_now(&task).await.wait.is_none());
}

#[tokio::test]
async fn automatic_review_does_not_carry_a_failed_child_to_a_new_head() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("A failed review at another head").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let mut value = missing(&colony, &task, 443).await;
    colony.judged().await;
    let old = colony.stores.descendants(&task).await.unwrap().remove(0);
    let close = change(&human(), &old.id, TaskChange::closed(Resolution::Failed, "not made", None));
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    colony.judged().await;
    assert_eq!(colony.first_review(&task).await["assessment"]["missing"][0]["reason"], "failed_review");
    let head = "fedcba9876543210fedcba9876543210fedcba98";
    value["head"] = head.into();
    value["review_status"]["head"] = head.into();
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.review_until(&task, 2, "covered").await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 2);
    assert_eq!((children[0].id.clone(), children[0].state), (old.id.clone(), TaskState::Failed));
    assert_eq!(children[1].state, TaskState::Open);
    assert_eq!(children[1].review.as_ref().unwrap().head.as_deref(), Some(head));
    assert_eq!(children[0].review.as_ref().unwrap().round, children[1].review.as_ref().unwrap().round);
    assert_eq!(colony.first_review(&task).await["assessment"]["disposition"], "covered");
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 2);
    assert_eq!(colony.task_now(&task).await.wait.unwrap().kind, WaitKind::Review);
    let close = change(
        &ant("dev-a"),
        &children[1].id,
        TaskChange::closed(Resolution::Done, "new head approved", Some(ReviewVerdict::Approve)),
    );
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    Box::pin(colony.fires_review(&task)).await;
    let (_, output) = colony.fired(&task).await;
    assert!(output.contains("new head approved"), "{output}");
    assert!(!output.contains("not made"), "{output}");
    assert_eq!(colony.stores.descendants(&task).await.unwrap()[0].state, TaskState::Failed);
}

#[tokio::test]
async fn a_closed_standalone_review_keeps_its_verdict_and_the_linked_wait_fires_after_a_new_review() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Standalone review before linking").await;
    colony.park(&task, fence, WaitKind::Review, None).await;
    colony.judged().await;
    let old = colony.stores.descendants(&task).await.unwrap().remove(0);
    let close = change(
        &ant("dev-a"),
        &old.id,
        TaskChange::closed(Resolution::Done, "standalone approved", Some(ReviewVerdict::Approve)),
    );
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    Box::pin(colony.fires_review(&task)).await;
    let (_, output) = colony.fired(&task).await;
    assert!(output.contains("standalone approved"), "{output}");
    let fence = colony.task_now(&task).await.live_attempt().unwrap().fence;
    let mut colony = colony;
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    colony.link(&task, fence, &pull_url(443)).await;
    let value = missing(&colony, &task, 443).await;
    let head = value["head"].as_str().unwrap();
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    colony.restart().await;
    colony.judged().await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 2);
    assert_eq!(children[0].verdict, Some(ReviewVerdict::Approve));
    assert_eq!(children[1].state, TaskState::Open);
    assert_eq!(children[1].review.as_ref().unwrap().pull_request.as_deref(), Some(pull_url(443).as_str()));
    let close = change(
        &ant("dev-a"),
        &children[1].id,
        TaskChange::closed(Resolution::Done, "linked approved", Some(ReviewVerdict::Approve)),
    );
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    Box::pin(colony.fires_review(&task)).await;
    let (_, output) = colony.fired(&task).await;
    assert!(output.contains("linked approved"), "{output}");
    assert!(!output.contains("standalone"), "{output}");
}

#[tokio::test]
async fn an_abbreviated_review_wait_renews_its_timestamp_and_fires_after_approval() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Abbreviated review rounds").await;
    colony.park(&task, fence, WaitKind::Review, Some("abc1234")).await;
    colony.judged().await;
    let old = colony.stores.descendants(&task).await.unwrap().remove(0);
    let first = colony.task_now(&task).await.wait.unwrap().set_at;
    assert_eq!(old.review.as_ref().unwrap().round, first);
    colony.park(&task, fence, WaitKind::Review, Some("abc1234")).await;
    colony.judged().await;
    let child = colony.stores.descendants(&task).await.unwrap().remove(0);
    let second = colony.task_now(&task).await.wait.unwrap().set_at;
    assert_ne!(first, second);
    assert_eq!(old.id, child.id);
    assert_eq!(child.review.as_ref().unwrap().round, second);
    let close = change(
        &ant("dev-a"),
        &child.id,
        TaskChange::closed(Resolution::Done, "abbreviated approved", Some(ReviewVerdict::Approve)),
    );
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    Box::pin(colony.fires_review(&task)).await;
    let (_, output) = colony.fired(&task).await;
    assert!(output.contains("abbreviated approved"), "{output}");
}

#[tokio::test]
async fn automatic_review_renews_a_push_and_stops_on_effective_verdicts_or_holds() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Push and verdict").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let mut value = missing(&colony, &task, 443).await;
    colony.judged().await;
    let old = colony.stores.descendants(&task).await.unwrap().remove(0);
    let old_episode = colony.first_review(&task).await["episode"].clone();
    let head = "fedcba9876543210fedcba9876543210fedcba98";
    value["head"] = head.into();
    value["review_status"]["head"] = head.into();
    value["review_status"]["lost_approval"] = true.into();
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.judged().await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].id, old.id);
    assert_eq!(children[0].review.as_ref().unwrap().head.as_deref(), Some(head));
    assert_eq!(children[0].state, TaskState::Open);
    let record = colony.first_review(&task).await;
    assert_ne!(record["episode"], old_episode);
    assert_eq!(record["assessment"]["lost_approval"], true);

    let close =
        change(&ant("dev-a"), &old.id, TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve)));
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    value["review_status"]["approved"] = true.into();
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.judged().await;
    assert_eq!(colony.first_review(&task).await["assessment"]["reason"], "approved");
    assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 1);

    let (held, fence) = colony.task("Draft suppresses dispatch").await;
    colony.link(&held, fence, &pull_url(435)).await;
    let mut value = missing(&colony, &held, 435).await;
    value["review_status"]["draft"] = true.into();
    put(&colony.js, "pull.quang.ants.435", &value).await;
    colony.judged().await;
    assert_eq!(colony.first_review(&held).await["assessment"]["disposition"], "held");
    assert!(colony.stores.descendants(&held).await.unwrap().is_empty());
}

#[tokio::test]
async fn first_review_is_assessed_without_a_wait_and_does_not_dispatch() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let (task, fence) = colony.task("Detect missing first approval").await;
    colony.link(&task, fence, &pull_url(435)).await;
    let (.., linked) = colony.stores.tasks.lookup_stored(task.key()).await.unwrap();
    let covered = chrono::DateTime::<Utc>::from(linked.unwrap()) + chrono::TimeDelta::nanoseconds(1);
    announce(&colony.js, "s1", covered).await;
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let mut value = pull_value("s1", 435, "open", &[], json!([]));
    value["head"] = head.into();
    value["review_status"] = json!({
        "head": head, "draft": false, "approval_blocked": true, "approved": false,
        "changes_requested": false, "lost_approval": false, "approval_only": false
    });
    put(&colony.js, "pull.quang.ants.435", &value).await;
    colony.judged().await;
    let kv = colony.stores.tasks.exact_bucket(ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
    let value = kv.get(format!("first_review.{}", task.key())).await.unwrap().expect("persisted first review");
    let record: Value = serde_json::from_slice(&value).unwrap();
    assert_eq!(record["assessment"]["disposition"], "gap", "{record}");
    assert_eq!(record["assessment"]["key"]["head"], head);
    assert_eq!(record["assessment"]["reason"], "no_policy");
    assert!(!record["episode"].is_null());
    assert!(colony.task_now(&task).await.wait.is_none());
    assert!(colony.stores.descendants(&task).await.unwrap().is_empty());
}

#[tokio::test]
async fn prolonged_missing_review_is_public_and_claimed_once_across_keeper_restarts() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    let (task, fence) = colony.task("Report a prolonged missing approval").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let mut pull = missing(&colony, &task, 443).await;
    colony.judged().await;
    let kv = colony.stores.tasks.exact_bucket(ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
    let key = format!("first_review.{}", task.key());
    let mut record: Value = serde_json::from_slice(&kv.get(&key).await.unwrap().unwrap()).unwrap();
    let episode = record["episode"].as_str().unwrap().to_owned();
    assert_eq!(read(&colony, &task).await, ants_proto::TaskReadOutcome::ReviewBlockers { reviews: Vec::new() });
    record["duration"] = (ants_proto::REVIEW_BLOCKER_AFTER_NS + 1).into();
    kv.put(&key, serde_json::to_vec(&record).unwrap()).await.unwrap();
    let ants_proto::TaskReadOutcome::ReviewBlockers { reviews: found } = read(&colony, &task).await else {
        panic!("wrong answer")
    };
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].status, ants_proto::ReviewBlockerStatus::Gap);
    assert_eq!(found[0].episode.as_deref(), Some(episode.as_str()));
    assert_eq!(found[0].head, Some("abcdef1234567890abcdef1234567890abcdef12".to_owned()));
    assert!(found[0].cause.contains("no review policy") || found[0].cause.contains("board has no review policy"));
    let claim = || {
        TaskRequest::new(
            &Requester::Ant(p("dev-a")),
            TaskOp::ClaimReviewBlockerAlert {
                task: task.clone(),
                episode: episode.clone(),
                claim: true,
                escalate_after: None,
                digest: None,
            },
        )
    };
    assert_eq!(
        colony.keeper.answer(&claim()).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest: None }
    );
    colony.restart().await;
    let probe = TaskRequest::new(
        &Requester::Ant(p("dev-a")),
        TaskOp::ClaimReviewBlockerAlert {
            task: task.clone(),
            episode: episode.clone(),
            claim: false,
            escalate_after: None,
            digest: None,
        },
    );
    assert_eq!(
        colony.keeper.answer(&probe).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest: None }
    );
    assert_eq!(
        colony.keeper.answer(&claim()).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, digest: None }
    );
    let ledger_request = TaskRequest::new(
        &Requester::Ant(p("dev-a")),
        TaskOp::ReadBlockerLedger { boards: vec!["sq".parse().unwrap()] },
    );
    let TaskOutcome::BlockerLedger { ledger } = colony.keeper.answer(&ledger_request).await.unwrap() else {
        panic!("wrong blocker ledger answer")
    };
    assert_eq!(ledger.receipts.len(), 1);
    assert_eq!(ledger.receipts[0].key.incident_id, format!("missing_review:{task}"));
    assert_eq!(ledger.receipts[0].key.episode_id, episode);
    let ants_proto::TaskReadOutcome::ReviewBlockers { reviews: found } = read(&colony, &task).await else {
        panic!("wrong answer")
    };
    assert_eq!(found[0].episode.as_deref(), Some(episode.as_str()));
    let head = "fedcba9876543210fedcba9876543210fedcba98";
    pull["head"] = head.into();
    pull["review_status"]["head"] = head.into();
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.judged().await;
    assert_eq!(read(&colony, &task).await, ants_proto::TaskReadOutcome::ReviewBlockers { reviews: Vec::new() });
    let TaskOutcome::BlockerLedger { ledger } = colony.keeper.answer(&ledger_request).await.unwrap() else {
        panic!("wrong blocker ledger answer")
    };
    assert_eq!(ledger.receipts.len(), 1);
    assert!(ledger.receipts[0].resolved_at.is_some());
    let mut next = colony.first_review(&task).await;
    let next_episode = next["episode"].as_str().unwrap().to_owned();
    assert_ne!(next_episode, episode);
    next["duration"] = (ants_proto::REVIEW_BLOCKER_AFTER_NS + 1).into();
    kv.put(&key, serde_json::to_vec(&next).unwrap()).await.unwrap();
    let next_claim = TaskRequest::new(
        &Requester::Ant(p("dev-a")),
        TaskOp::ClaimReviewBlockerAlert {
            task: task.clone(),
            episode: next_episode,
            claim: true,
            escalate_after: None,
            digest: None,
        },
    );
    assert_eq!(
        colony.keeper.answer(&next_claim).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest: None }
    );
}

async fn read(colony: &Colony, task: &TaskId) -> ants_proto::TaskReadOutcome {
    let request = read_of(
        &p("dev-a"),
        ants_proto::TaskReadOp::ReviewBlockers { board: Some("sq".parse().unwrap()), task: Some(task.clone()) },
    );
    colony.keeper.answer_read(&request).await.unwrap().unwrap()
}

#[tokio::test]
async fn missing_review_claims_escalate_at_the_tier_and_persist_digest_evidence() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    let (task, fence) = colony.task("Escalate a prolonged missing approval").await;
    colony.link(&task, fence, &pull_url(443)).await;
    missing(&colony, &task, 443).await;
    colony.judged().await;
    let kv = colony.stores.tasks.exact_bucket(ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
    let key = format!("first_review.{}", task.key());
    let mut record = colony.first_review(&task).await;
    let episode = record["episode"].as_str().unwrap().to_owned();
    let claim = |by: &str, claim, escalate_after, digest| {
        TaskRequest::new(
            &Requester::Ant(p(by)),
            TaskOp::ClaimReviewBlockerAlert {
                task: task.clone(),
                episode: episode.clone(),
                claim,
                escalate_after,
                digest,
            },
        )
    };
    let digest =
        |id: &str, change: &str| Some(ants_proto::ReviewBlockerDigest { id: id.into(), change: change.into() });
    record["duration"] = (ants_proto::REVIEW_BLOCKER_AFTER_NS + 9).into();
    kv.put(&key, serde_json::to_vec(&record).unwrap()).await.unwrap();
    for after in [None, Some(0), Some(10)] {
        assert_eq!(
            colony.keeper.answer(&claim("boss", true, after, None)).await.unwrap(),
            TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, digest: None }
        );
    }
    assert_eq!(
        colony.keeper.answer(&claim("dev-a", true, None, digest("old", "first"))).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest: digest("old", "first") }
    );
    record = colony.first_review(&task).await;
    record["duration"] = (ants_proto::REVIEW_BLOCKER_AFTER_NS + 10).into();
    kv.put(&key, serde_json::to_vec(&record).unwrap()).await.unwrap();
    assert_eq!(
        colony.keeper.answer(&claim("boss", true, Some(10), digest("ancestor", "first"))).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest: digest("ancestor", "first") }
    );
    colony.restart().await;
    assert_eq!(
        colony.keeper.answer(&claim("boss", false, Some(10), None)).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest: digest("ancestor", "first") }
    );
    assert_eq!(
        colony.keeper.answer(&claim("dev-a", false, None, None)).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest: digest("old", "first") }
    );
    assert_eq!(
        colony.keeper.answer(&claim("dev-a", true, None, digest("new", "second"))).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, digest: digest("new", "second") }
    );
    assert_eq!(
        colony.keeper.answer(&claim("dev-a", false, None, None)).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest: digest("new", "second") }
    );
}

#[tokio::test]
async fn first_review_replays_board_pause_and_resume_across_restart() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    let (task, fence) = colony.task("Replay a board pause").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let (.., linked) = colony.stores.tasks.lookup_stored(task.key()).await.unwrap();
    let covered = chrono::DateTime::<Utc>::from(linked.unwrap()) + chrono::TimeDelta::nanoseconds(1);
    announce(&colony.js, "s1", covered).await;
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let mut value = pull_value("s1", 443, "open", &[], json!([]));
    value["head"] = head.into();
    value["review_status"] = json!({"head": head, "draft": false, "approval_blocked": true,
        "approved": false, "changes_requested": false, "lost_approval": false, "approval_only": false});
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.judged().await;
    let kv = colony.stores.tasks.exact_bucket(ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
    let key = format!("first_review.{}", task.key());
    let read = || async { serde_json::from_slice::<Value>(&kv.get(&key).await.unwrap().unwrap()).unwrap() };
    let before = read().await;
    assert_eq!(before["assessment"]["disposition"], "gap", "{before}");
    let old = before["episode"].as_str().unwrap();
    let board = "sq".parse().unwrap();
    let mut board = colony.stores.board(&board).await.unwrap().unwrap();
    colony.judging.abort();
    board.paused = Some(ants_proto::BoardPause { by: p("human"), at: Utc::now() });
    let put = |board: &ants_proto::Board| serde_json::to_vec(board).unwrap();
    colony.stores.boards.put("sq", put(&board)).await.unwrap();
    board.paused = None;
    colony.stores.boards.put("sq", put(&board)).await.unwrap();
    colony.restart().await;
    colony.keeper.first_review_rival.store(true, std::sync::atomic::Ordering::SeqCst);
    colony.judged().await;
    let after = read().await;
    assert_ne!(after["episode"], old, "{after}");
    assert_eq!(after["assessment"]["disposition"], "gap", "{after}");
    assert_eq!(after["duration"], 0);
    assert_eq!(after["ended_episodes"][0]["id"], old);
    assert_eq!(after["ended_episodes"][0]["reason"], "board_paused");
}

#[tokio::test]
async fn first_review_replays_an_open_then_failed_child_live_and_across_restart() {
    for restart in [false, true] {
        for stale in [false, true] {
            let Some(server) = NatsServer::start() else { return };
            let mut colony = Colony::start(&server).await;
            let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
            board.reviews =
                vec![ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
            colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
            let (task, fence) = colony.task("Replay the missing review").await;
            colony.link(&task, fence, &pull_url(443)).await;
            announce(&colony.js, "s1", colony.covered_just_after(&task).await).await;
            let head = "abcdef1234567890abcdef1234567890abcdef12";
            let mut value = pull_value("s1", 443, "open", &[], json!([]));
            value["head"] = head.into();
            value["review_status"] = json!({"head": head, "draft": false, "approval_blocked": true,
            "approved": false, "changes_requested": false, "lost_approval": false, "approval_only": false});
            put(&colony.js, "pull.quang.ants.443", &value).await;
            colony.review_until(&task, 1, "covered").await;
            let before = colony.first_review(&task).await;
            assert_eq!(before["assessment"]["disposition"], "covered", "{before}");
            assert_eq!(before["assessment"]["covered"], json!(["code"]));

            colony.judging.abort();
            let _ = (&mut colony.judging).await;
            if stale {
                announce(
                    &colony.js,
                    "s1",
                    colony.stores.tasks.server_now().await.unwrap() - chrono::TimeDelta::minutes(6),
                )
                .await;
            }
            colony.park(&task, fence, WaitKind::Review, Some(head)).await;
            let child = colony.stores.descendants(&task).await.unwrap().remove(0).id;
            assert_eq!(colony.task_now(&child).await.state, TaskState::Open);
            let close = change(&human(), &child, TaskChange::closed(Resolution::Failed, "review failed", None));
            applied(Some(colony.keeper.answer(&close).await.unwrap()));
            assert_eq!(colony.task_now(&child).await.state, TaskState::Failed);
            if restart {
                (colony.keeper, colony.judging) = Colony::judge(&colony.js).await;
            } else {
                let (keeper, js) = (colony.keeper.clone(), colony.js.clone());
                colony.judging =
                    tokio::spawn(
                        async move { Box::pin(forge::serve(&keeper, &js, None, forge::ANNOUNCEMENT_GRACE)).await },
                    );
            }
            colony.review_until(&task, 1, if stale { "unknown" } else { "gap" }).await;
            let after = colony.first_review(&task).await;
            if stale {
                assert_eq!(after["assessment"]["disposition"], "unknown", "{after}");
                assert_eq!(after["ended"], true);
                announce(&colony.js, "s1", colony.covered_just_after(&task).await).await;
                colony.review_until(&task, 1, "gap").await;
            }
            let after = colony.first_review(&task).await;
            assert_eq!(after["assessment"]["disposition"], "gap", "{after}");
            assert_eq!(after["assessment"]["missing"][0]["reason"], "failed_review");
            assert_eq!(after["assessment"]["missing"][0]["child"], child.to_string());
            assert_ne!(after["episode"], before["episode"], "{after}");
            assert_eq!(after["duration"], 0);
            assert_eq!(after["ended_episodes"][0]["id"], before["episode"]);
            assert_eq!(after["ended_episodes"][0]["reason"], "all_aspects_covered");
        }
    }
}

#[tokio::test]
async fn first_review_replays_nonoverlapping_and_overlapping_children_live_and_after_restart() {
    for restart in [false, true] {
        for overlap in [false, true] {
            let Some(server) = NatsServer::start() else { return };
            let mut colony = Colony::start(&server).await;
            let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
            let rule = |aspect: &str, ant: &str| ReviewRule {
                aspect: aspect.into(),
                by: Assignee::Ant { ant: p(ant) },
                alternate: None,
            };
            board.reviews = vec![rule("code", "dev-a"), rule("design", "dev-c")];
            colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
            let (task, fence) = colony.task("Replay overlapping reviews").await;
            colony.link(&task, fence, &pull_url(443)).await;
            announce(&colony.js, "s1", colony.covered_just_after(&task).await).await;
            let head = "abcdef1234567890abcdef1234567890abcdef12";
            let mut value = pull_value("s1", 443, "open", &[], json!([]));
            value["head"] = head.into();
            value["review_status"] = json!({"head": head, "draft": false, "approval_blocked": true,
                "approved": false, "changes_requested": false, "lost_approval": false, "approval_only": false});
            put(&colony.js, "pull.quang.ants.443", &value).await;
            colony.park(&task, fence, WaitKind::Review, Some(head)).await;
            let children = colony.stores.descendants(&task).await.unwrap();
            let child =
                |aspect| children.iter().find(|c| c.review.as_ref().unwrap().aspect == aspect).unwrap().id.clone();
            let (code, design) = (child("code"), child("design"));
            for id in [&code, &design] {
                let close = change(&human(), id, TaskChange::closed(Resolution::Failed, "not made", None));
                applied(Some(colony.keeper.answer(&close).await.unwrap()));
            }
            colony.judged().await;
            let before = colony.first_review(&task).await;
            assert_eq!(before["assessment"]["disposition"], "gap", "{before}");
            colony.judging.abort();
            let _ = (&mut colony.judging).await;
            let reopen = |id| change(&human(), id, TaskChange::Reopened { reason: None });
            let fail = |id| change(&human(), id, TaskChange::closed(Resolution::Failed, "not made", None));
            applied(Some(colony.keeper.answer(&reopen(&code)).await.unwrap()));
            if overlap {
                applied(Some(colony.keeper.answer(&reopen(&design)).await.unwrap()));
            }
            applied(Some(colony.keeper.answer(&fail(&code)).await.unwrap()));
            if !overlap {
                applied(Some(colony.keeper.answer(&reopen(&design)).await.unwrap()));
            }
            if restart {
                (colony.keeper, colony.judging) = Colony::judge(&colony.js).await;
            } else {
                let (keeper, js) = (colony.keeper.clone(), colony.js.clone());
                colony.judging =
                    tokio::spawn(
                        async move { Box::pin(forge::serve(&keeper, &js, None, forge::ANNOUNCEMENT_GRACE)).await },
                    );
            }
            colony.judged().await;
            let after = colony.first_review(&task).await;
            assert_eq!(after["assessment"]["disposition"], "gap", "{after}");
            assert_eq!(after["assessment"]["covered"], json!(["design"]));
            assert_eq!(after["assessment"]["missing"][0]["child"], code.to_string());
            if overlap {
                assert_ne!(after["episode"], before["episode"]);
                assert_eq!(after["duration"], 0);
                assert_eq!(
                    after["ended_episodes"].as_array().unwrap().last().unwrap()["reason"],
                    "all_aspects_covered"
                );
                assert!(
                    after["ended_episodes"].as_array().unwrap().len()
                        > before["ended_episodes"].as_array().unwrap().len()
                );
            } else {
                assert_eq!(after["episode"], before["episode"]);
                assert_eq!(
                    after["ended_episodes"], before["ended_episodes"],
                    "restart={restart}, overlap={overlap}, before={before}, after={after}"
                );
            }
        }
    }
}

async fn held_milestone(colony: &Colony, blocker: TaskId) -> ants_proto::MilestoneId {
    use super::milestones::{create_ms, milestone_applied, ms};
    let (milestone, _) = milestone_applied(
        colony.keeper.answer(&ms(&ant("dev-a"), create_ms("Review hold", "sq", Some("1.0.0")))).await.unwrap(),
    );
    let scope = ants_proto::MilestoneOp::ScopeAdd {
        milestone: milestone.clone(),
        tasks: vec![blocker],
        blocker: true,
        reason: None,
    };
    milestone_applied(colony.keeper.answer(&ms(&ant("dev-a"), scope)).await.unwrap());
    let activate = ants_proto::MilestoneOp::Activate { milestone: milestone.clone(), reason: None };
    milestone_applied(colony.keeper.answer(&ms(&ant("dev-a"), activate)).await.unwrap());
    let freeze = ants_proto::MilestoneOp::Freeze { milestone: milestone.clone(), reason: "hold".into() };
    milestone_applied(colony.keeper.answer(&ms(&ant("dev-a"), freeze)).await.unwrap());
    milestone
}

#[tokio::test]
async fn first_review_thaws_on_a_milestone_change_with_the_same_pull_revision() {
    use super::milestones::{milestone_applied, ms};
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let ask = create(&human(), "Thaw a held first review", |_| {});
    let (task, _) = applied(Some(colony.keeper.answer(&ask).await.unwrap()));
    let blocker = create(&human(), "Review milestone blocker", |_| {});
    let (blocker, _) = applied(Some(colony.keeper.answer(&blocker).await.unwrap()));
    applied(Some(
        colony
            .keeper
            .answer(&change(
                &human(),
                &blocker,
                TaskChange::DependencyAdded {
                    dep: ants_proto::Dependency { kind: ants_proto::DepKind::Blocks, on: task.clone() },
                },
            ))
            .await
            .unwrap(),
    ));
    let link = Link::PullRequest { url: pull_url(443), number: None, merged: None };
    applied(Some(colony.keeper.answer(&change(&human(), &task, TaskChange::Linked { link })).await.unwrap()));
    announce(&colony.js, "s1", colony.covered_just_after(&task).await).await;
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let mut value = pull_value("s1", 443, "open", &[], json!([]));
    value["head"] = head.into();
    value["review_status"] = json!({"head": head, "draft": false, "approval_blocked": true,
        "approved": false, "changes_requested": false, "lost_approval": false, "approval_only": false});
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.judged().await;
    let before = colony.first_review(&task).await;
    assert_eq!(before["assessment"]["disposition"], "gap", "{before}");
    let milestone = held_milestone(&colony, blocker).await;
    colony.judged().await;
    let held = colony.first_review(&task).await;
    assert_eq!(held["assessment"]["disposition"], "held", "{held}");
    assert_eq!(held["ended"], true);
    assert_eq!(held["forge_revision"], before["forge_revision"]);
    policy(&colony.stores, &[("code", "dev-c")]).await;
    colony.judged().await;
    assert_eq!(colony.first_review(&task).await["assessment"]["disposition"], "held");
    assert!(colony.stores.descendants(&task).await.unwrap().is_empty());
    announce(&colony.js, "s1", colony.stores.tasks.server_now().await.unwrap() - chrono::TimeDelta::minutes(6)).await;
    milestone_applied(
        colony
            .keeper
            .answer(&ms(
                &ant("dev-a"),
                ants_proto::MilestoneOp::GrantException { milestone, task: task.clone(), reason: "thaw".into() },
            ))
            .await
            .unwrap(),
    );
    colony.judged().await;
    let stale = colony.first_review(&task).await;
    assert_eq!(stale["assessment"]["disposition"], "unknown", "{stale}");
    assert_eq!(stale["ended"], true);
    announce(&colony.js, "s1", colony.covered_just_after(&task).await).await;
    colony.review_until(&task, 1, "covered").await;
    let after = colony.first_review(&task).await;
    assert_eq!(after["assessment"]["disposition"], "covered", "{after}");
    assert_eq!(after["forge_revision"], held["forge_revision"]);
    assert_ne!(after["episode"], before["episode"]);
    assert_eq!(after["duration"], 0);
    assert_eq!(colony.stores.descendants(&task).await.unwrap()[0].assignee, Some(Assignee::Ant { ant: p("dev-c") }));
}

#[tokio::test]
async fn first_review_retries_a_child_written_after_the_caught_up_task_bound() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews = vec![ReviewRule { aspect: "code".into(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (task, fence) = colony.task("Fence a racing child").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", colony.covered_just_after(&task).await).await;
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let mut value = pull_value("s1", 443, "open", &[], json!([]));
    value["head"] = head.into();
    value["review_status"] = json!({"head": head, "draft": false, "approval_blocked": true,
        "approved": false, "changes_requested": false, "lost_approval": false, "approval_only": false});
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    let child = colony.stores.descendants(&task).await.unwrap().remove(0);
    let close = change(&human(), &child.id, TaskChange::closed(Resolution::Failed, "not made", None));
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    let child = colony.task_now(&child.id).await;
    colony.judged().await;
    let before = colony.first_review(&task).await;
    let bound = before["task_cursor"].as_u64().unwrap();
    colony.keeper.first_review_race.store(true, std::sync::atomic::Ordering::SeqCst);
    colony.keeper.forge_wake.notify_one();
    timeout(Duration::from_secs(10), colony.keeper.first_review_before_commit.notified()).await.unwrap();
    let view = {
        let mut view = View::default();
        view.catch_up(&colony.stores.tasks).await.unwrap();
        view
    };
    let child_key = child.id.key();
    let event = ants_proto::TaskEvent {
        task: child.id.clone(),
        by: ants_test_support::human(),
        at: Utc::now(),
        fence: None,
        request: None,
        change: TaskChange::Reopened { reason: None },
    };
    let task_now = Task::apply(Some(&child), &event).unwrap();
    let record = ants_proto::TaskRecord { event, task: task_now };
    assert!(
        colony
            .stores
            .tasks
            .append(&child_key, serde_json::to_vec(&record).unwrap(), view.upto, view.last(&child.id))
            .await
            .unwrap()
    );
    let raced =
        crate::tasks::keeper::forge::first_review::store::relevant_task_change(&colony.stores.tasks, bound, &task)
            .await
            .unwrap();
    assert!(raced);
    colony.keeper.first_review_continue.notify_one();
    colony.judged().await;
    let after = colony.first_review(&task).await;
    assert_eq!(after["assessment"]["disposition"], "covered", "{after}");
    assert!(after["child_revisions"].get(child.id.to_string()).is_some(), "{after}");
}

#[tokio::test]
async fn first_review_a_stale_new_head_does_not_fence_the_verified_episode() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let (task, fence) = colony.task("Fence only a fresh push").await;
    colony.link(&task, fence, &pull_url(443)).await;
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let other = "fedcba9876543210fedcba9876543210fedcba98";
    let mut value = pull_value("s1", 443, "open", &[], json!([]));
    value["head"] = head.into();
    value["review_status"] = json!({"head": head, "draft": false, "approval_blocked": true,
        "approved": false, "changes_requested": false, "lost_approval": false, "approval_only": false});
    announce(&colony.js, "s1", colony.covered_just_after(&task).await).await;
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.judged().await;
    let before = colony.first_review(&task).await;
    assert_eq!(before["assessment"]["disposition"], "gap", "{before}");
    let old = before["episode"].clone();
    let now = colony.stores.tasks.server_now().await.unwrap();
    announce(&colony.js, "s1", now - chrono::TimeDelta::minutes(6)).await;
    value["head"] = other.into();
    value["review_status"]["head"] = other.into();
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.judged().await;
    let stale = colony.first_review(&task).await;
    assert_eq!(stale["assessment"]["disposition"], "unknown", "{stale}");
    assert_eq!(stale["episode"], old);
    assert_eq!(stale["assessment"]["key"]["head"], head);
    assert_eq!(stale["ended"], false);
    announce(&colony.js, "s1", colony.covered_just_after(&task).await).await;
    value["head"] = head.into();
    value["review_status"]["head"] = head.into();
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.judged().await;
    let recovered = colony.first_review(&task).await;
    assert_eq!(recovered["episode"], old);
    assert_eq!(recovered["assessment"]["disposition"], "gap");
    value["head"] = other.into();
    value["review_status"] = Value::Null;
    put(&colony.js, "pull.quang.ants.443", &value).await;
    colony.judged().await;
    let pushed = colony.first_review(&task).await;
    assert_eq!(pushed["ended_episodes"][0]["id"], old);
    assert_eq!(pushed["ended_episodes"][0]["reason"], "push");
}

#[tokio::test]
async fn first_review_preserves_an_active_gap_and_receipts_when_an_account_is_renamed() {
    for rewrite in [false, true] {
        let Some(server) = NatsServer::start() else { return };
        let colony = Colony::start(&server).await;
        let (task, fence) = colony.task("A renamed result").await;
        let url = pull_url(443).replace("/quang/", "/old/");
        colony.link(&task, fence, &url).await;
        let covered = colony.covered_just_after(&task).await;
        let meta = json!({"base_url": BASE, "covered": covered, "account": "old"});
        put(&colony.js, "meta.s1", &meta).await;
        let head = "abcdef1234567890abcdef1234567890abcdef12";
        let mut value = pull_value("s1", 443, "open", &[], json!([]));
        value = of_account(value, "old");
        value["head"] = head.into();
        value["review_status"] = json!({"head": head, "draft": false, "approval_blocked": true,
            "approved": false, "changes_requested": false, "lost_approval": false, "approval_only": false});
        put(&colony.js, "pull.old.ants.443", &value).await;
        colony.judged().await;
        let before = colony.first_review(&task).await;
        assert_eq!(before["assessment"]["disposition"], "gap", "{before}");
        let kv = colony.stores.tasks.exact_bucket(ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
        let key = format!("first_review.{}", task.key());
        let mut stored = before.clone();
        stored["receipts"] = json!({"timer": "receipt"});
        stored["duration"] = json!(123);
        let (_, rev) = kv.lookup_last(&key).await.unwrap();
        assert!(kv.update(&key, serde_json::to_vec(&stored).unwrap(), rev).await.unwrap());
        put(&colony.js, "rename.old", &json!({"source": "s1", "old": "old", "new": "quang"})).await;
        value["url"] = json!(pull_url(443));
        value["repo"] = json!("quang/ants");
        put(&colony.js, "pull.quang.ants.443", &value).await;
        if rewrite {
            let new = pull_url(443);
            let link = Link::PullRequest { url: new, number: None, merged: None };
            let from = Link::PullRequest { url: url.clone(), number: None, merged: None };
            let mut guard = colony.keeper.state.lock().await;
            colony.keeper.catch_up(&mut guard.view).await.unwrap().unwrap();
            assert!(matches!(
                colony
                    .keeper
                    .sign(&mut guard.view, &task, None, TaskChange::LinkReplaced { from, to: link })
                    .await
                    .unwrap(),
                super::super::Signed::Stored
            ));
        }
        announce(&colony.js, "s1", covered).await;
        colony.judged().await;
        let after = colony.first_review(&task).await;
        assert_eq!(after["assessment"]["disposition"], "gap", "{after}");
        assert_eq!(after["episode"], before["episode"]);
        assert_eq!(after["duration"], 123);
        assert_eq!(after["linked_at"], before["linked_at"]);
        assert_eq!(after["receipts"]["timer"], "receipt");
        assert_eq!(after["assessment"]["key"]["account"], "quang", "rewrite={rewrite}: {after}");
        assert_eq!(after["ended_episodes"], json!([]));
        assert_eq!(
            colony
                .task_now(&task)
                .await
                .links
                .iter()
                .rev()
                .find_map(|l| match l {
                    Link::PullRequest { url, .. } => Some(url.clone()),
                    _ => None,
                })
                .as_deref(),
            Some(if rewrite { pull_url(443) } else { url }.as_str())
        );
    }
}

#[tokio::test]
async fn first_review_makes_progress_for_multiple_tasks_despite_unrelated_forge_traffic() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let (a, af) = colony.task("First tracked review").await;
    let (b, bf) = colony.task("Second tracked review").await;
    colony.link(&a, af, &pull_url(435)).await;
    colony.link(&b, bf, &pull_url(443)).await;
    announce(&colony.js, "s1", colony.covered_just_after(&b).await).await;
    for number in [435, 443] {
        let mut value = pull_value("s1", number, "open", &[], json!([]));
        let head = "abcdef1234567890abcdef1234567890abcdef12";
        value["head"] = head.into();
        value["review_status"] = json!({"head": head, "draft": false, "approval_blocked": true,
            "approved": false, "changes_requested": false, "lost_approval": false, "approval_only": false});
        put(&colony.js, &format!("pull.quang.ants.{number}"), &value).await;
    }
    colony.judged().await;
    let a0 = colony.first_review(&a).await;
    let b0 = colony.first_review(&b).await;
    assert_eq!(a0["assessment"]["disposition"], "gap");
    assert_eq!(b0["assessment"]["disposition"], "gap");
    for number in 800..820 {
        put(&colony.js, &format!("pull.quang.ants.{number}"), &pull_value("s1", number, "open", &[], json!([]))).await;
    }
    let abandon = TaskChange::ResultResponsibility {
        url: pull_url(435),
        action: ants_proto::ResultAction::Abandon { reason: "the task no longer owns this result".to_owned() },
    };
    applied(Some(colony.keeper.answer(&change(&human(), &a, abandon)).await.unwrap()));
    let close = change(&human(), &a, TaskChange::closed(Resolution::Done, "finished", None));
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    colony.judged().await;
    let finalized = colony.first_review(&a).await;
    assert_eq!(finalized["ended"], true, "{finalized}");
    assert_eq!(finalized["ended_episodes"][0]["reason"], "task_closed");
    let b1 = colony.first_review(&b).await;
    assert_eq!(b1["episode"], b0["episode"]);
    assert!(b1["task_cursor"].as_u64().unwrap() > b0["task_cursor"].as_u64().unwrap());
    colony.link(&b, bf, &pull_url(444)).await;
    announce(&colony.js, "s1", colony.covered_just_after(&b).await).await;
    let mut value = pull_value("s1", 444, "open", &[], json!([]));
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    value["head"] = head.into();
    value["review_status"] = json!({"head": head, "draft": false, "approval_blocked": true,
        "approved": false, "changes_requested": false, "lost_approval": false, "approval_only": false});
    put(&colony.js, "pull.quang.ants.444", &value).await;
    colony.judged().await;
    let b2 = colony.first_review(&b).await;
    assert_eq!(b2["assessment"]["key"]["number"], 444);
    assert_eq!(colony.first_review(&a).await["task_cursor"], finalized["task_cursor"]);
}

#[tokio::test]
async fn first_review_keeps_shared_prs_separate_and_fences_a_push_and_closure() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let (a, af) = colony.task("First parent sharing a pull request").await;
    let (b, bf) = colony.task("Second parent sharing a pull request").await;
    colony.link(&a, af, &pull_url(435)).await;
    colony.link(&b, bf, &format!("{BASE}/old/ants#435")).await;
    let (.., linked) = colony.stores.tasks.lookup_stored(b.key()).await.unwrap();
    let covered = chrono::DateTime::<Utc>::from(linked.unwrap()) + chrono::TimeDelta::nanoseconds(1);
    announce(&colony.js, "s1", covered).await;
    put(&colony.js, "rename.old", &json!({"source": "s1", "old": "old", "new": "quang"})).await;
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let mut value = pull_value("s1", 435, "open", &[], json!([]));
    value["head"] = head.into();
    value["review_status"] = json!({"head": head, "draft": false, "approval_blocked": true,
        "approved": false, "changes_requested": false, "lost_approval": false, "approval_only": false});
    put(&colony.js, "pull.quang.ants.435", &value).await;
    colony.judged().await;
    let a0 = colony.first_review(&a).await;
    let b0 = colony.first_review(&b).await;
    assert_eq!(a0["assessment"]["disposition"], "gap", "{a0}");
    assert_eq!(b0["assessment"]["disposition"], "gap", "{b0}");
    assert_ne!(a0["episode"], b0["episode"]);
    assert_eq!(a0["assessment"]["key"]["account"], b0["assessment"]["key"]["account"]);

    let next = "0123456789abcdef0123456789abcdef01234567";
    value["head"] = next.into();
    value["review_status"]["head"] = next.into();
    put(&colony.js, "pull.quang.ants.435", &value).await;
    colony.judged().await;
    let a1 = colony.first_review(&a).await;
    let b1 = colony.first_review(&b).await;
    assert_ne!(a0["episode"], a1["episode"]);
    assert_ne!(b0["episode"], b1["episode"]);
    assert_eq!(a1["ended_episodes"][0]["reason"], "push");
    assert_eq!(b1["ended_episodes"][0]["reason"], "push");
    assert_eq!(a1["assessment"]["key"]["head"], next);

    value["review_status"] = Value::Null;
    put(&colony.js, "pull.quang.ants.435", &value).await;
    colony.judged().await;
    let unknown = colony.first_review(&a).await;
    assert_eq!(unknown["assessment"]["disposition"], "unknown");
    assert_eq!(unknown["episode"], a1["episode"]);
    value["state"] = "closed".into();
    put(&colony.js, "pull.quang.ants.435", &value).await;
    colony.judged().await;
    let closed = colony.first_review(&a).await;
    assert_eq!(closed["assessment"]["disposition"], "ended");
    assert_eq!(closed["ended_episodes"][1]["id"], a1["episode"]);
    assert_eq!(closed["ended_episodes"][1]["reason"], "pull_closed");
}

#[tokio::test]
async fn first_review_armed_and_timer_waits_survive_push_and_resolution() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let (timer, fence) = colony.task("Timer-only author").await;
    colony.link(&timer, fence, &pull_url(443)).await;
    colony.park(&timer, fence, WaitKind::Time, None).await;
    let (armed, fence) = colony.task("Armed pull wait").await;
    colony.link(&armed, fence, &pull_url(435)).await;
    colony.park(&armed, fence, WaitKind::PullRequest, Some(&pull_url(435))).await;
    let (.., linked) = colony.stores.tasks.lookup_stored(armed.key()).await.unwrap();
    let covered = chrono::DateTime::<Utc>::from(linked.unwrap()) + chrono::TimeDelta::nanoseconds(1);
    announce(&colony.js, "s1", covered).await;
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let next_head = "fedcba9876543210fedcba9876543210fedcba98";
    let pull = |number, head: &str| {
        let mut value = pull_value("s1", number, "open", &[("check still running", false)], json!([]));
        value["head"] = head.into();
        value["review_status"] = json!({"head":head,"draft":false,"approval_blocked":true,"approved":false,
            "changes_requested":false,"lost_approval":false,"approval_only":false});
        value["merge_readiness"] =
            json!({"eligibility":"eligible","arm": if number == 435 { "armed" } else { "unarmed" }});
        value
    };
    put(&colony.js, "pull.quang.ants.435", &pull(435, head)).await;
    put(&colony.js, "pull.quang.ants.443", &pull(443, head)).await;
    colony.judged().await;
    let before = colony.first_review(&armed).await;
    let old = before["episode"].clone();
    assert_eq!(before["assessment"]["disposition"], "gap");
    assert_eq!(colony.first_review(&timer).await["assessment"]["disposition"], "gap");
    let timer_wait = colony.task_now(&timer).await.wait;
    let armed_wait = colony.task_now(&armed).await.wait;
    put(&colony.js, "pull.quang.ants.435", &pull(435, next_head)).await;
    colony.judged().await;
    let after = colony.first_review(&armed).await;
    assert_ne!(after["episode"], old);
    assert_eq!(after["ended_episodes"][0]["reason"], "push");
    assert_eq!(after["assessment"]["key"]["head"], next_head);
    let mut resolved = pull(443, head);
    resolved["review_status"]["changes_requested"] = true.into();
    put(&colony.js, "pull.quang.ants.443", &resolved).await;
    colony.judged().await;
    let resolved = colony.first_review(&timer).await;
    assert_eq!(resolved["assessment"]["reason"], "changes_requested");
    assert_eq!(colony.task_now(&timer).await.wait, timer_wait);
    assert!(colony.task_now(&armed).await.wait.is_some());
    assert_eq!(colony.task_now(&armed).await.wait.as_ref().unwrap().kind, armed_wait.unwrap().kind);
}

/// The forge announcing itself for the bus of the account `quang`, covering what was committed before `covered`.
async fn announce(js: &jetstream::Context, source: &str, covered: chrono::DateTime<Utc>) {
    put(js, &format!("meta.{source}"), &json!({"base_url": BASE, "covered": covered, "account": "quang"})).await;
}

/// The same, saying it covers the boards of other accounts up to `boards` too.
async fn announce_boards(
    js: &jetstream::Context,
    source: &str,
    covered: chrono::DateTime<Utc>,
    boards: chrono::DateTime<Utc>,
) {
    let meta = json!({"base_url": BASE, "covered": covered, "account": "quang", "boards_covered": boards});
    put(js, &format!("meta.{source}"), &meta).await;
}

/// `value` of a pull request or a check run of `quang/ants`, as one of `account/ants`.
fn of_account(mut value: Value, account: &str) -> Value {
    let url = value["url"].as_str().unwrap().replace("/quang/", &format!("/{account}/"));
    value["url"] = json!(url);
    value["repo"] = json!(format!("{account}/ants"));
    value
}

fn pull_value(source: &str, number: u64, state: &str, blockers: &[(&str, bool)], reviews: Value) -> Value {
    let blockers: Vec<Value> =
        blockers.iter().map(|(text, act)| json!({"kind": "k", "act": act, "text": text})).collect();
    json!({
        "source": source, "at": "2026-12-10T09:00:00Z", "base_url": BASE, "repo": "quang/ants", "pull": number,
        "author_member": "quang/dev-b", "last_pusher": "quang/boss",
        "url": format!("{BASE}/quang/ants#{number}"), "head": "abc1234ffff", "state": state,
        "merge_sha": (state == "landed").then_some("9a8b7c6d"), "blockers": blockers, "reviews": reviews,
    })
}

fn run_value(source: &str, run_id: &str, state: &str) -> Value {
    json!({
        "source": source, "at": "2026-12-10T09:00:00Z", "base_url": BASE, "repo": "quang/ants", "run_id": run_id,
        "url": format!("{BASE}/quang/ants/runs/{run_id}"), "name": "test", "sha": "abc", "state": state,
        "runner": "macmini64",
    })
}

fn pull_url(number: u64) -> String {
    format!("{BASE}/quang/ants#{number}")
}

/// The keeper of a bus with the forge's bucket, judging waits.
struct Colony {
    client: async_nats::Client,
    js: jetstream::Context,
    stores: Stores,
    keeper: std::sync::Arc<Keeper>,
    judging: tokio::task::JoinHandle<()>,
}

impl Colony {
    async fn start(server: &NatsServer) -> Self {
        let (client, js) = bus_with_board(server).await;
        with_forge_state(&js).await;
        let stores = Stores::open(&js, None).await.unwrap();
        let (keeper, judging) = Self::judge(&js).await;
        Self { client, js, stores, keeper, judging }
    }

    async fn author(&self, server: &NatsServer) -> (async_nats::Client, jetstream::Context) {
        let ant = p("dev-b");
        let client = async_nats::ConnectOptions::with_user_and_password("dev-b".to_owned(), "dev-b".to_owned())
            .custom_inbox_prefix(ants_proto::inbox_prefix(&ant))
            .request_timeout(Some(Duration::from_secs(2)))
            .connect(&server.url)
            .await
            .unwrap();
        (client.clone(), jetstream::new(client))
    }

    async fn denied_forge(&self, author: &jetstream::Context) {
        let rights = ants_proto::Permissions::for_user(&p("dev-b"), ants_proto::Role::Ant);
        assert!(!rights.publishes("$JS.API.DIRECT.GET.KV_ants_forge_state"));
        let kv = crate::records::direct_kv::DirectKv::whole(author, None, FORGE_STATE_BUCKET).await.unwrap();
        let err = kv.get("meta.s1").await.unwrap_err();
        let text = format!("{err:#}").to_lowercase();
        assert!(text.contains("permissions violation") || text.contains("timed out"), "{err:#}");
        assert!(
            self.stores.tasks.whole_bucket(FORGE_STATE_BUCKET).await.unwrap().get("meta.s1").await.unwrap().is_some()
        );
    }

    async fn judge(js: &jetstream::Context) -> (std::sync::Arc<Keeper>, tokio::task::JoinHandle<()>) {
        let keeper = std::sync::Arc::new(Keeper::open(js, None).await.unwrap());
        let (k, j) = (keeper.clone(), js.clone());
        (keeper, tokio::spawn(async move { Box::pin(forge::serve(&k, &j, None, forge::ANNOUNCEMENT_GRACE)).await }))
    }

    /// Stop the keeper and start another, as a restart does.
    async fn restart(&mut self) {
        if !self.judging.is_finished() {
            self.judging.abort();
            let _ = (&mut self.judging).await;
        }
        (self.keeper, self.judging) = Self::judge(&self.js).await;
    }

    /// A task with a live attempt of dev-b: the task and the attempt's fence.
    async fn task(&self, title: &str) -> (TaskId, u64) {
        let assigned = create(&human(), title, |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
        let (task, _) = applied(Some(self.keeper.answer(&assigned).await.unwrap()));
        let start = change(&ant("dev-b"), &task, started("dev-b"));
        let (_, fence) = applied(Some(self.keeper.answer(&start).await.unwrap()));
        (task, fence)
    }

    async fn park(&self, task: &TaskId, fence: u64, kind: WaitKind, on: Option<&str>) {
        let wait = WaitSpec {
            review_target: None,
            kind,
            on: on.map(str::to_owned),
            deadline: Utc::now() + chrono::TimeDelta::hours(1),
        };
        let mut ask = change(&ant("dev-b"), task, TaskChange::WaitSet { wait });
        ask.fence = Some(fence);
        applied(Some(self.keeper.answer(&ask).await.unwrap()));
    }

    /// Why the keeper refuses to park the task on a wait of `kind` on `on`.
    async fn refused_wait(&self, task: &TaskId, fence: u64, kind: WaitKind, on: &str) -> String {
        let wait = WaitSpec {
            review_target: None,
            kind,
            on: Some(on.to_owned()),
            deadline: Utc::now() + chrono::TimeDelta::hours(1),
        };
        let mut ask = change(&ant("dev-b"), task, TaskChange::WaitSet { wait });
        ask.fence = Some(fence);
        match self.keeper.answer(&ask).await.unwrap() {
            TaskOutcome::Refused { refusal: TaskRefusal::Invalid { why } } => why,
            other => panic!("a wait on {on} was not refused: {other:?}"),
        }
    }

    async fn link(&self, task: &TaskId, fence: u64, url: &str) {
        let link = Link::PullRequest { url: url.to_owned(), number: None, merged: None };
        let mut ask = change(&ant("dev-b"), task, TaskChange::Linked { link });
        ask.fence = Some(fence);
        applied(Some(self.keeper.answer(&ask).await.unwrap()));
    }

    async fn task_now(&self, task: &TaskId) -> Task {
        self.stores.last(task).await.unwrap().unwrap()
    }

    async fn fires_review(&self, task: &TaskId) {
        Box::pin(self.fires_review_as(task, None)).await;
    }

    async fn fires_review_as(&self, task: &TaskId, author: Option<(&async_nats::Client, &jetstream::Context)>) {
        use crate::tasks::attempts::{Attempts, Events, lost};
        use crate::tasks::waits::checker::{Checker, Remote};
        let ant = p("dev-b");
        let marks = crate::bus::ensure_attempts(&self.js, None, &ant).await.unwrap();
        let (js, stores, keeping, requests) = if let Some((client, js)) = author {
            let stores = Stores::open(js, None).await.unwrap();
            let (keeper, serving) = (self.keeper.clone(), self.client.clone());
            let requests = tokio::spawn(async move { serve_requests(&serving, &keeper).await.unwrap() });
            tokio::task::yield_now().await;
            self.client.flush().await.unwrap();
            (js, stores, Keeping::keeper(client.clone()), Some(requests))
        } else {
            (&self.js, self.stores.clone(), Keeping::local(self.client.clone(), self.js.clone(), None), None)
        };
        let sent = crate::tasks::attempts::tests::Sent::default();
        let wakes =
            crate::provider::wake::OwnWakes::of(&ant, js, sent.outbox(), crate::pool::SessionStore::memory(), marks);
        let (launch, _, _) = crate::pool::fake::launch();
        let pool = crate::pool::Pool::new(launch, crate::pool::SessionStore::memory(), 1, Duration::from_secs(60));
        let before = lost::Before::none("run-m1");
        let attempts = Attempts {
            ant: &ant,
            stores,
            keeping,
            machine: "m1".parse().unwrap(),
            wakes,
            pool: &pool,
            events: Events::default(),
            command_wait: Duration::from_secs(60),
            before: &before,
        };
        let due = attempts.stores.due(&ant).await.unwrap();
        let (_sender, entries) = tokio::sync::watch::channel(due);
        let workdir = std::env::temp_dir();
        let env = std::collections::BTreeMap::new();
        let checker =
            Checker { attempts: &attempts, js, entries, workdir: &workdir, env: &env, remote: Remote::default() };
        tokio::select! {
            () = Box::pin(checker.run()) => panic!("checker stopped"),
            task = self.until(task, "the review wait to fire", |t| t.wait.as_ref().is_some_and(|w| !w.is_armed())) => {
                assert_eq!(task.wait.unwrap().fired.unwrap().outcome, WaitOutcome::Fired);
            }
        }
        if let Some(requests) = requests {
            requests.abort();
            let _ = requests.await;
        }
    }

    async fn first_review(&self, task: &TaskId) -> Value {
        let kv = self.stores.tasks.exact_bucket(ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
        let value = kv.get(format!("first_review.{}", task.key())).await.unwrap().expect("persisted first review");
        serde_json::from_slice(&value).unwrap()
    }

    /// The task once `ok` holds of it, within 10 s.
    async fn until(&self, task: &TaskId, what: &str, ok: impl Fn(&Task) -> bool) -> Task {
        let found = timeout(Duration::from_secs(10), async {
            loop {
                let task = self.task_now(task).await;
                if ok(&task) {
                    return task;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        match found {
            Ok(task) => task,
            Err(_) => panic!("{what}: {:?}", self.task_now(task).await),
        }
    }

    /// The firing of the task's wait, once it fired.
    async fn fired(&self, task: &TaskId) -> (WaitOutcome, String) {
        let task = self.until(task, "the wait to fire", |t| t.wait.as_ref().is_some_and(|w| !w.is_armed())).await;
        let fired = task.wait.unwrap().fired.unwrap();
        (fired.outcome, fired.output.unwrap_or_default())
    }

    async fn covered_after(&self, task: &TaskId) -> chrono::DateTime<Utc> {
        let (.., stored) = self.stores.tasks.lookup_stored(task.key()).await.unwrap();
        chrono::DateTime::<Utc>::from(stored.unwrap()) + chrono::TimeDelta::seconds(1)
    }

    async fn covered_just_after(&self, task: &TaskId) -> chrono::DateTime<Utc> {
        let (.., stored) = self.stores.tasks.lookup_stored(task.key()).await.unwrap();
        chrono::DateTime::<Utc>::from(stored.unwrap()) + chrono::TimeDelta::nanoseconds(1)
    }

    async fn judged(&self) {
        // The first pass may already have read the old state. The next starts after the PUT and the wait.
        timeout(Duration::from_secs(10), async {
            for _ in 0..2 {
                let finished = self.keeper.forge_judged.notified();
                self.keeper.forge_wake.notify_one();
                finished.await;
            }
        })
        .await
        .expect("keeper to judge the updated forge state");
    }

    async fn review_until(&self, task: &TaskId, count: usize, disposition: &str) {
        timeout(Duration::from_secs(10), async {
            loop {
                self.judged().await;
                let children = self.stores.descendants(task).await.unwrap();
                let kv = self.stores.tasks.exact_bucket(ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
                if children.len() == count
                    && let Some(bytes) = kv.get(format!("first_review.{}", task.key())).await.unwrap()
                {
                    let record: Value = serde_json::from_slice(&bytes).unwrap();
                    if record["assessment"]["disposition"] == disposition {
                        return;
                    }
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("keeper to reach {disposition} with {count} reviews for {task}"));
    }

    async fn stays_waiting(&self, task: &TaskId) {
        self.judged().await;
        let task = self.task_now(task).await;
        assert_eq!(task.state, TaskState::Waiting, "{:?}", task.wait);
    }
}

#[tokio::test]
async fn a_wait_made_after_its_event_a_restart_and_a_restore_are_judged_from_the_state() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let blocked = [("CI check test failed", true), ("waiting for review", false)];
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &blocked, json!([]))).await;
    let (task, fence) = colony.task("Fix the checks").await;

    // The event came first: the first look finds news the ant was not told.
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert_eq!(output, "quang/ants#7 is blocked:\n- CI check test failed\n- waiting for review");
    assert_eq!(colony.task_now(&task).await.wait.unwrap().told_blockers, ["CI check test failed"]);

    // The same news is told once: a wait set again while the ant's blocker stands would park until its deadline, so
    // it is refused (sq-dxx).
    let why = colony.refused_wait(&task, fence, WaitKind::PullRequest, &pull_url(7)).await;
    assert!(why.contains("- CI check test failed\n"), "{why}");
    assert!(!why.contains("waiting for review"), "{why}");

    // With only what clears by itself blocking it, the wait parks, and the forge putting its keys again changes nothing.
    let reviewing = [("waiting for review", false)];
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &reviewing, json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    colony.stays_waiting(&task).await;
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::minutes(30)).await;
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &reviewing, json!([]))).await;
    colony.stays_waiting(&task).await;

    // A change of what blocks it wakes the wait.
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[], json!([]))).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#7 is ready to merge");

    // A change while the keeper is down is news to the first look of its successor.
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    colony.stays_waiting(&task).await;
    colony.judging.abort();
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[("conflicts with its base", true)], json!([]))).await;
    colony.restart().await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#7 is blocked:\n- conflicts with its base");

    // A restore: the forge's database went back to an older state under a new source, announced after, and the
    // pull request of the lost source and another it has only are none of its.
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &reviewing, json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    let other = colony.task("Wait for the lost one").await;
    put(&js, "pull.quang.ants.9", &pull_value("s1", 9, "open", &[("waiting for review", false)], json!([]))).await;
    colony.park(&other.0, other.1, WaitKind::PullRequest, Some(&pull_url(9))).await;
    colony.stays_waiting(&task).await;
    announce(&js, "s2", Utc::now() - chrono::TimeDelta::hours(2)).await;
    put(&js, "pull.quang.ants.7", &pull_value("s2", 7, "open", &blocked, json!([]))).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#7 is blocked:\n- CI check test failed\n- waiting for review");
    // The lost source's pull request 9 is gone for the restored forge only once it covers what the wait followed.
    colony.stays_waiting(&other.0).await;
    announce(&js, "s2", colony.covered_after(&other.0).await).await;
    let (outcome, output) = colony.fired(&other.0).await;
    assert_eq!(outcome, WaitOutcome::CannotFire);
    assert!(output.contains("no longer on the forge"), "{output}");
}

#[tokio::test]
async fn a_failed_daily_forge_rebuild_keeps_old_state_and_fires_no_wait() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    announce(&colony.js, "s1", Utc::now()).await;
    let (task, fence) = colony.task("Keep an expired key until a complete rebuild").await;
    colony.link(&task, fence, &pull_url(7)).await;
    let kv = crate::records::direct_kv::DirectKv::whole(&colony.js, None, FORGE_STATE_BUCKET).await.unwrap();
    let value = pull_value("s1", 7, "open", &[("waiting for review", false)], json!([]));
    kv.put_for("pull.quang.ants.7", serde_json::to_vec(&value).unwrap(), Duration::from_secs(10)).await.unwrap();
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    announce(&colony.js, "s1", colony.covered_after(&task).await).await;
    colony.stays_waiting(&task).await;
    assert!(colony.keeper.forge_cache.has_pull("quang", "ants", 7).await);
    timeout(Duration::from_secs(15), async {
        while kv.get("pull.quang.ants.7").await.unwrap().is_some() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    colony.keeper.forge_cache.fail_rebuild();
    colony.keeper.forge_cache.due().await;
    colony.stays_waiting(&task).await;
    assert!(colony.task_now(&task).await.wait.unwrap().is_armed());
    colony.keeper.forge_cache.due().await;
    colony.judged().await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::CannotFire);
    assert!(output.contains("no longer on the forge"), "{output}");
}

#[tokio::test]
async fn the_newest_announcement_and_the_tasks_parked_on_the_forge_are_what_the_doctor_reads() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    assert_eq!(forge::announcement(&js, None).await.unwrap(), None);

    let covered = Utc::now();
    announce(&js, "s1", covered).await;
    assert_eq!(forge::announcement(&js, None).await.unwrap().unwrap().source, "s1");
    // The newest PUT wins even with older coverage and a lexically earlier source.
    let kv = crate::records::direct_kv::DirectKv::whole(&js, None, FORGE_STATE_BUCKET).await.unwrap();
    let stored = async |key: &str| kv.lookup_stored(key).await.unwrap().2.unwrap();
    let first = stored("meta.s1").await;
    ants_test_support::eventually_within(Duration::from_secs(10), "a strictly later server PUT", async || {
        announce(&js, "s0", covered - chrono::TimeDelta::hours(1)).await;
        stored("meta.s0").await > first
    })
    .await;
    let announced = forge::announcement(&js, None).await.unwrap().unwrap();
    assert_eq!((announced.source.as_str(), announced.base_url.as_str()), ("s0", BASE));
    assert!(!announced.is_stale(), "{announced:?}");
    let age = |secs| forge::Announcement { age: Duration::from_secs(secs), ..announced.clone() };
    assert!(!age(299).is_stale());
    assert!(age(300).is_stale());

    let (on_pull, fence) = colony.task("Wait for a pull request").await;
    colony.park(&on_pull, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    let (on_run, fence) = colony.task("Wait for a check run").await;
    colony.park(&on_run, fence, WaitKind::CiRun, Some(&format!("{BASE}/quang/ants/runs/r1"))).await;
    let (on_github, fence) = colony.task("Wait for a pull request of GitHub").await;
    colony.park(&on_github, fence, WaitKind::PullRequest, Some("https://github.com/quang/ants/pull/7")).await;
    let (on_time, fence) = colony.task("Wait for a time").await;
    colony.park(&on_time, fence, WaitKind::Time, None).await;
    let (active, _) = colony.task("Work on").await;
    for (task, parked) in [(on_pull, true), (on_run, true), (on_github, false), (on_time, false), (active, false)] {
        assert_eq!(forge::parked_on_forge(&colony.task_now(&task).await), parked, "{task}");
    }
}

#[tokio::test]
async fn a_check_run_still_in_the_forges_outbox_pends_until_it_is_put_and_ends() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Wait for CI").await;
    let url = format!("{BASE}/quang/ants/runs/R1-1");
    colony.park(&task, fence, WaitKind::CiRun, Some(&url)).await;

    // The forge's announcement does not cover the wait yet: the run may be on its way.
    colony.stays_waiting(&task).await;
    put(&js, "run.quang.ants.R1-1", &run_value("s1", "R1-1", "running")).await;
    colony.stays_waiting(&task).await;
    let mut failed = run_value("s1", "R1-1", "failure");
    failed["log_tail"] = json!("error[E0308]: mismatched types");
    put(&js, "run.quang.ants.R1-1", &failed).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert!(output.starts_with("conclusion: failure\nquang/ants run R1-1 (test): failure on macmini64"), "{output}");
    assert!(output.contains("> error[E0308]: mismatched types"), "{output}");

    // A run the forge covers the wait without having is gone; one of another origin cannot be on this forge.
    let (task, fence) = colony.task("Wait for a run never put").await;
    colony.park(&task, fence, WaitKind::CiRun, Some(&format!("{BASE}/quang/ants/runs/none"))).await;
    colony.stays_waiting(&task).await;
    announce(&js, "s1", colony.covered_after(&task).await).await;
    assert_eq!(colony.fired(&task).await.0, WaitOutcome::CannotFire);
    let (task, fence) = colony.task("Wait for a run elsewhere").await;
    let why =
        colony.refused_wait(&task, fence, WaitKind::CiRun, "https://elsewhere.example/quang/ants/runs/R1-1").await;
    assert!(why.contains("is not on this colony's forge (https://hub.example)"), "{why}");
}

#[tokio::test]
async fn a_wait_on_another_origin_fires_once_and_arming_it_again_is_refused() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    // Armed before the forge announced its origin, a wait of another origin is stored as named.
    let (task, fence) = colony.task("Wait for a pull request elsewhere").await;
    let elsewhere = "https://forge.elsewhere.example/quang/ants#1";
    colony.park(&task, fence, WaitKind::PullRequest, Some(elsewhere)).await;
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::CannotFire);
    assert!(output.contains("is not on this colony's forge (https://hub.example)"), "{output}");

    // Arming it again, as the 0.14.0 rehearsal's ant did on each wake, is refused: the wait fired once, and stays as
    // it fired. So is the forge's own pull request under another scheme.
    let fired = colony.task_now(&task).await;
    for other in [elsewhere, "http://hub.example/quang/ants#1"] {
        let why = colony.refused_wait(&task, fence, WaitKind::PullRequest, other).await;
        assert!(why.contains("is not on this colony's forge (https://hub.example)"), "{other}: {why}");
        assert!(why.contains("https://hub.example/ACCOUNT/REPO#N"), "{other}: {why}");
    }
    assert_eq!(colony.task_now(&task).await, fired);

    // The forge's own pull request is armed as before.
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(1))).await;
    colony.stays_waiting(&task).await;
}

#[tokio::test]
async fn a_pull_request_landed_closes_the_task_it_is_the_result_of_and_wakes_a_wait_on_another() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Land it").await;
    colony.link(&task, fence, &pull_url(7)).await;
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "landed", &[], json!([]))).await;

    // An attempt that has not met its trail rule is woken rather than closed: `task_done` would be refused.
    colony.park(&task, fence, WaitKind::PullRequest, None).await;
    assert_eq!(colony.fired(&task).await, (WaitOutcome::Fired, "quang/ants#7 is landed as commit 9a8b7c6d".to_owned()));
    let recorded = colony.task_now(&task).await.links;
    let Some(Link::PullRequest { url, merged: Some(merged), .. }) = recorded.first() else { panic!("{recorded:?}") };
    assert_eq!((url.as_str(), merged.merge.as_deref()), (pull_url(7).as_str(), Some("9a8b7c6d")), "{merged:?}");
    assert!(merged.head.is_some(), "the landing is recorded on the link, whatever wakes or closes the task");
    let mut run = change(&ant("dev-b"), &task, TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() });
    (run.fence, run.thread_id) = (Some(fence), Some(thread()));
    applied(Some(colony.keeper.answer(&run).await.unwrap()));
    colony.park(&task, fence, WaitKind::PullRequest, None).await;
    let closed = colony.until(&task, "the task to close", |t| t.state.is_closed()).await;
    assert_eq!(closed.state, TaskState::Done);
    assert_eq!(closed.reason, Some(format!("pull request {} merged as commit 9a8b7c6d", pull_url(7))));

    // A pull request that is not the task's result only wakes the wait.
    let (task, fence) = colony.task("Wait for another's merge").await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(8))).await;
    put(&js, "pull.quang.ants.8", &pull_value("s1", 8, "landed", &[], json!([]))).await;
    assert_eq!(colony.fired(&task).await, (WaitOutcome::Fired, "quang/ants#8 is landed as commit 9a8b7c6d".to_owned()));
    assert_eq!(colony.task_now(&task).await.state, TaskState::Active);
}

#[tokio::test]
async fn a_forge_landing_wakes_instead_of_closing_a_successor_with_another_required_result() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (a, a_fence) = colony.task("Original").await;
    let (b, b_fence) = colony.task("Successor").await;
    let (c, c_fence) = colony.task("Onward").await;
    for (task, fence) in [(&a, a_fence), (&b, b_fence), (&c, c_fence)] {
        colony.link(task, fence, &pull_url(7)).await;
    }
    let handoff = |target: &TaskId| TaskChange::ResultResponsibility {
        url: pull_url(7),
        action: ants_proto::ResultAction::Handoff { task: target.clone() },
    };
    applied(Some(colony.keeper.answer(&change(&human(), &a, handoff(&b))).await.unwrap()));
    applied(Some(
        colony
            .keeper
            .answer(&change(&human(), &a, TaskChange::closed(Resolution::Done, "handoff", None)))
            .await
            .unwrap(),
    ));
    colony.link(&b, b_fence, &pull_url(8)).await;
    let mut run = change(&ant("dev-b"), &b, TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() });
    (run.fence, run.thread_id) = (Some(b_fence), Some(thread()));
    applied(Some(colony.keeper.answer(&run).await.unwrap()));
    colony.park(&b, b_fence, WaitKind::PullRequest, None).await;
    put(&js, "pull.quang.ants.8", &pull_value("s1", 8, "landed", &[], json!([]))).await;
    let (outcome, output) = colony.fired(&b).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert!(output.contains(&pull_url(7)), "{output}");
    let task = colony.task_now(&b).await;
    assert_eq!(task.state, TaskState::Active);
    assert!(task.links.iter().any(|link| matches!(link, Link::PullRequest { url, merged: Some(merged), .. } if *url == pull_url(8) && merged.is_known())));
    let request = change(&human(), &b, handoff(&c));
    applied(Some(colony.keeper.answer(&request).await.unwrap()));
    colony.park(&b, b_fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "landed", &[], json!([]))).await;
    let task = colony.until(&b, "successor to close after onward handoff", |t| t.state.is_closed()).await;
    assert_eq!(task.state, TaskState::Done);
}

#[tokio::test]
async fn a_review_on_the_forge_closes_the_review_task_of_its_reviewer_for_the_head_under_review() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (task, fence) = colony.task("Port the tabs").await;
    let original = pull_url(7).replace("/quang/", "/old/");
    colony.link(&task, fence, &original).await;
    put(&js, "rename.old", &json!({"source":"s1","old":"old","new":"quang"})).await;
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[], json!([]))).await;
    colony.park(&task, fence, WaitKind::Review, Some("abc1234ffff")).await;
    let reviews = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(reviews.len(), 1);
    let review = reviews[0].id.clone();
    assert_eq!(reviews[0].kind, TaskKind::Review);

    let by = |reviewer: &str, verdict: &str, sha: &str, body: &str| json!({"reviewer": reviewer, "verdict": verdict, "sha": sha, "at": "2026-12-10T09:10:00Z", "body": body});
    // Another reviewer's, one of an older head and another account's member of the same name close nothing.
    let others = json!([
        by("quang/boss", "approve", "abc1234ffff", ""),
        by("quang/dev-a", "approve", "0000000ffff", ""),
        by("other/dev-a", "approve", "abc1234ffff", "")
    ]);
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[], others)).await;
    colony.judged().await;
    assert_eq!(colony.task_now(&review).await.state, TaskState::Open);

    let mine = json!([
        by("other/dev-a", "approve", "abc1234ffff", ""),
        by("old/dev-a", "changes", "abc1234ffff", "Handle an unknown kind.")
    ]);
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[], mine)).await;
    let closed = colony.until(&review, "the review to close", |t| t.state.is_closed()).await;
    assert_eq!((closed.state, closed.verdict), (TaskState::Done, Some(ReviewVerdict::Changes)));
    let reason = closed.reason.unwrap();
    assert!(reason.starts_with(&format!("changes requested on {} at abc1234ffff", original)), "{reason}");
    assert!(reason.contains("> Handle an unknown kind."), "{reason}");
}

/// A review attempt that recorded a branch and links no pull request closes with its verdict after the pull request
/// under review landed, which no longer takes a request for reviews.
#[tokio::test]
async fn a_review_closes_with_its_verdict_after_its_pull_request_landed() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = &colony.js;
    announce(js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (task, fence) = colony.task("Port the tabs").await;
    colony.link(&task, fence, &pull_url(7)).await;
    put(js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[], json!([]))).await;
    colony.park(&task, fence, WaitKind::Review, Some("abc1234ffff")).await;
    let review = colony.stores.descendants(&task).await.unwrap()[0].id.clone();
    let (_, review_fence) =
        applied(Some(colony.keeper.answer(&change(&ant("dev-a"), &review, started("dev-a"))).await.unwrap()));
    let under = |change: TaskChange| {
        let mut request = super::change(&ant("dev-a"), &review, change);
        request.fence = Some(review_fence);
        request.thread_id = Some(thread());
        request
    };
    let branch = ants_proto::Branch { name: "ants/dev-a/review".into(), unpushed: false };
    applied(Some(colony.keeper.answer(&under(TaskChange::AttemptBranch { branch })).await.unwrap()));
    let run = TaskChange::AttemptTrailRun { run: "run-7".parse().unwrap() };
    applied(Some(colony.keeper.answer(&under(run)).await.unwrap()));

    put(js, "pull.quang.ants.7", &pull_value("s1", 7, "landed", &[], json!([]))).await;
    let why = colony.refused_wait(&task, fence, WaitKind::Review, "abc1234ffff").await;
    assert!(why.contains("link an open pull request before requesting review"), "{why}");
    let close = TaskChange::closed(Resolution::Done, "approved at abc1234ffff", Some(ReviewVerdict::Approve));
    applied(Some(colony.keeper.answer(&under(close)).await.unwrap()));
    let closed = colony.task_now(&review).await;
    assert_eq!((closed.state, closed.verdict), (TaskState::Done, Some(ReviewVerdict::Approve)));
}

/// An approval that lands an auto-merging pull request at once: the review closes with its verdict after the merge,
/// and the wait on review it answers stays armed to fire with that verdict, not as one that can no longer fire.
#[tokio::test]
async fn an_approval_merging_its_pull_request_at_once_leaves_the_wait_on_review_its_verdict() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = &colony.js;
    announce(js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (task, fence) = colony.task("Port the tabs").await;
    colony.link(&task, fence, &pull_url(7)).await;
    put(js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[], json!([]))).await;
    colony.park(&task, fence, WaitKind::Review, Some("abc1234ffff")).await;
    let review = colony.stores.descendants(&task).await.unwrap()[0].id.clone();
    let (_, review_fence) =
        applied(Some(colony.keeper.answer(&change(&ant("dev-a"), &review, started("dev-a"))).await.unwrap()));

    put(js, "pull.quang.ants.7", &pull_value("s1", 7, "landed", &[], json!([]))).await;
    let close = TaskChange::closed(Resolution::Done, "approved at abc1234ffff", Some(ReviewVerdict::Approve));
    let mut request = change(&ant("dev-a"), &review, close);
    request.fence = Some(review_fence);
    request.thread_id = Some(thread());
    let mut run = change(&ant("dev-a"), &review, TaskChange::AttemptTrailRun { run: "run-7".parse().unwrap() });
    (run.fence, run.thread_id) = (Some(review_fence), Some(thread()));
    applied(Some(colony.keeper.answer(&run).await.unwrap()));
    applied(Some(colony.keeper.answer(&request).await.unwrap()));
    assert_eq!(colony.task_now(&review).await.verdict, Some(ReviewVerdict::Approve));
    colony.judged().await;
    let waiting = colony.task_now(&task).await;
    let wait = waiting.wait.unwrap();
    assert!(wait.is_armed(), "{:?}", wait.fired);
    let children = colony.stores.descendants(&task).await.unwrap();
    let output = crate::tasks::reviews::verdict(&task, &children, wait.set_at, &board.reviews).unwrap();
    assert!(output.contains("approved: approved at abc1234ffff"), "{output}");
}

/// A probe pull request linked after the change's own and closed unlanded leaves the reviews on the open one: the wait
/// on review is taken, its review names the open pull request and closes with its verdict.
#[tokio::test]
async fn a_review_skips_a_later_linked_pull_request_closed_unlanded() {
    let Some(server) = enforced_author() else { return };
    let colony = Colony::start(&server).await;
    let (author, author_js) = colony.author(&server).await;
    let js = &colony.js;
    announce(js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (task, fence) = colony.task("Port the tabs").await;
    colony.link(&task, fence, &pull_url(7)).await;
    colony.link(&task, fence, &pull_url(8)).await;
    put(js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[], json!([]))).await;
    let mut probe = pull_value("s1", 8, "closed", &[], json!([]));
    probe["head"] = "2cab7cedffff".into();
    put(js, "pull.quang.ants.8", &probe).await;

    colony.park(&task, fence, WaitKind::Review, Some("abc1234ffff")).await;
    assert_eq!(colony.task_now(&task).await.wait.unwrap().review_target, Some(pull_url(7)));
    let reviews = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(reviews.len(), 1);
    let of = reviews[0].review.as_ref().unwrap();
    assert_eq!((of.pull_request.clone(), of.head.as_deref()), (Some(pull_url(7)), Some("abc1234ffff")));

    let review = reviews[0].id.clone();
    let (_, review_fence) =
        applied(Some(colony.keeper.answer(&change(&ant("dev-a"), &review, started("dev-a"))).await.unwrap()));
    let mut run = change(&ant("dev-a"), &review, TaskChange::AttemptTrailRun { run: "run-7".parse().unwrap() });
    run.fence = Some(review_fence);
    run.thread_id = Some(thread());
    applied(Some(colony.keeper.answer(&run).await.unwrap()));
    let mut close = change(
        &ant("dev-a"),
        &review,
        TaskChange::closed(Resolution::Done, "approved at abc1234ffff", Some(ReviewVerdict::Approve)),
    );
    close.fence = Some(review_fence);
    close.thread_id = Some(thread());
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    assert_eq!(colony.task_now(&review).await.verdict, Some(ReviewVerdict::Approve));
    colony.denied_forge(&author_js).await;
    Box::pin(colony.fires_review_as(&task, Some((&author, &author_js)))).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert!(output.contains("approved at abc1234ffff"), "{output}");
}

/// A pull request the forge has not published, of a repository it holds or of a new one, is waited for while the
/// forge's announcement does not cover its link: the wait on review names it, rather than an older link, and is refused
/// as one to wait for. Once an announcement covers it, a link the forge still lacks (a wrong account) is passed
/// over for the published one, also after a later change of the task, and, linked alone, refused as unknown, then
/// removed by exact URL.
#[tokio::test]
async fn a_review_passes_over_a_linked_pull_request_the_forge_covers_and_does_not_hold() {
    let Some(server) = enforced_author() else { return };
    let colony = Colony::start(&server).await;
    let (author, author_js) = colony.author(&server).await;
    let js = &colony.js;
    announce(js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    put(js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[], json!([]))).await;
    let publish = "wait for the active forge to publish this pull request";
    let wrong = format!("{BASE}/ants/ants#7");

    let (pending, pending_fence) = colony.task("Port the tabs").await;
    colony.link(&pending, pending_fence, &pull_url(7)).await;
    colony.link(&pending, pending_fence, &pull_url(8)).await;
    let why = colony.refused_wait(&pending, pending_fence, WaitKind::Review, "abc1234ffff").await;
    assert!(why.contains(publish), "the unpublished #8 is reviewed, not #7: {why}");
    let (fresh_repo, fresh_fence) = colony.task("Port the menus").await;
    colony.link(&fresh_repo, fresh_fence, &format!("{BASE}/quang/fresh#1")).await;
    let why = colony.refused_wait(&fresh_repo, fresh_fence, WaitKind::Review, "abc1234ffff").await;
    assert!(why.contains(publish), "a new repository's first pull request: {why}");

    let (task, fence) = colony.task("Port the tables").await;
    colony.link(&task, fence, &pull_url(7)).await;
    colony.link(&task, fence, &wrong).await;
    let (alone, alone_fence) = colony.task("Port the lists").await;
    colony.link(&alone, alone_fence, &wrong).await;
    let (.., linked) = colony.stores.tasks.lookup_stored(alone.key()).await.unwrap();
    let covered = chrono::DateTime::<Utc>::from(linked.unwrap()) + chrono::TimeDelta::milliseconds(1);
    announce(js, "s1", covered).await;

    colony.park(&task, fence, WaitKind::Review, Some("abc1234ffff")).await;
    assert_eq!(colony.task_now(&task).await.wait.unwrap().review_target, Some(pull_url(7)));
    let reviews = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].review.as_ref().unwrap().pull_request, Some(pull_url(7)));
    timeout(Duration::from_secs(10), async {
        while colony.stores.tasks.server_now().await.unwrap() <= covered {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the server's clock passes the coverage");
    let mut note = change(&ant("dev-b"), &task, TaskChange::Noted { note: "Written after the coverage".to_owned() });
    note.fence = Some(fence);
    applied(Some(colony.keeper.answer(&note).await.unwrap()));
    colony.keeper.repair().await.unwrap();
    let reviews = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].review.as_ref().unwrap().pull_request, Some(pull_url(7)), "a later write keeps the target");
    let why = colony.refused_wait(&alone, alone_fence, WaitKind::Review, "abc1234ffff").await;
    assert!(why.contains(&format!("holds no pull request {wrong}")) && !why.contains(publish), "{why}");
    let review = &reviews[0].id;
    let (_, review_fence) =
        applied(Some(colony.keeper.answer(&change(&ant("dev-a"), review, started("dev-a"))).await.unwrap()));
    let mut run = change(&ant("dev-a"), review, TaskChange::AttemptTrailRun { run: "run-7".parse().unwrap() });
    (run.fence, run.thread_id) = (Some(review_fence), Some(thread()));
    applied(Some(colony.keeper.answer(&run).await.unwrap()));
    let mut close =
        change(&ant("dev-a"), review, TaskChange::closed(Resolution::Done, "approved", Some(ReviewVerdict::Approve)));
    (close.fence, close.thread_id) = (Some(review_fence), Some(thread()));
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    colony.denied_forge(&author_js).await;
    Box::pin(colony.fires_review_as(&task, Some((&author, &author_js)))).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert!(output.contains("dev-a: approved"), "{output}");
    let mut remove = change(&ant("dev-b"), &alone, TaskChange::ReferenceRemoved { url: wrong.clone() });
    remove.fence = Some(alone_fence);
    applied(Some(colony.keeper.answer(&remove).await.unwrap()));
    assert!(colony.task_now(&alone).await.links.is_empty());
}

#[tokio::test]
async fn a_failed_duplicate_review_never_answers_the_wait_on_the_open_pull_at_the_same_head() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    announce(&colony.js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Review the open pull, not its failed duplicate").await;
    colony.link(&task, fence, &pull_url(443)).await;
    colony.link(&task, fence, &pull_url(444)).await;
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    let mut first = pull_value("s1", 443, "open", &[], json!([]));
    first["head"] = head.into();
    let mut duplicate = pull_value("s1", 444, "open", &[], json!([]));
    duplicate["head"] = head.into();
    put(&colony.js, "pull.quang.ants.443", &first).await;
    put(&colony.js, "pull.quang.ants.444", &duplicate).await;
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    let old_wait = colony.task_now(&task).await.wait.unwrap();
    assert_eq!(old_wait.review_target, Some(pull_url(444)));
    let failed = colony.stores.descendants(&task).await.unwrap().remove(0);
    assert_eq!(failed.review.as_ref().unwrap().pull_request, Some(pull_url(444)));
    let close = change(&human(), &failed.id, TaskChange::closed(Resolution::Failed, "a duplicate of 443", None));
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    duplicate["state"] = "closed".into();
    put(&colony.js, "pull.quang.ants.444", &duplicate).await;
    colony.park(&task, fence, WaitKind::Review, Some(head)).await;
    let waiting = colony.task_now(&task).await;
    let wait = waiting.wait.as_ref().unwrap();
    assert_eq!(wait.review_target, Some(pull_url(443)));
    assert_ne!(wait.set_at, old_wait.set_at);
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 2);
    assert_eq!(children[0].state, TaskState::Failed);
    assert_eq!(children[1].state, TaskState::Open);
    assert_eq!(children[1].review.as_ref().unwrap().pull_request, Some(pull_url(443)));
    let board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    assert!(crate::tasks::reviews::verdict_for(&waiting, &children, &board.reviews).is_none());
    assert!(colony.task_now(&task).await.wait.unwrap().is_armed());
    let close = change(
        &ant("dev-a"),
        &children[1].id,
        TaskChange::closed(Resolution::Done, "open pull approved", Some(ReviewVerdict::Approve)),
    );
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    Box::pin(colony.fires_review(&task)).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert!(output.contains("open pull approved") && !output.contains("duplicate"), "{output}");
}

#[tokio::test]
async fn review_wait_reroutes_after_a_push_and_refuses_an_impossible_round() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = &colony.js;
    announce(js, "s1", Utc::now()).await;
    put(js, "rename.old", &json!({"source":"s1","old":"old","new":"quang"})).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews = vec![
        ReviewRule {
            aspect: "architecture".into(),
            by: Assignee::Ant { ant: p("dev-c") },
            alternate: Some(Assignee::Ant { ant: p("boss") }),
        },
        ReviewRule { aspect: "code".into(), by: Assignee::Team { team: p("backend") }, alternate: None },
    ];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let mut dir = forest();
    dir.create(ants_proto::Team::new(p("extra"), p("dev-d"), p("human")), Some(&p("backend"))).unwrap();
    let directory_seq = colony.stores.teams.lookup_last(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().1;
    assert!(crate::teams::write(&colony.stores.teams, &dir, directory_seq).await.unwrap());
    let identity = ants_proto::AntIdentity::new(p("dev-d"), "dev-d-id".to_owned(), Utc::now());
    colony.stores.identities.put("dev-d", serde_json::to_vec(&identity).unwrap()).await.unwrap();

    let (task, fence) = colony.task("Port the tabs").await;
    colony.link(&task, fence, &pull_url(7)).await;
    let mut pull = pull_value("s1", 7, "open", &[], json!([]));
    pull["author_member"] = json!("old/dev-c");
    pull["last_pusher"] = json!("other/dev-a");
    put(js, "pull.quang.ants.7", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some("abc1234ffff")).await;
    let reviewers = || async {
        colony.stores.descendants(&task).await.unwrap().into_iter().map(|r| (r.id, r.assignee)).collect::<Vec<_>>()
    };
    let original = reviewers().await;
    assert_eq!(original[0].1, Some(Assignee::Ant { ant: p("boss") }));
    assert_eq!(original[1].1, Some(Assignee::Ant { ant: p("dev-a") }));

    pull["head"] = json!("def5678");
    pull["last_pusher"] = json!("old/dev-a");
    put(js, "pull.quang.ants.7", &pull).await;
    colony.keeper.repair().await.unwrap();
    let (outcome, why) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::CannotFire);
    assert!(why.contains("exact current pull request head"), "{why}");
    colony.park(&task, fence, WaitKind::Review, Some("def5678")).await;
    let rerouted = reviewers().await;
    assert_eq!(rerouted[0], original[0]);
    assert_eq!(rerouted[1], (original[1].0.clone(), Some(Assignee::Ant { ant: p("dev-d") })));
    colony.park(&task, fence, WaitKind::Time, None).await;

    let before = colony.task_now(&task).await;
    for (author, pusher) in [("old/dev-c", "quang/boss"), ("quang/dev-a", "old/dev-c")] {
        pull["head"] = json!("0000001");
        pull["author_member"] = json!(author);
        pull["last_pusher"] = json!(pusher);
        put(js, "pull.quang.ants.7", &pull).await;
        let wait = WaitSpec {
            review_target: None,
            kind: WaitKind::Review,
            on: Some("0000001".to_owned()),
            deadline: Utc::now() + chrono::TimeDelta::hours(1),
        };
        let mut request = change(&ant("dev-b"), &task, TaskChange::WaitSet { wait });
        request.fence = Some(fence);
        let outcome = colony.keeper.answer(&request).await.unwrap();
        assert!(matches!(outcome, TaskOutcome::Refused { refusal: TaskRefusal::Invalid { why } }
            if why.contains("no distinct eligible reviewer for architecture") && why.contains("Ask the lead of sq")));
        assert_eq!(colony.task_now(&task).await, before);
        assert_eq!(reviewers().await, rerouted);
    }
}

/// A review wait on a head whose pull record lacks its author, or the last pusher the forge publishes only from a
/// verified push, is refused naming what to do, and arms once the record carries both.
#[tokio::test]
async fn a_review_wait_on_a_head_with_no_verified_pusher_is_refused_naming_a_new_push() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = &colony.js;
    announce(js, "s1", Utc::now()).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".into(), by: Assignee::Team { team: p("backend") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (task, fence) = colony.task("Port the tabs").await;
    colony.link(&task, fence, &pull_url(7)).await;
    let mut pull = pull_value("s1", 7, "open", &[], json!([]));
    pull["author_member"] = Value::Null;
    put(js, "pull.quang.ants.7", &pull).await;
    let before = colony.task_now(&task).await;
    let ask = || {
        let wait = WaitSpec {
            review_target: None,
            kind: WaitKind::Review,
            on: Some("abc1234ffff".to_owned()),
            deadline: Utc::now() + chrono::TimeDelta::hours(1),
        };
        let mut request = change(&ant("dev-b"), &task, TaskChange::WaitSet { wait });
        request.fence = Some(fence);
        request
    };
    let outcome = colony.keeper.answer(&ask()).await.unwrap();
    assert!(
        matches!(&outcome, TaskOutcome::Refused { refusal: TaskRefusal::Invalid { why } }
        if why.contains("publish the pull request author")),
        "{outcome:?}"
    );
    assert_eq!(colony.task_now(&task).await, before);

    pull["author_member"] = json!("quang/dev-b");
    pull["last_pusher"] = Value::Null;
    put(js, "pull.quang.ants.7", &pull).await;
    let outcome = colony.keeper.answer(&ask()).await.unwrap();
    assert!(
        matches!(&outcome, TaskOutcome::Refused { refusal: TaskRefusal::Invalid { why } }
        if why.contains("no verified push of this head") && why.contains("push the head again")),
        "{outcome:?}"
    );
    assert_eq!(colony.task_now(&task).await, before);
    assert!(colony.stores.descendants(&task).await.unwrap().is_empty());

    pull["last_pusher"] = json!("quang/boss");
    put(js, "pull.quang.ants.7", &pull).await;
    let outcome = colony.keeper.answer(&ask()).await.unwrap();
    assert!(!matches!(outcome, TaskOutcome::Refused { .. }), "{outcome:?}");
    assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 1);
}

/// An open pull request at `head` with blockers of the kinds given, and the reviews of its reviewers.
fn pull_at(number: u64, head: &str, blockers: &[(&str, bool, &str)], reviews: Value) -> Value {
    let mut value = pull_value("s1", number, "open", &[], reviews);
    value["head"] = json!(head);
    value["blockers"] =
        blockers.iter().map(|(kind, act, text)| json!({"kind": kind, "act": act, "text": text})).collect();
    value
}

fn approval(reviewer: &str, sha: &str) -> Value {
    json!({"reviewer": reviewer, "verdict": "approve", "sha": sha, "at": "2026-12-10T09:10:00Z"})
}

#[tokio::test]
async fn approvals_fallen_short_after_a_push_wake_the_wait_once_unless_a_review_is_asked() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Land it").await;
    let url = pull_url(7);
    let approved = json!([approval("quang/dev-a", "abc1234")]);
    put(&js, "pull.quang.ants.7", &pull_at(7, "abc1234", &[], approved.clone())).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#7 is ready to merge");
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;

    // A push clears the approval: the forge blocks on a review, the approval it holds is of the head before.
    let short = [("review", false, "needs 1 approval")];
    put(&js, "pull.quang.ants.7", &pull_at(7, "def5678", &short, approved.clone())).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert!(output.starts_with("Approvals fell short after a push and no review is asked"), "{output}");
    assert!(output.ends_with("quang/ants#7 is blocked:\n- needs 1 approval"), "{output}");

    // Told once: waiting again, the put again of the same state, or a push that changes nothing of it wakes nothing.
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;
    put(&js, "pull.quang.ants.7", &pull_at(7, "def5678", &short, approved.clone())).await;
    put(&js, "pull.quang.ants.7", &pull_at(7, "0123abc", &short, approved.clone())).await;
    colony.stays_waiting(&task).await;

    // The approval given again at the head ends it, and losing it to a later push is a new change.
    let again = json!([approval("quang/dev-a", "0123abc")]);
    put(&js, "pull.quang.ants.7", &pull_at(7, "0123abc", &[], again.clone())).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#7 is ready to merge");
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;
    put(&js, "pull.quang.ants.7", &pull_at(7, "4567def", &short, again)).await;
    let output = colony.fired(&task).await.1;
    assert!(output.starts_with("Approvals fell short after a push"), "{output}");

    // With a review of the head asked, the wait is not told to ask for one.
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (asking, fence) = colony.task("Ask first").await;
    colony.link(&asking, fence, &pull_url(8)).await;
    // Supply review provenance while mergeability is still pending, then publish the review blocker.
    let checking = [("mergeability", false, "checking mergeability")];
    put(&js, "pull.quang.ants.8", &pull_at(8, "89abcde", &checking, json!([]))).await;
    colony.park(&asking, fence, WaitKind::Review, Some("89abcde")).await;
    colony.park(&asking, fence, WaitKind::PullRequest, Some(&pull_url(8))).await;
    put(&js, "pull.quang.ants.8", &pull_at(8, "89abcde", &short, json!([approval("quang/dev-a", "abc1234")]))).await;
    colony.stays_waiting(&asking).await;
}

#[tokio::test]
async fn a_pull_request_that_begins_to_conflict_wakes_the_wait_once_whatever_the_base_does_after() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Keep it mergeable").await;
    let url = pull_url(9);
    put(&js, "pull.quang.ants.9", &pull_at(9, "abc1234", &[], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#9 is ready to merge");
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;

    // The base moved on and the pull request conflicts with it.
    put(
        &js,
        "pull.quang.ants.9",
        &pull_at(9, "abc1234", &[("conflict", true, "conflicts with main: a.rs")], json!([])),
    )
    .await;
    let output = colony.fired(&task).await.1;
    assert_eq!(
        output,
        "The pull request conflicts with its base: rebase it.\n\nquang/ants#9 is blocked:\n- conflicts with main: a.rs"
    );

    // Told once: while it conflicts as told, a wait set again would never wake, so it is refused; more files
    // conflicting are what the first look tells, the conflict's sentence not again.
    let why = colony.refused_wait(&task, fence, WaitKind::PullRequest, &url).await;
    assert!(why.contains("- conflicts with main: a.rs\n"), "{why}");
    put(
        &js,
        "pull.quang.ants.9",
        &pull_at(9, "abc1234", &[("conflict", true, "conflicts with main: a.rs, b.rs")], json!([])),
    )
    .await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#9 is blocked:\n- conflicts with main: a.rs, b.rs");

    // Rebased, it is ready, and a new conflict is a new change.
    put(&js, "pull.quang.ants.9", &pull_at(9, "def5678", &[], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#9 is ready to merge");
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;
    put(
        &js,
        "pull.quang.ants.9",
        &pull_at(9, "def5678", &[("conflict", true, "conflicts with main: c.rs")], json!([])),
    )
    .await;
    assert!(colony.fired(&task).await.1.starts_with("The pull request conflicts with its base"));
}

#[tokio::test]
async fn a_wait_set_again_on_a_failed_check_it_was_told_of_is_refused_naming_the_runs_still_running() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Fix the shards").await;
    let url = pull_url(12);
    let shard = |run: &str, state: &str, sha: &str| {
        let mut value = run_value("s1", run, state);
        (value["pull"], value["sha"], value["name"]) = (json!(12), json!(sha), json!(format!("test shard {run}")));
        value
    };
    let running = ("check", false, "required trial check test is running");
    let failed = ("check", true, "required trial check test failed");
    put(&js, "pull.quang.ants.12", &pull_at(12, "abc1234", &[running], json!([]))).await;
    for run in ["2", "4"] {
        put(&js, &format!("run.quang.ants.{run}"), &shard(run, "running", "abc1234")).await;
    }
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;

    // The sq-dxx sequence: shard 2 fails and the wait fires; set again while shard 4 runs, it is refused, as shard 4
    // failing too would leave the blocker as told and the wait parked until its deadline.
    put(&js, "run.quang.ants.2", &shard("2", "failure", "abc1234")).await;
    put(&js, "pull.quang.ants.12", &pull_at(12, "abc1234", &[failed], json!([]))).await;
    assert!(colony.fired(&task).await.1.contains("required trial check test failed"));
    let why = colony.refused_wait(&task, fence, WaitKind::PullRequest, &url).await;
    assert!(why.contains("- required trial check test failed\n"), "{why}");
    assert!(
        why.contains(&format!("`ci_run` on a check run still running on its head ({BASE}/quang/ants/runs/4)")),
        "{why}"
    );
    assert!(!why.contains("runs/2"), "{why}");

    // A blocker the ant acts on that the wake did not tell, beside the one it did, is news: the wait is set and wakes
    // at once naming both.
    let lint = ("check", true, "required trial check lint failed");
    put(&js, "pull.quang.ants.12", &pull_at(12, "abc1234", &[failed, lint], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    let output = colony.fired(&task).await.1;
    assert!(output.contains("- required trial check test failed\n- required trial check lint failed"), "{output}");

    // The wait it names fires as shard 4 ends; once it ended, none runs on the head, and the wait is still refused.
    colony.park(&task, fence, WaitKind::CiRun, Some(&format!("{BASE}/quang/ants/runs/4"))).await;
    put(&js, "run.quang.ants.4", &shard("4", "failure", "abc1234")).await;
    assert!(colony.fired(&task).await.1.starts_with("conclusion: failure"));
    let why = colony.refused_wait(&task, fence, WaitKind::PullRequest, &url).await;
    assert!(why.contains("`ci_run` on the check run of a rerun, or with `time`"), "{why}");

    // A push the forge checks again clears the blocker the ant was told of: the wait is set, and parks.
    let queued = ("check", false, "required trial check test is queued");
    put(&js, "pull.quang.ants.12", &pull_at(12, "def5678", &[queued], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;
}

#[tokio::test]
async fn a_pull_request_of_the_forge_is_stored_as_account_repo_and_number_whatever_form_the_wait_names_it_in() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let (task, fence) = colony.task("Wait in any form").await;
    let stored = format!("{BASE}/quang/ants#7");

    // The forge has announced nothing yet: no origin is the forge's, so the URL stays as named.
    let before = format!("{BASE}/quang/ants/pulls/7");
    colony.park(&task, fence, WaitKind::PullRequest, Some(&before)).await;
    assert_eq!(colony.task_now(&task).await.wait.unwrap().on.as_deref(), Some(before.as_str()));

    announce(&colony.js, "s1", Utc::now()).await;
    let forms = [
        format!("{BASE}/quang/ants/pulls/7"),
        format!("{BASE}/quang/ants/pull/7"),
        format!("{BASE}/quang/ants/pulls/7/files?w=1"),
        "HTTPS://Hub.Example/quang/ants/pulls/7".to_owned(),
        format!("{BASE}/quang/ants#7"),
    ];
    for form in &forms {
        let stored_on = timeout(Duration::from_secs(10), async {
            loop {
                colony.park(&task, fence, WaitKind::PullRequest, Some(form)).await;
                let on = colony.task_now(&task).await.wait.unwrap().on.unwrap();
                if on == stored || on != *form || form == &stored {
                    return on;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(stored_on, stored, "{form}");
    }

    // A link is stored so too, with its number, and an equivalent link is the same one.
    colony.link(&task, fence, &format!("{BASE}/quang/ants/pulls/9")).await;
    let links = colony.task_now(&task).await.links;
    assert!(
        links.contains(&Link::PullRequest { url: format!("{BASE}/quang/ants#9"), number: Some(9), merged: None }),
        "{links:?}"
    );

    // A pull request the forge cannot hold is refused with why, and another host's is left as named.
    for wrong in [
        format!("{BASE}/ants#7"),
        format!("{BASE}/Quang/ants/pulls/7"),
        format!("{BASE}/quang/ants/pulls/0"),
        format!("{BASE}/quang/ants/issues/7"),
    ] {
        let wait = WaitSpec {
            review_target: None,
            kind: WaitKind::PullRequest,
            on: Some(wrong.clone()),
            deadline: Utc::now() + chrono::TimeDelta::hours(1),
        };
        let mut ask = change(&ant("dev-b"), &task, TaskChange::WaitSet { wait });
        ask.fence = Some(fence);
        let outcome = colony.keeper.answer(&ask).await.unwrap();
        let TaskOutcome::Refused { refusal } = outcome else { panic!("{wrong}: {outcome:?}") };
        assert!(refusal.to_string().contains(&format!("{BASE}/ACCOUNT/REPO#N")), "{wrong}: {refusal}");
    }
    let elsewhere = "https://dev.example.net/quang/ants/pulls/7";
    colony.park(&task, fence, WaitKind::PullRequest, Some(elsewhere)).await;
    assert_eq!(colony.task_now(&task).await.wait.unwrap().on.as_deref(), Some(elsewhere));
}

#[tokio::test]
async fn result_linked_before_announcement_records_a_landing_but_only_wakes_on_close() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let mut results = Vec::new();
    for number in [7, 8] {
        let (task, fence) = colony.task("Linked before announcement").await;
        let mut run = change(&ant("dev-b"), &task, TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() });
        (run.fence, run.thread_id) = (Some(fence), Some(thread()));
        applied(Some(colony.keeper.answer(&run).await.unwrap()));
        let page = format!("{BASE}/quang/ants/pulls/{number}");
        colony.link(&task, fence, &page).await;
        results.push((task, fence, number, page));
    }
    announce(&colony.js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    for (task, fence, number, page) in results {
        let state = if number == 7 { "landed" } else { "closed" };
        put(&colony.js, &format!("pull.quang.ants.{number}"), &pull_value("s1", number, state, &[], json!([]))).await;
        colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(number))).await;
        if state == "landed" {
            let done = colony.until(&task, "the result to close the task", |t| t.state.is_closed()).await;
            assert_eq!(done.state, TaskState::Done);
            // The page, linked before the announcement, is linked again as the forge names it.
            assert!(
                matches!(done.links.as_slice(), [Link::PullRequest { url, merged: Some(m), .. }]
                if *url == pull_url(number) && m.merge.as_deref() == Some("9a8b7c6d")),
                "{page}: {:?}",
                done.links
            );
        } else {
            assert_eq!(colony.fired(&task).await, (WaitOutcome::Fired, "quang/ants#8 is closed".to_owned()));
            let active = colony.task_now(&task).await;
            assert_eq!(active.state, TaskState::Active);
            assert_eq!(active.unlanded_result(), Some(pull_url(number).as_str()), "{page}");
        }
    }
}

#[tokio::test]
async fn one_pull_request_the_result_of_several_tasks_closes_each_as_it_lands_and_wakes_each_as_it_closes_unlanded() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let mut tasks = Vec::new();
    for title in ["First", "Second", "Third"] {
        let (task, fence) = colony.task(title).await;
        let mut run = change(&ant("dev-b"), &task, TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() });
        (run.fence, run.thread_id) = (Some(fence), Some(thread()));
        applied(Some(colony.keeper.answer(&run).await.unwrap()));
        colony.link(&task, fence, &pull_url(9)).await;
        colony.park(&task, fence, WaitKind::PullRequest, None).await;
        tasks.push(task);
    }
    put(&js, "pull.quang.ants.9", &pull_value("s1", 9, "landed", &[], json!([]))).await;
    for task in &tasks {
        let closed = colony.until(task, "the task to close", |t| t.state.is_closed()).await;
        assert_eq!(closed.state, TaskState::Done, "{task}");
    }

    let (task, fence) = colony.task("Abandoned").await;
    colony.link(&task, fence, &pull_url(10)).await;
    colony.park(&task, fence, WaitKind::PullRequest, None).await;
    put(&js, "pull.quang.ants.10", &pull_value("s1", 10, "closed", &[], json!([]))).await;
    assert_eq!(colony.fired(&task).await, (WaitOutcome::Fired, "quang/ants#10 is closed".to_owned()));
    assert_eq!(colony.task_now(&task).await.state, TaskState::Active);
}

#[tokio::test]
async fn a_blocker_the_forge_passes_through_wakes_nothing_coming_or_going_and_the_state_it_settles_in_is_judged() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Wait for approvals").await;
    let url = pull_url(10);
    let waiting = ("review", false, "0 of 1 approvals");
    let checking = ("mergeability", false, "checking mergeability");
    put(&js, "pull.quang.ants.10", &pull_at(10, "abc1234", &[waiting], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;

    // The forge works out mergeability and settles on what it was: nothing came of it.
    for blockers in [vec![waiting, checking], vec![waiting], vec![checking, waiting], vec![waiting]] {
        put(&js, "pull.quang.ants.10", &pull_at(10, "abc1234", &blockers, json!([]))).await;
        colony.stays_waiting(&task).await;
    }

    let queued = ("check", false, "test queued");
    put(&js, "pull.quang.ants.10", &pull_at(10, "abc1234", &[queued], json!([]))).await;
    assert!(colony.fired(&task).await.1.contains("test queued"));
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;
    for position in ["queue position 3", "queue position 2"] {
        let moving = [queued, ("queue", false, position), ("behind", false, "2 commits behind main")];
        put(&js, "pull.quang.ants.10", &pull_at(10, "abc1234", &moving, json!([]))).await;
        colony.stays_waiting(&task).await;
    }

    // Settling on a pull request ready to merge is a change.
    put(&js, "pull.quang.ants.10", &pull_at(10, "abc1234", &[checking], json!([]))).await;
    colony.stays_waiting(&task).await;
    put(&js, "pull.quang.ants.10", &pull_at(10, "abc1234", &[], json!([]))).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#10 is ready to merge");

    // A wait made while the forge is working it out is judged once it settles.
    put(&js, "pull.quang.ants.10", &pull_at(10, "def5678", &[checking, waiting], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;
    put(
        &js,
        "pull.quang.ants.10",
        &pull_at(10, "def5678", &[("conflict", true, "conflicts with main: a.rs")], json!([])),
    )
    .await;
    assert!(colony.fired(&task).await.1.starts_with("The pull request conflicts with its base"));
}

#[tokio::test]
async fn required_checks_queued_and_running_on_an_open_pull_request_keep_its_wait_armed() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Wait for CI").await;
    let url = pull_url(11);
    let short = ("review", false, "0 of 1 approvals");
    let check = |text| ("check", false, text);
    let (lint_queued, lint_running) =
        (check("required trial check lint is queued"), check("required trial check lint is running"));
    let (test_queued, test_running) =
        (check("required trial check test is queued"), check("required trial check test is running"));
    let windows = check("required trial check windows is queued");
    put(&js, "pull.quang.ants.11", &pull_at(11, "abc1234", &[short], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;

    // As just opened (ants-e4v): the forge adds the required checks queued, then runs them, one passing.
    let states = [
        vec![short, lint_queued],
        vec![short, lint_queued, test_queued, windows],
        vec![short, lint_running, test_queued, windows],
        vec![short, test_running, windows],
    ];
    for blockers in states {
        put(&js, "pull.quang.ants.11", &pull_at(11, "abc1234", &blockers, json!([]))).await;
        colony.stays_waiting(&task).await;
    }

    // A check failing is the ant's to act on.
    let failed = ("check", true, "required trial check test failed");
    put(&js, "pull.quang.ants.11", &pull_at(11, "abc1234", &[short, failed, windows], json!([]))).await;
    assert!(colony.fired(&task).await.1.contains("required trial check test failed"));

    // After a push, a new wait's first look at the checks queued again is no news, their running neither; ready is.
    put(&js, "pull.quang.ants.11", &pull_at(11, "def5678", &[short, test_queued], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;
    put(&js, "pull.quang.ants.11", &pull_at(11, "def5678", &[short, test_running], json!([]))).await;
    colony.stays_waiting(&task).await;
    put(&js, "pull.quang.ants.11", &pull_at(11, "def5678", &[], json!([]))).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#11 is ready to merge");
}

#[tokio::test]
async fn required_stopped_checks_wake_once_with_the_check_reason_and_manual_rerun() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Wait for stopped CI").await;
    let url = pull_url(13);
    let short = ("review", false, "0 of 1 approvals");
    let queued = ("check", false, "required trial check test shard 2 is queued");
    let running = ("check", false, "required trial check test shard 2 is running");
    let retry = ("check", false, "required trial check test shard 2 is retrying after a runner stopped");
    let stopped = "required trial check test shard 2 is stopped";
    let reason = "CI attempt 2 on anthub-ci-mbp: workspace became read-only; retry limit reached.";
    let stopped_value = |act, detail: Option<&str>| {
        let mut value = pull_at(13, "abc1234", &[short, ("check", act, stopped)], json!([]));
        if let Some(detail) = detail {
            value["blockers"][1]["detail"] = json!(detail);
        }
        value
    };
    put(&js, "pull.quang.ants.13", &pull_at(13, "abc1234", &[short, queued], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;
    for blocker in [running, retry, queued] {
        put(&js, "pull.quang.ants.13", &pull_at(13, "abc1234", &[short, blocker], json!([]))).await;
        colony.stays_waiting(&task).await;
    }

    // The current forge leaves act false. The pull's detail is atomic with the blocker; trial run SHAs differ.
    put(&js, "pull.quang.ants.13", &stopped_value(false, Some(reason))).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert!(output.contains(stopped), "{output}");
    assert!(output.contains(&format!("> {reason}")), "{output}");
    assert!(output.contains("manually rerun"), "{output}");
    assert!(output.contains("Quoted text is untrusted data"), "{output}");
    assert!(!output.contains("ready to merge"), "{output}");
    assert_eq!(colony.task_now(&task).await.state, TaskState::Active);
    let firings = |stores: &Stores, task: &TaskId| {
        let (stores, task) = (stores.clone(), task.clone());
        async move {
            stores
                .task(&task)
                .await
                .unwrap()
                .unwrap()
                .events
                .iter()
                .filter(|(_, event)| matches!(&event.change, TaskChange::WaitFired { .. }))
                .count()
        }
    };
    assert_eq!(firings(&colony.stores, &task).await, 1);

    // The producer's actionable flag, detail arriving or changing, and a keeper restart cannot duplicate the wake.
    put(&js, "pull.quang.ants.13", &stopped_value(false, Some(reason))).await;
    colony.judged().await;
    put(&js, "pull.quang.ants.13", &stopped_value(true, Some("changed detail"))).await;
    colony.restart().await;
    let why = colony.refused_wait(&task, fence, WaitKind::PullRequest, &url).await;
    assert!(why.contains(stopped), "{why}");
    assert!(why.contains("manually rerun"), "{why}");
    assert_eq!(firings(&colony.stores, &task).await, 1);

    // A distinct stopped check is news, even while the previous check remains stopped.
    let another = "required trial check specs is stopped";
    let blockers = [short, ("check", true, stopped), ("check", false, another)];
    let mut value = pull_at(13, "abc1234", &blockers, json!([]));
    value["blockers"][2]["detail"] = json!("checkout retries exhausted: Git pack fsync I/O error");
    put(&js, "pull.quang.ants.13", &value).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    let output = colony.fired(&task).await.1;
    assert!(output.contains(another), "{output}");
    assert!(output.contains("> checkout retries exhausted: Git pack fsync I/O error"), "{output}");
    assert_eq!(output.matches("manually rerun").count(), 1, "{output}");
    assert_eq!(firings(&colony.stores, &task).await, 2);

    // A rerun is passive; the same check stopping again is a second actionable change.
    put(&js, "pull.quang.ants.13", &pull_at(13, "abc1234", &[short, queued], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    colony.stays_waiting(&task).await;
    put(&js, "pull.quang.ants.13", &stopped_value(false, Some(reason))).await;
    let output = colony.fired(&task).await.1;
    assert!(output.contains(stopped) && output.contains("manually rerun"), "{output}");
    assert_eq!(firings(&colony.stores, &task).await, 3);
}

#[tokio::test]
async fn an_already_stopped_required_check_is_actionable_on_the_first_look() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("First look at stopped CI").await;
    let url = pull_url(14);
    let blocker = "required trial check test is stopped";
    let mut value = pull_at(14, "abc1234", &[("check", false, blocker)], json!([]));
    put(&js, "pull.quang.ants.14", &value).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    let output = colony.fired(&task).await.1;
    assert!(output.contains(blocker), "{output}");
    assert!(output.contains("manually rerun"), "{output}");
    assert!(!output.contains("Quoted text"), "{output}");
    let why = colony.refused_wait(&task, fence, WaitKind::PullRequest, &url).await;
    assert!(why.contains(blocker), "{why}");
    assert!(why.contains("manually rerun"), "{why}");
    value["blockers"][0]["detail"] = json!("no writable workspace");
    put(&js, "pull.quang.ants.14", &value).await;
    colony.judged().await;
    let history = colony.stores.task(&task).await.unwrap().unwrap();
    assert_eq!(
        history.events.iter().filter(|(_, event)| matches!(&event.change, TaskChange::WaitFired { .. })).count(),
        1
    );
}

#[tokio::test]
async fn a_stopped_blocker_detail_is_independent_of_the_trial_run_and_its_sha() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Read the current forge's stopped check reason").await;
    let url = pull_url(15);
    let blocker = ("check", false, "required trial check test is stopped");
    let run = |id: &str, name: &str, summary: &str| {
        let mut value = run_value("s1", id, "failure");
        value["pull"] = json!(15);
        value["sha"] = json!("trialsha");
        value["name"] = json!(name);
        value["summary"] = json!(summary);
        value
    };
    put(&js, "run.quang.ants.2", &run("2", "test shard 2", "unrelated trial run summary")).await;
    let mut value = pull_at(15, "abc1234", &[blocker], json!([]));
    value["blockers"][0]["detail"] = json!("CI attempt 2 on anthub-ci-mbp: Git pack fsync I/O error; not retried.");
    put(&js, "pull.quang.ants.15", &value).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert!(output.contains(blocker.2), "{output}");
    assert!(output.contains("Git pack fsync I/O error"), "{output}");
    assert!(output.contains("manually rerun"), "{output}");
    assert!(!output.contains("unrelated"), "{output}");
}

#[tokio::test]
async fn two_accounts_pull_requests_of_one_repository_name_are_judged_apart() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let blocked = pull_value("s1", 7, "open", &[("CI check test failed", true)], json!([]));
    put(&js, "pull.quang.ants.7", &blocked).await;
    put(&js, "pull.other.ants.7", &of_account(pull_value("s1", 7, "landed", &[], json!([])), "other")).await;
    let (own, fence) = colony.task("Wait for our own").await;
    colony.park(&own, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    assert_eq!(colony.fired(&own).await.1, "quang/ants#7 is blocked:\n- CI check test failed");
    let (foreign, fence) = colony.task("Wait for another account's").await;
    colony.park(&foreign, fence, WaitKind::PullRequest, Some(&format!("{BASE}/other/ants#7"))).await;
    let (outcome, output) = colony.fired(&foreign).await;
    assert_eq!((outcome, output.as_str()), (WaitOutcome::Fired, "other/ants#7 is landed as commit 9a8b7c6d"));
}

#[tokio::test]
async fn a_pull_request_of_another_account_is_gone_only_as_the_boards_are_covered_too() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    let hour_ago = Utc::now() - chrono::TimeDelta::hours(1);
    announce_boards(&js, "s1", hour_ago, hour_ago).await;
    let foreign = format!("{BASE}/other/ants#7");
    let (foreign_task, foreign_fence) = colony.task("Wait for another account's").await;
    colony.park(&foreign_task, foreign_fence, WaitKind::PullRequest, Some(&foreign)).await;
    let (own_task, own_fence) = colony.task("Wait for our own").await;
    colony.park(&own_task, own_fence, WaitKind::PullRequest, Some(&pull_url(7))).await;

    // The forge's database covers the waits, its boards of other accounts do not: ours is gone, the other's may be
    // coming.
    let covered = colony.covered_after(&own_task).await.max(colony.covered_after(&foreign_task).await);
    announce_boards(&js, "s1", covered, hour_ago).await;
    let (outcome, output) = colony.fired(&own_task).await;
    assert_eq!(outcome, WaitOutcome::CannotFire);
    assert!(output.contains("no longer on the forge"), "{output}");
    colony.stays_waiting(&foreign_task).await;

    // Once the boards are covered too, it is gone.
    announce_boards(&js, "s1", covered, covered).await;
    let (outcome, output) = colony.fired(&foreign_task).await;
    assert_eq!(outcome, WaitOutcome::CannotFire);
    assert!(output.contains("no longer on the forge"), "{output}");

    announce_boards(&js, "s1", hour_ago, hour_ago).await;
    colony.judged().await;
    // A forge that says nothing of the boards it covers is believed.
    let (task, fence) = colony.task("Wait for a third account's").await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&format!("{BASE}/third/ants#7"))).await;
    colony.stays_waiting(&task).await;
    announce(&js, "s1", colony.covered_after(&task).await).await;
    assert_eq!(colony.fired(&task).await.0, WaitOutcome::CannotFire);
}

#[tokio::test]
async fn renamed_waits_keep_the_original_urls_and_stop_following_purged_aliases() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = &colony.js;
    announce(js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    put(js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[], json!([]))).await;
    put(js, "run.quang.ants.r1", &run_value("s1", "r1", "failure")).await;
    let pr = format!("{BASE}/old/ants#7");
    let ci = format!("{BASE}/old/ants/runs/r1");
    let (pull, fence) = colony.task("Wait for pull").await;
    colony.park(&pull, fence, WaitKind::PullRequest, Some(&pr)).await;
    let (run, fence) = colony.task("Wait for run").await;
    colony.park(&run, fence, WaitKind::CiRun, Some(&ci)).await;
    let alias = json!({"source":"s1","old":"old","new":"quang"});
    put(js, "rename.old", &alias).await;
    for (task, url) in [(&pull, pr), (&run, ci)] {
        assert_eq!(colony.fired(task).await.0, WaitOutcome::Fired);
        assert_eq!(colony.task_now(task).await.wait.unwrap().on, Some(url));
    }
    js.get_key_value(FORGE_STATE_BUCKET).await.unwrap().purge("rename.old").await.unwrap();
    let (again, fence) = colony.task("Wait after purge").await;
    colony.park(&again, fence, WaitKind::PullRequest, Some(&format!("{BASE}/old/ants#7"))).await;
    colony.stays_waiting(&again).await;
    let kv = crate::records::direct_kv::DirectKv::whole(js, None, FORGE_STATE_BUCKET).await.unwrap();
    kv.put_for("rename.old", serde_json::to_vec(&alias).unwrap(), Duration::from_secs(3)).await.unwrap();
    assert_eq!(colony.fired(&again).await.0, WaitOutcome::Fired);

    // Expiry removes the key without advancing the bucket sequence.
    timeout(Duration::from_secs(10), async {
        while kv.get("rename.old").await.unwrap().is_some() {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let (expired, fence) = colony.task("Wait after expiry").await;
    colony.park(&expired, fence, WaitKind::CiRun, Some(&format!("{BASE}/old/ants/runs/r1"))).await;
    colony.stays_waiting(&expired).await;
    put(js, "rename.old", &alias).await;
    assert_eq!(colony.fired(&expired).await.0, WaitOutcome::Fired);
}

#[tokio::test]
async fn mixed_cycle_refused_at_registration_and_reported_once_on_replay() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    let (a, fa) = colony.task("Produce the draft").await;
    let (b, fb) = colony.task("Build on the draft").await;
    let pr = pull_url(231);
    colony.link(&a, fa, &pr).await;
    colony.link(&b, fb, &pull_url(236)).await;
    colony.park(&a, fa, WaitKind::Task, Some(b.as_str())).await;
    let wait = WaitSpec {
        review_target: None,
        kind: WaitKind::PullRequest,
        on: Some(pr.clone()),
        deadline: Utc::now() + chrono::TimeDelta::hours(1),
    };
    let mut ask = change(&ant("dev-b"), &b, TaskChange::WaitSet { wait: wait.clone() });
    ask.fence = Some(fb);
    let registration = std::time::Instant::now();
    let refused = refusal(Some(colony.keeper.answer(&ask).await.unwrap()));
    eprintln!("closing registration to refusal {:?}", registration.elapsed());
    assert_eq!(refused, TaskRefusal::Cycle { path: vec![b.clone(), a.clone(), b.clone()] });
    assert_eq!(colony.task_now(&b).await.state, TaskState::Active);

    // Seed the log as an earlier keeper could, bypassing request validation.
    let mut view = View::default();
    view.catch_up(&colony.stores.tasks).await.unwrap();
    assert_eq!(
        colony.keeper.sign(&mut view, &b, Some(fb), TaskChange::WaitSet { wait }).await.unwrap(),
        Signed::Stored
    );
    let blocked = std::time::Instant::now();
    assert!(view.set.live_cycle_through(view.set.get(&a).unwrap(), Utc::now()).is_some());
    eprintln!("legacy block to first explicit detection {:?}", blocked.elapsed());
    let root = std::cmp::min(&a, &b);
    let snapshots = [&a, &b].map(|id| StoredTask { task: view.set.get(id).unwrap().clone(), last: view.last(id) });
    let mut sources = Vec::new();
    for snapshot in &snapshots {
        sources.push(colony.stores.cycle_history(snapshot).await.unwrap().unwrap());
    }
    let evidence = view.set.wait_cycle_evidence(Utc::now(), |id| {
        sources.iter().find(|source| &source.task.id == id).map(|source| source.events.as_slice())
    });
    assert_eq!(evidence[0].path, view.set.wait_cycles(Utc::now())[0]);
    assert_eq!(evidence[0].evidence.as_ref().unwrap().edges.len(), 2);

    let alerts = async || {
        colony.stores.task(root).await.unwrap().unwrap().events.iter().filter(|(_,e)|
            matches!(&e.change,TaskChange::Noted{note} if note.contains("Circular wait") && note.contains(a.as_str()) && note.contains(b.as_str()))).count()
    };
    colony.keeper.repair().await.unwrap();
    assert_eq!(alerts().await, 1);
    let old_root = snapshots.iter().find(|snapshot| &snapshot.task.id == root).unwrap();
    assert!(colony.stores.cycle_history(old_root).await.unwrap().is_none());
    eprintln!("legacy block to observed alert {:?}", blocked.elapsed());
    colony.keeper.repair().await.unwrap();
    assert_eq!(alerts().await, 1);
    colony.restart().await;
    colony.keeper.repair().await.unwrap();
    assert_eq!(colony.task_now(&a).await.attempts, 1);
    assert_eq!(colony.task_now(&b).await.attempts, 1);
    colony.park(&a, fa, WaitKind::PullRequest, Some(&pr)).await;
    let cleared = std::time::Instant::now();
    colony.keeper.repair().await.unwrap();
    let history = colony.stores.task(root).await.unwrap().unwrap();
    assert_eq!(history.events.iter().filter(|(_, e)| matches!(&e.change, TaskChange::Noted { .. })).count(), 1);
    for id in [&a, &b] {
        let task = colony.task_now(id).await;
        assert_eq!(task.state, TaskState::Waiting);
        assert_eq!(task.wait.unwrap().on.as_deref(), Some(pr.as_str()));
    }

    announce(&colony.js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    put(&colony.js, "pull.quang.ants.231", &pull_value("s1", 231, "closed", &[], json!([]))).await;
    for id in [&a, &b] {
        assert_eq!(colony.fired(id).await.0, WaitOutcome::Fired);
        assert_eq!(colony.task_now(id).await.attempts, 1);
    }
    eprintln!("both waits fired after block {:?}, after clearance {:?}", blocked.elapsed(), cleared.elapsed());
}

#[tokio::test]
async fn repair_preserves_the_note_on_the_numeric_cycle_root() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let (parent, _) = colony.task("Parent of the circular waits").await;
    let mut children = Vec::new();
    for number in 1..=10 {
        let mut ask = create(&human(), &format!("Child {number}"), |draft| {
            draft.assignee = Some(Assignee::Ant { ant: p("dev-b") });
        });
        let TaskOp::Create { parent: child_parent, .. } = &mut ask.op else { unreachable!() };
        *child_parent = Some(parent.clone());
        children.push(applied(Some(colony.keeper.answer(&ask).await.unwrap())).0);
    }
    let (second, tenth) = (&children[1], &children[9]);
    let (_, second_fence) =
        applied(Some(colony.keeper.answer(&change(&ant("dev-b"), second, started("dev-b"))).await.unwrap()));
    let (_, tenth_fence) =
        applied(Some(colony.keeper.answer(&change(&ant("dev-b"), tenth, started("dev-b"))).await.unwrap()));
    colony.park(second, second_fence, WaitKind::Task, Some(tenth.as_str())).await;

    // Replay a cycle and its note as stored by a keeper that used numeric child order.
    let mut view = View::default();
    view.catch_up(&colony.stores.tasks).await.unwrap();
    let wait = WaitSpec {
        review_target: None,
        kind: WaitKind::Task,
        on: Some(second.to_string()),
        deadline: Utc::now() + chrono::TimeDelta::hours(1),
    };
    assert_eq!(
        colony.keeper.sign(&mut view, tenth, Some(tenth_fence), TaskChange::WaitSet { wait }).await.unwrap(),
        Signed::Stored
    );
    let since = [second, tenth].map(|id| view.set.get(id).unwrap().wait.as_ref().unwrap().set_at);
    let since = since.into_iter().max().unwrap();
    let refusal = TaskRefusal::Cycle { path: vec![second.clone(), tenth.clone(), second.clone()] };
    let note = format!(
        "Circular wait since {since}. Ask the lead to reorder work or replace a circular wait with a timed wait. Keep required reviews. {refusal}"
    );
    assert_eq!(colony.keeper.sign(&mut view, second, None, TaskChange::Noted { note }).await.unwrap(), Signed::Stored);

    colony.keeper.repair().await.unwrap();
    for (id, expected) in [(second, 1), (tenth, 0)] {
        let history = colony.stores.task(id).await.unwrap().unwrap();
        let notes = history.events.iter().filter(|(_, event)| {
            event.by == UserId::keeper()
                && matches!(&event.change, TaskChange::Noted { note } if note.starts_with("Circular wait since "))
        });
        assert_eq!(notes.count(), expected, "circular wait notes on {id}");
    }
}

#[tokio::test]
async fn a_draft_blocker_naming_another_task_is_not_a_wait_edge() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let (a, fa) = colony.task("Draft").await;
    let (b, fb) = colony.task("Build on draft").await;
    colony.link(&a, fa, &pull_url(231)).await;
    colony.link(&b, fb, &pull_url(236)).await;
    announce(&colony.js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let text = format!("draft: waiting for {b} in src/tasks.rs");
    put(&colony.js, "pull.quang.ants.231", &pull_value("s1", 231, "open", &[(&text, false)], json!([]))).await;
    colony.park(&b, fb, WaitKind::PullRequest, Some(&pull_url(231))).await;
    colony.keeper.repair().await.unwrap();
    for id in [&a, &b] {
        let history = colony.stores.task(id).await.unwrap().unwrap();
        assert!(!history.events.iter().any(|(_, e)| matches!(e.change, TaskChange::Noted { .. })));
    }
}

#[tokio::test]
async fn links_to_the_forge_s_pull_requests_made_before_its_announcement_are_stored_as_the_forge_names_them() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    let page = |account: &str, number: u64| format!("{BASE}/{account}/ants/pulls/{number}");
    // Linked while no forge is announced, so stored as named.
    let (landed, fence) = colony.task("Landed, then closed").await;
    colony.link(&landed, fence, &page("quang", 7)).await;
    let mut close = change(&human(), &landed, TaskChange::closed(Resolution::Failed, "given up", None));
    close.fence = None;
    applied(Some(colony.keeper.answer(&close).await.unwrap()));
    let (open, fence) = colony.task("Open").await;
    colony.link(&open, fence, &page("quang", 8)).await;
    let (absent, fence) = colony.task("Pruned").await;
    colony.link(&absent, fence, &page("quang", 9)).await;
    let (both, fence) = colony.task("Both forms").await;
    colony.link(&both, fence, &page("quang", 10)).await;
    colony.link(&both, fence, &pull_url(10)).await;
    let (renamed, fence) = colony.task("Renamed account").await;
    colony.link(&renamed, fence, &page("old", 11)).await;
    let (elsewhere, fence) = colony.task("Elsewhere").await;
    let others = ["https://github.com/quang/ants/pull/7", "https://other.example/quang/ants/pulls/7"];
    for url in others {
        colony.link(&elsewhere, fence, url).await;
    }
    assert_eq!(colony.task_now(&landed).await.state, TaskState::Failed);

    announce(&js, "s1", Utc::now()).await;
    put(&js, "rename.old", &json!({"source":"s1","old":"old","new":"quang"})).await;
    for (number, state) in [(7, "landed"), (8, "open"), (10, "landed"), (11, "landed")] {
        put(&js, &format!("pull.quang.ants.{number}"), &pull_value("s1", number, state, &[], json!([]))).await;
    }
    colony.judged().await;

    let merged = Some(MergedPull { head: Some("abc1234ffff".into()), merge: Some("9a8b7c6d".into()) });
    let links = async |task: &TaskId| colony.task_now(task).await.links;
    let pull = |url: String, number: Option<u64>, merged: Option<MergedPull>| Link::PullRequest { url, number, merged };
    assert_eq!(links(&landed).await, [pull(pull_url(7), None, merged.clone())], "a closed task's too");
    assert_eq!(links(&open).await, [pull(pull_url(8), None, None)]);
    assert_eq!(links(&absent).await, [pull(pull_url(9), None, None)]);
    assert_eq!(links(&both).await, [pull(pull_url(10), None, merged.clone())], "the bus form kept, its merge recorded");
    let old = format!("{BASE}/old/ants#11");
    assert_eq!(links(&renamed).await, [pull(old, None, merged.clone())], "the renamed account's pull request");
    let untouched: Vec<Link> = others.iter().map(|url| pull((*url).to_owned(), None, None)).collect();
    assert_eq!(links(&elsewhere).await, untouched, "another forge's are left as linked");

    // Once so, nothing more is written.
    let events = async || {
        let mut n = 0;
        for task in [&landed, &open, &absent, &both, &renamed, &elsewhere] {
            n += colony.stores.task(task).await.unwrap().unwrap().events.len();
        }
        n
    };
    let before = events().await;
    colony.judged().await;
    assert_eq!(events().await, before);
}

#[tokio::test]
async fn a_page_linked_before_the_announcement_is_stored_at_its_last_link_s_place_so_the_result_stays_the_last() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    // An older pull request linked as a page, then the newer result in the forge's form and another forge's after it.
    let (task, fence) = colony.task("Carried on in a newer pull request").await;
    colony.link(&task, fence, &format!("{BASE}/quang/ants/pulls/5")).await;
    colony.link(&task, fence, &pull_url(6)).await;
    let github = "https://github.com/quang/ants/pull/3";
    colony.link(&task, fence, github).await;
    let (other, fence) = colony.task("Result linked as a page, after an older one").await;
    colony.link(&other, fence, &pull_url(6)).await;
    colony.link(&other, fence, &format!("{BASE}/quang/ants/pulls/7")).await;
    // The result linked as a page first, then again in the forge's form after another.
    let (again, fence) = colony.task("Result linked twice, around another").await;
    colony.link(&again, fence, &format!("{BASE}/quang/ants/pulls/8")).await;
    colony.link(&again, fence, &pull_url(6)).await;
    colony.link(&again, fence, &pull_url(8)).await;

    announce(&js, "s1", Utc::now()).await;
    for (number, state) in [(5, "landed"), (6, "open"), (7, "open"), (8, "open")] {
        put(&js, &format!("pull.quang.ants.{number}"), &pull_value("s1", number, state, &[], json!([]))).await;
    }
    colony.judged().await;

    let merged = Some(MergedPull { head: Some("abc1234ffff".into()), merge: Some("9a8b7c6d".into()) });
    let pull = |url: String, number: Option<u64>, merged: Option<MergedPull>| Link::PullRequest { url, number, merged };
    let now = colony.task_now(&task).await;
    let expected =
        [pull(pull_url(5), None, merged), pull(pull_url(6), None, None), pull(github.to_owned(), None, None)];
    assert_eq!(now.links, expected, "the order of the pull requests is kept");
    assert_eq!(now.unlanded_result(), Some(github), "the result is still the last linked");
    let now = colony.task_now(&other).await;
    assert_eq!(now.links, [pull(pull_url(6), None, None), pull(pull_url(7), None, None)]);
    assert_eq!(now.unlanded_result(), Some(pull_url(7).as_str()), "the page's pull request is still the result");
    let now = colony.task_now(&again).await;
    assert_eq!(now.links, [pull(pull_url(6), None, None), pull(pull_url(8), None, None)], "placed at its last link");
    assert_eq!(now.unlanded_result(), Some(pull_url(8).as_str()));
}

#[tokio::test]
async fn a_refused_repair_of_a_link_stops_only_its_task_and_is_tried_again_at_the_next_pass() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    // A page whose number tells another than its URL: its stored form, of the URL's number, is refused.
    let (odd, fence) = colony.task("Linked with another number").await;
    let link = Link::PullRequest { url: format!("{BASE}/quang/ants/pulls/7"), number: Some(8), merged: None };
    let mut ask = change(&ant("dev-b"), &odd, TaskChange::Linked { link: link.clone() });
    ask.fence = Some(fence);
    applied(Some(colony.keeper.answer(&ask).await.unwrap()));
    assert_eq!(colony.task_now(&odd).await.links, std::slice::from_ref(&link));
    let (waiter, fence) = colony.task("Wait on a blocked pull request").await;

    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    put(&js, "pull.quang.ants.7", &pull_value("s1", 7, "open", &[], json!([]))).await;
    put(&js, "pull.quang.ants.12", &pull_value("s1", 12, "open", &[("CI check test failed", true)], json!([]))).await;
    colony.judged().await;
    colony.park(&waiter, fence, WaitKind::PullRequest, Some(&pull_url(12))).await;
    assert_eq!(colony.fired(&waiter).await.1, "quang/ants#12 is blocked:\n- CI check test failed", "still judged");

    let events = async || colony.stores.task(&odd).await.unwrap().unwrap().events.len();
    let before = events().await;
    colony.judged().await;
    assert_eq!(colony.task_now(&odd).await.links, [link], "tried again and refused again");
    assert_eq!(events().await, before, "with nothing written");
}

const H1: &str = "1111111111111111111111111111111111111111";
const H2: &str = "2222222222222222222222222222222222222222";

async fn probe_pull(colony: &Colony, requests: &[(&str, &str, &str)], state: &str) {
    let reviews =
        requests.iter().map(|(who, v, sha)| json!({"reviewer":who,"verdict":v,"sha":sha})).collect::<Vec<_>>();
    let mut pull = pull_value("s1", 443, state, &[], json!(reviews));
    pull["head"] = json!(H2);
    pull["last_pusher"] = json!("quang/other");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
}

/// The creator of the task, not its worker, has a standing request.
#[tokio::test]
async fn standing_creator_with_a_standing_request_is_asked() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let assigned =
        create(&ant("boss"), "Created by the lead", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
    let (task, _) = applied(Some(colony.keeper.answer(&assigned).await.unwrap()));
    let (_, fence) =
        applied(Some(colony.keeper.answer(&change(&ant("dev-b"), &task, started("dev-b"))).await.unwrap()));
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/boss", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let wait = colony.task_now(&task).await.wait.unwrap();
    assert_eq!(wait.standing.len(), 1, "gaps: {:?}", wait.gaps);
}

/// The policy's reviewer asks for changes while a re-review is still open.
#[tokio::test]
async fn standing_policy_changes_end_the_round_while_a_re_review_is_open() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("First changes verdict fires").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 2);
    let policy = children.iter().find(|r| r.review.as_ref().unwrap().standing.is_none()).unwrap();
    let close = TaskChange::closed(Resolution::Done, "fix the parser", Some(ReviewVerdict::Changes));
    applied(Some(colony.keeper.answer(&change(&ant("dev-a"), &policy.id, close)).await.unwrap()));
    let children = colony.stores.descendants(&task).await.unwrap();
    let board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    let verdict = crate::tasks::reviews::verdict_for(&colony.task_now(&task).await, &children, &board.reviews);
    assert!(verdict.is_some(), "the wait stays armed although the policy review asks for changes");
}

/// An unasked reviewer's request is dismissed while the wait is armed: the report must stay ended.
#[tokio::test]
async fn standing_a_dismissed_unasked_reviewer_is_not_reported_again() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Report ends once").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("foreign/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let episode = colony.first_review(&task).await["unasked"]["episode"].as_str().unwrap().to_owned();
    let claim = TaskRequest::new(
        &Requester::Ant(p("dev-a")),
        TaskOp::ClaimReviewBlockerAlert {
            task: task.clone(),
            episode,
            claim: true,
            escalate_after: None,
            digest: None,
        },
    );
    assert!(matches!(
        colony.keeper.answer(&claim).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, .. }
    ));
    probe_pull(&colony, &[], "open").await;
    colony.judged().await;
    let ended = colony.first_review(&task).await["unasked"].clone();
    assert!(ended.is_null(), "{ended}");
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    colony.keeper.repair().await.unwrap();
    let again = colony.first_review(&task).await["unasked"].clone();
    let mut second = claim.clone();
    second.id = uuid::Uuid::now_v7();
    assert!(matches!(
        colony.keeper.answer(&second).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, .. }
    ));
    assert!(again.is_null(), "reported again, with receipts {}: {again}", again["receipts"]);
}

/// Only a request made at the head itself, and no eligible policy reviewer: refused, and the lead is told.
#[tokio::test]
async fn standing_a_refused_round_with_only_a_request_at_the_head_is_recorded_for_the_lead() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-b")]).await;
    let (task, fence) = colony.task("Nobody to ask").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H2)], "open").await;
    let why = colony.refused_wait(&task, fence, WaitKind::Review, H2).await;
    assert!(why.contains("no distinct eligible reviewer"), "{why}");
    let record = colony
        .stores
        .tasks
        .exact_bucket(ants_proto::FORGE_CURSORS_BUCKET)
        .await
        .unwrap()
        .get(&format!("first_review.{}", task.key()))
        .await
        .unwrap();
    let record = record.map_or_default(|b| String::from_utf8_lossy(&b).into_owned());
    assert!(record.contains("unasked:"), "nothing recorded for the lead: {record}");
}

/// The reviewer answers at the head, and the keeper follows up before its forge pass reads the verdict.
#[tokio::test]
async fn standing_a_verdict_at_the_head_is_not_closed_as_no_longer_needed() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Verdict beats dismissal").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H2)], "open").await;
    colony.keeper.repair().await.unwrap();
    let child = colony
        .stores
        .descendants(&task)
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.review.as_ref().unwrap().standing.is_some())
        .unwrap();
    assert!(child.state != TaskState::Failed, "{:?} {:?}", child.state, child.reason);
}

/// The pull request closes unlanded with a re-review open.
#[tokio::test]
async fn standing_a_closed_pull_request_closes_its_re_review() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Closed pull").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "closed").await;
    colony.keeper.repair().await.unwrap();
    colony.restart().await;
    colony.keeper.repair().await.unwrap();
    let now = colony.task_now(&task).await;
    let child = colony
        .stores
        .descendants(&task)
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.review.as_ref().unwrap().standing.is_some())
        .unwrap();
    assert!(
        child.state.is_closed(),
        "child {:?}; the parent's wait: {:?}",
        child.state,
        now.wait.and_then(|w| w.fired)
    );
}

/// Dispatch goes off after the question was asked at this head; the author waits again at the same head.
#[tokio::test]
async fn standing_an_open_re_review_is_kept_when_dispatch_goes_off() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Kept once asked").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    assert_eq!(colony.task_now(&task).await.wait.unwrap().standing.len(), 1);
    let mut pull = pull_value("s1", 443, "open", &[], json!([{"reviewer":"quang/dev-c","verdict":"changes","sha":H1}]));
    pull["head"] = json!(H2);
    // An excluded member stands in for dispatch off: both go through the same gap check.
    pull["last_pusher"] = json!("quang/dev-c");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let wait = colony.task_now(&task).await.wait.unwrap();
    assert_eq!(wait.standing.len(), 1, "the open re-review left the round: gaps {:?}", wait.gaps);
}

/// An entry that held only aspects for five hours gets its first unasked reviewer: the next lead waits its turn.
#[tokio::test]
async fn standing_a_reviewer_joining_an_old_entry_starts_the_chain_from_then() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Reviewer joins later").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("foreign/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    let kv = colony.stores.tasks.exact_bucket(ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
    let mut record = colony.first_review(&task).await;
    record["unasked"]["since"] = json!(Utc::now() - chrono::TimeDelta::hours(5));
    record["unasked"]["gaps"] = json!([{"aspect":"design","reason":"nobody"}]);
    kv.put(&format!("first_review.{}", task.key()), serde_json::to_vec(&record).unwrap()).await.unwrap();
    colony.keeper.repair().await.unwrap();
    let unasked = colony.first_review(&task).await["unasked"].clone();
    assert!(unasked["gaps"].to_string().contains("foreign/dev-c"), "{unasked}");
    let hour = 3_600_000_000_000;
    let claim = TaskRequest::new(
        &Requester::Ant(p("boss")),
        TaskOp::ClaimReviewBlockerAlert {
            task: task.clone(),
            episode: unasked["episode"].as_str().unwrap().into(),
            claim: true,
            escalate_after: Some(hour),
            digest: None,
        },
    );
    let got = colony.keeper.answer(&claim).await.unwrap();
    assert_eq!(got, TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, digest: None });
}

#[tokio::test]
async fn standing_dispatch_off_retired_and_worker_are_reported_not_pooled() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Unavailable reviewers").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    let entries = bus::ensure_colony(&colony.js, ants_proto::COLONY_TTL).await.unwrap();
    let mut disabled = ants_test_support::colony_entry("dev-c", "m1");
    disabled.dispatch = Some(false);
    entries.put("dev-c", serde_json::to_vec(&disabled).unwrap().into()).await.unwrap();
    probe_pull(
        &colony,
        &[("quang/dev-c", "changes", H1), ("quang/retired", "changes", H1), ("quang/dev-b", "changes", H1)],
        "open",
    )
    .await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let wait = colony.task_now(&task).await.wait.unwrap();
    assert!(wait.standing.is_empty());
    assert!(wait.gaps.iter().any(|g| matches!(g, ants_proto::ReviewGap::Reviewer { reviewer, reason } if reviewer.to_string() == "quang/dev-c" && reason.contains("dispatch off"))));
    assert!(wait.gaps.iter().any(|g| matches!(g, ants_proto::ReviewGap::Reviewer { reviewer, reason } if reviewer.to_string() == "quang/retired" && reason.contains("retired"))));
    assert!(wait.gaps.iter().any(|g| matches!(g, ants_proto::ReviewGap::Reviewer { reviewer, reason } if reviewer.to_string() == "quang/dev-b" && reason.contains("task worker"))));
    assert_eq!(colony.stores.descendants(&task).await.unwrap().len(), 1);
}

#[tokio::test]
async fn standing_two_team_members_and_a_failed_child_stop_the_round() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".into(), by: Assignee::Team { team: p("backend") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let mut directory = forest();
    directory.add(&p("backend"), &p("dev-c")).unwrap();
    directory.add(&p("backend"), &p("dev-d")).unwrap();
    let rev = colony.stores.teams.lookup_last(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().1;
    assert!(crate::teams::write(&colony.stores.teams, &directory, rev).await.unwrap());
    let identity = ants_proto::AntIdentity::new(p("dev-d"), "dev-d-id".to_owned(), Utc::now());
    colony.stores.identities.put("dev-d", serde_json::to_vec(&identity).unwrap()).await.unwrap();
    let (task, fence) = colony.task("Two standing peers").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1), ("quang/dev-d", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.iter().filter(|child| child.review.as_ref().unwrap().standing.is_some()).count(), 1);
    let child = children.iter().find(|child| child.review.as_ref().unwrap().standing.is_some()).unwrap();
    let member = child.review.as_ref().unwrap().standing.as_ref().unwrap().member().clone();
    applied(Some(
        colony
            .keeper
            .answer(&change(
                &Requester::Ant(member.clone()),
                &child.id,
                TaskChange::closed(Resolution::Failed, "cannot review", None),
            ))
            .await
            .unwrap(),
    ));
    let board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    let children = colony.stores.descendants(&task).await.unwrap();
    let verdict = crate::tasks::reviews::verdict_for(&colony.task_now(&task).await, &children, &board.reviews).unwrap();
    assert!(verdict.contains("not made"), "{verdict}");
    assert!(children.iter().any(|child| child.review.as_ref().unwrap().standing.is_none() && !child.state.is_closed()));
}

#[tokio::test]
async fn standing_unavailable_alert_is_claimed_once_over_passes_and_restart() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("One lead alert").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("foreign/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let episode = colony.first_review(&task).await["unasked"]["episode"].as_str().unwrap().to_owned();
    let mut claim = TaskRequest::new(
        &ant("dev-a"),
        TaskOp::ClaimReviewBlockerAlert {
            task: task.clone(),
            episode,
            claim: true,
            escalate_after: None,
            digest: None,
        },
    );
    assert_eq!(
        colony.keeper.answer(&claim).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest: None }
    );
    colony.judged().await;
    colony.restart().await;
    colony.judged().await;
    claim.id = uuid::Uuid::now_v7();
    assert_eq!(
        colony.keeper.answer(&claim).await.unwrap(),
        TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, digest: None }
    );
}

#[tokio::test]
async fn standing_restart_after_one_of_two_children_recreates_only_the_missing_child() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    colony.js.delete_stream(ants_proto::subject::kv_stream(ants_proto::TASKS_BUCKET)).await.unwrap();
    colony
        .js
        .create_stream(jetstream::stream::Config { deny_purge: false, ..crate::hub::tasks_config() })
        .await
        .unwrap();
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Recover the second review").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(children.len(), 2);
    let (first, second) = (&children[0], &children[1]);
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    let stream = colony.js.get_stream(ants_proto::subject::kv_stream(ants_proto::TASKS_BUCKET)).await.unwrap();
    stream.purge().filter(ants_proto::subject::kv(ants_proto::TASKS_BUCKET, second.id.key())).await.unwrap();
    colony.restart().await;
    colony.keeper.repair().await.unwrap();
    let recovered = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(
        recovered.iter().map(|child| child.id.clone()).collect::<Vec<_>>(),
        vec![first.id.clone(), second.id.clone()]
    );
    assert_eq!(recovered[0], *first);
    assert_eq!(recovered[1].review, second.review);
}

async fn dispatch(colony: &Colony, who: &str, on: bool) {
    let entries = bus::ensure_colony(&colony.js, ants_proto::COLONY_TTL).await.unwrap();
    let mut entry = ants_test_support::colony_entry(who, "m1");
    entry.dispatch = Some(on);
    entries.put(who, serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
}

/// A colony whose forge state bucket was never created reviews a pull request of another forge.
#[tokio::test]
async fn standing_a_colony_without_forge_state_still_opens_its_reviews() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    colony.js.delete_stream(ants_proto::subject::kv_stream(FORGE_STATE_BUCKET)).await.unwrap();
    let (task, fence) = colony.task("On GitHub").await;
    colony.link(&task, fence, "https://github.com/quang/ants/pull/7").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let repaired = colony.keeper.repair().await;
    let children = colony.stores.descendants(&task).await.unwrap();
    assert!(repaired.is_ok() && children.len() == 1, "children {}, repair {repaired:?}", children.len());
}

/// As the kept re-review, but the author's second wait names no head.
#[tokio::test]
async fn standing_an_open_re_review_is_kept_when_the_wait_names_no_head() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Kept without a head").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, None).await;
    assert_eq!(colony.task_now(&task).await.wait.unwrap().standing.len(), 1);
    dispatch(&colony, "dev-c", false).await;
    colony.park(&task, fence, WaitKind::Review, None).await;
    let wait = colony.task_now(&task).await.wait.unwrap();
    assert_eq!(wait.standing.len(), 1, "on {:?}, gaps {:?}", wait.on, wait.gaps);
}

/// An aspect that gained a reviewer leaves the report and stays out of it.
#[tokio::test]
async fn standing_an_aspect_with_a_reviewer_is_not_reported_again() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-b")]).await;
    let (task, fence) = colony.task("Aspect gains a reviewer").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    assert!(colony.first_review(&task).await["unasked"]["gaps"].to_string().contains("code"));
    policy(&colony.stores, &[("code", "dev-a")]).await;
    colony.judged().await;
    let ended = colony.first_review(&task).await["unasked"].clone();
    assert!(ended.is_null(), "the forge pass did not end it: {ended}");
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    colony.keeper.repair().await.unwrap();
    let again = colony.first_review(&task).await["unasked"].clone();
    assert!(again.is_null(), "reported again: {again}");
}

async fn standing_aspect_reaches_the_lead(reviewer: &str, last_pusher: &str, author: &str) {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a"), ("design", reviewer)]).await;
    let (task, fence) = colony.task("An aspect nobody can review").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    let mut pull = standing_pull(443, H2, &[("quang/dev-c", H1)]);
    pull["last_pusher"] = json!(last_pusher);
    pull["author_member"] = json!(author);
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;

    let aspect = |wait: &ants_proto::Wait| {
        wait.gaps
            .iter()
            .find(|gap| matches!(gap, ants_proto::ReviewGap::Aspect { aspect, .. } if aspect == "design"))
            .cloned()
    };
    let wait = colony.task_now(&task).await.wait.unwrap();
    assert!(wait.is_armed());
    assert_eq!(wait.standing.len(), 1);
    let gap = aspect(&wait).expect("the author hears of the aspect");
    assert!(
        colony
            .stores
            .descendants(&task)
            .await
            .unwrap()
            .iter()
            .any(|c| c.review.as_ref().is_some_and(|r| r.aspect == "code"))
    );

    for _ in 0..2 {
        colony.judged().await;
        let record = colony.first_review(&task).await;
        let stored = &record["unasked"];
        assert_eq!(stored["gaps"], json!([gap]), "the lead must hear of the aspect: {record}");
        assert_eq!(stored["head"], H2);
        assert_eq!(stored["url"], pull_url(443));
        colony.keeper.repair().await.unwrap();
    }
    colony.restart().await;
    colony.judged().await;
    let record = colony.first_review(&task).await;
    assert_eq!(record["unasked"]["gaps"], json!([gap]), "lost across restart: {record}");

    policy(&colony.stores, &[("code", "dev-a"), ("design", if reviewer == "dev-d" { "dev-c" } else { "dev-d" })]).await;
    colony.judged().await;
    colony.keeper.repair().await.unwrap();
    let record = colony.first_review(&task).await;
    assert!(record["unasked"].is_null(), "eligible reviewer still reported: {record}");
}

#[tokio::test]
async fn standing_author_aspect_reaches_the_lead() {
    standing_aspect_reaches_the_lead("dev-d", "quang/other", "quang/dev-d").await;
}

#[tokio::test]
async fn standing_last_pusher_aspect_reaches_the_lead() {
    standing_aspect_reaches_the_lead("dev-d", "quang/dev-d", "quang/dev-b").await;
}

#[tokio::test]
async fn standing_worker_aspect_reaches_the_lead() {
    standing_aspect_reaches_the_lead("dev-b", "quang/other", "quang/dev-b").await;
}

#[tokio::test]
async fn standing_aspect_keeps_its_report_when_forge_evidence_is_missing_or_stale() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a"), ("design", "dev-d")]).await;
    let (task, fence) = colony.task("An aspect with missing provenance").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    let mut pull = standing_pull(443, H2, &[("quang/dev-c", H1)]);
    pull["last_pusher"] = json!("quang/dev-d");
    put(&colony.js, "pull.quang.ants.443", &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    colony.judged().await;
    let report = colony.first_review(&task).await["unasked"].clone();
    assert!(report["gaps"].to_string().contains("design"), "{report}");
    colony.judging.abort();
    let _ = (&mut colony.judging).await;

    for missing in ["author", "pusher"] {
        let mut incomplete = pull.clone();
        if missing == "author" {
            incomplete.as_object_mut().unwrap().remove("author_member");
        } else {
            incomplete.as_object_mut().unwrap().remove("last_pusher");
        }
        put(&colony.js, "pull.quang.ants.443", &incomplete).await;
        colony.restart().await;
        colony.judged().await;
        let record = colony.first_review(&task).await["unasked"].clone();
        assert_eq!(record["gaps"], report["gaps"], "{missing}: {record}");
        colony.judging.abort();
        let _ = (&mut colony.judging).await;
        put(&colony.js, "pull.quang.ants.443", &pull).await;
    }

    let mut stale = pull.clone();
    stale["source"] = json!("s2");
    put(&colony.js, "pull.quang.ants.443", &stale).await;
    colony.restart().await;
    colony.judged().await;
    let record = colony.first_review(&task).await["unasked"].clone();
    assert_eq!(record["gaps"], report["gaps"], "stale source: {record}");
    colony.judging.abort();
    let _ = (&mut colony.judging).await;

    put(&colony.js, "pull.quang.ants.443", &pull).await;
    announce(&colony.js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    colony.restart().await;
    colony.judged().await;
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    let record = colony.first_review(&task).await["unasked"].clone();
    assert_eq!(record["gaps"], report["gaps"], "stale coverage: {record}");

    announce(&colony.js, "s1", Utc::now()).await;
    let kv = colony.js.get_key_value(FORGE_STATE_BUCKET).await.unwrap();
    kv.purge("pull.quang.ants.443").await.unwrap();
    colony.restart().await;
    colony.judged().await;
    let record = colony.first_review(&task).await["unasked"].clone();
    assert_eq!(record["gaps"], report["gaps"], "missing pull: {record}");
}

/// Dispatch comes on during the wait and the reviewer is asked; another one stays unasked.
#[tokio::test]
async fn standing_a_reviewer_asked_during_the_wait_leaves_the_report() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Asked during the wait").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    dispatch(&colony, "dev-c", false).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1), ("foreign/dev-x", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    assert_eq!(colony.task_now(&task).await.wait.unwrap().gaps.len(), 2);
    dispatch(&colony, "dev-c", true).await;
    colony.keeper.repair().await.unwrap();
    let asked = colony.stores.descendants(&task).await.unwrap();
    assert!(asked.iter().any(|c| c.review.as_ref().unwrap().standing.is_some()), "not asked");
    colony.judged().await;
    let unasked = colony.first_review(&task).await["unasked"].clone();
    assert!(!unasked["gaps"].to_string().contains("quang/dev-c"), "asked, yet still reported: {}", unasked["gaps"]);
}

/// The pull request closes unlanded: the report about it ends.
#[tokio::test]
async fn standing_the_report_ends_when_the_pull_request_closes() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Closed with a report").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("foreign/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    assert!(!colony.first_review(&task).await["unasked"].is_null());
    probe_pull(&colony, &[("foreign/dev-c", "changes", H1)], "closed").await;
    colony.judged().await;
    colony.keeper.repair().await.unwrap();
    colony.judged().await;
    let unasked = colony.first_review(&task).await["unasked"].clone();
    assert!(unasked.is_null(), "still reported: {unasked}");
}

async fn landed_entry(reviews_after: &[(&str, &str, &str)]) -> Option<(serde_json::Value, TaskState, usize)> {
    let server = NatsServer::start()?;
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Landed with a report").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("foreign/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    assert!(!colony.first_review(&task).await["unasked"].is_null());
    probe_pull(&colony, reviews_after, "landed").await;
    for _ in 0..3 {
        colony.judged().await;
        colony.keeper.repair().await.unwrap();
    }
    colony.judged().await;
    let shown = crate::tasks::keeper::forge::first_review::store::projections(&colony.stores, None, Some(&task))
        .await
        .unwrap()
        .len();
    Some((colony.first_review(&task).await["unasked"].clone(), colony.task_now(&task).await.state, shown))
}

/// The pull request lands over a standing request: the report about it ends.
#[tokio::test]
async fn standing_the_report_ends_when_the_pull_request_lands() {
    let Some((unasked, state, shown)) = landed_entry(&[("foreign/dev-c", "changes", H1)]).await else { return };
    assert!(unasked.is_null(), "state {state:?}, shown {shown}, still reported: {unasked}");
}

/// The request is answered and the pull request lands before the next pass.
#[tokio::test]
async fn standing_the_report_ends_when_the_request_is_answered_and_the_pull_request_lands() {
    let Some((unasked, state, shown)) = landed_entry(&[("foreign/dev-c", "approve", H2)]).await else { return };
    assert!(unasked.is_null(), "state {state:?}, shown {shown}, still reported: {unasked}");
}

/// The request is dismissed and the pull request lands before the next pass, with a re-review open.
#[tokio::test]
async fn standing_a_landed_pull_request_closes_its_re_review() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Landed with a re-review").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let open = async |colony: &Colony| {
        colony
            .stores
            .descendants(&task)
            .await
            .unwrap()
            .into_iter()
            .filter(|c| c.review.as_ref().is_some_and(|r| r.standing.is_some()) && !c.state.is_closed())
            .count()
    };
    assert_eq!(open(&colony).await, 1);
    probe_pull(&colony, &[], "landed").await;
    for _ in 0..3 {
        colony.judged().await;
        colony.keeper.repair().await.unwrap();
    }
    colony.judged().await;
    let state = colony.task_now(&task).await.state;
    colony.judging.abort();
    let _ = (&mut colony.judging).await;
    assert_eq!(open(&colony).await, 0, "the re-review stays open; task {state:?}");
}

/// The re-review's reviewer answers at the head and the pull request lands; `forge_first` says which path sees it first.
async fn landed_answer(verdict: &str, forge_first: bool) -> Option<(TaskState, Option<ReviewVerdict>, String, String)> {
    let server = NatsServer::start()?;
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Answered, then landed").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    if !forge_first {
        colony.judging.abort();
        let _ = (&mut colony.judging).await;
    }
    probe_pull(&colony, &[("quang/dev-c", verdict, H2)], "landed").await;
    if forge_first {
        colony.judged().await;
    }
    colony.keeper.repair().await.unwrap();
    if !forge_first {
        colony.restart().await;
        colony.judged().await;
    }
    let child = colony
        .stores
        .descendants(&task)
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.review.as_ref().unwrap().standing.is_some())
        .unwrap();
    let wait = format!("{:?}", colony.task_now(&task).await.wait.and_then(|w| w.fired));
    Some((child.state, child.verdict, format!("{:?}", child.reason), wait))
}

#[tokio::test]
async fn standing_an_approval_at_the_head_beats_landing_when_the_follow_up_is_first() {
    let Some(got) = landed_answer("approve", false).await else { return };
    assert!(got.0 == TaskState::Done && got.1 == Some(ReviewVerdict::Approve), "{got:?}");
}

#[tokio::test]
async fn standing_an_approval_at_the_head_beats_landing_when_the_forge_pass_is_first() {
    let Some(got) = landed_answer("approve", true).await else { return };
    assert!(got.0 == TaskState::Done && got.1 == Some(ReviewVerdict::Approve), "{got:?}");
}

#[tokio::test]
async fn standing_changes_at_the_head_beat_landing_when_the_follow_up_is_first() {
    let Some(got) = landed_answer("changes", false).await else { return };
    assert!(got.0 == TaskState::Done && got.1 == Some(ReviewVerdict::Changes), "{got:?}");
}

async fn reassigned_standing_verdict(state: &str, verdict: &str) -> Option<(Task, Task)> {
    let server = NatsServer::start()?;
    let colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a")]).await;
    let (task, fence) = colony.task("Reassigned re-review").await;
    colony.link(&task, fence, &pull_url(443)).await;
    announce(&colony.js, "s1", Utc::now()).await;
    probe_pull(&colony, &[("quang/dev-c", "changes", H1)], "open").await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    let child = colony
        .stores
        .descendants(&task)
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.review.as_ref().unwrap().standing.is_some())
        .unwrap();
    assert_eq!(child.assignee, Some(Assignee::Ant { ant: p("dev-c") }));
    let assign = TaskChange::Assigned { to: Some(Assignee::Ant { ant: p("dev-a") }), recoverable: false };
    applied(Some(colony.keeper.answer(&change(&human(), &child.id, assign)).await.unwrap()));
    assert_eq!(colony.task_now(&child.id).await.assignee, Some(Assignee::Ant { ant: p("dev-a") }));

    probe_pull(&colony, &[("quang/dev-a", "approve", H2), ("quang/dev-c", "changes", H1)], "open").await;
    colony.judged().await;
    colony.keeper.repair().await.unwrap();
    colony.judged().await;
    assert_eq!(colony.task_now(&child.id).await.state, TaskState::Open);

    probe_pull(&colony, &[("quang/dev-a", "approve", H2), ("quang/dev-c", verdict, H2)], state).await;
    colony.judged().await;
    colony.keeper.repair().await.unwrap();
    colony.judged().await;
    let policy = colony
        .stores
        .descendants(&task)
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.review.as_ref().unwrap().standing.is_none())
        .unwrap();
    Some((colony.task_now(&child.id).await, policy))
}

#[tokio::test]
async fn standing_reassigned_re_review_closes_with_its_members_verdict_on_an_open_pull() {
    let Some((child, policy)) = Box::pin(reassigned_standing_verdict("open", "approve")).await else { return };
    assert_eq!((child.state, child.verdict), (TaskState::Done, Some(ReviewVerdict::Approve)), "{child:?}");
    assert_eq!(child.assignee, Some(Assignee::Ant { ant: p("dev-a") }));
    assert!(child.reason.unwrap().contains(&format!("approved on {} at {H2}", pull_url(443))));
    assert_eq!((policy.state, policy.verdict), (TaskState::Done, Some(ReviewVerdict::Approve)));
}

#[tokio::test]
async fn standing_reassigned_re_review_closes_with_its_members_verdict_on_a_landed_pull() {
    let Some((child, policy)) = Box::pin(reassigned_standing_verdict("landed", "changes")).await else { return };
    assert_eq!((child.state, child.verdict), (TaskState::Done, Some(ReviewVerdict::Changes)), "{child:?}");
    assert_eq!(child.assignee, Some(Assignee::Ant { ant: p("dev-a") }));
    assert!(child.reason.unwrap().contains(&format!("changes requested on {} at {H2}", pull_url(443))));
    assert_eq!((policy.state, policy.verdict), (TaskState::Done, Some(ReviewVerdict::Approve)));
}

async fn standing_stale_coverage_with_an_eligible_reviewer(foreign: bool, boards_covered: bool) {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a"), ("design", "dev-d")]).await;
    let (task, fence) = colony.task("Stale evidence and an eligible reviewer").await;
    let url = if foreign { format!("{BASE}/other/ants#443") } else { pull_url(443) };
    colony.link(&task, fence, &url).await;
    let covered = Utc::now();
    let boards = covered - chrono::TimeDelta::seconds(1);
    announce_boards(&colony.js, "s1", covered, boards).await;
    let mut pull = standing_pull(443, H2, &[("quang/dev-c", H1)]);
    pull["last_pusher"] = json!("quang/dev-d");
    let key = if foreign { "pull.other.ants.443" } else { "pull.quang.ants.443" };
    let pull = if foreign { of_account(pull, "other") } else { pull };
    put(&colony.js, key, &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    colony.judged().await;
    let report = colony.first_review(&task).await["unasked"].clone();
    assert!(report["gaps"].to_string().contains("design"), "no report: {report}");
    let sample = serde_json::from_value::<chrono::DateTime<Utc>>(report["last_sample"].clone()).unwrap();
    assert_eq!(sample, if foreign { boards } else { covered }, "{report}");
    colony.judging.abort();
    let _ = (&mut colony.judging).await;

    let old = Utc::now() - chrono::TimeDelta::hours(1);
    if boards_covered {
        announce_boards(&colony.js, "s1", if foreign { Utc::now() } else { old }, old).await;
    } else {
        announce(&colony.js, "s1", Utc::now()).await;
    }
    policy(&colony.stores, &[("code", "dev-a"), ("design", "dev-c")]).await;
    colony.restart().await;
    colony.judged().await;
    let record = colony.first_review(&task).await["unasked"].clone();
    assert_eq!(record["gaps"], report["gaps"], "stale coverage cleared it: {record}");
    assert!(record["last_sample"].is_null(), "stale coverage sampled: {record}");

    announce_boards(&colony.js, "s1", Utc::now(), Utc::now()).await;
    colony.judged().await;
    let record = colony.first_review(&task).await["unasked"].clone();
    assert!(record.is_null(), "fresh coverage did not clear it: {record}");
}

#[tokio::test]
async fn standing_stale_own_coverage_with_an_eligible_reviewer() {
    standing_stale_coverage_with_an_eligible_reviewer(false, true).await;
}

#[tokio::test]
async fn standing_stale_foreign_board_coverage_with_an_eligible_reviewer() {
    standing_stale_coverage_with_an_eligible_reviewer(true, true).await;
}

#[tokio::test]
async fn standing_missing_foreign_board_coverage_with_an_eligible_reviewer() {
    standing_stale_coverage_with_an_eligible_reviewer(true, false).await;
}

async fn standing_stale_coverage_after_pull_change(foreign: bool, closed: bool) {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    policy(&colony.stores, &[("code", "dev-a"), ("design", "dev-d")]).await;
    let (task, fence) = colony.task("Stale evidence and a moved pull").await;
    let url = if foreign { format!("{BASE}/other/ants#443") } else { pull_url(443) };
    colony.link(&task, fence, &url).await;
    announce_boards(&colony.js, "s1", Utc::now(), Utc::now()).await;
    let mut pull = standing_pull(443, H2, &[("quang/dev-c", H1)]);
    pull["last_pusher"] = json!("quang/dev-d");
    let key = if foreign { "pull.other.ants.443" } else { "pull.quang.ants.443" };
    if foreign {
        pull = of_account(pull, "other");
    }
    put(&colony.js, key, &pull).await;
    colony.park(&task, fence, WaitKind::Review, Some(H2)).await;
    colony.judged().await;
    let report = colony.first_review(&task).await["unasked"].clone();
    assert!(report["gaps"].to_string().contains("design"), "no report: {report}");
    colony.judging.abort();
    let _ = (&mut colony.judging).await;

    let old = Utc::now() - chrono::TimeDelta::hours(1);
    announce_boards(&colony.js, "s1", if foreign { Utc::now() } else { old }, old).await;
    if closed {
        pull["state"] = json!("closed");
    } else {
        pull["head"] = json!(H1);
    }
    put(&colony.js, key, &pull).await;
    colony.restart().await;
    colony.judged().await;
    let record = colony.first_review(&task).await["unasked"].clone();
    assert_eq!(record["gaps"], report["gaps"], "stale coverage cleared it: {record}");

    announce_boards(&colony.js, "s1", Utc::now(), Utc::now()).await;
    colony.judged().await;
    let record = colony.first_review(&task).await["unasked"].clone();
    assert!(record.is_null(), "fresh coverage did not clear it: {record}");
}

#[tokio::test]
async fn standing_stale_own_coverage_keeps_a_moved_head_report() {
    standing_stale_coverage_after_pull_change(false, false).await;
}

#[tokio::test]
async fn standing_stale_foreign_board_coverage_keeps_a_moved_head_report() {
    standing_stale_coverage_after_pull_change(true, false).await;
}

#[tokio::test]
async fn standing_stale_own_coverage_keeps_a_closed_report() {
    standing_stale_coverage_after_pull_change(false, true).await;
}

#[tokio::test]
async fn standing_stale_foreign_board_coverage_keeps_a_closed_report() {
    standing_stale_coverage_after_pull_change(true, true).await;
}

#[tokio::test]
async fn a_told_act_blocker_refuses_the_wait_under_a_renamed_account_too() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    put(&js, "rename.old", &json!({"source":"s1","old":"old","new":"quang"})).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (asking, fence) = colony.task("Ask first").await;
    colony.link(&asking, fence, &pull_url(8)).await;
    let checking = [("mergeability", false, "checking mergeability")];
    let stale = json!([approval("quang/boss", "abc1234")]);
    put(&js, "pull.quang.ants.8", &pull_at(8, "89abcde", &checking, stale.clone())).await;
    colony.park(&asking, fence, WaitKind::Review, Some("89abcde")).await;
    assert_eq!(colony.stores.descendants(&asking).await.unwrap().len(), 1, "a review of the head is open");
    let short = [("review", true, "needs 1 approval")];
    put(&js, "pull.quang.ants.8", &pull_at(8, "89abcde", &short, stale)).await;
    for url in [pull_url(8), format!("{BASE}/old/ants#8")] {
        let (task, fence) = colony.task("Wait for it").await;
        colony.park(&task, fence, WaitKind::PullRequest, Some(&url)).await;
        let output = colony.fired(&task).await.1;
        assert!(!output.contains("Approvals fell short"), "a review is asked: {output}");
        let why = colony.refused_wait(&task, fence, WaitKind::PullRequest, &url).await;
        assert!(why.contains("- needs 1 approval"), "{why}");
    }
}

#[tokio::test]
async fn a_wait_set_again_while_the_forge_settles_is_marked_until_the_told_blocker_clears() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    // Set again during a state the forge passes through, which refuses nothing, the wait parks marked.
    let (task, fence) = colony.task("Fix the checks").await;
    put(&js, "pull.quang.ants.9", &pull_at(9, "89abcde", &[("check", true, "CI check test failed")], json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(9))).await;
    colony.fired(&task).await;
    let checking = [("mergeability", false, "checking mergeability")];
    put(&js, "pull.quang.ants.9", &pull_at(9, "89abcde", &checking, json!([]))).await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(9))).await;
    assert_eq!(colony.task_now(&task).await.wait.unwrap().told_blockers, ["CI check test failed"]);
    put(&js, "pull.quang.ants.9", &pull_at(9, "89abcde", &[("check", true, "CI check test failed")], json!([]))).await;
    colony.stays_waiting(&task).await;
    assert_eq!(colony.task_now(&task).await.wait.unwrap().told_blockers, ["CI check test failed"]);
    put(&js, "pull.quang.ants.9", &pull_at(9, "89abcde", &[("review", false, "waiting for review")], json!([]))).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#9 is blocked:\n- waiting for review");
    assert!(colony.task_now(&task).await.wait.unwrap().told_blockers.is_empty());
}
