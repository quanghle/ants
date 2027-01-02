//! A task answer remains available while a keeper's forge pass is at a store boundary.

use std::sync::Arc;
use std::time::Duration;

use ants_proto::{Requester, TaskChange, TaskOp, TaskOutcome, TaskRequest};
use ants_test_support::{NatsServer, human};

use super::overload::{engine, fixture};
use super::*;

#[tokio::test]
async fn keeper_answers_while_the_forge_pass_is_at_a_store_boundary() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = crate::bus::connect(&server.url, None, None, &human(), "test").await.unwrap();
    fixture(&js, 100).await;
    let keeper = Arc::new(Keeper::open(&js, None).await.unwrap());
    let mut engine = engine(&js).await;
    keeper.first_review_race.store(true, std::sync::atomic::Ordering::SeqCst);
    let before = keeper.first_review_before_commit.notified();
    let k = keeper.clone();
    let j = js.clone();
    let pass = tokio::spawn(async move { engine.pass(&k, &j).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(5), before).await.expect("the pass to reach its store boundary");
    let request = TaskRequest::new(
        &Requester::Human(human()),
        TaskOp::Change {
            task: "sq-0004".parse().unwrap(),
            change: TaskChange::Noted { note: "answer while judging".into() },
        },
    );
    let answer = tokio::time::timeout(Duration::from_secs(2), keeper.answer(&request)).await;
    keeper.first_review_continue.notify_one();
    pass.await.unwrap();
    assert!(matches!(answer, Ok(Ok(TaskOutcome::Applied { .. }))), "answer waited for the forge pass: {answer:?}");
    let task = keeper.stores().task(request.task().unwrap()).await.unwrap().unwrap();
    assert!(task.events.iter().any(|(_, event)| event.request == Some(request.id)));
}

#[tokio::test]
async fn keeper_first_review_skips_unchanged_tasks_and_unrelated_changes() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = crate::bus::connect(&server.url, None, None, &human(), "test").await.unwrap();
    fixture(&js, 100).await;
    let keeper = Arc::new(Keeper::open(&js, None).await.unwrap());
    let mut engine = engine(&js).await;
    assert!(!engine.pass(&keeper, &js).await.unwrap());
    let kv = keeper.stores().tasks.exact_bucket(ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
    let mut revisions = BTreeMap::new();
    for i in 0..73 {
        let prefix = ["sq", "hub", "web", "ants"][i % 4];
        let id: ants_proto::TaskId = format!("{prefix}-{i:04}").parse().unwrap();
        let (value, revision) = kv.lookup_last(format!("first_review.{}", id.key())).await.unwrap();
        assert!(matches!(value, crate::records::direct_kv::Lookup::Value(_)));
        revisions.insert(id, revision);
    }

    assert!(!engine.pass(&keeper, &js).await.unwrap());
    let request = TaskRequest::new(
        &Requester::Human(human()),
        TaskOp::Change { task: "sq-0096".parse().unwrap(), change: TaskChange::Noted { note: "unrelated".into() } },
    );
    assert!(matches!(keeper.answer(&request).await.unwrap(), TaskOutcome::Applied { .. }));
    let forge = keeper.stores().tasks.exact_bucket(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
    let unrelated = serde_json::json!({
        "source":"s1", "at":Utc::now(), "base_url":"https://hub.example", "repo":"quang/ants", "pull":9999,
        "url":"https://hub.example/quang/ants#9999", "head":"abc", "state":"open", "blockers":[], "reviews":[]
    });
    forge.put("pull.quang.ants.9999", serde_json::to_vec(&unrelated).unwrap()).await.unwrap();
    assert!(!engine.pass(&keeper, &js).await.unwrap());
    for (id, revision) in revisions {
        assert_eq!(kv.lookup_last(format!("first_review.{}", id.key())).await.unwrap().1, revision, "{id}");
    }
}

#[tokio::test]
async fn keeper_unasked_reports_are_fenced_from_a_lagging_view() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = crate::bus::connect(&server.url, None, None, &human(), "test").await.unwrap();
    fixture(&js, 100).await;
    let keeper = Keeper::open(&js, None).await.unwrap();
    let mut view = crate::tasks::view::View::default();
    view.catch_up(&keeper.stores().tasks).await.unwrap();
    let id: ants_proto::TaskId = "sq-0096".parse().unwrap();
    let old = "https://hub.example/quang/ants#900";
    let newer = "https://hub.example/quang/ants#901";
    let gap = || vec![ants_proto::ReviewGap::Aspect { aspect: "code".into(), reason: "missing".into() }];
    let store = crate::tasks::keeper::forge::first_review::store::note_unasked;
    store(keeper.stores(), &id, old, "old-head", gap()).await.unwrap();
    let request = TaskRequest::new(
        &Requester::Human(human()),
        TaskOp::Change {
            task: id.clone(),
            change: TaskChange::Linked {
                link: ants_proto::Link::PullRequest { url: newer.into(), number: None, merged: None },
            },
        },
    );
    assert!(matches!(keeper.answer(&request).await.unwrap(), TaskOutcome::Applied { .. }));
    store(keeper.stores(), &id, newer, "new-head", gap()).await.unwrap();
    let kv = keeper.stores().tasks.exact_bucket(ants_proto::FORGE_CURSORS_BUCKET).await.unwrap();
    let key = format!("first_review.{}", id.key());
    let before = kv.get(&key).await.unwrap().unwrap();
    assert!(
        crate::tasks::keeper::forge::first_review::store::unasked_pass(&keeper, &view, &State::default())
            .await
            .unwrap()
    );
    assert_eq!(kv.get(&key).await.unwrap().unwrap(), before);
    crate::tasks::keeper::forge::first_review::store::note_unasked_from(
        keeper.stores(),
        &id,
        old,
        "old-head",
        gap(),
        Some(view.upto),
    )
    .await
    .unwrap();
    assert_eq!(kv.get(&key).await.unwrap().unwrap(), before);
}
