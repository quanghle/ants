//! Tests of the keeper's review tasks (requirement ants-r0ilb.16): a task waiting on review gets, as its wait is
//! stored, the review tasks its board's policy names, assigned and due to their reviewers; a later wait on a new head
//! asks the closed ones again; a wait on review is refused on a board without a policy; and a repair makes what a
//! stopped keeper left undone.

use ants_proto::{ReviewRule, TaskKind, TaskState, WaitKind, WaitSpec};

use super::*;

/// Set board `sq`'s review policy to `reviews`, as `ants board set --review` does.
async fn set_reviews(stores: &Stores, reviews: Vec<ReviewRule>) {
    let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews = reviews;
    stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
}

async fn dispatch(js: &jetstream::Context, ant: &str, on: bool) {
    let colony = bus::ensure_colony(js, ants_proto::COLONY_TTL).await.unwrap();
    let mut entry = ants_test_support::colony_entry(ant, "m1");
    entry.dispatch = Some(on);
    colony.put(ant, serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
}

fn on_review(task: &TaskId, fence: u64, head: &str) -> TaskRequest {
    let wait = WaitSpec {
        review_target: None,
        kind: WaitKind::Review,
        on: Some(head.to_owned()),
        deadline: Utc::now() + chrono::TimeDelta::hours(1),
    };
    let mut parked = change(&ant("dev-b"), task, TaskChange::WaitSet { wait });
    parked.fence = Some(fence);
    parked
}

#[tokio::test]
async fn a_task_waiting_on_review_gets_the_reviews_its_board_names() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (task, fence) = started_on(&asker, &stores, "Port the tabs").await;

    let TaskRefusal::Invalid { why } = refusal(asker.ask(&on_review(&task, fence, "aaa1111")).await.unwrap()) else {
        panic!("not refused as invalid")
    };
    assert!(why.contains("no review policy"), "{why}");

    set_reviews(
        &stores,
        vec![
            ReviewRule { aspect: "architecture".to_owned(), by: Assignee::Ant { ant: p("boss") }, alternate: None },
            ReviewRule { aspect: "code".to_owned(), by: Assignee::Team { team: p("backend") }, alternate: None },
        ],
    )
    .await;
    applied(asker.ask(&on_review(&task, fence, "aaa1111")).await.unwrap());
    let reviews = stores.descendants(&task).await.unwrap();
    assert_eq!(reviews.len(), 2, "{reviews:?}");
    let assignees: Vec<_> = reviews.iter().map(|r| (r.kind, r.priority, r.assignee.clone())).collect();
    assert_eq!(
        assignees,
        [
            (TaskKind::Review, 2, Some(Assignee::Ant { ant: p("boss") })),
            (TaskKind::Review, 2, Some(Assignee::Ant { ant: p("dev-a") })),
        ]
    );
    assert_eq!(due_of(&stores, "boss", &reviews[0].id).await, Some(DueReason::Ready));
    let code = entry_of(&stores, "dev-a", &reviews[1].id).await.unwrap();
    assert!(code.is_review(), "the queue tells a review");
    assert_eq!(due_of(&stores, "dev-b", &task).await, Some(DueReason::Parked));

    // dev-a asks for changes; dev-b, woken, waits again on a new head: the review opens again, none is added.
    let no_verdict = TaskChange::closed(Resolution::Done, "rename it", None);
    let refused = asker.ask(&change(&ant("dev-a"), &reviews[1].id, no_verdict)).await.unwrap();
    assert!(matches!(refused, Some(TaskOutcome::Refused { refusal: TaskRefusal::Invalid { .. } })), "{refused:?}");
    let verdict = Some(ants_proto::ReviewVerdict::Changes);
    let close = TaskChange::closed(Resolution::Done, "rename it", verdict);
    applied(asker.ask(&change(&ant("dev-a"), &reviews[1].id, close)).await.unwrap());
    let mut fired = change(
        &ant("dev-b"),
        &task,
        TaskChange::WaitFired { outcome: ants_proto::WaitOutcome::Fired, output: None, answered_by: None },
    );
    fired.fence = Some(fence);
    applied(asker.ask(&fired).await.unwrap());
    applied(asker.ask(&on_review(&task, fence, "bbb2222")).await.unwrap());
    let again = stores.descendants(&task).await.unwrap();
    assert_eq!(again.len(), 2);
    assert_eq!(again[1].state, TaskState::Open);
    assert_eq!(again[1].review.as_ref().unwrap().head.as_deref(), Some("bbb2222"));
}

#[tokio::test]
async fn a_repair_makes_the_reviews_a_stopped_keeper_left_undone() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (task, fence) = started_on(&asker, &stores, "Port the tabs").await;
    set_reviews(
        &stores,
        vec![ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }],
    )
    .await;
    applied(asker.ask(&on_review(&task, fence, "aaa1111")).await.unwrap());
    // A keeper that stopped before its follow-ups: the review is not there yet for a fresh one, which a policy
    // added later still reaches by repairing.
    set_reviews(
        &stores,
        vec![
            ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None },
            ReviewRule { aspect: "docs".to_owned(), by: Assignee::Ant { ant: p("boss") }, alternate: None },
        ],
    )
    .await;
    assert_eq!(stores.descendants(&task).await.unwrap().len(), 1);
    let keeper = Keeper::new(Stores::open(&js, None).await.unwrap());
    keeper.repair().await.unwrap();
    let reviews = stores.descendants(&task).await.unwrap();
    assert_eq!(reviews.len(), 2);
    assert_eq!(due_of(&stores, "boss", &reviews[1].id).await, Some(DueReason::Ready));
}

#[tokio::test]
async fn disabled_reviewers_are_skipped_and_the_unassigned_review_is_due_to_the_board_pool() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    dispatch(&js, "dev-a", false).await;
    dispatch(&js, "dev-c", true).await;
    let (task, fence) = started_on(&asker, &stores, "Skip disabled peers").await;
    set_reviews(
        &stores,
        vec![ReviewRule { aspect: "code".into(), by: Assignee::Team { team: p("backend") }, alternate: None }],
    )
    .await;
    applied(asker.ask(&on_review(&task, fence, "aaa1111")).await.unwrap());
    let review = stores.descendants(&task).await.unwrap().pop().unwrap();
    assert!(review.assignee.is_none());
    assert!(review.area.is_none());
    assert_eq!(due_of(&stores, "backend", &review.id).await, Some(DueReason::Pool));
    assert!(entry_of(&stores, "dev-a", &review.id).await.is_none());
    assert!(entry_of(&stores, "dev-b", &review.id).await.is_none());

    dispatch(&js, "dev-a", true).await;
    applied(asker.ask(&on_review(&task, fence, "bbb2222")).await.unwrap());
    let again = stores.descendants(&task).await.unwrap().pop().unwrap();
    assert_eq!(again.id, review.id);
    assert_eq!(again.assignee, Some(Assignee::Ant { ant: p("dev-a") }));
    assert_eq!(due_of(&stores, "dev-a", &review.id).await, Some(DueReason::Ready));
    assert!(entry_of(&stores, "backend", &review.id).await.is_none());
}

#[tokio::test]
async fn a_disabled_named_reviewer_goes_to_the_pool_and_an_existing_idle_review_is_cleared() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (task, fence) = started_on(&asker, &stores, "Clear a disabled named reviewer").await;
    set_reviews(
        &stores,
        vec![ReviewRule { aspect: "code".into(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }],
    )
    .await;
    applied(asker.ask(&on_review(&task, fence, "aaa1111")).await.unwrap());
    let review = stores.descendants(&task).await.unwrap().pop().unwrap();
    assert_eq!(review.assignee, Some(Assignee::Ant { ant: p("dev-a") }), "no entry defaults to dispatch on");

    dispatch(&js, "dev-a", false).await;
    let keeper = Keeper::new(Stores::open(&js, None).await.unwrap());
    keeper.repair().await.unwrap();
    let pooled = stores.descendants(&task).await.unwrap().pop().unwrap();
    assert_eq!(pooled.id, review.id);
    assert!(pooled.assignee.is_none());
    assert_eq!(due_of(&stores, "backend", &review.id).await, Some(DueReason::Pool));
    assert!(entry_of(&stores, "dev-a", &review.id).await.is_none());
    keeper.repair().await.unwrap();
    assert_eq!(stores.descendants(&task).await.unwrap().pop().unwrap(), pooled);
}

#[tokio::test]
async fn dispatch_changes_preserve_a_live_review_and_its_verdict_through_keeper_repair() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (task, fence) = started_on(&asker, &stores, "Keep a started review").await;
    let (mut directory, last) = crate::teams::read_checked(&stores.teams).await.unwrap();
    assert!(directory.add(&p("backend"), &p("dev-c")).unwrap());
    assert!(crate::teams::write(&stores.teams, &directory, last).await.unwrap());
    dispatch(&js, "dev-a", false).await;
    set_reviews(
        &stores,
        vec![
            ReviewRule { aspect: "code".into(), by: Assignee::Team { team: p("backend") }, alternate: None },
            ReviewRule { aspect: "docs".into(), by: Assignee::Ant { ant: p("boss") }, alternate: None },
        ],
    )
    .await;
    applied(asker.ask(&on_review(&task, fence, "aaa1111")).await.unwrap());
    let reviews = stores.descendants(&task).await.unwrap();
    assert_eq!(reviews.len(), 2);
    let review = &reviews[0];
    assert_eq!(review.assignee, Some(Assignee::Ant { ant: p("dev-c") }));
    let (_, review_fence) = applied(asker.ask(&change(&ant("dev-c"), &review.id, started("dev-c"))).await.unwrap());

    dispatch(&js, "dev-a", true).await;
    dispatch(&js, "dev-c", false).await;
    let keeper = Keeper::new(Stores::open(&js, None).await.unwrap());
    keeper.repair().await.unwrap();
    applied(asker.ask(&on_review(&task, fence, "aaa1111")).await.unwrap());
    let live = stores.descendants(&task).await.unwrap().remove(0);
    assert_eq!(live.assignee, Some(Assignee::Ant { ant: p("dev-c") }));
    assert_eq!(live.live_attempt().unwrap().fence, review_fence);
    assert!(entry_of(&stores, "dev-a", &review.id).await.is_none());
    assert_eq!(due_of(&stores, "dev-c", &review.id).await, Some(DueReason::Running));

    let done = TaskChange::closed(Resolution::Done, "fine", Some(ants_proto::ReviewVerdict::Approve));
    applied(asker.ask(&change(&ant("dev-c"), &review.id, done)).await.unwrap());
    keeper.repair().await.unwrap();
    applied(asker.ask(&on_review(&task, fence, "aaa1111")).await.unwrap());
    let closed = stores.descendants(&task).await.unwrap().remove(0);
    assert_eq!(closed.assignee, Some(Assignee::Ant { ant: p("dev-c") }));
    assert_eq!(closed.verdict, Some(ants_proto::ReviewVerdict::Approve));
    assert_eq!(closed.state, TaskState::Done);
    assert!(stores.task(&task).await.unwrap().unwrap().task.wait.unwrap().is_armed());
    assert!(entry_of(&stores, "dev-a", &review.id).await.is_none());
}

#[tokio::test]
async fn a_verdict_on_a_pooled_review_does_not_block_repair_of_later_aspects() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (task, fence) = started_on(&asker, &stores, "Repair after a pooled verdict").await;
    dispatch(&js, "dev-a", false).await;
    let named = |aspect: &str, ant: &str| ReviewRule {
        aspect: aspect.into(),
        by: Assignee::Ant { ant: p(ant) },
        alternate: None,
    };
    set_reviews(&stores, vec![named("code", "dev-a"), named("docs", "boss")]).await;
    applied(asker.ask(&on_review(&task, fence, "aaa1111")).await.unwrap());
    let reviews = stores.descendants(&task).await.unwrap();
    assert!(reviews[0].assignee.is_none());
    assert_eq!(reviews[1].assignee, Some(Assignee::Ant { ant: p("boss") }));
    let assign = TaskChange::Assigned { to: Some(Assignee::Ant { ant: p("dev-c") }), recoverable: false };
    applied(asker.ask(&change(&human(), &reviews[0].id, assign)).await.unwrap());
    let done = TaskChange::closed(Resolution::Done, "fine", Some(ants_proto::ReviewVerdict::Approve));
    applied(asker.ask(&change(&ant("dev-c"), &reviews[0].id, done)).await.unwrap());
    assert!(stores.task(&task).await.unwrap().unwrap().task.wait.unwrap().is_armed(), "docs still waits");
    set_reviews(&stores, vec![named("code", "dev-a"), named("docs", "boss"), named("security", "dev-a")]).await;
    let keeper = Keeper::new(Stores::open(&js, None).await.unwrap());
    keeper.repair().await.unwrap();
    let reviews = stores.descendants(&task).await.unwrap();
    assert_eq!(reviews.len(), 3, "{reviews:?}");
    assert_eq!(reviews[0].verdict, Some(ants_proto::ReviewVerdict::Approve));
    assert_eq!(reviews[2].review.as_ref().unwrap().aspect, "security");
    assert!(reviews[2].assignee.is_none());
    assert_eq!(due_of(&stores, "backend", &reviews[2].id).await, Some(DueReason::Pool));
}

#[tokio::test]
async fn mixed_cycle_renewing_review_is_refused_before_either_wait_changes() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (parent, fence) = started_on(&asker, &stores, "Build").await;
    set_reviews(
        &stores,
        vec![ReviewRule { aspect: "code".into(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }],
    )
    .await;
    applied(asker.ask(&on_review(&parent, fence, "aaa1111")).await.unwrap());
    let review = stores.descendants(&parent).await.unwrap().pop().unwrap().id;
    let park = |who: &str, id: &TaskId, fence, kind, on| {
        let wait = WaitSpec { review_target: None, kind, on, deadline: Utc::now() + chrono::TimeDelta::hours(1) };
        let mut ask = change(&ant(who), id, TaskChange::WaitSet { wait });
        ask.fence = Some(fence);
        ask
    };
    applied(asker.ask(&park("dev-b", &parent, fence, WaitKind::Time, None)).await.unwrap());
    let (_, rf) = applied(asker.ask(&change(&ant("dev-a"), &review, started("dev-a"))).await.unwrap());
    applied(asker.ask(&park("dev-a", &review, rf, WaitKind::Task, Some(parent.to_string()))).await.unwrap());
    let before = stores.task(&parent).await.unwrap().unwrap();
    let child = stores.task(&review).await.unwrap().unwrap();
    let answer = asker.ask(&on_review(&parent, fence, "bbb2222")).await.unwrap();
    assert_eq!(refusal(answer), TaskRefusal::Cycle { path: vec![parent.clone(), review.clone(), parent.clone()] });
    assert_eq!(stores.task(&parent).await.unwrap().unwrap(), before);
    assert_eq!(stores.task(&review).await.unwrap().unwrap(), child);
}

#[tokio::test]
async fn mixed_cycle_reopening_a_review_checks_the_child_before_storing_the_parent() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let asker = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let (parent, fence) = started_on(&asker, &stores, "Build").await;
    let (b, bf) = started_on(&asker, &stores, "Block review").await;
    set_reviews(
        &stores,
        vec![ReviewRule { aspect: "code".into(), by: Assignee::Ant { ant: p("dev-a") }, alternate: None }],
    )
    .await;
    applied(asker.ask(&on_review(&parent, fence, "aaa1111")).await.unwrap());
    let review = stores.descendants(&parent).await.unwrap().pop().unwrap().id;
    let blocks = |on: &TaskId| Dependency { kind: DepKind::Blocks, on: on.clone() };
    let block = TaskChange::DependencyAdded { dep: blocks(&b) };
    applied(asker.ask(&change(&human(), &review, block)).await.unwrap());
    let close = TaskChange::closed(Resolution::Done, "reviewed", Some(ants_proto::ReviewVerdict::Approve));
    applied(asker.ask(&change(&ant("dev-a"), &review, close)).await.unwrap());
    let after = create(&human(), "After review", |d| d.deps.push(blocks(&review)));
    let (c, _) = applied(asker.ask(&after).await.unwrap());
    let wait = WaitSpec {
        review_target: None,
        kind: WaitKind::Task,
        on: Some(c.to_string()),
        deadline: Utc::now() + chrono::TimeDelta::hours(1),
    };
    let mut park = change(&ant("dev-b"), &b, TaskChange::WaitSet { wait });
    park.fence = Some(bf);
    applied(asker.ask(&park).await.unwrap());

    let before = stores.task(&parent).await.unwrap().unwrap();
    let child = stores.task(&review).await.unwrap().unwrap();
    let answer = asker.ask(&on_review(&parent, fence, "bbb2222")).await.unwrap();
    assert_eq!(refusal(answer), TaskRefusal::Cycle { path: vec![review.clone(), b, c, review.clone()] });
    assert_eq!(stores.task(&parent).await.unwrap().unwrap(), before);
    assert_eq!(stores.task(&review).await.unwrap().unwrap(), child);
}
