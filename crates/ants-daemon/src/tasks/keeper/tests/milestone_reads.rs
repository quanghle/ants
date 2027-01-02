//! Reads of the milestones the keeper stores (`docs/design/milestones.md` §7.1): a milestone listed and shown with its
//! board's counts and task rows, a removal preview whose digest an apply binds, a stale apply refused naming what moved
//! since the preview (one the keeper no longer remembers naming the milestone changed), why a task in a milestone
//! waits, and a keeper started on the log projecting each as the one before it.

use ants_proto::{
    BlockerRef, Link, ListMilestonesQuery, MilestoneId, MilestoneOp, MilestonePhase, PreviewInvalidationReason,
    RemovalChoice, RemovalWorkState, ShowMilestoneQuery, TaskReadDenial, TaskReadOp, TaskReadOutcome, TaskReadRequest,
    TaskReadRoute,
};

use super::milestones::{answer, keeper, merged_in_scope, milestone_applied, ms, preview_digest, refused, removal};
use super::queue_policy::{focus_applied, pooled};
use super::*;

fn ask(op: TaskReadOp) -> TaskReadRequest {
    TaskReadRequest {
        id: Uuid::now_v7(),
        by: ants_test_support::human(),
        route: TaskReadRoute::Person,
        op,
        requested_at: Utc::now(),
        expires_at: Utc::now() + chrono::TimeDelta::seconds(10),
    }
}

async fn read(keeper: &Keeper, op: TaskReadOp) -> TaskReadOutcome {
    keeper.answer_read(&ask(op)).await.unwrap().unwrap()
}

fn show(m: &MilestoneId) -> TaskReadOp {
    TaskReadOp::ShowMilestone(ShowMilestoneQuery {
        milestone: m.clone(),
        board: None,
        task_scope: Default::default(),
        cursor: None,
        limit: None,
    })
}

fn preview(m: &MilestoneId, task: &TaskId) -> TaskReadOp {
    TaskReadOp::RemovalPreview { milestone: m.clone(), tasks: vec![task.clone()], request_exclusion: false }
}

fn link_pr(number: u64) -> TaskChange {
    let url = format!("https://github.com/acme/app/pull/{number}");
    TaskChange::Linked { link: Link::PullRequest { url, number: Some(number), merged: None } }
}

#[tokio::test]
async fn a_milestone_is_listed_shown_and_previewed_as_the_log_holds_it() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let (m, merged) = merged_in_scope(&keeper).await;
    let blocker = super::milestones::task_on(&keeper, "sq", "First").await;
    let on = blocker.clone();
    let ask = create_on("sq", &human(), "Second", |d| d.deps = vec![Dependency { kind: DepKind::Blocks, on }]);
    let TaskOutcome::Applied { task: blocked, .. } = answer(&keeper, &ask).await else { panic!() };
    let scope =
        MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![blocked.clone()], blocker: true, reason: None };
    milestone_applied(answer(&keeper, &ms(&ant("dev-a"), scope)).await);

    let TaskReadOutcome::Milestones(list) = read(&keeper, TaskReadOp::ListMilestones(Default::default())).await else {
        panic!()
    };
    assert_eq!((list.total, list.truncated, list.milestones.len()), (1, false, 1));
    let item = &list.milestones[0];
    assert_eq!((&item.milestone.id, item.milestone.name.as_str()), (&m, "Now"));
    assert_eq!(item.milestone.phase, MilestonePhase::Planning);
    assert_eq!(item.boards.len(), 1);
    let counts = &item.boards[0].counts;
    assert_eq!((counts.remaining_open, counts.blockers_total, counts.completed_total), (2, 1, 0));
    assert_eq!(item.overall.counts, *counts, "one board: overall is its counts");
    let other = ListMilestonesQuery { phase: Some(MilestonePhase::Active), ..Default::default() };
    let TaskReadOutcome::Milestones(none) = read(&keeper, TaskReadOp::ListMilestones(other)).await else { panic!() };
    assert_eq!(none.total, 0);

    let TaskReadOutcome::Milestone(shown) = read(&keeper, show(&m)).await else { panic!() };
    assert_eq!(shown.overall.counts, item.overall.counts, "a list and a detail count alike");
    let rows: Vec<_> = shown.boards[0].tasks.iter().map(|t| (&t.id, t.is_blocker)).collect();
    assert_eq!(rows, [(&blocked, true), (&merged, false)], "blockers first");
    let blocked_row = &shown.boards[0].tasks[0];
    assert_eq!(blocked_row.waiting_on_prereqs, [BlockerRef::visible(&blocker, TaskState::Open)]);

    // Why the blocked task waits names its open prerequisite.
    let TaskReadOutcome::TaskWhy(why) = read(&keeper, TaskReadOp::TaskWhy { task: blocked.clone() }).await else {
        panic!()
    };
    assert_eq!(why.waiting_on_prereqs, [BlockerRef::visible(&blocker, TaskState::Open)]);

    // A preview shows the merged work and the digest the keeper computes, which an apply then binds.
    let TaskReadOutcome::RemovalPreview(previewed) = read(&keeper, preview(&m, &merged)).await else { panic!() };
    assert_eq!(previewed.preview_digest, preview_digest(keeper.stores(), &m, &merged).await);
    assert_eq!(previewed.items.len(), 1);
    assert_eq!(previewed.items[0].work_state, RemovalWorkState::Merged);
    assert!(previewed.items[0].may_still_ship_warning);
    assert!(previewed.items[0].allowed_actions.contains(&RemovalChoice::CreateRevertTasks));
    assert!(!previewed.approval_required, "a milestone in planning needs no approval");
    let outside = read(&keeper, preview(&m, &blocker)).await;
    assert!(matches!(outside, TaskReadOutcome::Denied(TaskReadDenial::Invalid { .. })), "{outside:?}");

    // A keeper started on the log projects each as the one before it.
    let again = Keeper::open(&js, None).await.unwrap();
    for op in [TaskReadOp::ListMilestones(Default::default()), show(&m), preview(&m, &merged)] {
        let then = serde_json::to_value(read(&keeper, op.clone()).await).unwrap();
        let now = serde_json::to_value(read(&again, op).await).unwrap();
        let strip = |mut v: serde_json::Value| {
            let outcome = v.as_object_mut().unwrap();
            outcome.remove("as_of");
            outcome.values_mut().filter_map(serde_json::Value::as_object_mut).for_each(|r| _ = r.remove("as_of"));
            v
        };
        assert_eq!(strip(then), strip(now));
    }

    let applied = answer(&keeper, &removal(&m, &merged, previewed.preview_digest.clone(), &["Revert"])).await;
    assert!(matches!(applied, TaskOutcome::MilestoneApplied { .. }), "{applied:?}");
}

#[tokio::test]
async fn an_apply_its_preview_no_longer_matches_is_refused_naming_what_moved() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let (m, merged) = merged_in_scope(&keeper).await;
    let TaskReadOutcome::RemovalPreview(previewed) = read(&keeper, preview(&m, &merged)).await else { panic!() };

    // Another pull request linked to the task since the preview.
    applied(Some(answer(&keeper, &change(&human(), &merged, link_pr(8))).await));
    let stale = removal(&m, &merged, previewed.preview_digest.clone(), &["Revert"]);
    let TaskRefusal::RemovalPreviewInvalidated { reasons, .. } = refused(answer(&keeper, &stale).await) else {
        panic!()
    };
    let pr = "https://github.com/acme/app/pull/8".to_owned();
    assert!(reasons.contains(&PreviewInvalidationReason::TaskChanged { task: merged.clone() }), "{reasons:?}");
    assert!(
        reasons.contains(&PreviewInvalidationReason::PullRequestChanged { task: merged.clone(), pr_url: pr }),
        "{reasons:?}"
    );
    assert!(!reasons.contains(&PreviewInvalidationReason::MilestoneChanged), "{reasons:?}");

    // A keeper that never answered the preview names the milestone changed.
    let fresh = Keeper::open(&js, None).await.unwrap();
    let TaskRefusal::RemovalPreviewInvalidated { reasons, .. } = refused(answer(&fresh, &stale).await) else {
        panic!()
    };
    assert_eq!(reasons, [PreviewInvalidationReason::MilestoneChanged]);
}

#[tokio::test]
async fn removal_previews_and_milestone_changes_can_read_the_forge_together() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let (m, merged) = merged_in_scope(&keeper).await;
    let other = super::milestones::task_on(&keeper, "sq", "Other").await;
    let link = Link::PullRequest {
        url: "https://github.com/acme/app/pull/8".to_owned(),
        number: Some(8),
        merged: Some(ants_proto::MergedPull {
            head: None,
            merge: Some("0123456789abcdef0123456789abcdef01234567".to_owned()),
        }),
    };
    applied(Some(answer(&keeper, &change(&human(), &other, TaskChange::Linked { link })).await));
    let scope =
        MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![other.clone()], blocker: false, reason: None };
    milestone_applied(answer(&keeper, &ms(&ant("dev-a"), scope)).await);
    let TaskReadOutcome::RemovalPreview(previewed) = read(&keeper, preview(&m, &other)).await else { panic!() };
    let change = removal(&m, &other, previewed.preview_digest, &["Revert"]);
    let (previewed, changed) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(read(&keeper, preview(&m, &merged)), answer(&keeper, &change))
    })
    .await
    .expect("a removal preview and a milestone change deadlocked");
    assert!(matches!(previewed, TaskReadOutcome::RemovalPreview(_)), "{previewed:?}");
    assert!(matches!(changed, TaskOutcome::MilestoneApplied { .. }), "{changed:?}");
}

#[tokio::test]
async fn bugs_have_the_same_rank_in_why_scoped_rows_and_queue_and_never_a_focus_hold() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let lead = ant("dev-a");
    let feature = super::milestones::task_on(&keeper, "sq", "Feature").await;
    let loose = super::milestones::task_on(&keeper, "sq", "Loose").await;
    let bug = |title| create(&human(), title, |d| d.kind = ants_proto::TaskKind::Bug);
    let (back, _) = applied(Some(answer(&keeper, &bug("Back bug")).await));
    let (other, _) = applied(Some(answer(&keeper, &bug("Other bug")).await));
    let (m, _) =
        milestone_applied(answer(&keeper, &ms(&lead, super::milestones::create_ms("Now", "sq", Some("1.0")))).await);
    let (n, _) = milestone_applied(answer(&keeper, &ms(&lead, super::milestones::create_ms("Next", "sq", None))).await);
    for (m, tasks) in [(&m, vec![feature.clone()]), (&n, vec![other.clone()])] {
        let scope = MilestoneOp::ScopeAdd { milestone: m.clone(), tasks, blocker: false, reason: None };
        milestone_applied(answer(&keeper, &ms(&lead, scope)).await);
    }
    milestone_applied(answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: m.clone(), reason: None })).await);
    let policy = ants_proto::FocusOp::SetPolicy { board: "sq".parse().unwrap(), spillover: false, backlog: false };
    focus_applied(answer(&keeper, &TaskRequest::new(&lead, TaskOp::BoardFocus(policy))).await);
    for (id, rank) in [(&back, ants_proto::DispatchRank::Backlog), (&other, ants_proto::DispatchRank::Spillover)] {
        let TaskReadOutcome::TaskWhy(why) = read(&keeper, TaskReadOp::TaskWhy { task: id.clone() }).await else {
            panic!()
        };
        assert_eq!((why.dispatch_rank, why.focus_hold), (Some(rank), None));
        assert_eq!(pooled(stores, id).await.unwrap().dispatch_rank, rank.as_u8());
    }
    let TaskReadOutcome::Milestone(next) = read(&keeper, show(&n)).await else { panic!() };
    let row = next.boards[0].tasks.iter().find(|t| t.id == other).unwrap();
    assert_eq!((row.dispatch_rank, row.focus_hold.clone()), (Some(ants_proto::DispatchRank::Spillover), None));
    assert_eq!(next.overall.counts.remaining_open, 1);
    let TaskReadOutcome::TaskWhy(held) = read(&keeper, TaskReadOp::TaskWhy { task: loose.clone() }).await else {
        panic!()
    };
    assert!(matches!(held.focus_hold, Some(ants_proto::FocusHold::BacklogOff { .. })));
    assert_eq!(pooled(stores, &loose).await, None);
    milestone_applied(answer(&keeper, &ms(&lead, MilestoneOp::Freeze { milestone: m, reason: "cut".into() })).await);
    for (id, rank) in [(&back, ants_proto::DispatchRank::Backlog), (&other, ants_proto::DispatchRank::Spillover)] {
        let TaskReadOutcome::TaskWhy(why) = read(&keeper, TaskReadOp::TaskWhy { task: id.clone() }).await else {
            panic!()
        };
        assert_eq!((why.dispatch_rank, why.focus_hold), (Some(rank), None));
        assert_eq!(pooled(stores, id).await.unwrap().dispatch_rank, rank.as_u8());
    }
    let TaskReadOutcome::Milestone(now) = read(&keeper, show(&n)).await else { panic!() };
    let row = now.boards[0].tasks.iter().find(|t| t.id == other).unwrap();
    assert_eq!((row.dispatch_rank, row.focus_hold.clone()), (Some(ants_proto::DispatchRank::Spillover), None));
}
