//! Tests of the keeper checking a start, or a stall of a task with no live attempt, against the milestone policy as
//! the log stands on a real task log: a task the policy holds refused as held, an entry read before a record that moved
//! the policy refused as stale and written again, the entry's own sequence taken, also by a keeper started again; a
//! focus record stored while a start is decided having it decided again; of two pulls of one pool entry one start; a
//! stall of a live attempt left to its fence; a prerequisite made ready due and started at once; and the tasks one
//! change makes due put in the order a dispatcher starts them, whatever their ids, before a slot they wait on is freed.

use ants_proto::{DispatchRank, FocusHold, FocusOp, MilestoneOp};

use super::milestones::{answer, create_ms, first_write, keeper, milestone_applied, ms, refused, task_on};
use super::queue_policy::{FocusAt, as_whole, backlog, depend, focus_applied, focused_on, ok, pooled};
use super::*;
use crate::records::direct_kv::Entry;

fn started_at(ant: &str, focus_seq: Option<u64>) -> TaskChange {
    match started(ant) {
        TaskChange::AttemptStarted { ant, thread, machine, trails, channel, .. } => {
            TaskChange::AttemptStarted { ant, thread, machine, trails, channel, focus_seq }
        }
        _ => unreachable!(),
    }
}

fn stalled_at(focus_seq: Option<u64>) -> TaskChange {
    TaskChange::Stalled { reason: "[ants] ready past its clock".to_owned(), focus_seq }
}

async fn history(stores: &Stores, task: &TaskId) -> ants_client::tasks::TaskHistory {
    stores.task(task).await.unwrap().unwrap()
}

async fn start(keeper: &Keeper, task: &TaskId, focus_seq: Option<u64>) -> TaskOutcome {
    answer(keeper, &change(&ant("dev-b"), task, started_at("dev-b", focus_seq))).await
}

async fn stall(keeper: &Keeper, task: &TaskId, focus_seq: Option<u64>) -> TaskOutcome {
    answer(keeper, &change(&ant("dev-a"), task, stalled_at(focus_seq))).await
}

fn held_as_backlog(refusal: &TaskRefusal, task: &TaskId) -> bool {
    matches!(refusal, TaskRefusal::MilestoneHeld { task: t, hold, .. }
        if t == task && matches!(**hold, FocusHold::BacklogOff { .. }))
}

/// Put `entry` back in the queue as a keeper that missed a write would have left it.
async fn leave(stores: &Stores, entry: &TaskDue) {
    stores.queue.put(entry.key(), serde_json::to_vec(entry).unwrap()).await.unwrap();
}

#[tokio::test]
async fn assigned_and_pool_bugs_start_with_both_flags_off_while_features_stay_held() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let (keeper, other) = (keeper(&js).await, keeper(&js).await);
    let stores = keeper.stores();
    let lead = ant("dev-a");
    let make = async |title: &str, kind, assigned: bool| {
        let request = create(&human(), title, |d| {
            d.kind = kind;
            d.assignee = assigned.then(|| Assignee::Ant { ant: p("dev-b") });
        });
        applied(Some(answer(&keeper, &request).await)).0
    };
    let bug = ants_proto::TaskKind::Bug;
    let feature = ants_proto::TaskKind::Task;
    let back = make("Assigned backlog bug", bug, true).await;
    let spill = make("Pool spillover bug", bug, false).await;
    let feature_back = make("Assigned backlog feature", feature, true).await;
    let feature_spill = make("Pool spillover feature", feature, false).await;
    let (rel, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Release", "sq", Some("1.0")))).await);
    let (next, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Other", "sq", None))).await);
    let scope = MilestoneOp::ScopeAdd {
        milestone: next,
        tasks: vec![spill.clone(), feature_spill.clone()],
        blocker: false,
        reason: None,
    };
    milestone_applied(answer(&keeper, &ms(&lead, scope)).await);
    milestone_applied(
        answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: rel.clone(), reason: None })).await,
    );
    focus_applied(answer(&keeper, &backlog(false)).await);
    let read = async |task: &TaskId| {
        let op = ants_proto::TaskReadOp::TaskWhy { task: task.clone() };
        let request = ants_proto::TaskReadRequest {
            id: ants_proto::Uuid::now_v7(),
            by: ants_test_support::human(),
            route: ants_proto::TaskReadRoute::Person,
            op,
            requested_at: Utc::now(),
            expires_at: Utc::now() + chrono::TimeDelta::seconds(10),
        };
        let ants_proto::TaskReadOutcome::TaskWhy(why) = keeper.answer_read(&request).await.unwrap().unwrap() else {
            panic!()
        };
        why
    };
    let old = pooled(stores, &spill).await.unwrap();
    let assigned = entry_of(stores, "dev-b", &back).await.unwrap();
    assert_eq!((read(&back).await.dispatch_rank, read(&back).await.focus_hold), (Some(DispatchRank::Backlog), None));
    assert_eq!(
        (read(&spill).await.dispatch_rank, read(&spill).await.focus_hold),
        (Some(DispatchRank::Spillover), None)
    );
    assert!(matches!(read(&feature_back).await.focus_hold, Some(FocusHold::BacklogOff { .. })));
    assert!(matches!(read(&feature_spill).await.focus_hold, Some(FocusHold::SpilloverOff { .. })));
    assert!(entry_of(stores, "dev-b", &feature_back).await.is_none());
    assert!(pooled(stores, &feature_spill).await.is_none());
    {
        let state = keeper.state.lock().await;
        let plan = state.view.policy().plan(&"sq".parse().unwrap(), false, Utc::now());
        assert_eq!(
            plan.due.iter().map(|p| (&p.task, p.rank)).collect::<Vec<_>>(),
            [(&spill, Some(DispatchRank::Spillover)), (&back, Some(DispatchRank::Backlog))]
        );
        assert_eq!(plan.held.len(), 2);
        assert!(plan.held.iter().any(|(task, _)| task == &feature_back));
        assert!(plan.held.iter().any(|(task, _)| task == &feature_spill));
    }
    assert!(matches!(
        refused(start(&keeper, &feature_back, Some(assigned.focus_seq)).await),
        TaskRefusal::MilestoneHeld { .. }
    ));

    let freeze = MilestoneOp::Freeze { milestone: rel.clone(), reason: "cut".into() };
    milestone_applied(answer(&other, &ms(&lead, freeze)).await);
    assert_eq!(
        refused(start(&keeper, &spill, Some(old.focus_seq)).await),
        TaskRefusal::QueueStale { task: spill.clone() }
    );
    let fresh = pooled(stores, &spill).await.unwrap();
    assert!(fresh.focus_seq > old.focus_seq);
    assert_eq!(
        refused(stall(&keeper, &spill, Some(old.focus_seq)).await),
        TaskRefusal::QueueStale { task: spill.clone() }
    );
    let assigned = entry_of(stores, "dev-b", &back).await.unwrap();
    applied(Some(start(&keeper, &back, Some(assigned.focus_seq)).await));
    let live = entry_of(stores, "dev-b", &back).await.unwrap();
    assert_eq!(live.reason, DueReason::Running);
    ok(&keeper, &ant("dev-b"), &back, stalled_at(Some(0)), live.fence).await;
    assert_eq!(history(stores, &back).await.task.attempts, 1);
    applied(Some(start(&keeper, &spill, Some(fresh.focus_seq)).await));
    assert_eq!(history(stores, &spill).await.task.attempts, 1);
    assert_eq!(history(stores, &feature_back).await.task.attempts, 0);
    assert_eq!(history(stores, &feature_spill).await.task.attempts, 0);
    as_whole(&keeper, "after bug starts").await;
}

#[tokio::test]
async fn a_start_or_stall_is_refused_while_held_or_stale_and_its_entry_written_again() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let scoped = task_on(&keeper, "sq", "Scoped").await;
    let loose = task_on(&keeper, "sq", "Loose").await;
    let before = pooled(stores, &loose).await.unwrap();
    assert_eq!(before.focus_seq, 0);

    // The focus holds the loose task as backlog: an entry read before it, left in place, starts and stalls nothing,
    // and the refusal deletes it.
    focused_on(&keeper, vec![scoped.clone()]).await;
    assert_eq!(pooled(stores, &loose).await, None);
    leave(stores, &before).await;
    assert!(held_as_backlog(&refused(start(&keeper, &loose, Some(0)).await), &loose));
    assert_eq!(pooled(stores, &loose).await, None, "the stale entry is deleted");
    leave(stores, &before).await;
    assert!(held_as_backlog(&refused(stall(&keeper, &loose, Some(0)).await), &loose));
    assert_eq!(pooled(stores, &loose).await, None, "a held task is not stalled");
    assert!(held_as_backlog(&refused(start(&keeper, &loose, None).await), &loose), "naming no entry");
    assert_eq!(history(stores, &loose).await.task.state, TaskState::Open);

    // Backlog on lifts the hold at a new sequence: the entry of before is stale, and the refusal puts the fresh one.
    let FocusAt { last } = focus_applied(answer(&keeper, &backlog(true)).await);
    let fresh = pooled(stores, &loose).await.unwrap();
    assert_eq!((fresh.dispatch_rank, fresh.focus_seq), (DispatchRank::Backlog.as_u8(), last));
    leave(stores, &before).await;
    assert_eq!(refused(start(&keeper, &loose, Some(0)).await), TaskRefusal::QueueStale { task: loose.clone() });
    assert_eq!(pooled(stores, &loose).await.map(|e| e.focus_seq), Some(last), "written again");
    assert_eq!(refused(stall(&keeper, &loose, None).await), TaskRefusal::QueueStale { task: loose.clone() });
    assert_eq!(refused(start(&keeper, &loose, Some(last + 1)).await), TaskRefusal::QueueStale { task: loose.clone() });
    as_whole(&keeper, "after the refusals").await;

    // A keeper started again reads the same sequence from the log: the fresh entry starts there, and only there.
    let restarted = super::milestones::keeper(&js).await;
    let fence = applied(Some(start(&restarted, &loose, Some(last)).await)).1;
    as_whole(&restarted, "started").await;

    // A stall of the live attempt is left to its fence, whatever the policy says now.
    focus_applied(answer(&keeper, &backlog(false)).await);
    ok(&keeper, &ant("dev-b"), &loose, stalled_at(None), Some(fence)).await;

    assert_eq!(history(stores, &loose).await.task.state, TaskState::Stalled);
}

#[tokio::test]
async fn a_pinned_ready_stall_keeps_its_assignee_hold_in_the_task_and_history() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let task = applied(Some(
        answer(&keeper, &create(&human(), "Pinned", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }))).await,
    ))
    .0;
    let reason = "[ants] ready and assigned to dev-b for 2h, no attempt started, while dev-b is held for the daily spend cap until 00:00 UTC for 2h";
    let stall = TaskChange::Stalled { reason: reason.to_owned(), focus_seq: Some(0) };
    ok(&keeper, &ant("dev-a"), &task, stall.clone(), None).await;
    let history = history(stores, &task).await;
    assert_eq!(history.task.state, TaskState::Stalled);
    assert_eq!(history.task.reason.as_deref(), Some(reason));
    assert!(history.events.iter().any(|(_, e)| e.change == stall));
    assert_eq!(entry_of(stores, "dev-b", &task).await, None);
}

#[tokio::test]
async fn a_task_no_focus_touches_starts_naming_no_entry_or_0() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let first = task_on(&keeper, "sq", "First").await;
    let second = task_on(&keeper, "sq", "Second").await;
    applied(Some(start(&keeper, &first, None).await));
    applied(Some(start(&keeper, &second, Some(0)).await));
}

#[tokio::test]
async fn a_focus_record_stored_while_a_start_is_decided_has_it_decided_again() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let scoped = task_on(&keeper, "sq", "Scoped").await;
    let loose = task_on(&keeper, "sq", "Loose").await;
    focused_on(&keeper, vec![scoped.clone()]).await;
    let FocusAt { last } = focus_applied(answer(&keeper, &backlog(true)).await);

    // The hold comes back as the start is decided: the start is refused as held, and the entry deleted.
    keeper.rival(first_write(&js, &backlog(false)).await.0);
    assert!(held_as_backlog(&refused(start(&keeper, &loose, Some(last)).await), &loose));
    assert_eq!(pooled(stores, &loose).await, None);
    as_whole(&keeper, "after the hold raced the start").await;

    // A setting holding nothing more still moves the policy's sequence: the entry read before it is stale.
    let FocusAt { last } = focus_applied(answer(&keeper, &backlog(true)).await);
    let spill = FocusOp::SetPolicy { board: "sq".parse().unwrap(), spillover: true, backlog: true };
    keeper.rival(first_write(&js, &TaskRequest::new(&ant("dev-a"), TaskOp::BoardFocus(spill))).await.0);
    assert_eq!(refused(start(&keeper, &loose, Some(last)).await), TaskRefusal::QueueStale { task: loose.clone() });
    let fresh = pooled(stores, &loose).await.unwrap();
    assert!(fresh.focus_seq > last);
    as_whole(&keeper, "after the setting raced the start").await;
    applied(Some(start(&keeper, &loose, Some(fresh.focus_seq)).await));

    // The scoped task's entry is unmoved by either: it starts at the sequence it was read at.
    let scoped_at = pooled(stores, &scoped).await.unwrap().focus_seq;
    applied(Some(start(&keeper, &scoped, Some(scoped_at)).await));
}

#[tokio::test]
async fn of_two_pulls_of_one_pool_entry_one_starts() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let (one, other) = (keeper(&js).await, keeper(&js).await);
    let scoped = task_on(&one, "sq", "Scoped").await;
    let (bug, _) =
        applied(Some(answer(&one, &create(&human(), "Scoped bug", |d| d.kind = ants_proto::TaskKind::Bug)).await));
    focused_on(&one, vec![scoped.clone(), bug.clone()]).await;
    for task in [scoped, bug] {
        let seq = pooled(one.stores(), &task).await.unwrap().focus_seq;
        let pull = |by: &str| change(&ant(by), &task, started_at(by, Some(seq)));
        let (by_a, by_b) = (pull("dev-a"), pull("dev-b"));
        let (a, b) = tokio::join!(answer(&one, &by_a), answer(&other, &by_b));
        let starts = [&a, &b].into_iter().filter(|o| matches!(o, TaskOutcome::Applied { .. })).count();
        assert_eq!(starts, 1, "{a:?} {b:?}");
        assert_eq!(history(one.stores(), &task).await.task.attempts, 1);
    }
}

#[tokio::test]
async fn a_prerequisite_made_ready_is_due_at_once_and_starts_at_its_entry() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let lead = ant("dev-a");
    let blocker = task_on(&keeper, "sq", "Blocker").await;
    let near = task_on(&keeper, "sq", "Near").await;
    let far = task_on(&keeper, "sq", "Far").await;
    let (m, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Now", "sq", None))).await);
    let scope =
        MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![blocker.clone()], blocker: true, reason: None };
    milestone_applied(answer(&keeper, &ms(&lead, scope)).await);
    milestone_applied(answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: m, reason: None })).await);
    depend(&keeper, &blocker, &near, true).await;
    depend(&keeper, &near, &far, true).await;
    assert_eq!(pooled(stores, &near).await, None, "blocked");

    let done = TaskChange::closed(Resolution::Done, "done", None);
    applied(Some(answer(&keeper, &change(&human(), &far, done)).await));
    let due = pooled(stores, &near).await.unwrap();
    assert_eq!(due.dispatch_rank, DispatchRank::BlockerOrPrereq.as_u8());
    as_whole(&keeper, "the prerequisite closed").await;
    applied(Some(start(&keeper, &near, Some(due.focus_seq)).await));
}

/// A task created on board `sq` at `priority`, assigned to dev-b.
async fn task_at(keeper: &Keeper, title: &str, priority: u8) -> TaskId {
    let assigned = |d: &mut TaskDraft| {
        d.priority = priority;
        d.assignee = Some(Assignee::Ant { ant: p("dev-b") });
    };
    match answer(keeper, &create_on("sq", &human(), title, assigned)).await {
        TaskOutcome::Applied { task, .. } => task,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn one_change_making_several_tasks_due_writes_them_in_the_order_they_start_before_freeing_a_slot() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let lead = ant("dev-a");
    // A backlog task at P1 whose id sorts before a prerequisite's at P3, as in the milestone e2e that found the race.
    let (loose, near) = loop {
        let (loose, near) = (task_at(&keeper, "Loose", 1).await, task_at(&keeper, "Near", 3).await);
        if loose < near {
            break (loose, near);
        }
    };
    let blocker = task_on(&keeper, "sq", "Blocker").await;
    let built = task_at(&keeper, "Built", 2).await;
    let (m, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Now", "sq", None))).await);
    let scope =
        MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![blocker.clone()], blocker: true, reason: None };
    milestone_applied(answer(&keeper, &ms(&lead, scope)).await);
    milestone_applied(answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: m, reason: None })).await);
    focus_applied(answer(&keeper, &backlog(true)).await);
    depend(&keeper, &blocker, &near, true).await;
    depend(&keeper, &near, &built, true).await;
    depend(&keeper, &loose, &built, true).await;
    // dev-b builds the task both wait on, holding its one building slot.
    let seq = entry_of(stores, "dev-b", &built).await.map(|e| e.focus_seq);
    applied(Some(start(&keeper, &built, seq).await));
    let running = entry_of(stores, "dev-b", &built).await.unwrap();
    assert_eq!(running.reason, DueReason::Running);
    assert_eq!((entry_of(stores, "dev-b", &near).await, entry_of(stores, "dev-b", &loose).await), (None, None));

    let entries = stores.queue.entries_after(">", 0).await.unwrap();
    let mark = entries.iter().map(|e| match e {
        Entry::Put { seq, .. } | Entry::Relayed { seq } => *seq,
    });
    let mark = mark.max().unwrap_or(0);
    let done = TaskChange::closed(Resolution::Failed, "closed", None);
    applied(Some(answer(&keeper, &change(&human(), &built, done)).await));
    let near_due = entry_of(stores, "dev-b", &near).await.unwrap();
    let loose_due = entry_of(stores, "dev-b", &loose).await.unwrap();
    assert_eq!(near_due.dispatch_rank, DispatchRank::BlockerOrPrereq.as_u8());
    assert_eq!(loose_due.dispatch_rank, DispatchRank::Backlog.as_u8());
    assert_eq!(entry_of(stores, "dev-b", &built).await, None);
    let writes: Vec<(String, bool)> = stores
        .queue
        .entries_after("dev-b.>", mark)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|e| match e {
            Entry::Put { key, value, .. } => Some((key, value.is_some())),
            Entry::Relayed { .. } => None,
        })
        .collect();
    let expected = [(near_due.key(), true), (loose_due.key(), true), (running.key(), false)];
    assert_eq!(writes, expected, "the prerequisite first whatever the ids, the slot freed last");
    as_whole(&keeper, "the task built closed").await;
}

#[tokio::test]
async fn an_entry_read_before_a_freeze_or_an_edge_removed_by_another_keeper_starts_nothing() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let (keeper, other) = (keeper(&js).await, keeper(&js).await);
    let stores = keeper.stores();
    let lead = ant("dev-a");
    let blocker = task_on(&keeper, "sq", "Blocker").await;
    let far = task_on(&keeper, "sq", "Far").await;
    let loose = task_on(&keeper, "sq", "Loose").await;
    let (m, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Now", "sq", Some("1.0.0")))).await);
    let scope =
        MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![blocker.clone()], blocker: true, reason: None };
    milestone_applied(answer(&keeper, &ms(&lead, scope)).await);
    milestone_applied(answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: m.clone(), reason: None })).await);
    depend(&keeper, &blocker, &far, true).await;

    // far is due as a prerequisite; another keeper removes the edge: far is backlog, held.
    let read = pooled(stores, &far).await.unwrap();
    assert_eq!(read.dispatch_rank, DispatchRank::BlockerOrPrereq.as_u8());
    depend(&other, &blocker, &far, false).await;
    assert!(held_as_backlog(&refused(start(&keeper, &far, Some(read.focus_seq)).await), &far));
    assert_eq!(pooled(stores, &far).await, None);

    // loose is due as backlog; another keeper freezes the focus: loose is held.
    focus_applied(answer(&keeper, &backlog(true)).await);
    let read = pooled(stores, &loose).await.unwrap();
    let freeze = MilestoneOp::Freeze { milestone: m, reason: "release".to_owned() };
    milestone_applied(answer(&other, &ms(&lead, freeze)).await);
    let refusal = refused(start(&keeper, &loose, Some(read.focus_seq)).await);
    assert!(matches!(&refusal, TaskRefusal::MilestoneHeld { hold, .. } if matches!(**hold, FocusHold::Frozen { .. })));
    assert_eq!(pooled(stores, &loose).await, None);
    assert_eq!(history(stores, &loose).await.task.attempts, 0);
    as_whole(&keeper, "after the refusals").await;
}
