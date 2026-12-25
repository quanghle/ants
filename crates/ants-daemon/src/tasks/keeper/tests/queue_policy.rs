//! Tests of the queue under the milestone policy on a real task log: each entry ranked as the board's focus ranks it, a
//! task the policy holds out of the queue, a milestone, focus or prerequisite change written as writing the queue whole
//! would write it, transitive prerequisites gained and lost path by path leaving the clocks of the others, a hold lifted restarting the entry's clock
//! even when a keeper missed deleting it, an interrupted write mended by repair, a keeper started again writing
//! nothing new, a live attempt and a fired wait kept whatever the focus, a review moving with the task it reviews, and
//! a board focusing on none keeping its entries through its settings and once its focus is cleared, and a failed
//! write or repair leaving the queue for the next ordinary write to write whole, and a removal, a prerequisite on
//! another board, a board leaving, a freeze, a recorded candidate and completion written as writing the queue whole would write them.

use ants_proto::{DispatchRank, FocusOp, MilestoneId, MilestoneOp};

use super::milestones::{answer, create_ms, keeper, milestone_applied, ms, task_on};
use super::*;

/// The entry of task `task` in board `sq`'s team pool.
pub(super) async fn pooled(stores: &Stores, task: &TaskId) -> Option<TaskDue> {
    entry_of(stores, "backend", task).await
}

fn rank(entry: &Option<TaskDue>) -> Option<u8> {
    entry.as_ref().map(|e| e.dispatch_rank)
}

/// That repairing writes nothing: the queue written change by change is the queue written whole.
pub(super) async fn as_whole(keeper: &Keeper, what: &str) {
    assert_eq!(keeper.repair().await.unwrap(), 0, "{what}");
}

fn blocks(on: &TaskId) -> Dependency {
    Dependency { kind: DepKind::Blocks, on: on.clone() }
}

pub(super) async fn depend(keeper: &Keeper, task: &TaskId, on: &TaskId, add: bool) {
    let dep = blocks(on);
    let edit = if add { TaskChange::DependencyAdded { dep } } else { TaskChange::DependencyRemoved { dep } };
    applied(Some(answer(keeper, &change(&human(), task, edit)).await));
}

pub(super) fn backlog(on: bool) -> TaskRequest {
    let policy = FocusOp::SetPolicy { board: "sq".parse().unwrap(), spillover: false, backlog: on };
    TaskRequest::new(&ant("dev-a"), TaskOp::BoardFocus(policy))
}

#[tokio::test]
async fn bug_entries_in_backlog_and_another_milestone_survive_both_flags_off_freeze_and_rebuild() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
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
    let back = make("Backlog bug", bug, true).await;
    let spill = make("Spillover bug", bug, false).await;
    let feature_back = make("Backlog feature", feature, true).await;
    let feature_spill = make("Spillover feature", feature, false).await;
    let scoped = make("Scoped feature", feature, false).await;
    let (rel, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Release", "sq", Some("1.0")))).await);
    let (other, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Other", "sq", None))).await);
    for (m, tasks) in [(&rel, vec![scoped.clone()]), (&other, vec![spill.clone(), feature_spill.clone()])] {
        let scope = MilestoneOp::ScopeAdd { milestone: m.clone(), tasks, blocker: false, reason: None };
        milestone_applied(answer(&keeper, &ms(&lead, scope)).await);
    }
    milestone_applied(
        answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: rel.clone(), reason: None })).await,
    );
    focus_applied(answer(&keeper, &backlog(false)).await);
    let ranks = async || {
        let entries = [
            entry_of(stores, "dev-b", &back).await,
            pooled(stores, &spill).await,
            entry_of(stores, "dev-b", &feature_back).await,
            pooled(stores, &feature_spill).await,
            pooled(stores, &scoped).await,
        ];
        entries.map(|e| e.map(|e| (e.dispatch_rank, e.reason)))
    };
    let back_rank = Some((DispatchRank::Backlog.as_u8(), DueReason::Ready));
    let spill_rank = Some((DispatchRank::Spillover.as_u8(), DueReason::Pool));
    assert_eq!(
        ranks().await,
        [back_rank, spill_rank, None, None, Some((DispatchRank::FocusedScope.as_u8(), DueReason::Pool))]
    );
    let shown = async || {
        let request = ants_proto::TaskReadRequest {
            id: ants_proto::Uuid::now_v7(),
            by: ants_test_support::human(),
            route: ants_proto::TaskReadRoute::Person,
            op: ants_proto::TaskReadOp::ShowMilestone(ants_proto::ShowMilestoneQuery {
                milestone: other.clone(),
                board: None,
                task_scope: Default::default(),
                cursor: None,
                limit: None,
            }),
            requested_at: Utc::now(),
            expires_at: Utc::now() + chrono::TimeDelta::seconds(10),
        };
        let ants_proto::TaskReadOutcome::Milestone(shown) = keeper.answer_read(&request).await.unwrap().unwrap() else {
            panic!()
        };
        shown
    };
    let snapshot = shown().await;
    assert_eq!(snapshot.overall.counts.remaining_open, 2);
    assert_eq!(snapshot.boards[0].tasks.len(), 2);
    let rows = &snapshot.boards[0].tasks;
    let row = |task: &TaskId| rows.iter().find(|r| &r.id == task).unwrap();
    assert_eq!((row(&spill).dispatch_rank, &row(&spill).focus_hold), (Some(DispatchRank::Spillover), &None));
    assert!(matches!(row(&feature_spill).focus_hold, Some(ants_proto::FocusHold::SpilloverOff { .. })));
    let read = [entry_of(stores, "dev-b", &back).await.unwrap(), pooled(stores, &spill).await.unwrap()];
    as_whole(&keeper, "bugs beside held features").await;

    milestone_applied(
        answer(&keeper, &ms(&lead, MilestoneOp::Freeze { milestone: rel.clone(), reason: "cut".into() })).await,
    );
    assert_eq!(ranks().await, [back_rank, spill_rank, None, None, None]);
    let candidate = MilestoneOp::RecordCandidate {
        milestone: rel,
        board: "sq".parse().unwrap(),
        version: "1.0".into(),
        commit: "0123456789abcdef0123456789abcdef01234567".into(),
    };
    milestone_applied(answer(&keeper, &ms(&lead, candidate)).await);
    assert_eq!(ranks().await, [back_rank, spill_rank, None, None, None]);
    assert_eq!(shown().await.overall.counts.remaining_open, 2);
    for old in &read {
        let current =
            if old.task == back { entry_of(stores, "dev-b", &back).await } else { pooled(stores, &spill).await };
        assert!(current.unwrap().focus_seq > old.focus_seq);
    }
    as_whole(&keeper, "bugs in candidate").await;
    let restarted = super::milestones::keeper(&js).await;
    as_whole(&restarted, "a restarted keeper").await;
    assert_eq!(ranks().await, [back_rank, spill_rank, None, None, None]);
}

#[tokio::test]
async fn bug_prerequisite_queue_sync_repair_and_restart_keep_their_clocks() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let lead = ant("dev-a");
    let blocker = task_on(&keeper, "sq", "Blocker").await;
    let (bug, _) = applied(Some(
        answer(
            &keeper,
            &create(&human(), "Prerequisite bug", |d| {
                d.kind = ants_proto::TaskKind::Bug;
            }),
        )
        .await,
    ));
    let (assigned, _) = applied(Some(
        answer(
            &keeper,
            &create(&human(), "Assigned backlog bug", |d| {
                d.kind = ants_proto::TaskKind::Bug;
                d.assignee = Some(Assignee::Ant { ant: p("dev-b") });
            }),
        )
        .await,
    ));
    let (m, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Now", "sq", Some("1.0")))).await);
    let (n, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Next", "sq", None))).await);
    for (m, tasks) in [(&m, vec![blocker.clone()]), (&n, vec![bug.clone()])] {
        let scope = MilestoneOp::ScopeAdd { milestone: m.clone(), tasks, blocker: false, reason: None };
        milestone_applied(answer(&keeper, &ms(&lead, scope)).await);
    }
    milestone_applied(answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: m.clone(), reason: None })).await);
    let untouched = entry_of(stores, "dev-b", &assigned).await.unwrap();
    depend(&keeper, &blocker, &bug, true).await;
    assert_eq!(rank(&pooled(stores, &bug).await), Some(DispatchRank::Spillover.as_u8()));
    let mark =
        MilestoneOp::SetBlocker { milestone: m.clone(), task: blocker.clone(), blocker: true, reason: "must".into() };
    milestone_applied(answer(&keeper, &ms(&lead, mark)).await);
    let prerequisite = pooled(stores, &bug).await.unwrap();
    assert_eq!(prerequisite.dispatch_rank, DispatchRank::BlockerOrPrereq.as_u8());
    assert_eq!(entry_of(stores, "dev-b", &assigned).await, Some(untouched.clone()));
    as_whole(&keeper, "prerequisite bug").await;
    let restarted = super::milestones::keeper(&js).await;
    as_whole(&restarted, "restart keeps the bug entries").await;
    assert_eq!(pooled(stores, &bug).await, Some(prerequisite.clone()));
    stores.queue.delete(prerequisite.key()).await.unwrap();
    assert_eq!(keeper.repair().await.unwrap(), 1);
    let fresh = pooled(stores, &bug).await.unwrap();
    assert_eq!((fresh.dispatch_rank, fresh.focus_seq), (prerequisite.dispatch_rank, prerequisite.focus_seq));
    assert!(fresh.since > prerequisite.since);
    as_whole(&restarted, "repair preserves the fresh clock").await;
    assert_eq!(pooled(stores, &bug).await, Some(fresh));
    milestone_applied(
        answer(&keeper, &ms(&lead, MilestoneOp::Freeze { milestone: m.clone(), reason: "cut".into() })).await,
    );
    let frozen = entry_of(stores, "dev-b", &assigned).await.unwrap();
    assert_eq!(frozen.dispatch_rank, DispatchRank::Backlog.as_u8());
    assert!(frozen.focus_seq > untouched.focus_seq && frozen.since > untouched.since);
    assert_eq!(rank(&pooled(stores, &bug).await), Some(DispatchRank::BlockerOrPrereq.as_u8()));
    as_whole(&keeper, "frozen bugs remain due").await;
    let candidate = MilestoneOp::RecordCandidate {
        milestone: m,
        board: "sq".parse().unwrap(),
        version: "1.0".into(),
        commit: "0123456789abcdef0123456789abcdef01234567".into(),
    };
    milestone_applied(answer(&keeper, &ms(&lead, candidate)).await);
    assert_eq!(rank(&entry_of(stores, "dev-b", &assigned).await), Some(DispatchRank::Backlog.as_u8()));
    assert_eq!(rank(&pooled(stores, &bug).await), Some(DispatchRank::BlockerOrPrereq.as_u8()));
    as_whole(&keeper, "candidate bugs remain due").await;
}

#[tokio::test]
async fn a_focus_ranks_the_queue_holds_its_held_tasks_out_and_a_lifted_hold_restarts_the_clock() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let lead = ant("dev-a");

    // No focus: every ready task unfocused, projected at no policy record.
    let scoped = task_on(&keeper, "sq", "Scoped").await;
    let loose = task_on(&keeper, "sq", "Loose").await;
    let before = pooled(stores, &loose).await.unwrap();
    assert_eq!((before.dispatch_rank, before.focus_seq), (DispatchRank::Unfocused.as_u8(), 0));

    // Activation focuses sq: the scoped task ranks in focus, the loose one is held as backlog, so has no entry.
    let (m, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Now", "sq", None))).await);
    let scope =
        MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![scoped.clone()], blocker: false, reason: None };
    milestone_applied(answer(&keeper, &ms(&lead, scope)).await);
    milestone_applied(answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: m.clone(), reason: None })).await);
    assert_eq!(rank(&pooled(stores, &scoped).await), Some(DispatchRank::FocusedScope.as_u8()));
    assert_eq!(pooled(stores, &loose).await, None, "held: no entry, no clock");
    as_whole(&keeper, "after activation").await;

    // A write interrupted after the focus is stored, losing the scoped entry and leaving the held one: repair mends both.
    let in_scope = pooled(stores, &scoped).await.unwrap();
    stores.queue.delete(in_scope.key()).await.unwrap();
    stores.queue.put(before.key(), serde_json::to_vec(&before).unwrap()).await.unwrap();
    assert_eq!(keeper.repair().await.unwrap(), 2);
    assert_eq!(
        pooled(stores, &scoped).await.map(|e| (e.dispatch_rank, e.focus_seq)),
        Some((in_scope.dispatch_rank, in_scope.focus_seq))
    );
    assert_eq!(pooled(stores, &loose).await, None);

    // Backlog on lifts the hold: the entry is back at the focus record's sequence with a clock started anew.
    let FocusAt { last } = focus_applied(answer(&keeper, &backlog(true)).await);
    let lifted = pooled(stores, &loose).await.unwrap();
    assert_eq!((lifted.dispatch_rank, lifted.focus_seq), (DispatchRank::Backlog.as_u8(), last));
    assert!(lifted.since > before.since);
    as_whole(&keeper, "after the lift").await;

    // A keeper missing the hold's delete leaves the entry: the lift after it still restarts the clock.
    focus_applied(answer(&keeper, &backlog(false)).await);
    assert_eq!(pooled(stores, &loose).await, None);
    stores.queue.put(lifted.key(), serde_json::to_vec(&lifted).unwrap()).await.unwrap();
    let FocusAt { last } = focus_applied(answer(&keeper, &backlog(true)).await);
    let again = pooled(stores, &loose).await.unwrap();
    assert_eq!(again.focus_seq, last);
    assert!(again.since > lifted.since, "the stale entry's clock is not kept");

    // A keeper started again reads the same policy from the log and writes nothing.
    let restarted = super::milestones::keeper(&js).await;
    as_whole(&restarted, "after a restart").await;
    assert_eq!(pooled(stores, &loose).await, Some(again));
}

#[tokio::test]
async fn prerequisites_gained_and_lost_path_by_path_move_the_queue_as_writing_it_whole_would() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let lead = ant("dev-a");
    let blocker = task_on(&keeper, "sq", "Blocker").await;
    let near = task_on(&keeper, "sq", "Near").await;
    let far = task_on(&keeper, "sq", "Far").await;
    let other = task_on(&keeper, "sq", "Other blocker").await;
    let side = task_on(&keeper, "sq", "Side").await;
    let (m, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Now", "sq", None))).await);
    let tasks = vec![blocker.clone(), other.clone()];
    let scope = MilestoneOp::ScopeAdd { milestone: m.clone(), tasks, blocker: true, reason: None };
    milestone_applied(answer(&keeper, &ms(&lead, scope)).await);
    milestone_applied(answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: m, reason: None })).await);
    assert_eq!(pooled(stores, &far).await, None, "backlog, held");
    let prereq = Some(DispatchRank::BlockerOrPrereq.as_u8());
    // side is a prerequisite through other alone: what follows on blocker's paths leaves its entry and its clocks.
    depend(&keeper, &other, &side, true).await;
    let aside = pooled(stores, &side).await.unwrap();
    assert_eq!(aside.dispatch_rank, DispatchRank::BlockerOrPrereq.as_u8());

    // blocker <- near <- far, and blocker <- far: far is a prerequisite twice over, near blocked.
    depend(&keeper, &blocker, &near, true).await;
    depend(&keeper, &near, &far, true).await;
    depend(&keeper, &blocker, &far, true).await;
    assert_eq!(rank(&pooled(stores, &far).await), prereq, "transitive");
    assert_eq!(pooled(stores, &near).await, None, "blocked");
    as_whole(&keeper, "paths gained").await;

    // One of two paths removed: still a prerequisite. The last removed: held as backlog again.
    depend(&keeper, &blocker, &far, false).await;
    assert_eq!(rank(&pooled(stores, &far).await), prereq, "through near still");
    as_whole(&keeper, "one path lost").await;
    depend(&keeper, &near, &far, false).await;
    assert_eq!(pooled(stores, &far).await, None, "no path left");
    assert_eq!(rank(&pooled(stores, &near).await), prereq);
    as_whole(&keeper, "the last path lost").await;

    // A child of near, and near's close: still nothing moves side.
    let draft = TaskDraft::new("Near's child", 2);
    let child =
        TaskRequest::new(&human(), TaskOp::Create { board: "sq".parse().unwrap(), parent: Some(near.clone()), draft });
    applied(Some(answer(&keeper, &child).await));
    applied(Some(answer(&keeper, &change(&human(), &near, TaskChange::closed(Resolution::Done, "done", None))).await));
    as_whole(&keeper, "near closed").await;
    assert_eq!(pooled(stores, &side).await, Some(aside), "a change elsewhere among the prerequisites");
}

/// dev-a's removal terms for `tasks` of `m`, under the preview the keeper shows now.
async fn removal_terms(stores: &Stores, m: &MilestoneId, tasks: &TaskId) -> ants_proto::RemovalTerms {
    ants_proto::RemovalTerms {
        reason: "not this time".into(),
        preview_digest: super::milestones::preview_digest(stores, m, tasks).await,
        request_exclusion: false,
        approvals: Default::default(),
        candidate_decisions: Default::default(),
        action: ants_proto::RemovalAction::ScopeOnly,
        follow_ups: Vec::new(),
    }
}

#[tokio::test]
async fn a_removal_a_cross_board_prerequisite_a_board_leaving_a_freeze_a_candidate_and_completion_write_the_queue_as_writing_it_whole_would()
 {
    let Some(server) = NatsServer::start() else { return };
    let js = super::milestones::two_boards(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let (lead, other_lead) = (ant("dev-a"), ant("boss"));
    let hb: ants_proto::BoardPrefix = "hb".parse().unwrap();
    let scoped = task_on(&keeper, "sq", "Scoped").await;
    let gone = task_on(&keeper, "sq", "Gone").await;
    let loose = task_on(&keeper, "sq", "Loose").await;
    let theirs = task_on(&keeper, "hb", "Theirs").await;
    let (m, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Release", "sq", Some("1.0")))).await);
    milestone_applied(
        answer(&keeper, &ms(&lead, MilestoneOp::Invite { milestone: m.clone(), board: hb.clone() })).await,
    );
    let accept = MilestoneOp::Respond {
        milestone: m.clone(),
        board: hb.clone(),
        response: ants_proto::InviteResponse::Accept,
        release_version: None,
        local_owner: None,
        reason: None,
    };
    milestone_applied(answer(&keeper, &ms(&other_lead, accept)).await);
    let scope = |tasks| MilestoneOp::ScopeAdd { milestone: m.clone(), tasks, blocker: false, reason: None };
    milestone_applied(answer(&keeper, &ms(&lead, scope(vec![scoped.clone(), gone.clone()]))).await);
    milestone_applied(answer(&keeper, &ms(&other_lead, scope(vec![theirs.clone()]))).await);
    milestone_applied(answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: m.clone(), reason: None })).await);
    assert_eq!(rank(&pooled(stores, &gone).await), Some(DispatchRank::FocusedScope.as_u8()));
    assert_eq!(pooled(stores, &loose).await, None);
    as_whole(&keeper, "activated").await;

    // Removed from scope: held as backlog, as the whole queue holds it.
    let terms = removal_terms(stores, &m, &gone).await;
    let remove = MilestoneOp::RemoveTasks { milestone: m.clone(), tasks: vec![gone.clone()], removal: terms };
    milestone_applied(answer(&keeper, &ms(&lead, remove)).await);
    assert_eq!(pooled(stores, &gone).await, None);
    as_whole(&keeper, "a task removed").await;

    // A blocker on sq needing a task of hb: a prerequisite across boards, gained and lost as the whole queue has it.
    let blocker = task_on(&keeper, "sq", "Blocker").await;
    let prereq = task_on(&keeper, "hb", "Prereq").await;
    let blocking =
        MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![blocker.clone()], blocker: true, reason: None };
    milestone_applied(answer(&keeper, &ms(&lead, blocking)).await);
    depend(&keeper, &blocker, &prereq, true).await;
    assert_eq!(rank(&entry_of(stores, "eng", &prereq).await), Some(DispatchRank::BlockerOrPrereq.as_u8()));
    as_whole(&keeper, "a prerequisite on another board").await;
    depend(&keeper, &blocker, &prereq, false).await;
    as_whole(&keeper, "the prerequisite on another board lost").await;
    let done = |task: &TaskId| change(&human(), task, TaskChange::closed(Resolution::Done, "in", None));
    applied(Some(answer(&keeper, &done(&blocker)).await));

    // hb leaves, its task removed with it.
    let terms = removal_terms(stores, &m, &theirs).await;
    let leave =
        MilestoneOp::Leave { milestone: m.clone(), board: hb, reason: "elsewhere".into(), removal: Some(terms) };
    milestone_applied(answer(&keeper, &ms(&other_lead, leave)).await);
    as_whole(&keeper, "a board left").await;

    // Frozen: the scoped task is held until excepted.
    milestone_applied(
        answer(&keeper, &ms(&lead, MilestoneOp::Freeze { milestone: m.clone(), reason: "cut".into() })).await,
    );
    assert_eq!(pooled(stores, &scoped).await, None);
    as_whole(&keeper, "frozen").await;
    let except = MilestoneOp::GrantException { milestone: m.clone(), task: scoped.clone(), reason: "fix".into() };
    milestone_applied(answer(&keeper, &ms(&lead, except)).await);
    assert!(pooled(stores, &scoped).await.is_some());
    as_whole(&keeper, "excepted").await;

    // The candidate moves the frozen milestone to its release candidate, a phase every focused entry reads.
    let before = pooled(stores, &scoped).await.unwrap();
    let candidate = MilestoneOp::RecordCandidate {
        milestone: m.clone(),
        board: "sq".parse().unwrap(),
        version: "1.0".into(),
        commit: "0123456789abcdef0123456789abcdef01234567".into(),
    };
    let (_, last) = milestone_applied(answer(&keeper, &ms(&lead, candidate)).await);
    assert_eq!(pooled(stores, &scoped).await.unwrap().focus_seq, last);
    assert!(pooled(stores, &scoped).await.unwrap().since > before.since);
    as_whole(&keeper, "a candidate recorded").await;

    // Completed once its work is in and signed off: the focus cleared, the held task back unfocused.
    applied(Some(answer(&keeper, &done(&scoped)).await));
    let (version, commit) = ("1.0".to_owned(), "0123456789abcdef0123456789abcdef01234567".to_owned());
    let verify = MilestoneOp::VerifyCandidate {
        milestone: m.clone(),
        board: "sq".parse().unwrap(),
        version: version.clone(),
        commit: commit.clone(),
        verified_tasks: [scoped.clone(), blocker.clone()].into(),
        observed_at: Utc::now(),
        note: None,
    };
    milestone_applied(answer(&keeper, &ms(&lead, verify)).await);
    let sign = MilestoneOp::SignOffCandidate {
        milestone: m.clone(),
        board: "sq".parse().unwrap(),
        version,
        commit,
        reason: None,
    };
    milestone_applied(answer(&keeper, &ms(&lead, sign)).await);
    milestone_applied(answer(&keeper, &ms(&lead, MilestoneOp::Complete { milestone: m.clone(), reason: None })).await);
    assert_eq!(rank(&pooled(stores, &loose).await), Some(DispatchRank::Unfocused.as_u8()));
    as_whole(&keeper, "completed").await;
}

/// The stored change's last sequence, under the attempt's `fence` when given.
pub(super) async fn ok(keeper: &Keeper, by: &Requester, task: &TaskId, edit: TaskChange, fence: Option<u64>) -> u64 {
    let mut request = change(by, task, edit);
    request.fence = fence;
    applied(Some(answer(keeper, &request).await)).1
}

/// Milestone "Now" on `sq` with `tasks` in scope, activated, so `sq` focuses on it.
pub(super) async fn focused_on(keeper: &Keeper, tasks: Vec<TaskId>) -> MilestoneId {
    let lead = ant("dev-a");
    let (m, _) = milestone_applied(answer(keeper, &ms(&lead, create_ms("Now", "sq", None))).await);
    let scope = MilestoneOp::ScopeAdd { milestone: m.clone(), tasks, blocker: false, reason: None };
    milestone_applied(answer(keeper, &ms(&lead, scope)).await);
    milestone_applied(answer(keeper, &ms(&lead, MilestoneOp::Activate { milestone: m.clone(), reason: None })).await);
    m
}

#[tokio::test]
async fn a_live_attempt_and_a_fired_wait_keep_their_entries_on_a_task_the_focus_would_hold() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let dev = ant("dev-b");
    let mine = |title| create(&human(), title, |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
    let scoped = task_on(&keeper, "sq", "Scoped").await;
    let (running, _) = applied(Some(answer(&keeper, &mine("Running")).await));
    let (woken, _) = applied(Some(answer(&keeper, &mine("Woken")).await));
    let run_fence = ok(&keeper, &dev, &running, started("dev-b"), None).await;
    let wake_fence = ok(&keeper, &dev, &woken, started("dev-b"), None).await;
    let wait = ants_proto::WaitSpec {
        review_target: None,
        kind: ants_proto::WaitKind::PullRequest,
        on: Some("udp/solid-squid#7".to_owned()),
        deadline: Utc::now() + chrono::TimeDelta::hours(1),
    };
    ok(&keeper, &dev, &woken, TaskChange::WaitSet { wait: wait.clone() }, Some(wake_fence)).await;
    let fired = TaskChange::WaitFired { outcome: ants_proto::WaitOutcome::Deadline, output: None, answered_by: None };
    ok(&keeper, &dev, &woken, fired, Some(wake_fence)).await;
    let before = (entry_of(stores, "dev-b", &running).await, entry_of(stores, "dev-b", &woken).await);

    // Both are backlog to the focus, which holds neither: each keeps its entry as it was, at rank 0 and no policy record.
    focused_on(&keeper, vec![scoped]).await;
    let held =
        |e: &Option<TaskDue>| e.as_ref().map(|e| (e.reason, e.fence, e.wait.clone(), e.dispatch_rank, e.focus_seq));
    let run = entry_of(stores, "dev-b", &running).await;
    assert_eq!(held(&run), Some((DueReason::Running, Some(run_fence), None, 0, 0)));
    let woke = entry_of(stores, "dev-b", &woken).await;
    assert_eq!(held(&woke), Some((DueReason::WaitFired, Some(wake_fence), Some(wait), 0, 0)), "the wait is not lost");
    assert_eq!((run, woke), before, "clocks kept");
    assert_eq!(stores.due(&p("dev-b")).await.unwrap().len(), 2, "one entry each");
    as_whole(&keeper, "under the focus").await;

    // The attempt lost, the task is ready again with none live: the focus holds it now.
    ok(&keeper, &dev, &running, TaskChange::AttemptLost, Some(run_fence)).await;
    assert_eq!(entry_of(stores, "dev-b", &running).await, None);
    as_whole(&keeper, "the attempt lost").await;
}

#[tokio::test]
async fn a_review_follows_the_task_it_reviews_as_its_priority_moves() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let parent = task_on(&keeper, "sq", "Reviewed").await;
    let mut draft = TaskDraft::new("Review it", 2);
    draft.kind = ants_proto::TaskKind::Review;
    let op = TaskOp::Create { board: "sq".parse().unwrap(), parent: Some(parent.clone()), draft };
    let (review, _) = applied(Some(answer(&keeper, &TaskRequest::new(&human(), op)).await));
    focused_on(&keeper, vec![parent.clone()]).await;
    assert_eq!(pooled(stores, &parent).await, None, "waits on its review");
    assert_eq!(rank(&pooled(stores, &review).await), Some(DispatchRank::FocusedScope.as_u8()));
    as_whole(&keeper, "focused").await;

    // The reviewed task made P0 moves its review alone, incrementally, to P0 at that record; and back.
    let last = ok(&keeper, &human(), &parent, TaskChange::Prioritized { priority: 0 }, None).await;
    let urgent = pooled(stores, &review).await.unwrap();
    assert_eq!((urgent.dispatch_rank, urgent.focus_seq), (DispatchRank::P0.as_u8(), last));
    as_whole(&keeper, "made P0").await;
    let last = ok(&keeper, &human(), &parent, TaskChange::Prioritized { priority: 3 }, None).await;
    let back = pooled(stores, &review).await.unwrap();
    assert_eq!((back.dispatch_rank, back.focus_seq), (DispatchRank::FocusedScope.as_u8(), last));
    assert!(back.since > urgent.since);
    as_whole(&keeper, "back from P0").await;
}

#[tokio::test]
async fn a_board_focusing_on_none_keeps_its_entries_through_settings_and_once_its_focus_is_cleared() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let scoped = task_on(&keeper, "sq", "Scoped").await;
    let loose = task_on(&keeper, "sq", "Loose").await;
    let before = pooled(stores, &loose).await;

    // Settings with no focus answer nothing new: the entry and its clock are kept.
    focus_applied(answer(&keeper, &backlog(true)).await);
    focus_applied(answer(&keeper, &backlog(false)).await);
    assert_eq!(pooled(stores, &loose).await, before);
    as_whole(&keeper, "settings with no focus").await;

    // Focused, then cleared: every entry unfocused again, the one held back at the clearing record with a new clock.
    focused_on(&keeper, vec![scoped.clone()]).await;
    assert_eq!(pooled(stores, &loose).await, None);
    let clear = FocusOp::SetFocus { board: "sq".parse().unwrap(), milestone: None, reason: "done here".into() };
    let FocusAt { last } =
        focus_applied(answer(&keeper, &TaskRequest::new(&ant("dev-a"), TaskOp::BoardFocus(clear))).await);
    let unheld = pooled(stores, &loose).await.unwrap();
    assert_eq!((unheld.dispatch_rank, unheld.focus_seq), (DispatchRank::Unfocused.as_u8(), last));
    assert!(unheld.since > before.unwrap().since);
    assert_eq!(rank(&pooled(stores, &scoped).await), Some(DispatchRank::Unfocused.as_u8()));
    as_whole(&keeper, "the focus cleared").await;

    // Settings changed after it keep every entry too.
    let kept = (pooled(stores, &scoped).await, Some(unheld));
    focus_applied(answer(&keeper, &backlog(true)).await);
    assert_eq!((pooled(stores, &scoped).await, pooled(stores, &loose).await), kept);
    as_whole(&keeper, "settings after the clearing").await;
}

pub(super) struct FocusAt {
    pub last: u64,
}

pub(super) fn focus_applied(outcome: TaskOutcome) -> FocusAt {
    match outcome {
        TaskOutcome::FocusApplied { last, .. } => FocusAt { last },
        other => panic!("{other:?} rather than a focus applied"),
    }
}

/// Drop the task queue's stream, so every write of it fails, or make it again, empty, when `back`.
async fn queue_store(js: &jetstream::Context, back: bool) {
    let config = crate::hub::task_queue_config();
    if back {
        js.create_stream(config).await.unwrap();
    } else {
        js.delete_stream(&config.name).await.unwrap();
    }
}

#[tokio::test]
async fn a_failed_queue_write_has_the_next_ordinary_write_rebuild_the_queue_whole() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let scoped = task_on(&keeper, "sq", "Scoped").await;
    focused_on(&keeper, vec![scoped.clone()]).await;
    let in_scope = pooled(stores, &scoped).await.unwrap();

    // The focus record's whole write fails; the next write, of one new task only, writes the queue whole.
    queue_store(&js, false).await;
    focus_applied(answer(&keeper, &backlog(true)).await);
    queue_store(&js, true).await;
    let late = task_on(&keeper, "sq", "Late").await;
    assert_eq!(rank(&pooled(stores, &scoped).await), Some(in_scope.dispatch_rank));
    assert_eq!(rank(&pooled(stores, &late).await), Some(DispatchRank::Backlog.as_u8()));
    as_whole(&keeper, "after a failed whole write").await;

    // A failed repair leaves the same to the next write.
    queue_store(&js, false).await;
    assert!(keeper.repair().await.is_err());
    queue_store(&js, true).await;
    task_on(&keeper, "sq", "After repair").await;
    assert!(pooled(stores, &scoped).await.is_some() && pooled(stores, &late).await.is_some());
    as_whole(&keeper, "after a failed repair").await;
}
