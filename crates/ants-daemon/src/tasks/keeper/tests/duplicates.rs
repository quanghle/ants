//! Tests of the keeper's closes as a duplicate on a real task log: the duplicate's dependents and open parents moved
//! onto the original past a chain of duplicates, and a repeat answered as first, stored once; a change of the original
//! stored first making the close be planned again, refused as a cycle or moving the new dependent too; a refusal
//! leaving the original, the duplicate, their milestone marks, histories and dependencies as they were; a keeper
//! stopped after the close leaving its changes for the next keepers, made once by two at once; a move the log refuses
//! by then left unmade and recorded skipped on the settle; and the duplicate's milestone: the blocker mark moved onto
//! the original in its scope, the original joining it, or the duplicate leaving it only under a preview of its removal.

use ants_proto::{
    CloseDuplicate, MilestoneChange, MilestoneId, MilestoneOp, MovedKey, SkippedMove, TaskEvent, TaskRecord, TaskState,
};

use super::milestones::{
    answer, create_ms, keeper, milestone, milestone_applied, ms, preview_digest, records, refused, task_on, two_boards,
};
use super::*;
use crate::tasks::keeper::milestones::Put;

/// `by`'s close of `task` as a duplicate of `original`, with the terms `edit` sets.
fn duplicate(by: &Requester, task: &TaskId, original: &TaskId, edit: impl FnOnce(&mut CloseDuplicate)) -> TaskRequest {
    let mut close = TaskChange::closed(Resolution::Done, "a duplicate", None);
    if let TaskChange::Closed { duplicate, .. } = &mut close {
        duplicate.duplicate_of = Some(original.clone());
        edit(duplicate);
    }
    change(by, task, close)
}

fn blocks(on: &TaskId) -> Dependency {
    Dependency { kind: DepKind::Blocks, on: on.clone() }
}

async fn blocked_by(keeper: &Keeper, title: &str, on: &TaskId) -> TaskId {
    let request = create(&human(), title, |d| d.deps = vec![blocks(on)]);
    applied(Some(answer(keeper, &request).await)).0
}

async fn child_of(keeper: &Keeper, parent: &TaskId, title: &str) -> TaskId {
    let draft = TaskDraft::new(title, 2);
    let request =
        TaskRequest::new(&human(), TaskOp::Create { board: parent.board(), parent: Some(parent.clone()), draft });
    applied(Some(answer(keeper, &request).await)).0
}

async fn history(stores: &Stores, task: &TaskId) -> ants_client::tasks::TaskHistory {
    stores.task(task).await.unwrap().unwrap()
}

/// How many of `task`'s events are changes named `name`.
async fn count(stores: &Stores, task: &TaskId, name: &str) -> usize {
    history(stores, task).await.events.iter().filter(|(_, e)| e.change.name() == name).count()
}

/// The record a keeper of another daemon stores of `task`, changed by `change` as a human asked.
async fn rival(stores: &Stores, task: &TaskId, change: TaskChange) -> Put {
    let before = history(stores, task).await;
    let event = TaskEvent {
        task: task.clone(),
        by: ants_test_support::human(),
        at: Utc::now(),
        fence: None,
        request: None,
        change,
    };
    let after = Task::apply(Some(&before.task), &event).unwrap();
    Put {
        key: task.key(),
        key_last: before.last,
        payload: serde_json::to_vec(&TaskRecord { event, task: after }).unwrap(),
    }
}

#[tokio::test]
async fn a_late_stored_request_repeats_once_but_a_new_id_can_create_a_duplicate() {
    use std::time::Duration;

    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Arc::new(Keeper::open(&js, None).await.unwrap());
    let service_keeper = keeper.clone();
    let (service_client, _) =
        crate::bus::connect(&server.url, None, None, &ants_test_support::human(), "service").await.unwrap();
    let subscribed = service_client.clone();
    let repaired = keeper.repair_finished.notified();
    let service = tokio::spawn(async move { serve_requests(&service_client, &service_keeper).await.unwrap() });
    // The first request is sent once: the service subscribes before its startup repair, and the flush of its own
    // connection puts those subscriptions on the server.
    tokio::time::timeout(Duration::from_secs(5), repaired).await.expect("startup repair finished");
    subscribed.flush().await.unwrap();
    keeper.late_answer.store(true, std::sync::atomic::Ordering::SeqCst);
    let stored = keeper.late_answer_stored.notified();
    let request = create(&human(), "stored after the requester timed out", |_| {});
    let (first, stored) = tokio::join!(
        request_within(&client, &request, Duration::from_millis(250)),
        tokio::time::timeout(Duration::from_secs(5), stored)
    );
    assert!(first.unwrap().is_none(), "the reply was held after the task was stored");
    assert!(stored.is_ok(), "the keeper did not store the task");
    let first_task = history_by_request(keeper.stores(), request.id).await;
    keeper.late_answer_continue.notify_one();
    let repeat = request_within(&client, &request, Duration::from_secs(8)).await.unwrap();
    assert!(repeat.is_some(), "the same request id did not return its stored answer");
    assert_eq!(applied(repeat).0, first_task);
    assert_eq!(history(keeper.stores(), &first_task).await.events.len(), 1);

    let resent = create(&human(), "stored after the requester timed out", |_| {});
    let (resent_client, _) =
        crate::bus::connect(&server.url, None, None, &ants_test_support::human(), "resent").await.unwrap();
    let new = request_within(&resent_client, &resent, Duration::from_secs(8)).await.unwrap();
    assert!(new.is_some(), "a distinct request id was not answered");
    let second_task = applied(new).0;
    assert_ne!(first_task, second_task, "a distinct request id is a distinct create");
    assert_eq!(history(keeper.stores(), &first_task).await.events.len(), 1);
    assert_eq!(history(keeper.stores(), &second_task).await.events[0].1.request, Some(resent.id));
    service.abort();
    let _ = service.await;
}

async fn history_by_request(stores: &Stores, request: uuid::Uuid) -> TaskId {
    let records = stores.tasks.entries_after("sq.>", 0).await.unwrap();
    records
        .into_iter()
        .filter_map(|entry| match entry {
            crate::records::direct_kv::Entry::Put { value: Some(value), .. } => {
                let record: TaskRecord = serde_json::from_slice(&value).unwrap();
                (record.event.request == Some(request)).then_some(record.task.id)
            }
            _ => None,
        })
        .next()
        .expect("the timed-out request was stored")
}

#[tokio::test]
async fn a_task_answer_does_not_wait_for_the_periodic_repair() {
    use std::time::Duration;

    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Arc::new(Keeper::open(&js, None).await.unwrap());
    keeper.repair_race.store(true, std::sync::atomic::Ordering::SeqCst);
    let gated = keeper.repair_before_queue.notified();
    let service_keeper = keeper.clone();
    let (service_client, _) =
        crate::bus::connect(&server.url, None, None, &ants_test_support::human(), "service").await.unwrap();
    let service = tokio::spawn(async move { serve_requests(&service_client, &service_keeper).await.unwrap() });
    client.flush().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), gated).await.expect("periodic repair reached the queue");
    let request = create(&human(), "answer during periodic repair", |_| {});
    let answer = request_within(&client, &request, Duration::from_secs(2)).await.unwrap();
    keeper.repair_continue.notify_one();
    assert!(answer.is_some(), "the task answer waited for periodic repair");
    let id = applied(answer).0;
    assert_eq!(history(keeper.stores(), &id).await.events[0].1.request, Some(request.id));
    service.abort();
    let _ = service.await;
}

#[tokio::test]
async fn a_task_waiting_for_the_queue_does_not_stop_the_periodic_repair() {
    use std::time::Duration;

    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Arc::new(Keeper::open(&js, None).await.unwrap());
    keeper.repair_queue_race.store(true, std::sync::atomic::Ordering::SeqCst);
    let gated = keeper.repair_in_queue.notified();
    let service_keeper = keeper.clone();
    let (service_client, _) =
        crate::bus::connect(&server.url, None, None, &ants_test_support::human(), "service").await.unwrap();
    let service = tokio::spawn(async move { serve_requests(&service_client, &service_keeper).await.unwrap() });
    client.flush().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), gated).await.expect("periodic repair reached the queue lock");
    keeper.queue_wait_race.store(true, std::sync::atomic::Ordering::SeqCst);
    let queued = keeper.queue_waiting.notified();
    let request = create(&human(), "answer while repair holds the queue", |_| {});
    let request_client = client.clone();
    let answer =
        tokio::spawn(async move { request_within(&request_client, &request, Duration::from_secs(5)).await.unwrap() });
    let queued = tokio::time::timeout(Duration::from_secs(5), queued).await;
    keeper.repair_queue_continue.notify_one();
    queued.expect("the task reached the held queue lock");
    let answer = tokio::time::timeout(Duration::from_secs(3), answer)
        .await
        .expect("repair did not resume while the answer waited");
    assert!(answer.unwrap().is_some(), "the task answer did not complete after repair released the queue");
    service.abort();
    let _ = service.await;
}

#[tokio::test]
async fn a_direct_answer_and_the_bus_loop_continue_when_repair_holds_the_queue() {
    use std::time::Duration;
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Arc::new(Keeper::open(&js, None).await.unwrap());
    keeper.repair_queue_race.store(true, std::sync::atomic::Ordering::SeqCst);
    let gated = keeper.repair_in_queue.notified();
    let service_keeper = keeper.clone();
    let (service_client, _) =
        crate::bus::connect(&server.url, None, None, &ants_test_support::human(), "service").await.unwrap();
    let service = tokio::spawn(async move { serve_requests(&service_client, &service_keeper).await.unwrap() });
    client.flush().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), gated).await.expect("repair reached the queue");
    keeper.queue_wait_race.store(true, std::sync::atomic::Ordering::SeqCst);
    let queued = keeper.queue_waiting.notified();
    let direct_keeper = keeper.clone();
    let direct = tokio::spawn(async move {
        direct_keeper.answer(&create(&human(), "direct while repair holds queue", |_| {})).await.unwrap()
    });
    tokio::time::timeout(Duration::from_secs(5), queued).await.expect("direct request reached the queue");
    let invalid = keeper.invalid_request.notified();
    client.publish(subject::taskadm_human(&ants_test_support::human()), b"not JSON".to_vec().into()).await.unwrap();
    client.flush().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), invalid).await.expect("bus handled an invalid request");
    keeper.repair_queue_continue.notify_one();
    let answer = tokio::time::timeout(Duration::from_secs(3), direct).await.expect("direct answer stayed blocked");
    applied(Some(answer.unwrap()));
    let bus = create(&human(), "bus after direct answer", |_| {});
    assert!(request_within(&client, &bus, Duration::from_secs(3)).await.unwrap().is_some());
    service.abort();
    let _ = service.await;
}

#[tokio::test]
async fn a_slow_answer_does_not_repeat_the_periodic_repair() {
    use std::time::Duration;
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Arc::new(Keeper::open(&js, None).await.unwrap());
    let startup = keeper.repair_finished.notified();
    let service_keeper = keeper.clone();
    let (service_client, _) =
        crate::bus::connect(&server.url, None, None, &ants_test_support::human(), "service").await.unwrap();
    let service = tokio::spawn(async move { serve_requests(&service_client, &service_keeper).await.unwrap() });
    client.flush().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), startup).await.expect("startup repair finished");
    keeper.late_answer.store(true, std::sync::atomic::Ordering::SeqCst);
    let stored = keeper.late_answer_stored.notified();
    let request = create(&human(), "held answer behind repair", |_| {});
    let bus_client = client.clone();
    let bus = tokio::spawn(async move { request_within(&bus_client, &request, REPAIR * 3).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(5), stored).await.expect("answer stored and held state");

    tokio::time::pause();
    keeper.repair_race.store(true, std::sync::atomic::Ordering::SeqCst);
    let gated = keeper.repair_before_queue.notified();
    tokio::time::advance(REPAIR + Duration::from_secs(1)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(5), gated).await.expect("the next periodic repair reached its gate");
    // A third entry can reach the gate again if the old loop reused the stale wake.
    keeper.repair_race.store(true, std::sync::atomic::Ordering::SeqCst);
    let repeated = keeper.repair_before_queue.notified();
    let finished = keeper.repair_finished.notified();
    keeper.repair_continue.notify_one();
    tokio::time::timeout(Duration::from_secs(5), finished).await.expect("the next repair completed behind answer");
    let repeated = tokio::time::timeout(Duration::from_millis(300), repeated).await;
    keeper.repair_continue.notify_one();
    keeper.late_answer_continue.notify_one();
    assert!(repeated.is_err(), "the due repair repeated behind the held answer");
    assert!(bus.await.unwrap().is_some());
    service.abort();
    let _ = service.await;
}

#[tokio::test]
async fn a_duplicate_s_dependents_and_parents_follow_the_original_once_past_a_chain() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = Keeper::open(&js, None).await.unwrap();
    let stores = keeper.stores();
    let original = task_on(&keeper, "sq", "Port the fields").await;
    let parent = task_on(&keeper, "sq", "Sign-up").await;
    let dup = child_of(&keeper, &parent, "Port the fields again").await;
    let dependent = blocked_by(&keeper, "Ship the form", &dup).await;

    let close = duplicate(&human(), &dup, &original, |_| {});
    let first = answer(&keeper, &close).await;
    let (_, last) = applied(Some(first.clone()));
    assert_eq!(answer(&keeper, &close).await, first, "a repeat is answered as first");
    assert_eq!(answer(&Keeper::open(&js, None).await.unwrap(), &close).await, first, "to another keeper too");

    let closed = history(stores, &dup).await;
    assert_eq!((closed.task.state, closed.task.duplicate_of.as_ref()), (TaskState::Done, Some(&original)));
    assert_eq!(closed.task.pending_duplicate, None, "what the close left is settled");
    assert_eq!(closed.events.iter().filter(|(seq, _)| *seq == last).count(), 1);
    assert_eq!(count(stores, &dup, "closed").await, 1, "a repeat is stored once");
    assert_eq!(count(stores, &dup, "duplicate_settled").await, 1);
    let TaskChange::Closed { duplicate: terms, .. } = &closed.events.iter().find(|(s, _)| *s == last).unwrap().1.change
    else {
        panic!()
    };
    assert_eq!(terms.pending.as_ref().map(|p| p.moves.len()), Some(2), "the close carries its moves");

    let moved = history(stores, &dependent).await.task;
    assert_eq!(moved.deps, vec![blocks(&original)]);
    assert_eq!(count(stores, &dependent, "duplicate_dep_replaced").await, 1);
    assert!(history(stores, &parent).await.task.deps.contains(&blocks(&original)));
    assert_eq!(count(stores, &parent, "dependency_added").await, 1);

    // A close as a duplicate of the duplicate names the original it leads to.
    let again = task_on(&keeper, "sq", "Port the fields once more").await;
    applied(Some(answer(&keeper, &duplicate(&human(), &again, &dup, |_| {})).await));
    assert_eq!(history(stores, &again).await.task.duplicate_of, Some(original));
}

#[tokio::test]
async fn a_change_of_the_original_stored_first_makes_the_close_be_planned_again() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = Keeper::open(&js, None).await.unwrap();
    let stores = keeper.stores();
    let original = task_on(&keeper, "sq", "Port the fields").await;
    let dup = task_on(&keeper, "sq", "Port the fields again").await;
    let dependent = blocked_by(&keeper, "Ship the form", &dup).await;

    // The original now waits on the duplicate's dependent: moving the dependent onto it closes a cycle.
    keeper.rival(rival(stores, &original, TaskChange::DependencyAdded { dep: blocks(&dependent) }).await);
    let close = duplicate(&human(), &dup, &original, |_| {});
    let refusal = refused(answer(&keeper, &close).await);
    assert!(matches!(refusal, TaskRefusal::Cycle { .. }), "{refusal:?}");
    assert_eq!(history(stores, &original).await.task.deps, vec![blocks(&dependent)], "the rival's change is kept");
    assert_eq!(history(stores, &dup).await.task.state, TaskState::Open);
    assert_eq!(history(stores, &dependent).await.task.deps, vec![blocks(&dup)]);

    // A dependent the duplicate gained first follows the original as well.
    let other = task_on(&keeper, "sq", "Port the other fields").await;
    let dup2 = task_on(&keeper, "sq", "Port the other fields again").await;
    let late = task_on(&keeper, "sq", "Test the form").await;
    keeper.rival(rival(stores, &late, TaskChange::DependencyAdded { dep: blocks(&dup2) }).await);
    applied(Some(answer(&keeper, &duplicate(&human(), &dup2, &other, |_| {})).await));
    assert_eq!(history(stores, &late).await.task.deps, vec![blocks(&other)]);
}

#[tokio::test]
async fn a_refused_close_leaves_the_original_the_duplicate_and_their_marks_as_they_were() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let original = task_on(&keeper, "sq", "Port the fields").await;
    let dup = task_on(&keeper, "sq", "Port the fields again").await;
    // A child of the original blocked by the duplicate would be blocked by its own parent.
    let dependent = child_of(&keeper, &original, "Map the fields").await;
    applied(Some(
        answer(&keeper, &change(&human(), &dependent, TaskChange::DependencyAdded { dep: blocks(&dup) })).await,
    ));
    let (m, _) = milestone_applied(answer(&keeper, &ms(&human(), create_ms("Now", "sq", None))).await);
    let scope =
        |tasks: Vec<TaskId>, blocker| MilestoneOp::ScopeAdd { milestone: m.clone(), tasks, blocker, reason: None };
    milestone_applied(answer(&keeper, &ms(&human(), scope(vec![dup.clone()], true))).await);
    milestone_applied(answer(&keeper, &ms(&human(), scope(vec![original.clone()], false))).await);

    let before = futures::future::join_all([&original, &dup, &dependent].map(|t| history(stores, t))).await;
    let marks = records(stores, &m).await;
    let refusal = refused(answer(&keeper, &duplicate(&human(), &dup, &original, |_| {})).await);
    assert_eq!(refusal, TaskRefusal::Cycle { path: vec![original.clone(), dependent.clone(), original.clone()] });
    let after = futures::future::join_all([&original, &dup, &dependent].map(|t| history(stores, t))).await;
    assert_eq!(after, before, "no task's history or dependencies changed");
    assert_eq!(records(stores, &m).await, marks, "no mark moved");
}

#[tokio::test]
async fn a_keeper_stopped_after_the_close_leaves_its_moves_to_the_next_made_once() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = Keeper::open(&js, None).await.unwrap().with_reconcile_writes(1);
    let stores = keeper.stores();
    let original = task_on(&keeper, "sq", "Port the fields").await;
    let dup = task_on(&keeper, "sq", "Port the fields again").await;
    let dependents =
        [blocked_by(&keeper, "Ship the form", &dup).await, blocked_by(&keeper, "Test the form", &dup).await];
    let (m, _) = milestone_applied(answer(&keeper, &ms(&human(), create_ms("Now", "sq", None))).await);
    let scope = MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![dup.clone()], blocker: true, reason: None };
    milestone_applied(answer(&keeper, &ms(&human(), scope)).await);

    // The close is stored and one move made before the keeper stops.
    let close = duplicate(&human(), &dup, &original, |_| {});
    assert!(keeper.answer(&close).await.is_err(), "no answer on a half-made log");
    let held = history(stores, &dup).await.task;
    assert_eq!(held.state, TaskState::Done);
    assert!(held.pending_duplicate.is_some());
    let mut moved = Vec::new();
    for dependent in &dependents {
        moved.push(count(stores, dependent, "duplicate_dep_replaced").await);
    }
    moved.sort_unstable();
    assert_eq!(moved, vec![0, 1], "one dependent moved before the stop");

    // Two keepers settle the rest at once, each move made once, and answer the repeat as first.
    let (a, b) = (Keeper::open(&js, None).await.unwrap(), Keeper::open(&js, None).await.unwrap());
    let (first, second) = tokio::join!(answer(&a, &close), answer(&b, &close));
    assert_eq!(first, second);
    applied(Some(first));
    for dependent in &dependents {
        assert_eq!(history(stores, dependent).await.task.deps, vec![blocks(&original)]);
        assert_eq!(count(stores, dependent, "duplicate_dep_replaced").await, 1);
    }
    assert_eq!(count(stores, &dup, "duplicate_settled").await, 1);
    assert_eq!(history(stores, &dup).await.task.pending_duplicate, None);
    let resolved = records(stores, &m).await;
    let resolutions =
        resolved.iter().filter(|r| matches!(r.event.change, MilestoneChange::DuplicateResolved { .. })).count();
    assert_eq!(resolutions, 1, "the transfer is applied once");
    let scope = &resolved.last().unwrap().milestone.scope;
    assert!(!scope.contains_key(&dup) && scope[&original].is_blocker);
}

#[tokio::test]
async fn a_move_the_log_refuses_by_reconcile_is_recorded_skipped_on_the_settle() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = Keeper::open(&js, None).await.unwrap().with_reconcile_writes(0);
    let stores = keeper.stores();
    let original = task_on(&keeper, "sq", "Port the fields").await;
    let dup = task_on(&keeper, "sq", "Port the fields again").await;
    let dependent = blocked_by(&keeper, "Ship the form", &dup).await;

    // The close is stored with its move planned, none made before the keeper stops.
    let close = duplicate(&human(), &dup, &original, |_| {});
    assert!(keeper.answer(&close).await.is_err(), "no answer on a half-made log");
    assert!(history(stores, &dup).await.task.pending_duplicate.is_some());

    // The original then waits on the dependent: moving the dependent onto it closes a cycle.
    let put = rival(stores, &original, TaskChange::DependencyAdded { dep: blocks(&dependent) }).await;
    assert!(stores.tasks.update(&put.key, put.payload, put.key_last).await.unwrap());
    applied(Some(answer(&Keeper::open(&js, None).await.unwrap(), &close).await));

    assert_eq!(history(stores, &dependent).await.task.deps, vec![blocks(&dup)], "the refused move is not made");
    assert_eq!(count(stores, &dependent, "duplicate_dep_replaced").await, 0);
    let closed = history(stores, &dup).await;
    assert_eq!(closed.task.pending_duplicate, None, "the close is settled all the same");
    let settles: Vec<_> = closed
        .events
        .iter()
        .filter_map(|(_, e)| match &e.change {
            TaskChange::DuplicateSettled { skipped } => Some(skipped),
            _ => None,
        })
        .collect();
    let [skipped] = settles[..] else { panic!("one settle: {settles:?}") };
    let [SkippedMove { of: MovedKey::Task(of), refusal: TaskRefusal::Cycle { .. } }] = &skipped[..] else {
        panic!("{skipped:?}")
    };
    assert_eq!(of, &dependent);
}

/// Milestone "Now" of board sq holding `task`, a blocker as `blocker` says.
async fn scoped(keeper: &Keeper, task: &TaskId, blocker: bool) -> MilestoneId {
    let (m, _) = milestone_applied(answer(keeper, &ms(&human(), create_ms("Now", "sq", None))).await);
    let scope = MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![task.clone()], blocker, reason: None };
    milestone_applied(answer(keeper, &ms(&human(), scope)).await);
    m
}

#[tokio::test]
async fn the_original_in_the_duplicate_s_milestone_takes_its_blocker_mark() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let original = task_on(&keeper, "sq", "Port the fields").await;
    let dup = task_on(&keeper, "sq", "Port the fields again").await;
    let m = scoped(&keeper, &dup, true).await;
    let add =
        MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![original.clone()], blocker: false, reason: None };
    milestone_applied(answer(&keeper, &ms(&human(), add)).await);

    applied(Some(answer(&keeper, &duplicate(&human(), &dup, &original, |_| {})).await));
    let resolved = milestone(stores, &m).await.milestone;
    assert!(!resolved.scope.contains_key(&dup));
    assert!(resolved.scope[&original].is_blocker);
    let resolution = &resolved.duplicates[&dup];
    assert!((resolution.was_blocker, resolution.original_joined) == (true, false));
}

#[tokio::test]
async fn the_original_joins_the_duplicate_s_milestone_from_a_board_taking_part() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let original = task_on(&keeper, "sq", "Port the fields").await;
    let dup = task_on(&keeper, "sq", "Port the fields again").await;
    let m = scoped(&keeper, &dup, false).await;

    applied(Some(answer(&keeper, &duplicate(&human(), &dup, &original, |_| {})).await));
    let resolved = milestone(stores, &m).await.milestone;
    assert!(!resolved.scope.contains_key(&dup));
    assert!(!resolved.scope[&original].is_blocker);
    assert!(resolved.duplicates[&dup].original_joined);
}

#[tokio::test]
async fn a_duplicate_leaves_a_milestone_its_original_takes_no_part_in_only_under_a_preview() {
    let Some(server) = NatsServer::start() else { return };
    let js = two_boards(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let original = task_on(&keeper, "hb", "Port the fields").await;
    let dup = task_on(&keeper, "sq", "Port the fields again").await;
    let m = scoped(&keeper, &dup, false).await;

    let marks = records(stores, &m).await;
    let refusal = refused(answer(&keeper, &duplicate(&human(), &dup, &original, |_| {})).await);
    assert_eq!(refusal, TaskRefusal::RemovalPreviewRequired { milestone: m.clone() });
    assert_eq!(history(stores, &dup).await.task.state, TaskState::Open);
    assert_eq!(records(stores, &m).await, marks);

    let digest = preview_digest(stores, &m, &dup).await;
    let close = duplicate(&human(), &dup, &original, |terms| terms.removal_preview_digest = Some(digest));
    applied(Some(answer(&keeper, &close).await));
    let removed = milestone(stores, &m).await;
    assert!(matches!(removed.event.change, MilestoneChange::TasksRemoved { .. }), "{:?}", removed.event.change);
    assert!(!removed.milestone.scope.contains_key(&dup));
    assert!(!removed.milestone.scope.contains_key(&original));
    assert_eq!(history(stores, &dup).await.task.duplicate_of, Some(original));
}
