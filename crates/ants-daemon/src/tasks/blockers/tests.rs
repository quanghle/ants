//! The board blockers read their actual milestone and focus records alongside the task log.

use ants_client::blockers::BlockerKind;
use ants_proto::{
    BoardPrefix, DepKind, Dependency, FocusChange, FocusEvent, Milestone, MilestoneChange, MilestoneEvent,
    TASKS_BUCKET, Task, TaskChange, TaskDraft, TaskEvent, TaskRecord,
};
use ants_test_support::{NatsServer, user};
use serde::Serialize;

use super::*;

async fn put(js: &async_nats::jetstream::Context, key: &str, value: &impl Serialize) {
    js.publish(ants_proto::subject::kv(TASKS_BUCKET, key), serde_json::to_vec(value).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
}

#[tokio::test]
async fn latest_milestone_and_focus_records_report_and_clear_a_manual_review() {
    let Some(server) = NatsServer::start() else { return };
    let (_, js) = crate::tasks::tests::connect(&server).await;
    crate::tasks::tests::with_log(&js).await;
    let stores = Stores::open(&js, None).await.unwrap();
    assert!(policy(&stores).await.unwrap().milestones.is_empty());
    assert!(all_tasks(&stores).await.unwrap().is_empty());
    let board: BoardPrefix = "sq".parse().unwrap();
    let id = "sq-focus".parse::<TaskId>().unwrap();
    let held = "sq-held".parse::<TaskId>().unwrap();
    let m = "ms-abc".parse::<MilestoneId>().unwrap();
    let now = Utc::now();
    let event = |change| MilestoneEvent { milestone: m.clone(), by: user("alice"), at: now, request: None, change };
    let created = event(MilestoneChange::Created {
        name: "Focus".into(),
        owner_board: board.clone(),
        release_version: None,
        local_owner: user("alice"),
    });
    let mut milestone = Milestone::created(&created, 1).unwrap();
    for (seq, change) in [
        (2, MilestoneChange::Activated { reason: None }),
        (3, MilestoneChange::ScopeAdded { tasks: vec![id.clone()], blocker: false, reason: None }),
    ] {
        let event = event(change);
        milestone.apply(&event, seq).unwrap();
        put(&js, &m.key(), &MilestoneRecord { event, milestone: milestone.clone(), pending: vec![] }).await;
    }
    let change = FocusChange::FocusSet { board: board.clone(), milestone: Some(m.clone()), reason: "focus".into() };
    let mut table = ants_proto::FocusTable::default();
    let focus_event = FocusEvent { by: user("alice"), at: now, request: None, change };
    table.apply(&focus_event, 4);
    put(&js, FOCUS_KEY, &FocusRecord { event: focus_event, table }).await;
    for (id, dep) in [(&id, None), (&held, Some(id.clone()))] {
        let mut draft = TaskDraft::new(format!("Task {id}"), 2);
        if let Some(on) = dep {
            draft.deps.push(Dependency { kind: DepKind::DiscoveredFrom, on });
        }
        let event = TaskEvent {
            task: id.clone(),
            by: user("alice"),
            at: now,
            fence: None,
            request: None,
            change: TaskChange::Created { draft },
        };
        let task = Task::apply(None, &event).unwrap();
        put(&js, &id.key(), &TaskRecord { event, task }).await;
    }
    let set = all_tasks(&stores).await.unwrap();
    assert_eq!(set.len(), 2);
    let snapshot = policy(&stores).await.unwrap();
    assert_eq!(snapshot.milestones[0].id, m);
    assert_eq!(snapshot.focus.focus(&board), Some(&m));
    let found = ants_client::blockers::focus::holds(&set, &snapshot, now);
    assert_eq!(found.len(), 1);
    assert_eq!((&found[0].focused, &found[0].held), (&id, &held));
    assert_eq!(found[0].action, "`ants milestone scope-add ms-abc sq-held`");
    let board = Board {
        prefix: board,
        title: "SQ".into(),
        description: None,
        team: user("squid"),
        owner: user("alice"),
        created_by: user("alice"),
        created_at: now,
        paused: None,
        reviews: vec![],
        channel: None,
    };
    let stored = set.tasks().map(|t| StoredTask { task: t.clone(), last: 1 }).collect::<Vec<_>>();
    let read = Read {
        boards: &[board],
        tasks: &stored,
        set: &set,
        unreadable: &[],
        colony: None,
        forge: Forge::None,
        reviews: None,
    };
    let found = derive(&stores, read, Some(&held)).await;
    assert_eq!(found.naming(&held).len(), 1);
    assert_eq!(found.naming(&held)[0].kind, BlockerKind::FocusHold);
    let change = MilestoneChange::ScopeAdded { tasks: vec![held.clone()], blocker: false, reason: None };
    let event = event(change);
    milestone.apply(&event, 5).unwrap();
    put(&js, &m.key(), &MilestoneRecord { event, milestone, pending: vec![] }).await;
    assert!(ants_client::blockers::focus::holds(&set, &policy(&stores).await.unwrap(), now).is_empty());
}
