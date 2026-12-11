//! The ready rule: open and not deferred, no open or missing blocker, no open child; only blocks and parent-child
//! dependencies gate; one order for every reader; every reason named; and cycles refused at write time.

use super::*;

fn with_dep(mut task: Task, kind: DepKind, on: &str) -> Task {
    task.deps.push(Dependency { kind, on: tid(on) });
    task
}

fn closed(mut task: Task, state: TaskState) -> Task {
    task.state = state;
    task
}

#[test]
fn ready_tasks_come_by_priority_then_age_then_id() {
    let set = TaskSet::new([
        task("sq-c", "alice", 5, 1, None),
        task("sq-b", "alice", 3, 2, None),
        task("sq-a", "alice", 5, 1, None),
        task("sq-d", "alice", 1, 1, None),
        task("sq-e", "alice", 0, 0, None),
    ]);
    let order: Vec<&str> = set.ready(at(10)).iter().map(|t| t.id.as_str()).collect();
    assert_eq!(order, ["sq-e", "sq-d", "sq-a", "sq-c", "sq-b"]);
}

#[test]
fn only_blocks_and_parent_child_gate_and_a_closed_task_blocks_nothing() {
    let blocker = task("sq-b", "alice", 1, 2, None);
    let set = TaskSet::new([
        with_dep(task("sq-a", "alice", 1, 2, None), DepKind::Blocks, "sq-b"),
        with_dep(task("sq-r", "alice", 1, 2, None), DepKind::Related, "sq-b"),
        with_dep(task("sq-f", "alice", 1, 2, None), DepKind::DiscoveredFrom, "sq-b"),
        blocker.clone(),
    ]);
    let a = set.get(&tid("sq-a")).unwrap();
    assert_eq!(set.why(a, at(10)), [NotReady::BlockedBy { task: tid("sq-b"), state: TaskState::Open }]);
    assert!(set.is_ready(set.get(&tid("sq-r")).unwrap(), at(10)));
    assert!(set.is_ready(set.get(&tid("sq-f")).unwrap(), at(10)));
    for state in [TaskState::Done, TaskState::Failed] {
        let mut set = set.clone();
        set.insert(closed(blocker.clone(), state));
        assert!(set.is_ready(set.get(&tid("sq-a")).unwrap(), at(10)), "a {} blocker", state.as_str());
    }
    let blocks: Vec<&str> = set.dependents(&tid("sq-b"), DepKind::Blocks).iter().map(|t| t.id.as_str()).collect();
    assert_eq!(blocks, ["sq-a"]);
    let related: Vec<&str> = set.dependents(&tid("sq-b"), DepKind::Related).iter().map(|t| t.id.as_str()).collect();
    assert_eq!(related, ["sq-r"]);
    let mut missing = set.clone();
    missing.insert(with_dep(task("sq-m", "alice", 1, 2, None), DepKind::Blocks, "sq-zz"));
    let m = missing.get(&tid("sq-m")).unwrap();
    assert_eq!(missing.why(m, at(10)), [NotReady::MissingBlocker { task: tid("sq-zz") }]);
}

#[test]
fn a_parent_waits_for_its_open_children_dotted_or_named() {
    let mut set = TaskSet::new([
        task("sq-p", "alice", 1, 1, None),
        task("sq-p.1", "alice", 2, 1, None),
        with_dep(task("sq-q", "alice", 2, 1, None), DepKind::ParentChild, "sq-p"),
    ]);
    let parent = set.get(&tid("sq-p")).unwrap().clone();
    assert_eq!(
        set.why(&parent, at(10)),
        [
            NotReady::OpenChild { task: tid("sq-p.1"), state: TaskState::Open },
            NotReady::OpenChild { task: tid("sq-q"), state: TaskState::Open },
        ]
    );
    let children: Vec<&str> = set.children(&tid("sq-p")).map(TaskId::as_str).collect();
    assert_eq!(children, ["sq-p.1", "sq-q"]);
    set.insert(closed(task("sq-p.1", "alice", 2, 1, None), TaskState::Done));
    set.insert(task("sq-q", "alice", 2, 1, None));
    assert!(set.is_ready(&parent, at(10)), "one child done, the other no longer its child");
    let order: Vec<&str> = set.ready(at(10)).iter().map(|t| t.id.as_str()).collect();
    assert_eq!(order, ["sq-p", "sq-q"]);
}

#[test]
fn why_names_every_reason_a_task_is_not_ready() {
    let mut active = with_dep(task("sq-a", "alice", 1, 1, None), DepKind::Blocks, "sq-b");
    active.state = TaskState::Active;
    let mut deferred = task("sq-d", "alice", 1, 1, None);
    deferred.state = TaskState::Deferred;
    deferred.defer_until = Some(at(30));
    let set = TaskSet::new([
        active.clone(),
        task("sq-b", "alice", 1, 1, None),
        task("sq-a.1", "alice", 1, 1, None),
        deferred.clone(),
    ]);
    assert_eq!(
        set.why(&active, at(10)),
        [
            NotReady::State { state: TaskState::Active },
            NotReady::BlockedBy { task: tid("sq-b"), state: TaskState::Open },
            NotReady::OpenChild { task: tid("sq-a.1"), state: TaskState::Open },
        ]
    );
    assert_eq!(set.why(&deferred, at(10)), [NotReady::Deferred { until: at(30) }]);
    assert!(set.is_ready(&deferred, at(30)), "deferred to a time that came");
    let reasons: Vec<String> = set.why(&active, at(10)).iter().map(ToString::to_string).collect();
    assert_eq!(reasons, ["it is active", "sq-b blocks it (open)", "its child sq-a.1 is open"]);
}

#[test]
fn a_cycle_of_blocks_and_parents_is_refused_at_write_time() {
    let set = TaskSet::new([
        with_dep(task("sq-a", "alice", 1, 1, None), DepKind::Blocks, "sq-b"),
        with_dep(task("sq-b", "alice", 1, 1, None), DepKind::Blocks, "sq-c"),
        task("sq-c", "alice", 1, 1, None),
        task("sq-p", "alice", 1, 1, None),
        task("sq-p.1", "alice", 1, 1, None),
    ]);
    let looped = with_dep(task("sq-c", "alice", 1, 1, None), DepKind::Blocks, "sq-a");
    assert_eq!(
        set.check_write(&looped),
        Err(TaskRefusal::Cycle { path: vec![tid("sq-c"), tid("sq-a"), tid("sq-b"), tid("sq-c")] })
    );
    let related = with_dep(task("sq-c", "alice", 1, 1, None), DepKind::Related, "sq-a");
    assert_eq!(set.check_write(&related), Ok(()), "only gating dependencies make cycles");
    // A child blocked by its own parent: the parent waits for the child, which waits for the parent.
    let child = with_dep(task("sq-p.1", "alice", 1, 1, None), DepKind::Blocks, "sq-p");
    assert_eq!(
        set.check_write(&child),
        Err(TaskRefusal::Cycle { path: vec![tid("sq-p.1"), tid("sq-p"), tid("sq-p.1")] })
    );
    let adopted = with_dep(task("sq-p", "alice", 1, 1, None), DepKind::ParentChild, "sq-p.1");
    assert!(matches!(set.check_write(&adopted), Err(TaskRefusal::Cycle { .. })), "a parent made its child's child");
    assert_eq!(
        set.check_write(&with_dep(task("sq-c", "alice", 1, 1, None), DepKind::Blocks, "sq-zz")),
        Err(TaskRefusal::NoSuchTask { task: tid("sq-zz") })
    );
    assert_eq!(
        set.check_write(&task("sq-q.1", "alice", 1, 1, None)),
        Err(TaskRefusal::NoSuchTask { task: tid("sq-q") })
    );
    assert_eq!(set.check_write(&task("sq-p.2", "alice", 1, 1, None)), Ok(()));
}
