//! Tests of the blocked work `task show` and `task why` list for a task: a wait cycle and an unserved worker naming it,
//! each with its task, owner, cause, elapsed time and next safe action; a task of untrusted origin named by id alone; a
//! failed read listed as a detector that could not judge; nothing listed for a task no blocker names.

use std::collections::{BTreeMap, BTreeSet};

use ants_client::blockers::{Clock, Sources, derive};
use ants_proto::{
    Assignee, Board, DepKind, Dependency, DueReason, Task, TaskChange, TaskDraft, TaskDue, TaskEvent, TaskId, TaskSet,
    Team, TeamDirectory, UserId, WaitKind, WaitSpec,
};
use chrono::{DateTime, TimeDelta, Utc};

use super::lines;

fn at(minute: i64) -> DateTime<Utc> {
    "2026-12-01T12:00:00Z".parse::<DateTime<Utc>>().unwrap() + TimeDelta::minutes(minute)
}

fn user(name: &str) -> UserId {
    name.parse().unwrap()
}

fn tid(id: &str) -> TaskId {
    id.parse().unwrap()
}

/// Task `id`, assigned to `ant`, blocked by `on`.
fn task(id: &str, ant: Option<&str>, on: Option<&str>) -> Task {
    let deps = on.into_iter().map(|on| Dependency { kind: DepKind::Blocks, on: tid(on) }).collect();
    let assignee = ant.map(|ant| Assignee::Ant { ant: user(ant) });
    let draft = TaskDraft { deps, assignee, ..TaskDraft::new(format!("Secret title of {id}"), 2) };
    draft.task(tid(id), &user("alice"), at(0)).unwrap()
}

/// Task `id`, its attempt by `ant` parked on a wait on task `on`.
fn parked(id: &str, ant: &str, on: &str) -> Task {
    let event = |minute, change| TaskEvent {
        task: tid(id),
        by: user("alice"),
        at: at(minute),
        fence: None,
        request: None,
        change,
    };
    let draft = TaskDraft {
        assignee: Some(Assignee::Ant { ant: user(ant) }),
        ..TaskDraft::new(format!("Secret title of {id}"), 2)
    };
    let start = TaskChange::AttemptStarted {
        ant: user(ant),
        thread: "019a7d2c-0000-7000-8000-000000000001".parse().unwrap(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let wait = WaitSpec { review_target: None, kind: WaitKind::Task, on: Some(on.to_owned()), deadline: at(600) };
    let mut set = event(1, TaskChange::WaitSet { wait });
    set.fence = Some(2);
    let history = [(1, event(0, TaskChange::Created { draft })), (2, event(0, start)), (3, set)];
    Task::fold(history.iter().map(|(seq, event)| (*seq, event))).unwrap().unwrap()
}

fn board() -> Board {
    Board {
        prefix: "sq".parse().unwrap(),
        title: "Squid".to_owned(),
        description: None,
        team: user("squid"),
        owner: user("alice"),
        created_by: user("alice"),
        created_at: at(0),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    }
}

fn directory() -> TeamDirectory {
    let mut directory = TeamDirectory::default();
    let mut squid = Team::new(user("squid"), user("zelda"), user("alice"));
    squid.members.push(user("dev-a"));
    directory.create(squid, None).unwrap();
    directory
}

/// sq-a waits on sq-b, which sq-a blocks, sq-b of untrusted origin; sq-c is ready and due to dev-a, which no daemon serves;
/// sq-d is blocked by nothing open.
fn set() -> TaskSet {
    let mut untrusted = task("sq-b", None, Some("sq-a"));
    untrusted.untrusted = true;
    TaskSet::new([
        parked("sq-a", "dev-b", "sq-b"),
        untrusted,
        task("sq-c", Some("dev-a"), None),
        task("sq-d", None, None),
    ])
}

fn due(id: &str) -> TaskDue {
    TaskDue {
        task: tid(id),
        holder: Assignee::Ant { ant: user("dev-a") },
        reason: DueReason::Ready,
        priority: 2,
        created_at: at(0),
        kind: Default::default(),
        area: None,
        thread: None,
        since: at(10),
        fence: None,
        wait: None,
        dispatch_rank: 0,
        focus_seq: 0,
    }
}

fn found(directory: Option<&TeamDirectory>) -> ants_client::blockers::Blockers {
    let set = set();
    derive(&Sources {
        boards: &[board()],
        set: &set,
        unreadable_boards: &[],
        histories: &BTreeMap::new(),
        directory,
        colony: Some(&[]),
        queue: &[due("sq-c")],
        failed_holders: &BTreeSet::new(),
        policy: None,
        policy_error: None,
        forge: ants_client::blockers::Forge::None,
        reviews: None,
        now: at(130),
        clock: Clock::Server,
    })
}

#[test]
fn a_wait_cycle_names_both_tasks_the_untrusted_by_id_alone() {
    let directory = directory();
    let found = found(Some(&directory));
    for id in ["sq-a", "sq-b"] {
        let lines = lines(&found, &tid(id));
        assert_eq!(lines[0], "blockers:", "{lines:?}");
        let cycle = lines.iter().find(|l| l.starts_with("- wait cycle: task sq-a")).expect("the cycle");
        for part in [
            "board sq, team squid, lead zelda, assignee dev-b",
            "with sq-b",
            "sq-a -> sq-b -> sq-a",
            "Next safe action: ",
        ] {
            assert!(cycle.contains(part), "{part} missing from {cycle}");
        }
        assert!(cycle.contains("for an unknown time"), "no history, no elapsed time: {cycle}");
        assert!(!lines.iter().any(|l| l.contains("Secret title")), "titles are never listed: {lines:?}");
    }
}

#[test]
fn an_unserved_worker_names_its_task_owner_cause_and_elapsed_time() {
    let directory = directory();
    let lines = lines(&found(Some(&directory)), &tid("sq-c"));
    assert_eq!(lines.len(), 2, "{lines:?}");
    let worker = &lines[1];
    assert!(
        worker.starts_with("- unserved worker: task sq-c (board sq, team squid, lead zelda, assignee "),
        "{worker}"
    );
    assert!(worker.contains(") for 2h: dev-a is "), "elapsed since the entry was due: {worker}");
    assert!(worker.contains("Next safe action: Start the daemon serving dev-a"), "{worker}");
}

#[test]
fn a_failed_read_is_a_detector_that_could_not_judge() {
    let lines = lines(&found(None), &tid("sq-d"));
    assert_eq!(lines[0], "blockers: none found", "{lines:?}");
    assert!(lines[1..].iter().all(|l| l.contains(": unknown, not judged: the team directory")), "{lines:?}");
    assert_eq!(lines.len(), 3, "both detectors reading the directory: {lines:?}");
}

#[test]
fn a_task_no_blocker_names_lists_nothing() {
    let directory = directory();
    assert!(lines(&found(Some(&directory)), &tid("sq-d")).is_empty());
}
