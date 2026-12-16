//! Recoverable assignments: the mark set and cleared with an assignment, refused off an ant or on a review or a
//! decision, and the move back to the pool once, refused under a live attempt or without the mark, and made only by
//! the board's leads.

use super::*;

fn assigned(to: Assignee, recoverable: bool) -> TaskChange {
    TaskChange::Assigned { to: Some(to), recoverable }
}

fn recovered() -> TaskChange {
    TaskChange::Recovered { reason: "dev-b is paused".into() }
}

fn marked() -> Task {
    let open = task("sq-a", "alice", 1, 1, None);
    Task::apply(Some(&open), &event("sq-a", "alice", 2, assigned(ant("dev-b"), true))).unwrap()
}

#[test]
fn an_assignment_marks_or_clears_the_mark_and_only_an_ant_s_holds_it() {
    let task = marked();
    assert!(task.recoverable);
    let again = Task::apply(Some(&task), &event("sq-a", "alice", 3, assigned(ant("dev-b"), false))).unwrap();
    assert!(!again.recoverable, "an assignment without the mark pins it");
    let team = assigned(Assignee::Team { team: p("backend") }, true);
    assert!(matches!(Task::apply(Some(&task), &event("sq-a", "alice", 3, team)), Err(TaskRefusal::Invalid { .. })));
    let human = assigned(Assignee::Human { human: p("bob") }, true);
    assert!(matches!(Task::apply(Some(&task), &event("sq-a", "alice", 3, human)), Err(TaskRefusal::Invalid { .. })));
    for kind in [TaskKind::Review, TaskKind::Decision] {
        let draft = TaskDraft { kind, assignee: Some(ant("dev-b")), recoverable: true, ..TaskDraft::new("Rule", 1) };
        assert!(matches!(draft.task(tid("sq-b"), &p("alice"), at(1)), Err(TaskRefusal::Invalid { .. })), "{kind:?}");
    }
    let draft = TaskDraft { assignee: Some(ant("dev-b")), recoverable: true, ..TaskDraft::new("Port", 1) };
    assert!(draft.task(tid("sq-b"), &p("alice"), at(1)).unwrap().recoverable, "marked at creation");
    let release = TaskChange::Released { reason: "not mine".into(), to: Some(ant("dev-a")) };
    assert!(!Task::apply(Some(&task), &event("sq-a", "dev-b", 3, release)).unwrap().recoverable);
}

#[test]
fn a_recoverable_task_goes_back_to_the_pool_once() {
    let task = marked();
    let moved = Task::apply(Some(&task), &event("sq-a", "dev-a", 3, recovered())).unwrap();
    assert_eq!(moved.assignee, None, "in the board's pool");
    assert!(!moved.recoverable, "the mark is spent");
    assert_eq!(moved.state, TaskState::Open);
    assert_eq!(moved.reason.as_deref(), Some("dev-b is paused"));
    let twice = Task::apply(Some(&moved), &event("sq-a", "dev-a", 4, recovered()));
    assert!(matches!(twice, Err(TaskRefusal::WrongState { .. })), "once");
    let pinned = task_pinned();
    let refused = Task::apply(Some(&pinned), &event("sq-a", "dev-a", 3, recovered()));
    assert!(matches!(refused, Err(TaskRefusal::WrongState { .. })), "a pinned assignment stays");
}

fn task_pinned() -> Task {
    task("sq-a", "alice", 1, 1, Some(ant("dev-b")))
}

#[test]
fn the_ant_s_own_start_keeps_it() {
    let start = TaskChange::AttemptStarted {
        ant: p("dev-b"),
        thread: thread(),
        machine: machine(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let active = Task::apply(Some(&marked()), &event("sq-a", "dev-b", 3, start)).unwrap();
    let refused = Task::apply(Some(&active), &event("sq-a", "dev-a", 4, recovered()));
    assert!(matches!(refused, Err(TaskRefusal::WrongState { .. })), "no live attempt is taken");
    let stalled = Task::apply(
        Some(&marked()),
        &event("sq-a", "dev-a", 3, TaskChange::Stalled { reason: "x".into(), focus_seq: None }),
    );
    let refused = Task::apply(Some(&stalled.unwrap()), &event("sq-a", "dev-a", 4, recovered()));
    assert!(matches!(refused, Err(TaskRefusal::WrongState { .. })), "a stall is the lead's");
}

#[test]
fn only_the_board_s_leads_move_it_and_whoever_assigns_marks_it() {
    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let task = marked();
    assert!(rights.may_change(&Requester::Ant(p("dev-a")), &task, &recovered()).is_ok(), "the board's lead");
    assert!(rights.may_change(&Requester::Ant(p("boss")), &task, &recovered()).is_ok(), "a lead above");
    for ant in ["dev-b", "dev-c"] {
        let refused = rights.may_change(&Requester::Ant(p(ant)), &task, &recovered());
        assert!(matches!(refused, Err(TaskRefusal::NotAllowed { .. })), "{ant}");
    }
    let request = super::task("sq-b", "dev-c", 1, 1, None);
    let mark = assigned(ant("dev-b"), true);
    assert!(rights.may_change(&Requester::Ant(p("dev-c")), &request, &mark).is_ok(), "its creator assigns");
    let refused = rights.may_change(&Requester::Ant(p("dev-b")), &task, &mark);
    assert!(matches!(refused, Err(TaskRefusal::NotAllowed { .. })), "its assignee does not mark its own");
}
