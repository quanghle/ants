//! The trail rule of an attempt: set at its start, `task_done` done under it refused until a trail run is linked or
//! the attempt records a `no_trail` reason (kept on the attempt, marked untrusted for a task of untrusted origin, and
//! only while the rule is unmet), failed and a human's close never refused, the runs linked under the live attempt's fence by its ant alone, once each and at
//! most [`MAX_TRAIL_RUNS`], and a task's `no_trail` flag set at its creation or by an edit.

use super::*;

/// Task `sq-a` assigned to dev-b, of untrusted origin when `untrusted` (accepted), with dev-b's attempt of fence 12
/// live under `trails`.
fn attempted(trails: AttemptTrails, untrusted: bool) -> Task {
    let draft = TaskDraft { assignee: Some(ant("dev-b")), untrusted: false, ..TaskDraft::new("Port the tabs", 1) };
    let mut task = draft.task(tid("sq-a"), &p("dev-a"), at(1)).unwrap();
    task.untrusted = untrusted;
    let start = TaskChange::AttemptStarted {
        ant: p("dev-b"),
        thread: thread(),
        machine: machine(),
        trails,
        channel: None,
        focus_seq: None,
    };
    let mut task = Task::apply(Some(&task), &event("sq-a", "dev-b", 2, start)).unwrap();
    task.attempt.as_mut().unwrap().fence = 12;
    task
}

fn under(change: TaskChange, fence: Option<u64>) -> TaskEvent {
    TaskEvent { fence, ..event("sq-a", "dev-b", 5, change) }
}

fn close(resolution: Resolution) -> TaskChange {
    TaskChange::closed(resolution, "ported", None)
}

fn skip(reason: &str) -> TaskChange {
    TaskChange::AttemptNoTrail { reason: reason.to_owned() }
}

fn linked(task: &Task, n: u8) -> Result<Task, TaskRefusal> {
    Task::apply(Some(task), &under(TaskChange::AttemptTrailRun { run: run(n) }, Some(12)))
}

#[test]
fn done_under_an_attempt_needing_a_trail_is_refused_until_a_run_is_linked_or_a_reason_recorded() {
    let task = attempted(AttemptTrails::Required, false);
    assert_eq!(task.attempt.as_ref().unwrap().trails, AttemptTrails::Required, "the rule is kept from the start");
    let refused = Task::apply(Some(&task), &under(close(Resolution::Done), Some(12)));
    assert_eq!(refused, Err(TaskRefusal::TrailNeeded { task: tid("sq-a") }));
    let said = refused.unwrap_err().to_string();
    assert!(said.contains("find_trails") && said.contains("run_trail") && said.contains("no_trail"), "{said}");

    let ran = linked(&task, 1).unwrap();
    let done = Task::apply(Some(&ran), &under(close(Resolution::Done), Some(12))).unwrap();
    assert_eq!(done.state, TaskState::Done);
    assert_eq!(done.attempt.as_ref().unwrap().trail_runs, vec![run(1)], "the ended attempt keeps its runs");

    let skipped = Task::apply(Some(&task), &under(skip("a one-line typo"), Some(12))).unwrap();
    let kept = skipped.attempt.as_ref().unwrap().no_trail.clone().unwrap();
    assert_eq!((kept.reason.as_str(), kept.untrusted), ("a one-line typo", false));
    let done = Task::apply(Some(&skipped), &under(close(Resolution::Done), Some(12))).unwrap();
    assert_eq!(done.state, TaskState::Done);
}

#[test]
fn failed_a_human_s_close_and_an_exempt_attempt_are_never_refused_for_want_of_a_trail() {
    let task = attempted(AttemptTrails::Required, false);
    let failed = Task::apply(Some(&task), &under(close(Resolution::Failed), Some(12))).unwrap();
    assert_eq!(failed.state, TaskState::Failed);
    let by_human = TaskEvent { by: p("alice"), ..under(close(Resolution::Done), None) };
    assert_eq!(Task::apply(Some(&task), &by_human).unwrap().state, TaskState::Done, "a close under no attempt");
    for by in [TrailExemption::Kind, TrailExemption::Task, TrailExemption::Ant, TrailExemption::Colony] {
        let exempt = attempted(AttemptTrails::Exempt { by }, false);
        let done = Task::apply(Some(&exempt), &under(close(Resolution::Done), Some(12))).unwrap();
        assert_eq!(done.state, TaskState::Done, "{by:?}");
    }
}

#[test]
fn a_reason_for_no_trail_is_one_an_unmet_live_attempt_gives_within_bounds_marked_untrusted_on_an_untrusted_task() {
    let task = attempted(AttemptTrails::Required, true);
    let skipped = Task::apply(Some(&task), &under(skip("no saved trail serves"), Some(12))).unwrap();
    assert!(skipped.attempt.as_ref().unwrap().no_trail.as_ref().unwrap().untrusted, "the skip is marked untrusted");

    let invalid = |task: &Task, change, fence| {
        matches!(Task::apply(Some(task), &under(change, fence)), Err(TaskRefusal::Invalid { .. }))
    };
    assert!(invalid(&task, skip("  "), Some(12)), "a reason is needed");
    let long = "x".repeat(MAX_NO_TRAIL + 1);
    assert!(invalid(&task, skip(&long), Some(12)), "at most {MAX_NO_TRAIL} characters");
    assert!(!invalid(&task, skip(&long[1..]), Some(12)));
    assert!(invalid(&task, skip("why"), None), "no attempt gives it");
    assert!(invalid(&skipped, skip("again"), Some(12)), "the rule is met already");
    assert!(invalid(&linked(&task, 1).unwrap(), skip("why"), Some(12)), "a run is linked already");
}

#[test]
fn trail_runs_are_linked_under_the_live_attempt_by_its_ant_once_each_up_to_the_cap() {
    let task = attempted(AttemptTrails::Required, false);
    let once = linked(&task, 1).unwrap();
    assert!(matches!(linked(&once, 1), Err(TaskRefusal::Invalid { .. })), "a run is linked once");
    let unfenced = Task::apply(Some(&task), &under(TaskChange::AttemptTrailRun { run: run(1) }, None));
    assert!(matches!(unfenced, Err(TaskRefusal::Invalid { .. })), "a change of the live attempt names its fence");
    let stale = Task::apply(Some(&task), &under(TaskChange::AttemptTrailRun { run: run(1) }, Some(11)));
    assert!(matches!(stale, Err(TaskRefusal::Stale { .. })));

    let mut full = task.clone();
    for n in 0..u8::try_from(MAX_TRAIL_RUNS + 3).unwrap() {
        full = linked(&full, n).unwrap();
    }
    let runs = &full.attempt.as_ref().unwrap().trail_runs;
    assert_eq!((runs.len(), runs.first()), (MAX_TRAIL_RUNS, Some(&run(0))), "the first ones are kept");

    let (board, directory) = (board(), forest());
    let rights = Rights { board: &board, directory: &directory };
    let link = TaskChange::AttemptTrailRun { run: run(1) };
    assert!(rights.may_change(&Requester::Ant(p("dev-b")), &task, &link).is_ok(), "the attempt's ant");
    let lead = rights.may_change(&Requester::Ant(p("dev-a")), &task, &link);
    assert!(matches!(lead, Err(TaskRefusal::NotAllowed { .. })), "not even the lead");
}

#[test]
fn a_task_s_no_trail_flag_is_set_at_its_creation_or_by_an_edit() {
    let draft = TaskDraft { no_trail: true, ..TaskDraft::new("Rename a field", 2) };
    let task = draft.task(tid("sq-b"), &p("dev-a"), at(1)).unwrap();
    assert!(task.no_trail);
    let edit = TaskChange::Edited { title: None, body: None, acceptance: None, kind: None, no_trail: Some(false) };
    assert!(!Task::apply(Some(&task), &event("sq-b", "dev-a", 2, edit)).unwrap().no_trail);
}
