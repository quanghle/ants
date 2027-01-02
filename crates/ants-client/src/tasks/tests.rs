//! Tests of how a reader takes the tasks from the stores: a task's history and its last record, a board's tasks with
//! those it cannot read, the boards, and what is due in the order a daemon takes it up, what is held after it.

use ants_proto::{Assignee, BoardPrefix, DueReason, TaskChange, TaskDraft, TaskEvent, TaskRecord};
use chrono::{DateTime, Utc};

use super::*;
use crate::p;

fn at(minute: u32) -> DateTime<Utc> {
    format!("2026-12-01T12:{minute:02}:00Z").parse().unwrap()
}

fn tid(s: &str) -> TaskId {
    s.parse().unwrap()
}

/// The record of `change` of task `id` at minute `minute`, after `prev`.
fn record(prev: Option<&ants_proto::Task>, id: &str, minute: u32, change: TaskChange) -> TaskRecord {
    let event = TaskEvent { task: tid(id), by: p("alice"), at: at(minute), fence: None, request: None, change };
    TaskRecord { task: ants_proto::Task::apply(prev, &event).unwrap(), event }
}

fn message(seq: u64, key: &str, value: Option<Vec<u8>>) -> KeyMessage {
    KeyMessage { seq, key: key.to_owned(), value }
}

fn stored(seq: u64, record: &TaskRecord) -> KeyMessage {
    message(seq, &record.task.id.key(), Some(serde_json::to_vec(record).unwrap()))
}

#[test]
fn history_lines_share_event_rendering_and_answered_for_with_the_cli() {
    use ants_proto::{Link, WaitKind, WaitSpec};
    let created = record(None, "sq-a", 1, TaskChange::Created { draft: TaskDraft::new("A", 2) });
    let event = |minute, change| TaskEvent {
        task: tid("sq-a"),
        by: p("alice"),
        at: at(minute),
        fence: None,
        request: None,
        change,
    };
    let mut wait = event(
        2,
        TaskChange::WaitSet {
            wait: WaitSpec { review_target: None, kind: WaitKind::Input, on: Some("bob".into()), deadline: at(5) },
        },
    );
    wait.fence = Some(11);
    let supplied = event(3, TaskChange::InputSupplied { input: "text".into(), revision: 1 });
    let linked = event(
        4,
        TaskChange::Linked { link: Link::Reference { label: "spec".into(), url: "https://example.test/spec".into() } },
    );
    let history = TaskHistory {
        task: created.task.clone(),
        last: 40,
        events: vec![(10, created.event), (20, wait), (30, supplied), (40, linked)],
        history_unavailable: false,
    };
    let lines = history_lines(&history, false).unwrap();
    assert!(lines[0].contains("alice: created: A"), "{lines:?}");
    assert!(
        lines[1].contains("alice (attempt 11): waits on input from bob, a board lead or the board's owner"),
        "{lines:?}"
    );
    assert!(lines[2].contains("input supplied: \"text\" (answered for bob by alice)"), "{lines:?}");
    assert!(lines[3].contains("linked reference spec: https://example.test/spec"), "{lines:?}");
    let json = history_lines(&history, true).unwrap();
    for (line, (seq, event)) in json.iter().zip(&history.events) {
        assert_eq!(
            serde_json::from_str::<ants_proto::api::TaskHistoryItem>(line).unwrap(),
            (*seq, event.clone()).into()
        );
    }
}

fn fired_review() -> (Task, ColonyEntry, ants_proto::WakeRecord) {
    use ants_proto::{Attempt, Wait, WaitFiring, WakeRecord};
    let mut task = record(None, "sq-a", 1, TaskChange::Created { draft: TaskDraft::new("A", 2) }).task;
    task.state = TaskState::Active;
    task.attempt = Some(Attempt {
        fence: 7,
        ant: p("dev-a"),
        thread: "t-1".parse().unwrap(),
        machine: "m1".parse().unwrap(),
        started_at: at(2),
        branch: None,
        ended: None,
        trails: Default::default(),
        trail_runs: Vec::new(),
        no_trail: None,
    });
    let wait = Wait {
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: Vec::new(),
        review_target: None,
        kind: WaitKind::Review,
        on: Some("head".to_owned()),
        deadline: at(50),
        fence: 7,
        set_at: at(3),
        revision: None,
        fired: Some(WaitFiring {
            at: at(4),
            outcome: WaitOutcome::Fired,
            supplier: None,
            output: Some("unrelated review text".to_owned()),
        }),
    };
    task.wait = Some(wait.clone());
    let now = at(30);
    let worker: ColonyEntry = serde_json::from_value(serde_json::json!({
        "ant": "dev-a", "machine": "m1", "instance": "run-1", "harness": "claude",
        "started_at": at(1), "heartbeat_at": now, "activity": "idle", "handling": 0, "harnesses": 0,
        "version": "0", "perms": 1, "capabilities": [],
    }))
    .unwrap();
    let queued = WakeRecord {
        task: task.id.clone(),
        fence: 7,
        wake_id: wait.wake_id(&task.id),
        queued_at: Some(at(7)),
        delivered_at: None,
        admitted_at: None,
        started_at: None,
        reconcile_attempts: 0,
        capacity_hold: None,
        reconciled_at: None,
    };
    (task, worker, queued)
}

#[test]
fn resume_requires_current_wake_evidence_and_keeps_each_milestone_independent() {
    use ants_proto::{AttemptEnd, Ending, WakeRecord, WakeTelemetry};

    let (mut task, mut worker, queued) = fired_review();
    let wait = task.wait.clone();
    let now = at(30);
    let observe = |task: &Task, worker: &ColonyEntry| Resume::of(task, std::slice::from_ref(worker), now);

    let unknown = observe(&task, &worker).unwrap();
    assert_eq!(unknown.state, ResumeState::Unknown);
    assert_eq!(unknown.fired_at, at(4));
    assert!(unknown.queued_at.is_none());
    worker.wake_telemetry =
        Some(WakeTelemetry { version: 1, truncated: false, wakes: vec![queued.clone()], queue: None });
    let resume = observe(&task, &worker).unwrap();
    assert_eq!(resume.state, ResumeState::Queued);
    assert_eq!(resume.label(now), "resume queued for 23m (review finished)");
    worker.wake_telemetry.as_mut().unwrap().wakes[0].delivered_at = Some(at(8));
    let delivered = observe(&task, &worker).unwrap();
    assert_eq!(delivered.label(now), "resume delivered 22m ago (review finished)");
    assert!(delivered.detail(now).ends_with("queued 23m ago, queue to delivery 1m"));
    for (hold, text) in [
        (ants_proto::WakeCapacityHold::PoolAtCapacity, "held for harness capacity"),
        (ants_proto::WakeCapacityHold::WatchedBackground, "held for watched background work"),
        (ants_proto::WakeCapacityHold::SpendCap, "held for the daily spend cap (resets at 00:00 UTC)"),
    ] {
        worker.wake_telemetry.as_mut().unwrap().wakes[0].capacity_hold = Some(hold);
        let delivered = observe(&task, &worker).unwrap();
        assert_eq!(delivered.capacity_hold, Some(hold));
        assert!(delivered.label(now).contains(text));
    }

    for (record, expected) in [
        (WakeRecord { delivered_at: Some(at(8)), ..queued.clone() }, ResumeState::Delivered),
        (
            WakeRecord {
                admitted_at: Some(at(9)),
                capacity_hold: Some(ants_proto::WakeCapacityHold::WatchedBackground),
                ..queued.clone()
            },
            ResumeState::Admitted,
        ),
        (WakeRecord { queued_at: None, started_at: Some(at(10)), ..queued.clone() }, ResumeState::Started),
    ] {
        worker.wake_telemetry.as_mut().unwrap().wakes[0] = record;
        let resume = observe(&task, &worker).unwrap();
        assert_eq!(resume.state, expected);
        assert!(resume.capacity_hold.is_none());
    }
    let started = serde_json::to_value(observe(&task, &worker).unwrap()).unwrap();
    assert_eq!(started["state"], "started");
    assert_eq!(started["turn_started_at"], "2026-12-01T12:10:00Z");
    assert!(started.get("queued_at").is_none());
    assert!(started.get("reason").is_none(), "the wait's output is not a capacity hold report");

    worker.wake_telemetry.as_mut().unwrap().wakes[0] =
        WakeRecord { delivered_at: Some(at(8)), admitted_at: Some(at(9)), started_at: Some(at(10)), ..queued };
    assert!(observe(&task, &worker).unwrap().detail(now).ends_with(
        "queue to delivery 1m, delivery to admission 1m, admission to observed start 1m, queue to observed start 3m"
    ));

    let mut stale = worker.clone();
    stale.heartbeat_at = at(28);
    assert_eq!(observe(&task, &stale).unwrap().state, ResumeState::Unknown);
    let mut unsupported = worker.clone();
    unsupported.wake_telemetry.as_mut().unwrap().version = 2;
    assert_eq!(observe(&task, &unsupported).unwrap().state, ResumeState::Unknown);
    let mut wrong_fence = worker.clone();
    wrong_fence.wake_telemetry.as_mut().unwrap().wakes[0].fence = 6;
    assert_eq!(observe(&task, &wrong_fence).unwrap().state, ResumeState::Unknown);
    task.wait.as_mut().unwrap().set_at = at(20);
    assert_eq!(observe(&task, &worker).unwrap().state, ResumeState::Unknown, "a replacement cannot use the old wake");
    task.wait.as_mut().unwrap().fired = None;
    task.state = TaskState::Waiting;
    assert!(observe(&task, &worker).is_none());
    task.wait = wait;
    task.state = TaskState::Done;
    task.attempt.as_mut().unwrap().ended = Some(Ending { at: now, end: AttemptEnd::Done });
    assert!(observe(&task, &worker).is_none());
}

#[test]
fn a_task_s_history_is_its_key_s_records_and_its_state_the_last() {
    let created = record(None, "sq-a", 1, TaskChange::Created { draft: TaskDraft::new("A", 2) });
    let other = record(None, "sq-b", 2, TaskChange::Created { draft: TaskDraft::new("B", 2) });
    let raised = record(Some(&created.task), "sq-a", 3, TaskChange::Prioritized { priority: 0 });
    let messages = vec![stored(1, &created), stored(2, &other), stored(3, &raised)];

    let history = history_of(&tid("sq-a"), messages.clone()).unwrap().unwrap();
    assert_eq!((history.task.priority, history.last), (0, 3));
    assert_eq!(history.events.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(), [1, 3]);
    assert_eq!(history_of(&tid("sq-c"), messages).unwrap(), None);

    let broken = vec![stored(1, &created), message(4, "sq.a", Some(b"{".to_vec()))];
    assert!(matches!(history_of(&tid("sq-a"), broken), Err(TaskRefusal::Unreadable { .. })));
}

#[test]
fn a_board_s_tasks_are_the_last_records_of_its_keys_by_id() {
    let a = record(None, "sq-a", 1, TaskChange::Created { draft: TaskDraft::new("A", 2) });
    let child = record(None, "sq-a.10", 2, TaskChange::Created { draft: TaskDraft::new("A10", 2) });
    let second = record(None, "sq-a.2", 3, TaskChange::Created { draft: TaskDraft::new("A2", 2) });
    let done = record(Some(&a.task), "sq-a", 4, TaskChange::closed(ants_proto::Resolution::Done, "done", None));
    let messages =
        vec![stored(1, &a), stored(2, &child), stored(3, &second), stored(4, &done), message(5, "sq.z", None)];
    let read = board_tasks_of(messages);
    let ids: Vec<_> = read.tasks.iter().map(|t| (t.task.id.to_string(), t.last)).collect();
    assert_eq!(ids, [("sq-a".to_owned(), 4), ("sq-a.2".to_owned(), 3), ("sq-a.10".to_owned(), 2)]);
    assert_eq!(read.unreadable, [TaskRefusal::Unreadable { key: "sq.z".to_owned(), why: "deleted".to_owned() }]);
}

#[test]
fn boards_and_what_is_due_leave_out_entries_not_of_their_own_key() {
    let board = Board {
        prefix: "sq".parse::<BoardPrefix>().unwrap(),
        title: "Squid".to_owned(),
        description: None,
        team: p("backend"),
        owner: p("alice"),
        created_by: p("alice"),
        created_at: at(0),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    };
    let bytes = serde_json::to_vec(&board).unwrap();
    let boards = boards_of(vec![message(1, "sq", Some(bytes.clone())), message(2, "zz", Some(bytes))]);
    assert_eq!(boards, [board]);

    let due = |task: &str, reason: DueReason, priority: u8| TaskDue {
        task: tid(task),
        holder: Assignee::Ant { ant: p("dev-a") },
        reason,
        priority,
        created_at: at(1),
        kind: Default::default(),
        area: None,
        thread: None,
        since: at(2),
        fence: None,
        wait: None,
        dispatch_rank: 0,
        focus_seq: 0,
    };
    let entry = |d: &TaskDue| message(1, &d.key(), Some(serde_json::to_vec(d).unwrap()));
    let (ready, fired, gone) =
        (due("sq-a", DueReason::Ready, 0), due("sq-b", DueReason::WaitFired, 3), due("sq-c", DueReason::Ready, 1));
    let foreign = message(4, "dev-b.sq.a", Some(serde_json::to_vec(&ready).unwrap()));
    let running = TaskDue { fence: Some(3), ..due("sq-r", DueReason::Running, 0) };
    let messages =
        vec![entry(&running), entry(&ready), entry(&fired), entry(&gone), message(5, &gone.key(), None), foreign];
    let (read, unreadable) = due_snapshot(messages.clone());
    assert_eq!(unreadable, ["dev-b.sq.a"]);
    assert_eq!(due_of(messages), read);
    assert_eq!(read, [fired, ready, running], "fired waits first, then priority, what is held last");
    assert_eq!(read.iter().filter(|d| d.is_due()).count(), 2);
}

/// Task `sq-a` with an attempt of dev-a under `trails`, live or ended done.
fn attempted(trails: AttemptTrails, live: bool) -> ants_proto::Task {
    let mut task = TaskDraft::new("A", 2).task(tid("sq-a"), &p("alice"), at(1)).unwrap();
    task.attempt = Some(ants_proto::Attempt {
        fence: 3,
        ant: p("dev-a"),
        thread: "019a7d2c-0000-7000-8000-000000000001".parse().unwrap(),
        machine: "m1".parse().unwrap(),
        started_at: at(2),
        branch: None,
        ended: (!live).then(|| ants_proto::Ending { end: ants_proto::AttemptEnd::Done, at: at(3) }),
        trails,
        trail_runs: Vec::new(),
        no_trail: None,
    });
    task
}

#[test]
fn an_attempt_s_trail_rule_names_its_runs_or_the_reason_it_used_none_marked_untrusted() {
    let mut task = attempted(AttemptTrails::Required, true);
    let attempt = task.attempt.as_mut().unwrap();
    assert_eq!(trail_text(attempt), "trail required; trail gate blocked");
    attempt.no_trail = Some(ants_proto::NoTrail { reason: "a typo".to_owned(), untrusted: true });
    assert_eq!(trail_text(attempt), "trail required; no trail (untrusted task): a typo");
    attempt.no_trail.as_mut().unwrap().untrusted = false;
    assert_eq!(trail_text(attempt), "trail required; no trail: a typo");
    attempt.trail_runs = vec!["run-1".parse().unwrap(), "run-2".parse().unwrap()];
    assert_eq!(trail_text(attempt), "trail required; trail runs: run-1, run-2");
    let exempt = attempted(AttemptTrails::Exempt { by: TrailExemption::Colony }, true);
    assert_eq!(trail_text(exempt.attempt.as_ref().unwrap()), "trail optional (exempt by the colony); no trail run yet");
}

#[test]
fn a_board_marks_a_blocked_gate_a_skip_and_a_trail_exemption() {
    let mut flagged = attempted(AttemptTrails::Exempt { by: TrailExemption::Task }, true);
    flagged.no_trail = true;
    assert_eq!(trail_mark(&flagged), Some(TrailMark::NoTrail));
    let mut skipped = attempted(AttemptTrails::Required, false);
    skipped.attempt.as_mut().unwrap().no_trail = Some(ants_proto::NoTrail { reason: "x".to_owned(), untrusted: false });
    assert_eq!(trail_mark(&skipped), Some(TrailMark::Skipped));
    for by in [TrailExemption::Colony, TrailExemption::Ant] {
        assert_eq!(trail_mark(&attempted(AttemptTrails::Exempt { by }, true)), Some(TrailMark::Optional), "{by:?}");
        assert_eq!(trail_mark(&attempted(AttemptTrails::Exempt { by }, false)), None, "an ended attempt: {by:?}");
    }
    assert_eq!(trail_mark(&attempted(AttemptTrails::Exempt { by: TrailExemption::Kind }, true)), None, "a decision");
    let mut blocked = attempted(AttemptTrails::Required, true);
    blocked.no_trail = true;
    assert_eq!(trail_mark(&blocked), Some(TrailMark::Blocked), "the task flag only exempts new attempts");
    let why = trail_gate(&blocked).unwrap();
    assert!(why.contains("link a run from the attempt's thread") && why.contains("run_trail(goal"), "{why}");
    blocked.no_trail = false;
    blocked.attempt.as_mut().unwrap().trail_runs.push("run-7".parse().unwrap());
    assert_eq!((trail_mark(&blocked), trail_gate(&blocked)), (None, None));
    let none = TaskDraft::new("A", 2).task(tid("sq-b"), &p("alice"), at(1)).unwrap();
    assert_eq!((trail_mark(&none), TrailMark::Skipped.as_str()), (None, "[trail skipped]"));
}

#[test]
fn a_cycle_history_requires_the_snapshot_revision_and_every_readable_record() {
    let created = record(None, "sq-a", 1, TaskChange::Created { draft: TaskDraft::new("A", 2) });
    let noted = record(Some(&created.task), "sq-a", 2, TaskChange::Noted { note: "progress".into() });
    let raised = record(Some(&noted.task), "sq-a", 3, TaskChange::Prioritized { priority: 0 });
    // A snapshot is read settled, its priority's sequence that of the record raising it.
    let snapshot = StoredTask { task: ants_proto::Task { priority_seq: 90, ..raised.task.clone() }, last: 90 };
    let messages = [stored(10, &created), stored(40, &noted), stored(90, &raised)];
    assert_eq!(
        cycle_history_of(&snapshot, messages.clone()).unwrap(),
        history_of(&tid("sq-a"), messages.clone()).unwrap()
    );

    let mismatched = StoredTask { last: 91, ..snapshot.clone() };
    assert!(cycle_history_of(&mismatched, messages.clone()).unwrap().is_none());
    assert!(cycle_history_of(&snapshot, messages[1..].to_vec()).unwrap().is_none());

    let mut broken = messages.clone();
    broken[1].value = Some(b"{".to_vec());
    assert!(history_of(&tid("sq-a"), broken.clone()).unwrap().is_some());
    assert!(matches!(cycle_history_of(&snapshot, broken), Err(TaskRefusal::Unreadable { .. })));

    let mut wrong_time = messages.clone();
    let mut wrong_note = noted;
    wrong_note.event.at = at(1);
    wrong_time[1] = stored(40, &wrong_note);
    assert!(cycle_history_of(&snapshot, wrong_time).unwrap().is_none());

    let mut different = messages;
    different[1] = stored(
        40,
        &record(
            Some(&created.task),
            "sq-a",
            2,
            TaskChange::Edited {
                title: Some("different title".into()),
                body: None,
                acceptance: None,
                kind: None,
                no_trail: None,
            },
        ),
    );
    assert!(cycle_history_of(&snapshot, different).unwrap().is_none());
}

#[test]
fn a_cycle_history_reports_an_unreadable_record_after_a_replay_mismatch() {
    let created = record(None, "sq-a", 1, TaskChange::Created { draft: TaskDraft::new("A", 2) });
    let noted = record(Some(&created.task), "sq-a", 2, TaskChange::Noted { note: "progress".into() });
    let raised = record(Some(&noted.task), "sq-a", 3, TaskChange::Prioritized { priority: 0 });
    let snapshot = StoredTask { task: raised.task, last: 90 };
    let mismatch = stored(40, &noted);
    assert_eq!(cycle_history_of(&snapshot, [mismatch.clone()]), Ok(None));

    let unreadable = message(90, &snapshot.task.id.key(), Some(b"{".to_vec()));
    let refusal = read_record(&unreadable).unwrap_err();
    assert_eq!(cycle_history_of(&snapshot, [mismatch, unreadable]), Err(refusal));
}
