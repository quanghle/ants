//! Recoverable assignments in the leads' plan: past its assigned clock, a recoverable task whose ant is held, at its
//! cap or served by no daemon, a reload drain within its deadline among the holds, goes back to the pool rather than
//! stalling; a pinned one stalls with the hold's reason, which reaches both leads, while an ant that is free or whose
//! colony or queue was unread keeps the clock's reason; a review or decision, and one with a live attempt stay as before;
//! once moved, a task no one pulls stalls on its pool clock, counted from the move, and reaches the lead.

use super::*;

fn recoverable(base: &str) -> Task {
    let mut task = task(base);
    task.recoverable = true;
    task
}

fn plan_of(tasks: Vec<Task>, entries: Vec<TaskDue>, colony: impl FnOnce(&mut Vec<ColonyEntry>)) -> Plan {
    let mut case = Case::new("zelda", "squid", tasks, entries);
    for stored in &mut case.boards[0].tasks {
        stored.task.recoverable = stored.task.recoverable && matches!(stored.task.assignee, Some(Assignee::Ant { .. }));
    }
    colony(&mut case.colony);
    case.plan()
}

fn moves(plan: &Plan) -> Vec<(String, bool)> {
    plan.stalls.iter().map(|s| (s.task.to_string(), s.recover)).collect()
}

fn pause(colony: &mut [ColonyEntry], ant: &str) {
    let paused = ants_proto::Paused { since: ago(5), by: None };
    colony.iter_mut().filter(|e| e.ant == p(ant)).for_each(|e| e.paused = Some(paused.clone()));
}

fn worker<'a>(colony: &'a mut [ColonyEntry], ant: &str) -> &'a mut ColonyEntry {
    colony.iter_mut().find(|e| e.ant == p(ant)).unwrap()
}

#[test]
fn pinned_ready_stalls_name_a_daily_spend_cap_pause_or_rate_limit_and_both_leads_see_it() {
    type SetHold = fn(&mut [ColonyEntry]);
    let holds: [(SetHold, &str); 3] = [
        (
            |c| {
                let entry = worker(c, "dev-d");
                entry.spend_cap = Some(ants_proto::DailySpendCap { since: ago(120), until: ago(-60) });
                entry.fallback = Some(ants_proto::ServingFallback { name: "claude".to_owned(), since: ago(5) });
            },
            "held for the daily spend cap until 00:00 UTC for 2h",
        ),
        (|c| pause(c, "dev-d"), "paused for 5m"),
        (
            |c| {
                worker(c, "dev-d").limited = Some(ants_proto::HarnessLimit {
                    kind: ants_proto::LimitKind::RateLimit,
                    since: ago(5),
                    until: ago(-60),
                });
            },
            "held by a provider limit (rate limited) for 5m",
        ),
    ];
    for (set, hold) in holds {
        let mut case =
            Case::new("dev-c", "web", vec![task("pinned")], vec![due("pinned", ant("dev-d"), DueReason::Ready, 121)]);
        set(&mut case.colony);
        let plan = case.plan();
        assert_eq!(moves(&plan), [("sq-pinned".to_owned(), false)]);
        let stall = &plan.stalls[0];
        assert_eq!(stall.last, 7);
        assert_eq!(stall.focus_seq, Some(0));
        let reason = format!("[ants] ready and assigned to dev-d for 2h, no attempt started, while dev-d is {hold}");
        assert_eq!(stall.reason, reason);
        assert_eq!(concerns(&plan), [(Concern::Held, "sq-pinned".to_owned())]);
        assert!(plan.digest.items[0].line.contains(hold), "{}", plan.digest.items[0].line);
        case.me = "zelda";
        assert!(case.plan().digest.items.is_empty(), "the lead above hears only stalls");

        let stored = &mut case.boards[0].tasks[0].task;
        stored.state = TaskState::Stalled;
        stored.reason = Some(reason.clone());
        stored.updated_at = ago(31);
        case.entries.clear();
        for me in ["dev-c", "zelda"] {
            case.me = me;
            let plan = case.plan();
            assert_eq!(concerns(&plan), [(Concern::Stalled, "sq-pinned".to_owned())]);
            assert!(plan.digest.items[0].line.contains(&reason), "{}", plan.digest.items[0].line);
            assert!(plan.digest.text().contains(&reason), "{}", plan.digest.text());
            assert!(plan.stalls.is_empty());
        }
    }
}

fn limit(colony: &mut [ColonyEntry], kind: ants_proto::LimitKind) {
    colony.iter_mut().filter(|e| e.ant == p("dev-a")).for_each(|e| {
        e.limited = Some(ants_proto::HarnessLimit { kind, since: ago(5), until: ago(-60) });
    });
}

#[test]
fn pinned_ready_tasks_stall_with_known_holds_but_recoverable_tasks_move() {
    type SetHold = fn(&mut [ColonyEntry]);
    let entries =
        || vec![due("pinned", ant("dev-a"), DueReason::Ready, 121), due("marked", ant("dev-a"), DueReason::Ready, 121)];
    let tasks = || vec![task("pinned"), recoverable("marked")];
    let cases: [(SetHold, &str); 4] = [
        (|c| pause(c, "dev-a"), "paused for 5m"),
        (|c| limit(c, ants_proto::LimitKind::RateLimit), "held by a provider limit (rate limited) for 5m"),
        (
            |c| {
                c.iter_mut().filter(|e| e.ant == p("dev-a")).for_each(|e| {
                    e.spend_cap = Some(ants_proto::DailySpendCap { since: ago(5), until: ago(-60) });
                    e.fallback = Some(ants_proto::ServingFallback { name: "codex".to_owned(), since: ago(5) });
                });
            },
            "held for the daily spend cap until 00:00 UTC for 5m",
        ),
        (|c| limit(c, ants_proto::LimitKind::Unknown), "held by a provider limit for 5m"),
    ];
    for (set, hold) in cases {
        let plan = plan_of(tasks(), entries(), |c| set(c));
        assert_eq!(moves(&plan), [("sq-pinned".to_owned(), false), ("sq-marked".to_owned(), true)]);
        for stall in &plan.stalls {
            let end = if stall.recover { ": back to the pool once" } else { "" };
            assert_eq!(
                stall.reason,
                format!("[ants] ready and assigned to dev-a for 2h, no attempt started, while dev-a is {hold}{end}")
            );
            assert_eq!(stall.last, 7);
        }
    }
}

#[test]
fn pinned_stalls_keep_the_clock_reason_when_the_ant_is_free_or_its_colony_or_queue_is_unread() {
    let reason = "[ants] ready and assigned to dev-a for 2h, no attempt started";
    let mut case =
        Case::new("zelda", "squid", vec![task("pinned")], vec![due("pinned", ant("dev-a"), DueReason::Ready, 121)]);
    let plan = case.plan();
    assert_eq!(moves(&plan), [("sq-pinned".to_owned(), false)]);
    assert_eq!(plan.stalls[0].reason, reason);
    pause(&mut case.colony, "dev-a");
    let unknown = case.plan_with_colony(None);
    assert_eq!(unknown.stalls[0].reason, reason);
    assert!(!unknown.stalls[0].recover);
    case.failed_holders.insert(p("dev-a"));
    let unknown = case.plan();
    assert_eq!(unknown.stalls[0].reason, reason);
    assert!(!unknown.stalls[0].recover);
}

#[test]
fn pinned_stalls_name_a_cap_only_when_it_keeps_the_task_back() {
    let mut case = Case::new(
        "zelda",
        "squid",
        vec![task("pinned"), task("other"), task("review")],
        vec![
            due("pinned", ant("dev-a"), DueReason::Ready, 121),
            due("other", ant("dev-a"), DueReason::Parked, 1),
            TaskDue { kind: ants_proto::TaskKind::Review, ..due("review", ant("dev-a"), DueReason::Ready, 121) },
        ],
    );
    worker(&mut case.colony, "dev-a").max_held = Some(1);
    let plan = case.plan();
    assert_eq!(moves(&plan), [("sq-pinned".to_owned(), false), ("sq-review".to_owned(), false)]);
    assert!(plan.stalls[0].reason.ends_with("while dev-a is at its cap, holding 1 of 1 tasks"));
    assert_eq!(plan.stalls[1].reason, "[ants] ready and assigned to dev-a for 2h, no attempt started");
}

#[test]
fn pinned_ready_tasks_name_offline_and_capacity_evidence_but_do_not_move() {
    let entries = vec![
        due("offline", ant("dev-x"), DueReason::Ready, 121),
        due("capacity", ant("dev-a"), DueReason::Ready, 121),
        due("other", ant("dev-a"), DueReason::Parked, 1),
    ];
    let plan = plan_of(vec![task("offline"), task("capacity"), task("other")], entries, |c| {
        c.iter_mut().filter(|e| e.ant == p("dev-a")).for_each(|e| e.max_held = Some(1));
    });
    assert_eq!(moves(&plan), [("sq-offline".to_owned(), false), ("sq-capacity".to_owned(), false)]);
    assert_eq!(
        plan.stalls[0].reason,
        "[ants] ready and assigned to dev-x for 2h, no attempt started, while dev-x is served by no daemon"
    );
    assert_eq!(
        plan.stalls[1].reason,
        "[ants] ready and assigned to dev-a for 2h, no attempt started, while dev-a is at its cap, holding 1 of 1 tasks"
    );
}

#[test]
fn a_recoverable_task_of_a_held_ant_goes_back_to_the_pool_past_its_clock() {
    let entries = vec![
        due("marked", ant("dev-a"), DueReason::Ready, 121),
        due("pinned", ant("dev-a"), DueReason::Ready, 121),
        due("early", ant("dev-a"), DueReason::Ready, 119),
    ];
    let tasks = vec![recoverable("marked"), task("pinned"), recoverable("early")];
    let plan = plan_of(tasks, entries, |c| pause(c, "dev-a"));
    assert_eq!(moves(&plan), [("sq-marked".to_owned(), true), ("sq-pinned".to_owned(), false)]);
    let reason = &plan.stalls[0].reason;
    assert!(reason.contains("while dev-a is paused for 5m: back to the pool once"), "{reason}");
    assert_eq!(plan.stalls[0].last, 7, "asked naming the read record, so the ant's own start wins");
}

#[test]
fn an_ant_at_its_cap_or_served_by_no_daemon_is_held_too() {
    let entries = vec![
        due("capped", ant("dev-a"), DueReason::Ready, 121),
        due("other", ant("dev-a"), DueReason::Parked, 1),
        due("gone", ant("dev-x"), DueReason::Ready, 121),
    ];
    let plan = plan_of(vec![recoverable("capped"), task("other"), recoverable("gone")], entries, |c| {
        c.iter_mut().filter(|e| e.ant == p("dev-a")).for_each(|e| e.max_held = Some(1));
    });
    assert_eq!(moves(&plan), [("sq-capped".to_owned(), true), ("sq-gone".to_owned(), true)]);
    assert!(plan.stalls[1].reason.contains("dev-x is served by no daemon"), "{}", plan.stalls[1].reason);
}

#[test]
fn a_reload_drain_within_its_deadline_sends_a_recoverable_task_back_though_no_lead_is_told_of_it() {
    let entries = vec![due("marked", ant("dev-a"), DueReason::Ready, 121)];
    let plan = plan_of(vec![recoverable("marked")], entries, |c| {
        c.iter_mut().filter(|e| e.ant == p("dev-a")).for_each(|e| e.unserved = Some(drain(2, Some(-3))));
    });
    assert_eq!(moves(&plan), [("sq-marked".to_owned(), true)]);
    let reason = &plan.stalls[0].reason;
    assert!(reason.contains("while dev-a is draining for a config reload for 2m"), "{reason}");
}

#[test]
fn a_free_ant_an_unread_colony_or_queue_and_a_review_or_decision_stall_as_before() {
    let entry = || vec![due("marked", ant("dev-a"), DueReason::Ready, 121)];
    let free = plan_of(vec![recoverable("marked")], entry(), |_| {});
    assert_eq!(moves(&free), [("sq-marked".to_owned(), false)], "nothing holds the ant: the lead's to decide");
    let mut case = Case::new("zelda", "squid", vec![recoverable("marked")], entry());
    pause(&mut case.colony, "dev-a");
    assert_eq!(moves(&case.plan_with_colony(None)), [("sq-marked".to_owned(), false)], "no colony read");
    case.failed_holders.insert(p("dev-a"));
    assert!(moves(&case.plan()).iter().all(|(_, recover)| !recover), "the ant's queue unread");
    for kind in [ants_proto::TaskKind::Review, ants_proto::TaskKind::Decision] {
        let entries = vec![TaskDue { kind, ..due("marked", ant("dev-a"), DueReason::Ready, 121) }];
        let plan = plan_of(vec![recoverable("marked")], entries, |c| pause(c, "dev-a"));
        assert_eq!(moves(&plan), [("sq-marked".to_owned(), false)], "{kind:?}");
    }
}

#[test]
fn a_live_attempt_and_a_human_s_task_never_move() {
    let entries = vec![
        due("running", ant("dev-a"), DueReason::Running, 500),
        due("human", Assignee::Human { human: p("bob") }, DueReason::Ready, 500),
    ];
    let plan = plan_of(vec![recoverable("running"), recoverable("human")], entries, |c| pause(c, "dev-a"));
    assert!(plan.stalls.is_empty(), "no clock runs on either");
}

#[test]
fn a_moved_task_no_one_pulls_stalls_on_its_pool_clock_from_the_move() {
    // After the move: unassigned, the mark spent, the pool entry's `since` the move, its assigned clock long past.
    let moved = || {
        let mut task = task("moved");
        task.reason = Some("[ants] dev-a is paused: back to the pool once".to_owned());
        task
    };
    let young = plan_of(vec![moved()], vec![due("moved", pool("squid"), DueReason::Pool, 59)], |c| pause(c, "dev-a"));
    assert!(young.stalls.is_empty(), "within the pool clock, counted from the move");
    let mut case = Case::new("zelda", "squid", vec![moved()], vec![due("moved", pool("squid"), DueReason::Pool, 61)]);
    pause(&mut case.colony, "dev-a");
    let plan = case.plan();
    assert_eq!(moves(&plan), [("sq-moved".to_owned(), false)], "stalled, never moved again");
    assert!(plan.stalls[0].reason.contains("ready in the pool of team squid"), "{}", plan.stalls[0].reason);
    case.boards[0].tasks[0].task.state = TaskState::Stalled;
    case.boards[0].tasks[0].task.updated_at = Utc::now();
    let stalled = case.plan();
    assert_eq!(concerns(&stalled), [(Concern::Stalled, "sq-moved".to_owned())], "and reaches the lead");
}
