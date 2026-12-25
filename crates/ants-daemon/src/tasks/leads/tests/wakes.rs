//! Tests of the digest's overdue wakes: a wake of a live attempt that never started its turn is named once per wake,
//! for each stage it stopped at, past its bound and after its ant's daemon tried to recover it; a started wake, a
//! healthy long turn, an armed wait and a superseded wake name nothing; a fired wait's wake, on background commands as
//! on anything else, is its own item; missing, cut or unreconciled records and an ant its daemon does not serve name
//! nothing and clear nothing told; a wake moving between stages keeps its one item, and a new wake gets its own.

use ants_proto::{WaitFiring, WaitOutcome, WakeCapacityHold, WakeQueue, WakeQueueTurn, WakeRecord, WakeTelemetry};

use super::super::super::dispatch::start_wake_id;
use super::*;

/// A start wake of `sq-run`'s attempt (fence 3), reconciled once, queued `queued` minutes ago when given.
fn record(wake_id: String, queued: Option<i64>) -> WakeRecord {
    WakeRecord {
        task: id("run"),
        fence: 3,
        wake_id,
        queued_at: queued.map(ago),
        delivered_at: None,
        admitted_at: None,
        started_at: None,
        reconcile_attempts: 1,
        capacity_hold: None,
        reconciled_at: Some(ago(1)),
    }
}

/// zelda leads squid; dev-a runs `sq-run` (attempt 3) since `minutes` ago.
fn running(minutes: i64) -> Case {
    Case::new("zelda", "squid", vec![task("run")], vec![due("run", ant("dev-a"), DueReason::Running, minutes)])
}

fn telemetry(case: &mut Case, wakes: Vec<WakeRecord>, truncated: bool) {
    let entry = case.colony.iter_mut().find(|e| e.ant == p("dev-a")).unwrap();
    entry.wake_telemetry = Some(WakeTelemetry { version: 1, truncated, wakes, queue: None });
}

fn start() -> String {
    start_wake_id(&id("run"), 3)
}

fn overdue(plan: &Plan) -> Vec<(String, String)> {
    plan.digest
        .items
        .iter()
        .filter(|i| i.concern == Concern::OverdueWake)
        .map(|i| (i.episode.clone().unwrap(), i.line.clone()))
        .collect()
}

fn unknown(plan: &Plan) -> bool {
    plan.unconfirmed.contains(&(Concern::OverdueWake, id("run")))
}

#[test]
fn each_stage_a_wake_stops_at_is_named_once_past_its_bound() {
    let mut case = running(30);
    type Stage = (&'static str, fn(&mut WakeRecord));
    let stages: [Stage; 5] = [
        ("wake_not_queued", |r| r.queued_at = None),
        ("wake_queued_undelivered", |_| {}),
        ("wake_waiting_capacity", |r| {
            r.queued_at = Some(ago(20));
            r.delivered_at = Some(ago(20));
            r.capacity_hold = Some(WakeCapacityHold::PoolAtCapacity);
        }),
        ("wake_delivered_not_admitted", |r| r.delivered_at = Some(ago(6))),
        ("wake_admitted_not_started", |r| {
            r.delivered_at = Some(ago(6));
            r.admitted_at = Some(ago(6));
        }),
    ];
    let mut keys = BTreeSet::new();
    for (code, stage) in stages {
        let mut wake = record(start(), Some(7));
        stage(&mut wake);
        telemetry(&mut case, vec![wake], false);
        if code == "wake_delivered_not_admitted" {
            case.colony.iter_mut().filter(|e| e.ant == p("dev-a")).for_each(|e| e.handling = 0);
        }
        let plan = case.plan();
        let named = overdue(&plan);
        assert_eq!(named.len(), 1, "{code}: {named:?}");
        assert_eq!(named[0].0, start());
        assert!(named[0].1.contains(code), "{}", named[0].1);
        assert!(named[0].1.contains("the start wake of dev-a's attempt 3"), "{}", named[0].1);
        assert!(named[0].1.contains("`ants queue dev-a`"), "{}", named[0].1);
        assert!(plan.stalls.is_empty(), "a running attempt is never stalled");
        keys.insert(plan.digest.wake_id(&p("zelda")));
    }
    assert_eq!(keys.len(), 1, "a wake moving between stages is the same digest");
}

#[test]
fn a_wake_within_its_bound_names_nothing_yet_and_clears_nothing() {
    let mut case = running(30);
    telemetry(&mut case, vec![record(start(), Some(4))], false);
    let plan = case.plan();
    assert!(overdue(&plan).is_empty());
    assert!(unknown(&plan));
    let mut busy = record(start(), Some(10));
    busy.delivered_at = Some(ago(10));
    telemetry(&mut case, vec![busy], false);
    assert!(overdue(&case.plan()).is_empty(), "a busy ant's queue has its longer bound");
}

#[test]
fn a_started_wake_and_a_healthy_long_turn_name_nothing() {
    let mut case = running(20);
    let mut wake = record(start(), Some(20));
    wake.delivered_at = Some(ago(20));
    wake.admitted_at = Some(ago(20));
    wake.started_at = Some(ago(20));
    telemetry(&mut case, vec![wake], false);
    let plan = case.plan();
    assert!(overdue(&plan).is_empty());
    assert!(!unknown(&plan), "a started wake clears what was told");
}

fn queue(case: &mut Case, capacity: Option<u32>, running: Vec<WakeQueueTurn>) {
    let entry = case.colony.iter_mut().find(|e| e.ant == p("dev-a")).unwrap();
    let telemetry = entry.wake_telemetry.as_mut().unwrap();
    let stall_report_ms = telemetry.queue.as_ref().and_then(|queue| queue.stall_report_ms);
    telemetry.queue = Some(WakeQueue { capacity, stall_report_ms, running });
}

fn turn(thread: ThreadId, progress: i64) -> WakeQueueTurn {
    WakeQueueTurn { thread, wake: None, progress_at: ago(progress), held: false }
}

fn attempt_thread(case: &Case) -> ThreadId {
    case.boards[0].tasks[0].task.live_attempt().unwrap().thread.clone()
}

#[test]
fn a_queued_wake_behind_progress_on_its_own_thread_is_not_undelivered() {
    let mut case = running(30);
    let own = attempt_thread(&case);
    telemetry(&mut case, vec![record(start(), Some(30))], false);
    queue(&mut case, Some(4), vec![turn(own.clone(), 1)]);
    let plan = case.plan();
    assert!(overdue(&plan).is_empty(), "the earlier turn on the task's thread is progressing");
    assert!(!unknown(&plan), "the worker knows the wake is queued behind a progressing turn");

    queue(&mut case, Some(1), vec![turn(own.clone(), 10), turn(ThreadId::generate(), 1)]);
    let named = overdue(&case.plan());
    assert_eq!(named.len(), 1, "an unrelated progressing turn does not excuse a silent turn on the same thread");
    assert!(named[0].1.contains("wake_queued_undelivered"));

    queue(&mut case, Some(1), vec![turn(own, 1), turn(ThreadId::generate(), 10)]);
    assert!(overdue(&case.plan()).is_empty(), "a progressing own turn is still ahead even with a silent peer");
}

#[test]
fn a_queued_wake_at_the_harness_cap_waits_only_for_progressing_work() {
    let mut case = running(30);
    telemetry(&mut case, vec![record(start(), Some(30))], false);
    let peer = ThreadId::generate();
    queue(&mut case, Some(1), vec![turn(peer.clone(), 1)]);
    assert!(overdue(&case.plan()).is_empty(), "a full harness cap has a progressing turn ahead");
    queue(&mut case, Some(2), vec![turn(peer.clone(), 1)]);
    assert_eq!(overdue(&case.plan()).len(), 1, "an unrelated running turn below the cap is not ahead");
    queue(&mut case, Some(1), vec![turn(peer.clone(), 10)]);
    assert_eq!(overdue(&case.plan()).len(), 1, "the full cap has no progress ahead");
    queue(&mut case, Some(1), vec![turn(peer, 10), turn(ThreadId::generate(), 1)]);
    assert!(overdue(&case.plan()).is_empty(), "one progressing turn can free a slot");
    queue(&mut case, Some(1), Vec::new());
    assert_eq!(overdue(&case.plan()).len(), 1, "no running turn is ahead");
    queue(&mut case, None, Vec::new());
    assert_eq!(overdue(&case.plan()).len(), 1, "no running turn with an unknown cap");
}

#[test]
fn delivered_wakes_wait_for_earlier_progress_on_their_thread_or_at_the_cap() {
    for delivered in [false, true] {
        let mut case = running(30);
        let own = attempt_thread(&case);
        let mut wake = record(start(), Some(30));
        wake.delivered_at = delivered.then(|| ago(20));
        telemetry(&mut case, vec![wake], false);
        queue(&mut case, Some(1), vec![turn(own.clone(), 1)]);
        assert!(overdue(&case.plan()).is_empty(), "delivered {delivered}: earlier own-thread progress");
        queue(&mut case, Some(1), vec![turn(own.clone(), 10), turn(ThreadId::generate(), 1)]);
        let named = overdue(&case.plan());
        assert_eq!(named.len(), 1, "delivered {delivered}: silent own-thread work still reports");
        assert!(named[0].1.contains(if delivered { "wake_waiting_capacity" } else { "wake_queued_undelivered" }));
        queue(&mut case, Some(1), vec![turn(ThreadId::generate(), 1)]);
        assert!(overdue(&case.plan()).is_empty(), "delivered {delivered}: a peer progresses at full cap");
        queue(&mut case, Some(1), vec![turn(ThreadId::generate(), 10)]);
        assert_eq!(overdue(&case.plan()).len(), 1, "delivered {delivered}: a silent peer still reports");
        queue(
            &mut case,
            Some(1),
            vec![WakeQueueTurn { wake: Some(start()), ..turn(own.clone(), 1) }, turn(ThreadId::generate(), 10)],
        );
        assert_eq!(
            overdue(&case.plan()).len(),
            1,
            "delivered {delivered}: its own progress cannot excuse a silent peer"
        );
        queue(&mut case, Some(1), vec![WakeQueueTurn { wake: Some(start()), ..turn(own, 1) }]);
        assert_eq!(overdue(&case.plan()).len(), 1, "delivered {delivered}: its own handler is not ahead");
    }
}

#[test]
fn a_held_turn_and_the_worker_stall_limit_excuse_only_healthy_queues() {
    let mut case = running(30);
    let own = attempt_thread(&case);
    let mut wake = record(start(), Some(30));
    wake.delivered_at = Some(ago(20));
    telemetry(&mut case, vec![wake], false);
    queue(&mut case, Some(1), vec![turn(own.clone(), 7)]);
    assert_eq!(overdue(&case.plan()).len(), 1, "five minutes is the fallback for older queue evidence");
    let worker = case.colony.iter_mut().find(|e| e.ant == p("dev-a")).unwrap();
    worker.wake_telemetry.as_mut().unwrap().queue.as_mut().unwrap().stall_report_ms = Some(600_000);
    assert!(overdue(&case.plan()).is_empty(), "the configured ten-minute stall clock still considers it healthy");
    queue(&mut case, Some(1), vec![WakeQueueTurn { held: true, ..turn(own.clone(), 30) }]);
    assert!(overdue(&case.plan()).is_empty(), "the daemon is holding the prompt for an external wait");
    queue(&mut case, Some(1), vec![turn(own, 11)]);
    assert_eq!(overdue(&case.plan()).len(), 1, "past the configured silence bound it is still reported");
}

#[test]
fn progress_age_uses_the_workers_heartbeat_clock() {
    let mut case = running(30);
    let own = attempt_thread(&case);
    let mut wake = record(start(), Some(30));
    wake.delivered_at = Some(ago(20));
    telemetry(&mut case, vec![wake], false);
    queue(&mut case, Some(1), vec![turn(own, -1)]);
    let worker = case.colony.iter_mut().find(|e| e.ant == p("dev-a")).unwrap();
    worker.heartbeat_at = ago(-10);
    assert_eq!(overdue(&case.plan()).len(), 1, "the entry's clock sees nine minutes of silence");
    let worker = case.colony.iter_mut().find(|e| e.ant == p("dev-a")).unwrap();
    worker.heartbeat_at = ago(-1);
    assert!(overdue(&case.plan()).is_empty());
}

#[test]
fn a_spend_cap_names_the_held_ant_for_its_wakes_without_an_overdue_item() {
    let mut case = running(30);
    let mut wake = record(start(), Some(30));
    wake.delivered_at = Some(ago(10));
    wake.reconcile_attempts = 0;
    wake.reconciled_at = None;
    wake.capacity_hold = Some(WakeCapacityHold::SpendCap);
    telemetry(&mut case, vec![wake.clone()], false);
    case.colony.iter_mut().filter(|e| e.ant == p("dev-a")).for_each(|e| {
        e.spend_cap = Some(ants_proto::DailySpendCap { since: ago(10), until: ago(-10) });
    });
    let plan = case.plan();
    assert!(overdue(&plan).is_empty());
    assert!(unknown(&plan));
    assert!(plan.digest.items.iter().any(|i| i.concern == Concern::Held && i.line.contains("00:00 UTC")));
    wake.started_at = Some(ago(1));
    telemetry(&mut case, vec![wake], false);
    assert!(overdue(&case.plan()).is_empty());
}

#[test]
fn missing_cut_or_unreconciled_evidence_is_unknown() {
    let mut case = running(30);
    let plan = case.plan();
    assert!(overdue(&plan).is_empty() && unknown(&plan), "a daemon putting no wake records");
    for truncated in [false, true] {
        telemetry(&mut case, Vec::new(), truncated);
        let plan = case.plan();
        assert!(overdue(&plan).is_empty() && unknown(&plan), "no record, truncated: {truncated}");
    }
    let mut unreconciled = record(start(), Some(30));
    unreconciled.reconcile_attempts = 0;
    unreconciled.reconciled_at = None;
    telemetry(&mut case, vec![unreconciled], false);
    let plan = case.plan();
    assert!(overdue(&plan).is_empty() && unknown(&plan), "its daemon has not tried to recover it yet");
    telemetry(&mut case, vec![record(start(), Some(30))], false);
    case.failed_holders.insert(p("dev-a"));
    let plan = case.plan();
    assert!(overdue(&plan).is_empty() && unknown(&plan), "an unreadable queue of its ant");
    case.failed_holders.clear();
    let plan = case.plan_with_colony(None);
    assert!(overdue(&plan).is_empty() && unknown(&plan), "an unreadable colony");
}

#[test]
fn an_ant_its_daemon_does_not_serve_is_held_not_overdue() {
    let mut case = running(30);
    telemetry(&mut case, vec![record(start(), Some(30))], false);
    case.colony.iter_mut().filter(|e| e.ant == p("dev-a")).for_each(|e| {
        e.paused = Some(ants_proto::Paused { since: ago(30), by: None });
    });
    let plan = case.plan();
    assert_eq!(concerns(&plan), [(Concern::Held, "sq-run".to_owned())]);
    assert!(unknown(&plan));
    case.colony.retain(|e| e.ant != p("dev-a"));
    let plan = case.plan();
    assert_eq!(concerns(&plan), [(Concern::Held, "sq-run".to_owned())]);
    assert!(unknown(&plan));
}

#[test]
fn disabled_dispatch_does_not_hide_an_overdue_wake_of_an_attempt_in_hand() {
    let mut case = running(30);
    telemetry(&mut case, vec![record(start(), Some(30))], false);
    case.colony.iter_mut().filter(|e| e.ant == p("dev-a")).for_each(|e| e.dispatch = Some(false));
    let plan = case.plan();
    assert!(plan.digest.items.iter().all(|item| item.concern == Concern::OverdueWake));
    assert_eq!(overdue(&plan).len(), 1);
    assert!(overdue(&plan)[0].1.contains("wake_queued_undelivered"));
    assert!(!unknown(&plan));
}

#[test]
fn an_armed_wait_and_a_superseded_wake_name_nothing() {
    let mut case =
        Case::new("zelda", "squid", vec![task("run")], vec![due("run", ant("dev-a"), DueReason::Parked, 30)]);
    telemetry(&mut case, vec![record(start(), Some(30))], false);
    let plan = case.plan();
    assert!(overdue(&plan).is_empty(), "the start wake's turn passed once the attempt set a wait");
    assert!(!unknown(&plan), "an armed wait expects no wake");
    let mut later = running(30);
    telemetry(&mut later, vec![record(start_wake_id(&id("run"), 2), Some(30))], false);
    assert!(overdue(&later.plan()).is_empty(), "an earlier attempt's wake");
}

#[test]
fn a_fired_wait_wake_is_its_own_episode() {
    for kind in [WaitKind::Time, WaitKind::Command] {
        a_fired_wait_of_kind_wake_is_its_own_episode(kind);
    }
}

/// A fired wait of `kind`, the daemon's wait on background commands as much as any other.
fn a_fired_wait_of_kind_wake_is_its_own_episode(kind: WaitKind) {
    let mut parked = due("run", ant("dev-a"), DueReason::Parked, 60);
    let on = (kind == WaitKind::Command).then(|| "scripts/check.sh (pid 7)".to_owned());
    parked.wait = Some(WaitSpec { review_target: None, kind, on, deadline: Utc::now() + TimeDelta::hours(1) });
    let mut case = Case::new("zelda", "squid", vec![task("run")], vec![parked]);
    let stored = &mut case.boards[0].tasks[0].task;
    let wait = stored.wait.as_mut().unwrap();
    wait.fired = Some(WaitFiring { outcome: WaitOutcome::Fired, at: ago(30), supplier: None, output: None });
    stored.state = TaskState::Active;
    let wait_wake = wait.wake_id(&id("run"));
    let entry = &mut case.entries[0];
    entry.reason = DueReason::WaitFired;
    entry.since = ago(30);
    telemetry(&mut case, vec![record(start(), Some(60))], false);
    let plan = case.plan();
    assert!(overdue(&plan).is_empty(), "{kind:?}");
    assert!(unknown(&plan), "{kind:?}: the fired wait's own wake has no record yet");
    telemetry(&mut case, vec![record(wait_wake.clone(), None)], false);
    let named = overdue(&case.plan());
    assert_eq!(named.len(), 1, "{kind:?}: {named:?}");
    assert_eq!(named[0].0, wait_wake);
    assert!(named[0].1.contains("fired wait's wake") && named[0].1.contains("wake_not_queued"), "{}", named[0].1);
    let mut fresh = running(30);
    telemetry(&mut fresh, vec![record(start(), Some(30))], false);
    assert_ne!(
        case.plan().digest.wake_id(&p("zelda")),
        fresh.plan().digest.wake_id(&p("zelda")),
        "{kind:?}: a new wake of the task is told again"
    );
}

#[test]
fn only_the_boards_lead_hears_of_an_overdue_wake() {
    let mut case = Case::new("dev-c", "web", vec![task("run")], vec![due("run", ant("dev-d"), DueReason::Running, 30)]);
    let entry = case.colony.iter_mut().find(|e| e.ant == p("dev-d")).unwrap();
    entry.wake_telemetry =
        Some(WakeTelemetry { version: 1, truncated: false, wakes: vec![record(start(), Some(30))], queue: None });
    assert_eq!(concerns(&case.plan()), [(Concern::OverdueWake, "sq-run".to_owned())]);
    let text = case.plan().digest.text();
    assert!(text.contains("Woken, but the turn never started:"), "{text}");
    case.me = "zelda";
    assert!(case.plan().digest.items.is_empty());
}
