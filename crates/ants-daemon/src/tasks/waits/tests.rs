//! Tests of the daemon's wait on background commands: it fires on the harness's own turn with no wake, the turn being
//! the ant's prompt, unless the ant set the wait since that turn started; their end seen by the pool fires it and wakes the ant; a harness stopped while they run fails it
//! and wakes the ant saying so; the end of an earlier wait's commands fires nothing, that of one replaced while armed
//! included; the daemon's own wait never replaces one declared meanwhile; an end told by the pool before the wait is
//! recorded is held for it, not lost or taken for another; and the dispatcher leaves such fired waits alone. A
//! declared wait watches the commands its `on` names, all of them when it has none, and lasts the ant's
//! `prompt_timeout` by default.

use ants_proto::{TaskId, TaskState, WaitOutcome};

use super::*;
use crate::tasks::attempts::tests::Fixture;
use crate::tasks::keeper::tests::applied;

/// A task of dev-b parked by its daemon on background commands: the task, the fence, the thread and the wait's token.
async fn parked(fx: &Fixture) -> (TaskId, u64, ThreadId, u64) {
    let (task, fence, thread) = fx.started("Run the checks", "m1").await;
    let deadline = Utc::now() + TimeDelta::hours(1);
    let wait = WaitSpec { kind: WaitKind::Command, on: Some("scripts/check.sh (pid 7)".to_owned()), deadline };
    let token = match fx.ask(&task, fence, TaskChange::WaitSet { wait }).await {
        Some(ants_proto::TaskOutcome::Applied { last, .. }) => last,
        other => panic!("{other:?} rather than applied"),
    };
    (task, fence, thread, token)
}

fn fired(fx_task: &ants_proto::Task) -> Option<WaitOutcome> {
    fx_task.wait.as_ref().and_then(|w| w.fired.as_ref()).map(|f| f.outcome)
}

#[tokio::test]
async fn the_harness_own_turn_fires_the_wait_with_no_wake() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, _, thread, _) = parked(&fx).await;

    own_turn(&fx.attempts(), &thread, SystemTime::now()).await;

    let task = fx.task(&task).await.task;
    assert_eq!((task.state, fired(&task)), (TaskState::Active, Some(WaitOutcome::Fired)));
    assert!(fx.sent().is_empty(), "the own turn is the prompt: {:?}", fx.sent());
}

#[tokio::test]
async fn a_turn_of_the_harness_s_own_fires_no_wait_the_ant_set_since_it_started() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Run the checks again", "m1").await;
    let began = SystemTime::now();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let deadline = Utc::now() + TimeDelta::hours(1);
    let wait = WaitSpec { kind: WaitKind::Command, on: Some("scripts/check.sh".to_owned()), deadline };
    applied(fx.ask(&task, fence, TaskChange::WaitSet { wait }).await);

    // Its event, held up, is handled only now.
    own_turn(&fx.attempts(), &thread, began).await;
    let now = fx.task(&task).await.task;
    assert_eq!((now.state, fired(&now)), (TaskState::Waiting, None));

    own_turn(&fx.attempts(), &thread, SystemTime::now() + Duration::from_millis(5)).await;
    assert_eq!(fired(&fx.task(&task).await.task), Some(WaitOutcome::Fired), "a turn started since fires it");
}

#[tokio::test]
async fn a_turn_of_the_harness_s_own_fires_the_daemon_s_wait_though_it_was_recorded_after_it_started() {
    let Some(fx) = Fixture::start().await else { return };
    let began = SystemTime::now();
    tokio::time::sleep(Duration::from_millis(5)).await;
    // The daemon parked the task on the commands of the turn before as the harness started its own.
    let (task, _, thread, _) = parked(&fx).await;

    own_turn(&fx.attempts(), &thread, began).await;

    assert_eq!(fired(&fx.task(&task).await.task), Some(WaitOutcome::Fired));
    assert!(fx.sent().is_empty(), "the own turn is the prompt: {:?}", fx.sent());
}

#[tokio::test]
async fn commands_ended_fire_the_wait_and_wake_the_ant() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, _, thread, token) = parked(&fx).await;

    background_ended(&fx.attempts(), &thread, token, BackgroundEnd::Ended).await;

    assert_eq!(fired(&fx.task(&task).await.task), Some(WaitOutcome::Fired));
    let sent = fx.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].thread_id, thread);
    assert!(sent[0].text.contains("scripts/check.sh (pid 7)") && sent[0].text.contains("ended"), "{}", sent[0].text);
}

#[tokio::test]
async fn a_harness_stopped_while_the_commands_run_fails_the_wait_and_wakes_the_ant_saying_so() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, _, thread, token) = parked(&fx).await;

    // The end of the commands of an earlier wait fires nothing.
    background_ended(&fx.attempts(), &thread, token - 1, BackgroundEnd::Stopped).await;
    assert_eq!(fx.task(&task).await.task.state, TaskState::Waiting);

    background_ended(&fx.attempts(), &thread, token, BackgroundEnd::Stopped).await;
    // Told twice, as a pool tick and a stop may: one firing, one wake.
    background_ended(&fx.attempts(), &thread, token, BackgroundEnd::Stopped).await;

    let task = fx.task(&task).await.task;
    assert_eq!((task.state, fired(&task)), (TaskState::Active, Some(WaitOutcome::CannotFire)));
    let sent = fx.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0].text.contains("was stopped while they ran"), "{}", sent[0].text);
}

#[tokio::test]
async fn the_end_of_commands_whose_wait_was_replaced_fires_nothing() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread, token) = parked(&fx).await;
    let deadline = Utc::now() + TimeDelta::hours(1);
    let wait = WaitSpec { kind: WaitKind::Command, on: Some("scripts/e2e.sh".to_owned()), deadline };
    applied(fx.ask(&task, fence, TaskChange::WaitSet { wait }).await);

    background_ended(&fx.attempts(), &thread, token, BackgroundEnd::Ended).await;

    let task = fx.task(&task).await.task;
    assert_eq!((task.state, fired(&task)), (TaskState::Waiting, None));
    assert!(fx.sent().is_empty(), "{:?}", fx.sent());
}

#[tokio::test]
async fn the_daemon_s_own_wait_never_replaces_one_declared_meanwhile() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Declared by the next turn", "m1").await;
    let attempts = fx.attempts();
    let held = attempts.held_on(&thread).await.unwrap();
    let wait = WaitSpec { kind: WaitKind::Time, on: None, deadline: Utc::now() + TimeDelta::hours(1) };
    applied(fx.ask(&task, fence, TaskChange::WaitSet { wait }).await);

    let command = Background { pid: 7, start: 1, command: "scripts/check.sh".to_owned() };
    super::park(&attempts, &held, &[command], Watching::told(BackgroundEnd::Stopped)).await;

    let task = fx.task(&task).await.task;
    assert_eq!(task.wait.as_ref().map(|w| (w.kind, w.is_armed())), Some((WaitKind::Time, true)));
    assert!(fx.sent().is_empty(), "{:?}", fx.sent());
}

#[test]
fn an_end_told_before_the_wait_is_recorded_is_held_for_it_and_one_told_after_is_sent_under_its_token() {
    let thread = ThreadId::generate();
    let (events, mut received) = Events::channel();

    // The harness stopped while the wait was being recorded: the stop is held, and a later end told does not hide it.
    let (early, tell) = watching(&events, &thread);
    tell(BackgroundEnd::Stopped);
    tell(BackgroundEnd::Ended);
    assert_eq!(early.arm(7), Some(BackgroundEnd::Stopped));
    assert!(received.try_recv().is_err(), "nothing sent before the wait has its token");

    let (late, tell) = watching(&events, &thread);
    assert_eq!(late.arm(8), None);
    tell(BackgroundEnd::Stopped);
    match received.try_recv() {
        Ok(Event::Background { thread: told, token: 8, end: BackgroundEnd::Stopped }) => assert_eq!(told, thread),
        other => panic!("{other:?} rather than the stop under token 8"),
    }
}

#[test]
fn only_a_fired_wait_on_commands_is_left_to_this_module() {
    let due = |reason, kind| TaskDue {
        task: "sq-1".parse().unwrap(),
        holder: ants_proto::Assignee::Ant { ant: ants_test_support::user("dev-b") },
        reason,
        priority: 2,
        created_at: Utc::now(),
        kind: Default::default(),
        area: None,
        thread: None,
        since: Utc::now(),
        fence: Some(3),
        wait: Some(WaitSpec { kind, on: None, deadline: Utc::now() }),
    };
    assert!(is_watched_here(&due(DueReason::WaitFired, WaitKind::Command)));
    assert!(!is_watched_here(&due(DueReason::WaitFired, WaitKind::Person)));
    assert!(!is_watched_here(&due(DueReason::Parked, WaitKind::Command)));
}

#[test]
fn a_wait_watches_the_commands_it_names_and_all_of_them_only_when_it_names_nothing() {
    let running = |pid: i32, command: &str| Background { pid, start: 1, command: command.to_owned() };
    let left = vec![running(7, "sh scripts/check.sh"), running(8, "cargo build --release")];
    assert_eq!(named(Some("cargo build"), left.clone()), vec![left[1].clone()]);
    assert_eq!(named(Some(" scripts/check.sh "), left.clone()), vec![left[0].clone()], "trimmed");
    let unmatched = if cfg!(windows) { left.clone() } else { Vec::new() };
    assert_eq!(named(Some("npm test"), left.clone()), unmatched, "naming none of them watches none");
    assert_eq!(named(Some(&on_text(&left)), left.clone()), left, "as the daemon names them");
    assert_eq!(named(Some(&on_text(&left[1..])), left.clone()), vec![left[1].clone()]);
    assert_eq!(named(None, left.clone()), left);
    assert_eq!(named(Some(""), left.clone()), left);
}

#[test]
fn a_wait_on_background_commands_lasts_the_prompt_timeout_at_most_a_day() {
    let hours = |h| Some(TimeDelta::hours(h));
    let defaults = Deadlines::default();
    assert_eq!(defaults.of(WaitKind::Command), hours(24));
    assert_eq!(
        defaults.with_command(Some(Duration::from_mins(30))).of(WaitKind::Command),
        Some(TimeDelta::minutes(30))
    );
    assert_eq!(defaults.with_command(Some(Duration::from_hours(72))).of(WaitKind::Command), hours(24));
    assert_eq!(defaults.with_command(None).of(WaitKind::Command), hours(24));
}
