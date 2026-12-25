//! Tests of the checker of the waits an ant declares, over a server with the task board and dev-b's daemon: a wait on a
//! time fires at its deadline, and a wait on a task still open or a command with no watcher fires `deadline`; a wait
//! on a task fires as the task closes, heard from the log, and one on no such task, or on the waiting task itself, can
//! no longer fire; a message of the
//! person waited on, or of the board's owner for them, fires the strict wait as answered but another human's or a
//! child task closing does not, and ordinary messages do
//! not supply input (the waits checked by a trail are tested in [`super::pull_request`] and [`super::ci_run`]);
//! a wait on a blocker on another board fires as it closes, which readies the task blocked by it, a dependency found
//! after the task was created too;
//! a wait replaced while armed fires no more, even when its firing races the replacement.
//! Then the parts each relies on: the id of the wake a new wait replaces, and the deadlines' defaults.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

use ants_proto::{
    Assignee, DepKind, Dependency, DueReason, Resolution, TASK_QUEUE_BUCKET, TaskChange, TaskDraft, TaskDue, TaskId,
    TaskOp, TaskRequest, ThreadId, WaitKind, WaitOutcome, WaitSpec, subject,
};
use ants_test_support::{human as person, user as p};
use chrono::{TimeDelta, Utc};
use tokio::sync::watch;

use super::*;
use crate::bus::relayed;
use crate::tasks::attempts::tests::{BOUND, Fixture, quiet};
use crate::tasks::keeper::tests::{add_board, applied, create, create_on, human};
use crate::tasks::waits::{Deadlines, prompted, replaced_wake, wake_id};
use ants_client::tasks::TaskHistory;

/// A wait of `kind` on `on`, its deadline `after` from now.
pub(super) fn wait(kind: WaitKind, on: Option<&str>, after: TimeDelta) -> WaitSpec {
    WaitSpec { review_target: None, kind, on: on.map(str::to_owned), deadline: Utc::now() + after }
}

/// A task of the human's, assigned to `assignee`, a dotted child of `parent` when one is named.
async fn made(fx: &Fixture, title: &str, assignee: Assignee, parent: Option<&TaskId>) -> TaskId {
    let mut request = create(&human(), title, |d| d.assignee = Some(assignee));
    if let TaskOp::Create { parent: under, .. } = &mut request.op {
        *under = parent.cloned();
    }
    applied(fx.lead.ask(&request).await.unwrap()).0
}

/// Close `task` done, as the human.
async fn close(fx: &Fixture, task: &TaskId) {
    let change = TaskChange::closed(Resolution::Done, "merged", None);
    let request = TaskRequest::new(&human(), TaskOp::Change { task: task.clone(), change });
    applied(fx.lead.ask(&request).await.unwrap());
}

/// How the wait of `task` fired, if it did.
pub(super) fn fired(history: &TaskHistory) -> Option<WaitOutcome> {
    history.task.wait.as_ref().and_then(|w| w.fired.as_ref()).map(|f| f.outcome)
}

/// A deadline near enough to wait out: the checker takes deadlines from the wall clock, which no test can advance, so
/// a firing at one is waited for in real time.
pub(super) const SOON: TimeDelta = TimeDelta::milliseconds(300);

/// Run dev-b's checker, fed what is due as the dispatcher reads it, until the wait of `task` fired or 10 seconds
/// passed, with `env` for its programs.
async fn checked(fx: &Fixture, task: &TaskId, env: &BTreeMap<String, String>) -> Option<WaitOutcome> {
    checked_with(fx, task, env, Remote::default(), |history| fired(history).is_some()).await.and_then(|h| fired(&h))
}

/// Run dev-b's checker as [`checked`] does, its waits checked by a trail taking `remote`, until the history of `task`
/// is `done` or 10 seconds passed: the history then.
pub(super) async fn checked_with(
    fx: &Fixture,
    task: &TaskId,
    env: &BTreeMap<String, String>,
    remote: Remote<'_>,
    done: impl Fn(&TaskHistory) -> bool,
) -> Option<TaskHistory> {
    checked_by(fx, env, remote, fx.until_within(BOUND, async || Some(fx.task(task).await).filter(&done))).await
}

/// Run dev-b's checker, fed what is due as the dispatcher reads it, with `env` for its programs and its waits checked
/// by a trail taking `remote`, while `body` runs.
pub(super) async fn checked_by<T>(
    fx: &Fixture,
    env: &BTreeMap<String, String>,
    remote: Remote<'_>,
    body: impl Future<Output = T>,
) -> T {
    let attempts = fx.attempts();
    let (entries, receiver) = watch::channel(Vec::<TaskDue>::new());
    let workdir = std::env::temp_dir();
    let checker = Checker { attempts: &attempts, js: &fx.js, entries: receiver, workdir: &workdir, env, remote };
    // Subscribed before the first read, so that no change of the queue after it goes unheard.
    let mut queued = relayed::subscribe(&fx.client, subject::kv_all(TASK_QUEUE_BUCKET)).await.unwrap();
    fx.client.flush().await.unwrap();
    let feed = crate::sync::boxed(|| async {
        loop {
            let due = fx.stores.due(&p("dev-b")).await.unwrap();
            entries.send_if_modified(|was| {
                let changed = *was != due;
                *was = due;
                changed
            });
            queued.next().await;
        }
    });
    tokio::select! {
        () = Box::pin(checker.run()) => unreachable!("the checker runs until dropped"),
        () = feed => unreachable!("fed until dropped"),
        out = body => out,
    }
}

/// Park the attempt of `task` on `spec`.
pub(super) async fn park(fx: &Fixture, task: &TaskId, fence: u64, spec: WaitSpec) {
    applied(fx.ask(task, fence, TaskChange::WaitSet { wait: spec }).await);
}

#[tokio::test]
async fn a_wait_on_a_time_fires_at_its_deadline_and_one_on_an_open_task_fires_deadline() {
    let Some(fx) = Fixture::start().await else { return };
    let none = BTreeMap::new();
    let (timed, fence, _) = fx.started("Wait a second", "m1").await;
    park(&fx, &timed, fence, wait(WaitKind::Time, None, SOON)).await;
    assert_eq!(checked(&fx, &timed, &none).await, Some(WaitOutcome::Fired));

    let open = made(&fx, "Never closed", Assignee::Human { human: person() }, None).await;
    let (waiting, fence, _) = fx.started("Wait on it", "m1").await;
    park(&fx, &waiting, fence, wait(WaitKind::Task, Some(open.as_str()), SOON)).await;
    assert_eq!(checked(&fx, &waiting, &none).await, Some(WaitOutcome::Deadline));
}

#[tokio::test]
async fn an_unwatched_command_wait_wakes_the_attempt_once_at_its_deadline() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Run the checks", "m1").await;
    let spec = wait(WaitKind::Command, Some("scripts/check.sh"), SOON);
    let (_, token) = applied(fx.ask(&task, fence, TaskChange::WaitSet { wait: spec }).await);

    let history = checked_with(&fx, &task, &BTreeMap::new(), Remote::default(), |_| !fx.sent().is_empty())
        .await
        .expect("the deadline wakes the attempt even without a harness watcher");
    assert_eq!(fired(&history), Some(WaitOutcome::Deadline));
    assert_eq!(history.task.live_attempt().unwrap().fence, fence);

    crate::tasks::waits::background_ended(&fx.attempts(), &thread, token, crate::pool::BackgroundEnd::Ended).await;
    let sent = fx.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].thread_id, thread);
    assert!(sent[0].text.contains("deadline") && sent[0].text.contains("scripts/check.sh"), "{sent:?}");
}

async fn fires_from_task_log(fx: &Fixture, waiting: &TaskId, blocker: &TaskId) {
    let task_watch = ants_test_support::TaskWatch::new(blocker);
    let _observing = task_watch.capture();
    let attempts = fx.attempts();
    let mut due = fx.stores.due(&p("dev-b")).await.unwrap();
    due.retain(|entry| &entry.task == waiting);
    // Keep the queue snapshot fixed so closing the blocker only wakes the checker through the log.
    let (_entries, entries) = watch::channel(due);
    let env = BTreeMap::new();
    let workdir = std::env::temp_dir();
    let checker =
        Checker { attempts: &attempts, js: &fx.js, entries, workdir: &workdir, env: &env, remote: Remote::default() };
    let closing = async {
        task_watch.ready().await;
        assert_eq!(fired(&fx.task(waiting).await), None, "waits while the blocker is open");
        close(fx, blocker).await;
        task_watch.received().await;
        let history =
            fx.until_within(BOUND, async || Some(fx.task(waiting).await).filter(|h| fired(h).is_some())).await;
        assert_eq!(history.as_ref().and_then(fired), Some(WaitOutcome::Fired), "heard from the log");
    };
    tokio::select! {
        () = Box::pin(checker.run()) => unreachable!("the checker runs until dropped"),
        () = closing => {}
    }
}

#[tokio::test]
async fn a_wait_on_a_task_fires_as_it_closes_and_one_on_no_such_task_cannot_fire() {
    let Some(fx) = Fixture::start().await else { return };
    let none = BTreeMap::new();
    let other = made(&fx, "The schema", Assignee::Human { human: person() }, None).await;
    let (waiting, fence, _) = fx.started("Use the schema", "m1").await;
    park(&fx, &waiting, fence, wait(WaitKind::Task, Some(other.as_str()), TimeDelta::days(1))).await;

    fires_from_task_log(&fx, &waiting, &other).await;

    let (missing, fence, _) = fx.started("Wait on nothing", "m1").await;
    park(&fx, &missing, fence, wait(WaitKind::Task, Some("sq-999"), TimeDelta::days(1))).await;
    assert_eq!(checked(&fx, &missing, &none).await, Some(WaitOutcome::CannotFire));
    let (itself, fence, _) = fx.started("Wait on itself", "m1").await;
    park(&fx, &itself, fence, wait(WaitKind::Task, Some(itself.as_str()), TimeDelta::days(1))).await;
    assert_eq!(checked(&fx, &itself, &none).await, Some(WaitOutcome::CannotFire));
}

#[tokio::test]
async fn a_blocker_closing_on_another_board_readies_its_dependent_and_fires_a_wait_on_it() {
    let Some(fx) = Fixture::start().await else { return };
    add_board(&fx.js, "ot").await;
    let assigned = |d: &mut TaskDraft| d.assignee = Some(Assignee::Ant { ant: p("dev-b") });
    let (blocker, _) = applied(fx.lead.ask(&create_on("ot", &human(), "Build the API", assigned)).await.unwrap());
    let (dependent, _) = applied(fx.lead.ask(&create_on("sq", &human(), "Use the API", assigned)).await.unwrap());
    let reason = async |task: &TaskId| {
        fx.stores.due(&p("dev-b")).await.unwrap().into_iter().find(|d| d.task == *task).map(|d| d.reason)
    };
    assert_eq!(reason(&dependent).await, Some(DueReason::Ready));

    // The dependency is found after the task was created, and held on the other board.
    let dep = Dependency { kind: DepKind::Blocks, on: blocker.clone() };
    let request = TaskRequest::new(
        &human(),
        TaskOp::Change { task: dependent.clone(), change: TaskChange::DependencyAdded { dep } },
    );
    applied(fx.lead.ask(&request).await.unwrap());
    assert_eq!(reason(&dependent).await, None, "not due while the blocker on the other board is open");

    let (waiting, fence, _) = fx.started("Wait for the API", "m1").await;
    park(&fx, &waiting, fence, wait(WaitKind::Task, Some(blocker.as_str()), TimeDelta::days(1))).await;
    fires_from_task_log(&fx, &waiting, &blocker).await;

    assert_eq!(reason(&dependent).await, Some(DueReason::Ready), "due as soon as the blocker closed");
}

#[tokio::test]
async fn the_person_answering_on_the_thread_fires_the_wait_as_answered_and_another_user_does_not() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Ask the human", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::Person, Some(person().as_str()), TimeDelta::days(1))).await;

    let attempts = fx.attempts();
    let now = SystemTime::now() + Duration::from_millis(5);
    prompted(&attempts, &thread, &p("dev-a"), false, now, now).await;
    prompted(&attempts, &ThreadId::generate(), &person(), false, now, now).await;
    assert_eq!(fired(&fx.task(&task).await), None, "neither another user nor another thread");
    // A message before the question it would answer, its event held up.
    prompted(&attempts, &thread, &person(), false, now - Duration::from_hours(1), now).await;
    assert_eq!(fired(&fx.task(&task).await), None, "nor a message from before the wait was set");
    prompted(&attempts, &thread, &person(), false, now, now).await;
    let history = fx.task(&task).await;
    assert_eq!(fired(&history), Some(WaitOutcome::Answered));
    assert!(crate::tasks::waits::answered(&history.task), "no wake follows");
}

#[tokio::test]
async fn the_board_s_owner_answering_on_the_thread_answers_a_wait_on_another_and_its_assistant_or_another_human_does_not()
 {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Ask the lead", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::Person, Some("dev-a"), TimeDelta::days(1))).await;

    let attempts = fx.attempts();
    let now = SystemTime::now() + Duration::from_millis(5);
    prompted(&attempts, &thread, &p("carol"), false, now, now).await;
    assert_eq!(fired(&fx.task(&task).await), None, "a human owning nothing answers for no one");
    prompted(&attempts, &thread, &person(), true, now, now).await;
    assert_eq!(fired(&fx.task(&task).await), None, "the owner's assistant answers for no one");
    prompted(&attempts, &thread, &person(), false, now, now).await;
    let history = fx.task(&task).await;
    let firing = history.task.wait.as_ref().and_then(|w| w.fired.as_ref()).unwrap();
    assert_eq!((firing.outcome, firing.supplier.clone()), (WaitOutcome::Answered, Some(person())));
    assert!(crate::tasks::waits::answered(&history.task), "no wake follows: the owner's message is the prompt");
    let mut answers = ants_proto::AnsweredFor::default();
    let told: Vec<_> = history
        .events
        .iter()
        .filter_map(|(_, e)| answers.next(e).map(|(on, by)| (on.to_owned(), by.clone())))
        .collect();
    assert_eq!(told, vec![("dev-a".to_owned(), person())], "the log says it answered for dev-a by its owner");
}

#[tokio::test]
async fn a_child_task_closing_does_not_replace_a_personal_reply() {
    let Some(fx) = Fixture::start().await else { return };
    let none = BTreeMap::new();
    let (task, fence, _) = fx.started("Needs a key", "m1").await;
    let child = made(&fx, "Make the key", Assignee::Human { human: person() }, Some(&task)).await;
    park(&fx, &task, fence, wait(WaitKind::Person, Some(person().as_str()), SOON)).await;
    close(&fx, &child).await;
    assert_eq!(checked(&fx, &task, &none).await, Some(WaitOutcome::Deadline));
}

#[tokio::test]
async fn even_the_named_person_s_ordinary_message_does_not_supply_input() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Needs an SVG", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::Input, Some(person().as_str()), SOON)).await;
    let now = SystemTime::now() + Duration::from_millis(5);
    prompted(&fx.attempts(), &thread, &person(), false, now, now).await;
    assert_eq!(fired(&fx.task(&task).await), None);
    assert_eq!(checked(&fx, &task, &BTreeMap::new()).await, Some(WaitOutcome::Deadline));
}

#[tokio::test]
async fn a_new_wait_replaces_the_wake_of_the_one_before_it_under_the_same_attempt() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, _) = fx.started("Wait twice", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::Time, None, TimeDelta::hours(1))).await;
    let first = fx.task(&task).await;
    assert_eq!(replaced_wake(&first, fence), None, "the attempt's first wait replaces none");
    let first_id = wake_id(&task, fence, first.task.wait.as_ref().unwrap());
    assert!(first_id.starts_with(&format!("task:{task}:{fence}:wait:")), "{first_id}");

    applied(
        fx.ask(&task, fence, TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None })
            .await,
    );
    park(&fx, &task, fence, wait(WaitKind::Time, None, TimeDelta::hours(2))).await;
    let second = fx.task(&task).await;
    assert_eq!(replaced_wake(&second, fence).as_deref(), Some(first_id.as_str()));
    assert_ne!(wake_id(&task, fence, second.task.wait.as_ref().unwrap()), first_id, "one wake per wait");
}

#[tokio::test]
async fn a_wait_replaced_while_armed_fires_no_more_and_the_new_one_does() {
    let Some(fx) = Fixture::start().await else { return };
    let none = BTreeMap::new();
    let (task, fence, _) = fx.started("Wait on the schema instead", "m1").await;
    let other = made(&fx, "The schema", Assignee::Human { human: person() }, None).await;
    let first = wait(WaitKind::Time, None, TimeDelta::milliseconds(600));
    let past = first.deadline + TimeDelta::milliseconds(150);
    park(&fx, &task, fence, first).await;
    let replacing = async {
        // The checker arms the first wait before it is replaced.
        quiet().await;
        park(&fx, &task, fence, wait(WaitKind::Task, Some(other.as_str()), TimeDelta::days(1))).await;
        // Real time, as the deadline replaced is the checker's wall clock: let it pass to show that it fires nothing.
        tokio::time::sleep((past - Utc::now()).to_std().unwrap_or_default()).await;
        assert_eq!(fired(&fx.task(&task).await), None, "the time waited on before is past");
        close(&fx, &other).await;
    };
    let (outcome, ()) = tokio::join!(checked(&fx, &task, &none), replacing);
    assert_eq!(outcome, Some(WaitOutcome::Fired));
}

#[tokio::test]
async fn the_firing_of_a_wait_racing_its_replacement_is_dropped() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Replaced as it fires", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::Time, None, TimeDelta::hours(1))).await;
    let attempts = fx.attempts();
    let firing = || TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None };
    let read = attempts.held_on(&thread).await.unwrap();
    park(&fx, &task, fence, wait(WaitKind::Time, None, TimeDelta::hours(2))).await;
    assert_eq!(attempts.ask_of_wait(&read, firing()).await, None, "read before the wait was replaced");
    assert_eq!(fired(&fx.task(&task).await), None);

    // Any other change meanwhile leaves the wait the one to fire.
    let read = attempts.held_on(&thread).await.unwrap();
    applied(fx.ask(&task, fence, TaskChange::Noted { note: "still waiting".to_owned() }).await);
    assert!(attempts.ask_of_wait(&read, firing()).await.is_some());
    assert_eq!(fired(&fx.task(&task).await), Some(WaitOutcome::Fired));
}

#[tokio::test]
async fn a_wait_s_wake_replaces_that_of_the_last_wait_fired_past_those_replaced_while_armed() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, _) = fx.started("Wait thrice", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::Time, None, TimeDelta::hours(1))).await;
    park(&fx, &task, fence, wait(WaitKind::Time, None, TimeDelta::hours(2))).await;
    let second = fx.task(&task).await;
    assert_eq!(replaced_wake(&second, fence), None, "the first never fired, so it has no wake");
    let second_id = wake_id(&task, fence, second.task.wait.as_ref().unwrap());
    applied(
        fx.ask(&task, fence, TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None })
            .await,
    );
    park(&fx, &task, fence, wait(WaitKind::Time, None, TimeDelta::hours(3))).await;
    park(&fx, &task, fence, wait(WaitKind::Time, None, TimeDelta::hours(4))).await;
    assert_eq!(replaced_wake(&fx.task(&task).await, fence), Some(second_id));
}

#[test]
fn deadlines_default_per_kind_and_refuse_none() {
    let defaults = Deadlines::default();
    assert_eq!(defaults.of(WaitKind::Task), Some(TimeDelta::days(3)));
    assert_eq!(defaults.of(WaitKind::PullRequest), Some(TimeDelta::days(3)));
    assert_eq!(defaults.of(WaitKind::CiRun), Some(TimeDelta::hours(2)));
    assert_eq!(defaults.of(WaitKind::Person), Some(TimeDelta::days(1)));
    assert_eq!(defaults.of(WaitKind::Time), None, "a wait on a time names it");
    assert!(defaults.validate().is_ok());
    let zero = Deadlines { person: Duration::ZERO, ..defaults };
    assert!(zero.validate().is_err());
}
