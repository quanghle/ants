//! Tests of the checker of the waits an ant declares, over a server with the task board and dev-b's daemon: a wait on a
//! time fires at its deadline and one on a task still open fires `deadline`; a wait on a task fires as the task closes,
//! heard from the log, and one on no such task, or on the waiting task itself, can no longer fire; a message of the
//! person waited on fires the wait as answered and one of another user does not; a child task assigned to the person
//! closing fires the wait; a CI run fires once `gh` finds it completed and a reference to no GitHub run can no longer
//! fire. Then the parts each relies on: the reading of a run's URL, the id of the wake a new wait replaces, and the
//! deadlines' defaults.

use std::collections::BTreeMap;
use std::time::Duration;

use ants_proto::{
    Assignee, Resolution, TaskChange, TaskDue, TaskId, TaskOp, TaskRequest, ThreadId, WaitKind, WaitOutcome, WaitSpec,
};
use ants_test_support::{human as person, user as p};
use chrono::{TimeDelta, Utc};
use tokio::sync::watch;

use super::*;
use crate::tasks::attempts::tests::Fixture;
use crate::tasks::keeper::tests::{applied, create, human};
use crate::tasks::waits::{Deadlines, prompted, replaced_wake, wake_id};
use ants_client::tasks::TaskHistory;

/// A wait of `kind` on `on`, its deadline `after` from now.
pub(super) fn wait(kind: WaitKind, on: Option<&str>, after: TimeDelta) -> WaitSpec {
    WaitSpec { kind, on: on.map(str::to_owned), deadline: Utc::now() + after }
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
    let change = TaskChange::Closed { resolution: Resolution::Done, reason: "merged".to_owned() };
    let request = TaskRequest::new(&human(), TaskOp::Change { task: task.clone(), change });
    applied(fx.lead.ask(&request).await.unwrap());
}

/// How the wait of `task` fired, if it did.
pub(super) fn fired(history: &TaskHistory) -> Option<WaitOutcome> {
    history.task.wait.as_ref().and_then(|w| w.fired.as_ref()).map(|f| f.outcome)
}

/// Run dev-b's checker, fed what is due as the dispatcher reads it, until the wait of `task` fired or 10 seconds
/// passed, with `env` for its programs.
async fn checked(fx: &Fixture, task: &TaskId, env: &BTreeMap<String, String>) -> Option<WaitOutcome> {
    checked_with(fx, task, env, PullRequests::default(), |history| fired(history).is_some())
        .await
        .and_then(|h| fired(&h))
}

/// Run dev-b's checker as [`checked`] does, its waits on pull requests taking `pull_requests`, until the history of
/// `task` is `done` or 10 seconds passed: the history then.
pub(super) async fn checked_with(
    fx: &Fixture,
    task: &TaskId,
    env: &BTreeMap<String, String>,
    pull_requests: PullRequests<'_>,
    done: impl Fn(&TaskHistory) -> bool,
) -> Option<TaskHistory> {
    let attempts = fx.attempts();
    let (entries, receiver) = watch::channel(Vec::<TaskDue>::new());
    let workdir = std::env::temp_dir();
    let checker = Checker { attempts: &attempts, js: &fx.js, entries: receiver, workdir: &workdir, env, pull_requests };
    let feed = async {
        loop {
            let due = fx.stores.due(&p("dev-b")).await.unwrap();
            entries.send_if_modified(|was| {
                let changed = *was != due;
                *was = due;
                changed
            });
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let outcome = async {
        let until = tokio::time::Instant::now() + Duration::from_secs(10);
        while tokio::time::Instant::now() < until {
            let history = fx.task(task).await;
            if done(&history) {
                return Some(history);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        None
    };
    tokio::select! {
        () = Box::pin(checker.run()) => unreachable!("the checker runs until dropped"),
        () = feed => unreachable!("fed until dropped"),
        outcome = outcome => outcome,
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
    park(&fx, &timed, fence, wait(WaitKind::Time, None, TimeDelta::seconds(1))).await;
    assert_eq!(checked(&fx, &timed, &none).await, Some(WaitOutcome::Fired));

    let open = made(&fx, "Never closed", Assignee::Human { human: person() }, None).await;
    let (waiting, fence, _) = fx.started("Wait on it", "m1").await;
    park(&fx, &waiting, fence, wait(WaitKind::Task, Some(open.as_str()), TimeDelta::seconds(1))).await;
    assert_eq!(checked(&fx, &waiting, &none).await, Some(WaitOutcome::Deadline));
}

#[tokio::test]
async fn a_wait_on_a_task_fires_as_it_closes_and_one_on_no_such_task_cannot_fire() {
    let Some(fx) = Fixture::start().await else { return };
    let none = BTreeMap::new();
    let other = made(&fx, "The schema", Assignee::Human { human: person() }, None).await;
    let (waiting, fence, _) = fx.started("Use the schema", "m1").await;
    park(&fx, &waiting, fence, wait(WaitKind::Task, Some(other.as_str()), TimeDelta::days(1))).await;

    let closing = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(fired(&fx.task(&waiting).await), None, "waits while the task is open");
        close(&fx, &other).await;
    };
    let (outcome, ()) = tokio::join!(checked(&fx, &waiting, &none), closing);
    assert_eq!(outcome, Some(WaitOutcome::Fired), "heard from the log");

    let (missing, fence, _) = fx.started("Wait on nothing", "m1").await;
    park(&fx, &missing, fence, wait(WaitKind::Task, Some("sq-999"), TimeDelta::days(1))).await;
    assert_eq!(checked(&fx, &missing, &none).await, Some(WaitOutcome::CannotFire));
    let (itself, fence, _) = fx.started("Wait on itself", "m1").await;
    park(&fx, &itself, fence, wait(WaitKind::Task, Some(itself.as_str()), TimeDelta::days(1))).await;
    assert_eq!(checked(&fx, &itself, &none).await, Some(WaitOutcome::CannotFire));
}

#[tokio::test]
async fn the_person_answering_on_the_thread_fires_the_wait_as_answered_and_another_user_does_not() {
    let Some(fx) = Fixture::start().await else { return };
    let (task, fence, thread) = fx.started("Ask the human", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::Person, Some(person().as_str()), TimeDelta::days(1))).await;

    let attempts = fx.attempts();
    prompted(&attempts, &thread, &p("dev-a")).await;
    prompted(&attempts, &ThreadId::generate(), &person()).await;
    assert_eq!(fired(&fx.task(&task).await), None, "neither another user nor another thread");
    prompted(&attempts, &thread, &person()).await;
    let history = fx.task(&task).await;
    assert_eq!(fired(&history), Some(WaitOutcome::Answered));
    assert!(crate::tasks::waits::answered(&history.task), "no wake follows");
}

#[tokio::test]
async fn a_child_task_of_the_person_closing_fires_the_wait_on_the_person() {
    let Some(fx) = Fixture::start().await else { return };
    let none = BTreeMap::new();
    let (task, fence, _) = fx.started("Needs a key", "m1").await;
    let child = made(&fx, "Make the key", Assignee::Human { human: person() }, Some(&task)).await;
    park(&fx, &task, fence, wait(WaitKind::Person, Some(person().as_str()), TimeDelta::days(1))).await;

    let closing = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(fired(&fx.task(&task).await), None, "waits while the child is open");
        close(&fx, &child).await;
    };
    let (outcome, ()) = tokio::join!(checked(&fx, &task, &none), closing);
    assert_eq!(outcome, Some(WaitOutcome::Fired));
}

#[cfg(unix)]
#[tokio::test]
async fn a_ci_run_fires_once_completed_and_a_reference_to_no_github_run_cannot_fire() {
    let Some(fx) = Fixture::start().await else { return };
    let root = ants_test_support::scratch_dir("waits-ci-run");
    ants_test_support::executable(&root.join("gh"), "#!/bin/sh\nprintf '%s' '{\"status\":\"completed\"}'\n");
    let env = BTreeMap::from([("PATH".to_owned(), root.to_str().unwrap().to_owned())]);

    let (task, fence, _) = fx.started("Wait for CI", "m1").await;
    let run = "https://github.com/o/r/actions/runs/42";
    park(&fx, &task, fence, wait(WaitKind::CiRun, Some(run), TimeDelta::hours(2))).await;
    assert_eq!(checked(&fx, &task, &env).await, Some(WaitOutcome::Fired));

    let (task, fence, _) = fx.started("Wait for Forgejo", "m1").await;
    let run = "https://dev.example.net/o/r/actions/runs/42";
    park(&fx, &task, fence, wait(WaitKind::CiRun, Some(run), TimeDelta::hours(2))).await;
    assert_eq!(checked(&fx, &task, &env).await, Some(WaitOutcome::CannotFire));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn a_run_is_read_from_its_github_url() {
    let o_r = |run| Some(("o/r".to_owned(), run));
    assert_eq!(github_run("https://github.com/o/r/actions/runs/42"), o_r(42));
    assert_eq!(github_run("github.com/o/r/actions/runs/7/job/9"), o_r(7));
    assert_eq!(github_run(" https://github.com/o/r/actions/runs/7?pr=1 "), o_r(7));
    for wrong in [
        "https://github.com/o/r/pull/7",
        "https://github.com/o/r/actions/runs/0",
        "https://github.com/-o/r/actions/runs/7",
        "https://gitlab.com/o/r/actions/runs/7",
        "42",
        "",
    ] {
        assert_eq!(github_run(wrong), None, "{wrong}");
    }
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

    applied(fx.ask(&task, fence, TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None }).await);
    park(&fx, &task, fence, wait(WaitKind::Time, None, TimeDelta::hours(2))).await;
    let second = fx.task(&task).await;
    assert_eq!(replaced_wake(&second, fence).as_deref(), Some(first_id.as_str()));
    assert_ne!(wake_id(&task, fence, second.task.wait.as_ref().unwrap()), first_id, "one wake per wait");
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
