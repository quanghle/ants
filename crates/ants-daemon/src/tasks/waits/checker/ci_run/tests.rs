//! Tests of the wait on a CI run: over a server with the task board and dev-b's daemon, with a stand-in for the trail
//! ci-run, a run ended fires the wait with its conclusion, the trail given the wait's reference and the token's name;
//! a run still running, a check that fails and a result of another shape fire nothing, the deadline still firing; a
//! reference the trail cannot read, a daemon running no trails and a colony with no trail ci-run saved can never fire
//! it, saying why. Then the parts: the reading of the trail's result, the firing's output and the
//! trail's args.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use ants_client::tasks::TaskHistory;
use ants_proto::{TrailFunction, WaitKind};
use chrono::TimeDelta;
use futures::future::BoxFuture;

use super::super::tests::{SOON, checked_with, fired, park, wait};
use super::super::{Remote, TrailChecks};
use super::*;
use crate::secrets::redact::Redactor;
use crate::sync::MutexExt as _;
use crate::tasks::attempts::tests::Fixture;

/// The trail's stand-in: answers each check with the result kept for its args' run, after a read of its own through
/// the check's reads, failing for a run it keeps none of; tells the trail saved as `saved` says; keeps the args given.
struct Ci {
    results: Mutex<BTreeMap<String, Value>>,
    asked: Mutex<Vec<Value>>,
    saved: bool,
}

impl Ci {
    fn new(saved: bool) -> Arc<Self> {
        Arc::new(Self { results: Mutex::default(), asked: Mutex::default(), saved })
    }

    fn answer(&self, run: &str, result: Value) {
        self.results.locked().insert(run.to_owned(), result);
    }
}

impl TrailChecks for Ci {
    fn check<'a>(
        &'a self,
        name: &'a str,
        args: Value,
        reads: &'a crate::sense::Reads<'a>,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            if !self.saved {
                return Err(format!("no trail is saved as {name}"));
            }
            assert_eq!(name, TRAIL);
            let read = reads.read(TrailFunction::Command, json!({"command": "echo read"})).await;
            assert!(matches!(&read, ants_proto::CallAnswer::Ok(v) if v["status"] == 0), "{read:?}");
            self.asked.locked().push(args.clone());
            let run = args["run"].as_str().unwrap_or_default();
            self.results.locked().get(run).cloned().ok_or_else(|| format!("RuntimeError: no run {run}"))
        })
    }

    fn saved<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move { Ok(self.saved && name == TRAIL) })
    }
}

/// The waits checked by `ci`, their reads running unasked.
fn through(ci: &Arc<Ci>) -> Remote<'static> {
    Remote { trails: Some(ci.clone()), allow: &[], unasked: true, redactor: Redactor::default(), tell_after: None }
}

/// How the wait of the history fired and the output it carried.
fn firing(history: &TaskHistory) -> (Option<WaitOutcome>, Option<String>) {
    (fired(history), history.task.wait.as_ref().and_then(|w| w.fired.clone()).and_then(|f| f.output))
}

#[tokio::test]
async fn a_run_ended_fires_the_wait_with_its_conclusion_and_one_running_waits_for_its_deadline() {
    let Some(fx) = Fixture::start().await else { return };
    let ci = Ci::new(true);
    let run = "https://ci.example.net/o/r/actions/runs/42";
    ci.answer(run, json!({"done": true, "conclusion": "failure", "output": "o/r run 42 (CI): failure"}));
    let env = BTreeMap::from([(TOKEN_ENV.to_owned(), "s3cret-token-value".to_owned())]);
    let fired_now = |h: &TaskHistory| fired(h).is_some();

    let (task, fence, _) = fx.started("Wait for CI", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::CiRun, Some(run), TimeDelta::hours(2))).await;
    let history = checked_with(&fx, &task, &env, through(&ci), fired_now).await.unwrap();
    let told = "conclusion: failure\no/r run 42 (CI): failure";
    assert_eq!(firing(&history), (Some(WaitOutcome::Fired), Some(told.to_owned())));
    assert_eq!(ci.asked.locked().first(), Some(&json!({"run": run, "token_env": TOKEN_ENV})));

    let running = "https://ci.example.net/o/r/actions/runs/43";
    ci.answer(running, json!({"done": false, "output": "o/r run 43 (CI): in_progress"}));
    let (task, fence, _) = fx.started("Wait for a slow run", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::CiRun, Some(running), SOON)).await;
    let history = checked_with(&fx, &task, &BTreeMap::new(), through(&ci), fired_now).await.unwrap();
    assert_eq!(firing(&history), (Some(WaitOutcome::Deadline), None));
    assert_eq!(ci.asked.locked().last(), Some(&json!({"run": running})), "no token named where none is set");
}

#[tokio::test]
async fn a_failed_check_fires_nothing_and_the_deadline_still_does() {
    let Some(fx) = Fixture::start().await else { return };
    let ci = Ci::new(true);
    let odd = "https://ci.example.net/o/r/actions/runs/8";
    ci.answer(odd, json!({"done": true, "output": "no conclusion"}));
    let fired_now = |h: &TaskHistory| fired(h).is_some();
    for run in ["https://ci.example.net/o/r/actions/runs/7", odd] {
        let (task, fence, _) = fx.started("Wait on a failing check", "m1").await;
        park(&fx, &task, fence, wait(WaitKind::CiRun, Some(run), SOON)).await;
        let history = checked_with(&fx, &task, &BTreeMap::new(), through(&ci), fired_now).await.unwrap();
        assert_eq!(firing(&history), (Some(WaitOutcome::Deadline), None), "{run}");
    }
    assert_eq!(ci.asked.locked().len(), 2, "each checked once, the next check minutes later");
}

#[tokio::test]
async fn a_wait_on_a_run_of_the_bus_forge_runs_no_trail_and_fires_at_its_deadline_alone() {
    let Some(fx) = Fixture::start().await else { return };
    let ci = Ci::new(true);
    let run = "https://hub.example.net/quang/ants/runs/r-7";
    let fired_now = |h: &TaskHistory| fired(h).is_some();
    for (title, remote) in [("With trails", through(&ci)), ("No trails", Remote::default())] {
        let (task, fence, _) = fx.started(title, "m1").await;
        park(&fx, &task, fence, wait(WaitKind::CiRun, Some(run), TimeDelta::seconds(2))).await;
        let history = checked_with(&fx, &task, &BTreeMap::new(), remote, fired_now).await.unwrap();
        assert_eq!(firing(&history), (Some(WaitOutcome::Deadline), None), "{title}");
    }
    assert!(ci.asked.locked().is_empty(), "no trail was run");
}

#[test]
fn a_run_of_the_bus_forge_is_told_from_the_actions_runs_of_github_and_forgejo() {
    let run = ForgeRunUrl::parse(" https://Hub.Example.net/quang/ants/runs/01H-x_9 ").unwrap();
    assert_eq!(
        run,
        ForgeRunUrl {
            origin: "https://hub.example.net".to_owned(),
            account: "quang".to_owned(),
            repo: "ants".to_owned(),
            run_id: "01H-x_9".to_owned(),
        },
        "the state key run.ants.01H-x_9 drops the account"
    );
    for other in [
        "https://hub.example.net/ants/runs/7",
        "https://hub.example.net/ants/runs/r-7",
        "https://hub.example.net/quang//runs/7",
        "https://hub.example.net/quang/an.ts/runs/7",
        "https://hub.example.net/quang/ants/runs/7/",
        "https://hub.example.net/a/b/ants/runs/7",
        "https://hub.example.net/Quang/ants/runs/7",
        "https://hub.example.net//ants/runs/7",
        "https://github.com/ants/runs/1",
        "https://github.com/o/r/runs/1",
        "https://www.github.com/o/r/runs/1",
        "https://github.com/o/r/actions/runs/42",
        "https://dev.example.net/o/r/actions/runs/42",
        "https://hub.example.net/quang/Ants/runs/7",
        "https://hub.example.net/quang/ants/runs/",
        "https://hub.example.net/ants/runs/7/",
        "https://hub.example.net/quang/ants/runs/7/jobs",
        "https://hub.example.net/quang/ants/runs/7?x=1",
        "https://hub.example.net/quang/ants/run/7",
        "https://hub.example.net/runs/7",
        "https://hub.example.net$(x)/quang/ants/runs/7",
        "ftp://hub.example.net/quang/ants/runs/7",
        "",
    ] {
        assert_eq!(ForgeRunUrl::parse(other), None, "{other}");
    }
}

#[tokio::test]
async fn a_run_unknown_no_trails_or_no_trail_saved_can_never_fire_the_wait() {
    let Some(fx) = Fixture::start().await else { return };
    let ci = Ci::new(true);
    let gitlab = "https://gitlab.com/o/r/-/pipelines/7";
    ci.answer(gitlab, json!({"unknown": true, "output": "no run of GitHub or Forgejo Actions"}));
    let none = BTreeMap::new();
    let fired_now = |h: &TaskHistory| fired(h).is_some();
    let cannot = |why: &str| (Some(WaitOutcome::CannotFire), Some(why.to_owned()));

    let (task, fence, _) = fx.started("A pipeline", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::CiRun, Some(gitlab), TimeDelta::hours(2))).await;
    let history = checked_with(&fx, &task, &none, through(&ci), fired_now).await.unwrap();
    assert_eq!(firing(&history), cannot("no run of GitHub or Forgejo Actions"));

    let run = "https://github.com/o/r/actions/runs/42";
    let (task, fence, _) = fx.started("No trails", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::CiRun, Some(run), TimeDelta::hours(2))).await;
    let history = checked_with(&fx, &task, &none, Remote::default(), fired_now).await.unwrap();
    assert_eq!(firing(&history), cannot("this daemon runs no trails, and a CI run is checked by the trail ci-run"));

    let unsaved = Ci::new(false);
    let (task, fence, _) = fx.started("No trail saved", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::CiRun, Some(run), TimeDelta::hours(2))).await;
    let history = checked_with(&fx, &task, &none, through(&unsaved), fired_now).await.unwrap();
    let (outcome, why) = firing(&history);
    assert_eq!(outcome, Some(WaitOutcome::CannotFire));
    assert!(why.is_some_and(|why| why.starts_with("no trail ci-run is saved")));
    assert_eq!(ci.asked.locked().len(), 1, "only the pipeline was checked");
}

#[test]
fn the_trail_s_result_is_read_running_ended_or_unknown_and_any_other_shape_refused() {
    let read = |v: Value| Seen::read(&v);
    assert_eq!(read(json!({"done": false, "output": "queued\n"})).unwrap(), Seen::Running);
    assert_eq!(
        read(json!({"done": true, "conclusion": " success ", "output": "o/r run 1: success\n"})).unwrap(),
        Seen::Ended { conclusion: "success".into(), output: "o/r run 1: success".into() }
    );
    assert_eq!(read(json!({"unknown": true, "output": "not a run"})).unwrap(), Seen::Unknown("not a run".into()));
    for wrong in [
        json!({"done": true, "output": "x"}),
        json!({"done": true, "conclusion": "", "output": "x"}),
        json!({"done": true, "conclusion": "a\nb", "output": "x"}),
        json!({"done": true, "conclusion": "x".repeat(MAX_CONCLUSION + 1), "output": "x"}),
        json!({"done": "yes", "output": "x"}),
        json!({"output": "x"}),
        json!({"done": false}),
    ] {
        assert!(read(wrong.clone()).is_err(), "{wrong}");
    }
}

#[test]
fn the_firing_carries_the_conclusion_first_and_the_trail_takes_the_reference_as_given() {
    assert_eq!(told("success", ""), "conclusion: success");
    assert_eq!(told("cancelled", "o/r run 3: cancelled"), "conclusion: cancelled\no/r run 3: cancelled");
    assert_eq!(args("ci-7", false), json!({"run": "ci-7"}));
    assert_eq!(args("https://x/o/r/actions/runs/1", true)["token_env"], TOKEN_ENV);
}
