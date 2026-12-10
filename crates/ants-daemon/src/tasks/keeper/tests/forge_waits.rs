//! Tests of the keeper's waits on the forge, read from the bucket `ants_forge_state` (docs/design/forge-waits.md): a wait
//! made after its event, one parked while the forge puts its keys again, a keeper restarted, a restore that moves a
//! pull request's state backwards and leaves keys of its lost source, a check run still in the forge's outbox, a pull
//! request merged that closes the task linked to it, and a review on the forge that closes its review task.

use std::time::Duration;

use ants_proto::{
    FORGE_STATE_BUCKET, Link, ReviewRule, ReviewVerdict, Task, TaskKind, WaitKind, WaitOutcome, WaitSpec,
};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

use super::*;
use crate::hub::{Finding, Object, Problem};

const BASE: &str = "https://hub.example";

/// Make the bucket, as `ants init` does.
async fn with_forge_state(js: &jetstream::Context) {
    crate::hub::apply(js, &Finding { object: Object::ForgeState, problem: Problem::Missing }).await.unwrap();
}

async fn put(js: &jetstream::Context, key: &str, value: &Value) {
    let subject = format!("$KV.{FORGE_STATE_BUCKET}.{key}");
    js.publish(subject, serde_json::to_vec(value).unwrap().into()).await.unwrap().await.unwrap();
}

/// The forge announcing itself, covering what was committed before `covered`.
async fn announce(js: &jetstream::Context, source: &str, covered: chrono::DateTime<Utc>) {
    put(js, &format!("meta.{source}"), &json!({"base_url": BASE, "covered": covered})).await;
}

fn pull_value(source: &str, number: u64, state: &str, blockers: &[(&str, bool)], reviews: Value) -> Value {
    let blockers: Vec<Value> =
        blockers.iter().map(|(text, act)| json!({"kind": "k", "act": act, "text": text})).collect();
    json!({
        "source": source, "at": "2026-12-10T09:00:00Z", "base_url": BASE, "repo": "quang/ants", "pull": number,
        "url": format!("{BASE}/quang/ants#{number}"), "head": "abc", "state": state,
        "merge_sha": (state == "landed").then_some("9a8b7c6d"), "blockers": blockers, "reviews": reviews,
    })
}

fn run_value(source: &str, run_id: &str, state: &str) -> Value {
    json!({
        "source": source, "at": "2026-12-10T09:00:00Z", "base_url": BASE, "repo": "quang/ants", "run_id": run_id,
        "url": format!("{BASE}/quang/ants/runs/{run_id}"), "name": "test", "sha": "abc", "state": state,
        "runner": "macmini64",
    })
}

fn pull_url(number: u64) -> String {
    format!("{BASE}/quang/ants#{number}")
}

/// The keeper of a bus with the forge's bucket, judging waits.
struct Colony {
    js: jetstream::Context,
    stores: Stores,
    keeper: std::sync::Arc<Keeper>,
    judging: tokio::task::JoinHandle<()>,
}

impl Colony {
    async fn start(server: &NatsServer) -> Self {
        let (_client, js) = bus_with_board(server).await;
        with_forge_state(&js).await;
        let stores = Stores::open(&js, None).await.unwrap();
        let (keeper, judging) = Self::judge(&js).await;
        Self { js, stores, keeper, judging }
    }

    async fn judge(js: &jetstream::Context) -> (std::sync::Arc<Keeper>, tokio::task::JoinHandle<()>) {
        let keeper = std::sync::Arc::new(Keeper::open(js, None).await.unwrap());
        let (k, j) = (keeper.clone(), js.clone());
        (keeper, tokio::spawn(async move { Box::pin(forge::serve(&k, &j, None)).await }))
    }

    /// Stop the keeper and start another, as a restart does.
    async fn restart(&mut self) {
        self.judging.abort();
        let _ = (&mut self.judging).await;
        (self.keeper, self.judging) = Self::judge(&self.js).await;
    }

    /// A task with a live attempt of dev-b: the task and the attempt's fence.
    async fn task(&self, title: &str) -> (TaskId, u64) {
        let assigned = create(&human(), title, |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
        let (task, _) = applied(Some(self.keeper.answer(&assigned).await.unwrap()));
        let start = change(&ant("dev-b"), &task, started("dev-b"));
        let (_, fence) = applied(Some(self.keeper.answer(&start).await.unwrap()));
        (task, fence)
    }

    async fn park(&self, task: &TaskId, fence: u64, kind: WaitKind, on: Option<&str>) {
        let wait = WaitSpec { kind, on: on.map(str::to_owned), deadline: Utc::now() + chrono::TimeDelta::hours(1) };
        let mut ask = change(&ant("dev-b"), task, TaskChange::WaitSet { wait });
        ask.fence = Some(fence);
        applied(Some(self.keeper.answer(&ask).await.unwrap()));
    }

    async fn link(&self, task: &TaskId, fence: u64, url: &str) {
        let link = Link::PullRequest { url: url.to_owned(), number: None, merged: None };
        let mut ask = change(&ant("dev-b"), task, TaskChange::Linked { link });
        ask.fence = Some(fence);
        applied(Some(self.keeper.answer(&ask).await.unwrap()));
    }

    async fn task_now(&self, task: &TaskId) -> Task {
        self.stores.last(task).await.unwrap().unwrap()
    }

    /// The task once `ok` holds of it, within 10 s.
    async fn until(&self, task: &TaskId, what: &str, ok: impl Fn(&Task) -> bool) -> Task {
        let found = timeout(Duration::from_secs(10), async {
            loop {
                let task = self.task_now(task).await;
                if ok(&task) {
                    return task;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        match found {
            Ok(task) => task,
            Err(_) => panic!("{what}: {:?}", self.task_now(task).await),
        }
    }

    /// The firing of the task's wait, once it fired.
    async fn fired(&self, task: &TaskId) -> (WaitOutcome, String) {
        let task = self.until(task, "the wait to fire", |t| t.wait.as_ref().is_some_and(|w| !w.is_armed())).await;
        let fired = task.wait.unwrap().fired.unwrap();
        (fired.outcome, fired.output.unwrap_or_default())
    }

    /// Check that the task still waits a while later.
    async fn stays_waiting(&self, task: &TaskId) {
        sleep(Duration::from_millis(700)).await;
        let task = self.task_now(task).await;
        assert_eq!(task.state, TaskState::Waiting, "{:?}", task.wait);
    }
}

#[tokio::test]
async fn a_wait_made_after_its_event_a_restart_and_a_restore_are_judged_from_the_state() {
    let Some(server) = NatsServer::start() else { return };
    let mut colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let blocked = [("CI check test failed", true), ("waiting for review", false)];
    put(&js, "pull.ants.7", &pull_value("s1", 7, "open", &blocked, json!([]))).await;
    let (task, fence) = colony.task("Fix the checks").await;

    // The event came first: the first look finds news the ant was not told.
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert_eq!(output, "quang/ants#7 is blocked:\n- CI check test failed\n- waiting for review");

    // The same news is told once: the wait parks, and the forge putting its keys again changes nothing.
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    colony.stays_waiting(&task).await;
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::minutes(30)).await;
    put(&js, "pull.ants.7", &pull_value("s1", 7, "open", &blocked, json!([]))).await;
    colony.stays_waiting(&task).await;

    // A change of what blocks it wakes the wait.
    put(&js, "pull.ants.7", &pull_value("s1", 7, "open", &[], json!([]))).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#7 is ready to merge");

    // A change while the keeper is down is news to the first look of its successor.
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    colony.stays_waiting(&task).await;
    colony.judging.abort();
    put(&js, "pull.ants.7", &pull_value("s1", 7, "open", &[("conflicts with its base", true)], json!([]))).await;
    colony.restart().await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#7 is blocked:\n- conflicts with its base");

    // A restore: the forge's database went back to an older state under a new source, announced after, and the
    // pull request of the lost source and another it has only are none of its.
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(7))).await;
    let other = colony.task("Wait for the lost one").await;
    put(&js, "pull.ants.9", &pull_value("s1", 9, "open", &[("waiting for review", false)], json!([]))).await;
    colony.park(&other.0, other.1, WaitKind::PullRequest, Some(&pull_url(9))).await;
    colony.stays_waiting(&task).await;
    announce(&js, "s2", Utc::now() - chrono::TimeDelta::hours(2)).await;
    put(&js, "pull.ants.7", &pull_value("s2", 7, "open", &blocked, json!([]))).await;
    assert_eq!(colony.fired(&task).await.1, "quang/ants#7 is blocked:\n- CI check test failed\n- waiting for review");
    // The lost source's pull request 9 is gone for the restored forge only once it covers what the wait followed.
    colony.stays_waiting(&other.0).await;
    sleep(Duration::from_millis(100)).await;
    announce(&js, "s2", Utc::now()).await;
    let (outcome, output) = colony.fired(&other.0).await;
    assert_eq!(outcome, WaitOutcome::CannotFire);
    assert!(output.contains("no longer on the forge"), "{output}");
}

#[tokio::test]
async fn a_check_run_still_in_the_forges_outbox_pends_until_it_is_put_and_ends() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Wait for CI").await;
    let url = format!("{BASE}/quang/ants/runs/R1-1");
    colony.park(&task, fence, WaitKind::CiRun, Some(&url)).await;

    // The forge's announcement does not cover the wait yet: the run may be on its way.
    colony.stays_waiting(&task).await;
    put(&js, "run.ants.R1-1", &run_value("s1", "R1-1", "running")).await;
    colony.stays_waiting(&task).await;
    let mut failed = run_value("s1", "R1-1", "failure");
    failed["log_tail"] = json!("error[E0308]: mismatched types");
    put(&js, "run.ants.R1-1", &failed).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::Fired);
    assert!(output.starts_with("conclusion: failure\nquang/ants run R1-1 (test): failure on macmini64"), "{output}");
    assert!(output.contains("> error[E0308]: mismatched types"), "{output}");

    // A run the forge covers the wait without having is gone; one of another origin cannot be on this forge.
    let (task, fence) = colony.task("Wait for a run never put").await;
    colony.park(&task, fence, WaitKind::CiRun, Some(&format!("{BASE}/quang/ants/runs/none"))).await;
    colony.stays_waiting(&task).await;
    sleep(Duration::from_millis(100)).await;
    announce(&js, "s1", Utc::now()).await;
    assert_eq!(colony.fired(&task).await.0, WaitOutcome::CannotFire);
    let (task, fence) = colony.task("Wait for a run elsewhere").await;
    colony.park(&task, fence, WaitKind::CiRun, Some("https://elsewhere.example/quang/ants/runs/R1-1")).await;
    let (outcome, output) = colony.fired(&task).await;
    assert_eq!(outcome, WaitOutcome::CannotFire);
    assert!(output.contains("is not on this colony's forge (https://hub.example)"), "{output}");
}

#[tokio::test]
async fn a_pull_request_landed_closes_the_task_it_is_the_result_of_and_wakes_a_wait_on_another() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let (task, fence) = colony.task("Land it").await;
    colony.link(&task, fence, &pull_url(7)).await;
    put(&js, "pull.ants.7", &pull_value("s1", 7, "landed", &[], json!([]))).await;

    // An attempt that has not met its trail rule is woken rather than closed: `task_done` would be refused.
    colony.park(&task, fence, WaitKind::PullRequest, None).await;
    assert_eq!(colony.fired(&task).await, (WaitOutcome::Fired, "quang/ants#7 is landed as commit 9a8b7c6d".to_owned()));
    let mut run = change(&ant("dev-b"), &task, TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() });
    (run.fence, run.thread_id) = (Some(fence), Some(thread()));
    applied(Some(colony.keeper.answer(&run).await.unwrap()));
    colony.park(&task, fence, WaitKind::PullRequest, None).await;
    let closed = colony.until(&task, "the task to close", |t| t.state.is_closed()).await;
    assert_eq!(closed.state, TaskState::Done);
    assert_eq!(closed.reason, Some(format!("pull request {} merged as commit 9a8b7c6d", pull_url(7))));

    // A pull request that is not the task's result only wakes the wait.
    let (task, fence) = colony.task("Wait for another's merge").await;
    colony.park(&task, fence, WaitKind::PullRequest, Some(&pull_url(8))).await;
    put(&js, "pull.ants.8", &pull_value("s1", 8, "landed", &[], json!([]))).await;
    assert_eq!(colony.fired(&task).await, (WaitOutcome::Fired, "quang/ants#8 is landed as commit 9a8b7c6d".to_owned()));
    assert_eq!(colony.task_now(&task).await.state, TaskState::Active);
}

#[tokio::test]
async fn a_review_on_the_forge_closes_the_review_task_of_its_reviewer_for_the_head_under_review() {
    let Some(server) = NatsServer::start() else { return };
    let colony = Colony::start(&server).await;
    let js = colony.js.clone();
    announce(&js, "s1", Utc::now() - chrono::TimeDelta::hours(1)).await;
    let mut board = colony.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews = vec![ReviewRule { aspect: "code".to_owned(), by: Assignee::Ant { ant: p("dev-a") } }];
    colony.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let (task, fence) = colony.task("Port the tabs").await;
    colony.link(&task, fence, &pull_url(7)).await;
    colony.park(&task, fence, WaitKind::Review, Some("abc1234")).await;
    let reviews = colony.stores.descendants(&task).await.unwrap();
    assert_eq!(reviews.len(), 1);
    let review = reviews[0].id.clone();
    assert_eq!(reviews[0].kind, TaskKind::Review);

    let by = |reviewer: &str, verdict: &str, sha: &str, body: &str| json!({"reviewer": reviewer, "verdict": verdict, "sha": sha, "at": "2026-12-10T09:10:00Z", "body": body});
    // Another reviewer's, and one of an older head, close nothing.
    let others = json!([by("boss", "approve", "abc1234ffff", ""), by("dev-a", "approve", "0000000ffff", "")]);
    put(&js, "pull.ants.7", &pull_value("s1", 7, "open", &[], others)).await;
    sleep(Duration::from_millis(700)).await;
    assert_eq!(colony.task_now(&review).await.state, TaskState::Open);

    let mine = json!([by("dev-a", "changes", "abc1234ffff", "Handle an unknown kind.")]);
    put(&js, "pull.ants.7", &pull_value("s1", 7, "open", &[], mine)).await;
    let closed = colony.until(&review, "the review to close", |t| t.state.is_closed()).await;
    assert_eq!((closed.state, closed.verdict), (TaskState::Done, Some(ReviewVerdict::Changes)));
    let reason = closed.reason.unwrap();
    assert!(reason.starts_with(&format!("changes requested on {} at abc1234ffff", pull_url(7))), "{reason}");
    assert!(reason.contains("> Handle an unknown kind."), "{reason}");
}
