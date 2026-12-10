//! The notices of the forge's events on a task's thread: which ones an armed wait of the task leaves out because it
//! delivers them itself, and that a task not parked on the event's pull request gets every one.

use ants_proto::{Task, ThreadId, UserId};
use serde_json::{Value, json};

use super::*;

mod event_names;
mod landing;

const BASE: &str = "https://hub.example";

fn ant() -> UserId {
    "dev-a".parse().unwrap()
}

/// A task with a live attempt on `thread`, parked on `wait` (a JSON object, or none) and linked to the pull request 7.
fn task(thread: &ThreadId, wait: Option<Value>, state: &str) -> Task {
    let mut task = json!({
        "id": "sq-1", "title": "Fix checks", "kind": "task", "priority": 2, "state": state,
        "attempts": 1, "misses": 0, "created_by": "hudson",
        "created_at": "2026-12-10T08:00:00Z", "updated_at": "2026-12-10T09:30:00Z",
        "links": [{"kind": "pull_request", "url": format!("{BASE}/quang/ants#7"), "number": 7}],
        "attempt": {
            "fence": 5, "ant": ant(), "thread": thread, "machine": "m1", "started_at": "2026-12-10T09:00:00Z",
            "trails": {"rule": "required"},
        },
    });
    if let Some(wait) = wait {
        task["wait"] = wait;
    }
    serde_json::from_value(task).unwrap()
}

fn wait(kind: &str, on: Option<&str>) -> Value {
    json!({
        "kind": kind, "on": on, "deadline": "2026-12-11T09:00:00Z", "fence": 5, "set_at": "2026-12-10T09:30:00Z",
    })
}

fn event(pull: u64, change: Value) -> Event {
    let mut event = json!({
        "id": "e1", "source": "s1", "sequence": 1, "base_url": BASE, "url": format!("{BASE}/quang/ants#{pull}"),
        "repo": "quang/ants", "pull": pull, "actor": "hudson",
    });
    event.as_object_mut().unwrap().extend(change.as_object().unwrap().clone());
    serde_json::from_value(event).unwrap()
}

fn failing(run: &str) -> Value {
    json!({"kind": "checks", "checks": [{"name": format!("test {run}"), "state": "failure", "run_id": run}]})
}

fn notice(event: &Event, task: &Task, thread: &ThreadId, reviewing: &[UserId]) -> Option<String> {
    event.notice(&ant(), &event.quiet(task, thread, reviewing))
}

fn every_kind() -> Vec<Value> {
    vec![
        json!({"kind": "pushed", "branch": "b", "author": "dev-a"}),
        json!({"kind": "closed", "branch": "b", "author": "dev-a"}),
        json!({"kind": "reviewed", "reviewer": "rauru", "verdict": "approve"}),
        json!({"kind": "commented", "author": "hudson", "body": "Is the lint rule on?"}),
        json!({"kind": "left_queue", "reason": "a check failed"}),
        json!({"kind": "landed"}),
        json!({"kind": "conflict"}),
        json!({"kind": "ready"}),
        failing("r1"),
    ]
}

#[test]
fn a_wait_on_the_pull_request_leaves_out_every_notice_but_a_comment() {
    let thread = ThreadId::generate();
    for on in [Some(format!("{BASE}/quang/ants#7")), None] {
        let parked = task(&thread, Some(wait("pull_request", on.as_deref())), "waiting");
        for change in every_kind() {
            let commented = change["kind"] == "commented";
            let event = event(7, change.clone());
            let told = notice(&event, &parked, &thread, &[]);
            assert_eq!(told.is_some(), commented, "{change} on a wait on {on:?}: {told:?}");
        }
    }
}

#[test]
fn a_task_not_parked_on_the_pull_request_is_told_every_notice() {
    let thread = ThreadId::generate();
    let elsewhere = ThreadId::generate();
    let other_pull = wait("pull_request", Some(&format!("{BASE}/quang/ants#8")));
    let mut fired = wait("pull_request", Some(&format!("{BASE}/quang/ants#7")));
    fired["fired"] = json!({"at": "2026-12-10T10:00:00Z", "outcome": "fired"});
    let cases = [
        ("no wait", task(&thread, None, "active"), thread.clone()),
        ("a wait on another pull request", task(&thread, Some(other_pull), "waiting"), thread.clone()),
        ("a wait that fired", task(&thread, Some(fired), "active"), thread.clone()),
        (
            "a wait on the pull request of another account",
            task(&thread, Some(wait("pull_request", Some(&format!("{BASE}/other/ants#7")))), "waiting"),
            thread.clone(),
        ),
        (
            "a wait on the plain repository's pull request",
            task(&thread, Some(wait("pull_request", Some(&format!("{BASE}/ants#7")))), "waiting"),
            thread.clone(),
        ),
        ("a wait of another thread's attempt", task(&elsewhere, Some(wait("pull_request", None)), "waiting"), thread),
        ("a wait on a time", task(&elsewhere, Some(wait("time", None)), "waiting"), elsewhere.clone()),
    ];
    for (what, task, thread) in &cases {
        for change in every_kind() {
            let told = notice(&event(7, change.clone()), task, thread, &[]);
            assert!(told.is_some(), "{what}: {change} gave no notice");
        }
    }
}

#[test]
fn a_wait_on_a_run_leaves_out_only_its_failing_check() {
    let thread = ThreadId::generate();
    let parked = task(&thread, Some(wait("ci_run", Some(&format!("{BASE}/quang/ants/runs/r1")))), "waiting");
    assert_eq!(notice(&event(7, failing("r1")), &parked, &thread, &[]), None, "the run it awaits");
    let other = notice(&event(7, failing("r2")), &parked, &thread, &[]).expect("another run's failure");
    assert!(other.contains("CI check test r2 failed"), "{other}");
    let two = json!({"kind": "checks", "checks": [
        {"name": "one", "state": "failure", "run_id": "r1"}, {"name": "two", "state": "failure", "run_id": "r2"},
    ]});
    let both = notice(&event(7, two), &parked, &thread, &[]).expect("the run it does not await");
    assert!(both.contains("CI check two failed") && !both.contains("CI check one failed"), "{both}");
    let landed = notice(&event(7, json!({"kind": "landed"})), &parked, &thread, &[]);
    assert!(landed.is_some(), "a run wait delivers no landing");
    let elsewhere = ThreadId::generate();
    assert!(notice(&event(7, failing("r1")), &parked, &elsewhere, &[]).is_some(), "another thread's");
    for on in [format!("{BASE}/other/ants/runs/r1"), format!("{BASE}/ants/runs/r1")] {
        let parked = task(&thread, Some(wait("ci_run", Some(&on))), "waiting");
        assert!(notice(&event(7, failing("r1")), &parked, &thread, &[]).is_some(), "a wait on {on}");
    }
}

#[test]
fn a_wait_on_reviews_leaves_out_only_the_reviews_of_its_review_tasks() {
    let thread = ThreadId::generate();
    let parked = task(&thread, Some(wait("review", None)), "waiting");
    let reviewing = ["rauru".parse::<UserId>().unwrap()];
    let reviewed = |who: &str| event(7, json!({"kind": "reviewed", "reviewer": who, "verdict": "changes"}));
    assert_eq!(notice(&reviewed("rauru"), &parked, &thread, &reviewing), None, "a reviewer of its tasks");
    assert!(notice(&reviewed("daruk"), &parked, &thread, &reviewing).is_some(), "another reviewer");
    let comment = json!({"kind": "commented", "author": "rauru", "body": "Looks right."});
    assert!(notice(&event(7, comment), &parked, &thread, &reviewing).is_some(), "a comment of a reviewer");
    let on_another = event(8, json!({"kind": "reviewed", "reviewer": "rauru", "verdict": "approve"}));
    assert!(notice(&on_another, &parked, &thread, &reviewing).is_some(), "a review of another pull request");
}
