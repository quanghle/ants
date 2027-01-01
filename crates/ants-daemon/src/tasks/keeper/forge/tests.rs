//! The notices of the forge's events on a task's thread: which ones an armed wait of the task leaves out because it
//! delivers them itself, and that a task not parked on the event's pull request gets every one; and which review-wake
//! targets supply evidence of who blocks.

use ants_proto::{Task, ThreadId, UserId};
use serde_json::{Value, json};

use super::*;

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
        "repo": "quang/ants", "pull": pull, "actor": "quang/hudson",
    });
    event.as_object_mut().unwrap().extend(change.as_object().unwrap().clone());
    serde_json::from_value(event).unwrap()
}

fn failing(run: &str) -> Value {
    json!({"kind": "checks", "checks": [{"name": format!("test {run}"), "state": "failure", "run_id": run}]})
}

fn announced(bus: Option<&str>) -> state::State {
    let mut state = state::State::default();
    if let Some(account) = bus {
        let now = Utc::now();
        let meta = json!({"base_url":BASE,"account":account,"covered":now});
        assert!(state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), now));
    }
    state
}

#[test]
fn standing_wake_evidence_is_unknown_only_for_the_colony_forge() {
    let now = "2026-12-10T09:00:00Z".parse::<DateTime<Utc>>().unwrap();
    let mut state = state::State::default();
    let own = format!("{BASE}/quang/ants#7");
    let own_page = format!("{BASE}/quang/ants/pulls/7");
    let elsewhere = "https://elsewhere.example/quang/ants#7";
    let github = "https://github.com/acme/app/pull/7";
    let forgejo = "https://forgejo.example/acme/app/pulls/7";
    for url in [github, forgejo, own_page.as_str()] {
        assert!(wake_target(&state, url, now).unwrap().is_none(), "{url}");
    }
    for url in [own.as_str(), elsewhere] {
        assert_eq!(wake_target(&state, url, now).unwrap_err(), "the forge announcement is missing", "{url}");
    }
    let meta = json!({"base_url":BASE,"account":"quang","covered":now});
    assert!(state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), now));
    for age in [TimeDelta::zero(), state::FRESH - TimeDelta::nanoseconds(1), state::FRESH, state::FRESH * 2] {
        for url in [github, forgejo, elsewhere] {
            assert!(wake_target(&state, url, now + age).unwrap().is_none(), "{url} at {age}");
        }
        for url in [own.as_str(), own_page.as_str()] {
            let target = wake_target(&state, url, now + age);
            if age < state::FRESH {
                let (source, meta, target) = target.unwrap().unwrap();
                assert_eq!((source, meta.base_url.as_str()), ("s1", BASE));
                assert_eq!(target, ForgePullUrl::parse(&own).unwrap());
            } else {
                assert_eq!(target.unwrap_err(), "the forge announcement is stale", "{url} at {age}");
            }
        }
    }
}

fn notice(event: &Event, task: &Task, thread: &ThreadId, reviewing: &[UserId]) -> Option<String> {
    event.notice(&ant(), &announced(Some("quang")), &event.quiet(&state::State::default(), task, thread, reviewing))
}

fn every_kind() -> Vec<Value> {
    vec![
        json!({"kind": "pushed", "branch": "b", "author": "quang/dev-a"}),
        json!({"kind": "closed", "branch": "b", "author": "quang/dev-a"}),
        json!({"kind": "reviewed", "reviewer": "quang/rauru", "verdict": "approve"}),
        json!({"kind": "commented", "author": "quang/hudson", "body": "Is the lint rule on?"}),
        json!({"kind": "left_queue", "reason": "a check failed"}),
        json!({"kind": "landed"}),
        json!({"kind": "conflict"}),
        json!({"kind": "ready"}),
        json!({"kind": "urgent", "on": true}),
        json!({"kind": "urgent", "on": false}),
        failing("r1"),
    ]
}

#[test]
fn a_wait_on_the_pull_request_leaves_out_every_notice_but_a_comment_and_an_urgent_mark() {
    let thread = ThreadId::generate();
    for on in [Some(format!("{BASE}/quang/ants#7")), None] {
        let parked = task(&thread, Some(wait("pull_request", on.as_deref())), "waiting");
        for change in every_kind() {
            let delivered = change["kind"] == "commented" || change["kind"] == "urgent";
            let event = event(7, change.clone());
            let told = notice(&event, &parked, &thread, &[]);
            assert_eq!(told.is_some(), delivered, "{change} on a wait on {on:?}: {told:?}");
        }
    }
}

#[test]
fn the_urgent_mark_is_told_with_who_set_or_took_it_off() {
    let thread = ThreadId::generate();
    let active = task(&thread, None, "active");
    for (on, message) in
        [(true, "The pull request was marked urgent"), (false, "The urgent mark of the pull request was taken off")]
    {
        let mut urgent = event(7, json!({"kind": "urgent", "on": on}));
        let named = notice(&urgent, &active, &thread, &[]).unwrap();
        assert!(named.contains(&format!("{message} by quang/hudson.")), "{named}");
        urgent.actor = None;
        let unnamed = notice(&urgent, &active, &thread, &[]).unwrap();
        assert!(unnamed.contains(&format!("{message}.")), "{unnamed}");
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
    assert_eq!(notice(&reviewed("quang/rauru"), &parked, &thread, &reviewing), None, "a reviewer of its tasks");
    assert!(notice(&reviewed("quang/daruk"), &parked, &thread, &reviewing).is_some(), "another reviewer");
    let comment = json!({"kind": "commented", "author": "quang/rauru", "body": "Looks right."});
    assert!(notice(&event(7, comment), &parked, &thread, &reviewing).is_some(), "a comment of a reviewer");
    let on_another = event(8, json!({"kind": "reviewed", "reviewer": "quang/rauru", "verdict": "approve"}));
    assert!(notice(&on_another, &parked, &thread, &reviewing).is_some(), "a review of another pull request");
}

#[test]
fn only_a_member_of_the_buss_own_account_is_one_of_the_colonys() {
    let thread = ThreadId::generate();
    let by = |actor: &str| {
        let mut event = event(7, json!({"kind": "ready"}));
        event.actor = Some(actor.parse().unwrap());
        event
    };
    let active = task(&thread, None, "active");
    let told = |event: &Event, bus: Option<&str>| {
        event.notice(&ant(), &announced(bus), &event.quiet(&state::State::default(), &active, &thread, &[]))
    };
    assert_eq!(told(&by("quang/dev-a"), Some("quang")), None, "the ant's own action is not told back");
    assert!(told(&by("other/dev-a"), Some("quang")).is_some(), "another account's member of the same name");
    assert!(told(&by("quang/dev-a"), Some("other")).is_some(), "a bus of another account");
    assert!(told(&by("quang/dev-a"), None).is_some(), "a forge that announced no account has no local member");
    let landed = event(7, json!({"kind": "landed"}));
    assert!(told(&landed, Some("quang")).is_some(), "a landing is told even when it is the ant's own");

    let parked = task(&thread, Some(wait("review", None)), "waiting");
    let reviewing = ["rauru".parse::<UserId>().unwrap()];
    let reviewed = |who: &str| event(7, json!({"kind": "reviewed", "reviewer": who, "verdict": "approve"}));
    let quiet = |event: &Event, bus: Option<&str>| {
        event
            .notice(&ant(), &announced(bus), &event.quiet(&state::State::default(), &parked, &thread, &reviewing))
            .is_none()
    };
    assert!(quiet(&reviewed("quang/rauru"), Some("quang")), "the review task's reviewer");
    assert!(!quiet(&reviewed("other/rauru"), Some("quang")), "a reviewer of another account with the same name");
    assert!(!quiet(&reviewed("quang/rauru"), None));
}

#[test]
fn announcement_grace_keeps_the_fractional_publication_time() {
    let published = async_nats::datetime::parse_rfc3339("2026-12-13T00:00:00.900Z").unwrap();
    let stored = stored_at(published).unwrap();
    let deadline = "2026-12-13T00:02:00.900Z".parse::<DateTime<Utc>>().unwrap();
    let overdue = |now: DateTime<Utc>| announcement_overdue(Some(now - stored), ANNOUNCEMENT_GRACE);
    assert!(!overdue(deadline - TimeDelta::nanoseconds(1)));
    assert!(overdue(deadline));
}

#[test]
fn an_event_of_a_source_with_no_announcement_waits_for_one_only_a_while() {
    let ago = |seconds: i64| Some(TimeDelta::seconds(seconds));
    let (grace, seconds) = (ANNOUNCEMENT_GRACE, ANNOUNCEMENT_GRACE.as_secs() as i64);
    assert!(!announcement_overdue(ago(0), grace));
    assert!(!announcement_overdue(ago(-30), grace), "a message stored ahead of the clock waits the longer");
    assert!(!announcement_overdue(ago(seconds - 1), grace));
    assert!(announcement_overdue(ago(seconds), grace), "a forge that never announces cannot hold the rest for good");
    assert!(announcement_overdue(None, grace), "an age that cannot be told is no reason to wait for good");
}

#[test]
fn the_keeper_serves_with_a_grace_of_two_minutes() {
    assert_eq!(ANNOUNCEMENT_GRACE, Duration::from_secs(120), "the default `keeper::serve` goes by");
}

#[test]
fn renamed_events_are_quiet_for_waits_on_the_original_handle() {
    let mut state = announced(Some("new"));
    let now = Utc::now();
    assert!(state.take("rename.quang", Some(br#"{"source":"s1","old":"quang","new":"new"}"#), now));
    let thread = ThreadId::generate();
    let mut event = event(7, failing("r1"));
    event.repo = "new/ants".into();
    event.url = format!("{BASE}/new/ants#7");
    assert!(event.matches_pull(&state, &format!("{BASE}/quang/ants/pulls/7")));
    assert!(!event.matches_pull(&state, "https://elsewhere.example/quang/ants/pulls/7"));
    let quiet = |kind, on| event.quiet(&state, &task(&thread, Some(wait(kind, on)), "waiting"), &thread, &[ant()]);
    assert!(quiet("pull_request", None).pull);
    assert_eq!(quiet("review", None).reviewers, vec![ant()]);
    assert_eq!(quiet("ci_run", Some(&format!("{BASE}/quang/ants/runs/r1"))).runs, vec!["r1"]);
}

#[test]
fn in_flight_members_follow_the_colony_rename() {
    let mut state = announced(Some("new"));
    assert!(state.take("rename.quang", Some(br#"{"source":"s1","old":"quang","new":"new"}"#), Utc::now()));
    let push = event(7, json!({"kind":"pushed", "branch":"b", "author":"quang/dev-a", "actor":"quang/dev-a"}));
    let (_, author) = push.pull_author().unwrap();
    assert_eq!(local(author, &state, &push.source), Some(&ant()));
    assert!(push.notice(&ant(), &state, &Quiet::default()).is_none());
    let review = event(7, json!({"kind":"reviewed", "reviewer":"quang/dev-a", "verdict":"approve"}));
    let quiet = Quiet { reviewers: vec![ant()], ..Quiet::default() };
    assert!(review.notice(&ant(), &state, &quiet).is_none());
}
