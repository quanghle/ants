//! Coverage, source identity and the strict ten-minute boundary for eligible unarmed pulls.

use ants_proto::forge::{ForgeArm, ForgePullState, ForgeUnarmedReason};
use ants_proto::{Link, TaskDraft, TaskState};

use super::*;

const BASE: &str = "https://hub.example";
const HEAD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn anchor() -> DateTime<Utc> {
    "2026-12-14T12:00:00Z".parse().unwrap()
}

fn pull(account: &str) -> ForgePull {
    serde_json::from_value(serde_json::json!({
        "source": "s1",
        "at": "2026-12-13T12:00:00Z",
        "base_url": BASE,
        "repo": format!("{account}/repo"),
        "pull": 7,
        "url": format!("{BASE}/{account}/repo#7"),
        "head": HEAD,
        "state": "open",
        "blockers": [],
        "reviews": [],
        "merge_readiness": {
            "eligibility": "eligible",
            "arm": "unarmed",
            "episode": { "id": "e1", "head": HEAD, "since": anchor() },
        },
    }))
    .unwrap()
}

fn meta(covered: TimeDelta, now: DateTime<Utc>) -> Meta {
    Meta {
        base_url: BASE.to_owned(),
        covered: anchor() + covered,
        account: "quang".to_owned(),
        boards_covered: None,
        put_at: now,
    }
}

#[test]
fn only_covered_time_strictly_over_600_seconds_qualifies() {
    let now = anchor() + TimeDelta::minutes(12);
    let pull = pull("quang");
    let mut meta = meta(TimeDelta::seconds(600), now);
    assert_eq!(covered_age("s1", &meta, &pull, now), Some(TimeDelta::seconds(600)));
    assert_eq!(idle_age("s1", &meta, &pull, now), None);
    meta.covered += TimeDelta::microseconds(1);
    assert_eq!(idle_age("s1", &meta, &pull, now), Some(TimeDelta::seconds(600) + TimeDelta::microseconds(1)));
}

#[test]
fn replay_of_the_hub_o6r_coverage_controls() {
    let pull = pull("quang");
    let positive = TimeDelta::microseconds(603_899_157);
    let now = anchor() + positive;
    assert_eq!(idle_age("s1", &meta(positive, now), &pull, now), Some(positive));
    let stopped = TimeDelta::microseconds(398_477);
    let last = anchor() + stopped;
    let meta = meta(stopped, last);
    assert_eq!(covered_age("s1", &meta, &pull, last), Some(stopped));
    let now = last + TimeDelta::microseconds(604_776_363);
    assert_eq!(covered_age("s1", &meta, &pull, now), None);
}

#[test]
fn foreign_coverage_is_required_and_caps_elapsed_time() {
    let now = anchor() + TimeDelta::minutes(12);
    let pull = pull("foreign");
    let mut meta = meta(TimeDelta::minutes(11), now);
    assert_eq!(covered_age("s1", &meta, &pull, now), None);
    meta.boards_covered = Some(anchor() - TimeDelta::seconds(1));
    assert_eq!(covered_age("s1", &meta, &pull, now), None);
    meta.boards_covered = Some(anchor() + TimeDelta::seconds(600));
    assert_eq!(idle_age("s1", &meta, &pull, now), None);
    meta.boards_covered = Some(anchor() + TimeDelta::minutes(12));
    assert_eq!(idle_age("s1", &meta, &pull, now), Some(TimeDelta::minutes(11)));
}

#[test]
fn wrong_sources_gaps_gate_changes_and_new_heads_cannot_reuse_old_age() {
    let now = anchor() + TimeDelta::minutes(12);
    let mut meta = meta(TimeDelta::minutes(11), now);
    let mut pull = pull("quang");
    assert_eq!(idle_age("other", &meta, &pull, now), None);
    let original_origin = std::mem::replace(&mut meta.base_url, "https://other.example".to_owned());
    assert_eq!(idle_age("s1", &meta, &pull, now), None);
    meta.base_url = original_origin;
    meta.put_at = now - FRESH;
    assert_eq!(covered_age("s1", &meta, &pull, now), None);
    meta.put_at = now + TimeDelta::microseconds(1);
    assert_eq!(covered_age("s1", &meta, &pull, now), None);
    meta.put_at = now;
    pull.merge_readiness.as_mut().unwrap().unarmed_reason = Some(ForgeUnarmedReason::Unknown);
    assert!(idle_age("s1", &meta, &pull, now).is_some(), "an unknown reason cannot erase a proven episode");
    pull.head = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned();
    assert_eq!(idle_age("s1", &meta, &pull, now), None);
    let episode = pull.merge_readiness.as_mut().unwrap().episode.as_mut().unwrap();
    episode.head.clone_from(&pull.head);
    episode.id = "e2".to_owned();
    episode.since = Some(meta.covered - TimeDelta::seconds(1));
    assert_eq!(covered_age("s1", &meta, &pull, now), Some(TimeDelta::seconds(1)));
    pull.merge_readiness.as_mut().unwrap().episode = None;
    assert_eq!(covered_age("s1", &meta, &pull, now), None);
    pull.merge_readiness.as_mut().unwrap().arm = ForgeArm::Queued;
    assert_eq!(idle_age("s1", &meta, &pull, now), None);
    pull.state = ForgePullState::Closed;
    assert_eq!(idle_age("s1", &meta, &pull, now), None);
}

#[test]
fn approval_blocked_pulls_cannot_also_be_idle_and_merge_eligible() {
    let now = anchor() + TimeDelta::minutes(12);
    let meta = meta(TimeDelta::minutes(11), now);
    let mut pull = pull("quang");
    let mut value = serde_json::to_value(&pull).unwrap();
    value["review_status"] = serde_json::json!({"head": HEAD, "approval_blocked": true});
    pull = serde_json::from_value(value).unwrap();
    assert_eq!(idle_age("s1", &meta, &pull, now), None);
}

#[test]
fn only_an_open_accepted_tasks_result_can_qualify() {
    let mut state = State::default();
    let now = anchor() + TimeDelta::minutes(11);
    let pull = pull("quang");
    let meta = serde_json::json!({ "base_url": "https://HUB.Example", "covered": now, "account": "quang" });
    state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), now);
    state.take("pull.quang.repo.7", Some(&serde_json::to_vec(&pull).unwrap()), now);
    let mut task = TaskDraft::new("Result", 2)
        .task("sq-result".parse().unwrap(), &ants_test_support::user("alice"), anchor())
        .unwrap();
    assert!(linked_pulls(&state, [&task].into_iter()).is_empty());
    task.links.push(Link::PullRequest { url: pull.url.clone(), number: Some(7), merged: None });
    let linked = linked_pulls(&state, [&task].into_iter());
    assert_eq!(linked, [(task.id.clone(), &pull)]);
    let (source, meta) = state.active().unwrap();
    assert_eq!(idle_age(source, meta, linked[0].1, now), Some(TimeDelta::minutes(11)));
    task.untrusted = true;
    assert!(linked_pulls(&state, [&task].into_iter()).is_empty());
    task.untrusted = false;
    task.state = TaskState::Done;
    assert!(linked_pulls(&state, [&task].into_iter()).is_empty());
    task.state = TaskState::Open;
    let other = serde_json::json!({ "base_url": BASE, "covered": now, "account": "quang" });
    state.take("meta.s2", Some(&serde_json::to_vec(&other).unwrap()), now + TimeDelta::microseconds(1));
    assert!(linked_pulls(&state, [&task].into_iter()).is_empty());
}
