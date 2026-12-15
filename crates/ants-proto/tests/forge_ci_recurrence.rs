//! Shared Case 5 fixtures, fail-closed wire validation and isolation from existing forge reads.

use ants_proto::forge::*;
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};

const POSITIVE: &str = include_str!("fixtures/forge-ci-recurrence/two-witnesses.json");
const CLEARANCE: &str = include_str!("fixtures/forge-ci-recurrence/affirmative-clearance.json");
const HISTORICAL: &str = include_str!("fixtures/forge-ci-recurrence/pinned-incomplete.json");
const META: &str = include_str!("fixtures/forge-ci-recurrence/meta-v1.json");
const KEY: &str = "ci_recurrence.dev.solid-squid";

fn at(time: &str) -> DateTime<Utc> {
    format!("2026-12-14T{time}Z").parse().unwrap()
}

fn value(fixture: &str) -> Value {
    serde_json::from_str(fixture).unwrap()
}

fn read(key: &str, bytes: &[u8]) -> Result<Box<ForgeCiRecurrence>, ForgeError> {
    match ForgeKey::parse(key)?.read(bytes)? {
        ForgeValue::CiRecurrence(snapshot) => Ok(snapshot),
        _ => panic!("expected a CI recurrence snapshot"),
    }
}

fn decode(fixture: &str) -> Box<ForgeCiRecurrence> {
    read(KEY, fixture.as_bytes()).unwrap()
}

fn decode_value(fixture: &Value) -> Result<Box<ForgeCiRecurrence>, ForgeError> {
    read(KEY, &serde_json::to_vec(fixture).unwrap())
}

fn meta(fixture: &str) -> ForgeMeta {
    match ForgeKey::meta("anthub-fixture").unwrap().read(fixture.as_bytes()).unwrap() {
        ForgeValue::Meta(meta) => meta,
        _ => panic!("expected ForgeMeta"),
    }
}

fn coverage(meta: &ForgeMeta) -> ForgeCiCoverage<'_> {
    ForgeCiCoverage {
        active_source: "anthub-fixture",
        meta,
        meta_put_at: at("14:31:04"),
        entry_put_at: at("14:31:02"),
        nats_now: at("14:31:05"),
        authorized_led_board: true,
        cutover_at: None,
        max_entry_age: None,
        foreign_board_watermark: None,
        previous: None,
    }
}

#[test]
fn fixtures_pin_independent_failures_and_exact_budgets() {
    let snapshot = decode(POSITIVE);
    assert_eq!(serde_json::to_value(&snapshot).unwrap(), value(POSITIVE));
    assert_eq!(serde_json::to_value(meta(META)).unwrap(), value(META));
    let group = &snapshot.groups[0];
    assert_eq!(group.independent_failure_witnesses, Some([0, 1]));
    assert_eq!((group.executed_samples, group.failed_samples), (2, 2));
    assert_eq!(group.exclusions.automatic_retry, 3);
    assert!(group.first_failure.unwrap().ended_at > group.last_failure.unwrap().ended_at);
    assert!(snapshot.covered(coverage(&meta(META))).is_some());

    let mut inclusive = value(POSITIVE);
    inclusive["groups"][0]["budget"]["comparison"] = json!("le");
    assert!(decode_value(&inclusive).is_err());
    inclusive["groups"][0]["representatives"][0]["measurement"]["elapsed_us"] = json!(100_001);
    assert!(decode_value(&inclusive).is_ok());
}

#[test]
fn pinned_historical_overrun_and_passing_file_provide_no_recurrence() {
    let evidence = value(HISTORICAL);
    let history = &evidence["fixture_provenance"];
    assert_eq!(history[0]["pull"], 233);
    assert_eq!(history[0]["case_us"], 118_600);
    assert_eq!(history[0]["budget"], json!({"limit_us":100_000,"comparison":"lt"}));
    assert!(history[0].get("ended_at").is_none());
    assert_eq!(history[1]["pull"], 240);
    assert_eq!(history[1]["passed_tests"], 10);
    assert_eq!(history[1]["file_ms"], 795);
    assert!(history[1].get("case_us").is_none());

    let snapshot = read("ci_recurrence.quang.solid-squid", HISTORICAL.as_bytes()).unwrap();
    let status = meta(
        r#"{"base_url":"https://anthub.quangle.net","covered":"2026-12-14T14:31:03Z","account":"quang",
            "ci_recurrence":{"schema_version":1,"generation":7}}"#,
    );
    let context = ForgeCiCoverage { active_source: "anthub", ..coverage(&status) };
    let group = &snapshot.groups[0];
    assert_eq!(snapshot.completeness, ForgeCiCompleteness::Incomplete);
    assert_eq!((group.executed_samples, group.failed_samples), (0, 0));
    assert_eq!(group.independent_failure_witnesses, None);
    assert!(snapshot.covered(context).is_none());
    assert!(snapshot.clearance_pass(&group.id, 7, 1).is_none());
}

#[test]
fn known_fields_fail_closed_and_unknown_fields_allow_additive_changes() {
    let mut fixture = value(POSITIVE);
    fixture["new_field"] = json!(42);
    fixture["groups"][0]["new_field"] = json!({"another": 42});
    fixture["groups"][0]["representatives"][0]["new_field"] = Value::Null;
    assert!(decode_value(&fixture).is_ok());

    for (path, replacement) in [
        ("/schema_version", json!(2)),
        ("/generation", json!(0)),
        ("/completeness", json!("future")),
        ("/repo", json!("dev/other")),
        ("/source", json!("not.a.source")),
        ("/window_start", json!("2026-12-14T14:00:00+01:00")),
        ("/groups/0/exclusions/unknown", json!(1)),
        ("/base_url", json!("https://forge.example/")),
        ("/window_start", json!("2026-12-14T14:30:00Z")),
        ("/groups/0/signal", json!("future")),
        ("/groups/0/executed_samples", json!(1)),
        ("/groups/0/budget/limit_us", json!(0)),
        ("/groups/0/budget/limit_us", json!(100_000.0)),
        ("/groups/0/budget/comparison", json!("gt")),
        ("/groups/0/test_id", json!("x".repeat(513))),
        ("/groups/0/first_failure/ended_at", json!("2026-12-14T14:30:00Z")),
        ("/groups/0/representatives/0/measurement", Value::Null),
        ("/groups/0/representatives/0/attempt", json!(2)),
        ("/groups/0/representatives/0/ended_at", json!("2026-12-14T14:02:01Z")),
        ("/groups/0/representatives/0/origin", json!("main")),
        ("/groups/0/representatives/0/outcome", json!("infrastructure")),
        ("/groups/0/representatives/1/run_id", json!("trial-1")),
        ("/groups/0/representatives/1/tested_sha", json!("a".repeat(40))),
        ("/groups/0/representatives/1/pull", json!(20)),
        ("/groups/0/independent_failure_witnesses", json!([0, 0])),
        ("/groups/0/independent_failure_witnesses", json!([0, 9])),
    ] {
        let mut malformed = fixture.clone();
        *malformed.pointer_mut(path).unwrap_or_else(|| panic!("missing test field {path}")) = replacement;
        assert!(decode_value(&malformed).is_err(), "accepted malformed {path}");
    }
    assert!(read("ci_recurrence.other.solid-squid", POSITIVE.as_bytes()).is_err());
    for key in ["ci_recurrence.dev", "ci_recurrence.Dev.solid-squid", "ci_recurrence.dev.solid-squid.1"] {
        assert!(ForgeKey::parse(key).is_err(), "accepted malformed key {key}");
    }
    assert_eq!(ForgeKey::ci_recurrence("dev", "solid-squid").unwrap().to_string(), KEY);
}

#[test]
fn payload_limits_apply_to_encoded_bytes_and_group_and_row_counts() {
    let mut bytes = POSITIVE.trim_end().as_bytes().to_vec();
    bytes.resize(CI_RECURRENCE_MAX_BYTES, b' ');
    assert!(read(KEY, &bytes).is_ok());
    bytes.push(b' ');
    assert!(read(KEY, &bytes).is_err());

    let mut fixture = value(CLEARANCE);
    let mut group = fixture["groups"][0].clone();
    group["executed_samples"] = json!(0);
    group.as_object_mut().unwrap().remove("first_pass");
    group.as_object_mut().unwrap().remove("last_pass");
    group["representatives"] = json!([]);
    let groups: Vec<_> = (0..CI_RECURRENCE_MAX_GROUPS)
        .map(|shard| {
            let mut group = group.clone();
            group["shard"] = json!(shard);
            group
        })
        .collect();
    fixture["groups"] = json!(groups);
    assert!(decode_value(&fixture).is_ok());
    group["shard"] = json!(CI_RECURRENCE_MAX_GROUPS);
    fixture["groups"].as_array_mut().unwrap().push(group);
    assert!(decode_value(&fixture).is_err());

    let mut fixture = value(POSITIVE);
    let first = fixture["groups"][0]["representatives"][0].clone();
    fixture["groups"][0]["representatives"] = json!(vec![first; CI_RECURRENCE_MAX_REPRESENTATIVES + 1]);
    assert!(decode_value(&fixture).is_err());
}

#[test]
fn purported_witness_sha_also_seen_on_another_pull_is_rejected() {
    let mut snapshot = value(POSITIVE);
    let mut third = snapshot["groups"][0]["representatives"][0].clone();
    third["pull"] = json!(40);
    third["run_id"] = json!("trial-3");
    third["execution_order"] = json!(11);
    third["lineage"] = json!("other");
    third.as_object_mut().unwrap().remove("run_url");
    snapshot["groups"][0]["representatives"].as_array_mut().unwrap().push(third);
    snapshot["groups"][0]["executed_samples"] = json!(3);
    snapshot["groups"][0]["failed_samples"] = json!(3);
    assert!(decode_value(&snapshot).is_err());
    snapshot["groups"][0].as_object_mut().unwrap().remove("independent_failure_witnesses");
    assert!(decode_value(&snapshot).is_ok());
}

#[test]
fn coverage_requires_the_active_authorized_forge_and_nats_watermarks() {
    let snapshot = decode(POSITIVE);
    let meta = meta(META);
    let context = coverage(&meta);
    let wrong_origin = ForgeMeta { base_url: "https://other.example".into(), ..meta.clone() };
    let wrong_account = ForgeMeta { account: "other".into(), ..meta.clone() };
    let no_boards = ForgeMeta { boards_covered: None, ..meta.clone() };
    let no_capability = ForgeMeta { ci_recurrence: None, ..meta.clone() };
    let generation_mismatch =
        ForgeMeta { ci_recurrence: Some(ForgeCiCapability { schema_version: 1, generation: 8 }), ..meta.clone() };
    for missed in [
        ForgeCiCoverage { active_source: "other", ..context },
        ForgeCiCoverage { meta: &wrong_origin, ..context },
        ForgeCiCoverage { meta: &wrong_account, ..context },
        ForgeCiCoverage { meta: &no_capability, ..context },
        ForgeCiCoverage { meta: &generation_mismatch, ..context },
        ForgeCiCoverage { authorized_led_board: false, ..context },
        ForgeCiCoverage { cutover_at: Some(at("13:00:01")), ..context },
        ForgeCiCoverage { max_entry_age: Some(TimeDelta::seconds(3)), ..context },
        ForgeCiCoverage { nats_now: at("14:36:04"), ..context },
        ForgeCiCoverage { nats_now: at("14:31:03"), ..context },
        ForgeCiCoverage { entry_put_at: meta.covered, ..context },
        ForgeCiCoverage { foreign_board_watermark: meta.boards_covered, ..context },
        ForgeCiCoverage { meta: &no_boards, foreign_board_watermark: Some(at("14:31:02")), ..context },
    ] {
        assert!(snapshot.covered(missed).is_none(), "{missed:?}");
    }
    assert!(
        snapshot
            .covered(ForgeCiCoverage {
                cutover_at: Some(at("13:00:00")),
                max_entry_age: Some(TimeDelta::seconds(4)),
                ..context
            })
            .is_some()
    );
    assert!(snapshot.covered(ForgeCiCoverage { foreign_board_watermark: Some(at("14:31:02")), ..context },).is_some());
}

#[test]
fn rereads_and_generation_resets_preserve_watermarks_without_accepting_replay() {
    let snapshot = decode(POSITIVE);
    let meta = meta(META);
    let context = coverage(&meta);
    let previous = snapshot.covered(context).unwrap();
    let restored = serde_json::from_str(&serde_json::to_string(&previous).unwrap()).unwrap();
    let reread = ForgeCiCoverage { previous: Some(restored), ..context };
    assert_eq!(snapshot.covered(reread), Some(previous));
    assert!(snapshot.covered(ForgeCiCoverage { entry_put_at: at("14:31:01"), ..reread }).is_none());
    assert!(snapshot.covered(ForgeCiCoverage { nats_now: at("14:36:04"), ..reread }).is_none());
    let mut conflict = value(POSITIVE);
    conflict["window_end"] = json!("2026-12-14T14:30:30Z");
    assert!(decode_value(&conflict).unwrap().covered(reread).is_none());

    let mut reset = value(POSITIVE);
    reset["generation"] = json!(8);
    reset["window_end"] = json!("2026-12-14T14:29:00Z");
    let reset = decode_value(&reset).unwrap();
    let fresh = at("14:31:02.500");
    assert!(reset.covered(ForgeCiCoverage { entry_put_at: fresh, previous: Some(previous), ..context }).is_none());
    let new_cap = ForgeCiCapability { schema_version: 1, generation: 8 };
    let new_meta = ForgeMeta { ci_recurrence: Some(new_cap), ..meta.clone() };
    let reset_context = ForgeCiCoverage { meta: &new_meta, entry_put_at: fresh, previous: Some(previous), ..context };
    let new_mark = reset.covered(reset_context).unwrap();
    assert!(reset.covered(ForgeCiCoverage { entry_put_at: previous.entry_put_at, ..reset_context }).is_none());

    let stale_context = ForgeCiCoverage { entry_put_at: at("14:31:02.750"), previous: Some(new_mark), ..context };
    assert!(snapshot.covered(stale_context).is_none());
    let mut regressed = value(POSITIVE);
    regressed["window_end"] = json!("2026-12-14T14:29:00Z");
    assert!(
        decode_value(&regressed)
            .unwrap()
            .covered(ForgeCiCoverage { entry_put_at: fresh, previous: Some(previous), ..context },)
            .is_none()
    );
}

#[test]
fn sample_counts_account_for_all_known_orders_and_overlapping_ranges() {
    let mut failures = value(POSITIVE);
    let group = &mut failures["groups"][0];
    group["representatives"][0]["execution_order"] = json!(11);
    assert!(decode_value(&failures).is_err());

    let mut passes = value(CLEARANCE);
    let group = &mut passes["groups"][0];
    group["executed_samples"] = json!(2);
    group["first_pass"]["execution_order"] = json!(11);
    group["last_pass"]["execution_order"] = json!(15);
    assert!(decode_value(&passes).is_err());
    passes["groups"][0]["executed_samples"] = json!(3);
    assert!(decode_value(&passes).is_ok());

    let mut mixed = value(POSITIVE);
    let group = &mut mixed["groups"][0];
    group["executed_samples"] = json!(5);
    group["failed_samples"] = json!(3);
    group["first_pass"] = json!({"execution_order":11,"ended_at":"2026-12-14T14:04:00Z"});
    group["last_pass"] = json!({"execution_order":14,"ended_at":"2026-12-14T14:05:00Z"});
    // The pass at order 11 occupies the only remaining slot in the failure range.
    assert!(decode_value(&mixed).is_err());

    let mut mixed = value(POSITIVE);
    let group = &mut mixed["groups"][0];
    group["executed_samples"] = json!(7);
    group["failed_samples"] = json!(4);
    group["first_pass"] = json!({"execution_order":11,"ended_at":"2026-12-14T14:04:00Z"});
    group["last_pass"] = json!({"execution_order":14,"ended_at":"2026-12-14T14:05:00Z"});
    group["last_failure"]["execution_order"] = json!(15);
    // The individual ranges have room for their outcome. The combined range has six slots for seven samples.
    assert!(decode_value(&mixed).is_err());
    mixed["groups"][0]["executed_samples"] = json!(6);
    assert!(decode_value(&mixed).is_ok());
}

#[test]
fn quiet_incomplete_and_wrong_generation_snapshots_do_not_clear() {
    let pass = decode(CLEARANCE);
    assert_eq!(serde_json::to_value(&pass).unwrap(), value(CLEARANCE));
    let failures = decode(POSITIVE);
    let group = &failures.groups[0];
    let id = &group.id;
    let failure_order = group.last_failure.unwrap().execution_order;
    assert!(failures.window_end <= pass.window_start);
    let first_meta = meta(META);
    let watermark = failures.covered(coverage(&first_meta)).unwrap();
    let later_meta = ForgeMeta { covered: at("14:41:03"), boards_covered: Some(at("14:41:03")), ..first_meta };
    let later_coverage = ForgeCiCoverage {
        previous: Some(watermark),
        entry_put_at: at("14:41:02"),
        meta_put_at: at("14:41:04"),
        nats_now: at("14:41:05"),
        ..coverage(&later_meta)
    };
    assert!(pass.covered(later_coverage).is_some());
    let accepted = pass.clearance_pass(id, failures.generation, failure_order).unwrap();
    assert_eq!(accepted.position.execution_order, 13);
    assert_eq!(accepted.measurement, Some(ForgeCiMeasurement::Duration { elapsed_us: 99_999 }));
    assert!(pass.clearance_pass(id, 7, 13).is_none());
    assert!(pass.clearance_pass(id, 6, 12).is_none());
    let different_budget = ForgeCiGroupId {
        budget: Some(ForgeCiBudget { limit_us: 100_000, comparison: ForgeCiComparison::Le }),
        ..id.clone()
    };
    assert!(pass.clearance_pass(&different_budget, 7, 12).is_none());

    for (path, replacement) in [
        ("/groups", json!([])),
        ("/completeness", json!("incomplete")),
        ("/groups_truncated", json!(true)),
        ("/groups/0/representatives", json!([])),
    ] {
        let mut fixture = value(CLEARANCE);
        *fixture.pointer_mut(path).unwrap() = replacement;
        assert!(decode_value(&fixture).unwrap().clearance_pass(id, 7, 12).is_none());
    }
    assert!(decode(POSITIVE).clearance_pass(id, 7, 12).is_none());
}

#[test]
fn test_failure_evidence_omits_budget_and_measurement() {
    let mut fixture = value(POSITIVE);
    let group = &mut fixture["groups"][0];
    group["signal"] = json!("test_failure");
    let budget = group.as_object_mut().unwrap().remove("budget").unwrap();
    for row in group["representatives"].as_array_mut().unwrap() {
        row.as_object_mut().unwrap().remove("measurement");
    }
    let decoded = decode_value(&fixture).unwrap();
    assert_eq!(decoded.groups[0].id.signal, ForgeCiSignal::TestFailure);
    assert_eq!(decoded.groups[0].independent_failure_witnesses, Some([0, 1]));

    let mut with_budget = fixture.clone();
    with_budget["groups"][0]["budget"] = budget;
    assert!(decode_value(&with_budget).is_err());
    fixture["groups"][0]["representatives"][0]["measurement"] = json!({"kind":"duration","elapsed_us":100_000});
    assert!(decode_value(&fixture).is_err());
}

#[test]
fn run_references_match_the_live_origin_repository_run_revision_and_pull() {
    let snapshot = decode(POSITIVE);
    let row = &snapshot.groups[0].representatives[0];
    let run = ForgeRun {
        source: snapshot.source.clone(),
        at: at("14:29:00"),
        base_url: snapshot.base_url.clone(),
        repo: snapshot.repo.clone(),
        run_id: row.run_id.clone(),
        url: row.run_url.clone().unwrap(),
        pull: row.pull,
        name: "test".into(),
        sha: row.tested_sha.clone(),
        state: ForgeRunState::Failure,
        runner: None,
        summary: None,
        log_tail: None,
    };
    assert_eq!(snapshot.live_run_url(row, &run), row.run_url.as_deref());
    let mut uncertain = value(POSITIVE);
    uncertain["groups"][0]["representatives"][0]["lineage"] = json!("unknown");
    assert!(decode_value(&uncertain).is_err());
    uncertain["groups"][0].as_object_mut().unwrap().remove("independent_failure_witnesses");
    let uncertain = decode_value(&uncertain).unwrap();
    let row_with_url = &uncertain.groups[0].representatives[0];
    assert_eq!(uncertain.live_run_url(row_with_url, &run), row.run_url.as_deref());

    assert!(snapshot.live_run_url(row, &ForgeRun { pull: None, ..run.clone() }).is_none());
    assert!(snapshot.live_run_url(row, &ForgeRun { sha: row.head.clone(), ..run }).is_none());

    for url in [
        "https://forge.example/dev/solid-squid/runs/other",
        "https://forge.example/dev/other/runs/trial-1",
        "https://other.example/dev/solid-squid/runs/trial-1",
        "https://FORGE.EXAMPLE/dev/solid-squid/runs/trial-1",
        "https://forge.example/api/jobs/trial-1/log",
    ] {
        let mut fixture = value(POSITIVE);
        fixture["groups"][0]["representatives"][0]["run_url"] = json!(url);
        assert!(decode_value(&fixture).is_err(), "{url}");
    }
}

#[test]
fn malformed_ci_extensions_leave_existing_state_readable() {
    let mut announcement = value(META);
    announcement.as_object_mut().unwrap().remove("ci_recurrence");
    assert_eq!(meta(&announcement.to_string()).ci_recurrence, None);
    for extension in [
        json!({"schema_version":2,"generation":7}),
        json!({"schema_version":1,"generation":0}),
        json!({"schema_version":1,"generation":"wrong"}),
        json!("malformed"),
    ] {
        announcement["ci_recurrence"] = extension;
        let decoded = meta(&announcement.to_string());
        assert_eq!(decoded.ci_recurrence, None);
        assert_eq!(decoded.covered, at("14:31:03"));
    }
    for raw in ["[1,7]", r#"{"schema_version":1,"generation":1e400}"#] {
        let announcement = format!(
            r#"{{"ci_recurrence":{raw},"base_url":"https://forge.example","covered":"2026-12-14T14:31:03Z","account":"dev"}}"#
        );
        let decoded = meta(&announcement);
        assert_eq!(decoded.ci_recurrence, None, "{raw}");
        assert_eq!(decoded.covered, at("14:31:03"));
    }
    assert!(read(KEY, b"malformed").is_err());
    assert!(matches!(
        ForgeKey::parse("run.dev.solid-squid.R-1").unwrap().read(
            br#"{"source":"anthub-fixture","at":"2026-12-14T14:31:00Z","base_url":"https://forge.example",
                "repo":"dev/solid-squid","run_id":"R-1","url":"https://forge.example/dev/solid-squid/runs/R-1",
                "name":"test","sha":"abc123","state":"running","ci_recurrence":"malformed"}"#
        ),
        Ok(ForgeValue::Run(_))
    ));
    assert!(matches!(
        ForgeKey::parse("pull.dev.solid-squid.42").unwrap().read(
            br#"{"source":"anthub-fixture","at":"2026-12-14T14:31:00Z","base_url":"https://forge.example",
                "repo":"dev/solid-squid","pull":42,"url":"https://forge.example/dev/solid-squid#42",
                "head":"abc123","state":"open","blockers":[],"reviews":[],"ci_recurrence":"malformed"}"#
        ),
        Ok(ForgeValue::Pull(_))
    ));
}
