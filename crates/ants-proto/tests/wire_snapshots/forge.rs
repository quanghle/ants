//! Snapshots of what a bus forge puts in the bucket `ants_forge_state`: the announcement, a pull request with its
//! blockers and reviews, a check run, and their keys.

use ants_proto::forge::*;

use super::*;

fn member(account: &str, name: &str) -> ForgeMember {
    ForgeMember::new(account, user(name)).unwrap()
}

fn blockers() -> Vec<ForgeBlocker> {
    vec![
        ForgeBlocker {
            kind: "review".to_owned(),
            act: false,
            text: "waiting for a review of rauru".to_owned(),
            detail: None,
        },
        ForgeBlocker {
            kind: "checks".to_owned(),
            act: true,
            text: "run R-1 (test) failed".to_owned(),
            detail: Some("2 tests failed".to_owned()),
        },
    ]
}

fn reviews() -> Vec<ForgeReview> {
    vec![
        ForgeReview {
            reviewer: member("quang", "rauru"),
            verdict: ForgeReviewVerdict::Changes,
            sha: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            at: Some(at(5)),
            body: Some("The key names the account.".to_owned()),
            truncated: true,
        },
        ForgeReview {
            reviewer: member("quang", "riju"),
            verdict: ForgeReviewVerdict::Approve,
            sha: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            at: None,
            body: None,
            truncated: false,
        },
    ]
}

fn pull(state: ForgePullState) -> ForgePull {
    ForgePull {
        source: "S-01".to_owned(),
        at: at(7),
        base_url: "https://hub.example".to_owned(),
        repo: "quang/ants".to_owned(),
        pull: 7,
        url: "https://hub.example/quang/ants#7".to_owned(),
        head: "0123456789abcdef0123456789abcdef01234567".to_owned(),
        author_member: Some(member("quang", "impa")),
        last_pusher: Some(member("other", "zelda")),
        task: Some("ants-snm.1".parse().unwrap()),
        thread: Some(thread()),
        state,
        parent: None,
        merge_readiness: None,
        review_status: None,
        merge_sha: Some("fedcba9876543210fedcba9876543210fedcba98".to_owned()),
        blockers: blockers(),
        reviews: reviews(),
    }
}

#[test]
fn forge_state() {
    snap("forge_rename", &ForgeRename { source: "S-01".into(), old: "previous".into(), new: "quang".into() });
    let meta = ForgeMeta {
        base_url: "https://hub.example".to_owned(),
        covered: at(8),
        account: "quang".to_owned(),
        boards_covered: None,
        ci_recurrence: None,
    };
    snap("forge_meta", &ForgeMeta { boards_covered: Some(at(6)), ..meta.clone() });
    snap("forge_meta_bare", &meta);
    snap("forge_pull_state_variants", &[ForgePullState::Open, ForgePullState::Closed, ForgePullState::Landed]);
    snap("forge_pull", &pull(ForgePullState::Landed));
    snap(
        "forge_pull_bare",
        &ForgePull {
            author_member: None,
            last_pusher: None,
            task: None,
            thread: None,
            merge_sha: None,
            blockers: Vec::new(),
            reviews: Vec::new(),
            ..pull(ForgePullState::Open)
        },
    );
    snap(
        "forge_review_verdict_variants",
        &[ForgeReviewVerdict::Approve, ForgeReviewVerdict::Changes, ForgeReviewVerdict::Other],
    );
    snap(
        "forge_run_state_variants",
        &[
            ForgeRunState::Queued,
            ForgeRunState::Running,
            ForgeRunState::Success,
            ForgeRunState::Failure,
            ForgeRunState::Cancelled,
            ForgeRunState::Skipped,
        ],
    );
    snap(
        "forge_run",
        &ForgeRun {
            source: "S-01".to_owned(),
            at: at(9),
            base_url: "https://hub.example".to_owned(),
            repo: "quang/ants".to_owned(),
            run_id: "R-1".to_owned(),
            url: "https://hub.example/quang/ants/runs/R-1".to_owned(),
            pull: Some(7),
            name: "test".to_owned(),
            sha: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            state: ForgeRunState::Failure,
            runner: Some("runner-1".to_owned()),
            summary: Some("2 tests failed".to_owned()),
            log_tail: Some("error: test failed".to_owned()),
        },
    );
}

#[test]
fn blocker_detail_defaults_to_none_and_is_skipped_when_absent() {
    let text = r#"{"kind":"check","act":false,"text":"required trial check test is stopped"}"#;
    let blocker: ForgeBlocker = serde_json::from_str(text).unwrap();
    assert!(blocker.detail.is_none());
    assert!(blocker.is_stopped_check());
    assert_eq!(serde_json::to_value(&blocker).unwrap(), serde_json::from_str::<serde_json::Value>(text).unwrap());
    let with = ForgeBlocker { detail: Some("runner failed".into()), ..blocker };
    assert_eq!(serde_json::to_value(with).unwrap()["detail"], "runner failed");
}

#[test]
fn forge_keys() {
    let keys = [
        ForgeKey::meta("S-01").unwrap(),
        ForgeKey::rename("previous").unwrap(),
        ForgeKey::clock("S-01").unwrap(),
        ForgeKey::pull("quang", "ants", 7).unwrap(),
        ForgeKey::run("quang", "ants", "R-1").unwrap(),
    ];
    snap_line("forge_keys", &keys.map(|key| key.to_string()).join("\n"));
    let urls = [
        ForgePullUrl::parse("https://hub.example/quang/ants#7").unwrap().to_string(),
        ForgeRunUrl::parse("https://hub.example/quang/ants/runs/R-1").unwrap().to_string(),
    ];
    snap_line("forge_urls", &urls.join("\n"));
}

#[test]
fn parent_and_safe_stack_evidence_are_additive() {
    let mut pull = pull(ForgePullState::Open);
    pull.parent = Some("#6".to_owned());
    let encoded = serde_json::to_value(&pull).unwrap();
    assert_eq!(encoded["parent"], "#6");
    let decoded: ForgePull = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded.parent.as_deref(), Some("#6"));
    let evidence = ResultStackEvidence {
        pulls: vec![ResultPull {
            url: pull.url,
            state: ForgePullState::Open,
            parent: Some("#6".to_owned()),
            conflict: Some("conflicts with main".to_owned()),
        }],
        unknown: Some("missing #6".to_owned()),
    };
    let decoded: ResultStackEvidence = serde_json::from_value(serde_json::to_value(&evidence).unwrap()).unwrap();
    assert_eq!(decoded, evidence);
}

/// An event of the pull request 7, fully populated, with `change`.
fn event(change: ForgeChange) -> ForgeEvent {
    ForgeEvent {
        id: "01JF0000000000000000000001".to_owned(),
        source: "S-01".to_owned(),
        sequence: 42,
        base_url: "https://hub.example".to_owned(),
        url: "https://hub.example/quang/ants#7".to_owned(),
        repo: "quang/ants".to_owned(),
        pull: Some(7),
        task: Some("ants-yfz".parse().unwrap()),
        thread: Some(thread()),
        actor: Some(member("quang", "hudson")),
        change,
    }
}

#[test]
fn forge_events() {
    let branch = format!("ants/dev-a/{}", thread());
    let sha = "0123456789abcdef0123456789abcdef01234567".to_owned();
    let changes = [
        ("opened", ForgeChange::Opened { branch: branch.clone(), author: member("quang", "dev-a") }),
        ("pushed", ForgeChange::Pushed { branch: branch.clone(), author: member("quang", "dev-a") }),
        ("closed", ForgeChange::Closed { branch, author: member("quang", "dev-a") }),
        (
            "reviewed",
            ForgeChange::Reviewed {
                reviewer: member("quang", "rauru"),
                verdict: ForgeReviewVerdict::Changes,
                body: Some("The key names the account.".to_owned()),
            },
        ),
        (
            "commented",
            ForgeChange::Commented { author: member("quang", "riju"), body: "Is the lint rule on?".to_owned() },
        ),
        (
            "checks",
            ForgeChange::Checks {
                checks: vec![ForgeCheck {
                    name: "test".to_owned(),
                    state: "failure".to_owned(),
                    runner: Some("runner-1".to_owned()),
                    summary: Some("2 tests failed".to_owned()),
                    log_tail: Some("error: test failed".to_owned()),
                    run_id: Some("R-1".to_owned()),
                }],
            },
        ),
        ("armed", ForgeChange::Armed),
        ("queued", ForgeChange::Queued),
        ("left_queue", ForgeChange::LeftQueue { reason: "a check failed".to_owned() }),
        ("landed", ForgeChange::Landed { head: Some(sha.clone()), merge_sha: Some(sha) }),
        ("conflict", ForgeChange::Conflict),
        ("ready", ForgeChange::Ready),
        ("urgent_on", ForgeChange::Urgent { on: true }),
        ("urgent_off", ForgeChange::Urgent { on: false }),
    ];
    for (kind, change) in changes {
        snap(&format!("forge_event_{kind}"), &event(change));
    }
}

#[test]
fn forge_event_of_the_main_branch_and_with_fields_left_out() {
    let main = ForgeEvent {
        pull: None,
        task: None,
        thread: None,
        actor: None,
        url: "https://hub.example/quang/ants".to_owned(),
        ..event(ForgeChange::Landed { head: None, merge_sha: None })
    };
    snap("forge_event_main_bare", &main);
    let checks = ForgeChange::Checks {
        checks: vec![ForgeCheck {
            name: "lint".to_owned(),
            state: "success".to_owned(),
            runner: None,
            summary: None,
            log_tail: None,
            run_id: None,
        }],
    };
    snap("forge_event_checks_bare", &event(checks));
}

#[test]
fn forge_subjects() {
    let subjects = [ForgeSubject::main("quang", "ants").unwrap(), ForgeSubject::pull("quang", "ants", 7).unwrap()];
    snap_line("forge_subjects", &subjects.map(|subject| subject.to_string()).join("\n"));
}

fn read_pull(state: ForgePullState, readiness: serde_json::Value) -> ForgePull {
    let mut original = pull(state);
    original.merge_sha = None;
    let mut value = serde_json::to_value(&original).unwrap();
    value["merge_readiness"] = readiness;
    let key = ForgeKey::pull("quang", "ants", 7).unwrap();
    let ForgeValue::Pull(decoded) = key.read(&serde_json::to_vec(&value).unwrap()).unwrap() else { panic!() };
    assert_eq!(decoded.author_member, original.author_member);
    assert_eq!(decoded.last_pusher, original.last_pusher);
    assert_eq!(decoded.reviews, original.reviews);
    assert_eq!(decoded.blockers, original.blockers);
    *decoded
}

#[test]
fn readiness_round_trip() {
    use serde_json::json;
    let open = ForgePullState::Open;
    let head = pull(open).head;
    let mut value = json!({"eligibility":"eligible","arm":"unarmed"});
    assert!(read_pull(open, value.clone()).readiness().unwrap().episode.is_none());
    value["episode"] = json!({"id":"first","head":head});
    let unanchored = read_pull(open, value.clone());
    let first = unanchored.readiness().unwrap().episode.as_ref().unwrap();
    assert!(first.since.is_none());
    assert_eq!(serde_json::to_value(unanchored.readiness()).unwrap(), value);
    value["episode"] = json!({"id":"second","head":head,"since":"2026-12-14T15:00:00.123456789Z"});
    for reason in ["cancelled", "human_author", "auto_arm_off", "predates_auto_arm", "disarmed"] {
        value["unarmed_reason"] = json!(reason);
        let decoded = read_pull(open, value.clone());
        let episode = decoded.readiness().unwrap().episode.as_ref().unwrap();
        assert_ne!(episode.id, first.id);
        assert_eq!(episode.since.unwrap().timestamp_subsec_nanos(), 123456789);
        assert_eq!(serde_json::to_value(&decoded).unwrap()["merge_readiness"], value);
    }
    value["extra"] = json!(true);
    assert!(read_pull(open, value).readiness().is_some());
    for arm in ["armed", "queued"] {
        assert!(read_pull(open, json!({"eligibility":"ineligible","arm":arm})).readiness().is_some());
    }
}

#[test]
fn unknown_readiness_fields_preserve_other_evidence() {
    use serde_json::json;
    let open = ForgePullState::Open;
    for unknown in ["unknown", "future_variant"] {
        let decoded = read_pull(
            open,
            json!({
                "eligibility": "eligible",
                "arm": "unarmed",
                "unarmed_reason": unknown,
                "episode": {"id": "a", "head": pull(open).head, "since": "2026-12-14T15:00:00.123456789Z"}
            }),
        );
        let readiness = decoded.readiness().unwrap();
        assert_eq!(readiness.unarmed_reason, Some(ForgeUnarmedReason::Unknown));
        assert!(readiness.episode.as_ref().unwrap().since.is_some());

        for (wire, arm) in [("armed", ForgeArm::Armed), ("queued", ForgeArm::Queued)] {
            let decoded = read_pull(open, json!({"eligibility": unknown, "arm": wire}));
            let readiness = decoded.readiness().unwrap();
            assert_eq!(readiness.eligibility, ForgeEligibility::Unknown);
            assert_eq!(readiness.arm, arm);
        }
        let decoded = read_pull(open, json!({"eligibility": "ineligible", "arm": unknown}));
        let readiness = decoded.readiness().unwrap();
        assert_eq!(readiness.eligibility, ForgeEligibility::Ineligible);
        assert_eq!(readiness.arm, ForgeArm::Unknown);
    }
}

#[test]
fn unusable_readiness_is_local() {
    use serde_json::json;
    let open = ForgePullState::Open;
    let valid = json!({"eligibility":"eligible","arm":"unarmed","episode":{"id":"a","head":pull(open).head}});
    for state in [ForgePullState::Closed, ForgePullState::Landed] {
        assert!(read_pull(state, valid.clone()).readiness().is_none());
    }
    for bad in [json!(null), json!([]), json!({}), json!({"arm":"armed"}), json!({"eligibility":"eligible"})] {
        assert!(read_pull(open, bad).readiness().is_none());
    }
    for (key, bad) in [
        ("eligibility", json!("ineligible")),
        ("eligibility", json!("future")),
        ("eligibility", json!("unknown")),
        ("arm", json!("queued")),
        ("arm", json!("armed")),
        ("arm", json!("future")),
        ("arm", json!("unknown")),
        ("unarmed_reason", json!(false)),
        ("episode", json!({})),
        ("episode", json!(null)),
        ("episode", json!(["a", pull(open).head])),
    ] {
        let mut value = valid.clone();
        value[key] = bad;
        assert!(read_pull(open, value).readiness().is_none(), "{key}");
    }
    for (key, bad) in [
        ("head", json!("other")),
        ("id", json!("")),
        ("id", json!(5)),
        ("id", json!("opaque\nvalue")),
        ("since", json!("yesterday")),
        ("since", json!("2026-12-14T15:00:00+04:00")),
        ("since", json!(null)),
    ] {
        let mut value = valid.clone();
        value["episode"][key] = bad;
        assert!(read_pull(open, value).readiness().is_none(), "{key}");
    }
    assert!(
        read_pull(open, json!({"eligibility":"eligible","arm":"armed","unarmed_reason":"cancelled"}))
            .readiness()
            .is_none()
    );
}

#[test]
fn out_of_range_readiness_number_is_local() {
    let original = pull(ForgePullState::Open);
    let original_json = serde_json::to_string(&original).unwrap();
    let value = format!(
        r#"{{{},"merge_readiness":{{"eligibility":1e400,"arm":"unarmed"}}}}"#,
        original_json.trim_start_matches('{').trim_end_matches('}'),
    );
    let key = ForgeKey::pull("quang", "ants", 7).unwrap();
    let ForgeValue::Pull(decoded) = key.read(value.as_bytes()).unwrap() else { panic!() };
    assert_eq!(*decoded, original);
}
