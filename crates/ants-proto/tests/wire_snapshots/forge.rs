//! Snapshots of what a bus forge puts in the bucket `ants_forge_state`: the announcement, a pull request with its
//! blockers and reviews, a check run, and their keys.

use ants_proto::forge::*;

use super::*;

fn member(account: &str, name: &str) -> ForgeMember {
    ForgeMember::new(account, user(name)).unwrap()
}

fn blockers() -> Vec<ForgeBlocker> {
    vec![
        ForgeBlocker { kind: "review".to_owned(), act: false, text: "waiting for a review of rauru".to_owned() },
        ForgeBlocker { kind: "checks".to_owned(), act: true, text: "run R-1 (test) failed".to_owned() },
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
        task: Some("ants-snm.1".parse().unwrap()),
        thread: Some(thread()),
        state,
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
    };
    snap("forge_meta", &ForgeMeta { boards_covered: Some(at(6)), ..meta.clone() });
    snap("forge_meta_bare", &meta);
    snap("forge_pull_state_variants", &[ForgePullState::Open, ForgePullState::Closed, ForgePullState::Landed]);
    snap("forge_pull", &pull(ForgePullState::Landed));
    snap(
        "forge_pull_bare",
        &ForgePull {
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
