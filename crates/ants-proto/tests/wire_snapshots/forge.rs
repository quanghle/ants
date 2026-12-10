//! Snapshots of what a bus forge puts in the bucket `ants_forge_state`: the announcement, a pull request with its
//! blockers and reviews, a check run, and their keys.

use ants_proto::forge::*;

use super::*;

fn blockers() -> Vec<ForgeBlocker> {
    vec![
        ForgeBlocker { kind: "review".to_owned(), act: false, text: "waiting for a review of rauru".to_owned() },
        ForgeBlocker { kind: "checks".to_owned(), act: true, text: "run R-1 (test) failed".to_owned() },
    ]
}

fn reviews() -> Vec<ForgeReview> {
    vec![
        ForgeReview {
            reviewer: user("rauru"),
            verdict: ForgeReviewVerdict::Changes,
            sha: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            at: Some(at(5)),
            body: Some("The key names the account.".to_owned()),
            truncated: true,
        },
        ForgeReview {
            reviewer: user("riju"),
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
    snap("forge_meta", &ForgeMeta { base_url: "https://hub.example".to_owned(), covered: at(8) });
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
        ForgeKey::clock("S-01").unwrap(),
        ForgeKey::pull("ants", 7).unwrap(),
        ForgeKey::run("ants", "R-1").unwrap(),
    ];
    snap_line("forge_keys", &keys.map(|key| key.to_string()).join("\n"));
    let urls = [
        ForgePullUrl::parse("https://hub.example/quang/ants#7").unwrap().to_string(),
        ForgeRunUrl::parse("https://hub.example/quang/ants/runs/R-1").unwrap().to_string(),
    ];
    snap_line("forge_urls", &urls.join("\n"));
}
