//! Milestone identities, and the checks of milestone and focus operations: what a request may carry before the keeper
//! decides it.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};

use super::removal::{CandidateDecision, FollowUpDraft, LateMergeAction, RemovalAction, ScopeApproval};
use super::*;
use crate::{BoardPrefix, TaskDraft, TaskId};

fn id(s: &str) -> MilestoneId {
    s.parse().unwrap()
}

fn task(s: &str) -> TaskId {
    s.parse().unwrap()
}

fn board(s: &str) -> BoardPrefix {
    s.parse().unwrap()
}

fn at(s: &str) -> DateTime<Utc> {
    s.parse().unwrap()
}

const COMMIT: &str = "8318695e49b19c6230e6db515f89415061cab135";
const DIGEST: &str = "sha256:9f4c2a1b8e7d6c5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3ee12a";

fn terms() -> RemovalTerms {
    RemovalTerms {
        reason: "deferred to 0.10".to_owned(),
        preview_digest: DIGEST.to_owned(),
        request_exclusion: true,
        approvals: BTreeMap::from([(
            board("ants"),
            ScopeApproval { by: "quang".parse().unwrap(), at: at("2026-12-15T17:58:00Z") },
        )]),
        candidate_decisions: BTreeMap::from([(
            board("ants"),
            CandidateDecision {
                version: "0.9.0-rc.1".to_owned(),
                commit: COMMIT.to_owned(),
                by: "quang".parse().unwrap(),
                at: at("2026-12-15T17:58:00Z"),
                reason: "void rc.1".to_owned(),
            },
        )]),
        action: RemovalAction::ScopeOnly,
        follow_ups: Vec::new(),
    }
}

#[test]
fn ids_are_ms_and_a_base_of_3_to_16() {
    for good in ["ms-k4p", "ms-abc", "ms-0123456789abcdef"] {
        let parsed = id(good);
        assert_eq!(parsed.as_str(), good);
        assert_eq!(MilestoneId::from_key(&parsed.key()).unwrap(), parsed);
    }
    assert_eq!(id("ms-k4p").key(), "_m.id.ms-k4p");
    assert_eq!(id("ms-k4p").base(), "k4p");
    assert_eq!(MilestoneId::new("r7q").unwrap(), id("ms-r7q"));
    for bad in ["ms-ab", "ms-0123456789abcdefg", "ms-K4P", "ms-k4p.1", "k4p", "ms_k4p", "ms-", "ms-k-4"] {
        assert!(bad.parse::<MilestoneId>().is_err(), "{bad}");
        assert!(serde_json::from_value::<MilestoneId>(serde_json::json!(bad)).is_err(), "{bad}");
    }
    assert!(MilestoneId::from_key("ants.k4p").is_err());
}

#[test]
fn milestone_keys_are_apart_from_every_task_key() {
    // A board prefix starts with a letter, so no task key starts with `_`.
    assert!(!task("ants-a1").key().starts_with('_'));
    assert!(TaskId::from_key(&id("ms-k4p").key()).is_err());
    assert!(TaskId::from_key(FOCUS_KEY).is_err());
}

#[test]
fn dispatch_ranks_order_p0_first_and_unfocused_between_scope_and_spillover() {
    let ranks = [
        DispatchRank::P0,
        DispatchRank::BlockerOrPrereq,
        DispatchRank::FocusedScope,
        DispatchRank::Unfocused,
        DispatchRank::Spillover,
        DispatchRank::Backlog,
    ];
    for (n, rank) in ranks.iter().enumerate() {
        assert_eq!(usize::from(rank.as_u8()), n);
    }
    assert!(ranks.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(serde_json::to_value(DispatchRank::BlockerOrPrereq).unwrap(), "blocker_or_prereq");
    assert_eq!(serde_json::to_value(DispatchRank::P0).unwrap(), "p0");
}

#[test]
fn release_versions_repos_and_branches_are_checked() {
    assert!(check_release_version("0.9.0-rc.1").is_ok());
    for bad in ["", "0.9 rc", "v\u{7}", &"1".repeat(65)] {
        assert!(check_release_version(bad).is_err(), "{bad:?}");
    }
    for good in
        ["https://anthub.quangle.net/quang/ants", "https://github.com/quanghle/ants-web", "https://host:8443/a/b"]
    {
        assert!(check_repo(good).is_ok(), "{good}");
    }
    for bad in [
        "http://github.com/a/b",
        "https://GitHub.com/a/b",
        "https://github.com/a/b/",
        "https://github.com/a/b.git",
        "https://github.com",
        "https://user@github.com/a/b",
        "https://github.com/a/../b",
        "https://github.com/a/b?x=1",
    ] {
        assert!(check_repo(bad).is_err(), "{bad}");
    }
    assert!(check_branch("release/0.9").is_ok());
    for bad in ["", "a b", "a..b", "main\n"] {
        assert!(check_branch(bad).is_err(), "{bad:?}");
    }
    assert!(is_full_commit(COMMIT));
    for bad in ["8318695e", &COMMIT.to_uppercase(), &format!("{COMMIT}0")] {
        assert!(!is_full_commit(bad), "{bad}");
    }
}

#[test]
fn operations_within_bounds_pass() {
    let ms = id("ms-k4p");
    let ops = [
        MilestoneOp::Create {
            name: "Sign-up on the host".to_owned(),
            board: board("ants"),
            release_version: Some("0.9.0".to_owned()),
            local_owner: None,
        },
        MilestoneOp::Respond {
            milestone: ms.clone(),
            board: board("hub"),
            response: InviteResponse::Accept,
            release_version: Some("1.4.0".to_owned()),
            local_owner: Some("daruk".parse().unwrap()),
            reason: None,
        },
        MilestoneOp::SetBoardTarget {
            milestone: ms.clone(),
            board: board("web"),
            repo: "https://anthub.quangle.net/quang/ants-web".to_owned(),
            branch: "main".to_owned(),
            tip: Some(BranchTip { sha: COMMIT.to_owned(), as_of: at("2026-12-15T17:55:00Z") }),
        },
        MilestoneOp::RemoveTasks {
            milestone: ms.clone(),
            tasks: vec![task("ants-a4"), task("web-w2")],
            removal: terms(),
        },
        MilestoneOp::AttestContainment {
            milestone: ms.clone(),
            board: board("ants"),
            task: task("ants-a3"),
            pr_url: "https://anthub.quangle.net/quang/ants#199".to_owned(),
            landing_commit: COMMIT.to_owned(),
            target: EvidenceTarget::Candidate { version: "0.9.0-rc.1".to_owned(), commit: COMMIT.to_owned() },
            observed_at: at("2026-12-15T17:30:00Z"),
            note: None,
        },
        MilestoneOp::CarryOver {
            milestone: ms,
            tasks: vec![task("web-w5")],
            to: Some(id("ms-k4q")),
            reason: "sign-up, part two".to_owned(),
            approvals: BTreeMap::new(),
            candidate_decisions: BTreeMap::new(),
        },
    ];
    for op in ops {
        assert_eq!(op.check(), Ok(()), "{op:?}");
    }
}

#[test]
#[expect(clippy::too_many_lines, reason = "every malformed operation, listed whole")]
fn malformed_operations_are_refused() {
    let ms = id("ms-k4p");
    let removal = |terms: RemovalTerms| MilestoneOp::RemoveTasks {
        milestone: ms.clone(),
        tasks: vec![task("ants-a4")],
        removal: terms,
    };
    let draft = |title: &str| FollowUpDraft { board: board("ants"), draft: TaskDraft::new(title, 1) };
    let cases = [
        (
            MilestoneOp::Create {
                name: " ".to_owned(),
                board: board("ants"),
                release_version: None,
                local_owner: None,
            },
            "a title",
        ),
        (
            MilestoneOp::Respond {
                milestone: ms.clone(),
                board: board("web"),
                response: InviteResponse::Decline,
                release_version: Some("0.6.0".to_owned()),
                local_owner: None,
                reason: None,
            },
            "declining",
        ),
        (
            MilestoneOp::ScopeAdd {
                milestone: ms.clone(),
                tasks: vec![task("ants-a1"), task("ants-a1")],
                blocker: false,
                reason: None,
            },
            "twice",
        ),
        (MilestoneOp::ScopeAdd { milestone: ms.clone(), tasks: Vec::new(), blocker: false, reason: None }, "1-200"),
        (removal(RemovalTerms { preview_digest: "sha256:abc".to_owned(), ..terms() }), "preview digest"),
        (removal(RemovalTerms { reason: String::new(), ..terms() }), "reason"),
        (removal(RemovalTerms { follow_ups: vec![draft("Revert")], ..terms() }), "only a revert"),
        (
            removal(RemovalTerms {
                action: RemovalAction::CreateFeatureDisableTask,
                follow_ups: vec![draft("Disable a"), draft("Disable b")],
                ..terms()
            }),
            "one follow-up",
        ),
        (removal(RemovalTerms { action: RemovalAction::CreateRevertTasks, ..terms() }), "1-16"),
        (
            removal(RemovalTerms {
                candidate_decisions: BTreeMap::from([(
                    board("ants"),
                    CandidateDecision {
                        version: "0.9.0-rc.1".to_owned(),
                        commit: "8318695e".to_owned(),
                        by: "quang".parse().unwrap(),
                        at: at("2026-12-15T17:58:00Z"),
                        reason: "void".to_owned(),
                    },
                )]),
                ..terms()
            }),
            "full commit",
        ),
        (
            MilestoneOp::SetBoardTarget {
                milestone: ms.clone(),
                board: board("web"),
                repo: "https://anthub.quangle.net/quang/ants-web.git".to_owned(),
                branch: "main".to_owned(),
                tip: None,
            },
            "canonical",
        ),
        (
            MilestoneOp::AttestContainment {
                milestone: ms.clone(),
                board: board("web"),
                task: task("ants-a3"),
                pr_url: "https://anthub.quangle.net/quang/ants#199".to_owned(),
                landing_commit: COMMIT.to_owned(),
                target: EvidenceTarget::Unset,
                observed_at: at("2026-12-15T17:30:00Z"),
                note: None,
            },
            "not on board",
        ),
        (
            MilestoneOp::AttestContainment {
                milestone: ms.clone(),
                board: board("web"),
                task: task("web-w2"),
                pr_url: "https://github.com/quanghle/ants-web/pull/41".to_owned(),
                landing_commit: COMMIT.to_owned(),
                target: EvidenceTarget::Branch {
                    repo: "https://anthub.quangle.net/quang/ants-web".to_owned(),
                    branch: "main".to_owned(),
                    tip_sha: None,
                    tip_as_of: None,
                },
                observed_at: at("2026-12-15T17:30:00Z"),
                note: None,
            },
            "resolved tip",
        ),
        (
            MilestoneOp::ResolveDisarm {
                milestone: ms.clone(),
                task: task("ants-a4"),
                removal_seq: None,
                pr_url: "https://anthub.quangle.net/quang/ants#204".to_owned(),
                resolution: DisarmDraft::ObservedDisarmed {
                    head: "cccc3333".to_owned(),
                    observed_at: at("2026-12-15T18:10:00Z"),
                    reason: "seen".to_owned(),
                },
            },
            "observed head",
        ),
        (
            MilestoneOp::ResolveDisarm {
                milestone: ms.clone(),
                task: task("ants-a4"),
                removal_seq: None,
                pr_url: "ftp://host/pr/1".to_owned(),
                resolution: DisarmDraft::AcceptedRisk { reason: "risk".to_owned() },
            },
            "HTTPS URL",
        ),
        (
            MilestoneOp::ResolveLateMerge {
                milestone: ms.clone(),
                task: task("ants-a4"),
                removal_seq: Some(420),
                pr_url: "https://anthub.quangle.net/quang/ants#208".to_owned(),
                action: LateMergeAction::ScopeOnlyAck,
                reason: "ack".to_owned(),
                follow_ups: vec![draft("Revert #208")],
            },
            "only a revert",
        ),
        (
            MilestoneOp::RecordCandidate {
                milestone: ms.clone(),
                board: board("ants"),
                version: "0.9.0".to_owned(),
                commit: "HEAD".to_owned(),
            },
            "full commit",
        ),
        (
            MilestoneOp::VerifyCandidate {
                milestone: ms.clone(),
                board: board("ants"),
                version: "0.9.0".to_owned(),
                commit: COMMIT.to_owned(),
                verified_tasks: (1..=201).map(|n| task(&format!("ants-t{n}"))).collect::<BTreeSet<_>>(),
                observed_at: at("2026-12-15T17:45:00Z"),
                note: None,
            },
            "at most 200",
        ),
        (
            MilestoneOp::CarryOver {
                milestone: ms.clone(),
                tasks: vec![task("web-w5")],
                to: Some(ms.clone()),
                reason: "x".to_owned(),
                approvals: BTreeMap::new(),
                candidate_decisions: BTreeMap::new(),
            },
            "itself",
        ),
        (MilestoneOp::Freeze { milestone: ms.clone(), reason: String::new() }, "reason"),
    ];
    for (op, why) in cases {
        let refused = op.check().expect_err(&format!("{op:?}"));
        assert!(refused.contains(why), "{refused:?} does not say {why:?}");
    }
    let focus = FocusOp::SetFocus { board: board("web"), milestone: Some(ms), reason: String::new() };
    assert!(focus.check().is_err());
}

#[test]
fn holds_and_reasons_name_what_holds() {
    let hold = FocusHold::SpilloverOff {
        board: board("web"),
        focus: id("ms-msg"),
        focus_name: "Messages first".to_owned(),
        task_milestone: id("ms-k4p"),
    };
    assert_eq!(
        hold.to_string(),
        "spillover off: board web focuses on ms-msg (Messages first), and the task is in ms-k4p"
    );
    let reason = NotReadyReason::CandidateNotSignedOff { version: "0.9.0-rc.1".to_owned() };
    assert_eq!(reason.to_string(), "candidate 0.9.0-rc.1 not signed off");
}
