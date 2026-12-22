//! The arguments of `ants milestone`: each request of the fixtures' three-board story comes from one command line, the
//! reads too, and malformed or conflicting arguments are refused before anything is asked.

use ants_proto::{
    FocusOp, ListMilestonesQuery, MilestoneOp, MilestonePhase, MilestoneTaskScope, RemovalAction, ShowMilestoneQuery,
    TaskOp, TaskReadOp, TaskRequest, UserId,
};
use chrono::{DateTime, Utc};
use clap::Parser as _;

use super::super::Ask;
use super::{REQUESTS, command, parse, read};

fn at(s: &str) -> DateTime<Utc> {
    s.parse().unwrap()
}

fn user(name: &str) -> UserId {
    name.parse().unwrap()
}

fn ask(argv: &[&str], by: &str, now: DateTime<Utc>) -> Ask {
    command(argv).ask(&user(by), now).unwrap_or_else(|e| panic!("{argv:?}: {e}"))
}

fn change(argv: &[&str], by: &str, now: DateTime<Utc>) -> TaskOp {
    match ask(argv, by, now) {
        Ask::Change(op) => op,
        Ask::Read(op) => panic!("{argv:?} reads {op:?}"),
    }
}

fn refused(argv: &[&str]) -> String {
    match parse(argv) {
        Err(e) => e.to_string(),
        Ok(args) => match args.command.ask(&user("quang"), at("2026-12-15T18:00:00Z")) {
            Err(why) => why,
            Ok(ask) => panic!("{argv:?} asks {ask:?}"),
        },
    }
}

/// Who runs a command line and when, if not the fixture's requester at its time.
type Runs = Option<(&'static str, &'static str)>;

/// The command lines making each request of `requests.json`, in its order, and who runs each when, if not its
/// requester at its time.
const STORY: &[(&[&str], Runs)] = &[
    (&["create", "Sign-up on the host", "--board", "ants", "--release-version", "0.9.0"], None),
    (&["invite", "ms-k4p", "hub"], None),
    (&["invite", "ms-k4p", "web"], None),
    (&["accept", "ms-k4p", "hub", "--release-version", "1.4.0", "--owner", "daruk"], None),
    (&["accept", "ms-k4p", "web", "--owner", "@mipha"], None),
    (&["target", "set", "ms-k4p", "ants", "--repo", "https://anthub.quangle.net/quang/ants", "--branch", "main"], None),
    (
        &["target", "set", "ms-k4p", "hub", "--repo", "https://anthub.quangle.net/quang/anthub", "--branch", "main"],
        None,
    ),
    (
        &[
            "target",
            "set",
            "ms-k4p",
            "web",
            "--repo",
            "https://anthub.quangle.net/quang/ants-web",
            "--branch",
            "main",
            "--tip",
            "74e7ebab74e7ebab74e7ebab74e7ebab74e7ebab",
            "--tip-as-of",
            "2026-12-14T09:21:30Z",
        ],
        None,
    ),
    (&["scope-add", "ms-k4p", "ants-a1", "ants-a3", "--blocker"], None),
    (&["scope-add", "ms-k4p", "web-w4", "web-w5"], None),
    (&["activate", "ms-k4p"], None),
    (&["focus", "web", "ms-k4p", "--reason", "messages first shipped"], None),
    (&["policy", "web", "--spillover", "on", "--backlog", "off"], None),
    (&["freeze", "ms-k4p", "--reason", "sign-up scope settled"], None),
    (&["candidate", "record", "ms-k4p", "ants", "0.9.0-rc.1", "8318695e49b19c6230e6db515f89415061cab135"], None),
    (
        &[
            "remove",
            "ms-k4p",
            "ants-a4",
            "--reason",
            "deferred to 0.10: sign-up throttling not ready",
            "--preview-digest",
            "sha256:9f4c2a1b8e7d6c5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3ee12a",
            "--request-exclusion",
            "--approve",
            "ants",
            "--void-candidate",
            "ants=0.9.0-rc.1@8318695e49b19c6230e6db515f89415061cab135",
            "--void-reason",
            "void rc.1; rebuild without throttling",
        ],
        // quang approves and decides for the board at the time the fixture records.
        Some(("quang", "2026-12-15T17:58:00Z")),
    ),
    (
        &[
            "resolve-disarm",
            "ms-k4p",
            "--task",
            "ants-a4",
            "--pr",
            "https://anthub.quangle.net/quang/ants#204",
            "--observed-head",
            "cccc3333cccc3333cccc3333cccc3333cccc3333",
            "--observed-at",
            "2026-12-15T18:10:00Z",
            "--reason",
            "verified merge queue cancelled",
        ],
        None,
    ),
    (&["carryover", "ms-k4p", "web-w5", "--to", "ms-k4q", "--reason", "sign-up, part two"], None),
    (&["complete", "ms-k4p"], None),
];

#[test]
fn every_request_of_the_story_comes_from_one_command_line() {
    let requests: Vec<TaskRequest> = read(REQUESTS);
    assert_eq!(requests.len(), STORY.len());
    for (request, (argv, runs)) in requests.iter().zip(STORY) {
        let (by, now) = runs.map_or((request.by.clone(), request.requested_at), |(by, now)| (user(by), at(now)));
        let op = change(argv, by.as_str(), now);
        assert_eq!(op, request.op, "{argv:?}");
    }
}

#[test]
fn reads_name_their_filters_and_pages() {
    let list = |argv: &[&str]| ask(argv, "quang", Utc::now());
    assert_eq!(list(&["list"]), Ask::Read(TaskReadOp::ListMilestones(ListMilestonesQuery::default())));
    assert_eq!(
        list(&["list", "--board", "hub", "--phase", "feature_freeze", "--after", "ms-k4p", "--limit", "20"]),
        Ask::Read(TaskReadOp::ListMilestones(ListMilestonesQuery {
            board: Some("hub".parse().unwrap()),
            phase: Some(MilestonePhase::FeatureFreeze),
            include_completed: false,
            cursor: Some("ms-k4p".parse().unwrap()),
            limit: Some(20),
        }))
    );
    assert_eq!(
        list(&["show", "ms-k4p", "--board", "ants", "--all", "--after", "ants:ants-a3", "--limit", "2", "--json"]),
        Ask::Read(TaskReadOp::ShowMilestone(ShowMilestoneQuery {
            milestone: "ms-k4p".parse().unwrap(),
            board: Some("ants".parse().unwrap()),
            task_scope: MilestoneTaskScope::All,
            cursor: Some("ants:ants-a3".to_owned()),
            limit: Some(2),
        }))
    );
    assert_eq!(
        list(&["remove", "ms-k4p", "ants-a4", "web-w5", "--preview", "--request-exclusion"]),
        Ask::Read(TaskReadOp::RemovalPreview {
            milestone: "ms-k4p".parse().unwrap(),
            tasks: vec!["ants-a4".parse().unwrap(), "web-w5".parse().unwrap()],
            request_exclusion: true,
        })
    );
    assert!(parse(&["--json", "show", "ms-k4p"]).unwrap().json, "--json goes before the subcommand too");
}

#[test]
fn policy_and_freeze_help_distinguish_bugs_from_features() {
    let policy = parse(&["policy", "--help"]).unwrap_err().to_string();
    assert!(policy.contains("non-bug") && policy.contains("Bugs pass either way"), "{policy}");
    let freeze = parse(&["freeze", "--help"]).unwrap_err().to_string();
    assert!(
        freeze.contains("bugs start at their usual rank") && freeze.contains("P0 and eligible reviews"),
        "{freeze}"
    );
}

#[test]
fn changes_take_the_requester_and_the_time_where_the_command_line_names_none() {
    let now = at("2026-12-16T10:00:00Z");
    let op = change(&["target", "tip", "ms-k4p", "ants", "1111111111111111111111111111111111111111"], "ganondorf", now);
    let TaskOp::Milestone(MilestoneOp::RecordBranchTip { tip, .. }) = op else { panic!("{op:?}") };
    assert_eq!(tip.as_of, now);

    let op = change(
        &[
            "attest-containment",
            "ms-k4p",
            "hub-h2",
            "--pr",
            "https://anthub.quangle.net/quang/anthub#88",
            "--landing-commit",
            "2222222222222222222222222222222222222222",
            "--repo",
            "https://anthub.quangle.net/quang/anthub",
            "--branch",
            "main",
            "--tip",
            "3333333333333333333333333333333333333333",
        ],
        "daruk",
        now,
    );
    let TaskOp::Milestone(MilestoneOp::AttestContainment { board, target, observed_at, .. }) = op else {
        panic!("{op:?}")
    };
    assert_eq!(board.as_str(), "hub", "the task's board attests");
    assert_eq!(observed_at, now);
    assert_eq!(
        target,
        ants_proto::EvidenceTarget::Branch {
            repo: "https://anthub.quangle.net/quang/anthub".to_owned(),
            branch: "main".to_owned(),
            tip_sha: Some("3333333333333333333333333333333333333333".to_owned()),
            tip_as_of: Some(now),
        }
    );
}

#[test]
fn removal_terms_disarms_and_verifications_take_what_the_command_line_names() {
    let now = at("2026-12-16T10:00:00Z");
    let op = change(
        &[
            "leave",
            "ms-k4p",
            "web",
            "--reason",
            "out of scope",
            "--preview-digest",
            &format!("sha256:{}", "a".repeat(64)),
            "--action",
            "revert",
            "--follow-up",
            "web=Revert the sign-up form",
        ],
        "mipha",
        now,
    );
    let TaskOp::Milestone(MilestoneOp::Leave { removal: Some(terms), reason, .. }) = op else { panic!("{op:?}") };
    assert_eq!((terms.reason.as_str(), reason.as_str()), ("out of scope", "out of scope"));
    assert_eq!(terms.action, RemovalAction::CreateRevertTasks);
    assert_eq!(terms.follow_ups[0].draft.title, "Revert the sign-up form");

    let op = change(&["leave", "ms-k4p", "web", "--reason", "nothing scoped"], "mipha", now);
    assert!(matches!(op, TaskOp::Milestone(MilestoneOp::Leave { removal: None, .. })), "{op:?}");

    let op = change(&["focus", "web", "--none", "--reason", "between milestones"], "mipha", now);
    assert!(matches!(op, TaskOp::BoardFocus(FocusOp::SetFocus { milestone: None, .. })), "{op:?}");

    let op = change(&["blocker", "ms-k4p", "ants-a1", "--unset", "--reason", "landed"], "ganondorf", now);
    assert!(matches!(op, TaskOp::Milestone(MilestoneOp::SetBlocker { blocker: false, .. })), "{op:?}");

    let op = change(
        &[
            "resolve-disarm",
            "ms-k4p",
            "--task",
            "ants-a4",
            "--pr",
            "https://anthub.quangle.net/quang/ants#205",
            "--accept-risk",
            "--reason",
            "forge offline",
            "--removal-seq",
            "420",
        ],
        "quang",
        now,
    );
    let TaskOp::Milestone(MilestoneOp::ResolveDisarm { removal_seq: Some(420), resolution, .. }) = op else {
        panic!("{op:?}")
    };
    assert_eq!(resolution, ants_proto::DisarmDraft::AcceptedRisk { reason: "forge offline".to_owned() });

    let op = change(
        &[
            "candidate",
            "verify",
            "ms-k4p",
            "ants",
            "0.9.0-rc.2",
            "4444444444444444444444444444444444444444",
            "--task",
            "ants-a1",
            "--task",
            "ants-a3",
            "--note",
            "release notes checked",
        ],
        "ganondorf",
        now,
    );
    let TaskOp::Milestone(MilestoneOp::VerifyCandidate { verified_tasks, observed_at, .. }) = op else {
        panic!("{op:?}")
    };
    assert_eq!(verified_tasks.len(), 2);
    assert_eq!(observed_at, now);
}

#[test]
fn the_release_version_is_its_own_flag_and_version_stays_the_clis() {
    let error = refused(&["create", "Next", "--board", "ants", "--version", "1.0.0"]);
    assert!(error.contains("--version"), "{error}");
    assert!(matches!(
        command(&["create", "Next", "--board", "ants", "--release-version", "1.0.0"]),
        super::super::MilestoneCommand::Create { release_version: Some(_), .. }
    ));
}

#[test]
fn ants_version_still_prints_the_clis_version() {
    let Err(error) = crate::cli::Cli::try_parse_from(["ants", "--version"]) else { panic!("--version parsed") };
    assert_eq!(error.kind(), clap::error::ErrorKind::DisplayVersion);
    assert!(error.to_string().contains(env!("CARGO_PKG_VERSION")), "{error}");
}

#[test]
fn a_duplicates_removal_terms_need_its_digest_and_a_candidate_named_version_at_commit() {
    let close = |terms: &str| {
        let words = format!("ants task close ants-a2 --reason same --duplicate-of ants-a1 {terms}");
        crate::cli::Cli::try_parse_from(words.split(' ')).map(|_| ()).map_err(|e| e.to_string())
    };
    let commit = "1".repeat(40);
    assert_eq!(close(&format!("--preview-digest sha256:x --approve --void-candidate 1.0.0@{commit}")), Ok(()));
    for terms in ["--approve", "--request-exclusion", &format!("--void-candidate 1.0.0@{commit}")] {
        let error = close(terms).unwrap_err();
        assert!(error.contains("--preview-digest"), "{terms}: {error}");
    }
    for candidate in ["1.0.0", "1.0.0@", "@abc"] {
        let error = close(&format!("--preview-digest sha256:x --void-candidate {candidate}")).unwrap_err();
        assert!(error.contains("--void-candidate"), "{candidate}: {error}");
    }
}

#[test]
fn malformed_and_conflicting_arguments_are_refused_before_asking() {
    let cases: &[(&[&str], &str)] = &[
        (&["freeze", "ms-k4p"], "--reason"),
        (&["create", "x", "--board", "ants", "--release-version", "1 0"], "release version"),
        (&["show", "ms-k4p", "--limit", "0"], "1-500"),
        (&["list", "--phase", "frozen"], "a phase is"),
        (&["list", "--phase", "active", "--all"], "cannot be used"),
        (&["invite", "k4p", "hub"], "k4p"),
        (&["focus", "web", "--reason", "why"], "MILESTONE"),
        (&["focus", "web", "ms-k4p", "--none", "--reason", "why"], "cannot be used"),
        (&["policy", "web", "--spillover", "yes", "--backlog", "off"], "say on or off"),
        (&["remove", "ms-k4p", "ants-a4", "--reason", "why"], "--preview"),
        (&["remove", "ms-k4p", "ants-a4", "--preview", "--preview-digest", "sha256:00"], "cannot be used"),
        (&["remove", "ms-k4p", "ants-a4", "--reason", "why", "--preview-digest", "sha256:00"], "preview digest"),
        (&["remove", "ms-k4p", "ants-a4", "--preview", "--approve", "ants"], "preview-digest"),
        (&["scope-add", "ms-k4p"], "TASKS"),
        (&["scope-add", "ms-k4p", "ants-a1", "ants-a1"], "twice"),
        (&["carryover", "ms-k4p", "web-w5", "--reason", "why"], "--to"),
        (&["carryover", "ms-k4p", "web-w5", "--to", "ms-k4p", "--reason", "why"], "to itself"),
        (&["target", "set", "ms-k4p", "ants", "--repo", "https://h/a/r.git", "--branch", "main"], "canonical"),
        (&["target", "tip", "ms-k4p", "ants", "abc123"], "full commit"),
        (&["target", "tip", "ms-k4p", "ants", "1111111111111111111111111111111111111111", "--as-of", "2h"], "RFC 3339"),
        (
            &["resolve-disarm", "ms-k4p", "--task", "ants-a4", "--pr", "https://h/a/r#1", "--reason", "why"],
            "--observed-head",
        ),
        (
            &[
                "resolve-late-merge",
                "ms-k4p",
                "--task",
                "ants-a4",
                "--pr",
                "https://h/a/r#1",
                "--action",
                "drop",
                "--reason",
                "w",
            ],
            "ack, revert or disable-feature",
        ),
        (
            &[
                "resolve-late-merge",
                "ms-k4p",
                "--task",
                "ants-a4",
                "--pr",
                "https://h/a/r#1",
                "--action",
                "revert",
                "--reason",
                "w",
            ],
            "follow-up",
        ),
        (
            &["attest-containment", "ms-k4p", "ants-a4", "--pr", "https://h/a/r#1", "--landing-commit", "abc"],
            "--candidate",
        ),
        (
            &[
                "candidate",
                "verify",
                "ms-k4p",
                "ants",
                "1.0",
                "4444444444444444444444444444444444444444",
                "--task",
                "ants-a1",
                "--task",
                "ants-a1",
            ],
            "once",
        ),
        (&["accept", "ms-k4p", "hub", "--owner", "Not A Name"], "Not A Name"),
        (&["policy", "web", "--spillover", "on"], "--backlog"),
        (&["policy", "web", "--backlog", "off"], "--spillover"),
        (&["leave", "ms-k4p", "hub", "--reason", "why", "--request-exclusion"], "--preview-digest"),
    ];
    for (argv, expected) in cases {
        let error = refused(argv);
        assert!(error.contains(expected), "{argv:?}: {error:?} lacks {expected:?}");
    }
}

#[test]
fn a_carryover_after_the_freeze_carries_its_approvals_and_candidate_decisions() {
    let now = at("2026-12-15T18:00:00Z");
    let argv = [
        "carryover",
        "ms-k4p",
        "ants-a2",
        "--to",
        "ms-k4q",
        "--reason",
        "later",
        "--approve",
        "ants",
        "--void-candidate",
        "ants=0.9.0-rc.1@8318695e49b19c6230e6db515f89415061cab135",
    ];
    let TaskOp::Milestone(MilestoneOp::CarryOver { approvals, candidate_decisions, .. }) =
        change(&argv, "ganondorf", now)
    else {
        panic!("not a carryover")
    };
    let board = "ants".parse().unwrap();
    assert_eq!((approvals[&board].by.as_str(), approvals[&board].at), ("ganondorf", now));
    let decision = &candidate_decisions[&board];
    assert_eq!((decision.version.as_str(), decision.reason.as_str()), ("0.9.0-rc.1", "later"));
}
