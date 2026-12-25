//! Pure first-review evidence: exact heads, effective verdicts, aspects and policy holds.

use ants_proto::{Assignee, Board, FocusTable, ReviewOf, ReviewRule, TaskDraft, TaskSet, TaskState};
use serde_json::{Value, json};

use super::*;

const BASE: &str = "https://hub.example";
const HEAD: &str = "abcdef1234567890abcdef1234567890abcdef12";

fn at() -> DateTime<Utc> {
    "2026-12-20T12:00:00Z".parse().unwrap()
}

fn task(id: &str) -> Task {
    let mut task = TaskDraft::new("first review".to_owned(), 2)
        .task(id.parse().unwrap(), &"quang".parse().unwrap(), at())
        .unwrap();
    task.links.push(Link::PullRequest { url: format!("{BASE}/quang/ants#435"), number: Some(435), merged: None });
    task
}

fn board() -> Board {
    Board {
        prefix: "sq".parse().unwrap(),
        title: "Squid".into(),
        description: None,
        team: "backend".parse().unwrap(),
        owner: "quang".parse().unwrap(),
        created_by: "quang".parse().unwrap(),
        created_at: at(),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    }
}

fn rule(aspect: &str) -> ReviewRule {
    ReviewRule { aspect: aspect.into(), by: Assignee::Ant { ant: "dev-a".parse().unwrap() }, alternate: None }
}

fn child(aspect: &str, head: Option<&str>) -> Task {
    let mut task = task("sq-one.1");
    task.kind = TaskKind::Review;
    task.review = Some(ReviewOf {
        standing: None,
        aspect: aspect.into(),
        head: head.map(str::to_owned),
        pull_request: Some(format!("{BASE}/quang/ants#435")),
        round: at(),
    });
    task
}

fn state(status: Option<serde_json::Value>) -> State {
    let mut state = State::default();
    let meta = json!({"base_url":BASE,"covered":at(),"account":"quang"});
    state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), at());
    let mut pull = json!({"source":"s1","at":at(),"base_url":BASE,"repo":"quang/ants","pull":435,
        "url":format!("{BASE}/quang/ants#435"),"head":HEAD,"state":"open","blockers":[],"reviews":[]});
    if let Some(status) = status {
        pull["review_status"] = status;
    }
    state.take("pull.quang.ants.435", Some(&serde_json::to_vec(&pull).unwrap()), at());
    state
}

fn status() -> serde_json::Value {
    json!({"head":HEAD,"draft":false,"approval_blocked":true,"approved":false,"changes_requested":false,
        "lost_approval":false,"approval_only":false})
}

fn assess_at(task: &Task, board: &Board, children: &[Task], state: &State) -> Assessment {
    let set = TaskSet::default();
    let focus = FocusTable::default();
    let policy = MilestonePolicy::new(&set, [], &focus);
    assess(&Inputs {
        task,
        board: Some(board),
        policy: &policy,
        children,
        state,
        now: at() + TimeDelta::seconds(1),
        linked_at: Some(at() - TimeDelta::seconds(1)),
    })
}

#[test]
fn named_reviewers_do_not_cover_and_only_current_children_count() {
    let task = task("sq-one");
    let mut board = board();
    assert_eq!(assess_at(&task, &board, &[], &state(Some(status()))).reason, "no_policy");
    board.reviews = vec![rule("code"), rule("design")];
    let mut a = child("code", Some(HEAD));
    let mut b = child("design", Some("deadbeef"));
    b.id = "sq-one.2".parse().unwrap();
    assert_eq!(assess_at(&task, &board, &[a.clone(), b.clone()], &state(Some(status()))).missing.len(), 1);
    b.review.as_mut().unwrap().head = Some("abcdef".into());
    assert_eq!(assess_at(&task, &board, &[a.clone(), b.clone()], &state(Some(status()))).uncertain, ["design"]);
    b.review.as_mut().unwrap().head = Some("fedcba9876543210fedcba9876543210fedcba98".into());
    let gap = assess_at(&task, &board, &[a.clone(), b.clone()], &state(Some(status())));
    assert_eq!(gap.disposition, Disposition::Gap);
    assert_eq!(gap.missing[0].aspect, "design");
    assert!(gap.uncertain.is_empty());
    b.review.as_mut().unwrap().head = None;
    assert_eq!(assess_at(&task, &board, &[a.clone(), b.clone()], &state(Some(status()))).uncertain, ["design"]);
    b.review.as_mut().unwrap().head = Some(HEAD.into());
    assert_eq!(
        assess_at(&task, &board, &[a.clone(), b.clone()], &state(Some(status()))).disposition,
        Disposition::Covered
    );
    a.state = TaskState::Failed;
    assert_eq!(assess_at(&task, &board, &[a, b], &state(Some(status()))).missing[0].reason, "failed_review");
}

#[test]
fn verdicts_draft_and_unknown_projection_are_not_inferred_from_lists() {
    let task = task("sq-one");
    let board = board();
    assert_eq!(assess_at(&task, &board, &[], &state(None)).disposition, Disposition::Unknown);
    let mut status = status();
    status["approved"] = Value::Null;
    assert_eq!(assess_at(&task, &board, &[], &state(Some(status.clone()))).reason, "verdict_unknown");
    status["approved"] = false.into();
    status["changes_requested"] = Value::Null;
    assert_eq!(assess_at(&task, &board, &[], &state(Some(status.clone()))).reason, "verdict_unknown");
    status["changes_requested"] = false.into();
    status["approval_only"] = true.into();
    status["approved"] = true.into();
    assert_eq!(assess_at(&task, &board, &[], &state(Some(status.clone()))).reason, "approved");
    status["changes_requested"] = true.into();
    assert_eq!(assess_at(&task, &board, &[], &state(Some(status.clone()))).reason, "changes_requested");
    status["draft"] = true.into();
    assert_eq!(assess_at(&task, &board, &[], &state(Some(status))).reason, "draft");
    assert_eq!(head_status("abcdef", HEAD), None);
    assert_eq!(head_status("deadbeef", HEAD), Some(false));
    assert_eq!(head_status(HEAD, HEAD), Some(true));
    assert_eq!(head_status("fedcba9876543210fedcba9876543210fedcba98", HEAD), Some(false));
}

#[test]
fn foreign_accounts_need_board_coverage_and_the_older_watermark() {
    let task = task("sq-one");
    let board = board();
    let mut state = state(Some(status()));
    let meta = json!({"base_url":BASE,"covered":at(),"account":"other"});
    state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), at());
    assert_eq!(assess_at(&task, &board, &[], &state).reason, "foreign_board_coverage_unknown");
    let meta = json!({"base_url":BASE,"covered":at(),"account":"other","boards_covered":at()});
    state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), at());
    assert_eq!(assess_at(&task, &board, &[], &state).disposition, Disposition::Gap);
    let old = at() - TimeDelta::seconds(1);
    let meta = json!({"base_url":BASE,"covered":at(),"account":"other","boards_covered":old});
    state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), at());
    assert_eq!(assess_at(&task, &board, &[], &state).reason, "coverage_stale");
}
