//! Focused, pending and unfocused boards, and data restricted or missing: a board not readable shows as restricted
//! without its counts, never as zero; a read the keeper denied shows as restricted; what is not read yet, an absent
//! optional field and an empty list show as such.

use ants_proto::{
    Assignee, FocusStatus, FreezeException, MilestoneListSnapshot, TaskReadDenial, TaskReadOutcome, UserId,
};

use super::*;

fn with_detail(detail: MilestoneSnapshot) -> Milestones {
    let mut m = handed();
    m.take(&show_op("ms-k4p"), TaskReadOutcome::Milestone(Box::new(detail)));
    m
}

fn ants_board() -> Pane {
    Pane::Board(id("ms-k4p"), "ants".parse().unwrap())
}

#[test]
fn a_boards_focus_shows_focused_pending_or_unfocused() {
    let mut detail = snapshot();
    detail.boards[0].summary.focus.status = FocusStatus::Unfocused;
    detail.boards[0].summary.focus.spillover = true;
    detail.boards[1].summary.focus.status = FocusStatus::Pending { active_focus: id("ms-msg") };
    let m = with_detail(detail);
    assert!(text(&m, &ants_board()).contains("  focus: unfocused, spillover on, backlog off"));
    let hub = text(&m, &Pane::Board(id("ms-k4p"), "hub".parse().unwrap()));
    assert!(hub.contains("  focus: pending (focused on ms-msg), spillover off, backlog off"), "{hub}");
    let milestone = text(&m, &Pane::Milestone(id("ms-k4p")));
    assert!(milestone.contains("  ants: accepted, owner ganondorf, release 0.9.0, unfocused;"), "{milestone}");
    let focused = text(&handed(), &ants_board());
    assert!(focused.contains("  focus: focused, spillover off, backlog off"), "{focused}");
}

#[test]
fn a_board_not_readable_shows_restricted_never_zero() {
    let mut detail = snapshot();
    detail.boards[0].summary.readable = false;
    detail.boards[0].summary.counts = Default::default();
    let mut m = with_detail(detail);
    let mut list: MilestoneListSnapshot = list();
    list.board_focuses[0].readable = false;
    list.milestones[0].boards[0].readable = false;
    m.take(&list_op(), TaskReadOutcome::Milestones(Box::new(list)));
    let board = text(&m, &ants_board());
    assert!(board.contains("  restricted: board ants is not readable"), "{board}");
    for hidden in ["scope:", "owner:", "tasks:", "0 of", "readiness:"] {
        assert!(!board.contains(hidden), "a restricted board shows no {hidden}: {board}");
    }
    let milestone = text(&m, &Pane::Milestone(id("ms-k4p")));
    assert!(milestone.contains("  ants: accepted, restricted (not readable)\n"), "{milestone}");
    assert!(milestone.contains("release targets: ants restricted; hub 1.4.0"), "{milestone}");
    let listed = text(&m, &Pane::List);
    assert!(listed.contains("  ants: restricted (not readable)\n"), "{listed}");
    assert!(listed.contains("  ants: accepted, restricted (not readable)\n"), "{listed}");
}

#[test]
fn a_read_the_keeper_denied_shows_restricted() {
    let mut m = handed();
    let denial = TaskReadDenial::NotFound { what: "milestone ms-k4p".to_owned() };
    m.take(&show_op("ms-k4p"), TaskReadOutcome::Denied(denial));
    let milestone = text(&m, &Pane::Milestone(id("ms-k4p")));
    assert!(milestone.starts_with("ms-k4p [release_candidate] Sign-up on the host"), "the list's summary: {milestone}");
    assert!(milestone.contains("  restricted: the keeper denied the read: milestone ms-k4p not found"), "{milestone}");
    assert!(!milestone.contains("overall"), "{milestone}");
    assert!(rows(&m, &ants_board()).iter().all(|r| r.field == Some("missing")), "no board of a denied detail");

    let hub42 = text(&m, &Pane::Task(id("ms-k4p"), "hub".parse().unwrap(), task("hub-42")));
    assert!(hub42.contains("task hub-42 of milestone ms-k4p is not read yet"), "{hub42}");
    assert!(hub42.contains("  restricted: the keeper denied the read: task hub-42 not found"), "the envelope: {hub42}");

    let invalid = TaskReadDenial::Invalid { why: "a list shows 1-200 milestones".to_owned() };
    m.take(&list_op(), TaskReadOutcome::Denied(invalid));
    let listed = text(&m, &Pane::List);
    assert!(listed.starts_with("restricted: the keeper denied the read: invalid read: a list shows 1-200"), "{listed}");
}

#[test]
fn missing_data_shows_as_not_read_or_none() {
    let none = Milestones::default();
    assert!(!none.any());
    assert_eq!(text(&none, &Pane::List), "the list of milestones is not read yet");
    let m = handed();
    let msg = text(&m, &Pane::Milestone(id("ms-msg")));
    assert!(msg.contains("ms-msg [active] Messages first") && msg.contains("  its detail is not read yet"), "{msg}");
    assert!(msg.contains("  overall: not ready (boards web); 3 of 4 done, 1 open"), "the list's counts: {msg}");
    assert_eq!(text(&m, &Pane::Milestone(id("ms-zzz"))), "milestone ms-zzz is not read yet");

    let mut empty = list();
    empty.milestones.clear();
    empty.board_focuses.clear();
    empty.total = 0;
    let mut m = Milestones::default();
    m.take(&list_op(), TaskReadOutcome::Milestones(Box::new(empty)));
    let listed = text(&m, &Pane::List);
    assert!(listed.contains("  no board focus listed") && listed.contains("no milestones"), "{listed}");

    let mut detail = snapshot();
    let board = &mut detail.boards[0];
    board.summary.local_owner = None;
    board.summary.release_version = None;
    board.summary.candidate = None;
    board.summary.target = ants_proto::EvidenceTarget::Unset;
    board.tasks[0].assignee = None;
    board.tasks[0].dependencies.clear();
    detail.boards.truncate(1);
    let m = with_detail(detail);
    let ants = text(&m, &ants_board());
    for line in ["  owner: none", "  release version: none", "  target: unset", "  candidate: none"] {
        assert!(ants.contains(line), "no {line:?} in {ants}");
    }
    assert!(ants.contains("ants-a1 [waiting] P1 unassigned (blocker)"), "{ants}");
    let a1 = text(&m, &Pane::Task(id("ms-k4p"), "ants".parse().unwrap(), task("ants-a1")));
    assert!(a1.contains("  assignee: none") && a1.contains("  dependencies: none"), "{a1}");
    let mut detail = snapshot();
    detail.boards.clear();
    let m = with_detail(detail);
    let milestone = text(&m, &Pane::Milestone(id("ms-k4p")));
    assert!(milestone.contains("  release targets: none") && milestone.contains("  no board shown"), "{milestone}");
}

#[test]
fn a_freeze_exception_shows_who_granted_it_and_why() {
    let mut detail = snapshot();
    let a5 = detail.boards[0].tasks.iter_mut().find(|t| t.id.as_str() == "ants-a5").unwrap();
    a5.freeze_exception = Some(FreezeException {
        by: "quang".parse::<UserId>().unwrap(),
        at: at(0),
        reason: "a typo in a release note".to_owned(),
    });
    a5.assignee = Some(Assignee::Human { human: "quang".parse::<UserId>().unwrap() });
    let m = with_detail(detail);
    let board = text(&m, &ants_board());
    assert!(board.contains("ants-a5 [open] P2 human quang (freeze exception): Polish colony export"), "{board}");
    let a5 = text(&m, &Pane::Task(id("ms-k4p"), "ants".parse().unwrap(), task("ants-a5")));
    assert!(a5.contains("  freeze exception: granted by quang at "), "{a5}");
    assert!(a5.contains(": a typo in a release note"), "{a5}");
}
