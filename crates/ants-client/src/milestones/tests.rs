//! Tests of what every client shows alike of a milestone: progress keeping the original denominator, readiness worded
//! once, and the overall a read heads derived again from its boards, against ants-proto's canonical fixtures: a list's
//! items and an unfiltered detail agree, boards not accepted count nowhere, and a changed board or count disagrees.

use ants_proto::{MilestoneListSnapshot, MilestoneSnapshot, NotReadyReason};

use super::*;

const SNAPSHOT: &str = include_str!("../../../ants-proto/tests/fixtures/milestones/1-milestone-snapshot.json");
const LIST: &str = include_str!("../../../ants-proto/tests/fixtures/milestones/5-milestone-list.json");
const HISTORY: &str = include_str!("../../../ants-proto/tests/fixtures/milestones/7-milestone-history.json");

fn snapshot(text: &str) -> MilestoneSnapshot {
    serde_json::from_str(text).unwrap()
}

fn summaries(snapshot: &MilestoneSnapshot) -> Vec<MilestoneBoardSummary> {
    snapshot.boards.iter().map(|b| b.summary.clone()).collect()
}

#[test]
fn the_overall_of_each_fixture_is_what_its_boards_give() {
    let list: MilestoneListSnapshot = serde_json::from_str(LIST).unwrap();
    for item in &list.milestones {
        assert!(agrees(&item.overall, &item.boards), "{}", item.milestone.id);
    }
    for text in [SNAPSHOT, HISTORY] {
        let detail = snapshot(text);
        assert!(agrees(&detail.overall, &summaries(&detail)), "{}", detail.milestone.summary.id);
    }

    // The detail and the list's item of one milestone at one log_seq show the same boards, ready or not alike.
    let detail = snapshot(SNAPSHOT);
    let item = list.milestones.iter().find(|i| i.milestone.id == detail.milestone.summary.id).unwrap();
    assert_eq!(item.boards, summaries(&detail));
    let derived = derive_overall(&item.boards);
    let names: Vec<&str> = derived.not_ready_boards.iter().map(BoardPrefix::as_str).collect();
    assert_eq!((derived.ready, names), (false, vec!["ants", "hub"]));
}

#[test]
fn only_boards_that_accepted_count_and_any_change_disagrees() {
    let detail = snapshot(HISTORY);
    let mut boards = summaries(&detail);
    assert!(agrees(&detail.overall, &boards));

    // A board invited, declined or gone counts neither its tasks nor its readiness.
    for state in [BoardParticipationState::Invited, BoardParticipationState::Declined, BoardParticipationState::Left] {
        let mut other = boards[0].clone();
        other.board = "zz".parse().unwrap();
        other.participation = state;
        other.ready = false;
        other.counts.original_committed = 40;
        let mut shown = boards.clone();
        shown.push(other);
        assert!(agrees(&detail.overall, &shown), "{state:?}");
    }

    // A board no longer ready, or a task counted twice, is not the overall the read heads.
    boards[1].ready = false;
    assert!(!agrees(&detail.overall, &boards));
    boards[1].ready = true;
    boards[0].counts.completed_total += 1;
    assert!(!agrees(&detail.overall, &boards));
}

#[test]
fn progress_keeps_the_original_denominator_apart_from_what_was_added() {
    let counts = MilestoneCounts {
        original_committed: 10,
        added_after_activation: 3,
        completed_from_original: 4,
        completed_total: 6,
        failed_not_delivered: 1,
        removed_from_original: 2,
        carried_over_from_original: 1,
        remaining_open: 4,
        ..MilestoneCounts::default()
    };
    assert_eq!(progress(&counts), "6 of 13 done, 4 open");
    assert_eq!(commitment(&counts), "4 of 10 committed done, 2 removed, 1 carried over; 3 added after");
}

#[test]
fn readiness_names_the_boards_and_reasons_that_hold_it() {
    let detail = snapshot(SNAPSHOT);
    let overall = overall_readiness(&detail.overall);
    assert!(overall.starts_with("not ready (boards ants, hub); "), "{overall}");
    let mut board = detail.boards[0].summary.clone();
    board.not_ready_reasons = vec![NotReadyReason::BlockerOpen { count: 2 }, NotReadyReason::CandidateMissing];
    assert_eq!(board_readiness(&board), "not ready: 2 blocker(s) open; no candidate recorded");
    board.not_ready_reasons.clear();
    assert_eq!(board_readiness(&board), "not ready");
    board.ready = true;
    assert_eq!(board_readiness(&board), "ready");
}
