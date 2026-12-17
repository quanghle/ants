//! What every client shows alike of a milestone's read views (`docs/design/milestones.md` §7.2): its progress, the
//! original commitment kept as the denominator apart from what was added ([`progress`], [`commitment`]), and its
//! readiness overall and per board ([`overall_readiness`], [`board_readiness`]), each worded once for `ants
//! milestone`, `ants chat` and the web.
//!
//! The keeper projects a milestone's overall readiness and counts from its boards' at one `log_seq`; [`derive_overall`]
//! derives them again from the boards a read shows, and [`agrees`] tells whether a read's overall is the one its
//! boards give, as it is for a list's item and for a detail read of every board.

use ants_proto::{BoardParticipationState, BoardPrefix, MilestoneBoardSummary, MilestoneCounts, MilestoneOverall};

/// What is done of the scope, the original commitment and what was added after it, and what is open.
pub fn progress(counts: &MilestoneCounts) -> String {
    let scope = counts.original_committed + counts.added_after_activation;
    format!("{} of {scope} done, {} open", counts.completed_total, counts.remaining_open)
}

/// The original commitment against its own denominator, which tasks leaving the scope do not lower, and what was added
/// after it apart.
pub fn commitment(counts: &MilestoneCounts) -> String {
    format!(
        "{} of {} committed done, {} removed, {} carried over; {} added after",
        counts.completed_from_original,
        counts.original_committed,
        counts.removed_from_original,
        counts.carried_over_from_original,
        counts.added_after_activation
    )
}

/// Whether the milestone is ready, naming the boards that are not, with its progress.
pub fn overall_readiness(overall: &MilestoneOverall) -> String {
    let ready = if overall.ready {
        "ready".to_owned()
    } else if overall.not_ready_boards.is_empty() {
        "not ready".to_owned()
    } else {
        let boards: Vec<String> = overall.not_ready_boards.iter().map(ToString::to_string).collect();
        format!("not ready (boards {})", boards.join(", "))
    };
    format!("{ready}; {}", progress(&overall.counts))
}

/// Whether a board's part is ready, else why not.
pub fn board_readiness(board: &MilestoneBoardSummary) -> String {
    if board.ready {
        return "ready".to_owned();
    }
    if board.not_ready_reasons.is_empty() {
        return "not ready".to_owned();
    }
    let reasons: Vec<String> = board.not_ready_reasons.iter().map(ToString::to_string).collect();
    format!("not ready: {}", reasons.join("; "))
}

/// A milestone's readiness and counts as its boards give them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Derived {
    pub ready: bool,
    pub not_ready_boards: Vec<BoardPrefix>,
    pub counts: MilestoneCounts,
}

/// The readiness and counts of a milestone whose boards are `boards`: ready when every board that accepted it is, the
/// counts of those boards added. Each task counts on its home board alone, so a task reached from several boards or
/// along several dependencies counts once.
pub fn derive_overall(boards: &[MilestoneBoardSummary]) -> Derived {
    let mut derived = Derived::default();
    for board in boards.iter().filter(|b| b.participation == BoardParticipationState::Accepted) {
        add(&mut derived.counts, &board.counts);
        if !board.ready {
            derived.not_ready_boards.push(board.board.clone());
        }
    }
    derived.ready = derived.not_ready_boards.is_empty();
    derived
}

/// Whether `overall` is what `boards` give ([`derive_overall`]). Holds for a list's item, and for a detail read of
/// every board; a detail read of one board ([`ants_proto::ShowMilestoneFilter::board`]) shows the whole milestone's
/// overall beside that board alone.
pub fn agrees(overall: &MilestoneOverall, boards: &[MilestoneBoardSummary]) -> bool {
    let derived = derive_overall(boards);
    derived.ready == overall.ready
        && derived.not_ready_boards == overall.not_ready_boards
        && derived.counts == overall.counts
}

fn add(sum: &mut MilestoneCounts, c: &MilestoneCounts) {
    let MilestoneCounts {
        original_committed,
        added_after_activation,
        completed_from_original,
        completed_total,
        failed_not_delivered,
        removed_from_original,
        removed_added,
        carried_over_from_original,
        carried_over_added,
        remaining_open,
        blockers_total,
        blockers_done,
        blockers_failed,
        blockers_unlanded_or_review,
        pending_reviews,
    } = c;
    sum.original_committed += original_committed;
    sum.added_after_activation += added_after_activation;
    sum.completed_from_original += completed_from_original;
    sum.completed_total += completed_total;
    sum.failed_not_delivered += failed_not_delivered;
    sum.removed_from_original += removed_from_original;
    sum.removed_added += removed_added;
    sum.carried_over_from_original += carried_over_from_original;
    sum.carried_over_added += carried_over_added;
    sum.remaining_open += remaining_open;
    sum.blockers_total += blockers_total;
    sum.blockers_done += blockers_done;
    sum.blockers_failed += blockers_failed;
    sum.blockers_unlanded_or_review += blockers_unlanded_or_review;
    sum.pending_reviews += pending_reviews;
}

#[cfg(test)]
mod tests;
