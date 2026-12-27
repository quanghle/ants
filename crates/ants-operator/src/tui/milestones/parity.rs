//! The parity of the milestones' view with the proto read views and with `ants milestone`: [`FIELDS`] maps each field
//! the view shows ([`super::Row::field`]) to the fields of the ants-proto types it comes from, and to the line of
//! `ants milestone list`, `show` or `why` showing the same. The tests fail on a field shown without a row, on a row no
//! fixture shows, and on a proto field the types do not serialize.
//!
//! The CLI column names the labels of `ants milestone` as ants-nu3.12.1 writes them; it is reconciled against the CLI's
//! output once that lands.

/// Each field of the view: its label, the proto fields it shows (`Type.field`, comma-separated; none for what the
/// view says of a read rather than of a field) and where `ants milestone` shows it.
pub const FIELDS: &[(&str, &str, &str)] = &[
    (
        "milestone",
        "MilestoneSummary.id, MilestoneSummary.name, MilestoneSummary.phase, MilestoneSummary.owner_board, \
         MilestoneSummary.release_path, MilestoneSummary.frozen_at",
        "list, show: the milestone's heading line",
    ),
    ("as of", "MilestoneSnapshot.as_of, MilestoneSnapshot.log_seq, MilestoneListSnapshot.total", "show: `as of`"),
    (
        "overall",
        "MilestoneOverall.ready, MilestoneOverall.not_ready_boards, MilestoneCounts.completed_total, \
         MilestoneCounts.remaining_open",
        "list, show: `overall:`",
    ),
    (
        "scope",
        "MilestoneCounts.original_committed, MilestoneCounts.added_after_activation, \
         MilestoneCounts.completed_from_original, MilestoneCounts.failed_not_delivered",
        "show: `scope:`",
    ),
    (
        "left the scope",
        "MilestoneCounts.removed_from_original, MilestoneCounts.carried_over_from_original, \
         MilestoneCounts.removed_added, MilestoneCounts.carried_over_added",
        "show: `left the scope:`",
    ),
    (
        "blockers",
        "MilestoneCounts.blockers_total, MilestoneCounts.blockers_done, MilestoneCounts.blockers_failed, \
         MilestoneCounts.blockers_unlanded_or_review, MilestoneCounts.pending_reviews",
        "show: `blockers:`",
    ),
    (
        "release targets",
        "MilestoneBoardSummary.release_version, MilestoneBoardSummary.target",
        "show: each board's `release version:` and `target:`",
    ),
    (
        "removal watch",
        "MilestoneOverall.pending_disarms, MilestoneOverall.late_merge_warnings",
        "show: `removal watch`, Removal Watch & Forge Actions",
    ),
    ("post-completion exposure", "MilestoneHeader.post_completion_exposure", "show: `post-completion exposure`"),
    (
        "late merge",
        "LateMergeWarning.task, LateMergeWarning.pr_url, LateMergeWarning.board, RemovalExposure.late_merges",
        "show: the late merge warnings",
    ),
    (
        "late merge decided",
        "LateMergeWarning.resolution, LateMergeResolution.by, LateMergeResolution.at, LateMergeResolution.action, \
         LateMergeResolution.reason",
        "show: a late merge warning's `decided by`",
    ),
    (
        "board focus",
        "BoardFocusEntry.active_focus, BoardFocusEntry.spillover, BoardFocusEntry.backlog",
        "list: `focus:`",
    ),
    (
        "board",
        "MilestoneBoardSummary.board, MilestoneBoardSummary.participation, MilestoneBoardSummary.local_owner, \
         MilestoneBoardSummary.focus, MilestoneBoardSummary.ready, MilestoneBoardSummary.counts",
        "list: a board's line; show: `board BOARD: participation`",
    ),
    ("owner", "MilestoneBoardSummary.local_owner", "show: `owner:`"),
    ("release version", "MilestoneBoardSummary.release_version", "show: `release version:`"),
    ("target", "MilestoneBoardSummary.target", "show: `target:`"),
    ("focus", "BoardFocusView.status, BoardFocusView.spillover, BoardFocusView.backlog", "show: `focus:`"),
    ("candidate", "MilestoneBoardSummary.candidate", "show: `candidate:`"),
    ("readiness", "MilestoneBoardSummary.ready, MilestoneBoardSummary.not_ready_reasons", "show: `readiness:`"),
    (
        "tasks",
        "MilestoneBoardSnapshot.tasks_scope, MilestoneBoardSnapshot.tasks_total, MilestoneBoardSnapshot.tasks_truncated",
        "show: `tasks not closed:`",
    ),
    (
        "task",
        "MilestoneTaskView.id, MilestoneTaskView.state, MilestoneTaskView.kind, MilestoneTaskView.priority, \
         MilestoneTaskView.title, MilestoneTaskView.is_blocker, MilestoneTaskView.in_original_commitment",
        "show: a task's line",
    ),
    ("assignee", "MilestoneTaskView.assignee", "show: a task's line"),
    (
        "commitment",
        "MilestoneTaskView.in_original_commitment, MilestoneTaskView.is_blocker",
        "show: `(blocker)`, `(added)` on a task's line",
    ),
    ("freeze exception", "MilestoneTaskView.freeze_exception", "show: `freeze exception`"),
    ("due", "MilestoneTaskView.dispatch_rank, TaskWhySnapshot.dispatch_rank", "show, why: `due:`"),
    ("held", "MilestoneTaskView.focus_hold, TaskWhySnapshot.focus_hold", "show: `held:`; why: `once ready, held:`"),
    ("result not landed", "MilestoneTaskView.unlanded_result_pr", "show: `result not landed:`"),
    ("review", "MilestoneTaskView.pending_reviews", "show: `review TASK [state] assignee: title`"),
    (
        "waits on",
        "MilestoneTaskView.waiting_on_prereqs, TaskWhySnapshot.waiting_on_prereqs",
        "show: `waits on`; why: `waits on prerequisite`",
    ),
    ("dependencies", "MilestoneTaskView.dependencies", "show: `blocked by`, `child of`, `related to`"),
    ("removals", "RemovalRecord.task, RemovalRecord.by, RemovalRecord.at, RemovalRecord.reason", "show: `removals:`"),
    ("why", "TaskWhySnapshot.ready_reasons, TaskWhySnapshot.as_of", "why: `TASK is not ready:` and its reasons"),
    (
        "restricted",
        "TaskReadReply.outcome, TaskReadReply.denial, MilestoneBoardSummary.readable, BoardFocusEntry.readable",
        "list, show: `(not readable)`; a denied read's error",
    ),
    ("missing", "", "the CLI prints what it read, or the read's error"),
];

/// The row of `field`.
pub fn row(field: &str) -> Option<&'static (&'static str, &'static str, &'static str)> {
    FIELDS.iter().find(|(label, _, _)| *label == field)
}

#[cfg(test)]
mod tests {
    //! The parity table against the rows the view draws of every fixture and against the proto types' JSON.

    use std::collections::BTreeSet;

    use serde_json::Value;

    use super::*;
    use crate::tui::milestones::tests::{ENVELOPE, HISTORY, LIST, SNAPSHOT, WHY, decided, every_field_shown};

    /// A JSON object of the proto type `name`, as the fixtures hold one.
    fn object(name: &str) -> Value {
        let json = |text: &str| serde_json::from_str::<Value>(text).unwrap();
        let (snapshot, list, history) = (json(&SNAPSHOT), json(&LIST), json(&HISTORY));
        let board_with = |key: &str| {
            let boards = snapshot["boards"].as_array().unwrap();
            boards.iter().find(|b| b[key].as_array().is_some_and(|a| !a.is_empty())).unwrap().clone()
        };
        match name {
            "MilestoneListSnapshot" => list,
            "BoardFocusEntry" => list["board_focuses"][0].clone(),
            "MilestoneSummary" => list["milestones"][0]["milestone"].clone(),
            "MilestoneSnapshot" => snapshot,
            "MilestoneHeader" => snapshot["milestone"].clone(),
            "MilestoneOverall" => snapshot["overall"].clone(),
            "MilestoneCounts" => snapshot["overall"]["counts"].clone(),
            "MilestoneBoardSummary" | "MilestoneBoardSnapshot" => snapshot["boards"][0].clone(),
            "BoardFocusView" => snapshot["boards"][0]["focus"].clone(),
            "MilestoneTaskView" => snapshot["boards"][0]["tasks"][0].clone(),
            "RemovalRecord" => board_with("removal_records")["removal_records"][0].clone(),
            "RemovalExposure" => history["boards"][0]["removal_exposures"][0].clone(),
            "LateMergeWarning" => {
                let warning = history["post_completion_warnings"][0].clone();
                let mut warning: ants_proto::LateMergeWarning = serde_json::from_value(warning).unwrap();
                warning.resolution = Some(decided());
                serde_json::to_value(warning).unwrap()
            }
            "LateMergeResolution" => serde_json::to_value(decided()).unwrap(),
            "TaskWhySnapshot" => json(&WHY),
            "TaskReadReply" => json(&ENVELOPE)["reply"].clone(),
            other => panic!("no fixture object of {other}: add one to object()"),
        }
    }

    #[test]
    fn every_field_shown_has_a_row_and_every_row_is_shown() {
        let shown = every_field_shown();
        let missing: Vec<_> = shown.iter().filter(|field| row(field).is_none()).collect();
        assert!(missing.is_empty(), "fields the view shows without a row in FIELDS: {missing:?}");
        let rows: BTreeSet<&str> = FIELDS.iter().map(|(label, _, _)| *label).collect();
        assert_eq!(rows.len(), FIELDS.len(), "a field has two rows");
        let unshown: Vec<_> = rows.iter().filter(|label| !shown.contains(**label)).collect();
        assert!(unshown.is_empty(), "rows of FIELDS no fixture shows: {unshown:?}");
    }

    #[test]
    fn every_row_names_proto_fields_the_types_serialize_and_a_cli_line() {
        for (label, proto, cli) in FIELDS {
            assert!(!cli.trim().is_empty(), "the row {label} names no CLI line");
            for path in proto.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                let (name, field) = path.split_once('.').unwrap_or_else(|| panic!("{label}: {path} is not Type.field"));
                let object = object(name);
                assert!(object.get(field).is_some(), "{label}: {name} serializes no field {field}: {object}");
            }
        }
    }
}
