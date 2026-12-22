//! The blocked work naming a task, as `task show` and `task why` list it: derived from every board, read with the ant's
//! credentials, as the CLI derives it ([`crate::tasks::blockers`]), with only the reads that could name the task made.
//! Each blocker names its kind, task, owner, cause, elapsed time and next safe action; a task names others by id alone,
//! so a task of untrusted origin shows no title. A read that failed is listed as a detector that could not judge.

use std::fmt::Write as _;

use ants_client::blockers::{Blocker, Blockers, UnknownDetector};
use ants_client::tasks::StoredTask;
use ants_proto::{Board, ColonyEntry, TaskId, TaskRefusal, TaskSet, UserId};

use super::TaskAccess;

/// Every board and every task of them, as one read of the stores.
pub(super) struct Boards {
    pub(super) boards: Vec<Board>,
    pub(super) tasks: Vec<StoredTask>,
    pub(super) set: TaskSet,
    pub(super) unreadable: Vec<TaskRefusal>,
}

/// Every board and its tasks, or why they could not be read.
pub(super) async fn read_boards(access: &TaskAccess) -> Result<Boards, String> {
    let boards = access.stores.boards().await.map_err(|e| format!("cannot read the boards: {e:#}"))?;
    let (mut tasks, mut unreadable) = (Vec::new(), Vec::new());
    for board in &boards {
        let read = access
            .stores
            .board_tasks(&board.prefix)
            .await
            .map_err(|e| format!("cannot read board {}: {e:#}", board.prefix))?;
        tasks.extend(read.tasks);
        unreadable.extend(read.unreadable);
    }
    let set = TaskSet::new(tasks.iter().map(|s| s.task.clone()));
    Ok(Boards { boards, tasks, set, unreadable })
}

/// The lines of the blocked work naming task `id` in `read`, the colony's entries `colony` (None when unreadable).
pub(super) async fn naming(
    access: &TaskAccess,
    read: &Boards,
    id: &TaskId,
    ant: &UserId,
    colony: Option<&[ColonyEntry]>,
) -> Vec<String> {
    let reviews = if let Some(ant) = &access.ant {
        match crate::tasks::blockers::reviews(&access.keeping, ant, None, Some(id)).await {
            Ok(reviews) => Some(reviews),
            Err(e) => {
                tracing::debug!(error = format!("{e:#}"), "reading the keeper's missing reviews");
                None
            }
        }
    } else {
        None
    };
    let found = crate::tasks::blockers::derive(
        &access.stores,
        crate::tasks::blockers::Read {
            boards: &read.boards,
            tasks: &read.tasks,
            set: &read.set,
            unreadable: &read.unreadable,
            colony,
            forge: crate::tasks::blockers::stacks(&access.keeping, ant, crate::tasks::blockers::result_urls(&read.set))
                .await,
            reviews,
        },
        Some(id),
    )
    .await;
    lines(&found, id)
}

/// The blockers of `found` naming task `id`, then the detectors that could not judge the colony or its board.
pub(super) fn lines(found: &Blockers, id: &TaskId) -> Vec<String> {
    let found = found.of_board(&id.board());
    let named = found.naming(id);
    let mut lines = Vec::new();
    if named.is_empty() && found.unknown_detectors.is_empty() {
        return lines;
    }
    lines.push(if named.is_empty() { "blockers: none found" } else { "blockers:" }.to_owned());
    lines.extend(named.into_iter().map(blocker_line));
    lines.extend(found.unknown_detectors.iter().map(unknown_line));
    lines
}

/// A blocker as a line: its kind, task, owner, elapsed time and cause, then its next safe action.
fn blocker_line(blocker: &Blocker) -> String {
    let owner = &blocker.owner;
    let mut text =
        format!("- {}: task {} (board {}, team {}", blocker.kind.as_str(), blocker.task.task, owner.board, owner.team);
    match &owner.lead {
        Some(lead) => {
            let _ = write!(text, ", lead {lead}");
        }
        None => text.push_str(", no lead"),
    }
    if let Some(assignee) = &owner.assignee {
        let _ = write!(text, ", assignee {assignee}");
    }
    if blocker.kind == ants_client::blockers::BlockerKind::MissingReview {
        let _ = write!(text, ", owner {}", owner.board_owner);
    }
    if !blocker.related_tasks.is_empty() {
        let related: Vec<&str> = blocker.related_tasks.iter().map(|r| r.task.as_str()).collect();
        let _ = write!(text, "; with {}", related.join(", "));
    }
    let elapsed =
        blocker.elapsed_secs.map_or_else(|| "for an unknown time".to_owned(), |s| format!("for {}", elapsed(s)));
    let _ = write!(text, ") {elapsed}: {}. Next safe action: {}", blocker.cause, blocker.next_safe_action);
    text
}

/// A detector that could not judge, as a line.
fn unknown_line(detector: &UnknownDetector) -> String {
    let status =
        if detector.reason == ants_client::blockers::UnknownReason::Held { "held" } else { "unknown, not judged" };
    format!("- {}: {status}: {}", detector.kind.as_str(), detector.detail)
}

/// `secs` in its largest whole unit, such as `5m` or `2d`.
fn elapsed(secs: u64) -> String {
    match secs {
        0..60 => format!("{secs}s"),
        60..3600 => format!("{}m", secs / 60),
        3600..86_400 => format!("{}h", secs / 3600),
        _ => format!("{}d", secs / 86_400),
    }
}

#[cfg(test)]
mod tests;
