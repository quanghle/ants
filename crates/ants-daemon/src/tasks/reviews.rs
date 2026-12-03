//! Review tasks, as a board's review policy names them ([`Board::reviews`]): what a task waiting on review needs of
//! the log ([`follow_up`]), which the keeper appends after the wait is stored, one change at a time, and again when it
//! repairs, so a keeper stopped between two leaves nothing undone; and how the wait stands as its reviews close
//! ([`verdict`]), which the waiting ant's daemon checks.
//!
//! A task waiting on review gets one child of kind review per rule of the policy, at the task's priority, assigned as
//! the rule says: a named ant, other than the author, or human; or the ant under a team with the fewest open reviews,
//! other than the author and the task's other reviewers, ties by name; with no one to assign, the review goes to the
//! board's pool, which its lead triages. A later wait asks each review again ([`TaskChange::ReviewAsked`]): one closed
//! on another head, or with no head named, opens again. A task closed leaves its open reviews nothing to review, and
//! they close.

use std::fmt::Write as _;

use ants_proto::{
    Assignee, Board, Link, MAX_TASK_DEPTH, MAX_TASK_TITLE, Resolution, ReviewOf, ReviewRule, Task, TaskChange,
    TaskDraft, TaskId, TaskKind, TaskRefusal, TaskSet, TeamDirectory, UserId, WaitKind,
};
use chrono::{DateTime, Utc};

/// A change the log needs for the reviews of a task: `change` of `task`, made as `by`, the reviewed task's author.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowUp {
    pub task: TaskId,
    pub by: UserId,
    pub change: TaskChange,
}

/// Refuse a wait on review of `task` on `board`: its board names no review, the task is a review itself, or it is as
/// deep as tasks go, so it can have no review child.
pub fn check_wait(board: &Board, task: &Task) -> Result<(), TaskRefusal> {
    let why = if board.reviews.is_empty() {
        format!(
            "board {0} has no review policy, so nothing reviews {1}: a human sets one with `ants board set {0} \
             --review ASPECT=WHO`",
            board.prefix, task.id
        )
    } else if task.kind == TaskKind::Review {
        format!("task {} is a review itself; a review waits on no review", task.id)
    } else if task.id.depth() >= MAX_TASK_DEPTH {
        format!("task {} is as deep as tasks go, so it can have no review child", task.id)
    } else {
        return Ok(());
    };
    Err(TaskRefusal::Invalid { why })
}

/// Who wrote the work of `task`: the ant of its latest attempt, else its creator.
fn author(task: &Task) -> &UserId {
    task.attempt.as_ref().map_or(&task.created_by, |a| &a.ant)
}

/// The reviews of `task` in `set`: its dotted children of kind review the policy made.
fn reviews_of<'a>(set: &'a TaskSet, task: &'a TaskId) -> impl Iterator<Item = &'a Task> {
    set.tasks()
        .filter(move |t| t.id.parent().as_ref() == Some(task) && t.kind == TaskKind::Review && t.review.is_some())
}

/// The next change the reviews of `task` need, with the tasks of `set`, its board `board` and the teams of
/// `directory`, its highest child number being `last_child`: None when they need none.
pub fn follow_up(
    set: &TaskSet,
    board: &Board,
    directory: &TeamDirectory,
    task: &Task,
    last_child: u32,
) -> Option<FollowUp> {
    let by = author(task).clone();
    if task.state.is_closed() {
        let open = reviews_of(set, &task.id).find(|r| !r.state.is_closed())?;
        let reason = format!("nothing left to review: {} is closed as {}", task.id, task.state.as_str());
        let change = TaskChange::Closed { resolution: Resolution::Done, reason };
        return Some(FollowUp { task: open.id.clone(), by, change });
    }
    let attempt = task.live_attempt()?;
    let wait = task.wait.as_ref().filter(|w| w.is_armed() && w.fence == attempt.fence && w.kind == WaitKind::Review)?;
    let (round, head) = (wait.set_at, wait.on.clone());
    for rule in &board.reviews {
        let Some(review) =
            reviews_of(set, &task.id).find(|r| r.review.as_ref().is_some_and(|o| o.aspect == rule.aspect))
        else {
            let id = task.id.child(last_child + 1).ok()?;
            let draft = draft(set, directory, task, rule, ReviewOf { aspect: rule.aspect.clone(), head, round });
            return Some(FollowUp { task: id, by, change: TaskChange::Created { draft } });
        };
        if review.review.as_ref().is_some_and(|o| o.round != round) {
            return Some(FollowUp { task: review.id.clone(), by, change: TaskChange::ReviewAsked { head, round } });
        }
    }
    None
}

/// The review task `rule` names of `task`, reviewing `of`.
fn draft(set: &TaskSet, directory: &TeamDirectory, task: &Task, rule: &ReviewRule, of: ReviewOf) -> TaskDraft {
    let mut title = format!("Review {} of {}: {}", rule.aspect, task.id, task.title);
    if let Some((cut, _)) = title.char_indices().nth(MAX_TASK_TITLE) {
        title.truncate(cut);
    }
    let mut body =
        format!("Review the {} of task {} ({}), which waits on this review", rule.aspect, task.id, task.title);
    if let Some(head) = &of.head {
        let _ = write!(body, ", at the head {head}");
    }
    let pull = task.links.iter().rev().find_map(|l| match l {
        Link::PullRequest { url, .. } => Some(url),
        _ => None,
    });
    if let Some(url) = pull {
        let _ = write!(body, ", in the pull request {url}");
    }
    body.push_str(". `task show` of it shows its body and acceptance.");
    let posted = pull.map_or_else(
        || "posted first on the pull request of the change, where it has one".to_owned(),
        |url| format!("posted first on the pull request {url}"),
    );
    let acceptance = format!(
        "The verdict {posted}, as the reviewer's own account, at the head under review; then closed with task_done: \
         done to approve, failed to ask for changes, the reason saying what to change."
    );
    TaskDraft {
        body,
        acceptance,
        kind: TaskKind::Review,
        assignee: reviewer(set, directory, task, &rule.by),
        review: Some(Box::new(of)),
        ..TaskDraft::new(title, task.priority)
    }
}

/// Who reviews `task` as `by` names: a named ant other than the author, or human; or, for a team, the ant under it with
/// the fewest open reviews in `set`, other than the author and, while another is left, the task's other reviewers,
/// ties by name. None, to the board's pool, when no one is left.
fn reviewer(set: &TaskSet, directory: &TeamDirectory, task: &Task, by: &Assignee) -> Option<Assignee> {
    let author = author(task);
    let team = match by {
        Assignee::Ant { ant } if ant == author => return None,
        Assignee::Ant { .. } | Assignee::Human { .. } => return Some(by.clone()),
        Assignee::Team { team } => team,
    };
    let others: Vec<&UserId> = reviews_of(set, &task.id)
        .filter_map(|r| match &r.assignee {
            Some(Assignee::Ant { ant }) => Some(ant),
            _ => None,
        })
        .collect();
    let candidates: Vec<UserId> = directory.ants_under(team).into_iter().filter(|a| a != author).collect();
    let fresh: Vec<&UserId> = candidates.iter().filter(|a| !others.contains(a)).collect();
    let pool = if fresh.is_empty() { candidates.iter().collect() } else { fresh };
    let open = |ant: &UserId| {
        set.tasks()
            .filter(|t| {
                t.kind == TaskKind::Review && !t.state.is_closed() && t.assignee.as_ref().is_some_and(|a| a.is_ant(ant))
            })
            .count()
    };
    let ant = pool.into_iter().min_by(|a, b| (open(a), *a).cmp(&(open(b), *b)))?;
    Some(Assignee::Ant { ant: ant.clone() })
}

/// How the wait on review of `task`, set at `round`, stands with its children `children` (its descendants will do):
/// the output it fires with once each review answering it is closed, or one is closed as failed, asking for changes;
/// None while it waits.
pub fn verdict(task: &TaskId, children: &[Task], round: DateTime<Utc>) -> Option<String> {
    let reviews: Vec<&Task> = children
        .iter()
        .filter(|t| t.id.parent().as_ref() == Some(task) && t.kind == TaskKind::Review)
        .filter(|t| t.review.as_ref().is_some_and(|o| o.round == round))
        .collect();
    let asked_changes = reviews.iter().any(|r| r.state == ants_proto::TaskState::Failed);
    if reviews.is_empty() || !(asked_changes || reviews.iter().all(|r| r.state.is_closed())) {
        return None;
    }
    let lines: Vec<String> = reviews
        .iter()
        .map(|r| {
            let aspect = r.review.as_ref().map_or("-", |o| o.aspect.as_str());
            let by = r.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
            let verdict = match r.state {
                ants_proto::TaskState::Done => "approved",
                ants_proto::TaskState::Failed => "changes asked",
                _ => "still open",
            };
            let reason =
                r.reason.as_deref().filter(|_| r.state.is_closed()).map_or_else(String::new, |w| format!(": {w}"));
            format!("{} {aspect} by {by}: {verdict}{reason}", r.id)
        })
        .collect();
    let mut output = lines.join("\n");
    if let Some((cut, _)) = output.char_indices().nth(ants_proto::MAX_TASK_REASON) {
        output.truncate(cut);
    }
    Some(output)
}

#[cfg(test)]
mod tests;
