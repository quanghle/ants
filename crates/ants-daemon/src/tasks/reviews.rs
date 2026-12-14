//! Review tasks, as a board's review policy names them ([`Board::reviews`]): what a task waiting on review needs of
//! the log ([`follow_up`]), which the keeper appends after the wait is stored, one change at a time, and again when it
//! repairs, so a keeper stopped between two leaves nothing undone; and how the wait stands as its reviews close
//! ([`verdict`]), which the waiting ant's daemon checks.
//!
//! A task waiting on review gets one child of kind review per rule of the policy, at the task's priority, assigned as
//! the rule says: a named ant, other than the author, or human; or the ant under a team with the fewest open reviews,
//! other than the author and the task's other reviewers, ties by name; with no one to assign, the review goes to the
//! board's pool, which its lead triages. A review closes as done with its verdict, approve or changes, or as failed
//! when it could not be made. A later wait asks each review again ([`TaskChange::ReviewAsked`]): one closed
//! on another head, or with no head named, opens again. A review names the pull request under review, the task's latest
//! linked as its result: an open review is asked again in its own round once the task links another, whatever the task
//! waits on then, so a pull request linked after the wait reaches its reviewers. A task closed leaves its open reviews
//! nothing to review, and they close as failed, not made.

use ants_proto::{
    Assignee, Board, MAX_TASK_DEPTH, MAX_TASK_TITLE, Resolution, ReviewOf, ReviewRule, ReviewVerdict, Task, TaskChange,
    TaskDraft, TaskEvent, TaskId, TaskKind, TaskRefusal, TaskSet, TaskState, TeamDirectory, UserId, WaitKind,
};
use chrono::{DateTime, Utc};

use super::waits::checker::pull_request::waited_on;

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

fn review_for<'a>(set: &'a TaskSet, id: &'a TaskId, rule: &ReviewRule) -> Option<&'a Task> {
    reviews_of(set, id).find(|r| r.review.as_ref().is_some_and(|o| o.aspect == rule.aspect))
}

/// Project the policy's renewals before appending the parent wait. New reviews have no outgoing
/// dependencies, but an existing review can keep a live wait across rounds.
pub fn check_round(set: &TaskSet, board: &Board, task: &Task) -> Result<(), TaskRefusal> {
    let Some(wait) = task.wait.as_ref().filter(|w| w.kind == WaitKind::Review && w.is_armed()) else {
        return Ok(());
    };
    let mut renewed = Vec::new();
    for rule in &board.reviews {
        let Some(review) = review_for(set, &task.id, rule) else { continue };
        if review.review.as_ref().is_some_and(|of| of.round == wait.set_at) {
            continue;
        }
        let event = TaskEvent {
            task: review.id.clone(),
            by: author(task).clone(),
            at: wait.set_at,
            fence: None,
            request: None,
            change: TaskChange::ReviewAsked {
                head: wait.on.clone(),
                pull_request: waited_on(task, None),
                round: wait.set_at,
            },
        };
        renewed.push(Task::apply(Some(review), &event)?);
    }
    set.check_review_round(task, &renewed)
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
        let reason = format!("not made, nothing left to review: {} is closed as {}", task.id, task.state.as_str());
        let change = TaskChange::Closed { resolution: Resolution::Failed, reason, verdict: None };
        return Some(FollowUp { task: open.id.clone(), by, change });
    }
    let pull_request = waited_on(task, None);
    if let Some((review, change)) = asked(set, board, directory, task, last_child, pull_request.as_ref()) {
        return Some(FollowUp { task: review, by, change });
    }
    let (review, of) = stale_pull_request(set, task, pull_request.as_ref())?;
    let change = TaskChange::ReviewAsked { head: of.head.clone(), pull_request, round: of.round };
    Some(FollowUp { task: review.id.clone(), by, change })
}

/// What the armed wait on review of `task` needs, `pull_request` under review: the next review to create, or one of an
/// earlier wait to ask again; None when it needs neither, or `task` waits on no review.
fn asked(
    set: &TaskSet,
    board: &Board,
    directory: &TeamDirectory,
    task: &Task,
    last_child: u32,
    pull_request: Option<&String>,
) -> Option<(TaskId, TaskChange)> {
    let attempt = task.live_attempt()?;
    let wait = task.wait.as_ref().filter(|w| w.is_armed() && w.fence == attempt.fence && w.kind == WaitKind::Review)?;
    let (round, head) = (wait.set_at, wait.on.clone());
    let pull_request = pull_request.cloned();
    for rule in &board.reviews {
        let Some(review) = review_for(set, &task.id, rule) else {
            let id = task.id.child(last_child + 1).ok()?;
            let of = ReviewOf { aspect: rule.aspect.clone(), head, pull_request, round };
            return Some((id, TaskChange::Created { draft: draft(set, directory, task, rule, of) }));
        };
        if review.review.as_ref().is_some_and(|o| o.round != round) {
            return Some((review.id.clone(), TaskChange::ReviewAsked { head, pull_request, round }));
        }
    }
    None
}

/// An open review of `task` in `set` naming another pull request than `pull_request`, the task's latest linked.
pub fn stale_pull_request<'a>(
    set: &'a TaskSet,
    task: &'a Task,
    pull_request: Option<&String>,
) -> Option<(&'a Task, &'a ReviewOf)> {
    reviews_of(set, &task.id)
        .filter(|r| !r.state.is_closed())
        .find_map(|r| r.review.as_ref().filter(|o| o.pull_request.as_ref() != pull_request).map(|o| (r, o)))
}

/// The review task `rule` names of `task`, reviewing `of`.
fn draft(set: &TaskSet, directory: &TeamDirectory, task: &Task, rule: &ReviewRule, of: ReviewOf) -> TaskDraft {
    let mut title = format!("Review {} of {}: {}", rule.aspect, task.id, task.title);
    if let Some((cut, _)) = title.char_indices().nth(MAX_TASK_TITLE) {
        title.truncate(cut);
    }
    let body = format!(
        "Review the {} of task {} ({}), which waits on this review. `task show` of this review names the head and \
         the pull request under review, kept current; `task show` of {} shows its body and acceptance.",
        rule.aspect, task.id, task.title, task.id
    );
    TaskDraft {
        body,
        acceptance: "The verdict posted first, as the reviewer's own account, on the pull request under review that \
                     `task show` of this review names (naming none, on the change's own, where it has one), at the \
                     head under review; then closed with task_done: done with the verdict approve or changes, the \
                     reason saying what to change for changes; failed only when the review could not be made."
            .to_owned(),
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

/// How a review asking for changes is named in the output of the wait on review it fires ([`verdict`]).
pub const CHANGES_ASKED: &str = "changes asked";

/// How the wait on review of `task`, set at `round`, stands with its children `children` (its descendants will do):
/// the output it fires with once each review answering it is closed, or one asks for changes or is closed as failed,
/// not made; None while it waits. Each review's line names its verdict, or that it was not made, with the reason.
pub fn verdict(task: &TaskId, children: &[Task], round: DateTime<Utc>) -> Option<String> {
    let reviews: Vec<&Task> = children
        .iter()
        .filter(|t| t.id.parent().as_ref() == Some(task) && t.kind == TaskKind::Review)
        .filter(|t| t.review.as_ref().is_some_and(|o| o.round == round))
        .collect();
    let stops = |r: &Task| r.state == TaskState::Failed || r.verdict == Some(ReviewVerdict::Changes);
    if reviews.is_empty() || !(reviews.iter().any(|r| stops(r)) || reviews.iter().all(|r| r.state.is_closed())) {
        return None;
    }
    let lines: Vec<String> = reviews
        .iter()
        .map(|r| {
            let aspect = r.review.as_ref().map_or("-", |o| o.aspect.as_str());
            let by = r.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
            let verdict = match (r.state, r.verdict) {
                (TaskState::Done, Some(ReviewVerdict::Changes)) => CHANGES_ASKED,
                (TaskState::Done, _) => "approved",
                (TaskState::Failed, _) => "not made",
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
