//! The keeper's private first-approval assessment, separate from armed waits and from any consumer effect.

use ants_proto::forge::{ForgePullState, ForgeReviewStatus};
use ants_proto::{Board, Link, MilestonePolicy, Task, TaskId, TaskKind, TaskState};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

use super::{
    canonical,
    state::{FRESH, Meta, State},
};

pub(in crate::tasks::keeper) mod store;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Key {
    pub task: TaskId,
    pub origin: String,
    pub account: String,
    pub repo: String,
    pub number: u64,
    pub head: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Disposition {
    Gap,
    Covered,
    Held,
    Ended,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Obstacle {
    pub aspect: String,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remedy: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Assessment {
    pub key: Option<Key>,
    pub disposition: Disposition,
    pub reason: String,
    #[serde(default)]
    pub missing: Vec<Obstacle>,
    #[serde(default)]
    pub covered: Vec<String>,
    #[serde(default)]
    pub uncertain: Vec<String>,
    pub lost_approval: Option<bool>,
    pub approval_only: Option<bool>,
    pub covered_at: Option<DateTime<Utc>>,
    pub source: Option<String>,
}

pub(super) struct Inputs<'a> {
    pub task: &'a Task,
    pub board: Option<&'a Board>,
    pub policy: &'a MilestonePolicy<'a>,
    pub children: &'a [Task],
    pub state: &'a State,
    pub now: DateTime<Utc>,
    pub linked_at: Option<DateTime<Utc>>,
}

fn assessment(key: Option<Key>, disposition: Disposition, reason: &str) -> Assessment {
    Assessment {
        key,
        disposition,
        reason: reason.to_owned(),
        missing: Vec::new(),
        covered: Vec::new(),
        uncertain: Vec::new(),
        lost_approval: None,
        approval_only: None,
        covered_at: None,
        source: None,
    }
}

fn full(head: &str) -> bool {
    matches!(head.len(), 40 | 64) && ants_proto::is_commit_sha(head)
}

fn latest(task: &Task) -> Option<&str> {
    if matches!(task.kind, TaskKind::Review | TaskKind::Decision) {
        return None;
    }
    task.links.iter().rev().find_map(|link| match link {
        Link::PullRequest { url, .. } => Some(url.as_str()),
        _ => None,
    })
}

fn key(task: &Task, state: &State, meta: &Meta, url: &str) -> Option<Key> {
    let url = canonical::linked_pull(url, &meta.base_url)?;
    if !url.origin.eq_ignore_ascii_case(&meta.base_url) {
        return None;
    }
    let account = state.account_resolved(&url.account)?;
    let head = state.pull(account, &url.repo, url.number).map(|p| &p.head).filter(|h| full(h));
    Some(Key {
        task: task.id.clone(),
        origin: meta.base_url.clone(),
        account: account.to_owned(),
        repo: url.repo,
        number: url.number,
        head: head.map(|h| h.to_ascii_lowercase()),
    })
}

/// The matching policy does not treat an absent, abbreviated or foreign head as exact evidence.
fn head_status(head: &str, pull: &str) -> Option<bool> {
    if head.eq_ignore_ascii_case(pull) && full(head) {
        return Some(true);
    }
    if head.is_empty() || !ants_proto::is_commit_sha(head) {
        return None;
    }
    if full(head) && full(pull) {
        return Some(false);
    }
    if head.len() >= pull.len() {
        return None;
    }
    if pull.to_ascii_lowercase().starts_with(&head.to_ascii_lowercase()) { None } else { Some(false) }
}

pub(super) fn assess(inputs: &Inputs<'_>) -> Assessment {
    let Inputs { task, board, policy, children, state, now, linked_at } = *inputs;
    if task.state.is_closed() {
        return assessment(None, Disposition::Ended, "task_closed");
    }
    let Some(url) = latest(task) else {
        return assessment(None, Disposition::Ended, "result_removed");
    };
    if let Some(Link::PullRequest { merged: Some(merged), .. }) =
        task.links.iter().rev().find(|link| matches!(link, Link::PullRequest { .. }))
        && merged.is_known()
    {
        return assessment(None, Disposition::Ended, "result_landed");
    }
    let Some((source, meta)) = state.active() else {
        return assessment(None, Disposition::Unknown, "forge_missing");
    };
    let Some(key) = key(task, state, meta, url) else {
        let mut out = assessment(None, Disposition::Unknown, "wrong_origin_or_alias");
        out.source = Some(source.to_owned());
        return out;
    };
    let mut out = assessment(Some(key.clone()), Disposition::Unknown, "evidence_unknown");
    out.source = Some(source.to_owned());
    let age = now - meta.put_at;
    if age < TimeDelta::zero() || age >= FRESH {
        out.reason = "forge_stale".to_owned();
        return out;
    }
    let foreign = key.account != meta.account;
    let coverage = if foreign {
        let Some(boards) = meta.boards_covered else {
            out.reason = "foreign_board_coverage_unknown".to_owned();
            return out;
        };
        meta.covered.min(boards)
    } else {
        meta.covered
    };
    let age = now - coverage;
    if age < TimeDelta::zero() || age >= FRESH || linked_at.is_some_and(|linked| coverage <= linked) {
        out.reason = "coverage_stale".to_owned();
        return out;
    }
    out.covered_at = Some(coverage);
    let Some(pull) = state.pull(&key.account, &key.repo, key.number) else {
        out.reason = "pull_missing".to_owned();
        return out;
    };
    if !pull.base_url.eq_ignore_ascii_case(&meta.base_url)
        || pull.source != source
        || pull.repo != format!("{}/{}", key.account, key.repo)
    {
        out.reason = "wrong_source_or_key".to_owned();
        return out;
    }
    if pull.state != ForgePullState::Open {
        out.disposition = Disposition::Ended;
        out.reason = if pull.state == ForgePullState::Landed { "pull_landed" } else { "pull_closed" }.to_owned();
        return out;
    }
    if !full(&pull.head) {
        out.reason = "head_unknown".to_owned();
        return out;
    }
    if board.is_some_and(|b| b.paused.is_some()) {
        out.disposition = Disposition::Held;
        out.reason = "board_paused".to_owned();
        return out;
    }
    if let Some(hold) = policy.review_hold(&task.id.board(), Some(task)) {
        out.disposition = Disposition::Held;
        out.reason = format!("milestone: {hold}");
        return out;
    }
    let Some(status) = pull.review_status() else {
        out.reason = "review_status_missing_or_wrong_head".to_owned();
        return out;
    };
    if verdict(&mut out, status) {
        return out;
    }
    out.lost_approval = status.lost_approval;
    out.approval_only = status.approval_only;
    let Some(board) = board else {
        out.reason = "board_unknown".to_owned();
        return out;
    };
    if board.reviews.is_empty() {
        out.disposition = Disposition::Gap;
        out.reason = "no_policy".to_owned();
        return out;
    }
    aspects(&mut out, task, board, children, state, (&meta.base_url, &key, &pull.head));
    out
}

fn verdict(out: &mut Assessment, status: &ForgeReviewStatus) -> bool {
    if status.draft == Some(true) {
        out.disposition = Disposition::Held;
        out.reason = "draft".to_owned();
        return true;
    }
    if status.changes_requested == Some(true) {
        out.disposition = Disposition::Ended;
        out.reason = "changes_requested".to_owned();
        return true;
    }
    if status.approved == Some(true) {
        out.disposition = Disposition::Ended;
        out.reason = "approved".to_owned();
        return true;
    }
    if status.approval_blocked == Some(false) {
        out.disposition = Disposition::Ended;
        out.reason = "approval_not_blocking".to_owned();
        return true;
    }
    if status.draft.is_none() || status.approval_blocked.is_none() {
        out.reason = "draft_or_approval_unknown".to_owned();
        return true;
    }
    if status.approved.is_none() || status.changes_requested.is_none() {
        out.reason = "verdict_unknown".to_owned();
        return true;
    }
    false
}

fn aspects(
    out: &mut Assessment,
    task: &Task,
    board: &Board,
    children: &[Task],
    state: &State,
    pull: (&str, &Key, &str),
) {
    let (origin, key, pull_head) = pull;
    for rule in &board.reviews {
        let mut open = false;
        let mut uncertain = false;
        let mut failed = None;
        for child in children.iter().filter(|c| c.kind == TaskKind::Review && c.id.parent().as_ref() == Some(&task.id))
        {
            let Some(of) = &child.review else { continue };
            if of.standing.is_some() || of.aspect != rule.aspect {
                continue;
            }
            let Some(target) = of.pull_request.as_deref() else {
                uncertain = true;
                continue;
            };
            let Some(target) = canonical::linked_pull(target, origin) else {
                uncertain = true;
                continue;
            };
            if !target.origin.eq_ignore_ascii_case(origin) {
                continue;
            }
            if state.resolve_account(&target.account) != state.resolve_account(&key.account)
                || target.repo != key.repo
                || target.number != key.number
            {
                continue;
            }
            let Some(head) = of.head.as_deref() else {
                uncertain = true;
                continue;
            };
            if head.eq_ignore_ascii_case(pull_head) && full(head) {
                if child.state == TaskState::Failed {
                    failed = Some(child.id.clone());
                } else if !child.state.is_closed() {
                    open = true;
                } else if child.state == TaskState::Done && child.verdict.is_none() {
                    uncertain = true;
                }
            } else {
                match head_status(head, pull_head) {
                    Some(false) => {}
                    _ => uncertain = true,
                }
            }
        }
        if open {
            out.covered.push(rule.aspect.clone());
        } else if failed.is_some() {
            out.missing.push(Obstacle {
                aspect: rule.aspect.clone(),
                reason: "failed_review".to_owned(),
                child: failed,
                remedy: None,
            });
        } else if uncertain {
            out.uncertain.push(rule.aspect.clone());
        } else {
            out.missing.push(Obstacle {
                aspect: rule.aspect.clone(),
                reason: "no_current_review".to_owned(),
                child: None,
                remedy: None,
            });
        }
    }
    if !out.missing.is_empty() {
        out.disposition = Disposition::Gap;
        out.reason = "missing_aspects".to_owned();
    } else if !out.uncertain.is_empty() {
        out.reason = "aspect_unknown".to_owned();
    } else {
        out.disposition = Disposition::Covered;
        out.reason = "all_aspects_covered".to_owned();
    }
}

#[cfg(test)]
mod tests;
