//! Review tasks, as a board's review policy names them ([`Board::reviews`]): what a task waiting on review needs of
//! the log (`follow_up`), which the keeper appends after the wait is stored, one change at a time, and again when it
//! repairs, so a keeper stopped between two leaves nothing undone; and how the wait stands as its reviews close
//! ([`verdict`]), which the waiting ant's daemon checks.
//!
//! A round reserves named reviewers first, then assigns distinct team peers by open review count and name.
//! The task worker and, for the colony's forge, the pull author and last pusher are excluded. A new round
//! revisits eligibility before asking again. An impossible round is refused, or woken if already armed.

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::{
    Assignee, Board, MAX_TASK_DEPTH, MAX_TASK_TITLE, Resolution, ReviewGap, ReviewOf, ReviewRule, ReviewVerdict, Task,
    TaskChange, TaskDraft, TaskEvent, TaskId, TaskKind, TaskRefusal, TaskSet, TaskState, TeamDirectory, UserId,
    WaitKind,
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
pub(super) fn author(task: &Task) -> &UserId {
    task.attempt.as_ref().map_or(&task.created_by, |a| &a.ant)
}

/// The reviews of `task` in `set`: its dotted children of kind review the policy made.
fn reviews_of<'a>(set: &'a TaskSet, task: &'a TaskId) -> impl Iterator<Item = &'a Task> {
    set.tasks()
        .filter(move |t| t.id.parent().as_ref() == Some(task) && t.kind == TaskKind::Review && t.review.is_some())
}

fn review_for<'a>(
    set: &'a TaskSet,
    id: &'a TaskId,
    rule: &ReviewRule,
    head: Option<&str>,
    pull: Option<&str>,
) -> Option<&'a Task> {
    let mut matching: Vec<_> = reviews_of(set, id)
        .filter(|r| r.review.as_ref().is_some_and(|o| o.standing.is_none() && o.aspect == rule.aspect))
        .collect();
    matching.sort_by_key(|review| {
        let of = review.review.as_ref().expect("a review");
        let head_matches =
            head.is_some_and(|head| of.head.as_deref().is_some_and(|old| old.eq_ignore_ascii_case(head)));
        let pull_matches =
            pull.is_some_and(|pull| of.pull_request.as_deref().is_some_and(|old| same_target(old, pull)));
        let state = if !review.state.is_closed() {
            0
        } else if review.state == TaskState::Failed {
            1
        } else {
            2
        };
        (!pull_matches, !head_matches, state, review.id.clone())
    });
    matching.into_iter().find(|review| {
        let of = review.review.as_ref().expect("a review");
        if review.state.is_closed() && of.pull_request.is_none() && pull.is_some() {
            return false;
        }
        if review.state != TaskState::Failed {
            return true;
        }
        head.is_none_or(|head| {
            of.head.as_deref().is_none_or(|old| {
                old.eq_ignore_ascii_case(head)
                    || (old.len() < head.len() && head.to_ascii_lowercase().starts_with(&old.to_ascii_lowercase()))
            })
        }) && pull.is_none_or(|pull| of.pull_request.as_deref().is_none_or(|old| same_target(old, pull)))
    })
}

fn same_target(a: &str, b: &str) -> bool {
    ReviewOf::same_pull(a, b)
}

/// The verified colony-forge head and its local participants. A qualified foreign member has no local id.
pub(super) struct ReviewHead {
    pub head: String,
    pub author: Option<UserId>,
    pub last_pusher: Option<UserId>,
}

impl ReviewHead {
    fn excludes(&self, member: &UserId) -> bool {
        self.author.as_ref() == Some(member) || self.last_pusher.as_ref() == Some(member)
    }
}

/// A standing request, including a short SHA that is unknown for just this reviewer.
#[derive(Debug, Clone)]
pub(super) struct Standing {
    pub member: ants_proto::forge::ForgeMember,
    pub sha: String,
    pub known: bool,
}

pub(super) fn standing(pull: &ants_proto::forge::ForgePull) -> Vec<Standing> {
    use ants_proto::forge::ForgeReviewVerdict;
    let mut found = BTreeMap::new();
    for review in &pull.reviews {
        if review.verdict == ForgeReviewVerdict::Changes && !ReviewOf::same_head(&review.sha, &pull.head) {
            let known = ReviewOf::exact_head(&review.sha);
            found.insert(
                review.reviewer.clone(),
                Standing { member: review.reviewer.clone(), sha: review.sha.clone(), known },
            );
        }
    }
    found.into_values().collect()
}

pub(super) fn standing_local(member: &ants_proto::forge::ForgeMember, account: Option<&str>) -> Option<UserId> {
    member.local_if(account?).cloned()
}

pub(super) fn standing_for<'a>(
    set: &'a TaskSet,
    task: &'a TaskId,
    member: &ants_proto::forge::ForgeMember,
    head: &str,
    pull: &str,
) -> Option<&'a Task> {
    let mut matching = reviews_of(set, task)
        .filter(|r| {
            r.review.as_ref().is_some_and(|of| {
                of.standing.as_ref() == Some(member)
                    && of.pull_request.as_deref().is_some_and(|old| same_target(old, pull))
            })
        })
        .collect::<Vec<_>>();
    matching.sort_by_key(|r| {
        let of = r.review.as_ref().expect("review");
        (
            of.head.as_deref().is_none_or(|old| !ReviewOf::same_head(old, head)),
            r.state == TaskState::Failed,
            r.id.clone(),
        )
    });
    matching.into_iter().find(|r| {
        r.state != TaskState::Failed
            || r.review.as_ref().is_some_and(|of| of.head.as_deref().is_some_and(|old| ReviewOf::same_head(old, head)))
    })
}

pub(super) fn standing_open(
    set: &TaskSet,
    task: &Task,
    member: &ants_proto::forge::ForgeMember,
    url: &str,
    head: &str,
) -> bool {
    standing_for(set, &task.id, member, head, url).is_some_and(|child| {
        !child.state.is_closed()
            && child
                .review
                .as_ref()
                .is_some_and(|of| of.head.as_deref().is_some_and(|old| ReviewOf::same_head(old, head)))
    })
}

pub(super) fn gap_aspect(gaps: &[ReviewGap], aspect: &str) -> bool {
    gaps.iter().any(|gap| matches!(gap, ReviewGap::Aspect { aspect: a, .. } if a == aspect))
}

fn standing_child(
    task: &Task,
    member: &ants_proto::forge::ForgeMember,
    head: &str,
    url: &str,
    round: DateTime<Utc>,
    sha: Option<&str>,
    human: bool,
) -> TaskDraft {
    let name = member.to_string();
    let mut title = format!("Re-review by {name} of {}: {}", task.id, task.title);
    if let Some((cut, _)) = title.char_indices().nth(MAX_TASK_TITLE) {
        title.truncate(cut);
    }
    let body = format!(
        "Review whether the change request by {name}{} is answered at {head}. Only {name}'s verdict on the pull request {url} clears that request; another approval does not.",
        sha.map_or_default(|sha| format!(" at {sha}"))
    );
    let by = if human {
        Assignee::Human { human: member.member().clone() }
    } else {
        Assignee::Ant { ant: member.member().clone() }
    };
    let mut draft = draft(
        task,
        &ReviewRule { aspect: "re-review".to_owned(), by: by.clone(), alternate: None },
        ReviewOf {
            standing: Some(member.clone()),
            aspect: "re-review".to_owned(),
            head: Some(head.to_owned()),
            pull_request: Some(url.to_owned()),
            round,
        },
        by,
    );
    draft.title = title;
    draft.body = body;
    draft
}

pub(super) fn standing_follow_up(
    set: &TaskSet,
    task: &Task,
    last_child: u32,
    url: &str,
    head: &str,
    asks: &[(ants_proto::forge::ForgeMember, Option<String>)],
    humans: &BTreeSet<UserId>,
) -> Option<FollowUp> {
    let wait = review_wait(task)?;
    for (member, sha) in asks {
        if let Some(child) = standing_for(set, &task.id, member, head, url) {
            if child.state == TaskState::Failed
                && child
                    .review
                    .as_ref()
                    .is_some_and(|of| of.head.as_deref().is_some_and(|old| ReviewOf::same_head(old, head)))
            {
                continue;
            }
            let of = child.review.as_ref()?;
            if child.state.is_closed() && of.head.as_deref().is_some_and(|old| ReviewOf::same_head(old, head)) {
                continue;
            }
            if of.head.as_deref().is_some_and(|old| ReviewOf::same_head(old, head)) && of.round == wait.set_at {
                continue;
            }
            return Some(FollowUp {
                task: child.id.clone(),
                by: author(task).clone(),
                change: TaskChange::ReviewAsked {
                    head: Some(head.to_owned()),
                    pull_request: Some(url.to_owned()),
                    reviewer: Some(if humans.contains(member.member()) {
                        Assignee::Human { human: member.member().clone() }
                    } else {
                        Assignee::Ant { ant: member.member().clone() }
                    }),
                    round: wait.set_at,
                },
            });
        }
        let id = task.id.child(last_child + 1).ok()?;
        return Some(FollowUp {
            task: id,
            by: author(task).clone(),
            change: TaskChange::Created {
                draft: standing_child(
                    task,
                    member,
                    head,
                    url,
                    wait.set_at,
                    sha.as_deref(),
                    humans.contains(member.member()),
                ),
            },
        });
    }
    None
}

pub(super) fn standing_close(
    set: &TaskSet,
    task: &Task,
    url: Option<&str>,
    head: Option<&str>,
    known: Option<&[Standing]>,
    selected: Option<&[ants_proto::forge::ForgeMember]>,
    verdicts: &[ants_proto::forge::ForgeMember],
) -> Option<FollowUp> {
    for child in reviews_of(set, &task.id).filter(|r| !r.state.is_closed()) {
        let of = child.review.as_ref()?;
        let Some(member) = &of.standing else { continue };
        let reason = if of.pull_request.is_some()
            && url.is_none_or(|url| of.pull_request.as_deref().is_some_and(|old| !same_target(old, url)))
        {
            if let Some(head) = head.filter(|_| url.is_none()) {
                if of.head.as_deref().is_some_and(|old| ReviewOf::same_head(old, head)) && verdicts.contains(member) {
                    continue;
                }
                "the pull request is closed or landed"
            } else {
                "the pull request is no longer the task's result"
            }
        } else if let (Some(head), Some(known)) = (head, known) {
            if of.head.as_deref().is_some_and(|old| ReviewOf::same_head(old, head))
                && !known.iter().any(|s| s.member == *member)
                && verdicts.contains(member)
            {
                // A verdict at the child's head is closed by the forge pass, not as a dismissal.
                continue;
            }
            if !known.iter().any(|s| s.member == *member) {
                "the change request was dismissed or answered"
            } else if let Some(selected) = selected
                && of.head.as_deref().is_some_and(|old| !ReviewOf::same_head(old, head))
                && !selected.contains(member)
            {
                "the next round does not ask this reviewer"
            } else {
                continue;
            }
        } else {
            continue;
        };
        return Some(FollowUp {
            task: child.id.clone(),
            by: author(task).clone(),
            change: TaskChange::closed(Resolution::Failed, format!("no longer needed: {reason}"), None),
        });
    }

    None
}

pub(super) fn standing_failed<'a>(
    set: &'a TaskSet,
    task: &'a Task,
    head: &str,
    pull: &str,
    members: &[ants_proto::forge::ForgeMember],
) -> Option<&'a Task> {
    members.iter().find_map(|member| {
        standing_for(set, &task.id, member, head, pull).filter(|child| child.state == TaskState::Failed)
    })
}

/// The team directory and ants explicitly set to messages only, as their colony entries report.
pub(super) struct Reviewers<'a> {
    directory: &'a TeamDirectory,
    disabled: &'a BTreeSet<UserId>,
    standing: BTreeSet<UserId>,
}

impl<'a> Reviewers<'a> {
    pub fn new(directory: &'a TeamDirectory, disabled: &'a BTreeSet<UserId>) -> Self {
        Self { directory, disabled, standing: BTreeSet::new() }
    }

    pub fn with_standing(mut self, standing: BTreeSet<UserId>) -> Self {
        self.standing = standing;
        self
    }

    fn named_to_pool(&self, rule: &ReviewRule, alternate_for: Option<&UserId>) -> bool {
        matches!(&rule.by, Assignee::Ant { ant } if self.disabled.contains(ant) && alternate_for != Some(ant))
    }

    fn team_to_pool(&self, team: &UserId) -> bool {
        self.directory.ants_under(team).iter().any(|ant| self.disabled.contains(ant))
    }

    fn team_pool(
        &self,
        board: &Board,
        current: Option<&Task>,
        named: &mut BTreeSet<UserId>,
        slots: &BTreeMap<UserId, usize>,
        eligible: impl Fn(&UserId) -> bool,
    ) -> Assignee {
        if let Some(current) = current.filter(|r| !r.state.is_closed())
            && let Some(assignee) = &current.assignee
            && let Some(member) = named_member(assignee)
            && eligible(member)
            && !named.contains(member)
            && !slots.contains_key(member)
        {
            named.insert(member.clone());
            return assignee.clone();
        }
        Assignee::Team { team: board.team.clone() }
    }

    fn retain(
        &self,
        rule: &ReviewRule,
        current: &Task,
        head: Option<&str>,
        alternate_for: Option<&UserId>,
        independent: impl Fn(&UserId) -> bool,
        eligible: impl Fn(&UserId) -> bool,
    ) -> bool {
        let Some(member) = current.assignee.as_ref().and_then(named_member) else { return false };
        independent(member)
            && (current.live_attempt().is_some()
                || current_verdict(current, head)
                || (eligible(member)
                    && (named_member(&rule.by) == Some(member)
                        || (!current.state.is_closed() && self.named_to_pool(rule, alternate_for))
                        || matches!(&rule.by, Assignee::Team { team } if self.directory.ants_under(team).contains(member)))))
    }
}

/// The eligible assignees in policy order, and the head to put on their review tasks.
#[derive(Clone)]
pub(super) struct Round {
    pub head: Option<String>,
    /// A team stands for the board's unassigned pool; a missing value is an aspect not requested or not assigned.
    assignees: Vec<Option<Assignee>>,
}

impl Round {
    pub fn assignees(&self) -> &[Option<Assignee>] {
        &self.assignees
    }

    #[cfg(test)]
    pub fn plan(
        set: &TaskSet,
        board: &Board,
        directory: &TeamDirectory,
        task: &Task,
        head: Option<String>,
        forge: Option<&ReviewHead>,
    ) -> Result<Self, TaskRefusal> {
        Self::plan_with(set, board, directory, task, head, forge, &BTreeSet::new())
    }

    #[cfg(test)]
    pub fn plan_with(
        set: &TaskSet,
        board: &Board,
        directory: &TeamDirectory,
        task: &Task,
        head: Option<String>,
        forge: Option<&ReviewHead>,
        disabled: &BTreeSet<UserId>,
    ) -> Result<Self, TaskRefusal> {
        Self::plan_standing(set, board, task, head, forge, &Reviewers::new(directory, disabled))
    }

    pub fn plan_standing(
        set: &TaskSet,
        board: &Board,
        task: &Task,
        head: Option<String>,
        forge: Option<&ReviewHead>,
        reviewers: &Reviewers<'_>,
    ) -> Result<Self, TaskRefusal> {
        let (round, obstacles) = Self::planned(set, board, task, head, forge, None, reviewers);
        if let Some(reason) = board.reviews.iter().find_map(|rule| obstacles.get(&rule.aspect)) {
            return Err(TaskRefusal::Invalid { why: reason.clone() });
        }
        Ok(round)
    }

    pub fn planned(
        set: &TaskSet,
        board: &Board,
        task: &Task,
        head: Option<String>,
        forge: Option<&ReviewHead>,
        requested: Option<&[String]>,
        reviewers: &Reviewers<'_>,
    ) -> (Self, BTreeMap<String, String>) {
        Self::for_aspects(set, board, task, head, forge, requested, reviewers)
    }

    /// Plan the requested aspects without letting a failed aspect stop another. Covered or failed children still
    /// reserve their assignees, and named rules are reserved before team peers are chosen. `disabled` are the ants
    /// whose colony entries explicitly say their daemons start no tasks.
    pub fn for_aspects(
        set: &TaskSet,
        board: &Board,
        task: &Task,
        head: Option<String>,
        forge: Option<&ReviewHead>,
        requested: Option<&[String]>,
        reviewers: &Reviewers<'_>,
    ) -> (Self, BTreeMap<String, String>) {
        let Reviewers { directory, disabled, standing } = reviewers;
        let worker = author(task);
        let alternate_for = forge.map_or(Some(worker), |pull| pull.author.as_ref());
        let independent = |member: &UserId| member != worker && !forge.is_some_and(|pull| pull.excludes(member));
        let eligible = |member: &UserId| independent(member) && !disabled.contains(member);
        let pool = || Some(Assignee::Team { team: board.team.clone() });
        let mut named = BTreeSet::new();
        let mut assignees = vec![None; board.reviews.len()];
        let mut candidates = vec![Vec::new(); board.reviews.len()];
        let mut obstacles = BTreeMap::new();
        let requested = |rule: &ReviewRule| requested.is_none_or(|aspects| aspects.contains(&rule.aspect));
        let head = forge.map(|pull| pull.head.as_str()).or(head.as_deref());
        let pull = task.unlanded_result();
        for (index, rule) in board.reviews.iter().enumerate() {
            let Some(current) = review_for(set, &task.id, rule, head, pull) else { continue };
            let Some(member) = current.assignee.as_ref().and_then(named_member) else { continue };
            let covered = current.state == TaskState::Failed || current_verdict(current, head);
            if current.state.is_closed() && !covered {
                continue;
            }
            let retain = (!requested(rule) && (current.state == TaskState::Failed || independent(member)))
                || reviewers.retain(rule, current, head, alternate_for, independent, eligible);
            if retain {
                named.insert(member.clone());
                assignees[index] = current.assignee.clone();
            }
        }
        for (index, rule) in board.reviews.iter().enumerate() {
            if let Some(member) = named_member(&rule.by) {
                if assignees[index].is_some() {
                    continue;
                }
                if reviewers.named_to_pool(rule, alternate_for) {
                    assignees[index] = pool();
                    continue;
                }
                let chosen = if eligible(member) {
                    Some(&rule.by)
                } else if alternate_for == Some(member) {
                    rule.alternate.as_ref().filter(|by| named_member(by).is_some_and(eligible))
                } else {
                    if requested(rule) {
                        obstacles.insert(rule.aspect.clone(), format!(
                            "no distinct eligible reviewer for {} on {}. The primary {member} is the last pusher or task worker. Ask the lead of {} to correct the primary reviewer under the forge policy, then request review again",
                            rule.aspect, task.id, board.prefix
                        ));
                    }
                    continue;
                };
                if let Some(chosen) = chosen {
                    if named.insert(named_member(chosen).expect("named reviewer").clone()) {
                        assignees[index] = Some(chosen.clone());
                    } else if requested(rule) {
                        obstacles.insert(rule.aspect.clone(), unavailable(rule, task, board));
                    }
                } else if requested(rule) {
                    obstacles.insert(rule.aspect.clone(), unavailable(rule, task, board));
                }
            }
        }
        let load = review_load(set);
        let mut team_slots = BTreeMap::new();
        release_team_for_standing(
            (set, board, task),
            (head, pull),
            requested,
            (&mut named, &mut assignees),
            reviewers,
            eligible,
        );
        for (index, rule) in board.reviews.iter().enumerate() {
            let Assignee::Team { team } = &rule.by else { continue };
            let current = review_for(set, &task.id, rule, head, pull);
            let previous = current.and_then(|review| review.assignee.as_ref());
            if !requested(rule) || assignees[index].is_some() {
                continue;
            }

            let mut peers: Vec<_> =
                directory.ants_under(team).into_iter().filter(|ant| eligible(ant) && !named.contains(ant)).collect();
            peers.sort_by(|a, b| {
                let rank = |ant: &UserId| {
                    let kept = matches!(previous, Some(Assignee::Ant { ant: old }) if old == ant);
                    (!standing.contains(ant), !kept, load.get(ant).copied().unwrap_or(0))
                };
                rank(a).cmp(&rank(b)).then_with(|| a.cmp(b))
            });
            candidates[index] = peers;
            if !assign_team_peer(index, &candidates, &mut team_slots, &mut BTreeSet::new()) {
                if reviewers.team_to_pool(team) {
                    assignees[index] = Some(reviewers.team_pool(board, current, &mut named, &team_slots, eligible));
                } else {
                    obstacles.insert(rule.aspect.clone(), unavailable(rule, task, board));
                }
            }
        }
        for (ant, index) in team_slots {
            assignees[index] = Some(Assignee::Ant { ant });
        }
        (Self { head: head.map(str::to_owned), assignees }, obstacles)
    }
}

fn unavailable(rule: &ReviewRule, task: &Task, board: &Board) -> String {
    format!(
        "no distinct eligible reviewer for {} on {}. Ask the lead of {} to set a named alternate or add an eligible team peer, then request review again",
        rule.aspect, task.id, board.prefix
    )
}

fn release_team_for_standing(
    (set, board, task): (&TaskSet, &Board, &Task),
    (head, pull): (Option<&str>, Option<&str>),
    requested: impl Fn(&ReviewRule) -> bool,
    (named, assignees): (&mut BTreeSet<UserId>, &mut [Option<Assignee>]),
    reviewers: &Reviewers<'_>,
    eligible: impl Fn(&UserId) -> bool,
) {
    for (index, rule) in board.reviews.iter().enumerate() {
        let Assignee::Team { team } = &rule.by else { continue };
        if !requested(rule) || assignees[index].is_none() {
            continue;
        }
        let Some(current) = review_for(set, &task.id, rule, head, pull) else { continue };
        if current.state.is_closed()
            || current_verdict(current, head)
            || current.review.as_ref().is_some_and(|of| {
                of.head.as_deref().zip(head).is_some_and(|(old, head)| ReviewOf::same_head(old, head))
            })
        {
            continue;
        }
        let Some(old) = current.assignee.as_ref().and_then(named_member) else { continue };
        if reviewers.standing.contains(old) {
            continue;
        }
        if reviewers
            .directory
            .ants_under(team)
            .iter()
            .any(|peer| reviewers.standing.contains(peer) && eligible(peer) && !named.contains(peer))
        {
            named.remove(old);
            assignees[index] = None;
        }
    }
}

fn current_verdict(review: &Task, head: Option<&str>) -> bool {
    review.state == TaskState::Done
        && review.verdict.is_some()
        && review.review.as_ref().is_some_and(|of| match (of.head.as_deref(), head) {
            (Some(old), Some(head)) => ReviewOf::same_head(old, head),
            (None, None) => true,
            _ => false,
        })
}

fn review_load(set: &TaskSet) -> BTreeMap<UserId, usize> {
    let mut load = BTreeMap::new();
    for review in set.tasks().filter(|t| t.kind == TaskKind::Review && !t.state.is_closed()) {
        if let Some(Assignee::Ant { ant }) = &review.assignee {
            *load.entry(ant.clone()).or_default() += 1;
        }
    }
    load
}

pub(super) fn named_member(by: &Assignee) -> Option<&UserId> {
    match by {
        Assignee::Ant { ant } => Some(ant),
        Assignee::Human { human } => Some(human),
        Assignee::Team { .. } => None,
    }
}

/// Keep earlier choices if another peer is free. When teams overlap, move an earlier team choice if that is what
/// makes a distinct assignment possible. Named reviewers have already been reserved.
fn assign_team_peer(
    index: usize,
    candidates: &[Vec<UserId>],
    slots: &mut BTreeMap<UserId, usize>,
    visited: &mut BTreeSet<usize>,
) -> bool {
    if !visited.insert(index) {
        return false;
    }
    if let Some(free) = candidates[index].iter().find(|ant| !slots.contains_key(*ant)) {
        slots.insert(free.clone(), index);
        return true;
    }
    for ant in &candidates[index] {
        let other = slots[ant];
        if assign_team_peer(other, candidates, slots, visited) {
            slots.insert(ant.clone(), index);
            return true;
        }
    }
    false
}

/// Project renewals before appending the parent wait, its reviews reviewing `pull`. Existing reviews can keep a live
/// wait across rounds.
pub(super) fn check_round(
    set: &TaskSet,
    board: &Board,
    task: &Task,
    plan: &Round,
    pull: Option<&String>,
    asks: &[ants_proto::forge::ForgeMember],
) -> Result<(), TaskRefusal> {
    let Some(wait) = review_wait(task) else { return Ok(()) };
    let mut renewed = Vec::new();
    for (rule, by) in board.reviews.iter().zip(&plan.assignees) {
        let Some(by) = by else { continue };
        let Some(review) = review_for(set, &task.id, rule, plan.head.as_deref(), pull.map(String::as_str)) else {
            continue;
        };
        let Some(change) = renew(review, by, wait.set_at, plan.head.as_ref(), pull) else { continue };
        let event = TaskEvent {
            task: review.id.clone(),
            by: author(task).clone(),
            at: wait.set_at,
            fence: None,
            request: None,
            change,
        };
        renewed.push(Task::apply(Some(review), &event)?);
    }
    if let (Some(url), Some(head)) = (pull, plan.head.as_deref()) {
        let mut last = set
            .tasks()
            .filter(|r| r.id.parent().as_ref() == Some(&task.id))
            .filter_map(|r| r.id.path().last().copied())
            .max()
            .unwrap_or_default();
        for member in asks {
            if let Some(child) = standing_for(set, &task.id, member, head, url) {
                let of = child.review.as_ref().expect("standing review");
                if child.state.is_closed() && of.head.as_deref().is_some_and(|old| ReviewOf::same_head(old, head)) {
                    continue;
                }
                let change = TaskChange::ReviewAsked {
                    head: Some(head.to_owned()),
                    pull_request: Some(url.clone()),
                    reviewer: None,
                    round: wait.set_at,
                };
                let event = TaskEvent {
                    task: child.id.clone(),
                    by: author(task).clone(),
                    at: wait.set_at,
                    fence: None,
                    request: None,
                    change,
                };
                renewed.push(Task::apply(Some(child), &event)?);
            } else {
                last += 1;
                let id = task
                    .id
                    .child(last)
                    .map_err(|_| TaskRefusal::Invalid { why: "too many review children".to_owned() })?;
                let event = TaskEvent {
                    task: id,
                    by: author(task).clone(),
                    at: wait.set_at,
                    fence: None,
                    request: None,
                    change: TaskChange::Created {
                        draft: standing_child(task, member, head, url, wait.set_at, None, false),
                    },
                };
                renewed.push(Task::apply(None, &event)?);
            }
        }
    }
    set.check_review_round(task, &renewed)
}

pub(super) fn review_wait(task: &Task) -> Option<&ants_proto::Wait> {
    let attempt = task.live_attempt()?;
    task.wait.as_ref().filter(|w| w.is_armed() && w.fence == attempt.fence && w.kind == WaitKind::Review)
}

pub(super) fn failed_for<'a>(
    set: &'a TaskSet,
    board: &Board,
    task: &'a Task,
    head: Option<&str>,
    pull: Option<&str>,
) -> Option<&'a Task> {
    board
        .reviews
        .iter()
        .find_map(|rule| review_for(set, &task.id, rule, head, pull).filter(|review| review.state == TaskState::Failed))
}

/// A wait with no explicit head still pins the head once a child names it.
pub(super) fn head_moved(set: &TaskSet, task: &Task, round: DateTime<Utc>, url: &str, head: &str) -> bool {
    reviews_of(set, &task.id).filter_map(|review| review.review.as_ref()).any(|of| {
        of.round == round
            && of.pull_request.as_deref().is_some_and(|old| ants_proto::same_review_pull(old, url))
            && of.head.as_deref().is_some_and(|old| !old.eq_ignore_ascii_case(head))
    })
}

fn renew(
    review: &Task,
    by: &Assignee,
    round: DateTime<Utc>,
    head: Option<&String>,
    pull_request: Option<&String>,
) -> Option<TaskChange> {
    let of = review.review.as_ref()?;
    if review.state == TaskState::Failed {
        return None;
    }
    if review.state.is_closed() && of.pull_request.is_none() && pull_request.is_some() {
        return None;
    }
    let pool = matches!(by, Assignee::Team { .. });
    if pool && !review.state.is_closed() && matches!(review.assignee, Some(Assignee::Ant { .. })) {
        return Some(if review.live_attempt().is_some() {
            TaskChange::Released {
                reason: "its reviewer is now the author, last pusher or task worker".to_owned(),
                to: None,
            }
        } else {
            TaskChange::Assigned { to: None, recoverable: false }
        });
    }
    let reviewer = (!pool && review.assignee.as_ref() != Some(by)).then(|| by.clone());
    let relinked = match (of.pull_request.as_ref(), pull_request) {
        (Some(old), Some(new)) => !ants_proto::same_review_pull(old, new),
        (old, new) => !review.state.is_closed() && old != new,
    };
    let head_changed = match (of.head.as_ref(), head) {
        (Some(old), Some(new)) => !old.eq_ignore_ascii_case(new),
        (old, new) => old != new,
    };
    let exact = head.is_some_and(|head| ReviewOf::exact_head(head));
    let changed_round = (of.round != round) && !exact;
    let round = if exact && !head_changed && !relinked && reviewer.is_none() { of.round } else { round };
    (changed_round || head_changed || relinked || reviewer.is_some()).then(|| TaskChange::ReviewAsked {
        head: head.cloned(),
        pull_request: pull_request.cloned(),
        reviewer,
        round,
    })
}

/// The next change to append for the reviews of `task`, its highest child number being `last_child`, reviewing
/// `pull_request` (the keeper's `review_target`).
pub(super) fn follow_up(
    set: &TaskSet,
    board: &Board,
    task: &Task,
    last_child: u32,
    plan: Option<&Round>,
    pull_request: Option<String>,
) -> Option<FollowUp> {
    let by = author(task).clone();
    if task.state.is_closed() {
        let open = reviews_of(set, &task.id).find(|r| !r.state.is_closed())?;
        let reason = format!("not made, nothing left to review: {} is closed as {}", task.id, task.state.as_str());
        let change = TaskChange::closed(Resolution::Failed, reason, None);
        return Some(FollowUp { task: open.id.clone(), by, change });
    }
    if let (Some(wait), Some(plan)) = (review_wait(task), plan) {
        for (rule, assignee) in board.reviews.iter().zip(&plan.assignees) {
            if gap_aspect(&wait.gaps, &rule.aspect) {
                continue;
            }
            let Some(assignee) = assignee else { continue };
            let Some(review) = review_for(set, &task.id, rule, plan.head.as_deref(), pull_request.as_deref()) else {
                let id = task.id.child(last_child + 1).ok()?;
                let of = ReviewOf {
                    standing: None,
                    aspect: rule.aspect.clone(),
                    head: plan.head.clone(),
                    pull_request,
                    round: wait.set_at,
                };
                let change = TaskChange::Created { draft: draft(task, rule, of, assignee.clone()) };
                return Some(FollowUp { task: id, by, change });
            };
            if let Some(change) = renew(review, assignee, wait.set_at, plan.head.as_ref(), pull_request.as_ref()) {
                return Some(FollowUp { task: review.id.clone(), by, change });
            }
        }
        return None;
    }
    let (review, of) = stale_pull_request(set, task, pull_request.as_ref())?;
    let change = TaskChange::ReviewAsked { head: of.head.clone(), pull_request, reviewer: None, round: of.round };
    Some(FollowUp { task: review.id.clone(), by, change })
}

/// The next automatic change for a verified omission. It never reopens a failed child and never touches a wait.
pub(super) fn automatic(
    set: &TaskSet,
    board: &Board,
    task: &Task,
    plan: &Round,
    (url, round, missing): (&str, DateTime<Utc>, &[String]),
) -> Option<FollowUp> {
    let last_child = set
        .tasks()
        .filter(|r| r.id.parent().as_ref() == Some(&task.id))
        .filter_map(|r| r.id.path().last().copied())
        .max()
        .unwrap_or_default();
    for (rule, assignee) in board.reviews.iter().zip(&plan.assignees) {
        if !missing.contains(&rule.aspect) {
            continue;
        }
        let Some(assignee) = assignee else { continue };
        let Some(review) = review_for(set, &task.id, rule, plan.head.as_deref(), Some(url)) else {
            let id = task.id.child(last_child + 1).ok()?;
            let of = ReviewOf {
                standing: None,
                aspect: rule.aspect.clone(),
                head: plan.head.clone(),
                pull_request: Some(url.to_owned()),
                round,
            };
            return Some(FollowUp {
                task: id,
                by: author(task).clone(),
                change: TaskChange::Created { draft: draft(task, rule, of, assignee.clone()) },
            });
        };
        if let Some(change) = renew(review, assignee, round, plan.head.as_ref(), Some(&url.to_owned())) {
            return Some(FollowUp { task: review.id.clone(), by: author(task).clone(), change });
        }
    }
    None
}

/// An open review of `task` in `set` naming another pull request than `pull_request`, the one its reviews review.
pub fn stale_pull_request<'a>(
    set: &'a TaskSet,
    task: &'a Task,
    pull_request: Option<&String>,
) -> Option<(&'a Task, &'a ReviewOf)> {
    reviews_of(set, &task.id)
        .filter(|r| !r.state.is_closed() && r.review.as_ref().is_some_and(|of| of.standing.is_none()))
        .find_map(|r| {
            r.review
                .as_ref()
                .filter(|o| match (o.pull_request.as_ref(), pull_request) {
                    (Some(old), Some(new)) => !ants_proto::same_review_pull(old, new),
                    (old, new) => old != new,
                })
                .map(|o| (r, o))
        })
}

/// The review task `rule` names of `task`, reviewing `of`.
fn draft(task: &Task, rule: &ReviewRule, of: ReviewOf, assignee: Assignee) -> TaskDraft {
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
        assignee: (!matches!(assignee, Assignee::Team { .. })).then_some(assignee),
        review: Some(Box::new(of)),
        ..TaskDraft::new(title, task.priority)
    }
}

/// A manual verdict cannot count a conflicted reviewer or a peer already assigned another aspect.
pub(super) fn check_result(
    set: &TaskSet,
    review: &Task,
    by: &UserId,
    forge: Option<&ReviewHead>,
) -> Result<(), TaskRefusal> {
    let Some(parent) = review.id.parent().and_then(|id| set.get(&id)) else { return Ok(()) };
    let Some(of) = &review.review else { return Ok(()) };
    if let Some(member) = &of.standing {
        if !member.member().eq(by) {
            return Err(TaskRefusal::Invalid {
                why: format!("only {member} can give the verdict on review {}", review.id),
            });
        }
        return Ok(());
    }
    let reviewer = review.assignee.as_ref().and_then(named_member);
    let eligible = |member: &UserId| member != author(parent) && !forge.is_some_and(|pull| pull.excludes(member));
    if eligible(by)
        && reviewer.is_some_and(eligible)
        && !reviews_of(set, &parent.id).any(|other| {
            other.id != review.id
                && other.review.as_ref().is_some_and(|other| other.standing.is_none() && same_round(other, of))
                && other.assignee.as_ref().and_then(named_member) == reviewer
        })
    {
        return Ok(());
    }
    Err(TaskRefusal::Invalid {
        why: format!(
            "review {} needs a distinct eligible peer. Ask the lead of {} to correct the review policy and request review again",
            review.id,
            parent.id.board()
        ),
    })
}

fn same_round(a: &ReviewOf, b: &ReviewOf) -> bool {
    match (a.pull_request.as_deref(), b.pull_request.as_deref()) {
        (Some(a), Some(b)) if !same_target(a, b) => return false,
        (Some(_), None) | (None, Some(_)) => return false,
        _ => {}
    }
    if let (Some(a), Some(b)) = (a.head.as_deref(), b.head.as_deref())
        && ReviewOf::exact_head(a)
        && ReviewOf::exact_head(b)
    {
        return ReviewOf::same_head(a, b);
    }
    a.round == b.round
}

/// How a review asking for changes is named in the output of the wait on review it fires ([`verdict`]).
pub const CHANGES_ASKED: &str = "changes asked";

/// How the wait on review of `task`, set at `round`, stands with its children `children` (its descendants will do):
/// the output it fires with once each review answering it is closed, or one asks for changes or is closed as failed,
/// not made; None while it waits. Each review's line names its verdict, or that it was not made, with the reason.
pub fn verdict(task: &TaskId, children: &[Task], round: DateTime<Utc>, policy: &[ReviewRule]) -> Option<String> {
    verdict_at(task, children, round, None, None, policy)
}

pub fn verdict_at(
    task: &TaskId,
    children: &[Task],
    round: DateTime<Utc>,
    head: Option<&str>,
    pull: Option<&str>,
    policy: &[ReviewRule],
) -> Option<String> {
    let reviews: Vec<&Task> = children
        .iter()
        .filter(|t| t.id.parent().as_ref() == Some(task) && t.kind == TaskKind::Review)
        .filter(|t| {
            t.review.as_ref().is_some_and(|o| {
                if o.standing.is_some() {
                    return false;
                }
                let current = head.map_or(o.round == round, |head| {
                    o.head.as_ref().is_some_and(|old| old.eq_ignore_ascii_case(head))
                        && pull.is_none_or(|url| {
                            o.pull_request.as_deref().is_some_and(|old| ants_proto::same_review_pull(old, url))
                        })
                });
                current && policy.iter().any(|r| r.aspect == o.aspect)
            })
        })
        .collect();
    verdict_of(&reviews, policy)
}

fn verdict_of(reviews: &[&Task], policy: &[ReviewRule]) -> Option<String> {
    let stops = |r: &Task| r.state == TaskState::Failed || r.verdict == Some(ReviewVerdict::Changes);
    let complete = || {
        (policy.is_empty() || reviews.len() == policy.len())
            && reviews.iter().all(|r| r.state.is_closed())
            && (policy.is_empty()
                || reviews
                    .iter()
                    .filter(|r| r.review.as_ref().is_some_and(|of| of.standing.is_none()))
                    .filter_map(|r| r.assignee.as_ref().and_then(named_member))
                    .collect::<BTreeSet<_>>()
                    .len()
                    == policy.len())
    };
    if reviews.is_empty() || !(reviews.iter().any(|r| stops(r)) || complete()) {
        return None;
    }
    let lines: Vec<String> = reviews
        .iter()
        .map(|r| {
            let aspect = r.review.as_ref().map_or_else(
                || "-".to_owned(),
                |o| o.standing.as_ref().map_or_else(|| o.aspect.clone(), |member| format!("re-review by {member}")),
            );
            let by = r.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
            let verdict = match (r.state, r.verdict) {
                (TaskState::Failed, _)
                    if r.reason.as_deref().is_some_and(|reason| reason.starts_with("no longer needed:")) =>
                {
                    "no longer needed"
                }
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

/// The verdict of the current wait, matching an explicit head and result across automatic and explicit rounds.
pub fn verdict_for(task: &Task, children: &[Task], policy: &[ReviewRule]) -> Option<String> {
    let wait = task.wait.as_ref()?;
    if wait.kind != WaitKind::Review {
        return None;
    }
    verdict_for_target(task, children, round_target(task, children), policy)
}

pub fn round_target<'a>(task: &'a Task, children: &'a [Task]) -> Option<&'a str> {
    let wait = task.wait.as_ref()?;
    if wait.kind != WaitKind::Review {
        return None;
    }
    let linked = task
        .links
        .iter()
        .filter_map(|link| match link {
            ants_proto::Link::PullRequest { url, .. } => Some(url.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    let mut current = children
        .iter()
        .filter(|child| {
            child.id.parent().as_ref() == Some(&task.id)
                && child.kind == TaskKind::Review
                && child.review.as_ref().is_some_and(|of| {
                    of.standing.is_none()
                        && of.round == wait.set_at
                        && wait
                            .on
                            .as_deref()
                            .is_none_or(|head| of.head.as_deref().is_some_and(|old| ReviewOf::same_head(old, head)))
                })
        })
        .filter_map(|child| child.review.as_ref())
        .collect::<Vec<_>>();
    current.sort_by(|a, b| a.aspect.cmp(&b.aspect));
    // A child names the keeper's current target, even when it cleared a removed link. Prefer a linked target when
    // another aspect still has a standalone verdict; a reroute can select an older link after a newer probe closes.
    let current_target = linked
        .iter()
        .rev()
        .copied()
        .find(|url| current.iter().any(|of| of.pull_request.as_deref().is_some_and(|old| same_target(old, url))))
        .map(Some)
        .or_else(|| current.iter().any(|of| of.pull_request.is_none()).then_some(None))
        .or_else(|| current.first().map(|of| of.pull_request.as_deref()));
    current_target.unwrap_or_else(|| wait.review_target.as_deref().or_else(|| linked.last().copied()))
}

pub(super) fn verdict_for_target(
    task: &Task,
    children: &[Task],
    target: Option<&str>,
    policy: &[ReviewRule],
) -> Option<String> {
    let wait = task.wait.as_ref()?;
    if wait.kind != WaitKind::Review {
        return None;
    }
    let matching = |child: &&Task| {
        let Some(of) = &child.review else { return false };
        if let Some(head) = wait.on.as_deref() {
            if of.head.as_deref().is_none_or(|old| !ReviewOf::same_head(old, head)) {
                return false;
            }
            if of.round != wait.set_at && !ReviewOf::exact_head(head) {
                return false;
            }
        } else if of.round != wait.set_at
            && (target.is_none() || of.head.as_deref().is_none_or(|head| !ReviewOf::exact_head(head)))
        {
            return false;
        }
        match (target, of.pull_request.as_deref()) {
            (Some(target), Some(old)) => same_target(old, target),
            (Some(_), None) => false,
            _ => true,
        }
    };
    let mut selected = Vec::new();
    let moved = target.zip(wait.review_target.as_deref()).is_some_and(|(a, b)| !same_target(a, b));
    for rule in policy {
        if gap_aspect(&wait.gaps, &rule.aspect) {
            continue;
        }
        let mut matching = children
            .iter()
            .filter(|child| {
                child.id.parent().as_ref() == Some(&task.id)
                    && child.kind == TaskKind::Review
                    && child.review.as_ref().is_some_and(|of| of.standing.is_none() && of.aspect == rule.aspect)
                    && matching(child)
            })
            .collect::<Vec<_>>();
        matching.sort_by(|a, b| {
            let rank = |child: &Task| (!child.state.is_closed(), child.id.clone());
            rank(b).cmp(&rank(a))
        });
        if let Some(child) = matching.first() {
            selected.push((*child).clone());
        }
    }
    let mut standing = Vec::new();
    for child in children.iter().filter(|child| {
        child.id.parent().as_ref() == Some(&task.id) && child.kind == TaskKind::Review && matching(child)
    }) {
        let Some(of) = &child.review else { continue };
        let Some(member) = &of.standing else { continue };
        if of.round == wait.set_at || (!moved && wait.standing.contains(member)) {
            standing.push(child);
        }
    }
    if !moved
        && wait.standing.iter().any(|member| {
            !standing.iter().any(|child| child.review.as_ref().is_some_and(|of| of.standing.as_ref() == Some(member)))
        })
        && !selected.iter().any(|r| r.state == TaskState::Failed || r.verdict == Some(ReviewVerdict::Changes))
    {
        return None;
    }
    if standing.iter().any(|r| r.state == TaskState::Failed || r.verdict == Some(ReviewVerdict::Changes)) {
        selected.extend(standing.iter().map(|r| (*r).clone()));
        return verdict_of(&selected.iter().collect::<Vec<_>>(), &[]);
    }
    if selected.iter().any(|r| r.state == TaskState::Failed || r.verdict == Some(ReviewVerdict::Changes)) {
        selected.extend(standing.iter().map(|r| (*r).clone()));
        return verdict_of(&selected.iter().collect::<Vec<_>>(), &[]);
    }
    if !standing.iter().all(|r| r.state.is_closed()) {
        return None;
    }
    selected.extend(standing.iter().map(|r| (*r).clone()));
    let policy = policy.iter().filter(|r| !gap_aspect(&wait.gaps, &r.aspect)).cloned().collect::<Vec<_>>();
    let policy_reviews =
        selected.iter().filter(|r| r.review.as_ref().is_some_and(|of| of.standing.is_none())).collect::<Vec<_>>();
    let distinct =
        policy_reviews.iter().filter_map(|r| r.assignee.as_ref().and_then(named_member)).collect::<BTreeSet<_>>().len();
    if policy_reviews.len() == policy.len()
        && policy_reviews.iter().all(|r| r.state.is_closed())
        && distinct == policy.len()
        && !selected.is_empty()
    {
        return verdict_of(&selected.iter().collect::<Vec<_>>(), &[]);
    }
    if policy_reviews.iter().any(|r| r.state == TaskState::Failed || r.verdict == Some(ReviewVerdict::Changes)) {
        return verdict_of(&selected.iter().collect::<Vec<_>>(), &[]);
    }
    None
}

#[cfg(test)]
mod tests;
