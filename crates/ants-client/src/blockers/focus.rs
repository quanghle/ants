//! Focus holds that would silently block work of a board's focused milestone. Reporting never changes scope or rank.

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::{DepKind, FocusHold, Milestone, MilestoneId, MilestonePolicy, Task, TaskId, TaskKind, TaskSet};
use chrono::{DateTime, Utc};

use super::{Blocker, BlockerKind, Context, FocusPolicy, MAX_ACTION, MAX_CAUSE, bound};

/// A held task and the focused task it affects, with each recorded relationship separately.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hold {
    pub focused: TaskId,
    pub focused_milestone: MilestoneId,
    pub held: TaskId,
    pub hold: FocusHold,
    pub relations: BTreeSet<Relation>,
    pub action: String,
}

impl Hold {
    /// The held task, relationships, effective hold and action: a changed policy or milestone replaces the digest.
    pub fn episode(&self) -> String {
        let relations = self
            .relations
            .iter()
            .map(|r| match r {
                Relation::TaskWait => "task_wait",
                _ => r.as_str(),
            })
            .collect::<Vec<_>>()
            .join(",");
        let hold = match &self.hold {
            FocusHold::Frozen { milestone, milestone_name, phase } => {
                format!("frozen:{milestone}:{milestone_name:?}:{}", phase.as_str())
            }
            FocusHold::SpilloverOff { board, focus, focus_name, task_milestone } => {
                format!("spillover_off:{board}:{focus}:{focus_name:?}:{task_milestone}")
            }
            FocusHold::BacklogOff { board, focus, focus_name } => format!("backlog_off:{board}:{focus}:{focus_name:?}"),
        };
        format!("{}:{relations}:{}:{hold}:{:?}", self.held, self.focused_milestone, self.action)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Relation {
    DiscoveredFrom,
    BlockedBy,
    TaskWait,
}

impl Relation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DiscoveredFrom => "discovered_from",
            Self::BlockedBy => "blocked_by",
            Self::TaskWait => "task wait",
        }
    }
}

/// The holds of open tasks that affect open tasks scoped in their own board's active focus. The policy's actual
/// decision is authoritative, including its prerequisites, bugs and reviews. Informational edges alone do not qualify.
pub fn holds(set: &TaskSet, policy: &FocusPolicy, now: DateTime<Utc>) -> Vec<Hold> {
    let policy_of = MilestonePolicy::new(set, &policy.milestones, &policy.focus);
    let mut by_held = BTreeMap::<TaskId, BTreeMap<TaskId, BTreeSet<Relation>>>::new();
    for held in set.tasks().filter(|t| !t.state.is_closed()) {
        for dep in held.deps.iter().filter(|d| d.kind == DepKind::DiscoveredFrom) {
            by_held
                .entry(held.id.clone())
                .or_default()
                .entry(dep.on.clone())
                .or_default()
                .insert(Relation::DiscoveredFrom);
        }
    }
    for focused in set.tasks().filter(|t| !t.state.is_closed()) {
        if !policy_of.focus(&focused.id.board()).is_some_and(|m| m.scope.contains_key(&focused.id)) {
            continue;
        }
        for id in focused.blockers() {
            by_held.entry(id.clone()).or_default().entry(focused.id.clone()).or_default().insert(Relation::BlockedBy);
        }
        if let Some(held) = set.live_task_wait(focused, now) {
            by_held
                .entry(held.id.clone())
                .or_default()
                .entry(focused.id.clone())
                .or_default()
                .insert(Relation::TaskWait);
        }
    }
    let mut found = Vec::new();
    for (held_id, focused) in by_held {
        let Some(held) = set.get(&held_id).filter(|t| !t.state.is_closed()) else { continue };
        let Some(hold) = policy_of.schedule(held, now).focus_hold else { continue };
        for (focused_id, relations) in focused {
            let Some(focused) = set.get(&focused_id).filter(|t| !t.state.is_closed()) else {
                continue;
            };
            let Some(milestone) = policy_of.focus(&focused.id.board()).filter(|m| m.scope.contains_key(&focused.id))
            else {
                continue;
            };
            let action = action(held, milestone, &hold, &policy_of);
            found.push(Hold {
                focused: focused.id.clone(),
                focused_milestone: milestone.id.clone(),
                held: held.id.clone(),
                hold: hold.clone(),
                relations,
                action,
            });
        }
    }
    found
}

fn action(held: &Task, focused: &Milestone, hold: &FocusHold, policy: &MilestonePolicy<'_>) -> String {
    let scope = format!("`ants milestone scope-add {} {}`", focused.id, held.id);
    if held.kind == TaskKind::Review {
        if let Some(parent) = held.id.parent()
            && policy.milestone_of(&parent).is_none()
            && focused.accepted(&parent.board()).is_some()
        {
            return format!("A review follows its task: `ants milestone scope-add {} {parent}`", focused.id);
        }
        return "A review follows its task's milestone; it cannot be scoped apart".to_owned();
    }
    if let Some(other) = policy.milestone_of(&held.id) {
        if other.id == focused.id {
            return format!(
                "`ants milestone exception grant {} {} --reason WHY` (a scoped task needs a freeze exception)",
                focused.id, held.id
            );
        }
        if focused.accepted(&held.id.board()).is_none() {
            return format!(
                "Board {} must accept milestone {} before carrying {} over",
                held.id.board(),
                focused.id,
                held.id
            );
        }
        return format!("`ants milestone carryover {} {} --to {} --reason WHY`", other.id, held.id, focused.id);
    }
    if focused.accepted(&held.id.board()).is_none() {
        return format!("Board {} must accept milestone {} before it can be scoped", held.id.board(), focused.id);
    }
    if matches!(hold, FocusHold::Frozen { .. }) {
        return format!("`ants task why {}` names what holds it; no scope-add alone clears the freeze", held.id);
    }
    scope
}

pub(super) fn of(
    set: &TaskSet,
    policy: &FocusPolicy,
    now: DateTime<Utc>,
    out: &mut Vec<Blocker>,
    context: &Context<'_>,
) {
    for hold in holds(set, policy, now) {
        let Some(owner) = context.owner(&hold.focused) else { continue };
        let relations = hold.relations.iter().map(|r| r.as_str()).collect::<Vec<_>>().join(", ");
        let cause = format!("{} holds {} ({}): {}", hold.hold, hold.held, relations, hold.focused);
        let code = match &hold.hold {
            FocusHold::BacklogOff { .. } => "focus_backlog_off",
            FocusHold::SpilloverOff { .. } => "focus_spillover_off",
            FocusHold::Frozen { .. } => "focus_frozen",
        };
        out.push(Blocker {
            kind: BlockerKind::FocusHold,
            incident_id: format!("focus_hold:{}:{}", hold.focused, hold.held),
            episode_id: None,
            task: context.task_ref(&hold.focused),
            related_tasks: vec![context.task_ref(&hold.held)],
            owner,
            cause_code: code.to_owned(),
            cause: bound(&cause, MAX_CAUSE),
            since: None,
            elapsed_secs: None,
            pull_request: None,
            head: None,
            next_safe_action: bound(&hold.action, MAX_ACTION),
        });
    }
}

#[cfg(test)]
mod tests;
