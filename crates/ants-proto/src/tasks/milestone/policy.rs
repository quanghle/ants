//! The scheduling policy a board's focus sets over ready work (`docs/design/milestones.md` §4.1, `docs/spec/tasks.md`,
//! Starting work with a focus): where each ready task that is not live ranks ([`DispatchRank`]) or why its focus holds
//! it ([`FocusHold`]), and the open prerequisites of a milestone's blockers that rank with them ([`prerequisites`]).
//!
//! Pure and shared: the keeper's queue, the dispatcher's start check and every client's `why` read the same answer
//! from the same task graph, milestones and focus. Readiness stays [`TaskSet::why`]'s: the policy ranks or holds a
//! task whatever its readiness, and [`MilestonePolicy::schedule`] projects a rank only onto a ready one.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};

use super::state::{FocusTable, Milestone};
use super::{DispatchRank, FocusHold, MilestoneId, ScheduleDecision};
use crate::{BoardPrefix, Task, TaskId, TaskKind, TaskSet};

/// The open tasks `milestone`'s open blockers need, transitively and on any board: the blockers themselves, the open
/// tasks each is blocked by and its open children, and theirs in turn. A task reached by several paths counts once, and
/// a cycle in the graph, which a write refuses, ends the walk rather than looping. Only blockers pull their
/// prerequisites forward: what merely depends on a blocker, or shares its milestone, is no prerequisite.
pub fn prerequisites(set: &TaskSet, milestone: &Milestone) -> BTreeSet<TaskId> {
    let open = |id: &TaskId| set.get(id).is_some_and(|t| !t.state.is_closed());
    let mut seen = BTreeSet::new();
    let mut stack: Vec<TaskId> =
        milestone.scope.iter().filter(|(id, entry)| entry.is_blocker && open(id)).map(|(id, _)| id.clone()).collect();
    while let Some(id) = stack.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        if let Some(task) = set.get(&id) {
            stack.extend(task.blockers().filter(|b| open(b) && !seen.contains(*b)).cloned());
        }
        stack.extend(set.children(&id).filter(|c| open(c) && !seen.contains(*c)).cloned());
    }
    seen
}

/// Where a task stands for its board's dispatch, as read surfaces show it (`MilestoneTaskView`, `TaskWhySnapshot`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TaskSchedule {
    /// Its rank, only while it is ready, not live and eligible.
    pub dispatch_rank: Option<DispatchRank>,
    /// What would hold it once ready, or holds it now: none while it is live or closed.
    pub focus_hold: Option<FocusHold>,
}

/// The slot a due task fills, in the order a board's work starts: fired waits first, then reviews, then new tasks
/// (`docs/spec/tasks.md`, Starting work with a focus).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PlanSlot {
    /// A live attempt whose wait fired: its ant takes it up again, whatever its milestone.
    FiredWait,
    Review,
    New,
}

/// One due task of a board's plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanPick {
    pub task: TaskId,
    pub slot: PlanSlot,
    /// Its rank; none for a fired wait, which no focus ranks.
    pub rank: Option<DispatchRank>,
    pub priority: u8,
    pub created_at: DateTime<Utc>,
}

/// The order picks start in: by slot, then rank, then priority (0 first), age (the oldest first) and id.
pub fn plan_order(a: &PlanPick, b: &PlanPick) -> Ordering {
    (a.slot, a.rank, a.priority, a.created_at, &a.task).cmp(&(b.slot, b.rank, b.priority, b.created_at, &b.task))
}

/// What a board starts next and what its focus holds, explained: the work dispatch would take in order, and each ready
/// task held with why, so an ant left idle beside held work is accounted for.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BoardPlan {
    /// The milestone ordering the board's dispatch: its focus, when live and accepted by it.
    pub focus: Option<MilestoneId>,
    /// The due work, in start order ([`plan_order`]).
    pub due: Vec<PlanPick>,
    /// The ready tasks its focus holds, by id.
    pub held: Vec<(TaskId, FocusHold)>,
}

/// The scheduling policy over one view of the task graph, the milestones and the boards' focus.
#[derive(Debug)]
pub struct MilestonePolicy<'a> {
    set: &'a TaskSet,
    focus: &'a FocusTable,
    milestones: BTreeMap<&'a MilestoneId, &'a Milestone>,
    /// The milestone each scoped task is in.
    scope: BTreeMap<&'a TaskId, &'a Milestone>,
    /// The prerequisites of each live milestone ([`MilestonePhase::is_live`](super::MilestonePhase::is_live)).
    prereqs: BTreeMap<&'a MilestoneId, BTreeSet<TaskId>>,
}

impl<'a> MilestonePolicy<'a> {
    /// The policy over `set`, `milestones` and `focus`. A complete milestone keeps its tasks in scope but schedules
    /// none: a task reopened after its milestone completed is in no milestone here, backlog on a focused board
    /// (`docs/spec/tasks.md`, Starting work with a focus, rows 3 and 4). A task is in one other milestone's scope at
    /// most; should two hold it, the first by id is taken.
    pub fn new(set: &'a TaskSet, milestones: impl IntoIterator<Item = &'a Milestone>, focus: &'a FocusTable) -> Self {
        let milestones: BTreeMap<_, _> = milestones.into_iter().map(|m| (&m.id, m)).collect();
        let mut scope: BTreeMap<&TaskId, &Milestone> = BTreeMap::new();
        for m in milestones.values().filter(|m| m.phase != super::MilestonePhase::Complete) {
            for task in m.scope.keys() {
                scope.entry(task).or_insert(m);
            }
        }
        let prereqs =
            milestones.values().filter(|m| m.phase.is_live()).map(|m| (&m.id, prerequisites(set, m))).collect();
        Self { set, focus, milestones, scope, prereqs }
    }

    /// The milestone not complete whose scope holds `task`, if any: the one that ranks or holds it.
    pub fn milestone_of(&self, task: &TaskId) -> Option<&'a Milestone> {
        self.scope.get(task).copied()
    }

    /// The milestone ordering `board`'s dispatch: its focus, while that milestone is active, frozen or in candidate and
    /// the board takes part in it. A focus on a planned, complete, unknown or left milestone orders nothing, so the
    /// board keeps its order without a focus.
    pub fn focus(&self, board: &BoardPrefix) -> Option<&'a Milestone> {
        let m = self.milestones.get(self.focus.focus(board)?).copied()?;
        (m.phase.is_live() && m.accepted(board).is_some()).then_some(m)
    }

    /// The open prerequisites of live milestone `milestone`'s blockers ([`prerequisites`]); none for another.
    pub fn prereqs(&self, milestone: &MilestoneId) -> Option<&BTreeSet<TaskId>> {
        self.prereqs.get(milestone)
    }

    fn is_prereq(&self, milestone: &Milestone, task: &TaskId) -> bool {
        self.prereqs.get(&milestone.id).is_some_and(|p| p.contains(task))
    }

    /// Where `task` would rank on its board, holds aside: P0 first, then a prerequisite of the focus's blockers, the
    /// focus's scope, another milestone's task (spillover) and a task in no milestone (backlog); on a board with no
    /// focus, P0 or unfocused.
    fn rank(&self, task: &Task) -> DispatchRank {
        if task.priority == 0 {
            return DispatchRank::P0;
        }
        let Some(focus) = self.focus(&task.id.board()) else { return DispatchRank::Unfocused };
        if self.is_prereq(focus, &task.id) {
            return DispatchRank::BlockerOrPrereq;
        }
        match self.milestone_of(&task.id) {
            Some(m) if m.id == focus.id => DispatchRank::FocusedScope,
            Some(_) => DispatchRank::Spillover,
            None => DispatchRank::Backlog,
        }
    }

    /// What the policy makes of `task`, taken as ready and not live: eligible at a rank, or held, and why.
    pub fn evaluate(&self, task: &Task) -> ScheduleDecision {
        if task.kind == TaskKind::Review {
            return self.evaluate_review(task);
        }
        let rank = self.rank(task);
        if rank == DispatchRank::P0 {
            return ScheduleDecision::Eligible { rank };
        }
        // A frozen milestone holds its own tasks on every board, focused on it or not.
        if let Some(m) = self.milestone_of(&task.id)
            && m.phase.is_frozen()
            && task.kind != TaskKind::Bug
            && !m.exceptions.contains_key(&task.id)
        {
            return ScheduleDecision::Held(frozen(m));
        }
        let board = task.id.board();
        let Some(focus) = self.focus(&board) else { return ScheduleDecision::Eligible { rank } };
        if focus.phase.is_frozen() {
            let in_focus = self.milestone_of(&task.id).is_some_and(|m| m.id == focus.id);
            let excepted = rank == DispatchRank::BlockerOrPrereq && focus.exceptions.contains_key(&task.id);
            return if in_focus || excepted {
                ScheduleDecision::Eligible { rank }
            } else {
                ScheduleDecision::Held(frozen(focus))
            };
        }
        let policy = self.focus.board(&board);
        match (rank, self.milestone_of(&task.id)) {
            (DispatchRank::Spillover, Some(m)) if !policy.spillover => {
                ScheduleDecision::Held(FocusHold::SpilloverOff {
                    board,
                    focus: focus.id.clone(),
                    focus_name: focus.name.clone(),
                    task_milestone: m.id.clone(),
                })
            }
            (DispatchRank::Backlog, _) if !policy.backlog => ScheduleDecision::Held(FocusHold::BacklogOff {
                board,
                focus: focus.id.clone(),
                focus_name: focus.name.clone(),
            }),
            _ => ScheduleDecision::Eligible { rank },
        }
    }

    /// A review follows the task it reviews: P0 with it, ranked as it ranks, and held only by its board's frozen focus
    /// when it is of a task outside that milestone, not excepted, and not attempted before the freeze. Spillover and
    /// backlog hold no review, nor does the freeze of the reviewed task's own milestone.
    fn evaluate_review(&self, review: &Task) -> ScheduleDecision {
        let parent = review.id.parent().and_then(|p| self.set.get(&p));
        if review.priority == 0 || parent.is_some_and(|p| p.priority == 0) {
            return ScheduleDecision::Eligible { rank: DispatchRank::P0 };
        }
        if let Some(focus) = self.focus(&review.id.board())
            && focus.phase.is_frozen()
        {
            let allowed = parent.is_some_and(|p| {
                self.milestone_of(&p.id).is_some_and(|m| m.id == focus.id)
                    || focus.exceptions.contains_key(&p.id)
                    || started_before_freeze(p, focus)
            });
            if !allowed {
                return ScheduleDecision::Held(frozen(focus));
            }
        }
        ScheduleDecision::Eligible { rank: self.rank(parent.unwrap_or(review)) }
    }

    /// Where `task` stands at `now`: ranked only while ready ([`TaskSet::why`]), not live and eligible; held, with
    /// why, whether ready or not, so `why` shows both what blocks it and what would hold it. A live or closed task
    /// has neither: no focus holds an attempt under way.
    pub fn schedule(&self, task: &Task, now: DateTime<Utc>) -> TaskSchedule {
        if task.live_attempt().is_some() || task.state.is_closed() {
            return TaskSchedule::default();
        }
        match self.evaluate(task) {
            ScheduleDecision::Eligible { rank } => {
                TaskSchedule { dispatch_rank: self.set.is_ready(task, now).then_some(rank), focus_hold: None }
            }
            ScheduleDecision::Held(hold) => TaskSchedule { dispatch_rank: None, focus_hold: Some(hold) },
        }
    }

    /// What board `board` starts next at `now`, and what its focus holds: every live attempt's fired wait, then the
    /// ready eligible reviews and new tasks, in [`plan_order`]. A paused board starts no new attempt, so only its
    /// fired waits are due; what its focus holds is listed all the same.
    pub fn plan(&self, board: &BoardPrefix, paused: bool, now: DateTime<Utc>) -> BoardPlan {
        let mut plan = BoardPlan { focus: self.focus(board).map(|m| m.id.clone()), ..BoardPlan::default() };
        for task in self.set.tasks().filter(|t| t.id.board() == *board) {
            let pick = |slot, rank| PlanPick {
                task: task.id.clone(),
                slot,
                rank,
                priority: task.priority,
                created_at: task.created_at,
            };
            if let Some(attempt) = task.live_attempt() {
                let fired = task.wait.as_ref().is_some_and(|w| w.fence == attempt.fence && !w.is_armed());
                if fired {
                    plan.due.push(pick(PlanSlot::FiredWait, None));
                }
                continue;
            }
            if !self.set.is_ready(task, now) {
                continue;
            }
            match self.evaluate(task) {
                ScheduleDecision::Held(hold) => plan.held.push((task.id.clone(), hold)),
                ScheduleDecision::Eligible { .. } if paused => {}
                ScheduleDecision::Eligible { rank } => {
                    let slot = if task.kind == TaskKind::Review { PlanSlot::Review } else { PlanSlot::New };
                    plan.due.push(pick(slot, Some(rank)));
                }
            }
        }
        plan.due.sort_by(plan_order);
        plan
    }
}

fn frozen(m: &Milestone) -> FocusHold {
    FocusHold::Frozen { milestone: m.id.clone(), milestone_name: m.name.clone(), phase: m.phase }
}

/// Whether `task`'s live attempt started before `milestone` froze, by stream sequence, which no clock skews.
fn started_before_freeze(task: &Task, milestone: &Milestone) -> bool {
    let Some(frozen) = &milestone.frozen else { return false };
    task.live_attempt().is_some_and(|a| a.fence < frozen.seq)
}

#[cfg(test)]
mod tests;
