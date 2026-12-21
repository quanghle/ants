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

/// [`prerequisites`], each with the stream sequence of the record from which it has been one without a break: over
/// every path from a blocker to it, the latest record that made one of the path's tasks open, a blocker or a part of
/// the path (its creation, a dependency edit or its reopening, settling its `graph_seq`, or the blocker's mark); the
/// earliest of these over its paths. A path opened later than another, or another lost, moves none it does not end;
/// it never falls while the task stays one, and a task becoming one again does so at the record that made it one.
pub fn prerequisites_since(set: &TaskSet, milestone: &Milestone) -> BTreeMap<TaskId, u64> {
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;
    let open = |id: &TaskId| set.get(id).filter(|t| !t.state.is_closed());
    let mut since: BTreeMap<TaskId, u64> = BTreeMap::new();
    let mut heap = BinaryHeap::new();
    for (id, _) in milestone.scope.iter().filter(|(_, e)| e.is_blocker) {
        if let Some(task) = open(id) {
            let marked = milestone.task_seq_of(id);
            heap.push(Reverse((task.graph_seq.max(marked), id.clone())));
        }
    }
    while let Some(Reverse((seq, id))) = heap.pop() {
        if since.contains_key(&id) {
            continue;
        }
        since.insert(id.clone(), seq);
        let Some(task) = set.get(&id) else { continue };
        let next = task.blockers().chain(set.children(&id)).filter_map(open).filter(|n| !since.contains_key(&n.id));
        for n in next.collect::<Vec<_>>() {
            heap.push(Reverse((seq.max(n.graph_seq), n.id.clone())));
        }
    }
    since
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
    /// The prerequisites of each live milestone ([`MilestonePhase::is_live`](super::MilestonePhase::is_live)), each
    /// with the record it has been one since ([`prerequisites_since`]).
    prereqs: BTreeMap<&'a MilestoneId, BTreeMap<TaskId, u64>>,
    /// The milestones each task is or was in, by the record that last moved it there.
    touching: BTreeMap<&'a TaskId, Vec<(&'a Milestone, u64)>>,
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
        let prereqs: BTreeMap<_, _> =
            milestones.values().filter(|m| m.phase.is_live()).map(|m| (&m.id, prerequisites_since(set, m))).collect();
        let mut touching: BTreeMap<&TaskId, Vec<(&Milestone, u64)>> = BTreeMap::new();
        for m in milestones.values() {
            for (task, seq) in &m.task_seq {
                touching.entry(task).or_default().push((m, *seq));
            }
            for task in m.unsequenced_tasks() {
                let entries = touching.entry(task).or_default();
                if !entries.iter().any(|(e, _)| e.id == m.id) {
                    entries.push((m, m.task_seq_of(task)));
                }
            }
        }
        Self { set, focus, milestones, scope, prereqs, touching }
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

    /// The open prerequisites of live milestone `milestone`'s blockers, each with the record it has been one since
    /// ([`prerequisites_since`]); none for another milestone.
    pub fn prereqs(&self, milestone: &MilestoneId) -> Option<&BTreeMap<TaskId, u64>> {
        self.prereqs.get(milestone)
    }

    fn is_prereq(&self, milestone: &Milestone, task: &TaskId) -> bool {
        self.prereqs.get(&milestone.id).is_some_and(|p| p.contains_key(task))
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
        if rank == DispatchRank::P0 || task.kind == TaskKind::Bug {
            return ScheduleDecision::Eligible { rank };
        }
        // A frozen milestone holds its own tasks on every board, focused on it or not.
        if let Some(m) = self.milestone_of(&task.id)
            && m.phase.is_frozen()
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
        if let Some(hold) = self.review_hold(&review.id.board(), parent) {
            return ScheduleDecision::Held(hold);
        }
        ScheduleDecision::Eligible { rank: self.rank(parent.unwrap_or(review)) }
    }

    /// The recorded freeze that prevents a prospective review of `parent` on `board`; ordinary scheduling rank
    /// does not apply. P0, the focused scope, a parent exception and an attempt started before freeze are allowed.
    pub fn review_hold(&self, board: &BoardPrefix, parent: Option<&Task>) -> Option<FocusHold> {
        if parent.is_some_and(|p| p.priority == 0) {
            return None;
        }
        let focus = self.focus(board)?;
        if !focus.phase.is_frozen() {
            return None;
        }
        let allowed = parent.is_some_and(|p| {
            self.milestone_of(&p.id).is_some_and(|m| m.id == focus.id)
                || focus.exceptions.contains_key(&p.id)
                || started_before_freeze(p, focus)
        });
        (!allowed).then(|| frozen(focus))
    }

    /// The stream sequence of the last record that could have changed what the policy makes of `task`, its rank or
    /// its hold, and so could have lifted a hold on it: its board's focus, and its settings while it focuses; the
    /// phase of the milestone its board focuses on and the board's part in it; each milestone `task` is or was in, its
    /// phase and the record that last moved the task in it; its priority and graph once a focus or milestone touches
    /// it; and, while it is a prerequisite of its board's focus, the record it has been one since
    /// ([`prerequisites_since`]), which a change elsewhere among the prerequisites leaves. A review counts the task it
    /// reviews as well. The record lifting a hold is always one of these and the latest, so the task is projected at a
    /// sequence it never had while held, and a queue entry left from before restarts its clocks (`docs/spec/tasks.md`,
    /// A hold is no stall). 0 for a task no focus or milestone touches, whose entry keeps its clocks as without
    /// milestones. On a board with no focus that orders it (none named, or one not live or not accepted there), which
    /// only a freeze holds, a milestone never frozen counts not at all, one that left a freeze by its phase alone, and
    /// only a frozen one by the record that moved the task in it and the task's priority and graph; a review, which no
    /// freeze of its task's milestone holds, by none of them.
    pub fn policy_seq(&self, task: &Task) -> u64 {
        let board = task.id.board();
        let mut seq = self.focus.changed.get(&board).copied().unwrap_or_default();
        let named = self.focus.focus(&board).and_then(|id| self.milestones.get(id)).copied();
        if let Some(f) = named {
            seq = seq.max(f.phase_seq).max(f.boards.get(&board).map_or(0, |p| p.changed.seq));
        }
        let parent = (task.kind == TaskKind::Review).then(|| task.id.parent().and_then(|p| self.set.get(&p))).flatten();
        let subjects: Vec<&Task> = std::iter::once(task).chain(parent).collect();
        // A named focus that is not live, or whose board part is not accepted, orders nothing: as no focus.
        let ordering = self.focus(&board).is_some();
        if !ordering && parent.is_some() {
            // Without a focus ordering the board nothing holds a review: a freeze holds only its milestone's tasks.
            return seq;
        }
        let mut touched = ordering;
        for subject in &subjects {
            for (m, moved) in self.touching.get(&subject.id).into_iter().flatten() {
                if !ordering && !m.phase.is_frozen() {
                    // On a board with no focus only a freeze holds: the phase that left one lifted its hold.
                    if m.frozen.is_some() {
                        seq = seq.max(m.phase_seq);
                    }
                    continue;
                }
                touched = true;
                seq = seq.max(*moved).max(m.phase_seq);
            }
        }
        if !touched {
            return seq;
        }
        for subject in &subjects {
            seq = seq.max(subject.priority_seq).max(subject.graph_seq);
        }
        if let Some(prereqs) = self.focus(&board).and_then(|f| self.prereqs.get(&f.id)) {
            seq = subjects.iter().filter_map(|s| prereqs.get(&s.id)).fold(seq, |seq, since| seq.max(*since));
        }
        seq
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
