//! A close as a duplicate (`docs/spec/tasks.md`, Readiness, Duplicated): the plan of every change it makes, worked out
//! before any is stored. The duplicate's dependents and open parents follow the original; its milestone's scope and
//! blocker mark move to the original, or the duplicate leaves the milestone by the removal rules. Pure: the keeper
//! applies the plan in one go, once the revisions it was read at still hold ([`DuplicatePlan::reads_hold`]).

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};

use super::{MilestoneWorld, Rules, not_allowed};
use crate::tasks::milestone::removal::{RemovalAction, RemovalKind};
use crate::tasks::milestone::{MilestoneChange, MilestoneId, MilestonePhase, RemovalTerms};
use crate::{
    BoardPrefix, CloseDuplicate, DepKind, Dependency, Requester, Resolution, Task, TaskChange, TaskEvent, TaskId,
    TaskKind, TaskRefusal, TaskSet, UserId,
};

/// What the duplicate rules read beside the milestone rules: the task graph, and what the one closing may read.
pub trait DuplicateWorld: MilestoneWorld {
    /// Every task, as the keeper's view holds them.
    fn graph(&self) -> &TaskSet;
    /// Whether `by` reads the tasks of board `board`: a refusal names none of the tasks of a board it does not.
    fn can_read(&self, by: &Requester, board: &BoardPrefix) -> bool;
}

/// The changes a close as a duplicate makes, each of a task or milestone read at the revision `reads` keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuplicatePlan {
    pub duplicate: TaskId,
    /// The original the close names, past any chain of duplicates: the task that is no duplicate itself.
    pub original: TaskId,
    /// The duplicate's close.
    pub close: TaskChange,
    /// The changes of its dependents and open parents, in order, made by the keeper: each moves a dependency on the
    /// duplicate onto the original.
    pub moves: Vec<(TaskId, TaskChange)>,
    /// The change of the duplicate's milestone, if it is in the scope of one not complete.
    pub milestone: Option<(MilestoneId, MilestoneChange)>,
    pub reads: PlanReads,
}

/// What a plan was worked out from: each task by its [`Task::graph_seq`], each milestone by its last record, and the
/// milestones the duplicate and the original were in.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlanReads {
    pub tasks: BTreeMap<TaskId, u64>,
    pub milestones: BTreeMap<MilestoneId, u64>,
    pub duplicate_milestone: Option<MilestoneId>,
    pub original_milestone: Option<MilestoneId>,
}

impl DuplicatePlan {
    /// Whether everything the plan read is as it was: no task moved in the graph, no milestone changed, the duplicate
    /// and the original each in the same milestone. When not, the plan is worked out again.
    pub fn reads_hold(&self, world: &impl DuplicateWorld) -> bool {
        let tasks = self.reads.tasks.iter().all(|(id, seq)| world.graph().get(id).is_some_and(|t| t.graph_seq == *seq));
        let milestones =
            self.reads.milestones.iter().all(|(id, seq)| world.milestone(id).is_some_and(|m| m.last_seq == *seq));
        tasks
            && milestones
            && world.milestone_of(&self.duplicate) == self.reads.duplicate_milestone
            && world.milestone_of(&self.original) == self.reads.original_milestone
    }
}

/// Plan closing `duplicate` as a duplicate of the original `terms` names, for `reason`, asked by `by` at `at`. Who may
/// close the duplicate at all is the keeper's to check ([`crate::Rights`]); the plan checks what the close moves.
pub fn plan_duplicate_close(
    duplicate: &TaskId,
    reason: &str,
    terms: &CloseDuplicate,
    by: &Requester,
    at: DateTime<Utc>,
    world: &impl DuplicateWorld,
) -> Result<DuplicatePlan, TaskRefusal> {
    let invalid = |why: String| TaskRefusal::Invalid { why };
    let Some(named) = &terms.duplicate_of else { return Err(invalid("a duplicate names its original".to_owned())) };
    if named == duplicate {
        return Err(invalid(format!("task {duplicate} is no duplicate of itself")));
    }
    let graph = world.graph();
    let d = graph.get(duplicate).ok_or_else(|| TaskRefusal::NoSuchTask { task: duplicate.clone() })?;
    if d.state.is_closed() {
        return Err(TaskRefusal::WrongState {
            task: duplicate.clone(),
            state: d.state,
            why: "only an open task closes as a duplicate".to_owned(),
        });
    }
    let planner = Planner { by, at, world, duplicate };
    let (o, mut reads) = planner.original(named)?;
    reads.tasks.insert(duplicate.clone(), d.graph_seq);
    if let Some(child) = graph.children(duplicate).filter_map(|c| graph.get(c)).find(|c| !c.state.is_closed()) {
        let why = format!("task {duplicate} has open children: close or move them before closing it as a duplicate");
        return Err(planner.redacted(&child.id, invalid(why)));
    }
    let close = TaskChange::Closed {
        resolution: Resolution::Done,
        reason: reason.to_owned(),
        verdict: None,
        duplicate: CloseDuplicate { duplicate_of: Some(o.id.clone()), ..terms.clone() },
    };
    let mut projected = graph.clone();
    let mut closed = d.clone();
    closed.state = crate::TaskState::Done;
    closed.duplicate_of = Some(o.id.clone());
    projected.insert(closed);
    let moves = planner.moves(d, o, &mut projected, &mut reads)?;
    let milestone = planner.milestone(reason, terms, o, &mut reads)?;
    Ok(DuplicatePlan { duplicate: duplicate.clone(), original: o.id.clone(), close, moves, milestone, reads })
}

struct Planner<'a, W> {
    by: &'a Requester,
    at: DateTime<Utc>,
    world: &'a W,
    duplicate: &'a TaskId,
}

impl<'a, W: DuplicateWorld> Planner<'a, W> {
    /// `refusal`, or a refusal naming no task when `task` is on a board the one closing does not read.
    fn redacted(&self, task: &TaskId, refusal: TaskRefusal) -> TaskRefusal {
        let readable = |t: &TaskId| self.world.can_read(self.by, &t.board());
        match &refusal {
            TaskRefusal::Cycle { path } if path.iter().all(readable) => refusal,
            TaskRefusal::Cycle { .. } => self.unreadable(),
            _ if readable(task) => refusal,
            _ => self.unreadable(),
        }
    }

    fn unreadable(&self) -> TaskRefusal {
        TaskRefusal::Invalid {
            why: format!("closing {} as a duplicate would break a rule on a board not readable", self.duplicate),
        }
    }

    /// The original `named` leads to past any chain of duplicates, refused when the chain comes back to the
    /// duplicate or loops, with the tasks read on the way.
    fn original(&self, named: &TaskId) -> Result<(&'a Task, PlanReads), TaskRefusal> {
        let graph = self.world.graph();
        let mut reads = PlanReads::default();
        let mut at = named;
        loop {
            let task = graph.get(at).ok_or_else(|| self.redacted(at, TaskRefusal::NoSuchTask { task: at.clone() }))?;
            reads.tasks.insert(at.clone(), task.graph_seq);
            let Some(next) = task.duplicate_of.as_ref().filter(|_| task.state.is_closed()) else {
                reads.original_milestone = self.world.milestone_of(at);
                return Ok((task, reads));
            };
            if next == self.duplicate {
                let why = format!(
                    "task {named} is a duplicate of {}: closing it as a duplicate of {named} is a loop",
                    self.duplicate
                );
                return Err(self.redacted(at, TaskRefusal::Invalid { why }));
            }
            if reads.tasks.contains_key(next) {
                let why = format!("the duplicates {named} leads to loop: reopen one of them first");
                return Err(self.redacted(next, TaskRefusal::Invalid { why }));
            }
            at = next;
        }
    }

    /// The changes moving the dependencies on duplicate `d` onto original `o`, each applied to `projected`, refused
    /// when one would close a cycle or break a task's bounds.
    fn moves(
        &self,
        d: &Task,
        o: &Task,
        projected: &mut TaskSet,
        reads: &mut PlanReads,
    ) -> Result<Vec<(TaskId, TaskChange)>, TaskRefusal> {
        let graph = self.world.graph();
        let blocks = |on: &TaskId| Dependency { kind: DepKind::Blocks, on: on.clone() };
        let mut moves = Vec::new();
        let mut dependents: Vec<_> = graph.dependents(&d.id, DepKind::Blocks).into_iter().map(|t| &t.id).collect();
        dependents.sort();
        for x in dependents {
            let task = projected.get(x).expect("a dependent is in the graph");
            if task.parents().contains(&o.id) {
                return Err(self.redacted(x, TaskRefusal::Cycle { path: vec![o.id.clone(), x.clone(), o.id.clone()] }));
            }
            moves.push((x.clone(), TaskChange::DuplicateDepReplaced { from: d.id.clone(), to: o.id.clone() }));
        }
        let dependents: BTreeSet<_> = moves.iter().map(|(task, _)| task.clone()).collect();
        for p in d.parents() {
            // A parent blocked by the duplicate as well is blocked by the original once moved as a dependent.
            if dependents.contains(&p) {
                continue;
            }
            let Some(parent) = graph.get(&p).filter(|t| !t.state.is_closed()) else { continue };
            if p == o.id || o.parents().contains(&p) || parent.blockers().any(|b| *b == o.id) {
                continue;
            }
            if let Some(dep) = parent.deps.iter().find(|dep| dep.on == o.id) {
                if dep.kind == DepKind::ParentChild {
                    return Err(
                        self.redacted(&p, TaskRefusal::Cycle { path: vec![o.id.clone(), p.clone(), o.id.clone()] })
                    );
                }
                moves.push((p.clone(), TaskChange::DependencyRemoved { dep: dep.clone() }));
            }
            moves.push((p.clone(), TaskChange::DependencyAdded { dep: blocks(&o.id) }));
        }
        for (task, change) in &moves {
            let before = projected.get(task).expect("a moved task is in the graph");
            reads.tasks.entry(task.clone()).or_insert(graph.get(task).map_or(0, |t| t.graph_seq));
            let event = TaskEvent {
                task: task.clone(),
                by: UserId::keeper(),
                at: self.at,
                fence: None,
                request: None,
                change: change.clone(),
            };
            let after = Task::apply(Some(before), &event).map_err(|refusal| self.redacted(task, refusal))?;
            projected.insert(after);
        }
        let changed: BTreeSet<_> = moves.iter().map(|(task, _)| task).collect();
        for task in changed {
            let after = projected.get(task).expect("a moved task is in the graph");
            projected.check_write(after).map_err(|refusal| self.redacted(task, refusal))?;
        }
        Ok(moves)
    }

    /// The change of the duplicate's milestone (`docs/design/milestones.md` §3.1, close as duplicate): the original
    /// takes its place, in the scope already or joining it from a participating board, or the duplicate leaves by the
    /// removal rules.
    fn milestone(
        &self,
        reason: &str,
        terms: &CloseDuplicate,
        o: &Task,
        reads: &mut PlanReads,
    ) -> Result<Option<(MilestoneId, MilestoneChange)>, TaskRefusal> {
        let removal_terms = terms.removal_preview_digest.is_some()
            || terms.request_exclusion
            || terms.approval.is_some()
            || terms.candidate_decision.is_some()
            || terms.removal_action.is_some();
        reads.duplicate_milestone = self.world.milestone_of(self.duplicate);
        let scoped = reads.duplicate_milestone.as_ref().and_then(|id| self.world.milestone(id));
        if let Some(m) = scoped {
            reads.milestones.insert(m.id.clone(), m.last_seq);
        }
        let Some(m) = scoped.filter(|m| m.phase != MilestonePhase::Complete) else {
            return no_removal(removal_terms, self.duplicate, None);
        };
        if let Some(other) = &reads.original_milestone
            && let Some(om) = self.world.milestone(other)
        {
            reads.milestones.insert(om.id.clone(), om.last_seq);
        }
        let rules = Rules { m, by: self.by, at: self.at, world: self.world };
        let was_blocker = m.scope.get(self.duplicate).is_some_and(|e| e.is_blocker);
        let original = &o.id;
        let moves_to_original = |what: &str| -> Result<(), TaskRefusal> {
            if self.world.manages(self.by, &original.board()) {
                return Ok(());
            }
            let what = format!(
                "{what} task {original} as {} closes as its duplicate: only one who acts for board {} does, or remove {} \
                 from milestone {} instead",
                self.duplicate,
                original.board(),
                self.duplicate,
                m.id
            );
            Err(self.redacted(original, not_allowed(self.by, &what)))
        };
        let resolved =
            || MilestoneChange::DuplicateResolved { duplicate: self.duplicate.clone(), original: original.clone() };
        if reads.original_milestone.as_ref() == Some(&m.id) {
            let moves_mark = was_blocker && !m.scope.get(original).is_some_and(|e| e.is_blocker);
            if moves_mark {
                moves_to_original("move the blocker mark onto")?;
            }
            no_removal::<()>(removal_terms, self.duplicate, Some(&m.id))?;
            return Ok(Some((m.id.clone(), resolved())));
        }
        if reads.original_milestone.is_none() && m.accepted(&original.board()).is_some() {
            if o.kind == TaskKind::Review {
                return Err(self.redacted(
                    original,
                    TaskRefusal::Invalid {
                        why: format!("review {original} follows its task's milestone and takes no duplicate's place"),
                    },
                ));
            }
            moves_to_original("bring into milestone")?;
            no_removal::<()>(removal_terms, self.duplicate, Some(&m.id))?;
            return Ok(Some((m.id.clone(), resolved())));
        }
        let Some(preview_digest) = terms.removal_preview_digest.clone() else {
            return Err(TaskRefusal::RemovalPreviewRequired { milestone: m.id.clone() });
        };
        if terms.removal_action.is_some_and(|a| a != RemovalAction::ScopeOnly) {
            return Err(TaskRefusal::Invalid {
                why: "a duplicate leaves its milestone from the scope only: ask a revert or a disabling of a removal"
                    .to_owned(),
            });
        }
        let board = self.duplicate.board();
        let removal = RemovalTerms {
            reason: reason.to_owned(),
            preview_digest,
            request_exclusion: terms.request_exclusion,
            approvals: terms.approval.iter().map(|a| (board.clone(), a.clone())).collect(),
            candidate_decisions: terms.candidate_decision.iter().map(|d| (board.clone(), d.clone())).collect(),
            action: RemovalAction::ScopeOnly,
            follow_ups: Vec::new(),
        };
        removal.check().map_err(|why| TaskRefusal::Invalid { why })?;
        let kind = RemovalKind::DuplicateClose { duplicate_of: original.clone() };
        let removals = rules.removals(std::slice::from_ref(self.duplicate), &removal, kind)?;
        Ok(Some((m.id.clone(), MilestoneChange::TasksRemoved { removals })))
    }
}

/// That a close moving the duplicate's scope to its original, or leaving no milestone, carries no removal terms.
fn no_removal<T: Default>(terms: bool, duplicate: &TaskId, milestone: Option<&MilestoneId>) -> Result<T, TaskRefusal> {
    if !terms {
        return Ok(T::default());
    }
    let why = match milestone {
        Some(m) => format!("task {duplicate} leaves milestone {m} for its original, not by the removal rules"),
        None => format!("task {duplicate} is in no milestone it could be removed from"),
    };
    Err(TaskRefusal::Invalid { why: format!("{why}: the close takes no removal terms") })
}

#[cfg(test)]
mod tests;
