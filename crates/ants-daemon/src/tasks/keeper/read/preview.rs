//! What removing tasks from a milestone would do (`docs/design/milestones.md` §6, §7.1), as the keeper would decide it
//! now: each task's evidence and where its work stands, what the removal needs (approvals after the freeze, a decision
//! on each pinned candidate) and voids, and the digest an apply binds ([`preview_digest`]), which the keeper recomputes
//! at the apply and refuses on any change.
//!
//! [`preview_digest`]: super::super::forge::evidence::preview_digest

use std::collections::BTreeSet;

use ants_proto::{
    BlockerRef, MilestoneId, MilestonePhase, MilestoneWorld as _, ObservedPrState, RemovalChoice, RemovalPreview,
    RemovalPreviewItem, RemovalWorkState, TASKREAD_SCHEMA_VERSION, TaskId, TaskReadDenial,
};
use chrono::{DateTime, Utc};

use super::super::forge::evidence::{self, Evidence, PreviewDigestInput, RemovalEvidenceProvider as _};
use super::super::milestones::World;

/// The preview of removing `tasks` from `milestone` in `world` at `now`, with the input its digest binds; or why
/// none: the milestone or a task not found, a task not in its scope, a milestone complete.
pub(super) fn preview(
    world: &World<'_>,
    milestone: &MilestoneId,
    tasks: &[TaskId],
    request_exclusion: bool,
    now: DateTime<Utc>,
) -> Result<(RemovalPreview, PreviewDigestInput), TaskReadDenial> {
    let not_found = |what: String| TaskReadDenial::NotFound { what };
    let m = &world.view.milestones.get(milestone).ok_or_else(|| not_found(format!("milestone {milestone}")))?.milestone;
    if m.phase == MilestonePhase::Complete {
        return Err(TaskReadDenial::Invalid { why: format!("milestone {milestone} is complete: nothing leaves it") });
    }
    for task in tasks {
        if world.view.set.get(task).is_none() {
            return Err(not_found(format!("task {task}")));
        }
        if !m.scope.contains_key(task) {
            return Err(TaskReadDenial::Invalid { why: format!("task {task} is not in milestone {milestone}") });
        }
    }
    let digest_tasks = world.digest_tasks(tasks).map_err(|refusal| not_found(refusal.to_string()))?;
    let provider = Evidence { acts_for: |user: &_, board: &_| world.acts_for(user, board) };
    let (input, preview_digest) = provider.preview_digest(&world.forge, m, &digest_tasks, request_exclusion);
    let items = digest_tasks
        .iter()
        .map(|t| {
            let board = t.task.id.board();
            let evidence = provider.task_evidence(&world.forge, m, &board, t.task);
            let work_state = evidence::work_state(t.task, &evidence);
            let may_still_ship = matches!(work_state, RemovalWorkState::Merged | RemovalWorkState::Candidate);
            let disarm_required_prs = if request_exclusion {
                let open = evidence
                    .prs
                    .iter()
                    .filter(|pr| matches!(pr.pr_state, ObservedPrState::Open | ObservedPrState::Unknown));
                open.map(|pr| pr.pr_url.clone()).collect()
            } else {
                Vec::new()
            };
            let mut dependents: Vec<&TaskId> = t.dependents.iter().map(|(id, _)| id).collect();
            dependents.sort();
            dependents.dedup();
            let affected_dependents = dependents
                .into_iter()
                .filter_map(|id| world.view.set.get(id).map(|d| BlockerRef::visible(id, d.state)))
                .collect();
            // A revert or a disabling follows merged work only.
            let allowed_actions = if may_still_ship {
                vec![
                    RemovalChoice::ScopeOnly,
                    RemovalChoice::CreateRevertTasks,
                    RemovalChoice::CreateFeatureDisableTask,
                    RemovalChoice::Cancel,
                ]
            } else {
                vec![RemovalChoice::ScopeOnly, RemovalChoice::Cancel]
            };
            RemovalPreviewItem {
                task: t.task.id.clone(),
                board,
                work_state,
                was_blocker: m.scope.get(&t.task.id).is_some_and(|e| e.is_blocker),
                affected_dependents,
                evidence,
                disarm_required_prs,
                may_still_ship_warning: may_still_ship,
                allowed_actions,
            }
        })
        .collect();
    let boards: BTreeSet<_> = tasks.iter().map(TaskId::board).collect();
    let candidate = |board: &&_| m.boards.get(*board).and_then(|p| p.candidate.as_ref());
    let preview = RemovalPreview {
        schema_version: TASKREAD_SCHEMA_VERSION,
        log_seq: world.view.upto,
        milestone_seq: m.last_seq,
        as_of: now,
        milestone: m.id.clone(),
        phase: m.phase,
        request_exclusion,
        preview_digest,
        approval_required: m.phase.is_frozen(),
        candidate_decision_required_boards: boards.iter().filter(|b| candidate(b).is_some()).cloned().collect(),
        candidate_invalidation_boards: boards
            .iter()
            .filter(|b| candidate(b).is_some_and(|c| c.invalidated.is_none()))
            .cloned()
            .collect(),
        board_targets: boards
            .iter()
            .map(|b| {
                (
                    b.clone(),
                    m.boards
                        .get(b)
                        .map_or(ants_proto::EvidenceTarget::Unset, ants_proto::BoardParticipation::evidence_target),
                )
            })
            .collect(),
        items,
    };
    Ok((preview, input))
}
