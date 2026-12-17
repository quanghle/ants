//! The milestones as reads show them (`docs/design/milestones.md` §7.1), projected from the keeper's view of the log
//! alone: a list of them by board and phase, one in detail with its boards' task rows a page at a time, and each
//! board's counts and readiness, equal in both at one `log_seq`. Removal history and exposure are the milestone's
//! records as stored, never evaluated again, so a keeper started on the log projects them as the one before it.

use std::collections::BTreeSet;

use ants_proto::{
    BlockerRef, BoardFocusEntry, BoardFocusView, BoardParticipationState, BoardPrefix, CandidateView,
    DEFAULT_MILESTONE_LIST_LIMIT, DEFAULT_MILESTONE_TASK_LIMIT, DepKind, FocusStatus, LateMergeAction,
    LateMergeWarning, ListMilestonesFilter, ListMilestonesQuery, Milestone, MilestoneBoardSnapshot,
    MilestoneBoardSummary, MilestoneCounts, MilestoneHeader, MilestoneListItem, MilestoneListSnapshot,
    MilestoneOverall, MilestonePhase, MilestonePolicy, MilestoneSnapshot, MilestoneSummary, MilestoneTaskScope,
    MilestoneTaskView, PendingReviewRef, ShowMilestoneFilter, ShowMilestoneQuery, TASKREAD_SCHEMA_VERSION, Task,
    TaskDepView, TaskFacts, TaskId, TaskKind, TaskReadDenial, TaskSet, TaskState, Viewer, WatchedPrState,
    parse_task_cursor, task_cursor,
};
use chrono::{DateTime, Utc};

use super::super::milestones::open_prerequisites;
use crate::tasks::view::View;

/// One projection of the view at its `log_seq`, for `viewer`, at `now`.
pub(super) struct Projection<'a> {
    pub view: &'a View,
    pub policy: MilestonePolicy<'a>,
    pub viewer: Viewer,
    pub now: DateTime<Utc>,
}

impl<'a> Projection<'a> {
    pub fn new(view: &'a View, viewer: Viewer, now: DateTime<Utc>) -> Self {
        let policy = MilestonePolicy::new(&view.set, view.milestones.values().map(|r| &r.milestone), &view.focus);
        Self { view, policy, viewer, now }
    }

    fn set(&self) -> &'a TaskSet {
        &self.view.set
    }

    /// The milestones `query` matches, a page of them by id, each board of `boards` headed with its focus.
    pub fn list(&self, query: &ListMilestonesQuery, boards: Vec<BoardPrefix>) -> MilestoneListSnapshot {
        let matches = |m: &Milestone| {
            let on_board = query.board.as_ref().is_none_or(|b| {
                m.boards.get(b).is_some_and(|p| {
                    matches!(p.state, BoardParticipationState::Accepted | BoardParticipationState::Invited)
                })
            });
            let in_phase = match query.phase {
                Some(phase) => m.phase == phase,
                None => query.include_completed || m.phase != MilestonePhase::Complete,
            };
            on_board && in_phase
        };
        let matched: Vec<&Milestone> =
            self.view.milestones.values().map(|r| &r.milestone).filter(|m| matches(m)).collect();
        let limit = query.limit.unwrap_or(DEFAULT_MILESTONE_LIST_LIMIT) as usize;
        let after: Vec<&Milestone> =
            matched.iter().copied().filter(|m| query.cursor.as_ref().is_none_or(|c| m.id > *c)).collect();
        let truncated = after.len() > limit;
        let page: Vec<&Milestone> = after.into_iter().take(limit).collect();
        let next_cursor = truncated.then(|| page.last().map(|m| m.id.clone())).flatten();
        let milestones = page
            .into_iter()
            .map(|m| MilestoneListItem {
                milestone: summary(m),
                overall: self.overall(m),
                boards: m.boards.keys().map(|b| self.board_summary(m, b)).collect(),
            })
            .collect();
        let board_focuses = boards
            .into_iter()
            .map(|board| {
                let focus = self.view.focus.board(&board);
                let name = focus.active_focus.as_ref().and_then(|f| self.view.milestones.get(f));
                BoardFocusEntry {
                    board,
                    readable: true,
                    active_focus_name: name.map(|r| r.milestone.name.clone()),
                    active_focus: focus.active_focus,
                    spillover: focus.spillover,
                    backlog: focus.backlog,
                }
            })
            .collect();
        MilestoneListSnapshot {
            schema_version: TASKREAD_SCHEMA_VERSION,
            log_seq: self.view.upto,
            as_of: self.now,
            viewer: self.viewer.clone(),
            filter: ListMilestonesFilter {
                board: query.board.clone(),
                phase: query.phase,
                include_completed: query.include_completed,
            },
            board_focuses,
            milestones,
            total: count(matched.len()),
            truncated,
            next_cursor,
        }
    }

    /// Milestone `query.milestone` in detail, or why not: not held, a board taking no part in it, a cursor naming a
    /// task the log does not hold.
    pub fn show(&self, query: &ShowMilestoneQuery) -> Result<MilestoneSnapshot, TaskReadDenial> {
        let not_found = |what: String| TaskReadDenial::NotFound { what };
        let record = self
            .view
            .milestones
            .get(&query.milestone)
            .ok_or_else(|| not_found(format!("milestone {}", query.milestone)))?;
        let m = &record.milestone;
        if let Some(board) = &query.board
            && !m.boards.contains_key(board)
        {
            return Err(not_found(format!("board {board} in milestone {}", m.id)));
        }
        let cursor = match &query.cursor {
            Some(cursor) => {
                let invalid = |why: String| TaskReadDenial::Invalid { why };
                let (board, task) = parse_task_cursor(cursor).ok_or_else(|| invalid(format!("cursor {cursor:?}")))?;
                let at = self.set().get(&task).ok_or_else(|| invalid(format!("the cursor's task {task} not found")))?;
                Some((board, row_key(m, at)))
            }
            None => None,
        };
        let shown: Vec<&BoardPrefix> =
            m.boards.keys().filter(|b| query.board.as_ref().is_none_or(|q| q == *b)).collect();
        let limit = query.limit.unwrap_or(DEFAULT_MILESTONE_TASK_LIMIT) as usize;
        let boards = shown
            .iter()
            .map(|board| {
                let after = cursor.as_ref().filter(|(b, _)| b == *board).map(|(_, key)| key);
                self.board_snapshot(m, board, query.task_scope, after, limit)
            })
            .collect();
        let post_completion_warnings =
            warnings(m).into_iter().filter(|w| w.post_completion && shown.contains(&&w.board)).collect();
        Ok(MilestoneSnapshot {
            schema_version: TASKREAD_SCHEMA_VERSION,
            log_seq: self.view.upto,
            as_of: self.now,
            viewer: self.viewer.clone(),
            filter: ShowMilestoneFilter { board: query.board.clone(), task_scope: query.task_scope },
            milestone: MilestoneHeader {
                summary: summary(m),
                post_completion_exposure: m.exposures.iter().flat_map(|e| &e.late_merges).any(|l| l.post_completion),
            },
            overall: self.overall(m),
            post_completion_warnings,
            boards,
        })
    }

    /// The facts of `task` readiness reads: its state, its open reviews, its result not landed. A task the log does not
    /// hold counts as open.
    fn facts(&self, task: &TaskId) -> TaskFacts {
        let set = self.set();
        let Some(t) = set.get(task) else {
            return TaskFacts { state: TaskState::Open, open_reviews: false, unlanded_result: false };
        };
        let open_reviews = !open_reviews(set, task).is_empty();
        TaskFacts { state: t.state, open_reviews, unlanded_result: t.unlanded_result().is_some() }
    }

    /// The whole milestone's readiness and counts: every board that accepted it, the boards' counts added.
    fn overall(&self, m: &Milestone) -> MilestoneOverall {
        let mut counts = MilestoneCounts::default();
        let mut not_ready_boards = Vec::new();
        for board in m.accepted_boards() {
            add(&mut counts, &self.counts(m, board));
            if !m.not_ready_reasons(board, &|t| self.facts(t)).is_empty() {
                not_ready_boards.push(board.clone());
            }
        }
        let watched = m.exposures.iter().flat_map(|e| e.watched_prs.values());
        let pending_disarms = watched
            .filter(|w| w.watch_state == WatchedPrState::Active)
            .filter(|w| matches!(w.disarm, Some(ants_proto::DisarmStatus::Pending { .. })))
            .count();
        let late_merge_warnings = warnings(m).iter().filter(|w| w.resolution.is_none()).count();
        MilestoneOverall {
            ready: not_ready_boards.is_empty(),
            not_ready_boards,
            pending_disarms: count(pending_disarms),
            late_merge_warnings: count(late_merge_warnings),
            counts,
        }
    }

    /// Board `board`'s part in `m`, as a list shows it and a detail heads it.
    fn board_summary(&self, m: &Milestone, board: &BoardPrefix) -> MilestoneBoardSummary {
        let part = &m.boards[board];
        let not_ready_reasons = m.not_ready_reasons(board, &|t| self.facts(t));
        let focus = self.view.focus.board(board);
        let status = match focus.active_focus {
            Some(f) if f == m.id => FocusStatus::Focused,
            Some(active_focus) => FocusStatus::Pending { active_focus },
            None => FocusStatus::Unfocused,
        };
        MilestoneBoardSummary {
            board: board.clone(),
            readable: true,
            participation: part.state,
            local_owner: part.local_owner.clone(),
            release_version: part.release_version.clone(),
            target: part.evidence_target(),
            focus: BoardFocusView { status, spillover: focus.spillover, backlog: focus.backlog },
            candidate: part.candidate.as_ref().map(|c| CandidateView {
                version: c.version.clone(),
                commit: c.commit.clone(),
                verified: c.verified.is_some(),
                signed_off: c.signed_off.is_some(),
                invalidated: c.invalidated.clone(),
            }),
            ready: part.is_accepted() && not_ready_reasons.is_empty(),
            not_ready_reasons,
            counts: self.counts(m, board),
        }
    }

    /// What `m`'s scope on `board` holds and became (`docs/spec/tasks.md`, The original commitment stays): each task
    /// once, on its home board, as completed, failed, open, removed or carried over, the original commitment apart
    /// from what was added after the activation.
    fn counts(&self, m: &Milestone, board: &BoardPrefix) -> MilestoneCounts {
        let set = self.set();
        let original: BTreeSet<&TaskId> = m.original_commitment.get(board).into_iter().flatten().collect();
        let after_activation = |seq: u64| m.activated.as_ref().is_some_and(|a| seq > a.seq);
        let mut c = MilestoneCounts { original_committed: count(original.len()), ..MilestoneCounts::default() };
        for (task, entry) in m.scope_on(board) {
            let in_original = original.contains(task);
            if m.activated.is_some() && !in_original {
                c.added_after_activation += 1;
            }
            let facts = self.facts(task);
            match facts.state {
                TaskState::Done => {
                    c.completed_total += 1;
                    c.completed_from_original += u32::from(in_original);
                }
                TaskState::Failed => c.failed_not_delivered += 1,
                _ => c.remaining_open += 1,
            }
            if entry.is_blocker {
                c.blockers_total += 1;
                match facts.state {
                    TaskState::Done if facts.open_reviews || facts.unlanded_result => {
                        c.blockers_unlanded_or_review += 1;
                    }
                    TaskState::Done => c.blockers_done += 1,
                    TaskState::Failed => c.blockers_failed += 1,
                    _ => {}
                }
            }
            c.pending_reviews += count(open_reviews(set, task).len());
        }
        // What left the scope counts once: removed, else carried over; what left it before the activation not at all.
        let gone = |task: &TaskId| task.board() == *board && !m.scope.contains_key(task);
        let removed: BTreeSet<&TaskId> = m
            .removals
            .iter()
            .filter(|r| gone(&r.task) && (original.contains(&r.task) || after_activation(r.removal_seq)))
            .map(|r| &r.task)
            .collect();
        let carried = m.carried_out.keys().filter(|t| gone(t) && !removed.contains(t));
        for (task, removal) in removed.iter().copied().map(|t| (t, true)).chain(carried.map(|t| (t, false))) {
            let from_original = original.contains(task);
            let slot = match (removal, from_original) {
                (true, true) => &mut c.removed_from_original,
                (true, false) => &mut c.removed_added,
                (false, true) => &mut c.carried_over_from_original,
                (false, false) => &mut c.carried_over_added,
            };
            *slot += 1;
            if !from_original {
                c.added_after_activation += 1;
            }
        }
        c
    }

    /// Board `board`'s part in `m` in detail: its rows `scope` matches, the page after `after`, and its removals whole.
    fn board_snapshot(
        &self,
        m: &Milestone,
        board: &BoardPrefix,
        scope: MilestoneTaskScope,
        after: Option<&RowKey>,
        limit: usize,
    ) -> MilestoneBoardSnapshot {
        let set = self.set();
        let mut rows: Vec<(RowKey, &Task)> = m
            .scope_on(board)
            .filter_map(|(id, _)| set.get(id))
            .filter(|t| scope == MilestoneTaskScope::All || !t.state.is_closed())
            .map(|t| (row_key(m, t), t))
            .collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        let total = rows.len();
        let rest: Vec<&Task> = rows.iter().filter(|(key, _)| after.is_none_or(|a| key > a)).map(|(_, t)| *t).collect();
        let truncated = rest.len() > limit;
        let page: Vec<&Task> = rest.into_iter().take(limit).collect();
        let next_cursor = truncated.then(|| page.last().map(|t| task_cursor(&t.id))).flatten();
        MilestoneBoardSnapshot {
            summary: self.board_summary(m, board),
            tasks_scope: scope,
            tasks_total: count(total),
            tasks_truncated: truncated,
            next_cursor,
            tasks: page.into_iter().map(|t| self.task_view(m, t)).collect(),
            removal_records: m.removals.iter().filter(|r| r.board == *board).cloned().collect(),
            removal_exposures: m.exposures.iter().filter(|e| e.board == *board).cloned().collect(),
        }
    }

    /// Scoped task `task` as a row of `m`'s detail.
    fn task_view(&self, m: &Milestone, task: &Task) -> MilestoneTaskView {
        let set = self.set();
        let schedule = self.policy.schedule(task, self.now);
        let blocks = task.blockers().map(|on| (DepKind::Blocks, on.clone()));
        let parents = task.parents().into_iter().map(|on| (DepKind::ParentChild, on));
        let dependencies = blocks
            .chain(parents)
            .filter_map(|(kind, on)| visible(set, &on).map(|target| TaskDepView { kind, target }))
            .collect();
        let pending_reviews = open_reviews(set, &task.id)
            .into_iter()
            .map(|r| PendingReviewRef {
                id: r.id.clone(),
                title: r.title.clone(),
                state: r.state,
                assignee: r.assignee.clone(),
            })
            .collect();
        MilestoneTaskView {
            id: task.id.clone(),
            title: task.title.clone(),
            state: task.state,
            kind: task.kind,
            priority: task.priority,
            assignee: task.assignee.clone(),
            is_blocker: m.scope.get(&task.id).is_some_and(|e| e.is_blocker),
            in_original_commitment: m.in_original(&task.id),
            freeze_exception: m.exceptions.get(&task.id).cloned(),
            dispatch_rank: schedule.dispatch_rank,
            focus_hold: schedule.focus_hold,
            unlanded_result_pr: task.unlanded_result().map(str::to_owned),
            pending_reviews,
            waiting_on_prereqs: waiting_on(set, &task.id),
            dependencies,
        }
    }
}

/// The open prerequisites `task` waits on, on any board: the open tasks it is blocked by and its open children, and
/// theirs in turn.
pub(super) fn waiting_on(set: &TaskSet, task: &TaskId) -> Vec<BlockerRef> {
    open_prerequisites(set, task).iter().filter_map(|t| visible(set, t)).collect()
}

/// Task `task` as a view names another; none when the log does not hold it.
fn visible(set: &TaskSet, task: &TaskId) -> Option<BlockerRef> {
    set.get(task).map(|t| BlockerRef::visible(task, t.state))
}

/// Where a row stands in its board's order: blockers first, then those not closed, then by priority, creation and id.
type RowKey = (bool, bool, u8, DateTime<Utc>, TaskId);

fn row_key(m: &Milestone, task: &Task) -> RowKey {
    let blocker = m.scope.get(&task.id).is_some_and(|e| e.is_blocker);
    (!blocker, task.state.is_closed(), task.priority, task.created_at, task.id.clone())
}

/// The open reviews of `task`: its review children not closed.
fn open_reviews<'s>(set: &'s TaskSet, task: &TaskId) -> Vec<&'s Task> {
    set.children(task)
        .filter_map(|c| set.get(c))
        .filter(|c| c.kind == TaskKind::Review && !c.state.is_closed())
        .collect()
}

fn summary(m: &Milestone) -> MilestoneSummary {
    MilestoneSummary {
        id: m.id.clone(),
        name: m.name.clone(),
        owner_board: m.owner_board.clone(),
        phase: m.phase,
        release_path: m.release_path(),
        frozen_at: m.frozen.as_ref().map(|f| f.at),
        completed_seq: m.completed.as_ref().map(|c| c.seq),
    }
}

/// Every late landing of `m`'s removed tasks' pull requests, before or after it completed, with its resolution.
fn warnings(m: &Milestone) -> Vec<LateMergeWarning> {
    m.exposures
        .iter()
        .flat_map(|e| {
            e.late_merges.iter().map(|l| LateMergeWarning {
                board: e.board.clone(),
                removal_seq: e.removal_seq,
                task: e.task.clone(),
                pr_url: l.pr_url.clone(),
                repo: l.repo.clone(),
                branch: l.branch.clone(),
                head: l.head.clone(),
                merge_sha: l.merge_sha.clone(),
                observed_at: l.observed_at,
                post_completion: l.post_completion,
                resolution: e.late_merge_decision.clone(),
                allowed_actions: match e.late_merge_decision {
                    Some(_) => Vec::new(),
                    None => vec![
                        LateMergeAction::ScopeOnlyAck,
                        LateMergeAction::CreateRevertTasks,
                        LateMergeAction::CreateFeatureDisableTask,
                    ],
                },
            })
        })
        .collect()
}

fn add(sum: &mut MilestoneCounts, c: &MilestoneCounts) {
    sum.original_committed += c.original_committed;
    sum.added_after_activation += c.added_after_activation;
    sum.completed_from_original += c.completed_from_original;
    sum.completed_total += c.completed_total;
    sum.failed_not_delivered += c.failed_not_delivered;
    sum.removed_from_original += c.removed_from_original;
    sum.removed_added += c.removed_added;
    sum.carried_over_from_original += c.carried_over_from_original;
    sum.carried_over_added += c.carried_over_added;
    sum.remaining_open += c.remaining_open;
    sum.blockers_total += c.blockers_total;
    sum.blockers_done += c.blockers_done;
    sum.blockers_failed += c.blockers_failed;
    sum.blockers_unlanded_or_review += c.blockers_unlanded_or_review;
    sum.pending_reviews += c.pending_reviews;
}

fn count(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}
