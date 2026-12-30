//! The milestones' view, under Work in the nav: the keeper's milestone read views ([`MilestoneListSnapshot`],
//! [`MilestoneSnapshot`], [`TaskWhySnapshot`]) drawn as four panes, each drilling into the next: the list of milestones
//! with each board's focus, a milestone (phase, release targets, combined progress, its boards), a board's part in it
//! (owner, focus, candidate, readiness, local progress, its task rows and removals) and a task (readiness, hold,
//! blockers, dependencies, pending reviews, why it is not ready). Enter or → opens the row selected, ← or Esc goes back
//! a pane.
//!
//! The view shows the snapshots handed to it ([`Milestones::take`]), which [`io`] reads through the shared client: the
//! list every while, and the milestone drilled into and the task's why while shown. It reads no board, task or queue
//! itself, as v1 restricts no board (`docs/design/milestones.md` §5.2). A read the keeper denied shows as restricted,
//! a board not readable as restricted without its counts, never as zero, and what is not read yet as such; a read
//! that got no answer leaves what was read before, saying it is not updated. Every string
//! of a snapshot is made one printable line ([`one_line`]) and every line clipped to the pane's width.
//! `parity` maps each field shown to the proto field and to `ants milestone`'s output.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt::Write as _;

use ants_client::milestones::{board_readiness, overall_readiness, progress};
use ants_proto::{
    BlockerRef, BoardFocusEntry, BoardPrefix, CandidateView, DispatchRank, EvidenceTarget, FocusStatus,
    LateMergeResolution, MilestoneBoardSnapshot, MilestoneBoardSummary, MilestoneCounts, MilestoneId,
    MilestoneListItem, MilestoneListSnapshot, MilestoneSnapshot, MilestoneSummary, MilestoneTaskScope,
    MilestoneTaskView, PendingReviewRef, ProjectedNotReady, TaskId, TaskReadDenial, TaskReadOp, TaskReadOutcome,
    TaskWhySnapshot,
};
use chrono::{DateTime, Utc};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::Line;
use ratatui::widgets::Paragraph;

use super::model::{Data, Key, Model, To};
use super::select::{PAGE, Selection};
use super::style;
use crate::text::one_line;

pub mod io;

mod confirm;
pub use confirm::Confirm;

#[cfg(test)]
mod parity;

/// How many characters of a string from a snapshot a line keeps at most, before the pane's width clips it.
const MAX_TEXT: usize = 300;

/// What the keeper answered of the milestone reads, as handed to the view: each read's latest answer, a denial
/// among them, and for each read whose latest try got no answer, why, until it gets one.
#[derive(Debug, Clone, Default)]
pub struct Milestones {
    pub list: Option<Result<MilestoneListSnapshot, TaskReadDenial>>,
    pub details: BTreeMap<MilestoneId, Result<MilestoneSnapshot, TaskReadDenial>>,
    pub why: BTreeMap<TaskId, Result<TaskWhySnapshot, TaskReadDenial>>,
    pub failed: BTreeMap<Read, String>,
}

/// A read of the view, by what it reads: the list, a milestone in detail or why a task is not ready.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Read {
    List,
    Milestone(MilestoneId),
    Why(TaskId),
}

impl Read {
    /// What `op` reads, if the view shows it.
    fn of(op: &TaskReadOp) -> Option<Self> {
        match op {
            TaskReadOp::ListMilestones(_) => Some(Self::List),
            TaskReadOp::ShowMilestone(query) => Some(Self::Milestone(query.milestone.clone())),
            TaskReadOp::TaskWhy { task } => Some(Self::Why(task.clone())),
            TaskReadOp::RemovalPreview { .. } | TaskReadOp::ReviewBlockers { .. } | TaskReadOp::ResultStacks { .. } => {
                None
            }
        }
    }
}

impl Milestones {
    /// Keep the keeper's `outcome` of the read `op`, replacing what an earlier answer to the same read held. A removal
    /// preview is not shown here.
    pub fn take(&mut self, op: &TaskReadOp, outcome: TaskReadOutcome) {
        if let Some(read) = Read::of(op) {
            self.failed.remove(&read);
        }
        match (op, outcome) {
            (_, TaskReadOutcome::Milestones(list)) => self.list = Some(Ok(*list)),
            (_, TaskReadOutcome::Milestone(detail)) => {
                self.details.insert(detail.milestone.summary.id.clone(), Ok(*detail));
            }
            (_, TaskReadOutcome::TaskWhy(why)) => {
                self.why.insert(why.task.clone(), Ok(*why));
            }
            (
                _,
                TaskReadOutcome::RemovalPreview(_)
                | TaskReadOutcome::ReviewBlockers { .. }
                | TaskReadOutcome::ResultStacks(_),
            ) => {}
            (TaskReadOp::ListMilestones(_), TaskReadOutcome::Denied(denial)) => self.list = Some(Err(denial)),
            (TaskReadOp::ShowMilestone(query), TaskReadOutcome::Denied(denial)) => {
                self.details.insert(query.milestone.clone(), Err(denial));
            }
            (TaskReadOp::TaskWhy { task }, TaskReadOutcome::Denied(denial)) => {
                self.why.insert(task.clone(), Err(denial));
            }
            (
                TaskReadOp::RemovalPreview { .. } | TaskReadOp::ReviewBlockers { .. } | TaskReadOp::ResultStacks { .. },
                TaskReadOutcome::Denied(_),
            ) => {}
        }
    }

    /// Take what a read brought: the keeper's answer, or why none came, which leaves what was read before shown.
    pub fn read(&mut self, io::Event(op, read): io::Event) {
        match read {
            Ok(outcome) => self.take(&op, outcome),
            Err(e) => {
                if let Some(read) = Read::of(&op) {
                    self.failed.insert(read, e);
                }
            }
        }
    }

    /// Why a read the pane `wanted` shows got no answer the last time, if one did not: the task's, the milestone's,
    /// then the list's.
    pub fn not_updated(&self, wanted: &io::Wanted) -> Option<&str> {
        let task = wanted.task.clone().map(Read::Why);
        let milestone = wanted.milestone.clone().map(Read::Milestone);
        [task, milestone, Some(Read::List)]
            .into_iter()
            .flatten()
            .find_map(|read| self.failed.get(&read))
            .map(String::as_str)
    }

    /// Whether anything was handed to the view: the nav lists it only then.
    pub fn any(&self) -> bool {
        self.list.is_some() || !self.details.is_empty() || !self.why.is_empty()
    }

    /// The milestones known, in the list's order, then those only read in detail.
    fn ids(&self) -> Vec<MilestoneId> {
        let mut ids: Vec<MilestoneId> = self.listed().map(|item| item.milestone.id.clone()).collect();
        ids.extend(self.details.keys().filter(|id| !ids.contains(id)).cloned().collect::<Vec<_>>());
        ids
    }

    fn listed(&self) -> impl Iterator<Item = &MilestoneListItem> {
        self.list.iter().flat_map(|list| list.iter()).flat_map(|list| &list.milestones)
    }

    fn item(&self, id: &MilestoneId) -> Option<&MilestoneListItem> {
        self.listed().find(|item| item.milestone.id == *id)
    }
}

/// A pane of the view, as the rows drilled into name it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pane {
    List,
    Milestone(MilestoneId),
    Board(MilestoneId, BoardPrefix),
    Task(MilestoneId, BoardPrefix, TaskId),
}

/// A line of a pane: the field it shows (`parity::FIELDS`), and the pane Enter opens on it, if any.
#[derive(Debug, Clone)]
pub struct Row {
    pub field: Option<&'static str>,
    pub to: Option<Pane>,
    pub line: Line<'static>,
}

impl Row {
    fn heading(text: String) -> Self {
        Self { field: None, to: None, line: Line::styled(text, Style::new().add_modifier(Modifier::BOLD)) }
    }

    fn blank() -> Self {
        Self { field: None, to: None, line: Line::raw("") }
    }

    /// `field`, labelled, indented by `indent` spaces.
    fn labelled(indent: usize, field: &'static str, text: impl AsRef<str>) -> Self {
        let line = Line::raw(format!("{:indent$}{field}: {}", "", text.as_ref()));
        Self { field: Some(field), to: None, line }
    }

    /// `field`, its text alone, indented by `indent` spaces.
    fn plain(indent: usize, field: &'static str, text: impl AsRef<str>) -> Self {
        Self { field: Some(field), to: None, line: Line::raw(format!("{:indent$}{}", "", text.as_ref())) }
    }

    fn opening(mut self, to: Pane) -> Self {
        self.to = Some(to);
        self
    }

    fn styled(mut self, style: Style) -> Self {
        self.line = self.line.patch_style(style);
        self
    }
}

/// The rows of `pane` from what `milestones` holds.
pub fn rows(milestones: &Milestones, pane: &Pane) -> Vec<Row> {
    match pane {
        Pane::List => list_rows(milestones),
        Pane::Milestone(id) => milestone_rows(milestones, id),
        Pane::Board(id, board) => board_rows(milestones, id, board),
        Pane::Task(id, board, task) => task_rows(milestones, id, board, task),
    }
}

fn list_rows(milestones: &Milestones) -> Vec<Row> {
    let mut rows = Vec::new();
    match &milestones.list {
        None => rows.push(Row::plain(0, "missing", "the list of milestones is not read yet")),
        Some(Err(denial)) => rows.push(Row::labelled(0, "restricted", denied(denial))),
        Some(Ok(list)) => {
            rows.push(Row::heading("focus".to_owned()));
            if list.board_focuses.is_empty() {
                rows.push(Row::plain(2, "missing", "no board focus listed"));
            }
            rows.extend(list.board_focuses.iter().map(|entry| Row::plain(2, "board focus", board_focus(entry))));
            rows.push(Row::blank());
            if list.milestones.is_empty() {
                rows.push(Row::plain(0, "missing", "no milestones"));
            }
            for item in &list.milestones {
                let id = &item.milestone.id;
                rows.push(summary_row(&item.milestone).opening(Pane::Milestone(id.clone())));
                rows.push(Row::labelled(2, "overall", overall_readiness(&item.overall)));
                rows.extend(item.boards.iter().map(|board| Row::plain(2, "board", board_line(board))));
            }
            let more = if list.truncated { ", more on the next page" } else { "" };
            let shown = list.milestones.len();
            let total = list.total;
            rows.push(Row::plain(0, "as of", format!("{shown} of {total} milestones{more}, {}", as_of(list.as_of))));
        }
    }
    let read: Vec<&MilestoneId> = milestones.details.keys().filter(|id| milestones.item(id).is_none()).collect();
    for id in read {
        rows.push(Row::plain(0, "milestone", format!("{id}, read alone")).opening(Pane::Milestone(id.clone())));
    }
    rows
}

fn milestone_rows(milestones: &Milestones, id: &MilestoneId) -> Vec<Row> {
    let item = milestones.item(id);
    let detail = match milestones.details.get(id) {
        Some(Ok(detail)) => detail,
        Some(Err(denial)) => {
            let mut rows: Vec<Row> = item.map(|item| summary_row(&item.milestone)).into_iter().collect();
            rows.push(Row::labelled(2, "restricted", denied(denial)));
            return rows;
        }
        None => {
            let Some(item) = item else {
                return vec![Row::plain(0, "missing", format!("milestone {id} is not read yet"))];
            };
            let mut rows = vec![summary_row(&item.milestone), Row::plain(2, "missing", "its detail is not read yet")];
            rows.push(Row::labelled(2, "overall", overall_readiness(&item.overall)));
            rows.extend(item.boards.iter().map(|board| Row::plain(2, "board", board_line(board))));
            return rows;
        }
    };
    let header = &detail.milestone;
    let mut rows = vec![summary_row(&header.summary)];
    let scope = match detail.filter.task_scope {
        MilestoneTaskScope::Open => "tasks not closed",
        MilestoneTaskScope::All => "every task",
    };
    rows.push(Row::plain(2, "as of", format!("{} (record {}), {scope}", as_of(detail.as_of), detail.log_seq)));
    rows.push(Row::labelled(2, "overall", overall_readiness(&detail.overall)));
    rows.extend(counts(2, &detail.overall.counts));
    let targets: Vec<String> = detail.boards.iter().map(|b| release_target(&b.summary)).collect();
    let targets = if targets.is_empty() { "none".to_owned() } else { targets.join("; ") };
    rows.push(Row::labelled(2, "release targets", targets));
    let overall = &detail.overall;
    if overall.pending_disarms > 0 || overall.late_merge_warnings > 0 {
        let text = format!(
            "{} disarm(s) pending, {} late merge warning(s)",
            overall.pending_disarms, overall.late_merge_warnings
        );
        rows.push(Row::labelled(2, "removal watch", text).styled(Style::new().fg(style::WARNING)));
    }
    if header.post_completion_exposure {
        let text = "a removed task's pull request landed after completion";
        rows.push(Row::labelled(2, "post-completion exposure", text).styled(Style::new().fg(style::WARNING)));
    }
    for warning in &detail.post_completion_warnings {
        let text = format!("{} {} on board {}", warning.task, clean(&warning.pr_url), warning.board);
        let row = Row::labelled(2, "late merge", text);
        match &warning.resolution {
            None => rows.push(row.styled(Style::new().fg(style::WARNING))),
            Some(resolution) => {
                rows.push(row);
                rows.push(Row::plain(4, "late merge decided", late_merge_resolution(resolution)));
            }
        }
    }
    rows.push(Row::blank());
    rows.push(Row::heading("boards".to_owned()));
    if detail.boards.is_empty() {
        rows.push(Row::plain(2, "missing", "no board shown"));
    }
    for board in &detail.boards {
        let to = Pane::Board(id.clone(), board.summary.board.clone());
        rows.push(Row::plain(2, "board", board_line(&board.summary)).opening(to));
    }
    rows
}

fn board_rows(milestones: &Milestones, id: &MilestoneId, prefix: &BoardPrefix) -> Vec<Row> {
    let Some(board) = detail_board(milestones, id, prefix) else {
        return vec![Row::plain(0, "missing", format!("board {prefix} of milestone {id} is not read yet"))];
    };
    let summary = &board.summary;
    let mut rows = vec![Row::heading(format!("board {prefix} in {id}: {}", summary.participation.as_str()))];
    if !summary.readable {
        rows.push(Row::labelled(2, "restricted", format!("board {prefix} is not readable")));
        return rows;
    }
    rows.push(Row::labelled(2, "owner", summary.local_owner.as_ref().map_or_else(none, ToString::to_string)));
    rows.push(Row::labelled(2, "release version", summary.release_version.as_deref().map_or_else(none, clean)));
    rows.push(Row::labelled(2, "target", target(&summary.target)));
    rows.push(Row::labelled(2, "focus", focus(summary)));
    rows.push(Row::labelled(2, "candidate", summary.candidate.as_ref().map_or_else(none, candidate)));
    rows.push(readiness(summary));
    rows.extend(counts(2, &summary.counts));
    let scope = match board.tasks_scope {
        MilestoneTaskScope::Open => "tasks not closed",
        MilestoneTaskScope::All => "tasks",
    };
    let more = if board.tasks_truncated { ", more on the next page" } else { "" };
    let shown = board.tasks.len();
    rows.push(Row::labelled(2, "tasks", format!("{shown} of {} {scope}{more}", board.tasks_total)));
    for task in &board.tasks {
        let to = Pane::Task(id.clone(), prefix.clone(), task.id.clone());
        rows.push(Row::plain(4, "task", task_line(task)).opening(to));
        rows.extend(task_facts(6, task));
    }
    if !board.removal_records.is_empty() {
        rows.push(Row::labelled(2, "removals", board.removal_records.len().to_string()));
    }
    for record in &board.removal_records {
        let text =
            format!("{} removed by {} at {}: {}", record.task, record.by, time(record.at), clean(&record.reason));
        rows.push(Row::plain(4, "removals", text));
        let exposure = board.removal_exposures.iter().find(|e| e.removal_seq == record.removal_seq);
        if let Some(exposure) = exposure.filter(|e| !e.late_merges.is_empty()) {
            let text = format!("{} late merge(s) observed", exposure.late_merges.len());
            rows.push(Row::plain(6, "late merge", text).styled(Style::new().fg(style::WARNING)));
        }
    }
    rows
}

fn task_rows(milestones: &Milestones, id: &MilestoneId, prefix: &BoardPrefix, task: &TaskId) -> Vec<Row> {
    let found = detail_board(milestones, id, prefix).and_then(|b| b.tasks.iter().find(|t| t.id == *task));
    let mut rows = match found {
        None => vec![Row::plain(0, "missing", format!("task {task} of milestone {id} is not read yet"))],
        Some(view) => {
            let mut rows = vec![Row::plain(0, "task", task_line(view))];
            rows.push(Row::labelled(2, "assignee", view.assignee.as_ref().map_or_else(none, ToString::to_string)));
            let place = if view.in_original_commitment { "original commitment" } else { "added after activation" };
            let blocker = if view.is_blocker { ", a blocker" } else { "" };
            rows.push(Row::labelled(2, "commitment", format!("{place}{blocker}")));
            let exception = view
                .freeze_exception
                .as_ref()
                .map_or_else(none, |e| format!("granted by {} at {}: {}", e.by, time(e.at), clean(&e.reason)));
            rows.push(Row::labelled(2, "freeze exception", exception));
            if view.dispatch_rank.is_none() && view.focus_hold.is_none() {
                rows.push(Row::labelled(2, "due", "not ranked: live, closed or not ready"));
            }
            rows.extend(task_facts(2, view));
            if view.pending_reviews.is_empty() {
                rows.push(Row::labelled(2, "review", "none pending"));
            }
            if view.dependencies.is_empty() {
                rows.push(Row::labelled(2, "dependencies", "none"));
            }
            rows
        }
    };
    match milestones.why.get(task) {
        None => rows.push(Row::labelled(2, "why", "not read")),
        Some(Err(denial)) => rows.push(Row::labelled(2, "restricted", denied(denial))),
        Some(Ok(why)) => {
            let ready = if why.ready_reasons.is_empty() { "ready" } else { "not ready" };
            rows.push(Row::labelled(2, "why", format!("{ready}, {}", as_of(why.as_of))));
            rows.extend(why.ready_reasons.iter().map(|reason| Row::plain(4, "why", projected(reason))));
            if found.is_none() {
                rows.extend(why.focus_hold.iter().map(|hold| Row::labelled(4, "held", clean(&hold.to_string()))));
                rows.extend(why.dispatch_rank.map(|rank| Row::labelled(4, "due", rank_text(rank))));
                rows.extend(why.waiting_on_prereqs.iter().map(|b| Row::plain(4, "waits on", waits_on(b))));
            }
        }
    }
    rows
}

/// What a task row tells under it: its rank or hold, its result not landed, its reviews, prerequisites and
/// dependencies.
fn task_facts(indent: usize, task: &MilestoneTaskView) -> Vec<Row> {
    let mut rows = Vec::new();
    if let Some(rank) = task.dispatch_rank {
        rows.push(Row::labelled(indent, "due", rank_text(rank)));
    }
    if let Some(hold) = &task.focus_hold {
        rows.push(Row::labelled(indent, "held", clean(&hold.to_string())).styled(Style::new().fg(style::WARNING)));
    }
    if let Some(pr) = &task.unlanded_result_pr {
        rows.push(Row::labelled(indent, "result not landed", clean(pr)));
    }
    rows.extend(task.pending_reviews.iter().map(|review| Row::plain(indent, "review", pending_review(review))));
    rows.extend(task.waiting_on_prereqs.iter().map(|b| Row::plain(indent, "waits on", waits_on(b))));
    for dep in &task.dependencies {
        rows.push(Row::plain(indent, "dependencies", format!("{} {}", dep.kind.shown(), blocker(&dep.target))));
    }
    rows
}

fn detail_board<'a>(
    milestones: &'a Milestones,
    id: &MilestoneId,
    prefix: &BoardPrefix,
) -> Option<&'a MilestoneBoardSnapshot> {
    let detail = milestones.details.get(id)?.as_ref().ok()?;
    detail.boards.iter().find(|b| b.summary.board == *prefix)
}

fn summary_row(summary: &MilestoneSummary) -> Row {
    let mut text = format!("{} [{}] {}", summary.id, summary.phase, clean(&summary.name));
    let _ = write!(text, " · owner board {}", summary.owner_board);
    if summary.release_path {
        text.push_str(" · release path");
    }
    if let Some(at) = summary.frozen_at {
        let _ = write!(text, " · frozen {}", time(at));
    }
    Row { field: Some("milestone"), to: None, line: Line::styled(text, Style::new().add_modifier(Modifier::BOLD)) }
}

fn board_focus(entry: &BoardFocusEntry) -> String {
    if !entry.readable {
        return format!("{}: restricted (not readable)", entry.board);
    }
    let focus = match (&entry.active_focus, &entry.active_focus_name) {
        (Some(id), Some(name)) => format!("{id} ({})", clean(name)),
        (Some(id), None) => id.to_string(),
        (None, _) => "none".to_owned(),
    };
    format!("{}: {focus}, spillover {}, backlog {}", entry.board, on(entry.spillover), on(entry.backlog))
}

/// A board's part in a milestone on one line: participation, owner, release, focus, progress and readiness.
fn board_line(board: &MilestoneBoardSummary) -> String {
    let state = board.participation.as_str();
    if !board.readable {
        return format!("{}: {state}, restricted (not readable)", board.board);
    }
    let mut text = format!("{}: {state}", board.board);
    if let Some(owner) = &board.local_owner {
        let _ = write!(text, ", owner {owner}");
    }
    if let Some(version) = &board.release_version {
        let _ = write!(text, ", release {}", clean(version));
    }
    let status = focus_status(&board.focus.status);
    let ready = readiness_text(board);
    let _ = write!(text, ", {status}; {}; {ready}", progress(&board.counts));
    text
}

fn readiness(board: &MilestoneBoardSummary) -> Row {
    let row = Row::labelled(2, "readiness", readiness_text(board));
    if board.ready { row } else { row.styled(Style::new().fg(style::WARNING)) }
}

fn readiness_text(board: &MilestoneBoardSummary) -> String {
    clean(&board_readiness(board))
}

fn counts(indent: usize, c: &MilestoneCounts) -> Vec<Row> {
    let scope = format!(
        "{} committed at activation, {} added after; {} done ({} of the original), {} failed, {} open",
        c.original_committed,
        c.added_after_activation,
        c.completed_total,
        c.completed_from_original,
        c.failed_not_delivered,
        c.remaining_open
    );
    let left = format!(
        "{} removed and {} carried over of the original, {} removed and {} carried over of those added",
        c.removed_from_original, c.carried_over_from_original, c.removed_added, c.carried_over_added
    );
    let blockers = format!(
        "{} of {} done, {} failed, {} waiting on reviews or a result not landed; {} review(s) pending",
        c.blockers_done, c.blockers_total, c.blockers_failed, c.blockers_unlanded_or_review, c.pending_reviews
    );
    vec![
        Row::labelled(indent, "scope", scope),
        Row::labelled(indent, "left the scope", left),
        Row::labelled(indent, "blockers", blockers),
    ]
}

fn release_target(board: &MilestoneBoardSummary) -> String {
    if !board.readable {
        return format!("{} restricted", board.board);
    }
    let version = board.release_version.as_deref().map_or_else(none, clean);
    format!("{} {version} ({})", board.board, target(&board.target))
}

fn target(target: &EvidenceTarget) -> String {
    match target {
        EvidenceTarget::Candidate { version, commit } => format!("candidate {} at {}", clean(version), clean(commit)),
        EvidenceTarget::Branch { repo, branch, tip_sha, tip_as_of } => {
            let tip = match (tip_sha, tip_as_of) {
                (Some(sha), Some(at)) => format!("tip {} as of {}", clean(sha), time(*at)),
                (Some(sha), None) => format!("tip {}", clean(sha)),
                (None, _) => "tip not resolved".to_owned(),
            };
            format!("{} branch {}, {tip}", clean(repo), clean(branch))
        }
        EvidenceTarget::Unset => "unset".to_owned(),
    }
}

fn focus_status(status: &FocusStatus) -> String {
    match status {
        FocusStatus::Focused => "focused".to_owned(),
        FocusStatus::Pending { active_focus } => format!("pending (focused on {active_focus})"),
        FocusStatus::Unfocused => "unfocused".to_owned(),
    }
}

fn focus(board: &MilestoneBoardSummary) -> String {
    let focus = &board.focus;
    format!("{}, spillover {}, backlog {}", focus_status(&focus.status), on(focus.spillover), on(focus.backlog))
}

fn candidate(candidate: &CandidateView) -> String {
    let verified = if candidate.verified { "verified" } else { "not verified" };
    let signed = if candidate.signed_off { "signed off" } else { "not signed off" };
    let mut text = format!("{} at {}: {verified}, {signed}", clean(&candidate.version), clean(&candidate.commit));
    if let Some(void) = &candidate.invalidated {
        let _ = write!(text, "; voided by {} at {}: {}", void.by, time(void.at), clean(&void.reason));
    }
    text
}

fn task_line(task: &MilestoneTaskView) -> String {
    let kind = match task.kind.as_str() {
        "task" => String::new(),
        kind => format!("{kind} "),
    };
    let assignee = task.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
    let mut marks = Vec::new();
    if task.is_blocker {
        marks.push("blocker");
    }
    if !task.in_original_commitment {
        marks.push("added");
    }
    if task.freeze_exception.is_some() {
        marks.push("freeze exception");
    }
    let marks = if marks.is_empty() { String::new() } else { format!(" ({})", marks.join(", ")) };
    let (id, state, priority, title) = (&task.id, task.state.as_str(), task.priority, clean(&task.title));
    format!("{kind}{id} [{state}] P{priority} {assignee}{marks}: {title}")
}

fn late_merge_resolution(resolution: &LateMergeResolution) -> String {
    let action = match resolution.action {
        ants_proto::LateMergeAction::ScopeOnlyAck => "acknowledged, scope unchanged",
        ants_proto::LateMergeAction::CreateRevertTasks => "revert",
        ants_proto::LateMergeAction::CreateFeatureDisableTask => "disable the feature",
    };
    let (by, at, reason) = (&resolution.by, time(resolution.at), clean(&resolution.reason));
    format!("decided by {by} at {at}: {action}: {reason}")
}

fn pending_review(review: &PendingReviewRef) -> String {
    let assignee = review.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
    format!("review {} [{}] {assignee}: {}", review.id, review.state.as_str(), clean(&review.title))
}

fn blocker(blocker: &BlockerRef) -> String {
    match blocker {
        BlockerRef::Visible { task, state, .. } => format!("{task} [{}]", state.as_str()),
    }
}

fn waits_on(prereq: &BlockerRef) -> String {
    format!("waits on {}", blocker(prereq))
}

fn rank_text(rank: DispatchRank) -> &'static str {
    match rank {
        DispatchRank::P0 => "priority 0 first",
        DispatchRank::BlockerOrPrereq => "a blocker of the focus, or its prerequisite",
        DispatchRank::FocusedScope => "in the focus's scope",
        DispatchRank::Unfocused => "the board focuses on none",
        DispatchRank::Spillover => "spillover from another milestone",
        DispatchRank::Backlog => "backlog, in no milestone",
    }
}

fn projected(reason: &ProjectedNotReady) -> String {
    match reason {
        ProjectedNotReady::State { state } => format!("in state {}", state.as_str()),
        ProjectedNotReady::Stalled { misses, why } => {
            let why = why.as_deref().map_or_else(String::new, |w| format!(": {}", clean(w)));
            format!("stalled after {misses} missed attempt(s){why}")
        }
        ProjectedNotReady::Triage => "in triage".to_owned(),
        ProjectedNotReady::Deferred { until } => format!("deferred until {}", time(*until)),
        ProjectedNotReady::BlockedBy { blocker: b } => format!("blocked by {}", blocker(b)),
        ProjectedNotReady::MissingBlocker { task } => format!("blocked by {task}, not found"),
        ProjectedNotReady::OpenChild { child } => format!("child {} open", blocker(child)),
    }
}

fn denied(denial: &TaskReadDenial) -> String {
    format!("the keeper denied the read: {}", clean(&denial.to_string()))
}

fn clean(text: &str) -> String {
    one_line(text, MAX_TEXT)
}

fn none() -> String {
    "none".to_owned()
}

fn on(on: bool) -> &'static str {
    if on { "on" } else { "off" }
}

fn time(at: DateTime<Utc>) -> String {
    at.format("%Y-%m-%d %H:%MZ").to_string()
}

fn as_of(at: DateTime<Utc>) -> String {
    format!("as of {}", time(at))
}

/// The view: the panes drilled into, the list first, each with its row selected and how far it is scrolled.
#[derive(Debug)]
pub struct Page {
    panes: Vec<PaneState>,
}

impl Default for Page {
    fn default() -> Self {
        Self { panes: vec![PaneState::new(Pane::List)] }
    }
}

/// A pane drilled into: its openable row selected, the first row in view, and how many rows its last drawing had room
/// for (none drawn yet: every row).
#[derive(Debug)]
struct PaneState {
    pane: Pane,
    selection: Selection<Pane>,
    top: Cell<usize>,
    room: Cell<Option<usize>>,
}

/// The rows of a pane as keys and drawing see them: how many, where its openable rows are and what they open.
struct Laid {
    len: usize,
    at: Vec<usize>,
    keys: Vec<Pane>,
}

impl Laid {
    fn new(rows: &[Row]) -> Self {
        let (at, keys) = rows.iter().enumerate().filter_map(|(at, r)| Some((at, r.to.clone()?))).unzip();
        Self { len: rows.len(), at, keys }
    }
}

impl PaneState {
    fn new(pane: Pane) -> Self {
        Self { pane, selection: Selection::default(), top: Cell::new(0), room: Cell::new(None) }
    }

    fn room(&self) -> usize {
        self.room.get().unwrap_or(usize::MAX).max(1)
    }

    /// The first row in view, kept so the last row is at the bottom at most.
    fn top(&self, laid: &Laid) -> usize {
        let top = self.top.get().min(laid.len.saturating_sub(self.room()));
        self.top.set(top);
        top
    }

    fn in_view(&self, row: usize, top: usize) -> bool {
        row >= top && row - top < self.room()
    }

    /// The selected row's index among the openable ones, if it is in view.
    fn shown(&self, laid: &Laid) -> Option<usize> {
        if laid.keys.is_empty() {
            return None;
        }
        let at = self.selection.at(&laid.keys);
        self.in_view(laid.at[at], self.top(laid)).then_some(at)
    }

    /// Scroll to `top`; the selection, scrolled out of view, moves to the openable row in view nearest it, if any.
    fn scroll(&mut self, laid: &Laid, top: usize) {
        self.top.set(top);
        let top = self.top(laid);
        if laid.keys.is_empty() || self.shown(laid).is_some() {
            return;
        }
        let selected = laid.at[self.selection.at(&laid.keys)];
        let mut visible = (0..laid.keys.len()).filter(|&i| self.in_view(laid.at[i], top));
        let to = if selected < top { visible.next() } else { visible.last() };
        if let Some(to) = to {
            self.selection.select(&laid.keys, to);
        }
    }

    /// Move as `key` does: to the openable row next in view, else scroll a row, a page or to an end.
    fn step(&mut self, key: Key, laid: &Laid) {
        let top = self.top(laid);
        let last = laid.len.saturating_sub(self.room());
        let at = (!laid.keys.is_empty()).then(|| self.selection.at(&laid.keys));
        let page = self.room().min(PAGE);
        match key {
            Key::Down | Key::Char('j') => match at.map(|at| at + 1).filter(|&to| to < laid.keys.len()) {
                Some(to) if self.in_view(laid.at[to], top) => self.selection.select(&laid.keys, to),
                _ => self.scroll(laid, top + 1),
            },
            Key::Up | Key::Char('k') => match at.and_then(|at| at.checked_sub(1)) {
                Some(to) if self.in_view(laid.at[to], top) => self.selection.select(&laid.keys, to),
                _ => self.scroll(laid, top.saturating_sub(1)),
            },
            Key::PageDown if top < last => self.scroll(laid, top + page),
            Key::PageUp if top > 0 => self.scroll(laid, top.saturating_sub(page)),
            Key::PageDown | Key::PageUp => {
                self.selection.step(key, &laid.keys, Some(PAGE));
            }
            Key::Home => {
                self.selection.step(key, &laid.keys, None);
                self.top.set(0);
            }
            Key::End => {
                self.selection.step(key, &laid.keys, None);
                self.top.set(last);
            }
            _ => {}
        }
    }

    /// Draw with room for `room` rows: a pane opens at its first row; drawn with other room than before, the selected
    /// row is scrolled into view.
    fn fit(&self, laid: &Laid, room: usize) -> usize {
        let resized = self.room.replace(Some(room)).is_some_and(|before| before != room);
        let top = self.top(laid);
        if !resized || laid.keys.is_empty() {
            return top;
        }
        let row = laid.at[self.selection.drawn(&laid.keys)];
        let top = if row < top {
            row
        } else if row - top >= room {
            row + 1 - room
        } else {
            top
        };
        self.top.set(top);
        top
    }
}

impl Page {
    /// The pane shown.
    #[cfg(test)]
    pub fn pane(&self) -> &Pane {
        &self.shown().pane
    }

    fn shown(&self) -> &PaneState {
        self.panes.last().expect("the list pane is never left")
    }

    /// What the pane shown wants read besides the list: its milestone, and the task whose why it shows.
    pub fn wanted(&self) -> io::Wanted {
        match &self.shown().pane {
            Pane::List => io::Wanted::default(),
            Pane::Milestone(id) | Pane::Board(id, _) => io::Wanted { milestone: Some(id.clone()), task: None },
            Pane::Task(id, _, task) => io::Wanted { milestone: Some(id.clone()), task: Some(task.clone()) },
        }
    }

    /// The pane the selected row of the pane shown opens, if any and in view.
    pub fn selected(&self, data: &Data) -> Option<Pane> {
        let milestones = data.milestones.as_ref()?;
        let state = self.shown();
        let laid = Laid::new(&rows(milestones, &state.pane));
        state.shown(&laid).map(|at| laid.keys[at].clone())
    }

    /// Go back a pane: whether there was one to go back to.
    pub fn back(&mut self) -> bool {
        if self.panes.len() < 2 {
            return false;
        }
        self.panes.pop();
        true
    }

    pub fn key(&mut self, key: Key, data: &Data) -> Option<To> {
        let Some(milestones) = data.milestones.as_ref() else {
            return Some(To::Refused("no milestones read yet".to_owned()));
        };
        match key {
            Key::Enter | Key::Right => {
                let to = self.selected(data)?;
                self.panes.push(PaneState::new(to));
            }
            Key::Left => {
                self.back();
            }
            _ => {
                let state = self.panes.last_mut()?;
                let laid = Laid::new(&rows(milestones, &state.pane));
                state.step(key, &laid);
            }
        }
        None
    }

    pub fn draw(&self, frame: &mut Frame, area: Rect, model: &Model, focused: bool) {
        let state = self.shown();
        let title = match &state.pane {
            Pane::List => " milestones ".to_owned(),
            Pane::Milestone(id) => format!(" milestone {id} "),
            Pane::Board(id, board) => format!(" board {board} · {id} "),
            Pane::Task(id, _, task) => format!(" task {task} · {id} "),
        };
        let keys = Line::styled(" Enter/→ open · ←/Esc back ", style::dim()).right_aligned();
        let mut block = style::block(title, focused).title_bottom(keys);
        let Some(milestones) = model.data.milestones.as_ref() else {
            let line = Line::styled("no milestones read yet", style::dim());
            return frame.render_widget(Paragraph::new(line).block(block), area);
        };
        if let Some(failed) = milestones.not_updated(&self.wanted()) {
            let text = format!(" not updated: {} ", clean(failed));
            block = block.title(Line::styled(text, Style::new().fg(style::WARNING)).right_aligned());
        }
        let rows = rows(milestones, &state.pane);
        let laid = Laid::new(&rows);
        let room = usize::from(area.height.saturating_sub(2)).max(1);
        let top = state.fit(&laid, room);
        let selected = state.shown(&laid).map(|at| laid.at[at]);
        if laid.len > room {
            let shown = format!(" rows {}–{} of {} ", top + 1, (top + room).min(laid.len), laid.len);
            block = block.title_bottom(Line::styled(shown, style::dim()).left_aligned());
        }
        let width = usize::from(area.width.saturating_sub(2));
        let lines: Vec<Line<'static>> = rows
            .into_iter()
            .enumerate()
            .map(|(row, r)| {
                let line = style::clip(r.line, width);
                if Some(row) == selected { line.patch_style(style::highlight(focused)) } else { line }
            })
            .collect();
        let top = u16::try_from(top).unwrap_or(u16::MAX);
        frame.render_widget(Paragraph::new(lines).block(block).scroll((top, 0)), area);
    }
}

/// The milestones as the nav shows them under Work: how many are listed.
pub fn nav_line(data: &Data) -> Line<'static> {
    let count = data.milestones.as_ref().map_or(0, |m| m.ids().len());
    let mut line = Line::raw("  milestones");
    if count > 0 {
        line.push_span(ratatui::text::Span::styled(format!(" {count}"), style::dim()));
    }
    line
}

pub mod render;
#[cfg(test)]
mod tests;
