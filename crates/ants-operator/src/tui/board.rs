//! A task board's view, under Work in the nav: the board as `ants board show` prints it ([`BoardView`]), its triage,
//! its pause and its stalled tasks among it, read every while ([`super::reads`]). A task in hand is marked when an open
//! question to the human is on its threads: one in the human's own inbox that no answer was read to or is being sent
//! to. A task's line is selected: Enter shows
//! the task (`/task show`), `a` writes `/task assign`, `i` writes `/task supply-input` for an input wait, `r`
//! opens the thread of a person or input wait, either on this human or on anyone of a board it owns, `c` writes `/task create`, and `p` writes `/board pause` or `/board resume`.
//! Home's line ([`home_line`]) tells the tasks assigned to the
//! human, and what is wrong on the boards it owns: stalled tasks, a board running empty, a paused board.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use ants_client::questions::Open;
use ants_proto::{
    Assignee, Board, BoardPrefix, ColonyEntry, Task, TaskDue, TaskId, TaskSet, TaskState, TeamDirectory, UserId, Wait,
    WaitKind,
};
use chrono::{DateTime, Utc};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;

use super::exec::{Ctx, Done, Job};
use super::model::{Action, Data, Key, Model, To};
use super::select::{PAGE, Selection};
use super::style;
use crate::cmd::board::BoardCommand;
use crate::cmd::milestone::MilestoneCommand;
use crate::cmd::task::TaskCommand;
use crate::tasks::board::BoardView;

/// `/task`: `command` run as `ants task` does, what it prints on the status line, in the pager when more than two
/// lines; the boards read again after.
pub(super) async fn task(ctx: &Ctx, command: TaskCommand) -> anyhow::Result<Done> {
    let nats = ctx.reach.nats()?;
    let lines = Box::pin(crate::cmd::task::exec(&nats, command)).await?;
    Ok(Done { boards: true, ..super::assistant::said(lines, "ants task") })
}

/// `/milestone`: `command` run as `ants milestone` does, as [`task`] runs `ants task`. A refusal shows as the CLI
/// prints it, in the pager when more than two lines; a removal whose preview changed is not asked again, its new
/// preview showing with the new digest to approve.
pub(super) async fn milestone(ctx: &Ctx, command: MilestoneCommand) -> anyhow::Result<Done> {
    let nats = ctx.reach.nats()?;
    let args = crate::cmd::milestone::MilestoneArgs { command, json: false };
    match Box::pin(crate::cmd::milestone::exec(&nats, args, |_| None)).await {
        Ok(lines) => Ok(Done { boards: true, ..super::assistant::said(lines, "ants milestone") }),
        Err(e) => match e.downcast::<crate::cmd::milestone::Refused>() {
            Ok(refused) if refused.text.lines().count() > 2 => {
                let first = refused.text.lines().next().unwrap_or_default();
                let line = format!("refused: {first} · the pager shows all ants milestone printed");
                Ok(Done { line, page: Some(refused.text), ..Done::default() })
            }
            Ok(refused) => Err(anyhow::anyhow!(refused.text.replace('\n', " · "))),
            Err(e) => Err(e),
        },
    }
}

/// `/board`: `command` run as `ants board` does, as [`task`] runs `ants task`.
pub(super) async fn board(ctx: &Ctx, command: BoardCommand) -> anyhow::Result<Done> {
    let nats = ctx.reach.nats()?;
    let lines = Box::pin(crate::cmd::board::exec(&nats, command)).await?;
    Ok(Done { boards: true, ..super::assistant::said(lines, "ants board") })
}

/// The boards and their tasks, as read.
#[derive(Debug, Clone, Default)]
pub struct Boards {
    pub boards: Vec<Board>,
    pub set: TaskSet,
    pub queue: Vec<TaskDue>,
    nav: BTreeMap<BoardPrefix, NavSummary>,
}

impl Boards {
    pub fn new(boards: Vec<Board>, set: TaskSet, queue: Vec<TaskDue>) -> Self {
        Self { boards, set, queue, nav: BTreeMap::new() }
    }

    /// Refresh the nav when the model takes board data, without asking for readiness across the colony.
    pub fn refresh_nav(&mut self) {
        self.nav = self.boards.iter().map(|board| (board.prefix.clone(), NavSummary::default())).collect();
        for task in self.set.tasks().filter(|task| !task.state.is_closed()) {
            if let Some(summary) = self.nav.get_mut(&task.id.board()) {
                summary.open += 1;
                summary.stalled += usize::from(task.state == TaskState::Stalled);
                summary.triage += usize::from(task.in_triage());
            }
        }
    }

    pub fn board(&self, prefix: &BoardPrefix) -> Option<&Board> {
        self.boards.iter().find(|b| b.prefix == *prefix)
    }

    /// The view of the board `prefix` at `now`, its members those of `directory`, a task in hand marked that has one
    /// of the questions `asked` open on its threads, and each member's cap from the `colony`'s entries, as
    /// `ants board show` marks them.
    pub fn view(
        &self,
        prefix: &BoardPrefix,
        directory: &TeamDirectory,
        asked: &[Open],
        colony: &[ColonyEntry],
        now: DateTime<Utc>,
    ) -> Option<BoardView> {
        let view = BoardView::of(self.board(prefix)?, &self.set, directory, now);
        Some(
            view.with_questions(&self.set, asked)
                .with_queue(&self.queue)
                .with_caps(colony, now)
                .with_resumes(&self.set, colony, now),
        )
    }
}

/// The nav's counts, independent of time and of the directory: open tasks include active, waiting, stalled and
/// deferred ones; only open tasks of untrusted origin still in triage count there. Read once for all boards.
#[derive(Debug, Clone, Copy, Default)]
struct NavSummary {
    open: usize,
    stalled: usize,
    triage: usize,
}

#[derive(Debug)]
pub struct Page {
    pub prefix: BoardPrefix,
    /// The task line selected, by task.
    selected: Selection<TaskId>,
}

impl Page {
    pub fn new(prefix: BoardPrefix) -> Self {
        Self { prefix, selected: Selection::default() }
    }

    /// The questions are not cached with the board read: they come from the threads' facts and the answers being sent,
    /// which change between board reads, and a question answered in the chat must drop its mark at once. They are
    /// found by walking the threads' facts, which hold only the questions still unanswered.
    fn view(&self, data: &Data, now: DateTime<Utc>) -> Option<BoardView> {
        let none = TeamDirectory::default();
        let asked = ants_client::home::open_questions(data);
        data.boards.as_ref()?.view(&self.prefix, data.teams.as_ref().unwrap_or(&none), &asked, &data.live.colony, now)
    }

    /// The tasks of the view's lines, in order, each once.
    fn ids(lines: &[(Option<TaskId>, String)]) -> Vec<TaskId> {
        let mut ids: Vec<TaskId> = Vec::new();
        for id in lines.iter().filter_map(|(id, _)| id.as_ref()) {
            if !ids.contains(id) {
                ids.push(id.clone());
            }
        }
        ids
    }

    fn selected(&self, data: &Data, now: DateTime<Utc>) -> Option<TaskId> {
        let ids = Self::ids(&self.view(data, now)?.lines(now));
        ids.get(self.selected.at(&ids)).cloned()
    }

    fn selected_task<'a>(&self, data: &'a Data, now: DateTime<Utc>) -> Option<&'a Task> {
        data.boards.as_ref()?.set.get(&self.selected(data, now)?)
    }

    /// The wait of `task` the human answers: one naming the human, or any on the board the human owns.
    fn answerable<'a>(&self, task: &'a Task, data: &Data, now: DateTime<Utc>) -> Option<&'a Wait> {
        let me = data.me();
        let owner = data.boards.as_ref().and_then(|b| b.board(&self.prefix)).is_some_and(|b| b.owner == *me);
        waits_on_human(task, me, owner, now)
    }

    pub fn key(&mut self, key: Key, data: &Data, now: DateTime<Utc>) -> Option<To> {
        let prefix = &self.prefix;
        let Some(view) = self.view(data, now) else {
            return Some(To::Refused(format!("board {prefix} is not read yet")));
        };
        match key {
            Key::Enter => {
                let id = self.selected(data, now)?;
                Some(To::Do(Action::Run(Job::Task(TaskCommand::Show { id, json: false }), String::new())))
            }
            Key::Char('a') => {
                let Some(id) = self.selected(data, now) else {
                    return Some(To::Refused(format!("no task of board {prefix} selected")));
                };
                Some(To::Bar(format!("/task assign {id} ")))
            }
            Key::Char('r') => {
                let task = self.selected_task(data, now)?;
                let Some(wait) = self.answerable(task, data, now) else {
                    return Some(To::Refused(format!("task {} has no reply or input wait for {}", task.id, data.me())));
                };
                let thread = task.live_attempt()?.thread.clone();
                if wait.kind == WaitKind::Person { Some(To::Reply(thread)) } else { Some(To::Thread(thread)) }
            }
            Key::Char('i') => {
                let task = self.selected_task(data, now)?;
                let revision = self.answerable(task, data, now).and_then(|wait| wait.revision);
                let Some(revision) = revision else {
                    return Some(To::Refused(format!("task {} has no input wait for {}", task.id, data.me())));
                };
                Some(To::Bar(format!("/task supply-input {} --wait-revision {revision} ", task.id)))
            }
            Key::Char('c') => Some(To::Bar(format!("/task create --board {prefix} "))),
            Key::Char('p') => {
                let verb = if view.board.paused.is_some() { "resume" } else { "pause" };
                Some(To::Bar(format!("/board {verb} {prefix}")))
            }
            _ => {
                let ids = Self::ids(&view.lines(now));
                self.selected.step(key, &ids, Some(PAGE));
                None
            }
        }
    }

    pub fn draw(&self, frame: &mut Frame, area: Rect, model: &Model, now: DateTime<Utc>, focused: bool) {
        let data = &model.data;
        let prefix = &self.prefix;
        let Some(view) = self.view(data, now) else {
            let text = if data.boards.is_some() { format!("no board {prefix}") } else { "not read yet".to_owned() };
            let block = style::block(format!(" board {prefix} "), focused);
            return frame.render_widget(Paragraph::new(Line::styled(text, style::dim())).block(block), area);
        };
        let lines = view.lines(now);
        let ids = Self::ids(&lines);
        let selected = ids.get(self.selected.drawn(&ids)).cloned();
        let width = usize::from(area.width.saturating_sub(2));
        // The row of the selected task's first line, once drawn.
        let mut at = None;
        let mut section = "";
        let shown: Vec<Line<'static>> = lines
            .into_iter()
            .enumerate()
            .map(|(row, (id, text))| {
                if !text.starts_with(' ') {
                    section = ["stalled", "triage"].into_iter().find(|s| text.starts_with(s)).unwrap_or_default();
                }
                let line = style::clip(styled(text, section), width);
                if at.is_none() && id.is_some() && id == selected {
                    at = Some(row);
                    return line.patch_style(style::highlight(focused));
                }
                line
            })
            .collect();
        let at = at.unwrap_or_default();
        let task = selected.as_ref().and_then(|id| data.boards.as_ref()?.set.get(id));
        let wait = task.and_then(|task| self.answerable(task, data, now));
        let actions = match wait.map(|w| w.kind) {
            Some(WaitKind::Person) => " · r reply on task",
            Some(WaitKind::Input) => " · r open task thread · i supply input",
            _ => "",
        };
        let keys = Line::styled(format!(" Enter show · a assign · c create · p (un)pause{actions} "), style::dim())
            .right_aligned();
        let paused = if view.board.paused.is_some() { " · paused" } else { "" };
        let block = style::block(format!(" board {prefix}{paused} "), focused).title_bottom(keys);
        let room = usize::from(area.height.saturating_sub(2)).max(1);
        let top = u16::try_from((at + 1).saturating_sub(room)).unwrap_or(u16::MAX);
        frame.render_widget(Paragraph::new(shown).block(block).scroll((top, 0)), area);
    }
}

/// The armed person or input wait of `task`'s live attempt that `human` answers: one naming `human`, or any when
/// `owner`, the human owning the task's board.
fn waits_on_human<'a>(task: &'a Task, human: &UserId, owner: bool, now: DateTime<Utc>) -> Option<&'a Wait> {
    let fence = task.live_attempt()?.fence;
    task.wait.as_ref().filter(|wait| {
        matches!(wait.kind, WaitKind::Person | WaitKind::Input)
            && wait.fence == fence
            && wait.is_armed()
            && now < wait.deadline
            && (owner || wait.on.as_deref() == Some(human.as_str()))
    })
}

/// A line of the view: a heading bold, a stalled task's row and the pause in the colour of an error, a triage row in
/// that of a warning.
fn styled(text: String, section: &str) -> Line<'static> {
    if !text.starts_with(' ') {
        return Line::styled(text, Style::new().add_modifier(Modifier::BOLD));
    }
    if text.starts_with("  paused by ") {
        return Line::styled(text, Style::new().fg(style::WARNING));
    }
    match section {
        "stalled" => Line::styled(text, Style::new().fg(style::ERROR)),
        "triage" => Line::styled(text, Style::new().fg(style::WARNING)),
        _ => Line::raw(text),
    }
}

/// A board as the nav shows it, under Work: its prefix, how many tasks are open, and whether it is paused, its stalled
/// tasks and its triage.
pub fn nav_line(data: &Data, prefix: &BoardPrefix, _now: DateTime<Utc>) -> Line<'static> {
    let mut spans = vec![Span::raw(format!("  board {prefix}"))];
    let Some(boards) = &data.boards else { return Line::from(spans) };
    let summary = boards.nav.get(prefix).copied().unwrap_or_default();
    if summary.open > 0 {
        spans.push(Span::styled(format!(" {}", summary.open), style::dim()));
    }
    if boards.board(prefix).is_some_and(|b| b.paused.is_some()) {
        spans.push(Span::styled(" ‖ paused", Style::new().fg(style::WARNING)));
    }
    if summary.stalled > 0 {
        spans.push(Span::styled(format!(" {} stalled", summary.stalled), Style::new().fg(style::ERROR)));
    }
    if summary.triage > 0 {
        spans.push(Span::styled(format!(" {} triage", summary.triage), Style::new().fg(style::WARNING)));
    }
    Line::from(spans)
}

/// What the boards hold for the human, as home's line tells it: the open tasks assigned to it, and on the boards it
/// owns the stalled tasks, the boards running empty and those paused; None when there is none of it.
pub fn home_line(data: &Data, now: DateTime<Utc>) -> Option<Line<'static>> {
    let boards = data.boards.as_ref()?;
    let me = data.me();
    let mut said = Vec::new();
    let assigned: Vec<&str> = boards
        .set
        .tasks()
        .filter(|t| !t.state.is_closed() && matches!(&t.assignee, Some(Assignee::Human { human }) if human == me))
        .map(|t| t.id.as_str())
        .collect();
    if !assigned.is_empty() {
        said.push(format!("{} assigned to {me} ({})", tasks(assigned.len()), listed(&assigned)));
    }
    let none = TeamDirectory::default();
    let directory = data.teams.as_ref().unwrap_or(&none);
    for board in boards.boards.iter().filter(|b| b.owner == *me) {
        let view = BoardView::of(board, &boards.set, directory, now)
            .with_queue(&boards.queue)
            .with_caps(&data.live.colony, now);
        let mut wrong = Vec::new();
        if !view.stalled.is_empty() {
            let ids: Vec<&str> = view.stalled.iter().map(|b| b.task.as_str()).collect();
            wrong.push(format!("{} stalled ({})", ids.len(), listed(&ids)));
        }
        if view.running_empty() {
            wrong.push(format!("running empty, {} ready for {} idle", view.ready(), view.idle.len()));
        }
        if board.paused.is_some() {
            wrong.push("paused".to_owned());
        }
        if !wrong.is_empty() {
            said.push(format!("board {}: {}", board.prefix, wrong.join(", ")));
        }
    }
    if said.is_empty() {
        return None;
    }
    let text = format!("tasks: {} · the boards under Work show each", said.join(" · "));
    Some(Line::styled(text, Style::new().fg(style::WARNING)))
}

fn tasks(n: usize) -> String {
    format!("{n} {}", if n == 1 { "task" } else { "tasks" })
}

/// The first three of `ids`, the rest counted.
fn listed(ids: &[&str]) -> String {
    let mut text = ids.iter().take(3).copied().collect::<Vec<_>>().join(", ");
    if ids.len() > 3 {
        let _ = write!(text, " and {} more", ids.len() - 3);
    }
    text
}

#[cfg(test)]
mod tests;
