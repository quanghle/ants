//! The ant view: one ant at a glance, as `ants ant show` prints it (`crate::ants::ant`). Above, in a box as high as its
//! avatar head whose two columns scroll apart (`Column`), where and how it runs, as its colony entry tells, beside
//! what holds it back, its move to another machine in progress (as `ants ant moves` lists it), what it does now on
//! each thread (as `ants watch ANT` follows it) and what it spent that UTC day; below, one pane at a time ([`Pane`]):
//! its threads, the messages waiting for it, which `Io` asks its daemon for every while (as `ants queue` does), its
//! memories ([`super::memories`]), its MCP servers ([`super::mcp`]), or its settings and the admin orders to it
//! ([`settings`]).

use ants_proto::{ColonyEntry, ThreadId, UserId, Uuid};
use chrono::{DateTime, Utc};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Cell, Paragraph, Row, Table, TableState, Wrap};

use super::armed;
use super::cards::Spent;
use super::exec::Job;
use super::markdown;
use super::mcp;
use super::memories;
use super::model::{Action, Data, Key, Model, To};
use super::select::{PAGE, Selection};
use super::settings;
use super::style;
use super::work::{self, Filter};
use crate::orders::moves::{self, Move};
use crate::queue::{self, Waiting};
use crate::text::{ago, short, since};

/// What the reads of the shown ant's queue and move brought.
pub enum Event {
    Queue(UserId, Queue),
    /// Its move to another machine in progress, if any.
    Move(UserId, anyhow::Result<Option<Box<Move>>>),
}

impl Event {
    pub fn ant(&self) -> &UserId {
        match self {
            Self::Queue(ant, _) | Self::Move(ant, _) => ant,
        }
    }
}

/// What the lower part of the view shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pane {
    /// The threads the ant is on, as work lists them.
    Threads,
    /// The messages waiting for the ant.
    Queue,
    /// The ant's core and harness memories, read-only.
    Memories,
    /// The MCP servers of its harness, and their sign-in.
    Mcp,
    /// Its settings, and the admin orders to it.
    Settings,
}

impl Pane {
    pub const ALL: [Self; 5] = [Self::Threads, Self::Queue, Self::Memories, Self::Mcp, Self::Settings];

    fn label(self) -> &'static str {
        match self {
            Self::Threads => "threads",
            Self::Queue => "queue",
            Self::Memories => "memories",
            Self::Mcp => "mcp",
            Self::Settings => "settings",
        }
    }

    /// The pane of `panes` `by` panes on, round.
    fn moved(self, panes: &[Self], by: isize) -> Self {
        let at = panes.iter().position(|p| *p == self).unwrap_or(0);
        let len = panes.len().cast_signed();
        panes[(at.cast_signed() + by).rem_euclid(len).cast_unsigned()]
    }
}

/// A column of the box atop the view: `\` switches the one `[` and `]` scroll.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Column {
    /// Where and how the ant runs.
    About,
    /// What holds it back, its move in progress, what it does now and what it spent.
    Now,
}

/// The messages waiting for the ant, as last asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Queue {
    Asking,
    /// No daemon serving the ant answered.
    Unanswered,
    Failed(String),
    /// The messages listed, and how many more wait in the stream unlisted.
    Read(Vec<Waiting>, usize),
}

#[derive(Debug)]
pub struct Page {
    pub ant: UserId,
    pub pane: Pane,
    threads: work::Page,
    /// The selected message of the queue, kept as messages come and go.
    message: Selection<Uuid>,
    pub queue: Queue,
    /// Its move to another machine in progress, if any, as last read.
    moving: Option<Box<Move>>,
    pub memories: memories::Page,
    pub mcp: Box<mcp::Page>,
    pub settings: settings::Pane,
    /// What `r` or `p` asked for, which a `y` next confirms.
    armed: armed::Armed<Armed>,
    /// The column of the box atop `[` and `]` scroll.
    column: Column,
    /// How far each column of the box is scrolled, about first, kept within what was last drawn.
    scrolled: std::cell::Cell<[usize; 2]>,
    /// How far each column of the box could scroll when last drawn.
    scrollable: std::cell::Cell<[usize; 2]>,
}

/// What a key on the ant view asked for, which `y` confirms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Armed {
    /// Restarting its harnesses, `r`; `!` confirms it too, at once.
    Restart,
    /// Pausing it, `p`: true to pause, false to resume.
    Pause(bool),
}

impl Page {
    pub fn mouse_scroll(&self, column: usize, by: isize) {
        let mut scrolled = self.scrolled.get();
        scrolled[column] = scrolled[column].saturating_add_signed(by).min(self.scrollable.get()[column]);
        self.scrolled.set(scrolled);
    }

    pub const ARMED_KEYS: &str = "y restart the ant's harnesses after their prompts · ! restart now, \
         cancelling the prompts · any other key keeps them";
    const PAUSE_KEYS: &str = "y pause the ant · any other key keeps it working";
    const RESUME_KEYS: &str = "y resume the ant · any other key keeps it paused";

    pub fn new(ant: UserId) -> Self {
        let threads = work::Page::new(Filter { user: Some(ant.clone()), ..Filter::default() });
        let (message, queue, memories) = (Selection::default(), Queue::Asking, memories::Page::new());
        let settings = settings::Pane::default();
        let mcp = Box::new(mcp::Page::new());
        Self {
            ant,
            pane: Pane::Threads,
            threads,
            message,
            queue,
            moving: None,
            memories,
            mcp,
            settings,
            armed: armed::Armed::default(),
            column: Column::About,
            scrolled: std::cell::Cell::new([0; 2]),
            scrollable: std::cell::Cell::new([0; 2]),
        }
    }

    /// Drop the confirmation asked for, if any: whether there was one.
    pub fn disarm(&mut self) -> bool {
        self.armed.disarm()
    }

    /// The keys of the restart `r` or the pause `p` asked to confirm, while it waits, else of what is being written
    /// in the pane.
    pub fn prompt(&self) -> Option<&'static str> {
        match self.pane {
            _ if self.armed() == Some(Armed::Restart) => Some(Self::ARMED_KEYS),
            _ if self.armed() == Some(Armed::Pause(true)) => Some(Self::PAUSE_KEYS),
            _ if self.armed() == Some(Armed::Pause(false)) => Some(Self::RESUME_KEYS),
            Pane::Mcp => self.mcp.prompt(),
            Pane::Settings => self.settings.prompt(),
            Pane::Threads | Pane::Queue | Pane::Memories => None,
        }
    }

    /// What `r` or `p` asked for, which `y` then confirms.
    pub fn armed(&self) -> Option<Armed> {
        self.armed.get().copied()
    }

    /// Read again the memories, MCP servers and settings read so far: what `R` does besides reading everything else.
    pub fn reread(&mut self) {
        self.memories.reread();
        self.mcp.reread();
        self.settings.reading = None;
    }

    /// Take `key` into the change of a setting, or the MCP sign-in address, being written, if one is.
    pub fn write(&mut self, key: Key) -> Option<Option<super::model::Action>> {
        match self.pane {
            Pane::Settings => self.settings.write(key, &self.ant),
            Pane::Mcp => self.mcp.write(key),
            _ => None,
        }
    }

    /// Take in what a read of its queue or move brought; a move that could not be read stays as last read.
    pub fn take(&mut self, event: &Event) {
        match event {
            Event::Queue(_, queue) => self.queue = queue.clone(),
            Event::Move(_, Ok(moving)) => self.moving.clone_from(moving),
            Event::Move(ant, Err(e)) => tracing::debug!(%ant, "reading the ant's move: {e:#}"),
        }
    }

    fn waiting(&self) -> &[Waiting] {
        match &self.queue {
            Queue::Read(waiting, _) => waiting,
            _ => &[],
        }
    }

    fn messages(&self) -> Vec<Uuid> {
        self.waiting().iter().map(|m| m.id).collect()
    }

    /// The thread selected: on the threads pane, the selected one; on the queue's, the selected message's.
    pub fn thread(&self, data: &Data) -> Option<ThreadId> {
        match self.pane {
            Pane::Threads => self.threads.thread(data),
            Pane::Queue => self.waiting().get(self.message.at(&self.messages())).map(|m| m.thread_id.clone()),
            Pane::Memories | Pane::Mcp | Pane::Settings => None,
        }
    }

    pub fn key(&mut self, key: Key, data: &Data, now: DateTime<Utc>) -> Option<To> {
        match (key, self.armed.take()) {
            (Key::Char('r'), _) => {
                self.armed.arm(Some(Armed::Restart));
                return None;
            }
            (Key::Char('p'), _) => {
                let paused = data.live.colony.iter().any(|e| e.ant == self.ant && e.paused.is_some());
                self.armed.arm(Some(Armed::Pause(!paused)));
                return None;
            }
            (Key::Char(c @ ('y' | '!')), Some(Armed::Restart)) => {
                let job = Job::Restart { ant: self.ant.clone(), now: c == '!' };
                return Some(To::Do(Action::Run(job, String::new())));
            }
            (Key::Char('y'), Some(Armed::Pause(paused))) => {
                let (ant, verb) = (self.ant.clone(), if paused { "pause" } else { "resume" });
                let job = Job::Pause { ant, paused };
                return Some(To::Do(Action::Run(job, format!("{verb} {}", self.ant))));
            }
            _ => {}
        }
        match key {
            Key::Left | Key::Right => {
                self.pane = self.pane.moved(&self.panes(data), if key == Key::Left { -1 } else { 1 });
                match self.pane {
                    Pane::Memories => self.memories.shown(),
                    Pane::Mcp => self.mcp.shown(),
                    _ => {}
                }
                return None;
            }
            Key::Char('\\') => {
                self.column = if self.column == Column::About { Column::Now } else { Column::About };
                return None;
            }
            Key::Char(c @ ('[' | ']')) => {
                let (mut scrolled, at) = (self.scrolled.get(), self.column as usize);
                scrolled[at] = if c == '[' {
                    scrolled[at].saturating_sub(1)
                } else {
                    (scrolled[at] + 1).min(self.scrollable.get()[at])
                };
                self.scrolled.set(scrolled);
                return None;
            }
            Key::Char('w') => return Some(To::Work(Filter { user: Some(self.ant.clone()), ..Filter::default() })),
            Key::Char('a') => return Some(To::Bar(format!("@{} ", self.ant))),
            Key::Char('c') => return Some(To::Credentials),
            Key::Char('C') => return Some(To::Bar(format!("/clone {} ", self.ant))),
            Key::Char('M') => return Some(To::Bar(format!("/move {} ", self.ant))),
            Key::Char('X') => return Some(To::Bar(format!("/retire {}", self.ant))),
            _ => {}
        }
        match self.pane {
            Pane::Threads => return self.threads.key(key, data, now),
            Pane::Settings => {
                self.settings.key(key);
                return None;
            }
            Pane::Memories => {
                self.memories.key(key);
                return None;
            }
            Pane::Mcp => return self.mcp.key(key).map(To::Do),
            Pane::Queue => {}
        }
        let messages = self.messages();
        let at = self.message.at(&messages);
        match key {
            Key::Enter => return self.waiting().get(at).map(|m| To::Thread(m.thread_id.clone())),
            _ => _ = self.message.step(key, &messages, Some(PAGE)),
        }
        None
    }

    pub fn draw(&self, frame: &mut Frame, area: Rect, model: &Model, now: DateTime<Utc>, focused: bool) {
        let (data, mouse) = (&model.data, &model.ui.mouse);
        let entry = data.live.colony.iter().find(|e| e.ant == self.ant);
        let (mark, color) = super::nav::ant_marker(data, &self.ant, now);
        let head = data.looks.head(&self.ant);
        let head_width = head.iter().flatten().map(Line::width).max().map_or(0, |w| w + 2);
        let head_width = u16::try_from(head_width).unwrap_or(u16::MAX);
        let columns = Layout::horizontal([Constraint::Length(head_width), Constraint::Fill(1), Constraint::Fill(1)]);
        let inner = |r: Rect| (usize::from(r.width.saturating_sub(2)), usize::from(r.height.saturating_sub(2)));
        let [_, _, right] = columns.areas(area);
        let status = style::wrapped(status(&self.ant, entry, self.moving.as_deref(), data, now), inner(right).0);
        let rows = entry.map_or(status.len(), |e| crate::ant::ant_about(e, now).len());
        let tall = u16::try_from(head.as_ref().map_or(rows, Vec::len) + 2).unwrap_or(u16::MAX);
        let [top, tabs, pane] =
            Layout::vertical([Constraint::Max(tall.min(area.height / 2)), Constraint::Length(1), Constraint::Min(3)])
                .areas(area);
        let [face, left, right] = columns.areas(top);
        let moved = data.looks.identity(&self.ant).and_then(|i| i.moved.as_ref());
        let awaiting = super::nav::awaiting(data, &self.ant, now);
        let state = if awaiting && moved.is_none() {
            super::nav::AWAITING.to_owned()
        } else {
            crate::ant::state(entry, moved, now)
        };
        let title = match head {
            Some(head) => {
                frame.render_widget(Paragraph::new(head).block(style::block(String::new(), false)), face);
                format!(" {mark} {} · {} ", self.ant, state)
            }
            None => format!(" {mark} {} {} · {} ", data.looks.face(&self.ant).content, self.ant, state),
        };

        let (width, height) = inner(left);
        let block = style::block(title, focused && self.column == Column::About).title_style(Style::new().fg(color));
        frame.render_widget(self.scroll(Column::About, about(entry, now, width, awaiting), height, block), left);
        mouse.add(left, super::mouse::Target::AntColumn(0));
        let block = style::block(" now ".to_owned(), focused && self.column == Column::Now);
        frame.render_widget(self.scroll(Column::Now, status, height, block), right);
        mouse.add(right, super::mouse::Target::AntColumn(1));
        let threads = self.threads.rows(data).len();
        let mut spans = vec![Span::raw(" ")];
        let mut x = tabs.x + 1;
        for pane in self.panes(data) {
            let count = match pane {
                Pane::Threads => threads.to_string(),
                Pane::Queue => self.queued(),
                Pane::Memories => self.memories.count(),
                Pane::Mcp => self.mcp.count(),
                Pane::Settings => self.settings.count(),
            };
            let style = if pane == self.pane { style::highlight(focused) } else { style::dim() };
            let label = format!(" {} ({count}) ", pane.label());
            let width = u16::try_from(label.chars().count()).unwrap_or(u16::MAX);
            mouse.add(
                Rect { x, width: width.min(tabs.right().saturating_sub(x)), ..tabs },
                super::mouse::Target::AntPane(pane),
            );
            x = x.saturating_add(width + 1);
            spans.push(Span::styled(label, style));
            spans.push(Span::raw(" "));
        }
        spans.push(Span::styled("←→", style::dim()));
        frame.render_widget(Paragraph::new(Line::from(spans)), tabs);
        match self.pane {
            Pane::Threads => self.threads.draw(frame, pane, model, now, focused),
            Pane::Queue => self.draw_queue(frame, pane, data, mouse, now, focused),
            Pane::Memories => self.memories.draw(frame, pane, &self.ant, focused),
            Pane::Mcp => self.mcp.draw(frame, pane, &self.ant, focused, mouse),
            Pane::Settings => self.settings.draw(frame, pane, &self.ant, now, focused, mouse),
        }
    }

    /// The `lines` of `column` in `block`, `height` of them shown from as far down as the column is scrolled, kept
    /// within them, and on the block's bottom border how many lie past those shown.
    fn scroll(
        &self,
        column: Column,
        lines: Vec<Line<'static>>,
        height: usize,
        block: Block<'static>,
    ) -> Paragraph<'static> {
        let at = column as usize;
        let (mut scrolled, mut scrollable) = (self.scrolled.get(), self.scrollable.get());
        scrollable[at] = lines.len().saturating_sub(height);
        scrolled[at] = scrolled[at].min(scrollable[at]);
        self.scrolled.set(scrolled);
        self.scrollable.set(scrollable);
        let (top, below) = (scrolled[at], scrollable[at] - scrolled[at]);
        let s = |n: usize| if n == 1 { "" } else { "s" };
        let block = match (top, below) {
            (_, 1..) => block.title_bottom(format!(" [ ] {below} more line{} ", s(below))),
            (1.., 0) => block.title_bottom(format!(" [ ] {top} line{} above ", s(top))),
            _ => block,
        };
        Paragraph::new(lines.into_iter().skip(top).collect::<Vec<_>>()).block(block)
    }

    /// The panes the view offers: the MCP one only while the ant's colony entry tells that its harness reports its
    /// MCP servers, or while it shows.
    fn panes(&self, data: &Data) -> Vec<Pane> {
        let mcp = self.pane == Pane::Mcp || data.live.colony.iter().any(|e| e.ant == self.ant && e.mcp);
        Pane::ALL.into_iter().filter(|p| *p != Pane::Mcp || mcp).collect()
    }

    /// How many messages wait, as the queue's tab counts them.
    fn queued(&self) -> String {
        match &self.queue {
            Queue::Read(waiting, more) => (waiting.len() + more).to_string(),
            _ => "?".to_owned(),
        }
    }

    fn draw_queue(
        &self,
        frame: &mut Frame,
        area: Rect,
        data: &Data,
        mouse: &super::mouse::Regions,
        now: DateTime<Utc>,
        focused: bool,
    ) {
        let block = style::block(format!(" waiting for {} ", self.ant), focused);
        let text = match &self.queue {
            Queue::Asking => Some(format!("asking the daemon of {}…", self.ant)),
            Queue::Unanswered => Some(queue::unanswered(&self.ant)),
            Queue::Failed(e) => Some(format!("reading the queue: {e}")),
            Queue::Read(waiting, _) if waiting.is_empty() => Some(format!("no messages waiting for {}", self.ant)),
            Queue::Read(..) => None,
        };
        if let Some(text) = text {
            frame.render_widget(Paragraph::new(text).block(block).wrap(Wrap { trim: false }), area);
            return;
        }
        let waiting = self.waiting();
        let selected = self.message.at(&self.messages());
        let rows: Vec<Row> = waiting
            .iter()
            .enumerate()
            .map(|(at, m)| {
                let from = match &m.channel {
                    Some(channel) => format!("{} in #{channel}", m.from),
                    None => m.from.to_string(),
                };
                let row = Row::new([
                    Cell::from(data.title(&m.thread_id)),
                    Cell::from(from),
                    Cell::from(ago(m.sent_at, now)),
                    Cell::from(queue::state(m)),
                ]);
                if at == selected { row.style(style::highlight(focused)) } else { row }
            })
            .collect();
        let widths = [Constraint::Fill(3), Constraint::Fill(1), Constraint::Length(8), Constraint::Fill(1)];
        let header = Row::new(["THREAD", "FROM", "AGE", "STATE"]).style(style::dim());
        let mut block = block;
        if let Queue::Read(_, more) = &self.queue
            && *more > 0
        {
            block = block.title_bottom(format!(" and {more} more in the stream "));
        }
        let table = Table::new(rows, widths).header(header).block(block).row_highlight_style(style::highlight(focused));
        let top = super::mouse::table(mouse, super::mouse::Viewport::AntQueue, area, selected, waiting.len());
        let mut state = TableState::default().with_offset(top);
        frame.render_stateful_widget(table, area, &mut state);
    }
}

/// Where and how the ant runs, its labels lined up, in lines of at most `width` characters: the whoami and profile
/// and worker readiness wrapped under their labels. Other values are cut.
fn about(entry: Option<&ColonyEntry>, now: DateTime<Utc>, width: usize, awaiting: bool) -> Vec<Line<'static>> {
    let Some(entry) = entry else {
        let text = if awaiting { super::nav::AWAITING } else { "not in the colony: no daemon serves it now" };
        return style::wrapped(vec![Line::styled(text, style::dim())], width);
    };
    let rows = crate::ant::ant_about(entry, now);
    let label = rows.iter().map(|(l, _)| l.len()).max().unwrap_or(0);
    let room = width.saturating_sub(label + 1);
    let mut lines = Vec::new();
    for (name, value) in rows {
        let parts = if matches!(name, "whoami" | "profile" | "worker") {
            value.lines().flat_map(|line| markdown::wrap(&[Span::raw(line.to_owned())], room.max(1))).collect()
        } else {
            vec![vec![Span::raw(crate::text::excerpt(&value, room))]]
        };
        for (n, part) in parts.into_iter().enumerate() {
            let name = if n == 0 { name } else { "" };
            let mut spans = vec![Span::styled(format!("{name:<label$} "), style::dim())];
            spans.extend(part);
            lines.push(Line::from(spans));
        }
    }
    lines
}

/// What holds the ant back, its move in progress `moving`, what it does now on each thread, and what it spent that UTC
/// day.
fn status(
    ant: &UserId,
    entry: Option<&ColonyEntry>,
    moving: Option<&Move>,
    data: &Data,
    now: DateTime<Utc>,
) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    let moved = data.looks.identity(ant).and_then(|i| i.moved.as_ref());
    let holds = if moved.is_none() && super::nav::awaiting(data, ant, now) {
        let mut holds = vec![super::nav::AWAITING.to_owned()];
        if let Some(silent) = entry.and_then(|e| e.silent.as_ref()) {
            let line = ants_client::readiness::silent_prompt(ant, silent, now);
            holds.push(line.strip_prefix(&format!("{ant}: ")).unwrap_or(&line).to_owned());
        }
        holds
    } else {
        crate::ant::holds(ant, entry, moved, now)
    };
    if holds.is_empty() {
        lines.push(Line::styled(format!("nothing holds {ant} back"), style::dim()));
    }
    lines.extend(holds.into_iter().map(|h| Line::styled(h, Style::new().fg(style::WARNING))));
    lines.extend(moving.into_iter().flat_map(|m| move_lines(m, now)));
    for asked in data.credentials.of(ant.as_str()) {
        lines.push(Line::styled(format!("{}: c answers", asked.describe()), Style::new().fg(style::PENDING)));
    }
    let mut working: Vec<(&ThreadId, String, DateTime<Utc>)> = data
        .live
        .progress
        .iter()
        .filter_map(|(thread, progress)| Some((thread, progress.status.of(ant)?, progress.at)))
        .collect();
    working.sort_by_key(|w| std::cmp::Reverse(w.2));
    if working.is_empty() {
        lines.push(Line::styled("at work on no thread", style::dim()));
    }
    for (thread, stand, at) in working {
        lines.push(Line::from(vec![
            Span::styled(format!("{stand} "), Style::new().fg(Color::Green)),
            Span::raw(format!("on {}", data.title(thread))),
            Span::styled(format!("  {}", ago(at, now)), style::dim()),
        ]));
    }
    let spent =
        data.cards.today.as_ref().map(|today| {
            today.iter().find(|(a, _)| a == ant).map_or(Spent { tokens: 0, cost: 0.0 }, |(_, spent)| *spent)
        });
    let spent = match spent {
        Some(spent) => format!("{} · {} tokens", work::dollars(spent.cost), spent.tokens),
        None => "not read yet".to_owned(),
    };
    lines.push(Line::from(vec![Span::styled("spent today ", style::dim()), Span::raw(spent)]));
    lines
}

/// Where the move `m` goes from and to, with the step each machine is at, and what it waits for.
fn move_lines(m: &Move, now: DateTime<Utc>) -> Vec<Line<'static>> {
    let [from, to] = m.sides().map(|(machine, stands)| format!("{machine} ({})", moves::step(stands)));
    let what = if m.check { "check of a move" } else { "moving" };
    let line = format!("{what} from {from} to {to}, ordered by {} {}", m.admin, ago(m.started_at, now));
    let untaken = m.sides().into_iter().filter(|(_, stands)| stands.is_none());
    let waits = untaken.map(|(machine, _)| format!("the daemon of {machine} has not taken the move order yet"));
    let mut lines = vec![Line::styled(line, Style::new().fg(style::PENDING))];
    lines.extend(waits.chain(m.errors()).map(|why| Line::styled(why, Style::new().fg(style::WARNING))));
    lines
}

pub fn state(entry: Option<&ColonyEntry>, moved: Option<&ants_proto::MovedMark>, now: DateTime<Utc>) -> String {
    match (entry, moved) {
        (_, Some(ants_proto::MovedMark { moving: Some(moving), .. })) => format!("moving to {}", moving.to),
        (Some(_), Some(_)) => "moved, draining".to_owned(),
        (None, Some(_)) => "moved".to_owned(),
        (entry, None) => ants_client::teams::ant_state(entry, now),
    }
}

/// Where and how the ant runs, as its colony entry tells: one labelled row each, `-` for what the entry leaves out.
pub fn ant_about(e: &ColonyEntry, now: DateTime<Utc>) -> Vec<(&'static str, String)> {
    let or_none = |list: Vec<String>| if list.is_empty() { "-".to_owned() } else { list.join(", ") };
    vec![
        ("machine", e.machine.clone()),
        ("worker", crate::colony::worker(e, now)),
        ("harness", e.agent.as_ref().map_or_else(|| e.harness.clone(), |a| format!("{} ({a})", e.harness))),
        ("model", e.model.as_ref().map_or_else(|| "harness default".to_owned(), ToString::to_string)),
        ("workdir", e.workdir.clone().unwrap_or_else(|| "-".to_owned())),
        ("capabilities", or_none(e.capabilities.clone())),
        ("escalates to", or_none(e.escalate_to.iter().map(ToString::to_string).collect())),
        ("turn budget", format!("{} turns from a human's message", e.turn_budget)),
        ("sage", e.sage.as_ref().map_or_else(|| "-".to_owned(), ToString::to_string)),
        ("harnesses", format!("{} running, {} messages in hand", e.harnesses, e.handling)),
        ("version", format!("{} (permissions {})", e.version, e.perms)),
        ("up", format!("{}, heartbeat {} ago", short(since(e.started_at, now)), short(since(e.heartbeat_at, now)))),
        ("whoami", e.whoami.as_deref().map_or_else(|| "-".to_owned(), |w| w.trim().to_owned())),
        ("profile", e.profile.as_deref().map_or_else(|| "-".to_owned(), |p| p.trim().to_owned())),
    ]
}

/// What holds `ant` back now, one line each: its move to another bus or machine (`moved`), no daemon serving it, a stale entry, a
/// daemon that cannot serve it (why, and when it is tried again), a harness signed out, failing to start or held by a provider limit, a fallback answering for it, low memory on its
/// machine, sense keeping none of its data. Empty when nothing does.
pub fn holds(
    ant: &UserId,
    entry: Option<&ColonyEntry>,
    moved: Option<&ants_proto::MovedMark>,
    now: DateTime<Utc>,
) -> Vec<String> {
    if let Some(mark) = moved {
        return vec![crate::ant::moved_line(ant, mark, now)];
    }
    let Some(e) = entry else {
        return crate::colony::unserved(ant, None, crate::colony::Absent::Known, now).into_iter().collect();
    };
    if crate::colony::State::of(e, now) == crate::colony::State::Stale {
        return crate::colony::unserved(ant, Some(e), crate::colony::Absent::Known, now).into_iter().collect();
    }
    let entries = std::slice::from_ref(e);
    let prefix = format!("{ant}: ");
    [
        crate::colony::held(entries, now),
        crate::colony::silent(entries, now),
        crate::colony::memory_low(entries, now),
        crate::colony::sense_unkept(entries),
    ]
    .concat()
    .into_iter()
    .map(|line| line.strip_prefix(&prefix).map_or_else(|| line.clone(), str::to_owned))
    .collect()
}

pub fn moved_line(ant: &UserId, mark: &ants_proto::MovedMark, now: DateTime<Utc>) -> String {
    let (by, ago) = (&mark.by, crate::text::ago(mark.at, now));
    match &mark.moving {
        Some(ants_proto::Moving { to, .. }) => format!(
            "{ant} moves to {to}, ordered by {by}, stopped {ago}: {to} serves it once it has it; `ants ant moves` shows \
             how far it is"
        ),
        None => format!(
            "{ant} was moved to another bus by {by} {ago}: no daemon serves it; `ants ant unseal {ant}` undoes the \
             move, `ants-server auth revoke {ant}` ends it on this bus"
        ),
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::{
        AntModel, CoreMemories, McpReport, McpServerState, McpSignIn, McpStatus, Memories, MemoryFile, SignInNeeded,
        StatusEvent, StatusUpdate,
    };

    use super::*;
    use crate::input::{Typed, exercise};
    use crate::model::Action;
    use crate::nav;
    use crate::test_support::colony::entry;
    use crate::test_support::live::{at, message, user};
    use crate::test_support::{model, screen};

    fn waiting(thread: &ThreadId, from: &str, ahead: usize) -> Waiting {
        Waiting {
            id: Uuid::now_v7(),
            thread_id: thread.clone(),
            from: user(from),
            channel: None,
            sent_at: at(1),
            seq: 7,
            running: false,
            harness_wait: None,
            ahead,
            delivered: true,
            redelivery: false,
            retry: false,
            held: None,
            started: false,
            withdrawn_by: None,
            withdrawn_for: None,
        }
    }

    #[test]
    fn a_moved_ant_names_the_service_command_that_revokes_it() {
        let mark = ants_proto::MovedMark { at: at(1), by: user("alice"), moving: None };
        let shown = moved_line(&user("dev-a"), &mark, at(2));
        assert!(
            shown.contains("`ants ant unseal dev-a`") && shown.contains("`ants-server auth revoke dev-a`"),
            "{shown}"
        );
    }

    #[test]
    fn the_ant_view_shows_the_colony_entry_holds_activity_spend_and_threads() {
        let (busy, other) = (ThreadId::generate(), ThreadId::generate());
        let mut m = model();
        let mut dev = entry("dev-a", 3600, 2, at(2));
        dev.model = AntModel::of(Some("gpt-5".to_owned()), Some("high".to_owned()), None);
        dev.signed_out = Some(SignInNeeded { since: at(1), sign_in: Some("copilot login".to_owned()) });
        m.data.live.colony(vec![dev], at(2));
        m.stored(
            vec![message(1, &busy, "alice", "dev-a", "deploy the site"), message(2, &other, "alice", "dev-b", "other")],
            at(2),
        );
        let tool = StatusUpdate::Tool {
            id: "t1".to_owned(),
            title: Some("cargo test".to_owned()),
            tool_kind: None,
            status: None,
            paths: None,
        };
        m.take(crate::live::Event::Status(StatusEvent::new(user("dev-a"), busy.clone(), tool)), at(2));
        m.data.cards.today = Some(vec![(user("dev-a"), Spent { tokens: 1234, cost: 0.42 })]);
        m.select(nav::Item::Ant(user("dev-a")));
        assert_eq!(m.page().name(), "ant");
        let shown = screen(&m, 160, 36, at(3));
        assert!(shown.contains("{.~.} dev-a · live, signed-out"), "without colour, the face: {shown}");
        assert!(shown.contains("machine      m1") && shown.contains("gpt-5, effort high"), "{shown}");
        assert!(shown.contains("capabilities rust, review"), "{shown}");
        assert!(shown.contains("harness copilot signed out for 2s"), "{shown}");
        assert!(shown.contains("running cargo test on deploy the site"), "{shown}");
        assert!(shown.contains("spent today $0.42 · 1234 tokens"), "{shown}");
        assert!(shown.contains("threads (1)") && shown.contains("queue (?)"), "{shown}");
        assert!(shown.contains("Enter open · Esc back · ↑↓ thread · x cancel"), "{shown}");
        assert!(!shown.contains("other"), "only the ant's threads: {shown}");

        m.focus = crate::model::Focus::View;
        assert_eq!(m.key(Key::Enter, at(3)), Some(Action::Open(busy)));
        m.key(Key::Esc, at(3));
        assert_eq!(m.page().name(), "ant");
        m.key(Key::Char('w'), at(3));
        assert_eq!(m.page().name(), "work");
        m.key(Key::Esc, at(3));
        m.key(Key::Char('a'), at(3));
        assert!(m.ui.bar.focused && m.ui.bar.text() == "@dev-a ", "a opens the bar on the ant");
        m.key(Key::Esc, at(3));
        m.focus = crate::model::Focus::View;
        assert_eq!(m.key(Key::Char('r'), at(3)), None);
        assert!(screen(&m, 160, 36, at(3)).contains(Page::ARMED_KEYS), "r asks first");
        assert_eq!(m.key(Key::Char('y'), at(3)), Some(Action::Run(restart(false), String::new())));
        m.key(Key::Char('r'), at(3));
        assert_eq!(m.key(Key::Char('!'), at(3)), Some(Action::Run(restart(true), String::new())));
        m.key(Key::Char('r'), at(3));
        assert_eq!(m.key(Key::Char('n'), at(3)), None);
        assert_eq!(m.key(Key::Char('y'), at(3)), None, "any other key keeps the harnesses");
        m.key(Key::Char('r'), at(3));
        assert_eq!(m.key(Key::Esc, at(3)), None);
        assert_eq!(m.page().name(), "ant", "Esc first drops the confirmation, as on home");
        assert!(!screen(&m, 160, 36, at(3)).contains(Page::ARMED_KEYS));
        assert_eq!(m.key(Key::Char('y'), at(3)), None, "nothing left to confirm");
        assert_eq!(m.focus, crate::model::Focus::View);
        m.key(Key::Esc, at(3));
        assert_eq!(m.focus, crate::model::Focus::Nav, "then Esc goes back");
    }

    #[test]
    fn a_silent_prompt_shows_its_thread_and_cancel_command_in_the_ant_view() {
        let mut m = model();
        let mut dev = entry("dev-a", 3600, 2, at(2));
        dev.silent = Some(ants_proto::SilentPrompt {
            since: at(2) - chrono::TimeDelta::minutes(12),
            thread: "t-quiet".parse().unwrap(),
        });
        m.data.live.colony(vec![dev], at(2));
        m.select(nav::Item::Ant(user("dev-a")));
        let shown = screen(&m, 160, 36, at(3));
        assert!(shown.contains("its prompt on thread t-quiet has shown no progress for 12m"), "{shown}");
        assert!(shown.contains("ants cancel dev-a t-quiet"), "{shown}");
    }

    #[test]
    fn a_long_whoami_keeps_the_box_as_high_and_its_columns_scroll_apart() {
        let mut m = model();
        let mut dev = entry("dev-a", 60, 2, at(2));
        dev.whoami = Some((1..=40).map(|n| format!("word{n:02}")).collect::<Vec<_>>().join(" "));
        m.data.live.colony(vec![dev], at(2));
        for n in 0..15 {
            let tool = StatusUpdate::Tool {
                id: format!("t{n}"),
                title: Some(format!("step {n:02}")),
                tool_kind: None,
                status: None,
                paths: None,
            };
            let event = StatusEvent::new(user("dev-a"), ThreadId::generate(), tool);
            m.take(crate::live::Event::Status(StatusEvent { at: at(n), ..event }), at(2));
        }
        m.select(nav::Item::Ant(user("dev-a")));
        m.focus = crate::model::Focus::View;
        let tabs = |shown: &str| shown.lines().position(|l| l.contains("threads (0)")).unwrap();
        let shown = screen(&m, 160, 36, at(3));
        assert_eq!(tabs(&shown), 16, "wrapped details keep the height of the box: {shown}");
        assert!(shown.contains("worker       effective copilot") && !shown.contains("word40"), "{shown}");
        assert!(shown.contains("[ ] 8 more lines") && shown.contains("[ ] 4 more lines"), "{shown}");

        m.key(Key::Char(']'), at(3));
        let shown = screen(&m, 160, 36, at(3));
        assert!(!shown.contains("machine      m1") && shown.contains("[ ] 7 more lines"), "{shown}");
        assert!(shown.contains("nothing holds dev-a back") && shown.contains("[ ] 4 more lines"), "{shown}");
        (0..10).for_each(|_| _ = m.key(Key::Char(']'), at(3)));
        let shown = screen(&m, 160, 36, at(3));
        assert!(
            shown.contains("whoami       word01") && shown.contains("word40") && shown.contains("[ ] 8 lines above"),
            "kept within: {shown}"
        );
        m.key(Key::Char('['), at(3));
        assert!(screen(&m, 160, 36, at(3)).contains("[ ] 1 more line "), "{}", screen(&m, 160, 36, at(3)));

        m.key(Key::Char('\\'), at(3));
        m.key(Key::Char(']'), at(3));
        let shown = screen(&m, 160, 36, at(3));
        assert!(!shown.contains("nothing holds dev-a back") && shown.contains("[ ] 3 more lines"), "{shown}");
        assert!(shown.contains("[ ] 1 more line "), "the about column stays: {shown}");
        assert_eq!(tabs(&shown), 16);

        m.select(nav::Item::Ant(user("dev-b")));
        m.select(nav::Item::Ant(user("dev-a")));
        let shown = screen(&m, 160, 36, at(3));
        assert!(shown.contains("[ ] 8 more lines") && shown.contains("[ ] 4 more lines"), "scrolled back: {shown}");
    }

    fn restart(now: bool) -> Job {
        Job::Restart { ant: user("dev-a"), now }
    }

    #[test]
    fn p_pauses_the_ant_or_resumes_it_when_paused_once_y_confirms() {
        let mut m = model();
        let mut dev = entry("dev-a", 60, 2, at(2));
        m.data.live.colony(vec![dev.clone()], at(2));
        m.select(nav::Item::Ant(user("dev-a")));
        m.focus = crate::model::Focus::View;
        let pause = |paused| Some(Action::Run(Job::Pause { ant: user("dev-a"), paused }, String::new()));
        let sent = |action: Option<Action>| match action {
            Some(Action::Run(job, _)) => Some(Action::Run(job, String::new())),
            other => other,
        };
        assert_eq!(m.key(Key::Char('p'), at(3)), None, "p asks first");
        assert!(screen(&m, 160, 36, at(3)).contains("y pause the ant · any other key keeps it working"));
        assert_eq!(m.key(Key::Char('j'), at(3)), None);
        assert_eq!(m.key(Key::Char('y'), at(3)), None, "any other key kept it working");
        m.key(Key::Char('p'), at(3));
        assert_eq!(sent(m.key(Key::Char('y'), at(3))), pause(true));
        dev.paused = Some(ants_proto::Paused { since: at(3), by: None });
        m.data.live.colony(vec![dev], at(3));
        m.key(Key::Char('p'), at(4));
        assert!(screen(&m, 160, 36, at(4)).contains("y resume the ant · any other key keeps it paused"));
        assert_eq!(sent(m.key(Key::Char('y'), at(4))), pause(false));
        assert!(screen(&m, 160, 36, at(4)).contains("paused"), "{}", screen(&m, 160, 36, at(4)));
    }

    #[test]
    fn a_move_in_progress_shows_with_its_steps_and_what_holds_it_up() {
        use ants_proto::{AdminOp, AdminOrder, MoveRecord, MoveStep};

        let mut m = model();
        m.data.live.colony(vec![entry("dev-a", 60, 2, at(2))], at(2));
        m.select(nav::Item::Ant(user("dev-a")));
        m.focus = crate::model::Focus::View;
        m.key(Key::Char('M'), at(3));
        assert!(m.ui.bar.focused && m.ui.bar.text() == "/move dev-a ", "M opens the bar on the move");
        m.key(Key::Esc, at(3));

        let (m1, m2): (ants_proto::Machine, ants_proto::Machine) = ("m1".parse().unwrap(), "m2".parse().unwrap());
        let op = |check| AdminOp::Move { to: m2.clone(), settings: Default::default(), check, ignore_missing: false };
        let record = |check| {
            let order = AdminOrder::new(user("alice"), m1.clone(), user("dev-a"), op(check), "");
            MoveRecord { started_at: at(0), ..MoveRecord::new(order, m1.clone()) }
        };
        let mut shown = |ant: &str, records: Vec<MoveRecord>| {
            m.ant_event(Event::Move(user(ant), Ok(moves::merged(records).pop().map(Box::new))));
            screen(&m, 200, 36, at(3))
        };
        let source = record(false);
        assert!(!shown("dev-b", vec![source.clone()]).contains("moving from"), "another ant's");
        let taken = shown("dev-a", vec![source.clone()]);
        assert!(taken.contains("moving from m1 (checking) to m2 (not taken), ordered by alice 3s ago"), "{taken}");
        assert!(taken.contains("the daemon of m2 has not taken the move order yet"), "{taken}");
        let (step, error) = (MoveStep::Adopting, Some("no signer answered".to_owned()));
        let target = MoveRecord { machine: m2.clone(), step, error, ..source.clone() };
        let adopting = shown("dev-a", vec![MoveRecord { step: MoveStep::Fetching, ..source }, target]);
        assert!(adopting.contains("moving from m1 (fetching) to m2 (adopting)"), "{adopting}");
        assert!(adopting.contains("m2: no signer answered") && !adopting.contains("not taken"), "{adopting}");
        assert!(shown("dev-a", vec![record(true)]).contains("check of a move from m1 (checking) to m2"));
        assert!(!shown("dev-a", vec![]).contains("from m1 ("), "gone once it ended");
    }

    #[test]
    fn the_queue_pane_lists_what_the_daemon_holds_and_opens_its_thread() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.data.live.colony(vec![entry("dev-a", 60, 2, at(2))], at(2));
        m.stored(vec![message(1, &thread, "alice", "dev-a", "deploy the site")], at(2));
        m.select(nav::Item::Ant(user("dev-a")));
        m.key(Key::Right, at(3));
        assert!(screen(&m, 160, 36, at(3)).contains("asking the daemon of dev-a…"));
        assert_eq!(m.ant_wanted(), Some(user("dev-a")));
        m.ant_event(Event::Queue(user("dev-b"), Queue::Unanswered));
        m.ant_event(Event::Queue(user("dev-a"), Queue::Unanswered));
        assert!(screen(&m, 160, 36, at(3)).contains("no daemon serving dev-a answered within 5s"));
        let queued = vec![waiting(&thread, "alice", 0), waiting(&thread, "bob", 1)];
        m.ant_event(Event::Queue(user("dev-a"), Queue::Read(queued, 3)));
        let shown = screen(&m, 160, 36, at(3));
        assert!(shown.contains("queue (5)") && shown.contains("and 3 more in the stream"), "{shown}");
        assert!(shown.contains("waiting for a harness") && shown.contains("1 ahead"), "{shown}");
        assert!(shown.contains("Enter open · Esc back · ↑↓ message · ←→ pane"), "{shown}");
        m.key(Key::Down, at(3));
        assert_eq!(m.key(Key::Enter, at(3)), Some(Action::Open(thread)));
    }

    #[test]
    fn the_memories_pane_reads_them_once_shown_and_again_on_r() {
        let mut m = model();
        m.data.live.colony(vec![entry("dev-a", 60, 2, at(2))], at(2));
        m.select(nav::Item::Ant(user("dev-a")));
        assert_eq!(m.memories_wanted(), None, "not before the pane shows");
        m.key(Key::Left, at(3));
        assert_eq!(m.memories_wanted(), None, "not on the settings pane");
        m.key(Key::Left, at(3));
        assert!(screen(&m, 160, 36, at(3)).contains("asking the daemon of dev-a for its memories…"));
        assert_eq!(m.memories_wanted(), Some((user("dev-a"), 1)));
        let memories = Memories {
            core: CoreMemories { whoami: Some("A tester.".to_owned()), ..CoreMemories::default() },
            harness: Some("codex".to_owned()),
            workdir: Some("/w".to_owned()),
            files: vec![MemoryFile {
                path: "/w/AGENTS.md".to_owned(),
                size: 9,
                text: "Run it.\n".to_owned(),
                truncated: false,
            }],
            ..Memories::default()
        };
        m.memories_event(memories::Event(user("dev-a"), 1, Ok(memories)));
        let shown = screen(&m, 160, 36, at(3));
        assert!(shown.contains("memories (1)") && shown.contains("memories of dev-a · read-only"), "{shown}");
        assert!(shown.contains("A tester.") && shown.contains("── AGENTS.md (9 B)"), "{shown}");
        assert!(shown.contains("Esc back · ↑↓ scroll · ←→ pane"), "{shown}");

        m.focus = crate::model::Focus::View;
        assert_eq!(m.key(Key::Char('u'), at(3)), None, "u reads nothing again");
        assert_eq!(m.memories_wanted(), Some((user("dev-a"), 1)));
        assert_eq!(m.key(Key::Char('R'), at(3)), Some(Action::Refresh));
        assert_eq!(m.memories_wanted(), Some((user("dev-a"), 2)));
        m.memories_event(memories::Event(user("dev-a"), 1, Err("late".to_owned())));
        assert!(screen(&m, 160, 36, at(3)).contains("asking the daemon"), "an earlier asking's answer is dropped");
        m.memories_event(memories::Event(user("dev-a"), 2, Err("no admin role".to_owned())));
        assert!(screen(&m, 160, 36, at(3)).contains("reading the memories: no admin role"));
    }

    #[test]
    fn the_mcp_pane_reads_the_servers_and_signs_in_to_the_selected_one() {
        let mut m = model();
        m.data.live.colony(vec![entry("dev-a", 60, 2, at(2))], at(2));
        m.select(nav::Item::Ant(user("dev-a")));
        m.key(Key::Left, at(3));
        assert!(screen(&m, 160, 36, at(3)).contains("settings ("), "an ACP harness reports no MCP servers: no mcp tab");
        assert!(!screen(&m, 160, 36, at(3)).contains("mcp ("));
        m.key(Key::Left, at(3));
        assert!(screen(&m, 160, 36, at(3)).contains("memories of dev-a"));
        m.key(Key::Right, at(3));

        let acp = entry("dev-a", 60, 2, at(2));
        m.data.live.colony(vec![ColonyEntry { mcp: true, ..acp }], at(2));
        m.key(Key::Left, at(3));
        let wanted = m.mcp_wanted().unwrap();
        assert_eq!((wanted.ant, wanted.asked, wanted.sign), (user("dev-a"), 1, None));
        assert!(screen(&m, 160, 36, at(3)).contains("asking the daemon of dev-a for its MCP servers…"));
        let servers = vec![
            McpServerState::new("ants", McpStatus::Connected, None, Some("session")).with_tools(Some(12)),
            McpServerState::new("github", McpStatus::NeedsAuth, Some("unauthorized"), None),
        ];
        let report = McpReport {
            harness: "copilot".to_owned(),
            protocol: "copilot-sdk".to_owned(),
            servers: Some(servers),
            truncated: false,
            read_at: at(3),
        };
        m.mcp_event(mcp::Event::Read(user("dev-a"), 1, Ok(report)));
        let shown = screen(&m, 160, 36, at(3));
        assert!(shown.contains("mcp (2)") && shown.contains("12 tools") && shown.contains("needs_auth"), "{shown}");

        m.focus = crate::model::Focus::View;
        m.key(Key::Down, at(3));
        m.key(Key::Char('s'), at(3));
        assert_eq!(m.mcp_wanted().unwrap().sign, Some((1, "github".to_owned(), None)));
        assert!(screen(&m, 160, 36, at(3)).contains("asking the harness to sign in…"));
        let url = "https://github.com/login/oauth/authorize?client_id=x".to_owned();
        let github = McpServerState::new("github", McpStatus::NeedsAuth, None, None);
        let signing = McpSignIn { server: github, authorization_url: Some(url.clone()), expires_at: Some(at(13)) };
        m.mcp_event(mcp::Event::Signed(user("dev-a"), 1, Ok(signing)));
        let shown = screen(&m, 160, 36, at(3));
        assert!(shown.contains(&url) && shown.contains("y copies it"), "{shown}");
        assert_eq!(m.key(Key::Char('y'), at(3)), Some(Action::Copy(url)));

        m.key(Key::Char('v'), at(3));
        let want = exercise(|typed| match typed {
            Typed::Key(key) => _ = m.key(key, at(3)),
            Typed::Paste(text) => m.paste(text, at(3)),
        });
        assert!(
            screen(&m, 160, 36, at(3)).contains(&format!("address: X▏{}", &want[1..])),
            "the address edits as the bar does"
        );
        m.key(Key::End, at(3));
        m.key(Key::Ctrl('u'), at(3));
        let callback = "http://127.0.0.1:4100/callback?code=abc&state=r";
        for c in callback.chars() {
            m.key(Key::Char(c), at(3));
        }
        assert!(screen(&m, 160, 36, at(3)).contains(&format!("address: {callback}")));
        m.key(Key::Enter, at(3));
        assert_eq!(m.mcp_wanted().unwrap().sign, Some((2, "github".to_owned(), Some(callback.to_owned()))));
        m.mcp_event(mcp::Event::Signed(user("dev-a"), 1, Err("late".to_owned())));
        assert!(
            screen(&m, 160, 36, at(3)).contains("handing the address over…"),
            "an earlier sign-in's answer is dropped"
        );
        let github = McpServerState::new("github", McpStatus::Connected, None, None).with_tools(Some(40));
        let signed = McpSignIn { server: github, authorization_url: None, expires_at: None };
        m.mcp_event(mcp::Event::Signed(user("dev-a"), 2, Ok(signed)));
        let shown = screen(&m, 160, 36, at(3));
        assert!(shown.contains("now connected") && shown.contains("40 tools"), "{shown}");
        assert_eq!(m.mcp_wanted().unwrap().sign, None);
    }
}
