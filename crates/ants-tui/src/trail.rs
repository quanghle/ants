//! `/trail`: the saved trails, their tips and the runs of trails as `ants trail` lists, shows, starts, stops and
//! resumes them, with the CLI's own code. `/trail list`, `/trail show`, `/trail tips` and `/trail runs` show what `ants
//! trail list`, `ants trail show`, `ants trail tips` and `ants trail runs` print in the pager, the runs followed by the
//! top tips of their trails; `/trail tips --retire` retires a tip as `ants trail tips --retire` does; `/trail run`
//! shows what `ants trail run` prints of the run before it starts, the trail, or the goal with `--goal`, and what the
//! run may spend, over the view, until `y` starts it, on a new thread then shown, or another key leaves it unstarted;
//! `/trail stop` and `/trail resume` ask the run's conductor as `ants trail stop` and `ants trail resume` do. `/trail
//! map` shows what `ants trail map` prints in the pager, and `/trail map pin|ban|unpin`, `/trail place retire|restore`
//! and `/trail credit` mark the map's edges, retire its places and credit a run as `ants trail map pin|ban|unpin`, `ants
//! trail place` and `ants trail credit` do.

use ants_proto::{RatingOutcome, ThreadId, TrailLimits, TrailName, TrailSource, UserId};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Style};
use ratatui::text::Line;
use ratatui::widgets::{Clear, Paragraph};
use serde_json::Value;

use super::command::Tone;
use super::exec::{self};
use super::help::{Help, centered};
use super::keymap::{self, View};
use super::model::{Action, Key, Model, Overlay};
use super::style::{block, dim};

use crate::trails::map::{MapArgs, MapCommand, PlaceCommand};
use crate::trails::runs::Pick;
use crate::trails::{LimitArgs, Shown, TipsArgs, start};

/// How wide the summary of a run to start is at most.
const WIDTH: u16 = 100;

/// What a run `/trail run` plans starts: a saved trail, or a goal, for which its navigator chooses its first place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    Saved(TrailName),
    /// A goal, checked ([`ants_proto::check_goal`]).
    Goal(String),
}

/// A run of a saved trail, or for a goal, `/trail run` planned, waiting for `y` to start: what `ants trail run` shows
/// of it first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Planned {
    pub summary: String,
    pub start: start::Start,
}

impl Planned {
    /// The footer asking for `y`.
    pub fn line(&self) -> Line<'static> {
        let keys = keymap::entries(View::Start).iter().filter(|e| e.rank != keymap::HELP_ONLY);
        let keys: Vec<String> = keys.map(keymap::Entry::hint).collect();
        Line::styled(format!(" start the run? {}", keys.join(" · ")), Style::new().fg(Color::Yellow))
    }

    /// Draw the summary over the screen between the header and the footer, a goal wrapped to the box's width.
    pub fn draw(&self, frame: &mut Frame) {
        let screen = frame.area();
        let between = Rect { y: screen.y + 1, height: screen.height.saturating_sub(2), ..screen };
        let room = usize::from(between.height.saturating_sub(3));
        let (summary, title) = match &self.start.source {
            TrailSource::Goal(_) => {
                let wide = usize::from(WIDTH.min(between.width).saturating_sub(3));
                (wrapped_head(&self.summary, wide), " Start a run for a goal? ")
            }
            _ => (self.summary.clone(), " Start a run of a trail? "),
        };
        let rows: Vec<Line> = fit(&summary, room).into_iter().map(|line| Line::raw(format!(" {line}"))).collect();
        let tall = u16::try_from(rows.len()).unwrap_or(u16::MAX).saturating_add(3);
        let area = centered(between, WIDTH.min(between.width), tall);
        let outer = block(title.to_owned(), true);
        let [body, keys] = Layout::vertical([Constraint::Min(0), Constraint::Length(1)]).areas(outer.inner(area));
        frame.render_widget(Clear, area);
        frame.render_widget(outer, area);
        frame.render_widget(Paragraph::new(rows), body);
        let line = " y starts it · another key leaves it unstarted";
        frame.render_widget(Paragraph::new(Line::styled(line, dim())), keys);
    }
}

/// `summary` with its first row wrapped at words to rows at most `wide` columns wide, those after the first indented
/// as the description is, so that [`fit`] cuts them first.
fn wrapped_head(summary: &str, wide: usize) -> String {
    let (head, rest) = summary.split_once('\n').unwrap_or((summary, ""));
    let mut rows = super::style::rows(head, wide.saturating_sub(2)).into_iter();
    let mut out = rows.next().unwrap_or_default();
    for row in rows {
        out.push_str("\n  ");
        out.push_str(&row);
    }
    out.push('\n');
    out.push_str(rest);
    out
}

/// The rows of `summary` that fit in `room`: its first row, its description, its phases, then the conductor, the
/// thread and the limits, the description cut first, to a mark saying how many of its rows are not shown, then the
/// first row and the phases, so the conductor, the thread and the limits are the last to go.
fn fit(summary: &str, room: usize) -> Vec<String> {
    let rows: Vec<&str> = summary.lines().collect();
    if rows.len() <= room {
        return rows.into_iter().map(str::to_owned).collect();
    }
    let mut tail = rows.iter().rposition(|row| row.starts_with("conductor ")).unwrap_or(rows.len());
    if tail > 1 && rows[tail - 1].starts_with("  phases: ") {
        tail -= 1;
    }
    let head = usize::from(tail > 0);
    let (described, kept) = (tail - head, rows.len() - tail);
    let shown = room.saturating_sub(head + kept + 1);
    let mut out: Vec<String> = Vec::with_capacity(room);
    if room > head + kept {
        out.extend(rows[..head + shown].iter().map(|row| (*row).to_owned()));
        let cut = described - shown;
        out.push(format!("  … {cut} more {} of the description", if cut == 1 { "line" } else { "lines" }));
    }
    let from = rows.len() - (room - out.len()).min(kept);
    out.extend(rows[from..].iter().map(|row| (*row).to_owned()));
    out
}

impl Planned {
    /// Take `key` while the run waits: `y` starts it, `?` shows the help and another key leaves it unstarted. The run
    /// still planned, if it waits on.
    pub fn key(self, key: Key, model: &mut Model) -> (Option<Self>, Option<Action>) {
        if key == Key::Char('?') {
            model.overlay(Overlay::Help(Help::default()));
            return (Some(self), None);
        }
        if key != Key::Char('y') {
            model.ui.bar.set_status("the run is not started", Tone::Done);
            return (None, None);
        }
        model.ui.bar.set_status(format!("asking {} to start the run…", self.start.conductor), Tone::Busy);
        (None, Some(Action::Run(exec::Job::Trail(Job::Start(Box::new(self.start))), String::new())))
    }
}

/// What `/trail` asks of the saved trails and the runs of trails over the connection, as `ants trail` does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Job {
    List,
    /// Show the saved trail, else the run, named.
    Show(Shown),
    /// List a trail's tips, or retire one.
    Tips(TipsArgs),
    Runs,
    /// Plan a run of the saved trail, or for the goal, `source` names with `args`, a JSON value, on `conductor`, else
    /// whom a message naming no one goes to, under `limits`, reporting on `thread`, else a new one, as `ants trail run`
    /// sums it up before asking to start it ([`crate::exec::Done::planned`]).
    Plan {
        source: Source,
        conductor: Option<UserId>,
        args: Option<Value>,
        limits: TrailLimits,
        thread: Option<ThreadId>,
    },
    /// Ask the conductor to start the run planned, as `ants trail run` does once confirmed.
    Start(Box<start::Start>),
    Stop(Pick),
    /// Resume the run `run`, under its own limits with those `limits` gives instead.
    Resume {
        run: Pick,
        limits: LimitArgs,
    },
    /// List the edges of the trail map `args` names.
    Map(MapArgs),
    /// Pin, ban or unpin an edge of the trail map.
    Mark(MapCommand),
    /// Retire or restore a place of the trail map.
    Place(PlaceCommand),
    /// Credit the run `run` as `outcome`, because of `why`.
    Credit {
        run: Pick,
        outcome: RatingOutcome,
        why: Option<String>,
    },
}

#[cfg(test)]
mod tests;
