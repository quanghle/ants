//! The prompt of a change `/milestone` asks: the command shown whole in a box over the view, asked of the keeper only
//! on y, and only once it was drawn whole.

use std::cell::Cell;

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Style};
use ratatui::text::Line;
use ratatui::widgets::{Clear, Paragraph};
use unicode_width::UnicodeWidthStr as _;

use crate::tui::help::centered;
use crate::tui::model::{Key, Model};
use crate::tui::style::{block, dim, rows};

const WIDTH: u16 = 100;

/// A change `/milestone` asks of the keeper, waiting for y to ask it: the command and the words it was read from,
/// shown whole, every task and term included. The words hold no control or reordering character, as `/milestone`
/// refuses them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Confirm {
    pub command: crate::cmd::milestone::MilestoneCommand,
    pub typed: String,
    /// Whether the box drawn last showed every row of the words: y asks nothing until it did.
    whole: Cell<bool>,
}

impl Confirm {
    pub fn new(command: crate::cmd::milestone::MilestoneCommand, typed: String) -> Self {
        Self { command, typed, whole: Cell::new(false) }
    }

    pub fn line(&self) -> Line<'static> {
        let text = if self.whole.get() {
            " y asks the keeper for the change shown; any other key asks nothing"
        } else {
            " the change does not fit the screen: any key asks nothing; widen the screen to see it whole"
        };
        Line::styled(text, Style::new().fg(Color::Yellow))
    }

    /// Draw the words in a box over the view, wrapped at words, and keep whether they all fit.
    pub fn draw(&self, frame: &mut Frame) {
        let screen = frame.area();
        let between = Rect { y: screen.y + 1, height: screen.height.saturating_sub(2), ..screen };
        let width = WIDTH.min(between.width);
        let wide = usize::from(width.saturating_sub(3));
        let room = usize::from(between.height.saturating_sub(3));
        let all = rows(&format!("/milestone {}", self.typed), wide);
        let whole = all.len() <= room && all.iter().all(|row| row.width() <= wide);
        self.whole.set(whole);
        let shown: Vec<Line> = if whole {
            all.into_iter().map(|row| Line::raw(format!(" {row}"))).collect()
        } else {
            let mut cut: Vec<Line> =
                all.into_iter().take(room.saturating_sub(1)).map(|row| Line::raw(format!(" {row}"))).collect();
            cut.push(Line::styled(" … not shown whole", dim()));
            cut
        };
        let tall = u16::try_from(shown.len()).unwrap_or(u16::MAX).saturating_add(3);
        let area = centered(between, width, tall);
        let outer = block(" Ask the keeper for this change? ".to_owned(), true);
        let [body, keys] = Layout::vertical([Constraint::Min(0), Constraint::Length(1)]).areas(outer.inner(area));
        frame.render_widget(Clear, area);
        frame.render_widget(outer, area);
        frame.render_widget(Paragraph::new(shown), body);
        let hint = if whole { " y asks it · another key asks nothing" } else { " any key asks nothing" };
        frame.render_widget(Paragraph::new(Line::styled(hint, dim())), keys);
    }

    /// Take `key`: y runs the command as `ants milestone` does once it was shown whole, another key runs nothing.
    pub fn key(self, key: Key, model: &mut Model) -> Option<crate::tui::model::Action> {
        if key != Key::Char('y') || !self.whole.get() {
            let told = if key == Key::Char('y') {
                "nothing asked of the milestones: the change was not shown whole"
            } else {
                "nothing asked of the milestones"
            };
            model.ui.bar.set_status(told, crate::tui::command::Tone::Done);
            return None;
        }
        model.ui.bar.set_status(format!("asking /milestone {}…", self.command.name()), crate::tui::command::Tone::Busy);
        Some(crate::tui::model::Action::Run(crate::tui::exec::Job::Milestone(self.command), String::new()))
    }
}
