//! The command bar's completion words, selection and view, independent of the host's users and channels.

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Style, Stylize as _};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Clear, Paragraph};

use crate::style;

/// Most completions shown at once.
const ROWS: usize = 8;

/// A completion of the word at the cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    /// The word it puts in place of the one typed, its sigil included.
    pub word: String,
    /// What it tells besides.
    pub detail: String,
}

/// Which completion is selected, and whether Esc closed the list.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Pick {
    pub selected: usize,
    pub closed: bool,
}

impl Pick {
    /// Select the completion above among `len`, at least one: from the first, the last.
    pub fn up(&mut self, len: usize) {
        self.selected = self.selected.min(len - 1).checked_sub(1).unwrap_or(len - 1);
    }

    /// Select the completion below among `len`, at least one: from the last, the first.
    pub fn down(&mut self, len: usize) {
        self.selected = (self.selected.min(len - 1) + 1) % len;
    }
}

/// What the word typed so far completes: its sigil and the text after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Word<'a> {
    User(&'a str),
    Channel(&'a str),
}

impl<'a> Word<'a> {
    /// The completable word in `typed`, the text from the start of the word at the cursor to the cursor.
    pub fn of(typed: &'a str) -> Option<Self> {
        let mut chars = typed.chars();
        let word = match chars.next()? {
            '@' => Word::User(chars.as_str()),
            '#' => Word::Channel(chars.as_str()),
            _ => return None,
        };
        Some(word)
    }
}

/// The `names` that `typed` narrows to, case-insensitive: those it starts first, then those holding it, each in the
/// order given.
pub fn narrow<T>(typed: &str, names: impl IntoIterator<Item = (String, T)>) -> Vec<(String, T)> {
    let typed = typed.to_lowercase();
    let (mut starting, mut holding) = (Vec::new(), Vec::new());
    for (name, item) in names {
        let lower = name.to_lowercase();
        if lower.starts_with(&typed) {
            starting.push((name, item));
        } else if lower.contains(&typed) {
            holding.push((name, item));
        }
    }
    starting.extend(holding);
    starting
}

/// Draw `candidates` over the view just above the bar at `bar`, `selected` highlighted.
pub fn draw(frame: &mut Frame, bar: Rect, candidates: &[Candidate], selected: usize) {
    let selected = selected.min(candidates.len().saturating_sub(1));
    let top = (selected + 1).saturating_sub(ROWS);
    let width = candidates.iter().map(|c| c.word.chars().count()).max().unwrap_or(0).max(12);
    let inner = usize::from(bar.width.min(84).saturating_sub(2));
    let lines: Vec<Line> = candidates
        .iter()
        .enumerate()
        .skip(top)
        .take(ROWS)
        .map(|(at, c)| {
            let line = Line::from(vec![
                Span::styled(format!("{:<width$}  ", c.word), Style::new().bold()),
                Span::styled(c.detail.clone(), style::dim()),
            ]);
            let line = style::clip(line, inner);
            if at == selected { line.reversed() } else { line }
        })
        .collect();
    let height = (u16::try_from(lines.len()).unwrap_or(u16::MAX) + 2).min(bar.y);
    let area = Rect { x: bar.x, y: bar.y.saturating_sub(height), width: bar.width.min(84), height };
    let title =
        if candidates.len() > ROWS { format!(" {} of {} ", selected + 1, candidates.len()) } else { String::new() };
    frame.render_widget(Clear, area);
    frame.render_widget(Paragraph::new(lines).block(style::block(title, true)), area);
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::style::Modifier;

    #[test]
    fn the_word_completed_is_a_user_or_a_channel() {
        assert_eq!(Word::of("@de"), Some(Word::User("de")));
        assert_eq!(Word::of("#"), Some(Word::Channel("")));
        assert_eq!(Word::of("/ap"), None, "the palette lists commands");
        assert_eq!(Word::of("plain"), None);
        assert_eq!(Word::of(""), None);
    }

    #[test]
    fn prefixes_come_first_then_substrings_ignoring_case() {
        let names = ["devops", "ops", "Opsec", "random"].map(|n| (n.to_owned(), ()));
        let narrowed: Vec<String> = narrow("OPS", names).into_iter().map(|(n, ())| n).collect();
        assert_eq!(narrowed, ["ops", "Opsec", "devops"]);
    }

    #[test]
    fn completion_view_scrolls_to_the_selected_candidate_and_highlights_it() {
        let mut terminal = Terminal::new(TestBackend::new(35, 14)).unwrap();
        let candidates =
            (0..10).map(|i| Candidate { word: format!("@dev-{i}"), detail: "ant".to_owned() }).collect::<Vec<_>>();
        terminal.draw(|frame| draw(frame, Rect::new(0, 12, 35, 2), &candidates, 9)).unwrap();
        let buffer = terminal.backend().buffer();
        let line = |y| (0..35).map(|x| buffer[(x, y)].symbol()).collect::<String>();
        assert!(line(2).contains("10 of 10"));
        assert!(line(3).contains("@dev-2"));
        assert!(line(10).contains("@dev-9"));
        assert!(!line(10).contains("@dev-0"));
        assert!(buffer[(2, 10)].modifier.contains(Modifier::REVERSED));
        assert!(!buffer[(2, 9)].modifier.contains(Modifier::REVERSED));
    }
}
