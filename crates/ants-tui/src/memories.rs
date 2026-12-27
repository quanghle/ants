//! The memories pane of the ant view: the ant's memories as `ants ant memories` shows them (`crate::admin::memories`),
//! read-only, which `Io` asks the daemon of its machine for with an admin order when the pane first shows and on
//! `u`.

use ants_proto::{Memories, UserId};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::widgets::{Paragraph, Wrap};

use super::model::Key;
use super::select::{PAGE, step};
use super::style;

/// The ant's memories, as last asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum State {
    Unasked,
    Asking,
    Failed(String),
    /// The memories as text, and how many files, bd and provider memories they hold.
    Read(String, usize),
}

/// The pane's memories, how many times they were asked for, and how far down they scroll.
#[derive(Debug)]
pub struct Page {
    pub state: State,
    pub asked: u32,
    scroll: u16,
}

impl Page {
    pub fn new() -> Self {
        Self { state: State::Unasked, asked: 0, scroll: 0 }
    }

    /// Ask for the memories, unless they were already.
    pub fn shown(&mut self) {
        if self.state == State::Unasked {
            self.ask();
        }
    }

    /// Ask again, if asked before.
    pub fn reread(&mut self) {
        if self.state != State::Unasked {
            self.ask();
            self.scroll = 0;
        }
    }

    fn ask(&mut self) {
        self.state = State::Asking;
        self.asked += 1;
    }

    /// Take in the memories of the `asked`th asking, unless asked again since.
    pub fn read(&mut self, ant: &UserId, asked: u32, read: &Result<Memories, String>) {
        if asked != self.asked {
            return;
        }
        self.state = match read {
            Ok(memories) => {
                let held = memories.files.len()
                    + memories.bd.as_ref().map_or(0, |bd| bd.memories.len())
                    + memories.provider.as_ref().map_or(0, |provider| provider.memories.len());
                State::Read(crate::memories::render(ant, memories), held)
            }
            Err(e) => State::Failed(e.clone()),
        };
        self.scroll = 0;
    }

    /// How many files, bd and provider memories the tab counts.
    pub fn count(&self) -> String {
        match &self.state {
            State::Read(_, held) => held.to_string(),
            _ => "?".to_owned(),
        }
    }

    pub fn key(&mut self, key: Key) {
        let lines = match &self.state {
            State::Read(text, _) => u16::try_from(text.lines().count()).unwrap_or(u16::MAX),
            _ => 0,
        };
        let Some(to) = step(key, usize::from(self.scroll), Some(PAGE)) else { return };
        self.scroll = u16::try_from(to).unwrap_or(u16::MAX).min(lines.saturating_sub(1));
    }

    pub fn draw(&self, frame: &mut Frame, area: Rect, ant: &UserId, focused: bool) {
        let block = style::block(format!(" memories of {ant} · read-only "), focused);
        let text = match &self.state {
            State::Unasked | State::Asking => format!("asking the daemon of {ant} for its memories…"),
            State::Failed(e) => format!("reading the memories: {e}"),
            State::Read(text, _) => text.clone(),
        };
        let paragraph = Paragraph::new(text).block(block).wrap(Wrap { trim: false }).scroll((self.scroll, 0));
        frame.render_widget(paragraph, area);
    }
}

impl Default for Page {
    fn default() -> Self {
        Self::new()
    }
}

/// What a read of an ant's memories brought: the ant, which asking of it, and the memories or why none came.
pub struct Event(pub UserId, pub u32, pub Result<Memories, String>);

/// The reads of the shown ant's memories, through admin orders signed with the chat's credentials.
use ants_client::attachments::size;
use std::fmt::Write as _;
use std::path::Path;

pub fn render(ant: &UserId, memories: &Memories) -> String {
    let mut out = format!("core memories of {ant} (a set order of whoami, memory or tasks edits them)\n");
    let core = &memories.core;
    for (name, text) in [("whoami", &core.whoami), ("memory", &core.memory), ("tasks", &core.tasks)] {
        match text {
            Some(text) => _ = write!(out, "{name}\n{}", indent(text)),
            None => _ = writeln!(out, "{name} (unset)"),
        }
    }
    let workdir = memories.workdir.as_deref().map(Path::new);
    let files_read = workdir.is_some() || !memories.files.is_empty();
    match &memories.harness {
        Some(harness) => _ = writeln!(out, "\nmemory files of harness {harness}"),
        None if files_read => out.push_str("\nmemory files\n"),
        None => {}
    }
    if files_read && memories.files.is_empty() {
        out.push_str("  none found\n");
    }
    for file in &memories.files {
        let path = Path::new(&file.path);
        let path = workdir.and_then(|dir| path.strip_prefix(dir).ok()).unwrap_or(path);
        let cut = if file.truncated { ", cut short" } else { "" };
        _ = write!(out, "── {} ({}{cut})\n{}", path.display(), size(file.size), indent(&file.text));
    }
    if let Some(bd) = &memories.bd {
        _ = writeln!(out, "\nbd memories of {}", bd.db);
        if let Some(error) = &bd.error {
            _ = writeln!(out, "  {error}");
        } else if bd.memories.is_empty() {
            out.push_str("  none\n");
        }
        for memory in &bd.memories {
            let cut = if memory.truncated { " (cut short)" } else { "" };
            _ = write!(out, "── {}{cut}\n{}", memory.key, indent(&memory.content));
        }
    }
    if let Some(provider) = &memories.provider {
        _ = writeln!(out, "\nmemories of provider {}", provider.provider);
        if let Some(error) = &provider.error {
            _ = writeln!(out, "  {error}");
        } else if provider.memories.is_empty() {
            out.push_str("  none\n");
        }
        for memory in &provider.memories {
            let cut = if memory.truncated { " (cut short)" } else { "" };
            _ = write!(out, "── {}{cut}\n{}", memory.key, indent(&memory.content));
        }
    }
    if !memories.skipped.is_empty() {
        out.push_str("\nleft out\n");
        for skipped in &memories.skipped {
            _ = writeln!(out, "  {}: {}", skipped.what, skipped.why);
        }
    }
    out
}

fn indent(text: &str) -> String {
    let mut out = String::new();
    for line in text.lines() {
        out.push_str("  ");
        out.push_str(line);
        out.push('\n');
    }
    if out.is_empty() {
        out.push_str("  (empty)\n");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_memories_scroll_by_row_by_page_and_to_either_end_within_their_lines() {
        let mut page = Page::new();
        page.state = State::Read((0..30).map(|n| format!("line {n}\n")).collect(), 30);
        let steps = [
            (Key::Up, 0),
            (Key::Char('j'), 1),
            (Key::Down, 2),
            (Key::Char('k'), 1),
            (Key::PageDown, 11),
            (Key::PageUp, 1),
            (Key::End, 29),
            (Key::Down, 29),
            (Key::Char('x'), 29),
            (Key::Home, 0),
        ];
        for (key, scroll) in steps {
            page.key(key);
            assert_eq!(page.scroll, scroll, "{key:?}");
        }
    }
}
