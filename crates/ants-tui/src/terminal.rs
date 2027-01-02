//! Terminal modes and announcements used only by chat, not by the other live views.

use std::collections::HashSet;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};

use ratatui::crossterm::event::{
    DisableFocusChange, DisableMouseCapture, EnableFocusChange, EnableMouseCapture, KeyCode, KeyEvent, KeyModifiers,
};
use ratatui::crossterm::{execute, terminal};

use crate::key::Key;
use ants_client::home::Item;

pub fn key_of(key: KeyEvent) -> Option<Key> {
    if key.code == KeyCode::Enter && key.modifiers.intersects(KeyModifiers::ALT | KeyModifiers::SHIFT) {
        return Some(Key::Newline);
    }
    let (ctrl, alt) = (key.modifiers.contains(KeyModifiers::CONTROL), key.modifiers.contains(KeyModifiers::ALT));
    // AltGr is reported as Ctrl-Alt on Windows and must still type non-ASCII or punctuation.
    if let KeyCode::Char(c) = key.code
        && ctrl
        && alt
        && !c.is_ascii_alphabetic()
    {
        return Some(Key::Char(c));
    }
    if ctrl {
        return match key.code {
            KeyCode::Char('c') => Some(Key::Interrupt),
            KeyCode::Char('j') => Some(Key::Newline), // Ctrl-J is a line feed.
            KeyCode::Enter => Some(Key::Enter),
            KeyCode::Left => Some(Key::WordLeft),
            KeyCode::Right => Some(Key::WordRight),
            KeyCode::Home => Some(Key::CtrlHome),
            KeyCode::End => Some(Key::CtrlEnd),
            KeyCode::Char('4') => Some(Key::Ctrl('\\')), // The terminal sends Ctrl-4 for Ctrl-\.
            KeyCode::Char(c) => Some(Key::Ctrl(c)),
            _ => None,
        };
    }
    if alt {
        match key.code {
            KeyCode::Char(c) => return Some(Key::Alt(c)),
            KeyCode::Backspace => return Some(Key::AltBackspace),
            KeyCode::Left => return Some(Key::WordLeft),
            KeyCode::Right => return Some(Key::WordRight),
            _ => {}
        }
    }
    Some(match key.code {
        KeyCode::Up => Key::Up,
        KeyCode::Down => Key::Down,
        KeyCode::PageUp => Key::PageUp,
        KeyCode::PageDown => Key::PageDown,
        KeyCode::Home => Key::Home,
        KeyCode::End => Key::End,
        KeyCode::Tab | KeyCode::BackTab => Key::Tab,
        KeyCode::Enter => Key::Enter,
        KeyCode::Esc => Key::Esc,
        KeyCode::Backspace => Key::Backspace,
        KeyCode::Delete => Key::Delete,
        KeyCode::Left => Key::Left,
        KeyCode::Right => Key::Right,
        KeyCode::Char(c) => Key::Char(c),
        _ => return None,
    })
}

/// The OSC 52 clipboard request, which can travel through SSH and tmux.
pub fn osc52(text: &str) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::with_capacity(text.len().div_ceil(3) * 4);
    for chunk in text.as_bytes().chunks(3) {
        let bytes = [chunk[0], chunk.get(1).copied().unwrap_or(0), chunk.get(2).copied().unwrap_or(0)];
        let n = u32::from(bytes[0]) << 16 | u32::from(bytes[1]) << 8 | u32::from(bytes[2]);
        for at in 0..4 {
            let sextet = (n >> (18 - 6 * at)) & 63;
            encoded.push(if at <= chunk.len() { char::from(ALPHABET[sextet as usize]) } else { '=' });
        }
    }
    format!("\x1b]52;c;{encoded}\x07")
}

/// How unfocused chat announces a new item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Notify {
    Bell,
    Terminal,
    Off,
}

static ACTIVE: AtomicBool = AtomicBool::new(false);
static MOUSE: AtomicBool = AtomicBool::new(false);

pub struct Session;

impl Session {
    pub fn open(mouse: bool) -> Self {
        MOUSE.store(mouse, Ordering::Relaxed);
        let hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            pause();
            hook(info);
        }));
        resume();
        Self
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        pause();
    }
}

fn modes(out: &mut impl Write, on: bool, mouse: bool) -> io::Result<()> {
    if on {
        // Xterm's title stack restores the title without needing to read it first.
        out.write_all(b"\x1b[22;0t")?;
        execute!(out, EnableFocusChange)?;
        if mouse {
            execute!(out, EnableMouseCapture)?;
        }
    } else {
        if mouse {
            execute!(out, DisableMouseCapture)?;
        }
        execute!(out, DisableFocusChange)?;
        out.write_all(b"\x1b[23;0t")?;
    }
    out.flush()
}

pub fn pause() {
    if ACTIVE.swap(false, Ordering::Relaxed)
        && let Err(e) = modes(&mut io::stdout(), false, MOUSE.load(Ordering::Relaxed))
    {
        tracing::debug!("restoring chat terminal modes: {e}");
    }
}

pub fn resume() {
    if !ACTIVE.swap(true, Ordering::Relaxed)
        && let Err(e) = modes(&mut io::stdout(), true, MOUSE.load(Ordering::Relaxed))
    {
        tracing::debug!("setting chat terminal modes: {e}");
    }
}

pub fn mouse() -> bool {
    MOUSE.load(Ordering::Relaxed)
}

pub fn screen() -> ratatui::DefaultTerminal {
    ratatui::init()
}

pub fn restore() {
    ratatui::restore();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Protocol {
    Osc9,
    Osc99,
    Osc777,
}

impl Protocol {
    fn detect(term: &str) -> Self {
        if term.contains("kitty") {
            Self::Osc99
        } else if term.contains("rxvt") {
            Self::Osc777
        } else {
            Self::Osc9
        }
    }

    fn notification(self, count: usize) -> String {
        let body = if count == 1 { "1 item waits on home".to_owned() } else { format!("{count} items wait on home") };
        match self {
            Self::Osc9 => format!("\x1b]9;ants: {body}\x1b\\"),
            Self::Osc99 => format!("\x1b]99;i=ants:d=0;ants\x1b\\\x1b]99;i=ants:p=body;{body}\x1b\\"),
            Self::Osc777 => format!("\x1b]777;notify;ants;{body}\x1b\\"),
        }
    }
}

/// Track identities, not counts: a new request can arrive while another leaves.
pub struct Attention {
    focused: bool,
    notify: Notify,
    protocol: Protocol,
    seen: HashSet<String>,
    count: Option<Option<usize>>,
}

impl Attention {
    pub fn new(notify: Notify) -> Self {
        Self {
            focused: true,
            notify,
            protocol: Protocol::detect(&std::env::var("TERM").unwrap_or_default()),
            seen: HashSet::new(),
            count: None,
        }
    }

    pub fn focus(&mut self, focused: bool) {
        self.focused = focused;
    }

    pub fn resumed(&mut self) {
        self.count = None;
        self.focused = true;
    }

    pub fn update<S>(&mut self, items: &[Item<S>], out: &mut impl Write) -> io::Result<()> {
        self.update_count(items, Some(items.len()), out)
    }

    pub fn update_count<S>(&mut self, items: &[Item<S>], count: Option<usize>, out: &mut impl Write) -> io::Result<()> {
        let mut added = 0;
        for item in items {
            let ids = if item.requests.is_empty() {
                let id = match &item.question {
                    Some((id, _)) => format!("question:{id}"),
                    None => format!("{:?}:{}:{}", item.why, item.thread, item.at),
                };
                vec![id]
            } else {
                item.requests.iter().map(|r| format!("request:{}:{}", r.ant, r.id)).collect()
            };
            for id in ids {
                added += usize::from(self.seen.insert(id));
            }
        }
        if !self.focused {
            for _ in 0..added {
                match self.notify {
                    Notify::Bell => out.write_all(b"\x07")?,
                    Notify::Terminal => out.write_all(self.protocol.notification(items.len()).as_bytes())?,
                    Notify::Off => {}
                }
            }
        }
        if self.count != Some(count) {
            // ST, not BEL, terminates titles so a title update never sounds an extra bell.
            let title = count.map_or_else(|| "?".to_owned(), |count| count.to_string());
            write!(out, "\x1b]0;ants ({title})\x1b\\")?;
            self.count = Some(count);
        }
        out.flush()
    }
}

/// Stop the whole foreground job, resuming here when the shell brings it back.
#[cfg(unix)]
pub fn suspend() -> io::Result<()> {
    // SAFETY: SIGTSTP is delivered to this process, after the terminal has been restored.
    if unsafe { libc::raise(libc::SIGTSTP) } == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}

#[cfg(not(unix))]
pub fn suspend() -> io::Result<()> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "suspending requires Unix job control"))
}

pub fn restore_raw() -> anyhow::Result<()> {
    terminal::enable_raw_mode()?;
    execute!(io::stdout(), terminal::EnterAlternateScreen)?;
    resume();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ants_client::home::Why;
    use ants_proto::{ApprovalRequest, ThreadId, ToolCall, UserId};
    use ratatui::crossterm::event::{KeyCode, KeyModifiers};

    fn item(ids: &[&str]) -> Item<()> {
        let thread = ThreadId::generate();
        let ant: UserId = "dev-a".parse().unwrap();
        let requests = ids
            .iter()
            .map(|id| {
                ApprovalRequest::new(
                    ant.clone(),
                    thread.clone(),
                    ToolCall { title: id.to_string(), ..ToolCall::default() },
                    Vec::new(),
                    std::time::Duration::from_secs(60),
                )
            })
            .collect::<Vec<_>>();
        Item {
            why: Why::Approval,
            thread,
            at: chrono::DateTime::from_timestamp(0, 0).unwrap(),
            latest: chrono::DateTime::from_timestamp(0, 0).unwrap(),
            text: String::new(),
            who: None,
            seq: None,
            request: None,
            requests,
            expanded: false,
            question: None,
            count: 1,
            also: Vec::new(),
        }
    }

    #[test]
    fn disabled_mouse_never_emits_mouse_modes_and_modes_are_paired() {
        let mut out = Vec::new();
        modes(&mut out, true, false).unwrap();
        modes(&mut out, false, false).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("\x1b[?1004h") && text.contains("\x1b[?1004l"));
        assert!(text.contains("\x1b[22;0t") && text.contains("\x1b[23;0t"));
        assert!(!text.contains("1000") && !text.contains("1006"));
        let mut out = Vec::new();
        modes(&mut out, true, true).unwrap();
        modes(&mut out, false, true).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("\x1b[?1006h") && text.contains("\x1b[?1006l"));
    }

    #[test]
    fn a_copy_is_the_text_in_base64_in_an_osc_52_sequence() {
        assert_eq!(osc52(""), "\x1b]52;c;\x07");
        assert_eq!(osc52("f"), "\x1b]52;c;Zg==\x07");
        assert_eq!(osc52("fo"), "\x1b]52;c;Zm8=\x07");
        assert_eq!(osc52("foo"), "\x1b]52;c;Zm9v\x07");
        assert_eq!(osc52("héllo wörld"), "\x1b]52;c;aMOpbGxvIHfDtnJsZA==\x07");
    }

    #[test]
    fn ctrl_keys_but_ctrl_c_are_left_to_the_views() {
        let key = |code, modifiers| key_of(KeyEvent::new(code, modifiers));
        assert_eq!(key(KeyCode::Char('c'), KeyModifiers::CONTROL), Some(Key::Interrupt));
        assert_eq!(key(KeyCode::Char('k'), KeyModifiers::CONTROL), Some(Key::Ctrl('k')));
        assert_eq!(key(KeyCode::Char('4'), KeyModifiers::CONTROL), Some(Key::Ctrl('\\')), "Ctrl-\\ as sent");
        assert_eq!(key(KeyCode::Char('?'), KeyModifiers::SHIFT), Some(Key::Char('?')));
        assert_eq!(key(KeyCode::BackTab, KeyModifiers::SHIFT), Some(Key::Tab));
        assert_eq!(key(KeyCode::F(1), KeyModifiers::NONE), None);
        assert_eq!(key(KeyCode::Enter, KeyModifiers::ALT), Some(Key::Newline));
        assert_eq!(key(KeyCode::Enter, KeyModifiers::SHIFT), Some(Key::Newline));
        assert_eq!(key(KeyCode::Char('j'), KeyModifiers::CONTROL), Some(Key::Newline), "a line feed");
        assert_eq!(key(KeyCode::Enter, KeyModifiers::CONTROL), Some(Key::Enter));
        assert_eq!(key(KeyCode::Char('b'), KeyModifiers::ALT), Some(Key::Alt('b')), "not typed");
        assert_eq!(key(KeyCode::Backspace, KeyModifiers::ALT), Some(Key::AltBackspace));
        assert_eq!(key(KeyCode::Left, KeyModifiers::CONTROL), Some(Key::WordLeft));
        assert_eq!(key(KeyCode::Right, KeyModifiers::ALT), Some(Key::WordRight));
        let alt_gr = KeyModifiers::CONTROL | KeyModifiers::ALT;
        assert_eq!(key(KeyCode::Char('@'), alt_gr), Some(Key::Char('@')), "AltGr on Windows types");
        assert_eq!(key(KeyCode::Char('€'), alt_gr), Some(Key::Char('€')));
        assert_eq!(key(KeyCode::Enter, KeyModifiers::NONE), Some(Key::Enter));
        assert_eq!(key(KeyCode::Backspace, KeyModifiers::NONE), Some(Key::Backspace));
    }

    #[test]
    fn unfocused_requests_ring_once_even_when_grouped_and_titles_have_no_bel() {
        let mut attention = Attention::new(Notify::Bell);
        let mut out = Vec::new();
        attention.update::<()>(&[], &mut out).unwrap();
        attention.focus(false);
        let items = [item(&["one"])];
        attention.update(&items, &mut out).unwrap();
        attention.update(&items, &mut out).unwrap();
        assert_eq!(out.iter().filter(|&&b| b == 7).count(), 1);
        assert!(String::from_utf8_lossy(&out).contains("ants (1)"));
        let mut items = items.to_vec();
        let mut second = item(&["two"]).requests.remove(0);
        second.thread_id = items[0].thread.clone();
        items[0].requests.push(second);
        attention.update(&items, &mut out).unwrap();
        assert_eq!(out.iter().filter(|&&b| b == 7).count(), 2);
    }

    #[test]
    fn an_unknown_title_keeps_cached_identities_without_an_extra_bell() {
        let mut attention = Attention::new(Notify::Bell);
        let mut out = Vec::new();
        attention.update_count::<()>(&[], None, &mut out).unwrap();
        assert!(String::from_utf8_lossy(&out).contains("ants (?)"));
        attention.focus(false);
        let items = [item(&["one"])];
        attention.update_count(&items, Some(1), &mut out).unwrap();
        assert_eq!(out.iter().filter(|&&b| b == 7).count(), 1);
        attention.update_count(&items, None, &mut out).unwrap();
        attention.update_count(&items, Some(1), &mut out).unwrap();
        assert_eq!(out.iter().filter(|&&b| b == 7).count(), 1);
        assert_eq!(String::from_utf8_lossy(&out).matches("ants (?)").count(), 2);
    }

    #[test]
    fn focused_and_disabled_notifications_are_silent() {
        for (notify, focused) in [(Notify::Off, false), (Notify::Bell, true)] {
            let mut attention = Attention::new(notify);
            attention.focus(focused);
            let items = [item(&["one"])];
            let mut out = Vec::new();
            attention.update(&items, &mut out).unwrap();
            attention.focus(false);
            attention.update(&items, &mut out).unwrap();
            assert!(!out.contains(&7));
        }
    }

    #[test]
    fn terminal_notifications_are_once_per_item_and_cannot_include_tool_escape_sequences() {
        let mut items = [item(&["one"])];
        items[0].requests[0].tool.title = "\x1b]0;injected\x07".to_owned();
        for protocol in [Protocol::Osc9, Protocol::Osc99, Protocol::Osc777] {
            let mut attention = Attention::new(Notify::Terminal);
            attention.protocol = protocol;
            attention.focus(false);
            let mut out = Vec::new();
            attention.update(&items, &mut out).unwrap();
            let first = out.len();
            attention.update(&items, &mut out).unwrap();
            assert_eq!(out.len(), first);
            assert!(!out.contains(&7));
            assert!(!String::from_utf8_lossy(&out).contains("injected"));
            assert!(String::from_utf8_lossy(&out).contains("1 item waits on home"));
        }
    }
}
