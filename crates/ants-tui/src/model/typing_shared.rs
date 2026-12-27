//! How conversation keys move between writing in the bar and selecting messages in the view.

use crate::command::Conversation;
use crate::key::Key;

use super::Focus;

/// What the model should do for a key while a conversation is shown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// The view takes this key.
    View,
    /// Write this key in the bar and focus it.
    Write,
    /// Select the latest message and keep it selected.
    SelectLatest,
    /// Select the latest message, then go back to typing.
    LatestThenTyping,
    /// Go back to typing; when true, follow the latest message of a thread.
    Unselect(bool),
    /// Let the view take the key and select the conversation if it is not a thread or the thread is selecting.
    Scroll,
}

/// The shared state needed to decide whether conversation keys are written or select messages.
#[derive(Debug, Clone)]
pub struct Typing<'a> {
    pub focus: Focus,
    pub bar_focused: bool,
    pub bar_empty: bool,
    pub prompt_covers: bool,
    pub page_covers: bool,
    pub conversation: Conversation,
    pub selecting: Option<&'a Conversation>,
    pub thread: bool,
}

impl Typing<'_> {
    /// Whether printable keys are written in the bar.
    pub fn active(&self) -> bool {
        self.focus == Focus::View
            && !self.prompt_covers
            && self.conversation != Conversation::None
            && !self.page_covers
            && self.selecting != Some(&self.conversation)
    }

    /// The conversation action for `key`, or none when the bar or another focus takes it.
    pub fn key(&self, key: Key) -> Option<Action> {
        if self.bar_focused || self.focus != Focus::View || self.conversation == Conversation::None {
            return None;
        }
        if !self.active() {
            return match key {
                Key::Char('i') | Key::Esc | Key::End => Some(Action::Unselect(key == Key::End)),
                _ => Some(Action::View),
            };
        }
        Some(match key {
            Key::Char('?') if self.bar_empty => Action::View,
            Key::Char(_) => Action::Write,
            Key::Enter | Key::Backspace | Key::Delete if !self.bar_empty => Action::Write,
            Key::Up => Action::SelectLatest,
            Key::End if !self.thread => Action::LatestThenTyping,
            Key::Down | Key::Home | Key::End | Key::PageUp | Key::PageDown => Action::Scroll,
            _ => Action::View,
        })
    }

    /// Whether a selection left behind in a different conversation should be forgotten.
    pub fn forget(&self) -> bool {
        self.bar_focused || self.selecting.is_some_and(|here| here != &self.conversation)
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::ThreadId;

    use super::*;

    fn state<'a>() -> Typing<'a> {
        Typing {
            focus: Focus::View,
            bar_focused: false,
            bar_empty: true,
            prompt_covers: false,
            page_covers: false,
            conversation: Conversation::Thread(ThreadId::generate()),
            selecting: None,
            thread: true,
        }
    }

    #[test]
    fn printable_keys_write_but_question_mark_on_an_empty_bar_belongs_to_the_view() {
        let state = state();
        assert!(state.active());
        assert_eq!(state.key(Key::Char('q')), Some(Action::Write));
        assert_eq!(state.key(Key::Char('?')), Some(Action::View));
        assert_eq!(state.key(Key::Enter), Some(Action::View));
        assert_eq!(Typing { bar_empty: false, ..state.clone() }.key(Key::Enter), Some(Action::Write));
        assert_eq!(Typing { bar_empty: false, ..state.clone() }.key(Key::Char('?')), Some(Action::Write));
        assert_eq!(Typing { bar_focused: true, ..state.clone() }.key(Key::Char('q')), None);
        assert_eq!(Typing { focus: Focus::Nav, ..state }.key(Key::Char('q')), None);
    }

    #[test]
    fn selected_conversations_return_to_typing_only_for_i_escape_and_end() {
        let mut state = state();
        let thread = state.conversation.clone();
        state.selecting = Some(&thread);
        assert!(!state.active());
        assert_eq!(state.key(Key::Char('i')), Some(Action::Unselect(false)));
        assert_eq!(state.key(Key::Esc), Some(Action::Unselect(false)));
        assert_eq!(state.key(Key::End), Some(Action::Unselect(true)));
        assert_eq!(state.key(Key::Char('q')), Some(Action::View));
        assert!(!state.forget());
        assert!(Typing { bar_focused: true, ..state.clone() }.forget());
        let other = Conversation::Thread(ThreadId::generate());
        assert!(Typing { selecting: Some(&other), ..state }.forget());
    }

    #[test]
    fn latest_and_scroll_differ_between_a_thread_and_the_other_conversations() {
        let state = state();
        assert_eq!(state.key(Key::Up), Some(Action::SelectLatest));
        assert_eq!(state.key(Key::End), Some(Action::Scroll));
        assert_eq!(state.key(Key::PageDown), Some(Action::Scroll));
        assert_eq!(Typing { thread: false, ..state.clone() }.key(Key::End), Some(Action::LatestThenTyping));
        assert!(!Typing { page_covers: true, ..state.clone() }.active());
        assert!(!Typing { prompt_covers: true, ..state.clone() }.active());
        assert_eq!(Typing { conversation: Conversation::None, ..state }.key(Key::Up), None);
    }
}
