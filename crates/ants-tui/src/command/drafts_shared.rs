//! The drafts of the conversations: the bar's text belongs to the conversation it was typed in (a thread, a channel, a
//! person, or none), the drafts of the others kept apart until they show again.

use std::collections::HashMap;

use ratatui::style::Style;
use ratatui::text::Span;

use super::{Conversation, Draft};
use crate::style;

/// What the nav and the lists show by a conversation holding a draft.
const MARK: &str = " ✎";

#[derive(Debug, Default)]
pub struct Drafts {
    /// The conversation the bar's text belongs to.
    here: Conversation,
    /// Whether the bar holds text.
    held: bool,
    /// The drafts of the other conversations.
    kept: HashMap<Conversation, Draft>,
    /// The texts being sent, each with the conversation it was typed in.
    sending: Vec<(String, Conversation)>,
}

impl Drafts {
    /// The conversation the bar's text belongs to.
    pub fn here(&self) -> &Conversation {
        &self.here
    }

    /// Whether `conversation` holds a draft.
    pub fn holds(&self, conversation: &Conversation) -> bool {
        if *conversation == self.here {
            return self.held;
        }
        self.kept.get(conversation).is_some_and(|draft| !draft.is_empty())
    }

    /// The mark of a draft by `conversation`, if it holds one.
    pub fn mark(&self, conversation: &Conversation) -> Option<Span<'static>> {
        self.holds(conversation).then(|| Span::styled(MARK, Style::new().fg(style::INFO)))
    }

    /// Remember that `text` being sent was typed in `conversation`.
    pub fn sending(&mut self, text: &str, conversation: Conversation) {
        self.sending.push((text.to_owned(), conversation));
    }

    /// Take that `text` was sent or failed: the conversation it was typed in, if it was being sent.
    pub fn sent(&mut self, text: &str) -> Option<Conversation> {
        let at = self.sending.iter().position(|(sending, _)| sending == text)?;
        Some(self.sending.remove(at).1)
    }

    /// The drafts of the conversations not shown.
    pub fn kept(&self) -> impl Iterator<Item = (&Conversation, &Draft)> {
        self.kept.iter()
    }

    /// Drop the drafts of the conversations not shown.
    pub fn forget(&mut self) {
        self.kept.clear();
    }

    /// Change the shown conversation, swapping its draft with the bar's current draft.
    pub fn follow(&mut self, here: Conversation, swap: impl FnOnce(Draft) -> (Draft, bool)) {
        if self.here != here {
            let draft = self.kept.remove(&here).unwrap_or_default();
            let (left, held) = swap(draft);
            let there = std::mem::replace(&mut self.here, here);
            if !left.is_empty() {
                self.kept.insert(there, left);
            }
            self.held = held;
        }
    }

    /// Record whether the bar holds a draft for the conversation currently shown.
    pub fn held(&mut self, held: bool) {
        self.held = held;
    }

    /// Keep `draft` for `conversation` unless it holds one already: whether it was kept.
    pub fn keep(&mut self, conversation: Conversation, draft: Draft) -> bool {
        if self.holds(&conversation) {
            return false;
        }
        self.kept.insert(conversation, draft);
        true
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::ThreadId;

    use super::*;

    #[test]
    fn keeps_drafts_apart_and_recalls_the_conversation_of_a_send() {
        let (a, b) = (Conversation::Thread(ThreadId::generate()), Conversation::Thread(ThreadId::generate()));
        let mut drafts = Drafts::default();
        assert!(drafts.keep(a.clone(), Draft::of("one", None, None)));
        assert!(drafts.keep(b.clone(), Draft::of("two", None, None)));
        assert!(!drafts.keep(a.clone(), Draft::of("again", None, None)));
        assert!(drafts.holds(&a));
        assert!(!drafts.holds(&Conversation::None));
        assert_eq!(
            drafts.kept().map(|(c, d)| (c.clone(), d.text())).collect::<std::collections::HashMap<_, _>>(),
            [(a.clone(), "one".to_owned()), (b, "two".to_owned())].into()
        );
        drafts.follow(a.clone(), |draft| {
            assert_eq!(draft.text(), "one");
            (Draft::of("left", None, None), true)
        });
        assert!(drafts.holds(&a));
        assert!(drafts.holds(&Conversation::None));
        drafts.held(false);
        assert!(!drafts.holds(&a));
        drafts.sending("one", a.clone());
        assert_eq!(drafts.sent("one"), Some(a.clone()));
        assert_eq!(drafts.sent("one"), None);
        drafts.forget();
        assert!(!drafts.holds(&a));
    }
}
