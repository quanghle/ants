//! The command bar's shared status, edit result and conversation draft.

use ants_proto::{ApprovalRequest, ThreadId};

use super::Quoted;
use crate::input::Input;

/// How the bar's status line reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    /// Something runs.
    Busy,
    Done,
    /// Done, with warnings.
    Warn,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub text: String,
    pub tone: Tone,
}

/// What a key did to the bar.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Edited {
    /// Nothing for the UI to do.
    Done,
    /// Enter on this text.
    Submit(String),
    /// Ctrl-G or Ctrl-X Ctrl-E on this text: edit it in the editor.
    Editor(String),
}

/// What the bar holds for a conversation not shown: its text, with the cursor, and what Enter does with it beyond
/// where the conversation sends.
#[derive(Debug, Default)]
pub struct Draft {
    input: Input,
    quoting: Option<(ThreadId, Quoted)>,
    noting: Option<Note>,
}

impl Draft {
    /// The draft of `text`, replying to the message `quoting` or the note `noting` if any.
    pub fn of(text: &str, quoting: Option<(ThreadId, Quoted)>, noting: Option<Note>) -> Self {
        Self { input: Input::from(text), quoting, noting }
    }

    pub fn is_empty(&self) -> bool {
        self.input.is_empty() && self.quoting.is_none() && self.noting.is_none()
    }

    /// The text, its pastes in full.
    pub fn text(&self) -> String {
        self.input.text()
    }

    /// Take the input, quote and note held by the draft.
    pub fn parts(self) -> (Input, Option<(ThreadId, Quoted)>, Option<Note>) {
        (self.input, self.quoting, self.noting)
    }

    /// The draft holding `input` and any quote or note.
    pub fn from_parts(input: Input, quoting: Option<(ThreadId, Quoted)>, noting: Option<Note>) -> Self {
        Self { input, quoting, noting }
    }
}

/// What Enter does with the note in the bar on a tool request.
#[derive(Debug, Clone, PartialEq)]
pub enum Note {
    /// Reject the request, then send the note to its ant on its thread once the rejection is stored.
    Reject(Box<ApprovalRequest>),
    /// Send the note to the request's ant on its thread, the rejection having been refused.
    Reply(Box<ApprovalRequest>),
}

impl Note {
    pub fn request(&self) -> &ApprovalRequest {
        match self {
            Self::Reject(request) | Self::Reply(request) => request,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ants_proto::{Quote, Uuid};

    #[test]
    fn a_draft_keeps_its_input_and_quote_when_taken_apart() {
        let thread = ThreadId::generate();
        let quote = Quoted { id: Uuid::new_v4(), quote: Quote::new("dev-a".parse().unwrap(), "hello"), sealed: true };
        let draft = Draft::of("reply", Some((thread.clone(), quote.clone())), None);
        assert!(!draft.is_empty());
        assert_eq!(draft.text(), "reply");
        let (input, quoting, noting) = draft.parts();
        assert_eq!(quoting, Some((thread, quote)));
        assert!(noting.is_none());
        assert_eq!(Draft::from_parts(input, quoting, noting).text(), "reply");
        assert!(Draft::default().is_empty());
    }
}
