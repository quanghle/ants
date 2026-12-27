//! A change to how the human holds a thread.

use ants_proto::Reminder;
use chrono::{DateTime, Utc};

/// A change to how the human holds a thread: on, or off again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Pin(bool),
    /// Notices of the thread held back for the configured mute duration.
    Mute(bool),
    Archive(bool),
    /// Done for every human, as of the last message, post or note.
    Done(bool),
    /// Off the human's home until then, or until an item for it arrives; None ends the snooze.
    Snooze(Option<DateTime<Utc>>),
    /// A reminder of the thread for the human, in place of any other; None clears it, done or cancelled.
    Remind(Option<Reminder>),
}

impl Change {
    /// What it did, after the thread's name: `pinned`, `no longer done`.
    pub fn done_line(&self, changed: bool) -> &'static str {
        match (self, changed) {
            (Self::Pin(true), true) => "pinned",
            (Self::Pin(true), false) => "already pinned",
            (Self::Pin(false), true) => "unpinned",
            (Self::Pin(false), false) => "not pinned",
            (Self::Mute(true), _) => "muted: no notice of it reaches this human's devices",
            (Self::Mute(false), true) => "unmuted",
            (Self::Mute(false), false) => "not muted",
            (Self::Archive(true), true) => "archived; its messages and its work stay as they are",
            (Self::Archive(true), false) => "already archived",
            (Self::Archive(false), true) => "unarchived",
            (Self::Archive(false), false) => "not archived",
            (Self::Done(true), true) => "done",
            (Self::Done(true), false) => "already done",
            (Self::Done(false), true) => "no longer done",
            (Self::Done(false), false) => "not done",
            (Self::Snooze(Some(_)), _) => "snoozed: off home until then, or until something for this human arrives",
            (Self::Snooze(None), true) => "no longer snoozed",
            (Self::Snooze(None), false) => "not snoozed",
            (Self::Remind(Some(_)), _) => "to remind of: on home and pushed once due",
            (Self::Remind(None), true) => "reminder cleared",
            (Self::Remind(None), false) => "no reminder to clear",
        }
    }
}
