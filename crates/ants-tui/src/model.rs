//! The model's shared focus, notice and thread change types.

use chrono::{DateTime, TimeDelta, Utc};

pub mod actions;
pub mod change;
pub mod typing;

pub use actions::{Action, To};
pub use change::Change;

/// A kind of page a stack can find, independently of the other page types.
pub trait Stacked<P>: Sized + 'static {
    fn of(page: &mut P) -> Option<&mut Self>;
}

/// What a thread waits on, as its messages and the ants' progress tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ThreadState {
    /// A tool request, an unread message to the human, or an ant's answer to the human's request.
    WaitingOnMe,
    /// Escalated to a human, a message given up on, or an ant's harness unable to serve it without an answer since.
    Stuck,
    /// An ant is busy on it.
    Working,
    /// An ant has a message on it it did not answer yet.
    WaitingOnAnt,
    Idle,
    /// A human marked it done, and nothing was said on it since.
    Done,
}

impl ThreadState {
    /// The states, as the nav lists them.
    pub const ALL: [Self; 6] =
        [Self::WaitingOnMe, Self::Working, Self::WaitingOnAnt, Self::Stuck, Self::Idle, Self::Done];

    pub fn label(self) -> &'static str {
        match self {
            Self::WaitingOnMe => "waiting on me",
            Self::Stuck => "stuck",
            Self::Working => "working",
            Self::WaitingOnAnt => "waiting on ant",
            Self::Idle => "idle",
            Self::Done => "done",
        }
    }

    /// Where threads in this state sort, the most urgent first.
    pub fn rank(self) -> u8 {
        match self {
            Self::WaitingOnMe => 0,
            Self::Stuck => 1,
            Self::Working => 2,
            Self::WaitingOnAnt => 3,
            Self::Idle => 4,
            Self::Done => 5,
        }
    }

    pub fn color(self) -> ratatui::style::Color {
        use ratatui::style::Color;
        match self {
            Self::WaitingOnMe => Color::Yellow,
            Self::Stuck => Color::Red,
            Self::Working => Color::Green,
            Self::WaitingOnAnt => Color::Cyan,
            Self::Idle => Color::DarkGray,
            Self::Done => Color::Blue,
        }
    }
}

/// Whether keys move in the nav or in the view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Focus {
    Nav,
    View,
}

/// A notice shown by the model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    pub text: String,
    pub at: DateTime<Utc>,
    pub level: Level,
}

/// Whether a notice reports an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Info,
    Error,
}

impl Notice {
    /// Whether a notice is still visible: errors remain until dismissed.
    pub fn visible(&self, now: DateTime<Utc>, for_time: TimeDelta) -> bool {
        self.level == Level::Error || now - self.at < for_time
    }

    /// Keep a notice in the run's log and show it unless an error already waits for a key.
    pub fn keep(
        current: &mut Option<Self>,
        log: &mut Vec<Self>,
        text: impl Into<String>,
        level: Level,
        now: DateTime<Utc>,
        kept: usize,
    ) {
        let notice = Self { text: text.into(), at: now, level };
        if kept == 0 {
            return;
        }
        if log.len() >= kept {
            log.drain(..log.len() - kept + 1);
        }
        log.push(notice.clone());
        if level == Level::Error || current.as_ref().is_none_or(|n| n.level != Level::Error) {
            *current = Some(notice);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_stay_until_dismissed_and_info_notices_expire() {
        let now = Utc::now();
        let age = TimeDelta::seconds(15);
        let info = Notice { text: "ready".into(), at: now, level: Level::Info };
        assert!(info.visible(now + age - TimeDelta::seconds(1), age));
        assert!(!info.visible(now + age, age));
        let error = Notice { level: Level::Error, ..info };
        assert!(error.visible(now + age * 10, age));
    }

    #[test]
    fn only_an_error_replaces_an_error_and_the_oldest_notices_leave_the_log() {
        let now = Utc::now();
        let (mut current, mut log) = (None, Vec::new());
        Notice::keep(&mut current, &mut log, "first", Level::Info, now, 2);
        Notice::keep(&mut current, &mut log, "error", Level::Error, now, 2);
        Notice::keep(&mut current, &mut log, "next", Level::Info, now, 2);
        assert_eq!(current.as_ref().unwrap().text, "error");
        assert_eq!(log.iter().map(|n| n.text.as_str()).collect::<Vec<_>>(), ["error", "next"]);
        Notice::keep(&mut current, &mut log, "last", Level::Error, now, 2);
        assert_eq!(current.as_ref().unwrap().text, "last");
        assert_eq!(log.iter().map(|n| n.text.as_str()).collect::<Vec<_>>(), ["next", "last"]);
        Notice::keep(&mut current, &mut log, "ignored", Level::Info, now, 0);
        assert_eq!(log.len(), 2);
    }
}
