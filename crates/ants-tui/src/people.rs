//! The people in the nav: the team's other humans, each online while any device of theirs keeps a presence
//! ([`Online`]), with the unread messages they sent the human; and what the direct-message view
//! ([`super::dm`]) reads besides the live feed.

use std::collections::HashSet;

use ants_proto::UserId;
use anyhow::Result;
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};

use super::dm::{self, Dms};
use super::model::Data;
use super::style;
use std::collections::HashMap;
#[derive(Debug, Default)]
pub struct Online {
    pub online: HashMap<UserId, std::time::Instant>,
}

/// What is known of the other humans.
#[derive(Debug, Default)]
pub struct People {
    /// The humans with a device following, once read; unknown until then, or while the presences cannot be read.
    online: Option<HashSet<UserId>>,
    /// Whether a failure to read the presences was told: only the first is.
    told: bool,
    /// The threads with messages between the human and each other user.
    pub dms: Dms,
}

impl People {
    /// Whether `human` has a device following; None while unknown.
    pub fn online(&self, human: &UserId) -> Option<bool> {
        self.online.as_ref().map(|online| online.contains(human))
    }

    /// Take the presences read: what to tell of a failure, the first time only, as the UI goes on without them.
    pub fn read(&mut self, read: Result<HashSet<UserId>>) -> Option<String> {
        match read {
            Ok(online) => self.online = Some(online),
            Err(e) if !self.told => {
                self.told = true;
                return Some(format!("not showing who is online: {e:#}"));
            }
            Err(e) => tracing::debug!("reading the presences: {e:#}"),
        }
        None
    }
}

/// How a person shows in the nav: online or not, and how many messages from that person the human has not read.
pub fn nav_line(data: &Data, person: &UserId) -> Line<'static> {
    let (mark, color) = match data.people.online(person) {
        Some(true) => ("●", style::CONNECTED),
        Some(false) => ("○", Color::DarkGray),
        None => ("·", Color::DarkGray),
    };
    let mut spans = vec![Span::styled(mark, Style::new().fg(color)), Span::raw(format!(" {person}"))];
    let unread = dm::unread(data, person);
    if unread > 0 {
        spans.push(Span::styled(format!(" {unread}"), Style::new().fg(Color::Yellow).bold()));
    }
    Line::from(spans)
}

/// What `Io` read.
pub enum Event {
    /// The humans online, or why they could not be read.
    Online(Result<HashSet<UserId>>),
}

/// The presences followed, tried again every [`PRESENCE_HEARTBEAT`] while they cannot be.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::live::user;

    #[test]
    fn presences_are_unknown_until_read_and_a_failure_is_told_once() {
        let mut people = People::default();
        assert_eq!(people.online(&user("bob")), None);
        assert!(people.read(Err(anyhow::anyhow!("denied"))).is_some_and(|t| t.contains("not showing who is online")));
        assert_eq!(people.read(Err(anyhow::anyhow!("denied"))), None, "told once");
        people.read(Ok(HashSet::from([user("bob")])));
        assert_eq!((people.online(&user("bob")), people.online(&user("carol"))), (Some(true), Some(false)));
        people.read(Err(anyhow::anyhow!("timed out")));
        assert_eq!(people.online(&user("bob")), Some(true), "what was read stays");
    }
}
