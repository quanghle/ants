//! What `ants chat` shows of the threads besides their messages: each thread's shared title, done state and TL;DR and
//! the human's snoozes in ants_threads, and what the ants spent on it since a human's last message, and in the UTC day,
//! in ants_sessions. All but the human's own entries are followed (`followed`) rather than read thread by thread.

use std::collections::HashMap;

pub use ants_proto::api::Spent;
use ants_proto::{Acting, Reminders, ThreadDone, ThreadId, ThreadSnoozes, ThreadSummary, UserId};
use anyhow::Result;

/// What was read of the threads besides their messages.
#[derive(Debug, Default)]
pub struct Cards {
    /// Each thread's title a human set, opened where sealed, else `[sealed]`, as `ants thread list` shows it.
    pub titles: HashMap<ThreadId, String>,
    /// Each thread's done state, whether or not a message since reopened it.
    pub done: HashMap<ThreadId, ThreadDone>,
    /// What the `on_behalf_of` of each done state claiming one came to (`crate::people::behalf::Checker`).
    pub done_acting: HashMap<ThreadId, Acting>,
    pub tldr: HashMap<ThreadId, ThreadSummary>,
    /// Whether the TL;DRs were read once.
    pub tldr_read: bool,
    /// What each ant spent on each thread since a human's last message there.
    pub spend: HashMap<ThreadId, Vec<(UserId, Spent)>>,
    /// What each ant spent that UTC day, once read.
    pub today: Option<Vec<(UserId, Spent)>>,
    /// The threads the human snoozed on home.
    pub snoozed: ThreadSnoozes,
    /// The human's reminders.
    pub reminders: Reminders,
    /// Why the last read failed, to tell only once.
    pub failed: Vec<String>,
}

impl Cards {
    /// What the ants spent on `thread` since a human's last message there, if anything is stored.
    pub fn spent(&self, thread: &ThreadId) -> Option<Spent> {
        let by = self.spend.get(thread)?;
        let mut total = Spent::default();
        by.iter().for_each(|(_, s)| total += *s);
        Some(total)
    }

    /// What `ant` spent on `thread` since a human's last message there, if anything is stored.
    pub fn spent_by(&self, thread: &ThreadId, ant: &UserId) -> Option<Spent> {
        self.spend.get(thread)?.iter().find(|(a, _)| a == ant).map(|(_, s)| *s)
    }

    /// What the ants spent that UTC day, once read.
    pub fn today(&self) -> Option<Spent> {
        let mut total = Spent::default();
        self.today.as_ref()?.iter().for_each(|(_, s)| total += *s);
        Some(total)
    }

    /// Who marked a thread `done`: an assistant for its human as [`Acting::label`] names it, a claim not checked
    /// forged.
    pub fn done_by(&self, done: &ThreadDone) -> String {
        let acting = match &done.on_behalf_of {
            None => Acting::Own,
            Some(human) => {
                self.done_acting.get(&done.thread_id).cloned().unwrap_or_else(|| Acting::Forged(human.clone()))
            }
        };
        acting.label(done.by.as_str())
    }

    /// Take `read`, keeping what an unread part had; the reasons of the parts that failed, if they changed.
    pub fn take(&mut self, read: Read) -> Option<String> {
        let mut failed = Vec::new();
        match read.meta {
            Ok((done, tldr)) => {
                (self.done, self.tldr, self.tldr_read) = (done, tldr, true);
                self.done_acting = read.done_acting;
            }
            Err(e) => failed.push(format!("reading the done states and TL;DRs: {e:#}")),
        }
        match read.titles {
            Ok(titles) => self.titles = titles,
            Err(e) => failed.push(format!("reading the titles: {e:#}")),
        }
        match read.spend {
            Ok(spend) => self.spend = spend,
            Err(e) => failed.push(format!("reading the spend: {e:#}")),
        }
        match read.today {
            Ok(today) => self.today = Some(today),
            Err(e) => failed.push(format!("reading the spend: {e:#}")),
        }
        match read.reminders {
            Ok(mut reminders) => {
                self.snoozed = std::mem::take(&mut reminders.snoozed);
                self.reminders = reminders;
            }
            Err(e) => failed.push(format!("reading the reminders and snoozes: {e:#}")),
        }
        failed.dedup();
        if failed == self.failed {
            return None;
        }
        self.failed = failed;
        (!self.failed.is_empty()).then(|| self.failed.join("; "))
    }
}

/// One read: each part, or why it failed.
pub struct Read {
    pub titles: Result<HashMap<ThreadId, String>>,
    pub meta: Result<(HashMap<ThreadId, ThreadDone>, HashMap<ThreadId, ThreadSummary>)>,
    /// What the claims of the done states read came to.
    pub done_acting: HashMap<ThreadId, Acting>,
    pub spend: Result<HashMap<ThreadId, Vec<(UserId, Spent)>>>,
    pub today: Result<Vec<(UserId, Spent)>>,
    /// The human's due times, its snoozes taken into [`Cards::snoozed`].
    pub reminders: Result<Reminders>,
}
