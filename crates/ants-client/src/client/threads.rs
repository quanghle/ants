//! One thread read alone, and the threads a pull request is linked to: what a page of a pull request shows beside it
//! with the rights of a web device (direct gets naming no subject on the stream and on the task log).

use ants_proto::ThreadId;
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

use super::{Client, Reader, Scope, Window};
use crate::error::Error;
use crate::pulls::{self, PullLink, PullThreads};

/// How long before the time its id tells ([`ThreadId::started_at`]) a thread read starts: the clock of the machine
/// that made the id may be behind the stream's.
pub const THREAD_START_SLACK: TimeDelta = TimeDelta::minutes(5);

/// The part of the stream a thread is read from.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadBounds {
    /// From the first message stored at this time or later; by default [`THREAD_START_SLACK`] before the time the
    /// thread's id tells. A thread whose id tells none ([`ThreadId::started_at`]) is read only from a time given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
    /// Up to the last message stored at this time or before, as when the thread is over; by default to the last
    /// stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<DateTime<Utc>>,
}

impl Client {
    /// A reader of the stored messages of `thread` alone, from where it started: the stream is read from the time the
    /// thread started ([`ThreadBounds`]) by the batched direct gets a web device may make, not from its first message,
    /// and the entries of other threads in that window are dropped. The stream has no index of a thread's messages,
    /// so what is read is the traffic of the colony from the thread's start to its end: bound a long-gone thread by
    /// its `until`. Sealed messages are entries marked sealed, as for any reader. Fails when the thread's id tells no
    /// start and `bounds` give none.
    pub fn thread_reader(&self, thread: &ThreadId, bounds: ThreadBounds) -> Result<Reader, Error> {
        let since = bounds.since.or_else(|| thread.started_at().map(|started| started - THREAD_START_SLACK));
        let Some(since) = since else {
            let why = format!("thread {thread}'s id tells no start: give the time to read it from");
            return Err(Error::invalid("reading the thread", why));
        };
        let window = Window {
            scope: Scope::Everything,
            since: Some(since),
            until: bounds.until,
            thread: Some(thread.clone()),
            ..Window::default()
        };
        Ok(self.reader(window))
    }

    /// The threads a pull request is linked to ([`pulls::resolve`]): the task `link` names is read from the log, and
    /// the thread its branch names weighed against the task's own. Fails when the credentials may not read the task
    /// log ([`crate::device::Capabilities::tasks_read`]) while `link` names a task, and when the task's record cannot
    /// be read; a task the log does not hold is a pull request with no linked thread
    /// ([`pulls::Unlinked::NoSuchTask`]).
    pub async fn pull_threads(&self, link: &PullLink) -> Result<PullThreads, Error> {
        let task = match &link.task {
            None => None,
            Some(id) => {
                if !self.session.capabilities.tasks_read {
                    return Err(Error::invalid(
                        "reading the pull request's task",
                        "the credentials may not read the task log",
                    ));
                }
                self.task(id).await?.map(|history| history.task)
            }
        };
        Ok(pulls::resolve(link, task.as_ref()))
    }
}
