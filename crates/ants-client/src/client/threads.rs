//! One thread read alone, and the threads a pull request is linked to: what a page of a pull request shows beside it
//! with the rights of a web device (direct gets naming no subject on the stream and on the task log).

use std::collections::BTreeSet;

use crate::tasks::TaskHistory;
use ants_proto::{Assignee, TaskChange, ThreadId, Timeline, Timelines, UserId};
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
    /// One stored message over HTTP, preserving its wire type.
    pub async fn http_message(&self, id: &ants_proto::Uuid) -> Result<Option<ants_proto::api::Message>, Error> {
        if !self.http() {
            return Err(Error::invalid("reading the message", "HTTP is required"));
        }
        self.public("reading the message", "GET", &format!("messages/{id}"), None::<&()>, None).await
    }

    /// Write a typed message to the HTTP service, returning the stored message.
    pub async fn http_write_message(
        &self,
        message: ants_proto::api::WritableMessage,
        id: &ants_proto::Uuid,
    ) -> Result<ants_proto::api::WritableMessage, Error> {
        if !self.http() {
            return Err(Error::invalid("writing the message", "HTTP is required"));
        }
        self.public("writing the message", "POST", "messages", Some(&message), Some(&id.to_string()))
            .await?
            .ok_or_else(|| Error::invalid("writing the message", "service returned no stored message"))
    }

    /// Store an attachment under its message's subject before publishing the reference.
    pub async fn http_attachment(
        &self,
        handle: &ants_proto::AttachmentHandle,
        attachment: &ants_proto::Attachment,
        bytes: Vec<u8>,
    ) -> Result<(), Error> {
        const WHAT: &str = "storing the attachment";
        if !self.http() {
            return Err(Error::invalid(WHAT, "HTTP is required"));
        }
        let id = attachment.id.to_string();
        let tail = format!(
            "attachments?id={id}&message={}&name={}&mime={}",
            ants_proto::api::encode_query(&handle.message_subject()),
            ants_proto::api::encode_query(&attachment.name),
            ants_proto::api::encode_query(&attachment.mime)
        );
        let request =
            crate::api::HttpRequest::new("POST", self.route(WHAT, &tail)?, bytes).header("Idempotency-Key", id);
        let answer = self.transport.call(request).await.map_err(|e| Error::api(WHAT, e))?;
        if answer.status >= 400 {
            return Err(Error::api(WHAT, answer.into_error()));
        }
        Ok(())
    }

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

/// Harness usage reported by prompt ends on a task's assigned threads.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskSpend {
    pub prompts: u64,
    pub tokens: u64,
    /// US dollars.
    pub cost: f64,
}

// The task retains only a bounded set of threads. Recover older ones from starts, and keep the
// snapshot links too in case an earlier event could not be read.
fn attempts(history: &TaskHistory) -> BTreeSet<(&ThreadId, &UserId)> {
    let mut keys = BTreeSet::new();
    for (_, event) in &history.events {
        if let TaskChange::AttemptStarted { ant, thread, .. } = &event.change {
            keys.insert((thread, ant));
        }
    }
    for link in &history.task.threads {
        if let Assignee::Ant { ant } = &link.assignee {
            keys.insert((&link.thread, ant));
        }
    }
    if let Some(attempt) = &history.task.attempt {
        keys.insert((&attempt.thread, &attempt.ant));
    }
    keys
}

/// Count each reported run on an attempt's thread once, including retries of the same message.
pub fn task_spend(history: &TaskHistory, timelines: &Timelines) -> TaskSpend {
    let mut spend = TaskSpend::default();
    spend.add(&attempts(history), timelines);
    spend
}

impl TaskSpend {
    fn add(&mut self, keys: &BTreeSet<(&ThreadId, &UserId)>, timelines: &Timelines) {
        for run in timelines.ends() {
            if keys.contains(&(&run.thread_id, &run.ant)) {
                self.prompts += 1;
                self.tokens = self.tokens.saturating_add(run.end.tokens);
                self.cost += run.end.cost;
            }
        }
    }
}

impl Client {
    /// Read only this thread's timeline subjects. Empty bounds cover every retained record, even
    /// for thread ids without a timestamp. Each prompt end keeps its original reporting time.
    pub async fn timeline(&self, thread: &ThreadId, bounds: ThreadBounds) -> Result<Timelines, Error> {
        let mut reader = self.reader(Window { since: bounds.since, until: bounds.until, ..Window::default() });
        let filter = format!("ants.timeline.{thread}.>");
        let mut timeline = Timelines::default();
        while !reader.done {
            reader
                .read(&filter, |_, stored| {
                    if let Ok(record) = serde_json::from_slice::<Timeline>(&stored.payload)
                        && record.thread_id == *thread
                    {
                        timeline.add(&stored.subject, record);
                    }
                })
                .await?;
        }
        Ok(timeline)
    }

    /// Sum lifetime usage across all known attempts, reading each distinct thread once.
    pub async fn task_spend(&self, history: &TaskHistory) -> Result<TaskSpend, Error> {
        let mut total = TaskSpend::default();
        let keys = attempts(history);
        let threads: BTreeSet<_> = keys.iter().map(|&(thread, _)| thread).collect();
        for thread in threads {
            let timeline = self.timeline(thread, ThreadBounds::default()).await?;
            total.add(&keys, &timeline);
        }
        Ok(total)
    }
}
