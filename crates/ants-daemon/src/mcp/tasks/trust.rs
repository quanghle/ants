//! Whether a thread may change the tasks: a change is refused on an untrusted thread, and on the thread of an attempt,
//! live or ended, at a task of untrusted origin, all but the attempt's own declarations ([`Hub::writer_trust`]).

use ants_client::tasks::TaskHistory;
use ants_proto::provider::{Origin, Starter};
use ants_proto::{Envelope, TaskDue, ThreadId, UserId};

use super::show::read_task;
use crate::mcp::Hub;

/// Why a change of the tasks is refused on an untrusted thread.
const UNTRUSTED: &str = "this thread is untrusted: a webhook or schedule started it, or the trail run whose step it \
                         answers; tasks are only created from it, into the board lead's triage, and changed only from \
                         trusted threads, and read from any";

/// An attempt at a task of untrusted origin on a thread, live or ended ([`Hub::untrusted_attempt`]): the origin a trail
/// run started there takes, and why, for a refusal to say.
pub(in crate::mcp) struct UntrustedAttempt {
    pub(in crate::mcp) origin: Origin,
    pub(in crate::mcp) why: String,
}

/// Whether a thread is trusted for the writes of the task and team tools ([`Hub::writer_trust`]).
pub(in crate::mcp) enum WriterTrust {
    Trusted,
    /// The thread is untrusted: a webhook or schedule started it, or the trail run whose step it answers.
    Thread,
    /// An attempt at a task of untrusted origin works or worked on the trusted thread, or whether one does cannot be
    /// read.
    Attempt(UntrustedAttempt),
}

/// Why a change of the tasks other than the attempt's own declarations is refused on the thread of `attempt`.
fn untrusted_attempt(attempt: &UntrustedAttempt) -> String {
    format!(
        "{}, so this thread is untrusted: tasks are only created from it, into the board lead's triage, and changed \
         only from trusted threads, and read from any; an attempt working here still declares where its own task \
         stands with task_wait, task_done or task_release",
        attempt.why
    )
}

impl Hub {
    /// Refuse a change of the tasks from `thread` unless it handles a message and is trusted, a live attempt at a
    /// task of untrusted origin working there making it untrusted ([`Hub::writer_trust`]).
    pub(super) async fn may_write(&self, thread: &ThreadId) -> Result<(), String> {
        let current = self
            .handling(thread)
            .ok_or("no message is being handled on this thread; tasks are changed only while one is")?;
        match self.writer_trust(thread, &current).await? {
            WriterTrust::Trusted => Ok(()),
            WriterTrust::Thread => Err(UNTRUSTED.to_owned()),
            WriterTrust::Attempt(attempt) => Err(untrusted_attempt(&attempt)),
        }
    }

    /// Refuse a declaration from `thread` unless it handles a message and the thread itself is trusted, whatever the
    /// origin of the task its attempt works on: [`Self::may_declare`] then checks the task declared for.
    pub(super) async fn may_write_thread(&self, thread: &ThreadId) -> Result<(), String> {
        let current = self
            .handling(thread)
            .ok_or("no message is being handled on this thread; tasks are changed only while one is")?;
        if self.trusted(thread, &current).await? { Ok(()) } else { Err(UNTRUSTED.to_owned()) }
    }

    /// Refuse a declaration of `held`, the task in hand, from `thread`, a trusted thread ([`Self::may_write_thread`]):
    /// the attempt working on `thread` declares where its own task stands whatever that task's origin, never refused
    /// for want of reading it, while one naming another task this ant holds is refused where a live attempt at a task
    /// of untrusted origin works, as any other change is.
    pub(super) async fn may_declare(&self, thread: &ThreadId, held: &TaskDue) -> Result<(), String> {
        if held.thread.as_ref() == Some(thread) {
            return Ok(());
        }
        match self.untrusted_attempt(thread).await {
            Some(attempt) => Err(untrusted_attempt(&attempt)),
            None => Ok(()),
        }
    }

    /// Why a task created from `thread` is of untrusted origin, None when it is not: refused unless the thread handles
    /// a message, and untrusted when the thread is, or when a live attempt at a task of untrusted origin works there
    /// ([`Hub::writer_trust`]), the task then going to the board lead's triage.
    pub(super) async fn may_create(&self, thread: &ThreadId) -> Result<Option<String>, String> {
        let current = self
            .handling(thread)
            .ok_or("no message is being handled on this thread; tasks are created only while one is")?;
        Ok(match self.writer_trust(thread, &current).await? {
            WriterTrust::Trusted => None,
            WriterTrust::Thread => Some("this thread is untrusted".to_owned()),
            WriterTrust::Attempt(attempt) => Some(attempt.why),
        })
    }

    /// Whether `thread`, handling `current`, is trusted for the writes of the task and team tools: untrusted when the
    /// thread is ([`Hub::trusted`]), or when a live attempt at a task of untrusted origin works there, or whether one
    /// does cannot be read ([`Hub::untrusted_attempt`]), as for a trail run started there ([`Hub::run_origin`]).
    pub(in crate::mcp) async fn writer_trust(
        &self,
        thread: &ThreadId,
        current: &Envelope,
    ) -> Result<WriterTrust, String> {
        Ok(match self.run_origin(thread, current).await? {
            (_, Some(attempt)) => WriterTrust::Attempt(attempt),
            (origin, None) if !origin.trusted() => WriterTrust::Thread,
            _ => WriterTrust::Trusted,
        })
    }

    /// What makes a trail run started from `thread`, a trusted thread, untrusted (decision ants-ck040, C4): a live
    /// attempt of this ant at a task of untrusted origin working there, or one the ant was woken for there before, live
    /// or not, as the session holds its text ([`Settled::untrusted_task`]). The run then takes a webhook's origin by the
    /// task's creator, the webhook that created it or the ant that passed its text on (a task keeps no origin of
    /// its own, only its creator and the thread it was created on), as a run started on a webhook's thread would.
    /// When either cannot be read, a webhook's origin by this ant, failing closed. None when no such attempt works or
    /// worked there.
    ///
    /// [`Settled::untrusted_task`]: crate::provider::origins::Settled::untrusted_task
    pub(in crate::mcp) async fn untrusted_attempt(&self, thread: &ThreadId) -> Option<UntrustedAttempt> {
        let webhook = |user: UserId| Origin { by: Starter::Webhook { user }, channel: None };
        let unread = |e: String| {
            tracing::warn!(%thread, error = e, "reading whether a task of untrusted origin is worked on the thread");
            Some(UntrustedAttempt {
                origin: webhook(self.ant.clone()),
                why: format!("whether this thread works on a task of untrusted origin cannot be read ({e})"),
            })
        };
        if let Some(access) = self.tasks.get() {
            let held = match self.held_on(thread).await {
                Ok(held) => held,
                Err(e) => return unread(e),
            };
            if let Some(held) = held {
                match read_task(access, &held.task).await {
                    Ok(TaskHistory { task, .. }) if task.untrusted => {
                        return Some(UntrustedAttempt {
                            why: format!("this thread works on task {}, of untrusted origin", task.id),
                            origin: webhook(task.created_by),
                        });
                    }
                    Ok(_) => {}
                    Err(e) => return unread(e),
                }
            }
        }
        let earlier = match self.settled_of(thread).await {
            Ok(settled) => settled.and_then(|s| s.untrusted_task),
            Err(e) => return unread(format!("{e:#}")),
        };
        let (task, by) = match earlier {
            Some(worked) => (worked.task, worked.created_by),
            None => {
                let attempt = self.task_attempt(thread)?;
                (attempt.task.clone(), attempt.untrusted_by.clone()?)
            }
        };
        Some(UntrustedAttempt {
            why: format!("this thread worked on task {task}, of untrusted origin"),
            origin: webhook(by),
        })
    }
}
