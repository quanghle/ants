//! What the sweeper asks of an ant's harness pool, which lives in the task serving the ant: a channel to it, so the
//! sweeper, one task for the whole daemon, never holds the pool.

use ants_proto::ThreadId;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use tokio::sync::{mpsc, oneshot};

use crate::pool::Pool;

/// What is known of a thread's session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionState {
    /// None is stored and no harness is live: the thread's session expired.
    Gone,
    /// A harness is live or one is stored, since `at` when that is known.
    Kept { at: Option<DateTime<Utc>> },
    /// The store could not be read.
    Unknown,
}

/// What the sweeper asks about the threads of one ant.
pub trait Threads: Send + Sync {
    /// Whether work is in flight on the thread: a message of it in hand, its harness starting, a prompt running or
    /// background work watched or still running. None when that could not be asked, which keeps the worktree.
    fn working<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, Option<bool>>;

    /// Refresh the harness's background work before taking the worktree lock for removal.
    fn refresh_background<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, ()>;

    /// Stop the thread's idle harness before its worktree goes, once no work is in flight; false, with the harness left
    /// alone, when some is.
    fn release<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, bool>;

    /// The thread's idle harness and its helpers, by process ID and start time. They do not keep their own checkout.
    /// None when the pool could not be asked.
    fn harnesses<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, Option<Vec<(i32, u64)>>>;

    /// What is known of the thread's session.
    fn session<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, SessionState>;

    /// Tell that the thread's session expired.
    fn expired<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, ()>;
}

enum Asked {
    Working(ThreadId, oneshot::Sender<bool>),
    RefreshBackground(ThreadId, oneshot::Sender<()>),
    Release(ThreadId, oneshot::Sender<bool>),
    Harnesses(ThreadId, oneshot::Sender<Option<Vec<(i32, u64)>>>),
    Session(ThreadId, oneshot::Sender<SessionState>),
    Expired(ThreadId, oneshot::Sender<()>),
}

/// The sweeper's side of the channel to an ant's pool ([`Answers`]).
#[derive(Clone)]
pub struct Link(mpsc::UnboundedSender<Asked>);

/// The ant's side: answers the sweeper with its pool.
pub struct Answers(mpsc::UnboundedReceiver<Asked>);

/// A [`Link`] and the [`Answers`] that serve it.
pub fn channel() -> (Link, Answers) {
    let (tx, rx) = mpsc::unbounded_channel();
    (Link(tx), Answers(rx))
}

impl Link {
    async fn ask<T>(&self, asked: impl FnOnce(oneshot::Sender<T>) -> Asked) -> Option<T> {
        let (tx, rx) = oneshot::channel();
        self.0.send(asked(tx)).ok()?;
        rx.await.ok()
    }
}

impl Threads for Link {
    fn working<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, Option<bool>> {
        Box::pin(self.ask(|tx| Asked::Working(thread.clone(), tx)))
    }

    fn refresh_background<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, ()> {
        Box::pin(async {
            self.ask(|tx| Asked::RefreshBackground(thread.clone(), tx)).await;
        })
    }

    fn release<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, bool> {
        Box::pin(async { self.ask(|tx| Asked::Release(thread.clone(), tx)).await.unwrap_or(false) })
    }

    fn harnesses<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, Option<Vec<(i32, u64)>>> {
        Box::pin(async { self.ask(|tx| Asked::Harnesses(thread.clone(), tx)).await.flatten() })
    }

    fn session<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, SessionState> {
        Box::pin(async { self.ask(|tx| Asked::Session(thread.clone(), tx)).await.unwrap_or(SessionState::Unknown) })
    }

    fn expired<'a>(&'a self, thread: &'a ThreadId) -> BoxFuture<'a, ()> {
        Box::pin(async {
            self.ask(|tx| Asked::Expired(thread.clone(), tx)).await;
        })
    }
}

impl Answers {
    /// Answer the sweeper with `pool` until its link is dropped, then wait for ever: the ant's serving goes on.
    pub async fn serve(mut self, pool: &Pool) {
        while let Some(asked) = self.0.recv().await {
            match asked {
                Asked::Working(thread, tx) => drop(tx.send(pool.working(&thread))),
                Asked::RefreshBackground(thread, tx) => {
                    pool.refresh_background(&thread).await;
                    let _ = tx.send(());
                }
                Asked::Release(thread, tx) => drop(tx.send(pool.release_idle(&thread))),
                Asked::Harnesses(thread, tx) => drop(tx.send(pool.harnesses(&thread).await)),
                Asked::Session(thread, tx) => drop(tx.send(pool.session_of(&thread).await)),
                Asked::Expired(thread, tx) => {
                    pool.tell_expired(&thread).await;
                    let _ = tx.send(());
                }
            }
        }
        std::future::pending::<()>().await;
    }
}
