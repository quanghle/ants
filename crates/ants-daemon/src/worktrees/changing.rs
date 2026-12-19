//! The order of the changes to one ant's worktrees: the checkouts of its threads run beside each other, each thread's
//! one at a time, while a removal, a prune or the making again of a removed worktree goes alone.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use ants_proto::ThreadId;
use tokio::sync::{OwnedMutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::sync::MutexExt as _;

/// What orders the changes to one ant's worktrees ([`super::Worktrees::changing`]).
#[derive(Default)]
pub(super) struct Changing {
    /// Read by each thread's checkout, written by any change to the ant's worktrees that goes alone.
    ant: RwLock<()>,
    /// One checkout of a thread at a time, while some is under way or waits.
    threads: Mutex<HashMap<ThreadId, Arc<tokio::sync::Mutex<()>>>>,
}

impl Changing {
    /// Held while checking out `thread`'s worktree: beside the checkouts of the ant's other threads, never beside
    /// another of the same thread or a change that goes alone.
    pub(super) async fn thread(&self, thread: &ThreadId) -> Thread<'_> {
        let ant = self.ant.read().await;
        let lock = self.threads.locked().entry(thread.clone()).or_default().clone();
        let guard = lock.clone().lock_owned().await;
        Thread { changing: self, thread: thread.clone(), lock, guard: Some(guard), _ant: ant }
    }

    /// Held for a change to the ant's worktrees that no checkout may run beside.
    pub(super) async fn alone(&self) -> RwLockWriteGuard<'_, ()> {
        self.ant.write().await
    }
}

/// A checkout of a thread under way ([`Changing::thread`]).
pub(super) struct Thread<'a> {
    changing: &'a Changing,
    thread: ThreadId,
    lock: Arc<tokio::sync::Mutex<()>>,
    guard: Option<OwnedMutexGuard<()>>,
    _ant: RwLockReadGuard<'a, ()>,
}

impl Drop for Thread<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        let mut threads = self.changing.threads.locked();
        // Held by the map and this alone: no other checkout of the thread waits.
        if Arc::strong_count(&self.lock) == 2 {
            threads.remove(&self.thread);
        }
    }
}
