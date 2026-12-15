//! The time the daemon itself holds a prompt: a tool request waiting on a human's decision, an `ask_ant` call waiting
//! on its reply. A prompt held shows no progress through no fault of its harness, so the watch for silence
//! ([`crate::daemon`]'s stall limits) stops counting while it is.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use ants_proto::ThreadId;
use tokio::sync::watch;

use crate::sync::MutexExt as _;

/// How many holds each thread's prompt has now, shared by the ant's approver, its MCP server and its inbox.
#[derive(Clone, Default)]
pub struct Held(Arc<Mutex<HashMap<ThreadId, watch::Sender<usize>>>>);

/// A hold on a thread's prompt, released on drop.
#[must_use = "the hold ends as the guard drops"]
pub struct Hold {
    held: Held,
    thread: ThreadId,
}

/// What the holds on a thread's prompt are now, and when they change.
pub struct Watch {
    held: Held,
    thread: ThreadId,
    holds: watch::Receiver<usize>,
}

impl Held {
    /// Hold the prompt of `thread` until the guard drops.
    pub fn hold(&self, thread: &ThreadId) -> Hold {
        self.sender(thread, |holds| holds.send_modify(|held| *held += 1));
        Hold { held: self.clone(), thread: thread.clone() }
    }

    /// Watch the holds on the prompt of `thread`.
    pub fn watch(&self, thread: &ThreadId) -> Watch {
        let holds = self.sender(thread, watch::Sender::subscribe);
        Watch { held: self.clone(), thread: thread.clone(), holds }
    }

    fn sender<R>(&self, thread: &ThreadId, with: impl FnOnce(&watch::Sender<usize>) -> R) -> R {
        let mut threads = self.0.locked();
        with(threads.entry(thread.clone()).or_insert_with(|| watch::channel(0).0))
    }

    /// Forget `thread` once nothing holds or watches it.
    fn tidy(&self, thread: &ThreadId) {
        let mut threads = self.0.locked();
        if threads.get(thread).is_some_and(|holds| *holds.borrow() == 0 && holds.receiver_count() == 0) {
            threads.remove(thread);
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.held.sender(&self.thread, |holds| holds.send_modify(|held| *held = held.saturating_sub(1)));
        self.held.tidy(&self.thread);
    }
}

impl Watch {
    /// Whether the prompt is held now.
    pub fn is_held(&self) -> bool {
        *self.holds.borrow() > 0
    }

    /// Wait until the holds change; never ends once the thread is forgotten, which it is not while watched.
    pub async fn changed(&mut self) {
        if self.holds.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let (held, thread) = (self.held.clone(), self.thread.clone());
        // The receiver is still alive while this runs, so tidy once it is gone.
        drop(std::mem::replace(&mut self.holds, watch::channel(0).1));
        held.tidy(&thread);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_thread_is_held_while_any_hold_lives_and_the_watch_hears_of_it() {
        let held = Held::default();
        let a = ThreadId::generate();
        let mut watch = held.watch(&a);
        assert!(!watch.is_held());
        let first = held.hold(&a);
        watch.changed().await;
        assert!(watch.is_held());
        let second = held.hold(&a);
        drop(first);
        assert!(watch.is_held(), "one hold is left");
        drop(second);
        assert!(!watch.is_held());
    }

    #[tokio::test]
    async fn a_thread_nothing_holds_or_watches_is_forgotten() {
        let held = Held::default();
        let a = ThreadId::generate();
        drop(held.hold(&a));
        assert!(held.0.locked().is_empty());
        let watch = held.watch(&a);
        let hold = held.hold(&a);
        drop(watch);
        assert!(!held.0.locked().is_empty(), "still held");
        drop(hold);
        assert!(held.0.locked().is_empty());
    }

    #[tokio::test]
    async fn a_watch_started_while_held_sees_it() {
        let held = Held::default();
        let a = ThreadId::generate();
        let _hold = held.hold(&a);
        assert!(held.watch(&a).is_held());
    }
}
