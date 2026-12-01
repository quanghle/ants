//! The watch of the work a thread's last turn left running in the background ([`Pool::watch_background`]), for an
//! attempt parked on it (`crate::tasks::waits`): told once, when the work ends ([`BackgroundEnd::Ended`]), seen at the
//! pool's eviction tick ([`Pool::check_background`]), or when the harness running it stops first, however it stops
//! ([`BackgroundEnd::Stopped`]). No timer of its own: the tick and the harness's slot leaving the pool tell it.

use std::sync::Arc;

use ants_proto::ThreadId;

use super::{Pool, Slot};
use crate::harness::Background;

/// How watched background work ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackgroundEnd {
    /// None of it runs any more.
    Ended,
    /// The harness running it stopped while some of it still ran.
    Stopped,
}

/// What is told how watched background work of a thread ended, with the token it was watched under.
pub type BackgroundTell = Arc<dyn Fn(&ThreadId, u64, BackgroundEnd) + Send + Sync>;

/// The watch of one live harness's background work, kept beside it: dropped with it, it tells how the work ended
/// unless it told already.
pub(super) struct Watch {
    thread: ThreadId,
    token: u64,
    left: Vec<Background>,
    tell: BackgroundTell,
    told: bool,
}

impl Watch {
    /// Tell [`BackgroundEnd::Ended`] when none of the work runs any more: whether it did.
    fn ended(&mut self) -> bool {
        self.left.retain(Background::runs);
        if !self.left.is_empty() {
            return false;
        }
        self.told = true;
        (self.tell)(&self.thread, self.token, BackgroundEnd::Ended);
        true
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        if self.told {
            return;
        }
        self.left.retain(Background::runs);
        let end = if self.left.is_empty() { BackgroundEnd::Ended } else { BackgroundEnd::Stopped };
        (self.tell)(&self.thread, self.token, end);
    }
}

impl Pool {
    /// The work the last turn of the thread's live harness left running in the background, none without a live
    /// harness.
    pub fn background_of(&self, thread: &ThreadId) -> Vec<Background> {
        match self.slots().get(thread) {
            Some(Slot::Ready(live)) => live.session.background(),
            _ => Vec::new(),
        }
    }

    /// Watch the work the last turn of the thread's live harness left running in the background, telling `tell` with
    /// `token` once it ends or the harness stops first: whether some still runs to watch. A watch of the thread
    /// already kept is replaced, untold.
    pub fn watch_background(&self, thread: &ThreadId, token: u64, tell: BackgroundTell) -> bool {
        let mut slots = self.slots();
        let Some(Slot::Ready(live)) = slots.get_mut(thread) else { return false };
        let left = live.session.background();
        if left.is_empty() {
            return false;
        }
        if let Some(mut before) = live.watch.take() {
            before.told = true;
        }
        live.watch = Some(Watch { thread: thread.clone(), token, left, tell, told: false });
        true
    }

    /// Tell each watch whose background work ended, at the eviction tick.
    pub(super) fn check_background(&self) {
        for slot in self.slots().values_mut() {
            if let Slot::Ready(live) = slot
                && live.watch.as_mut().is_some_and(Watch::ended)
            {
                live.watch = None;
            }
        }
    }
}
