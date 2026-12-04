//! The watch of the work a thread's last turn left running in the background ([`Pool::watch_background`]), for an
//! attempt parked on it (`crate::tasks::waits`): told once, when the work ends ([`BackgroundEnd::Ended`]), seen at the
//! pool's eviction tick ([`Pool::check_background`]), or when the harness running it stops first, however it stops
//! ([`BackgroundEnd::Stopped`]). No timer of its own: the tick and the harness's slot leaving the pool tell it. The work
//! is read and its watch kept in one step, under the pool's lock, so no stop of the harness falls between them. While
//! watched work runs, its harness is not stopped for another thread's wake, until the thread's next turn, whose end has
//! the work watched anew if the attempt still waits on it.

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

/// What is told how watched background work ended.
pub type BackgroundTell = Arc<dyn Fn(BackgroundEnd) + Send + Sync>;

/// The watch of one live harness's background work, kept beside it: dropped with it, it tells how the work ended
/// unless it told already.
pub(super) struct Watch {
    left: Vec<Background>,
    tell: BackgroundTell,
    told: bool,
    /// Whether a turn ran on the thread since.
    past: bool,
}

impl Watch {
    /// The thread runs another turn.
    pub(super) fn turn_started(&mut self) {
        self.past = true;
    }

    /// Whether its harness is kept for the work: some of it runs, and no turn ran on the thread since.
    pub(super) fn holds(&self) -> bool {
        !self.past && self.left.iter().any(Background::runs)
    }

    /// Tell [`BackgroundEnd::Ended`] when none of the work runs any more: whether it did.
    fn ended(&mut self) -> bool {
        self.left.retain(Background::runs);
        if !self.left.is_empty() {
            return false;
        }
        self.told = true;
        (self.tell)(BackgroundEnd::Ended);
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
        (self.tell)(end);
    }
}

impl Pool {
    /// Watch the work the last turn of the thread's live harness numbered `harness` ([`crate::harness::Reply::harness`])
    /// left running in the background that `pick` keeps of it, telling `tell` once that ends or the harness stops
    /// first: the work watched, empty (and no watch kept) when none of it runs, None when that harness is no longer
    /// live, stopped or replaced by a new one on the thread, so a harness gone is never taken for work that ended. A
    /// watch of the thread already kept is replaced, untold.
    pub fn watch_background(
        &self,
        thread: &ThreadId,
        harness: u64,
        pick: impl FnOnce(Vec<Background>) -> Vec<Background>,
        tell: BackgroundTell,
    ) -> Option<Vec<Background>> {
        let mut slots = self.slots();
        let Some(Slot::Ready(live)) = slots.get_mut(thread) else { return None };
        if live.number != harness {
            return None;
        }
        let left = pick(live.session.background());
        if left.is_empty() {
            return Some(left);
        }
        if let Some(mut before) = live.watch.take() {
            before.told = true;
        }
        live.watch = Some(Watch { left: left.clone(), tell, told: false, past: false });
        Some(left)
    }

    /// Tell each watch whose background work ended, at the eviction tick: whether any did.
    pub(super) fn check_background(&self) -> bool {
        let mut ended = false;
        for slot in self.slots().values_mut() {
            if let Slot::Ready(live) = slot
                && live.watch.as_mut().is_some_and(Watch::ended)
            {
                live.watch = None;
                ended = true;
            }
        }
        ended
    }
}
