//! The watch of the work a thread's last turn left running in the background ([`Pool::watch_background`]), for an
//! attempt parked on it (`crate::tasks::waits`): told once, when the work ends ([`BackgroundEnd::Ended`]), seen at the
//! pool's eviction tick ([`Pool::check_background`]), or when the harness running it stops first
//! ([`BackgroundEnd::Stopped`]). The watch follows selected processes across turns for the same wait and harness.

use std::sync::Arc;

use ants_proto::ThreadId;

use super::{Pool, Slot};
use crate::harness::{Background, ProcessWatch};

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
    processes: Box<ProcessWatch>,
    tell: BackgroundTell,
    told: bool,
    binding: Binding,
}

#[derive(PartialEq, Eq)]
enum Binding {
    Callback,
    Pending,
    Wait(u64),
}

impl Watch {
    pub(super) fn holds(&self) -> bool {
        !self.processes.is_empty()
    }

    pub(super) fn running(&self) -> impl Iterator<Item = &Background> {
        self.processes.running()
    }

    /// Tell [`BackgroundEnd::Ended`] when none of the work runs any more: whether it did.
    fn ended(&mut self) -> bool {
        if self.told {
            return false;
        }
        self.processes.refresh();
        if !self.processes.is_empty() {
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
        self.processes.refresh();
        let end = if self.processes.is_empty() { BackgroundEnd::Ended } else { BackgroundEnd::Stopped };
        (self.tell)(end);
    }
}

impl Pool {
    /// Watch the work the last turn of the thread's live harness numbered `harness` ([`crate::harness::Reply::harness`])
    /// left running in the background that `pick` keeps of it, telling `tell` once that ends or the harness stops
    /// first. Returns the selected commands, or `None` if the harness is gone or replaced. If the selected work
    /// already exited, reports its end immediately. Replaces an earlier watch without reporting its outcome.
    pub fn watch_background(
        &self,
        thread: &ThreadId,
        harness: u64,
        pick: impl FnOnce(Vec<Background>) -> Vec<Background>,
        tell: BackgroundTell,
    ) -> Option<Vec<Background>> {
        self.watch_background_from(thread, harness, None, pick, tell)
    }

    /// Use the prompting turn's snapshot to select the commands and recover ancestry when a launcher exits early.
    pub(crate) fn watch_background_from(
        &self,
        thread: &ThreadId,
        harness: u64,
        turn: Option<(&[Background], Option<u64>)>,
        pick: impl FnOnce(Vec<Background>) -> Vec<Background>,
        tell: BackgroundTell,
    ) -> Option<Vec<Background>> {
        let mut slots = self.slots();
        let Some(Slot::Ready(live)) = slots.get_mut(thread) else { return None };
        if live.number != harness {
            return None;
        }
        let mut before = live.watch.take();
        if let Some(before) = &mut before {
            before.told = true;
        }
        let (turn, binding) = match turn {
            Some((turn, token)) => (turn.to_vec(), token.map_or(Binding::Pending, Binding::Wait)),
            None => (live.session.background(), Binding::Callback),
        };
        let left = pick(turn.clone());
        if !left.is_empty() {
            let mut processes = ProcessWatch::new(&left, &turn);
            processes.refresh();
            if processes.is_empty() {
                tell(BackgroundEnd::Ended);
            } else {
                live.watch = Some(Watch { processes: Box::new(processes), tell, told: false, binding });
            }
        }
        if before.is_some() && live.watch.is_none() {
            self.changed.notify_waiters();
        }
        Some(left)
    }

    /// Keep the selected processes across prompts while their wait and harness generation are current.
    pub(crate) fn keep_background_watch(&self, thread: &ThreadId, harness: u64, token: Option<u64>) -> bool {
        let mut slots = self.slots();
        let Some(Slot::Ready(live)) = slots.get_mut(thread) else { return false };
        if live.number != harness {
            return false;
        }
        let Some(watch) = &mut live.watch else { return false };
        if token.is_some_and(|token| watch.binding == Binding::Wait(token)) {
            return true;
        }
        watch.told = true;
        live.watch = None;
        self.changed.notify_waiters();
        false
    }

    /// Bind the watch to the wait record after it is written.
    pub(crate) fn bind_background_watch(&self, thread: &ThreadId, harness: u64, token: u64) {
        if let Some(Slot::Ready(live)) = self.slots().get_mut(thread)
            && live.number == harness
            && let Some(watch) = &mut live.watch
        {
            watch.binding = Binding::Wait(token);
        }
    }

    /// Stop watching a fired wait, including one that reached its deadline.
    pub(crate) fn forget_background_watch(&self, thread: &ThreadId, token: u64) {
        self.forget_background_watch_if(thread, |watched| watched == token);
    }

    /// Drop a command watch from before this attempt ended, leaving later attempts' watches alone.
    pub(crate) fn forget_background_watch_before(&self, thread: &ThreadId, ended_at: u64) {
        self.forget_background_watch_if(thread, |watched| watched < ended_at);
    }

    fn forget_background_watch_if(&self, thread: &ThreadId, matches: impl FnOnce(u64) -> bool) {
        if let Some(Slot::Ready(live)) = self.slots().get_mut(thread)
            && let Some(watch) = &mut live.watch
            && let Binding::Wait(token) = watch.binding
            && matches(token)
        {
            watch.told = true;
            live.watch = None;
            self.changed.notify_waiters();
        }
    }

    /// Tell each watch whose background work ended, at the eviction tick: whether any did.
    pub(super) fn check_background(&self) -> bool {
        let mut ended = false;
        for slot in self.slots().values_mut() {
            if let Slot::Ready(live) = slot
                && let Some(watch) = &mut live.watch
                && watch.ended()
            {
                // Task waits retain the completed watch until their recorded outcome settles.
                if watch.binding == Binding::Callback {
                    live.watch = None;
                }
                ended = true;
            }
        }
        ended
    }
}
