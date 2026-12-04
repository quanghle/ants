//! Which messages a [`Pull`](super::Pull) took of its consumer, and which of those are settled, acked or terminated: a
//! consumer created again delivers them once more.

use std::collections::HashSet;
use std::ops::RangeInclusive;
use std::time::{Duration, SystemTime};

use async_nats::jetstream::consumer::SequenceInfo;
use async_nats::jetstream::message;

/// How many ranges of messages not seen to arrive are kept apart; past it the oldest two become one.
const UNSEEN: usize = 64;

/// The messages taken, by stream sequence. A consumer delivers each for the first time in their order, so all up to the
/// newest came, but for those of a delivery that never did.
pub(super) struct Taken {
    newest: u64,
    /// When the newest was stored: one stored later with a lower sequence is of a stream created anew.
    until: SystemTime,
    /// The consumer's sequence of the last delivery: a gap shows that others went missing.
    delivery: u64,
    missed: bool,
    /// Where deliveries went missing, and what the consumer had delivered but not all acked before the first one.
    unseen: Vec<RangeInclusive<u64>>,
    /// Those taken and not settled, with when they were stored.
    open: HashSet<(u64, SystemTime)>,
    any: bool,
    created_again: bool,
}

impl Taken {
    /// None yet, of a consumer that delivered up to `delivered`: those up to `floor`, its ack floor, are settled.
    pub(super) fn after(floor: &SequenceInfo, delivered: &SequenceInfo) -> Self {
        let (floor, newest) = (floor.stream_sequence, delivered.stream_sequence);
        Self {
            newest,
            until: delivered.last_active.map_or_else(SystemTime::now, SystemTime::from),
            delivery: delivered.consumer_sequence,
            missed: false,
            unseen: (floor < newest).then_some(floor + 1..=newest).into_iter().collect(),
            open: HashSet::new(),
            any: false,
            created_again: false,
        }
    }

    /// The consumer was created again: it delivers messages anew.
    pub(super) fn created_again(&mut self) {
        self.created_again = true;
    }

    /// From when on messages are not settled, by when they were stored; None when none was taken yet.
    pub(super) fn place(&self) -> Option<SystemTime> {
        let open = self.open.iter().map(|(_, stored)| *stored).min();
        self.any.then(|| open.unwrap_or(self.until + Duration::from_nanos(1)))
    }

    /// Take the message `info` tells of. False when it was settled before its consumer was created again.
    pub(super) fn take(&mut self, info: &message::Info<'_>) -> bool {
        let (seq, stored) = (info.stream_sequence, SystemTime::from(info.published));
        self.missed |= info.consumer_sequence != self.delivery + 1;
        self.delivery = info.consumer_sequence;
        if seq <= self.newest && stored > self.until {
            (self.newest, self.missed) = (0, true);
            self.unseen.clear();
            self.open.clear();
        }
        if seq > self.newest {
            if std::mem::take(&mut self.missed) && self.newest + 1 < seq {
                self.unseen.push(self.newest + 1..=seq - 1);
                if self.unseen.len() > UNSEEN {
                    let next = self.unseen.remove(1);
                    self.unseen[0] = *self.unseen[0].start()..=*next.end();
                }
            }
            (self.newest, self.until) = (seq, stored);
        } else if self.created_again
            && !self.open.contains(&(seq, stored))
            && !self.unseen.iter().any(|unseen| unseen.contains(&seq))
        {
            return false;
        }
        self.any = true;
        self.open.insert((seq, stored));
        true
    }

    /// The message `info` tells of was acked or terminated.
    pub(super) fn settle(&mut self, info: &message::Info<'_>) {
        self.open.remove(&(info.stream_sequence, info.published.into()));
    }
}
