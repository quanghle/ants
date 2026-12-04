//! Where a consumer that starts with new messages stands, kept in its ant's identity record on the hub: one the hub lost
//! while nothing pulled from it is created again there, rather than after what was stored meanwhile.
//!
//! The place is a time of the hub's, not a stream sequence: one before the messages kept, or from before the stream was
//! created anew, starts with the first message there is. It is written as the consumer is first opened, then at times
//! while it is pulled from, so a consumer created again delivers some messages once more: the ant's marks and the ids of
//! its events tell them.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use ants_proto::Heard;
use async_nats::jetstream::consumer;
use chrono::{DateTime, Utc};

use super::pull::Reading;
use crate::profile::identity::Identity;
use crate::sync::MutexExt as _;

/// How long after a consumer was opened its place is written first: what was delivered before, to a daemon that went,
/// came again by then.
const FIRST: Duration = Duration::from_mins(5);
/// How often the place is written from then on, if the consumer delivered anything.
const EVERY: Duration = Duration::from_hours(1);
/// How often a place that cannot be read is tried, and how far apart.
const READS: u32 = 4;
const READ_AGAIN: Duration = Duration::from_secs(2);

/// The place of one consumer of an ant.
#[derive(Clone)]
pub struct Place {
    identity: Identity,
    /// The consumer's part of the ant's record.
    part: fn(&mut Heard) -> &mut Option<DateTime<Utc>>,
    first: Duration,
    every: Duration,
}

impl Place {
    /// The place of the consumer of channel posts ([`super::chan_consumer`]).
    pub fn posts(identity: Identity) -> Self {
        Self { identity, part: |heard| &mut heard.posts, first: FIRST, every: EVERY }
    }

    /// The place of the consumer of threads marked done ([`crate::provider::events::done`]).
    pub fn dones(identity: Identity) -> Self {
        Self { part: |heard| &mut heard.dones, ..Self::posts(identity) }
    }

    #[cfg(test)]
    pub(super) fn written_every(self, every: Duration) -> Self {
        Self { first: every, every, ..self }
    }

    /// Where the consumer, now missing, is to start: None when it starts with new messages, new itself, deleted on
    /// purpose, or its place unreadable.
    pub(super) async fn read(&self) -> Option<DateTime<Utc>> {
        for left in (0..READS).rev() {
            match self.identity.read().await {
                Ok(record) => return record.and_then(|mut record| *(self.part)(&mut record.heard)),
                Err(e) if left == 0 => {
                    let error = format!("{e:#}");
                    tracing::warn!(error, "reading where a missing consumer stood; it starts with new messages");
                }
                Err(_) => tokio::time::sleep(READ_AGAIN).await,
            }
        }
        None
    }

    /// Note where the consumer `info` tells of stands, unless it has a place.
    pub(super) async fn begin(&self, info: &consumer::Info) {
        let at = info.delivered.last_active.unwrap_or(info.created);
        let at = SystemTime::from(at).into();
        self.write(|place| *place = place.or(Some(at))).await;
    }

    /// Write the place of the consumer read by `reading` at times, for good.
    pub(super) async fn keep(self, reading: Arc<Mutex<Reading>>) {
        let (mut written, mut wait) = (None, self.first);
        loop {
            tokio::time::sleep(std::mem::replace(&mut wait, self.every)).await;
            let at = reading.locked().place();
            if at != written && self.write(|place| *place = at.map(DateTime::from)).await {
                written = at;
            }
        }
    }

    /// Write the place as `change` makes it: whether it is written.
    async fn write(&self, change: impl Fn(&mut Option<DateTime<Utc>>)) -> bool {
        let written = self.identity.hear(|heard| change((self.part)(heard))).await;
        if let Err(e) = &written {
            tracing::warn!(error = format!("{e:#}"), "keeping where a consumer stands");
        }
        written.is_ok()
    }
}
