//! [`LogSeq`], a message's identity in the messaging log, which every proto type and key naming a message by its place
//! carries instead of a JetStream stream sequence.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

#[cfg(doc)]
use crate::STREAM;

/// A message's place in its colony's messaging log, allocated in commit order: the id read markers, attempt and
/// mention keys, dead letters, summaries and the queue name a message by. The backfill keeps each [`STREAM`] sequence
/// as the message's `log_seq` ([`LogSeq::of_stream`]), so a marker or key written before stays valid. On the wire it
/// is a bare number.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(transparent)]
pub struct LogSeq(u64);

impl LogSeq {
    /// Before the first message: nothing is at or below it.
    pub const ZERO: Self = Self(0);

    /// The `log_seq` of the message at [`STREAM`] sequence `seq`, equal to it.
    pub const fn of_stream(seq: u64) -> Self {
        Self(seq)
    }

    /// The one after it.
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }

    /// The number.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for LogSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for LogSeq {
    type Err = std::num::ParseIntError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse().map(Self)
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;
    use crate::{
        Archived, ChannelReadMarkers, ConsumerPlace, DeadLetter, Envelope, QueuedMessage, ReadMarker, SummaryRequest,
        ThreadDone, ThreadId, ThreadMarks, ThreadSummary, UserId, attempt_key, mention_key, p,
    };

    /// Every proto type and key that names a message by its place takes a [`LogSeq`]: adding one that takes a bare
    /// number, or changing one of these back, fails to compile here.
    #[test]
    fn every_message_identity_is_a_log_seq() {
        fn is(_: LogSeq) {}
        let seq = LogSeq::of_stream(42);
        let marker = ReadMarker { below: seq, read: [seq].into(), unread: [seq].into() };
        is(marker.below);
        marker.read.iter().chain(&marker.unread).copied().for_each(is);
        let mut channels = ChannelReadMarkers::default();
        channels.mark_through(&"ops".parse().unwrap(), seq);
        channels.channels.values().for_each(|m| is(m.below));
        let _: fn(&UserId, LogSeq) -> String = attempt_key;
        let _: fn(&UserId, LogSeq, &UserId) -> String = mention_key;
        let envelope = Envelope::new(p("alice"), p("dev-a"), "hi");
        is(DeadLetter::of_envelope(p("dev-a"), seq, 1, "failed", envelope.clone()).log_seq);
        is(SummaryRequest::thread(ThreadId::generate(), seq).upto);
        let summary = ThreadSummary {
            thread_id: ThreadId::generate(),
            text: String::new(),
            by: p("dev-a"),
            asker: p("alice"),
            at: Utc::now(),
            upto: seq,
            tokens: 0,
        };
        is(summary.upto);
        is(ThreadDone::new(ThreadId::generate(), p("alice"), seq).after);
        is(Archived { at: Utc::now(), after: seq }.after);
        let _: fn(&mut ThreadMarks, &ThreadId, LogSeq) -> bool = ThreadMarks::archive;
        let queued = QueuedMessage {
            id: envelope.id,
            thread_id: envelope.thread_id,
            from: envelope.from,
            channel: None,
            sent_at: envelope.sent_at,
            seq,
            running: false,
            harness_wait: None,
            ahead: 0,
            redelivery: false,
        };
        is(queued.seq);
        let place = ConsumerPlace { acked: seq, delivered: seq, undelivered: 0, ack_pending: 0 };
        is(place.acked);
        is(place.delivered);
    }

    /// The backfill keeps each stream sequence as the message's `log_seq`, so the markers and keys written before name
    /// the same messages after: on the wire and in keys it is the same number.
    #[test]
    fn a_backfilled_log_seq_is_the_stream_sequence_on_the_wire_and_in_keys() {
        let seq = LogSeq::of_stream(4211);
        assert_eq!((seq.get(), seq.to_string(), "4211".parse::<LogSeq>().unwrap()), (4211, "4211".to_owned(), seq));
        assert_eq!(serde_json::to_string(&seq).unwrap(), "4211");
        let marker: ReadMarker = serde_json::from_str(r#"{"below":4200,"read":[4211]}"#).unwrap();
        assert!(marker.is_read(LogSeq::of_stream(4200)) && marker.is_read(seq) && !marker.is_read(seq.next()));
        assert_eq!(serde_json::to_string(&marker).unwrap(), r#"{"below":4200,"read":[4211]}"#);
        assert_eq!(attempt_key(&p("dev-a"), seq), "dev-a.4211");
        assert_eq!(mention_key(&p("dev-a"), seq, &p("alice")), "dev-a.mention.4211.alice");
        let dead = DeadLetter::of_payload(p("dev-a"), seq, 1, "failed", b"{");
        assert_eq!(dead.msg_id(), "dead-4211");
        assert_eq!(serde_json::to_value(&dead).unwrap()["log_seq"], 4211);
    }
}
