//! A read of the last message of each key of a bucket matching a filter, every one as of one stream sequence, by
//! batched direct gets with `multi_last` ([`Lasts`]), with no I/O: what to ask next and what each answer is. The reads
//! themselves are a human's client's ([`crate::client::Client`]) and the daemon's (`ants_daemon::records::direct_kv`).
//!
//! nats-server (2.11 and later) answers such a get only while its filters match at most [`MULTI_LAST_MAX`] subjects,
//! however the answers are paged, and with [`TOO_MANY_RESULTS`] otherwise: then the subjects are listed from the
//! stream's info ([`subjects_info`], [`subjects_listed`]), with the stream's last sequence they are listed at, and asked
//! for by name, [`MULTI_LAST_MAX`] at a time, each as of that sequence ([`Lasts::listed`]). The info's subjects are
//! counted after its state, so every key holding a message by that sequence is among them.

use std::collections::BTreeMap;

use ants_proto::JsDomain;
use serde::{Deserialize, Serialize};

use crate::api::Message;
use crate::error::Error;
use crate::requests::{DIRECT_BATCH, DIRECT_BATCH_BYTES, Got, NUM_PENDING, Stored, api, batch_answer};

/// Subjects one batched direct get of last messages may match: nats-server answers one matching more with
/// [`TOO_MANY_RESULTS`].
pub const MULTI_LAST_MAX: usize = 1024;
/// The status of a batched direct get of last messages whose filters match more than [`MULTI_LAST_MAX`] subjects.
pub const TOO_MANY_RESULTS: u16 = 413;
/// The header of the stream sequence a batched direct get of last messages is answered as of, on each end of batch.
const UP_TO_SEQUENCE: &str = "Nats-UpTo-Sequence";
const SUBJECT: &str = "Nats-Subject";
const WHAT: &str = "a direct get of the last messages";

/// A batched direct get of the last message of each subject `multi_last` names or matches, among the messages stored
/// up to `up_to_seq` (the stream's last when none), those at `seq` or later in stream order: up to `batch` of them,
/// then an end of batch telling how many are left and the sequence they are taken as of.
#[derive(Debug, Serialize)]
pub struct MultiLast<'a> {
    pub multi_last: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub up_to_seq: Option<u64>,
    pub batch: usize,
    pub max_bytes: usize,
}

/// What an answer to a read of last messages ([`Lasts::take`]) is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LastGot {
    /// A subject's last message, as its writer stored it.
    Stored(Stored),
    /// The last message of `subject` is one a stream relayed, at `seq`: what its writer put last is among the
    /// subject's earlier messages, up to [`Lasts::upto`].
    Relayed { seq: u64, subject: String },
    /// A batch ended: the next is asked for ([`Lasts::request`]), unless the read is done.
    Ended,
    /// The filter matches more subjects than one get may: they are to be listed and handed to [`Lasts::listed`].
    TooMany,
}

/// A read of the last message of each subject matching a filter, every one as of one stream sequence.
#[derive(Debug, Clone)]
pub struct Lasts {
    /// The subjects asked for now: the filter, or a share of those listed.
    asked: Vec<String>,
    /// The subjects listed that are yet to be asked for.
    left: Vec<String>,
    listed: bool,
    /// The sequence the next batch starts at, 0 for the first.
    seq: u64,
    upto: Option<u64>,
    /// The messages had of the batch asked for.
    got: usize,
    done: bool,
}

impl Lasts {
    /// A read of the subjects matching `filter`.
    pub fn new(filter: impl Into<String>) -> Self {
        Self { asked: vec![filter.into()], left: Vec::new(), listed: false, seq: 0, upto: None, got: 0, done: false }
    }

    /// Read only messages stored up to `head`, including when the filter needs a subject listing.
    #[must_use]
    pub fn through(mut self, head: u64) -> Self {
        self.upto = Some(head);
        self
    }

    /// The request of the next batch; None once the read is done.
    pub fn request(&self) -> Option<MultiLast<'_>> {
        (!self.done).then(|| MultiLast {
            multi_last: &self.asked,
            seq: (self.seq > 0).then_some(self.seq),
            up_to_seq: self.upto,
            batch: DIRECT_BATCH,
            max_bytes: DIRECT_BATCH_BYTES,
        })
    }

    /// [`Lasts::request`] as a message to the stream `stream`, its answers to come on `reply`.
    pub fn message(&self, domain: Option<&JsDomain>, stream: &str, reply: String) -> Option<Message> {
        let payload = serde_json::to_vec(&self.request()?).unwrap_or_default();
        Some(Message { reply: Some(reply), ..Message::new(format!("{}DIRECT.GET.{stream}", api(domain)), payload) })
    }

    /// The stream sequence the read is taken as of: every message stored up to it is had, none after it. None while
    /// the stream told none, as when nothing matches.
    pub fn upto(&self) -> Option<u64> {
        self.upto
    }

    /// Whether the read is done.
    pub fn is_done(&self) -> bool {
        self.done
    }

    /// What `answer`, an answer to the last request, is.
    pub fn take(&mut self, answer: Message) -> Result<LastGot, Error> {
        match answer.status {
            Some(204) => {
                let number = |name: &str| answer.header_value(name).and_then(|n| n.parse::<u64>().ok());
                self.upto = self.upto.or(number(UP_TO_SEQUENCE));
                let more = self.got > 0 && number(NUM_PENDING) != Some(0);
                self.got = 0;
                if !more {
                    self.next_share();
                }
                return Ok(LastGot::Ended);
            }
            Some(404) => {
                self.got = 0;
                self.next_share();
                return Ok(LastGot::Ended);
            }
            Some(TOO_MANY_RESULTS) if !self.listed => {
                self.done = true;
                return Ok(LastGot::TooMany);
            }
            _ => {}
        }
        // The stream's own subject header is its last, after any its writer stored.
        let subject = answer.header_value(SUBJECT).unwrap_or_default().to_owned();
        match batch_answer(answer).map_err(|e| Error { what: WHAT.to_owned(), ..e })? {
            Got::Stored(stored) => {
                self.got += 1;
                self.seq = stored.seq + 1;
                Ok(LastGot::Stored(stored))
            }
            Got::Relayed(seq) if !subject.is_empty() => {
                self.got += 1;
                self.seq = seq + 1;
                Ok(LastGot::Relayed { seq, subject })
            }
            Got::Relayed(seq) => Err(Error::malformed(WHAT, format!("a relayed message at {seq} naming no subject"))),
            Got::End { .. } | Got::Nothing => Err(Error::malformed(WHAT, "an end out of place")),
        }
    }

    /// Ask for `subjects`, listed when the stream's last sequence was `upto`, by name, a share of [`MULTI_LAST_MAX`]
    /// at a time, each as of `upto`.
    pub fn listed(&mut self, mut subjects: Vec<String>, upto: u64) {
        subjects.sort_unstable();
        subjects.dedup();
        self.upto = self.upto.or(Some(upto));
        (self.left, self.listed, self.asked) = (subjects, true, Vec::new());
        self.next_share();
    }

    /// Go on to the next share of the subjects listed, or end the read.
    fn next_share(&mut self) {
        self.seq = 0;
        if !self.listed || self.left.is_empty() {
            self.done = true;
            return;
        }
        let share = self.left.len().min(MULTI_LAST_MAX);
        self.asked = self.left.drain(..share).collect();
        self.done = false;
    }
}

/// The request of the info of stream `stream` listing the subjects matching `filter` that hold a message, from the
/// `offset`-th on in their order.
pub fn subjects_info(domain: Option<&JsDomain>, stream: &str, filter: &str, offset: usize) -> Message {
    let request = serde_json::json!({ "subjects_filter": filter, "offset": offset });
    Message::new(format!("{}STREAM.INFO.{stream}", api(domain)), serde_json::to_vec(&request).unwrap_or_default())
}

/// A page of the subjects a stream's info lists ([`subjects_info`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct SubjectsListed {
    pub state: ListedState,
    /// How many subjects match in all, over every page; 0 for none.
    #[serde(default)]
    pub total: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct ListedState {
    /// The stream's last sequence, taken before its subjects were.
    #[serde(default)]
    pub last_seq: u64,
    /// The subjects of the page, with how many messages each holds.
    #[serde(default)]
    pub subjects: Option<BTreeMap<String, u64>>,
}

impl SubjectsListed {
    /// The subjects of the page.
    pub fn subjects(self) -> Vec<String> {
        self.state.subjects.unwrap_or_default().into_keys().collect()
    }
}

/// The page of subjects `answer`, an answer to a [`subjects_info`] made to `what`, holds; its refusal otherwise.
pub fn subjects_listed(what: &str, answer: &Message) -> Result<SubjectsListed, Error> {
    #[derive(Deserialize)]
    struct Refusal {
        #[serde(default)]
        code: u16,
        #[serde(default)]
        err_code: u32,
        #[serde(default)]
        description: String,
    }
    #[derive(Deserialize)]
    struct Refused {
        error: Option<Refusal>,
    }
    if let Some(status) = answer.status {
        return Err(Error::status(what, status, answer.description.clone()));
    }
    let refused: Refused = serde_json::from_slice(&answer.payload).map_err(|e| Error::malformed(what, e))?;
    if let Some(Refusal { code, err_code, description }) = refused.error {
        return Err(Error::new(what, crate::error::ErrorKind::Refused { code, err_code, description }));
    }
    serde_json::from_slice(&answer.payload).map_err(|e| Error::malformed(what, e))
}

#[cfg(test)]
mod tests;
