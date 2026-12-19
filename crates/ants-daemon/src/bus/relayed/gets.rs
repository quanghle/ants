//! A stream read by batched direct gets (`$JS.API.DIRECT.GET.<stream>`), one request per batch, its answers on one
//! reply subject ([`Gets`]). The request and the reading of each answer are those of a human's client of any kind
//! ([`ants_client::requests`]); here they are sent and awaited over async-nats. A batch left unanswered is asked
//! again ([`ASKS`]).

use std::time::Duration;

use ants_client::requests::{self, BatchGet, DIRECT_BATCH, Position, REQUEST_WAIT, Stored};
use async_nats::jetstream;
use async_nats::{StatusCode, Subscriber};
use futures::StreamExt as _;

use crate::bus::{self, OutOfReach};

const SUBJECT: &str = "Nats-Subject";

/// How many times a batch is asked for before its read fails unanswered: a busy server may drop or hold an answer past
/// the wait, and a direct get only reads, so the batch is asked again from the last message read, on a fresh reply
/// subject that late answers to the ask before cannot reach.
const ASKS: u32 = 3;

/// What a read by batched direct gets comes to next.
#[derive(Debug)]
pub enum Got {
    /// A message as its writer stored it.
    Stored(Stored),
    /// A message a stream relayed ([`super::stored_relayed`]), which a reader refuses, and the subject it is on.
    Relayed { seq: u64, subject: String },
    /// A batch ended with messages left after it: the next batch is asked for by reading on.
    More,
    /// Nothing more is stored on the filter.
    End,
}

/// Why a read by batched direct gets failed.
#[derive(Debug)]
pub enum GetsError {
    /// The request could not be sent.
    Send(async_nats::PublishError),
    /// No answer came in time, to a batch however many times it was asked.
    Unanswered,
    /// No stream answers, nor does the hub's JetStream at all.
    OutOfReach(OutOfReach),
    /// The server answered with a status in place of a message: "no responders" when the stream is missing.
    Status { status: StatusCode, description: Option<String> },
    /// An answer that is no stored message.
    Malformed(String),
}

/// A read of the messages of a stream on a filter, oldest first, from a position on.
pub struct Gets {
    js: jetstream::Context,
    get: String,
    filter: String,
    at: Position,
    inbox: String,
    replies: Subscriber,
    wait: Duration,
    size: usize,
    /// The answers read of the batch asked for; none while no batch is.
    batch: Option<usize>,
    /// The asks left unanswered since the last answer.
    unanswered: u32,
}

impl Gets {
    /// A read of `stream` on `filter` from `at` on, over `js`, waiting for each answer as long as its client waits
    /// for one.
    pub async fn open(
        js: &jetstream::Context,
        stream: &str,
        filter: impl Into<String>,
        at: Position,
    ) -> Result<Self, async_nats::SubscribeError> {
        let client = js.client();
        let (inbox, replies) = Self::replies(&client).await?;
        Ok(Self {
            js: js.clone(),
            get: format!("DIRECT.GET.{stream}"),
            filter: filter.into(),
            at,
            inbox,
            replies,
            wait: client.timeout().unwrap_or(REQUEST_WAIT),
            size: DIRECT_BATCH,
            batch: None,
            unanswered: 0,
        })
    }

    async fn replies(client: &async_nats::Client) -> Result<(String, Subscriber), async_nats::SubscribeError> {
        let inbox = client.new_inbox();
        #[expect(clippy::disallowed_methods, reason = "direct gets' answers, which the stream sends")]
        let replies = client.subscribe(inbox.clone()).await?;
        Ok((inbox, replies))
    }

    /// The read waiting `wait` for each answer.
    #[must_use]
    pub fn waiting(mut self, wait: Duration) -> Self {
        self.wait = wait;
        self
    }

    /// The read asking for up to `size` messages at once, no more than a human's client does.
    #[must_use]
    pub fn in_batches_of(mut self, size: usize) -> Self {
        self.size = size.clamp(1, DIRECT_BATCH);
        self
    }

    /// Where the read goes on from: after the last message it came to.
    pub fn at(&self) -> &Position {
        &self.at
    }

    /// What the read comes to next, asking for a batch when none is open.
    pub async fn next(&mut self) -> Result<Got, GetsError> {
        let got = self.answer().await;
        if !matches!(got, Err(GetsError::Status { status: StatusCode::NO_RESPONDERS, .. })) {
            return got;
        }
        if !bus::in_reach(&self.js).await {
            return Err(GetsError::OutOfReach(OutOfReach));
        }
        // The hub may have come back in reach since: a stream that is there answers now.
        self.batch = None;
        self.answer().await
    }

    async fn answer(&mut self) -> Result<Got, GetsError> {
        loop {
            match self.asked().await {
                Err(GetsError::Unanswered) if self.unanswered + 1 < ASKS => {
                    self.unanswered += 1;
                    tracing::debug!(get = %self.get, filter = %self.filter, "no answer to a direct get: asking again");
                    let (inbox, replies) = Self::replies(&self.js.client()).await.map_err(|_| GetsError::Unanswered)?;
                    (self.inbox, self.replies, self.batch) = (inbox, replies, None);
                }
                got => {
                    if got.is_ok() {
                        self.unanswered = 0;
                    }
                    return got;
                }
            }
        }
    }

    async fn asked(&mut self) -> Result<Got, GetsError> {
        if self.batch.is_none() {
            let request = BatchGet { batch: self.size, ..self.at.request(&self.filter) };
            let payload = serde_json::to_vec(&request).unwrap_or_default();
            let request = async_nats::Request::new().inbox(self.inbox.clone()).payload(payload.into());
            self.js.send_request(self.get.clone(), request).await.map_err(GetsError::Send)?;
        }
        let got = self.batch.get_or_insert(0);
        let Ok(Some(msg)) = tokio::time::timeout(self.wait, self.replies.next()).await else {
            return Err(GetsError::Unanswered);
        };
        let (status, description) = (msg.status, msg.description.clone());
        let answer = super::message(msg);
        let subject = answer.header_value(SUBJECT).unwrap_or_default().to_owned();
        match requests::batch_answer(answer) {
            Ok(requests::Got::Stored(stored)) => {
                *got += 1;
                self.at.after(stored.seq);
                Ok(Got::Stored(stored))
            }
            Ok(requests::Got::Relayed(seq)) => {
                *got += 1;
                self.at.after(seq);
                Ok(Got::Relayed { seq, subject })
            }
            Ok(requests::Got::End { pending, .. }) => {
                let more = *got > 0 && pending != Some(0);
                self.batch = None;
                Ok(if more { Got::More } else { Got::End })
            }
            Ok(requests::Got::Nothing) => {
                self.batch = None;
                Ok(Got::End)
            }
            Err(e) => Err(match status {
                Some(status) => GetsError::Status { status, description },
                None => GetsError::Malformed(e.to_string()),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    //! A read whose asks go unanswered, through a relay of its direct gets that drops or holds some of them.

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_nats::jetstream::kv;

    use super::*;

    const WAIT: Duration = Duration::from_millis(300);

    /// The sequences a read of three keys, two to a batch, comes to, with how many asks the relay saw: the relay drops
    /// the asks `dropped` numbers (from 0) and passes on the rest, those `held` numbers only after twice the read's
    /// wait.
    async fn read_through(
        dropped: &'static [usize],
        held: &'static [usize],
    ) -> Option<(Result<Vec<u64>, String>, usize)> {
        let server = ants_test_support::NatsServer::start()?;
        let client = async_nats::connect(&server.url).await.unwrap();
        let js = jetstream::new(client.clone());
        let config = kv::Config { bucket: "x".into(), ..kv::Config::default() };
        let store = js.create_key_value(config).await.unwrap();
        for key in ["a", "b", "c"] {
            store.put(key, key.into()).await.unwrap();
        }
        #[expect(clippy::disallowed_methods, reason = "the read's asks, relayed as they are")]
        let mut asks = client.subscribe("$RELAY.API.DIRECT.GET.>").await.unwrap();
        let seen = Arc::new(AtomicUsize::new(0));
        let (relay, counted) = (client.clone(), Arc::clone(&seen));
        tokio::spawn(async move {
            while let Some(ask) = asks.next().await {
                let n = counted.fetch_add(1, Ordering::SeqCst);
                if dropped.contains(&n) {
                    continue;
                }
                let (relay, subject) = (relay.clone(), ask.subject.replacen("$RELAY.", "$JS.", 1));
                let hold = if held.contains(&n) { 2 * WAIT } else { Duration::ZERO };
                tokio::spawn(async move {
                    tokio::time::sleep(hold).await;
                    relay.publish_with_reply(subject, ask.reply.unwrap(), ask.payload).await.unwrap();
                });
            }
        });
        let relayed = jetstream::with_prefix(client, "$RELAY.API");
        let gets = Gets::open(&relayed, "KV_x", "$KV.x.>", Position::from_seq(1)).await.unwrap();
        let mut gets = gets.waiting(WAIT).in_batches_of(2);
        let mut read = Vec::new();
        let read = loop {
            match gets.next().await {
                Ok(Got::Stored(stored)) => read.push(stored.seq),
                Ok(Got::More) => {}
                Ok(Got::End) => break Ok(read),
                Ok(got) => panic!("{got:?}"),
                Err(e) => break Err(format!("{e:?}")),
            }
        };
        Some((read, seen.load(Ordering::SeqCst)))
    }

    #[tokio::test]
    async fn a_batch_left_unanswered_is_asked_again_from_the_last_message_read() {
        // The first batch's first ask, then the second batch's first two.
        let Some((read, asks)) = read_through(&[0, 2, 3], &[]).await else { return };
        assert_eq!(read, Ok(vec![1, 2, 3]));
        assert_eq!(asks, 5);
    }

    #[tokio::test]
    async fn late_answers_to_an_ask_before_reach_no_later_ask() {
        let Some((read, asks)) = read_through(&[], &[0]).await else { return };
        assert_eq!(read, Ok(vec![1, 2, 3]), "each message once, in order");
        assert_eq!(asks, 3);
    }

    #[tokio::test]
    async fn a_read_fails_unanswered_after_three_asks_in_a_row() {
        let Some((read, asks)) = read_through(&[0, 1, 2], &[]).await else { return };
        assert_eq!(read, Err("Unanswered".to_owned()));
        assert_eq!(asks, ASKS as usize);
    }
}
