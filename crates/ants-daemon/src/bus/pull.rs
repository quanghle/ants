//! The messages of a pull consumer, pulled anew once its request through a leaf node's uplink went silent.
//!
//! A leaf client's pull request to the hub's domain crosses the team account's service import on the hub, which maps
//! its reply subject (`_R_.…`) into the store account. A reconnect of the leaf node's uplink leaves the request waiting
//! and its mapping in place, but what the stream sends through it no longer reaches the client: the request goes
//! silent, and a message the stream delivers to it comes again only after its ack wait. A [`Pull`] makes a new request,
//! on a new reply subject, once idle heartbeats went missing twice in a row ([`MISSED_AGAIN`]), and at once when the
//! daemon has its leaf node reconnect the uplink ([`pull_anew`]). Missing them once does not do: a process whose
//! runtime stalled past two heartbeats, under load, misses them though the request is alive and their heartbeats wait
//! unread on its connection, and abandoning it then would leave a message the stream delivers to it meanwhile to its
//! ack wait. Dropping the old reply subject's subscription withdraws its interest: the
//! stream's next heartbeat to the old request then reaches nobody, which drops the mapping, and the stream drops the
//! request; a message the stream delivers to it before that comes again only after its ack wait.
//!
//! A server that leaf nodes may join (nats-server 2.15.3) takes a pull request as heard for 2 s after it came, whoever
//! listens for its answer, on purpose: interest from across a leaf node or gateway may not have reached it yet. A message that becomes deliverable in that time after the requester went, stored then or its
//! ack wait over, is delivered into the request again and again, some 500,000 times a second, each delivery taken
//! back but for the consumer's delivery sequence and one count of the message's deliveries, until the request is 2 s
//! old. No request of a client stops that: a request cannot be withdrawn but by leaving its reply subject, which is
//! what the server overlooks for those 2 s. An ack wait ends well after those 2 s under the daemon's settings (60 s, progress acks
//! every 20 s), so an uplink down past the ack wait has the hub deliver nothing.
//!
//! A consumer the hub lost, deleted or gone with its store, answers no pull request: "no responders" on a connection to
//! the hub, nothing at all through a leaf node. On either the [`Pull`] asks the hub for the consumer, and creates it again
//! once the hub, not merely slow or out of reach, says twice that there is none. The new one starts where the lost one
//! did, so it delivers what was stored while there was none, and what came before once more: the messages settled
//! ([`settled`]) are acked unseen. One lost while nothing pulls from it starts at its [`Place`].

use std::cell::RefCell;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker, ready};
use std::time::{Duration, Instant, SystemTime};

use async_nats::jetstream;
use async_nats::jetstream::consumer::pull::{Config, MessagesError, MessagesErrorKind, Stream};
use async_nats::jetstream::consumer::{DeliverPolicy, FromConsumer as _, PullConsumer, StreamError, StreamErrorKind};
use async_nats::jetstream::context::ConsumerInfoErrorKind;
use async_nats::jetstream::stream::{self, ConsumerCreateStrictErrorKind};
use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _};

use super::Place;
use crate::sync::MutexExt as _;

mod taken;

use taken::Taken;

/// How often the stream tells an idle pull request it is still there: two missed in a row, told twice in a row
/// (`MISSED_AGAIN`), make a new request.
pub const IDLE_HEARTBEAT: Duration = Duration::from_secs(2);
/// How soon after heartbeats were first told missing a second report means none came in between. A first report alone
/// may come from a runtime that stalled while the heartbeats waited unread on its connection.
const MISSED_AGAIN: Duration = IDLE_HEARTBEAT.saturating_mul(3);

/// How long after the hub first said it has no such consumer it is asked again, before creating it.
const CONFIRM: Duration = Duration::from_secs(2);
/// How long apart at most a consumer the hub refuses to create is tried again.
const CREATE_AGAIN: Duration = Duration::from_mins(1);
/// Heartbeats missed again this soon make the consumer suspect: a new request is given up after four intervals.
const STILL_SILENT: Duration = IDLE_HEARTBEAT.saturating_mul(7);

thread_local! {
    /// Every [`Pull`] of the thread, for [`pull_anew`] and [`settled`]: the thread of a current-thread runtime, so of
    /// one daemon or client process, not of the other daemons a test process runs beside it, whose readers its
    /// [`pull_anew`] would otherwise leave to their ack wait.
    static PULLS: RefCell<Vec<Weak<Mutex<Reading>>>> = const { RefCell::new(Vec::new()) };
}

/// The messages of a pull consumer ([`pull`]), as [`Stream`] yields them, but for missed heartbeats, after which it
/// pulls anew. A consumer the hub lost is created again.
pub struct Pull {
    stream: stream::Stream<()>,
    consumer: PullConsumer,
    settings: Settings,
    reading: Arc<Mutex<Reading>>,
    opening: Option<BoxFuture<'static, Result<Stream, StreamError>>>,
    /// Looking for the consumer after its request failed: whether it was lost.
    looking: Option<BoxFuture<'static, bool>>,
    /// When heartbeats of the current request were first told missing, unless they came since ([`MISSED_AGAIN`]).
    missed: Option<Instant>,
    /// When a request was last given up for missing heartbeats.
    silent: Option<Instant>,
    /// The ack of a message settled before.
    acking: Option<BoxFuture<'static, ()>>,
    /// Keeping the consumer's [`Place`], for good.
    keeping: Option<BoxFuture<'static, ()>>,
    ended: bool,
}

/// The settings of a [`Pull`]'s consumer, as it has them and is created again with them.
#[derive(Clone)]
pub struct Settings(Arc<Mutex<Config>>);

impl Settings {
    /// Have the consumer, one of `stream`, hand out up to `in_hand` messages before their acks, its pull requests going
    /// on.
    pub async fn set_in_hand<I>(
        &self,
        stream: &stream::Stream<I>,
        in_hand: i64,
    ) -> Result<(), stream::ConsumerUpdateError> {
        let config = {
            let mut config = self.0.locked();
            config.max_ack_pending = in_hand;
            config.clone()
        };
        stream.update_consumer(config).await?;
        Ok(())
    }
}

/// What [`pull_anew`] drops and wakes, and what [`settled`] notes.
pub(super) struct Reading {
    /// The consumer's name.
    consumer: String,
    taken: Taken,
    /// The current request's messages; none until the next one is made.
    messages: Option<Stream>,
    /// The waker of the last poll left pending.
    waker: Option<Waker>,
}

/// The messages of `consumer`, a durable one of `stream`, each pull request expiring after 30 seconds, an idle one heard
/// from every [`IDLE_HEARTBEAT`].
pub async fn pull(stream: stream::Stream<()>, consumer: PullConsumer) -> Result<Pull, StreamError> {
    let messages = open(consumer.clone()).await?;
    let info = consumer.cached_info();
    let mut config = Config::try_from_consumer_config(info.config.clone())
        .map_err(|e| StreamError::with_source(StreamErrorKind::Other, e))?;
    config.metadata.retain(|key, _| !key.starts_with("_nats."));
    let reading = Arc::new(Mutex::new(Reading {
        consumer: info.name.clone(),
        taken: Taken::after(&info.ack_floor, &info.delivered),
        messages: Some(messages),
        waker: None,
    }));
    PULLS.with_borrow_mut(|pulls| {
        pulls.retain(|pull| pull.strong_count() > 0);
        pulls.push(Arc::downgrade(&reading));
    });
    Ok(Pull {
        stream,
        consumer,
        settings: Settings(Arc::new(Mutex::new(config))),
        reading,
        opening: None,
        looking: None,
        missed: None,
        silent: None,
        acking: None,
        keeping: None,
        ended: false,
    })
}

impl Reading {
    /// Where the consumer stands ([`Taken::place`]).
    pub(super) fn place(&self) -> Option<SystemTime> {
        self.taken.place()
    }
}

/// Note that `msg`, of a [`Pull`], was acked or terminated, so it is not taken again should its consumer be lost.
pub(crate) fn settled(msg: &jetstream::Message) {
    let Ok(info) = msg.info() else { return };
    let pulls: Vec<_> = PULLS.with_borrow(|pulls| pulls.iter().filter_map(Weak::upgrade).collect());
    for pull in pulls {
        let mut reading = pull.locked();
        if reading.consumer == info.consumer {
            reading.taken.settle(&info);
        }
    }
}

/// Have every [`Pull`] of the thread, the daemon's runtime, drop its request and make a new one, as after the daemon
/// had its leaf node reconnect the uplink: a reader busy with a message makes it once it asks for the next.
pub fn pull_anew() {
    let pulls: Vec<_> = PULLS.with_borrow(|pulls| pulls.iter().filter_map(Weak::upgrade).collect());
    for pull in pulls {
        let mut reading = pull.locked();
        let dropped = reading.messages.take();
        let waker = reading.waker.take();
        drop(reading);
        drop(dropped);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// Drop `messages`, a reader stopping, and hand back at once, rather than after their ack wait, the messages it
/// received and has yet to yield: dropped unread, they would come again only once their ack wait is over.
///
/// They are taken out without awaiting, so no new request goes out, and naked only once `messages` is dropped: its
/// subscription is withdrawn before the server, its slots freed, could deliver them again into it. Taking out stops at
/// the first error or a message being acked unseen, leaving those after it to their ack wait.
pub async fn hand_back<S, E>(mut messages: S)
where
    S: futures::Stream<Item = Result<jetstream::Message, E>> + Unpin,
{
    let mut received = Vec::new();
    while let Some(Some(Ok(msg))) = messages.next().now_or_never() {
        received.push(msg);
    }
    drop(messages);
    for msg in received {
        super::nak(&msg, None).await;
    }
}

async fn open(consumer: PullConsumer) -> Result<Stream, StreamError> {
    consumer.stream().heartbeat(IDLE_HEARTBEAT).messages().await
}

/// Whether the hub lost `consumer`, of `stream`, now created again with `settings`: true too when another created it
/// meanwhile. The hub out of reach, or too slow to tell, has not lost it.
async fn lost(stream: stream::Stream<()>, consumer: PullConsumer, settings: Settings) -> bool {
    let name = &consumer.cached_info().name;
    let mut missing = false;
    let mut wait = CONFIRM;
    loop {
        match consumer.get_info().await {
            Err(e) if e.kind() == ConsumerInfoErrorKind::NotFound => {}
            _ => return missing,
        }
        if missing {
            let config = {
                let mut config = settings.0.locked();
                if config.deliver_policy == DeliverPolicy::New {
                    // New again, it would start after what was stored while there was none.
                    config.deliver_policy = DeliverPolicy::ByStartTime { start_time: consumer.cached_info().created };
                }
                config.clone()
            };
            match stream.create_consumer_strict(config).await {
                Ok(_) => {
                    tracing::warn!(consumer = name, "the hub lost the consumer; created it again");
                    return true;
                }
                Err(e) if e.kind() == ConsumerCreateStrictErrorKind::AlreadyExists => return true,
                Err(e) => {
                    wait = (wait * 2).min(CREATE_AGAIN);
                    tracing::warn!(consumer = name, error = %e, retry_in = ?wait, "creating the consumer the hub lost");
                }
            }
        }
        missing = true;
        tokio::time::sleep(wait).await;
    }
}

impl Pull {
    /// Keep `place`, the consumer's, while it is pulled from.
    pub(crate) fn keeping(mut self, place: Option<Place>) -> Self {
        self.keeping = place.map(|place| place.keep(self.reading.clone()).boxed());
        self
    }

    /// The settings of the consumer.
    pub fn settings(&self) -> Settings {
        self.settings.clone()
    }

    /// Look for the consumer, unless under way.
    fn look(&mut self) {
        if self.looking.is_none() {
            self.looking = Some(lost(self.stream.clone(), self.consumer.clone(), self.settings.clone()).boxed());
        }
    }

    /// Drop the request, for the next poll to make a new one.
    fn drop_request(&self) {
        let dropped = self.reading.locked().messages.take();
        drop(dropped);
    }

    /// Act on `e`, which the request failed with: what is left of it to yield, nothing when the request went silent.
    fn failed(&mut self, e: MessagesError) -> Option<MessagesError> {
        match e.kind() {
            MessagesErrorKind::MissingHeartbeat => {
                let consumer = &self.consumer.cached_info().name;
                if self.missed.is_none_or(|first| first.elapsed() >= MISSED_AGAIN) {
                    tracing::debug!(consumer, "missed heartbeats; waiting for the next before pulling anew");
                    self.missed = Some(Instant::now());
                    return None;
                }
                tracing::debug!(consumer, "missed heartbeats again; pulling anew");
                self.drop_request();
                if self.silent.replace(Instant::now()).is_some_and(|last| last.elapsed() < STILL_SILENT) {
                    self.look();
                }
                return None;
            }
            MessagesErrorKind::NoResponders => self.look(),
            MessagesErrorKind::ConsumerDeleted => {
                self.drop_request();
                self.look();
            }
            _ => {}
        }
        Some(e)
    }
}

impl futures::Stream for Pull {
    type Item = Result<jetstream::Message, MessagesError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if this.ended {
                return Poll::Ready(None);
            }
            if let Some(looking) = &mut this.looking
                && let Poll::Ready(lost) = looking.poll_unpin(cx)
            {
                this.looking = None;
                if lost {
                    this.reading.locked().taken.created_again();
                    this.drop_request();
                }
            }
            if let Some(keeping) = &mut this.keeping {
                let _ = keeping.poll_unpin(cx);
            }
            if let Some(acking) = &mut this.acking {
                ready!(acking.poll_unpin(cx));
                this.acking = None;
            }
            if let Some(opening) = &mut this.opening {
                let opened = ready!(opening.poll_unpin(cx));
                this.opening = None;
                match opened {
                    Ok(messages) => {
                        this.missed = None;
                        this.reading.locked().messages = Some(messages);
                    }
                    // Only a closed connection fails a subscription: nothing more comes.
                    Err(e) => {
                        this.ended = true;
                        return Poll::Ready(Some(Err(MessagesError::with_source(MessagesErrorKind::Pull, e))));
                    }
                }
            }
            let mut reading = this.reading.locked();
            let Some(messages) = &mut reading.messages else {
                drop(reading);
                this.opening = Some(open(this.consumer.clone()).boxed());
                continue;
            };
            match messages.poll_next_unpin(cx) {
                Poll::Pending => {
                    reading.waker = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                Poll::Ready(Some(Err(e))) => {
                    drop(reading);
                    if let Some(e) = this.failed(e) {
                        return Poll::Ready(Some(Err(e)));
                    }
                }
                Poll::Ready(Some(Ok(message))) => {
                    if message.info().is_ok_and(|info| !reading.taken.take(&info)) {
                        this.acking = Some(async move { drop(message.ack().await) }.boxed());
                        continue;
                    }
                    return Poll::Ready(Some(Ok(message)));
                }
                Poll::Ready(None) => return Poll::Ready(None),
            }
        }
    }
}

#[cfg(test)]
mod tests;
