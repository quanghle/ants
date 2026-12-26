//! The in-hand window: how many messages the ant's inbox and channel consumers hand the daemon before their acks
//! (`max_ack_pending`). Messages on one thread run one at a time, so a thread's backlog filling a fixed window would
//! leave every other thread's messages in the stream, harnesses idle. Each consumer's window is therefore its base
//! ([`super::IN_HAND_PER_HARNESS`] per harness) widened by the messages it handed over that wait on their thread
//! behind its first [`THREAD_HEAD`], whether joining its prompt or queued, up to [`OVER_AT_MOST`] more.

use std::sync::Mutex;
use std::time::Duration;

use ants_proto::UserId;
use anyhow::Result;
use async_nats::jetstream;
use futures::stream::{Stream, StreamExt as _};

use crate::bus;
use crate::profile::identity::Identity;
use crate::sync::MutexExt as _;

use super::MAX_DELIVER;

/// The messages of a thread that count toward the window: the one running and the next, joining or waiting.
pub(super) const THREAD_HEAD: usize = 2;
/// How far past its base each consumer's window widens at most, bounding the messages in hand and their progress acks.
pub(super) const OVER_AT_MOST: usize = 256;

/// Messages in hand that wait on their thread behind its first [`THREAD_HEAD`], by the consumer that handed them over.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Over {
    pub(super) inbox: usize,
    pub(super) posts: usize,
}

/// The window of the ant's inbox and channel consumers, and how to open and widen them.
pub(super) struct Window {
    stream: jetstream::stream::Stream<()>,
    ant: UserId,
    ack_wait: Duration,
    base: i64,
    place: Option<bus::Place>,
    /// The inbox and the channel consumer pulled from, for the daemon to widen them.
    pulled: Mutex<(Option<bus::Settings>, Option<bus::Settings>)>,
    /// The `max_ack_pending` of the inbox and the channel consumer, as last set.
    set: Mutex<(i64, i64)>,
}

impl Window {
    pub(super) fn new(stream: jetstream::stream::Stream<()>, ant: UserId, ack_wait: Duration, base: i64) -> Self {
        Self { stream, ant, ack_wait, base, place: None, pulled: Mutex::default(), set: Mutex::new((base, base)) }
    }

    /// The window keeping the place of the channel consumer in `identity`, the ant's record.
    pub(super) fn keeping(self, identity: Option<&Identity>) -> Self {
        Self { place: identity.cloned().map(bus::Place::posts), ..self }
    }

    /// The ant's inbox consumer, with its channel consumer if `posts`, as one stream, each at the window as set.
    pub(super) async fn open(
        &self,
        posts: bool,
    ) -> Result<impl Stream<Item = <bus::Pull as Stream>::Item> + Unpin + use<>> {
        let (inbox, chan) = *self.set.locked();
        let messages = bus::inbox_consumer(&self.stream, &self.ant, self.ack_wait, MAX_DELIVER, inbox).await?;
        let posts = if posts {
            match bus::chan_consumer(&self.stream, &self.ant, self.ack_wait, MAX_DELIVER, chan, self.place.clone())
                .await
            {
                Ok(posts) => Some(posts),
                Err(e) => {
                    tracing::warn!(error = format!("{e:#}"), "serving the inbox without channel posts");
                    None
                }
            }
        } else {
            None
        };
        *self.pulled.locked() = (Some(messages.settings()), posts.as_ref().map(bus::Pull::settings));
        Ok(futures::stream::select(messages, futures::stream::iter(posts).flatten()))
    }

    /// Widen or narrow the consumers to fit `over`: what updates those whose window changed, none when neither did.
    pub(super) fn fit(&self, over: Over) -> Option<impl Future<Output = ()> + Send + use<'_>> {
        let width = |over: usize| self.base + i64::try_from(over.min(OVER_AT_MOST)).unwrap_or(0);
        let (inbox, posts) = self.pulled.locked().clone();
        let wanted = (width(over.inbox), if posts.is_some() { width(over.posts) } else { self.base });
        let before = std::mem::replace(&mut *self.set.locked(), wanted);
        if before == wanted {
            return None;
        }
        Some(async move {
            for (consumer, before, wanted) in [(inbox, before.0, wanted.0), (posts, before.1, wanted.1)] {
                if let Some(consumer) = consumer.filter(|_| before != wanted) {
                    self.update(&consumer, wanted).await;
                }
            }
        })
    }

    async fn update(&self, consumer: &bus::Settings, in_hand: i64) {
        match consumer.set_in_hand(&self.stream, in_hand).await {
            Ok(()) => tracing::debug!(in_hand, "a consumer's window changed"),
            Err(e) => tracing::warn!(error = %e, in_hand, "changing a consumer's window"),
        }
    }
}
