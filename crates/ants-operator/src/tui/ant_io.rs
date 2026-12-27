//! The shown ant's queue and move, read by the chat host.

use std::time::Duration;

use ants_proto::{JsDomain, UserId};
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;

use super::ant::Queue;
use crate::admin::orders::moves::{self, Move};
use crate::ants::queue;
use crate::live::maybe;

/// How often the shown ant's queue is asked for and its move read.
const READ_EVERY: Duration = Duration::from_secs(10);

/// What the reads of the shown ant's queue and move brought.
pub enum Event {
    Queue(UserId, Queue),
    /// Its move to another machine in progress, if any.
    Move(UserId, anyhow::Result<Option<Box<Move>>>),
}

impl Event {
    pub fn ant(&self) -> &UserId {
        match self {
            Self::Queue(ant, _) | Self::Move(ant, _) => ant,
        }
    }
}

/// The reads of the shown ant's queue and move.
pub struct Io {
    js: jetstream::Context,
    domain: Option<JsDomain>,
    me: UserId,
    watched: Option<UserId>,
    every: tokio::time::Interval,
    queue: Option<LocalBoxFuture<'static, Event>>,
    /// Apart from the queue's, which waits for the ant's daemon to answer: none does while the ant is stopped to move.
    moving: Option<LocalBoxFuture<'static, Event>>,
}

impl Io {
    pub fn new(js: jetstream::Context, domain: Option<JsDomain>, me: UserId) -> Self {
        let every = tokio::time::interval(READ_EVERY);
        Self { js, domain, me, watched: None, every, queue: None, moving: None }
    }

    /// The next read. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Event {
        loop {
            tokio::select! {
                _ = self.every.tick() => {
                    if self.queue.is_none() && self.moving.is_none() {
                        self.refresh();
                    }
                }
                event = maybe(&mut self.queue) => {
                    self.queue = None;
                    return event;
                }
                event = maybe(&mut self.moving) => {
                    self.moving = None;
                    return event;
                }
            }
        }
    }

    /// Read the queue and the move of the ant `shown` now and every while; with None, of none.
    pub fn watch(&mut self, shown: Option<UserId>) {
        if self.watched != shown {
            self.watched = shown;
            self.refresh();
        }
    }

    /// Read again now.
    pub fn refresh(&mut self) {
        let Some(ant) = &self.watched else {
            (self.queue, self.moving) = (None, None);
            return;
        };
        let (js, domain, me, of) = (self.js.clone(), self.domain.clone(), self.me.clone(), ant.clone());
        let queue = async move {
            let queue = match queue::read(&js, domain.as_ref(), &of, &me).await {
                Ok(Some((waiting, more))) => Queue::Read(waiting, more),
                Ok(None) => Queue::Unanswered,
                Err(e) => Queue::Failed(format!("{e:#}")),
            };
            Event::Queue(of, queue)
        };
        let (js, of) = (self.js.clone(), ant.clone());
        let moving = async move {
            let latest = |records| moves::merged(records).into_iter().rfind(|m| m.ant == of && m.in_progress());
            let moving = moves::records(&js).await.map(|records| latest(records).map(Box::new));
            Event::Move(of, moving)
        };
        (self.queue, self.moving) = (Some(queue.boxed_local()), Some(moving.boxed_local()));
    }
}
