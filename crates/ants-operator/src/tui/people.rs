//! Native bus adapter for chat people.
use crate::live::maybe;
use crate::people::presence::Online;
use ants_proto::{PRESENCE_HEARTBEAT, UserId};
pub use ants_tui::people::Event;
use anyhow::Result;
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use std::collections::HashSet;

pub struct Io {
    js: jetstream::Context,
    ticks: tokio::time::Interval,
    opening: Option<LocalBoxFuture<'static, Result<Option<Online>>>>,
    online: Option<Online>,
}

impl Io {
    pub fn new(js: jetstream::Context) -> Self {
        let ticks = tokio::time::interval(PRESENCE_HEARTBEAT);
        Self { js, ticks, opening: None, online: None }
    }

    /// The next thing read. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Event {
        loop {
            tokio::select! {
                _ = self.ticks.tick() => {
                    self.online.take_if(|online| online.interrupted());
                    if self.online.is_none() && self.opening.is_none() {
                        let js = self.js.clone();
                        self.opening = Some(async move { Online::open(&js).await }.boxed_local());
                    }
                }
                opened = maybe(&mut self.opening) => {
                    self.opening = None;
                    match opened {
                        Ok(Some(online)) => self.online = Some(online),
                        Ok(None) => return Event::Online(Ok(HashSet::new())),
                        Err(e) => return Event::Online(Err(e)),
                    }
                }
                online = next(self.online.as_mut()) => match online {
                    Some(online) => return Event::Online(Ok(online)),
                    None => self.online = None,
                }
            }
        }
    }

    /// Read the presences again now.
    pub fn refresh(&mut self) {
        self.ticks.reset_immediately();
        self.opening = None;
        self.online = None;
    }
}

async fn next(online: Option<&mut Online>) -> Option<HashSet<UserId>> {
    match online {
        Some(online) => online.next().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests;
