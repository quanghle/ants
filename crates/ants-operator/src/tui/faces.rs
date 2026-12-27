//! Native bus adapter for chat faces.
use crate::ants::avatars::Identities;
use crate::live::maybe;
pub use ants_tui::faces::Looks;
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use std::time::Duration;
const READ_EVERY: Duration = Duration::from_secs(30);

pub struct Io {
    js: jetstream::Context,
    every: tokio::time::Interval,
    read: Option<LocalBoxFuture<'static, Identities>>,
}

impl Io {
    pub fn new(js: jetstream::Context) -> Self {
        Self { js, every: tokio::time::interval(READ_EVERY), read: None }
    }

    /// The records next read. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Identities {
        loop {
            tokio::select! {
                _ = self.every.tick() => {
                    if self.read.is_none() {
                        self.refresh();
                    }
                }
                identities = maybe(&mut self.read) => {
                    self.read = None;
                    return identities;
                }
            }
        }
    }

    /// Read them again now.
    pub fn refresh(&mut self) {
        let js = self.js.clone();
        self.read = Some(async move { crate::ants::avatars::read_or_none(&js).await }.boxed_local());
    }
}
