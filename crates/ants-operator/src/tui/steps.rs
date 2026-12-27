//! Native bus adapter for chat steps.
use crate::buckets::latest_timed_in;
use crate::live::maybe;
use ants_client::trails::{Put, read_on};
use ants_proto::{TRAIL_RUNS_BUCKET, subject};
pub use ants_tui::steps::Event;
pub use ants_tui::steps::Shown;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use std::time::Duration;
use tokio::time::Instant;
const AGAIN_AFTER: Duration = Duration::from_secs(1);

pub struct Io {
    js: async_nats::jetstream::Context,
    watched: Option<Shown>,
    read: Option<LocalBoxFuture<'static, Event>>,
    /// When to read again, a run having been heard of since the last read.
    again: Option<Instant>,
}

impl Io {
    pub fn new(js: async_nats::jetstream::Context) -> Self {
        Self { js, watched: None, read: None, again: None }
    }

    /// The next read of the thread watched. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Event {
        loop {
            // A read under way ends before the next starts.
            let again = self.again.filter(|_| self.read.is_none());
            let due = async {
                match again {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                event = maybe(&mut self.read) => {
                    self.read = None;
                    if self.watched.as_ref().is_some_and(|shown| shown.thread == event.0) {
                        return event;
                    }
                }
                () = due => self.refresh(),
            }
        }
    }

    /// Read the runs the ants of `shown` conduct reporting on its thread, unless watched already; then again soon, once
    /// more was heard of them.
    pub fn watch(&mut self, shown: Option<Shown>) {
        let key = |shown: &Option<Shown>| shown.as_ref().map(|s| (s.thread.clone(), s.ants.clone()));
        let heard = shown.as_ref().map(|s| s.heard) != self.watched.as_ref().map(|s| s.heard);
        let moved = key(&shown) != key(&self.watched);
        self.watched = shown;
        if moved {
            self.refresh();
        } else if heard {
            self.again = self.again.or_else(|| Some(Instant::now() + AGAIN_AFTER));
        }
    }

    /// Read the runs of the thread watched again now.
    pub fn refresh(&mut self) {
        self.again = None;
        let Some(Shown { thread, ants, .. }) = self.watched.clone() else {
            self.read = None;
            return;
        };
        let js = self.js.clone();
        self.read = Some(
            async move {
                let read = async |filter: String| {
                    let filter = subject::kv(TRAIL_RUNS_BUCKET, filter);
                    let entries = latest_timed_in(&js, TRAIL_RUNS_BUCKET, &filter).await?;
                    anyhow::Ok(entries.into_iter().map(|(key, value, at)| Put { key, value, at }).collect())
                };
                let found = read_on(read, &ants, &thread).await;
                Event(thread, found)
            }
            .boxed_local(),
        );
    }
}

#[cfg(test)]
mod tests;
