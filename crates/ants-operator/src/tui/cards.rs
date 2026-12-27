//! Native bus adapter for chat cards.
pub(super) mod followed;
use self::followed::{Change, Followed, Shown};
use crate::live::maybe;
use crate::threads::thread_meta::{self, Meta};
use ants_proto::{Acting, Reminders, ThreadDone, ThreadId};
pub use ants_tui::cards::Read;
use anyhow::{Result, anyhow};
use async_nats::connection::State;
use async_nats::jetstream;
use chrono::Utc;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
const EVERY: Duration = Duration::from_secs(10);
const AGAIN: Duration = Duration::from_secs(5);
use tokio::time::Instant;

#[derive(Clone)]
pub struct Source {
    js: jetstream::Context,
    /// Why there is none, when ants_threads cannot be read.
    meta: Result<Rc<Meta>, String>,
    /// What checks the claims of the done states, marks and snoozes an assistant set for its human.
    behalf: Arc<crate::people::behalf::Checker>,
}

impl Source {
    pub async fn open(nats: &crate::connection::Nats<'_>, js: &jetstream::Context) -> Self {
        let meta = thread_meta::open(nats, js).await.map(Rc::new).map_err(|e| format!("{e:#}"));
        let behalf = Arc::new(crate::people::behalf::Checker::new(nats, js));
        Self { js: js.clone(), meta, behalf }
    }

    /// The source, checking claims with `behalf` rather than a checker of its own.
    pub fn checking(self, behalf: Option<Arc<crate::people::behalf::Checker>>) -> Self {
        let behalf = behalf.unwrap_or(self.behalf);
        let meta =
            self.meta.map(|m| Rc::try_unwrap(m).map_or_else(|m| m, |m| Rc::new(m.checking(Some(behalf.clone())))));
        Self { behalf, meta, ..self }
    }

    /// What `shown`, as followed, reads as, with the human's snoozes and `reminders`.
    async fn shown(self, shown: Shown, reminders: Result<Reminders>) -> Read {
        let Shown { titles: stored, tldr, done, spend, today } = shown;
        let mut titles = HashMap::new();
        if let Ok(meta) = &self.meta {
            for title in stored {
                if let Some(title) = meta.read_title(title).await {
                    titles.insert(title.thread_id, title.title);
                }
            }
        }
        let done_acting = self.done_acting(done.values()).await;
        Read { titles: Ok(titles), meta: Ok((done, tldr)), done_acting, spend: Ok(spend), today: Ok(today), reminders }
    }

    async fn reminders(&self) -> Result<Reminders> {
        self.meta.as_ref().map_err(|e| anyhow!("{e}"))?.reminders().await
    }

    /// What the claim of each of `dones` claiming a human came to.
    async fn done_acting(&self, dones: impl Iterator<Item = &ThreadDone>) -> HashMap<ThreadId, Acting> {
        let mut acting = HashMap::new();
        for done in dones.filter(|d| d.on_behalf_of.is_some()) {
            let came_to = self.behalf.check(&done.by, done.on_behalf_of.as_ref()).await;
            acting.insert(done.thread_id.clone(), came_to);
        }
        acting
    }
}

/// Brings a [`Read`] every while, and at once as a thread not read yet is listed or what is said of a thread changes,
/// from the entries followed.
pub struct Io {
    source: Source,
    /// The threads to read.
    threads: HashSet<ThreadId>,
    /// The threads the last read started with.
    read_threads: HashSet<ThreadId>,
    every: tokio::time::Interval,
    wanted: bool,
    opening: Option<LocalBoxFuture<'static, Result<Followed>>>,
    followed: Option<Followed>,
    /// When following is tried next, without it.
    follow_at: Instant,
    /// Whether failing to follow was told: only the first failure is.
    told: bool,
    /// The human's snoozes and reminders, read before the entries followed are taken: a change the human made before the
    /// read was asked for was delivered by then.
    reminders: Option<LocalBoxFuture<'static, Result<Reminders>>>,
    read: Option<LocalBoxFuture<'static, Read>>,
}

impl Io {
    pub fn new(source: Source) -> Self {
        Self {
            source,
            threads: HashSet::new(),
            read_threads: HashSet::new(),
            every: tokio::time::interval(EVERY),
            wanted: false,
            opening: None,
            followed: None,
            follow_at: Instant::now(),
            told: false,
            reminders: None,
            read: None,
        }
    }

    /// Read `threads` from now on, at once if any was not read yet.
    pub fn threads<'a>(&mut self, threads: impl IntoIterator<Item = &'a ThreadId>) {
        let threads: HashSet<ThreadId> = threads.into_iter().cloned().collect();
        if threads != self.threads {
            self.wanted |= !threads.is_subset(&self.read_threads);
            self.threads = threads;
        }
    }

    /// Read again at once.
    pub fn refresh(&mut self) {
        self.wanted = true;
    }

    /// The next read. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Read {
        loop {
            if self.followed.is_none() && self.opening.is_none() && self.may_follow() {
                let js = self.source.js.clone();
                self.opening = Some(Followed::open(js).boxed_local());
            }
            if self.wanted && self.opening.is_none() && self.reminders.is_none() && self.read.is_none() {
                self.start();
            }
            tokio::select! {
                _ = self.every.tick() => {
                    self.followed.take_if(|followed| followed.interrupted());
                    self.wanted |= self.followed.is_some();
                }
                opened = maybe(&mut self.opening) => {
                    self.opening = None;
                    self.wanted = true;
                    self.followed = self.opened(opened);
                }
                change = next_change(self.followed.as_mut()) => match change {
                    Change::Told => self.wanted = true,
                    Change::Taken => {}
                    Change::Ended => self.followed = None,
                },
                reminders = maybe(&mut self.reminders) => {
                    self.reminders = None;
                    match &self.followed {
                        Some(followed) => {
                            let today = Utc::now().format("%Y-%m-%d").to_string();
                            let shown = followed.shown(&self.read_threads, &today);
                            self.read = Some(self.source.clone().shown(shown, reminders).boxed_local());
                        }
                        None => self.wanted = true,
                    }
                }
                read = maybe(&mut self.read) => {
                    self.read = None;
                    return read;
                }
            }
        }
    }

    /// Whether to try following now; never while disconnected, which would only time out.
    fn may_follow(&self) -> bool {
        Instant::now() >= self.follow_at && self.source.js.client().connection_state() == State::Connected
    }

    /// What was `opened` to follow, saying once why nothing was.
    fn opened(&mut self, opened: Result<Followed>) -> Option<Followed> {
        let e = match opened {
            Ok(followed) => {
                self.follow_at = Instant::now() + AGAIN;
                return Some(followed);
            }
            Err(e) => e,
        };
        self.follow_at = Instant::now() + AGAIN;
        if std::mem::replace(&mut self.told, true) {
            tracing::debug!("not following the threads' titles and spend: {e:#}");
        } else {
            tracing::warn!("not following the threads' titles and spend: {e:#}");
        }
        None
    }

    /// Start a read, once following has caught up with the entries stored before it.
    fn start(&mut self) {
        if !self.followed.as_mut().is_some_and(Followed::complete) {
            return;
        }
        self.wanted = false;
        self.read_threads.clone_from(&self.threads);
        let source = self.source.clone();
        self.reminders = Some(async move { source.reminders().await }.boxed_local());
    }
}

async fn next_change(followed: Option<&mut Followed>) -> Change {
    match followed {
        Some(followed) => followed.next().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests;
