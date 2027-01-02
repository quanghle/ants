//! The keeper's shared, incrementally refreshed snapshot of the forge bucket.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};

use anyhow::Result;
use chrono::{DateTime, Utc};
use tokio::sync::Mutex;

use super::state::State;
#[cfg(test)]
use crate::records::direct_kv::Entry;
use crate::records::direct_kv::{DirectKv, StreamHead};

const REBUILD: Duration = Duration::from_hours(24);
const REBUILD_RETRY: Duration = Duration::from_mins(5);

#[derive(Clone, Default)]
pub(in crate::tasks::keeper) struct Cache(Arc<Shared>);

#[derive(Default)]
struct Shared {
    inner: Mutex<Inner>,
    rebuilding: AtomicBool,
    #[cfg(test)]
    fail: std::sync::atomic::AtomicU8,
    #[cfg(test)]
    pause: AtomicBool,
    #[cfg(test)]
    head: tokio::sync::Notify,
    #[cfg(test)]
    resume: tokio::sync::Notify,
    #[cfg(test)]
    head_time: std::sync::Mutex<Option<DateTime<Utc>>>,
}

#[derive(Default)]
struct Inner {
    bucket: Option<(SystemTime, Arc<State>)>,
    rebuilt: Option<Instant>,
    retry: Option<Instant>,
    #[cfg(test)]
    rows: usize,
}

struct Rebuilding<'a>(&'a AtomicBool);

impl Drop for Rebuilding<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Cache {
    pub(super) async fn read(&self, tasks: &DirectKv) -> Result<Option<Arc<State>>> {
        Ok(self.read_at(tasks).await?.map(|(state, _)| state))
    }

    pub(super) async fn read_at(&self, tasks: &DirectKv) -> Result<Option<(Arc<State>, DateTime<Utc>)>> {
        let kv = tasks.whole_bucket(ants_proto::FORGE_STATE_BUCKET).await?;
        let mut inner = self.0.inner.lock().await;
        let head = kv.head().await?;
        #[cfg(test)]
        if self.0.pause.swap(false, Ordering::AcqRel) {
            *self.0.head_time.lock().unwrap() = head.as_ref().map(|head| head.now);
            self.0.head.notify_one();
            self.0.resume.notified().await;
        }
        self.refresh_locked(&mut inner, &kv, head).await
    }

    async fn refresh_locked(
        &self,
        inner: &mut Inner,
        kv: &DirectKv,
        head: Option<StreamHead>,
    ) -> Result<Option<(Arc<State>, DateTime<Utc>)>> {
        let Some(head) = head else {
            inner.bucket = None;
            inner.rebuilt = None;
            inner.retry = None;
            return Ok(None);
        };
        #[cfg(test)]
        if self.0.fail.compare_exchange(1, 0, Ordering::AcqRel, Ordering::Acquire).is_ok() {
            anyhow::bail!("injected forge refresh failure");
        }
        let initial =
            inner.bucket.as_ref().is_none_or(|(id, state)| *id != head.created || head.last < state.revision());
        let previous = if initial { None } else { inner.bucket.as_ref().map(|(_, state)| state.clone()) };
        let state = if let Some(state) = previous { state } else { Arc::new(State::default()) };
        let entries = if initial || head.last > state.revision() {
            kv.entries_after(">", state.revision()).await?
        } else {
            Vec::new()
        };
        #[cfg(test)]
        if self.0.fail.compare_exchange(3, 0, Ordering::AcqRel, Ordering::Acquire).is_ok() {
            anyhow::bail!("injected forge refresh failure after entries");
        }
        let rename_entries = if !initial && (state.has_renames() || head.last == state.revision()) {
            Some(kv.entries_after("rename.*", 0).await?)
        } else {
            None
        };
        #[cfg(test)]
        {
            inner.rows += rows(&entries);
            if let Some(entries) = &rename_entries {
                inner.rows += rows(entries);
            }
        }
        let renames = rename_entries.filter(|entries| !state.renames_match(entries));
        let changed = initial || !entries.is_empty() || renames.is_some() || state.revision() < head.last;
        let state = if changed {
            let mut next = state.as_ref().clone();
            next.apply(entries);
            if let Some(entries) = renames {
                next.replace_renames(entries);
            }
            next.advance(head.last);
            Arc::new(next)
        } else {
            state
        };
        if initial || changed {
            inner.bucket = Some((head.created, state.clone()));
        }
        if initial {
            inner.rebuilt = Some(Instant::now());
            inner.retry = None;
        }
        let now = state.active().map_or(head.now, |(_, meta)| head.now.max(meta.put_at));
        Ok(Some((state, now)))
    }

    /// The engine's periodic rebuild: the whole read is beside the live state, and only a complete swap is published.
    pub(super) async fn rebuild_if_due(&self, tasks: &DirectKv) -> Result<()> {
        {
            let inner = self.0.inner.lock().await;
            if !inner.rebuilt.is_some_and(|at| at.elapsed() >= REBUILD)
                || inner.retry.is_some_and(|at| Instant::now() < at)
            {
                return Ok(());
            }
        }
        if self.0.rebuilding.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let _rebuilding = Rebuilding(&self.0.rebuilding);
        let result = self.rebuild(tasks).await;
        if result.is_err() {
            self.0.inner.lock().await.retry = Some(Instant::now() + REBUILD_RETRY);
        }
        result
    }

    async fn rebuild(&self, tasks: &DirectKv) -> Result<()> {
        let kv = tasks.whole_bucket(ants_proto::FORGE_STATE_BUCKET).await?;
        let Some(head) = kv.head().await? else { return Ok(()) };
        let mut state = State::default();
        let entries = kv.entries_after(">", 0).await?;
        #[cfg(test)]
        let count = rows(&entries);
        state.apply(entries);
        state.advance(head.last);
        #[cfg(test)]
        if self.0.fail.compare_exchange(2, 0, Ordering::AcqRel, Ordering::Acquire).is_ok() {
            anyhow::bail!("injected forge rebuild failure");
        }
        let mut inner = self.0.inner.lock().await;
        let Some(current) = kv.head().await? else { return Ok(()) };
        if inner.bucket.as_ref().is_none_or(|(id, old)| *id != current.created || current.last < old.revision())
            || current.created != head.created
            || current.last < state.revision()
        {
            return Ok(());
        }
        let latest =
            if current.last > state.revision() { kv.entries_after(">", state.revision()).await? } else { Vec::new() };
        #[cfg(test)]
        {
            inner.rows += count + rows(&latest);
        }
        state.apply(latest);
        state.advance(current.last);
        inner.bucket = Some((current.created, Arc::new(state)));
        inner.rebuilt = Some(Instant::now());
        inner.retry = None;
        Ok(())
    }

    #[cfg(test)]
    pub(super) async fn rows(&self) -> usize {
        self.0.inner.lock().await.rows
    }

    #[cfg(test)]
    pub(super) async fn snapshot(&self) -> Arc<State> {
        self.0.inner.lock().await.bucket.as_ref().unwrap().1.clone()
    }

    #[cfg(test)]
    pub(in crate::tasks::keeper) async fn has_pull(&self, account: &str, repo: &str, number: u64) -> bool {
        self.0.inner.lock().await.bucket.as_ref().unwrap().1.pull(account, repo, number).is_some()
    }

    #[cfg(test)]
    pub(in crate::tasks::keeper) async fn due(&self) {
        let mut inner = self.0.inner.lock().await;
        inner.rebuilt = Some(Instant::now() - REBUILD);
        inner.retry = None;
    }

    #[cfg(test)]
    pub(super) fn fail_refresh(&self) {
        self.0.fail.store(1, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn fail_after_entries(&self) {
        self.0.fail.store(3, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn pause_after_head(&self) {
        self.0.pause.store(true, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) async fn head_reached(&self) -> DateTime<Utc> {
        self.0.head.notified().await;
        self.0.head_time.lock().unwrap().unwrap()
    }

    #[cfg(test)]
    pub(super) fn resume(&self) {
        self.0.resume.notify_one();
    }

    #[cfg(test)]
    pub(in crate::tasks::keeper) fn fail_rebuild(&self) {
        self.0.fail.store(2, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) async fn restored(&self, tasks: &DirectKv, last: u64) -> Result<()> {
        let mut inner = self.0.inner.lock().await;
        let kv = tasks.whole_bucket(ants_proto::FORGE_STATE_BUCKET).await?;
        let mut head = kv.head().await?.unwrap();
        head.last = last;
        self.refresh_locked(&mut inner, &kv, Some(head)).await?;
        Ok(())
    }
}

#[cfg(test)]
fn rows(entries: &[Entry]) -> usize {
    entries.iter().filter(|entry| matches!(entry, Entry::Put { value: Some(_), .. })).count()
}
