//! A run's records in [`TRAIL_RUNS_BUCKET`], under the conductor's own keys: its header ([`TrailRun`]), its session
//! ([`TrailSession`]) and each state it dumped, one journal entry per answered call, the index of the conductor's runs
//! not finished ([`TrailRunIndex`]), which the daemon reads at start, as an ant cannot list the bucket's keys, and what it keeps of
//! each step's thread ([`TrailStepThread`]), under the step's thread and the run's; and, as the recipient of a step, the
//! runs it started answering it ([`TrailAnswering`]).

use ants_proto::{
    JournalEntry, JsDomain, RunId, TRAIL_RUNS_BUCKET, ThreadId, TrailAnswering, TrailRun, TrailRunIndex, TrailSession,
    TrailStepThread, UserId, trail_answering_key, trail_call_key, trail_dump_key, trail_run_key, trail_runs_index_key,
    trail_runs_reader, trail_session_key, trail_step_key, trail_thread_step_key,
};
use std::time::SystemTime;

use anyhow::{Context as _, Result, bail};
use async_nats::jetstream;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::records::direct_kv::{DirectKv, Lookup};

pub(super) struct Store {
    kv: DirectKv,
    ant: UserId,
    /// Held while the index is read and written back.
    index: tokio::sync::Mutex<()>,
}

impl Store {
    pub(super) async fn new(js: &jetstream::Context, js_domain: Option<&JsDomain>, ant: UserId) -> Result<Self> {
        let kv = DirectKv::new(js, js_domain, TRAIL_RUNS_BUCKET).await?.past_relays_through(trail_runs_reader(&ant));
        Ok(Self { kv, ant, index: tokio::sync::Mutex::new(()) })
    }

    async fn get<T: DeserializeOwned>(&self, key: String) -> Result<Option<T>> {
        let Some(value) = self.kv.get(&key).await.with_context(|| format!("reading {key}"))? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_slice(&value).with_context(|| format!("parsing {key}"))?))
    }

    async fn put(&self, key: String, value: &impl Serialize) -> Result<()> {
        self.put_bytes(key, serde_json::to_vec(value)?).await
    }

    pub(super) async fn put_bytes(&self, key: String, value: Vec<u8>) -> Result<()> {
        self.kv.put(&key, value).await.with_context(|| format!("storing {key}"))
    }

    pub(super) async fn header(&self, run: &RunId) -> Result<Option<TrailRun>> {
        let header: Option<TrailRun> = self.get(trail_run_key(&self.ant, run)).await?;
        Ok(header.filter(|header| header.conductor == self.ant && header.run == *run))
    }

    pub(super) async fn put_header(&self, header: &TrailRun) -> Result<()> {
        self.put(header.key(), header).await
    }

    /// The session of `run`, holding its dumped state, read from where its record names it
    /// ([`TrailSession::dump`]) and checked against the record's digest of it; with when that state was last put apart,
    /// None for a record holding it.
    pub(super) async fn session(&self, run: &RunId) -> Result<Option<(TrailSession, Option<SystemTime>)>> {
        let Some(mut session): Option<TrailSession> = self.get(trail_session_key(&self.ant, run)).await? else {
            return Ok(None);
        };
        let Some(digest) = &session.dump else { return Ok(Some((session, None))) };
        if !TrailSession::is_digest(digest) {
            bail!("the session of {run} names no dumped state: {digest:?}");
        }
        let key = trail_dump_key(&self.ant, run, digest);
        let (found, _, at) = self.kv.lookup_stored(&key).await.with_context(|| format!("reading {key}"))?;
        let Lookup::Value(state) = found else { bail!("{key}, which the session of {run} names, holds nothing") };
        if TrailSession::digest(&state) != *digest {
            bail!("{key} holds another state than the session of {run} names");
        }
        session.session = String::from_utf8(state).with_context(|| format!("parsing {key}"))?;
        Ok(Some((session, at)))
    }

    /// Put `state`, the dumped session of `run` whose [`TrailSession::digest`] is `digest`, apart.
    pub(super) async fn put_dump(&self, run: &RunId, digest: &str, state: Vec<u8>) -> Result<()> {
        self.put_bytes(trail_dump_key(&self.ant, run, digest), state).await
    }

    pub(super) fn session_key(&self, run: &RunId) -> String {
        trail_session_key(&self.ant, run)
    }

    pub(super) async fn entry(&self, run: &RunId, call: u32) -> Result<Option<JournalEntry>> {
        let entry: Option<JournalEntry> = self.get(trail_call_key(&self.ant, run, call)).await?;
        Ok(entry.filter(|entry| entry.call == call))
    }

    pub(super) async fn put_entry(&self, run: &RunId, entry: &JournalEntry) -> Result<()> {
        self.put(trail_call_key(&self.ant, run, entry.call), entry).await
    }

    pub(super) async fn delete_entry(&self, run: &RunId, call: u32) -> Result<()> {
        self.kv.delete(trail_call_key(&self.ant, run, call)).await
    }

    /// What the conductor keeps of the step thread `thread`.
    pub(super) async fn step(&self, thread: &ThreadId) -> Result<Option<TrailStepThread>> {
        self.get(trail_step_key(&self.ant, thread)).await
    }

    /// Keep `step`, the step thread `thread`, under its own key and under its run's thread, where a human reads the
    /// steps of that thread alone.
    pub(super) async fn put_step(&self, thread: &ThreadId, step: &TrailStepThread) -> Result<()> {
        self.put(trail_step_key(&self.ant, thread), step).await?;
        self.put_thread_step(thread, step).await
    }

    /// Keep `step`, the step thread `thread`, under its run's thread alone.
    pub(super) async fn put_thread_step(&self, thread: &ThreadId, step: &TrailStepThread) -> Result<()> {
        self.put(trail_thread_step_key(&self.ant, &step.run_thread, thread), step).await
    }

    /// The runs the ant started answering the step on `thread`.
    pub(super) async fn answering(&self, thread: &ThreadId) -> Result<Option<TrailAnswering>> {
        self.get(trail_answering_key(&self.ant, thread)).await
    }

    pub(super) async fn put_answering(&self, thread: &ThreadId, record: &TrailAnswering) -> Result<()> {
        self.put(trail_answering_key(&self.ant, thread), record).await
    }

    /// The runs of the index: those started or resumed and not finished.
    pub(super) async fn runs(&self) -> Result<Vec<RunId>> {
        let index: Option<TrailRunIndex> = self.get(trail_runs_index_key(&self.ant)).await?;
        Ok(index.unwrap_or_default().runs)
    }

    /// Add `run` to the index, or remove it.
    pub(super) async fn list(&self, run: &RunId, listed: bool) -> Result<()> {
        let _held = self.index.lock().await;
        let mut runs = self.runs().await?;
        if runs.contains(run) == listed {
            return Ok(());
        }
        if listed {
            runs.push(run.clone());
        } else {
            runs.retain(|r| r != run);
        }
        self.put(trail_runs_index_key(&self.ant), &TrailRunIndex { runs }).await
    }
}
