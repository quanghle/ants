//! The reads of the trail runs reporting on the thread shown, with their steps ([`ants_client::trails`]), as status
//! updates are never stored: a run's thread opened after its steps ran shows them all the same. Each conductor keeps its
//! steps under the thread of their run ([`ants_proto::trail_thread_step_key`]), so a thread's read takes its own steps
//! alone.

use std::time::Duration;

use ants_client::trails::{OnThread, Put, read_on};
use ants_proto::{TRAIL_RUNS_BUCKET, ThreadId, UserId, subject};
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use tokio::time::Instant;

use crate::buckets::latest_timed_in;
use crate::live::maybe;

/// How long after a run is heard of its records are read again: what it told is stored by then, and a burst of status
/// updates makes one read.
const AGAIN_AFTER: Duration = Duration::from_secs(1);

/// The runs and steps read for the thread shown, by the thread they report on, or why they could not be.
pub struct Event(pub ThreadId, pub anyhow::Result<Vec<(ThreadId, OnThread)>>);

/// The thread whose runs the view shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shown {
    pub thread: ThreadId,
    /// The ants on it, which may conduct runs reporting there.
    pub ants: Vec<UserId>,
    /// How many status updates told of those runs ([`ants_client::trails::Trails::heard`]).
    pub heard: u64,
}

/// The reads of the runs reporting on the thread shown: whenever it, or the ants known on it, change, soon after one of
/// the runs was heard of, and when asked again.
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
mod tests {
    use ants_proto::{
        Role, RunState, TrailRun, TrailRunIndex, TrailStepThread, trail_runs_index_key, trail_thread_step_key,
    };
    use chrono::Utc;

    use super::*;
    use crate::connection::Nats;
    use crate::test_support::Server;
    use crate::test_support::live::user;

    #[tokio::test]
    async fn a_human_reads_the_runs_of_the_thread_shown_and_again_soon_after_one_is_heard_of() {
        let Some(server) = Server::start() else { return };
        let creds = server.creds_as(&user("alice"), Role::Human);
        let (_alice, js) = Nats::new(&server.url, Some(&creds), None, None).unwrap().connect("test").await.unwrap();
        let lead = user("lead");
        let (_lead, lead_js) = server.connect(&lead).await;
        let put = async |key: String, value: serde_json::Value| {
            let payload = serde_json::to_vec(&value).unwrap().into();
            lead_js.publish(format!("$KV.{TRAIL_RUNS_BUCKET}.{key}"), payload).await.unwrap().await.unwrap();
        };
        let run = |trail: &str| ants_test_support::trail_run(&lead, Some(trail), RunState::Running, Utc::now());
        let (stepped, other) = (run("review"), run("other"));
        let (thread, own, elsewhere) = (stepped.thread.clone(), ThreadId::generate(), ThreadId::generate());
        let fresh = TrailRun { thread: thread.clone(), ..run("fix-ci") };
        for run in [&stepped, &fresh, &other] {
            put(run.key(), serde_json::to_value(run).unwrap()).await;
        }
        for (run, step) in [(&stepped, &own), (&other, &elsewhere)] {
            let marker = TrailStepThread {
                run: run.run.clone(),
                call: 1,
                to: user("dev-b"),
                run_thread: run.thread.clone(),
                label: None,
                phase: None,
            };
            put(trail_thread_step_key(&lead, &run.thread, step), serde_json::to_value(marker).unwrap()).await;
        }

        let mut io = Io::new(js);
        let mut shown = Shown { thread: thread.clone(), ants: vec![lead.clone()], heard: 0 };
        io.watch(Some(shown.clone()));
        let trails = async |io: &mut Io| {
            let Event(of, found) = io.next().await;
            let mut found = found.unwrap();
            assert_eq!((&of, found.len()), (&thread, 1));
            let on = found.remove(0).1;
            assert_eq!(on.steps.iter().map(|s| &s.thread).collect::<Vec<_>>(), [&own], "the thread's alone");
            on.runs.into_iter().map(|run| run.trail).collect::<Vec<_>>()
        };
        assert_eq!(trails(&mut io).await, ["review"]);

        let index = TrailRunIndex { runs: vec![stepped.run.clone(), fresh.run.clone(), other.run.clone()] };
        put(trail_runs_index_key(&lead), serde_json::to_value(index).unwrap()).await;
        shown.heard = 1;
        io.watch(Some(shown));
        assert_eq!(trails(&mut io).await, ["review", "fix-ci"], "one with no step yet, not another thread's");
    }
}
