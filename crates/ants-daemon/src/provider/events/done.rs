//! The threads marked done ([`EventKind::ThreadDone`](ants_proto::provider::EventKind::ThreadDone)): a human, or an
//! assistant for one, marks a thread done ([`mark`]), putting its marking under a key of its own ([`done_mark_key`])
//! before the thread's done state ([`ThreadDone`]) in [`THREADS_BUCKET`]. The bucket keeps one message per key, so an
//! undo or a newer mark replaces a done state; a marking stays for [`MARKING_KEPT`], so no later change of the
//! thread's done state takes it before each ant has heard of it. The daemon serving an ant hears every marking put
//! there through the ant's durable consumer ([`done_reader`]), one at a time, and tells the ant's provider of those on
//! a thread the ant holds a session of. It acks a marking once its event is stored, so one put while the daemon was
//! down is told once it is back.

use crate::bus::relayed::{self, Read};
use std::time::Duration;

use ants_proto::{THREADS_BUCKET, ThreadDone, ThreadId, UserId, done_key, done_mark_key, done_reader, subject};
use anyhow::{Context as _, Result};
use async_nats::jetstream::{self, consumer};
use futures::StreamExt as _;
use uuid::Uuid;

use super::Lifecycle;
use crate::bus::Place;
use crate::profile::identity::Identity;
use crate::records::direct_kv::DirectKv;

/// How long a marking waits for its ack before it comes again.
const ACK_WAIT: Duration = Duration::from_secs(30);
/// The backoff after the consumer failed, doubling with each next failure up to [`LAST_RETRY`].
const FIRST_RETRY: Duration = Duration::from_secs(5);
const LAST_RETRY: Duration = Duration::from_mins(10);
/// How long a marking of a thread done stays for the daemons of ants not served meanwhile to hear of.
pub const MARKING_KEPT: Duration = crate::bus::RETENTION;

/// Mark the thread of `done` done in `threads`: its marking, for the ants' daemons to hear of, then its done state.
/// A marking stored without its done state, as the second put failed, is told all the same, at least once.
pub async fn mark(threads: &DirectKv, done: &ThreadDone) -> Result<()> {
    let value = serde_json::to_vec(done)?;
    let marking = done_mark_key(&done.thread_id, &Uuid::new_v4());
    threads.put_for(&marking, value.clone(), MARKING_KEPT).await.context("storing the marking done")?;
    threads.put(done_key(&done.thread_id), value).await.context("storing the done state")
}

/// Hear of the threads marked done for good, telling `lifecycle` of those `has_session` says the ant `ant` holds a
/// session of, with the reader's place kept in `identity`, the ant's record; pending for good without a lifecycle.
pub async fn hear(
    js: &jetstream::Context,
    ant: &UserId,
    identity: Option<&Identity>,
    lifecycle: Option<&Lifecycle>,
    has_session: impl AsyncFn(&ThreadId) -> bool,
) {
    let Some(lifecycle) = lifecycle else { return std::future::pending().await };
    let mut backoff = FIRST_RETRY;
    loop {
        match consumer(js, ant, identity.cloned().map(Place::dones)).await {
            Ok(mut dones) => loop {
                match dones.next().await {
                    Some(Ok(message)) => {
                        backoff = FIRST_RETRY;
                        take(&message, lifecycle, &has_session).await;
                    }
                    Some(Err(e)) => tracing::debug!(error = %e, "hearing of the threads marked done"),
                    None => break,
                }
            },
            Err(e) => {
                let error = format!("{e:#}");
                tracing::warn!(error, retry_in = backoff.as_secs(), "hearing of the threads marked done");
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(LAST_RETRY);
    }
}

/// The markings put from now on, from the durable consumer of `ant`, created if missing: one in hand at a time, so
/// they are told in the order they were put. Those put since the hub lost it at `place` come too.
pub async fn consumer(js: &jetstream::Context, ant: &UserId, place: Option<Place>) -> Result<crate::bus::Pull> {
    let stream = js.get_stream_no_info(subject::kv_stream(THREADS_BUCKET)).await?;
    let name = done_reader(ant);
    let config = consumer::pull::Config {
        durable_name: Some(name.clone()),
        filter_subject: subject::kv(THREADS_BUCKET, "done.*.*"),
        deliver_policy: consumer::DeliverPolicy::New,
        ack_policy: consumer::AckPolicy::Explicit,
        ack_wait: ACK_WAIT,
        max_ack_pending: 1,
        ..Default::default()
    };
    let consumer = crate::bus::durable_at(&stream, config, place.as_ref()).await.with_context(|| {
        format!("creating consumer {name} (`ants init` as a human creates bucket {THREADS_BUCKET})")
    })?;
    Ok(crate::bus::pull(stream, consumer).await?.keeping(place))
}

/// Tell of the thread `message` marks done, when the ant holds a session of it, then ack the message: not when the
/// event could not be stored, so the message comes again.
async fn take(message: &jetstream::Message, lifecycle: &Lifecycle, has_session: &impl AsyncFn(&ThreadId) -> bool) {
    if let Some((thread, done)) = marked(message)
        && has_session(&thread).await
    {
        let seq = match message.info() {
            Ok(info) => info.stream_sequence,
            Err(e) => return tracing::warn!(%thread, error = %e, "reading the sequence of a marking done"),
        };
        if let Err(e) = lifecycle.thread_done(&thread, seq, done.at).await {
            return tracing::warn!(%thread, error = format!("{e:#}"), "telling of a thread marked done");
        }
    }
    crate::bus::ack(message).await;
}

/// The thread a message of the bucket's stream marks done, and its done state: None for a deleted one, one a stream
/// relayed, or one that does not parse or names another thread than its key.
fn marked(message: &jetstream::Message) -> Option<(ThreadId, ThreadDone)> {
    if relayed::stored_relayed(message.headers.as_ref(), &message.payload, Read::Consumer) {
        tracing::warn!(subject = %message.subject, "skipping a done state a stream relayed");
        return None;
    }
    let removed = message.headers.as_ref().and_then(|h| h.get("KV-Operation")).is_some_and(|op| op.as_str() != "PUT");
    if removed {
        return None;
    }
    let marking = subject::kv_key(THREADS_BUCKET, message.subject.as_str())?.strip_prefix("done.")?;
    let thread: ThreadId = marking.split_once('.')?.0.parse().ok()?;
    let done: ThreadDone = serde_json::from_slice(&message.payload).ok()?;
    (done.thread_id == thread).then_some((thread, done))
}

#[cfg(test)]
mod tests {
    use ants_proto::provider::{Event, EventKind};
    use ants_proto::{UserId, done_key};
    use ants_test_support::NatsServer;

    use super::*;
    use crate::bus;
    use crate::provider::events::tests::{Recording, outbox_to};
    use crate::records::direct_kv::Lookup;
    use crate::sync::MutexExt as _;

    #[tokio::test]
    async fn each_marking_of_a_thread_done_is_told_to_the_provider_of_an_ant_holding_its_session_once() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
        let stream = js.create_stream(crate::hub::threads_config()).await.unwrap();
        let threads = DirectKv::new(&js, None, THREADS_BUCKET).await.unwrap();
        let ant: UserId = "dev-a".parse().unwrap();
        let [held, undone, other, later] = std::array::from_fn(|_| ThreadId::generate());
        let provider = Recording::taking_events();
        let outbox = outbox_to(provider.clone()).await;
        let home = server.dir().join("lifecycle");
        let lifecycle = Lifecycle::open(&outbox, &ant, "id-1", &home).await.unwrap();
        let has_session = async |thread: &ThreadId| *thread != other;
        let done_as_of = async |thread: &ThreadId, after| {
            let done =
                ThreadDone::new(thread.clone(), ants_test_support::human(), ants_proto::LogSeq::of_stream(after));
            super::mark(&threads, &done).await.unwrap();
            done
        };
        let clear = async |thread: &ThreadId| threads.delete(done_key(thread)).await.unwrap();
        let heard = async || {
            ants_test_support::eventually("every marking acked", async || {
                let info = stream.consumer_info(done_reader(&ant)).await.unwrap();
                info.num_pending == 0 && info.num_ack_pending == 0
            })
            .await;
            ants_test_support::eventually("the provider outbox drained", async || {
                outbox.pending(&home).await.is_empty()
            })
            .await;
        };
        let thread_done = |thread: &ThreadId, done: &ThreadDone, told: &Event| {
            assert_eq!(told.kind, EventKind::ThreadDone);
            assert_eq!((&told.ant, told.identity.as_str()), (&ant, "id-1"));
            assert_eq!((told.thread.as_ref(), told.at), (Some(thread), done.at));
        };

        // Every change lands before the reader reads any: an undo or a newer mark replaces the done state only.
        drop(consumer(&js, &ant, None).await.unwrap());
        done_as_of(&other, 7).await;
        let first = done_as_of(&held, 7).await;
        clear(&held).await;
        let second = done_as_of(&held, 9).await;
        let cleared = done_as_of(&undone, 7).await;
        clear(&undone).await;
        tokio::select! {
            () = hear(&js, &ant, None, Some(&lifecycle), has_session) => unreachable!(),
            () = heard() => {}
        }
        let got = provider.got.locked().clone();
        assert_eq!(
            got.len(),
            4,
            "the ant told added, then of each marking of the threads it holds a session of: {got:?}"
        );
        assert_eq!(got[0].kind, EventKind::AntAdded);
        thread_done(&held, &first, &got[1]);
        thread_done(&held, &second, &got[2]);
        thread_done(&undone, &cleared, &got[3]);
        let Lookup::Value(state) = threads.lookup(done_key(&held)).await.unwrap() else { panic!("held is done") };
        assert_eq!(serde_json::from_slice::<ThreadDone>(&state).unwrap(), second, "the latest done state stays");
        assert!(matches!(threads.lookup(done_key(&undone)).await.unwrap(), Lookup::NoValue), "the undo stays");

        let marked = done_as_of(&later, 7).await;
        tokio::select! {
            () = hear(&js, &ant, None, Some(&lifecycle), has_session) => unreachable!(),
            () = heard() => {}
        }
        let got = provider.got.locked().clone();
        assert_eq!(got.len(), 5, "only the new mark told after the reader resumed: {got:?}");
        thread_done(&later, &marked, &got[4]);

        let marked = async {
            ants_test_support::eventually("the reader back", async || {
                stream.consumer_info(done_reader(&ant)).await.is_ok_and(|info| info.num_waiting > 0)
            })
            .await;
            js.delete_consumer_from_stream(done_reader(&ant), subject::kv_stream(THREADS_BUCKET)).await.unwrap();
            let marked = done_as_of(&later, 9).await;
            ants_test_support::eventually("the marking told", async || provider.got.locked().len() > 5).await;
            heard().await;
            marked
        };
        let marked = tokio::select! {
            () = hear(&js, &ant, None, Some(&lifecycle), has_session) => unreachable!(),
            marked = marked => marked,
        };
        let got = provider.got.locked();
        assert_eq!(got.len(), 6, "a marking put while the reader was gone is told once it is created again: {got:?}");
        thread_done(&later, &marked, &got[5]);
    }

    /// Those told before are told again with the same ids.
    #[tokio::test]
    async fn a_marking_put_after_its_reader_was_lost_while_no_daemon_ran_is_told() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
        js.create_stream(crate::hub::threads_config()).await.unwrap();
        crate::hub::create_identities(&js).await.unwrap();
        let threads = DirectKv::new(&js, None, THREADS_BUCKET).await.unwrap();
        let ant: UserId = "dev-a".parse().unwrap();
        let identity = Identity::new(&js, None, &ant).await.unwrap();
        identity.ensure().await.unwrap();
        let provider = Recording::taking_events();
        let outbox = outbox_to(provider.clone()).await;
        let lifecycle = Lifecycle::open(&outbox, &ant, "id-1", &server.dir().join("lifecycle")).await.unwrap();
        let [history, first, second] = std::array::from_fn(|_| ThreadId::generate());
        let mark = async |thread: &ThreadId| {
            let done = ThreadDone::new(thread.clone(), ants_test_support::human(), ants_proto::LogSeq::of_stream(7));
            super::mark(&threads, &done).await.unwrap();
        };
        let told = |thread: &ThreadId| {
            let got = provider.got.locked();
            got.iter().filter(|e| e.thread.as_ref() == Some(thread)).map(|e| e.id).collect::<Vec<_>>()
        };

        mark(&history).await;
        drop(consumer(&js, &ant, Some(Place::dones(identity.clone()))).await.unwrap());
        for thread in [&first, &second] {
            mark(thread).await;
            tokio::select! {
                () = hear(&js, &ant, Some(&identity), Some(&lifecycle), async |_| true) => unreachable!(),
                () = ants_test_support::eventually("the marking told", async || !told(thread).is_empty()) => {}
            }
            js.delete_consumer_from_stream(done_reader(&ant), subject::kv_stream(THREADS_BUCKET)).await.unwrap();
        }
        assert!(told(&history).is_empty(), "put before the ant's first start");
        let mut ids = told(&first);
        ids.dedup();
        assert_eq!(ids.len(), 1);
    }
}
