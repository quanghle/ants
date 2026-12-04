//! The titles, TL;DRs and done states of every thread and what every ant spent, kept as ants_threads and ants_sessions
//! hold them by one consumer per kind of key ([`CARD_KEYS`]): following them takes no request per thread, however many
//! are listed, and none at all while nothing changes.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, SystemTime};

use ants_daemon::bus::relayed::{self, Read};
use ants_daemon::limits::caps::{self, Spent};
use ants_proto::{
    CARD_KEYS, SESSIONS_BUCKET, THREADS_BUCKET, ThreadDone, ThreadId, ThreadSummary, ThreadTitle, UserId, Uuid,
    parse_daily_spend_key, parse_thread_spend_key, subject,
};
use anyhow::{Context as _, Result, anyhow};
use async_nats::jetstream::{self, consumer};
use futures::StreamExt as _;
use futures::stream::{LocalBoxStream, SelectAll};
use serde::de::DeserializeOwned;
use tokio::time::Instant;

use crate::connection;

/// How long creating the consumers may take: a request that a leaf node's uplink denies is never answered.
const OPEN_WITHIN: Duration = Duration::from_secs(5);
/// How often a consumer says it is there: one unheard for longer than twice as long ended.
const HEARTBEAT: Duration = Duration::from_secs(5);
/// How long a consumer outlives its reader, which may come back, or one that reads once.
const UNHEARD: Duration = Duration::from_secs(30);
const GONE: Duration = Duration::from_secs(5);
/// How long after the last entry came those still awaited count as deleted since the consumers were created.
const QUIET: Duration = Duration::from_secs(5);

/// Whether the credentials of `nats` may follow the entries ([`ants_proto::card_rights`]): those of a human issued by an
/// ants that gave none of the rights may not.
pub fn allowed(nats: &connection::Nats<'_>) -> bool {
    ants_proto::card_rights().iter().all(|right| nats.rights.may_publish(right))
}

/// The entries followed; one malformed, or naming another thread than its key, is none.
#[derive(Debug, Default)]
struct Entries {
    /// As stored, sealed or not.
    titles: HashMap<ThreadId, ThreadTitle>,
    tldr: HashMap<ThreadId, ThreadSummary>,
    done: HashMap<ThreadId, ThreadDone>,
    /// What each ant spent on each thread since a human's last message there.
    spend: HashMap<ThreadId, BTreeMap<UserId, Spent>>,
    /// What each ant spent in each UTC day (`YYYY-MM-DD`).
    days: BTreeMap<(String, UserId), Spent>,
}

/// What is held of some threads, and what each ant spent in a UTC day.
#[derive(Debug, Default)]
pub struct Shown {
    /// As stored, sealed or not.
    pub titles: Vec<ThreadTitle>,
    pub tldr: HashMap<ThreadId, ThreadSummary>,
    pub done: HashMap<ThreadId, ThreadDone>,
    pub spend: HashMap<ThreadId, Vec<(UserId, Spent)>>,
    pub today: Vec<(UserId, Spent)>,
}

impl Entries {
    /// Take in `value`, stored under `key` of `bucket`: no entry's when the key was deleted.
    fn take(&mut self, bucket: &str, key: &str, value: &[u8]) {
        if bucket == SESSIONS_BUCKET {
            if let Some((ant, day)) = parse_daily_spend_key(key) {
                set(&mut self.days, (day, ant), serde_json::from_slice(value).ok());
            } else if let Some((ant, thread)) = parse_thread_spend_key(key) {
                set(self.spend.entry(thread).or_default(), ant, caps::thread_spent_in(value));
            }
            return;
        }
        let Some((kind, thread)) = key.split_once('.') else { return };
        let Ok(thread) = thread.parse() else { return };
        match kind {
            "title" => set_of(&mut self.titles, thread, value, |t| &t.thread_id),
            "summary" => set_of(&mut self.tldr, thread, value, |t| &t.thread_id),
            "done" => set_of(&mut self.done, thread, value, |d| &d.thread_id),
            _ => {}
        }
    }

    /// [`Entries::take`] what `msg` of `bucket` holds.
    fn take_message(&mut self, bucket: &str, msg: &jetstream::Message) {
        let Some(key) = subject::kv_key(bucket, &msg.subject) else { return };
        let relayed = relayed::stored_relayed(msg.headers.as_ref(), &msg.payload, Read::Consumer);
        if relayed {
            tracing::warn!(subject = %msg.subject, "taking a message a stream relayed onto the key for no entry");
        }
        self.take(bucket, key, if relayed { &[] } else { &msg.payload });
    }

    fn shown(&self, threads: &HashSet<ThreadId>, day: &str) -> Shown {
        let spend = threads.iter().filter_map(|thread| {
            let by = self.spend.get(thread).filter(|by| !by.is_empty())?;
            Some((thread.clone(), by.iter().map(|(ant, spent)| (ant.clone(), *spent)).collect()))
        });
        let today = self.days.iter().filter(|((of, _), _)| of == day).map(|((_, ant), spent)| (ant.clone(), *spent));
        Shown {
            titles: threads.iter().filter_map(|thread| self.titles.get(thread).cloned()).collect(),
            tldr: of(&self.tldr, threads),
            done: of(&self.done, threads),
            spend: spend.collect(),
            today: today.collect(),
        }
    }
}

fn of<T: Clone>(all: &HashMap<ThreadId, T>, threads: &HashSet<ThreadId>) -> HashMap<ThreadId, T> {
    threads.iter().filter_map(|thread| Some((thread.clone(), all.get(thread)?.clone()))).collect()
}

fn set<K: Ord>(all: &mut BTreeMap<K, Spent>, key: K, spent: Option<Spent>) {
    match spent {
        Some(spent) => _ = all.insert(key, spent),
        None => _ = all.remove(&key),
    }
}

/// Hold the entry in `value` as that of `thread`, if it is one `named` so.
fn set_of<T: DeserializeOwned>(
    all: &mut HashMap<ThreadId, T>,
    thread: ThreadId,
    value: &[u8],
    named: impl Fn(&T) -> &ThreadId,
) {
    match serde_json::from_slice::<T>(value).ok().filter(|entry| *named(entry) == thread) {
        Some(entry) => _ = all.insert(thread, entry),
        None => _ = all.remove(&thread),
    }
}

/// What following brought.
#[derive(Debug, PartialEq, Eq)]
pub enum Change {
    /// Something to show at once: every entry stored before is had, or what was said of a thread changed.
    Told,
    /// Something else, shown within a while.
    Taken,
    /// Following ended.
    Ended,
}

pub struct Followed {
    entries: Entries,
    /// What each consumer delivers, by its place in [`CARD_KEYS`]; None once it ended.
    delivered: SelectAll<LocalBoxStream<'static, (usize, Option<jetstream::Message>)>>,
    /// How many messages each consumer delivered.
    count: [u64; CARD_KEYS.len()],
    client: async_nats::Client,
    /// The connection followed on ([`connection::number`]).
    connection: u64,
    /// Whether every entry stored before following started is had, by consumer.
    had: [bool; CARD_KEYS.len()],
    /// When the last entry came.
    last: Instant,
}

impl Followed {
    /// Follow every entry, from those stored now on.
    pub async fn open(js: jetstream::Context) -> Result<Self> {
        let client = js.client();
        let connection = connection::number(&client);
        let consumers = futures::future::try_join_all(CARD_KEYS.map(|(bucket, keys)| follow(&js, bucket, keys, None)));
        let consumers = tokio::time::timeout(OPEN_WITHIN, consumers).await.context("no answer from the hub")??;
        let mut had = [false; CARD_KEYS.len()];
        let mut delivered = SelectAll::new();
        for (n, (pending, messages)) in consumers.into_iter().enumerate() {
            had[n] = pending == 0;
            let messages = messages
                .map(|msg| msg.inspect_err(|e| tracing::debug!("following the threads' titles and spend: {e}")).ok());
            let ended = futures::stream::once(async { None });
            delivered.push(messages.chain(ended).map(move |msg| (n, msg)).boxed_local());
        }
        let count = [0; CARD_KEYS.len()];
        Ok(Self { entries: Entries::default(), delivered, count, client, connection, had, last: Instant::now() })
    }

    /// Whether the connection came back since: what changed meanwhile may not have been delivered.
    pub fn interrupted(&self) -> bool {
        connection::number(&self.client) != self.connection
    }

    /// Whether every entry stored before following started is had.
    pub fn complete(&mut self) -> bool {
        if self.last.elapsed() >= QUIET {
            self.had = [true; CARD_KEYS.len()];
        }
        self.had.iter().all(|had| *had)
    }

    /// The next change, once taken in. Cancel-safe.
    pub async fn next(&mut self) -> Change {
        let Some((n, Some(msg))) = self.delivered.next().await else { return Change::Ended };
        let Ok(info) = msg.info() else { return Change::Ended };
        self.count[n] += 1;
        if info.consumer_sequence != self.count[n] {
            tracing::debug!("following the threads' titles and spend: a message was lost");
            return Change::Ended;
        }
        let all_had = info.pending == 0;
        let before = self.complete();
        self.last = Instant::now();
        let (bucket, _) = CARD_KEYS[n];
        self.entries.take_message(bucket, &msg);
        self.had[n] |= all_had;
        let told = if before { bucket != SESSIONS_BUCKET } else { self.complete() };
        if told { Change::Told } else { Change::Taken }
    }

    /// What is held of `threads`, and what each ant spent on `day` (`YYYY-MM-DD`, UTC).
    pub fn shown(&self, threads: &HashSet<ThreadId>, day: &str) -> Shown {
        self.entries.shown(threads, day)
    }
}

/// The done states put since `since`, by thread, read by one consumer.
pub async fn done_since(js: &jetstream::Context, since: SystemTime) -> Result<HashMap<ThreadId, ThreadDone>> {
    Ok(since_of(js, THREADS_BUCKET, "done.*", since).await?.done)
}

/// What each ant spent on `day` (`YYYY-MM-DD`, UTC), which put its entry since `since`, read by one consumer.
pub async fn spent_since(js: &jetstream::Context, day: &str, since: SystemTime) -> Result<Vec<(UserId, Spent)>> {
    Ok(since_of(js, SESSIONS_BUCKET, "*.day.*", since).await?.shown(&HashSet::new(), day).today)
}

/// The entries of the `keys` of `bucket`, one of [`CARD_KEYS`], put since `since`.
async fn since_of(js: &jetstream::Context, bucket: &str, keys: &str, since: SystemTime) -> Result<Entries> {
    let (mut left, mut messages) = follow(js, bucket, keys, Some(since)).await?;
    let mut entries = Entries::default();
    while left > 0 {
        let msg = messages.next().await.context("the entries ended early")??;
        left = msg.info().map_err(|e| anyhow!(e))?.pending;
        entries.take_message(bucket, &msg);
    }
    Ok(entries)
}

/// Follow the last entry of every key of `bucket` that `keys` matches, then their changes: how many entries there are,
/// and what delivers them. Not an ordered consumer: one recreates itself after a reconnect by deleting the one before,
/// which would take the right to delete any consumer of the bucket, an ant's too. With `since`, only the entries put
/// from then on, for a reader that ends soon.
async fn follow(
    js: &jetstream::Context,
    bucket: &str,
    keys: &str,
    since: Option<SystemTime>,
) -> Result<(u64, consumer::push::Messages)> {
    let config = consumer::push::Config {
        // Creating a named consumer names its filter in the subject too, which the credentials pin.
        name: Some(format!("cards-{}", Uuid::new_v4().simple())),
        deliver_subject: js.client().new_inbox(),
        filter_subject: subject::kv(bucket, keys),
        deliver_policy: since.map_or(consumer::DeliverPolicy::LastPerSubject, |since| {
            consumer::DeliverPolicy::ByStartTime { start_time: since.into() }
        }),
        replay_policy: consumer::ReplayPolicy::Instant,
        ack_policy: consumer::AckPolicy::None,
        flow_control: true,
        idle_heartbeat: HEARTBEAT,
        inactive_threshold: if since.is_some() { GONE } else { UNHEARD },
        memory_storage: true,
        num_replicas: 1,
        ..Default::default()
    };
    let following = || format!("following {keys} of {bucket}");
    let consumer = js.create_consumer_on_stream(config, subject::kv_stream(bucket)).await.with_context(following)?;
    let pending = consumer.cached_info().num_pending;
    Ok((pending, consumer.messages().await.with_context(following)?))
}

#[cfg(test)]
mod tests {
    use ants_proto::{done_key, summary_key, thread_spend_key, title_key};

    use super::*;
    use crate::test_support::live::user;

    #[test]
    fn entries_are_held_by_thread_until_deleted_or_malformed() {
        let (thread, other) = (ThreadId::generate(), ThreadId::generate());
        let threads = HashSet::from([thread.clone()]);
        let mut entries = Entries::default();
        let title = |of: &ThreadId| serde_json::to_vec(&ThreadTitle::new(of.clone(), "Deploy", user("alice")).unwrap());
        let done = serde_json::to_vec(&ThreadDone::new(thread.clone(), user("alice"), 7)).unwrap();
        for of in [&thread, &other] {
            entries.take(THREADS_BUCKET, &title_key(of), &title(of).unwrap());
        }
        entries.take(THREADS_BUCKET, &done_key(&thread), &done);
        entries.take(THREADS_BUCKET, &summary_key(&thread), b"{");
        let spent = br#"{"tokens":10,"cost":0.5,"total":{"tokens":30,"cost":1.0}}"#;
        for ant in ["dev-b", "dev-a"] {
            entries.take(SESSIONS_BUCKET, &thread_spend_key(&user(ant), &thread), spent);
        }
        entries.take(SESSIONS_BUCKET, "dev-a.day.2026-11-14", br#"{"tokens":40,"cost":2.0}"#);
        entries.take(SESSIONS_BUCKET, "dev-b.day.2026-11-13", br#"{"tokens":50,"cost":3.0}"#);

        let shown = entries.shown(&threads, "2026-11-14");
        assert_eq!(shown.titles.iter().map(|t| &t.thread_id).collect::<Vec<_>>(), [&thread]);
        assert_eq!((shown.done.len(), shown.tldr.len()), (1, 0));
        let since = Spent { tokens: 10, cost: 0.5 };
        assert_eq!(
            shown.spend,
            HashMap::from([(thread.clone(), vec![(user("dev-a"), since), (user("dev-b"), since)])])
        );
        assert_eq!(shown.today, [(user("dev-a"), Spent { tokens: 40, cost: 2.0 })], "of that day alone");

        entries.take(THREADS_BUCKET, &title_key(&thread), &title(&other).unwrap());
        entries.take(THREADS_BUCKET, &done_key(&thread), ants_proto::THREAD_UNDONE);
        for ant in ["dev-b", "dev-a"] {
            entries.take(SESSIONS_BUCKET, &thread_spend_key(&user(ant), &thread), b"");
        }
        let shown = entries.shown(&threads, "2026-11-15");
        assert!(shown.titles.is_empty() && shown.done.is_empty() && shown.spend.is_empty(), "{shown:?}");
        assert!(shown.today.is_empty(), "a new day");
    }
}
