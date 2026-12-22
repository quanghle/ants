//! The messages the home of a human derives its counts from, found by the subjects that carry them, not by reading
//! every message of the window, which on a colony with a large stream is more than a status line can wait for. [`first`]
//! reads the inboxes of the humans, what the humans and their assistants sent, dead letters, and what the ants that told
//! of a harness unable to serve sent since. [`First::delegated`] reads, for the threads whose latest message is an
//! ant's answer the human has yet to read, what each ant on them sent, hop by hop along who messaged whom, as the
//! other ants' replies decide whether the thread is finished.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use ants_client::entry::Entry;
use ants_client::facts::waits;
use ants_daemon::stream::reading::{self, Reading};
use ants_proto::{Humans, ThreadId, UserId, subject};
use anyhow::{Context as _, Result};
use async_nats::jetstream::{self, consumer};
use serde::Deserialize;

use crate::people::behalf::Checker;
use crate::threads::thread::{self, Parser};

/// A message as the stream stored it.
struct Stored {
    at: SystemTime,
    message: async_nats::Message,
}

/// The messages stored on `filter` from `start` on.
async fn on(js: &jetstream::Context, filter: &str, start: consumer::DeliverPolicy) -> Result<Vec<(u64, Stored)>> {
    let mut read = Vec::new();
    reading::read_back_messages(js, "", Reading::Gets, filter, start, |seq, at, msg| {
        read.push((seq, Stored { at, message: msg }));
        ControlFlow::Continue(())
    })
    .await
    .with_context(|| format!("reading {filter}"))?;
    Ok(read)
}

async fn on_all(
    js: &jetstream::Context,
    filters: &[String],
    start: &consumer::DeliverPolicy,
) -> Result<BTreeMap<u64, Stored>> {
    let reads = filters.iter().map(|filter| on(js, filter, *start));
    Ok(futures::future::try_join_all(reads).await?.into_iter().flatten().collect())
}

async fn parsed(stored: &BTreeMap<u64, Stored>, checker: &Arc<Checker>) -> Vec<Entry> {
    let mut parser = Parser::default().checking(Some(checker.clone()));
    let mut entries = Vec::new();
    for (seq, stored) in stored {
        entries.extend(parser.read(*seq, stored.at.into(), &stored.message.subject, &stored.message.payload).await);
    }
    entries
}

/// What every stored message of a thread has, whichever of its three kinds.
#[derive(Deserialize)]
struct OnThread {
    thread_id: ThreadId,
}

/// What [`first`] read.
pub struct First {
    stored: BTreeMap<u64, Stored>,
    /// The entries of the messages read, in stream order.
    pub entries: Vec<Entry>,
    senders: BTreeSet<UserId>,
    checker: Arc<Checker>,
    /// Where the window the messages were read from starts.
    window: consumer::DeliverPolicy,
    window_start: Option<SystemTime>,
}

/// The users whose messages the home of `me` derives its counts from: the humans and their assistants.
async fn senders(checker: &Checker, me: &UserId, humans: &Humans) -> BTreeSet<UserId> {
    let mut senders: BTreeSet<UserId> = humans.iter().cloned().chain([me.clone()]).collect();
    for human in senders.clone() {
        senders.extend(checker.assistant(&human).await);
    }
    senders
}

/// What `user` sent, whichever of its subjects.
fn sent_by(user: &UserId) -> [String; 3] {
    [subject::inbox_from(user), subject::chan_from(user), subject::notes_from(user)]
}

/// The messages `me`'s home derives its counts from but for the ants' own, read from the last `since` (everything
/// the stream keeps for zero), whatever other threads there are.
pub async fn first(
    js: &jetstream::Context,
    checker: &Arc<Checker>,
    me: &UserId,
    humans: &Humans,
    since: Duration,
) -> Result<First> {
    let start = thread::window(since);
    let senders = senders(checker, me, humans).await;
    let recipients: BTreeSet<&UserId> = humans.iter().chain([me]).collect();
    let mut filters = vec![subject::DEAD_ALL.to_owned()];
    filters.extend(recipients.iter().map(|human| subject::inbox_of(human)));
    filters.extend(senders.iter().flat_map(sent_by));
    let mut stored = on_all(js, &filters, &start).await?;

    // The ants that told a human of a harness unable to serve: what they sent since tells whether they serve again.
    let mut waiting: BTreeMap<UserId, u64> = BTreeMap::new();
    let first_read = parsed(&stored, checker).await;
    for e in &first_read {
        let told = e.notice.is_some_and(|n| n.needs_action() && waits(n));
        if let (true, Some(to), Some(ant)) = (told, &e.to, &e.from)
            && recipients.contains(to)
            && !senders.contains(ant)
        {
            waiting.entry(ant.clone()).and_modify(|first| *first = (*first).min(e.seq)).or_insert(e.seq);
        }
    }
    for (ant, seq) in &waiting {
        let from = consumer::DeliverPolicy::ByStartSequence { start_sequence: *seq };
        stored.extend(on_all(js, &sent_by(ant), &from).await?);
    }
    let entries = if waiting.is_empty() { first_read } else { parsed(&stored, checker).await };
    let window_start = SystemTime::now().checked_sub(since).filter(|_| !since.is_zero());
    Ok(First { stored, entries, senders, checker: checker.clone(), window: start, window_start })
}

/// Whether messages on `threads` may be older than the first read on them: a thread that started before the window
/// starting at `window`, or whose first entry is not a sender's, as one started by an ant for a human would be.
fn reaches_back(
    entries: &[Entry],
    senders: &BTreeSet<UserId>,
    window: Option<SystemTime>,
    threads: &HashSet<ThreadId>,
) -> bool {
    let before = |thread: &ThreadId| {
        let started = ants_daemon::channel::thread_start(thread);
        started.zip(window).is_some_and(|(started, window)| started < window)
    };
    let mut opened: HashSet<&ThreadId> = HashSet::new();
    let mut firsts = entries.iter().filter(|e| threads.contains(&e.thread_id) && opened.insert(&e.thread_id));
    threads.iter().any(before) || firsts.any(|e| e.from.as_ref().is_none_or(|from| !senders.contains(from)))
}

impl First {
    /// Read what the ants on `threads` sent, from the first message read on one of them on, taking in the messages of
    /// those threads only: first those of the ants the threads' messages went between, then of whom they messaged,
    /// until no ant is left to read.
    pub async fn delegated(
        &mut self,
        js: &jetstream::Context,
        humans: &Humans,
        threads: &HashSet<ThreadId>,
    ) -> Result<()> {
        let on_threads = |e: &&Entry| threads.contains(&e.thread_id);
        let Some(first) = self.entries.iter().filter(on_threads).map(|e| e.seq).min() else { return Ok(()) };
        let start = if reaches_back(&self.entries, &self.senders, self.window_start, threads) {
            self.window
        } else {
            consumer::DeliverPolicy::ByStartSequence { start_sequence: first }
        };
        let mut read = self.senders.clone();
        let users = self.entries.iter().filter(on_threads).flat_map(|e| [e.from.as_ref(), e.to.as_ref()]).flatten();
        let mut frontier: BTreeSet<UserId> =
            users.filter(|u| !read.contains(*u) && !humans.contains(u)).cloned().collect();
        while !frontier.is_empty() {
            read.extend(frontier.iter().cloned());
            let filters: Vec<String> = frontier.iter().flat_map(sent_by).collect();
            frontier = BTreeSet::new();
            for (seq, found) in on_all(js, &filters, &start).await? {
                let Ok(OnThread { thread_id }) = serde_json::from_slice(&found.message.payload) else { continue };
                if !threads.contains(&thread_id) {
                    continue;
                }
                if let Some((to, _)) = subject::parse_inbox(&found.message.subject)
                    && !read.contains(&to)
                    && !humans.contains(&to)
                {
                    frontier.insert(to);
                }
                self.stored.insert(seq, found);
            }
        }
        self.entries = parsed(&self.stored, &self.checker).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use ants_client::entry::Kind;

    use super::*;
    use crate::test_support::live::{message, user};

    #[test]
    fn a_thread_may_reach_back_past_what_was_read_when_it_began_before_the_window_or_with_no_sender() {
        let senders = BTreeSet::from([user("alice")]);
        let window = Some(SystemTime::now() - Duration::from_hours(7 * 24));
        let old: ThreadId = "018bcfe5-6800-7000-8000-000000000000".parse().unwrap();
        let (recent, by_ant) = (ThreadId::generate(), ThreadId::generate());
        let opened = message(1, &recent, "alice", "lead", "deploy");
        let mut answered = message(2, &by_ant, "lead", "alice", "done");
        answered.kind = Kind::Message;
        let entries = [opened, answered];
        let threads = |t: &ThreadId| HashSet::from([t.clone()]);
        assert!(reaches_back(&entries, &senders, window, &threads(&old)));
        assert!(!reaches_back(&entries, &senders, window, &threads(&recent)));
        assert!(reaches_back(&entries, &senders, window, &threads(&by_ant)));
        assert!(!reaches_back(&entries, &senders, None, &threads(&recent)));
    }
}
