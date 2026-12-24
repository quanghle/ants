//! The one-host seam for a colony session. Nothing here names a transport, route, subject or store.

use std::future::Future;

use ants_client::entry::{Entry, Kind};
use ants_proto::{BoardPrefix, ChannelId, MilestoneId, ThreadId, UserId, Uuid};

use crate::Link;

/// A part's opening, changed when it is closed and reopened or is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Opening(pub u64);

/// The part of the colony a read or an update covers.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Part {
    Feed,
    Thread(ThreadId),
    Channel(ChannelId),
    Inbox,
    Board(BoardPrefix),
    Milestone(MilestoneId),
    Ant(UserId),
    Tree(ThreadId),
    Search,
    Reactions(Uuid),
    Images(Uuid),
    Home,
    /// The host's remaining view reads, until each is represented by its own part.
    Views,
    /// Outcomes of jobs started at the command bar.
    Commands,
}

/// A part being watched, and the opening that must still be current for its answer to apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wanted {
    pub part: Part,
    pub opening: Opening,
}

/// A write or exec, identified by the host across retries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request<T> {
    pub id: Uuid,
    pub command: T,
}

/// The rows in one read, as stored messages or a snapshot bounded by the sequences it covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Messages {
    Stored(Vec<Entry>),
    Snapshot { from: Option<u64>, through: u64, entries: Vec<Entry> },
}

/// The result of a write or exec: one outcome, including any warnings and reads to refresh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub lines: Vec<String>,
    pub warnings: Vec<String>,
    pub refresh: Vec<Part>,
}

/// A live change, a read, or one command's outcome.
#[derive(Debug)]
pub enum Update<T> {
    Messages { part: Part, opening: Opening, messages: Messages },
    Read { part: Part, opening: Opening, value: T },
    Gone(Part),
    Link(Link),
    Ended(String),
    Unanswered { part: Part, opening: Opening },
    Failed { part: Part, opening: Opening, text: String },
    Outcome { id: Uuid, result: Result<Outcome, String>, detail: Option<T> },
}

/// The openings currently watched, so a late answer cannot restore a closed or reopened part.
#[derive(Debug, Default)]
pub struct Openings {
    current: std::collections::HashMap<Part, Opening>,
    active: std::collections::HashSet<Part>,
}

impl Openings {
    pub fn open(&mut self, part: Part) -> Opening {
        let at = self.current.entry(part.clone()).or_default();
        at.0 += 1;
        self.active.insert(part);
        *at
    }

    pub fn close(&mut self, part: &Part) {
        self.active.remove(part);
    }

    pub fn accepts(&self, part: &Part, opening: Opening) -> bool {
        self.active.contains(part) && self.current.get(part) == Some(&opening)
    }
}

/// A colony's reads, writes and live feed. A host is used by static dispatch on a single thread.
pub trait Host {
    /// Host-specific read values for this first seam slice; the shared wire and derived data remain in `ants-client`.
    /// The remaining shared read requests and values go here in ants-jbg.18.7 with the rest of slice 2.
    type Read;
    /// Host-specific commands for this slice. The shared command grammar goes here in ants-jbg.18.7.
    type Command;

    /// Replace the parts currently watched. The host decides how to keep them current.
    fn watch(&mut self, wanted: &[Wanted]);
    /// Start a request at once. The host keeps its key across retries and reports exactly one outcome.
    fn start(&mut self, request: Request<Self::Command>);
    /// The next live or completed event. Cancelling and calling this again must lose nothing.
    fn next(&mut self) -> impl Future<Output = Update<Self::Read>>;
}

/// A stored message held by each part that supplied it.
#[derive(Debug, Default)]
pub struct Held {
    parts: std::collections::HashMap<Part, std::collections::HashMap<Identity, Entry>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Identity {
    Sequence(u64),
    Tool(Option<UserId>, Uuid, String),
    NoReply(Option<UserId>, Uuid),
    Rejected(Option<UserId>, Uuid),
    Ended(Option<UserId>, Uuid),
}

impl Identity {
    fn of(entry: &Entry) -> Self {
        match entry.kind {
            Kind::Tool if let Some(tool) = &entry.tool => {
                Self::Tool(entry.from.clone(), tool.message, tool.call_id.clone())
            }
            Kind::NoReply if let Some(no_reply) = &entry.no_reply => {
                Self::NoReply(entry.from.clone(), no_reply.message)
            }
            Kind::Rejected if let Some(rejected) = &entry.rejected => {
                Self::Rejected(entry.from.clone(), rejected.request)
            }
            Kind::Ended if let Some(ended) = &entry.ended => Self::Ended(entry.from.clone(), ended.message),
            _ => Self::Sequence(entry.seq),
        }
    }
}

impl Held {
    /// Apply a read and return the messages currently held in sequence order.
    pub fn take(&mut self, part: Part, messages: Messages) -> Vec<Entry> {
        let held = self.parts.entry(part).or_default();
        match messages {
            Messages::Stored(entries) => {
                for entry in entries {
                    let id = Identity::of(&entry);
                    if held.get(&id).is_none_or(|old| old.seq <= entry.seq) {
                        held.insert(id, entry);
                    }
                }
            }
            Messages::Snapshot { from, through, entries } => {
                let incoming = entries
                    .iter()
                    .filter(|entry| from.is_none_or(|from| entry.seq >= from) && entry.seq <= through)
                    .map(Identity::of)
                    .collect::<std::collections::HashSet<_>>();
                held.retain(|id, entry| {
                    from.is_some_and(|from| entry.seq < from) || entry.seq > through || incoming.contains(id)
                });
                for entry in entries {
                    let id = Identity::of(&entry);
                    if from.is_none_or(|from| entry.seq >= from)
                        && entry.seq <= through
                        && held.get(&id).is_none_or(|old| old.seq <= entry.seq)
                    {
                        held.insert(id, entry);
                    }
                }
            }
        }
        self.entries()
    }

    /// Drop all messages held only by `part`.
    pub fn gone(&mut self, part: &Part) -> Vec<Entry> {
        self.parts.remove(part);
        self.entries()
    }

    fn entries(&self) -> Vec<Entry> {
        let mut all = std::collections::HashMap::new();
        for held in self.parts.values() {
            for (id, entry) in held {
                if all.get(id).is_none_or(|old: &Entry| old.seq < entry.seq) {
                    all.insert(id.clone(), entry.clone());
                }
            }
        }
        let mut all: Vec<_> = all.into_values().collect();
        all.sort_by_key(|entry| entry.seq);
        all
    }
}

/// A scripted host for the contract tests run by a host crate. It needs no runtime or server dependency.
#[cfg(any(test, feature = "test-support"))]
pub mod scripted {
    use std::collections::VecDeque;

    use super::*;

    pub struct Host<T> {
        pub wanted: Vec<Wanted>,
        pub requests: Vec<Request<T>>,
        pub updates: VecDeque<Update<()>>,
    }

    impl<T> Default for Host<T> {
        fn default() -> Self {
            Self { wanted: Vec::new(), requests: Vec::new(), updates: VecDeque::new() }
        }
    }

    impl<T> super::Host for Host<T> {
        type Read = ();
        type Command = T;

        fn watch(&mut self, wanted: &[Wanted]) {
            self.wanted = wanted.to_vec();
        }

        fn start(&mut self, request: Request<T>) {
            let id = request.id;
            self.requests.push(request);
            self.updates.push_back(Update::Outcome {
                id,
                result: Ok(Outcome { lines: Vec::new(), warnings: Vec::new(), refresh: Vec::new() }),
                detail: None,
            });
        }

        async fn next(&mut self) -> Update<()> {
            if let Some(update) = self.updates.pop_front() { update } else { std::future::pending().await }
        }
    }
}

#[cfg(test)]
mod tests {
    use ants_client::entry::{PromptEnded, ToolCall};
    use ants_proto::{PromptEnd, TimelineEnd};
    use chrono::Utc;

    use super::*;

    fn entry(seq: u64) -> Entry {
        Entry::new(seq, Utc::now(), Kind::Message, "019a".parse().unwrap())
    }

    #[test]
    fn snapshots_change_only_their_part_and_keep_a_message_another_part_holds() {
        let mut held = Held::default();
        let thread = Part::Thread("019a".parse().unwrap());
        held.take(Part::Feed, Messages::Stored(vec![entry(1), entry(2)]));
        held.take(thread.clone(), Messages::Snapshot { from: None, through: 2, entries: vec![entry(1), entry(2)] });
        assert_eq!(
            held.take(thread.clone(), Messages::Snapshot { from: None, through: 2, entries: vec![entry(2)] }).len(),
            2
        );
        assert_eq!(held.gone(&thread).iter().map(|e| e.seq).collect::<Vec<_>>(), [1, 2]);
        assert_eq!(
            held.take(Part::Feed, Messages::Snapshot { from: None, through: 2, entries: vec![entry(2)] })
                .iter()
                .map(|e| e.seq)
                .collect::<Vec<_>>(),
            [2]
        );
    }

    #[test]
    fn older_snapshot_records_do_not_replace_newer_timeline_identities() {
        fn end(seq: u64) -> Entry {
            let mut entry = entry(seq);
            entry.from = Some("dev-a".parse().unwrap());
            entry.kind = Kind::Ended;
            entry.ended = Some(Box::new(PromptEnded {
                message: Uuid::nil(),
                end: TimelineEnd {
                    how: PromptEnd::NoReply,
                    duration_ms: 0,
                    tokens: 0,
                    cost: 0.0,
                    asked: 0,
                    rebuilt: false,
                    calls: Default::default(),
                    sense_calls: 0,
                },
            }));
            entry
        }
        fn tool(seq: u64, status: &str) -> Entry {
            let mut entry = entry(seq);
            entry.from = Some("dev-a".parse().unwrap());
            entry.kind = Kind::Tool;
            entry.tool = Some(ToolCall {
                call_id: "call".to_owned(),
                message: Uuid::nil(),
                tool_kind: None,
                status: Some(status.to_owned()),
                duration_ms: None,
                paths: Vec::new(),
            });
            entry
        }
        let part = Part::Thread("019a".parse().unwrap());
        let mut held = Held::default();
        held.take(part.clone(), Messages::Stored(vec![end(10), tool(9, "ended")]));
        let rows = held.take(part.clone(), Messages::Snapshot { from: None, through: 8, entries: vec![end(5)] });
        assert_eq!(rows.iter().map(|e| e.seq).collect::<Vec<_>>(), [9, 10]);
        let rows = held.take(
            part.clone(),
            Messages::Snapshot { from: None, through: 12, entries: vec![end(5), tool(6, "running")] },
        );
        assert_eq!(rows.iter().map(|e| e.seq).collect::<Vec<_>>(), [9, 10]);
        assert_eq!(rows[0].tool.as_ref().unwrap().status.as_deref(), Some("ended"));
        let rows =
            held.take(part, Messages::Snapshot { from: None, through: 12, entries: vec![end(11), tool(12, "ended")] });
        assert_eq!(rows.iter().map(|e| e.seq).collect::<Vec<_>>(), [11, 12]);
    }

    #[test]
    fn an_opening_never_reuses_the_number_of_a_closed_part() {
        let mut openings = Openings::default();
        let part = Part::Feed;
        let first = openings.open(part.clone());
        assert!(openings.accepts(&part, first));
        openings.close(&part);
        assert!(!openings.accepts(&part, first));
        let second = openings.open(part.clone());
        assert_ne!(first, second);
        assert!(!openings.accepts(&part, first));
        assert!(openings.accepts(&part, second));
    }

    #[test]
    fn scripted_host_reports_one_outcome_and_cancelling_next_loses_nothing() {
        use std::task::{Context, Poll, Waker};

        let mut host = scripted::Host::<&str>::default();
        let id = Uuid::nil();
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        {
            let mut next = std::pin::pin!(Host::next(&mut host));
            assert!(next.as_mut().poll(&mut context).is_pending());
        }
        Host::start(&mut host, Request { id, command: "send" });
        assert_eq!(host.requests.len(), 1);
        {
            let mut next = std::pin::pin!(Host::next(&mut host));
            assert!(
                matches!(next.as_mut().poll(&mut context), Poll::Ready(Update::Outcome { id: got, result: Ok(_), .. }) if got == id)
            );
        }
        assert!(std::pin::pin!(Host::next(&mut host)).as_mut().poll(&mut context).is_pending());
    }
}
