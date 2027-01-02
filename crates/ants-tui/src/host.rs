//! The one-host seam for a colony session. Nothing here names a transport, route, subject or store.

use std::future::Future;

use ants_client::entry::{Entry, Kind};
use ants_proto::{BoardPrefix, ChannelId, MilestoneId, ThreadId, UserId, Uuid};

use crate::Link;
pub use ants_proto::links::Passed;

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
    /// The board list, rather than one named board.
    Boards,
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
    /// The remaining view reads, supplied with `Part::Views` instead of exposing the model to a host.
    pub views: Option<Views>,
}

impl Wanted {
    pub fn new(part: Part, opening: Opening) -> Self {
        Self { part, opening, views: None }
    }
}

/// The reads of the current views that are not yet represented by individual parts.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Views {
    pub cards: Vec<ThreadId>,
    pub open: Option<ThreadId>,
    pub tree: Option<(ThreadId, Vec<ThreadId>)>,
    pub steps: Option<crate::steps::Shown>,
    pub ant: Option<UserId>,
    pub memories: Option<(UserId, u32)>,
    pub mcp: Option<crate::mcp::Wanted>,
    pub settings: Option<(UserId, bool)>,
    pub milestones: crate::milestones::io::Wanted,
    pub images: Vec<ants_client::attachments::Listed>,
}

/// A write or exec, identified by the host across retries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub id: Uuid,
    pub command: Command,
}

/// The commands every host can perform.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Run(crate::exec::Job, String),
    Other(crate::model::Action),
    Open(ThreadId),
    MarkRead(ThreadId),
    MarkUnread(ThreadId, Vec<u64>),
    MarkChannel(ChannelId, Mark),
    React(Uuid, ants_proto::Reaction, bool),
    Refresh,
    RefreshHistory(ThreadId),
    RefreshPart(Part),
    RedrawImages,
}

/// Which posts of a channel to mark read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mark {
    Through(u64),
    Posts(Vec<u64>),
}

/// A read supplied by a host, or an advisory warning not associated with another outcome.
#[derive(Debug)]
pub enum Read {
    Value(Event),
    Warnings { line: String, warnings: Vec<String> },
}

/// Data read by a host; no transport errors or handles are part of this value.
pub enum Event {
    Feed(Box<crate::live::Event>),
    Home(Box<ants_proto::api::Home>, Option<u64>),
    /// The connection changed and a cached Home is stale until its next read.
    HomeStale,
    History(ThreadId, anyhow::Result<Vec<Entry>>, Opening),
    Read(crate::reads::Read),
    Finished(crate::exec::Finished),
    Viewed(Box<crate::watched::ViewEvent>),
    Log(String),
}

impl std::fmt::Debug for Event {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Feed(event) => f.debug_tuple("Feed").field(event).finish(),
            Self::Home(home, count) => f.debug_tuple("Home").field(home).field(count).finish(),
            Self::HomeStale => f.write_str("HomeStale"),
            Self::History(thread, read, opening) => {
                f.debug_tuple("History").field(thread).field(read).field(opening).finish()
            }
            Self::Read(_) => f.write_str("Read"),
            Self::Finished(finished) => match finished {
                crate::exec::Finished::Requested(id, outcome) => {
                    f.debug_tuple("Finished").field(id).field(outcome).finish()
                }
                crate::exec::Finished::Warnings { line, warnings } => {
                    f.debug_struct("Warnings").field("line", line).field("warnings", warnings).finish()
                }
            },
            Self::Viewed(_) => f.write_str("Viewed"),
            Self::Log(line) => f.debug_tuple("Log").field(line).finish(),
        }
    }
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
pub enum Update {
    Messages { part: Part, opening: Opening, messages: Messages },
    Read { part: Part, opening: Opening, value: Read },
    Gone(Part),
    Link(Link),
    Ended(String),
    Unanswered { part: Part, opening: Opening },
    Failed { part: Part, opening: Opening, text: String },
    Outcome { id: Uuid, result: Result<Outcome, String>, detail: Option<Read> },
}

/// The openings currently watched, so a late answer cannot restore a closed or reopened part.
#[derive(Debug, Default)]
pub struct Openings {
    current: std::collections::HashMap<Part, Opening>,
    active: std::collections::HashSet<Part>,
    gone: std::collections::HashSet<Part>,
}

impl Openings {
    pub fn open(&mut self, part: Part) -> Opening {
        self.gone.remove(&part);
        let at = self.current.entry(part.clone()).or_default();
        at.0 += 1;
        self.active.insert(part);
        *at
    }

    pub fn close(&mut self, part: &Part) {
        self.active.remove(part);
    }

    /// Fence a revoked part until it is explicitly opened again.
    pub fn gone(&mut self, part: &Part) {
        self.close(part);
        self.gone.insert(part.clone());
    }

    /// Allow an explicit reopening after revocation.
    pub fn reopen(&mut self, part: &Part) {
        self.gone.remove(part);
    }

    pub fn accepts(&self, part: &Part, opening: Opening) -> bool {
        self.active.contains(part) && self.current.get(part) == Some(&opening)
    }

    pub fn revoked(&self, part: &Part) -> bool {
        self.gone.contains(part)
    }

    /// Replace the watched parts; close and reopen never reuse an opening.
    pub fn watch(&mut self, parts: Vec<Part>) -> Vec<Wanted> {
        let active: std::collections::HashSet<_> = parts.iter().cloned().collect();
        self.active.retain(|part| active.contains(part));
        parts
            .into_iter()
            .filter_map(|part| {
                if self.gone.contains(&part) {
                    return None;
                }
                let opening = if self.active.contains(&part) { self.current[&part] } else { self.open(part.clone()) };
                Some(Wanted::new(part, opening))
            })
            .collect()
    }
}

/// A colony's reads, writes and live feed. A host is used by static dispatch on a single thread.
pub trait Host {
    /// Replace the parts currently watched. The host decides how to keep them current.
    fn watch(&mut self, wanted: &[Wanted]);
    /// Start a request at once. The host keeps its key across retries and reports exactly one outcome.
    fn start(&mut self, request: Request);
    /// The next live or completed event. Cancelling and calling this again must lose nothing.
    fn next(&mut self) -> impl Future<Output = Update>;
}

/// A stored message held by each part that supplied it.
#[derive(Debug, Default)]
pub struct Held {
    parts: std::collections::HashMap<Part, std::collections::HashMap<Identity, Entry>>,
    threads: std::collections::HashMap<ThreadId, std::collections::HashMap<Part, std::collections::HashSet<Identity>>>,
}

/// The rows a part first held or last dropped, in sequence order.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Changed {
    pub added: Vec<Entry>,
    pub removed: Vec<Entry>,
    pub replaced: Vec<Entry>,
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
        self.change(part, messages);
        self.entries()
    }

    /// Apply a read and report exactly which rows were added or removed from this part.
    pub fn change(&mut self, part: Part, messages: Messages) -> Changed {
        let held = self.parts.entry(part.clone()).or_default();
        let mut changed = Changed::default();
        match messages {
            Messages::Stored(entries) => {
                for entry in entries {
                    Self::hold(held, entry, &mut changed);
                }
            }
            Messages::Snapshot { from, through, entries } => {
                let incoming = entries
                    .iter()
                    .filter(|entry| from.is_none_or(|from| entry.seq >= from) && entry.seq <= through)
                    .map(|entry| (Identity::of(entry), entry.seq))
                    .collect::<std::collections::HashMap<_, _>>();
                held.retain(|id, entry| {
                    if from.is_some_and(|from| entry.seq < from) || entry.seq > through || incoming.contains_key(id) {
                        true
                    } else {
                        changed.removed.push(entry.clone());
                        false
                    }
                });
                for entry in entries {
                    if from.is_some_and(|from| entry.seq < from) || entry.seq > through {
                        continue;
                    }
                    Self::hold(held, entry, &mut changed);
                }
            }
        }
        for entry in &changed.removed {
            if let Some(parts) = self.threads.get_mut(&entry.thread_id) {
                if let Some(ids) = parts.get_mut(&part) {
                    ids.remove(&Identity::of(entry));
                    if ids.is_empty() {
                        parts.remove(&part);
                    }
                }
                if parts.is_empty() {
                    self.threads.remove(&entry.thread_id);
                }
            }
        }
        for entry in &changed.added {
            self.threads
                .entry(entry.thread_id.clone())
                .or_default()
                .entry(part.clone())
                .or_default()
                .insert(Identity::of(entry));
        }
        changed.added.sort_by_key(|entry| entry.seq);
        changed.removed.sort_by_key(|entry| entry.seq);
        changed.replaced.sort_by_key(|entry| entry.seq);
        changed
    }

    fn hold(held: &mut std::collections::HashMap<Identity, Entry>, entry: Entry, changed: &mut Changed) {
        let id = Identity::of(&entry);
        match held.get(&id) {
            Some(old) if old.seq == entry.seq => {
                if old != &entry {
                    changed.replaced.push(entry.clone());
                    held.insert(id, entry);
                }
            }
            old if old.is_none_or(|old| old.seq < entry.seq) => {
                held.insert(id, entry.clone());
                changed.added.push(entry);
            }
            _ => {}
        }
    }

    /// Drop all messages held only by `part`.
    pub fn gone(&mut self, part: &Part) -> Vec<Entry> {
        self.drop(part);
        self.entries()
    }

    /// Drop a part and report its rows, including those other parts still hold.
    pub fn drop(&mut self, part: &Part) -> Changed {
        let removed = self.parts.remove(part).into_iter().flat_map(std::collections::HashMap::into_values).collect();
        let mut changed = Changed { removed, ..Changed::default() };
        changed.removed.sort_by_key(|entry| entry.seq);
        for entry in &changed.removed {
            if let Some(parts) = self.threads.get_mut(&entry.thread_id) {
                parts.remove(part);
                if parts.is_empty() {
                    self.threads.remove(&entry.thread_id);
                }
            }
        }
        changed
    }

    /// Whether another part still holds this row.
    pub fn held_by(&self, entry: &Entry, except: &Part) -> bool {
        let id = Identity::of(entry);
        self.parts.iter().any(|(part, entries)| part != except && entries.contains_key(&id))
    }

    /// Whether another of `parts` holds a row.
    pub fn held_in(&self, entry: &Entry, parts: &[Part]) -> bool {
        let id = Identity::of(entry);
        parts.iter().any(|part| self.parts.get(part).is_some_and(|entries| entries.contains_key(&id)))
    }

    /// The rows held by any part, for `thread`, in sequence order.
    pub fn thread(&self, thread: &ThreadId) -> Vec<Entry> {
        let mut all = std::collections::HashMap::new();
        for (part, ids) in self.threads.get(thread).into_iter().flat_map(|parts| parts.iter()) {
            let held = &self.parts[part];
            for id in ids {
                let entry = &held[id];
                if all.get(id).is_none_or(|old: &Entry| {
                    old.seq < entry.seq || (old.seq == entry.seq && *part == Part::Thread(thread.clone()))
                }) {
                    all.insert(id, entry.clone());
                }
            }
        }
        let mut all: Vec<_> = all.into_values().collect();
        all.sort_by_key(|entry| entry.seq);
        all
    }

    /// The rows held by this part, in sequence order.
    pub fn of(&self, part: &Part) -> Vec<Entry> {
        let mut entries: Vec<_> = self.parts.get(part).into_iter().flat_map(|part| part.values().cloned()).collect();
        entries.sort_by_key(|entry| entry.seq);
        entries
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
    use std::collections::{HashSet, VecDeque};

    use super::*;

    #[derive(Default)]
    pub struct Host {
        pub wanted: Vec<Wanted>,
        pub requests: Vec<Request>,
        pub updates: VecDeque<Update>,
        seen: HashSet<Uuid>,
    }

    impl super::Host for Host {
        fn watch(&mut self, wanted: &[Wanted]) {
            self.wanted = wanted.to_vec();
        }

        fn start(&mut self, request: Request) {
            let id = request.id;
            if !self.seen.insert(id) {
                return;
            }
            self.requests.push(request);
            self.updates.push_back(Update::Outcome {
                id,
                result: Ok(Outcome { lines: Vec::new(), warnings: Vec::new(), refresh: Vec::new() }),
                detail: None,
            });
        }

        async fn next(&mut self) -> Update {
            if let Some(update) = self.updates.pop_front() { update } else { std::future::pending().await }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ants_client::entry::{PromptEnded, ToolCall};
    use ants_proto::{PromptEnd, TimelineEnd};

    fn entry(seq: u64) -> Entry {
        Entry::new(seq, chrono::DateTime::from_timestamp(0, 0).unwrap(), Kind::Message, "019a".parse().unwrap())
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
    fn a_part_drops_its_rows_without_erasing_another_parts_rows() {
        let mut held = Held::default();
        let thread = Part::Thread("019a".parse().unwrap());
        let channel = Part::Channel("ops".parse().unwrap());
        held.change(thread.clone(), Messages::Stored(vec![entry(1)]));
        held.change(channel.clone(), Messages::Stored(vec![entry(2)]));
        assert_eq!(held.drop(&thread).removed, vec![entry(1)]);
        assert_eq!(held.of(&channel), vec![entry(2)]);
        assert!(held.drop(&thread).removed.is_empty());
    }

    #[test]
    fn each_part_counts_a_message_once_and_a_bounded_snapshot_keeps_late_live_rows() {
        let mut held = Held::default();
        let thread = Part::Thread("019a".parse().unwrap());
        let channel = Part::Channel("ops".parse().unwrap());
        assert_eq!(held.change(thread.clone(), Messages::Stored(vec![entry(2)])).added, vec![entry(2)]);
        assert!(held.change(thread, Messages::Stored(vec![entry(2)])).added.is_empty());
        assert_eq!(held.change(channel, Messages::Stored(vec![entry(2)])).added, vec![entry(2)]);
        assert_eq!(
            held.change(Part::Feed, Messages::Snapshot { from: Some(1), through: 2, entries: vec![entry(1)] }).added,
            vec![entry(1)]
        );
        assert_eq!(held.change(Part::Feed, Messages::Stored(vec![entry(3)])).added, vec![entry(3)]);
        let changed =
            held.change(Part::Feed, Messages::Snapshot { from: Some(1), through: 2, entries: vec![entry(1)] });
        assert!(changed.added.is_empty());
        assert!(changed.removed.is_empty());
        assert_eq!(held.entries().iter().map(|e| e.seq).collect::<Vec<_>>(), [1, 2, 3]);
    }

    #[test]
    fn a_part_replaces_equal_sequences_without_counting_again_and_older_rows_still_lose() {
        for snapshot in [false, true] {
            let mut held = Held::default();
            let part = Part::Thread("019a".parse().unwrap());
            let mut row = entry(2);
            row.text = "unreadable".into();
            let mut updated = row.clone();
            updated.text = "opened".into();
            let messages = |rows| {
                if snapshot {
                    Messages::Snapshot { from: None, through: 2, entries: rows }
                } else {
                    Messages::Stored(rows)
                }
            };
            assert_eq!(held.change(part.clone(), messages(vec![row.clone()])).added, vec![row.clone()]);
            let changed = held.change(part.clone(), messages(vec![updated.clone()]));
            assert!(changed.added.is_empty());
            assert!(changed.removed.is_empty());
            assert_eq!(changed.replaced, vec![updated.clone()]);
            assert_eq!(held.of(&part), vec![updated.clone()]);
            held.change(Part::Feed, Messages::Stored(vec![row]));
            assert_eq!(held.thread(&"019a".parse().unwrap()), vec![updated.clone()]);
            let mut older = entry(1);
            older.text = "older".into();
            let older = if snapshot {
                Messages::Snapshot { from: Some(1), through: 1, entries: vec![older] }
            } else {
                Messages::Stored(vec![older])
            };
            assert_eq!(held.change(part.clone(), older).added.len(), 1);
            assert_eq!(held.of(&part).last(), Some(&updated));
        }
    }

    #[test]
    fn a_removed_message_stays_until_no_part_holds_it() {
        let mut held = Held::default();
        let thread = Part::Thread("019a".parse().unwrap());
        held.change(thread.clone(), Messages::Stored(vec![entry(1)]));
        held.change(Part::Feed, Messages::Stored(vec![entry(1)]));
        let changed = held.change(thread, Messages::Snapshot { from: None, through: 1, entries: Vec::new() });
        assert_eq!(changed.removed, vec![entry(1)]);
        assert!(held.change(Part::Feed, Messages::Stored(vec![entry(1)])).added.is_empty());
        assert_eq!(held.entries(), vec![entry(1)]);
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
    fn timeline_records_keep_distinct_calls_and_rejections_by_ant_and_request() {
        let mut held = Held::default();
        let part = Part::Thread("019a".parse().unwrap());
        let mut call = entry(1);
        call.kind = Kind::Tool;
        call.from = Some("dev-a".parse().unwrap());
        call.tool = Some(ToolCall {
            call_id: "first".to_owned(),
            message: Uuid::nil(),
            tool_kind: None,
            status: None,
            duration_ms: None,
            paths: Vec::new(),
        });
        let mut second = call.clone();
        second.tool.as_mut().unwrap().call_id = "second".to_owned();
        let mut rejection = entry(2);
        rejection.kind = Kind::Rejected;
        rejection.from = Some("dev-a".parse().unwrap());
        rejection.rejected = Some(Box::new(ants_client::entry::ToolRejection {
            message: Uuid::nil(),
            request: Uuid::nil(),
            tool_kind: String::new(),
            by: ants_proto::DecidedBy::Expiry,
            decider: None,
            via: None,
        }));
        let mut other = rejection.clone();
        other.from = Some("dev-b".parse().unwrap());
        assert_eq!(
            held.change(
                part.clone(),
                Messages::Stored(vec![call.clone(), second.clone(), rejection.clone(), other.clone()])
            )
            .added
            .len(),
            4
        );
        assert_eq!(held.change(part, Messages::Stored(vec![call, second, rejection, other])).added.len(), 0);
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

        let mut host = scripted::Host::default();
        let id = Uuid::nil();
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        {
            let mut next = std::pin::pin!(Host::next(&mut host));
            assert!(next.as_mut().poll(&mut context).is_pending());
        }
        Host::start(&mut host, Request { id, command: Command::Run(crate::exec::Job::Reminders, String::new()) });
        assert_eq!(host.requests.len(), 1);
        {
            let mut next = std::pin::pin!(Host::next(&mut host));
            assert!(
                matches!(next.as_mut().poll(&mut context), Poll::Ready(Update::Outcome { id: got, result: Ok(_), .. }) if got == id)
            );
        }
        assert!(std::pin::pin!(Host::next(&mut host)).as_mut().poll(&mut context).is_pending());
    }

    #[test]
    fn every_shared_request_variant_has_one_outcome_even_on_retries() {
        use std::task::{Context, Poll, Waker};

        let mut host = scripted::Host::default();
        let thread: ThreadId = "019a".parse().unwrap();
        let channel: ChannelId = "ops".parse().unwrap();
        let commands = [
            Command::Run(crate::exec::Job::Reminders, String::new()),
            Command::Open(thread.clone()),
            Command::MarkRead(thread.clone()),
            Command::MarkUnread(thread, vec![1]),
            Command::MarkChannel(channel, Mark::Through(1)),
            Command::React(Uuid::nil(), "eyes".parse().unwrap(), false),
        ];
        for (n, command) in commands.into_iter().enumerate() {
            let request = Request { id: Uuid::from_u128(n as u128 + 1), command };
            Host::start(&mut host, request.clone());
            Host::start(&mut host, request);
        }
        assert_eq!(host.requests.len(), 6);
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        for n in 1..=6 {
            let mut next = std::pin::pin!(Host::next(&mut host));
            assert!(
                matches!(next.as_mut().poll(&mut context), Poll::Ready(Update::Outcome { id, result: Ok(_), .. }) if id == Uuid::from_u128(n))
            );
        }
        assert!(std::pin::pin!(Host::next(&mut host)).as_mut().poll(&mut context).is_pending());
    }

    #[test]
    fn a_host_receives_view_data_without_the_model_and_never_a_transport_type() {
        let mut host = scripted::Host::default();
        let mut model = crate::test_support::model();
        let ant = "dev-a".parse().unwrap();
        model.select(crate::nav::Item::Ant(ant));
        let wanted = model.wanted();
        assert!(wanted.iter().any(|wanted| wanted.part == Part::Feed));
        let views = wanted.iter().find(|wanted| wanted.part == Part::Views).unwrap().views.as_ref().unwrap();
        assert_eq!(views.ant.as_ref().map(ToString::to_string).as_deref(), Some("dev-a"));
        assert!(views.open.is_none());
        Host::watch(&mut host, &wanted);
        assert_eq!(host.wanted, wanted);
    }
}
