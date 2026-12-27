//! What `ants chat` reads besides the live feed ([`crate::live::Feed`]), every while and on demand: which of the
//! human's inbox messages and channel posts are read, the channels, their notify levels, the humans, the teams, the task
//! boards, and the reactions to the messages
//! shown, again at once as any of them changes; and marking a thread's messages and a channel's posts read, and
//! reacting to a message as `ants react` does.

use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use std::time::Duration;

use ants_daemon::bus::relayed::GuardedKv as _;
use ants_daemon::records::reactions::{self, Change, Reactions};
use ants_proto::{
    CHANNELS_BUCKET, ChannelEntry, ChannelId, ChannelNotify, ChannelReadMarkers, HUMANS_BUCKET, Humans, JsDomain,
    LogSeq, Reaction, ReadMarker, TeamDirectory, ThreadId, UserId, Uuid,
};
use anyhow::Result;
use async_nats::jetstream;
use futures::future::LocalBoxFuture;
use futures::stream::LocalBoxStream;
use futures::{FutureExt as _, StreamExt as _};
use tokio::sync::OnceCell;

use super::board::Boards;
use super::model::Action;
use crate::channel::reads::ChannelReads;
use crate::live::maybe;
use crate::messages::inbox::{Inbox, Select};

mod boards;
use boards::Cursor;
pub use boards::{BoardChanges, BoardRead};

/// How often the read markers are read, for what other devices of the human marked read.
const MARKER_EVERY: Duration = Duration::from_secs(5);
/// How often the channels' notify levels, the teams, the task boards and the reactions are read, and the channels and
/// the humans while their changes cannot be watched.
const DIRECTORY_EVERY: Duration = Duration::from_secs(10);
/// How often the channels and the humans are read though no change of theirs was heard.
const UNCHANGED_EVERY: Duration = Duration::from_secs(60);

type Directory = (Vec<ChannelEntry>, Humans);
/// The notify level of each channel not at the default.
pub type Levels = BTreeMap<ChannelId, ChannelNotify>;

/// Which posts of a channel to mark read.
pub use ants_tui::host::Mark;

/// Something read.
pub enum Read {
    Marker(Result<ReadMarker>),
    /// Which channel posts are read.
    ChannelMarkers(Result<ChannelReadMarkers>),
    /// The channel's posts were marked read, or not: the markers as changed.
    ChannelMarked(ChannelId, Result<ChannelReadMarkers>),
    /// Every channel, and the team's humans.
    Directory(Result<Directory>),
    /// The team directory; none on a bus without `ants_teams`.
    Teams(Result<Option<TeamDirectory>>),
    /// The task boards and their tasks, once read: never on a bus without them.
    Boards(Boards),
    /// The changed records of the task boards, or a failed read of an existing board.
    BoardChanges(BoardChanges),
    BoardsFailed(anyhow::Error),
    /// The human's notify levels of the channels.
    Levels(Levels),
    /// The thread's messages were marked read, or not.
    Marked(ThreadId, Result<()>),
    OpenMarked(ThreadId, Result<()>),
    /// The thread's messages were marked unread again, or not.
    Unmarked(ThreadId, Result<()>),
    /// The reactions to the messages watched, as read.
    Reactions(Vec<Uuid>, Reactions),
    /// The human reacted to the message so, or took the reaction back: whether that changed anything.
    Reacted(Uuid, Reaction, bool, Result<bool>),
}

/// A reaction to make, or with true to take back.
type Reacting = (Uuid, Reaction, bool);

pub struct Reads {
    js: jetstream::Context,
    domain: Option<JsDomain>,
    me: UserId,
    markers: tokio::time::Interval,
    directories: tokio::time::Interval,
    /// The inbox and the channel read markers, opened once.
    inbox: Rc<OnceCell<Inbox>>,
    channel_reads: Rc<OnceCell<ChannelReads>>,
    marker: Option<LocalBoxFuture<'static, Result<ReadMarker>>>,
    /// A word for each time the channels or the humans are to be read.
    changed: LocalBoxStream<'static, ()>,
    /// The channels or the humans changed since the read in flight started.
    stale: bool,
    directory: Option<LocalBoxFuture<'static, Result<Directory>>>,
    teams: Option<LocalBoxFuture<'static, Result<Option<TeamDirectory>>>>,
    boards: Option<LocalBoxFuture<'static, Result<BoardRead>>>,
    board_cursor: Option<Cursor>,
    boards_again: bool,
    /// The threads to mark read, after the one in flight.
    to_mark: VecDeque<(ThreadId, bool)>,
    marking: Option<LocalBoxFuture<'static, (ThreadId, bool, Result<()>)>>,
    marking_open: Option<ThreadId>,
    /// The messages to mark unread again, by thread, after those in flight.
    to_unmark: VecDeque<(ThreadId, Vec<u64>)>,
    unmarking: Option<LocalBoxFuture<'static, (ThreadId, Result<()>)>>,
    /// Whether the human's credentials may read and mark its channel read markers.
    channels: bool,
    channel_marker: Option<LocalBoxFuture<'static, Result<ChannelReadMarkers>>>,
    levels: Option<LocalBoxFuture<'static, Result<Levels>>>,
    /// The channel posts to mark read, after those in flight.
    channels_to_mark: VecDeque<(ChannelId, Mark)>,
    marking_channel: Option<LocalBoxFuture<'static, (ChannelId, Result<ChannelReadMarkers>)>>,
    /// The messages whose reactions are read.
    watched: Vec<Uuid>,
    reactions: Option<LocalBoxFuture<'static, (Vec<Uuid>, Result<Reactions>)>>,
    /// Every reaction added or removed, to read again those to the messages watched.
    changes: LocalBoxStream<'static, Change>,
    /// The reactions to make, after the one in flight.
    to_react: VecDeque<Reacting>,
    reacting: Option<LocalBoxFuture<'static, (Reacting, Result<bool>)>>,
}

impl Reads {
    /// What `me` reads; `channels`, whether its channel read markers too.
    pub fn new(js: jetstream::Context, domain: Option<JsDomain>, me: UserId, channels: bool) -> Self {
        Self {
            changes: changes(js.clone()),
            changed: directory_changes(js.clone()),
            stale: true,
            inbox: Rc::default(),
            channel_reads: Rc::default(),
            to_react: VecDeque::new(),
            reacting: None,
            js,
            domain,
            me,
            markers: tokio::time::interval(MARKER_EVERY),
            directories: tokio::time::interval(DIRECTORY_EVERY),
            marker: None,
            directory: None,
            teams: None,
            boards: None,
            board_cursor: None,
            boards_again: false,
            to_mark: VecDeque::new(),
            marking: None,
            marking_open: None,
            to_unmark: VecDeque::new(),
            unmarking: None,
            channels,
            channel_marker: None,
            levels: None,
            channels_to_mark: VecDeque::new(),
            marking_channel: None,
            watched: Vec::new(),
            reactions: None,
        }
    }

    /// Start what is queued and not in flight.
    fn start_queued(&mut self) {
        if self.marking.is_none()
            && let Some((thread, open)) = self.to_mark.pop_front()
        {
            self.marking_open = open.then_some(thread.clone());
            let (js, me) = (self.js.clone(), self.me.clone());
            self.marking = Some(
                async move {
                    let (thread, result) = mark(js, me, thread).await;
                    (thread, open, result)
                }
                .boxed_local(),
            );
        }
        if self.unmarking.is_none()
            && let Some((thread, seqs)) = self.to_unmark.pop_front()
        {
            self.unmarking = Some(unmark(self.js.clone(), self.me.clone(), thread, seqs).boxed_local());
        }
        if self.marking_channel.is_none()
            && let Some((channel, marks)) = self.channels_to_mark.pop_front()
        {
            let (js, me) = (self.js.clone(), self.me.clone());
            self.marking_channel = Some(mark_channel(js, me, channel, marks).boxed_local());
        }
        if self.reacting.is_none()
            && let Some(reacting) = self.to_react.pop_front()
        {
            self.reacting = Some(react(self.js.clone(), self.domain.clone(), self.me.clone(), reacting).boxed_local());
        }
        if self.stale && self.directory.is_none() {
            self.stale = false;
            self.directory = Some(directory(self.js.clone()).boxed_local());
        }
        if self.boards.is_none() && self.boards_again {
            self.boards_again = false;
            self.read_boards();
        }
    }

    /// The next thing read. Cancel-safe, so it can race the terminal's keys and the live feed.
    pub async fn next(&mut self) -> Read {
        loop {
            self.start_queued();
            tokio::select! {
                Some(()) = self.changed.next() => self.stale = true,
                _ = self.markers.tick() => {
                    if self.marker.is_none() {
                        self.read_marker();
                    }
                    if self.channel_marker.is_none() {
                        self.read_channel_marker();
                    }
                }
                _ = self.directories.tick() => self.read_directories(),
                read = maybe(&mut self.marker) => {
                    self.marker = None;
                    return Read::Marker(read);
                }
                read = maybe(&mut self.channel_marker) => {
                    self.channel_marker = None;
                    return Read::ChannelMarkers(read);
                }
                (channel, marked) = maybe(&mut self.marking_channel) => {
                    self.marking_channel = None;
                    return Read::ChannelMarked(channel, marked);
                }
                read = maybe(&mut self.directory) => {
                    self.directory = None;
                    return Read::Directory(read);
                }
                read = maybe(&mut self.teams) => {
                    self.teams = None;
                    return Read::Teams(read);
                }
                read = maybe(&mut self.boards) => {
                    self.boards = None;
                    match read {
                        Ok(BoardRead { cursor, change }) => {
                            self.board_cursor = Some(cursor);
                            if let Some(change) = change {
                                return change;
                            }
                        }
                        Err(e) if boards::missing(&e) && self.board_cursor.is_none() => {
                            // A bus without the boards: nothing to show, nothing to say.
                            tracing::debug!("reading the task boards: {e:#}");
                        }
                        Err(e) => return Read::BoardsFailed(e),
                    }
                }
                read = maybe(&mut self.levels) => {
                    self.levels = None;
                    match read {
                        Ok(levels) => return Read::Levels(levels),
                        Err(e) => tracing::debug!("reading the channels' notify levels: {e:#}"),
                    }
                }
                (thread, open, marked) = maybe(&mut self.marking) => {
                    self.marking = None;
                    self.marking_open = None;
                    // What is read changed: show it at once.
                    self.read_marker();
                    return if open { Read::OpenMarked(thread, marked) } else { Read::Marked(thread, marked) };
                }
                (thread, unmarked) = maybe(&mut self.unmarking) => {
                    self.unmarking = None;
                    self.read_marker();
                    return Read::Unmarked(thread, unmarked);
                }
                Some(change) = self.changes.next() => {
                    if self.watched.contains(&change.message) {
                        self.read_reactions();
                    }
                }
                ((message, reaction, remove), changed) = maybe(&mut self.reacting) => {
                    self.reacting = None;
                    self.read_reactions();
                    return Read::Reacted(message, reaction, remove, changed);
                }
                (watched, read) = maybe(&mut self.reactions) => {
                    self.reactions = None;
                    match read {
                        Ok(reactions) => return Read::Reactions(watched, reactions),
                        Err(e) => tracing::debug!("reading the reactions: {e:#}"),
                    }
                }
            }
        }
    }

    /// Read again, every [`DIRECTORY_EVERY`], the teams, the task boards' revisions, the notify levels and the
    /// reactions not being read.
    fn read_directories(&mut self) {
        if self.teams.is_none() {
            let (js, domain) = (self.js.clone(), self.domain.clone());
            self.teams = Some(async move { crate::teams::read_of(&js, domain.as_ref()).await }.boxed_local());
        }
        if self.boards.is_none() {
            self.read_boards();
        }
        if self.levels.is_none() {
            self.read_levels();
        }
        if self.reactions.is_none() {
            self.read_reactions();
        }
    }

    /// Read the task boards and their tasks now, or only what changed since the previous read: by direct gets, as a
    /// human's credentials may, since they hold no consumer on the task buckets.
    pub fn read_boards(&mut self) {
        if self.boards.is_some() {
            self.boards_again = true;
            return;
        }
        let (js, domain) = (self.js.clone(), self.domain.clone());
        let cursor = self.board_cursor.clone();
        self.boards = Some(boards::read(js, domain, cursor).boxed_local());
    }

    fn read_marker(&mut self) {
        let (js, me, inbox) = (self.js.clone(), self.me.clone(), self.inbox.clone());
        let read = async move { Ok(inbox.get_or_try_init(|| Inbox::open(&js, &me)).await?.marker().await?.0) };
        self.marker = Some(read.boxed_local());
    }

    fn read_channel_marker(&mut self) {
        if !self.channels {
            return;
        }
        let (js, me, reads) = (self.js.clone(), self.me.clone(), self.channel_reads.clone());
        let read = async move { Ok(reads.get_or_try_init(|| ChannelReads::open(&js, &me)).await?.markers().await?.0) };
        self.channel_marker = Some(read.boxed_local());
    }

    fn read_levels(&mut self) {
        if !self.channels {
            return;
        }
        let (js, me) = (self.js.clone(), self.me.clone());
        self.levels = Some(async move { Ok(crate::people::quiet::prefs(&js, &me).await?.channels) }.boxed_local());
    }

    fn read_reactions(&mut self) {
        let (js, watched) = (self.js.clone(), self.watched.clone());
        self.reactions = Some(
            async move {
                let read = reactions::load(&js, &watched).await;
                (watched, read)
            }
            .boxed_local(),
        );
    }

    /// Mark the human's inbox messages on `thread` read, after those asked for before.
    pub fn mark_read(&mut self, thread: ThreadId) {
        self.to_mark.push_back((thread, false));
    }

    pub fn mark_open(&mut self, thread: ThreadId) {
        if !self.to_mark.iter().any(|(queued, open)| queued == &thread && *open) {
            self.to_mark.push_back((thread, true));
        }
    }

    /// Mark the human's inbox messages at `seqs`, on `thread`, unread again on all its devices, after those asked for
    /// before.
    pub fn mark_unread(&mut self, thread: ThreadId, seqs: Vec<u64>) {
        self.to_unmark.push_back((thread, seqs));
    }

    /// Mark the human's posts of `channel` read on all its devices, after those asked for before; nothing without the
    /// credentials to.
    pub fn mark_channel(&mut self, channel: ChannelId, marks: Mark) -> bool {
        if self.channels {
            self.channels_to_mark.push_back((channel, marks));
        }
        self.channels
    }

    /// Read the reactions to `messages` now and every while, instead of those watched so far.
    pub fn watch_reactions(&mut self, messages: Vec<Uuid>) {
        self.watched = messages;
        self.read_reactions();
    }

    /// React `reaction` to `message`, or with `remove` take it back, after the reactions asked for before.
    pub fn react(&mut self, message: Uuid, reaction: Reaction, remove: bool) {
        self.to_react.push_back((message, reaction, remove));
    }

    /// Read the directory and the teams again now, as the human changed a channel's entry or a team.
    pub fn read_directory(&mut self) {
        self.directories.reset_immediately();
        self.stale = true;
        self.directory = None;
        self.teams = None;
    }

    /// Read everything again now.
    pub fn refresh(&mut self) {
        self.markers.reset_immediately();
        self.directories.reset_immediately();
        self.marker = None;
        self.channel_marker = None;
        self.stale = true;
        self.directory = None;
        self.teams = None;
        self.boards = None;
        self.board_cursor = None;
        self.boards_again = false;
        self.levels = None;
        self.reactions = None;
    }
}

/// Every reaction added or removed from now on; none when the bucket cannot be watched.
fn changes(js: jetstream::Context) -> LocalBoxStream<'static, Change> {
    futures::stream::once(async move { reactions::watch(&js).await })
        .filter_map(async |watch| watch.inspect_err(|e| tracing::debug!("watching the reactions: {e:#}")).ok())
        .flatten()
        .chain(futures::stream::pending())
        .boxed_local()
}

/// A word for each time the channels or the humans are to be read: at first, as one changes, and every
/// [`UNCHANGED_EVERY`], for a change not heard while the connection was down; every [`DIRECTORY_EVERY`] instead when
/// they cannot be watched.
fn directory_changes(js: jetstream::Context) -> LocalBoxStream<'static, ()> {
    let ticks = |every| {
        futures::stream::unfold(tokio::time::interval(every), async |mut ticks| {
            ticks.tick().await;
            Some(((), ticks))
        })
    };
    let watched = async move {
        let watch = async |bucket: &str| anyhow::Ok(js.get_key_value(bucket).await?.guarded_watch("*").await?);
        let watches = futures::try_join!(watch(CHANNELS_BUCKET), watch(HUMANS_BUCKET));
        match watches.inspect_err(|e| tracing::debug!("not watching the channels and humans: {e:#}")) {
            Ok((channels, humans)) => {
                let changes = futures::stream::select(channels, humans).map(drop);
                futures::stream::select(changes, ticks(UNCHANGED_EVERY)).boxed_local()
            }
            Err(_) => ticks(DIRECTORY_EVERY).boxed_local(),
        }
    };
    futures::stream::once(watched).flatten().boxed_local()
}

/// Make `reacting` as `me`, as `ants react` does.
async fn react(
    js: jetstream::Context,
    domain: Option<JsDomain>,
    me: UserId,
    reacting: Reacting,
) -> (Reacting, Result<bool>) {
    let (message, reaction, remove) = &reacting;
    let changed = if *remove {
        reactions::remove(&js, domain.as_ref(), &me, message, reaction).await
    } else {
        reactions::add(&js, domain.as_ref(), &me, message, reaction).await
    };
    (reacting, changed)
}

async fn directory(js: jetstream::Context) -> Result<Directory> {
    let channels = ants_daemon::channel::list(&crate::channel::open(&js).await?).await?;
    Ok((channels, crate::people::humans::read(&js).await?))
}

/// Mark the inbox messages of `me` on `thread` read, as `ants inbox --thread THREAD` does.
async fn mark(js: jetstream::Context, me: UserId, thread: ThreadId) -> (ThreadId, Result<()>) {
    let select = Select { thread: Some(thread.clone()), ..Select::default() };
    let marked = async { Inbox::open(&js, &me).await?.unread(&select).await.map(drop) }.await;
    (thread, marked)
}

/// Mark the inbox messages of `me` at `seqs`, on `thread`, unread again, as `ants inbox --unread` does.
async fn unmark(js: jetstream::Context, me: UserId, thread: ThreadId, seqs: Vec<u64>) -> (ThreadId, Result<()>) {
    let unmarked = async { Inbox::open(&js, &me).await?.unmark(&seqs).await }.await;
    (thread, unmarked)
}

/// Mark the posts of `channel` read for `me`, as `ants channel read` does: the markers as changed.
async fn mark_channel(
    js: jetstream::Context,
    me: UserId,
    channel: ChannelId,
    marks: Mark,
) -> (ChannelId, Result<ChannelReadMarkers>) {
    let marked = async {
        ChannelReads::open(&js, &me)
            .await?
            .change(|markers| match &marks {
                Mark::Through(seq) => markers.mark_through(&channel, LogSeq::of_stream(*seq)),
                Mark::Posts(seqs) => seqs.iter().for_each(|seq| markers.mark(&channel, LogSeq::of_stream(*seq))),
            })
            .await
    }
    .await;
    (channel, marked)
}

impl super::model::Model {
    /// `u` on `thread`: mark the human's messages on it unread again on all its devices, those from the message at
    /// sequence `from` on, else (or with none from it on) the latest; here at once, not once the marker is read back.
    /// A thread view of it shown closes, so as not to mark them read again.
    pub fn mark_unread(
        &mut self,
        thread: ThreadId,
        from: Option<u64>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Option<Action> {
        let inbox: Vec<u64> =
            self.data.facts.get(&thread).map_or_else(Vec::new, |f| f.inbox.iter().map(|i| i.seq).collect());
        let mut seqs: Vec<u64> = inbox.iter().copied().filter(|seq| from.is_some_and(|from| *seq >= from)).collect();
        if seqs.is_empty() {
            seqs.extend(inbox.iter().max());
        }
        if seqs.is_empty() {
            let line = format!("no message to {} on this thread to mark unread", self.data.me());
            self.notify(line, super::model::Level::Error, now);
            return None;
        }
        if let Some(marker) = &mut self.data.marker {
            seqs.iter().for_each(|seq| marker.unmark(LogSeq::of_stream(*seq)));
        }
        if self.open() == Some(&thread) && self.pages.len() > 1 {
            self.pop();
        }
        Some(Action::MarkUnread(thread, seqs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::live::user;

    #[tokio::test]
    async fn an_open_mark_in_flight_does_not_drop_a_later_reopen() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let me = user("alice");
        let creds = server.creds_as(&me, ants_proto::Role::Human);
        let nats = crate::connection::Nats::new(&server.url, Some(&creds), None, None).unwrap();
        let (_, js) = nats.connect("test").await.unwrap();
        let mut reads = Reads::new(js, None, me, true);
        let thread = ThreadId::generate();
        reads.mark_open(thread.clone());
        reads.start_queued();
        assert_eq!(reads.marking_open.as_ref(), Some(&thread));
        reads.mark_open(thread.clone());
        reads.mark_open(thread.clone());
        assert_eq!(reads.to_mark.iter().filter(|(queued, open)| queued == &thread && *open).count(), 1);
    }
}
