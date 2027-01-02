//! What `ants chat` shows, and how keys and what is read change it, apart from the terminal and the connection: what
//! is known of the ants ([`Data`]), how the views show it ([`Ui`]), the nav's selection, the views opened from it,
//! the focus, the help and the latest notice. Keys and changes return the [`Action`]s the UI then performs.

mod shared;
pub use shared::{Action as SharedAction, Focus, Level, Notice, Stacked, ThreadState, To as SharedTo};
pub mod actions;
pub mod change;
pub use change::Change;
mod typing_shared;

impl Model {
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
            self.notify(line, Level::Error, now);
            return None;
        }
        if let Some(marker) = &mut self.data.marker {
            seqs.iter().for_each(|seq| marker.unmark(ants_proto::LogSeq::of_stream(*seq)));
        }
        if self.open() == Some(&thread) && self.pages.len() > 1 {
            self.pop();
        }
        Some(Action::MarkUnread(thread, seqs))
    }
}

use std::collections::{HashMap, HashSet};

use crate::host::{Held, Openings, Part};
use ants_proto::{
    ChannelEntry, ChannelId, ChannelNotify, ChannelReadMarkers, Humans, LogSeq, Reactions, ReadMarker, TeamDirectory,
    ThreadId, UserId, Uuid,
};
use chrono::{DateTime, TimeDelta, Utc};
use ratatui::text::Span;

use super::approvals::{self, Asking};
use super::command::{self, Bar};
use super::exec::Job;
use super::notices;
use super::reads::{Levels, Mark};
use super::work::{Facts, Filter};
use super::{
    ant, board, cards, catchup, channel, credentials, dm, faces, fold, held, home, images, milestones, nav, people,
    search, settings, team, thread, timeline, tree, work,
};
use crate::live::State;

mod intake;
mod keys;
mod page;
mod prompt;
mod typing;

pub use crate::key::Key;
pub use prompt::{Overlay, Prompt};

/// The model's shared actions, with the bus host's execution and read payloads.
pub type Action = SharedAction<
    Job,
    crate::search_filter::Search,
    catchup::Ask,
    credentials::Order,
    held::Answer,
    settings::Ask,
    channel::Tab,
>;

/// How long a notice shows.
const NOTICE_FOR: TimeDelta = TimeDelta::seconds(15);
/// How soon a second Ctrl-C quits, and a q after one closing an overlay does nothing.
const QUIT_WITHIN: TimeDelta = TimeDelta::seconds(1);

/// Everything read of the ants that the views show: what the live feed reads, what the UI reads besides, and what is
/// worked out of the messages read. It holds only what the bus and the store tell, the images of attachments among it,
/// and what the human did here that they are yet to tell (the messages withdrawn, the dead letters cleared, the
/// questions answered); how the
/// UI shows it, and what is typed, is [`Ui`]'s.
pub struct Data {
    pub live: State,
    /// The frame's home snapshot, empty outside the draw; the cache never outlives that frame.
    pub home: home::Drawing,
    /// The host's independently checked Home, when it supplies one rather than deriving it here.
    pub home_source: Option<(ants_proto::api::Home, Option<u64>)>,
    /// The HTTP chat uses only checked Home; the legacy bus chat can derive it from partial data.
    pub home_remote: bool,
    /// Whether Home has arrived on the current connection, or through a GET started after the last disconnect.
    pub home_fresh: bool,
    /// The server, as the header names it.
    pub server: String,
    /// The colonies of the config file, and the one connected to.
    pub colonies: super::colonies::Colonies,
    /// The origin of the colony's forge, whose pull requests and queue `/pr` and `/queue` show; none leaves them off.
    pub forge: Option<String>,
    /// What each thread's messages tell of its state.
    pub facts: Facts,
    /// The top-level posts of each channel, and the replies on their threads.
    pub feeds: channel::Feeds,
    /// What happened lately in each channel.
    pub activity: channel::Activity,
    /// Which of the human's inbox messages are read, once read.
    pub marker: Option<ReadMarker>,
    /// Which channel posts the human has read, once read; never without the credentials to.
    pub channel_reads: Option<ChannelReadMarkers>,
    /// The human's notify level of each channel not at the default, on all its devices.
    pub channel_levels: Levels,
    /// The channels the human is a member of.
    pub channels: Vec<ChannelEntry>,
    /// The team's humans, once read.
    pub humans: Option<Humans>,
    /// The team directory, once read; none on a bus without `ants_teams`.
    pub teams: Option<TeamDirectory>,
    /// The task boards and their tasks; none until read, or on a bus without them.
    pub boards: Option<board::Boards>,
    board_changes: Vec<crate::reads::BoardChanges>,
    /// The milestone reads handed to the milestones' view; none until one is.
    pub milestones: Option<milestones::Milestones>,
    /// The reactions to the messages watched.
    pub reactions: Reactions,
    /// The tool calls of the threads, heard live or read from their timelines.
    pub calls: timeline::Threads,
    /// The trail runs reporting on the threads, with their steps, heard live or read from the runs' records.
    pub trails: ants_client::trails::Trails,
    /// The tool requests settled while the UI runs.
    pub settled: approvals::Settled,
    /// Who of the other humans is online, and the messages with each.
    pub people: people::People,
    /// Who messaged whom on each thread, for the delegation trees.
    pub delegations: tree::Delegations,
    /// The threads' done states, TL;DRs and spend.
    pub cards: cards::Cards,
    /// The image attachments drawn in the thread view.
    pub images: images::Images,
    /// The credentials asked for, heard where the team's account key is.
    pub credentials: credentials::Heard,
    /// The admin orders of the human's assistant held for its consent, and its answers.
    pub held: held::Held,
    /// How the ants look.
    pub looks: faces::Looks,
    /// The messages the human withdrew here, marked before the ant's notice of each comes.
    pub withdrawn: HashSet<Uuid>,
    /// The dead letters replayed or dropped here, by stream sequence: read, though the stream holds them no more.
    pub dead_cleared: HashSet<u64>,
    /// The messages whose questions the human answered here, the answer sent or being sent: answered, though no
    /// answer is read back yet, so a key or click does not answer them again. One whose answer fails leaves it.
    pub answering: HashSet<Uuid>,
}

/// The state of the UI that the views read and mark beside [`Data`], when drawn or taking keys: where they were drawn,
/// how the thread and channel views show, the folds, the command bar with its drafts and history, what Up selected,
/// the notices and how the digest shows. None of it comes from the bus; the views themselves, the overlays, the nav
/// and the focus are the [`Model`]'s.
#[derive(Default)]
pub struct Ui {
    /// Where the last frame drew what the mouse can point at, and the viewports' scroll.
    pub mouse: super::mouse::Regions,
    /// How the thread view shows the tool calls, kept on the device.
    pub tools: timeline::Tools,
    /// The tab chosen in each channel's view, but the default, kept on the device.
    pub channel_tabs: HashMap<ChannelId, channel::Tab>,
    /// The drafts of the conversations, the bar holding that of the one shown.
    pub drafts: command::Drafts,
    /// The texts sent from the bar, which it recalls.
    pub history: command::History,
    /// The command bar.
    pub bar: Bar,
    /// Whether the nav and the thread's side panel show.
    pub fold: fold::Fold,
    /// The conversation whose message or post Up selected, the view's single keys acting on it; else, in a thread, a
    /// channel's feed or a DM, a printable key is written in the bar ([`Model::typing`]).
    pub selecting: Option<command::Conversation>,
    /// The latest notice: an error until a key is pressed, else for `NOTICE_FOR`.
    pub notice: Option<Notice>,
    /// The notices of the run, the earliest first, [`notices::KEPT`] at most.
    pub notices: Vec<Notice>,
    /// How far the digest is scrolled, kept while it does not show.
    pub digest: catchup::Shown,
    /// Whether the thread view draws image attachments (`[cli]` `inline_images`).
    pub inline_images: bool,
}

impl Data {
    pub fn me(&self) -> &UserId {
        &self.live.me
    }

    /// The face of `user` and a space, to go before its name, when it is an ant: one with an identity record, or in
    /// the colony, and no human.
    pub fn face(&self, user: &UserId) -> Option<[Span<'static>; 2]> {
        let ant = self.looks.known(user) || self.live.colony.iter().any(|e| e.ant == *user);
        (ant && !self.is_human(user)).then(|| [self.looks.face(user), Span::raw(" ")])
    }

    /// Whether `user` is a human: as the humans bucket says once read, else only the CLI's human.
    pub fn is_human(&self, user: &UserId) -> bool {
        user == self.me() || self.humans.as_ref().is_some_and(|humans| humans.contains(user))
    }

    /// The human's notify level of `channel`.
    pub fn level(&self, channel: &ChannelId) -> ChannelNotify {
        self.channel_levels.get(channel).copied().unwrap_or_default()
    }

    /// Whether the human's inbox message at `seq` is unread; not while the read marker is unknown.
    pub fn unread(&self, seq: u64) -> bool {
        ants_client::inbox::unread(self.marker.as_ref(), seq)
    }

    /// The title a human set on the thread, else the title an ant suggested, else its opening line; after a lock
    /// when a sealed message is on it.
    pub fn title(&self, thread: &ThreadId) -> String {
        let summary = self.live.summary(thread);
        let title = self.cards.titles.get(thread).cloned().or_else(|| {
            let summary = summary?;
            let suggested = summary.suggested.as_ref().map(|(_, title)| title.clone());
            Some(summary.title.clone().or(suggested).unwrap_or_else(|| summary.opening.clone()))
        });
        let Some(title) = title else { return thread.to_string() };
        if summary.is_some_and(|s| s.sealed) { format!("{} {title}", super::dm::LOCK) } else { title }
    }
}

/// A view, as the nav selects it or as opened from another.
#[derive(Debug)]
pub enum Page {
    Home(home::Page),
    Work(work::Page),
    Channel(channel::Page),
    Team(team::Page),
    Board(board::Page),
    Milestones(milestones::Page),
    Thread(thread::Page),
    Dm(dm::Page),
    Search(search::Page),
    Tree(tree::Page),
    Ant(ant::Page),
    Credentials(credentials::Page),
    Held(held::Page),
}

impl Page {
    /// The view the nav's `item` shows.
    fn of(item: &nav::Item) -> Self {
        match item {
            nav::Item::Home => Self::Home(home::Page::default()),
            nav::Item::Work(state) => Self::Work(work::Page::new(Filter { state: *state, ..Filter::default() })),
            nav::Item::Activity => Self::Work(work::Page::new(Filter { activity: true, ..Filter::default() })),
            nav::Item::Channel(channel) => Self::Channel(channel::Page::new(channel.clone())),
            nav::Item::Team(team) => Self::Team(team::Page::new(team.clone())),
            nav::Item::NewTeam => Self::Team(team::Page::creating()),
            nav::Item::Board(prefix) => Self::Board(board::Page::new(prefix.clone())),
            nav::Item::Milestones => Self::Milestones(milestones::Page::default()),
            nav::Item::Ant(user) => Self::Ant(ant::Page::new(user.clone())),
            nav::Item::Person(user) => Self::Dm(dm::Page::new(user.clone())),
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::Home(_) => "home",
            Self::Work(_) => "work",
            Self::Channel(_) => "channel",
            Self::Team(_) => "team",
            Self::Board(_) => "board",
            Self::Milestones(_) => "milestones",
            Self::Thread(_) => "thread",
            Self::Dm(_) => "dm",
            Self::Search(_) => "search",
            Self::Tree(_) => "tree",
            Self::Ant(_) => "ant",
            Self::Credentials(_) => "credentials",
            Self::Held(_) => "held for confirmation",
        }
    }
}

/// The model's shared key destinations, with the bus host's payloads.
pub type To = SharedTo<
    Filter,
    Job,
    crate::search_filter::Search,
    catchup::Ask,
    credentials::Order,
    held::Answer,
    settings::Ask,
    channel::Tab,
>;

pub struct Model {
    pub data: Data,
    pub ui: Ui,
    pub(crate) held: Held,
    /// Timeline identities retain their latest sequence while a thread remains held; Gone clears them for that thread.
    pub(crate) no_replies: HashMap<(ThreadId, UserId, Uuid), u64>,
    pub(crate) tool_seqs: HashMap<(ThreadId, UserId, Uuid, String), u64>,
    pub(crate) openings: Openings,
    /// The nav's selection.
    pub nav: nav::Item,
    pub focus: Focus,
    /// The nav's view, then those opened from it, the shown one last; never empty.
    pub pages: Vec<Page>,
    /// What shows over the whole screen, the latest on top.
    pub overlays: Vec<Overlay>,
    /// The tool request whose decision is being stored, not shown in full: shown so, it is an overlay
    /// ([`Model::asking`]).
    storing: Option<Asking>,
    /// The prompt in the footer taking the keys.
    pub prompt: Option<Prompt>,
    /// The catch-up summaries: the span home's first line counts, the TL;DRs asked for, the digest.
    pub catchup: catchup::Catchup,
    /// Whether the two-line pane shows instead of the full view ([`super::compact`]).
    pub compact: bool,
    /// When Ctrl-C, nothing being open and the bar empty, asked for a second one to quit.
    pub quitting: Option<DateTime<Utc>>,
    /// When q last closed the help, the notices, the digest or a tool request, or came again soon after: a q that soon
    /// never quits.
    closed_by_q: Option<DateTime<Utc>>,
    #[cfg(test)]
    feed_replacements: HashMap<ThreadId, usize>,
    #[cfg(test)]
    fact_batches: Vec<usize>,
}

impl Model {
    pub fn wanted(&mut self) -> Vec<crate::host::Wanted> {
        let mut parts = vec![Part::Feed, Part::Views, Part::Inbox, Part::Boards, Part::Commands, Part::Home];
        if let Some(action) = self.shown_reactions()
            && let Action::Reactions(messages) = action
        {
            parts.extend(messages.into_iter().map(Part::Reactions));
        }
        for page in &self.pages {
            if let Page::Thread(page) = page {
                let part = Part::Thread(page.history.thread.clone());
                if !parts.contains(&part) {
                    parts.push(part);
                }
            }
        }
        if let Page::Channel(page) = self.page() {
            parts.push(Part::Channel(page.channel.clone()));
        }
        if let Page::Board(page) = self.page() {
            parts.push(Part::Board(page.prefix.clone()));
        }
        if let Page::Milestones(page) = self.page()
            && let Some(milestone) = page.wanted().milestone
        {
            parts.push(Part::Milestone(milestone));
        }
        let mut wanted = self.openings.watch(parts);
        let views = crate::host::Views {
            cards: self.data.live.order.clone(),
            open: self.open().cloned(),
            tree: self.tree_wanted(),
            steps: self.steps_wanted(),
            ant: self.ant_wanted(),
            memories: self.memories_wanted(),
            mcp: self.mcp_wanted(),
            settings: self.settings_wanted(),
            milestones: self.milestones_wanted(),
            images: images::wanted(self),
        };
        self.data.images.retain(&views.images);
        if let Some(wanted) = wanted.iter_mut().find(|wanted| wanted.part == Part::Views) {
            wanted.views = Some(views);
        }
        wanted
    }

    pub fn new(live: State, server: String) -> Self {
        let data = Data {
            live,
            home: home::Drawing::default(),
            home_source: None,
            home_remote: false,
            home_fresh: false,
            server,
            colonies: super::colonies::Colonies::default(),
            forge: None,
            facts: Facts::default(),
            feeds: channel::Feeds::default(),
            activity: channel::Activity::default(),
            marker: None,
            channel_reads: None,
            channel_levels: Levels::new(),
            channels: Vec::new(),
            humans: None,
            teams: None,
            boards: None,
            board_changes: Vec::new(),
            milestones: None,
            reactions: Reactions::new(),
            calls: timeline::Threads::default(),
            trails: ants_client::trails::Trails::default(),
            settled: approvals::Settled::default(),
            people: people::People::default(),
            delegations: tree::Delegations::default(),
            cards: cards::Cards::default(),
            images: images::Images::default(),
            withdrawn: HashSet::new(),
            dead_cleared: HashSet::new(),
            answering: HashSet::new(),
            credentials: credentials::Heard::default(),
            held: held::Held::default(),
            looks: faces::Looks::default(),
        };
        let nav = nav::Item::Home;
        let mut openings = Openings::default();
        openings.open(Part::Feed);
        Self {
            data,
            ui: Ui::default(),
            held: Held::default(),
            no_replies: HashMap::new(),
            tool_seqs: HashMap::new(),
            openings,
            pages: vec![Page::of(&nav)],
            nav,
            focus: Focus::View,
            overlays: Vec::new(),
            storing: None,
            prompt: None,
            catchup: catchup::Catchup::default(),
            compact: false,
            quitting: None,
            closed_by_q: None,
            #[cfg(test)]
            feed_replacements: HashMap::new(),
            #[cfg(test)]
            fact_batches: Vec::new(),
        }
    }

    pub fn page(&self) -> &Page {
        self.pages.last().expect("a view")
    }

    /// Show `page` over the view, its lists scrolled afresh.
    pub fn push(&mut self, page: Page) {
        if let Page::Thread(page) = &page {
            let part = Part::Thread(page.history.thread.clone());
            self.openings.reopen(&part);
        }
        self.ui.mouse.forget(self.pages.len());
        self.pages.push(page);
    }

    /// Close the view shown, back to the one under it.
    pub fn pop(&mut self) {
        let thread = self.open().cloned();
        if let Some(thread) = thread
            && !self.pages[..self.pages.len().saturating_sub(1)]
                .iter()
                .any(|page| matches!(page, Page::Thread(page) if page.history.thread == thread))
        {
            self.openings.close(&Part::Thread(thread));
        }
        self.pages.pop();
        self.ui.mouse.forget(self.pages.len());
    }

    /// Show a notice, unless an error waits for a key and it is none, and keep it with the notices of the run.
    pub fn notify(&mut self, text: impl Into<String>, level: Level, now: DateTime<Utc>) {
        Notice::keep(&mut self.ui.notice, &mut self.ui.notices, text, level, now, notices::KEPT);
    }

    /// Whether a Ctrl-C at `now` quits, the one before having asked for it.
    pub fn quitting_at(&self, now: DateTime<Utc>) -> bool {
        self.quitting.is_some_and(|at| now - at < QUIT_WITHIN)
    }

    /// The notice to show at `now`, if one is recent.
    pub fn notice_at(&self, now: DateTime<Utc>) -> Option<&Notice> {
        self.ui.notice.as_ref().filter(|n| n.visible(now, NOTICE_FOR))
    }

    /// Read the reactions to the messages of the view shown: a channel's posts or a thread's messages.
    fn shown_reactions(&self) -> Option<Action> {
        match self.page() {
            Page::Channel(page) => Some(Action::Reactions(self.data.feeds.watched(&page.channel))),
            Page::Thread(page) => Some(Action::Reactions(page.message_ids())),
            _ => None,
        }
    }

    /// The thread shown, if one is.
    pub fn open(&self) -> Option<&ThreadId> {
        match self.page() {
            Page::Thread(page) => Some(&page.history.thread),
            _ => None,
        }
    }

    /// A failed history read ends loading without dropping the live rows already held.
    pub fn failed_history(&mut self, part: &Part) {
        if let Part::Thread(thread) = part {
            for page in self.pages_mut::<thread::Page>().filter(|page| page.history.thread == *thread) {
                page.history.loading = false;
            }
        }
    }

    /// Mark read the channel posts the shown view shows, once which are read is known: every post of a channel's
    /// feed through its newest, or the posts of a thread. Marks them read here at once, so asks only once.
    pub fn mark_shown(&mut self) -> Option<Action> {
        let data = &mut self.data;
        let markers = data.channel_reads.as_mut()?;
        match self.pages.last()? {
            Page::Channel(page) => {
                let newest = data.feeds.newest(&page.channel)?;
                if markers.channels.get(&page.channel).is_some_and(|m| m.below >= LogSeq::of_stream(newest)) {
                    return None;
                }
                markers.mark_through(&page.channel, LogSeq::of_stream(newest));
                Some(Action::MarkChannel(page.channel.clone(), Mark::Through(newest)))
            }
            Page::Thread(page) => {
                let (channel, mut seqs) = data.feeds.thread_posts(&page.history.thread)?;
                seqs.retain(|seq| !markers.is_read(channel, LogSeq::of_stream(*seq)));
                if seqs.is_empty() {
                    return None;
                }
                seqs.iter().for_each(|seq| markers.mark(channel, LogSeq::of_stream(*seq)));
                Some(Action::MarkChannel(channel.clone(), Mark::Posts(seqs)))
            }
            Page::Home(_)
            | Page::Work(_)
            | Page::Dm(_)
            | Page::Search(_)
            | Page::Tree(_)
            | Page::Ant(_)
            | Page::Team(_)
            | Page::Board(_)
            | Page::Milestones(_)
            | Page::Credentials(_)
            | Page::Held(_) => None,
        }
    }

    /// The open thread, to be read again from the start: its history is to be loaded.
    pub fn open_thread(&mut self) -> Option<ThreadId> {
        let Some(Page::Thread(page)) = self.pages.last_mut() else { return None };
        let thread = page.history.thread.clone();
        *page = thread::Page::new(thread.clone());
        Some(thread)
    }

    /// Select `item` in the nav, showing its view.
    pub fn select(&mut self, item: nav::Item) -> Option<Action> {
        if let nav::Item::Channel(channel) = &item {
            self.openings.reopen(&Part::Channel(channel.clone()));
        }
        for part in self
            .pages
            .iter()
            .filter_map(|page| match page {
                Page::Thread(page) => Some(Part::Thread(page.history.thread.clone())),
                _ => None,
            })
            .collect::<Vec<_>>()
        {
            self.openings.close(&part);
        }
        self.ui.mouse.forget(0);
        self.pages = vec![Page::of(&item)];
        self.nav = item;
        self.shown_reactions()
    }

    /// Run the search `query` asks for, listing its matches over the view; or why the query is refused.
    pub fn search(&mut self, query: String, now: DateTime<Utc>) -> Result<Action, String> {
        let search = search::parse(&query, now)?;
        for page in self.pages_mut::<search::Page>().filter(|page| page.found.is_none()) {
            page.found = Some(Err("stopped for a later search".to_owned()));
        }
        self.push(Page::Search(search::Page::new(query, &search)));
        self.focus = Focus::View;
        Ok(Action::Search(search))
    }

    /// Show the delegation tree of `thread` over the view.
    pub fn tree(&mut self, thread: ThreadId) {
        self.push(Page::Tree(tree::Page::new(thread)));
        self.focus = Focus::View;
    }

    /// Whether the view drawn last shows a spinner that moves, so that the screen is drawn at its frame rate.
    pub fn spinning(&self) -> bool {
        self.data.looks.animates() && matches!(self.page(), Page::Thread(page) if page.spinning.get())
    }
}

#[cfg(test)]
mod tests {
    use crate::host::{Messages, Part};
    use ants_client::entry::{Kind, NoReply};
    use ants_proto::{ChannelPost, Verdict};

    use super::*;
    use crate::Link;
    use crate::acts::{Acted, Change};
    use crate::live;
    use crate::reads::Read;
    use crate::test_support::live::{at, message, request, user};
    use crate::test_support::{model, post};
    use crate::tools::Update;

    #[test]
    fn deleted_thread_cards_clear_their_live_state() {
        let mut m = model();
        let thread = ThreadId::generate();
        let done = ants_proto::ThreadDone::new(thread.clone(), user("alice"), ants_proto::LogSeq::of_stream(2));
        m.read(Read::Done(done.clone()), at(1));
        m.read(Read::Title(thread.clone(), "title".into()), at(1));
        assert_eq!(m.data.cards.done.get(&thread), Some(&done));
        assert_eq!(m.data.cards.titles.get(&thread).map(String::as_str), Some("title"));
        m.read(Read::Undone(thread.clone()), at(2));
        m.read(Read::Untitled(thread.clone()), at(2));
        assert!(!m.data.cards.done.contains_key(&thread));
        assert!(!m.data.cards.titles.contains_key(&thread));
    }

    #[test]
    fn feed_channel_and_thread_arrival_orders_count_once_and_only_feed_marks_read() {
        for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
            let ops = "ops".parse().unwrap();
            let first = ChannelPost::new(ops, user("bob"), "hello");
            let row = post(1, &first);
            let mut m = model();
            m.push(Page::Thread(thread::Page::new(first.thread_id.clone())));
            let mut marked = 0;
            let mut channel_held = false;
            for part in order {
                let part = match part {
                    0 => Part::Feed,
                    1 => Part::Channel(first.channel.clone()),
                    _ => Part::Thread(first.thread_id.clone()),
                };
                channel_held |= !matches!(&part, Part::Thread(_));
                let actions = m.part(part, Messages::Stored(vec![row.clone(), row.clone()]), at(1));
                marked += usize::from(actions.iter().any(|action| matches!(action, Action::MarkRead(_))));
                let channel_counts = m.data.activity.of(&first.channel).count();
                assert_eq!(channel_counts, usize::from(channel_held));
            }
            assert_eq!(marked, 0, "a channel post is not an inbox message to the human");
            assert_eq!(m.data.feeds.posts(&first.channel).count(), 1);
            assert_eq!(m.data.live.order.iter().filter(|id| **id == first.thread_id).count(), 1);
        }
    }

    #[test]
    fn covered_open_threads_mark_new_human_inbox_messages_read_on_feed_arrival() {
        let thread = ThreadId::generate();
        let other = ThreadId::generate();
        let row = message(2, &thread, "dev-a", "alice", "hello");
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.push(Page::Thread(thread::Page::new(other)));
        assert_eq!(m.stored(vec![row.clone()], at(2)), vec![Action::MarkRead(thread.clone())]);
        assert!(m.stored(vec![row], at(3)).is_empty());
        m.pop();
        assert_eq!(m.open(), Some(&thread));
    }

    #[test]
    fn the_feed_first_holding_a_history_message_marks_an_open_thread_once() {
        let thread = ThreadId::generate();
        let row = message(2, &thread, "dev-a", "alice", "hello");
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.take(live::Event::History(thread.clone(), Ok(vec![row.clone()])), at(1));
        assert!(m.stored(vec![row.clone()], at(2)).contains(&Action::MarkRead(thread)));
        assert!(m.stored(vec![row], at(3)).is_empty());
    }

    #[test]
    fn snapshots_remove_only_their_thread_and_channel_gone_drops_its_posts() {
        let (one, two) = (ThreadId::generate(), ThreadId::generate());
        let channel = "ops".parse().unwrap();
        let first = ChannelPost::new(channel, user("bob"), "hello");
        let row = post(1, &first);
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(first.thread_id.clone())));
        m.part(Part::Channel(first.channel.clone()), Messages::Stored(vec![row]), at(1));
        assert_eq!(m.data.feeds.posts(&first.channel).count(), 1);
        m.gone(&Part::Channel(first.channel.clone()));
        assert_eq!(m.data.feeds.posts(&first.channel).count(), 0);
        assert_eq!(m.data.activity.of(&first.channel).count(), 0);
        m.part(Part::Thread(one.clone()), Messages::Stored(vec![message(2, &one, "dev-a", "alice", "one")]), at(2));
        m.part(Part::Thread(two.clone()), Messages::Stored(vec![message(3, &two, "dev-a", "alice", "two")]), at(3));
        m.part(Part::Thread(one.clone()), Messages::Snapshot { from: None, through: 3, entries: vec![] }, at(4));
        assert!(m.held.of(&Part::Thread(one)).is_empty());
        assert_eq!(m.held.of(&Part::Thread(two)).len(), 1);
    }

    #[test]
    fn second_thread_snapshot_removes_old_rows_and_keeps_newer_live_rows() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.part(
            Part::Thread(thread.clone()),
            Messages::Snapshot { from: None, through: 1, entries: vec![message(1, &thread, "dev-a", "alice", "one")] },
            at(1),
        );
        m.part(Part::Feed, Messages::Stored(vec![message(3, &thread, "dev-a", "alice", "three")]), at(3));
        m.part(Part::Thread(thread.clone()), Messages::Snapshot { from: Some(1), through: 2, entries: vec![] }, at(4));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert_eq!(page.history.entries.iter().map(|e| e.seq).collect::<Vec<_>>(), [3]);
        m.part(Part::Thread(thread), Messages::Snapshot { from: None, through: 3, entries: vec![] }, at(5));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert_eq!(page.history.entries.iter().map(|e| e.seq).collect::<Vec<_>>(), [3]);
    }

    #[test]
    fn late_history_after_gone_and_reopen_does_not_restore_the_old_opening() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let first = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap();
        m.gone(&Part::Thread(thread.clone()));
        assert!(!m.openings.accepts(&first.part, first.opening));
        assert!(
            m.history(
                thread.clone(),
                Ok(vec![message(1, &thread, "dev-a", "alice", "late")]),
                Some(first.opening),
                at(1)
            )
            .is_empty()
        );
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert!(page.history.gone);
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let second = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap();
        assert_ne!(first.opening, second.opening);
        assert!(m.openings.accepts(&second.part, second.opening));
        assert!(!m.openings.accepts(&first.part, first.opening));
        assert!(
            m.history(
                thread.clone(),
                Ok(vec![message(1, &thread, "dev-a", "alice", "late")]),
                Some(first.opening),
                at(2)
            )
            .is_empty()
        );
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert!(!page.history.gone, "a reopened page starts fresh, but the old opening cannot fill it");
        assert!(page.history.entries.is_empty());
    }

    #[test]
    fn closing_and_reopening_before_the_first_history_fences_the_old_opening() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let first = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap();
        m.pop();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let second = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap();
        assert_ne!(first.opening, second.opening);
        m.history(thread.clone(), Ok(vec![message(1, &thread, "dev-a", "alice", "old")]), Some(first.opening), at(1));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert!(page.history.loading);
        assert!(page.history.entries.is_empty());
        m.history(thread.clone(), Ok(vec![message(2, &thread, "dev-a", "alice", "new")]), Some(second.opening), at(2));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert!(!page.history.loading);
        assert_eq!(page.history.entries.len(), 1);
    }

    #[test]
    fn a_thread_covered_by_an_ant_keeps_its_opening_until_its_first_history() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let opening = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap();
        m.push(Page::Ant(ant::Page::new(user("dev-a"))));
        assert!(m.wanted().contains(&opening));
        m.history(
            thread.clone(),
            Ok(vec![message(1, &thread, "dev-a", "alice", "covered")]),
            Some(opening.opening),
            at(1),
        );
        m.pop();
        assert!(m.wanted().contains(&opening));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert!(!page.history.loading);
        assert_eq!(page.history.entries.len(), 1);
    }

    #[test]
    fn stacked_duplicate_pages_keep_the_opening_until_the_last_page_closes_and_reopen_fresh() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let first = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap().opening;
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let duplicate = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap().opening;
        assert_eq!(first, duplicate);
        m.pop();
        assert!(m.wanted().iter().any(|w| w.part == Part::Thread(thread.clone()) && w.opening == first));
        m.push(Page::Ant(ant::Page::new(user("dev-a"))));
        m.pop();
        m.history(thread.clone(), Ok(vec![message(1, &thread, "dev-a", "alice", "covered")]), Some(first), at(1));
        m.pop();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let fresh = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap().opening;
        assert_ne!(first, fresh);
        m.history(thread.clone(), Ok(vec![message(2, &thread, "dev-a", "alice", "old")]), Some(first), at(2));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert!(page.history.loading);
        assert!(page.history.entries.is_empty());
        m.select(nav::Item::Home);
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let reset = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap().opening;
        assert_ne!(reset, fresh);
    }

    #[test]
    fn live_history_without_a_remaining_page_cannot_restore_a_closed_opening() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.wanted();
        m.pop();
        let late = message(1, &thread, "dev-a", "alice", "late");
        assert!(m.take(live::Event::History(thread.clone(), Ok(vec![late])), at(1)).is_empty());
        assert!(m.held.of(&Part::Thread(thread.clone())).is_empty());
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.take(live::Event::History(thread, Ok(Vec::new())), at(2));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert!(!page.history.loading);
    }

    #[test]
    fn history_success_and_failure_reach_every_matching_page_but_reactions_only_the_shown_page() {
        let thread = ThreadId::generate();
        let other = ThreadId::generate();
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.push(Page::Thread(thread::Page::new(other.clone())));
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.push(Page::Ant(ant::Page::new(user("dev-a"))));
        let opening = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap().opening;
        assert!(m.history(thread.clone(), Err(anyhow::anyhow!("unavailable")), Some(opening), at(1)).is_empty());
        for page in m.pages.iter().filter_map(|p| match p {
            Page::Thread(p) if p.history.thread == thread => Some(p),
            _ => None,
        }) {
            assert!(!page.history.loading);
            assert!(page.history.entries.is_empty());
        }
        let row = message(1, &thread, "dev-a", "alice", "covered");
        assert!(m.history(thread.clone(), Ok(vec![row.clone()]), Some(opening), at(2)).is_empty());
        for (index, page) in m.pages.iter().enumerate() {
            if let Page::Thread(page) = page {
                if page.history.thread == thread {
                    assert!(!page.history.loading);
                    assert_eq!(page.history.entries.as_slice(), std::slice::from_ref(&row));
                } else {
                    assert_eq!(page.history.thread, other);
                    assert!(page.history.loading);
                    assert!(page.history.entries.is_empty());
                    assert_eq!(index, 2);
                }
            }
        }
        m.pop();
        assert_eq!(
            m.history(thread.clone(), Err(anyhow::anyhow!("unavailable")), Some(opening), at(3)),
            vec![Action::Reactions(vec![row.id.unwrap()])]
        );
        for page in m.pages.iter().filter_map(|p| match p {
            Page::Thread(p) if p.history.thread == thread => Some(p),
            _ => None,
        }) {
            assert!(!page.history.loading);
            assert_eq!(page.history.entries.as_slice(), std::slice::from_ref(&row));
        }
        let Page::Thread(other_page) = &m.pages[2] else { panic!("not a thread") };
        assert!(other_page.history.loading);
    }

    #[test]
    fn batched_feed_and_old_no_reply_preserve_latest_ant_answer_in_both_part_orders() {
        for end_first in [true, false] {
            let thread = ThreadId::generate();
            let other = ThreadId::generate();
            let mut m = model();
            let prompt = message(1, &thread, "alice", "dev-a", "do it");
            let id = prompt.id.unwrap();
            let mut end = message(2, &thread, "dev-a", "alice", "");
            end.kind = Kind::NoReply;
            end.no_reply = Some(NoReply { message: id, why: ants_proto::NoReplyWhy::Completed, reason: None });
            let answer = message(3, &thread, "dev-a", "alice", "answer");
            let unrelated = message(4, &other, "dev-a", "alice", "other");
            if end_first {
                m.part(Part::Thread(thread.clone()), Messages::Stored(vec![end.clone()]), at(2));
            }
            m.stored(vec![answer, unrelated, prompt], at(3));
            if !end_first {
                m.part(Part::Thread(thread.clone()), Messages::Stored(vec![end.clone()]), at(4));
            }
            assert_eq!(m.data.facts.get(&thread).unwrap().inbox.iter().map(|e| e.seq).collect::<Vec<_>>(), [3]);
            assert_eq!(m.data.facts.get(&other).unwrap().inbox.iter().map(|e| e.seq).collect::<Vec<_>>(), [4]);
            assert!(!ants_client::home::waiting_on_ant(&m.data, m.data.facts.get(&thread).unwrap()));
            m.part(
                Part::Thread(thread.clone()),
                Messages::Snapshot { from: None, through: 4, entries: vec![end] },
                at(5),
            );
            assert!(!ants_client::home::waiting_on_ant(&m.data, m.data.facts.get(&thread).unwrap()));
            m.part(Part::Thread(thread.clone()), Messages::Snapshot { from: None, through: 4, entries: vec![] }, at(6));
            assert_eq!(m.data.facts.get(&thread).unwrap().inbox.iter().map(|e| e.seq).collect::<Vec<_>>(), [3]);
        }
    }

    #[test]
    fn feed_removals_replace_live_and_dms_once_per_touched_thread() {
        let one = ThreadId::generate();
        let two = ThreadId::generate();
        let rows = (1..=8)
            .map(|seq| message(seq, if seq % 2 == 0 { &two } else { &one }, "dev-a", "alice", "row"))
            .collect::<Vec<_>>();
        let mut m = model();
        m.stored(rows.clone(), at(8));
        m.part(Part::Feed, Messages::Snapshot { from: None, through: 8, entries: vec![rows[0].clone()] }, at(9));
        assert_eq!(m.feed_replacements.get(&one), Some(&1));
        assert_eq!(m.feed_replacements.get(&two), Some(&1));
        assert_eq!(m.held.of(&Part::Feed).len(), 1);
        assert_eq!(m.data.live.order.as_slice(), std::slice::from_ref(&one));
        assert_eq!(
            m.data.people.dms.with(&user("dev-a")).iter().map(|dm| dm.thread.clone()).collect::<Vec<_>>(),
            [one]
        );
    }

    #[test]
    fn feed_removals_leave_timeline_rows_out_of_thread_summaries() {
        let one = ThreadId::generate();
        let two = ThreadId::generate();
        let old = message(1, &one, "dev-a", "alice", "old");
        let kept = message(2, &one, "dev-a", "alice", "kept");
        let removed = message(3, &two, "dev-a", "alice", "removed");
        let first_tool = crate::test_support::stored(4, &one, "dev-a", Uuid::new_v4(), "first", "completed", 1);
        let second_tool = crate::test_support::stored(5, &two, "dev-a", Uuid::new_v4(), "second", "completed", 2);
        let mut m = model();
        m.stored(vec![old, kept.clone(), removed, first_tool.clone(), second_tool.clone()], at(5));
        assert_eq!(m.data.live.summary(&one).unwrap().messages, 2);
        assert_eq!(m.data.live.summary(&two).unwrap().messages, 1);

        m.part(
            Part::Feed,
            Messages::Snapshot { from: None, through: 5, entries: vec![kept.clone(), first_tool, second_tool.clone()] },
            at(6),
        );

        assert_eq!(m.feed_replacements.get(&one), Some(&1));
        assert_eq!(m.feed_replacements.get(&two), Some(&1));
        assert_eq!(m.data.live.order.as_slice(), std::slice::from_ref(&one));
        let summary = m.data.live.summary(&one).unwrap();
        assert_eq!(summary.messages, 1);
        assert_eq!(summary.last_seq, kept.seq);
        assert_eq!(summary.last_at, kept.stored_at);
        assert_eq!(summary.opening, "kept");
        assert!(m.data.live.summary(&two).is_none());
        assert_eq!(m.data.people.dms.with(&user("dev-a")).len(), 1);

        m.part(Part::Feed, Messages::Snapshot { from: None, through: 5, entries: vec![kept, second_tool] }, at(7));
        assert_eq!(m.feed_replacements.get(&one), Some(&1));
        assert_eq!(m.feed_replacements.get(&two), Some(&1));
        assert_eq!(m.data.live.summary(&one).unwrap().messages, 1);
        assert_eq!(m.data.live.order, [one]);
    }

    #[test]
    fn feed_snapshot_replacing_a_same_thread_row_counts_the_addition_once() {
        let one = ThreadId::generate();
        let two = ThreadId::generate();
        let timeline = ThreadId::generate();
        let old = message(1, &one, "dev-a", "alice", "old");
        let kept = message(2, &one, "dev-a", "alice", "kept");
        let other = message(3, &two, "dev-a", "alice", "other");
        let added = message(4, &one, "dev-b", "alice", "added");
        let later = message(5, &two, "dev-a", "alice", "later");
        let tool = crate::test_support::stored(6, &timeline, "dev-a", Uuid::new_v4(), "tool", "completed", 1);
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(one.clone())));
        m.push(Page::Thread(thread::Page::new(one.clone())));
        m.stored(vec![old, kept.clone(), other.clone(), tool], at(6));
        let snapshot = || Messages::Snapshot {
            from: None,
            through: 6,
            entries: vec![kept.clone(), other.clone(), added.clone(), later.clone()],
        };
        assert_eq!(
            m.part(Part::Feed, snapshot(), at(7))
                .into_iter()
                .filter(|action| matches!(action, Action::MarkRead(_)))
                .collect::<Vec<_>>(),
            vec![Action::MarkRead(one.clone())]
        );
        assert_eq!(m.feed_replacements.get(&one), Some(&1));
        assert_eq!(m.feed_replacements.get(&two), None);
        assert_eq!(m.feed_replacements.get(&timeline), None);
        assert_eq!(m.data.live.summary(&one).unwrap().messages, 2);
        assert_eq!(m.data.live.summary(&one).unwrap().opening, "kept");
        assert_eq!(m.data.live.summary(&two).unwrap().messages, 2);
        assert_eq!(m.data.live.order, [two.clone(), one.clone()]);
        assert_eq!(
            m.data.facts.get(&one).unwrap().inbox.iter().map(|row| row.seq).collect::<Vec<_>>(),
            [kept.seq, added.seq]
        );
        assert_eq!(m.data.facts.get(&two).unwrap().inbox.iter().map(|row| row.seq).collect::<Vec<_>>(), [3, 5]);
        assert_eq!(
            m.data.people.dms.with(&user("dev-a")).iter().map(|dm| dm.thread.clone()).collect::<Vec<_>>(),
            [two.clone(), one.clone()]
        );
        assert_eq!(
            m.data.people.dms.with(&user("dev-b")).iter().map(|dm| dm.thread.clone()).collect::<Vec<_>>().as_slice(),
            std::slice::from_ref(&one)
        );
        assert_eq!(m.data.people.dms.with(&user("dev-b"))[0].latest.seq, added.seq);
        assert_eq!(m.data.people.dms.with(&user("dev-a"))[1].latest.seq, kept.seq);
        assert!(m.data.live.summary(&timeline).is_none());
        assert!(m.part(Part::Feed, snapshot(), at(8)).is_empty());
        assert_eq!(m.feed_replacements.get(&one), Some(&1));
        assert_eq!(m.data.live.summary(&one).unwrap().messages, 2);
        assert_eq!(m.data.facts.get(&one).unwrap().inbox.len(), 2);
        assert_eq!(m.data.live.order, [two, one]);
    }

    #[test]
    fn timeline_rows_leave_facts_untouched_and_messages_batch_once() {
        let thread = ThreadId::generate();
        let mut m = model();
        let call = crate::test_support::stored(1, &thread, "dev-a", Uuid::new_v4(), "call", "completed", 1);
        let mut rejected = call.clone();
        rejected.seq = 2;
        rejected.kind = Kind::Rejected;
        let mut ended = call.clone();
        ended.seq = 3;
        ended.kind = Kind::Ended;
        m.stored(vec![call.clone(), rejected.clone(), ended.clone()], at(3));
        assert!(m.data.facts.get(&thread).is_none());
        m.part(
            Part::Thread(thread.clone()),
            Messages::Stored(vec![call.clone(), rejected.clone(), ended.clone()]),
            at(3),
        );
        assert!(m.data.facts.get(&thread).is_none());
        m.part(Part::Feed, Messages::Snapshot { from: None, through: 3, entries: vec![call, rejected, ended] }, at(3));
        assert!(m.data.facts.get(&thread).is_none());
        let rows = (4..=7).map(|seq| message(seq, &thread, "dev-a", "alice", "row")).collect::<Vec<_>>();
        m.fact_batches.clear();
        m.stored(rows.clone(), at(7));
        assert_eq!(m.fact_batches, [4]);
        assert_eq!(m.data.facts.get(&thread).unwrap().inbox.len(), 4);
        m.part(Part::Feed, Messages::Snapshot { from: None, through: 7, entries: rows }, at(8));
        assert_eq!(m.data.facts.get(&thread).unwrap().inbox.len(), 4);
    }

    #[test]
    fn unrelated_stored_messages_do_not_replay_calls_evicted_from_many_threads() {
        let mut m = model();
        let current = ThreadId::generate();
        for index in 0..70_u64 {
            let thread = ThreadId::generate();
            let call = crate::test_support::stored(index + 1, &thread, "dev-a", Uuid::new_v4(), "old", "completed", 10);
            m.stored(vec![call], at(i64::try_from(index + 1).unwrap()));
        }
        let event = crate::test_support::tool(&current, "dev-a", "live", None, "in_progress", 2);
        m.take(live::Event::Status(event), at(72));
        assert!(m.data.calls.get(&current).is_some());
        m.stored(vec![message(80, &ThreadId::generate(), "dev-a", "alice", "unrelated")], at(80));
        assert!(m.data.calls.get(&current).unwrap().calls().iter().any(|call| call.id == "live"));
    }

    #[test]
    fn gone_removes_an_end_without_a_reply_held_only_by_the_thread_part() {
        let thread = ThreadId::generate();
        let mut m = model();
        let prompt = message(1, &thread, "alice", "dev-a", "do it");
        let id = prompt.id.unwrap();
        m.stored(vec![prompt], at(1));
        let mut end = message(2, &thread, "dev-a", "alice", "");
        end.kind = Kind::NoReply;
        end.no_reply = Some(NoReply { message: id, why: ants_proto::NoReplyWhy::Completed, reason: None });
        m.part(Part::Thread(thread.clone()), Messages::Stored(vec![end]), at(2));
        assert!(!ants_client::home::waiting_on_ant(&m.data, m.data.facts.get(&thread).unwrap()));
        m.gone(&Part::Thread(thread.clone()));
        assert!(ants_client::home::waiting_on_ant(&m.data, m.data.facts.get(&thread).unwrap()));
    }

    #[test]
    fn covered_history_keeps_overlapping_feed_thread_and_channel_counts() {
        for order in [[0, 1, 2], [2, 1, 0]] {
            let first = ChannelPost::new("ops".parse().unwrap(), user("bob"), "hello");
            let thread = &first.thread_id;
            let top = post(1, &first);
            let reply = message(2, thread, "dev-a", "alice", "reply");
            let mut m = model();
            m.push(Page::Thread(thread::Page::new(thread.clone())));
            m.wanted();
            for index in order {
                let part = match index {
                    0 => Part::Feed,
                    1 => Part::Thread(thread.clone()),
                    _ => Part::Channel(first.channel.clone()),
                };
                m.part(part, Messages::Stored(vec![top.clone(), reply.clone(), reply.clone()]), at(2));
            }
            m.part(
                Part::Thread(thread.clone()),
                Messages::Snapshot { from: None, through: 2, entries: vec![top, reply] },
                at(3),
            );
            assert_eq!(m.data.feeds.posts(&first.channel).count(), 1);
            assert_eq!(m.data.feeds.replies(thread).unwrap().count, 1);
            assert_eq!(m.data.activity.of(&first.channel).count(), 2);
            assert_eq!(m.data.facts.get(thread).unwrap().inbox.len(), 1);
            m.part(
                Part::Thread(thread.clone()),
                Messages::Snapshot { from: None, through: 2, entries: Vec::new() },
                at(4),
            );
            assert_eq!(m.data.feeds.replies(thread).unwrap().count, 1);
            assert_eq!(m.data.activity.of(&first.channel).count(), 2);
            assert_eq!(m.data.facts.get(thread).unwrap().inbox.len(), 1);
        }
    }

    #[test]
    fn evicted_timeline_calls_do_not_restore_the_thread_or_reopen_it() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let opening = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap().opening;
        let call = crate::test_support::stored(2, &thread, "dev-a", Uuid::new_v4(), "call", "completed", 1);
        m.part(Part::Thread(thread.clone()), Messages::Stored(vec![call.clone()]), at(1));
        m.gone(&Part::Thread(thread.clone()));
        m.pop();
        m.history(thread.clone(), Ok(vec![call.clone()]), Some(opening), at(2));
        assert!(m.data.calls.get(&thread).is_none());
        assert!(m.held.of(&Part::Thread(thread.clone())).is_empty());
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        let second = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap().opening;
        m.history(thread.clone(), Ok(vec![call.clone()]), Some(opening), at(3));
        assert!(m.data.calls.get(&thread).is_none());
        m.history(thread.clone(), Ok(vec![call]), Some(second), at(4));
        assert_eq!(m.data.calls.get(&thread).unwrap().calls().len(), 1);
    }

    #[test]
    fn reopening_a_gone_thread_reloads_its_tool_calls_and_delegations() {
        let thread = ThreadId::generate();
        let prompt = Uuid::new_v4();
        let row = crate::test_support::stored(2, &thread, "dev-a", prompt, "call", "completed", 1);
        let delegation = message(1, &thread, "alice", "dev-a", "work");
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.wanted();
        m.part(Part::Thread(thread.clone()), Messages::Stored(vec![delegation.clone(), row.clone()]), at(1));
        assert_eq!(m.data.calls.get(&thread).unwrap().calls().len(), 1);
        m.gone(&Part::Thread(thread.clone()));
        assert!(m.data.calls.get(&thread).is_none());
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.wanted();
        m.part(Part::Thread(thread.clone()), Messages::Stored(vec![delegation, row]), at(2));
        assert_eq!(m.data.calls.get(&thread).unwrap().calls().len(), 1);
    }

    #[test]
    fn reopening_a_thread_shows_a_row_as_it_reads_now() {
        let thread = ThreadId::generate();
        let row = message(1, &thread, "bob", "alice", "the plan");
        let mut unread = row.clone();
        unread.text = "[forged]".to_owned();
        unread.sealed = Some(ants_client::sealed::State::Forged);
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.take(live::Event::History(thread.clone(), Ok(vec![unread])), at(2));
        m.pop();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.take(live::Event::History(thread, Ok(vec![row])), at(3));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert_eq!(page.history.entries.iter().map(|e| e.text.as_str()).collect::<Vec<_>>(), ["the plan"]);
    }

    #[test]
    fn the_thread_page_prefers_its_own_read_at_an_equal_feed_sequence() {
        let thread = ThreadId::generate();
        let mut row = message(1, &thread, "bob", "alice", "the plan");
        let mut unread = row.clone();
        unread.text = "[forged]".to_owned();
        unread.sealed = Some(ants_client::sealed::State::Forged);
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.take(live::Event::History(thread.clone(), Ok(vec![row.clone()])), at(2));
        m.stored(vec![unread], at(3));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert_eq!(page.history.entries[0].text, "the plan");
        row.text = "new reading".into();
        m.part(Part::Thread(thread), Messages::Stored(vec![row]), at(4));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert_eq!(page.history.entries[0].text, "new reading");
    }

    #[test]
    fn feed_rereads_replace_opening_dm_and_channel_without_counting_again() {
        let channel = "ops".parse().unwrap();
        let first = ChannelPost::new(channel, user("bob"), "opened");
        let mut row = post(1, &first);
        row.text = "[forged]".into();
        let mut m = model();
        m.stored(vec![row.clone()], at(1));
        let mut opened = row;
        opened.text = "opened".into();
        m.part(Part::Feed, Messages::Snapshot { from: None, through: 1, entries: vec![opened] }, at(2));
        assert_eq!(m.data.live.summary(&first.thread_id).unwrap().opening, "opened");
        assert_eq!(m.data.live.summary(&first.thread_id).unwrap().messages, 1);
        assert_eq!(m.data.feeds.posts(&first.channel).next().unwrap().text, "opened");
        let dm_thread = ThreadId::generate();
        let mut dm = message(2, &dm_thread, "bob", "alice", "[forged]");
        dm.sealed = Some(ants_client::sealed::State::Forged);
        m.stored(vec![dm.clone()], at(3));
        dm.text = "opened DM".into();
        dm.sealed = Some(ants_client::sealed::State::Opened);
        m.part(Part::Feed, Messages::Snapshot { from: Some(2), through: 2, entries: vec![dm] }, at(4));
        let dms = m.data.people.dms.with(&user("bob"));
        assert_eq!(dms[0].latest.text, "opened DM");
        assert_eq!(m.data.live.summary(&dm_thread).unwrap().messages, 1);
        assert_eq!(m.data.feeds.posts(&first.channel).count(), 1);
    }

    #[test]
    fn older_feed_rows_rebuild_thread_summaries_in_both_arrival_orders() {
        for order in [[0, 1, 2], [2, 0, 1], [2, 1, 0]] {
            let thread = ThreadId::generate();
            let mut first = message(1, &thread, "bob", "alice", "first");
            first.owner = Some(user("alice"));
            first.suggested_title = Some("first title".into());
            let mut second = message(2, &thread, "bob", "alice", "second");
            second.owner = Some(user("bob"));
            second.suggested_title = Some("second title".into());
            let third = message(3, &thread, "bob", "alice", "third");
            let rows = [first, second, third];
            let mut m = model();
            for i in order {
                m.stored(vec![rows[i].clone()], at(i as i64 + 1));
            }
            let summary = m.data.live.summary(&thread).unwrap();
            assert_eq!(summary.opening, "first");
            assert_eq!(summary.owner, Some(user("alice")));
            assert_eq!(summary.suggested, Some((user("bob"), "first title".into())));
            assert_eq!(summary.messages, 3);
        }
    }

    #[test]
    fn a_message_to_the_human_is_marked_once_in_every_arrival_order() {
        for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
            let thread = ThreadId::generate();
            let row = message(2, &thread, "dev-a", "alice", "hello");
            let mut m = model();
            m.push(Page::Thread(thread::Page::new(thread.clone())));
            let mut marked = 0;
            for part in order {
                let part = match part {
                    0 => Part::Feed,
                    1 => Part::Channel("ops".parse().unwrap()),
                    _ => Part::Thread(thread.clone()),
                };
                let actions = m.part(part, Messages::Stored(vec![row.clone(), row.clone()]), at(2));
                marked += usize::from(actions.iter().any(|action| matches!(action, Action::MarkRead(_))));
            }
            assert_eq!(marked, 1, "{order:?}");
            assert_eq!(m.data.live.order.iter().filter(|id| **id == thread).count(), 1);
            assert_eq!(m.data.facts.get(&thread).unwrap().inbox.len(), 1);
        }
    }

    #[test]
    fn older_no_reply_records_do_not_undo_a_later_answer() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.stored(vec![message(1, &thread, "alice", "dev-a", "do it")], at(1));
        m.stored(vec![message(8, &thread, "dev-a", "alice", "done")], at(8));
        let mut end = message(3, &thread, "dev-a", "alice", "");
        end.kind = Kind::NoReply;
        end.no_reply = Some(NoReply { message: Uuid::new_v4(), why: ants_proto::NoReplyWhy::Completed, reason: None });
        m.take(live::Event::History(thread.clone(), Ok(vec![end])), at(9));
        let facts = m.data.facts.get(&thread).unwrap();
        assert!(!ants_client::home::waiting_on_ant(&m.data, facts));
    }

    #[test]
    fn timeline_records_keep_multiple_calls_and_rejections_of_distinct_ants() {
        for thread_first in [false, true] {
            let thread = ThreadId::generate();
            let prompt = Uuid::new_v4();
            let mut m = model();
            let one = crate::test_support::stored(1, &thread, "dev-a", prompt, "one", "in_progress", 1);
            let two = crate::test_support::stored(1, &thread, "dev-a", prompt, "two", "in_progress", 2);
            let later = crate::test_support::stored(3, &thread, "dev-a", prompt, "one", "completed", 1);
            let mut rejected = one.clone();
            rejected.kind = Kind::Rejected;
            rejected.tool = None;
            let request = Uuid::new_v4();
            rejected.rejected = Some(Box::new(ants_client::entry::ToolRejection {
                message: prompt,
                request,
                tool_kind: String::new(),
                by: ants_proto::DecidedBy::Human,
                decider: None,
                via: None,
            }));
            let mut other = rejected.clone();
            other.from = Some(user("dev-b"));
            let feed = Part::Feed;
            let part = Part::Thread(thread.clone());
            let (first, second) = if thread_first { (&part, &feed) } else { (&feed, &part) };
            m.part(first.clone(), Messages::Stored(vec![one, two, rejected.clone(), other.clone()]), at(1));
            m.part(second.clone(), Messages::Stored(vec![rejected, other]), at(1));
            m.part(first.clone(), Messages::Stored(vec![later]), at(3));
            let calls = m.data.calls.get(&thread).unwrap().calls();
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].status.as_deref(), Some("completed"));
            assert_eq!(calls[1].status.as_deref(), Some("in_progress"));
            assert_eq!(m.held.of(&part).iter().filter(|e| e.kind == Kind::Rejected).count(), 2);
        }
    }

    #[test]
    fn evicted_timeline_calls_reload_from_a_late_history_even_at_the_same_sequence() {
        let thread = ThreadId::generate();
        let prompt = Uuid::new_v4();
        let row = crate::test_support::stored(2, &thread, "dev-a", prompt, "call", "completed", 1);
        let mut m = model();
        m.push(Page::Thread(thread::Page::new(thread.clone())));
        m.wanted();
        m.part(Part::Thread(thread.clone()), Messages::Stored(vec![row.clone()]), at(1));
        for index in 0..64 {
            let event = crate::test_support::tool(
                &ThreadId::generate(),
                "dev-a",
                &format!("other-{index}"),
                None,
                "in_progress",
                2,
            );
            m.take(live::Event::Status(event), at(2));
        }
        assert!(m.data.calls.get(&thread).is_none());
        let opening = m.wanted().into_iter().find(|w| w.part == Part::Thread(thread.clone())).unwrap().opening;
        m.history(thread.clone(), Ok(vec![row]), Some(opening), at(3));
        assert_eq!(m.data.calls.get(&thread).unwrap().calls().len(), 1);
    }

    #[test]
    fn replies_arriving_before_the_opening_post_count_once_and_removal_recomputes_the_latest() {
        let first = ChannelPost::new("ops".parse().unwrap(), user("bob"), "hello");
        let thread = &first.thread_id;
        let mut m = model();
        let one = message(2, thread, "dev-a", "alice", "one");
        let two = message(3, thread, "dev-b", "alice", "two");
        m.part(Part::Feed, Messages::Stored(vec![one.clone(), two]), at(2));
        m.part(Part::Channel(first.channel.clone()), Messages::Stored(vec![post(1, &first)]), at(3));
        assert_eq!(m.data.activity.of(&first.channel).count(), 3);
        assert_eq!(m.data.feeds.replies(thread).unwrap().count, 2);
        assert_eq!(m.data.feeds.replies(thread).unwrap().last_at, at(3));
        m.part(Part::Feed, Messages::Snapshot { from: None, through: 3, entries: vec![one] }, at(4));
        assert_eq!(m.data.feeds.replies(thread).unwrap().count, 1);
        assert_eq!(m.data.feeds.replies(thread).unwrap().last_at, at(2));
        assert_eq!(m.data.activity.of(&first.channel).count(), 2);
    }

    #[test]
    fn suspend_is_global_and_keeps_composition_and_overlays() {
        let mut model = model();
        model.ui.bar.focused = true;
        model.ui.bar.set_text("unsent");
        model.overlay(Overlay::Help(super::super::help::Help::default()));
        assert_eq!(model.key(Key::Ctrl('z'), at(1)), Some(Action::Suspend));
        assert_eq!(model.ui.bar.text(), "unsent");
        assert!(model.help().is_some());
    }

    #[test]
    fn tab_moves_between_nav_and_view_and_esc_goes_back() {
        let mut m = model();
        assert_eq!((m.focus, m.page().name()), (Focus::View, "home"));
        m.key(Key::Tab, at(0));
        assert_eq!(m.focus, Focus::Nav);
        m.key(Key::Char('j'), at(0));
        assert_eq!((&m.nav, m.page().name()), (&nav::Item::Work(None), "work"));
        m.key(Key::Enter, at(0));
        assert_eq!(m.focus, Focus::View);
        m.key(Key::Esc, at(0));
        assert_eq!(m.focus, Focus::Nav, "Esc on the nav's own view goes back to the nav");
        m.key(Key::Char('k'), at(0));
        m.key(Key::Up, at(0));
        assert_eq!(m.nav, nav::Item::Home, "the first entry stays selected");
    }

    #[test]
    fn q_closes_the_help_without_quitting_however_fast_it_comes_again() {
        let mut m = model();
        assert_eq!(m.key(Key::Char('?'), at(0)), None);
        assert!(m.help().is_some());
        assert_eq!(m.key(Key::Char('q'), at(0)), None, "q closes the help first");
        assert!(m.help().is_none());
        let soon = at(0) + TimeDelta::milliseconds(600);
        assert_eq!(m.key(Key::Char('q'), soon), None, "a q right after does nothing");
        assert_eq!(m.key(Key::Char('q'), soon + TimeDelta::milliseconds(600)), None, "nor one right after that");
        assert_eq!(m.key(Key::Char('q'), at(3)), Some(Action::Quit));
    }

    #[test]
    fn ctrl_c_closes_then_empties_the_bar_then_quits_on_a_second_within_a_second() {
        let mut m = model();
        m.key(Key::Char('?'), at(0));
        assert_eq!(m.key(Key::Interrupt, at(0)), None, "Ctrl-C closes the help");
        assert!(m.help().is_none());
        m.ui.bar.set_text("draft");
        assert_eq!(m.key(Key::Char('q'), at(2)), None, "q quits with an empty bar only");
        assert_eq!(m.ui.bar.text(), "draft");
        assert_eq!(m.key(Key::Interrupt, at(3)), None);
        assert_eq!(m.ui.bar.text(), "", "the first Ctrl-C empties the bar");
        assert_eq!(m.key(Key::Interrupt, at(3) + TimeDelta::milliseconds(500)), None, "the second asks for a third");
        assert!(m.quitting_at(at(4)));
        assert!(!m.quitting_at(at(5)), "for a second");
        assert_eq!(m.key(Key::Interrupt, at(5)), None, "too late: it asks again");
        assert_eq!(m.key(Key::Interrupt, at(5) + TimeDelta::milliseconds(900)), Some(Action::Quit));
    }

    #[test]
    fn a_key_between_two_ctrl_c_keeps_the_ui_open() {
        let mut m = model();
        assert_eq!(m.key(Key::Interrupt, at(0)), None);
        m.key(Key::Down, at(0));
        assert_eq!(m.key(Key::Interrupt, at(0)), None);
    }

    #[test]
    fn opening_a_thread_loads_it_marks_it_read_and_keeps_it_read_as_messages_come() {
        let (thread, other) = (ThreadId::generate(), ThreadId::generate());
        let mut m = model();
        m.select(nav::Item::Work(None));
        m.stored(
            vec![message(1, &thread, "alice", "dev-a", "deploy"), message(2, &other, "alice", "dev-b", "x")],
            at(1),
        );
        m.key(Key::Down, at(2));
        assert_eq!(m.key(Key::Enter, at(2)), Some(Action::Open(thread.clone())));
        assert_eq!(m.page().name(), "thread");
        let loaded = vec![message(1, &thread, "alice", "dev-a", "deploy")];
        let first = loaded[0].id.unwrap();
        let shown = m.take(live::Event::History(thread.clone(), Ok(loaded)), at(3));
        assert_eq!(shown, [Action::Reactions(vec![first])], "the reactions to its messages are read");
        let reply = message(3, &thread, "dev-a", "alice", "done");
        let reactions = Action::Reactions(vec![first, reply.id.unwrap()]);
        assert_eq!(m.stored(vec![reply], at(4)), [Action::MarkRead(thread.clone()), reactions]);
        assert!(m.stored(vec![message(4, &other, "dev-b", "alice", "elsewhere")], at(5)).is_empty());
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert_eq!(page.history.entries.iter().map(|e| e.seq).collect::<Vec<_>>(), [1, 3]);
        assert_eq!(m.open_thread(), Some(thread), "a refresh reads the open thread again");
        m.key(Key::Esc, at(6));
        assert_eq!((m.page().name(), m.focus), ("work", Focus::View));
    }

    #[test]
    fn u_marks_the_selected_message_and_later_ones_unread_and_closes_the_thread() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.select(nav::Item::Work(None));
        let messages = vec![
            message(1, &thread, "alice", "dev-a", "deploy"),
            message(2, &thread, "dev-a", "alice", "deploying"),
            message(3, &thread, "dev-a", "alice", "done"),
        ];
        m.stored(messages.clone(), at(1));
        m.data.marker = Some(ReadMarker { below: ants_proto::LogSeq::of_stream(3), ..Default::default() });
        assert_eq!(m.key(Key::Char('u'), at(2)), Some(Action::MarkUnread(thread.clone(), vec![3])), "the latest");
        assert!(m.data.unread(3) && !m.data.unread(2));

        m.key(Key::Enter, at(3));
        m.take(live::Event::History(thread.clone(), Ok(messages)), at(3));
        m.key(Key::Up, at(4));
        m.key(Key::Up, at(4));
        assert_eq!(m.key(Key::Char('u'), at(4)), Some(Action::MarkUnread(thread, vec![2, 3])));
        assert_eq!(m.page().name(), "work", "the thread closes so as not to mark them read again");
        assert!(m.data.unread(2));
    }

    #[test]
    fn tool_calls_go_to_their_threads_timelines_and_what_was_done_shows() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.stored(vec![message(1, &thread, "alice", "dev-a", "deploy")], at(1));
        m.pages.push(Page::Thread(thread::Page::new(thread.clone())));
        let call = crate::test_support::stored(2, &thread, "dev-a", Uuid::new_v4(), "c1", "completed", 1);
        let loaded = vec![message(1, &thread, "alice", "dev-a", "deploy"), call.clone()];
        m.take(live::Event::History(thread.clone(), Ok(loaded)), at(2));
        m.stored(vec![call, message(3, &thread, "dev-a", "alice", "done")], at(3));
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert_eq!(page.history.entries.iter().map(|e| e.seq).collect::<Vec<_>>(), [1, 3], "no call among them");
        assert_eq!(m.data.calls.get(&thread).map(|c| c.calls().len()), Some(1), "the call once");
        assert_eq!(m.open(), Some(&thread));

        let mut about = crate::acts::About::default();
        about.marks.archive(&thread, ants_proto::LogSeq::of_stream(3));
        m.acts_event(Acted::About(thread.clone(), Ok(about.clone())), at(4));
        assert!(m.data.live.order.is_empty(), "archived, the thread leaves the work");
        let Page::Thread(page) = m.page() else { panic!("not a thread") };
        assert_eq!(page.about, Some(about));
        m.acts_event(Acted::Changed(thread.clone(), Change::Archive(true), Ok(true)), at(5));
        assert!(
            m.notice_at(at(5))
                .is_some_and(|n| n.text == "thread deploy archived; its messages and its work stay as they are")
        );
    }

    #[test]
    fn ctrl_f_finds_in_the_open_thread_and_elsewhere_opens_the_bar_on_search() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.key(Key::Tab, at(0));
        assert_eq!(m.key(Key::Ctrl('f'), at(0)), None);
        assert_eq!((m.ui.bar.focused, m.ui.bar.text()), (true, "/search ".to_owned()));
        m.key(Key::Esc, at(0));
        let messages =
            vec![message(1, &thread, "alice", "dev-a", "deploy"), message(2, &thread, "dev-a", "alice", "deployed")];
        m.stored(messages.clone(), at(1));
        m.pages.push(Page::Thread(thread::Page::new(thread.clone())));
        m.take(live::Event::History(thread, Ok(messages)), at(1));
        m.focus = Focus::View;
        let footer = |m: &Model| {
            let shown = crate::test_support::render::rendered(100, 20, |f| super::super::frame::draw(f, m, at(2)));
            shown.lines().last().unwrap_or_default().to_owned()
        };
        m.key(Key::Ctrl('f'), at(2));
        m.paste("depl", at(2));
        for c in "oy".chars() {
            assert_eq!(m.key(Key::Char(c), at(2)), None);
        }
        assert!(!m.ui.bar.focused, "the footer takes the text");
        assert!(footer(&m).starts_with(" find: deploy_ · 3 found"), "with the title: {}", footer(&m));
        m.key(Key::Enter, at(2));
        assert!(footer(&m).contains(" of 3"), "{}", footer(&m));
        m.key(Key::Esc, at(2));
        assert_eq!((m.page().name(), m.ui.bar.focused), ("thread", false), "Esc ends the find, the thread stays");
        assert!(!footer(&m).starts_with(" find"), "{}", footer(&m));
    }

    #[test]
    fn ctrl_f_searches_and_a_match_opens_its_thread_at_it() {
        let thread = ThreadId::generate();
        let mut m = model();
        m.key(Key::Tab, at(0));
        assert_eq!(m.key(Key::Ctrl('f'), at(0)), None);
        for c in "deploy since:soon".chars() {
            assert_eq!(m.key(Key::Char(c), at(0)), None, "keys go to the command bar");
        }
        assert_eq!(m.key(Key::Enter, at(0)), None);
        let error = m.ui.bar.status.as_ref().map(|s| s.text.clone());
        assert!(error.is_some_and(|e| e.starts_with("invalid time \"soon\"")), "a refused query stays");
        assert_eq!(m.ui.bar.text(), "/search deploy since:soon");
        m.key(Key::Ctrl('w'), at(0));
        let Some(Action::Search(search)) = m.key(Key::Enter, at(0)) else { panic!("no search") };
        assert_eq!(search.grep.as_deref(), Some("deploy"));
        assert_eq!((m.ui.bar.focused, m.page().name(), m.focus), (false, "search", Focus::View));

        m.key(Key::Ctrl('f'), at(1));
        m.key(Key::Char('d'), at(1));
        assert!(matches!(m.key(Key::Enter, at(1)), Some(Action::Search(_))));
        let Page::Search(earlier) = &m.pages[1] else { panic!("not a search") };
        assert_eq!(earlier.found, Some(Err("stopped for a later search".to_owned())));
        let found = message(1, &thread, "dev-a", "alice", "deployed");
        m.search_event(Ok((vec![found], 0)));
        assert_eq!(m.key(Key::Enter, at(3)), Some(Action::Open(thread)));
        assert_eq!(m.page().name(), "thread");
        m.key(Key::Esc, at(3));
        assert_eq!(m.page().name(), "search", "Esc goes back to the matches");
        m.key(Key::Ctrl('f'), at(4));
        m.key(Key::Esc, at(4));
        assert!(!m.ui.bar.focused, "Esc leaves the bar");
        m.key(Key::Ctrl('f'), at(4));
        assert_eq!((m.ui.bar.focused, m.ui.bar.text()), (true, "/search ".to_owned()), "a draft in the bar stays");
        m.key(Key::Esc, at(4));
        assert_eq!(m.key(Key::Char('q'), at(4)), None, "q keeps the draft");
    }

    #[test]
    fn a_shown_channel_or_thread_marks_its_posts_read_once() {
        let ops: ChannelId = "ops".parse().unwrap();
        let down = ChannelPost::new(ops.clone(), user("bob"), "the site is down");
        let lunch = ChannelPost::new(ops.clone(), user("bob"), "lunch?");
        let on = |text| ChannelPost::on_thread(ops.clone(), down.thread_id.clone(), user("dev-a"), text);
        let mut m = model();
        m.stored(vec![post(1, &down), post(2, &lunch), post(3, &on("looking"))], at(1));
        m.select(nav::Item::Channel(ops.clone()));
        assert_eq!(m.mark_shown(), None, "not before which posts are read is known");
        m.read(Read::ChannelMarkers(Ok(ChannelReadMarkers::default())), at(1));
        assert_eq!(m.mark_shown(), Some(Action::MarkChannel(ops.clone(), Mark::Through(3))));
        assert_eq!(m.mark_shown(), None, "marked here at once");

        m.data.channel_reads = Some(ChannelReadMarkers::default());
        m.pages.push(Page::Thread(thread::Page::new(down.thread_id.clone())));
        assert_eq!(m.mark_shown(), Some(Action::MarkChannel(ops.clone(), Mark::Posts(vec![1, 3]))));
        m.stored(vec![post(4, &on("fixed"))], at(2));
        assert_eq!(m.mark_shown(), Some(Action::MarkChannel(ops.clone(), Mark::Posts(vec![4]))));
        assert_eq!(m.mark_shown(), None);
        m.key(Key::Esc, at(3));
        assert_eq!(m.mark_shown(), Some(Action::MarkChannel(ops.clone(), Mark::Through(4))), "the feed shows #2");
        m.select(nav::Item::Home);
        m.stored(vec![post(5, &lunch)], at(4));
        assert_eq!(m.mark_shown(), None, "only what is shown");
    }

    #[test]
    fn approvals_are_kept_once_until_following_starts_over() {
        let mut m = model();
        let push = request("dev-a", "git push", vec![Verdict::AllowOnce]);
        m.take(live::Event::Approval(Update::Pending(push.clone())), at(0));
        m.take(live::Event::Approval(Update::Pending(push.clone())), at(0));
        assert_eq!(m.data.live.approvals, [push]);
        m.take(live::Event::Following, at(1));
        assert!(m.data.live.approvals.is_empty(), "following again lists them anew");
    }

    #[test]
    fn a_reconnection_refreshes_once() {
        let mut m = model();
        let thread = ThreadId::generate();
        let cached = message(1, &thread, "dev-a", "alice", "cached");
        m.stored(vec![cached.clone()], at(0));
        assert_eq!(m.link(false, at(1)), None);
        assert_eq!(m.data.live.link, Link::Down(at(1)));
        assert_eq!(m.held.of(&Part::Feed), std::slice::from_ref(&cached));
        assert_eq!(m.link(true, at(3)), Some(Action::Refresh));
        assert_eq!(m.link(true, at(4)), None);
        assert_eq!(m.held.of(&Part::Feed), [cached]);
        assert!(m.notice_at(at(4)).is_some_and(|n| n.text.starts_with("reconnected")));
    }

    #[test]
    fn host_link_keeps_the_first_outage_across_unreached_and_down_updates() {
        let mut m = model();
        m.take(live::Event::HubUnanswered, at(1));
        assert_eq!(m.host_link(Link::Unreached(at(2)), at(2)), None);
        assert_eq!(m.data.live.link, Link::Unreached(at(1)));
        assert_eq!(m.host_link(Link::Down(at(3)), at(3)), None);
        assert_eq!(m.data.live.link, Link::Down(at(1)));
        assert_eq!(m.host_link(Link::Unreached(at(4)), at(4)), None);
        assert_eq!(m.host_link(Link::Down(at(2)), at(4)), None);
        assert_eq!(m.host_link(Link::Down(at(5)), at(5)), None);
        assert_eq!(m.data.live.link, Link::Down(at(1)));
        assert_eq!(m.host_link(Link::Connected, at(6)), Some(Action::Refresh));
        assert!(m.notice_at(at(6)).is_some_and(|n| n.text.starts_with("reconnected")));
        assert_eq!(m.host_link(Link::Down(at(8)), at(8)), None);
        assert_eq!(m.host_link(Link::Down(at(7)), at(9)), None);
        assert_eq!(m.data.live.link, Link::Down(at(7)));

        let mut m = model();
        assert_eq!(m.host_link(Link::Unreached(at(4)), at(4)), None);
        assert_eq!(m.host_link(Link::Down(at(2)), at(5)), None);
        assert_eq!(m.data.live.link, Link::Down(at(2)));
    }

    #[test]
    fn only_a_failed_stream_info_request_marks_the_hub_out_of_reach() {
        let unanswered = || anyhow::anyhow!("opening bucket ants_channels").context(crate::live::Unanswered);
        let mut m = model();
        assert_eq!(m.link(true, at(1)), None);
        m.read(Read::Directory(Err(unanswered())), at(2));
        m.read(Read::Marker(Err(unanswered())), at(3));
        m.take(live::Event::Stored(Err(unanswered())), at(3));
        assert_eq!(m.data.live.link, Link::Connected, "auxiliary and batch reads can fail with the hub reachable");
        m.take(live::Event::HubUnanswered, at(3));
        assert_eq!(m.data.live.link, Link::Unreached(at(3)));
        assert!(m.notice_at(at(3)).is_none(), "{:?}", m.notice_at(at(3)));
        assert_eq!(m.link(true, at(4)), None, "the server connected does not bring the hub back");
        let shown = format!("{}", crate::style::link(m.data.live.link, at(9), ""));
        assert!(shown.contains("hub out of reach 6s, retrying"), "{shown}");

        assert!(
            m.take(live::Event::HubReached(Ok(())), at(6)).contains(&Action::Refresh),
            "stream info answered, before reading any messages"
        );
        assert_eq!(m.data.live.link, Link::Connected);
        assert!(m.notice_at(at(6)).is_some_and(|n| n.text.starts_with("hub reached again")));
        assert!(!m.take(live::Event::Stored(Err(unanswered())), at(7)).contains(&Action::Refresh));
        m.read(Read::Directory(Err(anyhow::anyhow!("permissions violation"))), at(8));
        assert!(m.notice_at(at(8)).is_some_and(|n| n.text == "reading the channels: permissions violation"));
        assert_eq!(m.data.live.link, Link::Connected);
        m.read(Read::Directory(Err(anyhow::anyhow!("real timeout while opening a bucket"))), at(9));
        assert!(m.notice_at(at(9)).is_some_and(|n| n.text.contains("real timeout")));
    }

    #[test]
    fn the_humans_channels_are_those_it_is_a_member_of() {
        let mut m = model();
        let channel = |name: &str, members: &[&str]| ChannelEntry {
            channel: name.parse().unwrap(),
            members: members.iter().map(|m| user(m)).collect(),
            messenger: None,
            owner: None,
            description: None,
        };
        let channels = vec![channel("ops", &["alice", "dev-a"]), channel("sales", &["bob"])];
        m.read(Read::Directory(Ok((channels, Humans::default()))), at(0));
        assert_eq!(m.data.channels.iter().map(|c| c.channel.as_str()).collect::<Vec<_>>(), ["ops"]);
        assert!(!m.data.is_human(&user("bob")), "the humans read replace those known");
        assert!(m.data.is_human(&user("alice")), "the model's own human");
    }
}

/// What `ants thread pin`, `unpin`, `archive` and `unarchive` do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Marking {
    Pin,
    Unpin,
    Archive,
    Unarchive,
}
