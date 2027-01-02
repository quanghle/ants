//! What the model takes in besides keys: what the live feed read or heard ([`Model::take`]), what the UI read of the
//! inbox, the channels and the reactions ([`Model::read`]), and the connection's state.

use ants_client::entry::Entry;
use ants_proto::{ChannelEntry, ThreadId};
use std::collections::HashSet;

use crate::host::{Changed, Messages, Part};
use chrono::{DateTime, Utc};

use super::{Action, Level, Model, Page};
use crate::command::{self, Tone};
use crate::live;
use crate::reads::Read;
use crate::text::excerpt;
use crate::tools::Update;
use crate::{approvals, held, react, thread};

impl Model {
    /// Apply a host link change, preserving its timestamp and refreshing when it is reachable again.
    pub fn host_link(&mut self, link: crate::Link, now: DateTime<Utc>) -> Option<Action> {
        match link {
            crate::Link::Connected if matches!(self.data.live.link, crate::Link::Unreached(_)) => self.reached(now),
            crate::Link::Connected => self.link(true, now),
            crate::Link::Down(since) => {
                self.data.home_fresh = false;
                let old = match self.data.live.link {
                    crate::Link::Unreached(old) | crate::Link::Down(old) => old,
                    crate::Link::Connected => since,
                };
                self.data.live.link = crate::Link::Down(old.min(since));
                None
            }
            crate::Link::Unreached(since) => {
                self.data.home_fresh = false;
                if self.data.live.link == crate::Link::Connected {
                    self.data.live.link = crate::Link::Unreached(since);
                }
                None
            }
        }
    }

    /// Take in what the live feed read or heard.
    pub fn take(&mut self, event: live::Event, now: DateTime<Utc>) -> Vec<Action> {
        match event {
            live::Event::HubReached(info) => {
                let reached = self.reached(now);
                if let Err(e) = info {
                    self.failed("reading stream info", &e, now);
                }
                return reached.into_iter().collect();
            }
            live::Event::HubUnanswered => self.data.live.unreached(now),
            live::Event::Stored(Ok(entries)) => return self.stored(entries, now),
            live::Event::Stored(Err(e)) => self.failed("reading the stream", &e, now),
            live::Event::Status(event) => {
                self.data.live.status(&event, now);
                self.data.calls.status(&event);
                self.data.trails.status(&event);
            }
            live::Event::Following => self.data.live.approvals_reset(),
            live::Event::Approval(update) => self.approval(update, now),
            live::Event::Decided(outcome) => return self.answered(outcome, now).into_iter().collect(),
            live::Event::FollowEnded(Ok(())) => {}
            live::Event::FollowEnded(Err(e)) => self.failed("following the tool requests", &e, now),
            live::Event::Colony(Ok(snapshot)) => self.data.live.colony(snapshot.entries, snapshot.started),
            live::Event::Colony(Err(e)) => self.failed("reading the colony", &e, now),
            live::Event::History(thread, read) => {
                let opening = self
                    .wanted()
                    .into_iter()
                    .find(|wanted| wanted.part == Part::Thread(thread.clone()))
                    .map(|wanted| wanted.opening);
                return self.history(thread, read, opening, now);
            }
        }
        Vec::new()
    }

    pub fn history(
        &mut self,
        thread: ThreadId,
        read: anyhow::Result<Vec<Entry>>,
        opening: Option<crate::host::Opening>,
        now: DateTime<Utc>,
    ) -> Vec<Action> {
        let part = Part::Thread(thread.clone());
        if self.openings.revoked(&part) || !opening.is_some_and(|opening| self.openings.accepts(&part, opening)) {
            return Vec::new();
        }
        match read {
            Ok(entries) => {
                let through = entries.iter().map(|entry| entry.seq).max().unwrap_or(u64::MAX);
                self.part(Part::Thread(thread.clone()), Messages::Snapshot { from: None, through, entries }, now);
            }
            Err(e) => {
                for page in self.pages_mut::<thread::Page>().filter(|page| page.history.thread == thread) {
                    page.history.loading = false;
                }
                self.failed(&format!("reading thread {thread}"), &e, now);
            }
        }
        if self.open() == Some(&thread) {
            return self.shown_reactions().into_iter().collect();
        }
        Vec::new()
    }

    /// Take the messages read from the stream. Marks read the human's new messages on an open thread, and reads the
    /// reactions to a shown channel's new posts.
    pub fn stored(&mut self, entries: Vec<Entry>, now: DateTime<Utc>) -> Vec<Action> {
        let changed = self.held.change(Part::Feed, Messages::Stored(entries));
        self.stored_entries(changed, &HashSet::new(), now)
    }

    /// Take a shared part's messages, preserving the model's derived state across arrival orders.
    pub fn part(&mut self, part: Part, messages: Messages, now: DateTime<Utc>) -> Vec<Action> {
        match part {
            Part::Feed => match messages {
                Messages::Stored(entries) => self.stored(entries, now),
                Messages::Snapshot { from, through, entries } => {
                    let changed = self.held.change(Part::Feed, Messages::Snapshot { from, through, entries });
                    let rebuilt = self.removed(&Part::Feed, changed.removed.clone());
                    let mut rebuilt = rebuilt;
                    rebuilt.extend(changed.replaced.iter().map(|entry| entry.thread_id.clone()));
                    let timeline =
                        self.held.of(&Part::Feed).into_iter().filter(|entry| entry.kind.on_timeline()).collect();
                    self.tools(timeline);
                    self.stored_entries(changed, &rebuilt, now)
                }
            },
            Part::Thread(thread) => {
                let snapshot = matches!(&messages, Messages::Snapshot { .. });
                let changed = self.held.change(Part::Thread(thread.clone()), messages);
                self.facts_changed(&Part::Thread(thread.clone()), &changed.added, &changed.removed);
                self.removed(&Part::Thread(thread.clone()), changed.removed);
                for entry in changed.replaced {
                    self.data.delegations.add(&entry);
                }
                let mut entries = changed.added;
                entries.sort_by_key(|entry| entry.seq);
                for entry in &entries {
                    self.data.delegations.add(entry);
                }
                self.tools(entries);
                let held = self.held.thread(&thread);
                let timeline = held.iter().filter(|entry| entry.kind.on_timeline()).cloned().collect();
                self.tools(timeline);
                for page in self.pages_mut::<thread::Page>().filter(|page| page.history.thread == thread) {
                    if snapshot {
                        page.history.loading = false;
                        page.history.gone = false;
                        page.history.entries = held.iter().filter(|entry| !entry.kind.on_timeline()).cloned().collect();
                    } else {
                        page.history.stored(held.iter().filter(|entry| !entry.kind.on_timeline()).cloned().collect());
                    }
                }
                Vec::new()
            }
            Part::Channel(channel) => {
                let changed = self.held.change(Part::Channel(channel.clone()), messages);
                self.facts_changed(&Part::Channel(channel.clone()), &changed.added, &changed.removed);
                self.removed(&Part::Channel(channel), changed.removed);
                for entry in &changed.replaced {
                    self.channel_activity(entry);
                }
                for entry in changed.added {
                    self.channel_activity(&entry);
                }
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// Forget a part that the human can no longer read.
    pub fn gone(&mut self, part: &Part) {
        self.openings.gone(part);
        if let Part::Channel(channel) = part {
            for thread in self.data.feeds.threads(channel) {
                self.data.calls.gone(&thread);
                self.data.delegations.gone(&thread);
                self.forget_tools(&thread);
            }
            for page in self.pages.iter_mut() {
                if let Page::Channel(page) = page
                    && page.channel == *channel
                {
                    page.gone = true;
                }
            }
        }
        let removed = self.held.drop(part).removed;
        self.facts_changed(part, &[], &removed);
        self.removed(part, removed);
        if let Part::Thread(thread) = part {
            self.data.calls.gone(thread);
            self.data.delegations.gone(thread);
            self.forget_tools(thread);
            for page in self.pages_mut::<thread::Page>().filter(|page| page.history.thread == *thread) {
                page.history.gone = true;
                page.history.loading = false;
            }
        }
    }

    fn forget_tools(&mut self, thread: &ThreadId) {
        self.tool_seqs.retain(|(on, _, _, _), _| on != thread);
        self.no_replies.retain(|(on, _, _), _| on != thread);
    }

    fn channel_activity(&mut self, entry: &Entry) -> bool {
        let opened = self.data.feeds.add(entry);
        self.data.activity.stored(entry, &self.data.feeds);
        if opened && let Some(channel) = self.data.feeds.channel(&entry.thread_id).cloned() {
            let rows = self
                .held
                .thread(&entry.thread_id)
                .into_iter()
                .filter(|row| self.held.held_in(row, &[Part::Feed, Part::Channel(channel.clone())]))
                .collect::<Vec<_>>();
            for row in rows {
                self.data.activity.stored(&row, &self.data.feeds);
            }
        }
        opened
    }

    fn removed(&mut self, part: &Part, entries: Vec<Entry>) -> HashSet<ThreadId> {
        let mut threads = std::collections::HashSet::new();
        for entry in entries {
            if !self.held.held_by(&entry, part) {
                self.data.calls.remove(&entry);
                self.data.delegations.remove(&entry);
                if let (ants_client::entry::Kind::Tool, Some(tool), Some(ant)) = (entry.kind, &entry.tool, &entry.from)
                {
                    self.tool_seqs.remove(&(entry.thread_id.clone(), ant.clone(), tool.message, tool.call_id.clone()));
                }
                if let (ants_client::entry::Kind::NoReply, Some(end), Some(ant)) =
                    (entry.kind, &entry.no_reply, &entry.from)
                {
                    self.no_replies.remove(&(entry.thread_id.clone(), ant.clone(), end.message));
                }
                for page in self.pages_mut::<thread::Page>().filter(|page| page.history.thread == entry.thread_id) {
                    page.history.entries.retain(|row| row.seq != entry.seq);
                }
            }
            let channel_holds = entry
                .channel
                .as_ref()
                .or_else(|| self.data.feeds.channel(&entry.thread_id))
                .is_some_and(|channel| self.held.held_in(&entry, &[Part::Feed, Part::Channel(channel.clone())]));
            if matches!(part, Part::Feed | Part::Channel(_)) && !channel_holds {
                self.data.feeds.remove(&entry);
                self.data.activity.remove(&entry);
            }
            if matches!(part, Part::Feed) && !entry.kind.on_timeline() {
                threads.insert(entry.thread_id);
            }
        }
        if !threads.is_empty() {
            let me = self.data.me().clone();
            let mut rows = std::collections::HashMap::<ThreadId, Vec<Entry>>::new();
            for row in self.held.of(&Part::Feed) {
                if threads.contains(&row.thread_id) && !row.kind.on_timeline() {
                    rows.entry(row.thread_id.clone()).or_default().push(row);
                }
            }
            for thread in &threads {
                let rows = rows.remove(thread).unwrap_or_default();
                #[cfg(test)]
                {
                    *self.feed_replacements.entry(thread.clone()).or_default() += 1;
                }
                self.data.live.replace(thread, &rows);
                self.data.people.dms.replace(thread, &rows, &me);
            }
        }
        threads
    }

    fn facts_changed(&mut self, part: &Part, added: &[Entry], removed: &[Entry]) {
        let me = self.data.me().clone();
        let touched = removed
            .iter()
            .filter(|row| {
                row.kind == ants_client::entry::Kind::NoReply || (matches!(part, Part::Feed) && !row.kind.on_timeline())
            })
            .map(|row| &row.thread_id)
            .collect::<std::collections::HashSet<_>>();
        for thread in &touched {
            let mut rows = self
                .held
                .of(&Part::Feed)
                .into_iter()
                .filter(|row| {
                    row.thread_id == **thread
                        && (!row.kind.on_timeline() || row.kind == ants_client::entry::Kind::NoReply)
                })
                .collect::<Vec<_>>();
            let ends = self
                .held
                .thread(thread)
                .into_iter()
                .filter(|row| row.kind == ants_client::entry::Kind::NoReply && !rows.iter().any(|held| held == row))
                .collect::<Vec<_>>();
            rows.extend(ends);
            self.data.facts.replace(thread, &rows, &me);
        }
        let rows = added
            .iter()
            .filter(|row| {
                if row.kind == ants_client::entry::Kind::NoReply {
                    return true;
                }
                !row.kind.on_timeline() && self.held.held_in(row, &[Part::Feed])
            })
            .filter(|row| !touched.contains(&row.thread_id))
            .cloned()
            .collect::<Vec<_>>();
        #[cfg(test)]
        if !rows.is_empty() {
            self.fact_batches.push(rows.len());
        }
        self.data.facts.add_many(&rows, &me);
    }

    fn stored_entries(&mut self, changed: Changed, rebuilt: &HashSet<ThreadId>, now: DateTime<Utc>) -> Vec<Action> {
        let mut rebuilt = rebuilt.clone();
        rebuilt.extend(
            changed.replaced.iter().filter(|entry| !entry.kind.on_timeline()).map(|entry| entry.thread_id.clone()),
        );
        let mut facts_removed = changed.removed.clone();
        facts_removed.extend(changed.replaced.iter().cloned());
        self.facts_changed(&Part::Feed, &changed.added, &facts_removed);
        if !rebuilt.is_empty() {
            let me = self.data.me().clone();
            for thread in &rebuilt {
                let rows = self
                    .held
                    .of(&Part::Feed)
                    .into_iter()
                    .filter(|entry| entry.thread_id == *thread && !entry.kind.on_timeline())
                    .collect::<Vec<_>>();
                self.data.live.replace(thread, &rows);
                self.data.people.dms.replace(thread, &rows, &me);
            }
        }
        let replaced = changed.replaced;
        for entry in &replaced {
            self.channel_activity(entry);
            self.data.delegations.add(entry);
        }
        let entries = changed.added;
        let entries = self.tools(entries);
        let mut older = HashSet::new();
        for entry in &entries {
            if !rebuilt.contains(&entry.thread_id)
                && !entry.kind.on_timeline()
                && self.data.live.summary(&entry.thread_id).is_some_and(|summary| entry.seq < summary.last_seq)
            {
                older.insert(entry.thread_id.clone());
            }
        }
        if !older.is_empty() {
            let mut rows = std::collections::HashMap::<ThreadId, Vec<Entry>>::new();
            for row in self.held.of(&Part::Feed) {
                if older.contains(&row.thread_id) && !row.kind.on_timeline() {
                    rows.entry(row.thread_id.clone()).or_default().push(row);
                }
            }
            for thread in &older {
                self.data.live.replace(thread, rows.get(thread).map_or(&[], Vec::as_slice));
            }
        }
        let live: Vec<_> = entries
            .iter()
            .filter(|entry| !rebuilt.contains(&entry.thread_id) && !older.contains(&entry.thread_id))
            .cloned()
            .collect();
        self.data.live.stored(&live, now);
        for entry in &replaced {
            for page in self.pages_mut::<thread::Page>().filter(|page| page.history.thread == entry.thread_id) {
                if let Some(row) = page.history.entries.iter_mut().find(|row| row.seq == entry.seq) {
                    *row = entry.clone();
                }
            }
        }
        let data = &mut self.data;
        let me = data.live.me.clone();
        let mut posted = false;
        for entry in &entries {
            if !rebuilt.contains(&entry.thread_id) {
                data.people.dms.add(entry, &me);
            }
            data.delegations.add(entry);
        }
        for entry in &entries {
            posted |= self.channel_activity(entry);
        }
        let mut actions = Vec::new();
        let mut marked = std::collections::HashSet::new();
        for page in self.pages.iter_mut() {
            let Page::Thread(page) = page else { continue };
            let thread = page.history.thread.clone();
            if entries.iter().any(|e| e.thread_id == thread) {
                if entries.iter().any(|e| e.thread_id == thread && ants_client::inbox::holds(e, &me))
                    && marked.insert(thread.clone())
                {
                    actions.push(Action::MarkRead(thread.clone()));
                }
                let held = self.held.thread(&thread);
                page.history.stored(held.into_iter().filter(|entry| !entry.kind.on_timeline()).collect());
            }
        }
        let shown = match self.page() {
            Page::Channel(_) => posted,
            Page::Thread(page) => entries.iter().any(|e| e.thread_id == page.history.thread),
            _ => false,
        };
        actions.extend(self.shown_reactions().filter(|_| shown));
        actions
    }

    /// Take the tool calls and ends with no reply among `entries` into those of their threads, an end into what its
    /// thread's messages tell too: the other entries.
    pub(super) fn tools(&mut self, entries: Vec<Entry>) -> Vec<Entry> {
        let (tools, entries): (Vec<Entry>, Vec<Entry>) = entries.into_iter().partition(|e| e.kind.on_timeline());
        for tool in &tools {
            if let (ants_client::entry::Kind::Tool, Some(call), Some(ant)) = (tool.kind, &tool.tool, &tool.from) {
                let key = (tool.thread_id.clone(), ant.clone(), call.message, call.call_id.clone());
                if self.tool_seqs.get(&key).is_some_and(|seq| *seq >= tool.seq)
                    && self
                        .data
                        .calls
                        .get(&tool.thread_id)
                        .is_some_and(|calls| calls.has_call(ant, call.message, &call.call_id))
                {
                    continue;
                }
                self.tool_seqs.insert(key, tool.seq);
            }
            if let (ants_client::entry::Kind::NoReply, Some(end), Some(ant)) = (tool.kind, &tool.no_reply, &tool.from) {
                let key = (tool.thread_id.clone(), ant.clone(), end.message);
                if self.no_replies.get(&key).is_some_and(|seq| *seq >= tool.seq)
                    && self.data.calls.get(&tool.thread_id).is_some_and(|calls| calls.has_end(ant, end.message))
                {
                    continue;
                }
                self.no_replies.insert(key, tool.seq);
            }
            self.data.calls.stored(tool);
        }
        entries
    }

    /// Take word from following the tool requests: a settled request keeps its card a while, unless decided here.
    pub(super) fn approval(&mut self, update: Update, now: DateTime<Utc>) {
        self.data.live.approval(&update);
        let held = held::items(&self.data);
        self.data.held.settled(&held);
        if let Update::Resolved(request, state) = update {
            for page in &mut self.pages {
                if let Page::Home(home) = page {
                    home.settled(&request);
                }
            }
            if let Some(asking) = self.asking_mut()
                && !asking.settled(&request, &state)
            {
                self.unask();
                let how = approvals::how(&state, &request.ant);
                self.notify(format!("request {} {how}", crate::tools::qualified(&request)), Level::Info, now);
            }
            if !self.data.settled.decided_here(&request, &state, self.data.me()) {
                self.data.settled.add(request, state, now);
            }
        }
    }

    /// Take the outcome of storing a decision: the line saying so, or why it was not stored, the first decision
    /// winning. A rejection with a note sends the note once stored; refused, the note comes back into the bar, to go as
    /// a reply on the request's thread if wanted.
    pub(super) fn answered(&mut self, outcome: anyhow::Result<String>, now: DateTime<Utc>) -> Option<Action> {
        let Some(asking) = self.asking_mut().filter(|a| a.storing) else {
            self.decided(outcome);
            return None;
        };
        asking.storing = false;
        let note = asking.note.take().map(|note| (note, Box::new(asking.request.clone())));
        if outcome.is_ok() || !asking.full {
            self.unask();
        }
        match (outcome, note) {
            (Ok(line), None) => self.notify(line, Level::Info, now),
            (Err(e), None) => self.notify(format!("{e:#}"), Level::Error, now),
            (Ok(line), Some((note, request))) => {
                self.notify(line, Level::Info, now);
                self.ui.bar.set_status(format!("sending the note to {}…", request.ant), Tone::Busy);
                let job = command::note_job(&request, &note);
                self.ui.bar.sending_note(&note, request);
                return Some(Action::Run(job, note));
            }
            (Err(e), Some((note, request))) => {
                self.notify(format!("{e:#}"), Level::Error, now);
                let why = format!("{e:#}; the note was not sent");
                if !self.ui.bar.is_empty() {
                    self.ui.bar.set_status(why, Tone::Error);
                    return None;
                }
                self.ui.bar.set_status(format!("{why}: Enter sends it to {} as a reply", request.ant), Tone::Error);
                self.ui.bar.set_text(&note);
                self.ui.bar.noting = Some(command::Note::Reply(request));
                self.ui.bar.focused = true;
            }
        }
        None
    }

    /// Take what the UI read besides the live feed.
    pub fn read(&mut self, read: Read, now: DateTime<Utc>) {
        let data = &mut self.data;
        match read {
            Read::Marker(Ok(marker)) => data.marker = Some(marker),
            Read::Marker(Err(e)) => self.failed("reading what was read", &e, now),
            Read::ChannelMarkers(Ok(markers)) | Read::ChannelMarked(_, Ok(markers)) => {
                data.channel_reads = Some(markers);
            }
            Read::ChannelMarkers(Err(e)) => self.failed("reading which channel posts were read", &e, now),
            Read::ChannelMarked(channel, Err(e)) => {
                self.notify(format!("marking #{channel} read: {e:#}"), Level::Error, now);
            }
            Read::Directory(Ok((channels, humans))) => {
                let me = data.me().clone();
                let channels: Vec<ChannelEntry> = channels.into_iter().filter(|c| c.members.contains(&me)).collect();
                data.activity.directory(&data.channels, &channels, now);
                data.channels = channels;
                data.humans = Some(humans);
            }
            Read::Directory(Err(e)) => self.failed("reading the channels", &e, now),
            Read::Teams(Ok(teams)) => data.teams = teams,
            Read::Teams(Err(e)) => self.failed("reading the teams", &e, now),
            Read::Boards(mut boards) => {
                for changes in std::mem::take(&mut data.board_changes) {
                    changes.apply(&mut boards);
                }
                boards.refresh_nav();
                data.boards = Some(boards);
            }
            Read::BoardChanges(changes) => {
                if let Some(boards) = &mut data.boards {
                    changes.apply(boards);
                    boards.refresh_nav();
                } else {
                    data.board_changes.push(changes);
                }
            }
            Read::BoardsFailed(e) => self.failed("reading the task boards", &e, now),
            Read::Levels(levels) => data.channel_levels = levels,
            Read::Marks(marks) => {
                if self.data.live.marks != marks {
                    self.data.live.marks = marks;
                    self.data.live.reorder(now);
                }
            }
            Read::Reminders(mut reminders) => {
                self.data.cards.snoozed = std::mem::take(&mut reminders.snoozed);
                self.data.cards.reminders = reminders;
            }
            Read::Done(done) => {
                self.data.cards.done.insert(done.thread_id.clone(), done);
            }
            Read::Undone(thread) => {
                self.data.cards.done.remove(&thread);
            }
            Read::Title(thread, title) => {
                self.data.cards.titles.insert(thread, title);
            }
            Read::Untitled(thread) => {
                self.data.cards.titles.remove(&thread);
            }
            Read::Marked(_, Ok(())) | Read::OpenMarked(_, Ok(())) => {}
            Read::Unmarked(thread, Ok(())) => {
                let line = format!("thread {} marked unread", excerpt(&self.data.title(&thread), 40));
                self.notify(line, Level::Info, now);
            }
            Read::Unmarked(thread, Err(e)) => {
                self.notify(format!("marking thread {thread} unread: {e:#}"), Level::Error, now);
            }
            Read::Marked(thread, Err(e)) | Read::OpenMarked(thread, Err(e)) => {
                self.notify(format!("marking thread {thread} read: {e:#}"), Level::Error, now);
            }
            Read::Reactions(watched, reactions) => {
                data.activity.reactions(&watched, &reactions, &data.feeds, now);
                data.reactions = reactions;
            }
            Read::Reacted(message, reaction, remove, Ok(changed)) => {
                self.notify(react::done_line(message, &reaction, remove, changed), Level::Info, now);
            }
            Read::Reacted(message, reaction, _, Err(e)) => {
                self.notify(format!("reacting {reaction} to message {message}: {e:#}"), Level::Error, now);
            }
        }
    }

    /// Look at `now` at the states of the threads of the human's channels, for their activity.
    pub fn look(&mut self, now: DateTime<Utc>) {
        let mut activity = std::mem::take(&mut self.data.activity);
        activity.look(&self.data, now);
        self.data.activity = activity;
    }

    /// Take the connection's state at `now`: once it is back, what was missed meanwhile is read again.
    pub fn link(&mut self, connected: bool, now: DateTime<Utc>) -> Option<Action> {
        if !self.data.live.link(connected, now) {
            return None;
        }
        self.notify("reconnected: reading what changed meanwhile", Level::Info, now);
        Some(Action::Refresh)
    }

    /// Take a read the hub's JetStream answered at `now`: once it is back in reach, what was missed meanwhile is read
    /// again.
    pub(super) fn reached(&mut self, now: DateTime<Utc>) -> Option<Action> {
        if !self.data.live.reached() {
            return None;
        }
        self.notify("hub reached again: reading what changed meanwhile", Level::Info, now);
        Some(Action::Refresh)
    }

    /// Tell that `what` failed with `e` at `now`, excluding unanswered reads retried on their own.
    pub(crate) fn failed(&mut self, what: &str, e: &anyhow::Error, now: DateTime<Utc>) {
        if let Some(text) = live::read_error(what, e) {
            self.notify(text, Level::Error, now);
        }
    }
}
