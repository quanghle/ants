//! What the views are read from besides the live feed, the inbox and channel reads and the bar's jobs: each source
//! told what the views show (`Watched::watch`), heard from in turn (`Watched::next`), and what it brought taken
//! in by the model ([`Model::view_event`]).

use ants_client::entry::Entry;
use ants_proto::{AttachmentHandle, ThreadId, UserId};
use chrono::{DateTime, Utc};
use ratatui_image::protocol::Protocol;

use super::acts::Acted;
use super::model::{Action, Level, Model, Page};
use super::search::{self};
use super::{ant, cards, catchup, credentials, held, mcp, memories, milestones, people, settings, steps, thread, tree};
use crate::avatars::Identities;
use crate::text::excerpt;

/// What a source of the views brought.
pub enum ViewEvent {
    Acted(Acted),
    People(people::Event),
    Found(search::Found),
    Cards(cards::Read),
    Summarised(catchup::Summarised),
    Tree(tree::Event),
    Steps(steps::Event),
    Ant(ant::Event),
    Memories(memories::Event),
    Mcp(mcp::Event),
    Settings(settings::Event),
    Credentials(credentials::Event),
    Held(held::Event),
    /// Tool decisions are updates; the separate read carries only orders.
    HeldBatch(Vec<crate::tools::Update>, Result<Vec<ants_proto::AdminOrder>, String>),
    Looks(Identities),
    Milestones(milestones::io::Event),
    MilestoneBatch(Vec<milestones::io::Event>),
    Image(AttachmentHandle, Option<Protocol>),
}

impl Model {
    /// Take in what a source of the views brought: the actions it calls for.
    pub fn view_event(&mut self, event: ViewEvent, now: DateTime<Utc>) -> Vec<Action> {
        match event {
            ViewEvent::Acted(acted) => self.acts_event(acted, now),
            ViewEvent::People(event) => self.people_event(event, now),
            ViewEvent::Found(found) => self.search_event(found),
            ViewEvent::Cards(read) => {
                self.cards_event(read, now);
                // TL;DRs ahead of time follow what was read.
                return self.ahead(now).into_iter().collect();
            }
            ViewEvent::Summarised(summarised) => {
                self.summary_event(summarised, now);
                return self.ahead(now).into_iter().collect();
            }
            ViewEvent::Tree(event) => self.tree_event(event, now),
            ViewEvent::Steps(read) => self.steps_event(read, now),
            ViewEvent::Ant(event) => self.ant_event(event),
            ViewEvent::Memories(event) => self.memories_event(event),
            ViewEvent::Mcp(event) => self.mcp_event(event),
            ViewEvent::Settings(event) => self.settings_event(event),
            ViewEvent::Credentials(event) => self.credentials_event(event, now),
            ViewEvent::Held(event) => self.held_event(event, now),
            ViewEvent::HeldBatch(updates, held) => {
                for update in updates {
                    self.take(crate::live::Event::Approval(update), now);
                }
                self.held_event(held::Event::Read(held), now);
            }
            ViewEvent::Looks(identities) => self.data.looks.set(identities),
            ViewEvent::Milestones(read) => self.milestones_event(read),
            ViewEvent::MilestoneBatch(reads) => {
                for read in reads {
                    self.milestones_event(read);
                }
            }
            ViewEvent::Image(handle, image) => self.data.images.insert(handle, image),
        }
        Vec::new()
    }

    /// The root of the delegation tree shown, and the threads known of it, for its links and spend to be read.
    pub fn tree_wanted(&self) -> Option<(ThreadId, Vec<ThreadId>)> {
        let Page::Tree(page) = self.page() else { return None };
        Some((page.root.clone(), self.data.delegations.threads(&page.root)))
    }

    /// The thread shown and the ants known on it, for the runs they conduct reporting there to be read.
    pub fn steps_wanted(&self) -> Option<steps::Shown> {
        let Page::Thread(page) = self.page() else { return None };
        let thread = &page.history.thread;
        let data = &self.data;
        let summary = data.live.summary(thread).into_iter().flat_map(|s| &s.users);
        let senders = page.history.entries.iter().filter_map(|e| e.from.as_ref());
        let conductors = data.trails.steps(thread).iter().map(|s| &s.conductor);
        let conductors = conductors.chain(data.trails.runs(thread).iter().map(|r| &r.conductor));
        let mut ants: Vec<UserId> =
            summary.chain(senders).chain(conductors).filter(|u| !data.is_human(u)).cloned().collect();
        ants.sort();
        ants.dedup();
        Some(steps::Shown { thread: thread.clone(), ants, heard: data.trails.heard(thread) })
    }

    /// The ant shown, for its queue and move to be read.
    pub fn ant_wanted(&self) -> Option<UserId> {
        let Page::Ant(page) = self.page() else { return None };
        Some(page.ant.clone())
    }

    /// The ant whose memories the view wants read, and at which asking: the shown ant's, on its memories pane.
    pub fn memories_wanted(&self) -> Option<(UserId, u32)> {
        let Page::Ant(page) = self.page() else { return None };
        (page.pane == ant::Pane::Memories).then(|| (page.ant.clone(), page.memories.asked))
    }

    /// What the view wants of an ant's MCP servers: the shown ant's, on its MCP pane.
    pub fn mcp_wanted(&self) -> Option<mcp::Wanted> {
        let Page::Ant(page) = self.page() else { return None };
        (page.pane == ant::Pane::Mcp).then(|| mcp::Wanted {
            ant: page.ant.clone(),
            asked: page.mcp.asked,
            sign: page.mcp.sign_wanted(),
        })
    }

    /// The ant whose settings pane shows, and whether its settings are to be read.
    pub fn settings_wanted(&self) -> Option<(UserId, bool)> {
        let Page::Ant(page) = self.page() else { return None };
        (page.pane == ant::Pane::Settings).then(|| (page.ant.clone(), page.settings.reading.is_none()))
    }

    /// What the milestones' view wants read besides the list: the milestone and task of the pane shown, if it shows.
    pub fn milestones_wanted(&self) -> milestones::io::Wanted {
        let Page::Milestones(page) = self.page() else { return milestones::io::Wanted::default() };
        page.wanted()
    }

    /// Take what a milestone read brought. A read that got no answer before any did leaves the view unlisted.
    pub fn milestones_event(&mut self, read: milestones::io::Event) {
        match (&mut self.data.milestones, read) {
            (None, milestones::io::Event(op, Err(e))) => tracing::debug!(?op, "reading the milestones: {e}"),
            (shown, read) => shown.get_or_insert_default().read(read),
        }
    }

    /// Take what was done to or read of the open thread besides its messages.
    pub fn acts_event(&mut self, acted: Acted, now: DateTime<Utc>) {
        match acted {
            Acted::About(thread, Ok(about)) => {
                if self.data.live.marks != about.marks {
                    self.data.live.marks.clone_from(&about.marks);
                    self.data.live.reorder(now);
                }
                match &about.done {
                    Some(done) => self.data.cards.done.insert(thread.clone(), done.clone()),
                    None => self.data.cards.done.remove(&thread),
                };
                for page in self.pages_mut::<thread::Page>().filter(|page| page.history.thread == thread) {
                    page.about = Some(about.clone());
                }
            }
            Acted::About(thread, Err(e)) => tracing::debug!(%thread, "reading the thread's marks: {e:#}"),
            Acted::Changed(thread, change, Ok(changed)) => {
                let line = format!("thread {} {}", excerpt(&self.data.title(&thread), 40), change.done_line(changed));
                self.notify(line, Level::Info, now);
            }
            Acted::Changed(thread, _, Err(e)) => {
                self.notify(format!("changing thread {thread}: {e:#}"), Level::Error, now);
            }
        }
    }

    /// Take what was read of the other humans.
    pub fn people_event(&mut self, event: people::Event, now: DateTime<Utc>) {
        let people::Event::Online(read) = event;
        if let Some(text) = self.data.people.read(read) {
            self.notify(text, Level::Error, now);
        }
    }

    /// Take the matches of the search run last.
    pub fn search_event(&mut self, found: anyhow::Result<(Vec<Entry>, usize)>) {
        if let Some(page) = self.pages_mut::<search::Page>().rfind(|page| page.found.is_none()) {
            page.found(found);
        }
    }

    /// Take what was read of the threads besides their messages.
    pub fn cards_event(&mut self, read: cards::Read, now: DateTime<Utc>) {
        if let Some(failed) = self.data.cards.take(read) {
            self.notify(failed, Level::Error, now);
        }
    }

    /// Take in what the delegation trees' reads and cancels brought.
    pub fn tree_event(&mut self, event: tree::Event, now: DateTime<Utc>) {
        match event {
            tree::Event::Read(root, links, spend) => {
                for page in self.pages_mut::<tree::Page>().filter(|page| page.root == root) {
                    if let Some(links) = &links {
                        page.links.clone_from(links);
                    }
                    if spend.is_some() {
                        page.spend.clone_from(&spend);
                    }
                }
            }
            tree::Event::Cancelled(outcomes) => {
                let (text, level) = tree::notice(&outcomes);
                self.notify(text, level, now);
            }
        }
    }

    /// Take the runs reporting on a thread and their steps, as read.
    pub fn steps_event(&mut self, steps::Event(thread, read): steps::Event, now: DateTime<Utc>) {
        match read {
            Ok(read) => read.into_iter().for_each(|(on, runs)| self.data.trails.read(&on, runs, now)),
            Err(e) => tracing::debug!(%thread, "reading the runs reporting on the thread: {e:#}"),
        }
    }

    /// Take in what a read of an ant's queue or move brought.
    pub fn ant_event(&mut self, event: ant::Event) {
        for page in self.pages_mut::<ant::Page>().filter(|page| page.ant == *event.ant()) {
            page.take(&event);
        }
    }

    /// Take in what a read of an ant's memories brought.
    pub fn memories_event(&mut self, memories::Event(ant, asked, read): memories::Event) {
        for page in self.pages_mut::<ant::Page>().filter(|page| page.ant == ant) {
            page.memories.read(&ant, asked, &read);
        }
    }

    /// Take in what an order about an ant's MCP servers brought.
    pub fn mcp_event(&mut self, event: mcp::Event) {
        for page in self.pages_mut::<ant::Page>() {
            match &event {
                mcp::Event::Read(ant, asked, read) if *ant == page.ant => page.mcp.read(*asked, read),
                mcp::Event::Signed(ant, sign, signed) if *ant == page.ant => page.mcp.signed(*sign, signed),
                _ => {}
            }
        }
    }

    /// Take in what a read of an ant's settings or orders, or an order changing them, brought.
    pub fn settings_event(&mut self, event: settings::Event) {
        if let Some(page) = self.pages_mut::<ant::Page>().rfind(|page| event.ant() == &page.ant) {
            page.settings.take(event);
        }
    }

    /// Take in what a gathering of the credentials asked for, or an answer to one, brought.
    pub fn credentials_event(&mut self, event: credentials::Event, now: DateTime<Utc>) {
        match self.data.credentials.take(event, now) {
            Some(Ok(done)) => self.notify(done, Level::Info, now),
            Some(Err(e)) => self.notify(e, Level::Error, now),
            None => {}
        }
    }

    /// Take in what a gathering of the held admin orders, or an answer to one or to a held decision, brought.
    pub fn held_event(&mut self, event: held::Event, now: DateTime<Utc>) {
        let done = self.data.held.take(event, now);
        let held = held::items(&self.data);
        self.data.held.settled(&held);
        match done {
            Some(Ok(done)) => self.notify(done, Level::Info, now),
            Some(Err(e)) => self.notify(e, Level::Error, now),
            None => {}
        }
    }
}
