//! Native watched view reads.
use super::acts::{self, Acts};
use super::model::Model;
use super::search::Searches;
use super::{ant_io as ant_native, tree_io as tree_native};
use super::{cards, catchup, credentials, faces, held, images, mcp, memories, milestones, people, settings, steps};
use ants_proto::AttachmentHandle;
pub use ants_tui::watched::ViewEvent;
use ratatui_image::protocol::Protocol;
async fn next_image(images: Option<&mut images::Io>) -> (AttachmentHandle, Option<Protocol>) {
    match images {
        Some(images) => images.next().await,
        None => std::future::pending().await,
    }
}
pub struct Watched {
    /// The done states, snoozes and reminders changed, and the open thread's state.
    pub acts: Acts,
    pub people: people::Io,
    pub searches: Searches,
    pub trees: tree_native::Io,
    /// The reads of the runs reporting on the thread shown.
    pub steps: steps::Io,
    /// The reads of the shown ant's queue and move.
    pub ants: ant_native::Io,
    /// The reads of the shown ant's memories.
    pub memories: memories::Io,
    /// The reads and sign-ins of the shown ant's MCP servers.
    pub mcp: mcp::Io,
    /// The reads of the shown ant's settings and orders, and the orders sent.
    pub settings: settings::Io,
    /// The credentials asked for, where the bus's account key is.
    pub credentials: credentials::Io,
    /// The admin orders of the human's assistant held for its consent.
    pub held: held::Io,
    pub cards: cards::Io,
    pub summaries: catchup::Io,
    /// The milestone reads, reading nothing on a bus whose credentials may not ask the keeper for them.
    pub milestones: milestones::io::Io,
    /// The images drawn, with `[cli]` `inline_images` on.
    pub images: Option<images::Io>,
    /// The reads of the ants' identity records, for their avatars.
    pub looks: faces::Io,
}

impl Watched {
    /// Follow what the views of `model` show: the open thread's state and the steps of the runs reporting there, the
    /// delegation tree's links and spend, the ant's queue, move, memories, MCP servers and settings, the images.
    pub fn watch(&mut self, model: &mut Model) {
        self.acts.watch(model.open().cloned());
        self.trees.watch(model.tree_wanted());
        self.steps.watch(model.steps_wanted());
        self.ants.watch(model.ant_wanted());
        self.memories.watch(model.memories_wanted());
        self.mcp.watch(model.mcp_wanted());
        let (shown, unread) = model.settings_wanted().unzip();
        self.settings.watch(shown, unread.unwrap_or(false));
        self.milestones.watch(model.milestones_wanted());
        if let Some(images) = &mut self.images {
            let wanted = images::wanted(model);
            images.want(&wanted);
            model.data.images.retain(&wanted);
        }
    }

    /// Wait for word from any of the sources. Cancel-safe, as each source's is.
    pub async fn next(&mut self) -> ViewEvent {
        tokio::select! {
            acted = self.acts.next() => {
                if matches!(acted, acts::Acted::Changed(..)) {
                    // Home shows done states and snoozes: read them back at once.
                    self.cards.refresh();
                }
                ViewEvent::Acted(acted)
            }
            event = self.people.next() => ViewEvent::People(event),
            found = self.searches.next() => ViewEvent::Found(found),
            read = self.cards.next() => ViewEvent::Cards(read),
            summarised = self.summaries.next() => ViewEvent::Summarised(summarised),
            event = self.trees.next() => ViewEvent::Tree(event),
            read = self.steps.next() => ViewEvent::Steps(read),
            event = self.ants.next() => ViewEvent::Ant(event),
            event = self.memories.next() => ViewEvent::Memories(event),
            event = self.mcp.next() => ViewEvent::Mcp(event),
            event = self.settings.next() => ViewEvent::Settings(event),
            event = self.credentials.next() => ViewEvent::Credentials(event),
            event = self.held.next() => ViewEvent::Held(event),
            identities = self.looks.next() => ViewEvent::Looks(identities),
            read = self.milestones.next() => ViewEvent::Milestones(read),
            (handle, image) = next_image(self.images.as_mut()) => ViewEvent::Image(handle, image),
        }
    }

    /// Read again what may have missed changes.
    pub fn refresh(&mut self) {
        self.acts.refresh();
        self.people.refresh();
        self.trees.refresh();
        self.steps.refresh();
        self.ants.refresh();
        self.credentials.refresh();
        self.held.refresh();
        self.cards.refresh();
        self.looks.refresh();
        self.milestones.refresh();
    }

    /// Have the images drawn again, after the terminal was handed over.
    pub fn redraw_images(&mut self, model: &mut Model) {
        if let Some(images) = &mut self.images {
            images.reset();
            model.data.images.clear();
        }
    }
}
