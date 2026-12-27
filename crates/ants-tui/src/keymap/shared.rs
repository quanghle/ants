//! The names of views in the chat key table.

/// A view whose keys the table holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum View {
    Nav,
    Home,
    Work,
    Channel,
    Team,
    Board,
    Milestones,
    Thread,
    Dm,
    Search,
    Tree,
    Ant,
    AntQueue,
    Memories,
    Mcp,
    Settings,
    Credentials,
    Held,
    Bar,
    Request,
    Pending,
    Typing,
    Start,
}

impl View {
    /// How the help heads the view's keys.
    pub fn title(self) -> &'static str {
        match self {
            Self::Nav => "the nav",
            Self::Home => "home",
            Self::Work => "work, and an ant's threads",
            Self::Channel => "a channel",
            Self::Team => "a team",
            Self::Board => "a task board",
            Self::Milestones => "milestones",
            Self::Thread => "a thread",
            Self::Dm => "a person",
            Self::Search => "a search",
            Self::Tree => "a delegation tree",
            Self::Ant => "an ant",
            Self::AntQueue => "an ant's queue",
            Self::Memories => "an ant's memories",
            Self::Mcp => "an ant's MCP servers",
            Self::Settings => "an ant's settings",
            Self::Credentials => "credentials",
            Self::Held => "held for confirmation",
            Self::Bar => "the command bar",
            Self::Request => "a tool request in full",
            Self::Pending => "a thread's waiting cards",
            Self::Typing => "a conversation, writing",
            Self::Start => "a trail's run to start",
        }
    }
}
