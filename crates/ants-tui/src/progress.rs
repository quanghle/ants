//! The pure progress state of ants on a thread.
use ants_proto::{State, StatusEvent, StatusUpdate, UserId, Uuid, WakeCapacityHold};

/// Where an ant stands on the thread, as far as its updates tell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stand {
    /// Nothing heard yet.
    Waiting,
    /// No daemon serves the ant now, as the colony tells.
    Unserved,
    /// The message sent waits on the thread behind this many others.
    Queued(usize),
    /// The handled message waits for a harness, for the pool's reason when known.
    HarnessWait(Option<WakeCapacityHold>),
    Working,
    Thinking,
    Writing,
    Tool {
        id: String,
        title: String,
    },
    /// A tool request waits for a decision: its id, when the daemon tells it.
    Approval(Option<Uuid>),
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct View {
    ant: UserId,
    stand: Stand,
    /// The harness is signed out: the thread's messages wait for a sign-in.
    signed_out: bool,
}

/// What the status line shows: each ant heard from on the thread, until it goes idle.
#[derive(Debug, Default)]
pub struct Status {
    /// The messages sent, whose queue positions count.
    mine: Vec<Uuid>,
    ants: Vec<View>,
}

impl Status {
    pub fn new(mine: Vec<Uuid>) -> Self {
        Self { mine, ants: Vec::new() }
    }

    /// The ants at work on the thread now: those heard working, thinking, writing, calling a tool or waiting for a
    /// tool's approval.
    pub fn busy(&self) -> impl Iterator<Item = &UserId> {
        self.ants
            .iter()
            .filter(|v| {
                matches!(
                    v.stand,
                    Stand::Working | Stand::Thinking | Stand::Writing | Stand::Tool { .. } | Stand::Approval(_)
                )
            })
            .map(|v| &v.ant)
    }

    /// The ants running a tool call on the thread now, each with the call's title.
    pub fn tools(&self) -> impl Iterator<Item = (&UserId, &str)> {
        self.ants.iter().filter_map(|v| match &v.stand {
            Stand::Tool { title, .. } => Some((&v.ant, title.as_str())),
            _ => None,
        })
    }

    /// Start with `ant` standing at `stand`, before any update.
    #[must_use]
    pub fn with(mut self, ant: UserId, stand: Stand) -> Self {
        self.ants.push(View { ant, stand, signed_out: false });
        self
    }

    pub fn apply(&mut self, event: &StatusEvent) {
        // A step or leg of a trail run tells nothing of where its conductor stands: `ants chat`'s thread view lists
        // the steps.
        if let StatusUpdate::Step { .. }
        | StatusUpdate::Phase { .. }
        | StatusUpdate::Leg { .. }
        | StatusUpdate::Navigation { .. }
        | StatusUpdate::RunEnded { .. }
        | StatusUpdate::OrderSettled { .. }
        | StatusUpdate::TeamChanged { .. } = event.update
        {
            return;
        }
        let at = match self.ants.iter().position(|v| v.ant == event.ant) {
            Some(at) => at,
            // An update that tells no stand leaves an ant not held so: a message's turn, a plan or an escalation
            // after its prompt ended would keep it on the line until another prompt.
            None if !self.sets_stand(&event.update) => return,
            None => {
                self.ants.push(View { ant: event.ant.clone(), stand: Stand::Waiting, signed_out: false });
                self.ants.len() - 1
            }
        };
        let view = &mut self.ants[at];
        if let StatusUpdate::Queued { message, ahead } = &event.update {
            if self.mine.contains(message) {
                view.stand = if *ahead == 0 { Stand::Waiting } else { Stand::Queued(*ahead) };
            }
            return;
        }
        if let StatusUpdate::HarnessWait { message, hold } = &event.update {
            if self.mine.is_empty() || self.mine.contains(message) {
                view.stand = Stand::HarnessWait(*hold);
            }
            return;
        }
        if let StatusUpdate::State { state } = &event.update {
            view.signed_out = *state == State::SignedOut;
        }
        // Until its turn comes, what happens on the thread is about the messages before it.
        if let Stand::Queued(_) = view.stand {
            return;
        }
        let stand = match &event.update {
            StatusUpdate::State { state } => match state {
                State::Working => Stand::Working,
                State::WaitingApproval if matches!(view.stand, Stand::Approval(_)) => return,
                State::WaitingApproval => Stand::Approval(None),
                State::Failed => Stand::Failed,
                State::SignedOut => return,
                State::Idle => {
                    self.ants.remove(at);
                    return;
                }
            },
            StatusUpdate::Approval { request_id } => Stand::Approval(Some(*request_id)),
            StatusUpdate::Message { .. } => Stand::Writing,
            StatusUpdate::Thought { .. } => Stand::Thinking,
            StatusUpdate::Tool { id, title, tool_kind, status, .. } => {
                let done = ants_proto::call_ended(status.as_deref());
                match &view.stand {
                    Stand::Tool { id: current, .. } if current == id && done => Stand::Working,
                    _ if done => return,
                    Stand::Tool { id: current, title: was } if current == id => {
                        Stand::Tool { id: id.clone(), title: title.as_deref().map_or_else(|| was.clone(), one_line) }
                    }
                    _ => Stand::Tool {
                        id: id.clone(),
                        title: title.as_deref().or(tool_kind.as_deref()).map_or_else(|| "a tool".to_owned(), one_line),
                    },
                }
            }
            StatusUpdate::Plan { .. }
            | StatusUpdate::Queued { .. }
            | StatusUpdate::HarnessWait { .. }
            | StatusUpdate::Escalated { .. }
            | StatusUpdate::Asked { .. }
            | StatusUpdate::Decided { .. }
            | StatusUpdate::Step { .. }
            | StatusUpdate::Phase { .. }
            | StatusUpdate::Leg { .. }
            | StatusUpdate::Navigation { .. }
            | StatusUpdate::RunEnded { .. }
            | StatusUpdate::OrderSettled { .. }
            | StatusUpdate::TeamChanged { .. } => return,
        };
        view.stand = stand;
    }

    /// Whether `update` tells where an ant stands, so that an ant not held yet is to show.
    fn sets_stand(&self, update: &StatusUpdate) -> bool {
        match update {
            // A signed-out harness is told for a message held until it is signed in again.
            StatusUpdate::State { state } => *state != State::Idle,
            StatusUpdate::Queued { message, .. } => self.mine.contains(message),
            StatusUpdate::HarnessWait { message, .. } => self.mine.is_empty() || self.mine.contains(message),
            StatusUpdate::Approval { .. }
            | StatusUpdate::Message { .. }
            | StatusUpdate::Thought { .. }
            | StatusUpdate::Tool { .. } => true,
            StatusUpdate::Plan { .. }
            | StatusUpdate::Escalated { .. }
            | StatusUpdate::Asked { .. }
            | StatusUpdate::Decided { .. }
            | StatusUpdate::Step { .. }
            | StatusUpdate::Phase { .. }
            | StatusUpdate::Leg { .. }
            | StatusUpdate::Navigation { .. }
            | StatusUpdate::RunEnded { .. }
            | StatusUpdate::OrderSettled { .. }
            | StatusUpdate::TeamChanged { .. } => false,
        }
    }

    /// Where `ant` stands on the thread, and whether its harness is signed out, if it was heard from.
    pub fn stand(&self, ant: &UserId) -> Option<(&Stand, bool)> {
        self.ants.iter().find(|v| v.ant == *ant).map(|v| (&v.stand, v.signed_out))
    }

    /// Where `ant` stands, as the line tells it after the ant's name; None when it is not shown.
    pub fn of(&self, ant: &UserId) -> Option<String> {
        let view = self.ants.iter().find(|v| v.ant == *ant)?;
        let line = describe(view);
        Some(line.strip_prefix(&format!("{ant}: ")).map_or_else(|| line.clone(), str::to_owned))
    }

    /// The line, cut to `width` characters; empty when no ant is to show.
    pub fn line(&self, width: usize) -> String {
        let line = self.ants.iter().map(describe).collect::<Vec<_>>().join(" | ");
        if line.chars().count() <= width {
            return line;
        }
        let mut cut: String = line.chars().take(width.saturating_sub(1)).collect();
        cut.push('…');
        cut
    }
}

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn describe(view: &View) -> String {
    let ant = &view.ant;
    let stand = match &view.stand {
        Stand::Waiting => "waiting".to_owned(),
        Stand::Unserved => "not served: the message waits for a daemon".to_owned(),
        Stand::Queued(ahead) => format!("queued behind {ahead}"),
        Stand::HarnessWait(None) => "waiting for a harness".to_owned(),
        Stand::HarnessWait(Some(WakeCapacityHold::PoolAtCapacity)) => {
            "waiting for a harness: pool at capacity".to_owned()
        }
        Stand::HarnessWait(Some(WakeCapacityHold::WatchedBackground)) => {
            "waiting for a harness: watched background work holds a slot".to_owned()
        }
        Stand::HarnessWait(Some(WakeCapacityHold::SpendCap)) => {
            "waiting for a harness: daily spend cap (resets at 00:00 UTC)".to_owned()
        }
        Stand::Working => "working".to_owned(),
        Stand::Thinking => "thinking".to_owned(),
        Stand::Writing => "writing".to_owned(),
        Stand::Tool { title, .. } => format!("running {title}"),
        Stand::Approval(Some(id)) => {
            let short = &id.simple().to_string()[..8];
            format!("waiting for approval: ants tools approve {ant}/{short} (or reject)")
        }
        Stand::Approval(None) => "waiting for approval: `ants tools list` shows the request".to_owned(),
        Stand::Failed => "attempt failed, may be retried".to_owned(),
    };
    match (view.signed_out, &view.stand) {
        (true, Stand::Queued(_)) => format!("{ant}: harness signed out, {stand}"),
        (true, _) => format!("{ant}: harness signed out: the messages wait for a sign-in (see `ants colony`)"),
        (false, _) => format!("{ant}: {stand}"),
    }
}
