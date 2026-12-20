//! The kinds of a daemon's notice ([`NoticeKind`]) and the rules following from a kind.

use serde::{Deserialize, Serialize};

#[cfg(doc)]
use super::Envelope;

/// What a daemon's notice ([`Envelope::notice`]) tells of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NoticeKind {
    /// The ant's spend passed the warning share of a cap.
    Spend,
    /// The ant's harness is signed out: messages wait, or go to its fallbacks.
    SignedOut,
    /// The ant's harness is out of quota: messages wait, or go to its fallbacks.
    Quota,
    /// The ant's harness keeps failing to start.
    Failing,
    /// Every fallback of the ant turns messages away while its own harness cannot serve.
    NoFallback,
    /// The ant gave up on a message or post after its deliveries.
    GaveUp,
    /// A message was withdrawn from the ant's queue before it answered it.
    Withdrawn,
    /// A thread's session expired and its git worktree was removed, its branch kept.
    Expired,
    /// Messages the ant sent wait for an ant no daemon serves.
    Unserved,
    /// A human's assistant acted for the human.
    Assistant,
    /// Another human decided a tool request, or answered an escalation, in place of the one it reached.
    InPlace,
    /// A tool request an ant of the chain was asked to decide expired unanswered.
    RequestExpired,
    /// A tool request an ant of the chain was asked to decide was settled by the cancellation of the prompt that
    /// asked.
    RequestCancelled,
    /// A later message steered the prompt answering a message, so the answer goes to that one.
    Steered,
    /// An MCP server the ant's harness signs in to as its sessions open needs a browser sign-in, or failed to sign
    /// in: the ant answers without the server meanwhile.
    McpSignIn,
    /// A run the ant started with `run_trail` while answering a trail step ended or stopped: the notice, on the step's
    /// thread to its conductor, tells what the runs started answering the step spent ([`Envelope::trail_spent`]).
    RunSpent,
    /// The provider says the ant's model is not available: messages wait, spending no attempts, until it answers.
    /// Sent when the hold starts, and once more, carrying an escalation, if it outlasts its limit.
    ModelUnavailable,
    /// The ant answering a trail step asks the step's run to change its route with change_route, or tells it of a run it
    /// started answering the step with run_trail, a detour: the notice, on the step's thread to its conductor, carries
    /// the change ([`Envelope::route_change`]).
    RouteChange,
    /// A run's navigator, another ant than its conductor, answers the run waiting on it with navigate: the notice, on
    /// the run's thread to its conductor, carries the answer ([`Envelope::navigate`]).
    Navigate,
    /// The ant turned a trail step away unanswered: it reached a spending cap, or the step's thread has no turns left.
    /// The notice, on the step's thread to its conductor ([`Envelope::step_notice`]), fails the step's call.
    Unanswered,
    /// The ant answering a trail step asked a human with ask_human: the notice, on the step's thread to its conductor
    /// ([`Envelope::step_notice`]), tells that the step waits on the human, the ant's answer after the human's
    /// answering it.
    Asked,
    /// A prompt of the ant showed no progress for a while, or went on after it was reported: told to the human whose
    /// thread it runs on, or to whoever the report reached.
    Stalled,
    /// A task of a board was assigned to the human and is ready: the human's step, which no ant's queue takes
    /// ([`NoticeKind::is_task`]).
    TaskAssigned,
    /// An attempt is waiting for a reply or input from the human, on this thread.
    TaskWaiting,
    /// A task stalled past its clock and no lead acted on it: it climbed the team forest to the board's owner.
    TaskStalled,
    /// A board the human owns has fewer ready tasks than idle members.
    BoardEmpty,
    /// The git worktree of the thread keeps failing to be made: its message waits, spending no attempts, and is tried
    /// again.
    Worktree,
}

impl NoticeKind {
    /// Its name on the wire, as serde writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spend => "spend",
            Self::SignedOut => "signed_out",
            Self::Quota => "quota",
            Self::Failing => "failing",
            Self::NoFallback => "no_fallback",
            Self::GaveUp => "gave_up",
            Self::Withdrawn => "withdrawn",
            Self::Expired => "expired",
            Self::Unserved => "unserved",
            Self::Assistant => "assistant",
            Self::InPlace => "in_place",
            Self::RequestExpired => "request_expired",
            Self::RequestCancelled => "request_cancelled",
            Self::Steered => "steered",
            Self::McpSignIn => "mcp_sign_in",
            Self::RunSpent => "run_spent",
            Self::ModelUnavailable => "model_unavailable",
            Self::RouteChange => "route_change",
            Self::Navigate => "navigate",
            Self::Unanswered => "unanswered",
            Self::Asked => "asked",
            Self::Stalled => "stalled",
            Self::TaskAssigned => "task_assigned",
            Self::TaskWaiting => "task_waiting",
            Self::TaskStalled => "task_stalled",
            Self::BoardEmpty => "board_empty",
            Self::Worktree => "worktree",
        }
    }

    /// Whether it needs a human to act: to sign the ant's harness or one of its MCP servers in, wait for or raise its
    /// quota, mend its harness or the thread's git worktree, replay the message given up on, or see to a task of a board ([`NoticeKind::is_task`]).
    pub fn needs_action(self) -> bool {
        self.holds_thread() || self == Self::McpSignIn || self.is_task()
    }

    /// Whether it tells a human of the task board: a task assigned to or waiting for the human, a stall that climbed
    /// to the board's owner, or a board running empty. It holds no thread: the ants go on.
    pub fn is_task(self) -> bool {
        matches!(self, Self::TaskAssigned | Self::TaskWaiting | Self::TaskStalled | Self::BoardEmpty)
    }

    /// Whether the ant answers nothing on the thread until a human acts ([`NoticeKind::needs_action`]): what the
    /// thread is stuck on. An MCP server to sign in to holds nothing: the ant answers without it.
    pub fn holds_thread(self) -> bool {
        matches!(self, Self::SignedOut | Self::Quota | Self::Failing | Self::NoFallback | Self::GaveUp | Self::Worktree)
    }
}
