//! Pure command jobs and their outcomes for chat and native hosts.
use crate::attachments::File;
use crate::cmd::assistant::AssistantCommand;
pub use crate::command::Quoted;
use crate::{model::Marking, notify, trail};
use ants_client::attachments::Listed;
use ants_proto::{ChannelId, ChannelNotify, Machine, Pick, Reaction, ThreadId, UserId, Uuid};
use std::{path::PathBuf, rc::Rc, time::Duration};
/// What the bar asks to be done.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Job {
    /// Send `text` to `to` as `ants ask` does, on `thread` or a new one, quoting the message it replies to if any;
    /// with `team`, the team `to` leads, which the message was addressed to ([`ants_client::sending::addressed`]).
    Ask {
        to: UserId,
        thread: Option<ThreadId>,
        text: String,
        quote: Option<Quoted>,
        team: Option<UserId>,
    },
    /// Send `text`, which names no one, on a new thread as `ants ask` does: to the human's assistant, else the
    /// messenger (`cli::unaddressed`).
    Unaddressed {
        text: String,
    },
    /// Post `text` to `channel` as `ants post` does, on `thread` or a new one, quoting the post or message it replies
    /// to if any.
    Post {
        channel: ChannelId,
        thread: Option<ThreadId>,
        text: String,
        quote: Option<Quoted>,
    },
    /// Reply `text` on `thread` to `to`, else to the ant that last messaged the human there ([`reply_to`]), else to the
    /// other human ([`dm_with`]), else as [`Job::Unaddressed`] does; quoting the message it replies to if any.
    ///
    /// [`reply_to`]: ants_client::sending::bar::reply_to
    /// [`dm_with`]: ants_client::sending::bar::dm_with
    Reply {
        thread: ThreadId,
        to: Option<UserId>,
        text: String,
        quote: Option<Quoted>,
    },
    /// Send `text` to the ant stuck on `thread` ([`stuck`]), which the human's message gives fresh turns.
    ///
    /// [`stuck`]: crate::work::entries::stuck
    Grant {
        thread: ThreadId,
        text: String,
    },
    /// Cancel the prompts `ants` run on `thread`, as `ants cancel` does.
    Cancel {
        thread: ThreadId,
        ants: Vec<UserId>,
    },
    /// Answer the questions asked of the human on `thread` in the message `question` with `picks`, one per question,
    /// as `ants answer` does: refused when the message is gone from the thread or answered already (`waiting`).
    Answer {
        thread: ThreadId,
        question: Uuid,
        picks: Vec<Pick>,
    },
    Done {
        thread: ThreadId,
        done: bool,
    },
    Mark {
        thread: ThreadId,
        marking: Marking,
    },
    Mute {
        thread: ThreadId,
        hold: Duration,
    },
    Unmute {
        thread: ThreadId,
    },
    /// Change the entry of `channel` as `ants channel set|add|remove` does, refused as it refuses it.
    Channel {
        channel: ChannelId,
        change: crate::channel::Change,
    },
    /// Create, change or delete `channel` as `ants channel create|set|add|remove|delete` does.
    ManageChannel {
        channel: ChannelId,
        manage: crate::channel::Manage,
    },
    /// What `ants assistant enable|show|disable|set|clear|allow` does, never asking.
    Assistant(AssistantCommand),
    /// What `ants task` does, its lines printed.
    Task(crate::cmd::task::TaskCommand),
    /// What `ants milestone` does, its lines printed.
    Milestone(crate::cmd::milestone::MilestoneCommand),
    /// What `ants board` does, its lines printed.
    Board(crate::cmd::board::BoardCommand),
    /// The colony's settings shown, or changed as `ants colony set` does.
    Colony(Option<crate::cmd::colony::ColonyCommand>),
    /// The colonies of the config file listed as `ants colony list` does, `active` marked, the one this chat is
    /// connected to.
    ColonyList {
        active: Option<String>,
        json: bool,
    },
    /// Change `team` as `ants team add|remove|set` does, refused as it refuses it.
    Team {
        team: UserId,
        change: ants_client::teams::change::Change,
    },
    /// Create a team as `ants team create` does, refused as it refuses it.
    TeamCreate(ants_client::teams::change::Create),
    /// Delete `team` as `ants team delete` does.
    TeamDelete {
        team: UserId,
    },
    /// Set the human's notify level of `channel`, as `ants channel notify` does.
    ChannelNotify {
        channel: ChannelId,
        level: ChannelNotify,
    },
    /// Change or show what holds the human's push notifications back, as `ants notify` does.
    Notify(notify::Job),
    /// List the human's reminders, as `ants remind list` does.
    Reminders,
    /// List the schedules of the machine's config file, else of the config file of the machine given by admin order,
    /// as `ants schedule list` does.
    Schedules(Option<Machine>),
    /// Show the pull request `/pr` names, as a URL or `ACCOUNT/REPO#N` or `REPO#N`, of the colony's forge.
    Pull(String),
    /// Show the merge queue of the repository `/queue` names, of the colony's forge.
    Queue(String),
    Title {
        thread: ThreadId,
        text: String,
    },
    /// Post `text` to the notes of `thread` as `ants notes THREAD TEXT` does.
    Notes {
        thread: ThreadId,
        text: String,
    },
    /// React to `message`, else to the latest message on `thread` not from the human (`latest`).
    React {
        thread: ThreadId,
        message: Option<Uuid>,
        reaction: Reaction,
    },
    /// Open the attachment with the system's viewer (`attach::open`).
    Open(Box<Listed>),
    /// Save the attachment as `ants attachment get` does, to the path given, else under its name here.
    Save(Box<Listed>, Option<std::path::PathBuf>),
    /// Order the daemon of `ant` to restart its harnesses, cancelling their prompts if `now`, as `ants ant restart`
    /// does.
    Restart {
        ant: UserId,
        now: bool,
    },
    /// Pause `ant`, or resume it, as `ants ant pause|resume` does.
    Pause {
        ant: UserId,
        paused: bool,
    },
    /// Send as `job`, an [`Job::Ask`], [`Job::Post`], [`Job::Reply`], [`Job::Grant`] or [`Job::Notes`], does, with
    /// `files` attached.
    Attached {
        job: Box<Job>,
        files: Rc<[File]>,
    },
    Add(AddAnt),
    Clone(CloneAnt),
    /// Move an ant to another machine by admin order, as `ants ant move` does.
    Move(crate::orders::moves::Order),
    /// Retire `ant` by admin order, as `ants ant retire` does.
    Retire {
        ant: UserId,
    },
    /// Send the message of the dead letter at this stream sequence to its ant again and remove the letter, as `ants
    /// dead replay` does.
    DeadReplay(u64),
    /// Remove the dead letter at this stream sequence unreplayed, as `ants dead drop` does.
    DeadDrop(u64),
    /// Send as `job`, a [`Job::Reply`] or a [`Job::Post`] on a thread, does, waiting behind the prompt running there
    /// rather than interrupting it, as `ants ask --queue` does.
    Later(Box<Job>),
    /// Withdraw `message` from the queue of each of `ants`, as `ants withdraw` does; with `edit`, its text and files
    /// come back into the bar.
    Withdraw {
        ants: Vec<UserId>,
        message: Uuid,
        edit: Option<Box<Edit>>,
    },
    /// Hand `source` to `to` on a new thread with `note`, as `ants ask --forward` does; with `team`, the team `to`
    /// leads, which the message was addressed to, as for [`Job::Ask`].
    Forward {
        to: UserId,
        source: crate::forward::Source,
        note: String,
        team: Option<UserId>,
    },
    /// Ask of the saved trails and the runs of trails what `ants trail` does.
    Trail(trail::Job),
}

/// The ant `name` to add on `machine` with `settings` by admin order, waiting up to `wait` for its outcome, as `ants
/// ant add` does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddAnt {
    pub name: UserId,
    pub machine: Machine,
    pub settings: serde_json::Map<String, serde_json::Value>,
    pub wait: Duration,
}

/// The ant `src` to clone as `new` with `settings` over its own by admin order to `machine`, else to the machine
/// serving it, waiting up to `wait` for its outcome, as `ants ant clone` does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloneAnt {
    pub src: UserId,
    pub new: UserId,
    pub machine: Option<Machine>,
    pub settings: serde_json::Map<String, serde_json::Value>,
    pub wait: Duration,
}

/// A message withdrawn to send again: its text and attachments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Edit {
    pub text: String,
    pub files: Vec<Listed>,
}

/// What a job did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Done {
    /// What the CLI prints for it.
    pub line: String,
    /// What the CLI warns of.
    pub warnings: Vec<String>,
    /// Whose colony status to check after the message is stored.
    pub check_unserved: Option<UserId>,
    /// The thread it started, to show.
    pub open: Option<ThreadId>,
    /// The message it withdrew.
    pub withdrew: Option<Uuid>,
    /// The text, and the files fetched, of a message withdrawn to edit, for the bar.
    pub edit: Option<(String, Vec<PathBuf>)>,
    /// The channel whose entry it changed, to read back.
    pub channel: Option<ChannelId>,
    /// Whether it changed the team directory, to read back.
    pub teams: bool,
    /// Whether it may have changed a task board or its tasks, to read back.
    pub boards: bool,
    /// What to show in the pager: a table the CLI prints.
    pub page: Option<String>,
    /// The run of a trail planned, to start once confirmed.
    pub planned: Option<Box<trail::Planned>>,
    /// The dead letter it replayed or dropped, by stream sequence.
    pub dead: Option<u64>,
}

impl Done {
    pub fn line(line: String) -> Self {
        Self { line, ..Self::default() }
    }
}

/// How a job went, with the bar's text it came from, the message it replied to, quoting it, on its thread, and the
/// message whose questions it answered.
#[derive(Debug)]
pub struct Outcome {
    pub result: anyhow::Result<Done>,
    pub text: String,
    pub quoting: Option<(ThreadId, Quoted)>,
    pub answered: Option<Uuid>,
}

pub enum Finished {
    Requested(Uuid, Box<Outcome>),
    Warnings { line: String, warnings: Vec<String> },
}

impl Finished {
    pub fn command(self) -> Outcome {
        let Self::Requested(_, outcome) = self else { panic!("expected command outcome") };
        *outcome
    }
}

impl Job {
    /// Whether the job sends a message, which files staged in the bar go with.
    pub fn sends(&self) -> bool {
        matches!(
            self,
            Self::Ask { .. }
                | Self::Unaddressed { .. }
                | Self::Post { .. }
                | Self::Reply { .. }
                | Self::Grant { .. }
                | Self::Notes { .. }
                | Self::Later(_)
                | Self::Forward { .. }
        )
    }

    /// The message whose questions the job answers.
    pub fn answers(&self) -> Option<Uuid> {
        match self {
            Self::Answer { question, .. } => Some(*question),
            _ => None,
        }
    }

    /// The message the job replies to, quoting it, with its thread.
    pub fn quoting(&self) -> Option<(ThreadId, Quoted)> {
        let (thread, quote) = match self {
            Self::Attached { job, .. } | Self::Later(job) => return job.quoting(),
            Self::Ask { thread, quote, .. } | Self::Post { thread, quote, .. } => (thread.as_ref()?, quote),
            Self::Reply { thread, quote, .. } => (thread, quote),
            _ => return None,
        };
        Some((thread.clone(), quote.clone()?))
    }
}
