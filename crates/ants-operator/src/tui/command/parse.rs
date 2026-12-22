//! What the command bar's text says to do: a message to start a thread with a user, a post to a channel, text to
//! say on the open thread, or a slash command ([`COMMANDS`]).

use std::time::Duration;

use ants_client::sending::bar::{self, Draft};
use ants_proto::{ChannelId, ChannelNotify, Machine, Reaction, ThreadId, UserId};
use chrono::TimeDelta;

use crate::admin::orders::{add, clone, moves};
use crate::channel::Manage;
use crate::cmd::assistant::AssistantCommand;
use crate::cmd::board::BoardCommand;
use crate::cmd::channel::ChannelCommand;
use crate::cmd::colony::ColonyCommand;
use crate::cmd::milestone::MilestoneCommand;
use crate::cmd::task::TaskCommand;
use crate::threads::thread_meta::Marking;
use crate::tui::exec::{AddAnt, CloneAnt};
use crate::tui::{notify, snooze};

mod trail;

pub use trail::{OnThread, Trail};

/// A slash command as the list shows it, with what it needs to act.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Row {
    pub name: &'static str,
    /// Its arguments: those of a command of several forms, between ` | `.
    pub args: &'static str,
    /// What it does.
    pub about: &'static str,
    /// What it needs of the view shown, given no argument naming another target.
    pub needs: Needs,
}

/// What a slash command needs of the view shown to act there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Needs {
    Nothing,
    /// A thread open or selected.
    Thread,
    /// A tool request waiting on the thread open or selected.
    Request,
    /// An ant at work on the thread open or selected.
    BusyAnt,
    /// A thread open, not only selected.
    OpenThread,
    /// A question to the human waiting for an answer on the thread open or selected.
    Question,
    /// An attachment marked on the message selected.
    Attachment,
    /// A dead letter selected, or on the thread open or selected.
    Letter,
    /// A message selected on the thread open, else a TL;DR of the thread open or selected.
    Forwardable,
    /// A forge: `forge` of the colony or of `[cli]` names one.
    Forge,
}

const fn row(name: &'static str, args: &'static str, about: &'static str, needs: Needs) -> Row {
    Row { name, args, about, needs }
}

/// The slash commands.
pub const COMMANDS: &[Row] = &[
    row("approve", "[ID] [--always]", "allow a tool request, once or for the session", Needs::Request),
    row("reject", "[ID]", "refuse a tool request", Needs::Request),
    row("grant", "[TEXT]", "fresh turns for the stuck ant", Needs::Thread),
    row("cancel", "", "stop the prompt an ant runs", Needs::BusyAnt),
    row("later", "TEXT", "reply without interrupting the ant at work", Needs::OpenThread),
    row("answer", "PICK...", "answer the questions asked: N, N,M or TEXT, one each", Needs::Question),
    row("done", "", "mark the thread done", Needs::Thread),
    row("undone", "", "mark the thread not done", Needs::Thread),
    row("pin", "", "pin the thread", Needs::Thread),
    row("unpin", "", "unpin the thread", Needs::Thread),
    row("mute", "[DURATION]", "hold back the thread's notifications", Needs::Thread),
    row("unmute", "", "notify of the thread again", Needs::Thread),
    row(
        "notify",
        "all|humans|mentions | snooze DURATION | resume | status",
        "which unread posts of the channel count; snooze or resume push notifications, or show what holds them",
        Needs::Nothing,
    ),
    row("snooze", "[DURATION]", "keep the thread off home, 1h unless given", Needs::Thread),
    row("unsnooze", "", "bring the thread back on home", Needs::Thread),
    row(
        "remind",
        "DURATION|TIME [NOTE]",
        "remind of the thread (or selected message) on home and by push then",
        Needs::Thread,
    ),
    row("unremind", "", "clear the thread's reminder", Needs::Thread),
    row("reminders", "", "every reminder, the soonest due first, in the pager", Needs::Nothing),
    row(
        "pr",
        "[PULL]",
        "a pull request of the colony's forge (its URL, ACCOUNT/REPO#N or REPO#N), else the thread's task's: its \
         conversation, checks by shard, queue entry and what blocks the merge, in the pager",
        Needs::Forge,
    ),
    row(
        "queue",
        "REPO",
        "the colony's forge's merge queue of the repository (ACCOUNT/REPO or REPO), in the pager",
        Needs::Forge,
    ),
    row(
        "schedules",
        "[--machine MACHINE]",
        "the machine's schedules, or another's by admin order, their next and last firings, in the pager",
        Needs::Nothing,
    ),
    row("archive", "", "archive the thread", Needs::Thread),
    row("unarchive", "", "unarchive the thread", Needs::Thread),
    row("title", "TEXT", "title the thread", Needs::Thread),
    row("notes", "TEXT", "post to the thread's notes: wakes nobody, renews their turn budget", Needs::Thread),
    row("react", "NAME", "react to the latest message", Needs::Thread),
    row("goto", "THREAD|#channel|@user", "show a thread, channel or user", Needs::Nothing),
    row("search", "QUERY", "search the threads", Needs::Nothing),
    row("digest", "[SINCE]", "catch-up summary", Needs::Nothing),
    row("tldr", "", "summary of the thread", Needs::Thread),
    row("tree", "", "the thread's delegation tree", Needs::Thread),
    row(
        "forward",
        "@ANT [TEXT]",
        "hand the selected message, else the thread's TL;DR, to an ant on a new thread",
        Needs::Forwardable,
    ),
    row("attach", "PATH", "attach a file to the next message", Needs::Nothing),
    row("detach", "", "drop the files attached", Needs::Nothing),
    row("save", "[PATH]", "save the marked attachment", Needs::Attachment),
    row(
        "add",
        "NAME --on MACHINE [FLAGS]",
        "add an ant by admin order, with the flags of ants ant add",
        Needs::Nothing,
    ),
    row(
        "clone",
        "ANT NEW [FLAGS]",
        "clone the ant as NEW by admin order, with the flags of ants ant clone",
        Needs::Nothing,
    ),
    row(
        "move",
        "ANT MACHINE [FLAGS]",
        "move the ant to another machine by admin order, with the flags of ants ant move",
        Needs::Nothing,
    ),
    row("retire", "ANT", "retire the ant by admin order, its home kept", Needs::Nothing),
    row(
        "channel",
        "create NAME [--member USER,...] [--messenger ANT] [--owner ANT] | set NAME CHANGES | add NAME USER... | \
         remove NAME USER... | delete NAME",
        "create, change or delete a channel as ants channel does, with its flags",
        Needs::Nothing,
    ),
    row(
        "assistant",
        "enable [--name NAME] [--harness HARNESS] [--model MODEL] [--on MACHINE] | show [HUMAN] | disable [--retire] \
         [--name NAME] | set ANT | clear | allow [RULE...] | allow --remove RULE... | allow --clear",
        "enable, show or disable the human's assistant, designate or withdraw it, or sign its pre-allow rules, as ants \
         assistant does, with its flags; disable asks y before retiring the dedicated one",
        Needs::Nothing,
    ),
    row(
        "milestone",
        "list [--all] | show MILESTONE | create NAME --board PREFIX | focus PREFIX MILESTONE --reason REASON | freeze \
         MILESTONE --reason REASON | remove MILESTONE TASK --preview | complete MILESTONE",
        "read or change the milestones as ants milestone does, with all its words and flags: a change asks y first, a read and \
         remove --preview run at once; more than two lines show in the pager",
        Needs::Nothing,
    ),
    row(
        "task",
        "create TITLE --board PREFIX [--priority N] [--assign WHO] [--no-trail] | update TASK --no-trail|--trail \
         [--title TITLE] | show TASK | list [--board PREFIX] | ready [--board PREFIX] | why TASK | assign TASK WHO | \
         defer TASK WHEN | undefer TASK | close TASK --reason REASON | accept TASK | reopen TASK | history TASK",
        "create, update, show, list, assign, defer, close, hand off, hold, resume, abandon, accept or reopen the tasks of the boards as ants task \
         does, with its flags; more than two lines show in the pager",
        Needs::Nothing,
    ),
    row(
        "board",
        "create PREFIX --title TITLE --team TEAM | set PREFIX [--title TITLE] [--team TEAM] | pause PREFIX | resume \
         PREFIX | list | show PREFIX | blockers [PREFIX]",
        "create, change, pause, resume, list or show the task boards, or list their blockers, as ants board does, with its flags (not \
         --follow: the board's view under Work follows it)",
        Needs::Nothing,
    ),
    row(
        "colony",
        "[list] | [list --json] | [use NAME] | [set --trails RULE] | [set --navigator ANT]",
        "show the colony's settings, list the colonies of the config file, switch this chat to one of them for the \
         session, or change the settings as ants colony set does, RULE required or optional, ANT an ant or none",
        Needs::Nothing,
    ),
    row(
        "dead",
        "replay [SEQ] | drop [SEQ]",
        "send a dead letter (the one selected, else the thread's latest) to its ant again, or drop it once y confirms",
        Needs::Letter,
    ),
    row(
        "trail",
        "list | show NAME|RUN | tips NAME [--key KEY] [--all] | tips NAME --retire ID [--writer ANT] | runs | run \
         NAME [@ANT] [--steps N] [--at-once N] [--turns N] [--wall DUR] [--explore N] [--autopilot on|off] [--thread \
         THREAD] [ARGS] | run --goal GOAL [@ANT] [--steps N] [--at-once N] [--turns N] [--wall DUR] [--explore N] \
         [--autopilot on|off] [--thread THREAD] [ARGS] | stop RUN | resume RUN [--steps N] [--at-once N] [--turns N] \
         [--wall DUR] [--explore N] [--autopilot on|off] | credit RUN worked|partly|failed [--why REASON] | map \
         [PLACE] [--outcome OUTCOME] | map pin|ban EDGE [--why REASON] | map pin|ban FROM TO [--outcome OUTCOME] \
         [--why REASON] | map unpin EDGE | map unpin FROM TO [--outcome OUTCOME] | place retire PLACE [--why REASON] \
         | place restore PLACE",
        "list or show saved trails and runs, list or retire a trail's tips, start a run of a saved trail or for a goal \
         once y confirms it, stop, resume or credit a run, list the trail map, pin, ban or unpin its edges, retire or \
         restore its places",
        Needs::Nothing,
    ),
    row("quit", "", "leave ants chat", Needs::Nothing),
];

/// What the bar's text says to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Start a thread with the user.
    Ask {
        to: UserId,
        text: String,
    },
    /// Post a new thread to the channel.
    Post {
        channel: ChannelId,
        text: String,
    },
    /// Reply on the open thread, else ask the human's assistant, else the messenger.
    Say(String),
    /// Reply on the open thread, waiting behind the prompt running there rather than interrupting it.
    Later(String),
    Slash(Slash),
}

/// A slash command and its arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Slash {
    Approve {
        id: Option<String>,
        always: bool,
    },
    Reject {
        id: Option<String>,
    },
    Grant(Option<String>),
    Cancel,
    /// The text answering the questions asked: a pick, or one per question ([`quoted_words`]).
    Answer(String),
    Done(bool),
    Mark(Marking),
    Mute(Option<Duration>),
    Unmute,
    Notify(Notify),
    /// Keep the thread off home this long.
    Snooze(TimeDelta),
    Unsnooze,
    /// Remind of the thread as `DURATION|TIME [NOTE]` says.
    Remind(String),
    Unremind,
    /// List every reminder, as `ants remind list` does.
    Reminders,
    /// List the schedules of this machine, else of the machine given, as `ants schedule list` does.
    Schedules(Option<Machine>),
    /// Show a pull request of the colony's forge, as named, else the open or selected thread's task's.
    Pull(Option<String>),
    /// Show the merge queue of a repository of the colony's forge.
    Queue(String),
    Title(String),
    /// Post the text to the thread's notes.
    Notes(String),
    React(Reaction),
    Goto(Goto),
    Search(String),
    Digest(Option<String>),
    Tldr,
    Tree,
    /// Hand the selected message, else the thread's TL;DR, to the user on a new thread, with the note.
    Forward {
        to: UserId,
        note: String,
    },
    /// Stage the file at the path for the next message.
    Attach(String),
    Detach,
    /// Save the marked attachment of the selected message, to the path if given.
    Save(Option<String>),
    Add(AddAnt),
    Clone(CloneAnt),
    Move(moves::Order),
    /// Retire the ant by admin order.
    Retire(UserId),
    /// Create, change or delete the channel, as `ants channel` does.
    Channel {
        channel: ChannelId,
        manage: Manage,
    },
    /// Enable, show, disable, designate or withdraw the human's assistant, or sign its pre-allow rules, as `ants
    /// assistant` does.
    Assistant(AssistantCommand),
    /// What `ants task` does.
    Task(TaskCommand),
    /// What `ants milestone` does, a change asking y first, with the words typed.
    Milestone(MilestoneCommand, String),
    /// What `ants board` does, but following a board.
    Board(BoardCommand),
    /// Show the colony's settings, or with `set` change them as `ants colony set` does.
    Colony(Option<ColonyCommand>),
    Dead(Dead),
    Trail(Trail),
    Quit,
}

/// What `/notify` asks: the notify level of the channel on view, as `ants channel notify` sets it, or of the human's
/// push notifications, as `ants notify` does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notify {
    Level(ChannelNotify),
    Push(notify::Job),
}

/// What `/dead` does with a dead letter, as `ants dead replay|drop` does: the one at the stream sequence given, else
/// the one selected or the thread's latest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dead {
    Replay(Option<u64>),
    /// Drop it unreplayed, once `y` confirms.
    Drop(Option<u64>),
}

/// Where `/goto` leads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Goto {
    /// A thread, by its id or a start of one.
    Thread(String),
    Channel(ChannelId),
    User(UserId),
}

/// `text`'s first word and the rest, trimmed.
fn first_word(text: &str) -> (&str, &str) {
    text.split_once(char::is_whitespace).map_or((text, ""), |(word, rest)| (word, rest.trim()))
}

/// `text` split at whitespace into words, a run quoted with `'` or `"` at the start of a word, up to its closing quote,
/// being one word without its quotes; a quote with none closing it is kept as typed.
pub fn quoted_words(text: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut rest = text.trim_start();
    while !rest.is_empty() {
        let quoted = rest.strip_prefix(['\'', '"']).and_then(|inner| {
            let quote = rest.chars().next()?;
            let end = inner.find(quote)?;
            Some((inner[..end].to_owned(), &inner[end + 1..]))
        });
        let (word, after) = quoted.unwrap_or_else(|| {
            let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
            (rest[..end].to_owned(), &rest[end..])
        });
        words.push(word);
        rest = after.trim_start();
    }
    words
}

/// What the bar's `text` says to do, its messages read as every client reads them ([`bar::draft`]), or why it says
/// nothing that can be done.
pub fn parse(text: &str) -> Result<Command, String> {
    Ok(match bar::draft(text).map_err(|e| e.to_string())? {
        Draft::Command { line } => Command::Slash(slash(&line)?),
        Draft::Ask { to, text } => Command::Ask { to, text },
        Draft::Post { channel, text } => Command::Post { channel, text },
        Draft::Say { text } => Command::Say(text),
        Draft::Later { text } => Command::Later(text),
    })
}

/// `/pr [PULL]` or `/queue REPO`, if `args` are as the command takes them.
fn forge_view(name: &str, args: &str) -> Option<Slash> {
    match (name, args.split_whitespace().count()) {
        ("pr", 0) => Some(Slash::Pull(None)),
        ("pr", 1) => Some(Slash::Pull(Some(args.to_owned()))),
        ("queue", 1) => Some(Slash::Queue(args.to_owned())),
        _ => None,
    }
}

/// `/schedules [--machine MACHINE]`: None when its flags are wrong, for the command's usage.
fn schedules(args: &str) -> Result<Slash, Option<String>> {
    if args.is_empty() {
        return Ok(Slash::Schedules(None));
    }
    let args: SchedulesArgs = flags("/schedules", args)?;
    Ok(Slash::Schedules(args.machine))
}

/// The slash command `text`, after its `/`.
fn slash(text: &str) -> Result<Slash, String> {
    let (name, args) = first_word(text);
    let name = name.to_ascii_lowercase();
    let usage = || {
        let args = COMMANDS.iter().find(|row| row.name == name).map_or("", |row| row.args);
        format!("usage: /{name} {args}").trim_end().to_owned()
    };
    let bare = |command: Slash| if args.is_empty() { Ok(command) } else { Err(usage()) };
    let text = || if args.is_empty() { Err(usage()) } else { Ok(args.to_owned()) };
    let optional = || (!args.is_empty()).then(|| args.to_owned());
    match name.as_str() {
        "approve" => {
            let (mut id, mut always) = (None, false);
            for word in args.split_whitespace() {
                match word {
                    "--always" if !always => always = true,
                    word if id.is_none() && !word.starts_with('-') => id = Some(word.to_owned()),
                    _ => return Err(usage()),
                }
            }
            Ok(Slash::Approve { id, always })
        }
        "reject" if args.split_whitespace().count() <= 1 && !args.starts_with('-') => {
            Ok(Slash::Reject { id: optional() })
        }
        "grant" => Ok(Slash::Grant(optional())),
        "cancel" => bare(Slash::Cancel),
        "answer" => text().map(Slash::Answer),
        "done" => bare(Slash::Done(true)),
        "undone" => bare(Slash::Done(false)),
        "pin" => bare(Slash::Mark(Marking::Pin)),
        "unpin" => bare(Slash::Mark(Marking::Unpin)),
        "archive" => bare(Slash::Mark(Marking::Archive)),
        "unarchive" => bare(Slash::Mark(Marking::Unarchive)),
        "mute" if args.is_empty() => Ok(Slash::Mute(None)),
        "mute" => ants_proto::duration::parse(args).map(|hold| Slash::Mute(Some(hold))).map_err(|e| e.to_string()),
        "unmute" => bare(Slash::Unmute),
        "notify" => notify(args).map(Slash::Notify).map_err(|why| why.unwrap_or_else(usage)),
        "snooze" => snooze::duration(args).map(Slash::Snooze),
        "unsnooze" => bare(Slash::Unsnooze),
        "remind" => text().map(Slash::Remind),
        "unremind" => bare(Slash::Unremind),
        "reminders" => bare(Slash::Reminders),
        "pr" | "queue" => forge_view(&name, args).ok_or_else(usage),
        "schedules" => schedules(args).map_err(|why| why.unwrap_or_else(usage)),
        "title" => text().map(Slash::Title),
        "notes" => text().map(Slash::Notes),
        "react" => text()?.parse().map(Slash::React).map_err(|e| e.to_string()),
        "goto" => goto(&text()?).map(Slash::Goto),
        "search" => text().map(Slash::Search),
        "digest" => Ok(Slash::Digest(optional())),
        "tldr" => bare(Slash::Tldr),
        "tree" => bare(Slash::Tree),
        "forward" => {
            let (name, note) = first_word(args);
            let to = name.strip_prefix('@').ok_or_else(usage)?.parse().map_err(|e| format!("{e}"))?;
            Ok(Slash::Forward { to, note: note.to_owned() })
        }
        "attach" => text().map(Slash::Attach),
        "detach" => bare(Slash::Detach),
        "save" => Ok(Slash::Save(optional())),
        "add" => {
            let args: add::Args = flags("/add", args).map_err(|why| why.unwrap_or_else(usage))?;
            let settings = add::settings(&args.name, &args.options).map_err(|e| format!("{e:#}"))?;
            Ok(Slash::Add(AddAnt { name: args.name, machine: args.on, settings, wait: args.wait }))
        }
        "clone" => {
            let args: clone::Args = flags("/clone", args).map_err(|why| why.unwrap_or_else(usage))?;
            let settings = add::settings(&args.new, &args.options).map_err(|e| format!("{e:#}"))?;
            Ok(Slash::Clone(CloneAnt {
                src: args.src,
                new: args.new,
                machine: args.machine,
                settings,
                wait: args.wait,
            }))
        }
        "move" => move_order(args).map(Slash::Move).map_err(|why| why.unwrap_or_else(usage)),
        "retire" => {
            let ant = text()?;
            ant.strip_prefix('@').unwrap_or(&ant).parse().map(Slash::Retire).map_err(|e| format!("{e}"))
        }
        "channel" => channel(args).map_err(|why| why.unwrap_or_else(usage)),
        "assistant" => assistant(args).map(Slash::Assistant).map_err(|why| why.unwrap_or_else(usage)),
        "task" => subcommand("/task", args).map(Slash::Task).map_err(|why| why.unwrap_or_else(usage)),
        "milestone" => milestone(args, usage),
        "board" => match subcommand("/board", args) {
            Ok(BoardCommand::Show { follow: true, .. }) => {
                Err("/board show follows no board: the board's view under Work reads it again every while".to_owned())
            }
            read => read.map(Slash::Board).map_err(|why| why.unwrap_or_else(usage)),
        },
        "colony" => colony(args).map(Slash::Colony).map_err(|why| why.unwrap_or_else(usage)),
        "dead" => dead(args).map(Slash::Dead).map_err(|why| why.unwrap_or_else(usage)),
        "trail" => trail::read(args).map(Slash::Trail).map_err(|why| why.unwrap_or_else(usage)),
        "quit" => bare(Slash::Quit),
        _ if COMMANDS.iter().any(|row| row.name == name) => Err(usage()),
        _ => Err(format!("no command /{name}: the palette lists them")),
    }
}

/// What `/notify`'s `args` ask, or why not: None for its usage.
fn notify(args: &str) -> Result<Notify, Option<String>> {
    match first_word(args) {
        ("", _) | ("snooze", "") => Err(None),
        ("snooze", hold) => ants_proto::duration::parse(hold)
            .map(|hold| Notify::Push(notify::Job::Snooze(hold)))
            .map_err(|e| Some(e.to_string())),
        ("resume", "") => Ok(Notify::Push(notify::Job::Resume)),
        ("status", "") => Ok(Notify::Push(notify::Job::Status)),
        ("resume" | "status", _) => Err(None),
        _ => args.parse().map(Notify::Level).map_err(Some),
    }
}

/// What `/colony`'s `args` ask: none shows the colony's settings, `set` changes them as `ants colony set` reads its
/// words; or why not, None for its usage.
fn colony(args: &str) -> Result<Option<ColonyCommand>, Option<String>> {
    if args.trim().is_empty() {
        return Ok(None);
    }
    subcommand("/colony", args).map(Some)
}

/// What `/dead`'s `args` ask, or why not: None for its usage.
fn dead(args: &str) -> Result<Dead, Option<String>> {
    let (verb, seq) = first_word(args);
    let dead = match verb {
        "replay" => Dead::Replay,
        "drop" => Dead::Drop,
        _ => return Err(None),
    };
    match seq {
        "" => Ok(dead(None)),
        seq => seq.parse().map(|seq| dead(Some(seq))).map_err(|_| Some(format!("SEQ not a number: {seq}"))),
    }
}

/// `args` read as the command line reads the arguments `T` of its command: words as [`quoted_words`] splits them,
/// those before the first flag without a leading `@`. Or why not: clap's error in a line, None when none was given.
fn flags<T: clap::Args>(command: &'static str, args: &str) -> Result<T, Option<String>> {
    let command = clap::Command::new(command).no_binary_name(true).disable_help_flag(true);
    read_words(T::augment_args(command), args, T::from_arg_matches)
}

/// The order `/move`'s `args` ask for, read as `ants ant move` reads its own, the second word, unless a flag, being the
/// machine `--to` names; or why not: None for its usage.
fn move_order(args: &str) -> Result<moves::Order, Option<String>> {
    let args: moves::Args = match first_word(args) {
        (ant, to) if !to.is_empty() && !ant.starts_with('-') && !to.starts_with('-') => {
            flags("/move", &format!("{ant} --to {to}"))
        }
        _ => flags("/move", args),
    }?;
    args.order().map_err(|e| Some(format!("{e:#}")))
}

/// The flags of `/schedules`, as `ants schedule list` takes them.
#[derive(clap::Args, Debug)]
struct SchedulesArgs {
    #[arg(long)]
    machine: Option<Machine>,
}

/// `args` read as the command line reads the subcommands `T` of its command, the first word naming one, as [`flags`]
/// reads them.
fn subcommand<T: clap::Subcommand>(command: &'static str, args: &str) -> Result<T, Option<String>> {
    let command = clap::Command::new(command).no_binary_name(true).disable_help_flag(true);
    let command = command.disable_help_subcommand(true).subcommand_required(true);
    let command = T::augment_subcommands(command).mut_subcommands(|sub| sub.disable_help_flag(true));
    read_words(command, args, T::from_arg_matches)
}

/// `args` read by `command` into what `from` makes of its matches, as [`flags`] reads them.
fn read_words<T>(
    command: clap::Command,
    args: &str,
    from: fn(&clap::ArgMatches) -> Result<T, clap::Error>,
) -> Result<T, Option<String>> {
    let mut words = quoted_words(args);
    if words.is_empty() {
        return Err(None);
    }
    for word in words.iter_mut().take_while(|word| !word.starts_with('-')) {
        if let Some(ant) = word.strip_prefix('@') {
            *word = ant.to_owned();
        }
    }
    let told = |e: clap::Error| {
        let text = e.to_string();
        let first = text.split("\n\n").next().unwrap_or_default();
        Some(first.trim_start_matches("error: ").split_whitespace().collect::<Vec<_>>().join(" "))
    };
    let matches = command.try_get_matches_from(words).map_err(told)?;
    from(&matches).map_err(told)
}

/// What `/channel`'s `args` ask, read as `ants channel create|set|add|remove|delete` reads its words, or why not:
/// None for its usage.
fn channel(args: &str) -> Result<Slash, Option<String>> {
    if !matches!(first_word(args).0, "create" | "set" | "add" | "remove" | "delete") {
        return Err(None);
    }
    let command: ChannelCommand = subcommand("/channel", args)?;
    let (channel, manage) = command.managed().ok_or(None)?.map_err(|e| Some(format!("{e:#}")))?;
    Ok(Slash::Channel { channel, manage })
}

/// What `/assistant`'s `args` ask, read as `ants assistant enable|show|disable|set|clear|allow` reads its words, or
/// why not: None for its usage.
fn assistant(args: &str) -> Result<AssistantCommand, Option<String>> {
    if !matches!(first_word(args).0, "enable" | "show" | "disable" | "set" | "clear" | "allow") {
        return Err(None);
    }
    subcommand("/assistant", args)
}

fn goto(to: &str) -> Result<Goto, String> {
    let error = |e: ants_proto::Error| format!("{e}");
    if let Some(channel) = to.strip_prefix('#') {
        return channel.parse().map(Goto::Channel).map_err(error);
    }
    if let Some(user) = to.strip_prefix('@') {
        return user.parse().map(Goto::User).map_err(error);
    }
    let thread = to.to_ascii_lowercase();
    thread.parse::<ThreadId>().map_err(error)?;
    Ok(Goto::Thread(thread))
}

/// `/milestone ARGS`, with the words typed: a change, shown whole before y, refused with a control or reordering
/// character in its words.
fn milestone(args: &str, usage: impl FnOnce() -> String) -> Result<Slash, String> {
    let command: MilestoneCommand = subcommand("/milestone", args).map_err(|why| why.unwrap_or_else(usage))?;
    if !command.reads() && !args.chars().all(ants_proto::text::shown) {
        return Err(
            "/milestone changes are shown whole before y: their words cannot hold control or reordering characters"
                .to_owned(),
        );
    }
    Ok(Slash::Milestone(command, args.trim().to_owned()))
}

#[cfg(test)]
pub(super) mod tests {
    use ants_proto::Machine;
    use serde_json::{Value, json};

    use super::*;
    use crate::channel::Change;
    use crate::test_support::live::user;

    #[test]
    fn text_asks_a_user_posts_to_a_channel_or_is_said_on_the_thread() {
        let ask = parse(" @dev-a check\nthe build ").unwrap();
        assert_eq!(ask, Command::Ask { to: user("dev-a"), text: "check\nthe build".into() });
        assert_eq!(
            parse("#ops deploy?").unwrap(),
            Command::Post { channel: "ops".parse().unwrap(), text: "deploy?".into() }
        );
        assert_eq!(parse("looks good").unwrap(), Command::Say("looks good".into()));
        assert_eq!(parse("//not a command").unwrap(), Command::Say("/not a command".into()));
        assert_eq!(parse("@dev-a").unwrap_err(), "nothing to send to @dev-a");
        assert_eq!(parse("#ops  ").unwrap_err(), "nothing to post to #ops");
        assert!(parse("@Dev A hi").is_err());
        assert_eq!(parse("/later  then the docs ").unwrap(), Command::Later("then the docs".into()));
        assert_eq!(parse("/later").unwrap_err(), "usage: /later TEXT");
    }

    #[test]
    fn quoted_words_keep_a_quoted_run_together() {
        assert_eq!(
            quoted_words(" 2  1,3 'after lunch' \"it's\" don't 'open"),
            ["2", "1,3", "after lunch", "it's", "don't", "'open"]
        );
    }

    #[test]
    fn slash_commands_take_their_arguments_and_refuse_others() {
        let ok = |text: &str| match parse(text) {
            Ok(Command::Slash(slash)) => slash,
            other => panic!("{text}: {other:?}"),
        };
        assert_eq!(ok("/approve"), Slash::Approve { id: None, always: false });
        assert_eq!(ok("/APPROVE dev-a/019a --always"), Slash::Approve { id: Some("dev-a/019a".into()), always: true });
        assert_eq!(ok("/reject 019a"), Slash::Reject { id: Some("019a".into()) });
        assert_eq!(ok("/grant"), Slash::Grant(None));
        assert_eq!(ok("/answer ship it"), Slash::Answer("ship it".into()));
        assert_eq!(ok("/mute 2h"), Slash::Mute(Some(Duration::from_hours(2))));
        assert_eq!(ok("/notify mentions"), Slash::Notify(Notify::Level(ChannelNotify::Mentions)));
        assert_eq!(ok("/notify snooze 90m"), Slash::Notify(Notify::Push(notify::Job::Snooze(Duration::from_mins(90)))));
        assert_eq!(ok("/NOTIFY resume"), Slash::Notify(Notify::Push(notify::Job::Resume)));
        assert_eq!(ok("/notify status"), Slash::Notify(Notify::Push(notify::Job::Status)));
        let usage = "usage: /notify all|humans|mentions | snooze DURATION | resume | status";
        for refused in ["/notify", "/notify snooze", "/notify resume now", "/notify status --json"] {
            assert_eq!(parse(refused).unwrap_err(), usage, "{refused}");
        }
        assert!(parse("/notify snooze soon").is_err());
        assert!(parse("/notify some").unwrap_err().starts_with("unknown notify level"));
        assert_eq!(ok("/react eyes"), Slash::React("eyes".parse().unwrap()));
        assert_eq!(ok("/notes split  the work"), Slash::Notes("split  the work".into()));
        assert_eq!(parse("/notes").unwrap_err(), "usage: /notes TEXT");
        assert_eq!(ok("/goto #ops"), Slash::Goto(Goto::Channel("ops".parse().unwrap())));
        assert_eq!(ok("/goto @bob"), Slash::Goto(Goto::User(user("bob"))));
        assert_eq!(ok("/retire @dev-a"), Slash::Retire(user("dev-a")));
        assert_eq!(ok("/goto 019A"), Slash::Goto(Goto::Thread("019a".into())));
        assert_eq!(ok("/archive"), Slash::Mark(Marking::Archive));
        assert_eq!(ok("/snooze"), Slash::Snooze(TimeDelta::hours(1)));
        assert_eq!(ok("/snooze 2d"), Slash::Snooze(TimeDelta::days(2)));
        assert_eq!(ok("/unsnooze"), Slash::Unsnooze);
        assert_eq!(ok("/remind 2h look again"), Slash::Remind("2h look again".into()));
        assert_eq!(ok("/unremind"), Slash::Unremind);
        assert_eq!(ok("/reminders"), Slash::Reminders);
        assert_eq!(parse("/reminders soon").unwrap_err(), "usage: /reminders");
        assert_eq!(ok("/schedules"), Slash::Schedules(None));
        assert_eq!(ok("/schedules --machine m1"), Slash::Schedules(Some("m1".parse().unwrap())));
        assert_eq!(parse("/schedules m1").unwrap_err(), "unexpected argument 'm1' found");
        assert_eq!(ok("/pr"), Slash::Pull(None));
        assert_eq!(ok("/pr quang/ants#7"), Slash::Pull(Some("quang/ants#7".to_owned())));
        assert_eq!(parse("/pr a b").unwrap_err(), "usage: /pr [PULL]");
        assert_eq!(ok("/queue ants"), Slash::Queue("ants".to_owned()));
        assert_eq!(parse("/queue").unwrap_err(), "usage: /queue REPO");
        assert_eq!(parse("/remind").unwrap_err(), "usage: /remind DURATION|TIME [NOTE]");
        assert_eq!(ok("/forward @dev-b"), Slash::Forward { to: user("dev-b"), note: String::new() });
        assert_eq!(ok("/forward @dev-b take it"), Slash::Forward { to: user("dev-b"), note: "take it".into() });
        assert_eq!(parse("/forward dev-b").unwrap_err(), "usage: /forward @ANT [TEXT]");
        assert_eq!(parse("/snooze 8d").unwrap_err(), "too long: at most 7d");
        assert!(parse("/steer left").unwrap_err().starts_with("no command"));
        assert_eq!(parse("/done now").unwrap_err(), "usage: /done");
        assert_eq!(parse("/approve a b").unwrap_err(), "usage: /approve [ID] [--always]");
        assert_eq!(parse("/frobnicate").unwrap_err(), "no command /frobnicate: the palette lists them");
        assert!(parse("/mute forever").is_err());
        assert!(parse("/react Thumbs Up").is_err());
    }

    #[test]
    fn dead_replays_or_drops_a_dead_letter() {
        let dead = |text: &str| match parse(text) {
            Ok(Command::Slash(Slash::Dead(dead))) => dead,
            other => panic!("{text}: {other:?}"),
        };
        assert_eq!(dead("/dead replay"), Dead::Replay(None));
        assert_eq!(dead("/DEAD drop  12"), Dead::Drop(Some(12)));
        let usage = "usage: /dead replay [SEQ] | drop [SEQ]";
        for refused in ["/dead", "/dead list", "/dead 12"] {
            assert_eq!(parse(refused).unwrap_err(), usage, "{refused}");
        }
        assert_eq!(parse("/dead drop 12 13").unwrap_err(), "SEQ not a number: 12 13");
        assert_eq!(parse("/dead replay -1").unwrap_err(), "SEQ not a number: -1");
    }

    #[test]
    fn add_and_clone_take_the_arguments_of_ants_ant_add_and_clone() {
        let ok = |text: &str| match parse(text) {
            Ok(Command::Slash(slash)) => slash,
            other => panic!("{text}: {other:?}"),
        };
        let settings = |value: Value| match value {
            Value::Object(settings) => settings,
            other => panic!("{other}"),
        };
        let m1: Machine = "m1".parse().unwrap();
        let add = ok("/add @dev-c --on m1 --model gpt-5 --whoami 'Reviews PRs' --capability rust,docs --wait 10m");
        let expected = json!({ "model": "gpt-5", "whoami": "Reviews PRs", "capabilities": ["rust", "docs"] });
        let wait = Duration::from_mins(10);
        assert_eq!(
            add,
            Slash::Add(AddAnt { name: user("dev-c"), machine: m1.clone(), settings: settings(expected), wait })
        );
        let clone = ok("/CLONE dev-a @dev-c --machine m1 --home /srv/dev-c");
        let (src, new, machine) = (user("dev-a"), user("dev-c"), Some(m1));
        let settings = settings(json!({ "home": "/srv/dev-c" }));
        assert_eq!(clone, Slash::Clone(CloneAnt { src, new, machine, settings, wait: Duration::from_mins(40) }));
        let Slash::Add(AddAnt { wait, .. }) = ok("/add dev-c --on m1") else { panic!("an add") };
        assert_eq!(wait, Duration::from_mins(3), "the wait of ants ant add");

        assert_eq!(parse("/add").unwrap_err(), "usage: /add NAME --on MACHINE [FLAGS]");
        assert_eq!(parse("/clone").unwrap_err(), "usage: /clone ANT NEW [FLAGS]");
        assert_eq!(
            parse("/add dev-c").unwrap_err(),
            "the following required arguments were not provided: --on <MACHINE>"
        );
        assert_eq!(parse("/clone dev-a").unwrap_err(), "the following required arguments were not provided: <NEW>");
        let unknown = parse("/add dev-c --on m1 --colour red").unwrap_err();
        assert!(unknown.starts_with("unexpected argument '--colour' found"), "{unknown}");
        assert!(!unknown.contains('\n'), "one line: {unknown}");
        assert!(parse("/add dev-c --on m1 --help").unwrap_err().starts_with("unexpected argument '--help'"));
        assert!(parse("/clone dev-a 'dev c'").unwrap_err().starts_with("invalid value 'dev c' for '<NEW>'"));
    }

    #[test]
    fn move_takes_the_machine_as_a_word_and_the_flags_of_ants_ant_move() {
        let ok = |text: &str| match parse(text) {
            Ok(Command::Slash(Slash::Move(order))) => order,
            other => panic!("{text}: {other:?}"),
        };
        let order = ok("/move @dev-a m2");
        assert_eq!((&order.ant, order.to.as_str(), order.wait), (&user("dev-a"), "m2", Duration::from_mins(40)));
        assert!(order.machine.is_none() && order.settings.is_empty() && !order.check && !order.ignore_missing);
        assert_eq!(ok("/MOVE dev-a  --to m2"), order, "as on the command line");
        let order = ok("/move dev-a m2 --machine m1 --model 'o4 mini' --check --ignore-missing --wait 1h");
        assert_eq!(Value::Object(order.settings), json!({ "model": "o4 mini" }));
        assert_eq!((order.machine, order.wait), (Some("m1".parse().unwrap()), Duration::from_hours(1)));
        assert!(order.check && order.ignore_missing);

        assert_eq!(parse("/move").unwrap_err(), "usage: /move ANT MACHINE [FLAGS]");
        assert_eq!(
            parse("/move dev-a").unwrap_err(),
            "the following required arguments were not provided: --to <MACHINE>"
        );
        assert_eq!(parse("/move dev-a m2 m3").unwrap_err(), "unexpected argument 'm3' found");
        assert!(parse("/move dev-a m2 --colour red").unwrap_err().starts_with("unexpected argument '--colour' found"));
    }

    #[test]
    fn channel_takes_the_words_of_ants_channel() {
        let channel = |text: &str| match parse(text) {
            Ok(Command::Slash(Slash::Channel { channel, manage })) => (channel.to_string(), manage),
            other => panic!("{text}: {other:?}"),
        };
        let none = Change::default;
        let (ops, created) = channel("/channel create ops --member alice,@coder --owner @dev-a");
        let change = Change {
            add: vec![user("alice"), user("coder")],
            messenger: Some(None),
            owner: Some(Some(user("dev-a"))),
            description: Some(None),
            ..none()
        };
        assert_eq!((ops.as_str(), created), ("ops", Manage::Create(change)));
        let (_, set) = channel("/CHANNEL set #ops --default-messenger --description 'Deploys and incidents'");
        let change =
            Change { messenger: Some(None), description: Some(Some("Deploys and incidents".into())), ..none() };
        assert_eq!(set, Manage::Change(change));
        let (_, added) = channel("/channel add ops @dev-b bob");
        assert_eq!(added, Manage::Change(Change { add: vec![user("dev-b"), user("bob")], ..none() }));
        let (_, removed) = channel("/channel remove ops dev-b");
        assert_eq!(removed, Manage::Change(Change { remove: vec![user("dev-b")], ..none() }));
        assert_eq!(channel("/channel delete #ops"), ("ops".into(), Manage::Delete));

        let usage = parse("/channel").unwrap_err();
        assert!(usage.starts_with("usage: /channel create NAME"), "{usage}");
        for refused in ["/channel list", "/channel read ops", "/channel serve", "/channel ops"] {
            assert_eq!(parse(refused).unwrap_err(), usage, "{refused}");
        }
        assert!(parse("/channel set ops").unwrap_err().starts_with("nothing to change: give --member"));
        let missing = parse("/channel add ops").unwrap_err();
        assert!(missing.starts_with("the following required arguments were not provided: <USER>"), "{missing}");
        let flag = parse("/channel create ops --colour red").unwrap_err();
        assert!(flag.starts_with("unexpected argument '--colour' found"), "{flag}");
        assert!(parse("/channel create 'o p s'").unwrap_err().starts_with("invalid value 'o p s'"));
        assert!(parse("/channel create ops --help").unwrap_err().starts_with("unexpected argument '--help'"));
    }

    /// A sample of an argument [`COMMANDS`] names; a new placeholder needs one here.
    fn sample(arg: &str) -> &str {
        match arg {
            "THREAD" | "RUN" => "019a",
            "ID" => "k3f7q2ab",
            "KEY" => "build",
            "SEQ" => "12",
            "TEXT" | "NOTE" | "QUERY" => "ship it",
            "GOAL" => "'triage the new issues'",
            "N" => "2",
            "PICK..." => "2 'after lunch'",
            "DURATION" | "DUR" => "2h",
            "TIME" => "17:00",
            "SINCE" => "1d",
            "NAME" => "eyes",
            "#channel" => "#ops",
            "@user" | "@ANT" => "@dev-b",
            "ANT" => "dev-a",
            "NEW" => "dev-c",
            "MACHINE" => "m1",
            "FLAGS" => "--model gpt-5 --allow 'execute:cargo test*'",
            "PATH" => "notes.txt",
            "ARGS" => r#"{"files": ["a.rs"]}"#,
            "USER,..." => "dev-a,@bob",
            "USER..." => "dev-a @bob",
            "CHANGES" => "--member dev-a,bob --no-owner --description 'Deploys and incidents'",
            "HARNESS" => "claude",
            "MODEL" => "gpt-5",
            "HUMAN" => "@bob",
            "RULE..." => "'dev-a/execute:cargo test*' '*/read:/work/*'",
            "RULE" => "optional",
            "TASK" => "sq-1rm",
            "MILESTONE" => "ms-k4p",
            "PULL" => "quang/ants#7",
            "REPO" => "ants",
            "PREFIX" => "sq",
            "WHO" => "dev-a",
            "WHEN" => "2h",
            "TEAM" => "squid",
            "TITLE" => "'Port the button'",
            "REASON" => "'merged in #7'",
            "EDGE" => "0123456789abcdef",
            "FROM" | "PLACE" => "triage@classify",
            "TO" => "fix",
            "OUTCOME" => "bug",
            literal if literal.starts_with("--") || literal.chars().all(|c| c.is_ascii_lowercase()) => literal,
            other => panic!("no sample for {other}"),
        }
    }

    /// The arguments of `form`: its words, those of a bracketed run, as `[--steps N]`, one.
    fn arguments(form: &str) -> Vec<String> {
        let mut args: Vec<String> = Vec::new();
        let mut open = false;
        for word in form.split_whitespace() {
            match args.last_mut() {
                Some(last) if open => *last = format!("{last} {word}"),
                _ => args.push(word.to_owned()),
            }
            open = (open || word.starts_with('[')) && !word.ends_with(']');
        }
        args
    }

    /// The choices of an argument split at `|`, a choice of fewer words than the first taking the first's leading
    /// words: `--autopilot on|off` is `--autopilot on` or `--autopilot off`.
    fn choices(arg: &str) -> Vec<String> {
        let mut choices = arg.split('|');
        let first: Vec<&str> = choices.next().unwrap_or_default().split_whitespace().collect();
        let rest = choices.map(|choice| {
            let words: Vec<&str> = choice.split_whitespace().collect();
            let lead = &first[..first.len().saturating_sub(words.len())];
            lead.iter().chain(&words).copied().collect::<Vec<_>>().join(" ")
        });
        std::iter::once(first.join(" ")).chain(rest).collect()
    }

    /// The command `name` typed in its `form` with a sample of each argument it requires and no other.
    pub(in crate::tui::command) fn bare(name: &str, form: &str) -> String {
        let required = arguments(form).into_iter().filter(|arg| !arg.starts_with('['));
        let samples = required.map(|arg| {
            let first = arg.split('|').next().unwrap_or_default();
            format!(" {}", first.split_whitespace().map(sample).collect::<Vec<_>>().join(" "))
        });
        format!("/{name}{}", samples.collect::<String>())
    }

    #[test]
    fn every_listed_command_parses_with_its_arguments() {
        for (name, form) in COMMANDS.iter().flat_map(|row| row.args.split(" | ").map(move |f| (row.name, f))) {
            let mut lines = vec![format!("/{name}")];
            for arg in arguments(form) {
                let (alternatives, optional) = match arg.strip_prefix('[').and_then(|a| a.strip_suffix(']')) {
                    Some(arg) => (arg, true),
                    None => (arg.as_str(), false),
                };
                let samples: Vec<String> = choices(alternatives)
                    .iter()
                    .map(|words| words.split_whitespace().map(sample).collect::<Vec<_>>().join(" "))
                    .collect();
                lines = lines
                    .iter()
                    .flat_map(|line| {
                        let given = samples.iter().map(move |sample| format!("{line} {sample}"));
                        optional.then(|| line.clone()).into_iter().chain(given)
                    })
                    .collect();
            }
            for line in lines {
                assert!(parse(&line).is_ok(), "{line}: {:?}", parse(&line));
            }
        }
    }
}
