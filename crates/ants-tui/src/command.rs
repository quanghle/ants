//! The slash command grammar shared by chat and the CLI: rows, common words and clap argument reading.

use ants_proto::{ChannelId, ThreadId, UserId};

pub mod bar;
pub mod drafts;
mod real_bar;
pub use bar::{Draft, Edited, Note, Status, Tone};
pub use drafts::Drafts;
pub use real_bar::{Bar, Staging};

/// What the bar's text belongs to.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Conversation {
    /// No conversation: home, work and the other lists.
    #[default]
    None,
    Thread(ThreadId),
    /// A channel's feed.
    Channel(ChannelId),
    /// The DMs with another human.
    Person(UserId),
}

/// The message or post a send replies to, quoting it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Quoted {
    pub id: ants_proto::Uuid,
    pub quote: ants_proto::Quote,
    /// Whether the message was sealed: only a sealed reply carries its excerpt.
    pub sealed: bool,
}

impl Quoted {
    /// The quote as a reply carries it: a sealed message's excerpt only goes sealed.
    pub fn quote(self, sealed: bool) -> ants_proto::Quote {
        if self.sealed && !sealed { self.quote.withheld() } else { self.quote }
    }
}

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
pub fn first_word(text: &str) -> (&str, &str) {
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

/// `args` read as the command line reads the arguments `T` of its command: words as [`quoted_words`] splits them,
/// those before the first flag without a leading `@`. Or why not: clap's error in a line, None when none was given.
pub fn flags<T: clap::Args>(command: &'static str, args: &str) -> Result<T, Option<String>> {
    let command = clap::Command::new(command).no_binary_name(true).disable_help_flag(true);
    read_words(T::augment_args(command), args, T::from_arg_matches)
}

/// `args` read as the command line reads the subcommands `T` of its command, the first word naming one, as [`flags`]
/// reads them.
pub fn subcommand<T: clap::Subcommand>(command: &'static str, args: &str) -> Result<T, Option<String>> {
    let command = clap::Command::new(command).no_binary_name(true).disable_help_flag(true);
    let command = command.disable_help_subcommand(true).subcommand_required(true);
    let command = T::augment_subcommands(command).mut_subcommands(|sub| sub.disable_help_flag(true));
    read_words(command, args, T::from_arg_matches)
}

/// `args` read by `command` into what `from` makes of its matches, as [`flags`] reads them.
pub fn read_words<T>(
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

/// Resolve `/goto`'s destination without naming a host.
pub fn goto(to: &str) -> Result<Goto, String> {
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
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_grammar_lists_unique_commands_and_keeps_quoted_words() {
        assert!(COMMANDS.iter().any(|row| row.name == "task" && row.needs == Needs::Nothing));
        assert!(COMMANDS.iter().any(|row| row.name == "approve" && row.needs == Needs::Request));
        assert_eq!(COMMANDS.iter().map(|row| row.name).collect::<std::collections::HashSet<_>>().len(), COMMANDS.len());
        assert_eq!(
            quoted_words(" 2  1,3 'after lunch' \"it's\" don't 'open"),
            ["2", "1,3", "after lunch", "it's", "don't", "'open"]
        );
        assert_eq!(goto("#ops"), Ok(Goto::Channel("ops".parse().unwrap())));
        assert!(goto("invalid!").is_err());
    }
}
