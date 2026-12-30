//! Parity of ants chat with the command line and the MCP tools. `CLI` maps each command of `ants`, and
//! `MCP` each MCP tool supplied by the host, to where ants chat does or shows the same,
//! or to why it has none; the tests fail on a command or tool without a row, on a row naming none, and on a slash
//! command or key ants chat lacks. As every key a view takes has a row in the key table, a command
//! or tool added comes with its place in ants chat, the reason it has none, or the bd issue of the gap.
//!
//! A tool is mapped to where a human does or sees in ants chat what it does for an ant: `ask_human` to answering
//! questions. The tools of an ant's provider are left out: sense asks nothing of humans (requirement ants-x39hk.1); the
//! proposals of its dreams on the trail map show in `/trail map`, as `ants trail map` lists them.

use super::command::COMMANDS;
use super::key::Key;
use super::keymap::View;

use Chat::{Exempt, Missing, Press, Shown, Slash};

/// Where ants chat does or shows what a command or tool does, or why it does not.
#[derive(Debug, Clone, Copy)]
enum Chat {
    /// Slash commands of [`COMMANDS`], without their `/`, separated by spaces.
    Slash(&'static str),
    /// A key of a view: the row supplied by the host, by its short text.
    Press(View, Key, &'static str),
    /// The view, pane or place doing or showing it, in words.
    Shown(&'static str),
    /// Why ants chat has none.
    Exempt(&'static str),
    /// A gap to close: the bd issue tracking it. No row names one while every command has its place.
    #[expect(dead_code, reason = "a row names a gap only while one is open")]
    Missing(&'static str),
}

const SERVICE: &str = "a service, run on its own";
const CREDENTIALS: &str = "the credentials files and keys of the machine running it";
const MACHINE: &str = "sets up or checks the machine running it";
const MOVING: &str = "moves an ant to another bus: files, config file and provider data of the machine running it";
const SEND: &str = "the command bar: `@user TEXT` starts a thread, a text alone replies on the open one";
const POST: &str = "the command bar: `#channel TEXT` posts to a channel";

/// Each command of `ants` by its words (`trail run`), or the commands starting with the same words (`auth`), and where
/// ants chat has it: a command takes the row of the most words it starts with.
const CLI: &[(&str, Chat)] = &[
    ("ask", Shown("the command bar: `@user TEXT`, a text alone going to the assistant or the messenger; /forward")),
    (
        "reply",
        Shown("Work: `r` on a task waiting on this human opens its attempt's thread, where a text alone replies"),
    ),
    ("inbox", Shown("home: the replies not read yet, read once their thread shows; `u` marks them unread")),
    ("questions", Shown("home: the questions to the human not answered yet, each with its options to pick from")),
    ("colony", Shown("the nav's ants with their states, and the ant view of each")),
    ("colony set", Slash("colony")),
    ("colony list", Slash("colony")),
    ("colony use", Slash("colony")),
    ("colony add", Exempt("edits the config file of the machine running it: /colony use switches among the colonies")),
    (
        "colony remove",
        Exempt("edits the config file of the machine running it: /colony use switches among the colonies"),
    ),
    ("ant show", Shown("the ant view, which an ant of the nav opens")),
    ("ant orders", Shown("the ant view's settings pane, listing the latest admin orders to the ant")),
    ("ant add", Slash("add")),
    ("ant clone", Slash("clone")),
    ("ant move", Slash("move")),
    ("ant moves", Shown("the ant view's now column, which tells the ant's move in progress")),
    ("ant retire", Slash("retire")),
    ("ant set", Press(View::Settings, Key::Enter, "change")),
    ("ant avatar", Shown("the ant view's avatar head; its seed and colour change from the command line")),
    ("ant sense-id", Exempt("settles the sense id of an ant's home, on the machine whose config file lists the ant")),
    ("ant memories", Shown("the ant view's memories pane")),
    ("ant mcp", Shown("the ant view's MCP pane, where `s` signs in to a server")),
    ("ant restart", Press(View::Ant, Key::Char('r'), "restart")),
    ("ant pause", Press(View::Ant, Key::Char('p'), "(un)pause")),
    ("ant resume", Press(View::Ant, Key::Char('p'), "(un)pause")),
    ("ant stop-trail", Shown("/trail stop RUN, by request while the conductor's daemon is up rather than by order")),
    (
        "ant resume-trail",
        Shown(
            "/trail resume RUN with the same limit options, by request while the conductor's daemon is up rather than \
             by order",
        ),
    ),
    ("ant export", Exempt(MOVING)),
    ("ant import", Exempt(MOVING)),
    ("ant unseal", Exempt(MOVING)),
    ("machines", Exempt("an inventory of the machines' daemons for operators; the ant view names an ant's machine")),
    ("spend", Shown("home's summary line and the ant view that UTC day; work's SPEND and the thread's side panel")),
    ("post", Shown("the command bar: `#channel TEXT`, or a text alone in a channel's view")),
    ("channel create", Slash("channel")),
    ("channel set", Press(View::Channel, Key::Char('M'), "members")),
    ("channel add", Press(View::Channel, Key::Char('M'), "members")),
    ("channel remove", Press(View::Channel, Key::Char('M'), "members")),
    ("channel list", Shown("the nav's channels, with their unread posts and @mentions")),
    ("channel notify", Slash("notify")),
    ("channel read", Shown("a channel's view, which a channel of the nav opens, marking its posts read")),
    ("channel delete", Slash("channel")),
    ("channel serve", Exempt(SERVICE)),
    ("team create", Press(View::Team, Key::Char('n'), "new team")),
    ("team set", Press(View::Team, Key::Char('M'), "manage")),
    ("team add", Press(View::Team, Key::Char('M'), "manage")),
    ("team remove", Press(View::Team, Key::Char('M'), "manage")),
    ("team delete", Press(View::Team, Key::Char('D'), "delete")),
    ("team repair", Exempt("repairs a stored team directory breaking the rules, which ants chat cannot read to show")),
    ("team list", Shown("the nav's teams, as a forest, each with how many ants it holds")),
    ("team show", Shown("a team's view, which a team of the nav opens: its header and members tree")),
    ("task create", Press(View::Board, Key::Char('c'), "create")),
    ("task update", Slash("task")),
    ("task add-reference", Slash("task")),
    ("task remove-reference", Slash("task")),
    ("task add-dependency", Slash("task")),
    ("task remove-dependency", Slash("task")),
    ("task show", Press(View::Board, Key::Enter, "show")),
    ("task list", Slash("task")),
    ("task ready", Slash("task")),
    ("task why", Slash("task")),
    ("task assign", Press(View::Board, Key::Char('a'), "assign")),
    ("task defer", Slash("task")),
    ("task undefer", Slash("task")),
    ("task close", Slash("task")),
    ("task handoff", Slash("task")),
    ("task hold", Slash("task")),
    ("task resume", Slash("task")),
    ("task abandon", Slash("task")),
    ("task reopen", Slash("task")),
    ("task accept", Slash("task")),
    ("task history", Slash("task")),
    ("task supply-input", Press(View::Board, Key::Char('i'), "supply input")),
    ("board create", Slash("board")),
    ("board set", Slash("board")),
    (
        "board list",
        Shown("the nav's boards under Work, each with its open tasks, its pause, its stalled and its triage"),
    ),
    ("board show", Shown("a board's view, which a board of the nav opens, read again every while as --follow does")),
    ("board blockers", Slash("board")),
    ("milestone", Slash("milestone")),
    ("milestone list", Shown("Work: Milestones, each with its phase, target, focus and progress")),
    ("milestone show", Shown("Work: Milestones, a milestone opened: its boards, scope, holds and removal watch")),
    ("board pause", Press(View::Board, Key::Char('p'), "(un)pause")),
    ("board resume", Press(View::Board, Key::Char('p'), "(un)pause")),
    ("notes", Slash("notes")),
    ("react", Slash("react")),
    ("answer", Slash("answer")),
    ("thread list", Shown("work: the threads by state, which the nav's work opens")),
    ("thread show", Shown("the thread view")),
    ("thread search", Slash("search")),
    ("thread title", Slash("title")),
    ("thread tldr", Slash("tldr")),
    ("thread pin", Slash("pin")),
    ("thread unpin", Slash("unpin")),
    ("thread archive", Slash("archive")),
    ("thread unarchive", Slash("unarchive")),
    ("thread done", Slash("done")),
    ("thread undone", Slash("undone")),
    ("thread mute", Slash("mute")),
    ("thread unmute", Slash("unmute")),
    ("trail save", Exempt("saves a trail from a .py file of the machine running it")),
    ("trail rm", Exempt("removes a saved trail, as the command line saves them")),
    ("trail list", Slash("trail")),
    ("trail show", Slash("trail")),
    ("trail tips", Slash("trail")),
    ("trail run", Slash("trail")),
    ("trail runs", Slash("trail")),
    ("trail stop", Slash("trail")),
    ("trail resume", Slash("trail")),
    ("trail credit", Slash("trail")),
    ("trail map", Slash("trail")),
    ("trail place", Slash("trail")),
    ("digest", Slash("digest")),
    ("attachment get", Slash("save")),
    ("notify", Slash("notify")),
    ("remind set", Slash("remind")),
    ("remind list", Slash("reminders")),
    ("remind clear", Slash("unremind")),
    ("schedule list", Slash("schedules")),
    ("assistant enable", Slash("assistant")),
    ("assistant disable", Slash("assistant")),
    ("assistant show", Slash("assistant")),
    ("assistant set", Slash("assistant")),
    ("assistant clear", Slash("assistant")),
    ("assistant allow", Slash("assistant")),
    ("assistant confirm", Press(View::Held, Key::Char('a'), "confirm")),
    ("assistant seal", Exempt("the assistant's enrollment as a device of the human, with a key of this machine")),
    ("assistant key", Exempt("prints or makes the encryption key of an ant of this machine's config file")),
    ("watch", Shown("the ant view's now column, as `ants watch ANT` follows an ant, and a thread's live tool calls")),
    ("chat", Exempt("ants chat itself")),
    ("status", Shown("home's summary line and the nav's counts: what waits, the ants busy, the spend that UTC day")),
    ("dash", Exempt("another terminal UI, whose threads, progress, ants and tool requests ants chat shows too")),
    ("cancel", Slash("cancel")),
    ("queue", Shown("the ant view's queue pane")),
    ("withdraw", Press(View::Thread, Key::Char('W'), "withdraw")),
    ("init", Exempt("creates the hub's stream and buckets, as any connection with a human's credentials does")),
    ("tools list", Shown("home's tool request cards; on a thread, Ctrl-L lists those waiting there")),
    ("tools show", Press(View::Home, Key::Enter, "open")),
    ("tools approve", Slash("approve")),
    ("tools reject", Slash("reject")),
    ("dead list", Shown("the thread view's `gave up` lines and home's stuck threads")),
    ("dead replay", Slash("dead")),
    ("dead drop", Slash("dead")),
    ("dead watch", Exempt(SERVICE)),
    ("daemon", Exempt(SERVICE)),
    ("add", Exempt("run on the ant's machine, where its config file and key stay")),
    ("retire", Slash("retire")),
    ("enroll list", Press(View::Home, Key::Char('c'), "creds")),
    ("enroll approve", Press(View::Credentials, Key::Char('a'), "approve")),
    ("enroll renewals", Press(View::Home, Key::Char('c'), "creds")),
    ("enroll renew", Press(View::Credentials, Key::Char('a'), "approve")),
    ("enroll reject", Press(View::Credentials, Key::Char('r'), "reject")),
    ("signer", Exempt(SERVICE)),
    ("keeper", Exempt(SERVICE)),
    ("login", Exempt("registers this device, before ants chat has credentials to connect with")),
    ("renew", Exempt(CREDENTIALS)),
    ("keys", Exempt(CREDENTIALS)),
    ("mcp", Exempt("the stdio bridge a daemon starts for its harness")),
    ("harness", Exempt("talks to a harness of this machine, without NATS")),
    ("doctor", Exempt(MACHINE)),
    ("setup", Exempt(MACHINE)),
    ("completions", Exempt("shell completions")),
    ("update", Exempt("replaces this executable")),
    ("auth", Exempt("issues and revokes credentials with the team's keys, on the machine holding them")),
    ("leaf", Exempt("the leaf node of the machine running it")),
    ("bridge", Exempt(SERVICE)),
    ("webhook", Exempt("the webhooks service, its push sinks and webhooks, where its config file and credentials are")),
    ("hook", Exempt(SERVICE)),
];

fn cli() -> impl Iterator<Item = &'static (&'static str, Chat)> {
    CLI.iter()
}

/// Each MCP tool of ants' own, and where a human does or sees in ants chat what it does for an ant.
const MCP: &[(&str, Chat)] = &[
    ("send_message", Shown(SEND)),
    ("handoff", Exempt("an ant's own turn: it hands work to itself on another thread")),
    ("ask_human", Slash("answer")),
    ("ask_ant", Shown(SEND)),
    ("check_inbox", Shown("home: the replies not read yet")),
    ("list_ants", Shown("the nav's ants")),
    ("route", Exempt("finds an ant by colony capability; a human picks one among the nav's ants, which show theirs")),
    ("react", Slash("react")),
    ("list_reactions", Shown("the reactions under each message of the thread view")),
    ("suggest_thread_title", Slash("title")),
    ("complete", Exempt("an ant's own turn: it ends without a reply")),
    ("attach_to_reply", Slash("attach")),
    ("post_notes", Slash("notes")),
    ("read_notes", Shown("the thread view, the notes among the messages")),
    ("read_attachment", Press(View::Thread, Key::Char('o'), "open file")),
    ("post_channel", Shown(POST)),
    ("manage_channel", Press(View::Channel, Key::Char('M'), "members")),
    ("list_teams", Shown("the nav's teams, and a team's view with its members tree")),
    ("manage_team", Press(View::Team, Key::Char('M'), "manage")),
    ("task", Slash("task")),
    ("milestone", Slash("milestone")),
    ("task_wait", Exempt("an ant's own turn: it parks the task it holds on a wait")),
    ("task_done", Exempt("an ant's own turn: it closes the task it holds")),
    ("task_release", Exempt("an ant's own turn: it leaves the task it holds")),
    ("escalate", Press(View::Home, Key::Char('g'), "grant")),
    ("decide_approval", Slash("approve reject")),
    ("request_ant", Slash("add")),
    ("retire_ant", Slash("retire")),
    ("run_trail", Slash("trail")),
    (
        "trail_status",
        Shown("/trail runs, and the steps a run's thread lists, with its wait on its navigator in the side panel"),
    ),
    ("stop_trail", Slash("trail")),
    (
        "change_route",
        Shown("a run's route, with each move's kind, mover and reason: /trail show RUN and the side panel"),
    ),
    (
        "navigate",
        Shown(
            "a run's route, each fork with its navigator, outcome and reason, and the wait on its navigator: /trail \
             show RUN and the side panel",
        ),
    ),
    ("leave_tip", Shown("a trail's tips, beside its runs: /trail tips NAME")),
    ("vote_tip", Shown("the votes of a trail's tips, beside its runs: /trail tips NAME")),
    ("trail_tips", Slash("trail")),
    ("save_trail", Shown("who saved a trail, and from which run: /trail list, /trail show NAME")),
    ("remove_trail", Shown("the saved trails: /trail list")),
    ("rate_trail", Shown("a trail's ratings, beside its runs: /trail show NAME, /trail runs")),
    (
        "find_trails",
        Shown(
            "the trails with their ratings: /trail list; the edges leaving a place, and the proposals of the ants' \
             dreams touching it: /trail map PLACE",
        ),
    ),
    ("human_queue", Shown("home: what waits on the human")),
    ("answer_for_human", Slash("answer")),
    ("send_for_human", Shown(SEND)),
    ("post_for_human", Shown(POST)),
    ("notes_for_human", Slash("notes")),
    ("react_for_human", Slash("react")),
    ("decide_for_human", Slash("approve reject")),
    ("queue_for_human", Shown("the ant view's queue pane")),
    ("cancel_for_human", Slash("cancel")),
    ("withdraw_for_human", Press(View::Thread, Key::Char('W'), "withdraw")),
    ("order_for_human", Shown("the ant view: `r` restarts, `p` (un)pauses; its memories and settings panes")),
    ("describe_channel_for_human", Press(View::Channel, Key::Char('M'), "members")),
    ("title_for_human", Slash("title")),
    ("done_for_human", Slash("done")),
    ("mark_for_human", Slash("pin unpin archive unarchive")),
    ("snooze_for_human", Slash("snooze")),
];

/// The visible commands of `ants` that run without a subcommand, by their words after `ants`: those that take none,
/// and those whose subcommands are optional (`ants colony`, beside `ants colony set`).
fn commands(command: &clap::Command) -> Vec<String> {
    fn walk(command: &clap::Command, words: &mut Vec<String>, found: &mut Vec<String>) {
        for sub in command.get_subcommands().filter(|c| !c.is_hide_set() && c.get_name() != "help") {
            words.push(sub.get_name().to_owned());
            if !sub.has_subcommands() || !sub.is_subcommand_required_set() {
                found.push(words.join(" "));
            }
            if sub.has_subcommands() {
                walk(sub, words, found);
            }
            words.pop();
        }
    }
    let mut found = Vec::new();
    walk(command, &mut Vec::new(), &mut found);
    found
}

/// The row of [`CLI`] `command` takes: that of the most words it starts with.
fn row(command: &str) -> Option<&'static str> {
    let starts = |words: &str| command.strip_prefix(words).is_some_and(|rest| rest.is_empty() || rest.starts_with(' '));
    cli().map(|(words, _)| *words).filter(|words| starts(words)).max_by_key(|words| words.len())
}

/// Fail listing the `problems` found, if any, with how to write a row.
fn fail_on(problems: &[String]) {
    assert!(
        problems.is_empty(),
        "ants chat parity (crates/ants/src/tui/parity.rs):\n{}\n\nA row says where ants chat has it: Slash(\"name\") \
         for slash commands of COMMANDS (crates/ants/src/tui/command/parse.rs), Press(View, Key, \"short\") for a key \
         of the key table (crates/ants/src/tui/keymap/table.rs), Shown(\"…\") naming the view or pane, Exempt(\"why ants \
         chat has none\"), or Missing(\"ants-…\") naming the bd issue of the gap.",
        problems.join("\n")
    );
}

/// Check the CLI commands against the shared rows.
pub fn commands_have_rows(command: &clap::Command) {
    let commands = commands(command);
    assert!(commands.iter().any(|c| c == "trail run"), "the commands are read: {commands:?}");
    let problems: Vec<_> = commands
        .iter()
        .filter(|c| row(c).is_none())
        .map(|c| format!("no row in CLI for `ants {c}`: add (\"{c}\", …), or a row for the words it starts with"))
        .collect();
    fail_on(&problems);
}

/// Check that every CLI row still names a command.
pub fn rows_have_commands(command: &clap::Command) {
    let commands = commands(command);
    let rows: Vec<_> = cli().collect();
    let mut problems = Vec::new();
    for (at, (words, _)) in rows.iter().enumerate() {
        if rows[..at].iter().any(|(earlier, _)| earlier == words) {
            problems.push(format!("two rows for \"{words}\" in CLI: remove one"));
        } else if !commands.iter().any(|c| row(c) == Some(*words)) {
            problems.push(format!(
                "the row \"{words}\" of CLI names no command of `ants`, nor words starting one that no longer row \
                 takes: remove it, or rename it after the command"
            ));
        }
    }
    fail_on(&problems);
}

/// Check the host's own MCP tools against the shared rows.
pub fn tools_have_rows(tools: &std::collections::HashSet<String>) {
    let mut missing: Vec<_> = tools.iter().filter(|t| !MCP.iter().any(|(name, _)| name == t)).collect();
    missing.sort();
    let mut problems: Vec<_> = missing
        .into_iter()
        .map(|t| {
            format!(
                "no row in MCP for the tool `{t}`: add (\"{t}\", …), naming where a human does or sees in ants chat \
                 what it does for an ant"
            )
        })
        .collect();
    for (at, (name, _)) in MCP.iter().enumerate() {
        if MCP[..at].iter().any(|(earlier, _)| earlier == name) {
            problems.push(format!("two rows for \"{name}\" in MCP: remove one"));
        } else if !tools.contains(*name) {
            problems.push(format!(
                "the row \"{name}\" of MCP names no tool supplied by the host: remove it, or rename it \
                 after the tool"
            ));
        }
    }
    fail_on(&problems);
}

/// The independent binary's own command and positional-operation surface, without the operator's old commands.
pub fn independent(
    commands: &[String],
    tools: &std::collections::HashSet<String>,
    keys: impl Fn(View) -> Vec<(Key, &'static str)>,
) {
    let mut problems = Vec::new();
    let own = [
        ("version", Exempt("prints the service version without an authenticated chat session")),
        ("ant", Shown("the nav's ants")),
        ("ant list", Shown("the nav's ants")),
        ("thread", Shown("work's threads")),
        ("channel", Shown("the nav's channels")),
        ("attachment", Slash("save")),
        ("team", Shown("the nav's teams")),
        ("task", Slash("task")),
        ("board", Shown("work's boards")),
        ("assistant", Slash("assistant")),
        ("trail", Slash("trail")),
        ("trail start", Slash("trail")),
        (
            "trail rate",
            Exempt("direct rating is CLI-only; /trail credit credits a run and /trail show summarizes trail ratings"),
        ),
        ("trail ratings", Shown("/trail show TRAIL summarizes trail ratings")),
        ("board tasks", Shown("a board's tasks")),
        ("task note", Slash("task")),
        ("milestone create", Slash("milestone")),
        ("milestone invite", Slash("milestone")),
        ("milestone accept", Slash("milestone")),
        ("milestone decline", Slash("milestone")),
        ("milestone leave", Slash("milestone")),
        ("milestone remove", Slash("milestone")),
        ("milestone scope-add", Slash("milestone")),
        ("milestone blocker", Slash("milestone")),
        ("milestone target", Slash("milestone")),
        ("milestone attest-containment", Slash("milestone")),
        ("milestone resolve-disarm", Slash("milestone")),
        ("milestone activate", Slash("milestone")),
        ("milestone freeze", Slash("milestone")),
        ("milestone complete", Slash("milestone")),
        ("milestone focus", Slash("milestone")),
        ("milestone policy", Slash("milestone")),
        ("milestone exception", Slash("milestone")),
        ("milestone candidate", Slash("milestone")),
        ("milestone carryover", Slash("milestone")),
        ("milestone resolve-late-merge", Slash("milestone")),
        ("channel show", Shown("the channel view")),
        ("login list", Press(View::Home, Key::Char('c'), "creds")),
        ("login approve", Press(View::Credentials, Key::Char('a'), "approve")),
        ("login reject", Press(View::Credentials, Key::Char('r'), "reject")),
        ("assistant enable", Exempt("local/operator-owned; use ants-node")),
        ("assistant disable", Exempt("local/operator-owned; use ants-node")),
        ("assistant key", Exempt("local/operator-owned; use ants-node")),
        ("assistant seal", Slash("assistant")),
        ("notify status", Slash("notify")),
        ("notify show", Slash("notify")),
        ("notify snooze", Slash("notify")),
        ("notify resume", Slash("notify")),
        ("tools decide", Slash("approve reject")),
        ("dead", Shown("the thread view's gave up lines")),
        ("tools", Shown("home's tool request cards")),
        ("remind", Slash("reminders")),
        ("keys list", Exempt(CREDENTIALS)),
        ("keys store", Exempt(CREDENTIALS)),
        ("keys unstore", Exempt(CREDENTIALS)),
        ("keys remove", Exempt(CREDENTIALS)),
    ];
    for command in commands {
        let at = own
            .iter()
            .find(|(name, _)| *name == command)
            .map(|(_, chat)| chat)
            .or_else(|| cli().find(|(name, _)| *name == command).map(|(_, chat)| chat));
        if at.is_none() {
            problems.push(format!("no independent chat row for `ants {command}`"));
        }
        if matches!(at, Some(Missing(_))) {
            problems.push(format!("open gap for independent `ants {command}`"));
        }
        if let Some(Slash(names)) = at {
            for name in names.split_whitespace() {
                if !COMMANDS.iter().any(|row| row.name == name) {
                    problems.push(format!("no /{name} for independent `ants {command}`"));
                }
            }
        }
        if let Some(Press(view, key, short)) = at
            && !keys(*view).contains(&(*key, *short))
        {
            problems.push(format!("no {short} key for independent `ants {command}`"));
        }
    }
    for (name, chat) in MCP {
        if matches!(chat, Missing(_)) {
            problems.push(format!("open gap for MCP tool {name}"));
        }
    }
    tools_have_rows(tools);
    fail_on(&problems);
}

/// Check each mapped place against the host's key table and shared slash grammar.
pub fn places_exist(keys: impl Fn(View) -> Vec<(Key, &'static str)>) {
    let rows = cli().map(|(words, chat)| ("CLI", words, chat)).chain(MCP.iter().map(|(n, c)| ("MCP", n, c)));
    let mut problems = Vec::new();
    for (table, name, chat) in rows {
        let at = format!("the row \"{name}\" of {table}");
        match *chat {
            Slash(names) if names.trim().is_empty() => problems.push(format!("{at} names no slash command")),
            Slash(names) => problems.extend(
                names
                    .split_whitespace()
                    .filter(|slash| !COMMANDS.iter().any(|row| row.name == *slash))
                    .map(|slash| format!("{at}: no /{slash} in COMMANDS: name a command listed there")),
            ),
            Press(view, key, short) => {
                if !keys(view).iter().any(|(taken, label)| *taken == key && *label == short) {
                    problems.push(format!(
                        "{at}: no row of View::{view:?} in the key table takes {key:?} with the short text \
                         \"{short}\": name the key and short text of a row there"
                    ));
                }
            }
            Shown(text) | Exempt(text) if text.trim().is_empty() => problems.push(format!("{at} says nothing")),
            Shown(_) | Exempt(_) => {}
            Missing(gap) => {
                if !gap.strip_prefix("ants-").is_some_and(|id| !id.is_empty() && !id.contains(' ')) {
                    problems.push(format!("{at}: Missing names the bd issue of the gap (\"ants-…\")"));
                }
            }
        }
    }
    fail_on(&problems);
}
