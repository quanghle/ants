//! The independently installable CLI; its user commands move here one area at a time.

#![cfg_attr(
    all(any(test, debug_assertions), target_os = "macos"),
    allow(linker_messages, reason = "a debug binary's unwind tables outgrow what ld64 encodes compactly (16 MB)")
)]

use anyhow::Result;
use clap::{Parser, Subcommand};

mod completions;
mod http;
mod remaining;
mod remote;
mod tui;

#[derive(Parser)]
#[command(name = "ants", version, about = "Agent teams messaging from the terminal")]
struct Cli {
    /// Service URL; never a NATS address.
    #[arg(long, global = true, env = "ANTS_SERVER")]
    server: Option<String>,
    /// The device's credentials file.
    #[arg(long, global = true, env = "ANTS_CREDS")]
    creds: Option<std::path::PathBuf>,
    /// The colony profile to use.
    #[arg(long, global = true, env = "ANTS_COLONY", add = clap_complete::engine::ArgValueCompleter::new(completions::colonies))]
    colony: Option<String>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// The client and the service it reaches.
    Doctor(remote::Doctor),
    /// Read the unsigned service version.
    Version,
    /// Pair this device with a service.
    Login(remote::Login),
    /// The human's terminal UI.
    Chat(remote::Chat),
    /// Send a message as the CLI's human.
    Ask(remote::Ask),
    /// Reply on the thread of a task waiting on the human.
    Reply(remote::Reply),
    /// Read unread messages.
    Inbox(remote::Inbox),
    /// Read and manage threads.
    Thread(remote::Thread),
    /// Post to a channel.
    Post(remote::Post),
    /// Read or write shared thread notes.
    Notes(remote::Notes),
    /// React to a message.
    React(remote::React),
    /// Answer a human question.
    Answer(remote::Answer),
    /// List unanswered questions.
    Questions(remote::Questions),
    /// List or decide tool requests.
    Tools(remote::Tools),
    /// Read or replay dead letters.
    Dead(remote::Dead),
    /// Read an ant's queue.
    Queue(remote::Queue),
    /// Cancel a running prompt.
    Cancel(remote::Cancel),
    /// Withdraw a queued message.
    Withdraw(remote::Withdraw),
    /// Read and manage channels.
    Channel(remote::Channel),
    /// Read colony settings or manage local colony profiles.
    Colony(remote::Colony),
    /// Download an attachment.
    Attachment(remote::Attachment),
    /// Read and manage teams.
    Team(remote::Team),
    /// Read and manage tasks.
    Task(remote::Task),
    /// Read boards.
    Board(remote::Board),
    /// Read and manage milestones.
    Milestone(remote::Milestone),
    /// Read and manage trails.
    Trail(remote::Trail),
    /// Manage the human's assistant and consent.
    Assistant(remote::Assistant),
    /// Manage reminders.
    Remind(remote::Remind),
    /// Read or change notification preferences.
    Notify(remote::Notify),
    /// Read token and cost spend.
    Spend(remote::Spend),
    /// Ask the configured summary ant for a digest.
    Digest(remote::Digest),
    /// Show the home status.
    Status(remote::Status),
    /// Watch live progress.
    Watch(remote::Watch),
    /// Read an ant or send an admin order.
    Ant(remote::Ant),
    /// List machines.
    Machines(remote::Machines),
    /// Renew this device's credentials.
    Renew(remote::Renew),
    /// Manage this device's keys.
    Keys(remote::Keys),
    /// Print or install dynamic shell completions for the independent CLI.
    Completions {
        /// Shell (default: the one $SHELL names).
        #[arg(required_unless_present = "install")]
        shell: Option<ants_native::completions::Shell>,
        /// Write the script where the shell loads it from.
        #[arg(long)]
        install: bool,
    },
    /// Replace only the CLI with a release checked against SHA256SUMS.
    Update(ants_release::UpdateArgs),
}

fn main() -> Result<()> {
    completions::answer();
    #[cfg(windows)]
    ants_release::remove_old();
    tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(run())
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    let command = cli.command;
    match command {
        Some(Command::Completions { shell, install }) => ants_native::completions::run(shell, install),
        Some(Command::Update(args)) => {
            let (nats, available, _) = ants_release::run(args).await?;
            anyhow::ensure!(nats.is_none(), "the CLI never installs nats-server");
            if available {
                std::process::exit(ants_release::AVAILABLE_EXIT_CODE);
            }
            Ok(())
        }
        Some(Command::Version) => {
            remote::run(
                "version",
                remote::Args::default(),
                cli.server.as_deref(),
                cli.creds.as_deref(),
                cli.colony.as_deref(),
            )
            .await
        }
        Some(command) => {
            let (name, args) = match command {
                Command::Doctor(a) => ("doctor", a.into()),
                Command::Login(a) => ("login", a.into()),
                Command::Chat(a) => ("chat", a.into()),
                Command::Ask(a) => ("ask", a.into()),
                Command::Reply(a) => ("reply", a.into()),
                Command::Inbox(a) => ("inbox", a.into()),
                Command::Thread(a) => ("thread", a.into()),
                Command::Post(a) => ("post", a.into()),
                Command::Notes(a) => ("notes", a.into()),
                Command::React(a) => ("react", a.into()),
                Command::Answer(a) => ("answer", a.into()),
                Command::Questions(a) => ("questions", a.into()),
                Command::Tools(a) => ("tools", a.into()),
                Command::Dead(a) => ("dead", a.into()),
                Command::Queue(a) => ("queue", a.into()),
                Command::Cancel(a) => ("cancel", a.into()),
                Command::Withdraw(a) => ("withdraw", a.into()),
                Command::Channel(a) => ("channel", a.into()),
                Command::Colony(a) => ("colony", a.into()),
                Command::Attachment(a) => ("attachment", a.into()),
                Command::Team(a) => ("team", a.into()),
                Command::Task(a) => ("task", a.into()),
                Command::Board(a) => ("board", a.into()),
                Command::Milestone(a) => ("milestone", a.into()),
                Command::Trail(a) => ("trail", a.into()),
                Command::Assistant(a) => ("assistant", a.into()),
                Command::Remind(a) => ("remind", a.into()),
                Command::Notify(a) => ("notify", a.into()),
                Command::Spend(a) => ("spend", a.into()),
                Command::Digest(a) => ("digest", a.into()),
                Command::Status(a) => ("status", a.into()),
                Command::Watch(a) => ("watch", a.into()),
                Command::Ant(a) => ("ant", a.into()),
                Command::Machines(a) => ("machines", a.into()),
                Command::Renew(a) => ("renew", a.into()),
                Command::Keys(a) => ("keys", a.into()),
                Command::Version | Command::Completions { .. } | Command::Update(_) => unreachable!(),
            };
            remote::run(name, args, cli.server.as_deref(), cli.creds.as_deref(), cli.colony.as_deref()).await
        }
        None => {
            use std::io::IsTerminal as _;
            if std::io::stdin().is_terminal() && std::io::stdout().is_terminal() {
                remote::run(
                    "chat",
                    remote::Args::default(),
                    cli.server.as_deref(),
                    cli.creds.as_deref(),
                    cli.colony.as_deref(),
                )
                .await
            } else {
                use clap::CommandFactory as _;
                Cli::command().print_help()?;
                println!();
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory as _;

    #[test]
    fn the_cli_has_no_bus_options() {
        let cli = Cli::command();
        let names: Vec<_> = cli.get_arguments().map(|arg| arg.get_long().unwrap_or_default()).collect();
        assert!(names.contains(&"server"));
        assert!(names.contains(&"creds"));
        assert!(names.contains(&"colony"));
        assert!(!names.contains(&"nats"));
        assert!(!names.contains(&"js-domain"));
    }

    #[test]
    fn the_cli_updates_only_itself_with_version_flags() {
        let cli = Cli::try_parse_from(["ants", "update", "--check", "--pre", "--version", "v9.0.0"]).unwrap();
        assert!(matches!(cli.command, Some(Command::Update(_))));
        let help = Cli::command().find_subcommand_mut("update").unwrap().render_help().to_string();
        assert!(help.contains("--check") && help.contains("--version") && help.contains("--pre"), "{help}");
        assert!(!help.contains("--nats"));
    }

    fn long_flags(command: &clap::Command, path: &str, flags: &mut std::collections::BTreeMap<String, String>) {
        for arg in command.get_arguments().filter(|arg| !arg.is_hide_set()) {
            if let Some(long) = arg.get_long().filter(|long| !["help", "version"].contains(long)) {
                flags.entry((*long).to_owned()).or_insert_with(|| path.to_owned());
            }
        }
        for sub in command.get_subcommands().filter(|sub| !sub.is_hide_set()) {
            long_flags(sub, &format!("{path} {}", sub.get_name()), flags);
        }
    }

    fn markdown(dir: &std::path::Path, text: &mut String) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                markdown(&path, text);
            } else if path.extension().is_some_and(|ext| ext == "md") {
                text.push_str(&std::fs::read_to_string(&path).unwrap());
            }
        }
    }

    fn names(text: &str, flag: &str) -> bool {
        text.match_indices(flag)
            .any(|(at, _)| !text[at + flag.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '-'))
    }

    #[test]
    fn readme_or_docs_name_every_cli_long_flag() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let readme = std::fs::read_to_string(root.join("README.md")).unwrap();
        let cli_docs = std::fs::read_to_string(root.join("docs/cli.md")).unwrap();
        assert!(names(&readme, "--server"), "README.md names the CLI service URL");
        assert!(
            names(&cli_docs, "--server") && cli_docs.contains("ANTS_SERVER"),
            "docs/cli.md names --server and ANTS_SERVER"
        );
        let mut docs = readme;
        markdown(&root.join("docs"), &mut docs);
        let mut flags = std::collections::BTreeMap::new();
        long_flags(&Cli::command(), "ants", &mut flags);
        assert!(flags.contains_key("server"), "the CLI parser is included");
        let missing: Vec<_> = flags
            .iter()
            .filter(|(flag, _)| !names(&docs, &format!("--{flag}")))
            .map(|(flag, path)| format!("--{flag} ({path})"))
            .collect();
        assert!(missing.is_empty(), "named in neither README.md nor docs/: {}", missing.join(", "));
    }
}
