//! Shared legacy operator commands for the worker node and service.

#![expect(rustdoc::invalid_html_tags, reason = "clap help text names placeholders as <dir>")]
#![cfg_attr(test, expect(clippy::disallowed_methods, reason = "tests read and hear as they please"))]
#![cfg_attr(
    all(test, target_os = "macos"),
    allow(linker_messages, reason = "a debug binary's unwind tables outgrow what ld64 encodes compactly (16 MB)")
)]

// The command line, and how it reaches NATS.
mod buckets;
mod cas;
mod cli;
mod cmd;
mod completions;
mod connection;
mod defaults;
mod files;
mod forge;
mod http;
mod shared;
pub(crate) use ants_tui::text;

// Channels, teams, tasks and tool requests.
mod channel;
mod keeper;
mod tasks;
pub mod teams;
mod tools;

// The full-screen views.
mod live;
mod tty;
mod tui;

// Services: `ants-node daemon` and its schedules, the services' units and reloads, webhooks and notifications.
mod notify;
mod reload;
mod role_args;
mod scheduler;
mod schedules;
mod serve;
mod service;
mod webhook;

// Setting up and checking a team.
pub mod auth;
mod doctor;
mod oidc;

mod admin;
mod ants;
pub mod credentials;
mod messages;
pub mod node;
pub mod people;
mod release;
pub use release::upgrade::{UpgradeArgs, exit as upgrade_exit, replaced as executable_replaced};
pub mod signing;
mod threads;
mod trails;

#[cfg(test)]
mod test_support;

use anyhow::Result;

pub use http::fetch as fetch_http;
pub use role_args::leading;
use role_args::nested;
pub use threads::thread::last_thread;

/// Run the worker node's command line.
pub fn entry() -> Result<()> {
    // A trail worker, `ants subprocess`, serves one request before anything else starts.
    if ants_trail::worker::asked() {
        std::process::exit(ants_trail::worker::main());
    }

    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let (command, mut options) = leading(args.iter());
    if matches!(command, Some("signer" | "init" | "auth" | "enroll" | "bridge" | "webhook" | "serve" | "keeper" | "db"))
    {
        anyhow::bail!("{}: not an ants-node command (use ants-server)", command.unwrap());
    }
    if command == Some("channel") && nested(&mut options) == Some("serve") {
        anyhow::bail!("channel serve: not an ants-node command (use ants-server)");
    }
    execute(None)
}

/// Run a legacy service operator command. The service adds its own listener separately.
pub fn service() -> Result<()> {
    service_args(std::env::args().skip(1).collect())
}

/// Run a legacy service command from its arguments, without an executable name.
pub fn service_args(args: Vec<String>) -> Result<()> {
    let (command, mut options) = leading(args.iter());
    if let Some(command) = command
        && !matches!(
            command,
            "serve"
                | "signer"
                | "keeper"
                | "init"
                | "setup"
                | "auth"
                | "enroll"
                | "bridge"
                | "webhook"
                | "channel"
                | "db"
                | "doctor"
                | "update"
                | "host"
                | "help"
                | "--help"
                | "-h"
                | "--version"
                | "-V"
        )
    {
        anyhow::bail!("{command}: not an ants-server command (see ants-server --help)");
    }
    if command == Some("channel") && nested(&mut options) != Some("serve") {
        anyhow::bail!("channel: only channel serve is an ants-server command");
    }
    if matches!(command, Some("serve" | "db")) {
        anyhow::bail!("{}: the service implementation is owned by a later service task", command.unwrap());
    }
    let service_doctor = command == Some("doctor");
    drop(options);
    let mut args = args;
    if service_doctor {
        args.push("--service-role".into());
    }
    execute(Some(args))
}

fn execute(args: Option<Vec<String>>) -> Result<()> {
    completions::answer();
    let result = run(args);
    messages::progress::flush_logs();
    if let Err(e) = &result
        && e.downcast_ref::<trails::follow::Unread>().is_some()
    {
        eprintln!("Error: {e:?}");
        std::process::exit(trails::follow::UNREAD_STATUS);
    }
    result
}

#[tokio::main(flavor = "current_thread")]
async fn run(args: Option<Vec<String>>) -> Result<()> {
    logging();
    #[cfg(windows)]
    ants_release::remove_old();
    let cli = match args {
        Some(args) => defaults::parse_args(std::iter::once("ants".into()).chain(args.into_iter().map(Into::into))),
        None => defaults::parse(),
    }?;
    cmd::run(cli).await
}

/// Configure the logging of the legacy service and node operator commands.
pub fn logging() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("ANTS_LOG").unwrap_or_else(|_| "info,rmcp=warn".into()),
        )
        .with_writer(messages::progress::log_writer)
        .init();
}
