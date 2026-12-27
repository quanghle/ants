//! `ants ant add NAME --on MACHINE`: the add order ([`AdminOp::Add`]) to the daemon of a machine, which has the ant's
//! key signed by `ants signer` on the order and appends its `[[ant]]` table with the settings given.

use std::time::Duration;

use ants_proto::{AdminOp, Machine, UserId};
use anyhow::{Result, bail};
use async_nats::jetstream;
use serde_json::{Map, Value};

use super::{Admin, Sent};
use crate::connection::Nats;
use crate::serve::AntOptions;
pub use ants_tui::orders::add::settings;

/// The arguments of `ants ant add`, which `/add` of `ants chat` takes too.
#[derive(clap::Args, Debug)]
pub struct Args {
    pub name: UserId,
    /// The machine to run the ant on.
    #[arg(long = "on", value_name = "MACHINE")]
    pub on: Machine,
    #[command(flatten)]
    pub options: Box<AntOptions>,
    /// How long to wait for the daemon's outcome (a duration such as 90s, 10m or 1h).
    #[arg(long, value_name = "DURATION", default_value = "3m", value_parser = ants_proto::duration::parse)]
    pub wait: Duration,
}

/// `ants ant add`: send the order and wait up to `wait` for its outcome.
pub async fn run(nats: &Nats<'_>, args: Args) -> Result<()> {
    let settings = settings(&args.name, &args.options)?;
    let (_, js) = nats.connect("ants-ant-add").await?;
    println!("{}", add(&Admin::of(nats)?, &js, &args.name, args.on, settings, args.wait).await?);
    Ok(())
}

/// Send the add order for `name` with `settings`, signed by `admin`, to `machine`, and wait up to `wait` for its
/// outcome: what it did, or that it is still pending. Fails when the daemon refused it.
pub async fn add(
    admin: &Admin,
    js: &jetstream::Context,
    name: &UserId,
    machine: Machine,
    settings: Map<String, Value>,
    wait: Duration,
) -> Result<String> {
    let op = AdminOp::Add { settings, assistant_of: None };
    let outcome = match admin.send(js, Some(machine.clone()), name, op, wait).await? {
        Sent::Pending(order) => return Ok(super::pending_note(&order)),
        Sent::Refused(_, outcome) => {
            bail!("the daemon of {machine} refused to add {name}: {}", super::reason(&outcome.reason))
        }
        Sent::Applied(_, outcome) => outcome,
    };
    let key = outcome.result.as_ref().and_then(|r| r["key"].as_str()).map(|k| format!(" with key {k}"));
    Ok(format!("{name} added on {machine}{}; its daemon starts it.", key.unwrap_or_default()))
}

#[cfg(test)]
mod tests;
