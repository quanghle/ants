//! `ants host operator`: the operator-key service of a shared host, and the offline initialization of the operator
//! that precedes it.
//!
//! The operator's root key stays offline: [`init::offline`] makes it with a delegated signing key, which the service
//! alone holds online, and the NATS server's operator JWT, that requires every account JWT to be signed by a signing
//! key (`strict_signing_key_usage`). The service ([`service::serve`]) signs and pushes the two NATS accounts of each colony of
//! the host ([`accounts`]), to the full resolver of the host's NATS server through its system account ([`sys`]),
//! recording each colony in a database of its own ([`db`]), for requests of the other services of the host over a
//! Unix socket or optional mutual TLS listener ([`rpc`]).

use std::path::PathBuf;

use anyhow::{Context as _, Result, bail};
use clap::{Args, Subcommand};

pub(crate) mod accounts;
pub(crate) mod config;
pub(crate) mod db;
pub(crate) mod init;
pub(super) mod mtls;
pub(crate) mod rpc;
pub(crate) mod service;
pub(crate) mod sys;

/// `ants host operator`.
#[derive(Args, Debug)]
pub(crate) struct OperatorArgs {
    /// The service's configuration (operator.toml): where it listens, the NATS server it pushes accounts to, its keys,
    /// its database, the services it serves and the limits of each tier of colony. Needed to serve, and by
    /// `resign-all`.
    #[arg(long, value_name = "FILE", global = true)]
    pub(crate) config: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<OperatorCommand>,
}

#[derive(Subcommand, Debug)]
enum OperatorCommand {
    /// On an air-gapped machine or the operator's workstation: make the operator's root key, the signing key the
    /// service holds online, the system account's key, the operator JWT the root key signs once, the system account's
    /// JWT, the NATS hub's base configuration (a full resolver, with account deletion allowed) and an operator.toml
    /// to start from, in a new directory. Keep operator-root.nk offline, away from the machine of the host; deploy
    /// operator-signing.nk and system.nk to the service alone.
    InitOffline(init::Args),
    /// Sign every account of a colony the service holds again with its current signing key and push it to the
    /// server, as after a rotation of the signing key: the NATS server first trusts the new key (the operator JWT,
    /// signed offline with the root key, lists it beside the old one), then this runs, then the old key is removed.
    ResignAll,
}

pub(crate) async fn run(args: OperatorArgs) -> Result<()> {
    match args.command {
        Some(OperatorCommand::InitOffline(init)) => {
            if args.config.is_some() {
                bail!("init-offline does not take --config")
            }
            init::offline(&init)
        }
        Some(OperatorCommand::ResignAll) => {
            let path = args.config.context("resign-all needs --config FILE")?;
            service::resign_all(&config::Config::load(&path)?).await
        }
        None => {
            let Some(path) = args.config else { bail!("`ants host operator` needs --config FILE") };
            service::serve(path).await
        }
    }
}
