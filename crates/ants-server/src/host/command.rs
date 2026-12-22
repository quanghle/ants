//! `ants host`: the services of a shared host.

use anyhow::Result;
use clap::{Parser, Subcommand};

use crate::host::{operator, signer};

#[derive(Subcommand, Debug)]
pub(crate) enum HostCommand {
    /// The operator-key service: the one holder of the key that signs the NATS accounts of the colonies on the host.
    /// Serves the other services of the host over a Unix socket (the accounts of a colony's creation, update,
    /// revocations and deletion, pushed to the hub's full resolver) until stopped; SIGHUP reads the tiers' limits and
    /// the peers again. Its subcommands make the operator offline and sign the accounts again after a rotation.
    Operator(operator::OperatorArgs),
    /// Serve the hosted colonies' signing and credential lifecycle RPCs.
    Signer(signer::SignerArgs),
}

#[derive(Parser)]
#[command(name = "ants-server host")]
struct HostArgs {
    #[command(subcommand)]
    command: HostCommand,
}

#[tokio::main(flavor = "current_thread")]
pub(crate) async fn run(args: Vec<String>) -> Result<()> {
    ants_operator::logging();
    let args = HostArgs::parse_from(args);
    match args.command {
        HostCommand::Operator(args) => operator::run(args).await,
        HostCommand::Signer(args) => Box::pin(signer::run(args)).await,
    }
}
