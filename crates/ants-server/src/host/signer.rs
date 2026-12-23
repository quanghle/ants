//! The hosted colony signer: encrypted keys, internal lifecycle RPC and a signing connection per active colony.

use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_proto::Permissions;
use anyhow::{Context as _, Result, ensure};
use clap::{Args, Subcommand};
use serde::Deserialize;

use crate::auth;
use crate::host::operator::mtls;

mod db;
mod directory;
mod enrollment;
mod envelope;
mod issuing;
mod lifecycle;
mod manager;
mod rpc;
mod service;

#[derive(Args, Debug)]
pub(crate) struct SignerArgs {
    /// The service configuration and paths to its private state.
    #[arg(long, global = true, value_name = "FILE")]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Create a fresh wrapping key file, readable only by its owner.
    Init {
        /// The initial key is 1. Generate the next key before requesting a rotation.
        #[arg(long, default_value_t = 1)]
        id: u32,
    },
    /// Rewrap stored data keys online using the already installed key with this ID.
    RotateKek {
        #[arg(long)]
        id: u32,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    socket: PathBuf,
    mtls: Option<mtls::Config>,
    /// The Accounts service's Unix peer UIDs. The socket owner can administer KEK rotation.
    #[serde(default)]
    accounts_uids: Vec<u32>,
    operator_socket: Option<PathBuf>,
    operator_mtls: Option<rpc::TlsConfig>,
    server_url: Option<String>,
    nats: String,
    directory_nats: String,
    directory_credentials: PathBuf,
    directory_service: String,
    directory_pins: Vec<String>,
    templates_dir: Option<PathBuf>,
    #[serde(default = "default_db")]
    db: PathBuf,
    #[serde(default = "default_key")]
    kek: PathBuf,
}

fn default_db() -> PathBuf {
    "signer.db".into()
}

fn default_key() -> PathBuf {
    "signer.kek".into()
}

impl Config {
    fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let mut config: Self = toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        let dir = path.parent().unwrap_or(Path::new("."));
        for file in [&mut config.socket, &mut config.directory_credentials, &mut config.db, &mut config.kek] {
            *file = dir.join(&*file);
        }
        config.templates_dir = config.templates_dir.map(|path| dir.join(path));
        config.operator_socket = config.operator_socket.map(|path| dir.join(path));
        if let Some(tls) = config.operator_mtls.as_mut() {
            tls.resolve(dir);
        }
        if let Some(url) = &config.server_url {
            check_server_url(url).context("ants-server revocation endpoint")?;
        }
        ants_daemon::bus::check_url(&config.nats)?;
        ants_daemon::bus::check_url(&config.directory_nats)?;
        Permissions::for_directory_reader(&config.directory_service)?;
        ensure!(!config.directory_pins.is_empty(), "directory_pins must list at least one accounts signing key");
        config.directory_pins.iter().try_for_each(|key| auth::check_user_key(key))?;
        ensure!(!config.accounts_uids.is_empty() || config.mtls.is_some(), "no accounts peers configured");
        ensure!(config.operator_socket.as_ref() != Some(&config.socket), "the signer and operator sockets must differ",);
        ensure!(
            config.operator_socket.is_some() != config.operator_mtls.is_some(),
            "configure operator_socket or [operator_mtls]",
        );
        Ok(config)
    }
}

fn check_server_url(url: &str) -> Result<()> {
    ensure!(!url.contains('?'), "server_url must be an origin without a query");
    ensure!(!url.contains('#'), "server_url must be an origin without a fragment");
    crate::credentials::check_revocation_url(url)?;
    let uri: hyper::Uri = url.parse().context("not a URL")?;
    ensure!(
        uri.authority().is_none_or(|authority| !authority.as_str().contains('@')),
        "server_url must be an origin without user information"
    );
    ensure!(uri.path() == "/", "server_url must be an origin with no path other than /");
    Ok(())
}

fn jitter(attempt: usize) -> Duration {
    let cap = 250 * (1u64 << attempt.min(7));
    let draw = envelope::random::<8>().map_or(cap, u64::from_ne_bytes);
    Duration::from_millis(cap / 2 + draw % (cap / 2))
}

pub(crate) async fn run(args: SignerArgs) -> Result<()> {
    let path = args.config.context("`ants host signer` needs --config FILE")?;
    let config = Config::load(&path)?;
    match args.command {
        Some(Command::Init { id }) => tokio::task::spawn_blocking(move || envelope::init(&config.kek, id)).await?,
        Some(Command::RotateKek { id }) => rpc::rotate(&config.socket, id).await,
        None => rpc::serve(config, &path).await,
    }
}

#[cfg(test)]
mod tests;
