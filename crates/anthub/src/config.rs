//! The server's config file.

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The URL clients use. Sign-ins are signed for it, so those made for another server are refused.
    pub url: String,
    pub listen: SocketAddr,
    /// Where the repositories, the session key and, by default, the SQLite database live.
    pub data: PathBuf,
    /// `sqlite:PATH` or `postgres://…`.
    pub database: String,
    /// The public keys (`A…`) of the accounts whose members may sign in.
    pub accounts: Vec<String>,
    /// `revoked.json` of `ants auth`: members it lists are refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked: Option<PathBuf>,
    /// The members whose CI results count.
    #[serde(default)]
    pub runners: Vec<String>,
    /// Repositories frozen read-only at server startup.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub archived: BTreeSet<String>,
    #[serde(default)]
    pub notify: Vec<Notify>,
}

/// Where a member's notifications go.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Notify {
    /// A member's name, or `*` for every event.
    pub user: String,
    /// A webhook of `ants webhook serve` with `auth = "standard-webhooks"`.
    pub url: String,
    pub secret_file: PathBuf,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let mut config: Self = toml::from_str(&text).with_context(|| format!("reading {}", path.display()))?;
        if let Ok(database) = std::env::var("ANTHUB_DATABASE") {
            config.database = database;
        }
        config.url = config.url.trim_end_matches('/').to_owned();
        Ok(config)
    }
}
