//! The keeper's connection, with the credentials of `ants-server auth keeper`, for tests serving a keeper's loop on it.

use std::path::Path;
use std::time::Duration;

use ants_daemon::bus;
use ants_proto::{JsDomain, UserId};
use anyhow::Result;
use async_nats::{Client, jetstream};

/// A connection as the keeper ([`UserId::keeper`]), with its credentials, signed with the account key of `dir`.
pub(crate) struct Keeper {
    pub(crate) client: Client,
    hub: jetstream::Context,
}

impl Keeper {
    /// Connect to the server at `url` with fresh keeper credentials issued from the auth directory `dir` for `domain`,
    /// written beside it, JetStream requests waiting `wait`.
    pub(crate) async fn connect(url: &str, dir: &Path, domain: Option<&JsDomain>, wait: Duration) -> Result<Self> {
        let creds = creds(dir, domain)?;
        let (client, mut hub) = bus::connect(url, Some(&creds), domain, &UserId::keeper(), "test-keeper").await?;
        hub.set_timeout(wait);
        Ok(Self { client, hub })
    }

    pub(crate) fn hub(&self) -> &jetstream::Context {
        &self.hub
    }
}

/// Fresh keeper credentials issued from the auth directory `dir` for `domain`, in a file beside it.
pub(crate) fn creds(dir: &Path, domain: Option<&JsDomain>) -> Result<std::path::PathBuf> {
    let out = dir.with_file_name(format!("keeper-{}.creds", ants_proto::Uuid::now_v7()));
    crate::auth::issue_keeper(dir, domain, &out)?;
    Ok(out)
}
