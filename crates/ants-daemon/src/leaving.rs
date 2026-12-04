//! An ant leaving this machine for another ([`AdminOp::Move`], carried out by the host connection in `admin::moves`):
//! what the daemon serving it is asked, and the marker in its home that keeps every daemon from serving it from then
//! on. The daemon tells what keeps the ant busy ([`Asked`]) or, to release it, holds it paused until it is idle, writes
//! the marker and stops serving it. While the marker is there no daemon connects for the ant, also after a restart
//! ([`Marker`]): the mark on its identity record would not keep them from it, as it goes once the other machine adopted
//! the ant.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[cfg(doc)]
use ants_proto::AdminOp;
use ants_proto::{UserId, Uuid};
use anyhow::{Context as _, Result};
use tokio::sync::{mpsc, oneshot};

/// The marker's name in an ant's home.
pub(crate) const MARKER: &str = "leaving";
/// How often a daemon looks whether the marker is gone.
const MARKER_CHECK: Duration = Duration::from_secs(1);

/// What the daemon serving an ant is asked: what keeps the ant busy and, with `release`, to release it once nothing
/// does.
pub struct Asked {
    pub release: Option<Release>,
    /// Where to tell what keeps the ant busy: none when it is idle and, with `release`, released.
    pub done: oneshot::Sender<Option<String>>,
}

/// An ant to release.
#[derive(Debug, Clone)]
pub struct Release {
    /// The move order it leaves on.
    pub order: Uuid,
    /// The admin, whom its colony entry names while it is held paused.
    pub by: UserId,
    /// How long it may take to go idle.
    pub within: Duration,
}

/// What is asked while the daemon serves the ant's inbox ([`crate::admin::restart::Restarts::listen_leaving`]).
pub struct Listening {
    pub(crate) restarts: crate::admin::restart::Restarts,
    pub(crate) ant: UserId,
    pub(crate) tx: mpsc::UnboundedSender<Asked>,
    pub(crate) rx: mpsc::UnboundedReceiver<Asked>,
}

impl Listening {
    pub async fn next(&mut self) -> Asked {
        match self.rx.recv().await {
            Some(asked) => asked,
            None => std::future::pending().await,
        }
    }
}

/// The marker in the home of an ant released to leave this machine, holding the move order's id.
#[derive(Debug, Clone)]
pub struct Marker(PathBuf);

impl Marker {
    /// The marker of the ant whose home is `home`.
    pub fn new(home: &Path) -> Self {
        Self(home.join(MARKER))
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Whether it is there; one that cannot be looked up counts as there.
    pub fn exists(&self) -> bool {
        self.0.try_exists().unwrap_or(true)
    }

    /// The move order it is of, when it is there and tells.
    pub fn order(&self) -> Option<Uuid> {
        std::fs::read_to_string(&self.0).ok()?.parse().ok()
    }

    /// Write it for `order`.
    pub(crate) fn write(&self, order: Uuid) -> Result<()> {
        let write = || {
            let new = self.0.with_extension("new");
            let mut file = std::fs::File::create(&new)?;
            file.write_all(order.to_string().as_bytes())?;
            file.sync_all()?;
            std::fs::rename(new, &self.0)
        };
        write().with_context(|| format!("writing {}", self.0.display()))
    }

    pub(crate) fn remove(&self) -> Result<()> {
        match std::fs::remove_file(&self.0) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                Err(e).with_context(|| format!("removing {}", self.0.display()))
            }
            _ => Ok(()),
        }
    }

    /// Wait until it is gone: whether the ant stays, false when its home went with it.
    pub(crate) async fn gone(&self) -> bool {
        if !self.exists() {
            return true;
        }
        tracing::info!(marker = %self.0.display(), "the ant is moving to another machine: not serving it");
        while self.exists() {
            tokio::time::sleep(MARKER_CHECK).await;
        }
        let stays = self.0.parent().is_some_and(Path::exists);
        if stays {
            tracing::info!("the ant stays on this machine; serving it");
        }
        stays
    }
}
