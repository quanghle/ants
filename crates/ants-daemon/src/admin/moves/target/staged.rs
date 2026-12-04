//! What the target of a move keeps of it on disk until the ant runs there ([`Staged`]): how the ant is set up, its
//! package and its new key, in a directory beside the host credentials, and how far its home was restored.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use ants_proto::AdminOrder;
use anyhow::{Context as _, Result};

use super::package;
use super::plan::Plan;
use crate::admin::Orders;
use crate::admin::add::{waiting_key, write_secret};
use crate::secrets::creds;

/// The files of a move of an ant to this machine.
#[derive(Clone)]
pub(super) struct Staged {
    dir: PathBuf,
    /// The ant's credentials here.
    pub(super) creds: PathBuf,
    /// What is added to the home's name until it is whole.
    partial: String,
}

impl Staged {
    pub(super) fn of(orders: &Orders, order: &AdminOrder) -> Result<Self> {
        let host = orders.creds.as_deref().context("the machine has no host credentials")?;
        let dir = host.parent().context("the host credentials are in no directory")?;
        Ok(Self {
            dir: dir.join(format!("{}.move-{}", order.ant, order.id)),
            creds: dir.join(format!("{}.creds", order.ant)),
            partial: format!(".moving-{}", order.id),
        })
    }

    /// Keep `plan`, which may hold secrets.
    pub(super) fn keep(&self, plan: &Plan) -> Result<()> {
        fs::create_dir_all(&self.dir).with_context(|| format!("creating {}", self.dir.display()))?;
        let (file, new) = (self.plan_file(), self.dir.join("plan.new"));
        write_secret(&new, &serde_json::to_string(plan)?)?;
        fs::rename(&new, &file).with_context(|| format!("writing {}", file.display()))
    }

    pub(super) fn plan(&self) -> Result<Plan> {
        let file = self.plan_file();
        let text = fs::read(&file).with_context(|| format!("reading {}", file.display()))?;
        serde_json::from_slice(&text).with_context(|| format!("reading {}", file.display()))
    }

    fn plan_file(&self) -> PathBuf {
        self.dir.join("plan.json")
    }

    pub(super) fn package(&self) -> PathBuf {
        self.dir.join("package")
    }

    /// The file holding the ant's new key.
    pub(super) fn key(&self) -> PathBuf {
        self.dir.join("key.nk")
    }

    /// There while the ant may have been adopted here.
    pub(super) fn arriving(&self) -> PathBuf {
        self.dir.join("arriving")
    }

    /// Restore the package as `home`, which the machine has whole or not at all.
    pub(super) fn restore(&self, home: &Path) -> Result<()> {
        let partial = self.partial(home);
        if !self.unpacked().exists() {
            remove_all(&partial)?;
            package::unpack(&self.package(), &partial)?;
            fs::write(self.unpacked(), "")?;
        }
        if partial.exists() {
            // An empty directory makes room, anything else does not.
            absent_is_fine(fs::remove_dir(home)).with_context(|| format!("making room at {}", home.display()))?;
            fs::rename(&partial, home).with_context(|| format!("creating {}", home.display()))?;
        }
        Ok(())
    }

    /// Remove the home and the credentials as far as this move made them, and its files.
    pub(super) fn undo(&self) -> Result<()> {
        if let Ok(plan) = self.plan() {
            let partial = self.partial(&plan.home);
            if self.unpacked().exists() && !partial.exists() {
                remove_all(&plan.home)?;
            }
            // Before the rest, so that a home made meanwhile is never taken for this move's.
            absent_is_fine(fs::remove_file(self.unpacked()))?;
            remove_all(&partial)?;
        }
        if self.key().exists() && self.creds.exists() {
            let ours = waiting_key(&self.key())?.public_key();
            if creds::check(&self.creds)?.key == ours {
                fs::remove_file(&self.creds).with_context(|| format!("removing {}", self.creds.display()))?;
            }
        }
        self.remove()
    }

    /// Remove the move's own files.
    pub(super) fn remove(&self) -> Result<()> {
        remove_all(&self.dir)
    }

    fn partial(&self, home: &Path) -> PathBuf {
        let mut partial = home.as_os_str().to_owned();
        partial.push(&self.partial);
        partial.into()
    }

    /// There once the package is unpacked whole.
    fn unpacked(&self) -> PathBuf {
        self.dir.join("unpacked")
    }
}

fn remove_all(dir: &Path) -> Result<()> {
    absent_is_fine(fs::remove_dir_all(dir)).with_context(|| format!("removing {}", dir.display()))
}

pub(super) fn absent_is_fine(removed: io::Result<()>) -> io::Result<()> {
    match removed {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}
