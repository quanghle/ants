//! Removing an ant from the machine it left, once the other adopted it ([`finish`]): its key there is revoked and the
//! machine's leaf node carries it no more, its credentials and its table go, and its home is renamed, kept for a while
//! ([`crate::admin::moves::left`]). The marker in the home ([`Marker`]) tells the ant that left from one of its name
//! added since, and keeps daemons from the ant until the home is gone. Each step carried out before does nothing again.

use std::path::Path;

use ants_proto::{EnrollReply, LeftWork, MoveRecord, MoveReport, UserId};
use anyhow::{Context as _, Result, bail};

use super::{Listed, Moving, offer, remove_packages};
use crate::admin::add::{Left, leaf_uplink};
use crate::admin::ask::{SIGNER_WAIT, Uplink, ask};
use crate::admin::moves::left::{home_of, left_home};
use crate::admin::retire::{forget, key_of, shrink, without_mark};
use crate::admin::{NO_CONFIG, Orders, Turn};
use crate::config;
use crate::leaving::Marker;
use crate::process::git;

/// Remove the ant the target adopted from this machine: what the move did here.
pub(super) async fn finish(moving: &Moving<'_>, record: &MoveRecord) -> Result<MoveReport> {
    let (orders, order) = (moving.orders, &record.order);
    let size = record.package.as_ref().map_or_default(|package| package.size);
    let mut report = MoveReport { size, ..MoveReport::default() };
    let _changing = orders.hold.changing().await;
    let mut kept = record.left_home.clone();
    let listed = Listed::find(orders, &order.ant)?;
    if let Some(listed) = listed.filter(|listed| listed.marker.order() == Some(order.id)) {
        if let Some(creds) = listed.ant.creds.as_deref().filter(|creds| creds.exists()) {
            revoke(moving, record, creds, &mut report).await?;
            forget(creds)?;
        }
        let home = left_home(&listed.home, order.id);
        moving.change(|record| record.left_home = Some(home.clone())).await?.context("the move's record is gone")?;
        kept = Some(home);
        unlist(orders, &order.ant).await?;
    }
    if let Some(kept) = &kept {
        let home = home_of(kept, order.id)?;
        if Marker::new(&home).order() == Some(order.id) {
            std::fs::rename(&home, kept).with_context(|| format!("renaming {}", home.display()))?;
        }
        report.left = release_work(kept).await;
        Marker::new(kept).remove()?;
    }
    remove_packages(orders, order.id)?;
    Ok(MoveReport { home: kept, ..report })
}

/// Have `ants signer` revoke the ant's key in `creds` and drop the ant from the machine's leaf node. Fails, to be tried
/// again, while it does not.
async fn revoke(moving: &Moving<'_>, record: &MoveRecord, creds: &Path, report: &mut MoveReport) -> Result<()> {
    let (orders, order) = (moving.orders, &record.order);
    let (ant, key) = (&order.ant, key_of(creds, &order.ant)?);
    let host_creds = orders.creds.as_deref().context("the machine has no host credentials")?;
    let leaf = leaf_uplink(orders.leaf.as_ref())?;
    let uplink = leaf.as_ref().map(|(_, uplink)| uplink);
    let asked = uplink.map(Uplink::jwt).transpose()?;
    match ask(moving.js, host_creds, uplink, order, ant, &key, SIGNER_WAIT).await? {
        EnrollReply::Retired { push_error, leaf_jwt, leaf_error, .. } => {
            report.notes.extend(push_error.map(|e| {
                format!(
                    "the revocation of {key} is not on the hub yet ({e}): run `ants auth push` where the account key is"
                )
            }));
            if let (Some((leaf, uplink)), Some(asked)) = (leaf, asked) {
                let shrunk = leaf_jwt.ok_or(leaf_error);
                let shrunk = shrink(leaf, &uplink.machine, &orders.accounts, ant, asked, shrunk).await;
                let said = shrunk.or_else(Left::settled)?;
                report.notes.extend(Some(said).filter(|said| !said.is_empty()));
            }
            report.key = Some(key);
            Ok(())
        }
        EnrollReply::Rejected { reason, .. } => {
            bail!("`ants signer` refused to revoke {key}: {}", reason.as_deref().unwrap_or("no reason given"))
        }
        EnrollReply::Approved { .. } => bail!("`ants signer` answered with an approval instead of revoking {key}"),
    }
}

/// Remove the table of `ant` from the config file and have it reloaded.
async fn unlist(orders: &Orders, ant: &UserId) -> Result<()> {
    let file = orders.config.as_ref().context(NO_CONFIG)?;
    let _turn = Turn::take(&orders.hold).await;
    config::write(&file.path, &without_mark(&config::without_ant(&file.path, ant)?))?;
    // Noted before the reload stops its daemon: the process goes on for the moves, also with no other ant to serve.
    orders.restarts.left(ant);
    file.edited.notify_one();
    Ok(())
}

/// Have the worktrees in `home`, renamed, work there, each off its branch, which the ant may need when it comes back:
/// those with work no remote holds.
async fn release_work(home: &Path) -> Vec<LeftWork> {
    let trees = offer::worktrees(home);
    for tree in &trees {
        if let Err(e) = git(tree, ["worktree", "repair"]).await {
            tracing::warn!(worktree = %tree.display(), error = format!("{e:#}"), "keeping a moved ant's worktree");
        }
    }
    let left = offer::left(home).await;
    for tree in &trees {
        if let Err(e) = git(tree, ["update-ref", "--no-deref", "HEAD", "HEAD"]).await {
            tracing::warn!(worktree = %tree.display(), error = format!("{e:#}"), "detaching a moved ant's worktree");
        }
    }
    left
}
