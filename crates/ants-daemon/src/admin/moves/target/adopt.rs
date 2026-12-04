//! Adopting a moved ant on its new machine ([`adopt()`]), its home restored and its key signed by `ants signer` on the
//! move order, and starting it there ([`finish`]).

use std::path::Path;

use ants_proto::{AdminOrder, EnrollReply, MoveReport, MoveStep, SharedSettings, is_shared_field};
use anyhow::{Context as _, Result, anyhow, bail, ensure};

use super::plan::{Plan, mark};
use super::staged::{Staged, absent_is_fine};
use super::{advance, trying, waiting};
use crate::admin::add::{Left, entry, leaf_uplink, renew, sign, waiting_key, write_secret};
use crate::admin::ask::{SIGNER_WAIT, Uplink, ask};
use crate::admin::moves::Moving;
use crate::admin::retire::shrink;
use crate::admin::{NO_CONFIG, RETRY_FIRST, Turn};
use crate::profile::identity::Identity;
use crate::profile::shared;
use crate::secrets::{creds, keystore};
use crate::{bus, config};

/// Restore the ant's home, get it credentials and adopt it, unless its source took it back.
pub(super) async fn adopt(moving: &Moving<'_>, order: &AdminOrder, staged: &Staged) -> Result<()> {
    let mut plan = staged.plan()?;
    let (files, home) = (staged.clone(), plan.home.clone());
    tokio::task::spawn_blocking(move || files.restore(&home)).await??;
    credentials(moving, order, staged, &mut plan).await?;
    staged.keep(&plan)?;
    let arrived = trying(moving, || async {
        let identity = identity(moving, order, staged).await?;
        // Noted only once the new credentials reach the record, so that undoing the move finds what came of it.
        identity.read().await?;
        std::fs::write(staged.arriving(), "")?;
        identity.arrive(order.id, &moving.orders.machine).await
    });
    ensure!(
        arrived.await.with_context(|| format!("adopting {}", order.ant))?,
        "{} took {} back meanwhile",
        order.machine,
        order.ant
    );
    advance(moving, MoveStep::Finishing, None).await
}

/// Have the ant stay where it was, its key signed for this machine revoked and the machine's leaf node no longer
/// carrying it: false when it was adopted here.
pub(super) async fn give_back(moving: &Moving<'_>, order: &AdminOrder, staged: &Staged) -> Result<bool> {
    let (orders, ant) = (moving.orders, &order.ant);
    let taken_back = async { identity(moving, order, staged).await?.take_back(order.id).await };
    match taken_back.await {
        Ok(false) => return Ok(false),
        Ok(true) => absent_is_fine(std::fs::remove_file(staged.arriving()))?,
        Err(e) if staged.arriving().exists() => return Err(e),
        // Never adopted here: without credentials that work, the source takes it back.
        Err(e) => tracing::debug!(order = %order.id, error = format!("{e:#}"), "leaving an ant to its source"),
    }
    let host_creds = orders.creds.as_deref().context("the machine has no host credentials")?;
    let key = waiting_key(&staged.key())?.public_key();
    let _changing = orders.hold.changing().await;
    let leaf = leaf_uplink(orders.leaf.as_ref())?;
    let uplink = leaf.as_ref().map(|(_, uplink)| uplink);
    let asked = uplink.map(Uplink::jwt).transpose()?;
    match ask(moving.js, host_creds, uplink, order, ant, &key, SIGNER_WAIT).await {
        Ok(EnrollReply::Retired { revoked, push_error, leaf_jwt, leaf_error, .. }) => {
            let uplink = match (leaf, asked) {
                (Some((leaf, uplink)), Some(asked)) => {
                    let shrunk = leaf_jwt.ok_or(leaf_error);
                    let shrunk = shrink(leaf, &uplink.machine, &orders.accounts, ant, asked, shrunk).await;
                    shrunk.or_else(Left::settled)?
                }
                _ => String::new(),
            };
            tracing::info!(order = %order.id, %ant, ?revoked, push_error, uplink, "revoked the key of a failed move");
        }
        Ok(EnrollReply::Approved { .. }) => bail!("{} has not taken {ant} back yet", order.machine),
        Ok(EnrollReply::Rejected { reason, .. }) => {
            tracing::warn!(order = %order.id, %ant, key, reason, "`ants signer` revoked no key of a failed move");
        }
        Err(e) if staged.creds.exists() => return Err(e.context(format!("having {ant}'s new key {key} revoked"))),
        Err(e) => tracing::debug!(order = %order.id, error = format!("{e:#}"), "no key was signed for a failed move"),
    }
    Ok(true)
}

/// Have `ants signer` sign the ant's new key and write its credentials, renewing the uplink of the machine's leaf node
/// to carry it. Asks again when the hub was out of reach, or the uplink credentials changed meanwhile.
async fn credentials(moving: &Moving<'_>, order: &AdminOrder, staged: &Staged, plan: &mut Plan) -> Result<()> {
    let (orders, ant) = (moving.orders, &order.ant);
    let host_creds = orders.creds.as_deref().context("the machine has no host credentials")?;
    let key = waiting_key(&staged.key())?;
    let public_key = key.public_key();
    let _changing = orders.hold.changing().await;
    let seed = key.seed().map_err(|e| anyhow!("the seed of {public_key}: {e}"))?;
    loop {
        let leaf = leaf_uplink(orders.leaf.as_ref())?;
        let signed = sign(moving.js, host_creds, leaf, &orders.accounts, order, ant, &public_key);
        let (jwt, renewal) = match waiting(moving, "waiting for `ants signer` to sign the ant's key", signed).await {
            Err(e) if !bus::in_reach(moving.js).await => {
                tracing::debug!(order = %order.id, error = format!("{e:#}"), "asking `ants signer` again");
                tokio::time::sleep(RETRY_FIRST).await;
                continue;
            }
            signed => signed?,
        };
        write_secret(&staged.creds, &creds::text(&jwt, &seed))?;
        let Some((leaf, machine, renewed)) = renewal else { break };
        let Err(left) = renew(leaf, &machine, ant, renewed).await else { break };
        if let Ok(why) = left.settled() {
            plan.report.notes.push(why);
            break;
        }
    }
    plan.report.key = Some(public_key);
    Ok(())
}

/// The ant's identity record, as its new credentials reach it.
async fn identity(moving: &Moving<'_>, order: &AdminOrder, staged: &Staged) -> Result<Identity> {
    let (orders, domain) = (moving.orders, moving.js_domain);
    let (_client, js) = bus::connect(&orders.nats, Some(&staged.creds), domain, &order.ant, "move").await?;
    Identity::new(&js, domain, &order.ant).await
}

/// List the adopted ant in the machine's config, which starts it: what the move did.
pub(super) async fn finish(moving: &Moving<'_>, order: &AdminOrder, staged: &Staged) -> Result<MoveReport> {
    let file = moving.orders.config.as_ref().context(NO_CONFIG)?;
    let _changing = moving.orders.hold.changing().await;
    let _turn = Turn::take(&moving.orders.hold).await;
    let listed = config::load(&file.path)?.ants.iter().any(|ant| ant.name == order.ant);
    let plan = match staged.plan() {
        Ok(plan) => plan,
        // Done before a restart, but for the outcome.
        Err(_) if listed => return Ok(MoveReport::default()),
        Err(e) => return Err(e),
    };
    if !listed {
        let workdir = plan.report.workdir.as_deref().filter(|workdir| workdir.starts_with(&plan.home));
        if let Some(workdir) = workdir {
            std::fs::create_dir_all(workdir).with_context(|| format!("creating {}", workdir.display()))?;
        }
        share(moving, order, &staged.creds, &plan).await?;
        config::append(&file.path, &entry(&order.ant, &staged.creds, None, &plan.settings, &mark(order))?)?;
        file.edited.notify_one();
    }
    staged.remove()?;
    Ok(plan.report)
}

/// Write the ant's shared settings again, signed with its new credentials: what its old key signed no longer counts once
/// that is revoked. They are those of its table, where those of an ant added from a template were only a part.
async fn share(moving: &Moving<'_>, order: &AdminOrder, creds: &Path, plan: &Plan) -> Result<()> {
    let identities = &moving.stores.identities;
    if shared::incarnation(identities).await?.is_none() {
        return Ok(());
    }
    let fields = plan.settings.iter().filter(|(key, _)| is_shared_field(key)).map(|(k, v)| (k.clone(), v.clone()));
    let machine = moving.orders.machine.clone();
    let mut record = SharedSettings::new(order.ant.clone(), fields.collect(), machine, Some(order.admin.clone()));
    let (jwt, key) = creds::load(creds, keystore::os())?;
    shared::write(identities, &mut record, &shared::Signer::new(&jwt, key), None).await?;
    if let Some(config) = &moving.orders.config {
        config.shared.store(record);
    }
    Ok(())
}
