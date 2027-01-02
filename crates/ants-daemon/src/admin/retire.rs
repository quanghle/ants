//! [`AdminOp::Retire`]: the `ants retire` flow for an ant of the config file the daemon serves, templated or not. Its
//! `[[ant]]` table goes, so the reload stops it, its prompts in flight ending; once it left the colony, or after
//! [`STOP_WAIT`], `ants signer` revokes its key on the order ([`super::ask`]) and its credentials are deleted, with
//! any seed of theirs in the OS credential store. Its home stays. The order taken again after the table went, its
//! outcome not stored, finds the credentials left beside the host credentials and goes on from the revocation.
//!
//! On a machine running a leaf node, the request carries its uplink credentials too, and the signer, once it revoked
//! the key, renews them without the ant, which the leaf node then connects its uplink with ([`shrink`]). The ant is
//! retired all the same when that fails, the outcome's `uplink` saying how to drop it from the uplink.
//!
//! Once the ant stopped, the worktrees of its home that nothing would be lost by removing are removed
//! ([`crate::worktrees::retire`]), the outcome's `worktrees_removed` counting them and `worktrees_kept` naming the
//! others; an ant not known to have stopped keeps all of them, as a prompt of it may still work in one.

use std::path::{Path, PathBuf};
use std::time::Duration;

#[cfg(doc)]
use ants_proto::AdminOp;
use ants_proto::{AdminOrder, AdminOutcome, COLONY_BUCKET, EnrollReply, Machine, UserId};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use serde_json::json;

use super::add::{Left, check_uplink, leaf_uplink};
use super::ask::{SIGNER_WAIT, Uplink, ask};
use super::{LeafNode, NO_CONFIG, Orders, Turn, applied, refused};
use crate::config;
use crate::records::direct_kv::{DirectKv, Lookup};
use crate::secrets::creds::{self, Finding, Seed};
use crate::secrets::keystore;
use crate::tasks::Stores;
use crate::worktrees::retire::{self as worktrees, Cleaned, Tasks};

/// How long the daemon waits for the ant to leave the colony before revoking its key, as `ants retire` does.
const STOP_WAIT: Duration = Duration::from_mins(5);
const STOP_POLL: Duration = Duration::from_secs(1);

pub(super) async fn apply(
    js: &jetstream::Context,
    orders: &Orders,
    turn: &Turn<'_>,
    order: &AdminOrder,
) -> AdminOutcome {
    let Some(config) = &orders.config else { return refused(order, NO_CONFIG) };
    let Some(host_creds) = &orders.creds else {
        return refused(order, "the machine has no host credentials to ask `ants signer` with");
    };
    let ant = &order.ant;
    let unlisted = match unlist(&config.path, host_creds, ant) {
        Ok(unlisted) => unlisted,
        Err(e) => return refused(order, &format!("{e:#}")),
    };
    if unlisted.listed {
        config.edited.notify_one();
    }
    let stopped = turn.aside(stopped(js, orders, ant, STOP_WAIT)).await;
    let home = unlisted.home.display().to_string();
    let tasks = match (&unlisted.creds, stopped) {
        (Some(creds), true) => turn.aside(Box::pin(read_tasks(orders, creds, ant, &unlisted.home))).await,
        _ => Tasks::new(),
    };
    let Some(key) = unlisted.key else {
        let cleaned = turn.aside(Box::pin(clean(ant, &unlisted.home, stopped, &tasks, unlisted.env.as_ref()))).await;
        let mut result = json!({ "stopped": stopped, "revoked": [], "home": home, "note": "no credentials to revoke" });
        add_worktrees(&mut result, &cleaned);
        return applied(order, Some(result));
    };
    // The retirement does not wait on the leaf node: without its configuration, the uplink is left as it is.
    let leaf = leaf_uplink(orders.leaf.as_ref()).and_then(|leaf| {
        leaf.as_ref().map(|(_, uplink)| uplink.jwt()).transpose()?;
        Ok(leaf)
    });
    let (leaf, leaf_error) = match leaf {
        Ok(leaf) => (leaf, None),
        Err(e) => (None, Some(format!("the uplink of the machine's leaf node is left as it is: {e:#}"))),
    };
    let uplink = leaf.as_ref().map(|(_, uplink)| uplink);
    let asking = || turn.aside(ask(js, host_creds, uplink, order, ant, &key, SIGNER_WAIT)).boxed();
    let (revoked, push_error, uplink) = match revoke(leaf.as_ref(), &orders.accounts, ant, asking).await {
        Ok((EnrollReply::Retired { revoked, push_error, .. }, uplink)) => {
            (revoked, push_error, leaf_error.unwrap_or_else(|| uplink.unwrap_or_else(|left| left.why)))
        }
        Ok((EnrollReply::Rejected { reason, .. }, _)) => {
            let reason = reason.as_deref().unwrap_or("no reason given");
            return refused(order, &format!("`ants signer` refused to revoke {key}: {reason}; {}", hint(&key)));
        }
        Ok((EnrollReply::Approved { .. }, _)) => {
            return refused(order, &format!("`ants signer` answered with an approval; {}", hint(&key)));
        }
        Err(e) => return refused(order, &format!("{e:#}; {}", hint(&key))),
    };
    if let Some(creds) = &unlisted.creds
        && let Err(e) = forget(creds)
    {
        tracing::warn!(ant = %ant, error = format!("{e:#}"), "deleting the credentials of a retired ant");
    }
    let creds = unlisted.creds.map(|c| c.display().to_string());
    let cleaned = turn.aside(Box::pin(clean(ant, &unlisted.home, stopped, &tasks, unlisted.env.as_ref()))).await;
    let mut result = json!({
        "stopped": stopped,
        "revoked": revoked,
        "push_error": push_error,
        "creds": creds,
        "home": home,
    });
    add_worktrees(&mut result, &cleaned);
    if !uplink.is_empty() {
        result["uplink"] = uplink.into();
    }
    applied(order, Some(result))
}

/// The tasks of the threads with a worktree in `home`, read with the credentials `creds` of `ant`, which are revoked
/// after: what a worktree's commits are proved merged by. None are read, with a warning, where the bus cannot be.
async fn read_tasks(orders: &Orders, creds: &Path, ant: &UserId, home: &Path) -> Tasks {
    if !home.join("worktrees").is_dir() {
        return Tasks::new();
    }
    let read = async {
        let domain = orders.js_domain.as_ref();
        let (_client, js) = crate::bus::connect(&orders.nats, Some(creds), domain, ant, "retire").await?;
        let stores = Stores::open(&js, domain).await?;
        anyhow::Ok(worktrees::read_tasks(&stores, home).await)
    };
    match tokio::time::timeout(SIGNER_WAIT, read).await {
        Ok(Ok(tasks)) => tasks,
        Ok(Err(e)) => {
            tracing::warn!(%ant, error = format!("{e:#}"), "reading the tasks of the worktrees of a retired ant");
            Tasks::new()
        }
        Err(_) => {
            tracing::warn!(%ant, "reading the tasks of the worktrees of a retired ant took too long");
            Tasks::new()
        }
    }
}

/// Remove the worktrees of `ant` under `home` nothing would be lost by removing, once it `stopped`; without, keep all.
async fn clean(
    ant: &UserId,
    home: &Path,
    stopped: bool,
    tasks: &Tasks,
    env: Option<&std::collections::BTreeMap<String, String>>,
) -> Cleaned {
    if stopped {
        worktrees::clean_home(ant, home, tasks, env).await
    } else {
        worktrees::keep_all(home, "ant had not finished stopping").await
    }
}

/// Add to the order's `result` how many worktrees were removed and which stay.
fn add_worktrees(result: &mut serde_json::Value, cleaned: &Cleaned) {
    result["worktrees_removed"] = cleaned.removed.into();
    result["worktrees_kept"] = json!(cleaned.kept);
}

/// Have `ants signer` revoke a key of `ant`, as `ask` asks it to with the uplink credentials of `leaf`, the machine's
/// leaf node if it runs one, and have the leaf node use them renewed without the ant, asking again while they change
/// meanwhile: the first answer, and what came of the uplink ([`shrink`]).
pub(super) async fn revoke<'f>(
    leaf: Option<&(&LeafNode, Uplink)>,
    accounts: &[String],
    ant: &UserId,
    ask: impl Fn() -> BoxFuture<'f, Result<EnrollReply>>,
) -> Result<(EnrollReply, Result<String, Left>)> {
    let (reply, mut shrunk) = revoke_once(leaf, accounts, ant, ask()).await?;
    while let Err(Left { changed: true, .. }) = &shrunk {
        match revoke_once(leaf, accounts, ant, ask()).await {
            Ok((EnrollReply::Retired { .. }, again)) => shrunk = again,
            again => {
                let error = again.err().map(|e| format!("{e:#}"));
                tracing::warn!(%ant, error, "`ants signer` did not renew the changed uplink credentials");
                break;
            }
        }
    }
    Ok((reply, shrunk))
}

async fn revoke_once(
    leaf: Option<&(&LeafNode, Uplink)>,
    accounts: &[String],
    ant: &UserId,
    asking: BoxFuture<'_, Result<EnrollReply>>,
) -> Result<(EnrollReply, Result<String, Left>)> {
    let asked =
        leaf.map(|(leaf, uplink)| Ok::<_, anyhow::Error>((leaf, &uplink.machine, uplink.jwt()?))).transpose()?;
    let reply = asking.await?;
    let shrunk = match (&reply, asked) {
        (EnrollReply::Retired { leaf_jwt, leaf_error, .. }, Some((leaf, machine, asked))) => {
            let shrunk = leaf_jwt.clone().ok_or_else(|| leaf_error.clone());
            shrink(leaf, machine, accounts, ant, asked, shrunk).await
        }
        _ => Ok(String::new()),
    };
    Ok((reply, shrunk))
}

/// Have the leaf node `leaf` of `machine` use `shrunk`, the uplink credentials the signer renewed without `ant` from
/// `asked`, after checking them, or say why it did not renew them: what came of it, said in the order's outcome; empty
/// when they did not carry the ant.
async fn shrink(
    leaf: &LeafNode,
    machine: &Machine,
    accounts: &[String],
    ant: &UserId,
    asked: String,
    shrunk: Result<String, Option<String>>,
) -> Result<String, Left> {
    let remedy = format!(
        "until a human runs `ants-server auth leaf {machine} --remove-ant {ant}` where the account key is and `ants-node leaf \
         outbox {machine} --remove-ant {ant}`, they keep {ant}'s rights"
    );
    let left = |why: &str, changed| Left {
        why: format!("the uplink credentials of {machine} were left as they are ({why}): {remedy}"),
        changed,
    };
    let shrunk = match shrunk {
        Ok(shrunk) => shrunk,
        Err(None) => return Ok(String::new()),
        Err(Some(why)) => return Err(left(&why, false)),
    };
    check_uplink(&shrunk, accounts, machine, &asked).map_err(|e| left(&format!("{e:#}"), false))?;
    let (apply, conf) = (leaf.shrink, leaf.conf.clone());
    let applied = tokio::task::spawn_blocking(move || apply(&conf, &asked, &shrunk)).await.map_err(anyhow::Error::from);
    if matches!(applied, Ok(Ok(Some(_)))) {
        crate::bus::pull_anew();
    }
    match applied {
        Ok(Ok(Some(said))) => Ok(format!("the uplink credentials of {machine} were renewed without {ant}: {said}")),
        Ok(Ok(None)) => Err(left("they changed meanwhile", true)),
        Ok(Err(e)) | Err(e) => Err(left(&format!("{e:#}"), false)),
    }
}

fn hint(key: &str) -> String {
    format!(
        "the ant is unlisted; its key is revoked with `ants-server auth revoke --key {key} --earlier` where the account key is"
    )
}

struct Unlisted {
    env: Option<std::collections::BTreeMap<String, String>>,
    /// Whether the config listed the ant, so the table went now.
    listed: bool,
    creds: Option<PathBuf>,
    key: Option<String>,
    home: PathBuf,
}

/// Remove `ant` from the config at `path`: where its credentials are, their key and its home. An ant unlisted already,
/// its credentials left beside the host credentials `host_creds`, is retired from those.
fn unlist(path: &Path, host_creds: &Path, ant: &UserId) -> Result<Unlisted> {
    let loaded = config::load(path)?;
    let dirs = loaded.dirs;
    let default_home = || -> Result<PathBuf> { Ok(dirs.home_of(ant.as_str())) };
    let Some(entry) = loaded.ants.into_iter().find(|a| a.name == *ant) else {
        let left = host_creds.parent().map(|dir| dir.join(format!("{ant}.creds"))).filter(|c| c.exists());
        let Some(creds) = left else { bail!("config {} lists no ant {ant}", path.display()) };
        let key = key_of(&creds, ant)?;
        return Ok(Unlisted { env: None, listed: false, creds: Some(creds), key: Some(key), home: default_home()? });
    };
    if entry.builtin.is_some() {
        bail!("{ant} is built in: it is turned off in the config, not retired");
    }
    let key = entry.creds.as_deref().map(|creds| key_of(creds, ant)).transpose()?;
    let home = match entry.home {
        Some(home) => home,
        None => default_home()?,
    };
    crate::provider::events::mark_retired(&home)?;
    let unlisted = config::without_ant(path, ant).and_then(|text| config::write(path, &without_mark(&text)));
    if let Err(e) = unlisted {
        crate::provider::events::unmark_retired(&home);
        return Err(e);
    }
    Ok(Unlisted { env: Some(entry.env), listed: true, creds: entry.creds, key, home })
}

/// `text` without the comments of an add or clone order ([`super::add::is_mark`]) left above no table, as of the table cut
/// below one, and the blank lines that left at its end.
pub(super) fn without_mark(text: &str) -> String {
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let mut out = String::with_capacity(text.len());
    let mut cut = false;
    for (i, line) in lines.iter().enumerate() {
        if super::add::is_mark(line) && lines.get(i + 1).is_none_or(|next| next.trim() != "[[ant]]") {
            cut = true;
            continue;
        }
        out.push_str(line);
    }
    if cut {
        while out.ends_with("\n\n") {
            out.pop();
        }
    }
    out
}

/// The key of `ant`'s credentials at `creds`.
pub(super) fn key_of(creds: &Path, ant: &UserId) -> Result<String> {
    let text = std::fs::read_to_string(creds).with_context(|| format!("reading credentials {}", creds.display()))?;
    let finding = Finding::from_creds(&text).with_context(|| format!("credentials {}", creds.display()))?;
    if finding.name != ant.as_str() {
        bail!("{} are the credentials of {}, not of {ant}", creds.display(), finding.name);
    }
    Ok(finding.key)
}

/// Wait up to `wait` for `ant` to leave the colony, as its daemon stopping it removes its entry; whether it did.
async fn stopped(js: &jetstream::Context, orders: &Orders, ant: &UserId, wait: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match DirectKv::new(js, orders.js_domain.as_ref(), COLONY_BUCKET).await {
            Ok(colony) => match colony.lookup(ant.as_str()).await {
                Ok(Lookup::NoValue | Lookup::NoBucket) => return true,
                Ok(Lookup::Value(_)) => {}
                Err(e) => tracing::warn!(ant = %ant, error = format!("{e:#}"), "reading the colony"),
            },
            Err(e) => tracing::warn!(ant = %ant, error = format!("{e:#}"), "reading the colony"),
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(STOP_POLL).await;
    }
}

/// Delete the credentials file `path`, and the seeds it keeps in the OS credential store.
pub(super) fn forget(path: &Path) -> Result<()> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    for seed in [creds::seed_of(&text), creds::xkey_of(&text)] {
        if let Some(Seed::Stored(key)) = seed {
            keystore::os().delete(key).with_context(|| format!("deleting the seed of {key}"))?;
        }
    }
    std::fs::remove_file(path).with_context(|| format!("removing {}", path.display()))
}
