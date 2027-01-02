//! `leaf uplink keys`: whether the hub sees each leaf node's uplinks connected as the users of their credentials files.
//! A leaf node reads those files only when an uplink connects, and a reload of an unchanged configuration keeps the
//! uplinks connected, so credentials `ants-server auth leaf` reissued in place take effect only once the uplinks connect
//! again: until then the hub goes on with the users before, members and revocations of the old credentials included.

use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_daemon::secrets::creds::{self, Kind};
use ants_proto::Machine;
use futures::StreamExt as _;

use super::Leaf;
use crate::auth;
use crate::credentials::issued::{self, Issued};
use crate::doctor::server::connect_hub_system;
use crate::doctor::{Check, NETWORK_TIMEOUT, Setup, Status};
use crate::node::leaf;

const CHECK: &str = "leaf uplink keys";

/// The most connections of an account each server of the hub lists.
const LIMIT: usize = 100_000;

/// How long more answers to a request are awaited after the last: one per server of the hub.
const QUIET: Duration = Duration::from_millis(500);

/// An uplink credentials file of a leaf node, and the account and user it connects as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UplinkFile {
    pub(crate) machine: Machine,
    pub(crate) path: PathBuf,
    /// The account the uplink joins on the hub.
    pub(crate) account: String,
    /// The public key of the user the file holds.
    pub(crate) key: String,
    /// Whether the leaf node configured here reads the file; otherwise it is the copy `ants-server auth leaf` left in the
    /// team's directory, which renewals on the leaf node's machine leave behind.
    pub(crate) configured: bool,
}

/// A leaf node connection the hub reports: the leaf node's server name, its account and the user it connected as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reported {
    pub(crate) name: String,
    pub(crate) account: String,
    pub(crate) key: String,
}

/// Whether the hub sees the uplinks of the leaf node configured here (`leaf`) and of the leaf nodes whose uplink
/// credentials `ants-server auth leaf` wrote in the team's directory connected as the users of those files: asked, like the
/// resolver check, as a user of the bus's system account, so only where the operator's keys are and the CLI reaches
/// the hub itself.
pub(in crate::doctor) async fn check_uplink_keys(setup: &Setup, leaf: Option<&Leaf>, through_leaf: bool) -> Check {
    let team = &setup.team;
    let (Ok(bus), Ok(store)) = (auth::account_key(team), auth::store_key(team)) else {
        return Check::skip(CHECK, format!("the account keys in {} do not read", team.display()));
    };
    let system = auth::system_key(team).ok();
    let files = uplink_files(team, leaf, &bus, &store, system.as_deref());
    if files.is_empty() {
        return Check::skip(CHECK, "no leaf uplink credentials here, in a leaf node configuration or the team's");
    }
    let client = match connect_hub_system(setup, through_leaf, CHECK).await {
        Ok(client) => client,
        Err(check) if check.status == Status::Skip => return check,
        Err(refused) => return Check::skip(CHECK, refused.detail),
    };
    let mut accounts: Vec<&str> = files.iter().map(|f| f.account.as_str()).collect();
    accounts.sort_unstable();
    accounts.dedup();
    let mut reported = Vec::new();
    for account in accounts {
        match leaf_connections(&client, account).await {
            Ok(found) => reported.extend(found),
            Err(e) => return Check::skip(CHECK, format!("the hub did not list the connections of {account}: {e}")),
        }
    }
    let issued = issued::issued(team).unwrap_or_default();
    compare(&files, &reported, &issued)
}

/// The uplink credentials files of the leaf node configured here, then of the other machines whose uplink
/// credentials lie in `team`, with the account each joins: the bus's (`bus`), the store account (`store`) or the
/// system account (`system`, none in a colony on a shared cluster).
pub(crate) fn uplink_files(
    team: &Path,
    leaf: Option<&Leaf>,
    bus: &str,
    store: &str,
    system: Option<&str>,
) -> Vec<UplinkFile> {
    let mut machines: Vec<(Machine, PathBuf, bool, bool)> = Vec::new();
    if let Some(leaf) = leaf {
        machines.push((leaf.machine.clone(), leaf.uplink.clone(), !leaf::is_shared(&leaf.text), true));
    }
    let mut issued: Vec<(Machine, PathBuf)> = std::fs::read_dir(team)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name().and_then(|n| n.to_str()).is_some_and(|name| {
                name.starts_with("leaf-")
                    && name.ends_with(".creds")
                    && !name.ends_with(".store.creds")
                    && !name.ends_with(".system.creds")
            })
        })
        .filter_map(|path| match creds::check(&path).ok()?.kind {
            Kind::Leaf { machine, .. } => Some((machine, path)),
            _ => None,
        })
        .collect();
    issued.sort();
    for (machine, path) in issued {
        if !machines.iter().any(|(m, ..)| *m == machine) {
            machines.push((machine, path, true, false));
        }
    }
    let mut files = Vec::new();
    for (machine, uplink, joins_system, configured) in machines {
        let system = system.filter(|_| joins_system);
        let paths = [
            Some((uplink.clone(), bus)),
            Some((auth::leaf_store_creds(&uplink), store)),
            system.map(|system| (auth::leaf_system_creds(&uplink), system)),
        ];
        for (path, account) in paths.into_iter().flatten() {
            if let Ok((_, user)) = auth::read_creds(&path) {
                files.push(UplinkFile {
                    machine: machine.clone(),
                    path,
                    account: account.to_owned(),
                    key: user.public_key(),
                    configured,
                });
            }
        }
    }
    files
}

/// The leaf node connections the servers of the hub `client` reaches list for `account`, with the user each
/// connected as.
async fn leaf_connections(client: &async_nats::Client, account: &str) -> Result<Vec<Reported>, String> {
    let inbox = client.new_inbox();
    let mut answers = ants_daemon::bus::relayed::subscribe(client, inbox.clone()).await.map_err(|e| e.to_string())?;
    let subject = format!("$SYS.REQ.ACCOUNT.{account}.CONNZ");
    let options = serde_json::json!({ "auth": true, "limit": LIMIT }).to_string();
    client.publish_with_reply(subject, inbox, options.into()).await.map_err(|e| e.to_string())?;
    let mut reported = Vec::new();
    let mut wait = NETWORK_TIMEOUT;
    let mut answered = false;
    while let Ok(Some(answer)) = tokio::time::timeout(wait, answers.next()).await {
        let answer: serde_json::Value = serde_json::from_slice(&answer.payload).map_err(|e| e.to_string())?;
        if let Some(error) = answer["error"]["description"].as_str() {
            return Err(error.to_owned());
        }
        reported.extend(leaf_users(&answer["data"], account));
        answered = true;
        wait = QUIET;
    }
    if answered { Ok(reported) } else { Err("no answer in time".to_owned()) }
}

/// The leaf node connections of the connz `data`, of `account`, each with the user it connected as.
pub(crate) fn leaf_users(data: &serde_json::Value, account: &str) -> Vec<Reported> {
    let Some(connections) = data["connections"].as_array() else { return Vec::new() };
    connections
        .iter()
        .filter(|c| c["kind"].as_str() == Some("Leafnode"))
        .filter_map(|c| {
            Some(Reported {
                name: c["name"].as_str()?.to_owned(),
                account: c["account"].as_str().unwrap_or(account).to_owned(),
                key: c["authorized_user"].as_str()?.to_owned(),
            })
        })
        .collect()
}

/// Whether the key `key` was renewed from `ancestor`, directly or through earlier renewals, as the registry `issued`
/// records ([`Issued::renewed_from`]).
fn renewed_from(issued: &[Issued], key: &str, ancestor: &str) -> bool {
    let mut seen = vec![key];
    let mut todo = vec![key];
    while let Some(key) = todo.pop() {
        for from in issued.iter().filter(|i| i.key == key).filter_map(|i| i.renewed_from.as_deref()) {
            if from == ancestor {
                return true;
            }
            if !seen.contains(&from) {
                seen.push(from);
                todo.push(from);
            }
        }
    }
    false
}

/// Whether the hub sees each uplink of `files` connected as the user its file holds (`reported`): failed when one is
/// connected as another user, which a restart of its leaf node's nats-server mends; skipped when none is connected.
/// A team's copy (not [`UplinkFile::configured`]) whose uplink connected with a key renewed from the copy's
/// (`issued`) passes: `ants renew` and the signer's renewals on the leaf node's machine write only that machine's file.
pub(crate) fn compare(files: &[UplinkFile], reported: &[Reported], issued: &[Issued]) -> Check {
    let mut stale = Vec::new();
    let mut down = Vec::new();
    let mut matched = 0;
    let mut renewed = 0;
    for file in files {
        let connected: Vec<&Reported> =
            reported.iter().filter(|r| r.name == file.machine.as_str() && r.account == file.account).collect();
        if connected.iter().any(|r| r.key == file.key) {
            matched += 1;
        } else if !file.configured
            && !connected.is_empty()
            && connected.iter().all(|r| renewed_from(issued, &r.key, &file.key))
        {
            matched += 1;
            renewed += 1;
        } else if connected.is_empty() {
            down.push(file);
        } else {
            let keys: Vec<&str> = connected.iter().map(|r| r.key.as_str()).collect();
            stale.push((
                &file.machine,
                format!(
                    "{} holds {}, but the hub sees {}'s uplink connected as {}",
                    file.path.display(),
                    file.key,
                    file.machine,
                    keys.join(", ")
                ),
            ));
        }
    }
    let down_detail = || {
        let names: Vec<String> = down.iter().map(|f| f.path.display().to_string()).collect();
        format!("no uplink connected with {}", names.join(", "))
    };
    if !stale.is_empty() {
        let mut machines: Vec<&Machine> = stale.iter().map(|(machine, _)| *machine).collect();
        machines.sort();
        machines.dedup();
        let stale: Vec<&str> = stale.iter().map(|(_, detail)| detail.as_str()).collect();
        let detail = format!(
            "{}: the leaf node read its credentials before they were reissued, and a reload of an unchanged \
             configuration keeps its uplinks connected",
            stale.join("; ")
        );
        let fixes = machines
            .iter()
            .map(|machine| {
                format!(
                    "on {machine}: {}",
                    leaf::restart_for_reissued(&format!(
                        "or run `ants-node leaf config {machine} --uplink URL ...` again there, which connects them again"
                    ))
                )
            })
            .collect();
        return Check::fail(CHECK, detail, fixes);
    }
    if matched == 0 {
        return Check::skip(CHECK, format!("the hub sees no uplink of these leaf nodes connected: {}", down_detail()));
    }
    let mut detail = format!("the hub sees {matched} uplinks connected with the keys of their credentials files");
    if renewed > 0 {
        detail = format!("{detail} ({renewed} renewed since, from the team's copy)");
    }
    if !down.is_empty() {
        detail = format!("{detail}; {}", down_detail());
    }
    Check::ok(CHECK, detail)
}
