//! The revocations of a colony enforced in its cluster: [`push`] sends the JWTs of the accounts with their
//! revocations to a server through its system account, and `push_and_report` prints what was applied where, and how
//! to apply it otherwise, as `ants-server auth push` does and every command that revokes credentials after it. A colony on a
//! shared cluster, which holds no system account key, tells its host over HTTPS instead (`host`). Either way, the
//! revocations are recorded in the devices bucket first, with the colony's keys alone.

use std::path::Path;
use std::time::Duration;

use ants_daemon::bus::relayed;
use ants_proto::{DEVICES_BUCKET, JsDomain};
use anyhow::{Context as _, Result, bail};
use futures::StreamExt as _;

use super::host;
use super::revoke::{self, REVOKED, apply};
use crate::auth;
use crate::people::devices;
use crate::text::Say;

/// The inbox prefix of [`push`], where the leaf nodes' system account uplinks may answer it.
pub const PUSH_INBOX: &str = "_INBOX.ants-push";

/// How long [`push`] waits for more servers to answer once the one it pushed to has.
const PUSH_SETTLE: Duration = Duration::from_secs(1);

const PUSH_TIMEOUT: Duration = Duration::from_secs(10);

/// The servers that applied a pushed account.
#[derive(Debug)]
pub struct Pushed {
    /// The server pushed to.
    pub server: String,
    /// Other servers that answered, mostly leaf nodes connected to it through a system account uplink, each with the
    /// error it gave, if any.
    pub others: Vec<(String, Option<String>)>,
    /// Whether the server pushed to keeps the accounts pushed to it across restarts ([`keeps_accounts`]); none when
    /// it did not tell.
    pub kept: Option<bool>,
}

/// Send the JWTs of the team's bus account, store account and system account, with their revocations, to the server at
/// `url`, as a user of the system account signed with its key in `dir`; the server, and every leaf node connected to
/// it through a system account uplink, closes the connections of users revoked since. Fails unless the server applies
/// all three.
pub async fn push(url: &str, dir: &Path) -> Result<Pushed> {
    auth::require_operator(dir)?;
    ants_daemon::bus::check_url(url)?;
    let accounts = apply(dir)?;
    let client = connect_system(url, dir).await?;
    let server = client.server_info().server_name;
    let mut others = Vec::new();
    for (account, jwt) in accounts {
        others.extend(update(&client, &server, &account, jwt).await?);
    }
    Ok(Pushed { kept: keeps_accounts(&client).await, server, others })
}

/// Send `jwt`, that of `account`, through `client`, connected to `server`; the other servers that answered, each with
/// the error it gave, if any. Fails unless `server` applies it.
pub async fn update(
    client: &async_nats::Client,
    server: &str,
    account: &str,
    jwt: String,
) -> Result<Vec<(String, Option<String>)>> {
    let inbox = client.new_inbox();
    let mut answers = relayed::subscribe(client, inbox.clone()).await?;
    let subject = format!("$SYS.REQ.ACCOUNT.{account}.CLAIMS.UPDATE");
    client.publish_with_reply(subject, inbox, jwt.into()).await.context("asking the server to update the account")?;
    client.flush().await?;
    let mut until = tokio::time::Instant::now() + PUSH_TIMEOUT;
    let (mut pushed, mut others) = (None, Vec::new());
    while let Ok(Some(message)) = tokio::time::timeout_at(until, answers.next()).await {
        let (name, outcome) = answer(&message.payload);
        if name == server && pushed.is_none() {
            pushed = Some(outcome);
            until = tokio::time::Instant::now() + PUSH_SETTLE;
        } else {
            others.push((name, outcome));
        }
    }
    match pushed {
        None => bail!("no answer from server {server}"),
        Some(Some(error)) => bail!("server {server}: {error}"),
        Some(None) => Ok(others),
    }
}

/// A connection to the server at `url` as a short-lived user of the bus's system account, signed with its key in
/// `dir`. A refusal leaves an [`async_nats::ConnectError`] in the error's chain.
pub async fn connect_system(url: &str, dir: &Path) -> Result<async_nats::Client> {
    connect_with(url, &auth::system_creds(dir)?).await
}

/// A connection to the server at `url` with `creds`, those of a user of its system account.
pub async fn connect_with(url: &str, creds: &str) -> Result<async_nats::Client> {
    ants_daemon::bus::check_url(url)?;
    let connect = async_nats::ConnectOptions::with_credentials(creds)?
        .name("ants-auth")
        .custom_inbox_prefix(PUSH_INBOX)
        .connection_timeout(PUSH_TIMEOUT)
        .connect(url);
    let client = tokio::time::timeout(PUSH_TIMEOUT, connect).await.context("no answer from the server")?;
    client.context("connecting to NATS")
}

/// Whether the server `client` is connected to, as a system account user, keeps the accounts pushed to it across
/// restarts: only a `full` resolver answers `$SYS.REQ.CLAIMS.LIST`, which no leaf node's system account uplink may
/// hear. The `MEMORY` resolver of `server.conf` has none answer it, so a restart brings back the account of the
/// server's `server.conf`. None without an answer of that server.
pub async fn keeps_accounts(client: &async_nats::Client) -> Option<bool> {
    let server = client.server_info().server_name;
    match relayed::request(client, LIST_REQUEST, "".into()).await {
        Ok(answer) => {
            let answer: serde_json::Value = serde_json::from_slice(&answer.payload).ok()?;
            (answer["server"]["name"] == server.as_str() && answer["data"].is_array()).then_some(true)
        }
        Err(e) if e.kind() == async_nats::RequestErrorKind::NoResponders => Some(false),
        Err(_) => None,
    }
}

const LIST_REQUEST: &str = "$SYS.REQ.CLAIMS.LIST";

/// The server answering an account update, and the error it gave, if any.
fn answer(payload: &[u8]) -> (String, Option<String>) {
    let Ok(answer) = serde_json::from_slice::<serde_json::Value>(payload) else {
        return ("?".to_owned(), Some("unreadable answer".to_owned()));
    };
    let server = answer["server"]["name"].as_str().unwrap_or("?").to_owned();
    let error = match (answer["error"]["description"].as_str(), answer["data"]["message"].as_str()) {
        (Some(description), _) => Some(description.to_owned()),
        (None, Some("jwt updated")) => None,
        (None, Some(message)) => Some(format!("{message} (the account is not loaded there)")),
        (None, None) => Some(format!("unexpected answer {answer}")),
    };
    (server, error)
}

/// Record the revoked keys not recorded yet in the hub's directory of encryption keys at `url`, in JetStream domain
/// `domain` if it has one ([`devices::record_revocations`]), then enforce the revocations in the cluster, telling
/// `say` what was done and how to do the rest on failure: where `dir` holds the operator's keys, push the bus's
/// account to the server ([`push`]); on a shared cluster, post the revocations to the host's endpoint if the colony has
/// one ([`host::send`]), else say that the host keeps the connections open. The first is never withheld by the
/// second: the recording runs with the colony's keys alone, stopping the hub's own services at once, and fails the
/// command after the enforcement was tried too.
pub(crate) async fn push_and_report(url: &str, domain: Option<&JsDomain>, dir: &Path, say: &mut Say) -> Result<()> {
    push_and_report_to(url, domain, dir, None, say).await
}

/// [`push_and_report`], the host of a shared cluster reached at `revocation_url` rather than at the endpoint of
/// `host.toml` when given.
pub(crate) async fn push_and_report_to(
    url: &str,
    domain: Option<&JsDomain>,
    dir: &Path,
    revocation_url: Option<&str>,
    say: &mut Say,
) -> Result<()> {
    auth::require_colony(dir)?;
    let recorded = record_pushed(url, domain, dir).await;
    if let Ok(recorded) = &recorded {
        if !recorded.keys.is_empty() {
            say.line(format!(
                "recorded in {DEVICES_BUCKET} as revoked, so no message is sealed for their devices any more: {}",
                recorded.keys.join(", ")
            ));
        }
        if !recorded.cleared.is_empty() {
            say.line(format!(
                "deleted from {DEVICES_BUCKET} the entries of devices whose keys are revoked: {}",
                recorded.cleared.join(", ")
            ));
        }
    }
    let enforced = enforce(url, dir, revocation_url, say).await;
    let service = if recorded.is_ok() { super::report::to_service(dir).await } else { Ok(()) };
    both(both(recorded.map(drop), enforced), service)
}

/// Record the revoked keys not recorded yet ([`devices::record_revocations`]) and enforce the revocations in the
/// cluster as [`push_and_report`] does, saying nothing: the account pushed, or the host told when the colony has an
/// endpoint for it, which is no error when it has none.
pub(crate) async fn push_revocations(url: &str, domain: Option<&JsDomain>, dir: &Path) -> Result<()> {
    auth::require_colony(dir)?;
    let recorded = record_pushed(url, domain, dir).await;
    let enforced = enforce(url, dir, None, &mut Say::Gather(Vec::new())).await;
    let service = if recorded.is_ok() { super::report::to_service(dir).await } else { Ok(()) };
    both(both(recorded.map(drop), enforced), service)
}

/// The outcome of recording and enforcing: an error of either, of both together.
fn both(recorded: Result<()>, enforced: Result<()>) -> Result<()> {
    match (recorded, enforced) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(e), Ok(())) | (Ok(()), Err(e)) => Err(e),
        (Err(recorded), Err(enforced)) => Err(enforced.context(format!("{recorded:#}; and"))),
    }
}

/// Enforce the revocations of `dir` in the cluster at `url`: push the accounts where `dir` holds the operator's keys,
/// else post them to the host's endpoint, [`host::Host::load`] telling which.
async fn enforce(url: &str, dir: &Path, revocation_url: Option<&str>, say: &mut Say) -> Result<()> {
    if auth::holds_operator(dir) {
        return push_accounts(url, dir, say).await;
    }
    let host = host::Host::load(dir, revocation_url)?;
    let revocations = revoke::settle(dir)?;
    if host.revocation_url.is_none() {
        if !(revocations.team.is_empty() && revocations.store.is_empty()) {
            say.line(host::UNSET_NOTICE);
        }
        return Ok(());
    }
    let sent = host::send(dir, &host, &revocations).await.with_context(|| {
        format!(
            "the host was not told of the revocations, which stay recorded in {DEVICES_BUCKET} and {}: tell it with \
             `ants-server auth push --nats URL` once its endpoint is in reach",
            dir.join(REVOKED).display()
        )
    })?;
    for sent in sent {
        say.line(format!(
            "host {} applied the {} account's {} revocations; connections of revoked credentials are closed",
            sent.server, sent.kind, sent.revoked
        ));
    }
    Ok(())
}

/// Push the accounts to the server at `url` ([`push`]), telling `say` where it applied, or how to apply it otherwise on
/// failure.
async fn push_accounts(url: &str, dir: &Path, say: &mut Say) -> Result<()> {
    match push(url, dir).await {
        Ok(pushed) => {
            say.line(format!(
                "account pushed to server {} ({url}); connections of revoked credentials are closed",
                pushed.server
            ));
            let applied: Vec<&str> =
                pushed.others.iter().filter(|(_, error)| error.is_none()).map(|(name, _)| name.as_str()).collect();
            if !applied.is_empty() {
                say.line(format!("also applied by: {}", applied.join(", ")));
            }
            for (name, error) in &pushed.others {
                if let Some(error) = error {
                    say.line(format!("not applied by {name}: {error}"));
                }
            }
            let conf = dir.join(auth::SERVER_CONF);
            match pushed.kept {
                Some(true) => say.line(format!(
                    "server {} keeps it across restarts (full resolver): copy {} to it only for changes besides the \
                     account's (operator, system account, max_control_line)",
                    pushed.server,
                    conf.display()
                )),
                Some(false) => say.line(format!(
                    "server {0} keeps it in memory only: a restart brings back the account of its server.conf, so \
                     copy {1} to it and {3}; for it to keep pushed accounts, add `resolver {{ type: \
                     full, dir: \"/ABSOLUTE/DIR\" }}` after its `include \"{2}\"` and restart it",
                    pushed.server,
                    conf.display(),
                    auth::SERVER_CONF,
                    auth::RELOAD_SERVER_CONF
                )),
                None => say.line(format!(
                    "server {} did not tell whether it keeps pushed accounts across restarts (`ants doctor` on this \
                     machine checks it); without a full resolver, copy {} to it and {}",
                    pushed.server,
                    conf.display(),
                    auth::RELOAD_SERVER_CONF
                )),
            }
            say.line(
                "leaf nodes not listed (offline, or with no system account uplink) did not apply it: run `ants-server auth \
                 push` again once they are connected, unless the hub keeps it (they then catch up within 10 s of \
                 reconnecting)",
            );
            Ok(())
        }
        Err(e) => Err(e.context(format!(
            "the account was not pushed to {url}; the revocations stay in {}: push them with `ants-server auth push \
             --nats URL` once the hub is in reach, or copy server.conf to the hub and {}",
            dir.display(),
            auth::RELOAD_SERVER_CONF
        ))),
    }
}

async fn record_pushed(url: &str, domain: Option<&JsDomain>, dir: &Path) -> Result<devices::Recorded> {
    devices::record_revocations(url, domain, dir).await.with_context(|| {
        format!(
            "revocations are not all recorded in {DEVICES_BUCKET}: run `ants-server auth push --nats URL` again once the \
             hub is in reach"
        )
    })
}
