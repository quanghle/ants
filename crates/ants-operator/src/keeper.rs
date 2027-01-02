//! `ants keeper`: the colony's keeper, holding no account key. With the credentials of `ants-server auth keeper`
//! ([`ants_proto::Permissions::for_keeper`]), or none behind a leaf node whose uplink carries them, it answers ants'
//! reactions requests ([`reactions::serve`]), trail saves ([`ants_daemon::trail::keeper::serve`]), team changes
//! ([`ants_daemon::teams::keeper::serve`]) and task changes ([`ants_daemon::tasks::keeper::serve`]), puts the version
//! it runs ([`ants_proto::keeper_serving_key`]), and optionally serves the human reply feedback metrics. With
//! credentials that keep the buckets held in memory ([`ants_proto::Permissions::for_bucket_keeper`], a keeper on the
//! hub's), it also creates those buckets again when a restart of nats-server dropped them, as no ant's daemon or web
//! page may create a bucket.
//!
//! It reads nothing of the auth directory: the account key stays with `ants signer`.

mod feedback;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ants_daemon::bus;
use ants_daemon::monitoring::metrics;
use ants_daemon::records::direct_kv::DirectKv;
use ants_daemon::records::reactions;
use ants_daemon::secrets::creds;
use ants_daemon::tasks::keeper::{AdminVerifier, serve as serve_tasks};
use ants_proto::{COLONY_BUCKET, DEVICES_BUCKET, JsDomain, UserId, WEBHOOKS_BUCKET, subject};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream;
use futures::future::BoxFuture;

use crate::signing::signer::AbortOnDrop;

/// How often a service that failed, such as on a bucket `ants init` has not made yet, starts again.
pub const RETRY: Duration = Duration::from_secs(10);
/// How often the keeper creates the buckets held in memory that are missing: twice per heartbeat of a presence
/// ([`ants_proto::PRESENCE_HEARTBEAT`]), so a web page's is stored again at its next heartbeat or the one after.
pub const BUCKETS_EVERY: Duration = Duration::from_secs(5);

/// How `ants keeper` runs.
pub struct Options {
    /// Serve health and human reply feedback metrics on this address, if given.
    pub metrics: Option<SocketAddr>,
    /// The HTTP service already owns task changes: keep only the other three services and the hub's buckets.
    pub no_tasks: bool,
    /// How often a service that failed starts again ([`RETRY`]).
    pub retry: Duration,
    /// How often the buckets held in memory are created when missing ([`BUCKETS_EVERY`]).
    pub buckets_every: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self { metrics: None, no_tasks: false, retry: RETRY, buckets_every: BUCKETS_EVERY }
    }
}

/// `ants keeper`: connect to the server at `url` as [`UserId::keeper`] with `creds`, the keeper's, retrying until the
/// server answers, and answer ants' reactions requests, trail saves, team changes and task changes until `stop`
/// completes, each started again every [`Options::retry`] after it fails. Creates the buckets held in memory only with
/// credentials allowing it ([`keeps_buckets`]).
pub async fn serve(
    url: &str,
    creds: Option<&Path>,
    js_domain: Option<&JsDomain>,
    options: &Options,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    let buckets = match creds {
        Some(path) => {
            check(path)?;
            keeps_buckets(&creds::publish_allowed(path)?)
        }
        None => false,
    };
    let accounts: Vec<String> = creds.map(creds::account).transpose()?.into_iter().collect();
    tokio::pin!(stop);
    let me = UserId::keeper();
    let connecting = bus::connect_retrying(url, creds, js_domain, &me, "ants-keeper", &mut stop);
    let Some((client, js)) = connecting.await.context("connecting")? else { return Ok(()) };
    let _metrics;
    let _feedback = match options.metrics {
        Some(addr) => {
            let feedback = Arc::new(feedback::Feedback::default());
            _metrics = metrics::start(addr, feedback.clone()).await?;
            Some(feedback.start(js.clone(), js_domain.cloned(), options.retry))
        }
        None => None,
    };
    let domain = js_domain.cloned();
    let mut running = vec![
        keep("reactions requests", options.retry, {
            let (client, js, domain) = (client.clone(), js.clone(), domain.clone());
            move || {
                Box::pin(reactions::serve(
                    client.clone(),
                    js.clone(),
                    domain.clone(),
                    reactions::Answering::ListsAndChanges,
                ))
            }
        }),
        keep("trail saves", options.retry, {
            let (client, js, domain) = (client.clone(), js.clone(), domain.clone());
            move || Box::pin(ants_daemon::trail::keeper::serve(client.clone(), js.clone(), domain.clone()))
        }),
        keep("team changes", options.retry, {
            let (client, js, domain) = (client.clone(), js.clone(), domain.clone());
            move || Box::pin(ants_daemon::teams::keeper::serve(client.clone(), js.clone(), domain.clone()))
        }),
        AbortOnDrop(tokio::spawn(publish_serving(js.clone(), domain.clone(), options.retry))),
    ];
    if !options.no_tasks {
        let (client, js) = (client.clone(), js.clone());
        let devices = DirectKv::new(&js, domain.as_ref(), DEVICES_BUCKET).await?;
        running.push(keep("task changes", options.retry, {
            let domain = domain.clone();
            move || {
                Box::pin(serve_tasks(
                    client.clone(),
                    js.clone(),
                    domain.clone(),
                    Some(AdminVerifier { accounts: accounts.clone(), devices: devices.clone() }),
                ))
            }
        }));
    }
    if buckets {
        running.push(AbortOnDrop(tokio::spawn(keep_in_memory(js.clone(), options.buckets_every))));
    }

    client.flush().await?;
    stop.await;
    drop(running);
    Ok(())
}

/// Whether `[server]` of `path` configures the HTTP service's bus and so owns task changes. The standalone keeper
/// still answers the other three services and keeps the hub's in-memory buckets.
pub(crate) fn service_tasks(path: &Path) -> Result<bool> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
    };
    let file: toml::Value = toml::from_str(&text).with_context(|| format!("reading {}", path.display()))?;
    let Some(server) = file.get("server") else { return Ok(false) };
    let nats = server.get("nats").and_then(toml::Value::as_str);
    let creds = server.get("creds").and_then(toml::Value::as_str);
    if (nats.is_some() && creds.is_none())
        || (creds.is_some() && nats.is_none() && file.get("nats").and_then(toml::Value::as_str).is_none())
    {
        bail!("[server] nats and creds must be set together to watch bus revocations");
    }
    Ok(creds.is_some())
}

/// The config file for this invocation, including the selected colony's.
pub(crate) fn config_path(explicit: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(path) = explicit { Ok(path) } else { crate::defaults::config_file() }
}

/// Refuse credentials other than the keeper's: those the CLI's `[cli]` table names, a human's, would serve as the
/// human.
fn check(path: &Path) -> Result<()> {
    let finding = creds::check(path)?;
    if finding.kind != creds::Kind::Keeper {
        bail!(
            "{} holds {}'s credentials, not the keeper's: give --creds the file of `ants-server auth keeper`",
            path.display(),
            finding.name
        );
    }
    Ok(())
}

/// Whether credentials allowing to publish to `publish` keep the buckets held in memory: those of a keeper on the hub
/// ([`ants_proto::Permissions::for_bucket_keeper`]), not one behind a leaf node, whose uplink carries none.
pub(crate) fn keeps_buckets(publish: &[String]) -> bool {
    let create = format!("API.STREAM.CREATE.{}", subject::kv_stream(COLONY_BUCKET));
    publish.iter().any(|s| s.strip_prefix("$JS.").is_some_and(|rest| rest.ends_with(&create)))
}

/// Run the service `start` makes until it ends, again every `retry` after it fails, for as long as the returned guard
/// lives.
fn keep<F>(what: &'static str, retry: Duration, start: F) -> AbortOnDrop
where
    F: Fn() -> BoxFuture<'static, Result<()>> + Send + 'static,
{
    AbortOnDrop(tokio::spawn(async move {
        loop {
            match start().await {
                Ok(()) => tracing::warn!("answering {what} stopped, again in {retry:?}"),
                Err(e) => tracing::warn!("answering {what}, again in {retry:?}: {e:#}"),
            }
            tokio::time::sleep(retry).await;
        }
    }))
}

/// Put the version of ants the keeper runs ([`ants_proto::keeper_serving_key`]) for `ants doctor` and `ants update`
/// to read, once the webhooks bucket is there.
async fn publish_serving(js: jetstream::Context, domain: Option<JsDomain>, retry: Duration) {
    let kv = loop {
        match DirectKv::new(&js, domain.as_ref(), WEBHOOKS_BUCKET).await {
            Ok(kv) => break kv,
            Err(e) => tracing::warn!("publishing the version the keeper runs, again in {retry:?}: {e:#}"),
        }
        tokio::time::sleep(retry).await;
    };
    let serving = crate::release::versions::serving().await;
    crate::release::versions::keep_putting(kv, ants_proto::keeper_serving_key(), serving).await;
}

/// Create the buckets held in memory that are missing ([`ants_daemon::hub::ensure_in_memory`]) now and again every
/// `every`, for the heartbeats of daemons and web pages, whose credentials create no bucket, to be stored again after a
/// restart of nats-server. Its own task, so that a hub slow to answer holds up no request.
async fn keep_in_memory(hub: jetstream::Context, every: Duration) {
    let mut ticks = tokio::time::interval(every);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        if let Err(e) = Box::pin(ants_daemon::hub::ensure_in_memory(&hub)).await {
            tracing::debug!(error = format!("{e:#}"), "creating the buckets held in memory");
        }
    }
}

#[cfg(test)]
mod tests;
