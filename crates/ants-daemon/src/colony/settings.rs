//! The colony's settings ([`ColonySettings`]) as daemons and the CLI read and write them: the one entry of
//! [`COLONY_SETTINGS_BUCKET`], read by direct gets naming no subject past a message a stream relayed onto its key, and
//! written by humans by compare-and-set on the stream sequence of the key's last message ([`modify`]). A daemon reads
//! them anew at each attempt's start ([`Reader`]), never per prompt, and decides from them and the ant's own `trails`
//! key whether the ant's attempts need a trail ([`exemption`]).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ants_proto::{COLONY_SETTINGS_BUCKET, COLONY_SETTINGS_KEY, ColonySettings, JsDomain, TrailRule, UserId};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream;

use crate::records::direct_kv::{DirectKv, Lookup};

/// How often [`modify`] reads the settings again when another writer changed them meanwhile.
const TRIES: usize = 10;
/// How long a read at an attempt's start may take before the attempt goes on with the settings last read.
pub const READ_TIMEOUT: Duration = Duration::from_secs(3);

/// The settings as read: what they hold, or why the record cannot be read, and the stream sequence of the key's last
/// message, which [`write()`] expects (0 for none).
#[derive(Debug, Clone)]
pub struct Read {
    pub settings: Result<ColonySettings, String>,
    pub last: u64,
}

/// The colony's settings of `js`, as credentials reading them by direct gets naming no subject reach them.
pub async fn open(js: &jetstream::Context, js_domain: Option<&JsDomain>) -> Result<DirectKv> {
    Ok(DirectKv::whole(js, js_domain, COLONY_SETTINGS_BUCKET).await?.past_relays())
}

/// Read the settings from `kv` ([`open`]): None when the bus keeps no [`COLONY_SETTINGS_BUCKET`]; an absent record
/// reads as the defaults. Fails only when the bucket is unreachable.
pub async fn read(kv: &DirectKv) -> Result<Option<Read>> {
    let (found, last) = kv.lookup_last(COLONY_SETTINGS_KEY).await.context("reading the colony's settings")?;
    let settings = match found {
        Lookup::NoBucket => return Ok(None),
        Lookup::NoValue => Ok(ColonySettings::default()),
        Lookup::Value(bytes) => ColonySettings::read(&bytes).map_err(|e| format!("the colony's settings: {e}")),
    };
    Ok(Some(Read { settings, last }))
}

/// The settings of `kv` as they stand, the defaults on a bus without [`COLONY_SETTINGS_BUCKET`]; fails on a record
/// that cannot be read.
pub async fn read_or_default(kv: &DirectKv) -> Result<ColonySettings> {
    match read(kv).await? {
        Some(read) => read.settings.map_err(anyhow::Error::msg),
        None => Ok(ColonySettings::default()),
    }
}

/// Store `settings` if the key's last message is still the one at stream sequence `last`: whether it stored them,
/// false when they changed meanwhile.
pub async fn write(kv: &DirectKv, settings: &ColonySettings, last: u64) -> Result<bool> {
    kv.update(COLONY_SETTINGS_KEY, serde_json::to_vec(settings)?, last).await
}

/// Change the settings of `kv` as `change` does, as `by`, a human, by compare-and-set, reading them again while
/// another writer changes them meanwhile. Returns them as stored. Refuses a bus without [`COLONY_SETTINGS_BUCKET`] and
/// a record that cannot be read, which a later version may have written.
pub async fn modify(kv: &DirectKv, by: &UserId, change: impl Fn(&mut ColonySettings)) -> Result<ColonySettings> {
    for _ in 0..TRIES {
        let Some(read) = read(kv).await? else {
            bail!("the bus keeps no {COLONY_SETTINGS_BUCKET}: run `ants init` with a human's credentials");
        };
        let mut settings = read.settings.map_err(anyhow::Error::msg)?;
        change(&mut settings);
        settings.by = Some(by.clone());
        settings.updated_at = Some(chrono::Utc::now());
        if write(kv, &settings, read.last).await? {
            return Ok(settings);
        }
    }
    bail!("the colony's settings kept changing: try again")
}

/// The switch exempting an ant's attempts from the trail rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exempt {
    /// The colony's setting ([`ColonySettings::trails`]) says optional.
    Colony,
    /// The ant's own `trails` key says optional.
    Ant,
}

impl Exempt {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Colony => "colony",
            Self::Ant => "ant",
        }
    }

    /// The switch in words, for the ant and humans.
    pub fn describe(self) -> &'static str {
        match self {
            Self::Colony => "the colony's setting (`ants colony set --trails optional`)",
            Self::Ant => "the ant's own `trails = \"optional\"`",
        }
    }
}

/// Whether the attempts of an ant whose own `trails` key is `ant` need a trail where the colony's setting is
/// `colony`: None when they do, both saying required; else the switch exempting them, the colony's first. The task's
/// own `no_trail` flag, the third switch, is the attempt's to weigh.
pub fn exemption(colony: TrailRule, ant: TrailRule) -> Option<Exempt> {
    if !colony.is_required() {
        Some(Exempt::Colony)
    } else if !ant.is_required() {
        Some(Exempt::Ant)
    } else {
        None
    }
}

/// The colony's settings as a daemon reads them at each attempt's start: anew, within [`READ_TIMEOUT`], else as last
/// read, else the defaults, which require trails. One direct get per attempt and nothing while idle: no watch, no
/// consumer, no copy of the bucket.
#[derive(Clone)]
pub struct Reader {
    kv: DirectKv,
    last: Arc<Mutex<Option<ColonySettings>>>,
}

impl Reader {
    /// The reader of the settings of `js`, as [`open`] reaches them.
    pub async fn open(js: &jetstream::Context, js_domain: Option<&JsDomain>) -> Result<Self> {
        Ok(Self::new(open(js, js_domain).await?))
    }

    pub fn new(kv: DirectKv) -> Self {
        Self { kv, last: Arc::default() }
    }

    /// The settings as they stand now: read anew; as last read when that fails or takes longer than [`READ_TIMEOUT`],
    /// which is logged; the defaults when nothing was read yet, or the record cannot be read. A bus without the bucket
    /// has the defaults.
    pub async fn current(&self) -> ColonySettings {
        let failed = match tokio::time::timeout(READ_TIMEOUT, read(&self.kv)).await {
            Ok(Ok(found)) => {
                let settings = match found.map(|read| read.settings) {
                    None => ColonySettings::default(),
                    Some(Ok(settings)) => settings,
                    Some(Err(e)) => {
                        tracing::warn!(error = e, "taking the colony's settings at their defaults");
                        ColonySettings::default()
                    }
                };
                *self.last.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(settings.clone());
                return settings;
            }
            Ok(Err(e)) => format!("{e:#}"),
            Err(_) => format!("no answer within {READ_TIMEOUT:?}"),
        };
        let last = self.last.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        tracing::warn!(
            error = failed,
            "reading the colony's settings; going on with those last read, else the defaults"
        );
        last.unwrap_or_default()
    }
}

#[cfg(test)]
mod tests;
