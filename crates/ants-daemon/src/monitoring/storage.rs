//! Watching the JetStream storage the ants depend on: the hub's, and that of the machine's leaf node, which keeps the
//! outbox. A full store refuses every message: webhooks answer 503, and ants keep messages in outboxes or retry them.
//!
//! One ant of each daemon process per server ([`Watcher::server`]) reads the account's JetStream usage every
//! [`CHECK_EVERY`] ([`measure`]) and notes it for the metrics ([`crate::monitoring::metrics::stored`]). Past
//! [`Settings::warn_percent`] of a store's limit, it warns the default human on a thread of its own, carrying a
//! level-0 [`EscalationReason::Storage`] escalation so that `ants webhook serve` pushes it, and names the streams
//! using most ([`largest`]). One warning goes out per crossing, whichever daemons see it and however often they
//! restart: the daemon that creates the shared note [`storage_warning_key`] warns, and the note is deleted once usage
//! falls [`HYSTERESIS`] points below the share, measured against the limit and share the note records, so that the next
//! crossing warns again even when daemons configure different limits. A higher threshold replaces the note once
//! crossed; a failed warning stays pending and any daemon retries under the same message and thread IDs.
//!
//! A store's limit is the account's, when it has one; else, for the hub, `max_file_store` and `max_memory_store` of
//! [`Settings`], and for a leaf node the limits `ants leaf config` writes. With no limit known, the usage is only
//! reported.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use ants_proto::{Envelope, Escalation, EscalationReason, JsDomain, UserId, Uuid, storage_warning_key};
use anyhow::{Context as _, Result};
use async_nats::jetstream::{self, account::Account, stream::StorageType};
use futures::TryStreamExt as _;
use serde::{Deserialize, Deserializer, Serialize};
use tokio::time::Instant;

use crate::bus;
use crate::records::direct_kv::{DirectKv, Lookup};
use crate::sync::MutexExt as _;

/// How often the usage is read.
pub const CHECK_EVERY: Duration = Duration::from_mins(5);
/// How long after starting the usage is first read.
const FIRST_CHECK: Duration = Duration::from_secs(30);
/// The default [`Settings::warn_percent`].
pub const DEFAULT_WARN_PERCENT: u8 = 80;
/// Points below the warning share usage falls to before a later crossing warns again.
pub const HYSTERESIS: u64 = 5;
/// The limits of the leaf node's JetStream that `ants leaf config` writes.
pub const LEAF_FILE_STORE: u64 = 1 << 30;
pub const LEAF_MEMORY_STORE: u64 = 64 << 20;
/// Streams a warning names.
const LARGEST: usize = 3;

/// The `[storage]` table of the config file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Settings {
    /// The share of a store's limit, in percent, past which the humans are warned; 0 for never.
    pub warn_percent: u8,
    /// The hub's `max_file_store` and `max_memory_store`, which its account's JetStream info does not tell.
    #[serde(deserialize_with = "size")]
    pub max_file_store: Option<u64>,
    #[serde(deserialize_with = "size")]
    pub max_memory_store: Option<u64>,
}

impl Default for Settings {
    fn default() -> Self {
        Self { warn_percent: DEFAULT_WARN_PERCENT, max_file_store: None, max_memory_store: None }
    }
}

impl Settings {
    pub fn validate(&self) -> Result<()> {
        if self.warn_percent >= 100 {
            anyhow::bail!("[storage] warn_percent must be below 100 (0 for no warning)");
        }
        Ok(())
    }
}

fn size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    deserialize_size(deserializer).map(Some)
}

/// A size given as bytes or as text [`parse_size`] reads, for a config key.
pub(crate) fn deserialize_size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Size {
        Bytes(u64),
        Text(String),
    }
    match Size::deserialize(deserializer)? {
        Size::Bytes(bytes) => Ok(bytes),
        Size::Text(text) => parse_size(&text).map_err(serde::de::Error::custom),
    }
}

/// A size as nats-server reads `max_file_store`: bytes, or a number with `K`, `M`, `G` or `T`, alone or followed by
/// `B`, each 1024 times the one before.
pub fn parse_size(text: &str) -> Result<u64, String> {
    let invalid = || format!("invalid size {text:?} (such as 1073741824, 512MB or 10GB)");
    let digits = text.find(|c: char| !c.is_ascii_digit()).unwrap_or(text.len());
    let (number, unit) = text.split_at(digits);
    let number: u64 = number.parse().map_err(|_| invalid())?;
    let shift = match unit.trim_start().to_ascii_uppercase().as_str() {
        "" | "B" => 0,
        "K" | "KB" => 10,
        "M" | "MB" => 20,
        "G" | "GB" => 30,
        "T" | "TB" => 40,
        _ => return Err(invalid()),
    };
    number.checked_mul(1 << shift).ok_or_else(invalid)
}

/// `bytes` as text [`parse_size`] reads back to the same number: in the largest unit dividing it evenly.
pub fn format_size(bytes: u64) -> String {
    let units = ["", "KB", "MB", "GB", "TB"];
    let at = (0..units.len()).rev().find(|i| bytes != 0 && bytes.is_multiple_of(1u64 << (10 * i))).unwrap_or(0);
    format!("{}{}", bytes >> (10 * at), units[at])
}

/// `bytes` in the largest unit [`parse_size`] reads that keeps a whole number in front, to one decimal.
pub fn show_size(bytes: u64) -> String {
    let units = ["B", "KB", "MB", "GB", "TB"];
    let at = (0..units.len()).rev().find(|i| bytes >> (10 * i) > 0).unwrap_or(0);
    if at == 0 {
        return format!("{bytes} B");
    }
    let value = bytes as f64 / (1u64 << (10 * at)) as f64;
    format!("{value:.1} {}", units[at])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Store {
    File,
    Memory,
}

impl Store {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Memory => "memory",
        }
    }

    /// Its key in [`Settings`], as in nats-server's jetstream block.
    pub fn setting(self) -> &'static str {
        match self {
            Self::File => "max_file_store",
            Self::Memory => "max_memory_store",
        }
    }

    /// Its limit in an account's JetStream limits.
    pub fn account_limit(self) -> &'static str {
        match self {
            Self::File => "max_storage",
            Self::Memory => "max_memory",
        }
    }

    fn holds(self, storage: StorageType) -> bool {
        matches!((self, storage), (Self::File, StorageType::File) | (Self::Memory, StorageType::Memory))
    }
}

/// What one JetStream store holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Usage {
    /// The domain of the JetStream that answered.
    pub domain: Option<String>,
    /// Whether it is the leaf node's own JetStream, not the hub's.
    pub leaf: bool,
    pub store: Store,
    pub used: u64,
    pub limit: Option<u64>,
}

impl Usage {
    /// The share of its limit used, in percent, when the limit is known.
    pub fn percent(&self) -> Option<u64> {
        let limit = self.limit.filter(|limit| *limit > 0)?;
        Some((u128::from(self.used) * 100 / u128::from(limit)) as u64)
    }

    /// Whether it is past `warn_percent` of its limit; never when that is 0.
    pub fn over(&self, warn_percent: u8) -> bool {
        warn_percent > 0 && self.percent().is_some_and(|p| p >= u64::from(warn_percent))
    }

    /// Whether it is far enough under `warn_percent` that passing it again warns again.
    fn under(&self, warn_percent: u8) -> bool {
        self.percent().is_some_and(|p| p + HYSTERESIS < u64::from(warn_percent))
    }

    /// What to do about it filling up.
    pub fn fix(&self) -> String {
        if self.leaf {
            format!(
                "check the leaf node's uplink: its outbox keeps what the hub has not taken; or raise {} in the leaf's \
                 jetstream block",
                self.store.setting()
            )
        } else {
            format!(
                "raise {0} in the hub's jetstream block, and in [storage] of the ants config, or remove what is no \
                 longer needed (`ants dead list` shows dead letters)",
                self.store.setting()
            )
        }
    }

    /// The warning to the humans, naming the `largest` streams.
    pub fn warning(&self, largest: &[(String, u64)]) -> String {
        let using_most = using_most(largest).map_or_default(|streams| format!(" Using most: {streams}."));
        format!(
            "{self}.{using_most} Once full, JetStream refuses new messages: webhooks answer 503, and ants keep messages in outboxes or \
             retry them. To fix: {}.",
            self.fix()
        )
    }
}

/// The `largest` streams with their sizes, such as `ANTS 7.9 GB, KV_ants_sessions 12.0 MB`; None for none.
pub fn using_most(largest: &[(String, u64)]) -> Option<String> {
    let streams: Vec<String> = largest.iter().map(|(name, bytes)| format!("{name} {}", show_size(*bytes))).collect();
    (!streams.is_empty()).then(|| streams.join(", "))
}

impl fmt::Display for Usage {
    /// Such as `JetStream file store of the hub (domain hub): 8.0 GB of 10.0 GB, 80%`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let whose = if self.leaf { "the leaf node" } else { "the hub" };
        write!(f, "JetStream {} store of {whose}", self.store.as_str())?;
        if let Some(domain) = &self.domain {
            write!(f, " (domain {domain})")?;
        }
        write!(f, ": {}", show_size(self.used))?;
        match (self.limit, self.percent()) {
            (Some(limit), Some(percent)) => write!(f, " of {}, {percent}%", show_size(limit)),
            _ => write!(f, ", limit unknown"),
        }
    }
}

/// What one read of the account's JetStream info tells: the usage of the hub's JetStream and of the leaf node's own
/// (when the client connects through one), and the hub account's [`AccountCaps`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Measured {
    pub usages: Vec<Usage>,
    /// The hub account's caps; none when the hub's JetStream did not answer.
    pub caps: Option<AccountCaps>,
}

/// The usage of the hub's JetStream, through `js` (of `hub_domain`), and of the leaf node's the client of `js`
/// connects to, when it has one: the JetStream answering without a domain, in another domain. Fails when neither
/// answers.
pub async fn measure(
    js: &jetstream::Context,
    hub_domain: Option<&JsDomain>,
    settings: &Settings,
) -> Result<Vec<Usage>> {
    measure_with_caps(js, hub_domain, settings).await.map(|measured| measured.usages)
}

/// [`measure`], with the hub account's [`AccountCaps`] from the same two requests.
pub async fn measure_with_caps(
    js: &jetstream::Context,
    hub_domain: Option<&JsDomain>,
    settings: &Settings,
) -> Result<Measured> {
    let plain = jetstream::new(js.client());
    let (hub, own) = tokio::join!(js.query_account(), plain.query_account());
    let mut measured = Measured::default();
    let hub = hub.map(|account| {
        measured.usages.extend(usages(&account, JetStream::Hub, settings));
        measured.caps = Some(AccountCaps::of(&account));
    });
    if let Ok(account) = own
        && domain(&account).is_some_and(|d| Some(d) != hub_domain.map(JsDomain::as_str))
    {
        measured.usages.extend(usages(&account, JetStream::Leaf, settings));
    }
    match hub {
        Err(e) if measured.usages.is_empty() => Err(e).context("reading the account's JetStream info"),
        _ => Ok(measured),
    }
}

/// How many streams or consumers an account holds, against its limit when it has one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Count {
    /// What is counted, such as `streams`.
    pub noun: &'static str,
    pub used: u64,
    pub limit: Option<u64>,
}

impl Count {
    fn new(noun: &'static str, used: usize, limit: Option<i64>) -> Self {
        let limit = limit.and_then(|n| u64::try_from(n).ok()).filter(|n| *n > 0);
        Self { noun, used: used as u64, limit }
    }

    /// The share of its limit held, in percent, when the limit is known.
    pub fn percent(&self) -> Option<u64> {
        let limit = self.limit?;
        Some((u128::from(self.used) * 100 / u128::from(limit)) as u64)
    }

    /// Whether it is past `warn_percent` of its limit; never when that is 0.
    pub fn over(&self, warn_percent: u8) -> bool {
        warn_percent > 0 && self.percent().is_some_and(|p| p >= u64::from(warn_percent))
    }
}

impl fmt::Display for Count {
    /// Such as `8 of 10 streams (80%)`, or `8 streams, no account limit`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.limit, self.percent()) {
            (Some(limit), Some(percent)) => write!(f, "{} of {limit} {} ({percent}%)", self.used, self.noun),
            _ => write!(f, "{} {}, no account limit", self.used, self.noun),
        }
    }
}

/// The limits of an account's JetStream besides its storage ([`Usage`]): what a host sets per account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountCaps {
    pub streams: Count,
    pub consumers: Count,
    /// Whether the account refuses a stream or bucket without `max_bytes`, which ants creates without.
    pub max_bytes_required: bool,
}

impl AccountCaps {
    pub fn of(account: &Account) -> Self {
        let limits = &account.limits;
        Self {
            streams: Count::new("streams", account.streams, limits.max_streams),
            consumers: Count::new("consumers", account.consumers, limits.max_consumers),
            max_bytes_required: limits.max_bytes_required,
        }
    }
}

fn domain(account: &Account) -> Option<&str> {
    account.domain.as_deref().filter(|d| !d.is_empty())
}

/// Whose JetStream an account's usage is: the hub's, or the leaf node's own.
#[derive(Clone, Copy, PartialEq, Eq)]
enum JetStream {
    Hub,
    Leaf,
}

fn usages(account: &Account, jetstream: JetStream, settings: &Settings) -> Vec<Usage> {
    let leaf = jetstream == JetStream::Leaf;
    let limit = |own: Option<i64>, leaf_limit: u64, configured: Option<u64>| {
        let own = own.and_then(|n| u64::try_from(n).ok()).filter(|n| *n > 0);
        own.or(if leaf { Some(leaf_limit) } else { configured })
    };
    let usage = |store, used, limit| Usage { domain: domain(account).map(str::to_owned), leaf, store, used, limit };
    let limits = &account.limits;
    let file = usage(Store::File, account.storage, limit(limits.max_storage, LEAF_FILE_STORE, settings.max_file_store));
    let memory =
        usage(Store::Memory, account.memory, limit(limits.max_memory, LEAF_MEMORY_STORE, settings.max_memory_store));
    let mut found = vec![file];
    if memory.used > 0 || memory.limit.is_some() {
        found.push(memory);
    }
    found
}

/// The `n` streams of `usage`'s store holding the most bytes, largest first, listed through `js` as [`measure`] got
/// it.
pub async fn largest(js: &jetstream::Context, usage: &Usage, n: usize) -> Result<Vec<(String, u64)>> {
    let js = if usage.leaf { jetstream::new(js.client()) } else { js.clone() };
    let mut sizes = Vec::new();
    let mut streams = js.streams();
    while let Some(info) = streams.try_next().await.context("listing the streams")? {
        if usage.store.holds(info.config.storage) {
            sizes.push((info.config.name, info.state.bytes));
        }
    }
    sizes.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    sizes.truncate(n);
    Ok(sizes)
}

/// When the ants of this process last read the usage, by [`Watcher::server`].
static CHECKED: Mutex<BTreeMap<String, Instant>> = Mutex::new(BTreeMap::new());

/// Whether this ant reads the usage of `server` now: none of the process's ants did in the last half `every`.
fn claim(server: &str, every: Duration) -> bool {
    let now = Instant::now();
    let mut checked = CHECKED.locked();
    if checked.get(server).is_some_and(|at| now.duration_since(*at) < every / 2) {
        return false;
    }
    checked.insert(server.to_owned(), now);
    true
}

/// An ant's daemon watching the storage.
pub struct Watcher {
    pub js: jetstream::Context,
    pub hub_domain: Option<JsDomain>,
    /// The sessions bucket, which keeps the shared notes of the warnings given.
    pub notes: DirectKv,
    pub ant: UserId,
    /// Who gets the warnings.
    pub human: UserId,
    pub settings: Settings,
    /// The server the ant connects to and its domain, the same for the ants of the process that see the same stores.
    pub server: String,
}

/// The limit and share that made a warning cross, so another daemon's fallback limit cannot reset it, and the
/// pending notice any ant may retry if publishing it failed.
#[derive(Default, Deserialize, Serialize)]
struct Crossing {
    #[serde(skip_serializing_if = "Option::is_none")]
    by: Option<UserId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    percent: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    warn_percent: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    notice: Option<Envelope>,
    #[serde(default)]
    pending: bool,
}

impl Crossing {
    fn new(usage: &Usage, warn_percent: u8, notice: &Envelope) -> Self {
        Self {
            by: Some(notice.from.clone()),
            percent: usage.percent(),
            at: Some(notice.sent_at),
            limit: usage.limit,
            warn_percent: Some(warn_percent),
            notice: Some(notice.clone()),
            pending: true,
        }
    }

    fn read(key: &str, note: &[u8]) -> Self {
        match serde_json::from_slice::<Self>(note) {
            Ok(crossing) if !crossing.pending || crossing.notice.is_some() => return crossing,
            Ok(_) => tracing::warn!(key, "ignoring a pending storage warning lock with no notice"),
            Err(error) => tracing::warn!(key, %error, "ignoring an unreadable storage warning lock"),
        }
        Self::default()
    }

    fn under(&self, usage: &Usage, warn_percent: u8) -> bool {
        if warn_percent == 0 {
            return false;
        }
        match (self.limit.filter(|limit| *limit > 0), self.warn_percent.filter(|percent| *percent > 0)) {
            (Some(limit), Some(warn_percent)) => Usage { limit: Some(limit), ..usage.clone() }.under(warn_percent),
            // Notes written before the crossing was recorded use the reading daemon's threshold.
            _ => usage.under(warn_percent),
        }
    }

    fn over(&self, usage: &Usage, warn_percent: u8) -> bool {
        match (self.limit.filter(|limit| *limit > 0), self.warn_percent.filter(|percent| *percent > 0)) {
            (Some(limit), Some(warn_percent)) => Usage { limit: Some(limit), ..usage.clone() }.over(warn_percent),
            _ => usage.over(warn_percent),
        }
    }

    fn higher(&self, usage: &Usage, warn_percent: u8) -> bool {
        let (Some(limit), Some(recorded), Some(share)) =
            (usage.limit.filter(|limit| *limit > 0), self.limit.filter(|limit| *limit > 0), self.warn_percent)
        else {
            return false;
        };
        usage.over(warn_percent)
            && share > 0
            && u128::from(limit) * u128::from(warn_percent) > u128::from(recorded) * u128::from(share)
    }

    fn pending(&self) -> Option<&Envelope> {
        self.notice.as_ref().filter(|_| self.pending)
    }
}

impl Watcher {
    /// Check every `every`, while no other ant of the process does.
    pub async fn watch(&self, every: Duration) {
        let mut tick = tokio::time::interval_at(Instant::now() + FIRST_CHECK.min(every), every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            if claim(&self.server, every) {
                self.check().await;
            }
        }
    }

    /// Read the usage, note it for the metrics, and warn of, or forget, each crossing.
    pub async fn check(&self) {
        let usages = match measure(&self.js, self.hub_domain.as_ref(), &self.settings).await {
            Ok(usages) => usages,
            Err(e) => {
                tracing::debug!(error = format!("{e:#}"), "not watching the JetStream storage");
                return;
            }
        };
        for usage in &usages {
            crate::monitoring::metrics::stored(usage.domain.as_deref(), usage.store.as_str(), usage.used, usage.limit);
            if let Err(e) = self.settle(usage).await {
                tracing::warn!(error = format!("{e:#}"), "{usage}; warning a human of it next time");
            }
        }
    }

    async fn settle(&self, usage: &Usage) -> Result<()> {
        let percent = self.settings.warn_percent;
        if percent == 0 {
            return Ok(());
        }
        let key = storage_warning_key(usage.domain.as_deref(), usage.store.as_str());
        if let (Lookup::Value(note), last) = self.notes.lookup_last(&key).await? {
            let crossing = Crossing::read(&key, &note);
            if crossing.under(usage, percent) {
                tracing::info!("{usage}; back under the warning share of {key}");
                if !self.notes.delete_expecting(&key, last, None).await? {
                    return Ok(());
                }
            } else if crossing.higher(usage, percent) {
                let notice = self.notice(usage).await;
                let note = Crossing::new(usage, percent, &notice);
                if !self.notes.update(&key, serde_json::to_vec(&note)?, last).await? {
                    return Ok(());
                }
                return self.warn(&key, &notice).await;
            } else {
                if crossing.over(usage, percent)
                    && let Some(notice) = crossing.pending()
                {
                    return self.warn(&key, notice).await;
                }
                return Ok(());
            }
        }
        if usage.over(percent) {
            let notice = self.notice(usage).await;
            let note = Crossing::new(usage, percent, &notice);
            if !self.notes.create(&key, serde_json::to_vec(&note)?).await? {
                return Ok(());
            }
            return self.warn(&key, &notice).await;
        }
        Ok(())
    }

    async fn notice(&self, usage: &Usage) -> Envelope {
        let largest = largest(&self.js, usage, LARGEST).await.unwrap_or_else(|e| {
            tracing::debug!(error = format!("{e:#}"), "naming the largest streams");
            Vec::new()
        });
        let notice = Envelope::new(self.ant.clone(), self.human.clone(), usage.warning(&largest));
        let escalation = Escalation::new(self.ant.clone(), notice.thread_id.clone(), EscalationReason::Storage);
        notice.with_escalation(Some(escalation))
    }

    async fn warn(&self, key: &str, notice: &Envelope) -> Result<()> {
        tracing::warn!("{key}; warning {}", self.human);
        // The sender subject is pinned to the publishing ant's credentials. The shared message ID still
        // deduplicates a retry under another sender, and the thread ID keeps it on the same thread.
        let mut notice = notice.clone();
        if notice.from != self.ant {
            notice.from = self.ant.clone();
            notice.escalation =
                Some(Box::new(Escalation::new(self.ant.clone(), notice.thread_id.clone(), EscalationReason::Storage)));
        }
        bus::publish_json(&self.js, notice.subject(), &notice, Some(&notice.id.to_string()))
            .await
            .context("warning a human")?;
        self.complete(key, &notice.id).await
    }

    async fn complete(&self, key: &str, id: &Uuid) -> Result<()> {
        let (Lookup::Value(note), last) = self.notes.lookup_last(key).await? else {
            return Ok(());
        };
        let mut crossing = Crossing::read(key, &note);
        if crossing.pending && crossing.notice.as_ref().is_some_and(|notice| &notice.id == id) {
            crossing.pending = false;
            crossing.notice = None;
            self.notes.update(key, serde_json::to_vec(&crossing)?, last).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_read_as_nats_server_reads_them_and_show_back() {
        assert_eq!(parse_size("1073741824"), Ok(1 << 30));
        assert_eq!(parse_size("64MB"), Ok(64 << 20));
        assert_eq!(parse_size("10g"), Ok(10 << 30));
        assert_eq!(parse_size("2 TB"), Ok(2 << 40));
        for bad in ["", "GB", "10 parsecs", "-1", "99999999999T"] {
            assert!(parse_size(bad).is_err(), "{bad:?}");
        }
        assert_eq!(show_size(512), "512 B");
        assert_eq!(show_size(64 << 20), "64.0 MB");
        assert_eq!(show_size((10 << 30) + (1 << 29)), "10.5 GB");
        for (bytes, text) in
            [(0, "0"), (700, "700"), (100 << 30, "100GB"), ((100 << 30) + 1, "107374182401"), (3 << 19, "1536KB")]
        {
            assert_eq!(format_size(bytes), text);
            assert_eq!(parse_size(text), Ok(bytes));
        }
    }

    #[test]
    fn a_limit_comes_from_the_account_else_the_config_or_the_leaf_s_defaults() {
        let account = |max_storage: Option<i64>, domain: &str| Account {
            storage: 900,
            memory: 0,
            domain: Some(domain.to_owned()).filter(|d| !d.is_empty()),
            limits: async_nats::jetstream::account::Limits { max_storage, ..Default::default() },
            ..Default::default()
        };
        let configured = Settings { max_file_store: Some(1000), ..Settings::default() };
        let hub = usages(&account(None, "hub"), JetStream::Hub, &configured);
        assert_eq!(hub.len(), 1, "no memory store in use or limited: {hub:?}");
        assert_eq!((hub[0].limit, hub[0].percent()), (Some(1000), Some(90)));
        assert_eq!(
            usages(&account(Some(9000), "hub"), JetStream::Hub, &configured)[0].percent(),
            Some(10),
            "the account's"
        );
        assert_eq!(usages(&account(None, ""), JetStream::Hub, &Settings::default())[0].limit, None, "unknown");
        let leaf = usages(&account(None, "m1"), JetStream::Leaf, &configured);
        assert_eq!(leaf.iter().map(|u| u.limit).collect::<Vec<_>>(), [Some(LEAF_FILE_STORE), Some(LEAF_MEMORY_STORE)]);
        assert_eq!(leaf[0].domain.as_deref(), Some("m1"));
    }

    #[test]
    fn caps_come_from_the_account_s_limits_and_count_only_positive_ones() {
        let account = |streams, consumers, limits: async_nats::jetstream::account::Limits| Account {
            streams,
            consumers,
            limits,
            ..Default::default()
        };
        let limits = async_nats::jetstream::account::Limits {
            max_streams: Some(10),
            max_consumers: Some(200),
            max_bytes_required: true,
            ..Default::default()
        };
        let caps = AccountCaps::of(&account(8, 100, limits));
        assert_eq!((caps.streams.percent(), caps.consumers.percent()), (Some(80), Some(50)));
        assert!(caps.streams.over(80) && !caps.consumers.over(80) && !caps.streams.over(0));
        assert!(caps.max_bytes_required);
        assert_eq!(caps.streams.to_string(), "8 of 10 streams (80%)");
        for unlimited in [None, Some(0)] {
            let none = async_nats::jetstream::account::Limits { max_streams: unlimited, ..Default::default() };
            let caps = AccountCaps::of(&account(8, 0, none));
            assert_eq!((caps.streams.percent(), caps.streams.over(80)), (None, false), "{unlimited:?}");
            assert_eq!(caps.streams.to_string(), "8 streams, no account limit");
            assert!(!caps.max_bytes_required);
        }
    }

    #[test]
    fn a_warning_comes_past_the_share_and_again_only_after_falling_well_under_it() {
        let usage = |used| Usage { domain: None, leaf: false, store: Store::File, used, limit: Some(100) };
        assert!(usage(80).over(80) && !usage(79).over(80) && !usage(100).over(0));
        assert!(!usage(76).under(80) && !usage(75).under(80) && usage(74).under(80));
        assert!(!Usage { limit: None, ..usage(100) }.over(80));
        let warning = usage(85).warning(&[("ANTS".to_owned(), 80), ("KV_ants_sessions".to_owned(), 5)]);
        assert!(warning.starts_with("JetStream file store of the hub: 85 B of 100 B, 85%. Using most: ANTS 80 B,"));
        assert!(warning.contains("raise max_file_store"), "{warning}");
        let leaf = Usage { domain: Some("m1".to_owned()), leaf: true, ..usage(85) };
        assert!(leaf.warning(&[]).contains("of the leaf node (domain m1)"));
        assert!(leaf.fix().contains("uplink"));
    }

    #[test]
    fn another_daemon_resets_only_against_the_limit_and_share_that_warned() {
        let usage = |used, limit: Option<u64>| Usage { domain: None, leaf: false, store: Store::File, used, limit };
        let crossing = Crossing { limit: Some(100), warn_percent: Some(80), ..Default::default() };
        assert!(!crossing.under(&usage(90, Some(1000)), 80), "a different fallback limit is not a reset");
        assert!(!crossing.under(&usage(75, Some(1000)), 80), "exactly five points below is still in hysteresis");
        assert!(!crossing.under(&usage(78, Some(100)), 90), "the reading daemon's different share is not a reset");
        assert!(crossing.under(&usage(74, Some(1000)), 80));
        assert!(
            crossing.under(&usage(74, Some(100)), 70),
            "the recorded share may reset while this daemon is over its own"
        );
        assert!(crossing.under(&usage(74, None), 80), "the shared limit also works when none is configured");
        assert!(!crossing.under(&usage(74, Some(1000)), 0), "disabled warnings do not reset");
        assert!(crossing.over(&usage(80, Some(1000)), 80), "a pending warning still retries at its recorded limit");
        let legacy = serde_json::from_slice::<Crossing>(br#"{"percent":90,"by":"dev-a"}"#).unwrap();
        assert!(legacy.under(&usage(74, Some(100)), 80));
        assert!(legacy.under(&usage(74, Some(1000)), 80), "legacy notes use the reading daemon's limit");
        assert!(!legacy.under(&usage(900, Some(1000)), 80), "legacy notes do not reset above that limit");
    }

    #[test]
    fn only_a_higher_threshold_replaces_a_standing_warning() {
        let usage = |used, limit| Usage { domain: None, leaf: false, store: Store::File, used, limit };
        let crossing = Crossing { limit: Some(100), warn_percent: Some(80), ..Default::default() };
        assert!(!crossing.higher(&usage(90, Some(100)), 80), "equal limit and share");
        assert!(!crossing.higher(&usage(90, Some(90)), 80), "a lower limit");
        assert!(!crossing.higher(&usage(90, Some(100)), 70), "a lower share");
        assert!(crossing.higher(&usage(90, Some(100)), 90), "a higher share");
        assert!(crossing.higher(&usage(160, Some(200)), 80), "a higher limit");
        assert!(!crossing.higher(&usage(90, Some(200)), 80), "not yet over the higher limit");
        assert!(!crossing.higher(&usage(90, Some(200)), 40), "equal threshold in bytes");
        assert!(!crossing.higher(&usage(90, None), 80), "no configured limit");
        let large = Crossing { limit: Some(u64::MAX), warn_percent: Some(99), ..Default::default() };
        assert!(!large.higher(&usage(u64::MAX, Some(u64::MAX)), 99), "the byte threshold does not overflow");
    }
}
