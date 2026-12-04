//! The data sense keeps of the ants a process serves ([`SenseStores`]): each ant's items, opened on first use from the
//! sense id in its home ([`ants_sense::identity`]), its event log in [`ants_proto::SENSE_STREAM`] over the machine's
//! host connection and its cache in its home. Existing caches remain available while disconnected, including after
//! process restart. One retry worker per host connection drains durable local outboxes after reconnect. An ant's sense
//! data travel to another bus by export and import ([`ants_sense::export`]); a home awaiting the import opens none of
//! them until it lands.
//!
//! The ant's identity record names its sense id ([`ants_proto::AntIdentity::sense`]), so its homes on every machine
//! open the same sense identity: the id of a home is written to a record naming none, the first writer winning, a home
//! without one takes the record's, an id is minted only when neither has one, and a home and a record naming different
//! ones are refused ([`SenseStores::identify`]). The card keeps the birth and the prompt count the record holds, noted
//! on opening, at each growth stage and when the daemon stops serving the ant ([`note_growth`]). When the record is
//! made again, sense also takes into account the growth the hub saved when a revoke deleted the earlier record.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ants_proto::provider::BoxFuture;
use ants_proto::{JsDomain, Machine, SenseId, UserId};
use ants_sense::export::{self, SenseExport};
use ants_sense::home::Home;
use ants_sense::identity;
use ants_sense::log::{AntLog, EventLog, LogErrorKind};
use ants_sense::remind;
use ants_sense::store::Cache;
use ants_sense::store::{Items, Shared, Store, StoreError, Stores, is_offline};
use anyhow::{Context as _, Result};
use async_nats::jetstream;
use serde::{Deserialize, Serialize};

use super::log::{AntSigner, DeviceRevocations, JetStreamLog};
use crate::profile::identity::Identity;

/// The items of the ants a process serves, reached over its host connection.
#[derive(Default)]
pub struct SenseStores {
    state: Mutex<State>,
    changed: tokio::sync::Notify,
    /// Why the process keeps none of its ants' data ([`SenseStores::unkept`]); None while it may.
    unkept: tokio::sync::watch::Sender<Option<String>>,
}

#[derive(Default)]
struct State {
    host: Host,
    /// Counts the host connections started, so one that ended after the next started leaves the next's state alone.
    generation: u64,
    ants: HashMap<UserId, Served>,
    route: Route,
    warned_unreadable_cards: HashSet<SenseId>,
}

#[derive(Default)]
enum Host {
    #[default]
    Off,
    Connecting,
    /// The link failed and waits to be tried again ([`SenseStores::retrying`]).
    Retrying,
    Up(Arc<Link>),
}

/// An ant served, and its items once opened.
struct Served {
    home: PathBuf,
    creds: Option<PathBuf>,
    /// A digest of the credentials as they were when served: the items, signed with them, open again once they change.
    signer: Option<u64>,
    items: Arc<tokio::sync::Mutex<Option<Opened>>>,
    named: Named,
}

/// What names the sense id of an ant served besides its home.
#[derive(Clone, Default)]
enum Named {
    /// Its daemon has not read its identity record yet: its items open only under the id its home keeps.
    #[default]
    Awaited,
    /// No identity record, as without an identities bucket: the home's id, minted there when it has none.
    Home,
    /// Its identity record, which the home's id is settled against on the next opening.
    Record(Arc<Identity>),
    /// The home's id is the one the record names.
    Settled,
}

type Opened = Arc<dyn Items>;
type Route = Arc<Mutex<Option<Arc<Link>>>>;

#[derive(Serialize, Deserialize)]
struct Context {
    machine: Machine,
    accounts: Vec<String>,
}

/// A host connection, over which sense reaches its logs.
pub struct Link {
    js: jetstream::Context,
    js_domain: Option<JsDomain>,
    /// The accounts whose ants sign events ([`AccountVerifier`](ants_sense::log::AccountVerifier)); none on a server
    /// without authentication.
    accounts: Vec<String>,
    machine: Machine,
    log: tokio::sync::OnceCell<JetStreamLog>,
    revocations: tokio::sync::OnceCell<DeviceRevocations>,
}

impl Link {
    /// The host connection `js`, made for `js_domain`, of `machine`, whose credentials are of `accounts`.
    pub fn new(js: jetstream::Context, js_domain: Option<JsDomain>, accounts: Vec<String>, machine: Machine) -> Self {
        Self {
            js,
            js_domain,
            accounts,
            machine,
            log: tokio::sync::OnceCell::new(),
            revocations: tokio::sync::OnceCell::new(),
        }
    }
}

/// A host connection starting, from `SenseStores::hosting` until dropped. Existing stores keep serving their
/// caches until [`Hosting::up`] supplies a connection, then follow that connection without losing queued writes.
pub struct Hosting {
    stores: Arc<SenseStores>,
    generation: u64,
    retry: Option<tokio::task::JoinHandle<()>>,
}

impl Hosting {
    /// The host connection is up as `link`: sense keeps its ants' data again (`SenseStores::unkept`).
    pub fn up(&self, link: Link) {
        let mut state = self.stores.state();
        if state.generation == self.generation {
            let link = Arc::new(link);
            *route(&state.route) = Some(link.clone());
            state.host = Host::Up(link);
            self.stores.changed.notify_one();
            self.stores.unkept(None);
        }
    }
}

impl Drop for Hosting {
    fn drop(&mut self) {
        if let Some(retry) = &self.retry {
            retry.abort();
        }
        let mut state = self.stores.state();
        if state.generation == self.generation {
            state.host = Host::Off;
            *route(&state.route) = None;
        }
    }
}

/// The host connection failed and is tried again, from `SenseStores::retrying` until dropped: the events of an ant
/// with no cache wait for it rather than being acked with no effect ([`Stores::link_retrying`]).
pub struct Retrying {
    stores: Arc<SenseStores>,
    generation: u64,
}

impl Drop for Retrying {
    fn drop(&mut self) {
        let mut state = self.stores.state();
        if state.generation == self.generation {
            state.host = Host::Off;
        }
    }
}

impl SenseStores {
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A host connection starts, replacing any before.
    pub fn hosting(self: &Arc<Self>) -> Hosting {
        let mut state = self.state();
        state.generation += 1;
        state.host = Host::Connecting;
        *route(&state.route) = None;
        let generation = state.generation;
        drop(state);
        let weak = Arc::downgrade(self);
        let retry = tokio::runtime::Handle::try_current().ok().map(|runtime| {
            runtime.spawn(async move {
                let mut tick = tokio::time::interval(Duration::from_secs(1));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    let Some(stores) = weak.upgrade() else { break };
                    if stores.state().generation != generation {
                        break;
                    }
                    tokio::select! {
                        _ = tick.tick() => {}
                        _ = stores.changed.notified() => {}
                    }
                    if stores.state().generation != generation {
                        break;
                    }
                    stores.retry_pending().await;
                }
            })
        });
        Hosting { stores: self.clone(), generation, retry }
    }

    /// The host connection failed and is tried again, replacing any before, until the next starts
    /// ([`Self::hosting`]) or the guard drops.
    pub fn retrying(self: &Arc<Self>) -> Retrying {
        let mut state = self.state();
        state.generation += 1;
        state.host = Host::Retrying;
        *route(&state.route) = None;
        Retrying { stores: self.clone(), generation: state.generation }
    }

    /// The process keeps none of its ants' data, for the reason `why`, as it makes no host connection and sense no link
    /// of its own; with None, it may again.
    pub fn unkept(&self, why: Option<String>) {
        self.unkept.send_if_modified(|current| {
            let changed = *current != why;
            *current = why;
            changed
        });
    }

    /// Why the process keeps none of its ants' data, followed ([`Self::unkept`]).
    pub fn why_unkept(&self) -> tokio::sync::watch::Receiver<Option<String>> {
        self.unkept.subscribe()
    }

    /// The process serves `ant`, whose home is `home` and whose credentials are at `creds`, if any. An ant served from
    /// the same home before under another name is no longer; one served again with other credentials, as after a
    /// revoke and re-add, signs with the new ones.
    pub fn serve(&self, ant: &UserId, home: &Path, creds: Option<PathBuf>) {
        let signer = creds.as_deref().and_then(digest);
        let mut state = self.state();
        state.ants.retain(|other, served| other == ant || served.home != home);
        if let Some(served) = state.ants.get(ant)
            && served.home == home
            && served.creds == creds
            && served.signer == signer
        {
            return;
        }
        let served = Served { home: home.to_owned(), creds, signer, items: Arc::default(), named: Named::Awaited };
        state.ants.insert(ant.clone(), served);
        self.changed.notify_one();
    }

    /// The daemon of `ant`, served, read its identity `record`, None when it has none, as without an identities bucket.
    /// Until then a home without a sense id opens nothing: the home's id is settled against the record on the next
    /// opening of its items, written to it when it names none, a home without one taking the record's or, when the
    /// record names none either, a new one written to the record first; a home and a record naming different ones are
    /// refused, the items opened before closed. Without a record, the home's id is minted when it has none.
    pub fn identify(&self, ant: &UserId, record: Option<Identity>) {
        if let Some(served) = self.state().ants.get_mut(ant) {
            served.named = record.map_or(Named::Home, |record| Named::Record(Arc::new(record)));
        }
    }

    /// Append what is pending of the data of `ant` to its log and close them, served no more, its files then at rest.
    pub async fn close(&self, ant: &UserId) -> Result<(), StoreError> {
        let Ok(of) = self.of(ant) else { return Ok(()) };
        if Home::new(&of.home).has_pending_writes() {
            let items = self.items(ant).await?;
            items.sync().await?;
            if items.pending().await? > 0 {
                return Err(StoreError::Unavailable(format!("changes of {ant} wait to be appended to its log")));
            }
        }
        self.state().ants.remove(ant);
        let items = of.items.lock().await.take();
        // The last use of them closes their cache.
        while items.as_ref().is_some_and(|items| Arc::strong_count(items) > 1) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    }

    /// Whether the home's id of `ant` is settled against its identity record, `items` still being the ones served.
    fn is_settled(&self, ant: &UserId, items: &Arc<tokio::sync::Mutex<Option<Opened>>>) -> bool {
        let state = self.state();
        state
            .ants
            .get(ant)
            .is_some_and(|served| Arc::ptr_eq(&served.items, items) && matches!(served.named, Named::Settled))
    }

    /// The home's id of `ant` is settled against the record in `named`, if `items` are still the ones served.
    fn settled(&self, ant: &UserId, items: &Arc<tokio::sync::Mutex<Option<Opened>>>) {
        if let Some(served) = self.state().ants.get_mut(ant)
            && Arc::ptr_eq(&served.items, items)
        {
            served.named = Named::Settled;
        }
    }

    async fn retry_pending(&self) {
        let served: Vec<_> = self
            .state()
            .ants
            .iter()
            .map(|(ant, served)| (ant.clone(), served.home.clone(), served.items.clone()))
            .collect();
        for (ant, home, opened) in served {
            let items = opened.lock().await.clone();
            if let Some(items) = items {
                if items.pending().await.is_ok_and(|count| count > 0) {
                    let _ = tokio::time::timeout(Duration::from_secs(15), items.sync()).await;
                }
            } else if Home::new(&home).has_pending_writes() {
                let _ = tokio::time::timeout(Duration::from_secs(15), self.items(&ant)).await;
            }
        }
    }
}

fn digest(file: &Path) -> Option<u64> {
    let mut hasher = std::hash::DefaultHasher::new();
    std::hash::Hash::hash(&std::fs::read(file).ok()?, &mut hasher);
    Some(std::hash::Hasher::finish(&hasher))
}

/// What [`SenseStores`] holds of an ant served.
struct Of {
    items: Arc<tokio::sync::Mutex<Option<Opened>>>,
    home: PathBuf,
    creds: Option<PathBuf>,
    link: Option<Arc<Link>>,
    route: Route,
    named: Named,
}

impl SenseStores {
    fn of(&self, ant: &UserId) -> Result<Of, StoreError> {
        let state = self.state();
        let served = state.ants.get(ant).ok_or_else(|| StoreError::NotKept(format!("{ant} is not served")))?;
        let link = match &state.host {
            Host::Off | Host::Connecting | Host::Retrying => None,
            Host::Up(link) => Some(link.clone()),
        };
        let (items, home, creds) = (served.items.clone(), served.home.clone(), served.creds.clone());
        Ok(Of { items, home, creds, link, route: state.route.clone(), named: served.named.clone() })
    }

    /// The items of `ant`, caught up with its log as they open, and again when `sync` says so: the calls of an ant
    /// wait for one another only while its items open or its sense id settles, never for a catch-up, which each
    /// makes in its turn at the log or shares ([`Store::sync_since`]).
    fn opened<'a>(&'a self, ant: &'a UserId, sync: bool) -> BoxFuture<'a, Result<Arc<dyn Items>, StoreError>> {
        Box::pin(async move {
            let asked = Instant::now();
            let of = self.of(ant)?;
            let files = Home::new(&of.home);
            if files.awaits_import() {
                return Err(StoreError::Unavailable(format!(
                    "the sense data of {ant} await their import: `ants ant import FILE --provider-only` imports them, \
                     removing {} starts afresh",
                    files.importing().display()
                )));
            }
            let current = of.items.lock().await.clone();
            let current = match current {
                Some(items) if sync => resync(&of.items, items, asked).await?,
                current => current,
            };
            let items = match current {
                Some(items) => items,
                None => self.open_slot(ant, &of).await?,
            };
            self.settle_named(ant, &of, &items).await?;
            Ok(items)
        })
    }

    /// Open the items of `ant` into their slot, caught up with their log as they open, unless another call opened
    /// them meanwhile.
    async fn open_slot(&self, ant: &UserId, of: &Of) -> Result<Opened, StoreError> {
        let mut opened = of.items.lock().await;
        if let Some(items) = opened.clone() {
            return Ok(items);
        }
        if of.link.is_none() && !Home::new(&of.home).cache().exists() {
            return Err(match self.state().host {
                Host::Connecting => StoreError::Unavailable("the host connection is not up yet".into()),
                _ => StoreError::NotKept(self.unkept.borrow().clone().unwrap_or_else(|| "no host connection".into())),
            });
        }
        if let Named::Record(record) = &of.named {
            take_named(ant, &of.home, record).await?;
        }
        let mint = matches!(of.named, Named::Home);
        let items = open(ant, &of.home, of.creds.as_deref(), of.link.as_deref(), of.route.clone(), mint)
            .await
            .map_err(|e| StoreError::Unavailable(format!("opening the sense data of {ant}: {e:#}")))?;
        *opened = Some(items.clone());
        Ok(items)
    }

    /// Settle the sense id of `ant` with the one its identity record names, once per slot and only while the host
    /// connection is up: `items`, refused, are closed.
    async fn settle_named(&self, ant: &UserId, of: &Of, items: &Opened) -> Result<(), StoreError> {
        let Named::Record(record) = &of.named else { return Ok(()) };
        let connected = async_nats::connection::State::Connected;
        if !of.link.as_ref().is_some_and(|link| link.js.client().connection_state() == connected) {
            return Ok(());
        }
        let mut opened = of.items.lock().await;
        // Unless a call that came with this one settled it meanwhile, or closed the items.
        if self.is_settled(ant, &of.items) || !opened.as_ref().is_some_and(|opened| Arc::ptr_eq(opened, items)) {
            return Ok(());
        }
        match settle(self, ant, &of.home, record, &**items).await {
            Ok(true) => self.settled(ant, &of.items),
            // Settled on a later call, the record or the card unread meanwhile.
            Ok(false) => {}
            Err(refused) => {
                *opened = None;
                return Err(refused);
            }
        }
        Ok(())
    }
}

/// Catch `items`, open in `slot`, up with their log, unless a catch-up since `asked` did: the items to serve, or none
/// once their log began anew with no write of theirs pending, the slot emptied for them to open again.
async fn resync(
    slot: &tokio::sync::Mutex<Option<Opened>>,
    items: Opened,
    asked: Instant,
) -> Result<Option<Opened>, StoreError> {
    match items.sync_since(asked).await {
        Err(StoreError::Log(error)) if error.kind == LogErrorKind::Incarnation && items.pending().await? == 0 => {
            let mut opened = slot.lock().await;
            // Unless another call opened them again meanwhile.
            if opened.as_ref().is_some_and(|opened| Arc::ptr_eq(opened, &items)) {
                *opened = None;
            }
            Ok(None)
        }
        // The items remain readable, including when a conflict requires explicit reconciliation.
        Ok(()) | Err(StoreError::Unavailable(_)) => Ok(Some(items)),
        // Out of reach the cache serves; reads meet any other failure as they append the writes pending.
        Err(StoreError::Log(error)) if is_offline(&error) || items.pending().await? > 0 => Ok(Some(items)),
        Err(error) => Err(error),
    }
}

impl Stores for SenseStores {
    fn items<'a>(&'a self, ant: &'a UserId) -> BoxFuture<'a, Result<Arc<dyn Items>, StoreError>> {
        self.opened(ant, false)
    }

    fn synced<'a>(&'a self, ant: &'a UserId) -> BoxFuture<'a, Result<Arc<dyn Items>, StoreError>> {
        self.opened(ant, true)
    }

    fn link_retrying(&self, ant: &UserId) -> bool {
        let state = self.state();
        matches!(state.host, Host::Retrying) && state.ants.contains_key(ant)
    }

    fn home(&self, ant: &UserId) -> Option<PathBuf> {
        self.of(ant).ok().map(|of| of.home)
    }

    fn export<'a>(&'a self, ant: &'a UserId) -> BoxFuture<'a, Result<SenseExport, StoreError>> {
        Box::pin(async move {
            let items = self.items(ant).await?;
            let Of { home, link, .. } = self.of(ant)?;
            let link = link.ok_or_else(|| StoreError::Unavailable("no host connection".into()))?;
            let messages = items.messages().await?;
            let skills = export::skill_files(&home)
                .map_err(|e| StoreError::Unavailable(format!("reading the skill files of {ant}: {e}")))?;
            Ok(export::pack(items.sense().await, ant.clone(), &messages, &link.accounts, skills)?)
        })
    }

    fn import<'a>(&'a self, ant: &'a UserId, export: SenseExport) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let Of { items, home, creds, link, route, .. } = self.of(ant)?;
            let link = link.ok_or_else(|| StoreError::Unavailable("no host connection".into()))?;
            let mut opened = items.lock().await;
            *opened = None;
            import(ant, &home, creds.as_deref(), &link, route, &export).await?;
            drop(opened);
            self.items(ant).await.map(drop)
        })
    }
}

/// Take `export` in as the sense data of `ant`, whose home is `home`, signed with its credentials at `creds`, over
/// `link`: under the export's sense id, which the home keeps unless it keeps another, refused then.
async fn import(
    ant: &UserId,
    home: &Path,
    creds: Option<&Path>,
    link: &Link,
    route: Route,
    export: &SenseExport,
) -> Result<(), StoreError> {
    let unavailable = |e: anyhow::Error| StoreError::Unavailable(format!("{e:#}"));
    let sense = &export.manifest.sense;
    match identity::read_id(home).map_err(|e| unavailable(e.into()))? {
        Some(id) if id != *sense => {
            return Err(StoreError::Unavailable(format!(
                "the home of {ant} keeps sense identity {id}, and the export is of {sense}"
            )));
        }
        Some(_) => {}
        None => identity::keep_id(home, sense).map_err(|e| unavailable(e.into()))?,
    }
    if Home::new(home).has_pending_writes() {
        return Err(StoreError::Unavailable(format!("changes of {ant} wait to be appended to its log here")));
    }
    let earlier = identity::earlier_names(home).map_err(|e| unavailable(e.into()))?;
    let log = link.log.get_or_try_init(|| JetStreamLog::open(&link.js)).await.map_err(|e| unavailable(e.into()))?;
    let signer = HostSigner {
        signer: AntSigner::load(ant, creds, &link.accounts).map_err(unavailable)?,
        ant: ant.clone(),
        accounts: link.accounts.clone(),
    };
    let incarnation = log.incarnation().to_owned();
    let log = HostLog { route: route.clone(), incarnation, accounts: link.accounts.clone() };
    let machine = link.machine.clone();
    let mut log =
        AntLog::new(log, signer, HostVerifier(route), sense.clone(), ant.clone(), machine, Some(home.into()))?
            .with_earlier_names(earlier);
    let imported = export::import(&mut log, export).await?;
    imported.write_skills(home).map_err(|e| unavailable(e.into()))?;
    export::import_done(home).map_err(|e| unavailable(e.into()))
}

/// The items of `ant`, whose home is `home`, under the sense id it keeps, minted there first if it has none when
/// `mint`, signed with its credentials at `creds`, over `link`; its events under the earlier names its home lists are
/// its own.
async fn open(
    ant: &UserId,
    home: &Path,
    creds: Option<&Path>,
    link: Option<&Link>,
    route: Route,
    mint: bool,
) -> Result<Arc<dyn Items>> {
    let sense = match identity::read_id(home)? {
        Some(sense) => sense,
        None if Home::new(home).has_pending_writes() => {
            anyhow::bail!("sense identity missing while pending writes remain; cache left untouched");
        }
        None if mint => identity::sense_id(home)?,
        None => anyhow::bail!("waiting for the daemon of {ant} to read its identity record, which names its sense id"),
    };
    let earlier =
        identity::earlier_names(home).with_context(|| format!("reading {}", Home::new(home).names().display()))?;
    // Opening checks the file whole, and creating it syncs.
    let opening = home.to_owned();
    let cache = tokio::task::spawn_blocking(move || Cache::open(&opening)).await??;
    let remote = match link {
        Some(link) if link.js.client().connection_state() == async_nats::connection::State::Connected => {
            match link.log.get_or_try_init(|| JetStreamLog::open(&link.js)).await {
                Ok(log) => Some(log.incarnation().to_owned()),
                Err(error) if is_offline(&error) => None,
                Err(error) => return Err(error.into()),
            }
        }
        _ => None,
    };
    let (context, incarnation) = match (link, remote) {
        (Some(link), Some(incarnation)) => {
            let context = Context { machine: link.machine.clone(), accounts: link.accounts.clone() };
            (context, incarnation)
        }
        _ => {
            let context = cache.context()?.context("no cached sense connection context")?;
            let context: Context = serde_json::from_value(context)?;
            let built = cache.built()?.context("sense cache has not been built from a log")?;
            (context, built.incarnation)
        }
    };
    let saved_context = serde_json::to_value(&context)?;
    let signer = HostSigner {
        signer: AntSigner::load(ant, creds, &context.accounts)?,
        ant: ant.clone(),
        accounts: context.accounts.clone(),
    };
    let log = HostLog { route: route.clone(), incarnation, accounts: context.accounts };
    let verifier = HostVerifier(route);
    let log = AntLog::new(log, signer, verifier, sense, ant.clone(), context.machine.clone(), Some(home.to_owned()))
        .map_err(|e| anyhow::anyhow!("{e}"))?
        .with_earlier_names(earlier);
    let store = Store::open(log, cache).await?.with_machine(context.machine);
    store.cache().set_context(&saved_context).await?;
    let reading = home.to_owned();
    let status = tokio::task::spawn_blocking(move || remind::checks::read_status(&reading)).await?;
    let status = status.unwrap_or_else(|error| {
        tracing::warn!(ant = %ant, error = %error, "the schedule of the ant's checks starts again from its reminders");
        None
    });
    Ok(Arc::new(Shared::new(store).with_checks(remind::Checks::new(status))))
}

mod host;
mod identify;

use host::{HostLog, HostSigner, HostVerifier, route};
pub(super) use identify::note_growth;
use identify::{settle, take_named};

#[cfg(test)]
mod tests;
