//! The side of a move of the machine the ant leaves. It answers what the target asks from the start of the move until the
//! target adopted the ant. Asked to release the ant, it has the daemon serving it stop once the ant is idle
//! ([`crate::leaving`]), marks its identity record moving, waits for what it sent to have reached the hub, closes what
//! the process keeps open of its home and packs that. The daemon serves the ant again as soon as the move failed, also
//! when the target, with the ant stopped, asks nothing for a while, and the target hears why whenever it asks.

use std::convert::Infallible;
use std::io::{Read as _, Seek as _};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use ants_proto::{
    AdminOp, AdminOrder, MOVE_CHUNK, Machine, MoveAnswer, MoveAsk, MoveOffer, MovePackage, MoveRecord, MoveReport,
    MoveStep, UserId, Uuid, duration,
};
use anyhow::{Context as _, Result, bail, ensure};
use async_nats::jetstream;
use chrono::Utc;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use serde_json::{Map, Value};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};

use super::{Moving, package, stream};
use crate::admin::add::leaf_uplink;
use crate::admin::{NO_CONFIG, Orders, Turn};
use crate::leaving::{Marker, Release};
use crate::profile::identity::Identity;
use crate::profile::shared::{self, Found};
use crate::sync::MutexExt as _;
use crate::{bus, config};

mod offer;
mod outbox;
#[cfg(test)]
mod tests;

/// How long the target hears that a move ended: as long as it may wait for an offer.
const TOLD_FOR: Duration = Duration::from_hours(7 * 24);
/// How long an offer answers the questions that repeat the one it was made for.
const OFFER_KEPT: Duration = Duration::from_secs(10);
/// How long the daemon serving the ant may take to tell what keeps it busy.
const BUSY_WAIT: Duration = Duration::from_secs(5);

/// How long a move waits; tests shorten it.
#[derive(Clone, Copy)]
struct Pace {
    /// For a question of the target, the ant still served.
    target: Duration,
    /// For the ant to go idle.
    idle: Duration,
    /// For what has to reach the bus or the disk, trying again.
    settle: Duration,
    /// For a question of the target, the ant stopped.
    silence: Duration,
    /// Between two looks at something waited for.
    check: Duration,
}

const PACE: Pace = Pace {
    target: Duration::from_hours(24),
    idle: Duration::from_mins(2),
    settle: Duration::from_mins(5),
    silence: Duration::from_mins(15),
    check: Duration::from_secs(2),
};

/// Carry out the step `record` is at, going on to the next ([`Moving::advance`]): what the move did, once done. An error
/// before [`MoveStep::Finishing`] ends the move, a later one has the step tried again.
pub(super) async fn step(moving: &Moving<'_>, record: &MoveRecord) -> Result<Option<MoveReport>> {
    if record.step >= MoveStep::Finishing {
        return finish(moving, record).await;
    }
    Source::new(moving, record, PACE)?.carry(record).boxed().await
}

/// Remove the ant the target adopted from this machine: what the move did here.
async fn finish(_moving: &Moving<'_>, _record: &MoveRecord) -> Result<Option<MoveReport>> {
    bail!("removing a moved ant is not built yet")
}

/// Undo what this machine did for a move that failed: whether it is undone, false when the target adopted the ant.
pub(super) async fn undo(moving: &Moving<'_>, record: &MoveRecord) -> Result<bool> {
    let (orders, order) = (moving.orders, &record.order);
    if record.step == MoveStep::Checking {
        return Ok(true);
    }
    if let Some(listed) = Listed::find(orders, &order.ant)? {
        let (_js, identity) = listed.connect(orders).await?;
        if !identity.take_back(order.id).await? {
            return Ok(false);
        }
        listed.marker.remove()?;
    }
    remove_packages(orders, order.id)?;
    Ok(true)
}

/// For how much longer the target is told, whatever it asks, that the move of `record` ended: none for a move under way
/// or to this machine.
pub(super) fn telling(record: &MoveRecord) -> Option<Duration> {
    let telling = record.is_source() && record.step.ended();
    telling.then(|| (record.updated_at + TOLD_FOR - Utc::now()).to_std().ok()).flatten()
}

/// Tell the target of the move of `record`, which ended, so for as long as [`telling`] says.
pub(super) async fn tell(moving: &Moving<'_>, record: &MoveRecord) {
    let (Some(left), Some(to)) = (telling(record), record.target()) else { return };
    let answer = |ask| {
        let reason = || record.error.clone().unwrap_or_else(|| "the move ended".to_owned());
        let answer = match ask {
            MoveAsk::End { .. } => MoveAnswer::Ended,
            _ => MoveAnswer::Refused { reason: reason() },
        };
        std::future::ready((answer, Vec::new())).boxed()
    };
    let _ = timeout(left, answering(moving, &record.order, to, answer)).await;
}

/// Answer what `to`, the target of `order`, asks with what `answer` says, until dropped.
async fn answering<'f>(
    moving: &Moving<'_>,
    order: &AdminOrder,
    to: &Machine,
    answer: impl Fn(MoveAsk) -> BoxFuture<'f, (MoveAnswer, Vec<u8>)>,
) -> Infallible {
    let Moving { js, stores, orders, .. } = moving;
    loop {
        let Err(e) = stream::answer(js.client().clone(), &stores.devices, orders, order, to, &answer).await;
        tracing::warn!(order = %order.id, error = format!("{e:#}"), "answering about a move");
        sleep(PACE.check).await;
    }
}

/// The ant as the config file lists it.
struct Listed {
    config: PathBuf,
    ant: config::Ant,
    home: PathBuf,
    harness_args: Vec<String>,
    marker: Marker,
}

impl Listed {
    /// `ant`, none when the config file does not list it.
    fn find(orders: &Orders, ant: &UserId) -> Result<Option<Self>> {
        let config = orders.config.as_ref().context(NO_CONFIG)?.path.clone();
        let loaded = config::load(&config)?;
        let Some(ant) = loaded.ants.into_iter().find(|listed| listed.name == *ant) else { return Ok(None) };
        ensure!(ant.builtin.is_none(), "{} is built in: it does not move", ant.name);
        let home = match &ant.home {
            Some(home) => home.clone(),
            None => config::default_home(&config::home_dir()?, ant.name.as_str()),
        };
        let harness = loaded.harnesses.named(ant.harness.as_deref());
        let harness_args = harness.map_or_default(|harness| harness.args.clone());
        Ok(Some(Self { config, marker: Marker::new(&home), ant, home, harness_args }))
    }

    /// A connection as the ant, and its identity record, which only its own credentials write.
    async fn connect(&self, orders: &Orders) -> Result<(jetstream::Context, Identity)> {
        let ant = &self.ant;
        let (url, domain) = (ant.nats.as_deref().unwrap_or(&orders.nats), ant.js_domain.as_ref());
        let domain = domain.or(orders.js_domain.as_ref());
        let (_client, js) = bus::connect(url, ant.creds.as_deref(), domain, &ant.name, "move").await?;
        let identity = Identity::new(&js, domain, &ant.name).await?;
        Ok((js, identity))
    }
}

/// A move under way on the machine the ant leaves.
struct Source<'a> {
    moving: &'a Moving<'a>,
    order: &'a AdminOrder,
    to: &'a Machine,
    pace: Pace,
    said: Mutex<Said>,
    /// Notified when the target asks to release the ant, and when the move ends.
    release: Notify,
    ended: Notify,
}

/// What the two machines said to each other.
struct Said {
    /// When the target last asked something.
    heard: Instant,
    offer: Option<(Instant, MoveOffer)>,
    package: Option<MovePackage>,
    /// Why the move failed, none when it ended after a check.
    ended: Option<String>,
}

impl<'a> Source<'a> {
    fn new(moving: &'a Moving<'a>, record: &'a MoveRecord, pace: Pace) -> Result<Self> {
        // While the ant is served, the target is waited for across restarts, but after each a while.
        let waited = match record.step {
            MoveStep::Checking => (Utc::now() - record.updated_at).to_std().unwrap_or_default(),
            _ => Duration::ZERO,
        };
        let waited = waited.min(pace.target.saturating_sub(pace.silence));
        Ok(Self {
            moving,
            order: &record.order,
            to: record.target().context("the order moves nothing")?,
            pace,
            said: Mutex::new(Said {
                heard: Instant::now().checked_sub(waited).unwrap_or_else(Instant::now),
                offer: None,
                package: record.package.clone(),
                ended: None,
            }),
            release: Notify::new(),
            ended: Notify::new(),
        })
    }

    /// Carry the move out from where `record` has it until the target adopted the ant, answering what it asks.
    async fn carry(&self, record: &MoveRecord) -> Result<Option<MoveReport>> {
        tokio::select! {
            went = self.go(record).boxed() => went.map(|()| None),
            () = self.ended.notified() => self.end(record).boxed().await.map(Some),
            never = answering(self.moving, self.order, self.to, |ask| self.answer(ask).boxed()) => match never {},
        }
    }

    /// Release the ant once asked to, and go on to [`MoveStep::Finishing`] once the target adopted it.
    async fn go(&self, record: &MoveRecord) -> Result<()> {
        let (order, pace) = (self.order, self.pace);
        let mut listed = self.listed()?;
        if record.step == MoveStep::Checking {
            tokio::select! {
                () = self.release.notified() => {}
                silent = self.silent(pace.target) => return silent,
            }
            listed = self.releasing().boxed().await?;
        }
        if record.package.is_none() {
            self.stop(&listed.marker).await?;
        }
        let stopped = Instant::now();
        let (js, identity) = self.lasting(|| listed.connect(self.moving.orders).boxed()).await?;
        if record.package.is_none() {
            let departed = self.lasting(|| identity.depart(order.id, self.to, &order.admin).boxed()).await?;
            ensure!(departed, "the identity record of {} is marked moved already", order.ant);
            self.lasting(|| self.settle(&listed, &js, stopped).boxed()).await?;
            let package = self.pack(&listed).await?;
            let keep = |record: &mut MoveRecord| record.package = Some(package.clone());
            self.lasting(|| self.moving.advance(MoveStep::Fetching, keep).boxed()).await?;
            tracing::info!(ant = %order.ant, to = %self.to, size = package.size, "packed the ant to move");
            self.said.locked().package = Some(package);
        }
        tokio::select! {
            () = self.adopted(&identity) => self.moving.advance(MoveStep::Finishing, |_| {}).await,
            silent = self.silent(pace.silence) => silent,
        }
    }

    /// The ant as the config file lists it now.
    fn listed(&self) -> Result<Listed> {
        let orders = self.moving.orders;
        let listed = Listed::find(orders, &self.order.ant)?;
        listed.with_context(|| format!("{} lists no ant {}", orders.machine, self.order.ant))
    }

    /// Go on to [`MoveStep::Releasing`], from which no order changes the ant ([`super::moving_on`]), if it is as offered.
    async fn releasing(&self) -> Result<Listed> {
        let _turn = Turn::take(&self.moving.orders.hold).await;
        let listed = self.listed()?;
        let settings = self.settings(&listed).await?;
        let offered = self.said.locked().offer.as_ref().is_some_and(|(_, offer)| offer.settings == settings);
        ensure!(offered, "the settings of {} may have changed since {} read them", self.order.ant, self.to);
        self.lasting(|| self.moving.advance(MoveStep::Releasing, |_| {}).boxed()).await?;
        Ok(listed)
    }

    /// Return once the target adopted the ant, as its `identity` record says.
    async fn adopted(&self, identity: &Identity) {
        loop {
            match identity.read().await {
                Ok(record) if record.as_ref().is_some_and(|record| record.arrived_on(self.order.id)) => return,
                Ok(_) => {}
                Err(e) => tracing::warn!(order = %self.order.id, "reading whether a moving ant was adopted: {e:#}"),
            }
            sleep(self.pace.check).await;
        }
    }

    /// Fail once the target asked nothing for `limit`.
    async fn silent(&self, limit: Duration) -> Result<()> {
        loop {
            let left = limit.saturating_sub(self.said.locked().heard.elapsed());
            ensure!(!left.is_zero(), "{} asked nothing for {}", self.to, duration::format(limit));
            sleep(left).await;
        }
    }

    /// What `work` gives, tried again while it fails for as long as settling may take.
    async fn lasting<'f, T>(&self, work: impl Fn() -> BoxFuture<'f, Result<T>>) -> Result<T> {
        let since = Instant::now();
        loop {
            match work().await {
                Err(e) if since.elapsed() < self.pace.settle => {
                    tracing::debug!(order = %self.order.id, "a move waits: {e:#}");
                    sleep(self.pace.check).await;
                }
                went => return went,
            }
        }
    }

    /// Have the daemon serving the ant stop once it is idle.
    async fn stop(&self, marker: &Marker) -> Result<()> {
        let (restarts, ant, pace) = (&self.moving.orders.restarts, &self.order.ant, self.pace);
        let since = Instant::now();
        while !marker.exists() {
            let release = Release { order: self.order.id, by: self.order.admin.clone(), within: pace.idle };
            match restarts.busy(ant, Some(release)).await {
                Some(None) => break,
                Some(Some(busy)) => bail!("{ant} did not go idle within {}: {busy}", duration::format(pace.idle)),
                // As while it connects, or restarts for a change of its settings.
                None if since.elapsed() < pace.settle => sleep(pace.check).await,
                None => bail!("{} does not serve {ant} now", self.moving.orders.machine),
            }
        }
        let rest = async {
            while !restarts.at_rest(ant) {
                sleep(Duration::from_millis(100)).await;
            }
        };
        timeout(pace.settle, rest).await.with_context(|| format!("stopping {ant}"))
    }

    /// Check that all the ant sent before it `stopped` reached the hub, read over `js`, and close what the process keeps
    /// open of its home.
    async fn settle(&self, listed: &Listed, js: &jetstream::Context, stopped: Instant) -> Result<()> {
        let (orders, Listed { ant, home, .. }) = (self.moving.orders, listed);
        if let Some((_, uplink)) = leaf_uplink(orders.leaf.as_ref())? {
            outbox::passed(js, &uplink.machine, stopped.elapsed()).await?;
        }
        if let Some(sense) = orders.providers.sense_of(&ant.provider_setting) {
            // Not served since a restart of the process, with the ant stopped before.
            sense.serve(&ant.name, home, ant.creds.clone());
            timeout(BUSY_WAIT, sense.close(&ant.name)).await.context("closing its sense data")??;
        }
        orders.providers.outbox().close(home).await;
        Ok(())
    }

    /// Pack the ant's home beside the host credentials.
    async fn pack(&self, listed: &Listed) -> Result<MovePackage> {
        let (orders, Listed { home, marker, .. }) = (self.moving.orders, listed);
        let (home, marker, dest) = (home.clone(), marker.clone(), package_path(orders, self.order.id)?);
        // One of its own each time: a pack goes on when this future is dropped.
        let part = dest.with_extension(Uuid::now_v7().to_string());
        let pack = move || {
            let packed = package::pack(&home, &part).and_then(|packed| {
                ensure!(marker.exists(), "the ant was taken back while being packed");
                std::fs::rename(&part, &dest)?;
                Ok(packed)
            });
            if packed.is_err() {
                let _ = std::fs::remove_file(&part);
            }
            packed
        };
        tokio::task::spawn_blocking(pack).await?.context("packing the ant's home")
    }

    async fn answer(&self, ask: MoveAsk) -> (MoveAnswer, Vec<u8>) {
        self.said.locked().heard = Instant::now();
        let answered = match ask {
            MoveAsk::Offer => self.offer().await.map(|offer| (MoveAnswer::Offer(Box::new(offer)), Vec::new())),
            MoveAsk::Release => {
                self.release.notify_one();
                let package = self.said.locked().package.clone();
                Ok((package.map_or(MoveAnswer::Releasing, |package| MoveAnswer::Released { package }), Vec::new()))
            }
            MoveAsk::Chunk { offset } => self.chunk(offset).await.map(|data| (MoveAnswer::Chunk { offset }, data)),
            MoveAsk::End { reason } => {
                self.ended(reason);
                Ok((MoveAnswer::Ended, Vec::new()))
            }
        };
        // Refused, the target ends the move without saying so.
        answered.unwrap_or_else(|e| {
            let reason = format!("{e:#}");
            self.ended(Some(reason.clone()));
            (MoveAnswer::Refused { reason }, Vec::new())
        })
    }

    /// End the move, for `reason` when it failed.
    fn ended(&self, reason: Option<String>) {
        self.said.locked().ended = reason;
        self.ended.notify_one();
    }

    async fn offer(&self) -> Result<MoveOffer> {
        if let Some((made, offer)) = &self.said.locked().offer
            && made.elapsed() < OFFER_KEPT
        {
            return Ok(offer.clone());
        }
        let (orders, listed) = (self.moving.orders, self.listed()?);
        let settings = self.settings(&listed).await?;
        let busy = match timeout(BUSY_WAIT, orders.restarts.busy(&self.order.ant, None)).await {
            Ok(Some(busy)) => busy,
            Ok(None) | Err(_) => Some(format!("{} does not serve it now", orders.machine)),
        };
        let offer = offer::offer(&listed, settings, busy).await?;
        self.said.locked().offer = Some((Instant::now(), offer.clone()));
        Ok(offer)
    }

    /// The settings of the ant `listed`, as offered.
    async fn settings(&self, listed: &Listed) -> Result<Map<String, Value>> {
        let Moving { stores, orders, .. } = self.moving;
        let read = || shared::read(stores.shared(orders), &listed.ant.name).boxed();
        let shared = match self.lasting(read).await? {
            Found::Record(record, _) => Some(record.fields),
            Found::None(_) | Found::Malformed(..) | Found::Unverified(..) | Found::NoBucket => None,
        };
        offer::settings(&listed.config, &listed.ant, shared.as_ref())
    }

    /// The bytes of the package from `offset`.
    async fn chunk(&self, offset: u64) -> Result<Vec<u8>> {
        let path = package_path(self.moving.orders, self.order.id)?;
        let read = move || {
            let mut file = std::fs::File::open(path)?;
            file.seek(std::io::SeekFrom::Start(offset))?;
            let mut data = Vec::new();
            file.take(MOVE_CHUNK).read_to_end(&mut data)?;
            std::io::Result::Ok(data)
        };
        tokio::task::spawn_blocking(read).await?.context("reading the ant's package")
    }

    /// The move ended, with `record` as it stood when taken up: what a check found, else why it failed.
    async fn end(&self, record: &MoveRecord) -> Result<MoveReport> {
        if let Some(reason) = self.said.locked().ended.clone() {
            bail!("{reason}");
        }
        let checked = matches!(self.order.op, AdminOp::Move { check: true, .. }) && record.step == MoveStep::Checking;
        ensure!(checked, "{} ended the move", self.to);
        let MoveOffer { home, left, busy, size, .. } = self.offer().await?;
        Ok(MoveReport { home: Some(home), left, busy, size, ..MoveReport::default() })
    }
}

/// Where the package of the ant moving on `order` is, beside the host credentials.
fn package_path(orders: &Orders, order: Uuid) -> Result<PathBuf> {
    let dir = orders.creds.as_deref().and_then(Path::parent).context("no host credentials")?;
    Ok(dir.join(format!("leaving-{order}.package")))
}

/// Remove the package of the ant moving on `order`, and those a stopped daemon left unfinished.
fn remove_packages(orders: &Orders, order: Uuid) -> Result<()> {
    let path = package_path(orders, order)?;
    for entry in std::fs::read_dir(path.parent().context("no directory")?)? {
        let entry = entry?.path();
        if entry.file_stem() == path.file_stem() {
            std::fs::remove_file(&entry).with_context(|| format!("removing {}", entry.display()))?;
        }
    }
    Ok(())
}
