//! What the operator service does with the accounts of the colonies on the host, and the service itself: creating,
//! updating, revoking in and deleting a colony's accounts, each recorded in `operator.db` before it is pushed to the
//! NATS server, so a request that failed halfway is the caller's to repeat, and a repeat finishes it.

use std::future::Future;
use std::sync::{Arc, RwLock};

use anyhow::{Context as _, Result, bail};
use nkeys::{KeyPair, KeyPairType};
use serde::Serialize;
use serde_json::Value;
use tokio::net::UnixListener;

use super::accounts::{self, Invalid, Limits, Revoked, Signed, Spec};
use super::config::{Config, Peer, Role, TierName, Tiers};
use super::db::{self, Colony, Db, PendingRootDelete, State};
use super::rpc;
use super::sys::{Deleted, Sys};
use crate::auth::{self, read_seed};

/// Why a request was not served: which of the caller's or the host's to put right.
#[derive(Debug)]
pub(crate) enum Failure {
    /// The request is wrong as it stands.
    Invalid(String),
    /// No such colony.
    NotFound(String),
    /// The colony is not in a state that takes the request.
    Conflict(String),
    /// The NATS server did not apply it: the colony's record holds it, so repeating the request finishes it.
    Unavailable(anyhow::Error),
    /// The operator failed.
    Internal(anyhow::Error),
}

impl From<anyhow::Error> for Failure {
    fn from(error: anyhow::Error) -> Self {
        match error.downcast::<Invalid>() {
            Ok(invalid) => Self::Invalid(invalid.0),
            Err(error) => Self::Internal(error),
        }
    }
}

impl From<Invalid> for Failure {
    fn from(invalid: Invalid) -> Self {
        Self::Invalid(invalid.0)
    }
}

/// What a request for a colony did.
#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub(crate) struct Outcome {
    pub(crate) bus_pub: String,
    pub(crate) store_pub: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) tier: Option<&'static str>,
    /// Create: false when the colony was there already, its accounts pushed again.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) created: Option<bool>,
    /// Delete: false when the colony was not there.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) deleted: Option<bool>,
    /// Delete: the claims wait for the operator's root key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) pending_root_delete: Option<bool>,
    /// The accounts pushed, in the order they were.
    pub(crate) pushed: Vec<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) revoked_count: Option<RevokedCount>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub(crate) struct RevokedCount {
    pub(crate) bus: usize,
    pub(crate) store: usize,
}

/// The settings a SIGHUP reloads.
struct Settings {
    tiers: Tiers,
    peers: Vec<Peer>,
}

/// The operator: its keys, its database and what it pushes to.
pub(crate) struct Operator {
    db: Db,
    signing: KeyPair,
    system: KeyPair,
    nats: String,
    settings: RwLock<Settings>,
    /// One request that changes a colony at a time.
    changes: tokio::sync::Mutex<()>,
}

fn now() -> Result<u64> {
    auth::now()
}

impl Operator {
    pub(crate) fn open(config: &Config) -> Result<Arc<Self>> {
        let signing = read_seed(&config.signing_key)?;
        let system = read_seed(&config.system_key)?;
        if signing.key_pair_type() != KeyPairType::Operator {
            bail!("{} is not an operator's seed (SO...)", config.signing_key.display());
        }
        if system.key_pair_type() != KeyPairType::Account {
            bail!("{} is not an account's seed (SA...)", config.system_key.display());
        }
        Ok(Arc::new(Self {
            db: Db::open(&config.db)?,
            signing,
            system,
            nats: config.nats.clone(),
            settings: RwLock::new(Settings { tiers: config.tiers, peers: config.peers.clone() }),
            changes: tokio::sync::Mutex::new(()),
        }))
    }

    /// The role of the peer running as `uid`.
    pub(crate) fn role(&self, uid: u32) -> Option<Role> {
        let settings = self.settings.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        settings.peers.iter().find(|peer| peer.uid == uid).map(|peer| peer.role)
    }

    /// Take the tiers and peers of `config`, as a SIGHUP asks.
    pub(crate) fn reload(&self, config: &Config) {
        let mut settings = self.settings.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        *settings = Settings { tiers: config.tiers, peers: config.peers.clone() };
    }

    fn tiers(&self) -> Tiers {
        self.settings.read().unwrap_or_else(std::sync::PoisonError::into_inner).tiers
    }

    async fn sys(&self) -> Result<Sys, Failure> {
        Sys::connect(&self.nats, &self.system).await.map_err(Failure::Unavailable)
    }

    /// The JWTs of `bus`'s accounts as its record says, signed with the next issue time, with the limits of no
    /// account at all when `dead`.
    async fn sign(self: &Arc<Self>, bus: &str, dead: bool) -> Result<Signed, Failure> {
        let (me, bus) = (self.clone(), bus.to_owned());
        let signed = self
            .db
            .run(move |conn| {
                let colony = db::colony(conn, &bus)?.context("the colony is gone")?;
                let revocations = db::revocations(conn, &bus)?;
                let iat = db::next_iat(conn, &bus, now()?)?;
                let limits = Limits::of(me.tiers().get(colony.tier));
                accounts::sign(&me.signing, &colony.spec, &if dead { limits.dead() } else { limits }, &revocations, iat)
            })
            .await?;
        Ok(signed)
    }

    /// Push the accounts of `bus` that `which` names, in its order.
    async fn push(
        self: &Arc<Self>,
        sys: &Sys,
        bus: &str,
        which: Push,
        dead: bool,
    ) -> Result<Vec<&'static str>, Failure> {
        let colony = self.colony(bus).await?;
        let signed = self.sign(bus, dead).await?;
        let (store, bus_account) = ((colony.spec.store, signed.store), (colony.spec.bus, signed.bus));
        let order = match which {
            Push::StoreFirst => [("store", store), ("bus", bus_account)],
            Push::BusFirst | Push::BusOnly | Push::StoreOnly => [("bus", bus_account), ("store", store)],
        };
        let mut pushed = Vec::new();
        for (name, (account, jwt)) in order {
            if which.skips(name) {
                continue;
            }
            sys.update(&account, jwt).await.map_err(Failure::Unavailable)?;
            pushed.push(name);
        }
        Ok(pushed)
    }

    async fn colony(&self, bus: &str) -> Result<Colony, Failure> {
        let key = bus.to_owned();
        match self.db.run(move |conn| db::colony(conn, &key)).await? {
            Some(colony) => Ok(colony),
            None => Err(Failure::NotFound(format!("no colony {bus}"))),
        }
    }

    /// Create the accounts of the colony `spec` is of, in `tier`: the store account is pushed before the bus account,
    /// whose imports bind to the store's exports. Creating a colony that is there with the same spec and tier pushes
    /// its accounts again.
    pub(crate) async fn create(self: &Arc<Self>, spec: &Value, tier: &str) -> Result<Outcome, Failure> {
        let spec = Spec::parse(spec)?;
        let Some(tier) = TierName::parse(tier) else {
            return Err(Failure::Invalid(format!("tier {tier}: personal or team")));
        };
        let _one = self.changes.lock().await;
        let system = self.system.public_key();
        if spec.bus == system || spec.store == system {
            return Err(Failure::Conflict("system account reserved".into()));
        }
        let (record, bus) = (spec.clone(), spec.bus.clone());
        let created = self
            .db
            .run(move |conn| {
                let wanted = Colony { spec: record, tier, state: State::Active, iat: 0 };
                if db::reserved(conn, &wanted.spec.bus, &wanted.spec.store)? {
                    return Ok(Err("account in use or awaiting root deletion".into()));
                }
                match db::colony(conn, &wanted.spec.bus)? {
                    Some(colony) if colony.state == State::Deleting => {
                        Ok(Err(format!("{} is being deleted", wanted.spec.bus)))
                    }
                    Some(colony) if colony.spec != wanted.spec || colony.tier != wanted.tier => {
                        Ok(Err(format!("{} is there with another spec or tier: update it", wanted.spec.bus)))
                    }
                    Some(_) => Ok(Ok(false)),
                    None => {
                        if let Some(other) = db::bus_of_store(conn, &wanted.spec.store)? {
                            return Ok(Err(format!("its store account is the colony {other}'s")));
                        }
                        db::put_colony(conn, &wanted, now()?)?;
                        Ok(Ok(true))
                    }
                }
            })
            .await?
            .map_err(Failure::Conflict)?;
        let sys = self.sys().await?;
        let pushed = self.push(&sys, &bus, Push::StoreFirst, false).await?;
        Ok(Outcome {
            bus_pub: spec.bus,
            store_pub: spec.store,
            tier: Some(tier.as_str()),
            created: Some(created),
            pushed,
            ..Outcome::default()
        })
    }

    /// Change the colony `bus`: its limits to those of `tier`, and its exports and imports to those of `spec`, which
    /// names its accounts as before. The bus account is pushed before the store account, so no connection meets a
    /// store account that wants activation tokens the bus account does not hold yet.
    pub(crate) async fn update(
        self: &Arc<Self>,
        bus: &str,
        spec: Option<&Value>,
        tier: Option<&str>,
    ) -> Result<Outcome, Failure> {
        let spec = spec.map(Spec::parse).transpose()?;
        let tier = match tier {
            Some(name) => {
                Some(TierName::parse(name).ok_or_else(|| Failure::Invalid(format!("tier {name}: personal or team")))?)
            }
            None => None,
        };
        if spec.is_none() && tier.is_none() {
            return Err(Failure::Invalid("nothing to update: give host_spec or tier".to_owned()));
        }
        let _one = self.changes.lock().await;
        let mut colony = self.colony(bus).await?;
        if colony.state == State::Deleting {
            return Err(Failure::Conflict(format!("{bus} is being deleted")));
        }
        if let Some(spec) = spec {
            if spec.bus != colony.spec.bus || spec.store != colony.spec.store {
                return Err(Failure::Invalid("a colony's accounts keep their keys".to_owned()));
            }
            colony.spec = spec;
        }
        if let Some(tier) = tier {
            colony.tier = tier;
        }
        let saved = colony.clone();
        self.db.run(move |conn| db::put_colony(conn, &saved, now()?)).await?;
        let sys = self.sys().await?;
        let pushed = self.push(&sys, bus, Push::BusFirst, false).await?;
        Ok(Outcome {
            bus_pub: colony.spec.bus,
            store_pub: colony.spec.store,
            tier: Some(colony.tier.as_str()),
            pushed,
            ..Outcome::default()
        })
    }

    /// Add `bus_revoked` and `store_revoked` to the revocations of the colony `bus`'s accounts, drop those whose
    /// credentials all expired, and push the accounts changed (both, for none given). Refused, with nothing kept,
    /// when an account would carry more than [`accounts::MAX_REVOCATIONS`] or its JWT outgrow [`accounts::MAX_JWT`].
    pub(crate) async fn revoke(
        self: &Arc<Self>,
        bus: &str,
        bus_revoked: Vec<Revoked>,
        store_revoked: Vec<Revoked>,
    ) -> Result<Outcome, Failure> {
        for revoked in bus_revoked.iter().chain(&store_revoked) {
            revoked.check()?;
        }
        let _one = self.changes.lock().await;
        let colony = self.colony(bus).await?;
        if colony.state == State::Deleting {
            return Err(Failure::Conflict(format!("{bus} is being deleted")));
        }
        let (me, key, spec, tier) = (self.clone(), bus.to_owned(), colony.spec.clone(), colony.tier);
        let (touched_bus, touched_store) = (!bus_revoked.is_empty(), !store_revoked.is_empty());
        let count = self
            .db
            .run(move |conn| {
                let tx = conn.transaction()?;
                let now = now()?;
                db::merge_revocations(&tx, &key, "bus", &bus_revoked, now)?;
                db::merge_revocations(&tx, &key, "store", &store_revoked, now)?;
                let revocations = db::revocations(&tx, &key)?;
                // Signed once to see the JWTs fit: the push signs them again, with the issue time it keeps.
                let limits = Limits::of(me.tiers().get(tier));
                accounts::sign(&me.signing, &spec, &limits, &revocations, now)?;
                tx.commit()?;
                Ok(RevokedCount { bus: revocations.bus.len(), store: revocations.store.len() })
            })
            .await?;
        let sys = self.sys().await?;
        let which = match (touched_bus, touched_store) {
            (true, false) => Push::BusOnly,
            (false, true) => Push::StoreOnly,
            _ => Push::BusFirst,
        };
        let pushed = self.push(&sys, bus, which, false).await?;
        Ok(Outcome {
            bus_pub: colony.spec.bus,
            store_pub: colony.spec.store,
            pushed,
            revoked_count: Some(count),
            ..Outcome::default()
        })
    }

    /// Delete the colony `bus`'s accounts, again and again with the same outcome: revoke every user of both, have
    /// JetStream purge the store account and wait for it, then delete the two claims from the server. A server that
    /// refuses the deletion keeps the accounts, now dead (no connections, leaf nodes or storage), and the colony is
    /// recorded as waiting for a deletion with the operator's root key.
    pub(crate) async fn delete(self: &Arc<Self>, bus: &str) -> Result<Outcome, Failure> {
        let _one = self.changes.lock().await;
        let key = bus.to_owned();
        let Some(colony) = self.db.run(move |conn| db::colony(conn, &key)).await? else {
            return Ok(Outcome { bus_pub: bus.to_owned(), deleted: Some(false), ..Outcome::default() });
        };
        let key = bus.to_owned();
        self.db
            .run(move |conn| {
                let tx = conn.transaction()?;
                db::set_state(&tx, &key, State::Deleting)?;
                db::revoke_all(&tx, &key, now()?)?;
                Ok(tx.commit()?)
            })
            .await?;
        let sys = self.sys().await?;
        self.push(&sys, bus, Push::BusFirst, false).await?;
        sys.purge(&colony.spec.store).await.map_err(Failure::Unavailable)?;
        let outcome = |pending: bool, pushed| Outcome {
            bus_pub: colony.spec.bus.clone(),
            store_pub: colony.spec.store.clone(),
            deleted: Some(true),
            pending_root_delete: pending.then_some(true),
            pushed,
            ..Outcome::default()
        };
        let accounts = [colony.spec.bus.as_str(), colony.spec.store.as_str()];
        let deleted = sys.delete(&self.signing, &accounts).await.map_err(Failure::Unavailable)?;
        let (bus_key, store_key) = (colony.spec.bus.clone(), colony.spec.store.clone());
        match deleted {
            Deleted::Done => {
                self.db.run(move |conn| db::delete_colony(conn, &bus_key)).await?;
                Ok(outcome(false, Vec::new()))
            }
            Deleted::Refused(reason) => {
                tracing::warn!(%bus_key, "the server kept the deleted colony's accounts ({reason}): dead, to delete with the root key");
                let pushed = self.push(&sys, bus, Push::BusFirst, true).await?;
                self.db
                    .run(move |conn| {
                        let tx = conn.transaction()?;
                        db::queue_root_delete(&tx, &bus_key, &store_key, now()?)?;
                        db::delete_colony(&tx, &bus_key)?;
                        Ok(tx.commit()?)
                    })
                    .await?;
                Ok(outcome(true, pushed))
            }
        }
    }

    /// The colony `bus`: its accounts, tier, state and the number of revocations each carries.
    pub(crate) async fn show(self: &Arc<Self>, bus: &str) -> Result<Value, Failure> {
        let key = bus.to_owned();
        let found = self
            .db
            .run(move |conn| {
                db::prune_revocations(conn, now()?)?;
                Ok(db::colony(conn, &key)?.map(|colony| (colony, db::revocations(conn, &key))))
            })
            .await?;
        let Some((colony, revocations)) = found else { return Err(Failure::NotFound(format!("no colony {bus}"))) };
        let revocations = revocations?;
        Ok(serde_json::json!({
            "bus_pub": colony.spec.bus,
            "store_pub": colony.spec.store,
            "tier": colony.tier.as_str(),
            "state": if colony.state == State::Active { "active" } else { "deleting" },
            "revoked_count": { "bus": revocations.bus.len(), "store": revocations.store.len() },
        }))
    }

    /// The colonies deleted that wait for the root key.
    pub(crate) async fn pending_root_deletes(&self) -> Result<Vec<PendingRootDelete>, Failure> {
        Ok(self.db.run(|conn| db::pending_root_deletes(conn)).await?)
    }

    /// Sign every colony's accounts again with the current signing key and push them, the bus account before the
    /// store account. Goes on past a colony that fails, and says which did.
    pub(crate) async fn resign_all(self: &Arc<Self>, path: &std::path::Path) -> Result<usize> {
        let _one = self.changes.lock().await;
        let colonies = self.db.run(|conn| db::active(conn)).await?;
        let sys = Sys::connect(&self.nats, &self.system).await?;
        let current = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let (claims, body) = ants_proto::verified_jwt(current.trim())?;
        let system = self.system.public_key();
        if claims.sub != system {
            bail!("{} belongs to another account", path.display());
        }
        let next = body["iat"].as_u64().and_then(|v| v.checked_add(1)).context("invalid system JWT issue time")?;
        let jwt = super::init::system_jwt(&self.signing, &self.system, now()?.max(next))?;
        auth::replace_secret(path, &format!("{jwt}\n"))?;
        sys.update(&system, jwt).await?;
        let mut failed = Vec::new();
        for colony in &colonies {
            if let Err(e) = self.push(&sys, &colony.spec.bus, Push::BusFirst, false).await {
                failed.push(format!("{}: {e:?}", colony.spec.bus));
            }
        }
        if !failed.is_empty() {
            bail!("{} of {} colonies were not signed again: {}", failed.len(), colonies.len(), failed.join("; "));
        }
        Ok(colonies.len())
    }
}

/// Which accounts a push sends, and which first.
#[derive(Debug, Clone, Copy)]
enum Push {
    StoreFirst,
    BusFirst,
    BusOnly,
    StoreOnly,
}

impl Push {
    fn skips(self, account: &str) -> bool {
        matches!((self, account), (Self::BusOnly, "store") | (Self::StoreOnly, "bus"))
    }
}

/// `ants host operator resign-all`: sign every colony's accounts of `config`'s operator again and push them.
pub(crate) async fn resign_all(config: &Config) -> Result<()> {
    let signed = Operator::open(config)?.resign_all(&config.system_key.with_file_name(super::init::SYSTEM_JWT)).await?;
    println!("signed the accounts of {signed} colonies with the current signing key and pushed them");
    Ok(())
}

/// Serve until `shutdown` completes: each connection of `listener` is a peer whose user decides what it may ask
/// ([`rpc::serve_connection`]).
pub(crate) async fn serve_on(
    operator: Arc<Operator>,
    listener: UnixListener,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => return Ok(()),
            accepted = listener.accept() => {
                let (stream, _) = accepted.context("accepting a connection")?;
                let operator = operator.clone();
                tokio::spawn(async move {
                    if let Err(e) = rpc::serve_connection(operator, stream).await {
                        tracing::debug!("a connection ended: {e:#}");
                    }
                });
            }
        }
    }
}

/// `ants host operator --config FILE`: serve until SIGTERM or Ctrl-C; a SIGHUP reads the tiers and peers of the
/// configuration again.
pub(crate) async fn serve(path: std::path::PathBuf) -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let config = Config::load(&path)?;
    let operator = Operator::open(&config)?;
    let tls = config.mtls.as_ref().map(|settings| settings.bind(&path)).transpose()?;
    let mut secure = std::pin::pin!(super::mtls::serve(tls, operator.clone()));
    let listener = bind(&config.socket)?;
    tracing::info!(socket = %config.socket.display(), "ants host operator serving");
    let (mut hup, mut term) = (signal(SignalKind::hangup())?, signal(SignalKind::terminate())?);
    let mut serving = std::pin::pin!(serve_on(operator.clone(), listener, std::future::pending()));
    loop {
        tokio::select! {
            served = &mut secure => return served,
            served = &mut serving => return served,
            _ = hup.recv() => match Config::load(&path) {
                Ok(config) => {
                    operator.reload(&config);
                    tracing::info!("reloaded the tiers and peers of {}", path.display());
                }
                Err(e) => tracing::error!("keeping the tiers and peers: {e:#}"),
            },
            _ = term.recv() => break,
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    let _ = std::fs::remove_file(&config.socket);
    Ok(())
}

/// A listener on the Unix socket `path`, replacing a socket left behind, readable and writable by its user and group
/// only: which of the peers of the group may ask is the operator's to decide by their user ([`Operator::role`]).
pub(crate) fn bind(path: &std::path::Path) -> Result<UnixListener> {
    use std::os::unix::fs::PermissionsExt as _;
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    let _ = std::fs::remove_file(path);
    let listener = UnixListener::bind(path).with_context(|| format!("binding {}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660))?;
    Ok(listener)
}

#[cfg(test)]
mod tests;
