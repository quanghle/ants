//! [`AdminOp::Move`]: move the order's ant from its machine, the source, to another of the same bus, the target. Both
//! machines' daemons take the order, each recording the move as under way ([`OrderState::Underway`]) and then carrying
//! out its side in the background (`keep`), `source` or `target`, step by step ([`MoveStep`]). Where the move stands it
//! keeps on the bus ([`ants_proto::Moves`]) before going on, so a daemon started again takes the move up from there.
//!
//! The target leads: it asks the source what the ant is, checks that it can take it, has it released, fetches its
//! package and restores it. Until it adopts the ant on the ant's identity record ([`Identity::arrive`]), a failure on
//! either side ends the move and the source serves the ant as before, unless the target adopted it first
//! ([`Identity::take_back`]). From then on ([`MoveStep::Finishing`]) each side only goes forward, trying again.
//!
//! [`Identity::arrive`]: crate::profile::identity::Identity::arrive
//! [`Identity::take_back`]: crate::profile::identity::Identity::take_back

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

#[cfg(doc)]
use ants_proto::AdminOp;
use ants_proto::{
    AdminOrder, AdminOutcome, JsDomain, MACHINES_BUCKET, Machine, MoveRecord, MoveReport, MoveStep, Moves, OrderState,
    Uuid, admin_outcome_key, moves_key,
};
use anyhow::{Context as _, Result, bail, ensure};
use async_nats::jetstream;
use chrono::Utc;
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use tokio::sync::{Mutex, Notify};

use super::{NO_CONFIG, Orders, RETRY_FIRST, Stores, refused};
use crate::records::direct_kv::{DirectKv, Lookup};

mod package;
mod source;
mod stream;
mod target;

/// The longest wait before a step that has to succeed is tried again.
const RETRY_MAX: Duration = Duration::from_mins(1);

/// The machine's moves as its daemon keeps them on the bus; clones share them.
#[derive(Debug, Clone, Default)]
pub struct Kept(Arc<Inner>);

#[derive(Debug, Default)]
struct Inner {
    /// As stored, once read.
    moves: Mutex<Option<Moves>>,
    /// Notified when a move is added.
    added: Notify,
}

impl Kept {
    /// Change the moves of `machine` in `machines` with `change`, storing them when it changed any.
    async fn change<T>(
        &self,
        machines: &DirectKv,
        machine: &Machine,
        change: impl FnOnce(&mut Vec<MoveRecord>) -> T,
    ) -> Result<T> {
        let mut kept = self.0.moves.lock().await;
        let key = moves_key(machine);
        let stored = match kept.take() {
            Some(moves) => moves,
            None => match machines.lookup(&key).await? {
                Lookup::Value(value) => serde_json::from_slice(&value).context("reading the machine's moves")?,
                Lookup::NoValue | Lookup::NoBucket => Moves::default(),
            },
        };
        let mut moves = stored.clone();
        let changed = change(&mut moves.moves);
        if moves != stored {
            // Left unread should this fail, so the next change starts from what the bucket holds.
            machines.put(&key, serde_json::to_vec(&moves)?).await.context("storing the machine's moves")?;
        }
        *kept = Some(moves);
        Ok(changed)
    }
}

/// Start the move of `order`, verified, on this machine: its outcome, under way until `keep` decides it, or refused.
/// Taken again, it starts nothing twice.
pub(super) async fn take(machines: &DirectKv, orders: &Orders, order: &AdminOrder) -> Result<AdminOutcome> {
    let record = MoveRecord::new(order.clone(), orders.machine.clone());
    if let Err(e) = accept(orders, &record) {
        return Ok(refused(order, &format!("{e:#}")));
    }
    let other = orders
        .moves
        .change(machines, &orders.machine, |moves| {
            let same = moves.iter().any(|m| m.order.id == order.id);
            let other = moves.iter().find(|m| m.order.ant == order.ant && m.order.id != order.id && !m.step.ended());
            let other = other.map(|m| m.order.id);
            if !same && other.is_none() {
                moves.push(record);
            }
            other
        })
        .await?;
    if let Some(other) = other {
        return Ok(refused(order, &format!("{} is moving already, on order {other}", order.ant)));
    }
    orders.moves.0.added.notify_one();
    Ok(AdminOutcome::of(order, OrderState::Underway, None, None))
}

/// Check what this machine can tell of the move of `record` without asking the other.
fn accept(orders: &Orders, record: &MoveRecord) -> Result<()> {
    let target = record.target().context("the order moves nothing")?;
    ensure!(target != record.source(), "{} is on {target} already", record.order.ant);
    ensure!(orders.creds.is_some(), "the machine has no host credentials to move an ant with");
    ensure!(orders.config.is_some(), "{NO_CONFIG}");
    if record.is_source() {
        source::accept(orders, &record.order)
    } else if record.machine == *target {
        target::accept(orders, &record.order)
    } else {
        bail!("the order moves {} from {} to {target}", record.order.ant, record.source())
    }
}

/// Carry out this machine's side of its moves not ended, those it had and those added, until dropped.
pub(super) async fn keep(js: &jetstream::Context, js_domain: Option<&JsDomain>, orders: &Orders) {
    let open = async {
        anyhow::Ok((DirectKv::new(js, js_domain, MACHINES_BUCKET).await?, Stores::open(js, js_domain).await?))
    };
    let (machines, stores) = match open.await {
        Ok(opened) => opened,
        Err(e) => {
            tracing::warn!(machine = %orders.machine, error = format!("{e:#}"), "moves of ants stay off");
            return std::future::pending().await;
        }
    };
    let (mut carried, mut moving) = (HashSet::new(), FuturesUnordered::new());
    let mut delay = RETRY_FIRST;
    loop {
        let open = orders.moves.change(&machines, &orders.machine, |moves| {
            moves.iter().filter(|m| !m.step.ended()).map(|m| m.order.id).collect::<Vec<_>>()
        });
        let read = open.await;
        let failed = read.is_err();
        match read {
            Ok(open) => {
                delay = RETRY_FIRST;
                for id in open {
                    if carried.insert(id) {
                        let one = Moving { js, js_domain, machines: &machines, stores: &stores, orders, id };
                        moving.push(async move {
                            Box::pin(one.carry()).await;
                            id
                        });
                    }
                }
            }
            Err(e) => {
                tracing::warn!(machine = %orders.machine, error = format!("{e:#}"), "reading the machine's moves")
            }
        }
        tokio::select! {
            () = orders.moves.0.added.notified() => {}
            Some(id) = moving.next() => { carried.remove(&id); }
            () = tokio::time::sleep(delay), if failed => delay = (delay * 2).min(RETRY_MAX),
        }
    }
}

/// A move under way on this machine, and what it is carried out with.
struct Moving<'a> {
    js: &'a jetstream::Context,
    js_domain: Option<&'a JsDomain>,
    machines: &'a DirectKv,
    stores: &'a Stores,
    orders: &'a Orders,
    /// The move order.
    id: Uuid,
}

impl Moving<'_> {
    /// Where the move stands.
    async fn record(&self) -> Result<Option<MoveRecord>> {
        self.change(|record| record.clone()).await
    }

    /// Change the record of the move: none when it is gone.
    async fn change<T>(&self, change: impl FnOnce(&mut MoveRecord) -> T) -> Result<Option<T>> {
        let change = |moves: &mut Vec<MoveRecord>| moves.iter_mut().find(|m| m.order.id == self.id).map(change);
        self.orders.moves.change(self.machines, &self.orders.machine, change).await
    }

    /// Go on to `step`, keeping `also` in the record: what the next step needs is stored before it starts.
    async fn advance(&self, step: MoveStep, also: impl FnOnce(&mut MoveRecord)) -> Result<()> {
        let advance = |record: &mut MoveRecord| {
            (record.step, record.error, record.updated_at) = (step, None, Utc::now());
            also(record);
        };
        self.change(advance).await?.context("the move's record is gone")
    }

    /// Carry the move out until it ends.
    async fn carry(&self) {
        let mut delay = RETRY_FIRST;
        // Why the move ends, until this machine's side is undone.
        let mut failed: Option<String> = None;
        loop {
            match Box::pin(self.step(&mut failed)).await {
                Ok(true) => return,
                Ok(false) => delay = RETRY_FIRST,
                Err(e) => {
                    let error = format!("{e:#}");
                    tracing::warn!(order = %self.id, error, retry_in = ?delay, "a move of an ant waits to go on");
                    let noted = self.change(|record| (record.error, record.updated_at) = (Some(error), Utc::now()));
                    if let Err(e) = noted.await {
                        tracing::debug!(order = %self.id, error = format!("{e:#}"), "noting why a move waits");
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(RETRY_MAX);
                }
            }
        }
    }

    /// Carry out the step the move is at, or with `failed` undo it: whether the move ended. An error is of something
    /// that has to succeed, to be tried again.
    async fn step(&self, failed: &mut Option<String>) -> Result<bool> {
        let Some(record) = self.record().await? else { return Ok(true) };
        if record.step.ended() {
            return Ok(true);
        }
        if let Some(reason) = &*failed {
            let undone = if record.is_source() {
                source::undo(self, &record).await?
            } else {
                target::undo(self, &record).await?
            };
            if undone {
                self.end(&record, MoveStep::Failed, Some(reason.clone()), None).await?;
                return Ok(true);
            }
            tracing::info!(order = %self.id, reason, "the ant was adopted before its move failed: finishing it");
            *failed = None;
            self.advance(MoveStep::Finishing, |_| {}).await?;
            return Ok(false);
        }
        let went =
            if record.is_source() { source::step(self, &record).await } else { target::step(self, &record).await };
        match went {
            Ok(None) => Ok(false),
            Ok(Some(report)) => {
                self.end(&record, MoveStep::Done, None, Some(report)).await?;
                Ok(true)
            }
            Err(e) if record.step >= MoveStep::Finishing => Err(e),
            Err(e) => {
                *failed = Some(format!("{e:#}"));
                Ok(false)
            }
        }
    }

    /// End the move at `step`, recording the order's outcome on this machine before the move's end.
    async fn end(
        &self,
        record: &MoveRecord,
        step: MoveStep,
        reason: Option<String>,
        report: Option<MoveReport>,
    ) -> Result<()> {
        let order = &record.order;
        let state = if reason.is_none() { OrderState::Applied } else { OrderState::Refused };
        let result = report.map(serde_json::to_value).transpose()?;
        let mut outcome = AdminOutcome::of(order, state, reason.clone(), result);
        outcome.machine.clone_from(&self.orders.machine);
        let key = admin_outcome_key(&outcome.machine, &order.ant, &order.id);
        self.machines.put(&key, serde_json::to_vec(&outcome)?).await.context("recording the move's outcome")?;
        self.orders.restarts.settled(&outcome);
        tracing::info!(order = %self.id, ant = %order.ant, state = state.as_str(), reason, "move of an ant ended");
        self.advance(step, |record| record.error = reason).await
    }
}
