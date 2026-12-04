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

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::time::Duration;

#[cfg(doc)]
use ants_proto::AdminOp;
use ants_proto::{
    AdminOrder, AdminOutcome, JsDomain, MACHINES_BUCKET, Machine, MoveRecord, MoveReport, MoveStep, Moves, OrderState,
    UserId, Uuid, admin_outcome_key, moves_key,
};
use anyhow::{Context as _, Result, bail, ensure};
use async_nats::jetstream;
use chrono::Utc;
use futures::future::{AbortHandle, Abortable};
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
use tokio::sync::{Mutex, Notify};

use super::{Orders, RETRY_FIRST, Stores, refused};
use crate::records::direct_kv::{DirectKv, Lookup};

mod left;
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
    /// Notified when an order adds a move, replacing another perhaps.
    changed: Notify,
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
/// Taken again, it starts nothing twice. It replaces an earlier move of the ant that is still at [`MoveStep::Checking`],
/// with nothing changed for the ant: the other machine may never take that one's order.
pub(super) async fn take(machines: &DirectKv, orders: &Orders, order: &AdminOrder) -> Result<AdminOutcome> {
    let record = MoveRecord::new(order.clone(), orders.machine.clone());
    if let Err(e) = accept(orders, &record) {
        return Ok(refused(order, &format!("{e:#}")));
    }
    let replaced_by = format!("replaced by order {}", order.id);
    let (other, replaced) = orders
        .moves
        .change(machines, &orders.machine, |moves| {
            if !moves.iter().any(|m| m.order.id == order.id) {
                let mut others = moves.iter_mut().filter(|m| m.order.ant == order.ant && !m.step.ended());
                match others.next() {
                    Some(m) if m.step > MoveStep::Checking || m.order.sent_at > order.sent_at => {
                        return (Some(m.order.id), Vec::new());
                    }
                    Some(m) => {
                        (m.step, m.error, m.updated_at) = (MoveStep::Failed, Some(replaced_by.clone()), Utc::now());
                    }
                    None => {}
                }
                moves.push(record);
            }
            let replaced = moves.iter().filter(|m| m.error.as_ref() == Some(&replaced_by));
            (None, replaced.map(|m| m.order.clone()).collect())
        })
        .await?;
    if let Some(other) = other {
        return Ok(refused(order, &format!("{} is moving already, on order {other}", order.ant)));
    }
    orders.moves.0.changed.notify_one();
    for earlier in replaced {
        settle(machines, orders, &earlier, Some(replaced_by.clone()), None).await?;
    }
    Ok(AdminOutcome::of(order, OrderState::Underway, None, None))
}

/// Record the outcome on this machine of the move of `order`, which ended for `reason` or did what `report` says.
async fn settle(
    machines: &DirectKv,
    orders: &Orders,
    order: &AdminOrder,
    reason: Option<String>,
    report: Option<MoveReport>,
) -> Result<()> {
    let state = if reason.is_none() { OrderState::Applied } else { OrderState::Refused };
    let result = report.map(serde_json::to_value).transpose()?;
    let mut outcome = AdminOutcome::of(order, state, reason, result);
    outcome.machine.clone_from(&orders.machine);
    let key = admin_outcome_key(&outcome.machine, &order.ant, &order.id);
    machines.put(&key, serde_json::to_vec(&outcome)?).await.context("recording the move's outcome")?;
    orders.restarts.settled(&outcome);
    tracing::info!(
        order = %order.id,
        ant = %order.ant,
        state = state.as_str(),
        reason = outcome.reason,
        "move of an ant ended"
    );
    Ok(())
}

/// The order on which `ant` moves from or to this machine, once its source is to stop it: no other order changes it then.
pub(super) async fn moving_on(machines: &DirectKv, orders: &Orders, ant: &UserId) -> Result<Option<Uuid>> {
    let moving = |m: &&mut MoveRecord| m.order.ant == *ant && m.step > MoveStep::Checking && !m.step.ended();
    let find = |moves: &mut Vec<MoveRecord>| moves.iter_mut().find(moving).map(|m| m.order.id);
    orders.moves.change(machines, &orders.machine, find).await
}

/// Check that this machine can take part in the move of `record` at all. The rest is checked in [`MoveStep::Checking`],
/// whose failure the other machine hears of.
fn accept(orders: &Orders, record: &MoveRecord) -> Result<()> {
    let target = record.target().context("the order moves nothing")?;
    ensure!(target != record.source(), "{} is on {target} already", record.order.ant);
    ensure!(orders.creds.is_some(), "the machine has no host credentials to move an ant with");
    if record.is_source() {
        Ok(())
    } else if record.machine == *target {
        target::accept(orders, &record.order)
    } else {
        bail!("the order moves {} from {} to {target}", record.order.ant, record.source())
    }
}

/// Carry out this machine's side of its moves not ended, those it had and those added, until dropped, and tell the
/// targets of those that ended so; what ended moves left goes after a while (`left::sweep`).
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
    tokio::join!(carry(js, js_domain, &machines, &stores, orders), left::sweep(&machines, orders));
}

/// [`keep`], but for what ended moves left.
async fn carry(
    js: &jetstream::Context,
    js_domain: Option<&JsDomain>,
    machines: &DirectKv,
    stores: &Stores,
    orders: &Orders,
) {
    let (mut carried, mut moving) = (HashMap::new(), FuturesUnordered::new());
    let mut delay = RETRY_FIRST;
    loop {
        let open = orders.moves.change(machines, &orders.machine, |moves| {
            let open = moves.iter().filter(|m| !m.step.ended() || source::telling(m).is_some());
            open.map(|m| ((m.order.id, m.step.ended()), m.clone())).collect::<HashMap<_, _>>()
        });
        let read = carrying(open, &mut moving, |of| drop(carried.remove(&of))).await;
        let failed = read.is_err();
        match read {
            Ok(open) => {
                delay = RETRY_FIRST;
                for (_, replaced) in carried.iter().filter(|(of, _)| !open.contains_key(of)) {
                    AbortHandle::abort(replaced);
                }
                for (of, record) in open {
                    if let Entry::Vacant(entry) = carried.entry(of) {
                        let (id, ended) = of;
                        let one = Moving { js, js_domain, machines, stores, orders, id };
                        let carry =
                            async move { if ended { source::tell(&one, &record).await } else { one.carry().await } };
                        let (handle, registration) = AbortHandle::new_pair();
                        entry.insert(handle);
                        moving.push(async move {
                            let _ = Abortable::new(carry.boxed(), registration).await;
                            of
                        });
                    }
                }
            }
            Err(e) => {
                tracing::warn!(machine = %orders.machine, error = format!("{e:#}"), "reading the machine's moves");
            }
        }
        tokio::select! {
            () = orders.moves.0.changed.notified() => {}
            Some(of) = moving.next() => { carried.remove(&of); }
            () = tokio::time::sleep(delay), if failed => delay = (delay * 2).min(RETRY_MAX),
        }
    }
}

/// What `read` gives, the futures of `moving` going on meanwhile, each `done` with: one of them may hold what it reads.
async fn carrying<T, F: Future>(
    read: impl Future<Output = T>,
    moving: &mut FuturesUnordered<F>,
    mut done: impl FnMut(F::Output),
) -> T {
    let mut read = std::pin::pin!(read);
    loop {
        tokio::select! {
            read = &mut read => return read,
            Some(of) = moving.next() => done(of),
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
            let open = !record.step.ended();
            if open {
                (record.step, record.error, record.updated_at) = (step, None, Utc::now());
                also(record);
            }
            open
        };
        ensure!(self.change(advance).await?.context("the move's record is gone")?, "another order replaced the move");
        Ok(())
    }

    /// Keep what the step is tried again or waits for in the record, or that it goes on.
    async fn note(&self, waits: Option<String>) {
        if let Err(e) = self.change(|record| record.error = waits).await {
            tracing::debug!(order = %self.id, error = format!("{e:#}"), "noting why a move waits");
        }
    }

    /// Carry the move out until it ends.
    async fn carry(&self) {
        let mut delay = RETRY_FIRST;
        // Why the move ends, until this machine's side is undone.
        let mut failed: Option<String> = None;
        loop {
            match self.step(&mut failed).boxed().await {
                Ok(true) => return,
                Ok(false) => delay = RETRY_FIRST,
                Err(e) => {
                    let error = format!("{e:#}");
                    tracing::warn!(order = %self.id, error, retry_in = ?delay, "a move of an ant waits to go on");
                    self.note(Some(error)).await;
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
        settle(self.machines, self.orders, &record.order, reason.clone(), report).await?;
        self.advance(step, |record| record.error = reason).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_moves_are_read_while_one_of_them_changes_them() {
        let kept = Kept::default();
        let change = async {
            let _moves = kept.0.moves.lock().await;
            tokio::time::sleep(Duration::from_secs(1)).await;
            "changed"
        };
        let mut moving = FuturesUnordered::from_iter([change]);
        assert!(moving.next().now_or_never().is_none(), "under way, the moves held");
        let mut done = Vec::new();
        let read = carrying(kept.0.moves.lock(), &mut moving, |of| done.push(of));
        assert!(tokio::time::timeout(Duration::from_mins(1), read).await.is_ok());
    }
}
