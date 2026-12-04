//! The side of a move of the machine the ant moves to. It checks that it can take the ant (`plan`), has the source
//! release it, fetches its package, restores its home and gets it a key of its own (`adopt`), keeping what it needs of
//! the move on disk until the ant runs here (`staged`), so that each step can be taken up again. Nothing the source
//! needs to serve the ant again is changed before the ant is adopted: its shared settings are signed with its new key
//! only then, and its sessions stay as they are, starting over here because its identity record says it arrived
//! ([`crate::pool::Pool::arrived_on`]).

use std::convert::Infallible;
use std::io::Write as _;
use std::time::Duration;

use ants_proto::{AdminOp, AdminOrder, MoveAnswer, MoveAsk, MovePackage, MoveRecord, MoveReport, MoveStep};
use anyhow::{Context as _, Error, Result, bail, ensure};
use chrono::Utc;
use tokio::time::Instant;

use super::stream::Asking;
use super::{Moving, RETRY_FIRST, package};
use crate::admin::Orders;
use crate::admin::add::write_secret;

mod adopt;
mod plan;
mod staged;

use staged::Staged;

/// How long the source may be out of reach while it still serves the ant, as a machine switched off is.
const OFFLINE_FOR: Duration = Duration::from_hours(7 * 24);
/// How long the source may be silent once asked to release the ant: longer than it waits for a question before it takes
/// the ant back.
const SILENT_FOR: Duration = Duration::from_mins(20);
/// How long the source is told that the move ended, until it answers.
const TELL_FOR: Duration = Duration::from_mins(1);
/// How often the source is asked whether it released the ant.
const ASK_EVERY: Duration = Duration::from_secs(2);
/// How often the source, which takes back an ant whose target falls silent, is asked something while the ant is adopted.
const HEARD_EVERY: Duration = Duration::from_mins(1);
/// How long `ants signer` may take before the move's record says that it is waited for.
const SOON: Duration = Duration::from_secs(5);
/// How long what the bus has to do is tried again before the move fails.
const TRY_FOR: Duration = Duration::from_mins(5);
/// How often a transfer under way is noted in the move's record.
const NOTE_EVERY: Duration = Duration::from_mins(1);

/// Why the source refused to go on, or failed: it ended the move itself.
#[derive(Debug)]
struct Refused(String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Check that this machine can take part in the move at all. The rest is checked in [`MoveStep::Checking`], whose
/// failure the source is told.
pub(super) fn accept(orders: &Orders, order: &AdminOrder) -> Result<()> {
    Staged::of(orders, order).map(drop)
}

/// Carry out the step `record` is at, going on to the next ([`Moving::advance`]): what the move did, once done. An error
/// before [`MoveStep::Finishing`] ends the move, a later one has the step tried again.
pub(super) async fn step(moving: &Moving<'_>, record: &MoveRecord) -> Result<Option<MoveReport>> {
    let staged = Staged::of(moving.orders, &record.order)?;
    if record.step == MoveStep::Finishing {
        return adopt::finish(moving, &record.order, &staged).await.map(Some);
    }
    let mut source = Asking::new(moving.js.client(), &moving.stores.devices, moving.orders, &record.order).await?;
    let went = match record.step {
        MoveStep::Checking => checking(moving, record, &staged, &mut source).await,
        MoveStep::Releasing => releasing(moving, &mut source).await.map(|()| None),
        MoveStep::Fetching => fetching(moving, record, &staged, &mut source).await.map(|()| None),
        _ => tokio::select! {
            adopted = Box::pin(adopt::adopt(moving, &record.order, &staged)) => adopted.map(|()| None),
            never = heard(&mut source) => match never {},
        },
    };
    if let Err(e) = &went
        && !e.is::<Refused>()
    {
        tell(&mut source, Some(format!("{e:#}"))).await;
    }
    went
}

/// Undo what this machine did for a move that failed: whether it is undone, false when it adopted the ant after all.
pub(super) async fn undo(moving: &Moving<'_>, record: &MoveRecord) -> Result<bool> {
    let staged = Staged::of(moving.orders, &record.order)?;
    if staged.key().exists() && !adopt::give_back(moving, &record.order, &staged).await? {
        return Ok(false);
    }
    staged.undo()?;
    Ok(true)
}

/// Check that the ant can move here, which ends the move when the order asks for no more.
async fn checking(
    moving: &Moving<'_>,
    record: &MoveRecord,
    staged: &Staged,
    source: &mut Asking<'_>,
) -> Result<Option<MoveReport>> {
    let offer = match ask(source, MoveAsk::Offer, OFFLINE_FOR).await?.0 {
        MoveAnswer::Offer(offer) => offer,
        other => bail!("asked what the ant is, {} answered {other:?}", record.source()),
    };
    let plan = plan::plan(moving.orders, &record.order, &offer)?;
    if matches!(record.order.op, AdminOp::Move { check: true, .. }) {
        tell(source, None).await;
        return Ok(Some(MoveReport { busy: offer.busy, left: offer.left, ..plan.report }));
    }
    staged.keep(&plan)?;
    advance(moving, MoveStep::Releasing, None).await?;
    Ok(None)
}

/// Have the source stop the ant and pack it.
async fn releasing(moving: &Moving<'_>, source: &mut Asking<'_>) -> Result<()> {
    loop {
        match ask(source, MoveAsk::Release, SILENT_FOR).await?.0 {
            MoveAnswer::Releasing => tokio::time::sleep(ASK_EVERY).await,
            MoveAnswer::Released { package } => return advance(moving, MoveStep::Fetching, Some(package)).await,
            other => bail!("asked to release the ant, its machine answered {other:?}"),
        }
    }
}

/// Fetch what is missing of the ant's package and check the whole: one that is wrong is fetched anew if part of it was
/// there before, as a crash may have left it.
async fn fetching(moving: &Moving<'_>, record: &MoveRecord, staged: &Staged, source: &mut Asking<'_>) -> Result<()> {
    let package = record.package.clone().context("the move's record names no package")?;
    let path = staged.package();
    let resumed = path.exists();
    if !resumed {
        write_secret(&path, "")?;
    }
    let mut file = std::fs::OpenOptions::new().append(true).open(&path)?;
    let mut offset = file.metadata()?.len();
    let mut noted = Instant::now();
    while offset < package.size {
        let (answer, data) = ask(source, MoveAsk::Chunk { offset }, SILENT_FOR).await?;
        ensure!(answer == MoveAnswer::Chunk { offset } && !data.is_empty(), "no bytes of the package from {offset}");
        file.write_all(&data).with_context(|| format!("writing {}", path.display()))?;
        offset += data.len() as u64;
        if noted.elapsed() > NOTE_EVERY {
            noted = Instant::now();
            if let Err(e) = moving.change(|record| record.updated_at = Utc::now()).await {
                tracing::debug!(order = %moving.id, error = format!("{e:#}"), "noting the progress of a move");
            }
        }
    }
    drop(file);
    let fetched = path.clone();
    match tokio::task::spawn_blocking(move || package::check(&fetched, &package)).await? {
        Ok(()) => advance(moving, MoveStep::Adopting, None).await,
        Err(e) if resumed => {
            tracing::warn!(order = %moving.id, error = format!("{e:#}"), "fetching a moving ant's package anew");
            Ok(std::fs::remove_file(&path)?)
        }
        Err(e) => Err(e),
    }
}

/// The source's answer to `ask`, waited for up to `patience`.
async fn ask(source: &mut Asking<'_>, ask: MoveAsk, patience: Duration) -> Result<(MoveAnswer, Vec<u8>)> {
    match source.ask(ask, patience).await? {
        Some((MoveAnswer::Refused { reason }, _)) => Err(Error::msg(Refused(reason))),
        Some(answered) => Ok(answered),
        None => bail!("the ant's machine did not answer for {}", ants_proto::duration::format(patience)),
    }
}

/// Have the source hear of this machine while it adopts the ant, until dropped.
async fn heard(source: &mut Asking<'_>) -> Infallible {
    loop {
        // What it answers is of no matter: whether the ant was taken back, its identity record tells.
        if let Err(e) = source.ask(MoveAsk::Release, HEARD_EVERY).await {
            tracing::debug!(error = format!("{e:#}"), "asking the machine of an ant being adopted");
        }
        tokio::time::sleep(HEARD_EVERY).await;
    }
}

/// Tell the source that the move ended, for `reason` when it failed. Untold, the source takes the ant back by itself.
async fn tell(source: &mut Asking<'_>, reason: Option<String>) {
    match source.ask(MoveAsk::End { reason }, TELL_FOR).await {
        Ok(Some(_)) => {}
        Ok(None) => tracing::warn!("the machine of an ant that does not move did not hear so"),
        Err(e) => tracing::warn!(error = format!("{e:#}"), "telling the machine of an ant that it does not move"),
    }
}

/// [`Moving::advance`] to `step`, keeping `package` if given, tried again for a while.
async fn advance(moving: &Moving<'_>, step: MoveStep, package: Option<MovePackage>) -> Result<()> {
    trying(moving, || {
        let package = package.clone();
        moving.advance(step, |record| record.package = package.or_else(|| record.package.take()))
    })
    .await
}

/// Try `what` again until it succeeds, for [`TRY_FOR`], the move's record saying why meanwhile: the bus may be out of
/// reach for a moment.
async fn trying<T, F: Future<Output = Result<T>>>(moving: &Moving<'_>, what: impl Fn() -> F) -> Result<T> {
    let until = Instant::now() + TRY_FOR;
    let mut noted = false;
    loop {
        match what().await {
            Err(e) if Instant::now() < until => {
                let error = format!("{e:#}");
                tracing::debug!(error, "a move waits for the bus");
                moving.note(Some(error)).await;
                noted = true;
                tokio::time::sleep(RETRY_FIRST).await;
            }
            done => {
                if noted {
                    moving.note(None).await;
                }
                return done;
            }
        }
    }
}

/// Wait for `what`, the move's record saying `waits` while it takes longer than [`SOON`].
async fn waiting<T>(moving: &Moving<'_>, waits: &str, what: impl Future<Output = T>) -> T {
    tokio::pin!(what);
    if let Ok(done) = tokio::time::timeout(SOON, &mut what).await {
        return done;
    }
    moving.note(Some(waits.to_owned())).await;
    let done = what.await;
    moving.note(None).await;
    done
}

#[cfg(test)]
mod tests;
