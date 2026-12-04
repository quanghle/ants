//! The side of a move of the machine the ant moves to.

use ants_proto::{AdminOrder, MoveRecord, MoveReport};
use anyhow::{Result, bail};

use super::Moving;
use crate::admin::Orders;

/// Check what this machine can tell before the move of `order` starts.
pub(super) fn accept(_orders: &Orders, _order: &AdminOrder) -> Result<()> {
    bail!("moving an ant is not built yet")
}

/// Carry out the step `record` is at, going on to the next ([`Moving::advance`]): what the move did, once done. An error
/// before [`ants_proto::MoveStep::Finishing`] ends the move, a later one has the step tried again.
pub(super) async fn step(_moving: &Moving<'_>, _record: &MoveRecord) -> Result<Option<MoveReport>> {
    bail!("moving an ant is not built yet")
}

/// Undo what this machine did for a move that failed: whether it is undone, false when the target adopted the ant.
pub(super) async fn undo(_moving: &Moving<'_>, _record: &MoveRecord) -> Result<bool> {
    Ok(true)
}
