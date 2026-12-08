//! What the trail map's edges decide of a run's moves: at a fork, while the run's autopilot is on
//! ([`ants_proto::TrailLimits::autopilot`]), the conductor's daemon takes a strong edge from the leg's place after the
//! fork's outcome itself, with no navigator's turn ([`EdgeSummary::autopilot`]), the move recorded as by autopilot with
//! the record that justified it; and a navigator's move to a place no credited edge leads to from where the run is
//! explores, spending the run's explore budget ([`ants_proto::TrailLimits::explore`]).

#[cfg(doc)]
use ants_proto::EdgeSummary;
use ants_proto::{ForkArgs, LegVia, MoveKind, Mover, TrailLeg, TrailRun, leg_place};
use ants_trail::{Call, Run};
use anyhow::Result;
use serde_json::Value;

use super::super::route::To;
use super::super::{Slot, Trails};

impl Trails {
    /// Take the fork() `call` of the run of `slot`, `engine`, at `outcome` by autopilot: when the run's autopilot is
    /// on and an edge of the map leaves the leg's place after `outcome` strong enough ([`EdgeSummary::autopilot`]),
    /// the first such the run can take as the map ranks them, the leg ends there as a navigator's go would end it, with
    /// the fork's state as the next place's input, the move recorded as by autopilot with why. Whether it was taken.
    pub(in crate::trail) async fn autopilot(
        &self,
        slot: &Slot,
        engine: &mut Run,
        call: &Call,
        outcome: &str,
    ) -> Result<bool> {
        let header = slot.header();
        if !header.limits.autopilot {
            return Ok(false);
        }
        let Some(from) = header.leg().and_then(leg_place) else { return Ok(false) };
        let edges = match self.edges_from(Some(&from), Some(outcome), &header.thread).await {
            Ok(edges) => edges,
            Err(e) => {
                tracing::warn!(run = %header.run, error = e, "reading the map for autopilot");
                return Ok(false);
            }
        };
        let state = ForkArgs::of(&call.args).map_or(Value::Null, |args| args.state);
        for edge in edges {
            let summary = edge.summary;
            let Some(why) = summary.autopilot() else { continue };
            let to = &summary.edge.to;
            let via = LegVia {
                kind: MoveKind::Fork,
                by: Mover::Autopilot,
                reason: Some(why.clone()),
                outcome: Some(outcome.to_owned()),
            };
            let at = to.at.clone();
            let next = match self.leg_to(&header, engine, To::Saved(to.trail.clone()), at, state.clone(), via).await {
                Ok(next) => next,
                Err(refused) => {
                    tracing::info!(run = %header.run, edge = %summary.edge, refused, "autopilot passes an edge");
                    continue;
                }
            };
            let changes = std::mem::take(&mut slot.book().changes);
            self.go_on(slot, engine, next).await?;
            for held in &changes {
                self.tell_refused(&header, held, "the leg forked first").await;
            }
            tracing::info!(run = %header.run, edge = %summary.edge, why, "autopilot takes an edge");
            let text =
                format!("The run forked at {from} with outcome {outcome}: autopilot takes {} ({why}).", summary.edge);
            self.note(&header, &text, None).await;
            return Ok(true);
        }
        Ok(false)
    }

    /// Whether the run of `header` going on to `leg` explores: no credited edge of the map leads there from where the
    /// run is (its start, for a run on no leg or at no place of the map), the edges of removed trails not counting, or
    /// `leg` is at no place of the map. A map that cannot be read explores nothing.
    pub(super) async fn explores(&self, header: &TrailRun, leg: &TrailLeg) -> bool {
        let Some(to) = leg_place(leg) else { return true };
        let from = header.leg().and_then(leg_place);
        match self.read_map().await {
            Ok(map) => !map
                .edges_from(from.as_ref(), None)
                .iter()
                .any(|edge| edge.edge.to == to && edge.credited > 0 && !edge.removed),
            Err(e) => {
                tracing::warn!(run = %header.run, error = e, "reading the map for exploring");
                false
            }
        }
    }
}
