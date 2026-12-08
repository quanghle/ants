//! A run's forks: a fork() call ends the run's leg at an outcome its place declares, for the run's navigator to choose
//! where the run goes next. The conductor refuses a fork naming an outcome the place does not declare, raising in the
//! script with the outcomes it declares, where it can take another exit. The leg records the outcome of a fork taken.
//! No navigator takes a fork yet (ants-f2aqy.5): a run taking one fails, saying where and how it forked.

use ants_proto::{ForkArgs, TrailFunction, TrailLeg, TrailRun, leg_entry};
use ants_trail::{Call, Run};
use anyhow::Result;

use super::{Slot, Trails};

impl Trails {
    /// Take the fork() calls the run of `slot`, `engine`, waits on, in call order: each refused is answered with why,
    /// raising in the script, until one ends the leg at its outcome, which fails the run. Whether there was one, for
    /// the run to compute again.
    pub(super) async fn take_forks(&self, slot: &Slot, engine: &mut Run) -> Result<bool> {
        let mut forks: Vec<Call> =
            engine.outstanding().iter().filter(|call| call.function == TrailFunction::Fork).cloned().collect();
        forks.sort_by_key(|call| call.call);
        let header = slot.header();
        for call in &forks {
            match outcome(&header, engine, call) {
                Ok(outcome) => {
                    let place = header.leg().map_or_else(String::new, TrailLeg::entry);
                    tracing::info!(run = %header.run, call = call.call, %place, outcome, "a trail run forks");
                    if let Some(leg) = slot.book().header.route.last_mut() {
                        leg.outcome = Some(outcome.clone());
                    }
                    engine.fail(format!(
                        "the run forked at {place} with outcome {outcome}, and no navigator takes a fork yet \
                         (ants-f2aqy.5)"
                    ));
                    return Ok(true);
                }
                Err(why) => {
                    tracing::info!(run = %header.run, call = call.call, why, "a fork() refused");
                    let entry = self.raise(&header.run, call, why).await?;
                    engine.answer(entry.call, entry.answer)?;
                }
            }
        }
        Ok(!forks.is_empty())
    }
}

/// The outcome `call`, a fork() of the run of `header`, `engine`, ends its leg with: one the leg's place declares; or
/// why the conductor refuses it.
fn outcome(header: &TrailRun, engine: &Run, call: &Call) -> Result<String, String> {
    let args = ForkArgs::of(&call.args)?;
    let leg = header.leg().ok_or("the run is on no leg")?;
    engine.state().meta().check_outcome(leg.at.as_deref(), &args.outcome).map_err(|why| {
        let place = leg_entry(leg.trail.as_ref(), leg.at.as_deref());
        format!("fork() takes an outcome its place declares: place {place} {why}")
    })?;
    Ok(args.outcome)
}
