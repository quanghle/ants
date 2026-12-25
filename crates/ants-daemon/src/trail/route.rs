//! A run's route: a goto() call ends the run's leg where the script makes it and starts the next, in the trail it
//! names (the leg's own without one) at the waypoint it names (the trail's start without one), with its state as the
//! leg's input. The run keeps its id, conductor, owner, origin, thread, limits and spending; the leg it left is given
//! up as a stop gives up a run's steps. The conductor refuses a goto() it cannot follow, raising in the script, where
//! it can take another exit: one to a trail or waypoint that does not exist, to one the run entered before, or, for a
//! run an untrusted thread started, to an inline script. Each leg records the move entering it ([`LegVia`]): a goto()'s
//! outcome and reason, and the route changes ants ask ([`super::moves`]) go through the same checks.

use ants_proto::{GotoArgs, LegVia, MoveKind, Mover, RunState, TrailFunction, TrailLeg, TrailName, TrailRun};
use ants_trail::{Call, Run};
use anyhow::Result;

use super::{Leg, Slot, Trails, driver};

impl Trails {
    /// Take the goto() calls the run of `slot`, `engine`, waits on, in call order: each refused is answered with why,
    /// raising in the script, until one starts the next leg. Whether there was one, for the run to compute again.
    pub(super) async fn take_gotos(&self, slot: &Slot, engine: &mut Run) -> Result<bool> {
        let mut gotos: Vec<Call> =
            engine.outstanding().iter().filter(|call| call.function == TrailFunction::Goto).cloned().collect();
        gotos.sort_by_key(|call| call.call);
        let header = slot.header();
        for call in &gotos {
            match self.next_leg(&header, engine, call).await {
                Ok(next) => {
                    self.go_on(slot, engine, next).await?;
                    return Ok(true);
                }
                Err(why) => {
                    tracing::info!(run = %header.run, call = call.call, why, "a goto() refused");
                    let entry = self.raise(&header.run, call, why).await?;
                    engine.answer(entry.call, entry.answer)?;
                }
            }
        }
        Ok(!gotos.is_empty())
    }

    /// The leg `call`, a goto() of the run of `header`, `engine`, leads to, its run and its session as JSON; or why the
    /// conductor refuses it.
    async fn next_leg(&self, header: &TrailRun, engine: &Run, call: &Call) -> Result<(TrailLeg, Run, String), String> {
        let args = GotoArgs::of(&call.args)?;
        let script = match args.trail {
            None => To::Current,
            Some(name) => To::Saved(name.parse().map_err(|e| format!("goto() names no trail as {name:?}: {e}"))?),
        };
        if let Some(outcome) = &args.outcome {
            let leg = header.leg().ok_or("the run is on no leg")?;
            engine
                .state()
                .meta()
                .check_outcome(leg.at.as_deref(), outcome)
                .map_err(|why| format!("goto() takes an outcome its place declares: place {} {why}", leg.entry()))?;
        }
        let via = LegVia { kind: MoveKind::Goto, by: Mover::Script, reason: args.reason, outcome: args.outcome };
        self.leg_to(header, engine, script, args.at, args.state, via).await
    }

    /// The leg the run of `header`, `engine`, goes on to by the move `via`: `to`'s script entered at waypoint `at`,
    /// else at its start, with `state` as its input; its run and its session as JSON; or why the conductor refuses it:
    /// a trail or waypoint that does not exist, one the run entered before, a record with no room for it, or an inline
    /// script for a run an untrusted thread started.
    pub(super) async fn leg_to(
        &self,
        header: &TrailRun,
        engine: &Run,
        to: To,
        at: Option<String>,
        state: serde_json::Value,
        via: LegVia,
    ) -> Result<(TrailLeg, Run, String), String> {
        let (trail, script, local) = match to {
            To::Current => {
                let current = header.leg().ok_or("the run is on no leg")?;
                (current.trail.clone(), current.script.clone(), current.local)
            }
            To::Saved(name) => {
                let found = self.inner.saved.script(&name).await?;
                (Some(name), found.script, found.local)
            }
            To::Pinned(leg) => {
                let leg = header.route.get(leg).ok_or("the run has no such leg")?;
                (leg.trail.clone(), leg.script.clone(), leg.local)
            }
        };
        if trail.is_none() && !header.origin.trusted() {
            return Err("a run started from a webhook's thread goes only to saved trails".to_owned());
        }
        let first_call = engine.state().next_call();
        let mut next = Leg { trail, local, script, at, args: state, first_call }.prepare(&header.limits)?;
        next.0.via = via;
        let leg = &next.0;
        if let Some(entered) = header.route.iter().find(|entered| entered.trail == leg.trail && entered.at == leg.at) {
            let entered = place(entered);
            return Err(format!("the run entered {entered} before; a run enters a trail at each waypoint only once"));
        }
        let mut moved = header.clone();
        moved.route.push(leg.clone());
        let size = serde_json::to_vec(&moved).map_or(usize::MAX, |moved| moved.len());
        if size > driver::MAX_RECORD {
            let max = driver::MAX_RECORD;
            return Err(format!("the run's record has no room for another leg: {size} bytes, past the {max} it holds"));
        }
        Ok(next)
    }

    /// End the leg the run of `slot`, `engine`, is on, and go on with `next`: the leg, its run and session. The steps
    /// of the leg ended are given up once the run's header lists the next.
    pub(super) async fn go_on(&self, slot: &Slot, engine: &mut Run, next: (TrailLeg, Run, String)) -> Result<()> {
        let (leg, run, session) = next;
        tracing::info!(run = %slot.header().run, trail = ?leg.trail, at = ?leg.at, "a trail run goes on to its next leg");
        let (header, dropped) = {
            let mut book = slot.book();
            if let Some(left) = book.header.route.last_mut().filter(|_| leg.via.outcome.is_some()) {
                left.outcome.clone_from(&leg.via.outcome);
            }
            book.header.route.push(leg);
            book.header.phase = None;
            book.header.navigation = None;
            book.session = session;
            book.queued.clear();
            book.answers.clear();
            book.broke = None;
            let dropped = std::mem::take(&mut book.pending);
            book.left.extend(dropped.iter().cloned());
            (book.header.clone(), dropped)
        };
        for call in &dropped {
            self.retire(&header.run, call);
        }
        *engine = run;
        // The header first: a session stored for a leg its header does not list yet would be one no restart finds. The
        // session last: until it is stored, a restart finds the steps left in the session before, and gives them up.
        let stored = async {
            self.save_header(slot).await?;
            self.abandon_left(slot).await;
            self.save_session(slot).await
        };
        let stored = stored.await;
        if stored.is_ok() {
            self.report_route(&header).await;
            self.record_move(&header).await;
        }
        self.wake_starved(&header);
        stored
    }

    /// Give up the steps of the leg the run of `slot` left, once its stored header lists the next: done again after a
    /// restart, giving up a step twice withdraws it once and tells it dropped again.
    pub(super) async fn give_up_left(&self, slot: &Slot) -> Result<()> {
        let empty_or_stopped = {
            let book = slot.book();
            book.left.is_empty() || matches!(book.header.state, RunState::Stopped { .. })
        };
        if empty_or_stopped {
            return Ok(());
        }
        self.save_header(slot).await?;
        self.abandon_left(slot).await;
        Ok(())
    }

    /// Give up the steps of the leg the run of `slot` left, its stored header listing the next.
    async fn abandon_left(&self, slot: &Slot) {
        let (header, left) = {
            let mut book = slot.book();
            (book.header.clone(), std::mem::take(&mut book.left))
        };
        self.abandon(&header, &left).await;
    }
}

/// The script a move goes to ([`Trails::leg_to`]).
pub(super) enum To {
    /// The leg's own: its trail, or inline script, as pinned.
    Current,
    /// A saved trail's, as saved now.
    Saved(TrailName),
    /// That of a leg of the route, as pinned: a return goes back to it.
    Pinned(usize),
}

/// Where `leg` entered its trail, for telling.
pub(super) fn place(leg: &TrailLeg) -> String {
    let trail = leg.trail.as_ref().map_or_else(|| "its inline script".to_owned(), |trail| format!("trail {trail}"));
    match &leg.at {
        Some(at) => format!("{trail} at waypoint {at}"),
        None => format!("{trail} at its start"),
    }
}
