//! Route changes the ants answering a run's steps ask with change_route ([`RouteChange`]), and the runs they tell of
//! having started answering a step with run_trail.
//!
//! A change arrives in its ant's [`ants_proto::NoticeKind::RouteChange`] notice on the step's thread and is held in the
//! run's session ([`HeldChange`]) until the step is answered; the answer is then held with it, from the script, until
//! the run's next pass applies the change under the meta's `route_changes` of the leg's trail: `auto` applies it, `off`
//! refuses it, and `ask` puts it to the run's navigator, which takes or refuses it ([`super::navigation`]), one change
//! at a time, the others waiting their turn. A detour is a child run of the trail
//! answering the step's call in its place: once it ends, its result is kept on the run's header ([`RunDetour`]) and the
//! script takes the step's answer unchanged. A switch ends the leg as a goto() does, entering the trail with the change's
//! state, else the step's answer; a switch and return also leaves a return point ([`ReturnPoint`]), which the run goes
//! back to with its route's result once the route it switched to ends. Each move goes through a goto()'s checks: the
//! no-revisit rule, the run's limits and record, and saved trails alone for a run an untrusted thread started. A refused
//! change is told the asking ant in the notes of the step's thread and noted on the run's thread, and the script takes
//! the step's answer.

use ants_proto::{
    CallAnswer, ChangeKind, HeldChange, JournalEntry, LegVia, MAX_DETOUR_RESULT, MoveKind, Mover, PendingCall,
    ReturnPoint, RouteChange, RouteChanges, RunDetour, TrailFunction, TrailRun, UserId, one_line,
};
use ants_trail::{Call, Run};
use anyhow::Result;
use serde_json::Value;

use super::report::clip;
use super::route::{To, place};
use super::{Slot, Trails, driver};

/// Most detours a run's header keeps: past them, a run's further detours are refused.
pub(super) const MAX_DETOURS: usize = 64;
/// Most characters of a detour's result its end's note quotes.
const MAX_RESULT_NOTE: usize = 2000;

impl Trails {
    /// Take the change `held`, which the recipient of a step of the run of `slot` asks in its notice on the step's
    /// thread, or tells it of: a run it started answering the step, recorded as a detour; else, while the run `waits`
    /// on the step, held with it until it is answered, unless refused at once. Stored before this returns.
    pub(super) async fn take_change(&self, slot: &Slot, held: HeldChange, waits: bool) -> Result<()> {
        let header = slot.header();
        if let Err(why) = held.change.check() {
            self.tell_refused(&header, &held, &why).await;
            return Ok(());
        }
        if let Some(run) = held.change.run.clone() {
            return self.told_detour(slot, &held, run).await;
        }
        if !waits {
            self.tell_refused(&header, &held, "the run no longer waits on the step: it was answered first").await;
            return Ok(());
        }
        if let Err(why) = refused_by_trail(&header, &held.change) {
            self.tell_refused(&header, &held, &why).await;
            return Ok(());
        }
        let replaced = {
            let mut book = slot.book();
            let before = book.changes.len();
            book.changes.retain(|other| other.call != held.call);
            let replaced = book.changes.len() < before;
            book.changes.push(held.clone());
            replaced
        };
        self.save_session(slot).await?;
        let replacing = if replaced { ", in place of what it asked before" } else { "" };
        let text = format!(
            "{} asks a {} to {} once step {} is answered{replacing}: {}",
            held.by,
            held.change.kind.as_str(),
            held.change.place(),
            held.call,
            held.change.reason
        );
        self.note(&header, &clip(&text, MAX_RESULT_NOTE), None).await;
        Ok(())
    }

    /// Record `run`, which the ant of `held` started answering its step with run_trail, as a detour of the run of
    /// `slot`, once.
    async fn told_detour(&self, slot: &Slot, held: &HeldChange, run: ants_proto::RunId) -> Result<()> {
        let detour = RunDetour {
            leg: 0,
            call: held.call,
            trail: held.change.trail.clone(),
            by: held.by.clone(),
            reason: held.change.reason.clone(),
            run: run.clone(),
            nested: true,
            result: None,
        };
        let header = {
            let mut book = slot.book();
            let header = &mut book.header;
            if header.detours.iter().any(|detour| detour.run == run) || header.detours.len() >= MAX_DETOURS {
                return Ok(());
            }
            let leg = u32::try_from(header.route.len().saturating_sub(1)).unwrap_or(u32::MAX);
            header.detours.push(RunDetour { leg, ..detour });
            header.clone()
        };
        self.save_header(slot).await?;
        let trail = held.change.trail.as_ref().map_or_else(|| "an inline script".to_owned(), |t| format!("trail {t}"));
        let text = format!(
            "{} took a detour answering step {}: its own run {run} of {trail}: {}",
            held.by, held.call, held.change.reason
        );
        self.note(&header, &clip(&text, MAX_RESULT_NOTE), None).await;
        Ok(())
    }

    /// Tell the ant of `held`, in the notes of its step's thread, and the run of `header`'s thread that its change is
    /// refused for `why`.
    pub(super) async fn tell_refused(&self, header: &TrailRun, held: &HeldChange, why: &str) {
        let text = format!(
            "The {} to {} that {} asked answering step {} of run {} is refused: {why}",
            held.change.kind.as_str(),
            held.change.place(),
            held.by,
            held.call,
            header.run
        );
        let text = clip(&text, MAX_RESULT_NOTE);
        tracing::info!(run = %header.run, call = held.call, why, "a route change refused");
        self.note_on(&header.run, &held.thread, &text, None).await;
        self.note(header, &text, None).await;
    }

    /// Hold `entry`, the answer to `pending`, a call of the run of `slot`, for the change its ant asked with it, or,
    /// for the call a detour answers in its place, give the step's answer it held: the journal entry to store and
    /// hand the script, or none while it is held. A failed step's change is refused.
    pub(super) async fn held_answer(
        &self,
        slot: &Slot,
        header: &TrailRun,
        pending: &PendingCall,
        entry: JournalEntry,
    ) -> Option<JournalEntry> {
        let held = slot.book().changes.iter().find(|held| held.call == pending.call).cloned();
        let Some(held) = held else { return Some(entry) };
        if let Some(answer) = held.answer.clone().filter(|_| pending.function == TrailFunction::Trail) {
            slot.book().changes.retain(|other| other.call != held.call);
            self.detour_ended(slot, pending, &held, &entry.answer).await;
            return Some(answer);
        }
        match &entry.answer {
            CallAnswer::Ok(_) => {
                let mut book = slot.book();
                if let Some(held) = book.changes.iter_mut().find(|held| held.call == pending.call) {
                    held.answer = Some(entry);
                }
                None
            }
            CallAnswer::Error(error) => {
                slot.book().changes.retain(|other| other.call != held.call);
                self.tell_refused(header, &held, &format!("the step failed: {}", one_line(error, 200))).await;
                Some(entry)
            }
        }
    }

    /// Keep the end of the detour of `held`, whose child run answered `pending`, its call, with `answer`: on the run's
    /// header and in a note on its thread.
    async fn detour_ended(&self, slot: &Slot, pending: &PendingCall, held: &HeldChange, answer: &CallAnswer) {
        let result = match answer {
            CallAnswer::Ok(Value::String(text)) => format!("done: {text}"),
            CallAnswer::Ok(value) => format!("done: {value}"),
            CallAnswer::Error(error) => format!("failed: {error}"),
        };
        let header = {
            let mut book = slot.book();
            let child = pending.child();
            if let Some(detour) = book.header.detours.iter_mut().find(|detour| Some(&detour.run) == child.as_ref()) {
                detour.result = Some(clip(&one_line(&result, usize::MAX), MAX_DETOUR_RESULT));
            }
            book.header.clone()
        };
        let text = format!(
            "The detour to {} that {} took answering step {} ended: {}",
            held.change.place(),
            held.by,
            held.call,
            clip(&result, MAX_RESULT_NOTE)
        );
        self.note(&header, &text, None).await;
    }

    /// Apply the changes held with their steps' answers in the run of `slot`, `engine`, in call order, under the meta of
    /// the leg's trail, and drop those of calls the run no longer waits on. Whether a switch ended the leg, for the run
    /// to compute again.
    pub(super) async fn take_changes(&self, slot: &Slot, engine: &mut Run) -> Result<bool> {
        let changes = slot.book().changes.clone();
        if changes.is_empty() {
            return Ok(false);
        }
        let header = slot.header();
        let waits = |call: u32| engine.outstanding().iter().any(|c| c.call == call);
        let (live, stale): (Vec<HeldChange>, Vec<HeldChange>) = changes.into_iter().partition(|held| waits(held.call));
        if !stale.is_empty() {
            slot.book().changes.retain(|held| waits(held.call));
        }
        for held in &stale {
            self.tell_refused(&header, held, "the run no longer waits on the step, its leg ended").await;
        }
        let route_changes = engine.state().meta().route_changes;
        for held in live {
            let Some(answer) = held.answer.clone() else { continue };
            let under_way = slot.book().pending.iter().any(|call| call.call == held.call);
            if under_way {
                continue;
            }
            if let Some(why) = refused_under(route_changes, &header) {
                self.refuse_held(slot, engine, &held, &answer, &why).await?;
                continue;
            }
            if route_changes == RouteChanges::Ask {
                self.ask_navigator(slot, engine, &held).await?;
                continue;
            }
            if self.apply_held(slot, engine, &header, &held, &answer).await? == Ok(true) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Apply `held`, a change the run of `slot`, `engine`, holds with `answer`, its step's answer: a detour started, or
    /// a switch ending the leg. Whether the leg ended; or why the change is refused, refused already, the script taking
    /// the step's answer.
    pub(super) async fn apply_held(
        &self,
        slot: &Slot,
        engine: &mut Run,
        header: &TrailRun,
        held: &HeldChange,
        answer: &JournalEntry,
    ) -> Result<Result<bool, String>> {
        let state = match (&held.change.state, &answer.answer) {
            (Some(state), _) => state.clone(),
            (None, CallAnswer::Ok(value)) => value.clone(),
            (None, CallAnswer::Error(_)) => Value::Null,
        };
        let refused = match held.change.kind {
            ChangeKind::Detour => match self.start_detour(slot, header, held, state).await {
                Ok(()) => return Ok(Ok(false)),
                Err(why) => why,
            },
            ChangeKind::Switch | ChangeKind::SwitchAndReturn => {
                match self.switch(slot, engine, header, held, state).await? {
                    Ok(()) => return Ok(Ok(true)),
                    Err(why) => why,
                }
            }
        };
        self.refuse_held(slot, engine, held, answer, &refused).await?;
        Ok(Err(refused))
    }

    /// Refuse `held` for `why`: the script takes the step's `answer`, stored first.
    pub(super) async fn refuse_held(
        &self,
        slot: &Slot,
        engine: &mut Run,
        held: &HeldChange,
        answer: &JournalEntry,
        why: &str,
    ) -> Result<()> {
        let header = slot.header();
        self.inner.store.put_entry(&header.run, answer).await?;
        slot.book().changes.retain(|other| other.call != held.call);
        engine.answer(answer.call, answer.answer.clone())?;
        self.tell_refused(&header, held, why).await;
        Ok(())
    }

    /// Start the detour `held` asks, a child run of its trail with `state` as its input answering the step's call in
    /// its place, counted as a step as a trail() call is: stored and started by the pass's end. Why not, when refused.
    async fn start_detour(
        &self,
        slot: &Slot,
        header: &TrailRun,
        held: &HeldChange,
        state: Value,
    ) -> Result<(), String> {
        let trail = held.change.trail.clone().ok_or("a detour names a saved trail")?;
        if header.detours.len() >= MAX_DETOURS {
            return Err(format!("the run took its {MAX_DETOURS} detours already"));
        }
        let budget = self.budget(header);
        if budget.steps >= budget.limits.steps {
            return Err(format!("the run reached its limit of {} steps", budget.limits.steps));
        }
        let mut args = serde_json::json!({"name": trail.as_str(), "args": state});
        if let Some(at) = &held.change.at {
            args["at"] = Value::String(at.clone());
        }
        let call = Call { call: held.call, function: TrailFunction::Trail, args, phase: None };
        if let Some(why) = self.refuse_trail(header, &call).await {
            return Err(why);
        }
        let pending = driver::pending_for(&call, self.inner.ant.clone(), 0);
        let run = pending.child().ok_or("the detour names no child run")?;
        {
            let mut book = slot.book();
            let leg = u32::try_from(book.header.route.len().saturating_sub(1)).unwrap_or(u32::MAX);
            book.header.detours.push(RunDetour {
                leg,
                call: held.call,
                trail: Some(trail.clone()),
                by: held.by.clone(),
                reason: held.change.reason.clone(),
                run: run.clone(),
                nested: false,
                result: None,
            });
            driver::count_steps(&mut book.header, 1);
            book.pending.push(pending);
        }
        self.charge(header, 1, 0);
        tracing::info!(run = %header.run, call = held.call, child = %run, trail = %trail, "a detour taken");
        let text = format!(
            "{} takes a detour to {} answering step {}, run {run}: {}",
            held.by,
            held.change.place(),
            held.call,
            held.change.reason
        );
        self.note(header, &clip(&text, MAX_RESULT_NOTE), None).await;
        Ok(())
    }

    /// End the leg of the run of `slot`, `engine`, as `held` asks, entering its trail with `state`, and, for a switch
    /// and return, leave the return point it names first. Why not, when refused.
    async fn switch(
        &self,
        slot: &Slot,
        engine: &mut Run,
        header: &TrailRun,
        held: &HeldChange,
        state: Value,
    ) -> Result<Result<(), String>> {
        let Some(trail) = held.change.trail.clone() else { return Ok(Err("a switch names a saved trail".to_owned())) };
        let back = match &held.change.return_at {
            Some(at) if held.change.kind == ChangeKind::SwitchAndReturn => match return_point(header, engine, held, at)
            {
                Ok(point) => Some(point),
                Err(why) => return Ok(Err(why)),
            },
            _ => None,
        };
        let via = LegVia {
            kind: MoveKind::Switch,
            by: Mover::Ant { ant: held.by.clone() },
            reason: Some(held.change.reason.clone()),
            outcome: None,
        };
        let next = match self.leg_to(header, engine, To::Saved(trail), held.change.at.clone(), state, via).await {
            Ok(next) => next,
            Err(why) => return Ok(Err(why)),
        };
        let others = {
            let mut book = slot.book();
            let others: Vec<HeldChange> =
                std::mem::take(&mut book.changes).into_iter().filter(|other| other.call != held.call).collect();
            book.header.returns.extend(back);
            others
        };
        for other in &others {
            self.tell_refused(
                header,
                other,
                &format!("{}'s {} ended the leg first", held.by, held.change.kind.as_str()),
            )
            .await;
        }
        tracing::info!(run = %header.run, call = held.call, by = %held.by, "a switch taken");
        self.go_on(slot, engine, next).await?;
        Ok(Ok(()))
    }

    /// Go back to the return point the run of `slot`, `engine`, keeps last, its route having ended with `result`, the
    /// return point's state: whether it did. A return refused is noted, and the run ends with its result.
    pub(super) async fn take_return(&self, slot: &Slot, engine: &mut Run, result: &Value) -> Result<bool> {
        let (header, point) = {
            let mut book = slot.book();
            let Some(point) = book.header.returns.pop() else { return Ok(false) };
            (book.header.clone(), point)
        };
        let via = LegVia {
            kind: MoveKind::Return,
            by: Mover::Ant { ant: point.by.clone() },
            reason: Some(point.reason.clone()),
            outcome: None,
        };
        let leg = usize::try_from(point.leg).unwrap_or(usize::MAX);
        let back = self.leg_to(&header, engine, To::Pinned(leg), Some(point.at.clone()), result.clone(), via).await;
        match back {
            Ok(next) => {
                tracing::info!(run = %header.run, at = point.at, "a run returns where a switch left it");
                self.go_on(slot, engine, next).await?;
                Ok(true)
            }
            Err(why) => {
                let text = format!(
                    "The return to waypoint {} that {}'s switch left is refused, so the run ends with its result: {why}",
                    point.at, point.by
                );
                self.note(&header, &clip(&text, MAX_RESULT_NOTE), None).await;
                Ok(false)
            }
        }
    }
}

/// Why the trail of the leg the run of `header` is on refuses `change` as soon as it is asked: its meta's
/// `route_changes`, or a return point it does not have or the run entered before.
fn refused_by_trail(header: &TrailRun, change: &RouteChange) -> Result<(), String> {
    let leg = header.leg().ok_or("the run is on no leg")?;
    let meta = ants_trail::check(&leg.script).map_err(|e| e.to_string())?;
    if let Some(why) = refused_under(meta.route_changes, header) {
        return Err(why);
    }
    if let Some(at) = &change.return_at {
        meta.entry(Some(at))?;
        entered_before(header, leg.trail.as_ref(), at)?;
    }
    Ok(())
}

/// Why a trail whose meta takes route changes as `route_changes` refuses one asked of the run of `header`: only
/// `off` does, `ask` putting it to the run's navigator.
fn refused_under(route_changes: RouteChanges, header: &TrailRun) -> Option<String> {
    let at = header.leg().map_or_else(|| "the run".to_owned(), place);
    match route_changes {
        RouteChanges::Auto | RouteChanges::Ask => None,
        RouteChanges::Off => Some(format!("{at} takes no route changes: its meta's route_changes is off")),
    }
}

/// Refused when the run of `header` entered `trail` at waypoint `at` before: a run enters each place once.
fn entered_before(header: &TrailRun, trail: Option<&ants_proto::TrailName>, at: &str) -> Result<(), String> {
    match header.route.iter().find(|leg| leg.trail.as_ref() == trail && leg.at.as_deref() == Some(at)) {
        Some(leg) => {
            Err(format!("the run entered {} before; a run enters a trail at each waypoint only once", place(leg)))
        }
        None => Ok(()),
    }
}

/// The return point a switch and return `held` of the run of `header`, `engine`, leaves: the leg it is on, entered
/// again at waypoint `at`; refused for a waypoint its trail does not have or the run entered before.
fn return_point(header: &TrailRun, engine: &Run, held: &HeldChange, at: &str) -> Result<ReturnPoint, String> {
    let leg = header.leg().ok_or("the run is on no leg")?;
    engine.state().meta().entry(Some(at))?;
    entered_before(header, leg.trail.as_ref(), at)?;
    Ok(ReturnPoint {
        leg: u32::try_from(header.route.len().saturating_sub(1)).unwrap_or(u32::MAX),
        at: at.to_owned(),
        by: held.by.clone(),
        reason: held.change.reason.clone(),
    })
}

/// The change `message`, a notice of `to`, the recipient of the step `call` on the message's thread, asks or tells
/// ([`RouteChange`]), as the run holds it.
pub(super) fn asked(call: u32, to: &UserId, message: &ants_proto::Envelope) -> Option<HeldChange> {
    let from_recipient = message.notice == Some(ants_proto::NoticeKind::RouteChange) && message.from == *to;
    let change = message.route_change.as_deref().filter(|_| from_recipient)?.clone();
    Some(HeldChange { call, by: to.clone(), thread: message.thread_id.clone(), change, answer: None })
}

/// What a step of a run that took `detours` carries of them, the latest last: who took each, why and what came of it,
/// at most [`MAX_DETOURS_CARRIED`] in [`MAX_DETOURS_BLOCK`] characters; none without any.
pub(super) fn detours_block(detours: &[RunDetour]) -> Option<String> {
    if detours.is_empty() {
        return None;
    }
    let mut lines: Vec<String> = Vec::new();
    let mut size = 0;
    for detour in detours.iter().rev().take(MAX_DETOURS_CARRIED) {
        let trail = detour.trail.as_ref().map_or_else(|| "an inline script".to_owned(), |t| format!("trail {t}"));
        let result = match (&detour.result, detour.nested) {
            (Some(result), _) => result.clone(),
            (None, true) => format!("its own run {}", detour.run),
            (None, false) => "under way".to_owned(),
        };
        let line = format!(
            "\n- {trail} by {}, answering step {}: {}. Result: {}",
            detour.by,
            detour.call,
            one_line(&detour.reason, 200),
            one_line(&result, 200)
        );
        if size + line.chars().count() > MAX_DETOURS_BLOCK {
            break;
        }
        size += line.chars().count();
        lines.push(line);
    }
    lines.reverse();
    Some(format!("\n\nDetours taken on this run, by the ants answering its steps:{}", lines.concat()))
}

/// Most detours a step carries ([`detours_block`]), the latest.
const MAX_DETOURS_CARRIED: usize = 5;
/// Most characters of the detours a step carries.
const MAX_DETOURS_BLOCK: usize = 2000;

#[cfg(test)]
mod tests {
    use super::*;

    fn detour(call: u32, result: Option<&str>) -> RunDetour {
        RunDetour {
            leg: 0,
            call,
            trail: Some("bisect".parse().unwrap()),
            by: "dev-a".parse().unwrap(),
            reason: "flaky test,\nbisect first".to_owned(),
            run: ants_proto::RunId::generate(),
            nested: false,
            result: result.map(str::to_owned),
        }
    }

    #[test]
    fn a_step_carries_the_latest_detours_who_took_them_why_and_what_came_of_them() {
        assert_eq!(detours_block(&[]), None);
        let block = detours_block(&[detour(1, Some("done: commit abc broke it")), detour(2, None)]).unwrap();
        assert_eq!(
            block,
            "\n\nDetours taken on this run, by the ants answering its steps:\n- trail bisect by dev-a, answering step 1: \
             flaky test, bisect first. Result: done: commit abc broke it\n- trail bisect by dev-a, answering step 2: \
             flaky test, bisect first. Result: under way"
        );
        let many: Vec<RunDetour> = (0..9).map(|call| detour(call, Some(&"r".repeat(400)))).collect();
        let block = detours_block(&many).unwrap();
        assert_eq!(block.matches("\n- ").count(), MAX_DETOURS_CARRIED);
        assert!(block.contains("answering step 8") && !block.contains("answering step 3"), "the latest: {block}");
        assert!(block.chars().count() < MAX_DETOURS_BLOCK + 100);
    }

    #[test]
    fn a_trail_takes_route_changes_as_its_meta_says() {
        let now = chrono::Utc::now();
        let mut header =
            ants_test_support::trail_run(&"lead".parse().unwrap(), Some("triage"), ants_proto::RunState::Running, now);
        assert_eq!(refused_under(RouteChanges::Auto, &header), None);
        let off = refused_under(RouteChanges::Off, &header).unwrap();
        assert!(off.contains("takes no route changes"), "{off}");
        assert_eq!(refused_under(RouteChanges::Ask, &header), None, "put to the run's navigator");
        header.route[0].at = Some("report".to_owned());
        let again = entered_before(&header, Some(&"triage".parse().unwrap()), "report").unwrap_err();
        assert!(again.contains("entered trail triage at waypoint report before"), "{again}");
        assert_eq!(entered_before(&header, Some(&"triage".parse().unwrap()), "intake"), Ok(()));
    }
}
