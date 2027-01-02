//! A run's navigator: the ant choosing where a run goes where its script does not say. A fork() ends a leg at an
//! outcome its place declares, a freehand place leaves its work to the navigator, a route change asked under the
//! trail's `route_changes` ask waits for its decision, and a run started for a goal has no first place yet
//! ([`super::goals`]): then the run waits on its navigator ([`Navigation`], on the run's header). The navigator is the
//! run's conductor, or the colony's navigator when the colony's settings name one that a live colony entry serves
//! ([`Trails::navigator`]). The conductor's daemon wakes it once on the run's thread with the run's compact journey
//! summary, the place or the goal, and what `find_trails` tells from there: the map's ranked edges and the tips left
//! at that fork, or the places to start at for the goal, and whether to explore ([`wake`]); the message's id derives
//! from the run and when the navigator was asked, so a restarted daemon sends the same message, which the bus keeps
//! once. The navigator answers with `navigate` ([`Trails::navigate`]): go enters a place, the move recorded on the
//! route and the map as a fork, or the run's start, by the navigator with its reason and the outcome of the place
//! left, a move to a place no credited edge leads to spending the run's explore budget ([`edges`]); detour runs a
//! saved trail as a child run, after which the navigator is asked again with its result; finish ends the run with a
//! result; take and refuse decide a route change. At a fork, while the run's autopilot is on, the conductor's daemon
//! takes a strong edge of the map itself, with no navigator's turn ([`edges`]). A navigator other than the conductor
//! answers in a notice on the run's thread ([`ants_proto::NoticeKind::Navigate`]), and a refusal comes back to it there.

mod edges;
mod wake;

use ants_proto::{
    CallAnswer, Envelope, FIND_TRAILS_LIMIT, ForkArgs, HeldChange, LegVia, MAX_DETOUR_RESULT, MoveKind, Mover,
    Navigate, NavigateAction, Navigation, NavigationKind, NavigatorWake, NoticeKind, PendingCall, RunDetour, RunState,
    TrailFunction, TrailLeg, TrailRun, UserId, WEBHOOK_ALLOW, fork_tip_key, leg_place, one_line,
};
use ants_trail::{Call, Run};
use anyhow::{Context as _, Result};
use chrono::Utc;
use serde_json::Value;
use uuid::Uuid;

use super::moves::MAX_DETOURS;
use super::report::clip;
use super::route::To;
use super::{Slot, Trails, driver, invite, locked};

/// Most characters of a navigator's detour result its end's note quotes.
const MAX_RESULT_NOTE: usize = 2000;

impl Trails {
    /// Whether `message` is a genuine wake sent by this conductor to itself for a navigation it no longer waits
    /// on. The id proves the claimed `since`; an old wake can still name a navigation after a detour or resume.
    pub(super) async fn stale_navigation(&self, message: &Envelope) -> Result<bool> {
        let Some(wake) = &message.navigates else { return Ok(false) };
        let ant = &self.inner.ant;
        if message.from != *ant
            || message.to != *ant
            || message.id != invite::end_id("trail-navigation", &wake.run, wake.since)
        {
            return Ok(false);
        }
        let header = match self.run(&wake.run).await {
            Ok(Some(header)) => header,
            Ok(None) => return Ok(false),
            Err(e) => anyhow::bail!("reading the run {} a navigator wake names: {e}", wake.run),
        };
        if header.thread != message.thread_id {
            return Ok(false);
        }
        if header.finished() || matches!(header.state, RunState::Stopped { .. }) {
            return Ok(true);
        }
        let Some(navigation) = header.navigation.as_ref().filter(|navigation| navigation.navigator == *ant) else {
            return Ok(true);
        };
        if navigation.since != wake.since {
            return Ok(true);
        }
        let place = usize::try_from(navigation.leg).ok().and_then(|leg| header.route.get(leg)).and_then(leg_place);
        Ok(navigation.kind != wake.kind || place != wake.place)
    }

    /// Who navigates the runs this conductor conducts now: the colony's navigator when the colony's settings name an
    /// ant that a live colony entry serves, else the conductor itself.
    pub(super) async fn navigator(&self) -> UserId {
        let ant = &self.inner.ant;
        let Some(settings) = &self.inner.settings else { return ant.clone() };
        let Some(navigator) = settings.current().await.navigator else { return ant.clone() };
        if navigator == *ant {
            return navigator;
        }
        if self.inner.humans.is_human(&navigator) {
            tracing::warn!(%navigator, "the colony's navigator is a human: the conductor navigates its runs");
            return ant.clone();
        }
        match (self.inner.colony)().await {
            Ok(entries) if entries.iter().any(|entry| entry.ant == navigator) => navigator,
            Ok(_) => {
                tracing::info!(%navigator, "no daemon serves the colony's navigator: the conductor navigates");
                ant.clone()
            }
            Err(e) => {
                tracing::warn!(%navigator, error = format!("{e:#}"), "reading the colony for its navigator");
                ant.clone()
            }
        }
    }

    /// Take `call`, a fork() of the run of `slot`, `engine`, at `outcome`, one its place declares: the leg ends there,
    /// recording the outcome, the steps it still waits on are given up, and the run waits on its navigator. The session
    /// is stored first, then the header, so a restart between them finds the fork again.
    pub(super) async fn fork_taken(&self, slot: &Slot, engine: &Run, call: &Call, outcome: String) -> Result<()> {
        let navigator = self.navigator().await;
        let session = serde_json::to_string(engine.state())?;
        let (header, left, changes) = {
            let mut book = slot.book();
            let leg = u32::try_from(book.header.route.len().saturating_sub(1)).unwrap_or(u32::MAX);
            if let Some(last) = book.header.route.last_mut() {
                last.outcome = Some(outcome.clone());
            }
            book.header.navigation = Some(Navigation {
                kind: NavigationKind::Fork,
                navigator: navigator.clone(),
                leg,
                call: Some(call.call),
                since: Utc::now(),
                woken: false,
                detour: None,
            });
            book.session = session;
            let left = std::mem::take(&mut book.pending);
            book.left.extend(left.iter().cloned());
            let changes = std::mem::take(&mut book.changes);
            (book.header.clone(), left, changes)
        };
        for call in &left {
            self.retire(&header.run, call);
        }
        self.save_session(slot).await?;
        self.save_header(slot).await?;
        self.give_up_left(slot).await?;
        for held in &changes {
            self.tell_refused(&header, held, "the leg forked first").await;
        }
        let place = header.leg().map_or_else(String::new, TrailLeg::entry);
        tracing::info!(run = %header.run, call = call.call, %place, outcome, %navigator, "a trail run forks");
        let text = format!("The run forked at {place} with outcome {outcome}: {navigator} chooses where it goes next.");
        self.note(&header, &text, None).await;
        Ok(())
    }

    /// Whether the run of `slot`, `engine`, waits on its navigator at a fork or a freehand place, its leg going no
    /// further until the navigator answers: a leg entering a freehand place starts waiting here. The navigator is woken
    /// once; while its detour is under way, the detour's child run is started instead.
    pub(super) async fn navigating(&self, slot: &Slot, engine: &Run) -> Result<bool> {
        let navigation = match slot.header().navigation {
            Some(navigation) if navigation.kind == NavigationKind::Request => return Ok(false),
            Some(navigation) => navigation,
            None => {
                let Some(at) = engine.freehand().map(str::to_owned) else { return Ok(false) };
                let navigator = self.navigator().await;
                let (run, navigation) = {
                    let mut book = slot.book();
                    let leg = u32::try_from(book.header.route.len().saturating_sub(1)).unwrap_or(u32::MAX);
                    let navigation = Navigation {
                        kind: NavigationKind::Freehand,
                        navigator: navigator.clone(),
                        leg,
                        call: None,
                        since: Utc::now(),
                        woken: false,
                        detour: None,
                    };
                    book.header.navigation = Some(navigation.clone());
                    (book.header.run.clone(), navigation)
                };
                self.save_header(slot).await?;
                tracing::info!(%run, at, %navigator, "a trail run enters a freehand place");
                navigation
            }
        };
        if navigation.detour.is_some() {
            self.publish(slot).await?;
            return Ok(true);
        }
        self.wake_navigator(slot, engine).await?;
        Ok(true)
    }

    /// Put the route change `held`, which the run of `slot` holds with its step's answer under the trail's
    /// `route_changes` ask, to the run's navigator, unless the run waits on it for another already: the change waits
    /// either way, until the navigator takes or refuses it.
    pub(super) async fn ask_navigator(&self, slot: &Slot, engine: &Run, held: &HeldChange) -> Result<()> {
        if slot.header().navigation.is_none() {
            let navigator = self.navigator().await;
            {
                let mut book = slot.book();
                let leg = u32::try_from(book.header.route.len().saturating_sub(1)).unwrap_or(u32::MAX);
                book.header.navigation = Some(Navigation {
                    kind: NavigationKind::Request,
                    navigator,
                    leg,
                    call: Some(held.call),
                    since: Utc::now(),
                    woken: false,
                    detour: None,
                });
            }
            self.save_header(slot).await?;
        }
        self.wake_navigator(slot, engine).await
    }

    /// Wake the navigator of the run of `slot`, `engine`, unless the message is stored already: on the run's thread,
    /// under the id of the navigation, then stored woken.
    async fn wake_navigator(&self, slot: &Slot, engine: &Run) -> Result<()> {
        let header = slot.header();
        let Some(navigation) = header.navigation.clone().filter(|navigation| !navigation.woken) else { return Ok(()) };
        let request = match (navigation.kind, navigation.call) {
            (NavigationKind::Request, Some(call)) => slot.book().changes.iter().find(|held| held.call == call).cloned(),
            _ => None,
        };
        let message = self.wake_message(&header, engine, &navigation, request.as_ref()).await;
        (self.inner.outbox)(message).await.context("waking the run's navigator")?;
        if let Some(stored) = slot.book().header.navigation.as_mut().filter(|stored| stored.since == navigation.since) {
            stored.woken = true;
        }
        self.save_header(slot).await?;
        let (run, navigator, kind) = (&header.run, &navigation.navigator, navigation.kind.as_str());
        tracing::info!(%run, %navigator, kind, "waking a trail run's navigator");
        Ok(())
    }

    /// The message waking the navigator of the run of `header`, `engine`, for `navigation`, and `request`, the route
    /// change it waits on, if any ([`wake`]): from the conductor on the run's thread, answering to its owner, narrowed
    /// as a webhook's thread is for a run an untrusted thread started, unless only a task on the conductor's own
    /// starting thread made it untrusted, naming the run and where it waits ([`Envelope::navigates`]).
    async fn wake_message(
        &self,
        header: &TrailRun,
        engine: &Run,
        navigation: &Navigation,
        request: Option<&HeldChange>,
    ) -> Envelope {
        let now = Utc::now();
        let leg = usize::try_from(navigation.leg).ok().and_then(|leg| header.route.get(leg)).or(header.leg());
        let place = leg.and_then(leg_place);
        let entry = wake::place_name(place.as_ref(), &leg.map_or_else(|| "inline".to_owned(), TrailLeg::entry));
        let outcome = leg.and_then(|leg| leg.outcome.clone());
        let state = navigation_state(engine, navigation, leg);
        let why = match navigation.kind {
            NavigationKind::Fork => format!("at a fork of {entry}"),
            NavigationKind::Freehand => format!("at freehand place {entry}"),
            NavigationKind::Request => format!("to decide a route change asked at {entry}"),
            NavigationKind::Start => "to choose where it starts, for its goal".to_owned(),
        };
        let mut sections = vec![
            format!("[ants] Run {} waits on its navigator, {}, {why}.", header.run, navigation.navigator),
            wake::journey(header, state.as_ref(), now),
        ];
        let tip_key = place.as_ref().map(fork_tip_key);
        // The edges the navigator may take from where the run is, telling whether it is to explore.
        let mut edges = None;
        if navigation.kind == NavigationKind::Start {
            let goal = header.goal.as_deref().unwrap_or_default();
            sections.push(format!("The run's goal: {goal}"));
            match crate::mcp::goal_starts(self, goal, &header.thread, FIND_TRAILS_LIMIT).await {
                Ok((text, starts)) => {
                    sections.push(text);
                    edges = Some(starts);
                }
                Err(e) => tracing::warn!(run = %header.run, error = e, "reading the map for a run's navigator"),
            }
        } else {
            let meta = engine.state().meta();
            let spec = meta.place(engine.state().entry());
            sections.push(wake::place_text(&entry, spec, navigation, outcome.as_deref()));
        }
        if matches!(navigation.kind, NavigationKind::Fork | NavigationKind::Freehand)
            && let Some(place) = &place
        {
            // What find_trails(from: place, outcome) tells: the map's ranked edges and the tips left at the fork.
            let on = outcome.as_deref().filter(|_| navigation.kind == NavigationKind::Fork);
            match crate::mcp::map_edges(self, &header.thread, Some(place), on, FIND_TRAILS_LIMIT).await {
                Ok(text) => sections.push(text),
                Err(e) => tracing::warn!(run = %header.run, error = e, "reading the map for a run's navigator"),
            }
            match self.edges_from(Some(place), on, &header.thread).await {
                Ok(from) => edges = Some(from),
                Err(e) => tracing::warn!(run = %header.run, error = e, "reading the map for a run's navigator"),
            }
        }
        if navigation.kind != NavigationKind::Request {
            sections.push(wake::explore_text(edges.as_deref(), &header.limits, header.explored));
        }
        sections.push(wake::how_to_answer(navigation.kind, request, tip_key.as_deref()));
        let own = navigation.navigator == self.inner.ant;
        let allow = (!header.origin.trusted() && !(header.untrusted_task && own))
            .then(|| WEBHOOK_ALLOW.map(str::to_owned).to_vec());
        let message = Envelope::on_thread(
            header.thread.clone(),
            self.inner.ant.clone(),
            navigation.navigator.clone(),
            sections.join("\n\n"),
        )
        .with_owner(header.owner.clone())
        .with_origin_thread(header.parent.as_ref().map(|parent| parent.origin_thread.clone()))
        .with_allow(allow);
        let navigates =
            NavigatorWake { run: header.run.clone(), kind: navigation.kind, place, since: navigation.since };
        Envelope {
            id: invite::end_id("trail-navigation", &header.run, navigation.since),
            navigates: Some(Box::new(navigates)),
            ..message
        }
    }

    /// The run on `thread` that waits on `navigator`, and where: what a navigate on that thread answers.
    pub fn navigating_on(&self, thread: &ants_proto::ThreadId, navigator: &UserId) -> Option<NavigatorWake> {
        let slots: Vec<std::sync::Arc<Slot>> = locked(&self.inner.runs).values().cloned().collect();
        slots.iter().map(|slot| slot.header()).find_map(|header| {
            let navigation = header.navigation.as_ref().filter(|n| n.navigator == *navigator)?;
            if header.thread != *thread {
                return None;
            }
            let place = match navigation.kind {
                NavigationKind::Start => None,
                _ => leg_place(usize::try_from(navigation.leg).ok().and_then(|leg| header.route.get(leg))?),
            };
            Some(NavigatorWake { run: header.run.clone(), kind: navigation.kind, place, since: navigation.since })
        })
    }

    /// Take `answer`, `by`'s navigate for a run of this conductor's waiting on it: what came of it, stored when this
    /// returns; or why it is refused: from another than the run's navigator, for a run waiting on none, stopped, or
    /// waiting on the navigator's own detour, answering a navigation the run no longer waits on, an action the run
    /// does not wait on, or a move its route refuses.
    pub async fn navigate(&self, by: &UserId, answer: Navigate) -> Result<String, String> {
        answer.check()?;
        let run = answer.run.clone();
        let slot = self.running(&run).await?;
        let mut engine = slot.engine.lock().await;
        let header = slot.header();
        if header.finished() {
            return Err(format!("run {run} has ended"));
        }
        if let RunState::Stopped { by: stopper } = &header.state {
            return Err(format!("{stopper} stopped run {run}: it takes no navigation until a human resumes it"));
        }
        let Some(navigation) = header.navigation.clone() else {
            return Err(format!(
                "run {run} waits on no navigator: navigate answers a run at a fork, a freehand place or \
                                a route change put to its navigator"
            ));
        };
        if navigation.navigator != *by {
            return Err(format!("run {run} waits on {} as its navigator, not on {by}", navigation.navigator));
        }
        if let Some(detour) = &navigation.detour {
            return Err(format!("run {run} waits on its navigator's detour, run {detour}, to end first"));
        }
        if navigation.since != answer.since {
            return Err(stale(&run, &navigation));
        }
        let stored = |e: anyhow::Error| format!("storing the run: {e:#}");
        let done = match (navigation.kind, answer.action) {
            (NavigationKind::Request, NavigateAction::Take | NavigateAction::Refuse) => {
                self.decide(&slot, &mut engine, &navigation, &answer, by).await.map_err(stored)?
            }
            (NavigationKind::Request, NavigateAction::Go | NavigateAction::Detour) => {
                return Err(format!(
                    "run {run} waits on its navigator for a route change: take or refuse it, or finish the run"
                ));
            }
            (NavigationKind::Start, NavigateAction::Detour | NavigateAction::Take | NavigateAction::Refuse) => {
                return Err(format!(
                    "run {run} waits on its navigator for its first place: go there, or finish the run when no place \
                     serves its goal"
                ));
            }
            (_, NavigateAction::Take | NavigateAction::Refuse) => {
                return Err(format!(
                    "run {run} waits on no route change but at {}: go, detour or finish",
                    header.leg().map_or_else(String::new, TrailLeg::entry)
                ));
            }
            (_, NavigateAction::Go) => self.go(&slot, &mut engine, &navigation, &answer, by).await?,
            (_, NavigateAction::Detour) => self.detour(&slot, &engine, &navigation, &answer, by).await?,
            (_, NavigateAction::Finish) => self.finish(&slot, &mut engine, &navigation, &answer, by).await?,
        };
        drop(engine);
        tracing::info!(%run, %by, action = %answer.action, "a trail run navigated");
        self.wake(&run);
        Ok(done)
    }

    /// Go where `answer` says, ending the leg the run of `slot`, `engine`, waits at.
    async fn go(
        &self,
        slot: &Slot,
        engine: &mut Run,
        navigation: &Navigation,
        answer: &Navigate,
        by: &UserId,
    ) -> Result<String, String> {
        let header = slot.header();
        let outcome = left_outcome(engine, &header, navigation, answer.outcome.as_deref())?;
        let start = navigation.kind == NavigationKind::Start;
        let to = match &answer.trail {
            Some(trail) => To::Saved(trail.clone()),
            None if start => return Err("a run's first place is a saved trail: navigate names `trail`".to_owned()),
            None => To::Current,
        };
        let state = answer.state.clone().or_else(|| navigation_state(engine, navigation, header.leg()));
        let via = LegVia {
            kind: if start { MoveKind::Start } else { MoveKind::Fork },
            by: Mover::Ant { ant: by.clone() },
            reason: Some(answer.reason.trim().to_owned()),
            outcome,
        };
        let next = self.leg_to(&header, engine, to, answer.at.clone(), state.unwrap_or(Value::Null), via).await?;
        let place = next.0.entry();
        let budget = header.limits.explore;
        let explores = self.explores(&header, &next.0).await;
        if explores && header.explored >= budget {
            return Err(format!(
                "run {} spent its explore budget, {budget} moves to places no credited edge of the trail map leads to \
                 from where it is, and {place} is one: go where a credited edge leads (find_trails from here ranks \
                 them), or finish the run",
                header.run
            ));
        }
        if explores {
            slot.book().header.explored += 1;
        }
        self.go_on(slot, engine, next).await.map_err(|e| format!("storing the run: {e:#}"))?;
        let explored = if explores {
            format!(
                " No credited edge leads there: an exploration, {} of its explore budget of {budget} left.",
                budget.saturating_sub(header.explored + 1)
            )
        } else {
            String::new()
        };
        Ok(format!("Run {} goes on to {place}.{explored}", header.run))
    }

    /// Run the detour `answer` asks, a child run of its trail answering the navigation in its place: once it ends, the
    /// navigator is asked again, its result on the run's header. Counted as a step, as a trail() call is.
    async fn detour(
        &self,
        slot: &Slot,
        engine: &Run,
        navigation: &Navigation,
        answer: &Navigate,
        by: &UserId,
    ) -> Result<String, String> {
        let header = slot.header();
        let trail = answer.trail.clone().ok_or("a detour names the saved trail to run")?;
        if header.detours.len() >= MAX_DETOURS {
            return Err(format!("the run took its {MAX_DETOURS} detours already"));
        }
        let budget = self.budget(&header);
        if budget.steps >= budget.limits.steps {
            return Err(format!("the run reached its limit of {} steps", budget.limits.steps));
        }
        let id = navigation.call.unwrap_or_else(|| engine.state().next_call());
        let reason = answer.reason.trim().to_owned();
        // The reason rides in the call's arguments too, for a restore to name the detour on the header should a stop
        // keep the header from being stored.
        let mut args = serde_json::json!({
            "name": trail.as_str(),
            "args": answer.state.clone().unwrap_or(Value::Null),
            "reason": reason,
        });
        if let Some(at) = &answer.at {
            args["at"] = Value::String(at.clone());
        }
        let call = Call { call: id, function: TrailFunction::Trail, args, phase: None };
        if let Some(why) = self.refuse_trail(&header, &call).await {
            return Err(why);
        }
        let pending = driver::pending_for(&call, self.inner.ant.clone(), 0);
        let child = pending.child().ok_or("the detour names no child run")?;
        {
            let mut book = slot.book();
            book.header.detours.push(RunDetour {
                leg: navigation.leg,
                call: id,
                trail: Some(trail.clone()),
                by: by.clone(),
                reason: reason.clone(),
                run: child.clone(),
                nested: false,
                result: None,
            });
            if let Some(waiting) = book.header.navigation.as_mut() {
                waiting.detour = Some(child.clone());
            }
            driver::count_steps(&mut book.header, 1);
            book.pending.push(pending);
        }
        self.charge(&header, 1, 0);
        let stored = async {
            self.save_session(slot).await?;
            self.save_header(slot).await
        };
        stored.await.map_err(|e| format!("storing the run: {e:#}"))?;
        let place = answer.place();
        let text = format!("{by} takes a detour to {place}, run {child}: {reason}");
        self.note(&header, &clip(&text, MAX_RESULT_NOTE), None).await;
        Ok(format!(
            "Run {} takes a detour to {place}, run {child}; once it ends, its navigator is asked again with its result.",
            header.run
        ))
    }

    /// End the run of `slot`, `engine`, with the state `answer` gives as its result, or go back where a switch left it.
    async fn finish(
        &self,
        slot: &Slot,
        engine: &mut Run,
        navigation: &Navigation,
        answer: &Navigate,
        by: &UserId,
    ) -> Result<String, String> {
        let header = slot.header();
        let outcome = left_outcome(engine, &header, navigation, answer.outcome.as_deref())?;
        let result = answer.state.clone().unwrap_or(Value::Null);
        {
            let mut book = slot.book();
            book.header.navigation = None;
            if let Some(leg) = book.header.route.last_mut().filter(|_| outcome.is_some()) {
                leg.outcome = outcome;
            }
        }
        let text = format!("{by} finishes the run: {}", answer.reason.trim());
        self.note(&header, &clip(&text, MAX_RESULT_NOTE), None).await;
        let stored = |e: anyhow::Error| format!("storing the run: {e:#}");
        if self.take_return(slot, engine, &result).await.map_err(stored)? {
            return Ok(format!("Run {} goes back where a switch left it, with that result.", header.run));
        }
        self.end(slot, RunState::Done { result }).await.map_err(stored)?;
        Ok(format!("Run {} is done with that result.", header.run))
    }

    /// Take or refuse, as `answer` says, the route change the run of `slot`, `engine`, waits on its navigator for.
    async fn decide(
        &self,
        slot: &Slot,
        engine: &mut Run,
        navigation: &Navigation,
        answer: &Navigate,
        by: &UserId,
    ) -> Result<String> {
        let header = slot.header();
        let held = navigation.call.and_then(|call| slot.book().changes.iter().find(|held| held.call == call).cloned());
        slot.book().header.navigation = None;
        let Some((held, step)) = held.and_then(|held| held.answer.clone().map(|step| (held, step))) else {
            self.save_header(slot).await?;
            return Ok(format!("The route change run {} waited on is no longer held.", header.run));
        };
        let reason = answer.reason.trim();
        if answer.action == NavigateAction::Refuse {
            let why = format!("its navigator {by} refused it: {reason}");
            self.refuse_held(slot, engine, &held, &step, &why).await?;
            self.save_header(slot).await?;
            return Ok(format!("Refused the {} to {}.", held.change.kind.as_str(), held.change.place()));
        }
        match self.apply_held(slot, engine, &header, &held, &step).await? {
            Ok(true) => Ok(format!("Took the {} to {}.", held.change.kind.as_str(), held.change.place())),
            Ok(false) => {
                self.save_header(slot).await?;
                Ok(format!("Took the detour to {}.", held.change.place()))
            }
            Err(why) => {
                self.save_header(slot).await?;
                Ok(format!("The {} to {} could not be taken: {why}", held.change.kind.as_str(), held.change.place()))
            }
        }
    }

    /// Take the end of the navigator's detour, the child run answering `pending` with `answer`: the run waits on its
    /// navigator again, asked anew with the detour's result on its header. Whether `pending` was that detour.
    pub(super) async fn navigator_detour_ended(
        &self,
        slot: &Slot,
        pending: &PendingCall,
        answer: &CallAnswer,
    ) -> Result<bool> {
        let child = pending.child();
        let navigator = match slot.header().navigation {
            Some(navigation) if navigation.detour.is_some() && navigation.detour == child => navigation.navigator,
            _ => return Ok(false),
        };
        let result = match answer {
            CallAnswer::Ok(Value::String(text)) => format!("done: {text}"),
            CallAnswer::Ok(value) => format!("done: {value}"),
            CallAnswer::Error(error) => format!("failed: {error}"),
        };
        let header = {
            let mut book = slot.book();
            book.pending.retain(|call| call.message != pending.message);
            let detours = &mut book.header.detours;
            if let Some(detour) = detours.iter_mut().find(|detour| Some(&detour.run) == child.as_ref()) {
                detour.result = Some(clip(&one_line(&result, usize::MAX), MAX_DETOUR_RESULT));
            }
            if let Some(navigation) = book.header.navigation.as_mut() {
                navigation.detour = None;
                navigation.since = Utc::now();
                navigation.woken = false;
            }
            book.header.clone()
        };
        // The header first: a stop before the session follows leaves the detour pending there, which a restore names
        // on the header again and takes the end of anew; the other way round, the run would wait on a detour no
        // longer pending.
        self.save_header(slot).await?;
        self.save_session(slot).await?;
        let text =
            format!("The detour {navigator} took ended, and it is asked again: {}", clip(&result, MAX_RESULT_NOTE));
        self.note(&header, &text, None).await;
        self.wake(&header.run);
        Ok(true)
    }

    /// Take `message` when it is a navigator's [`NoticeKind::Navigate`] notice on the thread of a run of this
    /// conductor's: its answer is taken as [`Trails::navigate`] takes one, a refusal told the navigator on the run's
    /// thread, naming the run again. True when taken, to be acked without prompting the harness.
    pub(super) async fn take_navigate(&self, message: &Envelope) -> Result<bool> {
        let Some(answer) = message.navigate.as_deref().filter(|_| message.notice == Some(NoticeKind::Navigate)) else {
            return Ok(false);
        };
        let header = match self.run(&answer.run).await {
            Ok(Some(header)) if header.thread == message.thread_id => header,
            Ok(_) => return Ok(true),
            Err(e) => anyhow::bail!(e),
        };
        if header.navigation.as_ref().is_none_or(|navigation| navigation.since != answer.since) {
            // A late answer, to a navigation the run waits on no longer: the navigator was woken anew for the one it
            // waits on, if any.
            tracing::info!(run = %header.run, from = %message.from, "a late navigate dropped");
            return Ok(true);
        }
        let Err(why) = self.navigate(&message.from, answer.clone()).await else { return Ok(true) };
        tracing::info!(run = %header.run, from = %message.from, why, "a navigate refused");
        let text = format!(
            "[ants] Run {} refused the navigate of {}: {why}. Answer again with navigate.",
            header.run, message.from
        );
        let navigates = self.navigating_on(&header.thread, &message.from);
        let told = Envelope::on_thread(header.thread.clone(), self.inner.ant.clone(), message.from.clone(), text)
            .with_owner(header.owner.clone());
        let told = Envelope { id: Uuid::now_v7(), navigates: navigates.map(Box::new), ..told };
        (self.inner.outbox)(told).await.context("telling a navigator its navigate was refused")?;
        Ok(true)
    }
}

/// Why an answer to a navigation of `run` asked at another time than `navigation`, the one it waits on, is refused.
fn stale(run: &ants_proto::RunId, navigation: &Navigation) -> String {
    format!(
        "run {run} no longer waits on the navigation answered: its navigator was asked anew at {}, and answers \
         the message waking it then",
        navigation.since.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    )
}

/// The input the next place takes by default while the run waits at `leg` for `navigation` of its run `engine`: the
/// fork's state, a freehand place's own input, or the input of a run for a goal for its first place.
fn navigation_state(engine: &Run, navigation: &Navigation, leg: Option<&TrailLeg>) -> Option<Value> {
    match navigation.kind {
        NavigationKind::Fork => {
            let call = engine.outstanding().iter().find(|call| Some(call.call) == navigation.call)?;
            ForkArgs::of(&call.args).ok().map(|args| args.state).filter(|state| !state.is_null())
        }
        NavigationKind::Freehand => leg.map(|leg| leg.args.clone()).filter(|args| !args.is_null()),
        NavigationKind::Start => Some(engine.state().args().clone()).filter(|args| !args.is_null()),
        NavigationKind::Request => None,
    }
}

/// The outcome the place the run of `header`, `engine`, waits at ended with, as `given` by its navigator: a fork's
/// own, which `given` may only repeat; for a freehand place, one it declares, required when it declares any.
fn left_outcome(
    engine: &Run,
    header: &TrailRun,
    navigation: &Navigation,
    given: Option<&str>,
) -> Result<Option<String>, String> {
    let entry = header.leg().map_or_else(String::new, TrailLeg::entry);
    match navigation.kind {
        NavigationKind::Fork => {
            let forked = header.leg().and_then(|leg| leg.outcome.clone());
            match given {
                Some(given) if Some(given) != forked.as_deref() => Err(format!(
                    "the run forked at {entry} with outcome {}: navigate names that outcome or none",
                    forked.as_deref().unwrap_or("none")
                )),
                _ => Ok(forked),
            }
        }
        NavigationKind::Freehand => {
            let meta = engine.state().meta();
            let at = engine.state().entry();
            match given {
                Some(outcome) => meta
                    .check_outcome(at, outcome)
                    .map(|()| Some(outcome.to_owned()))
                    .map_err(|why| format!("navigate names an outcome its place declares: place {entry} {why}")),
                None => match meta.place(at).filter(|spec| !spec.outcomes.is_empty()) {
                    Some(spec) => Err(format!(
                        "place {entry} declares outcomes {}: navigate names the one it ended with",
                        spec.outcome_names()
                    )),
                    None => Ok(None),
                },
            }
        }
        NavigationKind::Request | NavigationKind::Start => Ok(None),
    }
}

#[cfg(test)]
mod tests;
