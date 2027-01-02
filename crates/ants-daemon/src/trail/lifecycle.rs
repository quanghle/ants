//! A run's lifecycle: starting it, from a saved trail, a script or a goal ([`super::goals`]), by a human, a schedule's
//! firing or a step; stopping it; and resuming it, stopped or failed on a limit.

use ants_proto::provider::{Origin, Starter};
use ants_proto::{
    Envelope, MAX_TRAIL_ARGS, MAX_TRAIL_PHASES, MAX_TRAIL_SCRIPT, MessageMark, Navigation, NavigationKind, PendingCall,
    RunId, RunLimit, RunState, StepStage, ThreadId, TrailFunction, TrailLeg, TrailLimits, TrailName, TrailRun,
    TrailSource, TrailStart, Unresumable, UserId, WaitingStep, check_goal, step_phase,
};
use ants_trail::Run;
use anyhow::Result;
use chrono::Utc;
use serde_json::Value;

use super::{Book, Slot, StartRun, Trails, children, driver, engine_limits, locked};

impl Trails {
    /// Start a run: its records are stored and its first pass is due when this returns.
    pub async fn start(&self, start: StartRun) -> Result<RunId, String> {
        self.start_as(RunId::generate(), start).await
    }

    /// Start the run of the saved trail, or for the goal, `start` that `firing`, a schedule's message to the conductor,
    /// asks for: on the
    /// firing's thread, answering to its owner, under the limits it asks for. The run takes the firing's id, so a firing
    /// delivered again starts none.
    pub async fn start_fired(&self, firing: &Envelope, start: &TrailStart) -> Result<RunId, String> {
        let run =
            firing.id.to_string().parse::<RunId>().map_err(|e| format!("the firing's id makes no run id: {e}"))?;
        if locked(&self.inner.runs).contains_key(&run) {
            return Ok(run);
        }
        match self.inner.store.header(&run).await.map_err(|e| format!("reading the run: {e:#}"))? {
            Some(header) if header.finished() => return Ok(run),
            // Stored by a daemon stopped before it listed the run.
            Some(_) => {
                self.restore_run(&run).await.map_err(|e| format!("continuing the run: {e:#}"))?;
                return Ok(run);
            }
            None => {}
        }
        let start = StartRun {
            trail: start.source()?,
            args: start.args.clone(),
            owner: firing.owner.clone(),
            origin: crate::provider::context::origin(firing, None, &self.inner.humans.humans()),
            untrusted_task: false,
            thread: firing.thread_id.clone(),
            limits: start.limits,
            spends_from: None,
            work_branch: None,
        };
        self.start_as(run, start).await
    }

    pub(super) async fn start_as(&self, run: RunId, start: StartRun) -> Result<RunId, String> {
        let StartRun { trail, args, owner, origin, untrusted_task, thread, mut limits, spends_from, work_branch } =
            start;
        if self.inner.pause.get().is_some() {
            let ant = &self.inner.ant;
            return Err(format!("{ant} is paused and starts no trail run: 'ants resume {ant}' resumes it"));
        }
        limits.check().map_err(|e| e.to_string())?;
        let _answering = match &spends_from {
            Some(_) => Some(self.inner.answering.lock().await),
            None => None,
        };
        let (name, script, local, goal) = match trail {
            TrailSource::Saved(name) => {
                let found = self.inner.saved.script(&name).await?;
                (Some(name), found.script, found.local, None)
            }
            TrailSource::Script(_) if !origin.trusted() => {
                return Err("a run started from a webhook's thread runs only saved trails".to_owned());
            }
            TrailSource::Script(script) => (None, script, false, None),
            TrailSource::Goal(goal) => (None, String::new(), false, Some(check_goal(&goal)?)),
        };
        if let Some(from) = &spends_from {
            limits = self.start_answering(&run, &thread, from, limits).await?;
        }
        let (route, engine, session, navigation) = match &goal {
            // A run for a goal waits on its navigator for its first place.
            Some(_) => {
                let (engine, session) = super::goals::waiting(args, &limits)?;
                let navigation = Navigation {
                    kind: NavigationKind::Start,
                    navigator: self.navigator().await,
                    leg: 0,
                    call: None,
                    since: Utc::now(),
                    woken: false,
                    detour: None,
                };
                (Vec::new(), engine, session, Some(navigation))
            }
            None => {
                let (leg, engine, session) =
                    Leg { trail: name, local, script, at: None, args, first_call: 0 }.prepare(&limits)?;
                (vec![leg], engine, session, None)
            }
        };
        let now = Utc::now();
        let header = TrailRun {
            run,
            conductor: self.inner.ant.clone(),
            route,
            owner,
            thread,
            parent: None,
            spends_from,
            grants: Vec::new(),
            returns: Vec::new(),
            detours: Vec::new(),
            navigation,
            goal,
            explored: 0,
            origin,
            untrusted_task,
            work_branch,
            limits,
            state: RunState::Running,
            phase: None,
            steps: 0,
            turns: 0,
            started_at: now,
            updated_at: now,
            ended_at: None,
            last_end_at: None,
            rated_at: None,
            stopped_at: None,
        };
        let run = header.run.clone();
        self.launch(header, engine, session).await.map_err(|e| format!("storing the run: {e:#}"))?;
        Ok(run)
    }

    /// Store the run of `header` and `engine`, its session `session`, and let its first pass come.
    pub(super) async fn launch(&self, header: TrailRun, engine: Run, session: String) -> Result<()> {
        let run = header.run.clone();
        let started = header.clone();
        let meta = engine.state().meta().clone();
        let book = Book {
            header,
            session,
            dumped: None,
            pending: Vec::new(),
            queued: Vec::new(),
            left: Vec::new(),
            anew: Vec::new(),
            changes: Vec::new(),
            answers: Vec::new(),
            broke: None,
            late: false,
            starved: false,
            crashes: 0,
        };
        let slot = Slot::new(engine, book);
        // Listed before its header is stored: a run listed with no header is dropped from the index at the next start.
        self.save_session(&slot).await?;
        self.inner.store.list(&run, true).await?;
        self.save_header(&slot).await?;
        self.report_start(&started, &meta).await;
        self.report_leg(&started);
        self.record_move(&started).await;
        locked(&self.inner.runs).insert(run.clone(), slot);
        self.wake(&run);
        tracing::info!(run = %run, parent = ?started.parent.map(|parent| parent.run), "trail run started");
        Ok(())
    }

    /// Start a run a human asks for on `thread`, which the human owns.
    pub async fn start_for(
        &self,
        by: &UserId,
        trail: TrailSource,
        args: Value,
        thread: ThreadId,
        limits: TrailLimits,
    ) -> Result<RunId, String> {
        if !self.inner.humans.is_human(by) {
            return Err(format!("{by} is no human of the colony"));
        }
        let origin = Origin { by: Starter::Human { user: by.clone() }, channel: None };
        let start = StartRun {
            trail,
            args,
            owner: Some(by.clone()),
            origin,
            untrusted_task: false,
            thread,
            limits,
            spends_from: None,
            work_branch: None,
        };
        self.start(start).await
    }

    /// Stop a run for `by`: it sends no further step, ignores the replies of the steps it waited on and ends those
    /// it sent itself, and its child runs stop too. Returns the steps to other ants, for `by` to end. A pass in
    /// flight ends first, so none gives up steps of the run the stop does not list meanwhile.
    pub async fn stop(&self, run: &RunId, by: &UserId) -> Result<Vec<WaitingStep>, String> {
        self.stop_on(run, by, None).await
    }

    /// As [`Trails::stop`], from `thread` when a tool calls it: that thread's turn is not cut.
    pub(crate) async fn stop_on(
        &self,
        run: &RunId,
        by: &UserId,
        thread: Option<&ThreadId>,
    ) -> Result<Vec<WaitingStep>, String> {
        self.holding(run, true, Box::pin(self.stop_held(run, by, thread))).await.expect("waited for")
    }

    async fn stop_held(&self, run: &RunId, by: &UserId, thread: Option<&ThreadId>) -> Result<Vec<WaitingStep>, String> {
        let slot = self.running(run).await?;
        // Held to the end; a run's engine is locked before its children's, never after.
        let _engine = slot.engine.lock().await;
        let (header, pending, repeated) = {
            // Held from the stopped header's put to its taking effect in memory, so no other put stores the run
            // running meanwhile.
            let _held = slot.writes.lock().await;
            let stopped = {
                let book = slot.book();
                if book.header.finished() {
                    return Err(format!("run {run} has ended"));
                }
                if let RunState::Stopped { by } = &book.header.state {
                    Err(by.clone())
                } else {
                    let mut stopped = book.header.clone();
                    stopped.state = RunState::Stopped { by: by.clone() };
                    stopped.updated_at = Utc::now();
                    stopped.stopped_at = Some(stopped.updated_at);
                    // The steps never sent go out anew on resuming, counted then.
                    driver::uncount_steps(&mut stopped, children::unsent(&book, &book.pending));
                    Ok((stopped, book.pending.clone()))
                }
            };
            match stopped {
                Ok((stopped, pending)) => {
                    self.inner.store.put_header(&stopped).await.map_err(|e| format!("storing the run: {e:#}"))?;
                    let mut book = slot.book();
                    let unsent = children::unsent(&book, &book.pending);
                    driver::uncount_steps(&mut book.header, unsent);
                    book.header.state = stopped.state;
                    book.header.updated_at = stopped.updated_at;
                    book.header.stopped_at = stopped.stopped_at;
                    let header = book.header.clone();
                    drop(book);
                    self.give_back_above(&header, unsent);
                    (header, pending, None)
                }
                Err(by) => {
                    let book = slot.book();
                    let header = book.header.clone();
                    let calls = book.pending.iter().chain(&book.left).cloned().collect::<Vec<_>>();
                    (header, calls, Some(by))
                }
            }
        };
        if let Some(stopped_by) = repeated {
            self.end_waiting(&header, &pending, by, thread).await;
            return Err(format!("{stopped_by} already stopped run {run}"));
        }
        let mut waiting = self.stop_steps(&header, &pending, by, thread).await;
        self.hand_end(&slot.header());
        // The steps of a leg the run left by a goto() and has not given up yet, given up once the stored header lists
        // the next leg.
        let left = slot.book().left.clone();
        waiting.extend(self.stop_steps(&header, &left, by, thread).await);
        self.report_ended(&slot.header());
        self.report_end(&slot.header()).await;
        self.tell_spent_stopped(slot.header());
        tracing::info!(run = %run, by = %by, "trail run stopped");
        Ok(waiting)
    }

    /// A later stop keeps the original stop, but ends any own step protected on the earlier call and visits stopped
    /// children too. It reports only the external steps still waiting, without repeating the end or dropping steps
    /// that were already reported.
    async fn end_waiting(
        &self,
        header: &TrailRun,
        calls: &[PendingCall],
        by: &UserId,
        thread: Option<&ThreadId>,
    ) -> Vec<WaitingStep> {
        let mut waiting = self.stop_children(calls, by, thread).await;
        for call in calls.iter().filter(|call| call.sent && call.function == TrailFunction::Agent) {
            if let Some(step) = self.end_sent_step(header, call, by, thread).await {
                waiting.push(step);
            }
        }
        waiting
    }

    /// Give up `calls`, steps of the run of `header` stopped by `by`: their child runs stop, the replies to them are
    /// ignored and those the conductor sent itself ended unless `thread` calls the stop. Returns the steps to other
    /// ants, for `by` to end.
    async fn stop_steps(
        &self,
        header: &TrailRun,
        calls: &[PendingCall],
        by: &UserId,
        thread: Option<&ThreadId>,
    ) -> Vec<WaitingStep> {
        let run = &header.run;
        let mut waiting = self.stop_children(calls, by, thread).await;
        for call in calls.iter().filter(|call| call.function != TrailFunction::Trail) {
            self.retire(run, call);
            if call.sent {
                self.report_step(header, call, StepStage::Dropped);
            }
            if !call.sent || call.function == TrailFunction::Human {
                self.end_question(call).await;
                continue;
            }
            if let Some(step) = self.end_sent_step(header, call, by, thread).await {
                waiting.push(step);
            }
        }
        waiting
    }

    async fn end_sent_step(
        &self,
        header: &TrailRun,
        call: &PendingCall,
        by: &UserId,
        thread: Option<&ThreadId>,
    ) -> Option<WaitingStep> {
        if call.to == self.inner.ant {
            if thread != Some(&call.thread) {
                self.give_up_own(header, call, by).await;
            }
            None
        } else {
            self.waiting_step(call).await
        }
    }

    /// End a step to this conductor: cancel its running turn, or withdraw it if queued. A mark saying it started
    /// between the two is remembered for registration, so it cannot begin after the stop.
    pub(super) async fn give_up_own(&self, header: &TrailRun, call: &PendingCall, by: &UserId) {
        if let Some(cancels) = self.inner.cancels.get()
            && cancels.cancel_step(&call.thread, call.message, by)
        {
            return;
        }
        let mark =
            crate::delivery::attempts::withdraw(&self.inner.attempts, &self.inner.ant, &call.message, by, None).await;
        match mark {
            Ok(Some(MessageMark::Started { .. })) => {
                if let Some(cancels) = self.inner.cancels.get() {
                    cancels.remember_step(&call.thread, call.message, by);
                }
            }
            Ok(_) => {}
            Err(e) => tracing::warn!(run = %header.run, call = call.call, error = format!("{e:#}"), "ending a step"),
        }
    }

    /// The state of a step to another ant: only the recipient writes its mark, but every ant reads the marks of
    /// messages it sent. A finished or withdrawn step is no longer waiting.
    pub(super) async fn waiting_step(&self, call: &PendingCall) -> Option<WaitingStep> {
        let key = ants_proto::message_mark_key(&call.to, &call.message);
        let running = match self.inner.attempts.get(&key).await {
            Ok(None) => Some(false),
            Ok(Some(bytes)) => match serde_json::from_slice::<MessageMark>(&bytes) {
                Ok(MessageMark::Started { .. }) => Some(true),
                Ok(MessageMark::Retrying { .. }) => Some(false),
                Ok(MessageMark::Finished { .. } | MessageMark::Withdrawn { .. }) => return None,
                Err(e) => {
                    tracing::warn!(%key, error = %e, "reading a stopped step's mark");
                    None
                }
            },
            Err(e) => {
                tracing::warn!(%key, error = format!("{e:#}"), "reading a stopped step's mark");
                None
            }
        };
        Some(WaitingStep { to: call.to.clone(), message: call.message, thread: call.thread.clone(), running })
    }

    /// End every run not finished, stopped ones too, as failed with `why`, for a conductor retired, whose runs no
    /// daemon conducts any more: a parent before its children, which its end stops. Each end is stored and told as
    /// any other (`Trails::close`), its owner told `why` on the run's thread. Returns how many ended.
    pub async fn end_all(&self, why: &str) -> usize {
        let mut runs: Vec<TrailRun> = self.unfinished();
        runs.sort_by_key(|run| run.parent.is_some());
        let mut ended = 0;
        for run in runs.iter().map(|run| &run.run) {
            let ending = async {
                let Some(slot) = locked(&self.inner.runs).get(run).cloned() else { return Ok(false) };
                let _engine = slot.engine.lock().await;
                if slot.header().finished() {
                    return Ok(false);
                }
                self.end(&slot, RunState::Failed { error: why.to_owned(), limit: None, stopped: None })
                    .await
                    .map(|()| true)
            };
            match self.holding(run, true, Box::pin(ending)).await.expect("waited for") {
                Ok(true) => {
                    tracing::info!(%run, why, "trail run ended");
                    ended += 1;
                }
                Ok(false) => {}
                Err(e) => tracing::warn!(%run, error = format!("{e:#}"), "ending a trail run"),
            }
        }
        ended
    }

    /// Resume a stopped run, or one failed on a limit, under `limits` when given: from its stored records, with the
    /// steps it waited on sent anew and its child runs stopped or failed on a limit resumed. A run started answering a
    /// step resumes within what the step's grant leaves after the other runs answering it.
    pub async fn resume(&self, run: &RunId, by: &UserId, limits: Option<TrailLimits>) -> Result<(), String> {
        self.holding(run, true, Box::pin(self.resume_held(run, by, limits))).await.expect("waited for")
    }

    async fn resume_held(&self, run: &RunId, by: &UserId, limits: Option<TrailLimits>) -> Result<(), String> {
        let stored = |e: anyhow::Error| format!("reading the run: {e:#}");
        let held = locked(&self.inner.runs).get(run).cloned();
        if let Some(slot) = &held {
            // A pass in flight ends before the records are read again.
            drop(slot.engine.lock().await);
        }
        let header = self.inner.store.header(run).await.map_err(stored)?;
        let mut header = header.ok_or_else(|| format!("{} conducts no run {run}", self.inner.ant))?;
        if let Err(why) = header.state.resumable(&header.limits, limits.as_ref()) {
            return Err(match why {
                Unresumable::Broke(RunLimit::Session) => format!(
                    "run {run} failed on its session size limit, which this resume does not raise: restoring the \
                     same session and taking the same answers, it would fail the same way"
                ),
                Unresumable::Broke(limit) => format!(
                    "run {run} failed on its {limit} limit, which no resume raises: restoring the same session and \
                     taking the same answers, it would fail the same way"
                ),
                Unresumable::Failed(error) => format!("run {run} failed, not on a limit: {error}"),
                Unresumable::Done => format!("run {run} is done"),
                Unresumable::NotStopped => format!("run {run} is not stopped"),
            });
        }
        if let Some(limits) = limits {
            limits.check().map_err(|e| e.to_string())?;
            header.limits = limits;
        }
        let _answering = match header.spends_from.clone() {
            Some(from) => {
                let held = self.inner.answering.lock().await;
                header.limits = self.resume_answering(&header, &from, header.limits).await?;
                Some(held)
            }
            None => None,
        };
        header.state = RunState::Running;
        header.stopped_at = None;
        header.ended_at = None;
        header.rated_at = None;
        header.updated_at = Utc::now();
        // Its navigator is woken anew, the wake before the stop given up with its steps.
        if let Some(navigation) = header.navigation.as_mut() {
            navigation.since = header.updated_at;
            navigation.woken = false;
        }
        let slot = self.load(header, true).await.map_err(stored)?;
        if let Some(held) = held {
            for call in &held.book().pending {
                self.retire(run, call);
            }
        }
        let saved = async {
            self.save_session(&slot).await?;
            self.inner.store.list(run, true).await?;
            self.save_header(&slot).await?;
            self.save_ancestors(&slot.header()).await
        };
        saved.await.map_err(|e| format!("storing the run: {e:#}"))?;
        self.report_resumed(&slot.header(), by).await;
        locked(&self.inner.runs).insert(run.clone(), slot.clone());
        self.wake(run);
        tracing::info!(run = %run, by = %by, "trail run resumed");
        let (header, calls) = {
            let book = slot.book();
            (book.header.clone(), book.pending.clone())
        };
        self.resume_children(&header, &calls, by).await;
        Ok(())
    }
}

/// A leg to start: a run of `trail`'s script, entered at the waypoint `at`, else at its start.
pub(super) struct Leg {
    pub(super) trail: Option<TrailName>,
    /// Whether the trail is only this machine's ([`TrailLeg::local`]).
    pub(super) local: bool,
    pub(super) script: String,
    pub(super) at: Option<String>,
    pub(super) args: Value,
    /// The id of the leg's first call: past those of the run's legs before ([`TrailLeg::first_call`]).
    pub(super) first_call: u32,
}

impl Leg {
    /// The leg, checked to fit, as the run's route records it, its run, and its session as JSON. A leg at a freehand
    /// place has a run that never starts.
    pub(super) fn prepare(self, limits: &TrailLimits) -> Result<(TrailLeg, Run, String), String> {
        let Self { trail, local, script, at, args, first_call } = self;
        if script.len() > MAX_TRAIL_SCRIPT {
            return Err(format!("the script has {} bytes; a trail takes at most {MAX_TRAIL_SCRIPT}", script.len()));
        }
        let size = serde_json::to_vec(&args).map_or(usize::MAX, |args| args.len());
        if size > MAX_TRAIL_ARGS {
            return Err(format!("the arguments have {size} bytes of JSON; a run takes at most {MAX_TRAIL_ARGS}"));
        }
        // A freehand place's run never starts: the run's navigator works the place ([`super::navigation`]).
        let engine = Run::at_place(&script, at.as_deref(), args.clone(), engine_limits(limits))
            .map_err(|e| e.to_string())?
            .numbered_from(first_call);
        let session = serde_json::to_string(engine.state()).map_err(|e| e.to_string())?;
        let at = engine.state().entry().map(str::to_owned);
        let phases = &engine.state().meta().phases;
        let phases = phases.iter().take(MAX_TRAIL_PHASES).filter_map(|phase| step_phase(phase)).collect();
        let leg = TrailLeg {
            trail,
            local,
            at,
            phases,
            script,
            args,
            first_call,
            started_at: Utc::now(),
            steps: 0,
            via: Default::default(),
            outcome: None,
        };
        Ok((leg, engine, session))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ants_proto::{TrailFunction, Uuid};
    use ants_test_support::NatsServer;
    use serde_json::Value;

    use super::*;
    use crate::daemon::Cancels;
    use crate::people::humans::Registry;

    async fn setup() -> Option<(NatsServer, Trails, Cancels)> {
        let server = NatsServer::start()?;
        let ant = ants_test_support::user("lead");
        let (client, js) = crate::bus::connect(&server.url, None, None, &ant, "trail-stop").await.unwrap();
        for stream in [
            crate::hub::trails_config(),
            crate::hub::trail_runs_config(),
            crate::hub::trail_tips_config(),
            crate::hub::trail_ratings_config(),
        ] {
            js.create_stream(stream).await.unwrap();
        }
        let attempts = crate::bus::ensure_attempts(&js, None, &ant).await.unwrap();
        let notes = Arc::new(crate::stream::notes::JetStreamNotes::new(js.clone(), ant.clone()));
        let trails = Trails::new(super::super::Conducting {
            js,
            js_domain: None,
            client,
            ant: ant.clone(),
            worker: "ants".into(),
            trails_dir: None,
            humans: Registry::new(ants_test_support::human()),
            colony: Arc::new(|| Box::pin(async { Ok(Vec::new()) })),
            outbox: Arc::new(|_| Box::pin(async { Ok(()) })),
            attempts,
            workers: super::super::DEFAULT_WORKERS,
            notes,
            saves: super::super::SaveThrough::Bucket,
            pause: crate::pause::Pause::new(false),
        })
        .await
        .unwrap();
        let cancels = Cancels::default();
        trails.with_cancels(cancels.clone());
        Some((server, trails, cancels))
    }

    fn call(to: &UserId) -> PendingCall {
        PendingCall {
            call: 1,
            function: TrailFunction::Agent,
            args: Value::Null,
            to: to.clone(),
            thread: ThreadId::generate(),
            message: Uuid::now_v7(),
            sent_at: Utc::now(),
            sent: true,
            turn_budget: 1,
            retries: 0,
            asked: false,
            phase: None,
        }
    }

    #[tokio::test]
    async fn stopping_own_steps_withdraws_queued_turns_cancels_running_turns_and_keeps_the_calling_turn() {
        let Some((_server, trails, cancels)) = setup().await else { return };
        let by = ants_test_support::user("lead");
        let now = Utc::now();
        let header = ants_test_support::trail_run(&by, None, RunState::Running, now);
        let queued = call(&by);
        assert!(trails.stop_steps(&header, std::slice::from_ref(&queued), &by, None).await.is_empty());
        let mark = trails.inner.attempts.get(ants_proto::message_mark_key(&by, &queued.message)).await.unwrap();
        assert!(matches!(serde_json::from_slice(&mark.unwrap()).unwrap(), MessageMark::Withdrawn { .. }));

        let running = call(&by);
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let (_guard, mut state) = cancels.register(&running.thread, Some(running.message), Some(stop), None, None);
        assert!(trails.stop_steps(&header, std::slice::from_ref(&running), &by, None).await.is_empty());
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), stopped)
                .await
                .expect("running step cancelled")
                .unwrap(),
            "Cancelled by lead"
        );
        state.changed().await.unwrap();

        let current = call(&by);
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let (_guard, _state) = cancels.register(&current.thread, Some(current.message), Some(stop), None, None);
        assert!(
            trails.stop_steps(&header, std::slice::from_ref(&current), &by, Some(&current.thread)).await.is_empty()
        );
        assert!(matches!(stopped.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)));
        assert!(
            trails.inner.attempts.get(ants_proto::message_mark_key(&by, &current.message)).await.unwrap().is_none()
        );

        // The recipient marked it started between checking for a prompt and withdrawing it.
        let raced = call(&by);
        let marks = crate::delivery::attempts::Attempts::new(trails.inner.attempts.clone(), by.clone());
        let envelope = Envelope::on_thread(raced.thread.clone(), by.clone(), by.clone(), "step");
        let envelope = Envelope { id: raced.message, ..envelope };
        marks.take_up(&envelope, std::time::SystemTime::now()).await.unwrap();
        trails.stop_steps(&header, std::slice::from_ref(&raced), &by, None).await;
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let (_guard, _state) = cancels.register(&raced.thread, Some(raced.message), Some(stop), None, None);
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), stopped)
                .await
                .expect("racing step cancelled")
                .unwrap(),
            "Cancelled by lead"
        );
    }

    #[tokio::test]
    async fn external_steps_list_running_and_queued_and_leave_finished_or_withdrawn_steps_out() {
        let Some((_server, trails, _cancels)) = setup().await else { return };
        let by = ants_test_support::user("lead");
        let to = ants_test_support::user("dev");
        let human = ants_test_support::human();
        let header = ants_test_support::trail_run(&by, None, RunState::Running, Utc::now());
        let queued = call(&to);
        let running = call(&to);
        let finished = call(&to);
        let withdrawn = call(&to);
        let marks = crate::delivery::attempts::Attempts::new(trails.inner.attempts.clone(), to.clone());
        for (call, done) in [(&running, false), (&finished, true)] {
            let envelope = Envelope::on_thread(call.thread.clone(), by.clone(), to.clone(), "step");
            let envelope = Envelope { id: call.message, ..envelope };
            marks.take_up(&envelope, std::time::SystemTime::now()).await.unwrap();
            if done {
                marks.finish(&envelope).await;
            }
        }
        marks.withdraw(&withdrawn.message, &human, None).await.unwrap();
        let waiting =
            trails.stop_steps(&header, &[queued.clone(), running.clone(), finished, withdrawn], &by, None).await;
        assert_eq!(
            waiting,
            [
                WaitingStep {
                    to: to.clone(),
                    message: queued.message,
                    thread: queued.thread.clone(),
                    running: Some(false)
                },
                WaitingStep { to, message: running.message, thread: running.thread.clone(), running: Some(true) },
            ]
        );
        assert_eq!(waiting[0].command(), format!("ants withdraw dev {}", queued.message));
        assert_eq!(waiting[1].command(), format!("ants cancel dev {}", running.thread));
    }
}
