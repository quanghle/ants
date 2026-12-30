//! The trail runs an ant conducts ([`crate::trail`]): `run_trail` starts one on the current thread, its owner the run's,
//! and links it to the live task attempt working on that thread, if any, before answering, an attempt at a task of
//! untrusted origin making the run untrusted ([`Hub::run_origin`]); `trail_status` reads how one stands, or lists
//! those not ended; `stop_trail` stops one. An ant reaches only the runs it conducts, which its daemon keeps under its
//! own keys. An ant answering a trail step asks the step's run for a route change with `change_route`, and a run it
//! starts answering one is a detour of the step's run: both reach the step's conductor as a
//! [`NoticeKind::RouteChange`] notice on the step's thread ([`crate::trail`] holds and applies it).

use std::fmt::Write as _;
use std::time::Duration;

use ants_proto::provider::Origin;
use ants_proto::{
    ChangeKind, Envelope, NoticeKind, RouteChange, RunId, RunState, SpendsFrom, ThreadId, TrailFunction, TrailName,
    TrailRun, TrailSource, TrailSpent, WorkBranch, check_goal, move_reason,
};
use chrono::{DateTime, Utc};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, schemars, tool, tool_router};
use serde::Deserialize;
use serde_json::Value;

use super::Hub;
use super::messages::ask_wait;
use super::tasks::UntrustedAttempt;
use super::tools::{Tools, text};
use crate::sync::MutexExt as _;
use crate::trail::{AskedLimits, RunStatus, StartRun, Trails, rating_hint};

/// Most saved trails a run of a script points to ([`well_rated`]).
const WELL_RATED: usize = 3;
/// Most characters of a result `trail_status` shows.
const MAX_RESULT: usize = 4000;
/// Why the trail tools are refused when the ant conducts no runs.
const NO_TRAILS: &str = "this ant conducts no trails: the bus keeps no trail runs";
/// Why `change_route` is refused on a thread not answering a trail step.
const NOT_A_STEP: &str = "change_route is for an ant answering a trail step, on the step's thread while its turn \
                          runs: this thread answers none";

#[derive(Deserialize, schemars::JsonSchema)]
struct RunTrail {
    /// A saved trail's name; give it, `script` or `goal`.
    #[serde(default)]
    name: Option<String>,
    /// A trail script to run once, starting with its `meta` literal; give it, `name` or `goal`.
    #[serde(default)]
    script: Option<String>,
    /// What the run is for, one line of at most 300 characters, instead of `name` or `script`: the run starts at no
    /// place, and its navigator chooses the first among the places of the colony's saved trails, as the trail map
    /// ranks them for the goal.
    #[serde(default)]
    goal: Option<String>,
    /// The run's JSON input, the script's `args`.
    #[serde(default)]
    args: Value,
    /// Wait for the run's end and return its result or error; by default the call returns once the run starts.
    #[serde(default)]
    wait: bool,
    /// How long `wait` waits, such as `90s` or `10m`: default `5m`, at most `30m`.
    #[serde(default)]
    timeout: Option<String>,
    /// What the run may spend; each limit left out takes its default, and one over its maximum is refused.
    #[serde(default)]
    limits: Option<AskedLimits>,
    /// Why, at most 500 characters: required while answering a trail step, whose run shows the run on its route as a
    /// detour of this ant's with this reason.
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
struct ChangeRoute {
    /// `detour`: a run of the trail, after which the step's run goes on where it was, with this step's answer
    /// unchanged; `switch`: the step's run leaves its trail for this one, as a goto() would; `switch_and_return`: a
    /// switch, the run coming back to `return_at` of the trail it is on once the route it switched to ends.
    kind: ChangeKindArg,
    /// The saved trail to go to.
    trail: String,
    /// The waypoint to enter it at; its start without it.
    #[serde(default)]
    at: Option<String>,
    /// The JSON input of the trail at `at`; this step's answer without it.
    #[serde(default)]
    state: Option<Value>,
    /// For `switch_and_return`, the waypoint of the trail the step's run is on to come back to.
    #[serde(default)]
    return_at: Option<String>,
    /// Why, at most 500 characters: shown on the run's route.
    reason: String,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
enum ChangeKindArg {
    Detour,
    Switch,
    SwitchAndReturn,
}

impl From<ChangeKindArg> for ChangeKind {
    fn from(kind: ChangeKindArg) -> Self {
        match kind {
            ChangeKindArg::Detour => Self::Detour,
            ChangeKindArg::Switch => Self::Switch,
            ChangeKindArg::SwitchAndReturn => Self::SwitchAndReturn,
        }
    }
}

#[derive(Deserialize, schemars::JsonSchema)]
struct TrailStatus {
    /// The run's id, as `run_trail` returned it; without it, the runs this ant conducts that have not ended.
    #[serde(default)]
    run: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
struct StopTrail {
    /// The run's id, as `run_trail` returned it.
    run: String,
}

/// What `run_trail` teaches: how to call it, then how to write a trail.
fn description() -> String {
    format!(
        "Start a trail run conducted by this ant: a saved trail by `name`, a `goal` in a line, whose navigator (this \
         ant, or the colony's) chooses the run's first place among the saved trails' places as the trail map ranks \
         them, or a `script` of its own (refused on a \
         thread a webhook started or one an attempt at a task of untrusted origin works or worked on, where a saved trail runs \
         untrusted), with `args` as its JSON input and `limits` raising or lowering what it may spend \
         (`steps`, `at_once`, `turns`, `wall`, `explore`, `autopilot`). The run reports on the current thread and answers to the thread's \
         owner, who gets its end there. Returns the run id at once, or with `wait` the run's result or error (waiting \
         at most `timeout`). Starting a saved trail without `wait` hands work to it: it dispatches its steps, and steps \
         to the conductor itself wait for its current turn to end. If this thread holds a task, park the task with \
         `task_wait` (a `time` wait if no other wait applies); end the turn and let the trail drive the work; do not \
         edit or test the task in parallel; call `stop_trail` before taking over by hand. Started while answering a \
         trail step, the run spends from the step's run: its limits are \
         cut to what the step's grant leaves after the runs already started answering it, what it spends counts \
         against that run, and a trail on that run's route is \
         refused, as no trail calls itself. trail_status tells how a run stands and stop_trail stops one. Before writing a script, \
         find_trails finds the saved trails for the task; once a run ends, rate_trail rates it, as its end invites. \
         Once an inline script works and its steps will recur, save_trail saves it for every ant to run by name. Write \
         a trail for work \
         whose steps are known in code: fan-outs, pipelines, verification rounds, routes through saved trails. On \
         a trail-required task attempt, a run started and linked from its thread opens the development gate; it does \
         not hand work back from an active saved trail.\n\n{}",
        crate::trail::GUIDE
    )
}

/// What an asynchronous start of a saved trail tells its conductor before it starts other work.
const DISPATCHED: &str = " The run is dispatching its steps now: if this thread holds a task, park the task with \
                          `task_wait` (a `time` wait if no other wait applies); end the turn and let the trail drive \
                          the work; do not edit or test the task in parallel; call `stop_trail` before taking over \
                          by hand. Steps to the conductor wait for its current turn to end.";

/// What `run_trail`'s answer adds for a run started for a goal.
const NAVIGATED: &str =
    " It has no place yet: its navigator is woken on the thread to choose where it starts, and answers with navigate.";

/// What `run_trail` runs: exactly one of a saved trail's `name`, a `script` and a `goal`.
fn run_source(name: Option<String>, script: Option<String>, goal: Option<String>) -> Result<TrailSource, String> {
    Ok(match (name, script, goal) {
        (Some(name), None, None) => {
            TrailSource::Saved(name.trim().parse::<TrailName>().map_err(|e| format!("name {name:?}: {e}"))?)
        }
        (None, Some(script), None) => TrailSource::Script(script),
        (None, None, Some(goal)) => TrailSource::Goal(check_goal(&goal).map_err(|e| format!("goal: {e}"))?),
        _ => return Err("give exactly one of `name`, `script` and `goal`".to_owned()),
    })
}

async fn wait_for_run(
    held: Option<&crate::limits::held::Held>,
    thread: &ThreadId,
    ended: impl Future<Output = Option<TrailRun>>,
    wait: Duration,
    cancelled: impl Future<Output = ()>,
) -> Result<Option<TrailRun>, String> {
    let _held = held.map(|held| held.hold(thread));
    tokio::select! {
        biased;
        ended = ended => Ok(ended),
        () = tokio::time::sleep(wait) => Err(format!("It had not ended after {}.", ants_proto::duration::format(wait))),
        () = cancelled => Err("The wait was cancelled.".to_owned()),
    }
}

impl Hub {
    /// Start the run `args` asks for on `thread`, and wait for its end when they say so.
    async fn run_trail(
        &self,
        thread: &ThreadId,
        args: RunTrail,
        cancelled: impl Future<Output = ()>,
    ) -> Result<String, String> {
        let trails = self.trails.get().ok_or(NO_TRAILS)?;
        let trail = run_source(args.name, args.script, args.goal)?;
        let wait = if args.wait { Some(ask_wait(args.timeout.as_deref())?) } else { None };
        let limits = args.limits.unwrap_or_default().limits().map_err(|e| format!("limits: {e}"))?;
        let (current, task_attempt) = {
            let sessions = self.sessions.locked();
            let turn = sessions
                .turns
                .get(thread)
                .ok_or("no message is being handled on this thread; runs start only while one is")?;
            (turn.current.clone(), turn.attempt.clone())
        };
        let spends_from = spending(&current, &trail)?;
        let reason = move_reason(args.reason.as_deref()).map_err(|e| format!("reason: {e}"))?;
        if spends_from.is_some() && reason.is_none() {
            return Err("a run started answering a trail step takes a `reason`: why the step needs it, which the \
                        step's run shows on its route as a detour of this ant's"
                .to_owned());
        }
        let (origin, untrusted) = self.checked_run_origin(thread, &current, &trail).await?;
        let untrusted_task = untrusted.is_some();
        let untrusted = untrusted.unwrap_or_default();
        let (described, detour) = match &trail {
            TrailSource::Script(script) => (crate::trail::script_description(script), None),
            TrailSource::Saved(name) => (None, Some(name.clone())),
            TrailSource::Goal(_) => (None, None),
        };
        let navigated = if matches!(trail, TrailSource::Goal(_)) { NAVIGATED } else { "" };
        let spends = async |run: &RunId| {
            let Some(from) = &spends_from else { return String::new() };
            let limits = match trails.run(run).await {
                Ok(Some(header)) => format!("its limits are {}", header.limits),
                _ => "its limits are cut to the step's grant".to_owned(),
            };
            let told = self.tell_detour(&current, detour.clone(), run, reason.clone().unwrap_or_default()).await;
            format!(
                " It spends from run {} of {}, whose step this thread answers: {limits}, within what the step's grant \
                 leaves, and what it spends counts against that run.{told}",
                from.run, from.conductor
            )
        };
        let work_branch = match self.worktrees.get() {
            Some(worktrees) => worktrees.ahead(thread).await,
            None => None,
        };
        let start = StartRun {
            trail,
            args: args.args,
            owner: current.owner.clone(),
            origin,
            untrusted_task,
            thread: thread.clone(),
            limits,
            spends_from: spends_from.clone(),
            work_branch: work_branch.map(|branch| WorkBranch { name: branch.name, by: self.ant.clone() }),
        };
        let Some(wait) = wait else {
            let dispatched = if matches!(&start.trail, TrailSource::Saved(_)) { DISPATCHED } else { "" };
            let run = trails.start(start).await?;
            tracing::info!(%thread, %run, "trail run started from a tool call");
            let linked = self.link_trail_run(thread, task_attempt.as_deref(), &run).await;
            let spends = spends(&run).await;
            let started = format!(
                "Started run {run} on thread {thread}; its end goes to the thread's owner there, and invites this \
                 ant's rating of it.{navigated}{untrusted}{linked}{spends}{dispatched}"
            );
            return Ok(format!("{started}{}", well_rated(trails, described.as_deref()).await));
        };
        let mut waiting = trails.start_waited(start).await?;
        let run = waiting.run().clone();
        tracing::info!(%thread, %run, "trail run started from a tool call");
        let linked = self.link_trail_run(thread, task_attempt.as_deref(), &run).await;
        let spends = spends(&run).await;
        let started = format!(
            "Started run {run} on thread {thread}; its end goes to the thread's owner there.{navigated}{untrusted}\
             {linked}{spends}"
        );
        let suggested = well_rated(trails, described.as_deref()).await;
        let unended = |why: String| format!("{started} {why} Its end invites this ant's rating of it.{suggested}");
        let ended = match wait_for_run(self.held.get(), thread, waiting.ended(), wait, cancelled).await {
            Ok(ended) => ended,
            Err(why) => return Ok(unended(why)),
        };
        let Some(header) = ended else { return Ok(unended("Its end cannot be waited on.".to_owned())) };
        Ok(match &header.state {
            RunState::Done { result } => {
                let hint = trails.end_rating_hint(&header).await;
                format!("Run {run} is done.{linked} Result:\n{result}\n{hint}{suggested}")
            }
            RunState::Failed { error, .. } => {
                let hint = trails.end_rating_hint(&header).await;
                format!("Run {run} failed.{linked} Error: {error}\n{hint}{suggested}")
            }
            RunState::Stopped { by } => format!("Run {run} was stopped by {by}.{linked}{suggested}"),
            RunState::Running | RunState::Waiting => unended("It is still running.".to_owned()),
        })
    }

    /// Ask the conductor of the trail step `thread` answers for the route change `args` says, in a
    /// [`NoticeKind::RouteChange`] notice on the step's thread, which the conductor holds until the step is answered.
    async fn change_route(&self, thread: &ThreadId, args: ChangeRoute) -> Result<String, String> {
        let current = self.sessions.locked().current(thread).cloned().ok_or(NOT_A_STEP)?;
        let step = current.trail_step.as_deref().ok_or(NOT_A_STEP)?;
        let trail = args.trail.trim().parse::<TrailName>().map_err(|e| format!("trail {:?}: {e}", args.trail))?;
        let change = RouteChange {
            kind: args.kind.into(),
            trail: Some(trail),
            at: args.at.map(|at| at.trim().to_owned()).filter(|at| !at.is_empty()),
            state: args.state,
            return_at: args.return_at.map(|at| at.trim().to_owned()).filter(|at| !at.is_empty()),
            reason: move_reason(Some(&args.reason)).map_err(|e| format!("reason: {e}"))?.unwrap_or_default(),
            run: None,
        };
        change.check()?;
        if change.kind == ChangeKind::Detour
            && let Some(trail) = &change.trail
            && let Some(refused) = crate::trail::refused_on_route(trail, step, &step.bounds)
        {
            return Err(refused);
        }
        let place = change.place();
        let kind = change.kind.as_str();
        let text = format!("[ants] {} asks a {kind} to {place} once the step is answered: {}", self.ant, change.reason);
        let mut notice = current.step_notice(self.ant.clone(), NoticeKind::RouteChange, text);
        notice.route_change = Some(Box::new(change));
        self.check_fits(&notice)?;
        self.send(&notice).await?;
        tracing::info!(%thread, run = %step.run, kind, "route change asked");
        let then = match kind {
            "detour" => "runs the detour once this step is answered, then goes on with this step's answer unchanged",
            "switch" => "leaves its trail for that place once this step is answered",
            _ => {
                "leaves its trail for that place once this step is answered and comes back to return_at once that \
                  route ends"
            }
        };
        Ok(format!(
            "Asked run {} of {} for a {kind} to {place}. Its conductor holds the request and, as the trail's \
             route_changes allow, {then}; a refusal comes back on this thread. Answer the step as usual: a later \
             change_route on this step replaces this one.",
            step.run, current.from
        ))
    }

    /// Tell the conductor of the trail step `current` that run `run` of `trail`, started answering it for `reason`, is
    /// a detour of this ant's, which its run shows on its route: what the tool's answer then says.
    async fn tell_detour(&self, current: &Envelope, trail: Option<TrailName>, run: &RunId, reason: String) -> String {
        let change = RouteChange {
            kind: ChangeKind::Detour,
            trail,
            at: None,
            state: None,
            return_at: None,
            reason,
            run: Some(run.clone()),
        };
        let text = format!("[ants] {} started run {run} answering the step, a detour: {}", self.ant, change.reason);
        let mut notice = current.step_notice(self.ant.clone(), NoticeKind::RouteChange, text);
        notice.route_change = Some(Box::new(change));
        match self.send(&notice).await {
            Ok(()) => " The step's run shows it on its route as a detour of this ant's.".to_owned(),
            Err(e) => {
                tracing::warn!(%run, error = e, "telling a step's conductor of a detour");
                format!(" The step's run was not told of it as a detour: {e}.")
            }
        }
    }

    async fn checked_run_origin(
        &self,
        thread: &ThreadId,
        current: &Envelope,
        trail: &TrailSource,
    ) -> Result<(Origin, Option<String>), String> {
        let (origin, attempt) = self.run_origin(thread, current).await?;
        let Some(attempt) = attempt else { return Ok((origin, None)) };
        if matches!(trail, TrailSource::Script(_)) {
            return Err(format!(
                "{}: a run started from this thread runs only saved trails, as one from a webhook's thread does. \
                 find_trails finds the saved trails for the task and run_trail(name: …) runs one; when none serves, \
                 task(action: \"no_trail\", reason: …) records the reason before work",
                attempt.why
            ));
        }
        Ok((origin, Some(format!(" It runs untrusted, its steps narrowed as a webhook's thread is: {}.", attempt.why))))
    }

    /// The origin of a run started from `thread`, handling `current`: the thread's ([`Hub::thread_origin`]), unless
    /// the thread is trusted and an attempt at a task of untrusted origin works or worked there, whose origin it then takes
    /// ([`Hub::untrusted_attempt`]), returned too so that a refusal can say why. The writes of the task and team tools
    /// trust a thread as it does ([`Hub::writer_trust`]).
    pub(super) async fn run_origin(
        &self,
        thread: &ThreadId,
        current: &Envelope,
    ) -> Result<(Origin, Option<UntrustedAttempt>), String> {
        let origin = self.thread_origin(thread, current).await?;
        if !origin.trusted() {
            return Ok((origin, None));
        }
        Ok(match self.untrusted_attempt(thread).await {
            Some(attempt) => (attempt.origin.clone(), Some(attempt)),
            None => (origin, None),
        })
    }

    /// Whether the trail tools trust `thread`, handling `current`: whether a run started from it would be trusted
    /// ([`Hub::run_origin`]). Saving and removing trails, leaving and voting on tips and rating runs other than the
    /// thread's own are refused where it is not.
    pub(super) async fn trail_trusted(&self, thread: &ThreadId, current: &Envelope) -> Result<bool, String> {
        Ok(self.run_origin(thread, current).await?.0.trusted())
    }

    /// How run `run` stands, or without one the runs the ant conducts that have not ended.
    async fn trail_status(&self, run: Option<&str>) -> Result<String, String> {
        let trails = self.trails.get().ok_or(NO_TRAILS)?;
        let now = Utc::now();
        let Some(run) = run else { return Ok(listing(&trails.unfinished(), now)) };
        Ok(status_text(&trails.status(&run_id(run)?).await?, now))
    }

    /// Stop run `run` as its conductor, as a human's request to it does ([`Trails::stop`]).
    async fn stop_trail(&self, thread: &ThreadId, run: &str) -> Result<String, String> {
        let trails = self.trails.get().ok_or(NO_TRAILS)?;
        let run = run_id(run)?;
        let waiting = match trails.stop_on(&run, &self.ant, Some(thread)).await {
            Ok(waiting) => waiting,
            Err(error) => trails.still_waiting(&run).await.ok_or(error)?,
        };
        tracing::info!(%run, "trail run stopped from a tool call");
        let mut out = format!(
            "Stopped run {run}: it sends no further step, and the replies of the steps it waited on answer nothing, \
             until a human resumes it (`ants trail resume {run}`), which sends those steps anew."
        );
        if !waiting.is_empty() {
            let steps: Vec<String> = waiting
                .iter()
                .map(|step| {
                    let state = match step.running {
                        Some(true) => "running",
                        Some(false) => "queued",
                        None => "state unknown",
                    };
                    format!("{} message {} ({state}): {}", step.to, step.message, step.command())
                })
                .collect();
            let _ = write!(out, " Steps at other ants, which only a human ends: {}.", steps.join("; "));
        }
        Ok(out)
    }
}

/// The step a run started with `trail` on a thread handling `current` spends from, whose daemon cuts the run's limits
/// to what the grant leaves; refused for a trail on the step's route.
fn spending(current: &Envelope, trail: &TrailSource) -> Result<Option<SpendsFrom>, String> {
    let Some(step) = current.trail_step.as_deref() else { return Ok(None) };
    let bounds = &step.bounds;
    if let TrailSource::Saved(name) = trail
        && let Some(refused) = crate::trail::refused_on_route(name, step, bounds)
    {
        return Err(refused);
    }
    Ok(Some(SpendsFrom {
        conductor: current.from.clone(),
        run: step.run.clone(),
        call: step.call,
        bounds: bounds.clone(),
    }))
}

impl Hub {
    /// What `reply`, a message going out while a message `current` is handled, tells the runs started answering
    /// `current` spent in all: something only when `current` is a trail step the ant started runs answering and `reply`
    /// goes back to its conductor on the step's thread.
    pub(super) async fn trail_spent(&self, current: Option<&Envelope>, reply: &Envelope) -> Option<TrailSpent> {
        let (current, trails) = (current?, self.trails.get()?);
        let step = current.trail_step.as_deref()?;
        let answers = reply.thread_id == current.thread_id
            && reply.to == current.from
            && reply.trail_step.is_none()
            && reply.notice.is_none();
        if !answers {
            return None;
        }
        trails.spent_answering(&current.from, &current.thread_id, step).await
    }
}

impl super::Mcp {
    /// What `reply`, the final answer to `incoming`, tells the runs started answering it, a trail step, spent
    /// (`Hub::trail_spent`).
    pub async fn trail_spent(&self, incoming: &Envelope, reply: &Envelope) -> Option<TrailSpent> {
        self.hub.trail_spent(Some(incoming), reply).await
    }
}

fn run_id(run: &str) -> Result<RunId, String> {
    run.trim().parse().map_err(|e| format!("run {run:?}: {e}"))
}

fn state(header: &TrailRun) -> String {
    match &header.state {
        RunState::Waiting => "waiting on humans".to_owned(),
        RunState::Stopped { by } => format!("stopped by {by}"),
        RunState::Failed { error, limit: Some(limit), .. } => format!("failed on its {limit} limit: {error}"),
        RunState::Failed { error, limit: None, .. } => format!("failed: {error}"),
        other @ (RunState::Running | RunState::Done { .. }) => other.name().to_owned(),
    }
}

/// How long `header`'s run has run, stopped time included, to the second.
fn ran(header: &TrailRun, now: DateTime<Utc>) -> String {
    let ran = (header.ended_at.unwrap_or(now) - header.started_at).to_std().unwrap_or_default();
    ants_proto::duration::format(Duration::from_secs(ran.as_secs()))
}

/// What `trail_status` tells of one run: its state and phase, its wait on its navigator, what it spent of its limits,
/// the steps it waits on and its result.
fn status_text(status: &RunStatus, now: DateTime<Utc>) -> String {
    let RunStatus { header, waiting, queued, navigation } = status;
    let limits = &header.limits;
    let mut out = format!("{}: {}.", header.named(), state(header));
    if let Some(phase) = &header.phase {
        let _ = write!(out, " Phase: {phase}.");
    }
    if let Some(wait) = navigation.as_ref().filter(|_| !header.finished()) {
        let asked = match seconds_since(wait.navigation.since, now) {
            since if since == "0" => "just now".to_owned(),
            since => format!("{since} ago"),
        };
        let _ = write!(
            out,
            "\nIt {}; its navigator answers with navigate.",
            ants_client::trails::waits::line(wait, &asked)
        );
    }
    let _ = write!(
        out,
        "\nSpent {} of {} steps, {} of {} turns and {} of {} wall time; at most {} steps wait at once.",
        header.steps,
        limits.steps,
        header.turns,
        limits.turns,
        ran(header, now),
        ants_proto::duration::format(limits.wall_time()),
        limits.concurrency,
    );
    if !waiting.is_empty() {
        let steps: Vec<String> = waiting
            .iter()
            .map(|step| {
                let whom = if step.function == TrailFunction::Human { "human" } else { "ant" };
                match &step.label {
                    Some(label) => format!("call {} to {whom} {} ({label})", step.call, step.to),
                    None => format!("call {} to {whom} {}", step.call, step.to),
                }
            })
            .collect();
        let stopped = matches!(header.state, RunState::Stopped { .. });
        let what = if stopped { "To send anew on resuming" } else { "Waiting on" };
        let _ = write!(out, "\n{what}: {}.", steps.join(", "));
    }
    if *queued > 0 {
        let _ = write!(out, "\n{queued} more calls of the script wait for room to go out.");
    }
    let owner = header.owner.as_ref().map_or_else(|| "no one".to_owned(), ToString::to_string);
    let _ = write!(
        out,
        "\nStarted {} ago, reporting on thread {}, owned by {owner}.",
        ran_since(header, now),
        header.thread
    );
    if let Some(from) = &header.spends_from {
        let _ = write!(
            out,
            "\nStarted answering call {} of run {} of {}: it spends from that run, within the step's grant, and tells \
             that run what it spent with each reply to the step and as it ends or stops.",
            from.call, from.run, from.conductor
        );
    }
    if let RunState::Stopped { .. } = header.state {
        let _ = write!(out, "\nA human resumes it with `ants trail resume {}`.", header.run);
    }
    if let RunState::Done { result } = &header.state {
        let result = match result {
            serde_json::Value::String(text) => text.clone(),
            result => result.to_string(),
        };
        let shown: String = result.chars().take(MAX_RESULT).collect();
        let cut = if shown.len() < result.len() { "…" } else { "" };
        let _ = write!(out, "\nResult:\n{shown}{cut}");
    }
    if header.finished() {
        let _ = write!(out, "\n{}", rating_hint(header));
    }
    out
}

/// How long ago `header`'s run started, to the second.
fn ran_since(header: &TrailRun, now: DateTime<Utc>) -> String {
    seconds_since(header.started_at, now)
}

/// How long ago `at` was, to the second.
fn seconds_since(at: DateTime<Utc>, now: DateTime<Utc>) -> String {
    let since = (now - at).to_std().unwrap_or_default();
    ants_proto::duration::format(Duration::from_secs(since.as_secs()))
}

/// What `trail_status` tells of the runs not ended: a line each.
fn listing(runs: &[TrailRun], now: DateTime<Utc>) -> String {
    if runs.is_empty() {
        return "This ant conducts no run that has not ended.".to_owned();
    }
    let mut out = "Runs this ant conducts that have not ended:".to_owned();
    for header in runs {
        let _ = write!(
            out,
            "\n- {}: {}; {} of {} steps, {} of {} turns; started {} ago",
            header.named(),
            state(header),
            header.steps,
            header.limits.steps,
            header.turns,
            header.limits.turns,
            ran_since(header, now),
        );
        if let Some(navigation) = &header.navigation {
            let _ = write!(out, "; waits on its navigator {} ({})", navigation.navigator, navigation.kind.as_str());
        }
    }
    out
}

/// The line naming the saved trails with good records for tasks as `described`, a script's description, best effort:
/// nothing without a description, a trail matching it or one reading.
async fn well_rated(trails: &Trails, described: Option<&str>) -> String {
    let Some(described) = described else { return String::new() };
    let found = match trails.well_rated(described, WELL_RATED).await {
        Ok(found) => found,
        Err(e) => {
            tracing::warn!(error = e, "finding the saved trails with good records for a script");
            return String::new();
        }
    };
    if found.is_empty() {
        return String::new();
    }
    let named: Vec<String> = found.iter().map(|(trail, counts)| format!("{trail} ({counts})")).collect();
    format!("\nSaved trails with good records for such tasks: {}; run_trail(name: …) runs one.", named.join(", "))
}

#[tool_router(router = trails_router, vis = "pub(super)")]
impl Tools {
    #[tool(description = description())]
    async fn run_trail(
        &self,
        Parameters(args): Parameters<RunTrail>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(self.hub.run_trail(&thread, args, cx.ct.cancelled()).await))
    }

    #[tool(
        description = "Tell how a trail run this ant conducts stands: its state and phase, the steps and turns it spent \
                       of its limits and its wall time, the steps it waits on, its wait on its navigator (why, on \
                       whom, since when, whether woken), and its result or error once over. \
                       Without `run`, list the runs this ant conducts that have not ended. Runs of other conductors \
                       are not this ant's to read."
    )]
    async fn trail_status(
        &self,
        Parameters(args): Parameters<TrailStatus>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        self.thread(&cx)?;
        Ok(text(self.hub.trail_status(args.run.as_deref()).await))
    }

    #[tool(
        description = "Stop a trail run this ant conducts, by its id: it sends no further step and the replies of the \
                       steps it waited on answer nothing, while its wall time runs on. Only a human resumes it. Steps \
                       sent to this ant are ended, except the turn calling this tool; steps at other ants are listed \
                       as running or queued, with the command to end them. Runs of other conductors are not this ant's to stop."
    )]
    async fn stop_trail(
        &self,
        Parameters(args): Parameters<StopTrail>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(self.hub.stop_trail(&thread, &args.run).await))
    }

    #[tool(
        description = "While answering a trail step, ask its run to change route once the step is answered, giving \
                       a `reason` it shows on its route: `detour` runs saved trail `trail` (from waypoint `at`, with \
                       `state` as input) as the run's child, after which the run goes on with this step's answer \
                       unchanged and its next steps see the detour's result; `switch` leaves the run's trail for \
                       `trail` at `at`, with `state` or else this step's answer as input, as a goto() would; \
                       `switch_and_return` switches, then comes back to waypoint `return_at` of the trail it left \
                       once that route ends, with its result as input. The trail's meta `route_changes` decides: \
                       `off` refuses, `ask` puts the change to the run's navigator, `auto` applies. A route that \
                       revisits a trail is refused. Refusals come back on the step's thread. Answer the step as usual."
    )]
    async fn change_route(
        &self,
        Parameters(args): Parameters<ChangeRoute>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(self.hub.change_route(&thread, args).await))
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn waiting_for_a_run_releases_the_prompt_on_timeout_cancellation_and_completion() {
        let held = crate::limits::held::Held::default();
        let thread = ThreadId::generate();
        let watch = held.watch(&thread);
        let wait = Duration::from_secs(10);
        let ending = async {
            assert!(watch.is_held());
            None
        };
        assert!(wait_for_run(Some(&held), &thread, ending, wait, pending()).await.is_ok());
        assert!(!watch.is_held());
        let cancel = async {
            assert!(watch.is_held());
        };
        assert!(wait_for_run(Some(&held), &thread, pending(), wait, cancel).await.is_err());
        assert!(!watch.is_held());
        assert!(wait_for_run(Some(&held), &thread, pending(), wait, pending()).await.is_err());
        assert!(!watch.is_held());
    }
}
