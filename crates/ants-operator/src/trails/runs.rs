//! The runs of trails, as their conductors keep them in [`TRAIL_RUNS_BUCKET`]: a human reads every conductor's, by
//! batched direct gets.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::str::FromStr;

use ants_daemon::limits::caps::Spent;
use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::provider::Starter;
use ants_proto::{
    CallAnswer, GotoArgs, JournalEntry, LegVia, NavigationWait, PendingCall, QueuedCall, RatingOutcome, RunDetour,
    RunId, RunState, SESSIONS_BUCKET, TRAIL_RUNS_BUCKET, ThreadId, TrailFunction, TrailLeg, TrailName, TrailRating,
    TrailRun, TrailSession, TrailStepThread, UserId, Uuid, parse_trail_run_key, subject, trail_run_key,
    trail_session_key, trail_thread_steps_prefix,
};
use anyhow::{Result, bail};
use async_nats::jetstream;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;

use crate::buckets::latest_in;
use crate::text::ago;
use crate::text::{after_colon, one_line};

/// Most characters of a move's reason, or a detour's result, `ants trail show` shows in a line.
const MAX_SHOWN_REASON: usize = 200;

/// The runs `conductor` keeps, else those of every conductor, oldest first.
pub(crate) async fn list(js: &jetstream::Context, conductor: Option<&UserId>) -> Result<Vec<TrailRun>> {
    let filter = match conductor {
        Some(conductor) => subject::kv(TRAIL_RUNS_BUCKET, format_args!("{conductor}.*")),
        None => subject::kv(TRAIL_RUNS_BUCKET, "*.*"),
    };
    let mut runs = headers(js, &filter).await?;
    runs.sort_by(|a, b| (a.started_at, a.run.as_str()).cmp(&(b.started_at, b.run.as_str())));
    Ok(runs)
}

/// The runs' headers among the entries on `filter`, the conductors' indexes left out.
async fn headers(js: &jetstream::Context, filter: &str) -> Result<Vec<TrailRun>> {
    let found = latest_in(js, TRAIL_RUNS_BUCKET, filter).await?;
    Ok(found.iter().filter(|(key, _)| parse_trail_run_key(key).is_some()).filter_map(|(k, v)| parse(k, v)).collect())
}

pub(super) fn parse<T: serde::de::DeserializeOwned>(key: &str, payload: &[u8]) -> Option<T> {
    serde_json::from_slice(payload).inspect_err(|e| tracing::warn!(key, "skipping a malformed run entry: {e}")).ok()
}

/// The outcome each run's rating gave each trail ([`super::ratings::of_runs`]).
pub(crate) type Rated = HashMap<RunId, Vec<(TrailName, RatingOutcome)>>;

/// A run's header as `ants trail runs --json` lists it: without its legs' scripts, which `ants trail show RUN --json`
/// gives, and with the outcome its ratings gave each trail, `rated`, when it has any.
pub(crate) fn header_json(run: &TrailRun, rated: &Rated) -> Result<String> {
    let mut value = serde_json::to_value(run)?;
    if let Some(legs) = value.get_mut("route").and_then(Value::as_array_mut) {
        for leg in legs.iter_mut().filter_map(Value::as_object_mut) {
            leg.remove("script");
        }
    }
    if let Some(rated) = rated.get(&run.run)
        && let Some(object) = value.as_object_mut()
    {
        let ratings = rated.iter().map(|(trail, outcome)| serde_json::json!({"trail": trail, "outcome": outcome}));
        object.insert("ratings".to_owned(), Value::Array(ratings.collect()));
    }
    Ok(value.to_string())
}

/// A run as `ants trail show RUN` shows it: its header, the calls it waits on, its journal by call, and its child runs.
#[derive(Debug, Serialize)]
pub(crate) struct Detail {
    pub(super) run: TrailRun,
    pub(super) pending: Vec<PendingCall>,
    pub(super) queued: Vec<QueuedCall>,
    pub(super) journal: Vec<JournalEntry>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) children: Vec<TrailRun>,
    /// The conductor's ratings of the run, one per trail.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) ratings: Vec<TrailRating>,
    /// What its step threads spent; None when it cannot be read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) spend: Option<RunSpend>,
    /// Its wait on its navigator, with the route change put to it, while it goes on and waits on one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) navigation: Option<NavigationWait>,
}

/// What the threads of a run's steps spent, as the daemons of the ants on them keep it in [`SESSIONS_BUCKET`]
/// ([`crate::ants::spend`]): in all, whatever humans' messages there gave fresh allowances, and by ant, an ant a step's
/// ant asked on its thread included; and the ants its steps went to that counted nothing there, as one whose harness
/// reports no spend. A child run's steps count on its own record.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub(crate) struct RunSpend {
    #[serde(flatten)]
    pub(crate) total: Spent,
    /// The ants that spent anything, by name.
    pub(crate) by_ant: Vec<AntSpent>,
    /// The ants its agent() steps went to that counted no spend on their threads.
    pub(crate) uncounted: Vec<UserId>,
}

/// What one ant spent on a run's step threads.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct AntSpent {
    pub(crate) ant: UserId,
    #[serde(flatten)]
    pub(crate) spent: Spent,
}

/// The run's spend from what each ant spent on each of its step threads, `spent`, the ants its agent() steps went to
/// being `asked`.
pub(super) fn run_spend(spent: &HashMap<ThreadId, Vec<(UserId, Spent)>>, asked: &BTreeSet<UserId>) -> RunSpend {
    let mut by_ant: BTreeMap<UserId, Spent> = BTreeMap::new();
    for (ant, s) in spent.values().flatten() {
        *by_ant.entry(ant.clone()).or_default() += *s;
    }
    by_ant.retain(|_, s| s.tokens > 0 || s.cost > 0.0);
    let mut total = Spent::default();
    by_ant.values().for_each(|s| total += *s);
    let uncounted = asked.iter().filter(|ant| !by_ant.contains_key(*ant)).cloned().collect();
    let by_ant = by_ant.into_iter().map(|(ant, spent)| AntSpent { ant, spent }).collect();
    RunSpend { total, by_ant, uncounted }
}

/// What the step threads of `run`, which `journal` and `pending` tell the calls of, spent: the threads its conductor
/// recorded under the run's thread for it, each just before its step went out.
async fn spend_of(
    js: &jetstream::Context,
    run: &TrailRun,
    journal: &[JournalEntry],
    pending: &[PendingCall],
) -> Result<RunSpend> {
    let prefix = trail_thread_steps_prefix(&run.conductor, &run.thread);
    let filter = subject::kv(TRAIL_RUNS_BUCKET, format_args!("{prefix}*"));
    let function = |call: u32| {
        let answered = journal.iter().find(|e| e.call == call).map(|e| e.function);
        answered.or_else(|| pending.iter().find(|c| c.call == call).map(|c| c.function))
    };
    let (mut threads, mut asked) = (HashSet::new(), BTreeSet::new());
    for (key, value) in latest_in(js, TRAIL_RUNS_BUCKET, &filter).await? {
        let Some(step) = key.strip_prefix(&prefix).and_then(|step| step.parse::<ThreadId>().ok()) else { continue };
        let Some(marker) = parse::<TrailStepThread>(&key, &value).filter(|m| m.run == run.run) else { continue };
        // A step sent anew keeps its call: a marker of no call known is one of a human() step only to the owner.
        let to_ant = match function(marker.call) {
            Some(function) => function == TrailFunction::Agent,
            None => run.owner.as_ref() != Some(&marker.to),
        };
        if to_ant {
            asked.insert(marker.to);
        }
        threads.insert(step);
    }
    if threads.is_empty() {
        return Ok(RunSpend::default());
    }
    let kv = DirectKv::new(js, None, SESSIONS_BUCKET).await?;
    Ok(run_spend(&crate::ants::spend::in_all_on(js, &kv, &threads).await?, &asked))
}

/// The run `run`, of whichever conductor keeps it.
pub(crate) async fn find(js: &jetstream::Context, run: &RunId) -> Result<TrailRun> {
    let mut found = headers(js, &subject::kv(TRAIL_RUNS_BUCKET, format_args!("*.{run}"))).await?;
    match found.len() {
        0 => bail!("no run {run}: `ants trail runs` lists the runs kept"),
        1 => Ok(found.remove(0)),
        _ => {
            let conductors: Vec<&str> = found.iter().map(|r| r.conductor.as_str()).collect();
            bail!("run {run} is kept by several conductors: {}", conductors.join(", "))
        }
    }
}

/// A run as a human names it: by its id, or a unique start of one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Pick(String);

impl FromStr for Pick {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.to_ascii_lowercase();
        if s.is_empty() || s.len() > 36 || !s.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
            return Err("a run's id, or a unique start of one, is hex digits and '-'".to_owned());
        }
        Ok(Self(s))
    }
}

impl Pick {
    /// Whether the id `run` starts with this one.
    pub(crate) fn starts(&self, run: &RunId) -> bool {
        run.as_str().starts_with(&self.0)
    }
}

impl std::fmt::Display for Pick {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// The run `pick` names, of whichever conductor keeps it: the one of that id, else the one run whose id starts so.
pub(crate) async fn pick(js: &jetstream::Context, pick: &Pick) -> Result<TrailRun> {
    if Uuid::try_parse(&pick.0).is_ok() {
        return find(js, &pick.0.parse()?).await;
    }
    picked(list(js, None).await?, pick, "`ants trail runs` lists the runs kept")
}

/// The run of `conductor` that `pick` names: the one of that id, else its one run whose id starts so.
pub(crate) async fn pick_of(js: &jetstream::Context, conductor: &UserId, pick: &Pick) -> Result<TrailRun> {
    let listed = format!("`ants trail runs --ant {conductor}` lists its runs");
    picked(list(js, Some(conductor)).await?, pick, &listed)
}

/// The one run of `runs` whose id starts with `pick`; `listed` says where to find the runs when none does.
pub(super) fn picked(runs: Vec<TrailRun>, pick: &Pick, listed: &str) -> Result<TrailRun> {
    let mut found: Vec<TrailRun> = runs.into_iter().filter(|r| pick.starts(&r.run)).collect();
    match found.len() {
        0 => bail!("no run's id starts with {pick}: {listed}"),
        1 => Ok(found.remove(0)),
        n => {
            let ids: Vec<&str> = found.iter().take(5).map(|r| r.run.as_str()).collect();
            let more = if n > ids.len() { ", …" } else { "" };
            bail!("{n} runs' ids start with {pick} ({}{more}): give more of the id", ids.join(", "))
        }
    }
}

/// The run `run` with the calls it waits on (none once it ended, whatever its last session held), its journal and its
/// child runs.
pub(crate) async fn detail(js: &jetstream::Context, run: &RunId) -> Result<Detail> {
    let header = find(js, run).await?;
    let session = session(js, &header).await?;
    let calls = subject::kv(TRAIL_RUNS_BUCKET, format_args!("{}.call.*", trail_run_key(&header.conductor, run)));
    let mut journal: Vec<JournalEntry> =
        latest_in(js, TRAIL_RUNS_BUCKET, &calls).await?.iter().filter_map(|(k, v)| parse(k, v)).collect();
    journal.sort_by_key(|entry| entry.call);
    let (pending, queued, changes) =
        session.filter(|_| !header.finished()).map_or_default(|s| (s.pending, s.queued, s.changes));
    let navigation = NavigationWait::of(&header, &changes).filter(|_| !header.finished());
    let mut children = list(js, Some(&header.conductor)).await?;
    children.retain(|child| child.parent.as_ref().is_some_and(|parent| parent.run == *run));
    let ratings = super::ratings::of_run(js, &header.conductor, run).await.unwrap_or_else(|e| {
        tracing::warn!("not reading the run's ratings: {e:#}");
        Vec::new()
    });
    let spend = spend_of(js, &header, &journal, &pending)
        .await
        .inspect_err(|e| tracing::warn!("not reading what the run spent: {e:#}"))
        .ok();
    Ok(Detail { run: header, pending, queued, journal, children, ratings, spend, navigation })
}

/// The session the conductor of `run` keeps: the calls the run waits on and those queued. None before its first.
pub(crate) async fn session(js: &jetstream::Context, run: &TrailRun) -> Result<Option<TrailSession>> {
    let session = subject::kv(TRAIL_RUNS_BUCKET, trail_session_key(&run.conductor, &run.run));
    Ok(latest_in(js, TRAIL_RUNS_BUCKET, &session).await?.iter().find_map(|(k, v)| parse(k, v)))
}

fn local(at: DateTime<Utc>) -> String {
    at.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M").to_string()
}

/// The trail a run started, `inline` for a script given inline; its route once it went on by goto(), as in
/// `triage -> fix@patch`; `goal` for a run started for a goal that has no place yet.
fn trail(run: &TrailRun) -> String {
    if run.route.len() > 1 {
        return run.legs_text();
    }
    if run.route.is_empty() && run.goal.is_some() {
        return "goal".to_owned();
    }
    run.first_trail().map_or_else(|| "inline".to_owned(), ToString::to_string)
}

/// The runs in columns, with the outcome each one's ratings gave, `rated`.
pub(crate) fn table(runs: &[TrailRun], rated: &Rated, now: DateTime<Utc>) -> String {
    let header =
        ["RUN", "TRAIL", "CONDUCTOR", "OWNER", "STATE", "PHASE", "STEPS", "TURNS", "STARTED", "ENDED", "RATED"]
            .map(str::to_owned);
    let rows: Vec<[String; 11]> = std::iter::once(header)
        .chain(runs.iter().map(|r| {
            [
                r.run.to_string(),
                trail(r),
                r.conductor.to_string(),
                r.owner.as_ref().map_or_else(|| "-".to_owned(), ToString::to_string),
                state_cell(r),
                r.phase.as_deref().map_or_else(|| "-".to_owned(), |p| one_line(p, 30)),
                format!("{}/{}", r.steps, r.limits.steps),
                format!("{}/{}", r.turns, r.limits.turns),
                ago(r.started_at, now),
                r.ended_at.map_or_else(|| "-".to_owned(), |at| ago(at, now)),
                super::ratings::rated_cell(rated.get(&r.run)),
            ]
        }))
        .collect();
    crate::text::columns(&rows)
}

/// The state of `r` in a listing's column, with why it waits on its navigator while it goes on and does: `running
/// (fork)`.
fn state_cell(r: &TrailRun) -> String {
    match &r.navigation {
        Some(navigation) if !r.finished() => format!("{} ({})", r.state.name(), navigation.kind.as_str()),
        _ => r.state.name().to_owned(),
    }
}

/// What a call of `function` with `args` asks, in short: its label ([`TrailFunction::label`]), else its prompt or
/// questions.
pub(super) fn gist(function: TrailFunction, args: &Value) -> String {
    let text = function.label(args).unwrap_or_else(|| {
        ["prompt", "questions"]
            .iter()
            .find_map(|key| args.get(key))
            .map_or_else(|| args.to_string(), |value| value.as_str().map_or_else(|| value.to_string(), str::to_owned))
    });
    one_line(&text, 60)
}

/// Where a goto() call asks to go: its trail, else the run's own, at its waypoint, else the trail's start.
pub(super) fn destination(args: &Value) -> String {
    let GotoArgs { trail, at, .. } = GotoArgs::of(args).unwrap_or_default();
    let trail = trail.map_or_else(|| "the same trail".to_owned(), |t| format!("trail {t}"));
    let at = at.map_or_else(|| "its start".to_owned(), |at| format!("waypoint {at}"));
    one_line(&format!("{trail} at {at}"), 60)
}

/// Where `leg` entered its trail.
pub(super) fn entered(leg: &TrailLeg) -> String {
    let trail = leg.trail.as_ref().map_or_else(|| "the inline script".to_owned(), |t| format!("trail {t}"));
    match &leg.at {
        Some(at) => format!("{trail} at waypoint {at}"),
        None => format!("{trail} at its start"),
    }
}

/// Whom an agent call asks: the ant it names, else the capability, else the conductor itself.
fn whom(args: &Value) -> String {
    match (args.get("ant").and_then(Value::as_str), args.get("capability").and_then(Value::as_str)) {
        (Some(ant), _) => one_line(ant, 60),
        (None, Some(capability)) => format!("capability {}", one_line(capability, 60)),
        (None, None) => "-".to_owned(),
    }
}

/// Who started the run's thread.
fn starter(by: &Starter) -> String {
    match by {
        Starter::Human { user } => format!("human {user}"),
        Starter::Ant { user } => format!("ant {user}"),
        Starter::Webhook { user } => format!("webhook {user}, untrusted"),
        Starter::Review { user } => format!("ant {user}, asking a review, untrusted"),
        Starter::Provider { name } => format!("provider {name}"),
        Starter::Unknown => "someone of a kind not known, untrusted".to_owned(),
    }
}

/// A row per leg of a run's route, counted from 0: its trail, the waypoint it entered at, the move that led there
/// ([`via`]), when it started, the steps it sent, and the state it took after the first.
fn legs(route: &[TrailLeg]) -> Vec<[String; 7]> {
    route
        .iter()
        .enumerate()
        .map(|(at, leg)| {
            let input = if at == 0 { String::new() } else { format!("state {}", one_line(&leg.args.to_string(), 60)) };
            [
                at.to_string(),
                leg.trail.as_ref().map_or_else(|| "inline".to_owned(), ToString::to_string),
                leg.at.clone().unwrap_or_else(|| "start".to_owned()),
                via(&leg.via),
                format!("started {}", local(leg.started_at)),
                format!("steps {}", leg.steps),
                input,
            ]
        })
        .collect()
}

/// The move that led to a leg: its kind and who made it, the outcome of the place left, and its reason in a line of
/// at most [`MAX_SHOWN_REASON`] characters, as in `via switch by dev-a, outcome bug: flaky test, bisect first`.
fn via(via: &LegVia) -> String {
    let mut out = format!("via {} by {}", via.kind.as_str(), via.by);
    if let Some(outcome) = &via.outcome {
        let _ = write!(out, ", outcome {outcome}");
    }
    if let Some(reason) = &via.reason {
        let _ = write!(out, ": {}", one_line(reason, MAX_SHOWN_REASON));
    }
    out
}

/// A row per detour of a run: the leg and step it was taken answering, its trail, who took it and why, its run, and
/// what came of it.
fn detours(detours: &[RunDetour]) -> Vec<[String; 5]> {
    detours
        .iter()
        .map(|d| {
            let trail = d.trail.as_ref().map_or_else(|| "inline".to_owned(), ToString::to_string);
            let result = match (&d.result, d.nested) {
                (Some(result), _) => one_line(result, MAX_SHOWN_REASON),
                (None, true) => "its own run".to_owned(),
                (None, false) => "under way".to_owned(),
            };
            [
                format!("leg {} call {}", d.leg, d.call),
                trail,
                format!("by {}: {}", d.by, one_line(&d.reason, MAX_SHOWN_REASON)),
                format!("run {}", d.run),
                result,
            ]
        })
        .collect()
}

/// A row per child run: its id, its route, its state and the call it answers.
fn children(children: &[TrailRun]) -> Vec<[String; 4]> {
    children
        .iter()
        .map(|child| {
            let call = child.parent.as_ref().map_or_default(|parent| format!("call {}", parent.call));
            [child.run.to_string(), child.legs_text(), child.state.name().to_owned(), call]
        })
        .collect()
}

/// The route of the run `r`: in a line, then a row per leg, its detours and the return points it keeps.
fn route(r: &TrailRun) -> String {
    let mut out = format!("\nroute: {}\n", r.route_text());
    out.push_str(&indented(&crate::text::columns(&legs(&r.route))));
    if !r.detours.is_empty() {
        out.push_str("\ndetours:\n");
        out.push_str(&indented(&crate::text::columns(&detours(&r.detours))));
    }
    for point in r.returns.iter().rev() {
        let back = r.route.get(point.leg as usize).and_then(|leg| leg.trail.as_ref());
        let trail = back.map_or_else(|| "the inline script".to_owned(), |t| format!("trail {t}"));
        let _ = writeln!(
            out,
            "returns to {trail} at {} once its route ends, by {}: {}",
            point.at,
            point.by,
            one_line(&point.reason, MAX_SHOWN_REASON)
        );
    }
    out
}

/// How the run `r` stands, a line each: its state, its phase, and its wait on its navigator, `navigation`.
fn standing(r: &TrailRun, navigation: Option<&NavigationWait>, now: DateTime<Utc>) -> String {
    let mut out = match &r.state {
        RunState::Stopped { by } => format!("state: stopped by {by}\n"),
        RunState::Done { result } => format!("state: done, result: {}\n", one_line(&result.to_string(), usize::MAX)),
        RunState::Failed { error, limit: Some(limit), .. } => {
            format!("state: failed on its {limit} limit:{}\n", after_colon(error))
        }
        RunState::Failed { error, limit: None, .. } => format!("state: failed:{}\n", after_colon(error)),
        other => format!("state: {}\n", other.name()),
    };
    if let Some(phase) = &r.phase {
        let _ = writeln!(out, "phase: {}", one_line(phase, usize::MAX));
    }
    if let Some(wait) = navigation {
        let asked = ago(wait.navigation.since, now);
        let _ = writeln!(out, "navigation: {}", ants_client::trails::waits::line(wait, &asked));
    }
    out
}

/// The run's header, limits, route, child runs, pending and queued calls and journal.
pub(super) fn render(detail: &Detail, now: DateTime<Utc>) -> String {
    let Detail { run: r, pending, queued, journal, children: kids, ratings, spend, navigation } = detail;
    let mut out = match (&r.goal, r.first_trail()) {
        (Some(goal), _) => format!("run {} for the goal {goal:?}\n", r.run),
        (None, Some(trail)) => format!("run {} of trail {trail}\n", r.run),
        (None, None) => format!("run {} of an inline script\n", r.run),
    };
    let owner = r.owner.as_ref().map_or_else(|| "no owner".to_owned(), |o| format!("owner {o}"));
    let channel = r.origin.channel.as_ref().map_or_default(|c| format!(" in #{c}"));
    let _ = writeln!(
        out,
        "conductor {}, {owner}, on thread {} started by {}{channel}",
        r.conductor,
        r.thread,
        starter(&r.origin.by)
    );
    if let Some(parent) = &r.parent {
        let _ = writeln!(out, "child run answering call {} of run {}", parent.call, parent.run);
    }
    if let Some(from) = &r.spends_from {
        let _ = writeln!(
            out,
            "started answering call {} of run {} of {}, spending from that run's grant of {} steps and {} turns",
            from.call, from.run, from.conductor, from.bounds.steps, from.bounds.turns
        );
    }
    out.push_str(&standing(r, navigation.as_ref(), now));
    let _ =
        write!(out, "started {} ({}), updated {}", local(r.started_at), ago(r.started_at, now), ago(r.updated_at, now));
    if let Some(at) = r.ended_at {
        let _ = write!(out, ", ended {} ({})", local(at), ago(at, now));
    }
    out.push('\n');
    let l = &r.limits;
    let _ = writeln!(
        out,
        "limits: steps {} of {}, turns {} of {}, {} steps at once, wall time {}, compute {} between suspensions, \
         session {} KiB",
        r.steps,
        l.steps,
        r.turns,
        l.turns,
        l.concurrency,
        ants_proto::duration::format(l.wall_time()),
        ants_proto::duration::format(l.compute()),
        l.session_bytes / 1024
    );
    out.push_str(&spend.as_ref().map_or_default(spent));
    let args = r.route.first().map_or(&Value::Null, |leg| &leg.args);
    if !args.is_null() {
        let _ = writeln!(out, "args: {}", one_line(&args.to_string(), 200));
    }
    out.push_str(&route(r));
    if !kids.is_empty() {
        out.push_str("\nchild runs:\n");
        out.push_str(&indented(&crate::text::columns(&children(kids))));
    }
    if !pending.is_empty() {
        out.push_str("\npending calls:\n");
        let rows: Vec<[String; 6]> = pending
            .iter()
            .map(|c| {
                [
                    c.call.to_string(),
                    c.function.name().to_owned(),
                    waits_on(c),
                    format!("sent {}", ago(c.sent_at, now)),
                    format!("thread {}", c.thread),
                    gist(c.function, &c.args),
                ]
            })
            .collect();
        out.push_str(&indented(&crate::text::columns(&rows)));
    }
    if !queued.is_empty() {
        out.push_str("\nqueued calls:\n");
        let row = |c: &QueuedCall| [c.call.to_string(), c.function.name().to_owned(), gist(c.function, &c.args)];
        let rows: Vec<[String; 3]> = queued.iter().map(row).collect();
        out.push_str(&indented(&crate::text::columns(&rows)));
    }
    if !journal.is_empty() {
        out.push_str("\njournal:\n");
        out.push_str(&indented(&crate::text::columns(&answered(r, journal))));
    }
    if !ratings.is_empty() {
        out.push_str(&super::ratings::of_run_section(ratings, now));
    }
    out
}

/// What the pending call `call` waits on: its child run, else whom its step went to, and the human that one asked.
fn waits_on(call: &PendingCall) -> String {
    match call.child() {
        Some(child) => format!("run {child}"),
        None if call.asked => format!("to {}, waiting on a human it asked", call.to),
        None => format!("to {}", call.to),
    }
}

/// What a run's step threads spent, in all and by ant, and the ants of its steps that counted none.
fn spent(spend: &RunSpend) -> String {
    let RunSpend { total, by_ant, uncounted } = spend;
    let mut out = format!("spent on its step threads: {} tokens, cost {:.2}", total.tokens, total.cost);
    match &by_ant[..] {
        [] => {}
        [one] => {
            let _ = write!(out, ", all by {}", one.ant);
        }
        all => {
            let by: Vec<String> =
                all.iter().map(|a| format!("{} {} tokens, cost {:.2}", a.ant, a.spent.tokens, a.spent.cost)).collect();
            let _ = write!(out, " ({})", by.join("; "));
        }
    }
    out.push('\n');
    if !uncounted.is_empty() {
        let names: Vec<&str> = uncounted.iter().map(UserId::as_str).collect();
        let _ = writeln!(out, "counted no spend, as a harness reporting none: {}", names.join(", "));
    }
    out
}

/// A row per call of the journal of `run`: its function, whom it asked, what, and its answer.
fn answered(run: &TrailRun, journal: &[JournalEntry]) -> Vec<[String; 5]> {
    journal
        .iter()
        .map(|e| {
            let answer = match &e.answer {
                CallAnswer::Ok(value) => {
                    format!("ok: {}", one_line(&value.as_str().map_or_else(|| value.to_string(), str::to_owned), 40))
                }
                CallAnswer::Error(error) => format!("error: {}", one_line(error, 60)),
            };
            let whom = match e.function {
                TrailFunction::Agent => whom(&e.args),
                TrailFunction::Human => run.owner.as_ref().map_or_else(|| "-".to_owned(), ToString::to_string),
                TrailFunction::Trail
                | TrailFunction::Goto
                | TrailFunction::Fork
                | TrailFunction::Command
                | TrailFunction::ReadFile
                | TrailFunction::Bd
                | TrailFunction::Thread => run.conductor.to_string(),
            };
            let gist = if e.function == TrailFunction::Goto { destination(&e.args) } else { gist(e.function, &e.args) };
            [e.call.to_string(), e.function.name().to_owned(), whom, gist, answer]
        })
        .collect()
}

fn indented(text: &str) -> String {
    text.lines().map(|line| format!("  {line}\n")).collect()
}
