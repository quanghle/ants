//! Trails: whether a daemon here can start its `ants-node subprocess` worker, the runs of trails stuck: failed on a
//! limit, stopped, waiting on ants gone from the colony, or past its wall time; whether the trail map reads, with
//! the human marks left on places no saved trail has; and whether the colony's navigator, when its settings name one,
//! is an ant a daemon of the colony serves.

use std::fmt::Write as _;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use ants_daemon::config::Loaded;
use ants_proto::{
    ColonyEntry, Humans, PendingCall, Place, RunId, RunLimit, RunState, TRAIL_MAP_BUCKET, TRAIL_RUNS_BUCKET,
    TrailFunction, TrailLimits, TrailMap, TrailRun, UserId, subject, trail_places,
};
use ants_trail::{Limits, Request, Response, Worker};
use chrono::{DateTime, Utc};

use super::{Check, Connected, NETWORK_TIMEOUT, Setup};
use crate::service::{Service, Services, node_binary};
use crate::text::one_line;
use crate::text::{short, since};
use crate::trails::runs;

/// The most stuck runs listed, one check each.
pub(super) const MAX_LISTED: usize = 10;
/// How long past its wall time a run its conductor drives fails at most: a pass computing may hold it.
const OVERDUE_GRACE: Duration = Duration::from_mins(5);

/// The `ants-node` a daemon here starts as its trail worker: the one the daemon service installed under `home` runs,
/// that of the `colony` named where the machine serves several ([`Services::colony`]), else this node, or the node
/// beside this service (or in the other install locations) when no daemon unit is installed.
pub fn trail_worker(home: Option<PathBuf>, colony: Option<&str>) -> Option<PathBuf> {
    let path = std::env::var_os("PATH");
    installed_worker(home.as_deref(), colony).or_else(|| {
        let exe = std::env::current_exe().ok()?;
        node_binary(&exe, path.as_deref(), home.as_deref()).ok()
    })
}

fn installed_worker(home: Option<&Path>, colony: Option<&str>) -> Option<PathBuf> {
    let unit = Services::under(home.map(Path::to_owned)).colony(colony).unit(Service::Daemon);
    unit.and_then(|unit| unit.args.into_iter().next()).map(PathBuf::from)
}

#[cfg(all(test, unix))]
pub(super) fn worker_for(
    home: Option<&Path>,
    colony: Option<&str>,
    exe: &Path,
    path: Option<&std::ffi::OsStr>,
) -> Option<PathBuf> {
    installed_worker(home, colony).or_else(|| node_binary(exe, path, home).ok())
}

/// A config without ants conducts no runs. With ants, a missing worker fails instead of silently skipping the check.
pub(super) async fn configured_worker(loaded: Option<&Loaded>, worker: Option<&Path>) -> Check {
    match (loaded, worker) {
        (None, _) => Check::skip("trail worker", "no config file read: no daemon here conducts runs"),
        (Some(loaded), _) if loaded.ants.is_empty() => {
            Check::skip("trail worker", "no ants served here: no daemon here conducts runs")
        }
        (Some(_), None) => Check::fail(
            "trail worker",
            "no ants-node executable found to start as the trail worker",
            vec!["install ants-node beside ants-server, in ~/.ants/bin or on PATH".to_owned()],
        ),
        (Some(_), Some(program)) => check_worker(program, ants_trail::GRACE).await,
    }
}

/// Whether `program` starts as `ants-node subprocess` with the empty environment a daemon gives it, and answers within
/// `deadline` (a daemon allows [`ants_trail::GRACE`]) a request it refuses before running anything: a run of no
/// script under a limit of 0 steps.
pub(super) async fn check_worker(program: &Path, deadline: Duration) -> Check {
    let check = "trail worker";
    let shown = program.display();
    let probe = Request::Start {
        script: String::new(),
        entry: None,
        args: serde_json::Value::Null,
        limits: Limits { steps: 0, ..Limits::default() },
        clock: 0,
        seed: 0,
        watcher: false,
    };
    let fix = || {
        vec![format!(
            "env -i {shown} subprocess < /dev/null shows the worker's own error (a working worker answers \
             {{\"refused\": ...}}); install ants-node again at {shown}"
        )]
    };
    let started = Instant::now();
    match Worker::new(program).call(&probe, deadline).await {
        Ok(Response::Refused { .. }) => Check::ok(
            check,
            format!(
                "`{shown} subprocess` starts with an empty environment and answers in {}ms",
                started.elapsed().as_millis()
            ),
        ),
        Ok(_) => Check::fail(
            check,
            format!("`{shown} subprocess` ran a request under a limit of 0 steps, which a worker refuses"),
            fix(),
        ),
        Err(e) => Check::fail(check, format!("`{shown} subprocess`: {e}"), fix()),
    }
}

/// The trail map ([`TRAIL_MAP_BUCKET`]) as the CLI's credentials read it, with the colony's saved trails ([`marks`]).
pub(super) async fn check_map(connected: Option<&Connected>, now: DateTime<Utc>) -> Vec<Check> {
    let Some(connected) = connected else { return vec![Check::skip(MAP, "the hub is not reached")] };
    if !connected.rights.may_publish(&format!("$JS.API.DIRECT.GET.{}", subject::kv_stream(TRAIL_MAP_BUCKET))) {
        return vec![Check::skip(MAP, "the credentials do not read the trail map")];
    }
    let read = async {
        let mut map = crate::trails::map::read(&connected.js, now).await?;
        let colony = crate::trails::saved::colony(&connected.js).await?;
        map.saved(colony.iter().map(|trail| trail.name.clone()));
        let places: Vec<Place> = colony
            .iter()
            .flat_map(|trail| trail_places(&trail.name, &trail.description, &trail.places))
            .map(|(place, _)| place)
            .collect();
        anyhow::Ok((map, places))
    };
    match tokio::time::timeout(NETWORK_TIMEOUT * 2, read).await {
        Ok(Ok((map, places))) => marks(&map, &places),
        Ok(Err(e)) => vec![Check::warn(MAP, format!("unread: {e:#}"), vec!["ants-server init".to_owned()])],
        Err(_) => vec![Check::warn(MAP, "not read within 10s", Vec::new())],
    }
}

/// The name of the check of the trail map.
const MAP: &str = "trail map";

/// What `map` holds, given `places`, the places of the colony's saved trails: how many edges, pinned, banned, of
/// trails removed ([`ants_proto::TrailMap::saved`]: no search offers them, and they fade) and places retired, and the
/// proposals of the ants' dreams; a warning for each pin or ban of an edge whose places no saved trail has, and each
/// place retired that no saved trail has, with the command lifting it.
pub(super) fn marks(map: &TrailMap, places: &[Place]) -> Vec<Check> {
    let edges = map.edges();
    let known = |place: &Place| places.contains(place);
    let mut found = Vec::new();
    for summary in edges.iter().filter(|summary| summary.pinned || summary.banned) {
        let edge = &summary.edge;
        let gone: Vec<String> =
            edge.from.iter().chain([&edge.to]).filter(|place| !known(place)).map(ToString::to_string).collect();
        if !gone.is_empty() {
            let mark = if summary.pinned { "pinned" } else { "banned" };
            found.push(Check::warn(
                MAP,
                format!("edge {edge} is {mark}, but no saved trail has {}", gone.join(" or ")),
                vec![format!("ants trail map unpin {}", edge.id())],
            ));
        }
    }
    for retired in map.retired().filter(|retired| !known(&retired.place)) {
        found.push(Check::warn(
            MAP,
            format!("place {} is retired, but no saved trail has it", retired.place),
            vec![format!("ants trail place restore {}", retired.place)],
        ));
    }
    if !found.is_empty() {
        return found;
    }
    let count = |n: usize, one: &str, many: &str| if n == 1 { format!("1 {one}") } else { format!("{n} {many}") };
    let mut detail = format!("reads: {}", count(edges.len(), "edge", "edges"));
    let pinned = edges.iter().filter(|summary| summary.pinned).count();
    let banned = edges.iter().filter(|summary| summary.banned).count();
    let removed = edges.iter().filter(|summary| summary.removed).count();
    for (n, what) in [(pinned, "pinned"), (banned, "banned"), (removed, "of removed trails, fading")] {
        if n > 0 {
            let _ = write!(detail, ", {n} {what}");
        }
    }
    let retired = map.retired().count();
    if retired > 0 {
        let _ = write!(detail, ", {} retired", count(retired, "place", "places"));
    }
    let proposals: usize = map.proposals().map(|held| held.proposals.len()).sum();
    if proposals > 0 {
        let proposals = count(proposals, "proposal", "proposals");
        let _ = write!(detail, "; {proposals} of the ants' dreams, which `ants trail map` lists");
    }
    vec![Check::ok(MAP, detail)]
}

/// The colony's navigator as its settings name it, against the colony's entries and the bus's humans, as the CLI's
/// credentials read them ([`navigator`]).
pub(super) async fn check_navigator(connected: Option<&Connected>, setup: &Setup) -> Vec<Check> {
    let Some(connected) = connected else { return vec![Check::skip(NAVIGATOR, "the hub is not reached")] };
    let colony = match &connected.colony {
        Ok(colony) => colony,
        Err(why) => return vec![Check::skip(NAVIGATOR, why.clone())],
    };
    let read = crate::ants::colony::settings::read(&connected.js, setup.js_domain.as_ref());
    let settings = match tokio::time::timeout(NETWORK_TIMEOUT, read).await {
        Ok(Ok(settings)) => settings,
        Ok(Err(e)) => return vec![Check::skip(NAVIGATOR, format!("the colony's settings unread: {e:#}"))],
        Err(_) => return vec![Check::skip(NAVIGATOR, "the colony's settings not read within 5s")],
    };
    let Some(named) = settings.navigator else { return navigator(None, colony, None) };
    let humans = async {
        let kv = connected.js.get_key_value(ants_proto::HUMANS_BUCKET).await?;
        crate::people::humans::read_from(&kv).await
    };
    let humans = match tokio::time::timeout(NETWORK_TIMEOUT, humans).await {
        Ok(Ok(humans)) => Some(humans),
        Ok(Err(e)) => {
            tracing::debug!("not reading the humans for the colony's navigator: {e:#}");
            None
        }
        Err(_) => None,
    };
    navigator(Some(&named), colony, humans.as_ref())
}

/// The name of the check of the colony's navigator.
const NAVIGATOR: &str = "trail navigator";

/// What the colony's navigator, `named` by its settings, comes to given the entries of `colony` and the bus's
/// `humans`, when read: a warning when it is a human, or an ant no entry serves, as each run's conductor then
/// navigates its runs in its place, with the commands naming another or none; else who navigates.
pub(super) fn navigator(named: Option<&UserId>, colony: &[ColonyEntry], humans: Option<&Humans>) -> Vec<Check> {
    let Some(named) = named else {
        return vec![Check::ok(NAVIGATOR, "none set: each run's conductor navigates it")];
    };
    let fixes = |first: Option<String>| {
        first
            .into_iter()
            .chain(["ants colony set --navigator ANT".to_owned(), "ants colony set --navigator none".to_owned()])
            .collect()
    };
    if humans.is_some_and(|humans| humans.contains(named)) {
        let detail =
            format!("the colony's navigator {named} is a human: each run's conductor navigates its runs in its place");
        return vec![Check::warn(NAVIGATOR, detail, fixes(None))];
    }
    if !colony.iter().any(|entry| entry.ant == *named) {
        let detail = format!(
            "the colony's navigator {named} is served by no daemon of the colony: each run's conductor navigates its \
             runs in its place"
        );
        return vec![Check::warn(NAVIGATOR, detail, fixes(Some(format!("start the daemon serving {named}"))))];
    }
    vec![Check::ok(NAVIGATOR, format!("{named} navigates the colony's trail runs"))]
}

/// The runs of trails stuck ([`stuck`]), read with a human's credentials, which read every conductor's runs.
pub(super) async fn check_runs(connected: Option<&Connected>, now: DateTime<Utc>) -> Vec<Check> {
    let check = "trail runs";
    let Some(connected) = connected else { return vec![Check::skip(check, "the hub is not reached")] };
    if !connected.rights.may_publish(&format!("$JS.API.DIRECT.GET.{}", subject::kv_stream(TRAIL_RUNS_BUCKET))) {
        return vec![Check::skip(check, "checked with a human's credentials, which read every conductor's runs")];
    }
    let colony = match &connected.colony {
        Ok(colony) => colony,
        Err(why) => return vec![Check::skip(check, why.clone())],
    };
    let read = async {
        let listed = runs::list(&connected.js, None).await?;
        let mut pending = Vec::new();
        // Only a running run waits on ants: a waiting one waits on humans alone.
        for run in listed.iter().filter(|r| r.state == RunState::Running) {
            if let Some(session) = runs::session(&connected.js, run).await? {
                pending.push((run.run.clone(), session.pending));
            }
        }
        anyhow::Ok((listed, pending))
    };
    match tokio::time::timeout(NETWORK_TIMEOUT * 2, read).await {
        Ok(Ok((listed, pending))) => stuck(&listed, &pending, colony, now),
        Ok(Err(e)) => vec![Check::skip(check, format!("no runs read: {e:#}"))],
        Err(_) => vec![Check::skip(check, "no runs read within 10s")],
    }
}

/// The runs of `listed` stuck, one check each with the command moving it on, given the calls `pending` each running
/// run waits on and the ants of `colony`: a run stopped, or failed on its steps, turns or wall time, which `ants trail
/// resume` continues (raising that limit) while its wall time may still grow; a run waiting on steps sent to ants not
/// in the colony, which `ants trail stop` stops; a run running or waiting past its wall time, which its conductor's
/// daemon does not drive, which `ants trail stop` stops; and a run whose conductor is not in the colony, which no
/// command moves on until a daemon serves the conductor again. A child run shows stopped only while its running parent
/// waits on it, and never failed: one stopped along with its parent resumes with it, a failed one's error answered its
/// parent's call, which only its parent's resume runs again, and one whose parent ended or went on answers nothing once
/// resumed.
pub(super) fn stuck(
    listed: &[TrailRun],
    pending: &[(RunId, Vec<PendingCall>)],
    colony: &[ColonyEntry],
    now: DateTime<Utc>,
) -> Vec<Check> {
    let seen = Seen { pending, colony, now };
    let mut found: Vec<Check> = listed.iter().filter_map(|run| seen.stuck(run)).collect();
    if found.is_empty() {
        let unfinished = listed.iter().filter(|r| !r.finished()).count();
        let detail = match listed.len() {
            0 => "no runs of trails".to_owned(),
            n => format!("no run stuck: {n} kept, {unfinished} unfinished"),
        };
        return vec![Check::ok(CHECK, detail)];
    }
    if found.len() > MAX_LISTED {
        let more = found.len() - MAX_LISTED;
        found.truncate(MAX_LISTED);
        found.push(Check::warn(CHECK, format!("{more} more stuck"), vec!["ants trail runs".to_owned()]));
    }
    found
}

/// The name of the check of the runs of trails.
const CHECK: &str = "trail runs";

/// What tells whether a run is stuck: the calls each run waits on, the ants of the colony, and the time.
struct Seen<'a> {
    pending: &'a [(RunId, Vec<PendingCall>)],
    colony: &'a [ColonyEntry],
    now: DateTime<Utc>,
}

impl Seen<'_> {
    /// Whether `ant` is not in the colony.
    fn gone(&self, ant: &ants_proto::UserId) -> bool {
        !self.colony.iter().any(|entry| entry.ant == *ant)
    }

    /// Whether `run` is no child run, or its parent waits on it.
    fn awaited(&self, run: &TrailRun) -> bool {
        let Some(link) = &run.parent else { return true };
        let calls = self.pending.iter().find(|(id, _)| *id == link.run).map_or_default(|(_, calls)| &calls[..]);
        calls.iter().any(|call| call.call == link.call && call.child().as_ref() == Some(&run.run))
    }

    /// The warning of `run`, if it is stuck, as [`stuck`] tells.
    fn stuck(&self, run: &TrailRun) -> Option<Check> {
        let name = match run.first_trail() {
            Some(trail) => format!("run {} of trail {trail}", run.run),
            None => format!("run {} of an inline script", run.run),
        };
        let elapsed = since(run.started_at, self.now);
        let ago = |at: Option<DateTime<Utc>>| short(since(at.unwrap_or(run.updated_at), self.now));
        let (detail, fix) = match &run.state {
            RunState::Stopped { by } => {
                if !self.awaited(run) {
                    return None;
                }
                let wall = wall_past(&run.limits, elapsed)?;
                let detail = format!("{name}, conducted by {}, was stopped by {by} {} ago", run.conductor, ago(None));
                (detail, format!("ants trail resume {}{wall}", run.run))
            }
            RunState::Failed { .. } if run.parent.is_some() => return None,
            RunState::Failed { error, .. } => {
                let raise = raised(run, elapsed)?;
                let error = error.lines().rfind(|line| !line.trim().is_empty()).unwrap_or_default();
                let detail = format!(
                    "{name}, conducted by {}, failed {} ago: {}",
                    run.conductor,
                    ago(run.ended_at),
                    one_line(error, 160)
                );
                (detail, format!("ants trail resume {}{raise}", run.run))
            }
            RunState::Running | RunState::Waiting if self.gone(&run.conductor) => {
                let detail = format!(
                    "{name} waits on its conductor {}, which is not in the colony: no daemon conducts it",
                    run.conductor
                );
                let fixes = vec![
                    format!("start the daemon serving {}; `ants trail stop {}` needs it too", run.conductor, run.run),
                    format!(
                        "for a retired or revoked {0}: `ants-server auth revoke {0}` where the account key is ends its runs",
                        run.conductor
                    ),
                ];
                return Some(Check::warn(CHECK, detail, fixes));
            }
            RunState::Running | RunState::Waiting if elapsed > run.limits.wall_time() + OVERDUE_GRACE => {
                return Some(overdue(run, &name, elapsed));
            }
            RunState::Running => {
                let calls = self.pending.iter().find(|(id, _)| *id == run.run).map_or_default(|(_, calls)| &calls[..]);
                let mut away: Vec<&str> = calls
                    .iter()
                    .filter(|call| call.function == TrailFunction::Agent && self.gone(&call.to))
                    .map(|call| call.to.as_str())
                    .collect();
                away.sort_unstable();
                away.dedup();
                if away.is_empty() {
                    return None;
                }
                let detail = format!(
                    "{name}, conducted by {}, waits on steps sent to {}, not in the colony: no daemon serves them \
                     to answer",
                    run.conductor,
                    away.join(", ")
                );
                return Some(Check::warn(CHECK, detail, vec![format!("ants trail stop {}", run.run)]));
            }
            RunState::Waiting | RunState::Done { .. } => return None,
        };
        let fix = if self.gone(&run.conductor) {
            format!("{fix}, once a daemon serves {} again: it is not in the colony", run.conductor)
        } else {
            fix
        };
        Some(Check::warn(CHECK, detail, vec![fix]))
    }
}

/// The check of `run`, named `name`, running or waiting `elapsed` after its start, past its wall time: its conductor's
/// daemon, in the colony, does not drive it.
fn overdue(run: &TrailRun, name: &str, elapsed: Duration) -> Check {
    let wall = run.limits.wall_time();
    let state = run.state.name();
    let detail = format!(
        "{name}, conducted by {}, is still {state} {} past its wall time of {}: the conductor's daemon does not drive it",
        run.conductor,
        short(elapsed.saturating_sub(wall)),
        ants_proto::duration::format(wall)
    );
    let fix = format!(
        "ants trail stop {}, or restart the daemon serving {}, which continues it from its records",
        run.run, run.conductor
    );
    Check::warn("trail runs", detail, vec![fix])
}

/// The flags of `ants trail resume` raising the limit failed `run` broke, its steps, turns or wall time, to twice it
/// at most its maximum, with the wall time `run` needs `elapsed` after its start; None when it broke none of them,
/// that limit is at its maximum already, or no wall time reaches that far.
fn raised(run: &TrailRun, elapsed: Duration) -> Option<String> {
    let (limits, max) = (&run.limits, TrailLimits::MAX);
    let doubled = |value: u32, most: u32| (value < most).then(|| value.saturating_mul(2).min(most));
    let limit = run.state.failed_on()?;
    let flag = limit.raised_by()?;
    if limit == RunLimit::Wall {
        let wall = wall_needed(limits.wall_time(), elapsed)?;
        return Some(format!(" {flag} {}", ants_proto::duration::format(wall)));
    }
    let needed = wall_past(limits, elapsed)?;
    let raised = match limit {
        RunLimit::Turns => doubled(limits.turns, max.turns),
        _ => doubled(limits.steps, max.steps),
    };
    raised.map(|value| format!(" {flag} {value}{needed}"))
}

/// The `--wall` flag a run under `limits` needs to resume `elapsed` after its start: none while its wall time is
/// ahead; None when no wall time reaches that far.
fn wall_past(limits: &TrailLimits, elapsed: Duration) -> Option<String> {
    if elapsed < limits.wall_time() {
        return Some(String::new());
    }
    wall_needed(limits.wall_time(), elapsed).map(|wall| format!(" --wall {}", ants_proto::duration::format(wall)))
}

/// `wall` doubled until it reaches past `elapsed`, at most [`TrailLimits::MAX`]'s; None when that does not.
fn wall_needed(wall: Duration, elapsed: Duration) -> Option<Duration> {
    let most = TrailLimits::MAX.wall_time();
    let mut raised = wall.max(Duration::from_secs(1));
    while raised <= elapsed && raised < most {
        raised = (raised * 2).min(most);
    }
    (raised > elapsed).then_some(raised)
}
