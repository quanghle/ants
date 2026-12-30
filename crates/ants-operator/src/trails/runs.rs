//! The runs of trails, as their conductors keep them in [`TRAIL_RUNS_BUCKET`]: a human reads every conductor's, by
//! batched direct gets.

pub(crate) use ants_tui::trails::runs::Pick;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;

use ants_daemon::limits::caps::Spent;
use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::{
    JournalEntry, NavigationWait, PendingCall, QueuedCall, RatingOutcome, RunId, SESSIONS_BUCKET, TRAIL_RUNS_BUCKET,
    ThreadId, TrailFunction, TrailName, TrailRating, TrailRun, TrailSession, TrailStepThread, UserId, Uuid,
    parse_trail_run_key, subject, trail_run_key, trail_session_key, trail_thread_steps_prefix,
};
use anyhow::{Result, bail};
use async_nats::jetstream;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;

use crate::buckets::latest_in;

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

/// The run `pick` names, of whichever conductor keeps it: the one of that id, else the one run whose id starts so.
pub(crate) async fn pick(js: &jetstream::Context, pick: &Pick) -> Result<TrailRun> {
    if Uuid::try_parse(pick.as_str()).is_ok() {
        return find(js, &pick.as_str().parse()?).await;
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

/// The runs in columns, with the outcome each one's ratings gave, `rated`.
pub(crate) fn table(runs: &[TrailRun], rated: &Rated, now: DateTime<Utc>) -> String {
    ants_tui::trails::runs::table_with(runs, now, Some(&|r| super::ratings::rated_cell(rated.get(&r.run))))
}

pub(super) use ants_tui::trails::runs::{destination, entered, gist};

/// The shared run detail, with the bus-only spend when available.
pub(super) fn render(detail: &Detail, now: DateTime<Utc>) -> String {
    let spend = detail.spend.as_ref().map(spent);
    ants_tui::trails::runs::render(
        ants_tui::trails::runs::Detail {
            run: &detail.run,
            pending: &detail.pending,
            queued: &detail.queued,
            journal: &detail.journal,
            children: &detail.children,
            ratings: &detail.ratings,
            navigation: detail.navigation.as_ref(),
            spend: spend.as_deref(),
        },
        now,
    )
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
