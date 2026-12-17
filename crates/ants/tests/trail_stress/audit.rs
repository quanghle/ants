//! The audit once every run ended, against what the bus holds: the runs' headers, their moves and credits on the map,
//! and what the world saw sent and taken; and the report of what was measured, held to the case's budgets.

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use ants_daemon::records::direct_kv::{DirectKv, Entry};
use ants_daemon::trail::Map;
use ants_proto::{
    CreditSource, MAP_CREDIT, MapEdge, MapMove, MapRecord, Mover, RunId, RunState, TRAIL_MAP_BUCKET, TRAIL_RUNS_BUCKET,
    TrailRun, UserId, leg_place, trail_run_key,
};
use chrono::Utc;
use serde_json::json;

use super::measure::{Latencies, ReadProbe};
use super::seed::{Seeded, place};
use super::world::{Navigation, Plan, Records, Scale};

/// What the case holds its measures to, at its scale.
#[derive(Debug)]
pub struct Budgets {
    /// The p99 latency of a navigator's wake, from the reply that made its run fork: a script pass, and the reads of
    /// the map, the first of which, on a conductor keeping none of it, reads the whole bucket.
    pub wake_p99: Duration,
    /// The p95 latency of `find_trails` from a place on a daemon keeping the map's records, at rest and under load
    /// together: a p99 of these hundred-odd samples is their slowest, one stall of a loaded runner, while a slower
    /// `find_trails` slows most of them.
    pub find_p95: Duration,
    /// The latency of the first read, of the whole bucket.
    pub cold_read: Duration,
    /// How much the test process's private memory may grow over its baseline, before the seeding: every conductor and
    /// the scout keeping the map's records, the throwaway server's clients and the test's own records.
    pub memory_growth_mb: f64,
}

impl Budgets {
    /// The budgets of a debug build at `scale`: a whole read of the bucket grows with its records, as does the memory
    /// each daemon reading it keeps.
    pub fn at(scale: Scale) -> Self {
        let records = u32::try_from(scale.records).unwrap();
        let readers = u32::try_from(scale.seats + 1).unwrap();
        Self {
            wake_p99: Duration::from_secs(2) + Duration::from_micros(75) * records,
            find_p95: Duration::from_millis(250),
            cold_read: Duration::from_secs(1) + Duration::from_micros(75) * records,
            memory_growth_mb: 48.0 + f64::from(records) * f64::from(readers) / 1024.0,
        }
    }
}

/// What the case found and measured.
pub struct Report {
    navigation: Navigation,
    scale: Scale,
    seeded: usize,
    map_messages: u64,
    map_bytes: u64,
    ran: Duration,
    read: ReadProbe,
    wake_latency: Latencies,
    autopilot_latency: Latencies,
    find_cold: Latencies,
    find_at_rest: Latencies,
    find_loaded: Latencies,
    queue_wait: Latencies,
    max_queue: usize,
    /// The test process's private memory in MB, before the seeding and at its peak.
    memory: Option<(f64, f64)>,
    counts: Vec<(&'static str, usize)>,
    problems: Vec<String>,
}

impl Report {
    pub fn print(&self, budgets: &Budgets) {
        let (navigation, scale) = (self.navigation, self.scale);
        println!(
            "trail_map: {navigation:?}: {} runs on {} conductors over {} seeded records ({} messages, {} KB in the \
             map's bucket at the end) in {:?}",
            scale.runs,
            scale.seats,
            self.seeded,
            self.map_messages,
            self.map_bytes / 1024,
            self.ran
        );
        let kept = self.read.kept_mb.map_or_else(|| "not measured".to_owned(), |mb| format!("{mb:.1} MB"));
        println!(
            "trail_map: one reader's map read: the whole bucket {:?}, then what was stored since {:?}; records kept {kept}",
            self.read.cold, self.read.warm
        );
        println!("trail_map: navigator wake, from the reply forking the run: {}", self.wake_latency.summary());
        println!(
            "trail_map: autopilot, from the reply forking the run to the next step: {}",
            self.autopilot_latency.summary()
        );
        println!("trail_map: find_trails from a place, the scout's first: {}", self.find_cold.summary());
        println!("trail_map: find_trails from a place, the map at rest: {}", self.find_at_rest.summary());
        println!("trail_map: find_trails from a place, under load: {}", self.find_loaded.summary());
        let mut warm = self.find_at_rest.clone();
        warm.extend(&self.find_loaded);
        println!("trail_map: find_trails from a place, at rest and under load: p95 {:?}", warm.percentile(95.0));
        if navigation == Navigation::Colony {
            println!(
                "trail_map: colony navigator queue: wait {}, at most {} wakes queued",
                self.queue_wait.summary(),
                self.max_queue
            );
        }
        match self.memory {
            Some((baseline, peak)) => println!(
                "trail_map: test process private memory: {baseline:.1} MB before the seeding, peak {peak:.1} MB \
                 (+{:.1} MB)",
                peak - baseline
            ),
            None => println!("trail_map: private memory not measured on this system"),
        }
        let counts: Vec<String> = self.counts.iter().map(|(what, n)| format!("{what} {n}")).collect();
        println!("trail_map: {}", counts.join(", "));
        println!("trail_map: {budgets:?}");
    }

    /// Fail on any problem the audit found, or a measure over its budget.
    pub fn hold(&self, budgets: &Budgets) {
        assert!(self.problems.is_empty(), "{} problems:\n{}", self.problems.len(), self.problems.join("\n"));
        let wake = self.wake_latency.percentile(99.0);
        assert!(wake <= budgets.wake_p99, "a navigator's wake took {wake:?} at p99, over its budget: {budgets:?}");
        let mut warm = self.find_at_rest.clone();
        warm.extend(&self.find_loaded);
        let find = warm.percentile(95.0);
        assert!(find <= budgets.find_p95, "find_trails took {find:?} at p95, over its budget: {budgets:?}");
        let cold = self.read.cold.max(self.find_cold.max());
        assert!(cold <= budgets.cold_read, "a whole read of the map took {cold:?}, over its budget: {budgets:?}");
        if let Some((baseline, peak)) = self.memory {
            assert!(
                peak - baseline <= budgets.memory_growth_mb,
                "private memory grew {:.1} MB, over its budget: {budgets:?}",
                peak - baseline
            );
        }
    }
}

/// The run `run` of `conductor`, as stored.
async fn header(runs: &DirectKv, conductor: &UserId, run: &RunId) -> Option<TrailRun> {
    let stored = runs.get(trail_run_key(conductor, run)).await.unwrap()?;
    Some(serde_json::from_slice(&stored).unwrap())
}

/// Whether each leg of `header` at a place has exactly one move on the map, the one its route tells, and no other leg
/// has one: what is wrong, and how many moves were put again.
async fn moves_hold(map: &DirectKv, header: &TrailRun) -> (Vec<String>, usize) {
    let run = &header.run;
    let entries = map.entries_after(&format!("{}.{run}.*", header.conductor), 0).await.unwrap();
    let mut stored: HashMap<String, Vec<Option<Vec<u8>>>> = HashMap::new();
    for entry in entries {
        if let Entry::Put { key, value, .. } = entry
            && !key.ends_with(&format!(".{MAP_CREDIT}"))
        {
            stored.entry(key).or_default().push(value);
        }
    }
    let mut problems = Vec::new();
    let again = stored.values().map(|puts| puts.len() - 1).sum();
    for leg in 0..header.route.len() {
        let Some(expected) = MapMove::of(header, leg) else { continue };
        let key = expected.key();
        match stored.remove(&key).and_then(|mut puts| puts.pop()).flatten() {
            Some(value) => match MapRecord::read(&key, &value) {
                Some(MapRecord::Move(taken)) if taken == expected => {}
                found => problems.push(format!("run {run} leg {leg}: the map holds {found:?}, not {expected:?}")),
            },
            None => {
                problems
                    .push(format!("run {run} leg {leg} at {:?}: no move on the map", leg_place(&header.route[leg])));
            }
        }
    }
    for key in stored.keys() {
        problems.push(format!("run {run}: a move {key} of no leg at a place"));
    }
    (problems, again)
}

#[expect(clippy::too_many_arguments, clippy::too_many_lines, reason = "one audit of one case")]
pub async fn audit(
    js: &async_nats::jetstream::Context,
    plans: &[Plan],
    conductors: &[UserId],
    navigation: Navigation,
    scale: Scale,
    seeded: &Seeded,
    records: Records,
    ran: Duration,
    read: ReadProbe,
    memory: Option<(f64, f64)>,
) -> Report {
    let mut problems = records.problems.clone();
    let runs = DirectKv::new(js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    let map_kv = DirectKv::whole(js, None, TRAIL_MAP_BUCKET).await.unwrap().past_relays();
    let reader = Map::new(js, None, ants_test_support::user("auditor")).await.unwrap();
    let folded = reader.read(Utc::now()).await.unwrap();
    let classify = place("triage@classify");
    let mut taken_from_classify: HashMap<MapEdge, u32> = HashMap::new();
    let (mut autopiloted, mut navigated, mut detoured, mut moves_again) = (0, 0, 0, 0);

    let mut steps_of: HashMap<&str, Vec<&super::world::StepRecord>> = HashMap::new();
    for step in records.steps.values() {
        steps_of.entry(step.issue.as_str()).or_default().push(step);
        if step.taken > 1 {
            problems.push(format!(
                "the reply to a step of {} ({:?}) was taken {} times",
                step.issue, step.verb, step.taken
            ));
        }
    }

    for (run, index) in &records.runs {
        let plan = &plans[*index];
        let issue = &plan.issue;
        let conductor = &conductors[plan.seat];
        let Some(header) = header(&runs, conductor, run).await else {
            problems.push(format!("{issue}: run {run} has no header"));
            continue;
        };
        let done = json!(format!("done {issue}"));
        if !matches!(&header.state, RunState::Done { result } if *result == done) {
            problems.push(format!("{issue}: run {run} ended {:?}, not done with {done}", header.state));
        }
        let ends = records.ends.get(run).map_or(0, BTreeSet::len);
        let invites = records.invites.get(run).map_or(0, BTreeSet::len);
        if (ends, invites) != (1, 1) {
            problems
                .push(format!("{issue}: run {run} told its end {ends} times and invited its rating {invites} times"));
        }

        let expected_navigator = match navigation {
            Navigation::Conductors => conductor.clone(),
            Navigation::Colony => ants_test_support::user("nav"),
        };
        let route: Vec<String> = header.route.iter().map(ants_proto::TrailLeg::entry).collect();
        let first_outcome = header.route.first().and_then(|leg| leg.outcome.as_deref());
        if route != ["triage@classify", plan.kind.target()] || first_outcome != Some(plan.kind.as_str()) {
            problems.push(format!("{issue}: run {run} took {route:?} after {first_outcome:?}"));
        } else {
            let edge = MapEdge {
                from: Some(classify.clone()),
                outcome: Some(plan.kind.as_str().to_owned()),
                to: place(plan.kind.target()),
            };
            *taken_from_classify.entry(edge).or_insert(0) += 1;
        }
        let wakes = records.wakes_of.get(run).map_or(0, Vec::len);
        let mover = header.route.get(1).map(|leg| leg.via.by.clone());
        if plan.autopiloted() {
            autopiloted += 1;
            if mover != Some(Mover::Autopilot) || wakes != 0 {
                problems.push(format!("{issue}: run {run} should be autopiloted: moved by {mover:?}, {wakes} wakes"));
            }
        } else {
            navigated += 1;
            let expected = 1 + plan.detours();
            if mover != Some(Mover::Ant { ant: expected_navigator.clone() }) || wakes != expected {
                problems.push(format!(
                    "{issue}: run {run} should wake {expected_navigator} {expected} times and move by it: moved by \
                     {mover:?}, {wakes} wakes"
                ));
            }
        }
        // A navigate delivered again, its first delivery taken before a kill, is refused: what the route and the
        // detours tell is what each wake's answer came to.
        if let Some(ids) = records.wakes_of.get(run) {
            for wake in ids.iter().filter(|_| navigation == Navigation::Conductors) {
                let results = records.navigated.get(wake).map_or(&[][..], Vec::as_slice);
                let taken = results.iter().filter(|result| result.is_ok()).count();
                if taken > 1 || results.is_empty() {
                    problems.push(format!("{issue}: the wake {wake} of run {run} was answered as {results:?}"));
                }
            }
        }
        if header.detours.len() != plan.detours() {
            problems.push(format!("{issue}: run {run} took {} detours, not {}", header.detours.len(), plan.detours()));
        }

        let (mut wrong, again) = moves_hold(&map_kv, &header).await;
        moves_again += again;
        problems.append(&mut wrong);
        for detour in &header.detours {
            detoured += 1;
            let Some(child) = self::header(&runs, conductor, &detour.run).await else {
                problems.push(format!("{issue}: the detour {} of run {run} has no header", detour.run));
                continue;
            };
            let probed = json!(format!("probed {issue}"));
            if !matches!(&child.state, RunState::Done { result } if *result == probed) {
                problems.push(format!("{issue}: the detour {} ended {:?}", detour.run, child.state));
            }
            let (mut wrong, again) = moves_hold(&map_kv, &child).await;
            moves_again += again;
            problems.append(&mut wrong);
        }

        let stored = Map::new(js, None, conductor.clone()).await.unwrap().own_credit(run).await.unwrap();
        let counted = folded.credit(conductor, run);
        for (what, credit) in [("stored", stored.as_ref()), ("folded", counted)] {
            if credit.is_none_or(|credit| (credit.source, credit.outcome) != (CreditSource::Task, plan.task_outcome()))
            {
                problems.push(format!("{issue}: the {what} credit of run {run} is {credit:?}, not its task's"));
            }
        }

        let steps = steps_of.get(issue.as_str()).map_or(&[][..], Vec::as_slice);
        let taken = steps.iter().filter(|step| step.taken == 1).count();
        if taken != 2 + plan.detours() {
            problems.push(format!("{issue}: {taken} replies taken, not {}", 2 + plan.detours()));
        }
        for refused in steps.iter().filter(|step| step.refused > 0 && step.taken == 0) {
            let answered = steps.iter().any(|step| step.verb == refused.verb && step.taken == 1);
            if !answered {
                problems.push(format!("{issue}: the reply to its {:?} step was lost", refused.verb));
            }
        }
    }
    if records.runs.len() != plans.len() {
        problems.push(format!("{} runs started of {}", records.runs.len(), plans.len()));
    }
    match navigation {
        Navigation::Conductors if !records.refusals.is_empty() => {
            problems.push(format!("navigates refused: {:?}", records.refusals));
        }
        Navigation::Colony if records.refusals.len() > records.notices_again as usize => problems.push(format!(
            "{} navigates refused, more than the {} notices delivered again: {:?}",
            records.refusals.len(),
            records.notices_again,
            records.refusals
        )),
        _ => {}
    }

    let mut expected = seeded.from_classify.clone();
    for (edge, runs) in taken_from_classify {
        *expected.entry(edge).or_insert(0) += runs;
    }
    let found: HashMap<MapEdge, u32> =
        folded.edges_from(Some(&classify), None).into_iter().filter(|e| e.runs > 0).map(|e| (e.edge, e.runs)).collect();
    if found != expected {
        problems.push(format!("the map folds the edges leaving triage@classify as {found:?}, not {expected:?}"));
    }

    let info = js
        .get_stream(ants_proto::subject::kv_stream(TRAIL_MAP_BUCKET))
        .await
        .unwrap()
        .info()
        .await
        .unwrap()
        .state
        .clone();
    let counts = vec![
        ("autopiloted", autopiloted),
        ("navigated", navigated),
        ("detours", detoured),
        ("kills", records.kills as usize),
        ("messages delivered again", records.delivered_again as usize),
        ("steps sent again under their id", records.steps_resent as usize),
        ("wakes sent again under their id", records.wakes_resent as usize),
        ("moves put again", moves_again),
        ("navigates refused", records.refusals.len()),
    ];
    Report {
        navigation,
        scale,
        seeded: seeded.records,
        map_messages: info.messages,
        map_bytes: info.bytes,
        ran,
        read,
        wake_latency: records.wake_latency,
        autopilot_latency: records.autopilot_latency,
        find_cold: records.find_cold,
        find_at_rest: records.find_at_rest,
        find_loaded: records.find_loaded,
        queue_wait: records.queue_wait,
        max_queue: records.max_queue,
        memory,
        counts,
        problems,
    }
}
