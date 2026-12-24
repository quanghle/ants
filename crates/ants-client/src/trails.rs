//! The trail runs reporting on a thread, with their steps, as a human's client shows them: read from the records their
//! conductors keep in [`ants_proto::TRAIL_RUNS_BUCKET`] ([`read_on`]), as status updates are never stored, and heard
//! live from those conductors' status updates ([`Trails::status`]), the two merged by [`Trails`]. A run started for a
//! step, a trail() call's child run or one its ant started answering it, reports on the step's thread, so the runs on
//! the threads of the steps under way are read with it.
//!
//! The reads name keys of the bucket alone: how they are made is the caller's, a function from a key filter to the
//! last entry of each key.
//!
//! The trail map, as a human's client lists it, is [`map`]; a run's wait on its navigator, as each surface tells it,
//! [`waits`].

pub mod map;
pub mod waits;

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

use ants_proto::{
    CallAnswer, JournalEntry, LegVia, NavigationWait, PendingCall, RunEnd, RunId, RunState, StatusEvent, StatusUpdate,
    StepStage, ThreadId, TrailParent, TrailRun, TrailRunIndex, TrailSession, TrailStepThread, UserId, leg_entry,
    step_phase, trail_run_key, trail_runs_index_key, trail_session_key, trail_step_key, trail_thread_steps_prefix,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// How many threads' runs and steps are kept, those heard of least recently dropped first.
const MAX_THREADS: usize = 64;
/// How many runs deep the runs started for the steps of a run are read and shown.
pub const MAX_NESTED: usize = 3;
/// How many of a run's moves are kept, the latest ([`Run::moves`]).
pub const MAX_MOVES: usize = 8;

/// A step of a trail run: the script's call `call`, labelled `label` and made in its phase `phase`, sent to `to` on its
/// own thread `thread`, at `stage` since.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Step {
    pub run: RunId,
    pub conductor: UserId,
    pub call: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    pub to: UserId,
    pub thread: ThreadId,
    pub stage: StepStage,
    /// When it started.
    pub at: DateTime<Utc>,
}

impl Step {
    /// Whether it waits for its answer.
    pub fn waits(&self) -> bool {
        matches!(self.stage, StepStage::Started | StepStage::Asked)
    }
}

/// A trail run reporting on a thread.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    pub run: RunId,
    pub conductor: UserId,
    /// Where it is on its route: its trail, `inline` for an inline script, with the waypoint it entered at
    /// ([`leg_entry`]).
    pub trail: String,
    /// The phases that trail's meta lists, once read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub phases: Vec<String>,
    /// The phase its script reported last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    /// The first call of the leg it is on: those before are of trails it left.
    pub first_call: u32,
    /// The run whose trail() call it answers, if it is a child run, as its record names it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<TrailParent>,
    /// How it ended, or stopped; none while it goes on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<RunEnd>,
    /// The phase of each of its calls waiting for room to go out, as last read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queued: Vec<Option<String>>,
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<DateTime<Utc>>,
    /// When its conductor last told of it, by its record or a status update.
    pub told_at: DateTime<Utc>,
    /// Its moves after its start, the latest last, at most [`MAX_MOVES`]: where each led and how ([`move_line`]), a
    /// detour an ant took answering one of its steps among them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub moves: Vec<String>,
    /// Its wait on its navigator, while it goes on and waits on one ([`waits`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waits: Option<NavigationWait>,
}

impl Run {
    fn of(header: &TrailRun, session: Option<&TrailSession>) -> Self {
        let leg = header.leg();
        let going = matches!(header.state, RunState::Running | RunState::Waiting);
        let changes = session.map_or(&[][..], |session| &session.changes[..]);
        Self {
            run: header.run.clone(),
            conductor: header.conductor.clone(),
            trail: leg_entry(leg.and_then(|leg| leg.trail.as_ref()), leg.and_then(|leg| leg.at.as_deref())),
            phases: leg.map_or_else(Vec::new, |leg| leg.phases.clone()),
            phase: header.phase.as_deref().and_then(step_phase),
            first_call: leg.map_or(0, |leg| leg.first_call),
            parent: header.parent.clone(),
            ended: match header.state {
                RunState::Running | RunState::Waiting => None,
                RunState::Stopped { .. } => Some(RunEnd::Stopped),
                RunState::Done { .. } => Some(RunEnd::Done),
                RunState::Failed { .. } => Some(RunEnd::Failed),
            },
            queued: session.map_or_else(Vec::new, |s| s.queued.iter().map(|call| call.phase.clone()).collect()),
            started_at: header.started_at,
            ended_at: header.ended_at,
            told_at: header.updated_at,
            moves: moves(header),
            waits: NavigationWait::of(header, changes).filter(|_| going),
        }
    }

    /// Take the move to `trail`, the leg it entered, keeping the latest [`MAX_MOVES`].
    fn moved(&mut self, trail: &str, via: Option<&LegVia>) {
        let Some(via) = via else { return };
        self.moves.push(move_line(trail, via));
        let over = self.moves.len().saturating_sub(MAX_MOVES);
        self.moves.drain(..over);
    }
}

/// A move to `entry`, a leg's trail and waypoint ([`leg_entry`]), and what it records ([`LegVia::label`]): `fix@patch
/// (bug: switch by dev-a: flaky test)`.
pub fn move_line(entry: &str, via: &LegVia) -> String {
    match via.label() {
        Some(label) => format!("→ {entry} ({label})"),
        None => format!("→ {entry}"),
    }
}

/// The moves of the run `header` records after its start, its detours each after the leg it was taken on, the
/// latest [`MAX_MOVES`].
fn moves(header: &TrailRun) -> Vec<String> {
    let mut moves = Vec::new();
    for (index, leg) in header.route.iter().enumerate() {
        if index > 0 {
            moves.push(move_line(&leg_entry(leg.trail.as_ref(), leg.at.as_deref()), &leg.via));
        }
        let taken = header.detours.iter().filter(|detour| detour.leg as usize == index);
        moves.extend(
            taken.map(|detour| format!("↷ {}", detour.aside().trim().trim_start_matches('(').trim_end_matches(')'))),
        );
    }
    let over = moves.len().saturating_sub(MAX_MOVES);
    moves.split_off(over)
}

/// Where a run stands at a phase ([`Phase`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reached {
    /// Its steps are answered, and the script reported another since.
    Passed,
    /// The script reported it last, or calls made in it are not answered yet.
    Current,
    ToCome,
}

/// A phase of the trail a run is on, with the steps made in it ([`Run::outline`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Phase<'a> {
    /// None for the steps made in no phase.
    pub name: Option<&'a str>,
    pub reached: Reached,
    /// By when each started, a call sent anew once.
    pub steps: Vec<&'a Step>,
    /// How many calls made in it wait for room to go out.
    pub queued: usize,
}

impl Run {
    /// The phases of the trail the run is on, each with those of `steps` made in it: the steps made in no phase first,
    /// then the phases its meta lists, then those it does not list, in the order they came.
    pub fn outline<'a>(&'a self, steps: &'a [Step]) -> Vec<Phase<'a>> {
        let own =
            |step: &&Step| step.run == self.run && step.conductor == self.conductor && step.call >= self.first_call;
        let own: Vec<&Step> = steps.iter().filter(own).collect();
        let latest =
            |step: &&Step| !own.iter().any(|s| s.call == step.call && (s.at, &s.thread) > (step.at, &step.thread));
        let steps: Vec<&Step> = own.iter().copied().filter(latest).collect();
        let listed = self.phases.iter().map(|phase| Some(phase.as_str()));
        let used = steps.iter().map(|step| step.phase.as_deref()).chain(self.queued.iter().map(Option::as_deref));
        let mut names: Vec<Option<&str>> = vec![None];
        for name in listed.chain(used).chain([self.phase.as_deref()]) {
            if !names.contains(&name) {
                names.push(name);
            }
        }
        let current = names.iter().position(|name| *name == self.phase.as_deref()).unwrap_or(0);
        let phases = names.into_iter().enumerate().map(|(at, name)| {
            let steps: Vec<&Step> = steps.iter().copied().filter(|step| step.phase.as_deref() == name).collect();
            let queued = self.queued.iter().filter(|phase| phase.as_deref() == name).count();
            let reached = if at == current || queued > 0 || steps.iter().any(|step| step.waits()) {
                Reached::Current
            } else if at < current || !steps.is_empty() {
                Reached::Passed
            } else {
                Reached::ToCome
            };
            Phase { name, reached, steps, queued }
        });
        phases.filter(|phase| phase.name.is_some() || phase.queued > 0 || !phase.steps.is_empty()).collect()
    }
}

/// The step a thread is the own thread of, as its conductor's records tell: a message claiming to be a step's tells
/// nothing here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepOf {
    pub run: RunId,
    pub conductor: UserId,
    /// The trail whose script made the call, as [`Run::trail`] names it.
    pub trail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// The thread the run reports on.
    pub thread: ThreadId,
}

impl StepOf {
    /// The step of `run` its call `call` made, labelled `label`.
    fn new(run: &TrailRun, call: u32, label: Option<String>) -> Self {
        let leg = run.route.iter().rev().find(|leg| leg.first_call <= call);
        Self {
            run: run.run.clone(),
            conductor: run.conductor.clone(),
            trail: leg_entry(leg.and_then(|leg| leg.trail.as_ref()), leg.and_then(|leg| leg.at.as_deref())),
            label,
            thread: run.thread.clone(),
        }
    }
}

/// The runs reporting on a thread, and their steps, by when each started.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OnThread {
    pub runs: Vec<Run>,
    pub steps: Vec<Step>,
    /// The step the thread is the own thread of, read for the thread shown alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_of: Option<StepOf>,
}

impl OnThread {
    /// Present this thread's runs and steps in the wire shape.
    pub fn into_api(self, thread: ThreadId) -> ants_proto::api::ThreadTrailRunsItem {
        ants_proto::api::ThreadTrailRunsItem {
            thread,
            runs: self.runs.into_iter().map(Into::into).collect(),
            steps: self.steps.into_iter().map(Into::into).collect(),
            step_of: self.step_of.map(Into::into),
        }
    }
}

impl From<Run> for ants_proto::api::ThreadTrailRun {
    fn from(run: Run) -> Self {
        Self {
            run: run.run,
            conductor: run.conductor,
            trail: run.trail,
            phases: run.phases,
            phase: run.phase,
            first_call: run.first_call,
            parent: run.parent,
            ended: run.ended,
            queued: run.queued,
            started_at: run.started_at,
            ended_at: run.ended_at,
            told_at: run.told_at,
            moves: run.moves,
            waits: run.waits,
        }
    }
}

impl From<Step> for ants_proto::api::ThreadTrailStep {
    fn from(step: Step) -> Self {
        Self {
            run: step.run,
            conductor: step.conductor,
            call: step.call,
            label: step.label,
            phase: step.phase,
            to: step.to,
            thread: step.thread,
            stage: step.stage,
            at: step.at,
        }
    }
}

impl From<StepOf> for ants_proto::api::ThreadTrailStepOf {
    fn from(step: StepOf) -> Self {
        Self { run: step.run, conductor: step.conductor, trail: step.trail, label: step.label, thread: step.thread }
    }
}

/// The last entry of a key of [`ants_proto::TRAIL_RUNS_BUCKET`], and when it was put.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Put {
    pub key: String,
    pub value: Vec<u8>,
    pub at: DateTime<Utc>,
}

/// A step's thread as its conductor recorded it, with when.
pub type Marked = (ThreadId, TrailStepThread, DateTime<Utc>);

/// What `conductors` keep of the runs they conduct reporting on `thread`, then on the threads of the steps of those
/// runs under way, [`MAX_NESTED`] runs deep: by thread, `thread` first, with the step it is the own thread of. `read`
/// reads the last entry of each key of the bucket matching a filter.
pub async fn read_on<E>(
    read: impl AsyncFn(String) -> Result<Vec<Put>, E>,
    conductors: &[UserId],
    thread: &ThreadId,
) -> Result<Vec<(ThreadId, OnThread)>, E> {
    let mut found: Vec<(ThreadId, OnThread)> = vec![(thread.clone(), OnThread::default())];
    let mut seen = HashSet::new();
    let mut left: VecDeque<_> = conductors.iter().map(|ant| (ant.clone(), thread.clone(), 1)).collect();
    while let Some((conductor, thread, depth)) = left.pop_front() {
        if !seen.insert((conductor.clone(), thread.clone())) {
            continue;
        }
        let on = conducted(&read, &conductor, &thread).await?;
        if depth < MAX_NESTED {
            let under_way = on.steps.iter().filter(|step| step.waits());
            left.extend(under_way.map(|step| (step.to.clone(), step.thread.clone(), depth + 1)));
        }
        match found.iter_mut().find(|(of, _)| *of == thread) {
            Some((_, had)) => {
                had.runs.extend(on.runs);
                had.steps.extend(on.steps);
            }
            None if on.runs.is_empty() && on.steps.is_empty() => {}
            None => found.push((thread, on)),
        }
    }
    found[0].1.step_of = step_of(&read, conductors, thread, &found[0].1.runs).await?;
    for (_, on) in &mut found {
        on.runs.sort_by_key(|run| run.started_at);
        on.steps.sort_by_key(|step| (step.at, step.call));
    }
    Ok(found)
}

/// The step of a run of one of `conductors` whose own thread `thread` is, `runs` reporting there: the step of an
/// agent() or human() call by its marker, that of a trail() call by the child run answering it.
async fn step_of<E>(
    read: &impl AsyncFn(String) -> Result<Vec<Put>, E>,
    conductors: &[UserId],
    thread: &ThreadId,
    runs: &[Run],
) -> Result<Option<StepOf>, E> {
    let child = runs.iter().find_map(|run| Some((&run.conductor, run.parent.as_ref()?)));
    if let Some((conductor, parent)) = child {
        let run: Option<TrailRun> = last(read, trail_run_key(conductor, &parent.run)).await?;
        return Ok(run.map(|run| StepOf::new(&run, parent.call, None)));
    }
    for conductor in conductors {
        let Some(marker) = last::<TrailStepThread, E>(read, trail_step_key(conductor, thread)).await? else { continue };
        let run: Option<TrailRun> = last(read, trail_run_key(conductor, &marker.run)).await?;
        if let Some(run) = run {
            return Ok(Some(StepOf::new(&run, marker.call, marker.label)));
        }
    }
    Ok(None)
}

/// The runs `conductor` conducts reporting on `thread`, with their steps: those whose steps it recorded under `thread`,
/// each just before the step went out ([`staged`]), and those it has not finished that sent none yet.
async fn conducted<E>(
    read: &impl AsyncFn(String) -> Result<Vec<Put>, E>,
    conductor: &UserId,
    thread: &ThreadId,
) -> Result<OnThread, E> {
    let prefix = trail_thread_steps_prefix(conductor, thread);
    let mut marked: Vec<Marked> = Vec::new();
    for put in read(format!("{prefix}*")).await? {
        let Some(step) = put.key.strip_prefix(&prefix).and_then(|step| step.parse().ok()) else { continue };
        if let Some(marker) = parse::<TrailStepThread>(&put).filter(|marker| marker.run_thread == *thread) {
            marked.push((step, marker, put.at));
        }
    }
    let stepped: BTreeSet<RunId> = marked.iter().map(|(_, marker, _)| marker.run.clone()).collect();
    let index: Option<TrailRunIndex> = last(read, trail_runs_index_key(conductor)).await?;
    let unfinished = index.into_iter().flat_map(|index| index.runs).filter(|run| !stepped.contains(run));
    let mut on = OnThread::default();
    for run in unfinished.chain(stepped.iter().cloned()) {
        let key = trail_run_key(conductor, &run);
        let header: Option<TrailRun> = last(read, key.clone()).await?;
        let header = header.filter(|header| header.thread == *thread);
        if header.is_none() && !stepped.contains(&run) {
            continue;
        }
        let going = header.as_ref().is_some_and(|h| matches!(h.state, RunState::Running | RunState::Waiting));
        let session: Option<TrailSession> =
            if going { last(read, trail_session_key(conductor, &run)).await? } else { None };
        if stepped.contains(&run) {
            let journal: Vec<JournalEntry> = read(format!("{key}.call.*")).await?.iter().filter_map(parse).collect();
            let pending = if going { session.as_ref().map(|s| &s.pending[..]) } else { Some(&[][..]) };
            let of_run = marked.iter().filter(|(_, marker, _)| marker.run == run).cloned().collect();
            on.steps.extend(staged(conductor, of_run, &journal, pending));
        }
        on.runs.extend(header.map(|header| Run::of(&header, session.as_ref())));
    }
    Ok(on)
}

/// The entry under `key`, unless there is none it reads as.
async fn last<T: serde::de::DeserializeOwned, E>(
    read: &impl AsyncFn(String) -> Result<Vec<Put>, E>,
    key: String,
) -> Result<Option<T>, E> {
    Ok(read(key).await?.iter().find_map(parse))
}

fn parse<T: serde::de::DeserializeOwned>(put: &Put) -> Option<T> {
    serde_json::from_slice(&put.value).ok()
}

/// The steps of a run its conductor `conductor` recorded the threads of, `marked`, at the stage its records tell:
/// answered or failed as `journal` has its call's answer; dropped for a call sent anew on a thread recorded since;
/// else started while the run waits on the call on that thread, as `pending`, the calls its session waits on, has it
/// (not known: started), asked once its recipient asked a human ([`PendingCall::asked`]), and dropped otherwise, as
/// for a run ended or stopped. Each is labelled as its marker is.
pub fn staged(
    conductor: &UserId,
    marked: Vec<Marked>,
    journal: &[JournalEntry],
    pending: Option<&[PendingCall]>,
) -> Vec<Step> {
    let latest = |call: u32| marked.iter().filter(|(_, m, _)| m.call == call).max_by_key(|(_, _, at)| *at);
    let steps = marked.iter().map(|(thread, marker, at)| {
        let answered = journal.iter().find(|e| e.call == marker.call);
        let waited = pending.map(|pending| pending.iter().find(|c| c.call == marker.call));
        let superseded = latest(marker.call).is_some_and(|(newest, ..)| newest != thread);
        let stage = match (answered, waited) {
            _ if superseded => StepStage::Dropped,
            (Some(entry), _) if matches!(entry.answer, CallAnswer::Error(_)) => StepStage::Failed,
            (Some(_), _) => StepStage::Answered,
            (None, None) => StepStage::Started,
            (None, Some(Some(call))) if call.thread == *thread && call.asked => StepStage::Asked,
            (None, Some(Some(call))) if call.thread == *thread => StepStage::Started,
            (None, Some(_)) => StepStage::Dropped,
        };
        Step {
            run: marker.run.clone(),
            conductor: conductor.clone(),
            call: marker.call,
            label: marker.label.clone(),
            phase: marker.phase.clone(),
            to: marker.to.clone(),
            thread: thread.clone(),
            stage,
            at: *at,
        }
    });
    steps.collect()
}

/// The runs and steps of each thread known, as read and as heard since.
#[derive(Debug, Default)]
pub struct Trails(HashMap<ThreadId, Known>);

#[derive(Debug)]
struct Known {
    /// When the thread's runs were last heard of or read.
    touched: DateTime<Utc>,
    /// How many status updates told of its runs.
    heard: u64,
    on: OnThread,
}

impl Trails {
    /// The steps of the runs reporting on `thread`, by when each started.
    pub fn steps(&self, thread: &ThreadId) -> &[Step] {
        self.0.get(thread).map_or(&[], |known| &known.on.steps)
    }

    /// The runs reporting on `thread`, by when each started.
    pub fn runs(&self, thread: &ThreadId) -> &[Run] {
        self.0.get(thread).map_or(&[], |known| &known.on.runs)
    }

    /// The step `thread` is the own thread of, once read.
    pub fn step_of(&self, thread: &ThreadId) -> Option<&StepOf> {
        self.0.get(thread)?.on.step_of.as_ref()
    }

    /// How many status updates told of the runs reporting on `thread`, and on the threads of their steps under way:
    /// once it grows, their records tell more than was read.
    pub fn heard(&self, thread: &ThreadId) -> u64 {
        let (mut seen, mut left, mut heard) = (HashSet::new(), vec![thread], 0);
        while let Some(thread) = left.pop() {
            if let Some(known) = self.0.get(thread).filter(|_| seen.insert(thread)) {
                heard += known.heard;
                left.extend(known.on.steps.iter().filter(|step| step.waits()).map(|step| &step.thread));
            }
        }
        heard
    }

    fn on(&mut self, thread: &ThreadId, at: DateTime<Utc>) -> &mut Known {
        if !self.0.contains_key(thread) && self.0.len() >= MAX_THREADS {
            let stalest = self.0.iter().min_by_key(|(_, known)| known.touched).map(|(t, _)| t.clone());
            stalest.map(|t| self.0.remove(&t));
        }
        let known =
            self.0.entry(thread.clone()).or_insert_with(|| Known { touched: at, heard: 0, on: OnThread::default() });
        known.touched = known.touched.max(at);
        known
    }

    /// Take a status update: one of a trail run starts a step or run of its thread, or changes how it stands.
    pub fn status(&mut self, event: &StatusEvent) {
        let Some(run) = progress_run(event) else { return };
        let known = self.on(&event.thread_id, event.at);
        known.heard += 1;
        let OnThread { runs, steps, .. } = &mut known.on;
        let mut had = runs.iter_mut().find(|had| had.run == *run && had.conductor == event.ant);
        if let Some(had) = &mut had {
            had.told_at = had.told_at.max(event.at);
        }
        match &event.update {
            StatusUpdate::Step { call, label, phase, to, step_thread, stage, .. } => {
                if let Some(had) = had.filter(|_| *stage == StepStage::Started) {
                    // A run that ended sends steps again once resumed.
                    (had.ended, had.ended_at) = (None, None);
                }
                if let Some(step) = steps.iter_mut().find(|s| s.thread == *step_thread) {
                    step.stage = *stage;
                    if label.is_some() {
                        step.label.clone_from(label);
                    }
                    if phase.is_some() {
                        step.phase.clone_from(phase);
                    }
                    return;
                }
                let step = Step {
                    run: run.clone(),
                    conductor: event.ant.clone(),
                    call: *call,
                    label: label.clone(),
                    phase: phase.clone(),
                    to: to.clone(),
                    thread: step_thread.clone(),
                    stage: *stage,
                    at: event.at,
                };
                insert(steps, step);
            }
            StatusUpdate::Phase { phase, .. } => {
                if let Some(had) = had {
                    had.phase = Some(phase.clone());
                }
            }
            StatusUpdate::Leg { trail, waypoint, via, .. } => {
                let trail = leg_entry(trail.as_ref(), waypoint.as_deref());
                let next_call = steps.iter().filter(|s| s.run == *run).map(|s| s.call + 1).max().unwrap_or(0);
                match had {
                    Some(had) if had.trail == trail => {}
                    Some(had) => {
                        had.moved(&trail, via.as_ref());
                        (had.trail, had.phases, had.phase) = (trail, Vec::new(), None);
                        had.first_call = next_call;
                        had.queued.clear();
                    }
                    None => runs.push(Run {
                        moves: via.as_ref().map_or_default(|via| vec![move_line(&trail, via)]),
                        run: run.clone(),
                        conductor: event.ant.clone(),
                        trail,
                        phases: Vec::new(),
                        phase: None,
                        first_call: next_call,
                        parent: None,
                        ended: None,
                        queued: Vec::new(),
                        started_at: event.at,
                        ended_at: None,
                        told_at: event.at,
                        waits: None,
                    }),
                }
            }
            StatusUpdate::Navigation { navigation, .. } => {
                if let Some(had) = had {
                    had.waits.clone_from(navigation);
                }
            }
            StatusUpdate::RunEnded { state, .. } => {
                if let Some(had) = had {
                    (had.ended, had.ended_at) = (Some(*state), Some(event.at));
                    had.queued.clear();
                    had.waits = None;
                }
            }
            _ => {}
        }
    }

    /// Take the runs and steps read of `thread` at `now`. Each step replaces the one on its thread, but for a stage
    /// heard further on, asked or ended, that the records, read before, do not have yet; each run the one known, but for
    /// what was heard of it since its record was stored.
    pub fn read(&mut self, thread: &ThreadId, read: OnThread, now: DateTime<Utc>) {
        let OnThread { runs, steps, step_of } = &mut self.on(thread, now).on;
        *step_of = read.step_of.or_else(|| step_of.take());
        for step in read.steps {
            let Some(had) = steps.iter_mut().find(|s| s.thread == step.thread) else {
                insert(steps, step);
                continue;
            };
            let stage = if progress(step.stage) < progress(had.stage) { had.stage } else { step.stage };
            let label = step.label.clone().or_else(|| had.label.take());
            let phase = step.phase.clone().or_else(|| had.phase.take());
            *had = Step { stage, label, phase, at: had.at.min(step.at), ..step };
        }
        steps.sort_by_key(|s| (s.at, s.call));
        for run in read.runs {
            match runs.iter_mut().find(|had| had.run == run.run && had.conductor == run.conductor) {
                None => runs.push(run),
                Some(had) if had.told_at <= run.told_at => *had = run,
                Some(had) => {
                    (had.started_at, had.parent) = (run.started_at, run.parent);
                    if had.trail == run.trail {
                        (had.phases, had.first_call) = (run.phases, run.first_call);
                        had.phase = had.phase.take().or(run.phase);
                    }
                    if had.ended.is_none() {
                        had.queued = run.queued;
                    }
                }
            }
        }
        runs.sort_by_key(|run| run.started_at);
    }
}

/// The run a live status update tells progress of; unrelated ant status is never trail progress.
pub fn progress_run(event: &StatusEvent) -> Option<&RunId> {
    match &event.update {
        StatusUpdate::Step { run, .. }
        | StatusUpdate::Leg { run, .. }
        | StatusUpdate::Phase { run, .. }
        | StatusUpdate::Navigation { run, .. }
        | StatusUpdate::RunEnded { run, .. } => Some(run),
        _ => None,
    }
}

/// How far on a step at `stage` is: started, then asked, then ended.
fn progress(stage: StepStage) -> u8 {
    match stage {
        StepStage::Started => 0,
        StepStage::Asked => 1,
        StepStage::Answered | StepStage::Failed | StepStage::Dropped => 2,
    }
}

/// Keep `step` among `steps` by when it started.
fn insert(steps: &mut Vec<Step>, step: Step) {
    let at = steps.partition_point(|s| (s.at, s.call) <= (step.at, step.call));
    steps.insert(at, step);
}

#[cfg(test)]
mod tests;
