//! Tests of the trail runs reporting on a thread and their steps: how their records tell them, what status updates
//! change since, and what is read for a thread, the runs started for its steps included.

use std::cell::RefCell;

use ants_proto::provider::{Origin, Starter};
use ants_proto::{
    ChangeKind, HeldChange, MoveKind, Mover, Navigation, NavigationKind, QueuedCall, RouteChange, RunDetour,
    TrailFunction, TrailLeg, TrailLimits, Uuid, trail_call_key, trail_thread_step_key,
};
use chrono::TimeDelta;
use futures::executor::block_on;
use serde_json::json;

use super::*;
use crate::p;

fn at(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_780_000_000 + secs, 0).unwrap()
}

fn on(steps: Vec<Step>) -> OnThread {
    OnThread { steps, ..OnThread::default() }
}

fn journal(call: u32, label: &str, answer: CallAnswer) -> JournalEntry {
    JournalEntry { call, function: TrailFunction::Agent, args: json!({"prompt": "do it", "label": label}), answer }
}

fn waited(call: u32, thread: &ThreadId) -> PendingCall {
    PendingCall {
        phase: None,
        call,
        function: TrailFunction::Agent,
        args: json!({"prompt": "review", "label": "review"}),
        to: p("dev-b"),
        thread: thread.clone(),
        message: Uuid::now_v7(),
        sent_at: Utc::now(),
        sent: true,
        turn_budget: 8,
        retries: 0,
        asked: false,
    }
}

#[test]
fn a_step_is_started_or_asked_until_answered_failed_or_dropped_as_the_records_tell() {
    let (run, run_thread) = (RunId::generate(), ThreadId::generate());
    let threads: Vec<ThreadId> = (0..5).map(|_| ThreadId::generate()).collect();
    let now = Utc::now();
    let labels = ["build", "test", "review", "review", ""];
    let marked: Vec<Marked> = [(0, 0), (1, 1), (2, 2), (2, 3), (3, 4)]
        .into_iter()
        .map(|(call, at)| {
            let label = (!labels[at].is_empty()).then(|| labels[at].to_owned());
            let marker = TrailStepThread {
                phase: None,
                run: run.clone(),
                call,
                to: p("dev-b"),
                run_thread: run_thread.clone(),
                label,
            };
            (threads[at].clone(), marker, now + TimeDelta::seconds(i64::try_from(at).unwrap()))
        })
        .collect();
    let answers =
        [journal(0, "build", CallAnswer::Ok(json!("built"))), journal(1, "test", CallAnswer::Error("no".into()))];
    let stages = |pending: Option<&[PendingCall]>| {
        let steps = staged(&p("lead"), marked.clone(), &answers, pending);
        steps.into_iter().map(|s| (s.call, s.label, s.stage)).collect::<Vec<_>>()
    };
    let label = |l: &str| Some(l.to_owned());
    let going = [waited(2, &threads[3])];
    assert_eq!(
        stages(Some(&going)),
        [
            (0, label("build"), StepStage::Answered),
            (1, label("test"), StepStage::Failed),
            (2, label("review"), StepStage::Dropped),
            (2, label("review"), StepStage::Started),
            (3, None, StepStage::Dropped),
        ],
        "a call sent anew drops its older thread, and one the run no longer waits on is dropped"
    );
    let asked = [PendingCall { asked: true, ..waited(2, &threads[3]) }];
    assert_eq!(stages(Some(&asked))[3], (2, label("review"), StepStage::Asked), "its ant asked a human");
    let ended = stages(Some(&[]));
    assert_eq!(ended[3], (2, label("review"), StepStage::Dropped), "an ended or stopped run waits on none");
    let unknown = stages(None);
    assert_eq!((unknown[3].2, unknown[4].2), (StepStage::Started, StepStage::Started), "a session not read");
}

#[test]
fn a_step_keeps_the_label_its_marker_carries_once_its_run_ended() {
    let (run, run_thread) = (RunId::generate(), ThreadId::generate());
    let (child, asked, older) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    let now = Utc::now();
    let mark = |call: u32, to: &str, label: Option<&str>| TrailStepThread {
        phase: None,
        run: run.clone(),
        call,
        to: p(to),
        run_thread: run_thread.clone(),
        label: label.map(str::to_owned),
    };
    let marked = vec![
        (child, mark(0, "lead", Some("trail echo")), now),
        (asked, mark(1, "dev-b", Some("review")), now + TimeDelta::seconds(1)),
        (older, mark(2, "dev-b", None), now + TimeDelta::seconds(2)),
    ];
    let echoed = JournalEntry {
        call: 0,
        function: TrailFunction::Trail,
        args: json!({"name": "echo", "args": {}}),
        answer: CallAnswer::Ok(json!("A")),
    };
    let child_failed = JournalEntry {
        call: 2,
        function: TrailFunction::Trail,
        args: json!({"name": "broken"}),
        answer: CallAnswer::Error("bad input".into()),
    };
    let steps = staged(&p("lead"), marked, &[echoed, child_failed], Some(&[]));
    let shown: Vec<_> = steps.iter().map(|s| (s.call, s.to.as_str(), s.label.as_deref(), s.stage)).collect();
    assert_eq!(
        shown,
        [
            (0, "lead", Some("trail echo"), StepStage::Answered),
            (1, "dev-b", Some("review"), StepStage::Dropped),
            (2, "dev-b", None, StepStage::Failed),
        ],
        "a trail() step reads back with its label and stage, an unanswered one of a stopped run keeps its label, and a \
         marker without one stays unlabelled"
    );
}

fn step(thread: &ThreadId, step_thread: &ThreadId, call: u32, stage: StepStage, secs: i64) -> StatusEvent {
    let update = StatusUpdate::Step {
        phase: None,
        run: "0198c4ab-0000-7000-8000-000000000000".parse().unwrap(),
        call,
        label: (stage == StepStage::Started).then(|| format!("review {call}")),
        to: p("dev-b"),
        step_thread: step_thread.clone(),
        stage,
    };
    StatusEvent { at: at(secs), ..StatusEvent::new(p("lead"), thread.clone(), update) }
}

#[test]
fn a_step_heard_starts_and_ends_on_its_own_thread_in_order_of_start() {
    let (thread, first, second) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    let mut steps = Trails::default();
    steps.status(&step(&thread, &second, 2, StepStage::Started, 5));
    steps.status(&step(&thread, &first, 1, StepStage::Started, 3));
    steps.status(&step(&thread, &first, 1, StepStage::Answered, 9));
    let shown: Vec<_> = steps.steps(&thread).iter().map(|s| (s.call, s.stage, s.label.as_deref(), s.at)).collect();
    assert_eq!(
        shown,
        [(1, StepStage::Answered, Some("review 1"), at(3)), (2, StepStage::Started, Some("review 2"), at(5))],
        "the label heard at the start stays"
    );
    assert_eq!(steps.steps(&thread)[0].conductor, p("lead"));
    assert!(steps.steps(&ThreadId::generate()).is_empty());
}

#[test]
fn steps_read_join_those_heard_and_never_take_back_an_end_heard() {
    let (thread, heard, older) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    let mut steps = Trails::default();
    steps.status(&step(&thread, &heard, 2, StepStage::Started, 6));
    steps.status(&step(&thread, &heard, 2, StepStage::Failed, 8));
    let run: RunId = "0198c4ab-0000-7000-8000-000000000000".parse().unwrap();
    let stored = |thread: &ThreadId, call, stage, secs| Step {
        run: run.clone(),
        conductor: p("lead"),
        call,
        label: None,
        phase: None,
        to: p("dev-b"),
        thread: thread.clone(),
        stage,
        at: at(secs),
    };
    let read = vec![stored(&older, 1, StepStage::Answered, 2), stored(&heard, 2, StepStage::Started, 5)];
    steps.read(&thread, on(read), at(10));
    let shown: Vec<_> = steps.steps(&thread).iter().map(|s| (s.call, s.stage, s.at)).collect();
    assert_eq!(shown, [(1, StepStage::Answered, at(2)), (2, StepStage::Failed, at(5))]);
    assert_eq!(steps.steps(&thread)[1].label.as_deref(), Some("review 2"), "the label heard stays");
    steps.read(&thread, on(vec![stored(&heard, 2, StepStage::Dropped, 5)]), at(11));
    assert_eq!(steps.steps(&thread)[1].stage, StepStage::Dropped, "an end read replaces another heard");
    steps.read(&thread, on(vec![stored(&heard, 2, StepStage::Asked, 5)]), at(12));
    assert_eq!(steps.steps(&thread)[1].stage, StepStage::Dropped, "nor does a human asked, read before, undo it");
}

#[test]
fn a_step_whose_ant_asked_a_human_waits_on_the_human_heard_or_read() {
    let (thread, heard, read) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    let mut steps = Trails::default();
    steps.status(&step(&thread, &heard, 1, StepStage::Started, 2));
    steps.status(&step(&thread, &heard, 1, StepStage::Asked, 4));
    let mut stored = Step { stage: StepStage::Started, ..steps.steps(&thread)[0].clone() };
    steps.read(&thread, on(vec![stored.clone()]), at(5));
    assert_eq!(steps.steps(&thread)[0].stage, StepStage::Asked, "the records read before the ask do not undo it");
    stored = Step { thread: read.clone(), call: 2, stage: StepStage::Asked, at: at(3), ..stored };
    steps.read(&thread, on(vec![stored]), at(6));
    assert_eq!(steps.steps(&thread)[1].stage, StepStage::Asked, "the records tell it too");
    steps.status(&step(&thread, &read, 2, StepStage::Answered, 7));
    assert_eq!(steps.steps(&thread)[1].stage, StepStage::Answered);
}

#[test]
fn only_so_many_threads_are_kept() {
    let mut steps = Trails::default();
    let first = ThreadId::generate();
    steps.status(&step(&first, &ThreadId::generate(), 1, StepStage::Started, 0));
    for n in 1..=MAX_THREADS {
        let secs = i64::try_from(n).unwrap();
        steps.status(&step(&ThreadId::generate(), &ThreadId::generate(), 1, StepStage::Started, secs));
    }
    assert!(steps.steps(&first).is_empty(), "the stalest went");
    assert_eq!(steps.0.len(), MAX_THREADS);
}

/// A run of `trail` that `conductor` conducts, on `thread` since `secs`, running and in phase `phase`.
fn header(conductor: &str, trail: &str, thread: &ThreadId, phase: Option<&str>, secs: i64) -> TrailRun {
    TrailRun {
        run: RunId::generate(),
        conductor: p(conductor),
        route: vec![TrailLeg {
            trail: Some(trail.parse().unwrap()),
            local: false,
            at: None,
            phases: vec!["plan".to_owned(), "check".to_owned()],
            script: "meta = {}".to_owned(),
            args: json!(null),
            first_call: 0,
            started_at: at(secs),
            steps: 0,
            via: Default::default(),
            outcome: None,
        }],
        owner: None,
        thread: thread.clone(),
        parent: None,
        spends_from: None,
        grants: Vec::new(),
        returns: Vec::new(),
        detours: Vec::new(),
        navigation: None,
        goal: None,
        explored: 0,
        origin: Origin { by: Starter::Human { user: p("alice") }, channel: None },
        untrusted_task: false,
        work_branch: None,
        limits: TrailLimits::default(),
        state: RunState::Running,
        phase: phase.map(str::to_owned),
        steps: 0,
        turns: 0,
        started_at: at(secs),
        updated_at: at(secs),
        ended_at: None,
        last_end_at: None,
        rated_at: None,
        stopped_at: None,
    }
}

/// The bucket's entries, read by filters of a key or of keys starting alike.
#[derive(Default)]
struct Bucket {
    puts: Vec<Put>,
    /// The filters read.
    read: RefCell<Vec<String>>,
}

impl Bucket {
    fn put(&mut self, key: String, value: &impl Serialize, secs: i64) {
        self.puts.push(Put { key, value: serde_json::to_vec(value).unwrap(), at: at(secs) });
    }

    /// Keep `run` with the calls it waits on, `pending`, each step's marker, and those waiting for room, `queued`.
    fn run(&mut self, run: &TrailRun, pending: Vec<PendingCall>, queued: Vec<QueuedCall>) {
        for call in &pending {
            let marker = TrailStepThread {
                run: run.run.clone(),
                call: call.call,
                to: call.to.clone(),
                run_thread: run.thread.clone(),
                label: None,
                phase: call.phase.clone(),
            };
            self.put(trail_thread_step_key(&run.conductor, &run.thread, &call.thread), &marker, 5);
        }
        self.put(run.key(), run, 5);
        let session = TrailSession {
            session: "opaque".to_owned(),
            dump: None,
            pending,
            queued,
            anew: Vec::new(),
            changes: Vec::new(),
        };
        self.put(trail_session_key(&run.conductor, &run.run), &session, 5);
    }

    fn read_on(&self, conductors: &[&str], thread: &ThreadId) -> Vec<(ThreadId, OnThread)> {
        let read = async |filter: String| {
            let matches = |key: &str| match filter.strip_suffix('*') {
                Some(prefix) => key.starts_with(prefix),
                None => key == filter,
            };
            let puts = self.puts.iter().filter(|put| matches(&put.key)).cloned().collect();
            self.read.borrow_mut().push(filter.clone());
            Ok::<_, String>(puts)
        };
        let conductors: Vec<UserId> = conductors.iter().map(|ant| p(ant)).collect();
        block_on(read_on(read, &conductors, thread)).unwrap()
    }
}

#[test]
fn a_thread_s_runs_are_read_with_their_phases_steps_and_queued_calls_one_with_no_step_yet_too() {
    let (thread, elsewhere, own) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    let review = header("lead", "review", &thread, Some("check"), 1);
    let fresh = header("dev-a", "fix-ci", &thread, None, 2);
    let mut done = header("lead", "old", &thread, None, 0);
    done.state = RunState::Done { result: json!("ok") };
    let other = header("dev-a", "other", &elsewhere, None, 3);
    let mut bucket = Bucket::default();
    let check = Some("check".to_owned());
    let queued = QueuedCall { call: 4, function: TrailFunction::Agent, args: json!({}), phase: check.clone() };
    bucket.run(&done, vec![waited(0, &ThreadId::generate())], Vec::new());
    bucket.run(&review, vec![PendingCall { phase: check.clone(), ..waited(2, &own) }], vec![queued]);
    bucket.run(&fresh, Vec::new(), Vec::new());
    bucket.run(&other, Vec::new(), Vec::new());
    let index = TrailRunIndex { runs: vec![fresh.run.clone(), other.run.clone()] };
    bucket.put(trail_runs_index_key(&p("dev-a")), &index, 5);

    let found = bucket.read_on(&["dev-a", "lead"], &thread);
    let [(of, on)] = &found[..] else { panic!("one thread: {found:?}") };
    assert_eq!(of, &thread);
    let runs: Vec<_> = on.runs.iter().map(|r| (r.trail.as_str(), r.conductor.as_str(), r.ended)).collect();
    assert_eq!(runs, [("old", "lead", Some(RunEnd::Done)), ("review", "lead", None), ("fix-ci", "dev-a", None)]);
    let run = &on.runs[1];
    assert_eq!((run.phases.join(" "), &run.phase), ("plan check".to_owned(), &check));
    assert_eq!(run.queued, std::slice::from_ref(&check));
    let steps: Vec<_> = on.steps.iter().map(|s| (&s.run, s.stage, &s.phase)).collect();
    assert_eq!(steps, [(&done.run, StepStage::Dropped, &None), (&review.run, StepStage::Started, &check)]);
}

#[test]
fn the_runs_started_for_steps_under_way_are_read_with_them_only_so_deep() {
    let threads: Vec<ThreadId> = (0..6).map(|_| ThreadId::generate()).collect();
    let mut bucket = Bucket::default();
    for (n, pair) in threads.windows(2).enumerate() {
        let run = header("dev-b", &format!("deep-{n}"), &pair[0], None, 1);
        bucket.run(&run, vec![waited(0, &pair[1])], Vec::new());
    }
    let found = bucket.read_on(&["dev-b"], &threads[0]);
    let trails: Vec<_> = found.iter().flat_map(|(_, on)| &on.runs).map(|r| r.trail.as_str()).collect();
    assert_eq!(trails, ["deep-0", "deep-1", "deep-2"]);
    assert!(found.iter().map(|(thread, _)| thread).eq(&threads[..3]), "each on its step's thread");

    // No conductor makes a run whose step's thread is its own.
    let mut bucket = Bucket::default();
    bucket.run(&header("dev-b", "round", &threads[0], None, 1), vec![waited(0, &threads[0])], Vec::new());
    assert_eq!(bucket.read_on(&["dev-b"], &threads[0]).len(), 1);
    assert_eq!(bucket.read.borrow().iter().filter(|filter| filter.contains(".on.")).count(), 1, "read once");
}

#[test]
fn a_run_stopped_and_resumed_reads_back_as_its_records_tell() {
    let (thread, dropped, anew) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    let mut run = header("lead", "review", &thread, None, 1);
    run.state = RunState::Stopped { by: p("alice") };
    let mut bucket = Bucket::default();
    bucket.run(&run, vec![waited(2, &dropped)], Vec::new());
    let found = bucket.read_on(&["lead"], &thread).remove(0).1;
    assert_eq!((found.runs[0].ended, found.steps[0].stage), (Some(RunEnd::Stopped), StepStage::Dropped));

    bucket.puts.retain(|put| put.key.contains(".on."));
    run.state = RunState::Running;
    bucket.run(&run, vec![waited(2, &anew)], Vec::new());
    bucket.puts.iter_mut().filter(|put| put.key.ends_with(anew.as_str())).for_each(|put| put.at = at(9));
    bucket.put(trail_call_key(&p("lead"), &run.run, 1), &journal(1, "gone", CallAnswer::Ok(json!("ok"))), 5);
    let found = bucket.read_on(&["lead"], &thread).remove(0).1;
    assert_eq!(found.runs[0].ended, None);
    let stages: Vec<_> = found.steps.iter().map(|s| (&s.thread, s.stage)).collect();
    assert_eq!(stages, [(&dropped, StepStage::Dropped), (&anew, StepStage::Started)]);
}

/// A status update of `lead` on `thread` about a run of its.
fn told(thread: &ThreadId, update: StatusUpdate, secs: i64) -> StatusEvent {
    StatusEvent { at: at(secs), ..StatusEvent::new(p("lead"), thread.clone(), update) }
}

fn stopped(run: &RunId) -> StatusUpdate {
    StatusUpdate::RunEnded {
        run: run.clone(),
        trail: None,
        parent: None,
        state: RunEnd::Stopped,
        error: None,
        limit: None,
        by: None,
        steps: 1,
        turns: 1,
    }
}

#[test]
fn a_run_heard_of_stands_as_last_told_whichever_of_its_record_and_updates_is_later() {
    let thread = ThreadId::generate();
    let mut record = header("lead", "review", &thread, Some("plan"), 1);
    let run = record.run.clone();
    let leg = |trail: &str, leg| StatusUpdate::Leg {
        run: run.clone(),
        leg,
        trail: Some(trail.parse().unwrap()),
        waypoint: None,
        via: None,
    };
    let read = |record: &TrailRun| OnThread { runs: vec![Run::of(record, None)], ..OnThread::default() };
    let mut trails = Trails::default();
    trails.status(&told(&thread, leg("review", 0), 2));
    assert_eq!((trails.runs(&thread)[0].trail.as_str(), trails.heard(&thread)), ("review", 1), "before any read");
    trails.status(&told(&thread, StatusUpdate::Phase { run: run.clone(), phase: "check".to_owned() }, 4));

    trails.read(&thread, read(&record), at(5));
    let shown = &trails.runs(&thread)[0];
    assert_eq!((shown.phase.as_deref(), shown.phases.len()), (Some("check"), 2), "an older record gives the phases");
    trails.status(&told(&thread, stopped(&run), 6));
    trails.read(&thread, read(&record), at(7));
    assert_eq!(trails.runs(&thread)[0].ended, Some(RunEnd::Stopped), "nor does it take back an end heard");

    record.updated_at = at(8);
    trails.read(&thread, read(&record), at(9));
    let shown = &trails.runs(&thread)[0];
    assert_eq!((shown.ended, shown.phase.as_deref()), (None, Some("plan")), "a later record tells it resumed");
    trails.status(&told(&thread, stopped(&run), 10));
    trails.status(&step(&thread, &ThreadId::generate(), 1, StepStage::Started, 11));
    assert_eq!(trails.runs(&thread)[0].ended, Some(RunEnd::Stopped), "another run's step");
    trails.status(&told(&thread, leg("fix", 1), 12));
    let shown = &trails.runs(&thread)[0];
    assert_eq!((shown.trail.as_str(), shown.phases.len(), &shown.phase), ("fix", 0, &None), "a goto");

    trails.status(&StatusEvent { ant: p("dev-b"), ..told(&thread, leg("forged", 0), 13) });
    let shown: Vec<_> = trails.runs(&thread).iter().map(|r| (r.conductor.as_str(), r.trail.as_str())).collect();
    assert_eq!(shown, [("lead", "fix"), ("dev-b", "forged")], "another ant changes no run of lead's");
}

#[test]
fn a_run_keeps_its_latest_moves_with_who_made_each_and_why_as_read_or_heard() {
    let thread = ThreadId::generate();
    let mut record = header("lead", "triage", &thread, None, 1);
    let run = record.run.clone();
    let switch = LegVia {
        kind: MoveKind::Switch,
        by: Mover::Ant { ant: p("dev-a") },
        reason: Some("flaky test".to_owned()),
        outcome: Some("bug".to_owned()),
    };
    let mut leg = record.route[0].clone();
    (leg.trail, leg.at, leg.via) = (Some("bisect".parse().unwrap()), Some("narrow".to_owned()), switch);
    record.route.push(leg);
    record.detours.push(RunDetour {
        leg: 1,
        call: 2,
        trail: Some("lint".parse().unwrap()),
        by: p("dev-b"),
        reason: "style first".to_owned(),
        run: RunId::generate(),
        nested: false,
        result: None,
    });
    let read = Run::of(&record, None);
    assert_eq!(
        read.moves,
        ["→ bisect@narrow (bug: switch by dev-a: flaky test)", "↷ detour lint by dev-b: style first"],
        "a record's moves, a detour after the leg it was taken on"
    );

    let mut trails = Trails::default();
    trails.read(&thread, OnThread { runs: vec![read], ..OnThread::default() }, at(2));
    let goto = |leg, trail: &str| StatusUpdate::Leg {
        run: run.clone(),
        leg,
        trail: Some(trail.parse().unwrap()),
        waypoint: None,
        via: Some(LegVia {
            reason: Some(format!("to {trail}")),
            ..LegVia { kind: MoveKind::Goto, ..LegVia::default() }
        }),
    };
    for leg in 2..12 {
        trails.status(&told(&thread, goto(leg, &format!("t{leg}")), 2 + i64::from(leg)));
    }
    let moves = &trails.runs(&thread)[0].moves;
    assert_eq!(moves.len(), MAX_MOVES, "the latest only: {moves:?}");
    assert_eq!(moves.last().map(String::as_str), Some("→ t11 (to t11)"), "a script's goto() tells its reason alone");
}

#[test]
fn a_run_waits_on_its_navigator_as_its_record_and_session_tell_and_updates_change() {
    let thread = ThreadId::generate();
    let mut record = header("lead", "triage", &thread, None, 1);
    let run = record.run.clone();
    record.navigation = Some(Navigation {
        kind: NavigationKind::Request,
        navigator: p("nav"),
        leg: 0,
        call: Some(2),
        since: at(1),
        woken: true,
        detour: None,
    });
    let change = RouteChange {
        kind: ChangeKind::Detour,
        trail: Some("bisect".parse().unwrap()),
        at: None,
        state: Some(json!({"big": "input"})),
        return_at: None,
        reason: "flaky test".to_owned(),
        run: None,
    };
    let held = HeldChange { call: 2, by: p("dev-a"), thread: ThreadId::generate(), change, answer: None };
    let session = TrailSession {
        session: String::new(),
        dump: None,
        pending: Vec::new(),
        queued: Vec::new(),
        anew: Vec::new(),
        changes: vec![held],
    };
    let read = Run::of(&record, Some(&session));
    let wait = read.waits.clone().expect("the run waits on its navigator");
    assert_eq!(waits::why(&wait), "to take or refuse the detour to bisect dev-a asked: flaky test");
    assert_eq!(Run::of(&record, None).waits.and_then(|wait| wait.change), None, "no session read, no change told");
    let ended = TrailRun { state: RunState::Done { result: json!(null) }, ..record.clone() };
    assert_eq!(Run::of(&ended, Some(&session)).waits, None, "an ended run waits on nothing");

    let mut trails = Trails::default();
    trails.read(&thread, OnThread { runs: vec![read], ..OnThread::default() }, at(2));
    let fork = NavigationWait {
        navigation: Navigation { kind: NavigationKind::Fork, woken: false, ..wait.navigation },
        outcome: Some("bug".to_owned()),
        change: None,
    };
    let navigating = |navigation| StatusUpdate::Navigation { run: run.clone(), navigation };
    trails.status(&told(&thread, navigating(Some(fork.clone())), 3));
    assert_eq!(trails.runs(&thread)[0].waits.as_ref(), Some(&fork), "a wait heard replaces the one read");
    trails.read(&thread, OnThread { runs: vec![Run::of(&record, Some(&session))], ..OnThread::default() }, at(4));
    assert_eq!(trails.runs(&thread)[0].waits.as_ref(), Some(&fork), "an older record does not take it back");
    trails.status(&told(&thread, navigating(None), 5));
    assert_eq!(trails.runs(&thread)[0].waits, None, "the run stopped waiting");
    trails.status(&told(&thread, navigating(Some(fork)), 6));
    trails.status(&told(&thread, stopped(&run), 7));
    assert_eq!(trails.runs(&thread)[0].waits, None, "a run ended or stopped waits on nothing");
}

#[test]
fn what_is_heard_of_a_step_s_own_runs_counts_for_the_run_s_thread() {
    let (thread, own) = (ThreadId::generate(), ThreadId::generate());
    let mut trails = Trails::default();
    trails.status(&step(&thread, &own, 1, StepStage::Started, 1));
    trails.status(&step(&own, &thread, 1, StepStage::Started, 2));
    assert_eq!(trails.heard(&thread), 2, "each thread once, in a round too");
    trails.status(&step(&thread, &own, 1, StepStage::Answered, 3));
    assert_eq!(trails.heard(&thread), 2, "an ended step's thread no longer counts");
}

#[test]
fn a_run_s_steps_stand_under_the_phases_of_the_trail_it_is_on() {
    let thread = ThreadId::generate();
    let mut record = header("lead", "review", &thread, Some("check"), 1);
    record.route[0].phases.push("report".to_owned());
    record.route[0].first_call = 1;
    let step = |call: u32, phase: Option<&str>, stage, secs| Step {
        run: record.run.clone(),
        conductor: p("lead"),
        call,
        label: None,
        phase: phase.map(str::to_owned),
        to: p("dev-b"),
        thread: ThreadId::generate(),
        stage,
        at: at(secs),
    };
    let steps = [
        step(0, Some("left"), StepStage::Answered, 1),
        step(1, None, StepStage::Answered, 2),
        step(2, Some("plan"), StepStage::Answered, 3),
        step(3, Some("check"), StepStage::Dropped, 4),
        step(3, Some("check"), StepStage::Started, 6),
        step(4, Some("extra"), StepStage::Failed, 7),
        Step { run: RunId::generate(), ..step(5, Some("plan"), StepStage::Started, 8) },
    ];
    let mut run = Run::of(&record, None);
    run.queued = vec![Some("check".to_owned())];
    let outline = run.outline(&steps);
    let shown: Vec<_> = outline
        .iter()
        .map(|phase| (phase.name, phase.reached, phase.steps.iter().map(|s| s.call).collect::<Vec<_>>(), phase.queued))
        .collect();
    assert_eq!(
        shown,
        [
            (None, Reached::Passed, vec![1], 0),
            (Some("plan"), Reached::Passed, vec![2], 0),
            (Some("check"), Reached::Current, vec![3], 1),
            (Some("report"), Reached::ToCome, vec![], 0),
            (Some("extra"), Reached::Passed, vec![4], 0),
        ],
        "neither a step of the leg before nor another run's, and a call sent anew once"
    );
    assert_eq!(outline[2].steps[0].stage, StepStage::Started, "as it was sent last");

    record.route[0].phases.clear();
    record.phase = None;
    assert!(Run::of(&record, None).outline(&[]).is_empty(), "no phase and no step");
}

#[test]
fn a_step_s_thread_names_its_run_as_the_conductor_s_records_tell() {
    let (thread, own, under) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
    let review = header("lead", "review", &thread, None, 1);
    let mut child = header("lead", "lint", &under, None, 2);
    child.parent = Some(TrailParent { run: review.run.clone(), call: 2, origin_thread: thread.clone() });
    let mut bucket = Bucket::default();
    bucket.run(&review, Vec::new(), Vec::new());
    bucket.run(&child, vec![waited(0, &ThreadId::generate())], Vec::new());
    let marker = TrailStepThread {
        run: review.run.clone(),
        call: 1,
        to: p("dev-b"),
        run_thread: thread.clone(),
        label: Some("parser".to_owned()),
        phase: None,
    };
    bucket.put(trail_step_key(&p("lead"), &own), &marker, 3);
    let step_of = |conductors: &[&str], of: &ThreadId| {
        let step = bucket.read_on(conductors, of).remove(0).1.step_of?;
        Some((step.trail, step.conductor, step.label, step.thread))
    };
    let review = |label: Option<&str>| Some(("review".to_owned(), p("lead"), label.map(str::to_owned), thread.clone()));
    assert_eq!(step_of(&["dev-b", "lead"], &own), review(Some("parser")));
    assert_eq!(step_of(&["lead"], &under), review(None), "a trail() step's, by its child run");
    assert_eq!((step_of(&["dev-b"], &own), step_of(&["lead"], &thread)), (None, None));
}
