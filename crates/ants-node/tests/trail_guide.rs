//! The examples of the trail authoring guide, contrib/skills/ants-trails (SKILL.md and its `examples/`), of
//! docs/trails.md and the saved trails of contrib/skills/ants-common-trails (its `trails/`), each run to its end with
//! the real worker and a fake host answering its steps, its gotos and trail() steps leading to the same document's
//! other examples, and a fake navigator taking its forks and working its freehand places, going on to the
//! place an outcome's meaning names. The fake refuses gotos, forks and trail() calls as the conductor does; the
//! trail_daemon tests run the same examples through a conductor, which refuses them itself. The watcher trail of
//! contrib/skills/ants-pr-watch/SKILL.md runs as a watcher's check ([`pr_watch`]), and so does its trail ci-run, as a
//! task's wait on a CI run runs it ([`ci_run`]).

use std::collections::{HashMap, VecDeque};

use ants_proto::{CallAnswer, TrailFunction};
use ants_trail::{Call, Event, Limits, Meta, Progress, Run, Status, Worker};
use serde_json::{Value, json};

use host::{DOCS, answer, common_trails, examples, finished, freehand_outcome, guide_examples, hash};

#[path = "trail_guide/ci_run.rs"]
mod ci_run;
#[path = "trail_guide/host.rs"]
mod host;
#[path = "trail_guide/pr_watch.rs"]
mod pr_watch;

const FAILED: &str = "the fake host failed this step";

/// The legs of a run so far: each leg's trail and the waypoint it entered, if any.
type Route = [(String, Option<String>)];

/// Where a leg goes once it ends: on to a place of a trail, with its input, or nowhere, the run ending.
enum Next {
    Place(String, Option<String>, Value),
    End(Status),
}

type ReplyOverride<'a> = &'a dyn Fn(&Call, &mut Value);

/// Runs examples to their ends, each `goto()` and `trail()` leading to the example of the trail it names as a
/// conductor's daemon leads to a saved trail, and each `fork()` and freehand place to where the fake navigator chooses
/// ([`host::navigate`]); with `faults`, a seed, about one step in three fails.
struct Drive<'a> {
    worker: &'a Worker,
    /// The script of each example, by its meta's name.
    trails: &'a HashMap<String, String>,
    faults: Option<u64>,
    /// Whether every step is answered as one that went well.
    well: bool,
    override_reply: Option<ReplyOverride<'a>>,
    /// The `agent()` and `human()` steps answered.
    steps: usize,
    /// The gotos refused for a waypoint entered before.
    refused: usize,
    /// The forks taken, each handed to the fake navigator.
    forks: usize,
    /// The freehand places entered, each worked by the fake navigator.
    freehand: usize,
    /// The route of each run ended, as its thread tells it.
    routes: Vec<String>,
    /// The child runs started.
    children: usize,
    events: Vec<Event>,
}

impl<'a> Drive<'a> {
    fn new(worker: &'a Worker, trails: &'a HashMap<String, String>, faults: Option<u64>) -> Self {
        Self {
            worker,
            trails,
            faults,
            well: false,
            override_reply: None,
            steps: 0,
            refused: 0,
            forks: 0,
            freehand: 0,
            routes: Vec::new(),
            children: 0,
            events: Vec::new(),
        }
    }

    /// The meta of the example `trail`.
    fn meta(&self, trail: &str) -> Meta {
        let script = self.trails.get(trail).unwrap_or_else(|| panic!("no example of the document is trail {trail}"));
        ants_trail::check(script).unwrap()
    }

    /// Runs `trail` with `args` to its end, `callers` the trails on the routes of the runs whose trail() steps it
    /// answers.
    async fn run(&mut self, trail: &str, args: Value, callers: &[String]) -> Status {
        let mut route: Vec<(String, Option<String>)> = Vec::new();
        let (mut trail, mut at, mut state, mut first) = (trail.to_owned(), None, args, 0);
        let status = loop {
            let meta = self.meta(&trail);
            let entry = meta.entry(at.as_deref()).unwrap_or_else(|e| panic!("{e}")).map(str::to_owned);
            route.push((trail.clone(), entry.clone()));
            let next = if meta.place(entry.as_deref()).is_some_and(|place| place.freehand.is_some()) {
                self.freehand += 1;
                let (outcome, meaning) = freehand_outcome(&meta, entry.as_deref())
                    .unwrap_or_else(|| panic!("{trail}@{entry:?}: a freehand place declaring no outcome"));
                self.navigate(&trail, &route, &outcome, &meaning, state)
            } else {
                self.leg(&trail, entry, state, &mut first, &route, callers).await
            };
            match next {
                Next::Place(next, next_at, input) => (trail, at, state) = (next, next_at, input),
                Next::End(status) => break status,
            }
        };
        let legs: Vec<String> = route
            .iter()
            .map(|(trail, at)| at.as_ref().map_or_else(|| trail.clone(), |at| format!("{trail}@{at}")))
            .collect();
        self.routes.push(legs.join(" -> "));
        status
    }

    /// Runs the leg at the scripted place of `trail` at `at` with `args` until it ends or moves on, its calls numbered
    /// from `first`, then left the next leg's first; `route` holds the run's legs so far, this one last.
    async fn leg(
        &mut self,
        trail: &str,
        at: Option<String>,
        args: Value,
        first: &mut u32,
        route: &Route,
        callers: &[String],
    ) -> Next {
        let script = &self.trails[trail];
        let mut run = Run::with_clock(script, at.as_deref(), args, Limits::default(), 1_700_000_000, 7)
            .unwrap_or_else(|e| panic!("entering trail {trail} at {at:?}: {e}"))
            .numbered_from(*first);
        let progress = run.start(self.worker).await.unwrap();
        let mut calls = VecDeque::new();
        self.take(&run, progress, &mut calls);
        // A goto first, then a fork, as the conductor takes them before sending steps; then the newest step first: an
        // example must not depend on the order its steps are answered in.
        let next = |calls: &mut VecDeque<Call>| {
            let moving = [TrailFunction::Goto, TrailFunction::Fork]
                .iter()
                .find_map(|function| calls.iter().position(|call| call.function == *function));
            match moving {
                Some(at) => calls.remove(at),
                None => calls.pop_back(),
            }
        };
        while let Some(call) = next(&mut calls) {
            let answer = match call.function {
                TrailFunction::Goto | TrailFunction::Fork => {
                    let moved = if call.function == TrailFunction::Goto {
                        self.goto(trail, route, &run, &call)
                    } else {
                        self.fork(trail, route, &run, &call)
                    };
                    match moved {
                        Ok(next) => {
                            *first = run.state().next_call();
                            return next;
                        }
                        Err(why) => CallAnswer::Error(why),
                    }
                }
                TrailFunction::Trail => {
                    let mut callers = callers.to_vec();
                    callers.extend(route.iter().map(|(trail, _)| trail.clone()));
                    Box::pin(self.child(&callers, &call)).await
                }
                TrailFunction::Agent | TrailFunction::Human => {
                    self.steps += 1;
                    if self.faults.is_some_and(|seed| hash(seed, &call.args.to_string()).is_multiple_of(3)) {
                        CallAnswer::Error(FAILED.to_owned())
                    } else {
                        let mut reply = answer(trail, &call, self.well);
                        if let (Some(overwrite), CallAnswer::Ok(value)) = (self.override_reply, &mut reply) {
                            overwrite(&call, value);
                        }
                        reply
                    }
                }
                TrailFunction::Command | TrailFunction::ReadFile | TrailFunction::Bd | TrailFunction::Thread => {
                    unreachable!("{trail}: a watcher's read in a run")
                }
            };
            let progress = run.resolve(self.worker, call.call, answer).await.unwrap();
            self.take(&run, progress, &mut calls);
        }
        *first = run.state().next_call();
        Next::End(run.status().clone())
    }

    /// The calls and events `progress` brings to the run of `run`, its phases checked against its meta.
    fn take(&mut self, run: &Run, progress: Progress, calls: &mut VecDeque<Call>) {
        let meta = run.state().meta();
        for event in &progress.events {
            if let Event::Phase(title) = event {
                assert!(meta.phases.contains(title), "{}: phase {title:?} is not in its meta", meta.name);
            }
        }
        calls.retain(|call| !progress.cancelled.contains(&call.call));
        calls.extend(progress.calls);
        self.events.extend(progress.events);
    }

    /// Whether the run whose legs are `route` entered `trail` at `at` before.
    fn entered(&self, route: &Route, trail: &str, at: Option<&str>) -> bool {
        let meta = self.meta(trail);
        let at = meta.entry(at).ok().flatten();
        route.iter().any(|entered| entered.0 == trail && entered.1.as_deref() == at)
    }

    /// Where `call`, a goto() of the leg of `leg` of `run`, whose route is `route`, leads; or why the conductor refuses
    /// it: an outcome its place does not declare, or a place the route entered before.
    fn goto(&mut self, leg: &str, route: &Route, run: &Run, call: &Call) -> Result<Next, String> {
        let args = call.args.as_object().unwrap_or_else(|| panic!("{leg}: goto args {}", call.args));
        for key in args.keys() {
            assert!(["trail", "at", "state", "outcome", "reason"].contains(&key.as_str()), "{leg}: goto {key}");
        }
        let text = |key: &str| args.get(key).map(|v| v.as_str().unwrap_or_else(|| panic!("{leg}: goto {key} {v}")));
        if let Some(outcome) = text("outcome") {
            let at = run.state().entry();
            let place = at.map_or_else(|| leg.to_owned(), |at| format!("{leg}@{at}"));
            run.state()
                .meta()
                .check_outcome(at, outcome)
                .map_err(|why| format!("goto() takes an outcome its place declares: place {place} {why}"))?;
        }
        let trail = text("trail").unwrap_or(leg);
        let at = text("at");
        self.meta(trail).entry(at).unwrap_or_else(|e| panic!("{leg}: {e}"));
        if self.entered(route, trail, at) {
            self.refused += 1;
            let at = at.map_or_else(|| "its start".to_owned(), |at| format!("waypoint {at}"));
            return Err(format!(
                "the run entered trail {trail} at {at} before; a run enters a trail at each waypoint only once"
            ));
        }
        let state = args.get("state").cloned().unwrap_or(Value::Null);
        Ok(Next::Place(trail.to_owned(), at.map(str::to_owned), state))
    }

    /// Where `call`, a fork() of the leg of `leg` of `run`, whose route is `route`, leads, as the fake navigator
    /// chooses; or why the conductor refuses it: an outcome its place does not declare.
    fn fork(&mut self, leg: &str, route: &Route, run: &Run, call: &Call) -> Result<Next, String> {
        let args = call.args.as_object().unwrap_or_else(|| panic!("{leg}: fork args {}", call.args));
        for key in args.keys() {
            assert!(["outcome", "state"].contains(&key.as_str()), "{leg}: fork {key}");
        }
        let outcome = args["outcome"].as_str().unwrap_or_else(|| panic!("{leg}: fork outcome {}", call.args));
        let (meta, at) = (run.state().meta(), run.state().entry());
        let place = at.map_or_else(|| leg.to_owned(), |at| format!("{leg}@{at}"));
        meta.check_outcome(at, outcome)
            .map_err(|why| format!("fork() takes an outcome its place declares: place {place} {why}"))?;
        self.forks += 1;
        let meaning = meta.place(at).unwrap().outcomes[outcome].clone();
        let state = args.get("state").cloned().unwrap_or(Value::Null);
        Ok(self.navigate(leg, route, outcome, &meaning, state))
    }

    /// Where the fake navigator takes a run whose place of `leg`, the last of `route`, ended with `outcome`, meaning
    /// `meaning`, `state` the next place's input: to the place the meaning names, unless the run entered it before;
    /// else the run finishes.
    fn navigate(&self, leg: &str, route: &Route, outcome: &str, meaning: &str, state: Value) -> Next {
        match host::navigate(self.trails, leg, meaning) {
            Some((trail, at)) if !self.entered(route, &trail, at.as_deref()) => Next::Place(trail, at, state),
            _ => Next::End(Status::Done { result: finished(state, outcome) }),
        }
    }

    /// The answer to `call`, a trail() of the run of the last of `callers`: the result of a child run of the example it
    /// names, or why it fails.
    async fn child(&mut self, callers: &[String], call: &Call) -> CallAnswer {
        let caller = callers.last().map_or("", String::as_str);
        let args = call.args.as_object().unwrap_or_else(|| panic!("{caller}: trail args {}", call.args));
        for key in args.keys() {
            assert!(["name", "args"].contains(&key.as_str()), "{caller}: trail {key}");
        }
        let name = args["name"].as_str().unwrap_or_else(|| panic!("{caller}: trail name {}", call.args));
        if callers.iter().any(|caller| caller == name) {
            return CallAnswer::Error(format!("trail {name} is on the route of a calling run: no trail calls itself"));
        }
        self.children += 1;
        match self.run(name, args.get("args").cloned().unwrap_or(Value::Null), callers).await {
            Status::Done { result } => CallAnswer::Ok(result),
            Status::Failed { error, .. } => CallAnswer::Error(format!("trail {name} failed: {error}")),
            Status::Running => panic!("{name}: a child run that never ended"),
        }
    }
}

/// What running every example of a document showed: the gotos refused, the forks taken, the freehand places entered,
/// the routes taken and the child runs started.
#[derive(Default)]
struct Ran {
    refused: usize,
    forks: usize,
    freehand: usize,
    routes: Vec<String>,
    children: usize,
}

/// Runs each of `examples`, a document's, to its end, once with every step answered, then with failing steps.
async fn run_examples(examples: Vec<(String, Value)>, at_least: usize) -> Ran {
    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    assert!(examples.len() >= at_least, "the document has {} examples", examples.len());
    let mut trails = HashMap::new();
    let mut checked = Vec::new();
    for (script, args) in examples {
        let meta = ants_trail::check(&script).unwrap_or_else(|e| panic!("{script}\n{e}"));
        assert!(trails.insert(meta.name.clone(), script).is_none(), "two examples are trail {}", meta.name);
        checked.push((meta.name, args));
    }
    let mut ran = Ran::default();
    for (name, args) in &checked {
        let mut drive = Drive::new(&worker, &trails, None);
        let status = drive.run(name, args.clone(), &[]).await;
        let events = &drive.events;
        let Status::Done { result } = status else { panic!("{name}: {status:?}\nevents: {events:?}") };
        assert!(drive.steps > 0 && !result.is_null(), "{name}: {} steps, result {result}", drive.steps);
        ran.refused += drive.refused;
        ran.forks += drive.forks;
        ran.freehand += drive.freehand;
        ran.children += drive.children;
        ran.routes.extend(drive.routes);

        // With failing steps, an example either handles them or fails on one it lets raise, never on a bug of its
        // own in the code handling them.
        for seed in 1..=4 {
            let mut drive = Drive::new(&worker, &trails, Some(seed));
            match drive.run(name, args.clone(), &[]).await {
                Status::Done { .. } => {}
                Status::Failed { error, .. } if error.ends_with(&format!("RuntimeError: {FAILED}")) => {}
                other => panic!("{name} with failing steps ({seed}): {other:?}\nevents: {:?}", drive.events),
            }
        }
    }
    ran
}

#[tokio::test]
async fn every_example_of_the_guide_runs_to_its_end() {
    let Ran { refused, forks, freehand, routes, children } = run_examples(guide_examples(), 5).await;
    assert!(refused > 0, "no example has a goto refused: {routes:#?}");
    assert!(forks > 0, "no example forks: {routes:#?}");
    assert!(freehand > 0, "no example enters a freehand place: {routes:#?}");
    assert!(routes.iter().any(|route| route.matches(" -> ").count() >= 3), "no route of 4 legs: {routes:#?}");
    assert!(children > 0, "no example starts a child run: {routes:#?}");
}

#[tokio::test]
async fn every_example_of_the_trails_docs_runs_to_its_end() {
    let Ran { forks, freehand, routes, .. } = run_examples(examples(DOCS), 2).await;
    assert!(forks + freehand > 0, "no example of the docs forks or enters a freehand place: {routes:#?}");
}

#[tokio::test]
async fn every_common_trail_runs_to_its_end() {
    run_examples(common_trails(), 7).await;
}

/// Each common trail ends with its good outcome (a review its verdict approve) when every step goes well.
#[tokio::test]
async fn every_common_trail_ends_done_when_its_steps_go_well() {
    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let mut trails = HashMap::new();
    let mut checked = Vec::new();
    for (script, args) in common_trails() {
        let meta = ants_trail::check(&script).unwrap_or_else(|e| panic!("{script}\n{e}"));
        trails.insert(meta.name.clone(), script);
        checked.push((meta.name, args));
    }
    for (name, args) in checked {
        let mut drive = Drive::new(&worker, &trails, None);
        drive.well = true;
        let Status::Done { result } = drive.run(&name, args, &[]).await else { panic!("{name} did not end done") };
        let want = if name == "review-pr" { "approve" } else { "done" };
        assert_eq!(result["outcome"], want, "{name}: {result}");
    }
}

/// A trail must surface drift or unfinished work before a conductor can treat its result as complete.
#[tokio::test]
async fn common_trails_report_drift_and_partial_completion() {
    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let mut trails = HashMap::new();
    let mut inputs = HashMap::new();
    for (script, args) in common_trails() {
        let name = ants_trail::check(&script).unwrap().name;
        trails.insert(name.clone(), script);
        inputs.insert(name, args);
    }

    for (name, label, change, forbidden, want) in [
        ("review-pr", "checks", json!({"head": "different"}), "post", "retry"),
        ("review-pr", "diff", json!({"head": "different"}), "post", "retry"),
        ("review-pr", "post", json!({"head": "different"}), "", "retry"),
        ("review-pr", "checks", json!({"failures": ["test failed"]}), "", "changes"),
        ("docs-change", "publish", json!({"head": "different"}), "", "head-moved"),
        ("ci-config-change", "measure", json!({"head": "different"}), "publish", "head-moved"),
        ("ci-config-change", "publish", json!({"head": "different"}), "", "head-moved"),
        ("ci-config-change", "publish", json!({"pr": 101}), "", "head-moved"),
        ("rebase-pr", "push", json!({"armed": false, "requested": []}), "", "partial"),
        ("rebase-pr", "push", json!({"requested": ["someone else"]}), "", "partial"),
        ("code-change", "publish", json!({"armed": false}), "", "partial"),
        ("answer-review", "push", json!({"replied": []}), "request-review", "partial"),
        (
            "answer-review",
            "collect",
            json!({"items": (1..=13).map(|n| json!({
            "id": format!("id {n}"), "by": "reviewer", "kind": "question", "ask": "why?", "where": "file.rs"
        })).collect::<Vec<_>>()}),
            "request-review",
            "partial",
        ),
    ] {
        let overwrite = |call: &Call, value: &mut Value| {
            let step = call.args["label"].as_str().unwrap();
            assert_ne!(step, forbidden, "{name}: must stop before {step}");
            if step == label {
                value.as_object_mut().unwrap().extend(change.as_object().unwrap().clone());
            }
            if name == "answer-review" && label == "collect" && step == "push" {
                value["replied"] = json!((1..=12).map(|n| format!("id {n}")).collect::<Vec<_>>());
            }
            if name == "ci-config-change" && step == "measure" {
                assert!(call.args["prompt"].as_str().unwrap().contains("anthub ci rerun 100"));
            }
            if name == "ci-config-change" && step == "publish" {
                let prompt = call.args["prompt"].as_str().unwrap();
                for snippet in ["anthub pr edit 100", "Before: {", "After: {", "'median': 1.5"] {
                    assert!(prompt.contains(snippet), "{prompt}");
                }
            }
            if name == "review-pr" && step == "post" {
                let command = if want == "changes" {
                    "anthub pr reject N BODY --commit head 1"
                } else {
                    "anthub pr approve N --commit head 1"
                };
                assert!(call.args["prompt"].as_str().unwrap().contains(command));
            }
        };
        let mut drive = Drive::new(&worker, &trails, None);
        drive.well = true;
        drive.override_reply = Some(&overwrite);
        let Status::Done { result } = drive.run(name, inputs[name].clone(), &[]).await else {
            panic!("{name} did not end");
        };
        assert_eq!(result["outcome"], want, "{name} at {label}: {result}");
        if name == "answer-review" {
            assert_eq!(result["remaining"], if label == "collect" { json!(["id 13"]) } else { json!(["id 1"]) });
        }
    }
}
