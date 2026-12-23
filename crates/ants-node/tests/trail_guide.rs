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
const REVIEW_HEAD: &str = "0123456789abcdef0123456789abcdef01234567";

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
    fail_step: Option<&'a str>,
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
            fail_step: None,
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
                    if self.fail_step.is_some_and(|label| call.args["label"].as_str() == Some(label))
                        || self.faults.is_some_and(|seed| hash(seed, &call.args.to_string()).is_multiple_of(3))
                    {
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
        ("review-pr", "ci", json!({"head": "different"}), "post", "retry"),
        ("review-pr", "diff", json!({"head": "different"}), "post", "retry"),
        ("review-pr", "post", json!({"head": "different"}), "", "retry"),
        ("review-pr", "ci", json!({"state": "failure", "failures": ["test failed"]}), "", "changes"),
        ("docs-change", "publish", json!({"head": "different"}), "", "head-moved"),
        ("ci-config-change", "measure", json!({"head": "different"}), "publish", "head-moved"),
        ("ci-config-change", "publish", json!({"head": "different"}), "", "head-moved"),
        ("ci-config-change", "publish", json!({"pr": 101}), "", "head-moved"),
        ("rebase-pr", "push", json!({"armed": false, "requested": []}), "", "partial"),
        ("rebase-pr", "push", json!({"requested": ["someone else"]}), "", "partial"),
        ("code-change", "publish", json!({"head": "different"}), "arm", "head-moved"),
        ("code-change", "publish", json!({"head": "different", "pr_url": ""}), "arm", "head-moved"),
        ("code-change", "publish", json!({"pr_url": ""}), "arm", "partial"),
        ("code-change", "arm", json!({"armed": false}), "", "partial"),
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
            if name == "review-pr" && value.get("head").is_some() {
                value["head"] = json!(REVIEW_HEAD);
            }
            if name == "review-pr" && step == "checks" {
                value["started"] = json!(true);
            }
            if name == "review-pr" && step == "checks wait 1" {
                value["exited"] = json!(true);
                value["exit_code"] = json!(1);
                value["failures"] = json!(["test failed"]);
            }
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
                let command = format!(
                    "anthub pr {} --commit {REVIEW_HEAD}",
                    if want == "changes" { "reject N BODY" } else { "approve N" }
                );
                assert!(call.args["prompt"].as_str().unwrap().contains(&command));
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

fn code_change_hold_cases() -> Vec<(Option<bool>, Value, &'static str, &'static str)> {
    vec![
        (None, json!({}), "done", ""),
        (None, json!({"armed": false}), "partial", "arm the merge"),
        (None, json!({"holds": ["task note: do not arm"], "armed": false}), "held", "resolve open holds before arming"),
        (
            None,
            json!({"holds": ["PR approval: stay unarmed"], "armed": false}),
            "held",
            "resolve open holds before arming",
        ),
        (None, json!({"holds": ["task note: do not arm"], "armed": true}), "held", "resolve open holds before arming"),
        (
            None,
            json!({"holds": ["task note: do not arm"], "armed": true, "disarm_failed": true}),
            "partial",
            "disarm the merge",
        ),
        (None, json!({"checked": false, "armed": false}), "partial", "read task notes and PR discussion before arming"),
        (None, json!({"checked": false, "armed": true}), "partial", "read task notes and PR discussion before arming"),
        (
            None,
            json!({"checked": false, "armed": true, "errors": ["could not read merge state"]}),
            "partial",
            "read task notes and PR discussion before arming",
        ),
        (None, json!({"head": "different", "armed": false}), "head-moved", ""),
        (None, json!({"head": "different", "armed": true}), "head-moved", ""),
        (None, json!({"head": "different", "holds": ["task note: do not arm"], "armed": false}), "head-moved", ""),
        (Some(false), json!({"armed": false}), "unarmed", "merge left disarmed by request"),
        (Some(false), json!({"armed": true}), "unarmed", "merge left disarmed by request"),
        (Some(false), json!({"armed": true, "disarm_failed": true}), "partial", "disarm the merge"),
        (
            Some(false),
            json!({"holds": ["PR comment: wait"], "armed": false}),
            "held",
            "resolve open holds before arming",
        ),
        (None, json!({"held": true, "armed": false}), "held", "resolve open holds before arming"),
        (
            None,
            json!({"checks_passed": false, "armed": false}),
            "checks-unresolved",
            "wait for checks on the exact head before arming",
        ),
        (
            None,
            json!({"checks_passed": false, "armed": true}),
            "checks-unresolved",
            "wait for checks on the exact head before arming",
        ),
        (None, json!({"checks_passed": false, "armed": true, "disarm_failed": true}), "partial", "disarm the merge"),
        (
            None,
            json!({"checks_passed": false, "checks_pending": true, "checks_enforced": true, "armed": true}),
            "done",
            "",
        ),
        (
            None,
            json!({"checks_passed": false, "checks_pending": true, "checks_enforced": false, "armed": false}),
            "checks-unresolved",
            "wait for checks on the exact head before arming",
        ),
        (
            None,
            json!({"checks_passed": false, "checks_pending": true, "checks_enforced": false, "armed": true}),
            "checks-unresolved",
            "wait for checks on the exact head before arming",
        ),
        (
            None,
            json!({"checks_passed": false, "checks_pending": true, "checks_enforced": true, "holds": ["task: wait"], "armed": true}),
            "held",
            "resolve open holds before arming",
        ),
        (
            None,
            json!({"checks_passed": false, "holds": ["task note: wait"], "armed": false}),
            "held",
            "resolve open holds before arming",
        ),
        (
            Some(false),
            json!({"checks_passed": false, "armed": false}),
            "checks-unresolved",
            "wait for checks on the exact head before arming",
        ),
    ]
}

fn code_change_hold_reply(
    arm: Option<bool>,
    change: &Value,
    steps: &std::cell::RefCell<Vec<String>>,
    call: &Call,
    value: &mut Value,
) {
    let step = call.args["label"].as_str().unwrap();
    steps.borrow_mut().push(step.to_owned());
    let prompt = call.args["prompt"].as_str().unwrap();
    if step == "publish" {
        assert!(prompt.contains("Open the pull request"), "{prompt}");
        assert!(prompt.contains("latest task notes"), "publication prompt is missing latest task notes: {prompt}");
        assert!(prompt.contains("PR discussion"), "{prompt}");
        assert!(prompt.contains("open hold"), "{prompt}");
        assert!(prompt.contains("Only a hold that forbids pushing stops the push"), "{prompt}");
        assert!(prompt.contains("open the PR but stay unarmed"), "{prompt}");
        assert!(prompt.contains("push a branch not yet remote"), "{prompt}");
        assert!(prompt.contains("never overwrite a different head"), "{prompt}");
        assert!(prompt.contains("head drift"), "{prompt}");
        assert!(prompt.contains("never arm"), "{prompt}");
        assert!(prompt.contains("--cancel"), "{prompt}");
        assert!(!prompt.contains("Arm the merge"), "{prompt}");
        assert!(!prompt.contains("--squash"), "{prompt}");
        assert!(!prompt.contains("--merge"), "{prompt}");
        assert!(prompt.contains("auto-arms"), "{prompt}");
        assert!(prompt.contains("--cancel"), "{prompt}");
        assert!(call.args["schema"]["properties"].get("holds").is_some());
    }
    if step == "arm" {
        for text in [
            "latest task notes",
            "PR discussion",
            "approvals",
            "line comments",
            "do not arm",
            "disarm",
            "head",
            "later explicit lift",
            "not cleared by an approval",
            "--cancel",
            "errors",
            "checks_passed",
            "failed or unknown",
            "checks_pending",
            "checks_enforced",
            "Anthub enforces them",
            "task ID: ants-example",
        ] {
            assert!(prompt.contains(text), "{text}: {prompt}");
        }
        let schema = call.args["schema"]["properties"].as_object().unwrap();
        assert_eq!(schema["held"]["type"], "boolean");
        assert_eq!(schema["checks_passed"]["type"], "boolean");
        assert_eq!(schema["checks_pending"]["type"], "boolean");
        assert_eq!(schema["checks_enforced"]["type"], "boolean");
        assert_eq!(prompt.contains("Arm the merge"), arm != Some(false), "{prompt}");
        assert_eq!(prompt.contains("--squash"), arm != Some(false), "{prompt}");
        if let Some(arm) = arm {
            assert!(prompt.contains(if arm { "Arm the merge" } else { "explicitly unarmed" }), "{prompt}");
        }
        assert!(prompt.contains("ants task") || prompt.contains("task tool"), "{prompt}");
        assert!(prompt.contains("anthub pr show"), "{prompt}");
        value.as_object_mut().unwrap().extend(
            change
                .as_object()
                .unwrap()
                .iter()
                .filter(|(key, _)| key.as_str() != "disarm_failed")
                .map(|(key, value)| (key.clone(), value.clone())),
        );
    }
    if step == "disarm" {
        assert!(prompt.contains("anthub pr merge N --cancel"), "{prompt}");
        assert!(!prompt.contains("--squash"), "{prompt}");
        assert!(prompt.contains("Do not arm"), "{prompt}");
        value["armed"] = json!(change["disarm_failed"] == true);
        if change["disarm_failed"] == true {
            value["errors"] = json!(["could not disarm"]);
        }
    }
}

#[tokio::test]
async fn code_change_checks_task_and_pr_holds_before_arming() {
    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let (script, args) = common_trails()
        .into_iter()
        .find(|(script, _)| ants_trail::check(script).unwrap().name == "code-change")
        .unwrap();
    let trails = HashMap::from([("code-change".to_owned(), script)]);
    for (arm, change, want, remaining) in code_change_hold_cases() {
        let mut args = args.clone();
        if let Some(arm) = arm {
            args["arm"] = json!(arm);
        }
        let steps = std::cell::RefCell::new(Vec::new());
        let overwrite = |call: &Call, value: &mut Value| code_change_hold_reply(arm, &change, &steps, call, value);
        let mut drive = Drive::new(&worker, &trails, None);
        drive.well = true;
        drive.override_reply = Some(&overwrite);
        let Status::Done { result } = drive.run("code-change", args, &[]).await else {
            panic!("code-change did not end");
        };
        assert_eq!(result["outcome"], want, "{change}: {result}");
        if !remaining.is_empty() {
            assert_eq!(result["remaining"], remaining, "{change}: {result}");
        }
        assert_eq!(result["pr_url"], "pr_url 1");
        assert_eq!(result["head"], "head 1");
        if let Some(holds) = change.get("holds") {
            assert_eq!(&result["holds"], holds);
        }
        assert_eq!(
            result["held"],
            change["held"] == true || change["holds"].as_array().is_some_and(|holds| !holds.is_empty())
        );
        assert_eq!(result["checks_passed"], change["checks_passed"] != false);
        assert_eq!(result["checks_pending"], change["checks_pending"] == true);
        assert_eq!(result["checks_enforced"], change["checks_enforced"] != false);
        let checks_safe = change["checks_passed"] != false
            || (change["checks_pending"] == true && change["checks_enforced"] != false);
        if let Some(armed) = change.get("armed") {
            let disarm = *armed == true
                && (arm == Some(false)
                    || change["head"] == "different"
                    || change["checked"] == false
                    || change["held"] == true
                    || !checks_safe
                    || change["holds"].as_array().is_some_and(|holds| !holds.is_empty()));
            assert_eq!(result["armed"], if disarm && change["disarm_failed"] != true { false } else { *armed == true });
        }
        if let Some(errors) = change.get("errors") {
            assert_eq!(&result["errors"], errors);
        }
        if change["disarm_failed"] == true {
            assert_eq!(result["errors"], json!(["could not disarm"]));
        }
        if change["head"] == "different" {
            assert_eq!(result["reported"], "different");
        }
        let steps = steps.borrow();
        let disarm = change["armed"] == true
            && (arm == Some(false)
                || change["head"] == "different"
                || change["checked"] == false
                || change["held"] == true
                || !checks_safe
                || change["holds"].as_array().is_some_and(|holds| !holds.is_empty()));
        assert_eq!(steps.last().map(String::as_str), Some(if disarm { "disarm" } else { "arm" }), "{steps:?}");
        assert!(steps.iter().position(|step| step == "publish") < steps.iter().position(|step| step == "arm"));
    }
}

#[tokio::test]
async fn code_change_disarms_forge_auto_arming_before_checking_holds() {
    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let (script, args) = common_trails()
        .into_iter()
        .find(|(script, _)| ants_trail::check(script).unwrap().name == "code-change")
        .unwrap();
    let trails = HashMap::from([("code-change".to_owned(), script)]);
    for (state, disarm_failed) in [("armed", false), ("armed", true), ("unknown", false), ("unknown", true)] {
        let steps = std::cell::RefCell::new(Vec::new());
        let overwrite = |call: &Call, value: &mut Value| {
            let step = call.args["label"].as_str().unwrap();
            steps.borrow_mut().push(step.to_owned());
            if step == "publish" {
                value["merge_state"] = json!(state);
                value["errors"] = json!(["forge auto-armed"]);
            }
            if step == "disarm" {
                assert!(call.args["prompt"].as_str().unwrap().contains("--cancel"));
                value["armed"] = json!(disarm_failed);
            }
            if step == "arm" {
                assert!(!disarm_failed, "an armed or unknown merge must not reach the arm step");
            }
        };
        let mut drive = Drive::new(&worker, &trails, None);
        drive.well = true;
        drive.override_reply = Some(&overwrite);
        let Status::Done { result } = drive.run("code-change", args.clone(), &[]).await else {
            panic!("code-change did not end");
        };
        assert_eq!(result["outcome"], if disarm_failed { "partial" } else { "done" });
        assert_eq!(result["armed"], true);
        assert!(result["errors"].as_array().unwrap().contains(&json!("forge auto-armed")));
        if disarm_failed {
            assert_eq!(result["remaining"], "disarm the merge");
            assert!(result["errors"].as_array().unwrap().contains(&json!("merge still armed after disarm")));
        }
        let steps = steps.borrow();
        assert_eq!(
            steps.iter().position(|step| step == "disarm"),
            steps.iter().position(|step| step == "publish").map(|i| i + 1)
        );
        assert_eq!(steps.iter().any(|step| step == "arm"), !disarm_failed);
    }
}

#[tokio::test]
async fn code_change_disarm_head_drift_stops_before_arming() {
    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let (script, args) = common_trails()
        .into_iter()
        .find(|(script, _)| ants_trail::check(script).unwrap().name == "code-change")
        .unwrap();
    let trails = HashMap::from([("code-change".to_owned(), script)]);
    for state in ["armed", "unknown"] {
        for failed in [false, true] {
            let steps = std::cell::RefCell::new(Vec::new());
            let overwrite = |call: &Call, value: &mut Value| {
                let step = call.args["label"].as_str().unwrap();
                steps.borrow_mut().push(step.to_owned());
                if step == "publish" {
                    value["merge_state"] = json!(state);
                }
                if step == "disarm" {
                    value["head"] = json!("different");
                    value["armed"] = json!(failed);
                    if failed {
                        value["errors"] = json!(["could not disarm"]);
                    }
                }
                assert_ne!(step, "arm", "head drift observed by disarm must stop publication");
            };
            let mut drive = Drive::new(&worker, &trails, None);
            drive.well = true;
            drive.override_reply = Some(&overwrite);
            let Status::Done { result } = drive.run("code-change", args.clone(), &[]).await else {
                panic!("code-change did not end");
            };
            assert_eq!(result["outcome"], if failed { "partial" } else { "head-moved" }, "{state}: {result}");
            assert_eq!(result["head"], "head 1");
            assert_eq!(result["checked"], "head 1");
            assert_eq!(result["pushed"], "different");
            assert_eq!(result["pr_url"], "pr_url 1");
            if failed {
                assert_eq!(result["armed"], true);
                assert_eq!(result["remaining"], "disarm the merge");
                assert_eq!(result["errors"], json!(["could not disarm"]));
            } else {
                assert_eq!(result["armed"], false);
            }
            let steps = steps.borrow();
            assert_eq!(steps.last().map(String::as_str), Some("disarm"), "{steps:?}");
        }
    }
}

#[tokio::test]
async fn code_change_failed_publication_steps_recover_known_prs() {
    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let (script, args) = common_trails()
        .into_iter()
        .find(|(script, _)| ants_trail::check(script).unwrap().name == "code-change")
        .unwrap();
    let trails = HashMap::from([("code-change".to_owned(), script)]);
    for (failed, state, held, want) in [
        ("arm", "disarmed", false, "step-failed"),
        ("disarm", "disarmed", true, "partial"),
        ("disarm", "armed", false, "partial"),
        ("disarm", "unknown", false, "partial"),
    ] {
        let steps = std::cell::RefCell::new(Vec::new());
        let overwrite = |call: &Call, value: &mut Value| {
            let step = call.args["label"].as_str().unwrap();
            steps.borrow_mut().push(step.to_owned());
            if step == "publish" {
                value["merge_state"] = json!(state);
            }
            if step == "arm" && held {
                value["held"] = json!(true);
                value["armed"] = json!(true);
                value["holds"] = json!(["task: stay unarmed"]);
            }
            if step == "disarm" && failed == "arm" {
                value["armed"] = json!(false);
            }
        };
        let mut drive = Drive::new(&worker, &trails, None);
        drive.well = true;
        drive.fail_step = Some(failed);
        drive.override_reply = Some(&overwrite);
        let Status::Done { result } = drive.run("code-change", args.clone(), &[]).await else { panic!("did not end") };
        assert_eq!(result["outcome"], want, "{failed}, {state}: {result}");
        assert_eq!(result["pr_url"], "pr_url 1");
        assert_eq!(result["progress"]["pr_url"], "pr_url 1");
        assert_eq!(result["progress"]["step"], failed);
        assert_eq!(result["armed"], failed == "disarm");
        assert_eq!(result["held"], held);
        assert_eq!(result["holds"], if held { json!(["task: stay unarmed"]) } else { json!([]) });
        assert!(result["errors"].as_array().unwrap().contains(&json!(FAILED)));
        if want == "partial" {
            assert_eq!(result["remaining"], "disarm the merge");
            assert_eq!(result["progress"]["merge_state"], if state == "unknown" { "unknown" } else { "armed" });
            assert_eq!(result["errors"].as_array().unwrap().len(), 2);
        } else {
            assert_eq!(result["progress"]["merge_state"], "disarmed");
        }
        let steps = steps.borrow();
        assert_eq!(steps.iter().filter(|step| step.as_str() == "disarm").count(), usize::from(failed == "arm"));
    }
}

/// A failed publication step keeps the exact checked head and phase for a conductor to resume by hand.
#[tokio::test]
async fn code_change_publication_step_failure_keeps_progress() {
    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let (script, args) = common_trails()
        .into_iter()
        .find(|(script, _)| ants_trail::check(script).unwrap().name == "code-change")
        .unwrap();
    let trails = HashMap::from([("code-change".to_owned(), script)]);
    let overwrite = |call: &Call, value: &mut Value| {
        if call.args["label"] == "check 1" {
            value["head"] = json!("fixed head");
        }
    };
    let mut drive = Drive::new(&worker, &trails, None);
    drive.well = true;
    drive.fail_step = Some("publish");
    drive.override_reply = Some(&overwrite);
    let Status::Done { result } = drive.run("code-change", args, &[]).await else { panic!("did not end") };
    assert_eq!(result["outcome"], "step-failed");
    assert_eq!(result["progress"]["phase"], "publish");
    assert_eq!(result["progress"]["head"], "fixed head");
    assert_eq!(result["progress"]["branch"], "branch 1");
    assert_eq!(result["progress"]["merge_state"], "unknown");
    assert_eq!(result["armed"], true);
    assert!(result["remaining"].as_str().unwrap().contains("may exist and may be armed"));
}

#[tokio::test]
async fn code_change_retries_unusable_reviews_and_stops_before_checking() {
    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let (script, args) = common_trails()
        .into_iter()
        .find(|(script, _)| ants_trail::check(script).unwrap().name == "code-change")
        .unwrap();
    let trails = HashMap::from([("code-change".to_owned(), script)]);
    for (first, second, approved, outcome) in [
        (Some("different"), Some("different"), true, "no-verdict"),
        (None, None, true, "no-verdict"),
        (Some("different"), None, true, "no-verdict"),
        (Some("different"), Some("head 1"), true, "done"),
        (None, Some("head 1"), true, "done"),
        (Some("HEAD 1"), None, true, "done"),
        (Some("head 1"), None, false, "rejected"),
    ] {
        let reads = std::cell::RefCell::new(Vec::new());
        let overwrite = |call: &Call, value: &mut Value| {
            let label = call.args["label"].as_str().unwrap();
            if label.starts_with("read ") {
                let prompt = call.args["prompt"].as_str().unwrap();
                assert!(prompt.contains("at exactly head 1"), "{prompt}");
                assert!(call.args["schema"]["properties"].get("head").is_some());
                reads.borrow_mut().push(label.to_owned());
                let head = if label == "read 1" { first } else { second };
                if let Some(head) = head {
                    value["head"] = json!(head);
                    value["approved"] = json!(approved);
                    value["comments"] = json!("review comments");
                } else if label != "read 1" {
                    value["head"] = json!("different");
                }
            }
            if label.starts_with("check") {
                assert_ne!(outcome, "no-verdict", "a missing verdict must stop before checking");
                let prompt = call.args["prompt"].as_str().unwrap();
                for text in [
                    "First read CI on this exact head",
                    "run nothing locally",
                    "at most one on this machine",
                    "scripts/check-slot.sh",
                    "FORAGE_CHECK_NOLOCK",
                    r#"L=/tmp/ants-trail-check.lock; until mkdir $L 2>/dev/null; do p=$(cat $L/pid 2>/dev/null); [ -n "$p" ] && ! kill -0 $p 2>/dev/null && rm -rf $L; sleep 30; done; echo $$ > $L/pid; trap 'rm -rf $L' EXIT"#,
                ] {
                    assert!(prompt.contains(text), "{text}: {prompt}");
                }
            }
        };
        let mut drive = Drive::new(&worker, &trails, None);
        drive.well = true;
        drive.override_reply = Some(&overwrite);
        if first.is_none() {
            drive.fail_step = Some("read 1");
        } else if first == Some("different") && second.is_none() {
            drive.fail_step = Some("read 1 again 2");
        }
        let mut inputs = args.clone();
        inputs["rounds"] = json!(1);
        let Status::Done { result } = drive.run("code-change", inputs, &[]).await else { panic!("did not end") };
        assert_eq!(result["outcome"], outcome, "{first:?} / {second:?}: {result}");
        let reads = reads.borrow();
        if first.is_none() {
            assert!(reads.iter().all(|read| read != "read 1"), "{reads:?}");
            assert!(reads.iter().any(|read| read == "read 1 again 2"), "{reads:?}");
        } else if first == Some("different") && second.is_none() {
            assert_eq!(&*reads, &["read 1"]);
        } else if first == Some("different") {
            assert_eq!(&*reads, &["read 1", "read 1 again 2"]);
        } else {
            assert_eq!(&*reads, &["read 1"]);
        }
    }
}

#[tokio::test]
async fn code_change_preserves_publication_holds_and_errors() {
    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let (script, args) = common_trails()
        .into_iter()
        .find(|(script, _)| ants_trail::check(script).unwrap().name == "code-change")
        .unwrap();
    let trails = HashMap::from([("code-change".to_owned(), script)]);
    for (pr, remote, hold, state, outcome, remaining) in [
        (
            "",
            "different",
            Some("task: do not push"),
            "disarmed",
            "held",
            "resolve open holds before publishing or arming",
        ),
        (
            "pr 1",
            "different",
            Some("task: do not push"),
            "disarmed",
            "held",
            "resolve open holds before publishing or arming",
        ),
        (
            "pr 1",
            "different",
            Some("task: do not push"),
            "armed",
            "held",
            "resolve open holds before publishing or arming",
        ),
        (
            "pr 1",
            "head 1",
            Some("task: open the PR but stay unarmed"),
            "disarmed",
            "held",
            "resolve open holds before publishing or arming",
        ),
        ("", "head 1", None, "disarmed", "partial", "open or locate the pull request"),
        ("", "different", None, "disarmed", "head-moved", "open or locate the pull request"),
    ] {
        let steps = std::cell::RefCell::new(Vec::new());
        let overwrite = |call: &Call, value: &mut Value| {
            let label = call.args["label"].as_str().unwrap();
            steps.borrow_mut().push(label.to_owned());
            if label == "change 1" {
                code_change_publication_hold_change(call, value, hold);
            }
            if label == "read 1" || label == "check 1" {
                let prompt = call.args["prompt"].as_str().unwrap();
                assert_eq!(prompt.contains("/shared/checkout"), hold == Some("task: do not push"), "{prompt}");
                assert_eq!(prompt.contains("The branch was not pushed"), hold == Some("task: do not push"), "{prompt}");
            }
            if label == "publish" {
                value["pr_url"] = json!(pr);
                value["head"] = json!(remote);
                value["merge_state"] = json!(state);
                value["holds"] = if let Some(hold) = hold { json!([hold]) } else { json!([]) };
                value["errors"] = json!(["publication error"]);
            }
            if label == "disarm" {
                value["armed"] = json!(false);
            }
        };
        let mut drive = Drive::new(&worker, &trails, None);
        drive.well = true;
        drive.override_reply = Some(&overwrite);
        let Status::Done { result } = drive.run("code-change", args.clone(), &[]).await else { panic!("did not end") };
        assert_eq!(result["outcome"], outcome, "{pr} / {remote}: {result}");
        assert_eq!(result["remaining"], remaining);
        assert_eq!(result["errors"], json!(["publication error"]));
        assert_eq!(result["held"], hold.is_some());
        assert_eq!(result["holds"], if let Some(hold) = hold { json!([hold]) } else { json!([]) });
        if hold.is_some() {
            assert_eq!(result["pushed"], remote);
        }
        let steps = steps.borrow();
        assert!(!steps.iter().any(|step| step == "arm"), "{steps:?}");
        assert_eq!(steps.iter().any(|step| step == "disarm"), state == "armed");
    }
}

fn code_change_publication_hold_change(call: &Call, value: &mut Value, hold: Option<&str>) {
    let prompt = call.args["prompt"].as_str().unwrap();
    for text in [
        "Before the first push",
        "latest task notes",
        "PR discussion",
        "commit without pushing",
        "checkout path",
        "Only a hold that forbids pushing stops the push",
        "open the PR but stay unarmed",
    ] {
        assert!(prompt.contains(text), "{text}: {prompt}");
    }
    assert_eq!(call.args["schema"]["properties"]["pushed"]["type"], "boolean");
    if let Some(hold) = hold {
        value["holds"] = json!([hold]);
    }
    if hold == Some("task: do not push") {
        value["checkout"] = json!("/shared/checkout");
        value["pushed"] = json!(false);
    } else {
        value["checkout"] = json!("");
        value["pushed"] = json!(true);
    }
}

/// A pending CI is read once more, without waiting or progress notes; a second pending answer ends the review.
#[tokio::test]
async fn review_pr_ci_wait_rechecks_once_without_blocking() {
    use std::cell::RefCell;

    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let (script, mut args) =
        common_trails().into_iter().find(|(script, _)| script.contains("\"name\": \"review-pr\"")).unwrap();
    args["check_waits"] = json!(6);
    args["head"] = json!(REVIEW_HEAD);
    let trails = HashMap::from([("review-pr".to_owned(), script)]);
    for (initial, again, want, labels) in [
        ("pending", "pending", "checks-unfinished", vec!["ci", "ci wait 1"]),
        ("pending", "success", "approve", vec!["ci", "ci wait 1"]),
        ("pending", "different", "retry", vec!["ci", "ci wait 1"]),
        ("pending", "failure", "checks-unfinished", vec!["ci", "ci wait 1", "checks"]),
        ("pending", "missing", "checks-unfinished", vec!["ci", "ci wait 1", "checks"]),
        ("success", "", "approve", vec!["ci"]),
        ("failure", "", "checks-unfinished", vec!["ci", "checks"]),
        ("missing", "", "checks-unfinished", vec!["ci", "checks"]),
        ("different", "", "retry", vec!["ci"]),
    ] {
        let seen = RefCell::new(Vec::new());
        let overwrite = |call: &Call, value: &mut Value| {
            let step = call.args["label"].as_str().unwrap();
            if step == "ci" || step.starts_with("ci wait") || step == "checks" {
                seen.borrow_mut().push(step.to_owned());
            }
            if value.get("head").is_some() {
                value["head"] = json!(REVIEW_HEAD);
            }
            if step == "post" {
                assert_eq!(want, "approve", "{initial}/{again}: no verdict while CI is unsettled");
            }
            if step == "ci" || step.starts_with("ci wait") {
                let state = if step == "ci" { initial } else { again };
                assert!(!state.is_empty(), "{initial}: unexpected extra CI step {step}");
                if state == "different" {
                    value["head"] = json!("different");
                } else {
                    value["state"] = json!(state);
                }
                value["checks"] = json!(["lint: running"]);
                let prompt = call.args["prompt"].as_str().unwrap();
                assert!(prompt.contains(REVIEW_HEAD), "{prompt}");
                if step == "ci" {
                    assert!(!prompt.contains("sleep"), "{prompt}");
                    assert!(!prompt.contains("note"), "{prompt}");
                }
                if step == "ci wait 1" {
                    for text in [
                        "one non-blocking current-state query",
                        "read the CI status once now, then reply at once",
                        "Do not sleep, wait, poll repeatedly, or post progress notes.",
                        "Reply with one JSON object and nothing else (no prose, no code fence)",
                    ] {
                        assert!(prompt.contains(text), "{text}: {prompt}");
                    }
                    assert!(!prompt.contains("sleep 30"));
                    assert!(!prompt.contains("at most eight minutes"));
                }
            }
            if step == "checks" {
                value["started"] = json!(false);
            }
        };
        let mut drive = Drive::new(&worker, &trails, None);
        drive.well = true;
        drive.override_reply = Some(&overwrite);
        let Status::Done { result } = drive.run("review-pr", args.clone(), &[]).await else {
            panic!("review-pr did not end")
        };
        assert_eq!(result["outcome"], want, "{initial}/{again}: {result}");
        assert_eq!(*seen.borrow(), labels, "{initial}/{again}: {result}");
        if initial == "pending" && again == "pending" {
            assert_eq!(result["pending"], json!({"ci": format!("pull request 64 at {REVIEW_HEAD}")}));
            assert_eq!(result["not_run"], format!("CI still running at {REVIEW_HEAD}: lint: running"));
        }
        if want == "approve" {
            assert_eq!(result["head"], REVIEW_HEAD);
            assert!(result["reason"].as_str().unwrap().contains("CI at"));
            assert!(result["reason"].as_str().unwrap().contains(REVIEW_HEAD));
        }
    }
}

/// A CI failure starts the detached local check; its exit status and failures decide the verdict.
#[tokio::test]
async fn review_pr_ci_failure_runs_the_local_check() {
    use std::cell::RefCell;

    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let (script, mut args) =
        common_trails().into_iter().find(|(script, _)| script.contains("\"name\": \"review-pr\"")).unwrap();
    args["head"] = json!(REVIEW_HEAD);
    args["check_waits"] = json!(1);
    let trails = HashMap::from([("review-pr".to_owned(), script)]);
    for (local, failures, want) in [(0, vec![], "approve"), (1, vec!["lint failed"], "changes"), (1, vec![], "changes")]
    {
        let seen = RefCell::new(Vec::new());
        let overwrite = |call: &Call, value: &mut Value| {
            let step = call.args["label"].as_str().unwrap();
            if value.get("head").is_some() {
                value["head"] = json!(REVIEW_HEAD);
            }
            match step {
                "ci" => {
                    value["state"] = json!("failure");
                    value["checks"] = json!(["lint: failure"]);
                    value["failures"] = json!(["CI lint failed"]);
                }
                "checks" => {
                    let prompt = call.args["prompt"].as_str().unwrap();
                    assert!(prompt.contains("CI lint failed"), "{prompt}");
                    assert!(prompt.contains("detached, then reply at once"), "{prompt}");
                    assert!(prompt.contains("scripts/check.sh"), "{prompt}");
                    assert!(prompt.contains("~/.local/bin/ants-build"), "{prompt}");
                    value["started"] = json!(true);
                    value["workdir"] = json!("/tmp/review");
                    value["log"] = json!("/tmp/review/output.log");
                    value["exit_file"] = json!("/tmp/review/exit");
                }
                "checks wait 1" => {
                    let prompt = call.args["prompt"].as_str().unwrap();
                    assert!(prompt.contains("/tmp/review/output.log"), "{prompt}");
                    assert!(prompt.contains("/tmp/review/exit"), "{prompt}");
                    value["exited"] = json!(true);
                    value["exit_code"] = json!(local);
                    value["failures"] = json!(failures);
                }
                "post" => {
                    let prompt = call.args["prompt"].as_str().unwrap();
                    assert!(prompt.contains(&format!("--commit {REVIEW_HEAD}")), "{prompt}");
                }
                _ => {}
            }
            seen.borrow_mut().push(step.to_owned());
        };
        let mut drive = Drive::new(&worker, &trails, None);
        drive.well = true;
        drive.override_reply = Some(&overwrite);
        let Status::Done { result } = drive.run("review-pr", args.clone(), &[]).await else {
            panic!("review-pr did not end");
        };
        assert_eq!(result["outcome"], want, "{local}/{failures:?}: {result}");
        let seen = seen.borrow();
        assert_eq!(seen.iter().filter(|step| step.as_str() == "understand").count(), 1);
        assert_eq!(seen.iter().filter(|step| step.as_str() == "diff").count(), 1);
        assert_eq!(
            seen.iter()
                .filter(|step| ["ci", "checks", "checks wait 1", "post"].contains(&step.as_str()))
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["ci", "checks", "checks wait 1", "post"],
            "{local}/{failures:?}: {result}"
        );
        assert_eq!(result["head"], REVIEW_HEAD);
        if local == 0 {
            assert!(result["reason"].as_str().unwrap().contains("CI at"));
        } else if failures.is_empty() {
            assert_eq!(result["reason"], "checks exited 1; log /tmp/review/output.log");
        } else {
            assert_eq!(result["reason"], "lint failed");
        }
    }
}

/// A URL and a number share one safe worktree; an unfinished local check can be found on a later run.
#[tokio::test]
async fn review_pr_url_reuses_the_unfinished_local_check() {
    use std::cell::RefCell;

    let worker = Worker::new(env!("CARGO_BIN_EXE_ants-node"));
    let (script, mut args) =
        common_trails().into_iter().find(|(script, _)| script.contains("\"name\": \"review-pr\"")).unwrap();
    args["head"] = json!(REVIEW_HEAD);
    args["check_waits"] = json!(1);
    let trails = HashMap::from([("review-pr".to_owned(), script)]);
    let work = format!("/tmp/review-64-{REVIEW_HEAD}");
    for pr in ["64", "https://anthub.quangle.net/quang/ants#64", "https://github.com/quanghle/ants/pull/64?x=1"] {
        args["pr"] = json!(pr);
        for exited in [false, true] {
            let seen = RefCell::new(Vec::new());
            let overwrite = |call: &Call, value: &mut Value| {
                let step = call.args["label"].as_str().unwrap();
                if value.get("head").is_some() {
                    value["head"] = json!(REVIEW_HEAD);
                }
                match step {
                    "ci" => {
                        value["state"] = json!("failure");
                        value["failures"] = json!([]);
                    }
                    "checks" => {
                        let prompt = call.args["prompt"].as_str().unwrap();
                        assert!(prompt.contains(&format!("{work} already holds a check of that head")), "{prompt}");
                        assert!(prompt.contains("instead of starting another"), "{prompt}");
                        assert!(
                            prompt.contains(&format!("git worktree add --detach {work} {REVIEW_HEAD}")),
                            "{prompt}"
                        );
                        if pr.contains("://") {
                            assert!(!prompt.contains(&format!("/tmp/review-{pr}")), "{prompt}");
                        }
                        value["started"] = json!(true);
                        value["workdir"] = json!(work);
                        value["log"] = json!(format!("{work}/output.log"));
                        value["exit_file"] = json!(format!("{work}/exit"));
                        value["ran"] = json!(["scripts/check.sh"]);
                    }
                    "checks wait 1" => {
                        let prompt = call.args["prompt"].as_str().unwrap();
                        assert!(prompt.contains(&format!("{work}/output.log")), "{prompt}");
                        assert!(prompt.contains(&format!("{work}/exit")), "{prompt}");
                        value["exited"] = json!(exited);
                        value["exit_code"] = json!(if exited { 0 } else { -1 });
                    }
                    "post" => assert!(exited, "no verdict while a local check runs"),
                    _ => {}
                }
                seen.borrow_mut().push(step.to_owned());
            };
            let mut drive = Drive::new(&worker, &trails, None);
            drive.well = true;
            drive.override_reply = Some(&overwrite);
            let Status::Done { result } = drive.run("review-pr", args.clone(), &[]).await else {
                panic!("review-pr did not end")
            };
            let seen = seen.borrow();
            assert_eq!(
                seen.iter()
                    .filter(|step| ["ci", "checks", "checks wait 1", "post"].contains(&step.as_str()))
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                if exited {
                    vec!["ci", "checks", "checks wait 1", "post"]
                } else {
                    vec!["ci", "checks", "checks wait 1"]
                },
                "{pr}/{exited}: {result}"
            );
            assert_eq!(result["outcome"], if exited { "approve" } else { "checks-unfinished" });
            assert_eq!(result["head"], REVIEW_HEAD);
            if !exited {
                assert_eq!(
                    result["pending"],
                    json!({"workdir": work, "log": format!("{work}/output.log"), "exit_file": format!("{work}/exit")})
                );
                assert!(result["not_run"].as_str().unwrap().contains(&format!("{work}/exit")));
            }
        }
    }
}
