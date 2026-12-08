//! A run's moves and who made them: a goto()'s outcome and reason, the route changes an ant answering a step asks with
//! change_route (a detour, a switch, a switch and return), held until the step is answered and kept across a restart,
//! refused as the trail's meta or the route says, a run started answering a step shown as a detour of its ant's, and
//! the moves the map keeps of them.

use ants_proto::{ChangeKind, LegVia, MoveKind, Mover, RouteChange};

use super::children::human_origin;
use super::nested::{channel_outbox, serve, started};
use super::tip_tools::ant_mcp_sending;
use super::*;

/// Save `script` as the trail `name` with `waypoints` in `dir`, each place with the outcomes listed, separated by commas, taking route
/// changes as `route_changes` says.
fn save(dir: &Path, name: &str, waypoints: &[(&str, &str)], route_changes: Option<&str>, script: &str) {
    let mut meta = json!({"name": name, "description": "a test", "phases": []});
    if !waypoints.is_empty() {
        let places = waypoints.iter().map(|(at, outcomes)| {
            let outcomes: serde_json::Map<String, Value> = outcomes
                .split_terminator(',')
                .map(|outcome| (outcome.to_owned(), json!(format!("an {outcome}"))))
                .collect();
            ((*at).to_owned(), json!({"description": format!("the place {at}"), "outcomes": outcomes}))
        });
        meta["waypoints"] = Value::Object(places.collect());
    }
    if let Some(route_changes) = route_changes {
        meta["route_changes"] = json!(route_changes);
    }
    std::fs::write(dir.join(format!("{name}.py")), format!("meta = {meta}\n{script}")).unwrap();
}

/// The notice the recipient of `step` sends asking its run for `change`.
fn asking(step: &Envelope, change: RouteChange) -> Envelope {
    let mut notice = step.step_notice(step.to.clone(), NoticeKind::RouteChange, "[ants] a route change");
    notice.route_change = Some(Box::new(change));
    notice
}

/// A change of `kind` to the saved trail `trail`, for `reason`.
fn change(kind: ChangeKind, trail: &str, reason: &str) -> RouteChange {
    RouteChange {
        kind,
        trail: Some(trail.parse().unwrap()),
        at: None,
        state: None,
        return_at: None,
        reason: reason.to_owned(),
        run: None,
    }
}

/// The move that led to each leg of `header`'s route, but the first: its kind, who made it, its reason and outcome.
fn moves(header: &TrailRun) -> Vec<LegVia> {
    header.route.iter().skip(1).map(|leg| leg.via.clone()).collect()
}

fn via(kind: MoveKind, by: Option<&str>, reason: &str, outcome: Option<&str>) -> LegVia {
    LegVia {
        kind,
        by: by.map_or(Mover::Script, |by| Mover::Ant { ant: ant(by) }),
        reason: Some(reason.to_owned()),
        outcome: outcome.map(str::to_owned),
    }
}

const TRIAGE: &str = r#"
async def intake(args):
    bug = await agent("what broke?", ant="dev")
    try:
        await goto("fix", outcome="chore", reason="not one")
    except RuntimeError as e:
        refused = str(e)
    await goto("fix", state={"bug": bug, "refused": refused}, outcome="bug", reason="a crash to fix")

async def report(state):
    return {"reported": state}
"#;

const FIX: &str = r#"
patch = await agent(f"fix {args['bug']}", ant="dev")
await agent("never sent", ant="dev")
"#;

#[tokio::test]
async fn a_goto_and_a_switch_are_recorded_with_who_made_them_and_why() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-moves-switch");
    save(&dir, "triage", &[("intake", "bug"), ("report", "")], None, TRIAGE);
    save(&dir, "fix", &[], None, FIX);
    save(&dir, "release", &[], None, "await agent(f\"release {args}\", ant=\"ops\")\n");
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    let thread = ThreadId::generate();
    let mut status = lead.client.subscribe(subject::status(&ant("lead"), &thread)).await.unwrap();
    let run = lead.start_saved("triage", human_origin(), TrailLimits::default(), thread.clone()).await;
    let asked = lead.step().await;
    assert!(lead.reply(&asked, "crash").await);

    let fixing = lead.step().await;
    assert_eq!(fixing.text, "fix crash");
    let call = fixing.trail_step.as_ref().unwrap().call;
    assert!(lead.trails.take(&asking(&fixing, change(ChangeKind::Switch, "release", "fixed upstream"))).await.unwrap());
    let held = lead.notes(&thread, 3).await;
    assert_eq!(held[2], format!("dev asks a switch to release once step {call} is answered: fixed upstream"));
    assert!(lead.reply(&fixing, "upstream").await);
    let releasing = lead.step().await;
    assert_eq!(
        releasing.text, "release upstream",
        "the step's answer is the trail's input; the leg it left sends no step"
    );
    assert!(lead.reply(&releasing, "v2").await);
    assert_eq!(lead.result(&run).await, json!("v2"));

    let header = lead.header(&run).await;
    let expected = [
        via(MoveKind::Goto, None, "a crash to fix", Some("bug")),
        via(MoveKind::Switch, Some("dev"), "fixed upstream", None),
    ];
    assert_eq!(moves(&header), expected);
    let refused = header.route[1].args["refused"].as_str().unwrap();
    assert!(refused.contains("goto() takes an outcome its place declares: place triage@intake declares no outcome \"chore\"; its outcomes are bug"), "{refused}");
    assert_eq!(header.route[0].outcome.as_deref(), Some("bug"), "the leg left records its outcome");
    let route = "triage@intake -[bug: a crash to fix]-> fix -[switch by dev: fixed upstream]-> release";
    assert_eq!(header.route_text(), route);
    let notes = lead.notes(&thread, 4).await;
    assert_eq!(notes[1], "route: triage@intake -[bug: a crash to fix]-> fix");
    assert_eq!(notes[3], format!("route: {route}"));
    let mut told = Vec::new();
    while told.len() < 2 {
        let event = tokio::time::timeout(Duration::from_secs(10), status.next()).await.expect("a status").unwrap();
        let event: StatusEvent = serde_json::from_slice(&event.payload).unwrap();
        if let StatusUpdate::Leg { leg, via, .. } = event.update
            && leg > 0
        {
            told.push(via.expect("a leg after the first tells its move"));
        }
    }
    assert_eq!(told, expected, "status updates tell each move");
    std::fs::remove_dir_all(&dir).unwrap();
}

const WORK: &str = r#"
first = await agent("first", ant="dev")
second = await agent("second", ant="dev")
[first, second]
"#;

#[tokio::test]
async fn a_detour_runs_before_the_step_s_answer_goes_on_unchanged_and_later_steps_see_it() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-moves-detour");
    save(&dir, "work", &[], None, WORK);
    save(&dir, "lint", &[], None, "await agent(f\"lint {args}\", ant=\"ops\")\n");
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    let thread = ThreadId::generate();
    let run = lead.start_saved("work", human_origin(), TrailLimits::default(), thread.clone()).await;
    let first = lead.step().await;
    let call = first.trail_step.as_ref().unwrap().call;
    let mut detour = change(ChangeKind::Detour, "lint", "style first");
    detour.state = Some(json!("src"));
    assert!(lead.trails.take(&asking(&first, detour)).await.unwrap());
    assert!(lead.reply(&first, "one").await);

    let linting = lead.step().await;
    assert_eq!(linting.text, "lint src", "the detour's state is its input");
    let child = linting.trail_step.as_ref().unwrap().run.clone();
    assert_ne!(child, run, "a detour is a run of its own");
    assert!(lead.reply(&linting, "clean").await);
    let second = lead.step().await;
    let block = format!(
        "second\n\nDetours taken on this run, by the ants answering its steps:\n- trail lint by dev, answering step \
         {call}: style first. Result: done: clean"
    );
    assert_eq!(second.text, block, "later steps carry the detours taken");
    assert!(lead.reply(&second, "two").await);
    assert_eq!(lead.result(&run).await, json!(["one", "two"]), "the script took the step's answer unchanged");

    let header = lead.header(&run).await;
    assert_eq!(header.route.len(), 1, "a detour is no leg");
    let [taken] = &header.detours[..] else { panic!("{:?}", header.detours) };
    assert_eq!((taken.call, &taken.by, &taken.run, taken.nested), (call, &ant("dev"), &child, false));
    assert_eq!(taken.result.as_deref(), Some("done: clean"));
    assert_eq!(header.route_text(), "work (detour lint by dev: style first)");
    assert_eq!(header.steps, 4, "the detour counts a step, as a trail() call does");
    let notes = lead.notes(&thread, 4).await;
    assert!(notes[1].starts_with(&format!("dev asks a detour to lint once step {call} is answered")), "{notes:?}");
    assert!(
        notes[2].starts_with(&format!("dev takes a detour to lint answering step {call}, run {child}")),
        "{notes:?}"
    );
    assert_eq!(notes[3], format!("The detour to lint that dev took answering step {call} ended: done: clean"));
    std::fs::remove_dir_all(&dir).unwrap();
}

const INTAKE: &str = r#"
async def intake(args):
    await agent("what broke?", ant="dev")
    await agent("never sent", ant="dev")

async def report(state):
    return {"reported": state}
"#;

#[tokio::test]
async fn a_switch_and_return_comes_back_at_its_return_point_with_the_route_s_result_across_a_restart() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-moves-return");
    save(&dir, "triage", &[("intake", "bug"), ("report", "")], None, INTAKE);
    save(&dir, "bisect", &[], None, "await agent(f\"bisect {args['test']}\", ant=\"dev\")\n");
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    let thread = ThreadId::generate();
    let run = lead.start_saved("triage", human_origin(), TrailLimits::default(), thread.clone()).await;
    let asked = lead.step().await;
    let mut there_and_back = change(ChangeKind::SwitchAndReturn, "bisect", "flaky test, bisect first");
    (there_and_back.state, there_and_back.return_at) = (Some(json!({"test": "login"})), Some("report".to_owned()));
    assert!(lead.trails.take(&asking(&asked, there_and_back)).await.unwrap());
    let runs = DirectKv::new(&lead.js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    let session: TrailSession =
        serde_json::from_slice(&runs.get(trail_session_key(&ant("lead"), &run)).await.unwrap().unwrap()).unwrap();
    assert_eq!(session.changes.len(), 1, "the request is stored before it is taken");

    drop(lead);
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    assert!(lead.reply(&asked, "crash").await, "a restarted conductor still holds the request");
    let bisecting = lead.step().await;
    assert_eq!(bisecting.text, "bisect login");
    assert_eq!(lead.header(&run).await.returns.len(), 1, "the return point is kept while the route goes on");
    assert!(lead.reply(&bisecting, "commit abc").await);
    assert_eq!(lead.result(&run).await, json!({"reported": "commit abc"}), "back at report with the route's result");

    let header = lead.header(&run).await;
    let expected = [
        via(MoveKind::Switch, Some("dev"), "flaky test, bisect first", None),
        via(MoveKind::Return, Some("dev"), "flaky test, bisect first", None),
    ];
    assert_eq!(moves(&header), expected, "{:?}", header.route);
    assert_eq!(header.route.last().unwrap().at.as_deref(), Some("report"));
    assert!(header.returns.is_empty(), "the return point is used");
    assert!(lead.sends_no_step(Duration::from_millis(300)).await);
    std::fs::remove_dir_all(&dir).unwrap();
}

const ASKS: &str = r#"
a = await agent("a", ant="dev")
b = await agent("b", ant="dev")
[a, b]
"#;

#[tokio::test]
async fn a_route_change_the_trail_or_route_does_not_take_is_refused_and_the_script_takes_the_step_s_answer() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-moves-refused");
    save(&dir, "fixed", &[], Some("off"), ASKS);
    save(&dir, "navigated", &[], Some("ask"), ASKS);
    save(&dir, "open", &[("start", "")], None, "async def start(args):\n    return await agent(\"a\", ant=\"dev\")\n");
    save(&dir, "lint", &[], None, "await agent(\"lint\", ant=\"ops\")\n");
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;

    for (trail, why) in [
        ("fixed", "takes no route changes: its meta's route_changes is off"),
        ("navigated", "puts route changes to the run's navigator (its meta's route_changes is ask), which runs do not"),
    ] {
        let run = lead.start_saved(trail, human_origin(), TrailLimits::default(), ThreadId::generate()).await;
        let step = lead.step().await;
        assert!(lead.trails.take(&asking(&step, change(ChangeKind::Detour, "lint", "style"))).await.unwrap());
        let told = lead.notes(&step.thread_id, 1).await;
        let refused = format!("The detour to lint that dev asked answering step 0 of run {run} is refused: ");
        assert!(told[0].starts_with(&refused) && told[0].contains(why), "told the asking ant: {told:?}");
        let header = lead.header(&run).await;
        assert!(lead.notes(&header.thread, 2).await.contains(&told[0]), "and noted on the run's thread");
        assert!(lead.reply(&step, "A").await);
        let next = lead.step().await;
        assert_eq!(next.text, "b", "the run goes on as it was");
        assert!(lead.reply(&next, "B").await);
        assert_eq!(lead.result(&run).await, json!(["A", "B"]));
    }

    let run = lead.start_saved("open", human_origin(), TrailLimits::default(), ThreadId::generate()).await;
    let step = lead.step().await;
    let mut again = change(ChangeKind::Switch, "open", "once more");
    again.at = Some("start".to_owned());
    assert!(lead.trails.take(&asking(&step, again)).await.unwrap());
    let mut unreasoned = change(ChangeKind::Detour, "lint", " ");
    unreasoned.reason = " ".to_owned();
    assert!(lead.trails.take(&asking(&step, unreasoned)).await.unwrap());
    let told = lead.notes(&step.thread_id, 1).await;
    assert!(told[0].contains("is refused: a route change takes a reason"), "{told:?}");
    assert!(lead.reply(&step, "A").await);
    assert_eq!(lead.result(&run).await, json!("A"), "the refused switch leaves the script its answer");
    let told = lead.notes(&step.thread_id, 2).await;
    assert!(told[1].contains("is refused: the run entered trail open at waypoint start before"), "{told:?}");
    assert_eq!(lead.header(&run).await.route.len(), 1);

    let other = lead.start_saved("open", human_origin(), TrailLimits::default(), ThreadId::generate()).await;
    let step = lead.step().await;
    let mut late = step.step_notice(ant("ops"), NoticeKind::RouteChange, "[ants] not the step's");
    late.route_change = Some(Box::new(change(ChangeKind::Detour, "lint", "not mine to ask")));
    lead.trails.take(&late).await.unwrap();
    assert!(lead.reply(&step, "A").await);
    assert_eq!(lead.result(&other).await, json!("A"), "only the step's recipient asks its run");
    assert!(lead.header(&other).await.detours.is_empty());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn change_route_and_run_trail_answering_a_step_reach_its_conductor_with_their_reasons() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-moves-tools");
    let saved = dir.join("saved");
    std::fs::create_dir_all(&saved).unwrap();
    save(&saved, "work", &[], None, WORK);
    save(&saved, "lint", &[], None, "await agent(\"lint\", ant=\"ops\")\n");
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(saved.clone())).await;
    let (outbox, mut dev_sent) = channel_outbox();
    let (dev_trails, dev) = ant_mcp_sending(&server, "dev", &dir, &saved, outbox).await;
    let serving = serve(&dev_trails);
    let run = lead.start_saved("work", human_origin(), TrailLimits::default(), ThreadId::generate()).await;
    let step = lead.step().await;
    let asking_call = step.trail_step.as_ref().unwrap().call;
    let _held = dev.begin(&step);
    let client = mcp_client(&dev, &step.thread_id).await;

    let (ok, text) = call(&client, "change_route", json!({"kind": "detour", "trail": "lint", "reason": ""})).await;
    assert!(!ok && text.contains("a route change takes a reason"), "{text}");
    let long = "x".repeat(501);
    let (ok, text) = call(&client, "change_route", json!({"kind": "switch", "trail": "lint", "reason": long})).await;
    assert!(!ok && text.contains("a move's reason has at most 500"), "{text}");
    let asked = json!({"kind": "switch_and_return", "trail": "lint", "reason": "lint first"});
    let (ok, text) = call(&client, "change_route", asked).await;
    assert!(!ok && text.contains("return_at"), "{text}");
    let (ok, text) = call(&client, "run_trail", json!({"name": "lint"})).await;
    assert!(!ok && text.contains("takes a `reason`"), "{text}");

    let detour = json!({"kind": "detour", "trail": "lint", "reason": "style first"});
    let (ok, text) = call(&client, "change_route", detour).await;
    assert!(ok && text.starts_with(&format!("Asked run {run} of lead for a detour to lint.")), "{text}");
    let notice = next_notice(&mut dev_sent).await;
    assert_eq!((&notice.to, &notice.thread_id, notice.in_reply_to), (&ant("lead"), &step.thread_id, Some(step.id)));
    assert_eq!(notice.route_change.as_ref().unwrap().reason, "style first");
    assert!(lead.trails.take(&notice).await.unwrap());

    let (ok, text) = call(&client, "run_trail", json!({"name": "lint", "reason": "lint on my own"})).await;
    assert!(ok && text.contains("The step's run shows it on its route as a detour of this ant's."), "{text}");
    let nested = started(&text);
    let notice = next_notice(&mut dev_sent).await;
    assert_eq!(notice.route_change.as_ref().unwrap().run.as_ref(), Some(&nested));
    assert!(lead.trails.take(&notice).await.unwrap());
    let header = lead.header(&run).await;
    let [told] = &header.detours[..] else { panic!("{:?}", header.detours) };
    assert_eq!((told.call, &told.by, &told.run, told.nested), (asking_call, &ant("dev"), &nested, true));
    assert_eq!(told.reason, "lint on my own");
    assert_eq!(header.steps, 1, "a run of its own spends from the step's grant, not as a step of the run");

    let idle = Envelope::new(ants_test_support::human(), ant("dev"), "hello");
    let _idle = dev.begin(&idle);
    let other = mcp_client(&dev, &idle.thread_id).await;
    let (ok, text) = call(&other, "change_route", json!({"kind": "detour", "trail": "lint", "reason": "why"})).await;
    assert!(!ok && text.contains("change_route is for an ant answering a trail step"), "{text}");
    serving.abort();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The next route change notice `sent` carries.
async fn next_notice(sent: &mut mpsc::UnboundedReceiver<Envelope>) -> Envelope {
    loop {
        let out = tokio::time::timeout(Duration::from_secs(30), sent.recv()).await.expect("a notice").unwrap();
        if out.notice == Some(NoticeKind::RouteChange) {
            return out;
        }
    }
}

/// The moves the map keeps of `run`'s legs, `count` of them: each edge, kind and mover.
async fn on_the_map(lead: &Conductor, run: &RunId, count: u32) -> Vec<(String, MoveKind, Mover)> {
    let map = DirectKv::whole(&lead.js, None, ants_proto::TRAIL_MAP_BUCKET).await.unwrap();
    let mut moves = Vec::new();
    for leg in 0..count {
        let key = ants_proto::trail_map_move_key(&ant("lead"), run, leg);
        let value = map.get(&key).await.unwrap().unwrap_or_else(|| panic!("no move {key}"));
        let Some(ants_proto::MapRecord::Move(taken)) = ants_proto::MapRecord::read(&key, &value) else {
            panic!("{key}")
        };
        moves.push((taken.edge.to_string(), taken.kind, taken.by));
    }
    moves
}

/// The script of the colony's trail `name` with `waypoints`, then `body`.
fn colony_trail(name: &str, waypoints: &[&str], body: &str) -> String {
    let mut meta = json!({"name": name, "description": "a test", "phases": []});
    if !waypoints.is_empty() {
        let places = waypoints.iter().map(|at| ((*at).to_owned(), json!({"description": format!("the place {at}")})));
        meta["waypoints"] = Value::Object(places.collect());
    }
    format!("meta = {meta}\n{body}")
}

#[tokio::test]
async fn the_map_keeps_a_switch_its_return_and_a_detour_with_who_moved_and_their_kinds() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    save_for_colony(&server, "triage", &colony_trail("triage", &["intake", "report"], INTAKE)).await;
    let bisect = "await agent(f\"bisect {args['test']}\", ant=\"dev\")\n";
    save_for_colony(&server, "bisect", &colony_trail("bisect", &[], bisect)).await;
    save_for_colony(&server, "lint", &colony_trail("lint", &[], "await agent(\"lint\", ant=\"ops\")\n")).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let run = lead.start_saved("triage", human_origin(), TrailLimits::default(), ThreadId::generate()).await;
    let asked = lead.step().await;
    let mut there_and_back = change(ChangeKind::SwitchAndReturn, "bisect", "bisect first");
    (there_and_back.state, there_and_back.return_at) = (Some(json!({"test": "login"})), Some("report".to_owned()));
    assert!(lead.trails.take(&asking(&asked, there_and_back)).await.unwrap());
    assert!(lead.reply(&asked, "crash").await);
    let bisecting = lead.step().await;
    assert!(lead.trails.take(&asking(&bisecting, change(ChangeKind::Detour, "lint", "style first"))).await.unwrap());
    assert!(lead.reply(&bisecting, "commit abc").await);
    let linting = lead.step().await;
    let detour = linting.trail_step.as_ref().unwrap().run.clone();
    assert!(lead.reply(&linting, "clean").await);
    assert_eq!(lead.result(&run).await, json!({"reported": "commit abc"}));

    let dev = Mover::Ant { ant: ant("dev") };
    let expected = [
        ("start -> triage@intake".to_owned(), MoveKind::Start, Mover::Script),
        ("triage@intake -> bisect".to_owned(), MoveKind::Switch, dev.clone()),
        ("bisect -> triage@report".to_owned(), MoveKind::Return, dev.clone()),
    ];
    assert_eq!(on_the_map(&lead, &run, 3).await, expected);
    let entered = [("start -> lint".to_owned(), MoveKind::Detour, dev)];
    assert_eq!(on_the_map(&lead, &detour, 1).await, entered, "a detour enters the map at its trail, by its ant");
}
