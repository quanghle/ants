//! Tests of `/trail`: starting a run after its limits are shown, run reports on a thread, and the jobs listing,
//! showing, starting, stopping and resuming as `ants trail` does, and tips.

use ants_proto::provider::{Origin, Starter};
use ants_proto::{
    Role, RunId, RunState, SavedTrail, Saver, TRAIL_RUNS_BUCKET, TRAIL_TIPS_BUCKET, TRAILS_BUCKET, TrailAction,
    TrailLeg, TrailOutcome, TrailRequest, TrailRun, TrailSource, TrailTip, Uuid, WaitingStep, subject,
};
use ants_test_support::trail_run;
use futures::StreamExt as _;
use serde_json::json;

use super::*;
use crate::connection::Nats;
use crate::test_support::live::{at, message, user};
use crate::tui::exec::Outcome;
use crate::tui::model::{Focus, Page};
use crate::tui::test_support::{model, screen};

fn done(result: Done) -> Outcome {
    Outcome { result: Ok(result), text: String::new(), quoting: None, answered: None }
}

/// The leg starting a run of `trail` with `script`.
fn first_leg(trail: &TrailName, script: &str) -> TrailLeg {
    TrailLeg {
        phases: Vec::new(),
        trail: Some(trail.clone()),
        local: false,
        at: None,
        script: script.to_owned(),
        args: json!(null),
        first_call: 0,
        started_at: Utc::now(),
        steps: 0,
        via: Default::default(),
        outcome: None,
    }
}

/// Send `text` from the bar of the view shown.
fn run(m: &mut Model, text: &str) -> Option<Action> {
    m.follow_drafts();
    m.ui.bar.focused = true;
    m.ui.bar.set_text(text);
    m.key(Key::Enter, at(1))
}

#[test]
fn trail_run_shows_what_the_run_may_spend_until_y_starts_it_and_another_key_leaves_it() {
    let mut m = model();
    let Some(Action::Run(
        exec::Job::Trail(Job::Plan { source: Source::Saved(trail), conductor, args, limits, thread }),
        _,
    )) = run(&mut m, r#"/trail run review @lead {"files": ["a.rs"]}"#)
    else {
        panic!("no plan")
    };
    assert_eq!((trail.as_str(), conductor, args), ("review", Some(user("lead")), Some(json!({"files": ["a.rs"]}))));
    assert_eq!((limits, thread), (TrailLimits::DEFAULT, None), "the default limits, on a new thread");
    let plan = start::Plan {
        name: "review".to_owned(),
        from: "saved for the colony by alice 1m ago".to_owned(),
        description: "Reviews each file".to_owned(),
        phases: vec!["review".to_owned()],
        source: TrailSource::Saved(trail),
    };
    let limits = TrailLimits::DEFAULT;
    let thread = ThreadId::generate();
    let start =
        start::Start { source: plan.source.clone(), args: json!(null), conductor: user("lead"), thread, limits };
    let planned = Planned { summary: start::summary(&plan, &user("lead"), None, &limits), start: start.clone() };
    let plan_done =
        || Done { line: "trail review".to_owned(), planned: Some(Box::new(planned.clone())), ..Done::default() };

    assert_eq!(m.outcome(done(plan_done())), None);
    let shown = screen(&m, 110, 30, at(2));
    for line in ["Start a run of a trail?", "trail review, saved for the colony by alice", "the run may spend at most:"]
    {
        assert!(shown.contains(line), "{line}: {shown}");
    }
    assert!(shown.contains(" start the run? y start · Esc not started"), "{shown}");
    assert_eq!(m.key(Key::Char('x'), at(2)), None);
    assert!(
        m.prompt.is_none() && !screen(&m, 110, 30, at(2)).contains("Start a run"),
        "another key leaves it unstarted"
    );

    m.outcome(done(plan_done()));
    assert_eq!(m.key(Key::Char('?'), at(2)), None);
    assert!(
        screen(&m, 110, 30, at(2)).contains("start the run its summary shows, then show its thread"),
        "the help lists its keys"
    );
    m.key(Key::Esc, at(2));
    assert!(
        m.help().is_none() && matches!(m.prompt, Some(crate::tui::model::Prompt::Start(_))),
        "the run waits on after the help"
    );
    let Some(Action::Run(exec::Job::Trail(Job::Start(asked)), _)) = m.key(Key::Char('y'), at(2)) else {
        panic!("no start")
    };
    assert_eq!(*asked, start);
    let started = Done { line: "started run".to_owned(), open: Some(start.thread.clone()), ..Done::default() };
    assert_eq!(m.outcome(done(started)), Some(Action::Open(start.thread.clone())), "its thread shows");
    assert!(matches!(m.page(), Page::Thread(page) if page.history.thread == start.thread));

    m.focus = Focus::View;
    assert_eq!(run(&mut m, "/trail runs"), Some(Action::Run(exec::Job::Trail(Job::Runs), "/trail runs".to_owned())));
    let Some(Action::Run(exec::Job::Trail(Job::Tips(args)), _)) = run(&mut m, "/trail tips review --all") else {
        panic!("no tips")
    };
    assert_eq!((args.name.as_str(), args.all), ("review", true));
    let listed = Done { line: "1 run".to_owned(), page: Some("RUN  TRAIL".to_owned()), ..Done::default() };
    assert_eq!(m.outcome(done(listed)), Some(Action::Page("RUN  TRAIL".to_owned())));
    let Some(Action::Run(exec::Job::Trail(Job::Stop(pick)), _)) = run(&mut m, "/trail stop 0190ab") else {
        panic!("no stop")
    };
    assert_eq!(pick.to_string(), "0190ab");
    let Some(Action::Run(exec::Job::Trail(Job::Resume { run: pick, limits }), _)) =
        run(&mut m, "/trail resume 0190ab --steps 80")
    else {
        panic!("no resume")
    };
    assert_eq!((pick.to_string(), limits.steps), ("0190ab".to_owned(), Some(80)));
}

/// A plan of a run of the saved trail `review` described by `description`, in two phases.
fn planned_review(description: &str) -> Planned {
    let plan = start::Plan {
        name: "review".to_owned(),
        from: "saved for the colony by alice 1m ago".to_owned(),
        description: description.to_owned(),
        phases: vec!["read".to_owned(), "review".to_owned()],
        source: TrailSource::Saved("review".parse().unwrap()),
    };
    let (limits, thread) = (TrailLimits::DEFAULT, ThreadId::generate());
    let start =
        start::Start { source: plan.source.clone(), args: json!(null), conductor: user("lead"), thread, limits };
    Planned { summary: start::summary(&plan, &user("lead"), None, &limits), start }
}

#[test]
fn the_box_of_a_run_to_start_cuts_a_long_description_and_keeps_the_conductor_thread_and_limits() {
    // A saved description is one line; one written over many is shown on one row all the same.
    let description: Vec<String> = (1..=20).map(|n| format!("line {n} of what the trail does")).collect();
    let planned = planned_review(&description.join("\n"));
    let shown = crate::test_support::render::rendered(100, 24, |f| planned.draw(f));
    for line in [
        "trail review, saved for the colony by alice",
        "line 1 of what the trail does line 2 of",
        "phases: read, review",
        "conductor lead, reporting on a new thread",
        "steps:",
        "at once:",
        "turns:",
        "wall time:",
        "compute:",
        "y starts it",
    ] {
        assert!(shown.contains(line), "{line}: {shown}");
    }
    assert!(!shown.contains("of the description"), "{shown}");

    let short = planned_review("Reviews each file");
    let shown = crate::test_support::render::rendered(100, 24, |f| short.draw(f));
    assert!(shown.contains("Reviews each file") && !shown.contains("of the description"), "{shown}");
    let shown = crate::test_support::render::rendered(100, 14, |f| short.draw(f));
    for line in ["conductor lead", "turns:", "wall time:", "explore:", "autopilot:", "compute:"] {
        assert!(shown.contains(line), "{line} at 14 rows: {shown}");
    }
    let shown = crate::test_support::render::rendered(100, 11, |f| short.draw(f));
    assert!(shown.contains("compute:") && !shown.contains("conductor"), "the limits go last: {shown}");
}

#[test]
fn trail_run_with_a_goal_shows_the_goal_whole_and_the_explore_budget_and_autopilot_chosen() {
    let mut m = model();
    let text = r#"/trail run --goal "triage the new issues" @lead --explore 3 --autopilot off"#;
    let Some(Action::Run(exec::Job::Trail(Job::Plan { source, conductor, args, limits, thread }), _)) =
        run(&mut m, text)
    else {
        panic!("no plan")
    };
    assert_eq!(
        (&source, conductor, args, thread),
        (&Source::Goal("triage the new issues".to_owned()), Some(user("lead")), None, None)
    );
    assert_eq!(limits, TrailLimits { explore: 3, autopilot: false, ..TrailLimits::DEFAULT });

    let goal: Vec<String> = (1..=30).map(|n| format!("goal{n:02}")).collect();
    let goal = goal.join(" ");
    let plan = start::goal_plan(&goal).unwrap();
    let start = start::Start {
        source: plan.source.clone(),
        args: json!(null),
        conductor: user("lead"),
        thread: ThreadId::generate(),
        limits,
    };
    let planned = Planned { summary: start::summary(&plan, &user("lead"), None, &limits), start };
    let shown = crate::test_support::render::rendered(100, 30, |f| planned.draw(f));
    for line in [
        "Start a run for a goal?",
        "goal: goal01",
        "goal30",
        "its first place chosen by its navigator",
        "conductor lead, reporting on a new thread",
        "explore:    3 moves",
        "autopilot:  off,",
        "y starts it",
    ] {
        assert!(shown.contains(line), "{line}: {shown}");
    }
    let rows = shown.lines().filter(|row| row.contains("goal")).count();
    assert!(rows >= 3, "a goal wider than the box wraps: {shown}");
    m.outcome(done(Done { line: "goal".to_owned(), planned: Some(Box::new(planned)), ..Done::default() }));
    let screen = screen(&m, 110, 30, at(2));
    assert!(screen.contains("Start a run for a goal?") && screen.contains(" start the run? y start"), "{screen}");
    let shown = crate::test_support::render::rendered(100, 17, |f| {
        if let Some(crate::tui::model::Prompt::Start(planned)) = &m.prompt {
            planned.draw(f);
        }
    });
    assert!(
        shown.contains("goal: goal01") && shown.contains("autopilot:") && !shown.contains("goal30"),
        "the goal is cut before the limits: {shown}"
    );
}

#[test]
fn trail_run_reports_on_a_thread_read_the_latest_or_the_one_open() {
    let (older, newer) = ("0190aaaa-0000-7000-8000-000000000001", "0190bbbb-0000-7000-8000-000000000002");
    let (older, newer): (ThreadId, ThreadId) = (older.parse().unwrap(), newer.parse().unwrap());
    let mut m = model();
    m.stored(vec![message(1, &older, "alice", "dev-a", "a"), message(2, &newer, "alice", "dev-a", "b")], at(1));
    let thread = |m: &mut Model, text: &str| match run(m, text) {
        Some(Action::Run(exec::Job::Trail(Job::Plan { thread, limits, .. }), _)) => Ok((thread, limits.steps)),
        _ => Err(m.ui.bar.status.as_ref().unwrap().text.clone()),
    };
    assert_eq!(thread(&mut m, "/trail run review --thread 0190a --steps 10"), Ok((Some(older.clone()), 10)));
    assert_eq!(thread(&mut m, "/trail run review --thread last"), Ok((Some(newer), 50)));
    assert_eq!(
        thread(&mut m, "/trail run review --thread 0190"),
        Err("2 threads start 0190: give more of the id".into())
    );
    assert_eq!(thread(&mut m, "/trail run review --thread ffff"), Err("no thread ffff read".into()));
    assert_eq!(thread(&mut m, "/trail run review --thread here"), Err("no thread open or selected".into()));
    m.pages.push(Page::Thread(crate::tui::thread::Page::new(older.clone())));
    assert_eq!(thread(&mut m, "/trail run review --thread here"), Ok((Some(older), 50)));
    let error = thread(&mut m, "/trail run review --steps 501").unwrap_err();
    assert_eq!(error, "--steps is over the most a run may take, 500");
}

/// Answer each request on `ant`'s control subject as its daemon does: a run started, stopped with a step left
/// waiting, or resumed; each request's action is told on the channel returned before its answer goes.
async fn conductor(
    server: &crate::test_support::Server,
    ant: &UserId,
) -> tokio::sync::mpsc::UnboundedReceiver<TrailAction> {
    let (client, js) = server.connect(ant).await;
    let mut requests = client.subscribe(subject::trail(ant)).await.unwrap();
    js.query_account().await.unwrap();
    let (told, actions) = tokio::sync::mpsc::unbounded_channel();
    let thread = ThreadId::generate();
    tokio::spawn(async move {
        let mut stopped = false;
        while let Some(message) = requests.next().await {
            let request: TrailRequest = serde_json::from_slice(&message.payload).unwrap();
            let _ = told.send(request.action.clone());
            let outcome = match &request.action {
                TrailAction::Start { .. } => TrailOutcome::Started { run: RunId::generate() },
                TrailAction::Stop { run } => {
                    let running = std::mem::replace(&mut stopped, true);
                    let waiting = vec![WaitingStep {
                        to: "dev-a".parse().unwrap(),
                        message: Uuid::nil(),
                        thread: thread.clone(),
                        running: Some(running),
                    }];
                    TrailOutcome::Stopped { run: run.clone(), waiting }
                }
                TrailAction::Resume { run, .. } => TrailOutcome::Resumed { run: run.clone() },
                TrailAction::Credit { run, .. } => TrailOutcome::Credited { run: run.clone() },
            };
            let reply = request.answer(outcome);
            client.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
        }
    });
    actions
}

/// The jobs' context, as `me`, a human.
async fn human(server: &crate::test_support::Server, me: &UserId) -> Ctx {
    let creds = server.creds_as(me, Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let (client, js) = nats.connect("test").await.unwrap();
    let (me, sealing) = (nats.me.clone(), crate::people::sealed::Sealing::of(&nats));
    Ctx {
        client,
        js,
        me,
        domain: None,
        meta: Err("unused".into()),
        sealing,
        account: None,
        keyring: None,
        admin: Err("unused".into()),
        reach: nats.reach(),
        forge: None,
    }
}

const SCRIPT: &str = "meta = {\"name\": \"review\", \"description\": \"Reviews\", \"phases\": []}\nagent(\"go\")\n";

/// Save [`SCRIPT`] for the colony as `name`, by the human of `ctx`.
async fn save(ctx: &Ctx, name: &TrailName) -> SavedTrail {
    let saved = SavedTrail {
        name: name.clone(),
        description: "Reviews".to_owned(),
        phases: Vec::new(),
        places: Vec::new(),
        script: SCRIPT.to_owned(),
        saved_by: Saver::Human { user: ctx.me.id.clone() },
        saved_from: None,
        saved_at: Utc::now(),
    };
    let payload = serde_json::to_vec(&saved).unwrap();
    ctx.js.publish(format!("$KV.{TRAILS_BUCKET}.{name}"), payload.into()).await.unwrap().await.unwrap();
    saved
}

/// Record a run of `trail` that `lead` conducts for `owner` on `thread`, as `lead`'s daemon does.
async fn record(
    server: &crate::test_support::Server,
    lead: &UserId,
    owner: &UserId,
    trail: &TrailName,
    thread: ThreadId,
) -> TrailRun {
    let record = TrailRun {
        run: "0190aaaa-0000-7000-8000-000000000001".parse().unwrap(),
        route: vec![first_leg(trail, SCRIPT)],
        owner: Some(owner.clone()),
        thread,
        origin: Origin { by: Starter::Human { user: owner.clone() }, channel: None },
        turns: 2,
        ..trail_run(lead, None, RunState::Running, Utc::now())
    };
    let (_, lead_js) = server.connect(lead).await;
    let payload = serde_json::to_vec(&record).unwrap();
    let subject = format!("$KV.{TRAIL_RUNS_BUCKET}.{}", record.key());
    lead_js.publish(subject, payload.into()).await.unwrap().await.unwrap();
    record
}

#[tokio::test]
async fn the_trail_jobs_list_and_show_saved_trails_and_runs_as_ants_trail_does() {
    let Some(server) = crate::test_support::Server::start() else { return };
    let (alice, lead) = (user("alice"), user("lead"));
    let ctx = human(&server, &alice).await;
    // A name no machine's ~/.ants/trails holds, as this one's are looked in too.
    let name: TrailName = "chat-test-review".parse().unwrap();
    let error = shown(&ctx, Shown::Trail(name.clone())).await.unwrap_err().to_string();
    assert!(error.starts_with("no trail chat-test-review"), "{error}");
    save(&ctx, &name).await;

    let listed = trails(&ctx).await.unwrap();
    assert!(listed.line.contains("saved trail") && listed.line.contains(": the pager lists"), "{}", listed.line);
    let table = listed.page.unwrap();
    let row = table.lines().find(|row| row.starts_with(name.as_str())).unwrap_or_else(|| panic!("{table}"));
    assert!(row.contains("colony") && row.contains("alice") && row.ends_with("Reviews"), "{row}");

    let trail = shown(&ctx, Shown::Trail(name.clone())).await.unwrap();
    assert_eq!(trail.line, format!("trail {name}: the pager shows its meta and script"));
    let page = trail.page.unwrap();
    assert!(page.contains("saved for the colony by alice") && page.ends_with(SCRIPT), "{page}");

    let record = record(&server, &lead, &alice, &name, ThreadId::generate()).await;
    let heading = format!("run {} of trail {name}", record.run);
    for what in [Shown::Run(record.run.clone()), Shown::Trail("0190aaaa".parse().unwrap())] {
        let run = shown(&ctx, what).await.unwrap();
        assert_eq!(run.line, format!("{heading}: the pager shows its record and journal"));
        let page = run.page.unwrap();
        assert!(page.starts_with(&heading) && page.contains("limits: steps 1 of 50, turns 2 of 500"), "{page}");
    }
    let error = shown(&ctx, Shown::Trail("0190c".parse().unwrap())).await.unwrap_err().to_string();
    assert!(error.starts_with("no trail 0190c"), "{error}");
}

#[tokio::test]
async fn the_trail_jobs_list_plan_start_stop_and_resume_runs_as_ants_trail_does() {
    let Some(server) = crate::test_support::Server::start() else { return };
    let alice = user("alice");
    let ctx = human(&server, &alice).await;
    let lead = user("lead");
    let mut actions = conductor(&server, &lead).await;

    assert_eq!(listed(&ctx).await.unwrap().line, "no runs of trails");
    // A name no machine's ~/.ants/trails holds, as this one's are looked in too.
    let name: TrailName = "chat-test-review".parse().unwrap();
    let review = Source::Saved(name.clone());
    let error = planned(&ctx, &review, None, None, TrailLimits::DEFAULT, None).await.unwrap_err().to_string();
    assert!(error.starts_with("no trail chat-test-review"), "{error}");
    let saved = save(&ctx, &name).await;
    let big = Some(json!("x".repeat(ants_proto::MAX_TRAIL_ARGS)));
    let error = planned(&ctx, &review, None, big, TrailLimits::DEFAULT, None).await.unwrap_err().to_string();
    assert!(error.starts_with("ARGS has 65538 bytes of JSON"), "{error}");
    let plan =
        planned(&ctx, &review, None, Some(json!({"files": ["a.rs"]})), TrailLimits::DEFAULT, None).await.unwrap();
    let Planned { summary, start } = *plan.planned.unwrap();
    let messenger = UserId::messenger();
    assert_eq!(
        plan.line,
        format!("trail {name} on {messenger}, at most 50 steps, 4 at once, 500 turns, 1d of wall time: y starts it")
    );
    assert!(summary.starts_with(&format!("trail {name}, saved for the colony by alice")), "{summary}");
    assert!(summary.contains(&format!("conductor {messenger}, reporting on a new thread")), "{summary}");
    assert_eq!((start.source, start.args), (TrailSource::Saved(saved.name.clone()), json!({"files": ["a.rs"]})));

    let limits = TrailLimits { steps: 10, wall_secs: 7200, ..TrailLimits::DEFAULT };
    let thread = ThreadId::generate();
    let plan = planned(&ctx, &review, Some(lead.clone()), None, limits, Some(thread.clone())).await.unwrap();
    assert_eq!(
        plan.line,
        format!(
            "trail {name} on lead, reporting on thread {thread}, at most 10 steps, 4 at once, 500 turns, 2h of wall \
             time: y starts it"
        )
    );
    let Planned { summary, start } = *plan.planned.unwrap();
    assert!(summary.contains(&format!("conductor lead, reporting on thread {thread}")), "{summary}");
    assert!(summary.contains("steps:      10,") && summary.contains("wall time:  2h,"), "{summary}");
    assert_eq!((&start.thread, start.limits), (&thread, limits));
    let started = started(&ctx, &start).await.unwrap();
    assert_eq!(started.open.as_ref(), Some(&start.thread));
    assert!(
        started.line.starts_with("started run ")
            && started.line.ends_with(&format!("on lead, reporting on thread {}", start.thread)),
        "{}",
        started.line
    );

    let record = record(&server, &lead, &alice, &saved.name, start.thread.clone()).await;
    let runs = listed(&ctx).await.unwrap();
    assert_eq!(runs.line, "1 run recorded, 1 not over: the pager lists them");
    assert!(runs.page.unwrap().contains(record.run.as_str()));
    let pick: Pick = "0190AAAA".parse().unwrap();
    let stop = stopped(&ctx, &pick).await.unwrap();
    assert_eq!(
        stop.line,
        format!("stopped run {} on lead, 1 step still waiting at other ants: the pager lists them", record.run)
    );
    assert!(stop.warnings.is_empty(), "{:?}", stop.warnings);
    let page = stop.page.unwrap();
    assert!(page.starts_with(&format!("stopped run {} on lead: ", record.run)), "{page}");
    assert!(page.ends_with(&format!("  dev-a message {0} (queued): ants withdraw dev-a {0}\n", Uuid::nil())), "{page}");
    let stop = stopped(&ctx, &pick).await.unwrap();
    assert!(stop.line.contains("1 step still waiting at other ants"), "{}", stop.line);
    let page = stop.page.unwrap();
    assert!(page.contains(&format!("dev-a message {} (running): ants cancel dev-a ", Uuid::nil())), "{page}");
    assert!(!page.contains("ants withdraw"), "{page}");
    let own = LimitArgs::default();
    assert_eq!(resumed(&ctx, &pick, own).await.unwrap().line, format!("resumed run {} on lead", record.run));
    let raised = LimitArgs { turns: Some(400), wall: Some(std::time::Duration::from_hours(48)), ..own };
    assert_eq!(
        resumed(&ctx, &pick, raised).await.unwrap().line,
        format!("resumed run {} on lead under 50 steps, 4 at once, 400 turns, 2d of wall time", record.run)
    );
    let explored = LimitArgs { explore: Some(5), autopilot: Some(false), ..own };
    assert_eq!(
        resumed(&ctx, &pick, explored).await.unwrap().line,
        format!(
            "resumed run {} on lead under 50 steps, 4 at once, 500 turns, 1d of wall time, 5 explorations, autopilot \
             off",
            record.run
        )
    );
    let mut asked = Vec::new();
    while let Ok(action) = actions.try_recv() {
        asked.push(action);
    }
    let resumes: Vec<Option<TrailLimits>> = asked
        .into_iter()
        .filter_map(|action| match action {
            TrailAction::Resume { limits, .. } => Some(limits),
            _ => None,
        })
        .collect();
    let explored = TrailLimits { explore: 5, autopilot: false, ..TrailLimits::DEFAULT };
    assert_eq!(resumes.last(), Some(&Some(explored)), "the limits the conductor is asked to resume under");
    let error = stopped(&ctx, &"0190c".parse().unwrap()).await.unwrap_err().to_string();
    assert!(error.starts_with("no run's id starts with 0190c"), "{error}");
}

#[tokio::test]
async fn the_trail_jobs_plan_and_start_a_run_for_a_goal_as_ants_trail_run_goal_does() {
    let Some(server) = crate::test_support::Server::start() else { return };
    let ctx = human(&server, &user("alice")).await;
    let lead = user("lead");
    let mut actions = conductor(&server, &lead).await;
    let goal = Source::Goal("triage the new issues".to_owned());
    let limits = TrailLimits { explore: 0, autopilot: false, ..TrailLimits::DEFAULT };
    let plan = planned(&ctx, &goal, Some(lead.clone()), None, limits, None).await.unwrap();
    assert_eq!(
        plan.line,
        "a run for the goal \"triage the new issues\" on lead, at most 50 steps, 4 at once, 500 turns, 1d of wall \
         time, 0 explorations, autopilot off: y starts it"
    );
    let Planned { summary, start } = *plan.planned.unwrap();
    assert!(summary.starts_with("goal: triage the new issues\n  its first place chosen by its navigator"), "{summary}");
    assert!(summary.contains("explore:    0 moves") && summary.contains("autopilot:  off,"), "{summary}");
    assert_eq!((&start.source, start.limits), (&TrailSource::Goal("triage the new issues".to_owned()), limits));
    let started = started(&ctx, &start).await.unwrap();
    assert!(started.line.starts_with("started run ") && started.open == Some(start.thread.clone()), "{started:?}");
    let Some(TrailAction::Start { trail, limits: asked, thread, .. }) = actions.recv().await else {
        panic!("no start asked")
    };
    assert_eq!((trail, asked, thread), (TrailSource::Goal("triage the new issues".to_owned()), limits, start.thread));

    let long = Source::Goal("g".repeat(ants_proto::MAX_MAP_GOAL + 1));
    let error = planned(&ctx, &long, None, None, TrailLimits::DEFAULT, None).await.unwrap_err().to_string();
    assert!(error.starts_with("--goal: the goal has 301 characters"), "{error}");
}

/// Put the tip `id` of `writer` on `trail`, left on [`SCRIPT`] or another, as its daemon does.
async fn tip(ctx: &Ctx, trail: &TrailName, writer: &str, id: &str, text: &str, current: bool) -> TrailTip {
    let script = if current { ants_proto::script_sha256(SCRIPT) } else { "old".to_owned() };
    let tip = TrailTip {
        trail: trail.clone(),
        id: id.parse().unwrap(),
        writer: user(writer),
        text: text.to_owned(),
        tip_key: None,
        run: RunId::generate(),
        script,
        written_at: Utc::now(),
        retired: None,
    };
    let payload = serde_json::to_vec(&tip).unwrap();
    ctx.js.publish(format!("$KV.{TRAIL_TIPS_BUCKET}.{}", tip.key()), payload.into()).await.unwrap().await.unwrap();
    tip
}

#[tokio::test]
async fn the_trail_jobs_list_and_retire_tips_and_show_the_top_ones_beside_the_runs() {
    let Some(server) = crate::test_support::Server::start() else { return };
    let (alice, lead) = (user("alice"), user("lead"));
    let ctx = human(&server, &alice).await;
    let name: TrailName = "chat-test-review".parse().unwrap();
    let args = TipsArgs { name: name.clone(), key: None, all: false, retire: None, writer: None };
    let none = tips(&ctx, &args).await.unwrap();
    assert_eq!((none.line.as_str(), none.page), ("no tips on trail chat-test-review", None));

    save(&ctx, &name).await;
    let pinned = tip(&ctx, &name, "dev-a", "aaaaaaaa", "pin the base image", true).await;
    tip(&ctx, &name, "dev-b", "bbbbbbbb", "run the migrations\nfirst", false).await;
    tip(&ctx, &name, "dev-c", "cccccccc", "cache the crates", true).await;
    tip(&ctx, &name, "dev-c", "dddddddd", "a fourth tip", true).await;
    let listed_tips = tips(&ctx, &args).await.unwrap();
    assert_eq!(listed_tips.line, "trail chat-test-review: 4 live tips");
    let page = listed_tips.page.unwrap();
    assert!(page.contains("bbbbbbbb  trail-wide  dev-b   +0 ~0 !0  live, older script"), "{page}");
    assert!(page.contains("\n  run the migrations\n  first\n"), "{page}");

    let retire = TipsArgs { retire: Some(pinned.id.clone()), ..args.clone() };
    let retired = tips(&ctx, &retire).await.unwrap();
    assert!(retired.line.starts_with("retired tip aaaaaaaa of trail chat-test-review, left by dev-a "), "{retired:?}");
    let error = tips(&ctx, &retire).await.unwrap_err().to_string();
    assert!(error.starts_with("tip aaaaaaaa of trail chat-test-review was retired by alice"), "{error}");
    let listed_tips = tips(&ctx, &args).await.unwrap();
    assert_eq!(listed_tips.line, "trail chat-test-review: 3 live tips, 1 retired, which --all lists");

    record(&server, &lead, &alice, &name, ThreadId::generate()).await;
    let page = listed(&ctx).await.unwrap().page.unwrap();
    let (runs, top) = page.split_once("\n\n").unwrap_or_else(|| panic!("{page}"));
    assert!(runs.starts_with("RUN") && runs.contains("chat-test-review"), "{page}");
    let top: Vec<&str> = top.lines().collect();
    assert_eq!(top[0], "trail chat-test-review: 3 live tips, which /trail tips chat-test-review lists", "{page}");
    assert_eq!(top.len(), 4, "the top 3: {page}");
    assert!(top[1].starts_with("  ") && !page.contains("aaaaaaaa"), "{page}");
    assert!(page.contains("bbbbbbbb  trail-wide  +0 ~0 !0, older script  run the migrations first"), "{page}");
}

#[tokio::test]
async fn the_trail_jobs_list_the_map_mark_its_edges_retire_its_places_and_credit_runs_as_ants_trail_does() {
    use crate::trails::map::{EdgeName, MapArgs, MapCommand, PlaceCommand};
    let Some(server) = crate::test_support::Server::start() else { return };
    let (alice, lead) = (user("alice"), user("lead"));
    let ctx = human(&server, &alice).await;
    let name: TrailName = "chat-test-map".parse().unwrap();
    save(&ctx, &name).await;

    let empty = mapped(&ctx, &MapArgs::default()).await.unwrap();
    assert_eq!((empty.line.as_str(), empty.page), ("no edges on the trail map", None));

    // The proposals of an ant's dreams show in the pager, until the ant puts none.
    let creds = server.creds_as(&lead, ants_proto::Role::Ant);
    let lead_js = crate::connection::Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let lead_js = lead_js.connect("test").await.unwrap().1;
    let propose = async |proposals: Vec<ants_proto::MapProposal>| {
        let held = ants_proto::MapProposals { ant: lead.clone(), dream: 1, at: Utc::now(), proposals };
        let subject = format!("$KV.{}.{}", ants_proto::TRAIL_MAP_BUCKET, held.key());
        lead_js.publish(subject, serde_json::to_vec(&held).unwrap().into()).await.unwrap().await.unwrap();
    };
    propose(vec![ants_proto::MapProposal {
        finding: "1.1".to_owned(),
        kind: ants_proto::ProposalKind::UnusedPlaces,
        places: vec![name.as_str().parse().unwrap()],
        summary: "prune trail chat-test-map: no run entered any of its places within 30 days".to_owned(),
        state: ants_proto::ProposalState::Open,
        reason: None,
        since: Utc::now(),
        humans: false,
    }])
    .await;
    let proposed = mapped(&ctx, &MapArgs::default()).await.unwrap();
    assert_eq!(proposed.line, "no edges on the trail map; 1 proposal: the pager lists them");
    let page = proposed.page.unwrap();
    assert!(page.contains("\n  unused_places: prune trail chat-test-map: no run entered"), "{page}");
    assert!(page.contains("\n    open with lead 0s ago, finding 1.1"), "{page}");
    propose(Vec::new()).await;
    assert_eq!(mapped(&ctx, &MapArgs::default()).await.unwrap().line, "no edges on the trail map");

    let edge = EdgeName { edge: "start".to_owned(), to: Some(name.as_str().parse().unwrap()), outcome: None };
    let pin = MapCommand::Pin { edge: edge.clone(), why: None };
    let line = marked(&ctx, &pin).await.unwrap().line;
    assert!(line.starts_with("pinned edge start -> chat-test-map ("), "{line}");
    let listed = mapped(&ctx, &MapArgs::default()).await.unwrap();
    assert_eq!(listed.line, "1 edge, 1 pinned: the pager lists them");
    let page = listed.page.unwrap();
    assert!(page.lines().any(|row| row.starts_with("start -> chat-test-map") && row.ends_with("pinned")), "{page}");
    let line = marked(&ctx, &MapCommand::Unpin { edge }).await.unwrap().line;
    assert!(line.starts_with("lifted the pin of edge start -> chat-test-map"), "{line}");

    let place = name.as_str().parse().unwrap();
    let line = placed(&ctx, PlaceCommand::Retire { place, why: None }).await.unwrap().line;
    assert_eq!(line, "retired place chat-test-map: searches and navigators no longer offer it");
    let line = placed(&ctx, PlaceCommand::Restore { place: name.as_str().parse().unwrap() }).await.unwrap().line;
    assert!(line.starts_with("restored place chat-test-map, retired by alice"), "{line}");

    let record = record(&server, &lead, &alice, &name, ThreadId::generate()).await;
    let pick = "0190aaaa".parse().unwrap();
    let line = credited(&ctx, &pick, RatingOutcome::Worked, Some("shipped")).await.unwrap().line;
    assert!(line.starts_with(&format!("credited run {} of lead worked on the trail map", record.run)), "{line}");
}
