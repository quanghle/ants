//! Tests of `/trail`: starting a run after its limits are shown, run reports on a thread, and the jobs listing,
//! showing, starting, stopping and resuming as `ants trail` does, and tips.

use ants_proto::TrailSource;
use serde_json::json;

use super::*;
use crate::exec::{Done, Outcome};
use crate::model::{Focus, Page};
use crate::test_support::live::{at, message, user};
use crate::test_support::{model, screen};

fn done(result: Done) -> Outcome {
    Outcome { result: Ok(result), text: String::new(), quoting: None, answered: None }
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
        m.help().is_none() && matches!(m.prompt, Some(crate::model::Prompt::Start(_))),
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
        if let Some(crate::model::Prompt::Start(planned)) = &m.prompt {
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
    m.pages.push(Page::Thread(crate::thread::Page::new(older.clone())));
    assert_eq!(thread(&mut m, "/trail run review --thread here"), Ok((Some(older), 50)));
    let error = thread(&mut m, "/trail run review --steps 501").unwrap_err();
    assert_eq!(error, "--steps is over the most a run may take, 500");
}
