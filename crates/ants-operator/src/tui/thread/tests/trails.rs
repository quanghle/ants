//! Tests of the trail runs in the thread view's side panel: their phases and steps, what is folded, what a click opens,
//! and the run a step's own thread names.

use ants_client::trails::{OnThread, Run, Step, StepOf};
use ants_proto::{Navigation, NavigationKind, NavigationWait, RunEnd, RunId, StepStage};

use super::*;
use crate::test_support::live::user;
use crate::tui::mouse::Target;

fn run(trail: &str, conductor: &str, phase: Option<&str>) -> Run {
    Run {
        run: RunId::generate(),
        conductor: user(conductor),
        trail: trail.to_owned(),
        phases: phase.map_or_default(|_| ["plan", "check", "report"].map(str::to_owned).to_vec()),
        phase: phase.map(str::to_owned),
        first_call: 0,
        parent: None,
        ended: None,
        queued: Vec::new(),
        started_at: at(0),
        ended_at: None,
        told_at: at(0),
        moves: Vec::new(),
        waits: None,
    }
}

fn step(run: &Run, call: u32, label: &str, to: &str, stage: StepStage) -> Step {
    Step {
        run: run.run.clone(),
        conductor: run.conductor.clone(),
        call,
        label: Some(label.to_owned()),
        phase: run.phase.clone(),
        to: user(to),
        thread: ThreadId::generate(),
        stage,
        at: at(i64::from(call)),
    }
}

/// The panel's section of the runs on `thread`, in `height` lines of the panel.
fn section(m: &Model, thread: &ThreadId, height: usize) -> Vec<String> {
    let lines = Page::new(thread.clone()).panel(&m.data, &[], at(60), (30, height));
    assert!(lines.iter().all(|(line, _)| line.width() <= 30), "{lines:?}");
    let lines = lines.into_iter().map(|(line, _)| line.to_string().trim_end().to_owned());
    lines.skip_while(|line| line != "TRAILS").skip(1).collect()
}

#[test]
fn the_panel_lists_each_run_with_its_phases_and_who_works_on_each_step() {
    let thread = ThreadId::generate();
    let mut m = model();
    let mut review = run("review", "lead", Some("check"));
    review.queued = vec![review.phase.clone(); 2];
    let planned = Step { phase: Some("plan".to_owned()), ..step(&review, 0, "plan", "dev-a", StepStage::Answered) };
    let store = step(&review, 2, "store", "dev-b", StepStage::Started);
    let steps = vec![
        planned,
        step(&review, 1, "parser", "dev-a", StepStage::Answered),
        store.clone(),
        step(&review, 3, "api", "dev-c", StepStage::Asked),
        step(&review, 4, "docs", "dev-d", StepStage::Failed),
    ];
    let fix = Run { started_at: at(30), ..run("fix-ci", "dev-a", None) };
    let patch = step(&fix, 0, "パッチを当てて確かめる", "dev-e", StepStage::Started);
    let old = Run { ended: Some(RunEnd::Done), ..run("lint", "dev-a", None) };
    let on = OnThread { runs: vec![review, fix, old], steps: [steps, vec![patch]].concat(), step_of: None };
    m.data.trails.read(&thread, on, at(50));
    let child = run("bisect", "dev-b", None);
    let under = step(&child, 0, "half", "dev-f", StepStage::Started);
    let on = OnThread { runs: vec![child], steps: vec![under], step_of: None };
    m.data.trails.read(&store.thread, on, at(50));
    m.data.live.status(&tool(&store.thread, "dev-b", "c1", Some("cargo test"), "in_progress", 50), at(50));

    let shown = section(&m, &thread, 60);
    let expected = [
        "◆ review · lead             1m",
        "  ✓ plan                1 step",
        "  ▸ check",
        "    ✓ parser dev-a",
        "    ◐ store dev-b          58s",
        "      running cargo test",
        "      ◆ bisect · dev-b      1m",
        "        ◐ half dev-f        1m",
        "    ? api dev-c            57s",
        "      waiting on a human",
        "    ✕ docs dev-d",
        "    · 2 queued",
        "  ○ report",
        "◆ fix-ci · dev-a           30s",
        "  ◐ パッチを当てて確… dev-e 1m",
        "✓ lint · dev-a            done",
    ];
    assert_eq!(shown, expected, "{shown:#?}");
    let short = section(&m, &thread, 12);
    assert!(short.last().unwrap().ends_with("more lines"), "{short:#?}");
    assert!(short.len() < expected.len(), "{short:#?}");
}

#[test]
fn a_run_going_on_shows_its_latest_moves_under_its_name() {
    let thread = ThreadId::generate();
    let mut m = model();
    let moves =
        ["→ a (goto)", "→ b (switch by dev-a: flaky)", "↷ detour lint by dev-b: style", "→ c (return by dev-a)"];
    let going = Run { moves: moves.map(str::to_owned).to_vec(), ..run("fix", "lead", None) };
    let ended = Run { ended: Some(RunEnd::Done), ..going.clone() };
    let ended = Run { run: RunId::generate(), ..ended };
    m.data.trails.read(&thread, OnThread { runs: vec![going, ended], steps: Vec::new(), step_of: None }, at(50));

    let shown = section(&m, &thread, 20);
    let expected = [
        "◆ fix · lead                1m",
        "  → b (switch by dev-a: flaky)",
        "  ↷ detour lint by dev-b: sty…",
        "  → c (return by dev-a)",
        "✓ fix · lead              done",
    ];
    assert_eq!(shown, expected, "{shown:#?}");
}

#[test]
fn a_run_waiting_on_its_navigator_shows_who_why_since_when_and_whether_woken() {
    let thread = ThreadId::generate();
    let mut m = model();
    let navigation = Navigation {
        kind: NavigationKind::Fork,
        navigator: user("nav"),
        leg: 0,
        call: Some(2),
        since: at(0),
        woken: false,
        detour: None,
    };
    let wait = NavigationWait { navigation, outcome: Some("bug".to_owned()), change: None };
    let going = Run { waits: Some(wait), ..run("triage", "lead", None) };
    m.data.trails.read(&thread, OnThread { runs: vec![going], steps: Vec::new(), step_of: None }, at(50));

    let shown = section(&m, &thread, 20);
    let expected = ["◆ triage · lead             1m", "  ⇢ nav at a fork with out… 1m", "    not woken yet"];
    assert_eq!(shown, expected, "{shown:#?}");
    let brief = Page::new(thread).brief(&m.data, 120).to_string();
    assert!(brief.contains("◆ triage, 0 running, waits on navigator nav (fork)"), "{brief}");
}

#[test]
fn a_folded_panel_tells_each_run_s_phase_and_how_many_steps_run() {
    let thread = ThreadId::generate();
    let mut m = model();
    let review = run("review", "lead", Some("check"));
    let steps = vec![
        step(&review, 1, "parser", "dev-a", StepStage::Answered),
        step(&review, 2, "store", "dev-b", StepStage::Started),
    ];
    m.data.trails.read(&thread, OnThread { runs: vec![review], steps, step_of: None }, at(50));
    let brief = Page::new(thread).brief(&m.data, 80).to_string();
    assert!(brief.contains("◆ review: check, 1 running"), "{brief}");
}

#[test]
fn a_click_opens_a_step_s_thread_and_from_there_its_run_s() {
    let thread = ThreadId::generate();
    let mut m = model();
    let review = run("review", "lead", Some("check"));
    let store = step(&review, 2, "store", "dev-b", StepStage::Started);
    let step_of = StepOf {
        run: review.run.clone(),
        conductor: review.conductor.clone(),
        trail: review.trail.clone(),
        label: store.label.clone(),
        thread: thread.clone(),
    };
    m.data.trails.read(&thread, OnThread { runs: vec![review], steps: vec![store.clone()], step_of: None }, at(50));
    m.data.trails.read(&store.thread, OnThread { step_of: Some(step_of), ..OnThread::default() }, at(50));

    let mut click = |shown: &ThreadId, to: &ThreadId, text: &str| {
        m.pages.push(crate::tui::model::Page::Thread(Page::new(shown.clone())));
        let screen = crate::test_support::render::rendered(180, 40, |f| crate::tui::frame::draw(f, &m, at(60)));
        assert!(screen.contains(text), "{screen}");
        let (action, page) = crate::tui::mouse::clicked(&mut m, &Target::Thread(to.clone()), at(60));
        assert_eq!(action, Some(Action::Open(to.clone())));
        assert_eq!(page.as_ref(), Some(to));
    };
    click(&thread, &store.thread, "◐ store dev-b");
    click(&store.thread, &thread, "store of review · lead");
}
