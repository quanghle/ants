//! fork() and freehand places: a fork naming an outcome its place does not declare raises in the script, naming those
//! it declares; one naming a declared outcome ends the leg, recording the outcome. No navigator takes a fork or a
//! freehand place yet (ants-f2aqy.5), so the run fails there, saying so.

use super::children::human_origin;
use super::*;

const TRIAGE: &str = r#"meta = {
    "name": "triage",
    "description": "Triages an issue",
    "phases": [],
    "waypoints": {
        "classify": {
            "description": "Tells a bug from a question",
            "takes": "the issue",
            "outcomes": {"bug": "a bug to fix", "question": "a question to answer"},
        },
        "answer": {"description": "Answers the question", "freehand": "Answer the question on the issue's thread."},
    },
}

async def classify(issue):
    kind = await agent(f"what is {issue}?", ant="dev")
    try:
        await fork("chore")
    except RuntimeError as e:
        log(str(e))
    if kind == "unsure":
        try:
            await goto(at="answer")
        except RuntimeError as e:
            return str(e)
    await fork(kind, state={"issue": issue})
"#;

/// Starts a run of [`TRIAGE`] on `issue` by a conductor serving the saved trails of `dir`, its thread followed for the
/// run's notes, and answers its first step with `kind`.
async fn classified(dir: &Path, server: &NatsServer, kind: &str) -> (Conductor, RunId, ThreadId) {
    std::fs::write(dir.join("triage.py"), TRIAGE).unwrap();
    let mut lead = conductor_saving(server, &ants_binary(), Vec::new(), Some(dir.to_owned())).await;
    let thread = ThreadId::generate();
    let start = StartRun {
        trail: TrailSource::Saved("triage".parse().unwrap()),
        args: json!("ants-1"),
        owner: Some(ants_test_support::human()),
        origin: human_origin(),
        thread: thread.clone(),
        limits: TrailLimits::default(),
        spends_from: None,
        work_branch: None,
    };
    let run = lead.trails.start(start).await.unwrap();
    let step = lead.step().await;
    assert_eq!(step.text, "what is ants-1?");
    assert!(lead.reply(&step, kind).await);
    (lead, run, thread)
}

#[tokio::test]
async fn a_fork_at_an_undeclared_outcome_raises_and_one_at_a_declared_outcome_ends_the_leg() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-fork");
    let (lead, run, thread) = classified(&dir, &server, "bug").await;
    let RunState::Failed { error, limit } = lead.ended(&run).await else { panic!("not failed") };
    assert_eq!(
        (error.as_str(), limit),
        ("the run forked at triage@classify with outcome bug, and no navigator takes a fork yet (ants-f2aqy.5)", None)
    );
    let header = lead.header(&run).await;
    assert_eq!(header.route.len(), 1, "no leg follows a fork yet");
    assert_eq!(header.route[0].outcome.as_deref(), Some("bug"), "the leg records the outcome it ended with");
    let notes = lead.notes(&thread, 2).await;
    let refused = "fork() takes an outcome its place declares: place triage@classify declares no outcome \"chore\"; \
                   its outcomes are bug, question";
    assert!(notes[1].ends_with(refused), "the refused fork raised in the script: {notes:?}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_goto_or_a_run_entering_a_freehand_place_is_refused_until_a_navigator_takes_it() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-freehand");
    let (lead, run, _) = classified(&dir, &server, "unsure").await;
    let refused = lead.result(&run).await;
    let freehand = "triage@answer is a freehand place, which no script runs: its navigator works it in its own \
                    turns, and no navigator takes a freehand place yet (ants-f2aqy.5)";
    assert!(refused.as_str().unwrap().ends_with(freehand), "{refused}");

    let answer = r#"meta = {"name": "answer", "description": "Answers", "phases": [], "waypoints": {"answer": {"description": "Answers", "freehand": "Answer it."}}}
"#;
    std::fs::write(dir.join("answer.py"), answer).unwrap();
    let start = StartRun {
        trail: TrailSource::Saved("answer".parse().unwrap()),
        args: Value::Null,
        owner: Some(ants_test_support::human()),
        origin: human_origin(),
        thread: ThreadId::generate(),
        limits: TrailLimits::default(),
        spends_from: None,
        work_branch: None,
    };
    let error = lead.trails.start(start).await.unwrap_err();
    assert!(error.contains("answer@answer is a freehand place") && error.contains("(ants-f2aqy.5)"), "{error}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_trail_without_waypoints_forks_at_an_outcome_its_meta_declares() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let script = r#"meta = {"name": "vote", "description": "Votes", "phases": [], "outcomes": {"carried": "it passed"}}
try:
    await fork("lost")
except RuntimeError as e:
    refused = str(e)
await fork("carried", state=refused)
"#;
    let start = StartRun {
        trail: TrailSource::Script(script.to_owned()),
        args: Value::Null,
        owner: Some(ants_test_support::human()),
        origin: human_origin(),
        thread: ThreadId::generate(),
        limits: TrailLimits::default(),
        spends_from: None,
        work_branch: None,
    };
    let run = lead.trails.start(start).await.unwrap();
    let RunState::Failed { error, .. } = lead.ended(&run).await else { panic!("not failed") };
    assert!(error.starts_with("the run forked at inline with outcome carried, "), "{error}");
    let header = lead.header(&run).await;
    assert_eq!((header.route[0].at.as_deref(), header.route[0].outcome.as_deref()), (None, Some("carried")));
}
