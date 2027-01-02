//! fork() and freehand places: a fork naming an outcome its place does not declare raises in the script, naming those
//! it declares; one naming a declared outcome ends the leg, recording the outcome, and the run waits on its navigator,
//! woken once with the run's journey, the place and how to answer. The navigator's navigate goes on to another place,
//! the move recorded as a fork by the navigator with its reason and the fork's outcome; a freehand place, entered by a
//! goto or a run's start, is worked by the navigator, who leaves it naming an outcome it declares.

use ants_proto::{LegVia, MAX_JOURNEY_SUMMARY, MoveKind, Mover, Navigate, NavigateAction, NavigationKind};

use super::children::human_origin;
use super::*;

pub(super) const TRIAGE: &str = r#"meta = {
    "name": "triage",
    "description": "Triages an issue",
    "phases": [],
    "waypoints": {
        "classify": {
            "description": "Tells a bug from a question",
            "takes": "the issue",
            "outcomes": {"bug": "a bug to fix", "question": "a question to answer"},
        },
        "answer": {
            "description": "Answers the question",
            "outcomes": {"answered": "the question is answered"},
            "freehand": "Answer the question on the issue's thread.",
        },
    },
}

async def classify(issue):
    kind = await agent(f"what is {issue}?", ant="dev")
    try:
        await fork("chore")
    except RuntimeError as e:
        log(str(e))
    if kind == "unsure":
        await goto(at="answer", outcome="question", reason="unsure means a question")
    await fork(kind, state={"issue": issue})
"#;

pub(super) const FIX: &str = r#"meta = {"name": "fix", "description": "Fixes a bug", "phases": []}
await agent(f"fix {args['issue']}", ant="dev")
"#;

/// Starts a run of [`TRIAGE`] on `issue`, saved for the colony with [`FIX`], its thread followed for the run's notes,
/// and answers its first step with `kind`.
async fn classified(server: &NatsServer, kind: &str) -> (Conductor, RunId, ThreadId) {
    save_for_colony(server, "triage", TRIAGE).await;
    save_for_colony(server, "fix", FIX).await;
    let mut lead = conductor(server, &ants_binary(), Vec::new()).await;
    let (run, thread) = start_triage(&mut lead, kind).await;
    (lead, run, thread)
}

/// Starts a run of [`TRIAGE`] on ants-1 with `lead` and answers its first step with `kind`.
pub(super) async fn start_triage(lead: &mut Conductor, kind: &str) -> (RunId, ThreadId) {
    let thread = ThreadId::generate();
    let start = StartRun {
        trail: TrailSource::Saved("triage".parse().unwrap()),
        args: json!("ants-1"),
        owner: Some(ants_test_support::human()),
        origin: human_origin(),
        untrusted_task: false,
        thread: thread.clone(),
        limits: TrailLimits::default(),
        spends_from: None,
        work_branch: None,
    };
    let run = lead.trails.start(start).await.unwrap();
    let step = lead.step().await;
    assert!(step.text.starts_with("what is ants-1?"), "{}", step.text);
    assert!(lead.reply(&step, kind).await);
    (run, thread)
}

/// Saves [`TRIAGE`] and [`FIX`] in `dir`.
pub(super) fn write_triage(dir: &Path) {
    std::fs::write(dir.join("triage.py"), TRIAGE).unwrap();
    std::fs::write(dir.join("fix.py"), FIX).unwrap();
}

impl Conductor {
    /// The next message waking a run's navigator the conductor sends, the other messages it sends put aside.
    pub(super) async fn wake(&mut self) -> Envelope {
        loop {
            let sent = self.told().await;
            if sent.navigates.is_some() {
                return sent;
            }
        }
    }

    /// Whether the conductor sends no message waking a navigator once its runs are settled.
    pub(super) async fn wakes_no_one(&mut self) -> bool {
        let quiet = self.sends_no_step().await;
        quiet && !self.told.iter().any(|sent| sent.navigates.is_some())
    }
}

/// A navigate of `action` on `run`, for `reason`, answering no navigation yet: [`answer_now`] names the one the run
/// waits on.
pub(super) fn navigate(run: &RunId, action: NavigateAction, reason: &str) -> Navigate {
    Navigate {
        run: run.clone(),
        since: chrono::DateTime::UNIX_EPOCH,
        action,
        trail: None,
        at: None,
        state: None,
        outcome: None,
        reason: reason.to_owned(),
    }
}

/// `by`'s navigate `answer` taken by `trails`, answering the navigation its run waits on now, as a navigator answering
/// the latest wake does.
pub(super) async fn answer_now(trails: &Trails, by: &UserId, answer: Navigate) -> Result<String, String> {
    let header = trails.run(&answer.run).await.unwrap().expect("the run's header");
    let since = header.navigation.map_or(answer.since, |navigation| navigation.since);
    trails.navigate(by, Navigate { since, ..answer }).await
}

/// The compact journey summary of the message waking a navigator, `text`.
fn journey(text: &str) -> &str {
    let start = text.find("Journey so far:").expect("a journey");
    let end = text[start..].find("\n\nPlace ").map_or(text.len(), |end| start + end);
    &text[start..end]
}

#[tokio::test]
async fn a_fork_at_an_undeclared_outcome_raises_and_one_at_a_declared_outcome_wakes_the_navigator_once() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let (mut lead, run, thread) = Box::pin(classified(&server, "bug")).await;
    let woken = lead.wake().await;
    assert_eq!((&woken.from, &woken.to, &woken.thread_id), (&ant("lead"), &ant("lead"), &thread));
    let wake = woken.navigates.as_deref().unwrap();
    assert_eq!((&wake.run, wake.kind), (&run, NavigationKind::Fork));
    assert_eq!(wake.place.as_ref().unwrap().to_string(), "triage@classify");
    let text = &woken.text;
    assert!(text.starts_with(&format!("[ants] Run {run} waits on its navigator, lead, at a fork of triage@classify")));
    assert!(journey(text).len() <= MAX_JOURNEY_SUMMARY, "{text}");
    assert!(journey(text).contains("Input: ants-1") && journey(text).contains("State: {\"issue\":\"ants-1\"}"));
    assert!(text.contains("Place triage@classify: Tells a bug from a question"), "{text}");
    assert!(text.contains("- bug: a bug to fix") && text.contains("forked there with outcome bug"), "{text}");
    assert!(text.contains("No edge of the trail map leaves triage@classify after outcome \"bug\""), "{text}");
    assert!(text.contains("action \"go\"") && text.contains("tip key \"fork:triage@classify\""), "{text}");
    assert!(lead.wakes_no_one().await, "the navigator is woken once");

    let header = lead.header(&run).await;
    assert_eq!(header.route.len(), 1, "no leg follows the fork yet");
    assert_eq!(header.route[0].outcome.as_deref(), Some("bug"), "the leg records the outcome it ended with");
    let navigation = header.navigation.expect("the run waits on its navigator");
    assert_eq!((navigation.kind, &navigation.navigator, navigation.woken), (NavigationKind::Fork, &ant("lead"), true));
    let notes = lead.notes(&thread, 3).await;
    let refused = "fork() takes an outcome its place declares: place triage@classify declares no outcome \"chore\"; \
                   its outcomes are bug, question";
    assert!(notes[1].ends_with(refused), "the refused fork raised in the script: {notes:?}");
    assert!(notes[2].contains("forked at triage@classify with outcome bug: lead chooses"), "{notes:?}");

    let go = Navigate { trail: Some("fix".parse().unwrap()), ..navigate(&run, NavigateAction::Go, "a crash to fix") };
    let refused = answer_now(&lead.trails, &ant("dev"), go.clone()).await.unwrap_err();
    assert_eq!(refused, format!("run {run} waits on lead as its navigator, not on dev"));
    let take = navigate(&run, NavigateAction::Take, "why not");
    let refused = answer_now(&lead.trails, &ant("lead"), take).await.unwrap_err();
    assert!(refused.contains("waits on no route change but at triage@classify"), "{refused}");
    let other = Navigate { outcome: Some("question".to_owned()), ..go.clone() };
    let refused = answer_now(&lead.trails, &ant("lead"), other).await.unwrap_err();
    assert!(refused.contains("forked at triage@classify with outcome bug"), "{refused}");
    let unreasoned = Navigate { reason: " ".to_owned(), ..go.clone() };
    assert!(answer_now(&lead.trails, &ant("lead"), unreasoned).await.unwrap_err().contains("reason"));

    let dir = scratch_dir("trail-fork-tools");
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let handling = mcp.begin(&woken);
    let client = mcp_client(&mcp, &thread).await;
    let (ok, text) = call(&client, "leave_tip", json!({"text": "A crash report is a bug: fix it"})).await;
    assert!(ok && text.ends_with("on trail triage, under tip key \"fork:triage@classify\"."), "{text}");
    let (ok, text) = call(&client, "trail_tips", json!({})).await;
    assert!(ok && text.contains("A crash report is a bug: fix it"), "the navigator finds the fork's tips: {text}");
    let (ok, text) =
        call(&client, "navigate", json!({"action": "go", "trail": "fix", "reason": "a crash to fix"})).await;
    let explored = "No credited edge leads there: an exploration, 1 of its explore budget of 2 left.";
    assert_eq!((ok, text), (true, format!("Run {run} goes on to fix. {explored}")));
    drop(handling);
    let step = lead.step().await;
    assert_eq!(step.text, "fix ants-1", "the fork's state is the place's input");
    let again = answer_now(&lead.trails, &ant("lead"), go).await.unwrap_err();
    assert!(again.contains("waits on no navigator"), "{again}");
    assert!(lead.reply(&step, "patched").await);
    assert_eq!(lead.result(&run).await, json!("patched"));
    let header = lead.header(&run).await;
    let via = LegVia {
        kind: MoveKind::Fork,
        by: Mover::Ant { ant: ant("lead") },
        reason: Some("a crash to fix".to_owned()),
        outcome: Some("bug".to_owned()),
    };
    assert_eq!(header.route[1].via, via, "the navigator's move, its reason and the fork's outcome");
    assert!(header.navigation.is_none());

    let (next, _) = start_triage(&mut lead, "bug").await;
    let woken = lead.wake().await;
    assert_eq!(woken.navigates.as_deref().unwrap().run, next);
    let text = &woken.text;
    assert!(text.contains("Edges of the trail map leaving triage@classify after outcome \"bug\""), "{text}");
    assert!(text.contains("1. triage@classify -[bug]-> fix"), "the map suggests where the last run went: {text}");
    assert!(text.contains("\"a crash to fix\""), "with the navigator's reason: {text}");
    assert!(text.contains("A crash report is a bug: fix it"), "and the tips left at the fork: {text}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn the_navigator_works_a_freehand_place_and_leaves_it_at_an_outcome_it_declares() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let (mut lead, run, _) = Box::pin(classified(&server, "unsure")).await;
    let woken = lead.wake().await;
    let wake = woken.navigates.as_deref().unwrap();
    assert_eq!(
        (wake.kind, wake.place.as_ref().unwrap().to_string()),
        (NavigationKind::Freehand, "triage@answer".into())
    );
    let text = &woken.text;
    assert!(text.contains("waits on its navigator, lead, at freehand place triage@answer"), "{text}");
    assert!(text.contains("Instructions:\nAnswer the question on the issue's thread."), "{text}");
    assert!(text.contains("Work the place first, then answer naming the `outcome`"), "{text}");
    let header = lead.header(&run).await;
    assert_eq!(header.route.len(), 2, "the goto entered the freehand place");
    assert_eq!(header.route[1].at.as_deref(), Some("answer"));
    assert_eq!(header.navigation.as_ref().map(|navigation| navigation.kind), Some(NavigationKind::Freehand));
    assert!(!lead.trails.take(&woken).await.unwrap(), "the freehand navigator still waits");

    let finish = Navigate { state: Some(json!("a feature")), ..navigate(&run, NavigateAction::Finish, "answered") };
    let refused = answer_now(&lead.trails, &ant("lead"), finish.clone()).await.unwrap_err();
    assert!(refused.contains("place triage@answer declares outcomes answered"), "{refused}");
    let wrong = Navigate { outcome: Some("bug".to_owned()), ..finish.clone() };
    let refused = answer_now(&lead.trails, &ant("lead"), wrong).await.unwrap_err();
    assert!(refused.starts_with("navigate names an outcome its place declares: place triage@answer"), "{refused}");
    let finish = Navigate { outcome: Some("answered".to_owned()), ..finish };
    assert_eq!(
        answer_now(&lead.trails, &ant("lead"), finish).await.unwrap(),
        format!("Run {run} is done with that result.")
    );
    assert_eq!(lead.result(&run).await, json!("a feature"));
    assert_eq!(lead.header(&run).await.route[1].outcome.as_deref(), Some("answered"));
    assert!(lead.trails.take(&woken).await.unwrap(), "a queued freehand wake does not prompt after finishing");

    let answer = r#"meta = {"name": "answer", "description": "Answers", "phases": [], "waypoints": {"answer": {"description": "Answers", "freehand": "Answer it."}}}
"#;
    save_for_colony(&server, "answer", answer).await;
    let started = lead.start_saved("answer", human_origin(), TrailLimits::default(), ThreadId::generate()).await;
    let woken = lead.wake().await;
    assert_eq!(woken.navigates.as_deref().unwrap().run, started, "a run starting at a freehand place waits there");
    assert!(woken.text.contains("Instructions:\nAnswer it."), "{}", woken.text);
    let go = Navigate {
        trail: Some("fix".parse().unwrap()),
        state: Some(json!({"issue": "ants-2"})),
        ..navigate(&started, NavigateAction::Go, "a bug after all")
    };
    answer_now(&lead.trails, &ant("lead"), go).await.unwrap();
    let step = lead.step().await;
    assert_eq!(step.text, "fix ants-2");
    let header = lead.header(&started).await;
    assert_eq!(header.route[1].via.outcome, None, "the place declares no outcomes");
}

#[tokio::test]
async fn a_trail_without_waypoints_forks_at_an_outcome_its_meta_declares() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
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
        untrusted_task: false,
        thread: ThreadId::generate(),
        limits: TrailLimits::default(),
        spends_from: None,
        work_branch: None,
    };
    let run = lead.trails.start(start).await.unwrap();
    let woken = lead.wake().await;
    assert_eq!(woken.navigates.as_deref().unwrap().place, None, "an inline script is no place of the map");
    assert!(woken.text.contains("at a fork of inline"), "{}", woken.text);
    let header = lead.header(&run).await;
    assert_eq!((header.route[0].at.as_deref(), header.route[0].outcome.as_deref()), (None, Some("carried")));
    let finish = navigate(&run, NavigateAction::Finish, "the vote is over");
    answer_now(&lead.trails, &ant("lead"), finish).await.unwrap();
    assert_eq!(lead.result(&run).await, Value::Null);
}
