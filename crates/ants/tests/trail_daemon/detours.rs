//! A detour's child run in flight while its run stops, resumes or its conductor restarts: a change_route detour stops
//! with its run, the step's answer held in the run's session, and resumes with it, handing the script that answer once
//! the detour ends; a restarted conductor takes the end of a detour that ran on across the restart, or that ended
//! unanswered while it was down, and hands the step's answer on once; and the navigator's detour runs on across a
//! restart, its end waking the navigator again once, also when the restart came between the writes of the session
//! and the header that store the detour or its end. An answer to the navigation before the detour, delivered again
//! once the navigator is asked anew, is refused, and a late notice carrying one is dropped.

use ants_proto::{CallAnswer, ChangeKind, Navigate, NavigateAction, NoticeKind, TrailFunction};

use super::children::human_origin;
use super::forks::{answer_now, navigate, start_triage, write_triage};
use super::moves::{asking, change, save};
use super::*;

const WORK: &str = r#"
first = await agent("first", ant="dev")
second = await agent("second", ant="dev")
[first, second]
"#;

/// A conductor with the trails work and lint saved in `dir`, running work: its first step answered "one" after its
/// ant asked a detour to lint with the input "src". The run and the detour's step.
async fn detouring(server: &NatsServer, dir: &Path) -> (Conductor, RunId, Envelope) {
    save(dir, "work", &[], None, WORK);
    save(dir, "lint", &[], None, "await agent(f\"lint {args}\", ant=\"ops\")\n");
    let mut lead = conductor_saving(server, &ants_binary(), Vec::new(), Some(dir.to_owned())).await;
    let run = lead.start_saved("work", human_origin(), TrailLimits::default(), ThreadId::generate()).await;
    let first = lead.step().await;
    let mut detour = change(ChangeKind::Detour, "lint", "style first");
    detour.state = Some(json!("src"));
    assert!(lead.trails.take(&asking(&first, detour)).await.unwrap());
    assert!(lead.reply(&first, "one").await);
    let linting = lead.step().await;
    assert_eq!((linting.text.as_str(), &linting.to), ("lint src", &ant("ops")));
    (lead, run, linting)
}

impl Conductor {
    /// Wait until the run `run` stores its detour, the child run `child`, sent, and `child` its step `step` sent.
    async fn detour_stored(&self, run: &RunId, child: &RunId, step: &Envelope) {
        eventually("the detour and its step are stored sent", async || {
            let detour =
                self.session(run).await.0.pending.iter().any(|call| call.child().as_ref() == Some(child) && call.sent);
            detour && self.session(child).await.0.pending.iter().any(|call| call.message == step.id && call.sent)
        })
        .await;
    }

    /// The notes on the thread of `run` telling a detour's end.
    async fn detour_ends(&self, run: &RunId) -> Vec<String> {
        let thread = self.header(run).await.thread;
        self.notes.on(&thread).into_iter().map(|post| post.text).filter(|text| text.contains(" ended")).collect()
    }
}

/// The next step after `first`, answered "two", ends the run `run` with the script having taken `first`'s answer "one"
/// unchanged, and the detour `child` ended with `result`, told once.
async fn goes_on_once(lead: &mut Conductor, run: &RunId, child: &RunId, result: &str) {
    let second = lead.step().await;
    assert!(second.text.starts_with("second\n\nDetours taken on this run"), "{}", second.text);
    assert!(second.text.ends_with(&format!("style first. Result: {result}")), "{}", second.text);
    assert!(lead.reply(&second, "two").await);
    assert_eq!(lead.result(run).await, json!(["one", "two"]), "the script took the step's answer unchanged");
    let header = lead.header(run).await;
    let [taken] = &header.detours[..] else { panic!("{:?}", header.detours) };
    assert_eq!((&taken.run, taken.result.as_deref()), (child, Some(result)));
    let ends = lead.detour_ends(run).await;
    assert_eq!(ends, [format!("The detour to lint that dev took answering step 0 ended: {result}")]);
    assert!(lead.sends_no_step(Duration::from_millis(300)).await, "the run goes on once");
}

#[tokio::test]
async fn a_run_stopped_while_its_detour_runs_stops_it_and_resumed_hands_the_step_s_answer_on_once() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-detour-stop");
    let (mut lead, run, linting) = detouring(&server, &dir).await;
    let child = linting.trail_step.as_ref().unwrap().run.clone();
    lead.detour_stored(&run, &child, &linting).await;

    let human = ants_test_support::human();
    let waiting = lead.trails.stop(&run, &human).await.unwrap();
    let waiting: Vec<_> = waiting.iter().map(|step| (step.to.clone(), step.message)).collect();
    assert_eq!(waiting, [(ant("ops"), linting.id)], "the detour's step is for the human to withdraw");
    assert_eq!(lead.header(&child).await.state, RunState::Stopped { by: human.clone() }, "the detour stops too");
    let header = lead.header(&run).await;
    assert_eq!(header.state, RunState::Stopped { by: human.clone() });
    let [detour] = &header.detours[..] else { panic!("{:?}", header.detours) };
    assert_eq!((&detour.run, detour.result.as_deref()), (&child, None), "the detour is under way");
    let (session, _) = lead.session(&run).await;
    let [held] = &session.changes[..] else { panic!("{:?}", session.changes) };
    let answer = held.answer.as_ref().expect("the step's answer is held with the detour");
    assert_eq!((held.call, answer.function, &answer.answer), (0, TrailFunction::Agent, &CallAnswer::Ok(json!("one"))));
    let [call] = &session.pending[..] else { panic!("{:?}", session.pending) };
    assert_eq!((call.call, call.function, call.child()), (0, TrailFunction::Trail, Some(child.clone())));
    let ended = lead.notes(&lead.header(&child).await.thread, 2).await.pop().unwrap();
    assert!(ended.ends_with(&format!("; `ants trail resume {run}` continues it.")), "the parent's resume: {ended}");
    assert!(lead.reply(&linting, "late").await, "the stopped detour's step's reply is not prompted");
    assert!(lead.sends_no_step(Duration::from_secs(1)).await);
    assert!(lead.detour_ends(&run).await.is_empty());

    lead.trails.resume(&run, &human, None).await.unwrap();
    let again = lead.step().await;
    assert_ne!(again.id, linting.id, "the detour sends its step anew");
    assert_eq!((again.text.as_str(), &again.trail_step.as_ref().unwrap().run), ("lint src", &child), "the same run");
    assert!(lead.reply(&again, "clean").await);
    Box::pin(goes_on_once(&mut lead, &run, &child, "done: clean")).await;
    assert_eq!(lead.header(&run).await.steps, 4, "the detour's step sent anew counts once");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_conductor_restarted_while_a_detour_runs_takes_its_end_and_hands_the_step_s_answer_on_once() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-detour-restart");
    let (lead, run, linting) = detouring(&server, &dir).await;
    let child = linting.trail_step.as_ref().unwrap().run.clone();
    lead.detour_stored(&run, &child, &linting).await;
    drop(lead);

    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    assert!(lead.sends_no_step(Duration::from_secs(2)).await, "neither the detour nor the run sends a step again");
    assert!(lead.reply(&linting, "clean").await, "the restored detour takes the reply of its step");
    Box::pin(goes_on_once(&mut lead, &run, &child, "done: clean")).await;
    assert_eq!(lead.header(&run).await.steps, 4);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_detour_that_ended_unanswered_while_its_conductor_was_down_hands_the_step_s_answer_on_once() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-detour-reconcile");
    let (lead, run, linting) = detouring(&server, &dir).await;
    let child = linting.trail_step.as_ref().unwrap().run.clone();
    lead.detour_stored(&run, &child, &linting).await;
    let mut ended = lead.header(&child).await;
    drop(lead);
    // Its end stored, its parent not answered, as when the parent's records could not be read then.
    (ended.state, ended.ended_at) = (RunState::Done { result: json!("tidy") }, Some(chrono::Utc::now()));
    let runs = DirectKv::new(&server_js(&server).await, None, TRAIL_RUNS_BUCKET).await.unwrap();
    runs.put(trail_run_key(&ant("lead"), &child), serde_json::to_vec(&ended).unwrap()).await.unwrap();

    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    Box::pin(goes_on_once(&mut lead, &run, &child, "done: tidy")).await;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A JetStream context on `server`, as the conductor.
async fn server_js(server: &NatsServer) -> async_nats::jetstream::Context {
    ants_daemon::bus::connect(&server.url, None, None, &ant("lead"), "edit").await.unwrap().1
}

/// A conductor with the trails triage, fix and probe saved in `dir`, running triage to its fork, where its navigator
/// takes a detour to probe with the input "logs", the detour's step stored sent. The run, its thread and the detour's
/// step.
async fn navigator_detouring(server: &NatsServer, dir: &Path) -> (Conductor, RunId, ThreadId, Envelope) {
    write_triage(dir);
    save(dir, "probe", &[], None, "await agent(f\"probe {args}\", ant=\"ops\")\n");
    let mut lead = conductor_saving(server, &ants_binary(), Vec::new(), Some(dir.to_owned())).await;
    let (run, thread) = start_triage(&mut lead, "bug").await;
    lead.wake().await;
    let detour = Navigate {
        trail: Some("probe".parse().unwrap()),
        state: Some(json!("logs")),
        ..navigate(&run, NavigateAction::Detour, "look first")
    };
    let taken = answer_now(&lead.trails, &ant("lead"), detour).await.unwrap();
    assert!(taken.contains("takes a detour to probe"), "{taken}");
    let probing = lead.step().await;
    assert_eq!((probing.text.as_str(), &probing.to), ("probe logs", &ant("ops")));
    let child = probing.trail_step.as_ref().unwrap().run.clone();
    lead.detour_stored(&run, &child, &probing).await;
    (lead, run, thread, probing)
}

/// The navigator of `run`, on `thread`, woken once its detour ended "a null pointer", the wake stored sent.
async fn woken_after_the_detour(lead: &mut Conductor, run: &RunId, thread: &ThreadId) {
    let woken = lead.wake().await;
    assert_eq!((&woken.to, &woken.thread_id), (&ant("lead"), thread));
    assert!(woken.text.contains("- Latest detours:") && woken.text.contains("done: a null pointer"), "{}", woken.text);
    eventually("the wake is stored sent", async || {
        lead.header(run).await.navigation.is_some_and(|navigation| navigation.woken && navigation.detour.is_none())
    })
    .await;
    assert!(lead.wakes_no_one(Duration::from_millis(300)).await, "woken once");
}

#[tokio::test]
async fn a_run_stopped_while_its_navigator_s_detour_runs_resumes_it_after_a_restart_and_wakes_the_navigator_once() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-detour-navigator-stop");
    let (lead, run, thread, probing) = Box::pin(navigator_detouring(&server, &dir)).await;
    let child = probing.trail_step.as_ref().unwrap().run.clone();
    let human = ants_test_support::human();
    let waiting = lead.trails.stop(&run, &human).await.unwrap();
    assert_eq!(waiting.iter().map(|step| step.message).collect::<Vec<_>>(), [probing.id]);
    assert_eq!(lead.header(&child).await.state, RunState::Stopped { by: human.clone() }, "the detour stops too");
    let navigation = lead.header(&run).await.navigation.expect("the stopped run still waits on its navigator");
    assert_eq!(navigation.detour.as_ref(), Some(&child));
    drop(lead);

    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    lead.trails.resume(&run, &human, None).await.unwrap();
    let again = lead.step().await;
    assert_ne!(again.id, probing.id, "the detour sends its step anew");
    assert_eq!((again.text.as_str(), &again.trail_step.as_ref().unwrap().run), ("probe logs", &child));
    assert!(!lead.told.iter().any(|sent| sent.navigates.is_some()), "no wake while the detour runs");
    assert!(lead.reply(&again, "a null pointer").await);
    woken_after_the_detour(&mut lead, &run, &thread).await;
    let go = Navigate { trail: Some("fix".parse().unwrap()), ..navigate(&run, NavigateAction::Go, "fix it") };
    answer_now(&lead.trails, &ant("lead"), go).await.unwrap();
    let fixing = lead.step().await;
    assert!(fixing.text.starts_with("fix ants-1"), "{}", fixing.text);
    assert!(lead.reply(&fixing, "fixed").await);
    assert_eq!(lead.result(&run).await, json!("fixed"));
    assert_eq!(lead.header(&run).await.steps, 4, "the detour's step sent anew counts once");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn the_navigator_s_detour_runs_on_across_a_restart_and_its_end_wakes_the_navigator_again_once() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-detour-navigator");
    let (lead, run, thread, probing) = Box::pin(navigator_detouring(&server, &dir)).await;
    let child = probing.trail_step.as_ref().unwrap().run.clone();
    drop(lead);

    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    assert!(lead.wakes_no_one(Duration::from_secs(2)).await, "no step again, and no wake while the detour runs");
    let navigation = lead.header(&run).await.navigation.expect("the run waits on its navigator");
    assert_eq!(navigation.detour.as_ref(), Some(&child));
    let go = Navigate { trail: Some("fix".parse().unwrap()), ..navigate(&run, NavigateAction::Go, "too soon") };
    let refused = answer_now(&lead.trails, &ant("lead"), go.clone()).await.unwrap_err();
    assert!(refused.contains("to end first"), "{refused}");
    assert!(lead.reply(&probing, "a null pointer").await, "the restored detour takes the reply of its step");
    woken_after_the_detour(&mut lead, &run, &thread).await;
    drop(lead);

    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    assert!(lead.wakes_no_one(Duration::from_millis(800)).await, "a navigator woken is not woken again");
    answer_now(&lead.trails, &ant("lead"), go).await.unwrap();
    let fixing = lead.step().await;
    let carried = "fix ants-1\n\nDetours taken on this run, by the ants answering its steps:\n- trail probe by lead, \
                   answering step 3: look first. Result: done: a null pointer";
    assert_eq!(fixing.text, carried, "the fork's state goes on to the place chosen, carrying the detour");
    assert!(lead.reply(&fixing, "fixed").await);
    assert_eq!(lead.result(&run).await, json!("fixed"));
    let header = lead.header(&run).await;
    let [taken] = &header.detours[..] else { panic!("{:?}", header.detours) };
    assert_eq!((&taken.run, taken.result.as_deref()), (&child, Some("done: a null pointer")));
    assert_eq!(header.route.len(), 2);
    assert_eq!(lead.ended(&child).await, RunState::Done { result: json!("a null pointer") });
    assert!(lead.sends_no_step(Duration::from_millis(300)).await);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn an_answer_to_the_navigation_before_a_detour_is_refused_once_the_navigator_is_asked_anew() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-detour-navigator-late");
    write_triage(&dir);
    save(&dir, "probe", &[], None, "await agent(f\"probe {args}\", ant=\"ops\")\n");
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    let (run, thread) = start_triage(&mut lead, "bug").await;
    let first = lead.wake().await.navigates.unwrap().since;
    let detour = Navigate {
        since: first,
        trail: Some("probe".parse().unwrap()),
        state: Some(json!("logs")),
        ..navigate(&run, NavigateAction::Detour, "look first")
    };
    lead.trails.navigate(&ant("lead"), detour.clone()).await.unwrap();
    let probing = lead.step().await;
    assert!(lead.reply(&probing, "a null pointer").await);
    let again = lead.wake().await.navigates.unwrap().since;
    assert!(again > first, "asked anew after the detour");

    let late = lead.trails.navigate(&ant("lead"), detour.clone()).await.unwrap_err();
    assert!(late.starts_with(&format!("run {run} no longer waits on the navigation answered")), "{late}");
    let notice = Envelope::on_thread(thread.clone(), ant("lead"), ant("lead"), "[ants] lead navigates")
        .as_notice(NoticeKind::Navigate);
    let notice = Envelope { navigate: Some(Box::new(detour)), ..notice };
    assert!(lead.trails.take(&notice).await.unwrap(), "a late notice is taken");
    assert!(lead.wakes_no_one(Duration::from_millis(300)).await, "and told no refusal");
    let header = lead.header(&run).await;
    assert_eq!(header.detours.len(), 1, "no second detour");
    assert_eq!(header.navigation.map(|navigation| navigation.since), Some(again));

    let go =
        Navigate { since: again, trail: Some("fix".parse().unwrap()), ..navigate(&run, NavigateAction::Go, "fix") };
    lead.trails.navigate(&ant("lead"), go).await.unwrap();
    assert!(lead.step().await.text.starts_with("fix ants-1"));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_navigator_s_detour_stored_in_the_session_alone_ends_waking_the_navigator_and_keeps_the_fork_s_state() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-detour-navigator-unmarked");
    write_triage(&dir);
    save(&dir, "probe", &[], None, "await agent(f\"probe {args}\", ant=\"ops\")\n");
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    let (run, thread) = start_triage(&mut lead, "bug").await;
    lead.wake().await;
    eventually("the wake is stored sent", async || lead.header(&run).await.navigation.is_some_and(|n| n.woken)).await;
    let before = lead.header(&run).await;
    let detour = Navigate {
        trail: Some("probe".parse().unwrap()),
        state: Some(json!("logs")),
        ..navigate(&run, NavigateAction::Detour, "look first")
    };
    answer_now(&lead.trails, &ant("lead"), detour).await.unwrap();
    let probing = lead.step().await;
    let child = probing.trail_step.as_ref().unwrap().run.clone();
    lead.detour_stored(&run, &child, &probing).await;
    drop(lead);
    // As if the daemon stopped after storing the session holding the detour, before the header naming it.
    let runs = DirectKv::new(&server_js(&server).await, None, TRAIL_RUNS_BUCKET).await.unwrap();
    runs.put(trail_run_key(&ant("lead"), &run), serde_json::to_vec(&before).unwrap()).await.unwrap();

    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    assert!(lead.reply(&probing, "a null pointer").await, "the restored detour takes the reply of its step");
    woken_after_the_detour(&mut lead, &run, &thread).await;
    let go = Navigate { trail: Some("fix".parse().unwrap()), ..navigate(&run, NavigateAction::Go, "fix it") };
    answer_now(&lead.trails, &ant("lead"), go).await.unwrap();
    let fixing = lead.step().await;
    assert!(fixing.text.starts_with("fix ants-1"), "the fork's state goes on: {}", fixing.text);
    assert!(lead.reply(&fixing, "fixed").await);
    assert_eq!(lead.result(&run).await, json!("fixed"));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn the_end_of_a_navigator_s_detour_stored_on_the_header_alone_wakes_the_navigator_once_after_a_restart() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-detour-navigator-end-unstored");
    let (mut lead, run, thread, probing) = Box::pin(navigator_detouring(&server, &dir)).await;
    let (session, state) = lead.session(&run).await;
    assert!(lead.reply(&probing, "a null pointer").await);
    woken_after_the_detour(&mut lead, &run, &thread).await;
    let mut header = lead.header(&run).await;
    // As if the daemon stopped after storing the header the detour's end left, before the session and the wake.
    header.navigation.as_mut().unwrap().woken = false;
    let runs = DirectKv::new(&server_js(&server).await, None, TRAIL_RUNS_BUCKET).await.unwrap();
    runs.put(trail_run_key(&ant("lead"), &run), serde_json::to_vec(&header).unwrap()).await.unwrap();
    lead.put_session(&run, session, &state).await;
    drop(lead);

    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.clone())).await;
    woken_after_the_detour(&mut lead, &run, &thread).await;
    let go = Navigate { trail: Some("fix".parse().unwrap()), ..navigate(&run, NavigateAction::Go, "fix it") };
    answer_now(&lead.trails, &ant("lead"), go).await.unwrap();
    let fixing = lead.step().await;
    assert!(fixing.text.starts_with("fix ants-1"), "{}", fixing.text);
    assert!(lead.reply(&fixing, "fixed").await);
    assert_eq!(lead.result(&run).await, json!("fixed"));
    let header = lead.header(&run).await;
    let [taken] = &header.detours[..] else { panic!("{:?}", header.detours) };
    assert_eq!(taken.result.as_deref(), Some("done: a null pointer"));
    std::fs::remove_dir_all(&dir).unwrap();
}
