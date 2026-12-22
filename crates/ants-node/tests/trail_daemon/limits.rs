//! A run failing on its wall time, compute, session or memory, named in its record, and resumed from it where a
//! resume may continue it; a stop arriving while the script computes, and a resume after the conductor's daemon
//! restarted while the run was stopped; a stopped run past its wall time, which ends untold.

use super::*;

/// Counts to the number its first step answers before its second step.
const COUNTING: &str = r#"
a = await agent("a", ant="dev")
n = 0
for i in range(int(a)):
    n += 1
b = await agent(f"b {n}", ant="ops")
b
"#;

/// Iterations of [`COUNTING`]'s loop that take a worker well over a 100 ms compute limit and well under the default
/// 10 s.
const COUNT: &str = "3000000";

/// The state `run` ended in, failed, and the error and limit of it.
async fn failed(lead: &Conductor, run: &RunId) -> (String, Option<RunLimit>) {
    match lead.ended(run).await {
        RunState::Failed { error, limit, .. } => (error, limit),
        state => panic!("not failed: {state:?}"),
    }
}

#[tokio::test]
async fn a_run_past_its_compute_limit_fails_naming_it_and_a_resume_computes_again() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let limits = TrailLimits { compute_ms: 100, ..TrailLimits::default() };
    let run = lead.start(COUNTING, limits).await;
    let a = lead.step().await;
    assert!(lead.reply(&a, COUNT).await);
    let (error, limit) = failed(&lead, &run).await;
    assert_eq!(limit, Some(RunLimit::Compute), "{error}");
    assert!(error.contains("TimeoutError"), "{error}");
    assert!(lead.sends_no_step().await);

    // The resume computes again from the answer its journal holds, and fails the same way.
    lead.trails.resume(&run, &ants_test_support::human(), None).await.unwrap();
    let (again, limit) = failed(&lead, &run).await;
    assert_eq!(limit, Some(RunLimit::Compute), "{again}");
    assert!(lead.sends_no_step().await, "the answered step is not asked again");
}

#[tokio::test]
async fn a_run_failing_on_a_limit_on_two_resumes_in_a_row_keeps_the_answers_of_its_steps() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let run = lead.start(COUNTING, TrailLimits { compute_ms: 100, ..TrailLimits::default() }).await;
    let a = lead.step().await;
    assert!(lead.reply(&a, COUNT).await);
    assert_eq!(failed(&lead, &run).await.1, Some(RunLimit::Compute));
    for _ in 0..2 {
        lead.trails.resume(&run, &ants_test_support::human(), None).await.unwrap();
        let (error, limit) = failed(&lead, &run).await;
        assert_eq!(limit, Some(RunLimit::Compute), "{error}");
    }

    // A third resume under a limit the run fits computes past the answer of a, which goes out no more.
    lead.trails.resume(&run, &ants_test_support::human(), Some(TrailLimits::default())).await.unwrap();
    let b = lead.step().await;
    assert_eq!(b.text, format!("b {COUNT}"));
    assert!(lead.reply(&b, "B").await);
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!("B") });
}

#[tokio::test]
async fn a_run_past_its_compute_limit_resumes_under_a_raised_one_to_its_end() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let run = lead.start(COUNTING, TrailLimits { compute_ms: 100, ..TrailLimits::default() }).await;
    let a = lead.step().await;
    assert!(lead.reply(&a, COUNT).await);
    let (error, limit) = failed(&lead, &run).await;
    assert_eq!(limit, Some(RunLimit::Compute), "{error}");

    // The raised limit reaches the restored session, dumped under the one the run started with.
    lead.trails.resume(&run, &ants_test_support::human(), Some(TrailLimits::default())).await.unwrap();
    let b = lead.step().await;
    assert_eq!(b.text, format!("b {COUNT}"));
    assert!(lead.reply(&b, "B").await);
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!("B") });
}

#[tokio::test]
async fn a_run_whose_session_outgrows_its_limit_fails_naming_it_and_resumes_under_a_raised_one() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let script = r#"
a = await agent("a", ant="dev")
big = "x" * int(a)
b = await agent("b", ant="ops")
[len(big), b]
"#;
    let run = lead.start(script, TrailLimits { session_bytes: 50_000, ..TrailLimits::default() }).await;
    let a = lead.step().await;
    assert!(lead.reply(&a, "100000").await);
    let (error, limit) = failed(&lead, &run).await;
    assert_eq!(limit, Some(RunLimit::Session), "{error}");
    assert!(error.contains("passes the limit of 50000 bytes"), "{error}");
    assert!(lead.sends_no_step().await);

    lead.trails.resume(&run, &ants_test_support::human(), Some(TrailLimits::default())).await.unwrap();
    let b = lead.step().await;
    assert!(lead.reply(&b, "B").await);
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!([100_000, "B"]) });
}

#[tokio::test]
async fn a_run_past_its_memory_fails_naming_it_and_takes_no_resume() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let script = r#"
a = await agent("a", ant="dev")
x = []
for i in range(int(a)):
    x.append("a" * 100000)
len(x)
"#;
    let run = lead.start(script, TrailLimits::default()).await;
    let a = lead.step().await;
    assert!(lead.reply(&a, "1000").await);
    let (error, limit) = failed(&lead, &run).await;
    assert_eq!(limit, Some(RunLimit::Memory), "{error}");
    assert!(error.contains("MemoryError: memory limit exceeded"), "{error}");
    let told = lead.told().await;
    assert!(told.text.contains(" failed (") && told.text.contains("MemoryError"), "{}", told.text);

    assert!(told.text.contains("No resume continues it: no flag raises its memory limit"), "{}", told.text);

    // No limit raises a script's memory, so a resume, which would fail the same way, is refused.
    let refused = lead.trails.resume(&run, &ants_test_support::human(), Some(TrailLimits::MAX)).await.unwrap_err();
    assert!(refused.contains("failed on its memory limit, which no resume raises"), "{refused}");
    assert!(matches!(lead.header(&run).await.state, RunState::Failed { .. }), "the run stays failed");
    assert!(lead.sends_no_step().await, "the answered step is not asked again");
}

#[tokio::test]
async fn a_run_out_of_turns_fails_naming_it_and_resumes_under_more() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let run = lead.start(TWO_STEPS, TrailLimits { turns: 1, ..TrailLimits::default() }).await;
    let a = lead.step().await;
    assert!(lead.reply(&a, "A").await);
    let (error, limit) = failed(&lead, &run).await;
    assert_eq!(limit, Some(RunLimit::Turns), "{error}");
    assert!(error.contains("limit of 1 turns"), "{error}");

    lead.trails
        .resume(&run, &ants_test_support::human(), Some(TrailLimits { turns: 10, ..TrailLimits::default() }))
        .await
        .unwrap();
    let b = lead.step().await;
    assert_eq!(b.to, ant("ops"));
    assert!(lead.reply(&b, "B").await);
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!("AB") });
    assert_eq!(lead.header(&run).await.turns, 2);
}

#[tokio::test]
async fn a_stop_while_the_script_computes_takes_effect_once_it_ends_listing_the_steps_it_then_waits_on() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    // A worker started once `hold` exists computes only once `go` does: how long the script computes is the test's,
    // not the machine's, which under load could take a loop past the compute limit and end the run before the stop.
    let dir = scratch_dir("trail-held-worker");
    let (worker, hold, computing, go) = (dir.join("worker"), dir.join("hold"), dir.join("computing"), dir.join("go"));
    let wrapper = format!(
        "#!/bin/sh\nif [ -e {hold:?} ]; then\n  touch {computing:?}\n  while [ ! -e {go:?} ]; do sleep 0.05; done\nfi\n\
         exec {:?} \"$@\"\n",
        ants_binary()
    );
    std::fs::write(&worker, wrapper).unwrap();
    std::process::Command::new("chmod").arg("+x").arg(&worker).status().unwrap();
    let mut lead = conductor(&server, &worker, Vec::new()).await;
    let run = lead.start(TWO_STEPS, TrailLimits::default()).await;
    let a = lead.step().await;
    std::fs::write(&hold, "").unwrap();
    assert!(lead.reply(&a, "A").await);
    eventually("the script computes", async || computing.exists()).await;
    let waiting = {
        let human = ants_test_support::human();
        let stopping = lead.trails.stop(&run, &human);
        tokio::pin!(stopping);
        // A stop that did not wait would answer on a round trip to the bus; no event tells it still waits, so the
        // wait is real, kept short.
        let early = tokio::time::timeout(Duration::from_millis(300), &mut stopping).await;
        assert!(early.is_err(), "the stop waits for the computation to end: {early:?}");
        std::fs::write(&go, "").unwrap();
        stopping.await.unwrap()
    };
    let b = lead.step().await;
    assert_eq!(b.text, "b");
    let waiting: Vec<_> = waiting.iter().map(|step| (step.to.clone(), step.message)).collect();
    assert_eq!(waiting, [(ant("ops"), b.id)], "the step sent as the computation ended is for the human to withdraw");
    assert_eq!(lead.header(&run).await.state, RunState::Stopped { by: ants_test_support::human() });
    assert!(lead.reply(&b, "late").await, "the stopped step's reply is not prompted");
    assert!(lead.sends_no_step().await);

    lead.trails.resume(&run, &ants_test_support::human(), None).await.unwrap();
    let again = lead.step().await;
    assert_ne!(again.id, b.id);
    assert!(lead.reply(&again, "B").await);
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!("AB") });
}

#[tokio::test]
async fn a_run_stopped_before_its_daemon_restarted_resumes_from_its_record() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let run = lead.start(TWO_STEPS, TrailLimits::default()).await;
    let a = lead.step().await;
    assert!(lead.reply(&a, "A").await);
    let b = lead.step().await;
    lead.trails.stop(&run, &ants_test_support::human()).await.unwrap();
    drop(lead);

    let mut again = conductor(&server, &ants_binary(), Vec::new()).await;
    assert!(again.sends_no_step().await, "a stopped run stays stopped");
    assert!(again.reply(&b, "late").await, "the stopped step's reply is not prompted after the restart");
    assert_eq!(again.header(&run).await.state, RunState::Stopped { by: ants_test_support::human() });
    again.trails.resume(&run, &ants_test_support::human(), None).await.unwrap();
    let fresh = again.step().await;
    assert_eq!((fresh.to.as_str(), fresh.text.as_str()), ("ops", "b"));
    assert!(fresh.id != b.id && fresh.thread_id != b.thread_id, "sent anew on a fresh thread");
    assert!(again.reply(&fresh, "B").await);
    assert_eq!(again.ended(&run).await, RunState::Done { result: json!("AB") });
}

#[tokio::test]
async fn a_run_past_its_wall_time_fails() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let limits = TrailLimits { wall_secs: 1, ..TrailLimits::default() };
    let run = lead.start(r#"await agent("never answered", ant="dev")"#, limits).await;
    lead.step().await;
    let mut state = RunState::Running;
    eventually("the run fails", async || {
        state = lead.header(&run).await.state;
        state.finished()
    })
    .await;
    let RunState::Failed { error, limit, stopped: None } = state else { panic!("not failed: {state:?}") };
    assert!(error.contains("wall time"), "{error}");
    assert_eq!(limit, Some(RunLimit::Wall), "the record says which limit failed it");
    let told = lead.told().await;
    assert!(told.text.contains(" failed (1 steps, 0 turns): ") && told.text.contains(&error), "{}", told.text);
    let raise = format!("`ants trail resume {run} --wall DUR` continues it, raising its 1s of wall time (at most 7d).");
    assert!(told.text.ends_with(&raise), "{}", told.text);

    let raised = TrailLimits { wall_secs: 3600, ..limits };
    lead.trails.resume(&run, &ants_test_support::human(), Some(raised)).await.unwrap();
    let step = lead.step().await;
    assert!(lead.reply(&step, "answered").await);
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!("answered") }, "resumed past its wall time");
}

#[tokio::test]
async fn a_run_stopped_past_its_wall_time_ends_untold_and_a_late_reply_names_the_stop() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let thread = ThreadId::generate();
    let limits = TrailLimits { wall_secs: 2, ..TrailLimits::default() };
    let run = lead.start_on(r#"await agent("a", ant="dev")"#, limits, thread.clone()).await;
    let step = lead.step().await;
    let lead_ant = ant("lead");
    lead.trails.stop(&run, &lead_ant).await.unwrap();
    assert!(lead.told().await.text.contains("was stopped by lead"), "the stop is told");

    assert!(lead.reply(&step, "late").await, "a reply after the stop prompts no conductor");
    let call = step.trail_step.as_ref().unwrap().call;
    let at = lead.header(&run).await.stopped_at.expect("the stop is dated");
    let noted = format!(
        "A reply from dev on the thread {} of step {call} to dev, which the run no longer waits on, stopped by lead at \
         {}, run {run}:\nlate",
        step.thread_id,
        at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    );
    eventually("the late reply is noted", async || lead.notes.on(&thread).iter().any(|note| note.text == noted)).await;

    let RunState::Failed { error, limit, stopped } = lead.ended(&run).await else { panic!("not failed") };
    assert_eq!((limit, stopped), (Some(RunLimit::Wall), Some(lead_ant)), "{error}");
    assert!(error.ends_with("wall time limit of 2 seconds while stopped by lead"), "{error}");
    eventually("the end is handled", async || lead.trails.unfinished().iter().all(|header| header.run != run)).await;
    assert!(lead.sends_no_step().await);
    assert!(lead.told.is_empty() && lead.invited.is_empty(), "told {:?}, invited {:?}", lead.told, lead.invited);
    let status = lead.trails.status(&run).await.unwrap();
    assert!(status.header.state.expired_stopped(), "trail_status still shows it: {:?}", status.header.state);

    let raised = TrailLimits { wall_secs: 3600, ..limits };
    lead.trails.resume(&run, &ants_test_support::human(), Some(raised)).await.unwrap();
    let step = lead.step().await;
    assert!(lead.reply(&step, "answered").await);
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!("answered") }, "resumed with more wall time");
}

#[tokio::test]
async fn a_fan_out_whose_record_would_pass_the_payload_fails_on_its_session_before_a_step() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let limits = TrailLimits { steps: 500, ..TrailLimits::default() };
    let script = r#"
prompt = "x" * 990
await parallel(*[agent(prompt + f"f{i}", ant="dev", label=f"f{i}") for i in range(250)])
"#;
    let run = lead.start(script, limits).await;
    let RunState::Failed { error, limit, stopped: None } = lead.ended(&run).await else { panic!("not failed") };
    assert_eq!(limit, Some(RunLimit::Session), "{error}");
    let max = ants_daemon::trail::MAX_RECORD;
    assert!(error.contains(&format!(" bytes, past the {max} it holds")), "{error}");
    assert!(lead.sends_no_step().await, "a step went out");
    assert_eq!(lead.header(&run).await.steps, 0, "the steps of the failed pass never went out");

    // A record of the largest size the check lets through fits NATS's payload.
    let (mut stored, _) = lead.session(&run).await;
    stored.session = String::new();
    let size = serde_json::to_vec(&stored).unwrap().len();
    stored.session = "x".repeat(max - size);
    assert_eq!(serde_json::to_vec(&stored).unwrap().len(), max);
    let runs = DirectKv::new(&lead.js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    runs.put(trail_session_key(&ant("lead"), &run), serde_json::to_vec(&stored).unwrap()).await.unwrap();
    let back = runs.get(trail_session_key(&ant("lead"), &run)).await.unwrap().unwrap();
    assert_eq!(back.len(), max);
}

#[tokio::test]
async fn a_run_failed_on_its_session_size_takes_no_resume() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let run = lead.start("big = \"x\" * 800000\nawait agent(\"go\", ant=\"dev\")\n", TrailLimits::default()).await;
    let RunState::Failed { limit, .. } = lead.ended(&run).await else { panic!("not failed") };
    assert_eq!(limit, Some(RunLimit::Session));
    let told = lead.told().await;
    assert!(told.text.ends_with("and take the same answers."), "{}", told.text);
    assert!(!told.text.contains("ants trail resume"), "{}", told.text);

    for limits in [None, Some(TrailLimits::MAX)] {
        let refused = lead.trails.resume(&run, &ants_test_support::human(), limits).await.unwrap_err();
        assert!(refused.contains("failed on its session size limit, which this resume does not raise"), "{refused}");
    }
    assert!(matches!(lead.header(&run).await.state, RunState::Failed { .. }), "the run stays failed");
}
