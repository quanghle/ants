//! The trail tools of an ant's MCP server: run_trail, trail_status and stop_trail.

use super::*;

#[tokio::test]
async fn run_trail_starts_a_saved_or_inline_trail_and_a_webhook_s_thread_runs_only_saved_ones() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-mcp");
    std::fs::create_dir_all(dir.join("saved")).unwrap();
    std::fs::write(dir.join("saved/count.py"), format!("{META}args[\"n\"] + 1\n")).unwrap();
    let lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.join("saved"))).await;
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;

    let asked =
        Envelope::new(ants_test_support::human(), ant("lead"), "count").with_owner(Some(ants_test_support::human()));
    let _turn = mcp.begin(&asked);
    let client = mcp_client(&mcp, &asked.thread_id).await;
    let script = format!("{META}args[\"n\"] * 10\n");
    let (ok, text) = run_trail(&client, json!({"script": script, "args": {"n": 4}, "wait": true})).await;
    assert!(ok && text.contains("is done. Result:\n40\nrate_trail(run: "), "{text}");
    let (ok, text) = run_trail(&client, json!({"name": "count", "args": {"n": 4}})).await;
    assert!(ok && text.starts_with("Started run "), "{text}");
    let run = started(&text);
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!(5) });
    let header = lead.header(&run).await;
    assert_eq!((&header.thread, header.owner.as_ref()), (&asked.thread_id, Some(&ants_test_support::human())));
    let (ok, text) = run_trail(&client, json!({"name": "count", "script": script})).await;
    assert!(!ok && text.contains("exactly one of `name`, `script` and `goal`"), "{text}");
    let limits = json!({"steps": 9, "at_once": 2, "turns": 30, "wall": "2h"});
    let (ok, text) = run_trail(&client, json!({"name": "count", "args": {"n": 1}, "limits": limits})).await;
    assert!(ok, "{text}");
    let asked = TrailLimits { steps: 9, concurrency: 2, turns: 30, wall_secs: 7200, ..TrailLimits::DEFAULT };
    assert_eq!(lead.header(&started(&text)).await.limits, asked, "the run's record keeps the limits asked for");
    for (limits, why) in [
        (json!({"steps": 501}), "limits: steps is over the most a run may take, 500"),
        (json!({"wall": "8d"}), "limits: wall is over the most a run may take, 7d"),
        (json!({"at_once": 0}), "limits: at_once must be more than 0"),
    ] {
        let (ok, text) = run_trail(&client, json!({"name": "count", "limits": limits})).await;
        assert!(!ok && text.contains(why), "{text}");
    }

    let hooked = Envelope::new(ant("github"), ant("lead"), "an issue").from_webhook();
    let _turn = mcp.begin(&hooked);
    let client = mcp_client(&mcp, &hooked.thread_id).await;
    let (ok, text) = run_trail(&client, json!({"script": script, "args": {"n": 1}})).await;
    assert!(!ok && text.contains("only saved trails"), "{text}");
    let (ok, text) = run_trail(&client, json!({"name": "count", "args": {"n": 1}, "wait": true})).await;
    assert!(ok && text.contains("is done. Result:\n2\n"), "{text}");
    assert!(!text.contains("park the task"), "a completed waited saved trail needs no handoff: {text}");

    let idle = ThreadId::generate();
    let (ok, text) = run_trail(&mcp_client(&mcp, &idle).await, json!({"name": "count"})).await;
    assert!(!ok && text.contains("no message is being handled"), "{text}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn run_trail_tells_the_conductor_to_park_for_a_saved_trails_steps_and_stop_before_taking_over() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-mcp-dispatch");
    std::fs::create_dir_all(dir.join("saved")).unwrap();
    std::fs::write(dir.join("saved/dispatch.py"), format!("{META}await agent(\"work\")\n")).unwrap();
    let mut lead = conductor_saving(&server, &ants_binary(), Vec::new(), Some(dir.join("saved"))).await;
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let asked =
        Envelope::new(ants_test_support::human(), ant("lead"), "conduct").with_owner(Some(ants_test_support::human()));
    let _turn = mcp.begin(&asked);
    let client = mcp_client(&mcp, &asked.thread_id).await;

    let tools = client.list_all_tools().await.unwrap();
    let description = tools.iter().find(|tool| tool.name == "run_trail").unwrap().description.as_deref().unwrap();
    for wording in [
        "a saved trail without `wait`",
        "park the task with `task_wait`",
        "end the turn",
        "do not edit or test the task in parallel",
        "call `stop_trail` before taking over by hand",
        "steps to the conductor itself wait for its current turn to end",
    ] {
        assert!(description.contains(wording), "{wording:?} in {description}");
    }

    let (ok, text) = run_trail(&client, json!({"name": "dispatch"})).await;
    assert!(ok && text.starts_with("Started run "), "{text}");
    for wording in [
        "is dispatching its steps",
        "park the task with `task_wait`",
        "end the turn",
        "do not edit or test the task in parallel",
        "call `stop_trail` before taking over by hand",
        "Steps to the conductor wait for its current turn to end",
    ] {
        assert!(text.contains(wording), "{wording:?} in {text}");
    }
    let run = started(&text);
    let step = lead.step().await;
    assert_eq!(step.to, ant("lead"), "the step goes to the conductor on a fresh thread");
    assert_ne!(step.thread_id, asked.thread_id);
    let (ok, text) = call(&client, "stop_trail", json!({"run": run.as_str()})).await;
    assert!(ok && text.starts_with(&format!("Stopped run {run}")), "{text}");
    assert!(lead.reply(&step, "too late").await, "the stopped run takes no more step replies");

    let script = format!("{META}1\n");
    let (ok, text) = run_trail(&client, json!({"script": script, "wait": true})).await;
    assert!(ok && text.contains("is done. Result:\n1\n"), "{text}");
    assert!(!text.contains("park the task"), "a completed waited run needs no handoff: {text}");
    let (ok, text) = run_trail(&client, json!({"name": "dispatch", "wait": true, "timeout": "1s"})).await;
    assert!(ok && text.contains("It had not ended after"), "{text}");
    assert!(!text.contains("park the task"), "the explicit wait is distinct from an asynchronous start: {text}");
    let run = started(&text);
    let step = lead.step().await;
    let (ok, text) = call(&client, "stop_trail", json!({"run": run.as_str()})).await;
    assert!(ok, "{text}");
    assert!(lead.reply(&step, "too late").await);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn trail_status_and_stop_trail_reach_only_the_runs_the_ant_conducts() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-mcp-status");
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let asked =
        Envelope::new(ants_test_support::human(), ant("lead"), "review").with_owner(Some(ants_test_support::human()));
    let _turn = mcp.begin(&asked);
    let client = mcp_client(&mcp, &asked.thread_id).await;
    let script = format!("{META}phase(\"one\")\nawait agent(\"go\", ant=\"dev\", label=\"the go\")\n");
    let (ok, text) = run_trail(&client, json!({"script": script})).await;
    assert!(ok, "{text}");
    let run = started(&text);
    let step = lead.step().await;

    let (ok, status) = call(&client, "trail_status", json!({"run": run.as_str()})).await;
    assert!(ok, "{status}");
    for told in [": running.", "Spent 1 of 50 steps, 0 of 500 turns", "of 1d wall time", "to ant dev (the go)"] {
        assert!(status.contains(told), "{told:?} in {status}");
    }
    let (ok, listed) = call(&client, "trail_status", json!({})).await;
    assert!(ok && listed.contains(run.as_str()) && listed.contains("1 of 50 steps"), "{listed}");

    let mut other = lead.header(&run).await;
    (other.conductor, other.run) = (ant("dev"), RunId::generate());
    let runs = DirectKv::new(&lead.js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    runs.put(other.key(), serde_json::to_vec(&other).unwrap()).await.unwrap();
    for tool in ["trail_status", "stop_trail"] {
        let (ok, text) = call(&client, tool, json!({"run": other.run.as_str()})).await;
        assert!(!ok && text.contains(&format!("lead conducts no run {}", other.run)), "{tool}: {text}");
    }
    let (ok, text) = call(&client, "stop_trail", json!({"run": "nonsense"})).await;
    assert!(!ok && text.contains("nonsense"), "{text}");

    let (ok, text) = call(&client, "stop_trail", json!({"run": run.as_str()})).await;
    assert!(ok && text.starts_with(&format!("Stopped run {run}")), "{text}");
    assert!(
        text.contains(&format!("dev message {} (queued): ants withdraw dev {}", step.id, step.id)),
        "the step for a human to withdraw: {text}"
    );
    assert_eq!(lead.header(&run).await.state, RunState::Stopped { by: ant("lead") });
    assert!(lead.told().await.text.contains("was stopped by lead"));
    let (ok, status) = call(&client, "trail_status", json!({"run": run.as_str()})).await;
    assert!(ok && status.contains("stopped by lead") && status.contains("ants trail resume"), "{status}");
    let attempts = ants_daemon::bus::ensure_attempts(&lead.js, None, &ant("lead")).await.unwrap();
    let marks = ants_daemon::delivery::attempts::Attempts::new(attempts.clone(), ant("dev"));
    marks.take_up(&step, std::time::SystemTime::now()).await.unwrap();
    let (ok, text) = call(&client, "stop_trail", json!({"run": run.as_str()})).await;
    assert!(
        ok && text.contains(&format!("dev message {} (running): ants cancel dev {}", step.id, step.thread_id)),
        "a repeated stop lists the running step and its cancel command: {text}"
    );
    marks.finish(&step).await;
    let (ok, text) = call(&client, "stop_trail", json!({"run": run.as_str()})).await;
    assert!(ok && !text.contains(&step.id.to_string()), "a finished step is no longer waiting: {text}");
    assert!(lead.reply(&step, "late").await, "a stopped step's reply is not prompted");
    assert!(lead.sends_no_step().await);

    lead.trails.resume(&run, &ants_test_support::human(), None).await.unwrap();
    let step = lead.step().await;
    assert!(attempts.get(ants_proto::message_mark_key(&ant("dev"), &step.id)).await.unwrap().is_none());
    assert!(lead.reply(&step, "went").await);
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!("went") });
    let (ok, status) = call(&client, "trail_status", json!({"run": run.as_str()})).await;
    assert!(ok && status.contains(": done.") && status.contains("Result:\nwent\nrate_trail(run: "), "{status}");
    let (ok, listed) = call(&client, "trail_status", json!({})).await;
    assert!(ok && listed == "This ant conducts no run that has not ended.", "{listed}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn stopping_from_the_thread_of_a_step_to_the_conductor_does_not_withdraw_that_step() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-mcp-stop-own");
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let caller =
        Envelope::new(ants_test_support::human(), ant("lead"), "conduct").with_owner(Some(ants_test_support::human()));
    let _turn = mcp.begin(&caller);
    let client = mcp_client(&mcp, &caller.thread_id).await;
    let script = format!("{META}await agent(\"own\")\n");
    let (ok, text) = run_trail(&client, json!({"script": script})).await;
    assert!(ok, "{text}");
    let run = started(&text);
    let step = lead.step().await;
    let _turn = mcp.begin(&step);
    let client = mcp_client(&mcp, &step.thread_id).await;
    let (ok, text) = call(&client, "stop_trail", json!({"run": run.as_str()})).await;
    assert!(ok && !text.contains("ants withdraw") && !text.contains("ants cancel"), "{text}");
    let attempts = ants_daemon::bus::ensure_attempts(&lead.js, None, &ant("lead")).await.unwrap();
    assert!(attempts.get(ants_proto::message_mark_key(&ant("lead"), &step.id)).await.unwrap().is_none());
    assert_eq!(lead.header(&run).await.state, RunState::Stopped { by: ant("lead") });
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_repeated_stop_from_another_thread_ends_the_own_step_that_called_the_first_stop() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let dir = scratch_dir("trail-mcp-repeat-own");
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let mcp = lead_mcp(&dir, &lead.js, &lead.trails).await;
    let caller = Envelope::new(ants_test_support::human(), ant("lead"), "conduct");
    let _turn = mcp.begin(&caller);
    let client = mcp_client(&mcp, &caller.thread_id).await;
    let script = format!("{META}await agent(\"own\")\n");
    let (ok, text) = run_trail(&client, json!({"script": script})).await;
    assert!(ok, "{text}");
    let run = started(&text);
    let step = lead.step().await;
    let _turn = mcp.begin(&step);
    let own = mcp_client(&mcp, &step.thread_id).await;
    assert!(call(&own, "stop_trail", json!({"run": run.as_str()})).await.0);
    let attempts = ants_daemon::bus::ensure_attempts(&lead.js, None, &ant("lead")).await.unwrap();
    let key = ants_proto::message_mark_key(&ant("lead"), &step.id);
    assert!(attempts.get(&key).await.unwrap().is_none());
    let header = lead.header(&run).await;
    assert!(lead.told().await.text.contains("was stopped by lead"));

    assert!(call(&own, "stop_trail", json!({"run": run.as_str()})).await.0);
    assert!(attempts.get(&key).await.unwrap().is_none(), "the same caller stays protected");
    assert!(call(&client, "stop_trail", json!({"run": run.as_str()})).await.0);
    let mark = attempts.get(&key).await.unwrap().expect("a different caller withdraws the protected step");
    assert!(matches!(serde_json::from_slice(&mark).unwrap(), ants_proto::MessageMark::Withdrawn { .. }));
    assert_eq!(lead.header(&run).await, header, "a repeated stop keeps the original stop");
    assert!(lead.sends_no_step().await && lead.told.is_empty(), "no repeated end is sent");
    std::fs::remove_dir_all(&dir).unwrap();
}
