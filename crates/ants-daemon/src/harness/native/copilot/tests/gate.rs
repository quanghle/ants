//! The SDK's pre-tool requests gate native and MCP tools, letting reads and tool search through, independently of permission requests, on create and resume: in a session whose ants MCP server was restarted before the prompt too, and in the new session a prompt moves to when the restart fails.

use ants_proto::{Envelope, Requester, TaskChange, TaskOp, TaskOutcome, TaskRequest, UserId};

use super::*;
use crate::pool::{Pool, SessionStore};
use crate::tasks::attempts::tests::Fixture;
use crate::tasks::gate::{AttemptGate, UnsupportedGate};

#[tokio::test]
async fn pre_tool_use_gates_auto_approved_shell_and_writes_on_create_and_resume() {
    let Some(fixture) = Fixture::start().await else { return };
    let (task, fence, thread) = fixture.started("Read the fixture", "m1").await;
    let ant: UserId = "dev-b".parse().unwrap();
    let envelope = Envelope::on_thread(thread.clone(), ants_test_support::human(), ant.clone(), "go");
    let gate = AttemptGate::of(Some(&fixture.stores), &ant, &envelope).await.unwrap().unwrap();

    const HOOK_ID: usize = 100;
    let names = ["view", "tool_search_tool", "ants-task", "ants-run_trail", "bash", "create", "task", "elsewhere-task"];
    // Each session opens with the ants server failed; restarting it connects it but for the third time.
    let (status, restarts) = (Arc::new(Mutex::new("failed")), Arc::new(Mutex::new(0)));
    let played = Played::new("copilot-trail-gate", "", move |method, params| {
        let sid = &params["sessionId"];
        let mut status = status.lock().unwrap();
        match method {
            "session.create" | "session.resume" => {
                *status = "failed";
                None
            }
            "session.mcp.list" => Some(Answer::ok(json!({ "servers": [{ "name": "ants", "status": *status }] }))),
            "session.mcp.restartServer" => {
                let mut restarts = restarts.lock().unwrap();
                *restarts += 1;
                *status = if *restarts == 3 { "failed" } else { "connected" };
                Some(Answer::ok(json!({})))
            }
            "session.send" => {
                let mut events = pre_tool_uses(sid, HOOK_ID, &names);
                events.push(event(
                    sid,
                    "permission.requested",
                    json!({"requestId": "p1", "permissionRequest": {
                        "kind": "shell", "toolCallId": "p1", "fullCommandText": "cargo test"
                    }}),
                ));
                Some(default_answer(method, params).then(events))
            }
            "session.permissions.handlePendingPermissionRequest" => {
                Some(Answer::ok(json!({"success": true})).then(idle(sid, false)))
            }
            _ => None,
        }
    });
    let launch = played
        .launch(ModelSettings::default())
        .for_thread(&thread)
        .with_mcp(Arc::new(|_: &crate::harness::McpSession<'_>| {
            vec![McpServer::Stdio(McpServerStdio::new("ants", "/bin/ants"))]
        }))
        .with_trail_gate(Some(gate));

    let check = async |offset: usize, blocked: bool| {
        until(|| played.requests("rpc.response").len() == offset + names.len()).await;
        let responses = played.requests("rpc.response");
        for (i, name) in names.into_iter().enumerate() {
            let response = responses[offset..].iter().find(|r| r["id"] == HOOK_ID + i).unwrap();
            assert!(response.get("error").is_none(), "{response}");
            let refused = blocked && !matches!(name, "view" | "tool_search_tool" | "ants-task" | "ants-run_trail");
            let output = &response["result"]["output"];
            if refused {
                assert_eq!(output["permissionDecision"], "deny", "{response}");
                assert!(output["permissionDecisionReason"].as_str().unwrap().contains("run_trail"));
            } else {
                assert!(output["permissionDecision"].is_null(), "{response}");
            }
        }
    };
    let prompt = async |session: &Session, text: &str| {
        let result = tokio::time::timeout(Duration::from_secs(10), session.prompt(text)).await;
        assert!(matches!(result, Ok(Ok(_))), "{text}: {result:?}; requests: {:?}", *played.requests.lock().unwrap());
    };

    let session = Session::start(&launch, None).await.unwrap();
    prompt(&session, "inspect the fixture").await;
    check(0, true).await;
    let id = session.id();
    session.close().await;
    assert_eq!(played.requests("session.create")[0]["hooks"]["hasHandlers"], true);

    let session = Session::start(&launch, Some(id.clone())).await.unwrap();
    prompt(&session, "after the wait").await;
    check(names.len(), true).await;
    assert_eq!(played.requests("session.resume")[0]["hooks"]["hasHandlers"], true);
    session.close().await;

    // The third restart fails: the prompt goes to a new session, gated as well.
    let session = Session::start(&launch, Some(id)).await.unwrap();
    prompt(&session, "after another wait").await;
    check(2 * names.len(), true).await;
    restarted_before_each_send(&played);

    let op = TaskOp::Change { task, change: TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() } };
    let mut link = TaskRequest::new(&Requester::Ant(ant), op);
    link.thread_id = Some(thread);
    link.fence = Some(fence);
    assert!(matches!(fixture.keeping.ask(&link).await.unwrap(), Some(TaskOutcome::Applied { .. })));
    prompt(&session, "after recording a skip").await;
    check(3 * names.len(), false).await;
    let decisions = played.requests("session.permissions.handlePendingPermissionRequest");
    assert_eq!(
        decisions.iter().map(|request| request["result"]["kind"].as_str().unwrap()).collect::<Vec<_>>(),
        ["reject", "reject", "reject", "approve-once"]
    );
    session.close().await;
}

/// A pre-tool request of each of `names`, numbered from `first`.
fn pre_tool_uses(sid: &Value, first: usize, names: &[&str]) -> Vec<Value> {
    let input = |name| json!({ "sessionId": sid, "timestamp": 1.0, "cwd": "/w", "toolName": name, "toolArgs": {} });
    let invoke = |(i, name)| {
        json!({
            "jsonrpc": "2.0", "id": first + i, "method": "hooks.invoke",
            "params": { "sessionId": sid, "hookType": "preToolUse", "input": input(name) }
        })
    };
    names.iter().copied().enumerate().map(invoke).collect()
}

/// The ants server was restarted in each session opened, the prompt of the session whose restart failed going to a new
/// one.
fn restarted_before_each_send(played: &Played) {
    let created = played.requests("session.create");
    assert_eq!((created.len(), &created[1]["hooks"]["hasHandlers"]), (2, &json!(true)));
    let sent = played.requests("session.send");
    assert_eq!(
        sent.iter().map(|send| send["sessionId"].clone()).collect::<Vec<_>>()[1..],
        [played.requests("session.resume")[0]["sessionId"].clone(), created[1]["sessionId"].clone()]
    );
    let restarts = played.requests("session.mcp.restartServer");
    let config = json!({ "type": "stdio", "command": "/bin/ants", "args": [], "env": {} });
    assert_eq!(restarts.len(), 4, "once per session opened, each opening the server failed");
    let order: Vec<String> = {
        let requests = played.requests.lock().unwrap();
        let of = ["session.create", "session.resume", "session.mcp.restartServer", "session.send"];
        requests.iter().map(|(method, _)| method.clone()).filter(|method| of.contains(&method.as_str())).collect()
    };
    let (open, restart, send) = ("session.create", "session.mcp.restartServer", "session.send");
    let resume = "session.resume";
    assert_eq!(order, [open, restart, send, resume, restart, send, resume, restart, open, restart, send]);
    for restart in &restarts {
        assert_eq!((&restart["serverName"], &restart["config"]["command"]), (&json!("ants"), &config["command"]));
    }
}

#[tokio::test]
async fn an_unsupported_fallback_cannot_checkout_a_required_attempt() {
    let Some(fixture) = Fixture::start().await else { return };
    let (task, _, thread) = fixture.started("Read the fixture", "m1").await;
    let ant: UserId = "dev-b".parse().unwrap();
    let envelope = Envelope::on_thread(thread.clone(), ants_test_support::human(), ant.clone(), "go");
    let gate = AttemptGate::of(Some(&fixture.stores), &ant, &envelope).await.unwrap();
    let played = Played::new("copilot-trail-fallback", "", |_, _| None);
    let (fallback, log, _) = crate::pool::fake::launch();
    let fallbacks = vec![("spare".to_owned(), fallback.named("spare"))];
    let pool = Pool::new(played.launch(ModelSettings::default()), SessionStore::memory(), 1, Duration::from_secs(60))
        .with_fallbacks(fallbacks);
    let Err(error) = pool.run_for(&thread, Prompt::new("go"), Some(0), gate, None, None).await else {
        panic!("unsupported fallback ran");
    };
    let unsupported = error.downcast_ref::<UnsupportedGate>().unwrap();
    assert_eq!((&unsupported.task, unsupported.harness.as_str(), log.lock().unwrap().starts), (&task, "spare", 0));
}
