//! The SDK's pre-tool requests gate native and MCP tools, letting reads and tool search through, independently of permission requests, on create and resume.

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
    let played = Played::new("copilot-trail-gate", "", move |method, params| {
        let sid = &params["sessionId"];
        match method {
            "session.send" => {
                let mut events: Vec<_> = names
                    .iter()
                    .enumerate()
                    .map(|(i, &name)| {
                        json!({
                            "jsonrpc": "2.0", "id": HOOK_ID + i, "method": "hooks.invoke",
                            "params": {
                                "sessionId": sid, "hookType": "preToolUse", "input": {
                                    "sessionId": sid, "timestamp": 1.0, "cwd": "/w", "toolName": name, "toolArgs": {}
                                }
                            }
                        })
                    })
                    .collect();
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

    let session = Session::start(&launch, Some(id)).await.unwrap();
    prompt(&session, "after the wait").await;
    check(names.len(), true).await;
    assert_eq!(played.requests("session.resume")[0]["hooks"]["hasHandlers"], true);

    let op = TaskOp::Change { task, change: TaskChange::AttemptNoTrail { reason: "a one-line fixture".to_owned() } };
    let mut skip = TaskRequest::new(&Requester::Ant(ant), op);
    skip.thread_id = Some(thread);
    skip.fence = Some(fence);
    assert!(matches!(fixture.keeping.ask(&skip).await.unwrap(), Some(TaskOutcome::Applied { .. })));
    prompt(&session, "after recording a skip").await;
    check(2 * names.len(), false).await;
    let decisions = played.requests("session.permissions.handlePendingPermissionRequest");
    assert_eq!(
        decisions.iter().map(|request| request["result"]["kind"].as_str().unwrap()).collect::<Vec<_>>(),
        ["reject", "reject", "approve-once"]
    );
    session.close().await;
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
    let Err(error) = pool.run_for(&thread, Prompt::new("go"), Some(0), gate).await else {
        panic!("unsupported fallback ran");
    };
    let unsupported = error.downcast_ref::<UnsupportedGate>().unwrap();
    assert_eq!((&unsupported.task, unsupported.harness.as_str(), log.lock().unwrap().starts), (&task, "spare", 0));
}
