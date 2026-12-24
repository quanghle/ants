//! Copilot keeps sessions usable when optional MCP setup is refused or a server reports a failure.

use super::*;

const OPTIONAL: &str = r#"
args = ["--additional-mcp-config", '{"mcpServers":{"optional":{"command":"optional"}}}']
"#;

fn launch_with_ants(played: &Played) -> Launch {
    played
        .launch(ModelSettings::default())
        .with_mcp(Arc::new(|_: &crate::harness::McpSession<'_>| {
            vec![McpServer::Stdio(McpServerStdio::new("ants", "/bin/ants"))]
        }))
        .for_thread(&"t1".parse().unwrap())
}

fn refusal(message: &str) -> Answer {
    Answer { result: Err(message.to_owned()), ..Answer::ok(Value::Null) }
}

fn has_server(params: &Value, name: &str) -> bool {
    params["mcp"]["servers"].get(name).is_some()
}

fn reply(method: &str, params: &Value, mut events: Vec<Value>) -> Answer {
    let id = &params["sessionId"];
    events.push(event(id, "assistant.message", json!({ "messageId": "a1", "content": "ready" })));
    events.extend(idle(id, false));
    default_answer(method, params).then(events)
}

#[tokio::test]
async fn copilot_retries_refused_optional_mcp_and_supplies_it_again_for_the_next_session() {
    let mut refuse_once = true;
    let played = Played::new("copilot-optional-mcp", OPTIONAL, move |method, params| match method {
        "session.create" if has_server(params, "optional") && std::mem::take(&mut refuse_once) => {
            Some(refusal("MCP server refused"))
        }
        "session.send" => Some(reply(method, params, vec![])),
        _ => None,
    });
    let launch = launch_with_ants(&played);

    let session = Session::start(&launch, None).await.unwrap();
    assert_eq!(session.prompt("go").await.unwrap(), "ready");
    assert_eq!(session.prompt("again").await.unwrap(), "ready");
    session.close().await;
    let next = Session::start(&launch, None).await.unwrap();
    assert_eq!(next.prompt("next").await.unwrap(), "ready");
    next.close().await;

    let opened = played.requests("session.create");
    assert_eq!(opened.iter().map(|p| has_server(p, "optional")).collect::<Vec<_>>(), [true, false, true]);
    assert!(opened.iter().all(|p| has_server(p, "ants")), "{opened:?}");
    let sent = played.requests("session.send");
    let notice = "[ants] Optional MCP servers unavailable for this session: \"optional\".";
    assert!(sent[0]["prompt"].as_str().unwrap().contains(notice), "{sent:?}");
    assert_eq!(sent[1]["prompt"], "again");
    assert_eq!(sent[2]["prompt"], "next");
}

#[tokio::test]
async fn copilot_retries_optional_mcp_on_resume_with_the_same_session_id() {
    let played = Played::new("copilot-resume-mcp", OPTIONAL, |method, params| {
        (method == "session.resume" && has_server(params, "optional")).then(|| refusal("MCP server refused"))
    });
    let id = SessionId::new("existing");
    let session = Session::start(&launch_with_ants(&played), Some(id.clone())).await.unwrap();
    assert_eq!(session.id(), id);
    session.close().await;
    assert!(played.requests("session.create").is_empty());
    let resumed = played.requests("session.resume");
    assert_eq!(resumed.len(), 2, "{resumed:?}");
    assert!(resumed.iter().all(|p| p["sessionId"] == "existing" && has_server(p, "ants")), "{resumed:?}");
    assert!(has_server(&resumed[0], "optional") && !has_server(&resumed[1], "optional"), "{resumed:?}");
}

#[tokio::test]
async fn copilot_still_fails_if_setup_refuses_the_required_ants_mcp_server() {
    let played = Played::new("copilot-required-mcp", OPTIONAL, |method, params| {
        (method == "session.create" && has_server(params, "ants")).then(|| refusal("ants MCP server refused"))
    });
    let Err(error) = Session::start(&launch_with_ants(&played), None).await else {
        panic!("the ants server is required");
    };
    assert!(error.to_string().contains("ants MCP server refused"), "{error}");
    let opened = played.requests("session.create");
    assert_eq!(opened.len(), 2, "{opened:?}");
    assert!(opened.iter().all(|p| has_server(p, "ants")), "{opened:?}");
}

#[tokio::test]
async fn copilot_reports_failed_mcp_servers_outside_the_sign_in_list() {
    let mut first = true;
    let played = Played::new("copilot-mcp-loaded", OPTIONAL, move |method, params| {
        if method != "session.send" {
            return None;
        }
        let mut events = vec![];
        if std::mem::take(&mut first) {
            let id = &params["sessionId"];
            events.push(event(
                id,
                "session.mcp_servers_loaded",
                json!({
                    "servers": [
                        { "name": "optional", "status": "failed", "error": "connection refused" },
                        { "name": "ants", "status": "connected" },
                        { "name": "auth", "status": "needs-auth" }
                    ]
                }),
            ));
            events.push(event(
                id,
                "session.mcp_server_status_changed",
                json!({
                    "serverName": "optional", "status": "failed"
                }),
            ));
        }
        Some(reply(method, params, events))
    });
    let session = Session::start(&launch_with_ants(&played), None).await.unwrap();
    for prompt in ["first", "second", "third"] {
        assert_eq!(session.prompt(prompt).await.unwrap(), "ready");
    }
    session.close().await;
    let sent = played.requests("session.send");
    let second = sent[1]["prompt"].as_str().unwrap();
    assert!(second.contains("Optional MCP servers unavailable for this session: \"optional\"."), "{sent:?}");
    assert_eq!(sent[2]["prompt"], "third");
}

#[tokio::test]
async fn copilot_fails_a_prompt_when_a_live_event_reports_the_required_ants_mcp_server_failed() {
    let played = Played::new("copilot-mcp-live-required", OPTIONAL, |method, params| {
        (method == "session.send").then(|| {
            let loaded = event(
                &params["sessionId"],
                "session.mcp_servers_loaded",
                json!({
                    "servers": [{ "name": "ants", "status": "failed" }]
                }),
            );
            reply(method, params, vec![loaded])
        })
    });
    let session = Session::start(&launch_with_ants(&played), None).await.unwrap();
    let error = session.prompt("go").await.unwrap_err();
    assert!(error.to_string().contains("required ants MCP server failed"), "{error}");
    assert_eq!(played.requests("session.abort").len(), 1);
    session.close().await;
}

#[tokio::test]
async fn optional_failure_does_not_prevent_restarting_the_required_ants_server() {
    let mut listed = false;
    let mut restarted = false;
    let played = Played::new("copilot-optional-required-mcp", OPTIONAL, move |method, params| match method {
        "session.mcp.list" => {
            let status = if std::mem::replace(&mut listed, true) && !restarted { "failed" } else { "connected" };
            Some(Answer::ok(json!({ "servers": [
                { "name": "optional", "status": "failed" },
                { "name": "ants", "status": status }
            ] })))
        }
        "session.mcp.restartServer" => {
            restarted = true;
            Some(Answer::ok(json!({})))
        }
        "session.send" => {
            let event = event(
                &params["sessionId"],
                "session.mcp_server_status_changed",
                json!({ "serverName": "optional", "status": "failed" }),
            );
            Some(reply(method, params, vec![event]))
        }
        _ => None,
    });
    let session = Session::start(&launch_with_ants(&played), None).await.unwrap();
    assert_eq!(session.prompt("first").await.unwrap(), "ready");
    assert_eq!(session.prompt("second").await.unwrap(), "ready");
    session.close().await;
    let restarted = played.requests("session.mcp.restartServer");
    assert_eq!(restarted.len(), 1, "{restarted:?}");
    assert_eq!(restarted[0]["serverName"], "ants");
    assert_eq!(restarted[0]["config"]["command"], "/bin/ants");
    let sent = played.requests("session.send");
    assert_eq!(sent.len(), 2);
    assert!(sent[1]["prompt"].as_str().unwrap().contains("Optional MCP servers unavailable"), "{sent:?}");
}
