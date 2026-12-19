//! A copilot-sdk session has its ants MCP servers connected before each prompt, on create and resume: one the CLI
//! reports failed, or does not list, is restarted with its configuration, as the CLI never retries it; one connecting is
//! waited for, within a deadline bounding the CLI's answers too. A session still without them gives the prompt, unsent,
//! to a new one seeded with the thread's history; when none reaches them the prompt fails saying why. And the CLI
//! reaches them on loopback past a proxy of its environment.

use agent_client_protocol::v1::schema::{HttpHeader, McpServerHttp};

use super::*;

const URL: &str = "http://127.0.0.1:4100/mcp";

/// A CLI listing the ants server, after its `n`th session opens, as `opened[n]` (or the last; none: not at all), as
/// connected after a listing while pending, and as `restarted` once restarted (none: the restart never answered); each
/// prompt answered at once.
fn listing(name: &str, opened: &'static [Option<&'static str>], restarted: Option<&'static str>) -> Played {
    let (status, opens) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(0)));
    Played::new(name, "", move |method, params| {
        let mut status = status.lock().unwrap();
        match method {
            "session.create" | "session.resume" => {
                let mut opens = opens.lock().unwrap();
                *status = opened[(*opens).min(opened.len() - 1)];
                *opens += 1;
                None
            }
            "session.mcp.list" => {
                let servers: Vec<_> = status
                    .iter()
                    .map(|s| json!({ "name": "ants", "status": s, "url": URL, "error": "refused" }))
                    .collect();
                if *status == Some("pending") {
                    *status = Some("connected");
                }
                Some(Answer::ok(json!({ "servers": servers })))
            }
            "session.mcp.restartServer" => match restarted {
                Some(restarted) => {
                    *status = Some(restarted);
                    Some(Answer::ok(json!({})))
                }
                None => Some(Answer::silent()),
            },
            "session.send" => {
                let id = &params["sessionId"];
                let mut events = vec![event(id, "assistant.message", json!({ "messageId": "a1", "content": "done" }))];
                events.extend(idle(id, false));
                Some(default_answer(method, params).then(events))
            }
            _ => None,
        }
    })
}

/// A launch of `played` for a thread whose sessions get the ants server over HTTP.
fn over_http(played: &Played) -> Launch {
    let thread: ThreadId = "t1".parse().unwrap();
    let auth = HttpHeader::new("Authorization", "Bearer tok");
    let ants = McpServer::Http(McpServerHttp::new("ants", URL).headers(vec![auth]));
    played
        .launch(ModelSettings::default())
        .with_mcp(Arc::new(move |_: &crate::harness::McpSession<'_>| vec![ants.clone()]))
        .for_thread(&thread)
}

/// Prompt a new session, then the same session resumed: the methods the CLI was asked, of `of`, in order.
async fn create_and_resume(played: &Played, of: &[&str]) -> Vec<String> {
    let launch = over_http(played);
    let created = Session::start(&launch, None).await.unwrap();
    let (reply, ..) = run(&created, Prompt::new("go")).await;
    assert_eq!(reply.unwrap(), "done");
    let id = created.id();
    created.close().await;
    let resumed = Session::start(&launch, Some(id)).await.unwrap();
    let (reply, ..) = run(&resumed, Prompt::new("go on")).await;
    assert_eq!(reply.unwrap(), "done");
    resumed.close().await;
    let requests = played.requests.lock().unwrap();
    requests.iter().map(|(method, _)| method.clone()).filter(|method| of.contains(&method.as_str())).collect()
}

#[tokio::test]
async fn an_ants_server_failed_or_missing_is_restarted_with_its_configuration_before_the_prompt() {
    for (name, opened) in [("copilot-ants-failed", Some("failed")), ("copilot-ants-missing", None)] {
        let played = listing(name, if opened.is_some() { &[Some("failed")] } else { &[None] }, Some("connected"));
        let asked = create_and_resume(&played, &["session.mcp.restartServer", "session.send"]).await;
        assert_eq!(asked, ["session.mcp.restartServer", "session.send"].repeat(2), "{opened:?}");
        let config = json!({ "type": "http", "url": URL, "headers": { "Authorization": "Bearer tok" } });
        for restart in played.requests("session.mcp.restartServer") {
            assert_eq!((&restart["serverName"], &restart["config"]), (&json!("ants"), &config), "{opened:?}");
        }
    }
}

#[tokio::test]
async fn an_ants_server_connecting_is_waited_for() {
    let played = listing("copilot-ants-pending", &[Some("pending")], Some("connected"));
    let asked = create_and_resume(&played, &["session.mcp.list", "session.mcp.restartServer", "session.send"]).await;
    assert_eq!(asked, ["session.mcp.list", "session.mcp.list", "session.send"].repeat(2));
}

/// The methods `played` was asked, of `of`, in order.
fn asked(played: &Played, of: &[&str]) -> Vec<String> {
    let requests = played.requests.lock().unwrap();
    requests.iter().map(|(method, _)| method.clone()).filter(|method| of.contains(&method.as_str())).collect()
}

#[tokio::test]
async fn a_session_whose_ants_server_stays_down_or_whose_restart_hangs_gives_the_prompt_to_a_new_one() {
    for (name, restarted) in [("copilot-ants-down", Some("failed")), ("copilot-ants-hang", None)] {
        for resume in [false, true] {
            // The session prompted opens with the server failed; the next opens with it connected.
            let opened: &'static [Option<&str>] = if resume {
                &[Some("failed"), Some("failed"), Some("connected")]
            } else {
                &[Some("failed"), Some("connected")]
            };
            let played = listing(&format!("{name}-{resume}"), opened, restarted);
            let launch = over_http(&played);
            let mut id = None;
            if resume {
                let created = Session::start(&launch, None).await.unwrap();
                id = Some(created.id());
                created.close().await;
            }
            let session = Session::start(&launch, id).await.unwrap();
            played.requests.lock().unwrap().clear();
            let began = std::time::Instant::now();
            let (reply, ..) = run(&session, Prompt::new("go")).await;
            assert_eq!(reply.unwrap(), "done", "{name} resumed {resume}");
            assert!(began.elapsed() < ANTS_CONNECTING * 3, "{name}: {:?}", began.elapsed());
            let of = ["session.mcp.restartServer", "session.create", "session.send"];
            assert_eq!(asked(&played, &of), of, "{name} resumed {resume}");
            let sent = &played.requests("session.send")[0];
            let created = &played.requests("session.create")[0];
            assert_eq!(sent["sessionId"], created["sessionId"], "the prompt goes to the new session");
            let prompt = sent["prompt"].as_str().unwrap();
            assert!(prompt.contains("could not reach the ants tools"), "{prompt}");
            assert!(prompt.ends_with("go"), "{prompt}");
            session.close().await;
        }
    }
}

#[tokio::test]
async fn a_prompt_reaching_the_ants_tools_in_no_session_fails_unsent_saying_why() {
    let played = listing("copilot-ants-gone", &[Some("failed")], Some("failed"));
    let session = Session::start(&over_http(&played), None).await.unwrap();
    played.requests.lock().unwrap().clear();
    let (reply, ..) = run(&session, Prompt::new("go")).await;
    let error = reply.unwrap_err();
    let unreachable = error.downcast_ref::<crate::harness::native::AntsUnreachable>().expect("{error:#}");
    assert!(unreachable.to_string().contains("ants: failed refused"), "{unreachable}");
    let of = ["session.mcp.restartServer", "session.create", "session.send"];
    assert_eq!(asked(&played, &of), ["session.mcp.restartServer", "session.create", "session.mcp.restartServer"]);
}

#[tokio::test]
async fn the_cli_reaches_loopback_past_a_proxy_of_its_environment() {
    let prelude = "printf '%s|%s' \"$NO_PROXY\" \"$no_proxy\" > \"$d/no_proxy\"";
    let played = Played::with_prelude("copilot-no-proxy", "", prelude, |_, _| None);
    let env = [
        ("HTTPS_PROXY", "http://proxy.example:3128"),
        ("NO_PROXY", "corp.example, LOCALHOST"),
        ("no_proxy", "lab.example,localhost"),
    ];
    let launch = crate::harness::native::tests::launch(&played.harness, &played.dir, &env, ModelSettings::default());
    Session::start(&launch, None).await.unwrap().close().await;
    let listed = std::fs::read_to_string(played.dir.join("no_proxy")).unwrap();
    assert_eq!(
        listed,
        "corp.example,LOCALHOST,lab.example,127.0.0.1,::1|corp.example,LOCALHOST,lab.example,127.0.0.1,::1"
    );
}
