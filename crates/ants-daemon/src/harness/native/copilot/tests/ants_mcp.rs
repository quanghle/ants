//! A copilot-sdk session has its ants MCP servers connected before each prompt, on create and resume: one the CLI
//! reports failed, or does not list, is restarted with its configuration, as the CLI never retries it; one connecting is
//! waited for, within a deadline bounding the CLI's answers too. A timed-out listing is retried after backoff in the
//! same session; one still without them gives the prompt, unsent, to a new one seeded with the thread's history; when
//! none reaches them the prompt fails saying why. And the CLI reaches them on loopback past a proxy of its environment.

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

/// The CLI hangs on listing ants for the first `silent` sessions, then reports it connected; a prompt is answered at
/// once when sent.
fn silent_listings(name: &str, silent: usize) -> Played {
    let sessions = Arc::new(Mutex::new(0));
    Played::new(name, "", move |method, params| match method {
        "session.create" | "session.resume" => {
            *sessions.lock().unwrap() += 1;
            None
        }
        "session.mcp.list" => {
            if *sessions.lock().unwrap() <= silent {
                Some(Answer::silent())
            } else {
                Some(Answer::ok(json!({ "servers": [{ "name": "ants", "status": "connected" }] })))
            }
        }
        "session.send" => {
            let id = &params["sessionId"];
            let mut events = vec![event(id, "assistant.message", json!({ "messageId": "a1", "content": "done" }))];
            events.extend(idle(id, false));
            Some(default_answer(method, params).then(events))
        }
        _ => None,
    })
}

/// The listing answers for each session in order; the last answer repeats, and `None` never answers.
fn scripted_listings(name: &str, sessions: &'static [&'static [Option<&'static str>]]) -> Played {
    assert!(!sessions.is_empty() && sessions.iter().all(|answers| !answers.is_empty()));
    let (opened, listed) = (Arc::new(Mutex::new(0)), Arc::new(Mutex::new(0)));
    Played::new(name, "", move |method, params| match method {
        "session.create" | "session.resume" => {
            *opened.lock().unwrap() += 1;
            *listed.lock().unwrap() = 0;
            None
        }
        "session.mcp.list" => {
            let opened = *opened.lock().unwrap();
            let mut listed = listed.lock().unwrap();
            let answers = sessions[(opened - 1).min(sessions.len() - 1)];
            let status = answers[(*listed).min(answers.len() - 1)];
            *listed += 1;
            match status {
                Some(status) => Some(Answer::ok(json!({ "servers": [{ "name": "ants", "status": status }] }))),
                None => Some(Answer::silent()),
            }
        }
        "session.send" => {
            let id = &params["sessionId"];
            let mut events = vec![event(id, "assistant.message", json!({ "messageId": "a1", "content": "done" }))];
            events.extend(idle(id, false));
            Some(default_answer(method, params).then(events))
        }
        _ => None,
    })
}

type ListingTimes = Arc<Mutex<Vec<(Value, tokio::time::Instant)>>>;

/// The first listing delays, or every listing hangs; record when the CLI read each request.
fn timed_listings(name: &str, delay: Option<Duration>, hangs: bool) -> (Played, ListingTimes) {
    let times = Arc::new(Mutex::new(Vec::new()));
    let read = times.clone();
    let played = Played::new(name, "", move |method, params| match method {
        "session.mcp.list" => {
            let mut read = read.lock().unwrap();
            let first = read.is_empty();
            read.push((params["sessionId"].clone(), tokio::time::Instant::now()));
            if hangs {
                Some(Answer::silent())
            } else {
                let answer = Answer::ok(json!({ "servers": [{ "name": "ants", "status": "connected" }] }));
                Some(match (first, delay) {
                    (true, Some(delay)) => answer.after(delay),
                    _ => answer,
                })
            }
        }
        "session.send" => {
            let id = &params["sessionId"];
            let mut events = vec![event(id, "assistant.message", json!({ "messageId": "a1", "content": "done" }))];
            events.extend(idle(id, false));
            Some(default_answer(method, params).then(events))
        }
        _ => None,
    });
    (played, times)
}

/// The prompt and fixture use virtual time; yield to real pipe I/O between bounded virtual ticks.
async fn clocked<T>(future: impl std::future::Future<Output = T>) -> (T, Duration) {
    tokio::time::pause();
    let began = tokio::time::Instant::now();
    let mut future = std::pin::pin!(future);
    for _ in 0..200 {
        tokio::select! {
            biased;
            result = &mut future => {
                let elapsed = began.elapsed();
                tokio::time::resume();
                return (result, elapsed);
            }
            () = tokio::task::yield_now() => {}
        }
        tokio::time::advance(Duration::from_millis(100)).await;
        tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_millis(2))).await.unwrap();
    }
    tokio::time::resume();
    panic!("the prompt did not finish within 20s of virtual time");
}

#[tokio::test]
async fn a_short_slow_listing_retries_after_backoff_in_the_same_session_and_sends_once() {
    let (played, times) = timed_listings("copilot-ants-short-slow", Some(ANTS_CONNECTING + ANTS_LIST_RETRY / 2), false);
    let session = Session::start(&over_http(&played), None).await.unwrap();
    let original = session.id();
    played.requests.lock().unwrap().clear();
    let ((reply, ..), _) = clocked(run(&session, Prompt::new("go"))).await;
    assert_eq!(reply.unwrap(), "done");
    let times = times.lock().unwrap().clone();
    assert_eq!(times.len(), 2, "{times:?}");
    assert_eq!(times[0].0, json!(original.0));
    assert_eq!(times[1].0, times[0].0);
    assert!(times[1].1.duration_since(times[0].1) >= ANTS_CONNECTING + ANTS_LIST_RETRY, "{times:?}");
    assert!(played.requests("session.create").is_empty());
    let sent = played.requests("session.send");
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["sessionId"], json!(original.0));
    assert_eq!(sent[0]["prompt"], "go");
    session.close().await;
}

#[tokio::test]
async fn a_hung_listing_retries_once_per_session_and_escalates_unsent_within_a_bound() {
    let (played, times) = timed_listings("copilot-ants-hung-clock", None, true);
    let session = Session::start(&over_http(&played), None).await.unwrap();
    played.requests.lock().unwrap().clear();
    let ((reply, ..), elapsed) = clocked(run(&session, Prompt::new("go"))).await;
    let error = reply.unwrap_err();
    let unreachable = error.downcast_ref::<crate::harness::native::AntsUnreachable>().unwrap();
    assert!(unreachable.to_string().contains("session.mcp.list did not answer within 2s"), "{unreachable}");
    let bound = 2 * (ANTS_CONNECTING * 2 + ANTS_LIST_RETRY);
    let times = times.lock().unwrap().clone();
    assert!(elapsed >= bound && elapsed < bound + Duration::from_secs(2), "{elapsed:?}, {times:?}");
    assert_eq!(times.len(), 4, "{times:?}");
    assert_eq!(times[0].0, times[1].0);
    assert_ne!(times[1].0, times[2].0);
    assert_eq!(times[2].0, times[3].0);
    for pair in times.as_chunks::<2>().0 {
        let retry = pair[1].1.duration_since(pair[0].1);
        assert!(
            retry >= ANTS_CONNECTING + ANTS_LIST_RETRY
                && retry < ANTS_CONNECTING + ANTS_LIST_RETRY + Duration::from_secs(1),
            "{times:?}"
        );
    }
    assert_eq!(played.requests("session.create").len(), 1);
    assert!(played.requests("session.send").is_empty());
    session.close().await;
}

#[tokio::test]
async fn a_session_whose_ants_listing_never_answers_gives_the_prompt_to_a_new_one() {
    for resume in [false, true] {
        let played = silent_listings(&format!("copilot-ants-list-hang-{resume}"), if resume { 2 } else { 1 });
        let launch = over_http(&played);
        let id = if resume {
            let created = Session::start(&launch, None).await.unwrap();
            let id = created.id();
            created.close().await;
            Some(id)
        } else {
            None
        };
        let session = Session::start(&launch, id.clone()).await.unwrap();
        let original = session.id();
        played.requests.lock().unwrap().clear();
        let began = std::time::Instant::now();
        let (reply, ..) = run(&session, Prompt::new("go")).await;
        assert_eq!(reply.unwrap(), "done", "resumed {resume}");
        assert!(began.elapsed() < ANTS_CONNECTING * 4, "resumed {resume}: {:?}", began.elapsed());
        let of = ["session.mcp.list", "session.mcp.restartServer", "session.create", "session.send"];
        assert_eq!(
            asked(&played, &of),
            ["session.mcp.list", "session.mcp.list", "session.create", "session.mcp.list", "session.send"]
        );
        let listed = played.requests("session.mcp.list");
        assert_eq!(listed[0]["sessionId"], json!(original.0), "resumed {resume}");
        assert_eq!(listed[1]["sessionId"], listed[0]["sessionId"]);
        let sent = &played.requests("session.send")[0];
        let created = &played.requests("session.create")[0];
        assert_eq!(sent["sessionId"], created["sessionId"], "the prompt goes to the new session");
        assert_eq!(listed[2]["sessionId"], sent["sessionId"]);
        let prompt = sent["prompt"].as_str().unwrap();
        assert!(prompt.contains("could not reach the ants tools"), "{prompt}");
        assert!(prompt.ends_with("go"), "{prompt}");
        session.close().await;
    }
}

#[tokio::test]
async fn a_prompt_whose_ants_listing_never_answers_in_either_session_fails_unsent_saying_why() {
    let played = silent_listings("copilot-ants-list-gone", usize::MAX);
    let session = Session::start(&over_http(&played), None).await.unwrap();
    played.requests.lock().unwrap().clear();
    let (reply, ..) = run(&session, Prompt::new("go")).await;
    let error = reply.unwrap_err();
    let unreachable =
        error.downcast_ref::<crate::harness::native::AntsUnreachable>().unwrap_or_else(|| panic!("{error:#}"));
    assert!(unreachable.to_string().contains("session.mcp.list did not answer within 2s"), "{unreachable}");
    let of = ["session.mcp.list", "session.mcp.restartServer", "session.create", "session.send"];
    assert_eq!(
        asked(&played, &of),
        ["session.mcp.list", "session.mcp.list", "session.create", "session.mcp.list", "session.mcp.list"]
    );
    let listed = played.requests("session.mcp.list");
    assert_eq!(listed[0]["sessionId"], listed[1]["sessionId"]);
    assert_ne!(listed[1]["sessionId"], listed[2]["sessionId"]);
    assert_eq!(listed[2]["sessionId"], listed[3]["sessionId"]);
    session.close().await;
}

#[tokio::test]
async fn a_pending_ants_listing_that_never_answers_again_retries_in_a_new_session() {
    let played = scripted_listings("copilot-ants-list-pending-hang", &[&[Some("pending"), None], &[Some("connected")]]);
    let session = Session::start(&over_http(&played), None).await.unwrap();
    played.requests.lock().unwrap().clear();
    let (reply, ..) = run(&session, Prompt::new("go")).await;
    assert_eq!(reply.unwrap(), "done");
    let of = ["session.mcp.list", "session.mcp.restartServer", "session.create", "session.send"];
    assert_eq!(
        asked(&played, &of),
        [
            "session.mcp.list",
            "session.mcp.list",
            "session.mcp.list",
            "session.create",
            "session.mcp.list",
            "session.send"
        ]
    );
    let listed = played.requests("session.mcp.list");
    assert_eq!(listed[0]["sessionId"], listed[1]["sessionId"]);
    assert_eq!(listed[1]["sessionId"], listed[2]["sessionId"]);
    let sent = &played.requests("session.send")[0];
    assert_ne!(sent["sessionId"], listed[0]["sessionId"]);
    assert_eq!(sent["sessionId"], played.requests("session.create")[0]["sessionId"]);
    assert_eq!(sent["sessionId"], listed[3]["sessionId"]);
    let prompt = sent["prompt"].as_str().unwrap();
    assert!(prompt.contains("could not reach the ants tools"), "{prompt}");
    assert!(prompt.ends_with("go"), "{prompt}");
    session.close().await;
}

#[tokio::test]
async fn a_pending_ants_listing_that_never_answers_again_in_either_session_reports_the_timed_out_method() {
    let played = scripted_listings("copilot-ants-list-pending-gone", &[&[Some("pending"), None]]);
    let session = Session::start(&over_http(&played), None).await.unwrap();
    played.requests.lock().unwrap().clear();
    let (reply, ..) = run(&session, Prompt::new("go")).await;
    let error = reply.unwrap_err();
    let unreachable = error.downcast_ref::<crate::harness::native::AntsUnreachable>().unwrap();
    assert!(unreachable.to_string().contains("session.mcp.list did not answer within 2s"), "{unreachable}");
    assert!(played.requests("session.send").is_empty());
    let listed = played.requests("session.mcp.list");
    assert_eq!(listed.len(), 6, "{listed:?}");
    assert_eq!(listed[0]["sessionId"], listed[1]["sessionId"]);
    assert_eq!(listed[1]["sessionId"], listed[2]["sessionId"]);
    assert_ne!(listed[2]["sessionId"], listed[3]["sessionId"]);
    assert_eq!(listed[3]["sessionId"], listed[4]["sessionId"]);
    assert_eq!(listed[4]["sessionId"], listed[5]["sessionId"]);
    session.close().await;
}

#[tokio::test]
async fn an_ants_server_pending_on_every_listing_gives_the_prompt_to_a_new_session() {
    let played = scripted_listings("copilot-ants-always-pending-retry", &[&[Some("pending")], &[Some("connected")]]);
    let session = Session::start(&over_http(&played), None).await.unwrap();
    played.requests.lock().unwrap().clear();
    let (reply, ..) = run(&session, Prompt::new("go")).await;
    assert_eq!(reply.unwrap(), "done");
    let of = ["session.mcp.list", "session.mcp.restartServer", "session.create", "session.send"];
    let methods = asked(&played, &of);
    assert!(methods.iter().filter(|method| *method == "session.mcp.list").count() > 2, "{methods:?}");
    assert_eq!(
        methods.iter().filter(|method| *method != "session.mcp.list").collect::<Vec<_>>(),
        ["session.create", "session.send"].iter().collect::<Vec<_>>()
    );
    let listed = played.requests("session.mcp.list");
    let sent = &played.requests("session.send")[0];
    assert!(listed.iter().take(listed.len() - 1).all(|list| list["sessionId"] != sent["sessionId"]));
    assert_eq!(listed.last().unwrap()["sessionId"], sent["sessionId"]);
    assert_eq!(sent["sessionId"], played.requests("session.create")[0]["sessionId"]);
    let prompt = sent["prompt"].as_str().unwrap();
    assert!(prompt.contains("could not reach the ants tools"), "{prompt}");
    assert!(prompt.ends_with("go"), "{prompt}");
    session.close().await;
}

#[tokio::test]
async fn an_ants_server_pending_on_every_listing_in_both_sessions_fails_saying_it_is_still_connecting() {
    let played = scripted_listings("copilot-ants-always-pending-gone", &[&[Some("pending")]]);
    let session = Session::start(&over_http(&played), None).await.unwrap();
    played.requests.lock().unwrap().clear();
    let (reply, ..) = run(&session, Prompt::new("go")).await;
    let error = reply.unwrap_err();
    let unreachable = error.downcast_ref::<crate::harness::native::AntsUnreachable>().unwrap();
    assert!(unreachable.to_string().contains("ants: still connecting after 2s"), "{unreachable}");
    assert!(played.requests("session.send").is_empty());
    let listed = played.requests("session.mcp.list");
    assert!(listed.len() > 2, "{listed:?}");
    let created = &played.requests("session.create")[0];
    assert_eq!(listed.last().unwrap()["sessionId"], created["sessionId"]);
    assert_ne!(listed[0]["sessionId"], created["sessionId"]);
    session.close().await;
}

#[tokio::test]
async fn a_pending_ants_listing_near_the_deadline_is_not_polled_again() {
    let listed = Arc::new(Mutex::new(false));
    let played = Played::new("copilot-ants-pending-deadline", "", move |method, _| match method {
        "session.create" | "session.resume" => {
            *listed.lock().unwrap() = false;
            None
        }
        "session.mcp.list" => {
            let mut listed = listed.lock().unwrap();
            if *listed {
                Some(Answer::silent())
            } else {
                *listed = true;
                Some(
                    Answer::ok(json!({ "servers": [{ "name": "ants", "status": "pending" }] }))
                        .after(ANTS_CONNECTING - Duration::from_millis(180)),
                )
            }
        }
        _ => None,
    });
    let session = Session::start(&over_http(&played), None).await.unwrap();
    played.requests.lock().unwrap().clear();
    let (reply, ..) = run(&session, Prompt::new("go")).await;
    let error = reply.unwrap_err();
    let unreachable =
        error.downcast_ref::<crate::harness::native::AntsUnreachable>().unwrap_or_else(|| panic!("{error:#}"));
    assert!(unreachable.to_string().contains("ants: still connecting after 2s"), "{unreachable}");
    assert!(!unreachable.to_string().contains("session.mcp.list"), "{unreachable}");
    assert!(played.requests("session.send").is_empty());
    let listed = played.requests("session.mcp.list");
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert_ne!(listed[0]["sessionId"], listed[1]["sessionId"]);
    session.close().await;
}

#[tokio::test]
async fn an_unsupported_ants_listing_still_sends_the_prompt() {
    let played = Played::new("copilot-ants-list-unsupported", "", |method, params| match method {
        "session.mcp.list" => {
            Some(Answer { result: Err("Method not found".to_owned()), error_code: -32601, ..Answer::ok(Value::Null) })
        }
        "session.send" => {
            let id = &params["sessionId"];
            let mut events = vec![event(id, "assistant.message", json!({ "messageId": "a1", "content": "done" }))];
            events.extend(idle(id, false));
            Some(default_answer(method, params).then(events))
        }
        _ => None,
    });
    let session = Session::start(&over_http(&played), None).await.unwrap();
    played.requests.lock().unwrap().clear();
    let (reply, ..) = run(&session, Prompt::new("go")).await;
    assert_eq!(reply.unwrap(), "done");
    let of = ["session.mcp.list", "session.mcp.restartServer", "session.create", "session.send"];
    assert_eq!(asked(&played, &of), ["session.mcp.list", "session.send"]);
    session.close().await;
}

#[tokio::test]
async fn a_prompt_reaching_the_ants_tools_in_no_session_fails_unsent_saying_why() {
    let played = listing("copilot-ants-gone", &[Some("failed")], Some("failed"));
    let session = Session::start(&over_http(&played), None).await.unwrap();
    played.requests.lock().unwrap().clear();
    let (reply, ..) = run(&session, Prompt::new("go")).await;
    let error = reply.unwrap_err();
    let unreachable =
        error.downcast_ref::<crate::harness::native::AntsUnreachable>().unwrap_or_else(|| panic!("{error:#}"));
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
