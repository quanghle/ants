//! ACP session setup can recover from a refused optional MCP server while keeping the ants server.

use agent_client_protocol::Error;
use agent_client_protocol::v1::schema::{McpServer, McpServerStdio, SessionId};

use super::*;

fn names(servers: Vec<McpServer>) -> Vec<String> {
    servers
        .into_iter()
        .map(|server| match server {
            McpServer::Stdio(server) => server.name,
            other => panic!("unexpected server: {other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn optional_mcp_refusal_keeps_the_session_usable_and_the_next_session_retries_it() {
    let dir = ants_test_support::scratch_dir("acp-mcp-startup");
    let log = dir.join("setup.log");
    let subscriber = tracing_subscriber::fmt()
        .with_writer(Arc::new(std::fs::File::create(&log).unwrap()))
        .with_ansi(false)
        .without_time()
        .finish();
    let log_guard = ants_test_support::capture_logs(subscriber);
    let attempted = Arc::new(Mutex::new(Vec::new()));
    let launch = launch(&attempted, false);
    let session = Session::start(&launch, None).await.unwrap();
    let first = session.prompt("first turn").await.unwrap();
    assert!(first.contains("[ants] Optional MCP servers unavailable for this session: \"optional\"."), "{first}");
    assert!(first.ends_with("first turn"), "{first}");
    assert_eq!(session.prompt("second turn").await.unwrap(), "second turn");
    session.close().await;

    let next = Session::start(&launch, None).await.unwrap();
    assert_eq!(next.prompt("next session").await.unwrap(), "next session");
    next.close().await;
    assert_eq!(*attempted.locked(), [vec!["ants", "optional"], vec!["ants"], vec!["ants", "optional"]]);
    drop(log_guard);
    let log = std::fs::read_to_string(log).unwrap();
    ants_test_support::remove_scratch(&dir);
    let warning =
        log.lines().filter(|line| line.contains("ACP session opened without optional MCP servers")).collect::<Vec<_>>();
    assert_eq!(warning.len(), 1, "{log}");
    assert!(warning[0].contains("WARN") && warning[0].contains("optional"), "{log}");
    assert!(warning[0].contains("harness=custom") && warning[0].contains("code=-32603"), "{log}");
}

#[tokio::test]
async fn refusing_the_required_ants_server_still_fails_startup() {
    let attempted = Arc::new(Mutex::new(Vec::new()));
    let launch = launch(&attempted, true);
    let Err(error) = Session::start(&launch, None).await else { panic!("the ants server is required") };
    assert!(error.to_string().contains("ants server refused"), "{error}");
    assert_eq!(*attempted.locked(), [vec!["ants", "optional"], vec!["ants"]]);
}

#[tokio::test]
async fn loading_retries_the_same_session_without_optional_servers() {
    let loaded = Arc::new(Mutex::new(Vec::new()));
    let seen = loaded.clone();
    let connect: Connector = Arc::new(move || {
        let seen = seen.clone();
        DynConnectTo::new(
            agent("loading", loading, |_| panic!("session/load should succeed on retry")).on_receive_request(
                async move |request: LoadSessionRequest, responder, _cx| {
                    let servers = names(request.mcp_servers);
                    let refused = servers.contains(&"optional".to_owned());
                    seen.locked().push((request.session_id, servers));
                    if refused {
                        responder.respond_with_result(Err(Error::internal_error()))
                    } else {
                        responder.respond(LoadSessionResponse::new())
                    }
                },
                agent_client_protocol::on_receive_request!(),
            ),
        )
    });
    let id = SessionId::new("existing");
    Session::start(&configured(connect), Some(id.clone())).await.unwrap().close().await;
    assert_eq!(
        *loaded.locked(),
        [(id.clone(), vec!["ants".to_owned(), "optional".to_owned()]), (id, vec!["ants".to_owned()])]
    );
}

#[tokio::test]
async fn a_launch_without_a_thread_starts_without_mcp_servers() {
    let connect: Connector = Arc::new(|| {
        DynConnectTo::new(agent(
            "probe",
            |hello| hello,
            |request| {
                assert!(request.mcp_servers.is_empty());
                Ok(NewSessionResponse::new("probe"))
            },
        ))
    });
    let mut launch = configured(connect);
    launch.thread = None;
    Session::start(&launch, None).await.unwrap().close().await;
}

fn launch(attempted: &Arc<Mutex<Vec<Vec<String>>>>, refuse_ants: bool) -> Launch {
    let attempted = attempted.clone();
    let connect: Connector = Arc::new(move || {
        let attempted = attempted.clone();
        let opened = move |request: NewSessionRequest| {
            let servers = names(request.mcp_servers);
            let mut attempts = attempted.locked();
            attempts.push(servers);
            if attempts.len() == 1 {
                return Err(Error::internal_error().data("optional server refused"));
            }
            if refuse_ants {
                return Err(Error::internal_error().data("ants server refused"));
            }
            Ok(NewSessionResponse::new("opened"))
        };
        DynConnectTo::new(agent("mcp", |hello| hello, opened).on_receive_request(
            async |prompt: PromptRequest, responder, cx| {
                let ContentBlock::Text(text) = &prompt.prompt[0] else { unreachable!() };
                let chunk = ContentChunk::new(ContentBlock::Text(text.clone()));
                cx.send_notification(SessionNotification::new(
                    prompt.session_id,
                    SessionUpdate::AgentMessageChunk(chunk),
                ))?;
                responder.respond(PromptResponse::new(StopReason::EndTurn))
            },
            agent_client_protocol::on_receive_request!(),
        ))
    });
    configured(connect)
}

fn configured(connect: Connector) -> Launch {
    let harness = custom(
        r#"
        command = "test"
        mcp_servers = [{ type = "stdio", name = "optional", command = "optional" }]
    "#,
    );
    let mut launch = Launch::with_transport(connect, PathBuf::from("/"), Default::default()).with_harness(harness);
    launch.thread = Some("mcp-test".parse().unwrap());
    launch.with_mcp(Arc::new(|_| vec![McpServer::Stdio(McpServerStdio::new("ants", "ants"))]))
}
