//! A daemon run whole ([`run_until`]) against nats-server, its harness an in-process fake ([`crate::harness::fakes`]).

use std::path::Path;
use std::sync::Mutex as StdMutex;

use agent_client_protocol::v1::schema::{
    AgentCapabilities, ContentBlock, ContentChunk, InitializeRequest, InitializeResponse, LoadSessionRequest,
    LoadSessionResponse, McpCapabilities, McpServer, NewSessionRequest, NewSessionResponse, PromptRequest,
    PromptResponse, SessionNotification, SessionUpdate, StopReason, TextContent,
};
use agent_client_protocol::{Agent, DynConnectTo};
use rmcp::model::CallToolRequestParams;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;

use super::*;
use crate::harness::Connector;
use crate::worktrees::sweep::Sweeper;

/// Fake harnesses taking HTTP MCP servers that, on a prompt with a line `ask ANT QUESTION`, call `ask_ant` with it
/// through the session's server and reply with what the call returns; `prompts` gets every prompt's text.
fn asking(prompts: Arc<StdMutex<Vec<String>>>) -> Connector {
    let servers: Arc<StdMutex<Vec<McpServer>>> = Arc::default();
    Arc::new(move || {
        let (on_new, on_load, on_prompt, prompts) =
            (servers.clone(), servers.clone(), servers.clone(), prompts.clone());
        DynConnectTo::new(
            Agent
                .v1()
                .name("asking")
                .on_receive_request(
                    async move |init: InitializeRequest, responder, _cx| {
                        let caps = AgentCapabilities::new()
                            .load_session(true)
                            .mcp_capabilities(McpCapabilities::new().http(true));
                        responder.respond(InitializeResponse::new(init.protocol_version).agent_capabilities(caps))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |new: NewSessionRequest, responder, _cx| {
                        *on_new.locked() = new.mcp_servers;
                        responder.respond(NewSessionResponse::new("s1"))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |load: LoadSessionRequest, responder, _cx| {
                        *on_load.locked() = load.mcp_servers;
                        responder.respond(LoadSessionResponse::new())
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |prompt: PromptRequest, responder, cx| {
                        let ContentBlock::Text(t) = &prompt.prompt[0] else { unreachable!() };
                        prompts.locked().push(t.text.clone());
                        let asked = t.text.lines().find_map(|line| line.strip_prefix("ask "));
                        let (to, question) = asked.and_then(|a| a.split_once(' ')).expect("a line `ask ANT QUESTION`");
                        let [McpServer::Http(server)] = &on_prompt.locked().clone()[..] else {
                            panic!("one HTTP MCP server")
                        };
                        let token = server.headers[0].value.strip_prefix("Bearer ").unwrap().to_owned();
                        let (url, args) = (server.url.clone(), serde_json::json!({"to": to, "text": question}));
                        let serde_json::Value::Object(args) = args else { unreachable!() };
                        // Answer from a task, so the call waiting does not stall the connection.
                        cx.clone().spawn(async move {
                            let config = StreamableHttpClientTransportConfig::with_uri(url).auth_header(token);
                            let transport = StreamableHttpClientTransport::from_config(config);
                            let client = crate::test_support::mcp_client(transport).await.unwrap();
                            let call = CallToolRequestParams::new("ask_ant").with_arguments(args);
                            let result = client.call_tool(call).await.unwrap();
                            let text: String =
                                result.content.iter().filter_map(|c| c.as_text()).map(|t| t.text.as_str()).collect();
                            let text = ContentBlock::Text(TextContent::new(text));
                            let chunk = SessionUpdate::AgentMessageChunk(ContentChunk::new(text));
                            cx.send_notification(SessionNotification::new(prompt.session_id, chunk))?;
                            responder.respond(PromptResponse::new(StopReason::EndTurn))
                        })
                    },
                    agent_client_protocol::on_receive_request!(),
                ),
        )
    })
}

/// Fake harnesses replying to each prompt with `echo: ` and its last line.
fn echoing() -> Connector {
    Arc::new(|| {
        DynConnectTo::new(
            Agent
                .v1()
                .name("echoing")
                .on_receive_request(
                    async move |init: InitializeRequest, responder, _cx| {
                        responder.respond(InitializeResponse::new(init.protocol_version))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_: NewSessionRequest, responder, _cx| responder.respond(NewSessionResponse::new("s1")),
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |prompt: PromptRequest, responder, cx| {
                        let ContentBlock::Text(t) = &prompt.prompt[0] else { unreachable!() };
                        let last = t.text.lines().last().unwrap_or_default();
                        if last == "stall for reload" {
                            std::future::pending::<()>().await;
                        }
                        let text = ContentBlock::Text(TextContent::new(format!("echo: {last}")));
                        let chunk = SessionUpdate::AgentMessageChunk(ContentChunk::new(text));
                        cx.send_notification(SessionNotification::new(prompt.session_id, chunk))?;
                        responder.respond(PromptResponse::new(StopReason::EndTurn))
                    },
                    agent_client_protocol::on_receive_request!(),
                ),
        )
    })
}

/// The daemon config of `ants`, served on `url` by the harness `harness`, working and keeping their homes in `dir`.
fn configs(url: &str, harness: &str, dir: &Path, ants: &[&str]) -> Vec<Config> {
    let entries = ants.iter().map(|ant| {
        let home = dir.join(ant);
        format!("[[ant]]\nname = {ant:?}\nworkdir = {dir:?}\nhome = {home:?}\n")
    });
    let text = format!(
        "nats = {url:?}\nharness = {harness:?}\nhuman = \"human\"\nmessenger = false\nsage = \"none\"\n[harnesses.{harness}]\n\
         command = {harness:?}\n{}",
        entries.collect::<String>()
    );
    let loaded = crate::config::parse(&text, &dir.join("config.toml"), dir).unwrap();
    let names: Vec<String> = loaded.ants.iter().map(|ant| ant.name.to_string()).collect();
    assert_eq!(names, ants, "the ants of the config");
    loaded.ants.into_iter().map(|ant| ant.into_config(url, &loaded.harnesses).unwrap()).collect()
}

/// Ants share the sweeper's read of the task queue only with the same server, domain and credentials: another account's
/// queue holds other attempts and waits.
#[test]
fn ants_share_a_queue_read_only_on_the_same_server_domain_and_credentials() {
    let dir = std::env::temp_dir();
    let [one, same] = <[Config; 2]>::try_from(configs("nats://hub", "stub", &dir, &["dev-a", "dev-b"]))
        .unwrap_or_else(|_| panic!("two ants"));
    let mut creds = same.clone();
    creds.connection.creds = Some(dir.join("other.creds"));
    let mut domain = same.clone();
    domain.connection.js_domain = Some("leaf".parse().unwrap());
    let mut server = same.clone();
    server.connection.nats_url = "nats://other".to_owned();
    assert_eq!(queue_read_key(&one), queue_read_key(&same), "ants of one account share a read");
    for (what, other) in [("credentials", creds), ("domain", domain), ("server", server)] {
        assert_ne!(queue_read_key(&one), queue_read_key(&other), "ants of other {what} read apart");
    }
}

/// A harness calling `ask_ant` mid-prompt gets the reply through the live inbox subscription, and the inbox consumer's
/// copy of it, queued on the thread busy with the prompt, is claimed and acked rather than prompted.
#[tokio::test]
async fn a_harness_asking_an_ant_mid_prompt_gets_its_reply_through_the_daemon() {
    let Some(server) = Server::start() else { return };
    let (client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    crate::hub::init(&js, |_| true).await.unwrap();
    let prompts = Arc::new(StdMutex::new(Vec::new()));
    let fake = crate::harness::fakes::install("asking", asking(prompts.clone()));
    let [dev_a, dev_b] = ants(["dev-a", "dev-b"]);
    let [config, peer] = <[Config; 2]>::try_from(configs(&server.url, fake.name(), server.dir(), &["dev-a", "dev-b"]))
        .unwrap_or_else(|_| panic!("two ants"));
    // dev-b is in the colony, its inbox heard here.
    let colony = bus::ensure_colony(&js, ants_proto::COLONY_TTL).await.unwrap();
    let entry = colony::entry(&peer).await;
    colony.put(entry.key(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let mut asked = client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
    let mut replies = client.subscribe(subject::inbox_of(&ants_test_support::human())).await.unwrap();
    client.flush().await.unwrap();

    let (stop, restarts, providers) = (Stop::default(), Restarts::default(), crate::provider::Providers::default());
    let sweeper = Sweeper::default();
    let mut daemon = crate::sync::boxed(|| run_until(config, &stop, &restarts, &providers, &sweeper));
    let stream = bus::open_stream(&js, &dev_a).await.unwrap();
    let talk = async {
        // Until the daemon reads its inbox.
        eventually_every(Duration::from_millis(5), WAIT, "the daemon to read its inbox", async || {
            stream.get_consumer::<jetstream::consumer::pull::Config>(&ants_proto::inbox_consumer(&dev_a)).await.is_ok()
        })
        .await;
        let message = Envelope::new(ants_test_support::human(), dev_a.clone(), "ask dev-b 6*7?");
        bus::publish_json(&js, message.subject(), &message, None).await.unwrap();
        let ask = next_envelope(&mut asked).await;
        assert_eq!((&ask.from, &ask.thread_id, ask.text.as_str()), (&dev_a, &message.thread_id, "6*7?"));
        let reply = ask.reply(dev_b.clone(), "42", Role::Ant).unwrap();
        let seq = bus::publish_json(&js, reply.subject(), &reply, None).await.unwrap();
        let answer = next_envelope(&mut replies).await;
        assert_eq!(answer.thread_id, message.thread_id);
        assert!(answer.text.ends_with("42"), "{}", answer.text);
        // Acked once claimed: had it been prompted instead, the ack would follow a second prompt.
        eventually_every(Duration::from_millis(5), WAIT, "the reply to be acked", async || {
            let mut consumer: PullConsumer = stream.get_consumer(&ants_proto::inbox_consumer(&dev_a)).await.unwrap();
            consumer.info().await.unwrap().ack_floor.stream_sequence >= seq
        })
        .await;
        assert_eq!(prompts.locked().len(), 1, "the reply is no prompt: {:?}", prompts.locked());
    };
    tokio::select! {
        served = &mut daemon => panic!("the daemon stopped: {served:?}"),
        talked = timeout(WAIT, talk) => talked.expect("the ask is answered"),
    }
    stop.request();
    timeout(WAIT, daemon).await.expect("the daemon stops").unwrap();
}

/// A prompt waiting for the reply of an ant it asked is held by the daemon, not silent through its harness's fault: it
/// is neither reported nor cancelled for its silence however long the reply takes, and answers once the reply comes.
#[tokio::test]
async fn a_prompt_waiting_for_an_ant_s_reply_is_not_reported_or_cancelled_for_its_silence() {
    let Some(server) = Server::start() else { return };
    let (client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    crate::hub::init(&js, |_| true).await.unwrap();
    let prompts = Arc::new(StdMutex::new(Vec::new()));
    let fake = crate::harness::fakes::install("asking", asking(prompts.clone()));
    let [dev_a, dev_b] = ants(["dev-a", "dev-b"]);
    let [mut config, peer] =
        <[Config; 2]>::try_from(configs(&server.url, fake.name(), server.dir(), &["dev-a", "dev-b"]))
            .unwrap_or_else(|_| panic!("two ants"));
    config.harness.limits.stall_report = Some(Duration::from_millis(500));
    config.harness.limits.stall_cancel = Some(Duration::from_secs(1));
    let colony = bus::ensure_colony(&js, ants_proto::COLONY_TTL).await.unwrap();
    let entry = colony::entry(&peer).await;
    colony.put(entry.key(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let mut asked = client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
    let mut replies = client.subscribe(subject::inbox_of(&ants_test_support::human())).await.unwrap();
    client.flush().await.unwrap();

    let (stop, restarts, providers) = (Stop::default(), Restarts::default(), crate::provider::Providers::default());
    let sweeper = Sweeper::default();
    let mut daemon = crate::sync::boxed(|| run_until(config, &stop, &restarts, &providers, &sweeper));
    let stream = bus::open_stream(&js, &dev_a).await.unwrap();
    let talk = async {
        eventually_every(Duration::from_millis(5), WAIT, "the daemon to read its inbox", async || {
            stream.get_consumer::<jetstream::consumer::pull::Config>(&ants_proto::inbox_consumer(&dev_a)).await.is_ok()
        })
        .await;
        let message = Envelope::new(ants_test_support::human(), dev_a.clone(), "ask dev-b 6*7?");
        bus::publish_json(&js, message.subject(), &message, None).await.unwrap();
        let ask = next_envelope(&mut asked).await;
        let held_for = Duration::from_secs(3);
        assert!(timeout(held_for, replies.next()).await.is_err(), "no notice, no cancel, while the prompt is held");
        let reply = ask.reply(dev_b.clone(), "42", Role::Ant).unwrap();
        bus::publish_json(&js, reply.subject(), &reply, None).await.unwrap();
        let answer = next_envelope(&mut replies).await;
        assert_eq!((answer.notice, answer.thread_id), (None, message.thread_id));
        assert!(answer.text.ends_with("42") && !answer.text.contains("cancelled"), "{}", answer.text);
    };
    tokio::select! {
        served = &mut daemon => panic!("the daemon stopped: {served:?}"),
        talked = timeout(WAIT, talk) => talked.expect("the ask is answered"),
    }
    stop.request();
    timeout(WAIT, daemon).await.expect("the daemon stops").unwrap();
}

/// An ant whose start fails because the `ANTS` stream holds as many consumers as it may, the error naming the stream
/// and its limit, is listed in the colony as unserved, with why and when it is tried again, until it is served once
/// consumers are freed, without a reload, and answers its messages.
#[tokio::test]
async fn an_ant_started_while_the_stream_is_full_is_served_once_consumers_are_freed() {
    const ROOM: i32 = 4;
    let Some(server) = Server::start() else { return };
    let (client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    js.create_stream(jetstream::stream::Config { max_consumers: ROOM, ..crate::hub::stream_config() }).await.unwrap();
    crate::hub::init(&js, |_| true).await.unwrap();
    let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
    let mut held = Vec::new();
    for n in 0..ROOM {
        let name = format!("held-{n}");
        let config = jetstream::consumer::pull::Config { durable_name: Some(name.clone()), ..Default::default() };
        stream.create_consumer(config).await.unwrap();
        held.push(name);
    }
    let [dev_a] = ants(["dev-a"]);
    let unread = js.get_stream_no_info(ants_proto::STREAM).await.unwrap();
    let full = bus::inbox_consumer(&unread, &dev_a, ACK_WAIT, MAX_DELIVER, 1).await.err().expect("no room");
    let full = format!("{full:#}");
    assert!(full.contains(&format!("the ANTS stream holds its {ROOM} consumers, its limit")), "{full}");
    assert!(full.contains("`ants doctor`") && full.contains("maximum consumers limit reached"), "{full}");

    let fake = crate::harness::fakes::install("echoing", echoing());
    let [config] = <[Config; 1]>::try_from(configs(&server.url, fake.name(), server.dir(), &["dev-a"]))
        .unwrap_or_else(|_| panic!("one ant"));
    let mut replies = client.subscribe(subject::inbox_of(&ants_test_support::human())).await.unwrap();
    client.flush().await.unwrap();
    let (stop, restarts, providers) = (Stop::default(), Restarts::default(), crate::provider::Providers::default());
    let sweeper = Sweeper::default();
    let mut daemon = crate::sync::boxed(|| run_until(config, &stop, &restarts, &providers, &sweeper));
    let message = Envelope::new(ants_test_support::human(), dev_a.clone(), "hello");
    let talk = async {
        // Listed as unserved once a start has failed for want of room.
        eventually_every(Duration::from_millis(5), WAIT, "the ant to be listed as unserved", async || {
            colony_entry(&js, &dev_a).await.is_some_and(|e| e.unserved.is_some())
        })
        .await;
        let inbox = ants_proto::inbox_consumer(&dev_a);
        let consumer = stream.get_consumer::<jetstream::consumer::pull::Config>(&inbox).await;
        assert!(consumer.is_err(), "no inbox consumer while the stream is full");
        let listed = colony_entry(&js, &dev_a).await.expect("listed while unserved");
        let unserved = listed.unserved.expect("listed as unserved");
        assert!(unserved.error.contains("the ANTS stream holds its"), "{}", unserved.error);
        assert!(unserved.since < unserved.retry_at, "{unserved:?}");
        for name in &held {
            stream.delete_consumer(name).await.unwrap();
        }
        bus::publish_json(&js, message.subject(), &message, None).await.unwrap();
        next_envelope(&mut replies).await
    };
    let answer = tokio::select! {
        served = &mut daemon => panic!("the daemon stopped: {served:?}"),
        talked = timeout(WAIT, Box::pin(talk)) => talked.expect("the ant answers once consumers are freed"),
    };
    assert_eq!(answer.thread_id, message.thread_id);
    assert!(answer.text.ends_with("echo: hello"), "{}", answer.text);
    let listed = colony_entry(&js, &dev_a).await.expect("listed once served");
    assert_eq!(listed.unserved, None, "served now");
    stop.request();
    timeout(WAIT, daemon).await.expect("the daemon stops").unwrap();
}

/// A daemon stopped while its ant waits to be served again takes the ant's colony entry along.
#[tokio::test]
async fn a_daemon_stopped_while_its_ant_waits_to_be_served_leaves_the_colony() {
    let Some(server) = Server::start() else { return };
    let (_client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    js.create_stream(jetstream::stream::Config { max_consumers: 1, ..crate::hub::stream_config() }).await.unwrap();
    crate::hub::init(&js, |_| true).await.unwrap();
    let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
    let held = jetstream::consumer::pull::Config { durable_name: Some("held".to_owned()), ..Default::default() };
    stream.create_consumer(held).await.unwrap();
    let [dev_a] = ants(["dev-a"]);
    let fake = crate::harness::fakes::install("waiting-echo", echoing());
    let [config] = <[Config; 1]>::try_from(configs(&server.url, fake.name(), server.dir(), &["dev-a"]))
        .unwrap_or_else(|_| panic!("one ant"));
    let (stop, restarts, providers) = (Stop::default(), Restarts::default(), crate::provider::Providers::default());
    let sweeper = Sweeper::default();
    let mut daemon = crate::sync::boxed(|| run_until(config, &stop, &restarts, &providers, &sweeper));
    let listed = eventually_every(Duration::from_millis(5), WAIT, "the ant to be listed as unserved", async || {
        colony_entry(&js, &dev_a).await.is_some_and(|e| e.unserved.is_some())
    });
    tokio::select! {
        served = &mut daemon => panic!("the daemon stopped: {served:?}"),
        () = listed => {},
    }
    stop.request();
    timeout(WAIT, daemon).await.expect("the daemon stops").unwrap();
    assert_eq!(colony_entry(&js, &dev_a).await, None, "gone from the colony");
}

/// The colony entry of `ant`, if the colony lists one.
async fn colony_entry(js: &jetstream::Context, ant: &UserId) -> Option<ants_proto::ColonyEntry> {
    let colony = bus::ensure_colony(js, ants_proto::COLONY_TTL).await.unwrap();
    let value = colony.get(ant.as_str()).await.unwrap()?;
    Some(serde_json::from_slice(&value).unwrap())
}

#[tokio::test]
async fn stalled_reload_reports_unserved_until_restart_then_answers_queue_and_prompts() {
    let Some(server) = Server::start() else { return };
    let (client, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    crate::hub::init(&js, |_| true).await.unwrap();
    let fake = crate::harness::fakes::install("reload-echo", echoing());
    let [ant, peer] = ants(["reload-a", "reload-b"]);
    let [config, other] =
        <[Config; 2]>::try_from(configs(&server.url, fake.name(), server.dir(), &["reload-a", "reload-b"])).unwrap();
    let mut replies = client.subscribe(subject::inbox_of(&ants_test_support::human())).await.unwrap();
    client.flush().await.unwrap();
    let (stop, restarts, providers) = (Stop::default(), Restarts::default(), crate::provider::Providers::default());
    let sweeper = Sweeper::default();
    let (peer_stop, next_stop) = (Stop::default(), Stop::default());
    let stopped = tokio::sync::Notify::new();
    let run = async {
        crate::sync::boxed(|| run_until(config.clone(), &stop, &restarts, &providers, &sweeper)).await.unwrap();
        stopped.notify_one();
        crate::sync::boxed(|| run_until(config, &next_stop, &restarts, &providers, &sweeper)).await.unwrap();
    };
    let check = async {
        let send = async |to: &UserId, text: &str| {
            let message = Envelope::new(ants_test_support::human(), to.clone(), text.to_owned());
            bus::publish_json(&js, message.subject(), &message, None).await.unwrap();
        };
        let queue = || query_queue(&client, QueueRequest::new(ant.clone(), ants_test_support::human()));
        queue().await;
        send(&ant, "stall for reload").await;
        eventually_every(Duration::from_millis(20), WAIT, "a running prompt", async || {
            queue().await.messages.iter().any(|m| m.running)
        })
        .await;
        stop.reload(None);
        eventually_every(Duration::from_millis(20), WAIT, "removal draining", async || {
            colony_entry(&js, &ant).await.is_some_and(|entry| {
                entry.accepting == Some(false)
                    && entry
                        .unserved
                        .is_some_and(|s| s.retry_at == s.since && s.reload.is_some_and(|r| r.requested.is_none()))
            })
        })
        .await;
        assert!(queue().await.messages.iter().any(|m| m.running));
        send(&peer, "still serving").await;
        assert!(next_envelope(&mut replies).await.text.ends_with("echo: still serving"));
        let removal_since = stop.reload.borrow().as_ref().unwrap().since;
        let grace = chrono::Duration::seconds(2);
        let before = chrono::Utc::now();
        stop.reload(Some((Duration::from_secs(2), requested("initial"))));
        let replaced = chrono::Utc::now();
        stop.reload(Some((Duration::from_secs(300), requested("latest"))));
        eventually_every(Duration::from_millis(20), WAIT, "replacement draining", async || {
            colony_entry(&js, &ant).await.is_some_and(|entry| {
                entry.accepting == Some(false)
                    && entry.unserved.is_some_and(|s| {
                        s.since == removal_since
                            && (before + grace..=replaced + grace).contains(&s.retry_at)
                            && s.reload.and_then(|r| r.requested) == Some(requested("latest"))
                    })
            })
        })
        .await;
        assert!(restarts.is_listening(&ant));
        assert!(queue().await.messages.iter().any(|m| m.running));
        stopped.notified().await;
        let after = queue().await;
        assert!(after.messages.is_empty());
        assert_eq!(after.inbox.unwrap().ack_pending, 1, "the abandoned message remains unacked");
        eventually_every(Duration::from_millis(20), WAIT, "replacement accepting work", async || {
            colony_entry(&js, &ant).await.is_some_and(|e| e.unserved.is_none() && e.accepting == Some(true))
        })
        .await;
        send(&ant, "after reload").await;
        assert!(next_envelope(&mut replies).await.text.ends_with("echo: after reload"));
        next_stop.request();
        peer_stop.request();
    };
    timeout(
        Duration::from_secs(45),
        Box::pin(async {
            let (_, peer_result, ()) = tokio::join!(
                Box::pin(run),
                crate::sync::boxed(|| run_until(other, &peer_stop, &restarts, &providers, &sweeper)),
                Box::pin(check)
            );
            peer_result.unwrap();
        }),
    )
    .await
    .unwrap();
}

fn requested(model: &str) -> ants_proto::RequestedWorker {
    ants_proto::RequestedWorker {
        harness: "reload-echo".to_owned(),
        model: Some(model.to_owned()),
        reasoning_effort: Some("high".to_owned()),
    }
}

#[tokio::test]
async fn removing_a_replacement_clears_the_reload_deadline_without_a_second_stop() {
    let stop = Stop::default();
    stop.reload(Some((Duration::from_secs(300), requested("initial"))));
    stop.requested.notified().await;
    let deadline = || stop.reload.borrow().as_ref().and_then(|d| d.replacement.as_ref().map(|r| r.deadline));
    let first = deadline().unwrap();
    let since = || stop.reload.borrow().as_ref().unwrap().since;
    let started = since();
    stop.reload(Some((Duration::ZERO, requested("updated"))));
    assert_eq!(deadline(), Some(first));
    assert_eq!(stop.reload.borrow().as_ref().unwrap().replacement.as_ref().unwrap().requested, requested("updated"));
    stop.reload(None);
    assert_eq!(deadline(), None);
    assert_eq!(since(), started, "the drain under way keeps its start");
    stop.reload(Some((Duration::ZERO, requested("initial"))));
    assert!(deadline().unwrap() < first);
    assert_eq!(since(), started);
    assert!(timeout(Duration::from_millis(10), stop.requested.notified()).await.is_err());
}
