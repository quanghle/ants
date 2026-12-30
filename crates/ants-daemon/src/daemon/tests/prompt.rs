//! Prompting: the prompt's text, its status, timeline and limits, the attachments it carries, and the notices of its
//! reply, such as the thread's branch.

use super::*;

mod stall_cancel;

#[tokio::test]
async fn replies_are_redacted() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    bus.redactor = Redactor::default().with_env([("DEPLOY_TOKEN", "d3pl0y-s3cret")]);
    let (launch, _, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "use d3pl0y-s3cret or ghp_0123456789abcdefghijABCDEFGHIJ").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "use [redacted] or [redacted]".to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[test]
fn the_structured_fields_an_ant_sends_are_redacted() {
    use ants_proto::{Answer, Pick, Question, QuestionOption, Questions};

    let redactor = Redactor::default().with_env([("DEPLOY_TOKEN", "d3pl0y-s3cret"), ("SHORT_TOKEN", "k3y-v4lue")]);
    let options = vec![QuestionOption::described("d3pl0y-s3cret", "use d3pl0y-s3cret"), QuestionOption::new("no")];
    let text = "Deploy with d3pl0y-s3cret?".to_owned();
    let question = Question { text, header: None, options, multi_select: false, free_text: false };
    let mut sent = Envelope::asking(ThreadId::generate(), "dev-a".parse().unwrap(), ants_test_support::human(), {
        Questions::new(vec![question.headed("k3y-v4lue")]).unwrap()
    });
    sent.title = Some("Ship d3pl0y-s3cret".to_owned());
    sent.answer = Some(Answer { question: uuid::Uuid::nil(), picks: vec![Pick::Typed("d3pl0y-s3cret".to_owned())] });
    super::super::redacting::redact_sent(&redactor, &mut sent);
    let json = serde_json::to_string(&sent).unwrap();
    assert!(!json.contains("d3pl0y-s3cret") && !json.contains("k3y-v4lue"), "{json}");
    let asked = &sent.question.as_ref().expect("still a valid question").questions[0];
    assert_eq!(asked.text, "Deploy with [redacted]?");
    assert_eq!(asked.header.as_deref(), Some("[redacted]"));
    assert_eq!(
        (asked.options[0].label.as_str(), asked.options[0].description.as_deref()),
        ("[redacted]", Some("use [redacted]"))
    );
    assert_eq!(sent.title.as_deref(), Some("Ship [redacted]"));
    assert_eq!(sent.answer.unwrap().picks, [Pick::Typed("[redacted]".to_owned())]);

    let long = Redactor::default().with_env([("DEPLOY_TOKEN", "s3cr3t-12")]);
    let mut grown = Envelope::asking(ThreadId::generate(), "dev-a".parse().unwrap(), ants_test_support::human(), {
        Questions::new(vec![
            Question::new("Which?", &["a".to_owned(), "b".to_owned()], false).unwrap().headed("s3cr3t-12!!!"),
        ])
        .unwrap()
    });
    super::super::redacting::redact_sent(&long, &mut grown);
    assert_eq!(grown.question, None, "a header grown past its limit: the text alone goes");
    assert!(!grown.text.contains("s3cr3t-12"), "{}", grown.text);
}

#[test]
fn the_redactor_knows_the_env_of_the_fallback_harnesses() {
    let dir = ants_test_support::scratch_dir("redact-fallbacks");
    let text = "messenger = false\nsage = \"none\"\nhuman = \"human\"\nharness = \"claude\"\n\
                [harnesses.backup]\ncommand = \"backup-acp\"\nenv = { BACKUP_API_KEY = \"b4ckup-k3y-value\" }\n\
                [[ant]]\nname = \"dev-a\"\nworkdir = \".\"\nfallback = [\"backup\"]\n";
    let loaded = crate::config::parse(text, &dir.join("config.toml"), &dir).unwrap();
    let ant = loaded.ants.into_iter().next().unwrap();
    let config = ant.into_config("nats://unused", &loaded.harnesses).unwrap();
    let redactor = super::super::redacting::redactor(true, &config.harness);
    assert_eq!(redactor.redact("the key is b4ckup-k3y-value"), "the key is [redacted]");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn the_error_of_a_dead_letter_is_redacted() {
    let Some((mut bus, _)) = Bus::start().await else { return };
    bus.redactor = Redactor::default().with_env([("DEPLOY_TOKEN", "d3pl0y-s3cret")]);
    let (launch, _, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (_, seq) = bus.send(&ThreadId::generate(), "leaks d3pl0y-s3cret").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.until_acked(seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let letters = dead::list(&bus.stream).await.unwrap();
    assert_eq!(letters.len(), 1, "{letters:?}");
    let error = &letters[0].1.error;
    assert!(error.contains("failed on: ") && error.contains("[redacted]"), "{error}");
    assert!(!error.contains("d3pl0y-s3cret"), "{error}");
}

#[tokio::test]
async fn a_suggested_title_is_redacted() {
    use agent_client_protocol::v1::schema::McpServer;
    use rmcp::model::CallToolRequestParams;
    use rmcp::transport::StreamableHttpClientTransport;
    use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;

    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    bus.redactor = Redactor::default().with_env([("DEPLOY_TOKEN", "d3pl0y-s3cret")]);
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let home = bus._server.dir().join("title");
    std::fs::create_dir_all(&home).unwrap();
    let (outbox, colony) = (crate::mcp::jetstream_outbox(bus.js.clone()), crate::mcp::jetstream_colony(bus.js.clone()));
    let notes = Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone()));
    let mcp = Mcp::start(bus.dev.clone(), &home, outbox, colony, notes, bus.humans.clone(), None).await;
    bus.mcp = Some(mcp.unwrap());
    let thread = ThreadId::generate();
    bus.send(&thread, "hold on").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        until("the prompt to run", || log.locked().prompted == 1).await;
        let session = crate::harness::McpSession::test(&thread, std::path::Path::new("/"), true);
        let servers = bus.mcp.as_ref().unwrap().servers()(&session);
        let [McpServer::Http(server)] = &servers[..] else { panic!("one HTTP server") };
        let token = server.headers[0].value.strip_prefix("Bearer ").unwrap();
        let config = StreamableHttpClientTransportConfig::with_uri(server.url.as_str()).auth_header(token);
        let client = crate::test_support::mcp_client(StreamableHttpClientTransport::from_config(config)).await.unwrap();
        let serde_json::Value::Object(args) = serde_json::json!({"title": "Rotate d3pl0y-s3cret"}) else {
            unreachable!()
        };
        let call = CallToolRequestParams::new("suggest_thread_title").with_arguments(args);
        assert_ne!(client.call_tool(call).await.unwrap().is_error, Some(true));
        gate.add_permits(1);
        let reply = next_envelope(&mut replies).await;
        assert_eq!((&reply.thread_id, reply.title.as_deref()), (&thread, Some("Rotate [redacted]")));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn a_review_nothing_holds_to_read_only_tools_is_declined_unprompted() {
    let Some((bus, _)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let agy = crate::harness::Harnesses::builtin().get("antigravity").unwrap();
    let pool = Pool::new(launch.with_harness(agy), SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    let mut to_dev_b = bus.client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
    bus.client.flush().await.unwrap();
    let review = Envelope::on_thread(ThreadId::generate(), dev_b, bus.dev.clone(), "review this")
        .with_allow(Some(ants_proto::REVIEW_ALLOW.map(str::to_owned).to_vec()));
    bus::publish_json(&bus.js, review.subject(), &review, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let text = next_envelope(&mut to_dev_b).await.text;
        assert!(
            text.starts_with("[ants] dev-a declines the review: harness antigravity runs its tools unasked"),
            "{text}"
        );
        assert_eq!(log.locked().starts, 0, "not prompted");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn review_guidance_reaches_an_ordinary_ant_only_on_the_review_turn() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let requester: UserId = "dev-b".parse().unwrap();
    let mut replies = bus.client.subscribe(subject::inbox_of(&requester)).await.unwrap();
    bus.client.flush().await.unwrap();
    let review = Envelope::on_thread(ThreadId::generate(), requester, bus.dev.clone(), "review packet")
        .with_allow(Some(ants_proto::REVIEW_ALLOW.map(str::to_owned).to_vec()));
    bus::publish_json(&bus.js, review.subject(), &review, None).await.unwrap();
    bus.send(&ThreadId::generate(), "ordinary request").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let ordinary = next_envelope(&mut to_human).await.text;
        assert!(ordinary.ends_with(": ordinary request") && !ordinary.contains("[ants] Review"), "{ordinary}");
        let reply = next_envelope(&mut replies).await.text;
        assert!(reply.contains("[ants] Review the work and identity") && reply.ends_with("review packet"), "{reply}");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().prompts.len(), 2);
}

#[tokio::test]
async fn the_messenger_routes_a_human_s_request_but_not_what_it_sent_itself() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.builtin = Some(ants_proto::BuiltinAnt::Messenger);
    let (launch, _, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (own, asked) = (ThreadId::generate(), ThreadId::generate());
    let invite = Envelope::on_thread(own.clone(), bus.dev.clone(), bus.dev.clone(), "rate the run");
    bus::publish_json(&bus.js, invite.subject(), &invite, None).await.unwrap();
    bus.send(&asked, "deploy the app").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let mut replies = HashMap::new();
        for _ in 0..2 {
            let reply = next_envelope(&mut to_human).await;
            replies.insert(reply.thread_id, reply.text);
        }
        let (own, asked) = (&replies[&own], &replies[&asked]);
        assert!(own.ends_with("rate the run") && !own.contains("[ants] Route this request"), "{own}");
        assert!(asked.contains("[ants] Route this request") && asked.ends_with("deploy the app"), "{asked}");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn a_human_s_summary_request_is_prompted_as_one_and_the_reply_carries_it_with_its_tokens() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    let mut to_dev_b = bus.client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
    bus.client.flush().await.unwrap();
    let (asked, summarised) = (ThreadId::generate(), ThreadId::generate());
    let request = ants_proto::SummaryRequest::thread(summarised.clone(), ants_proto::LogSeq::of_stream(42));
    for (from, thread) in [(ants_test_support::human(), asked.clone()), (dev_b.clone(), ThreadId::generate())] {
        let mut envelope = Envelope::on_thread(thread, from, bus.dev.clone(), "tokens 7");
        envelope.summary = Some(request.clone());
        bus::publish_json(&bus.js, envelope.subject(), &envelope, None).await.unwrap();
    }

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let reply = next_envelope(&mut to_human).await;
        assert_eq!(reply.thread_id, asked);
        let spent = ants_proto::SummaryRequest { tokens: Some(7), ..request.clone() };
        assert_eq!(reply.summary, Some(spent), "the reply carries the request and its tokens");
        assert_eq!(next_envelope(&mut to_dev_b).await.summary, None, "only a human asks for a summary");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    // The two threads are prompted in either order.
    let mut prompts = log.locked().prompts.clone();
    prompts.sort_by_key(|p| p == "tokens 7");
    let tldr = format!("[ants] A human asks for a TL;DR of thread {summarised} from the entries below");
    assert!(prompts[0].starts_with(&tldr), "{prompts:?}");
    assert!(prompts[0].contains("use no tools and message no one") && prompts[0].ends_with("\n\ntokens 7"));
    assert_eq!(prompts[1], "tokens 7", "an ant's request is an ordinary message");
}

#[tokio::test]
async fn a_quoted_reply_is_prompted_after_its_quote() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let quote = ants_proto::Quote::new("dev-b".parse().unwrap(), "the build fails on main");
    let envelope = Envelope::on_thread(ThreadId::generate(), ants_test_support::human(), bus.dev.clone(), "why?")
        .quoting(Uuid::now_v7(), quote);
    bus::publish_json(&bus.js, envelope.subject(), &envelope, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        next_envelope(&mut to_human).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let prompts = log.locked().prompts.clone();
    assert_eq!(prompts, ["[ants] In reply to dev-b: \"the build fails on main\"\nwhy?"]);
}

/// A prompt running is held in flight for the ant's sense, with the plan its harness last reported, until it ends:
/// what the briefs of the ant's other threads list.
#[tokio::test]
async fn a_running_prompt_is_in_flight_for_sense_with_its_plan_until_it_ends() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let _hosting = bus.keep_sense();
    let (launch, _, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "hold plans").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let in_flight = || bus.sense.as_ref().unwrap().in_flight(&bus.dev);
        until("the prompt's plan", || in_flight().first().is_some_and(|prompt| !prompt.plan.is_empty())).await;
        let [prompt] = &in_flight()[..] else { panic!("{:?}", in_flight()) };
        assert_eq!(
            (&prompt.thread, &prompt.from, prompt.text.as_str()),
            (&t1, &ants_test_support::human(), "hold plans")
        );
        assert_eq!(
            prompt.plan.iter().map(|step| step.status.as_str()).collect::<Vec<_>>(),
            ["completed", "in_progress"]
        );
        gate.add_permits(1);
        next_reply(&mut replies).await;
        until("the prompt to end", || in_flight().is_empty()).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn progress_streams_to_the_status_subject() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, _, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let mut statuses = bus.client.subscribe(subject::status(&bus.dev, &t1)).await.unwrap();
    bus.client.flush().await.unwrap();
    let (sent, _) = bus.send(&t1, "tools 1").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "tools 1".to_owned()));
        let mut updates = Vec::new();
        while !matches!(updates.last(), Some(StatusUpdate::State { state: State::Idle })) {
            let msg = timeout(WAIT, statuses.next()).await.expect("no status").unwrap();
            let event: StatusEvent = serde_json::from_slice(&msg.payload).unwrap();
            assert_eq!(event.check_subject(&msg.subject), Ok(()));
            // A flush may fall between the chunks of the reply.
            match (updates.last_mut(), event.update) {
                (Some(StatusUpdate::Message { text }), StatusUpdate::Message { text: more }) => text.push_str(&more),
                (_, update) => updates.push(update),
            }
        }
        let tool = StatusUpdate::Tool {
            id: "call-0".to_owned(),
            title: Some("tool".to_owned()),
            tool_kind: Some("other".to_owned()),
            status: Some("pending".to_owned()),
            paths: None,
        };
        assert_eq!(
            updates,
            [
                StatusUpdate::HarnessWait { message: sent.id, hold: None },
                StatusUpdate::State { state: State::Working },
                tool,
                StatusUpdate::Message { text: "s1: tools 1".to_owned() },
                StatusUpdate::State { state: State::Idle },
            ]
        );
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn tool_calls_are_stored_on_the_thread_timeline() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, _, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let (sent, _) = bus.send(&t1, "tools 2").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "tools 2".to_owned()));
        let tool = |entry: &ants_proto::TimelineEntry| matches!(entry, ants_proto::TimelineEntry::Tool(_));
        let ended = |entry: &ants_proto::TimelineEntry| matches!(entry, ants_proto::TimelineEntry::Ended(_));
        let records = timeline_on(&bus, &t1, |records| {
            records.iter().any(|r| r.entries.iter().any(tool)) && records.iter().any(|r| r.entries.iter().any(ended))
        })
        .await;
        assert!(records.iter().all(|record| record.message == sent.id), "{records:?}");
        let calls: Vec<_> = records
            .iter()
            .flat_map(|record| &record.entries)
            .filter_map(|e| match e {
                ants_proto::TimelineEntry::Tool(call) => {
                    Some((call.id.as_str(), call.title.as_str(), call.status.as_deref()))
                }
                ants_proto::TimelineEntry::Ended(_) => None,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(calls, [("call-0", "tool", Some("pending")), ("call-1", "tool", Some("pending"))]);
        let [(message, end)] = &ends_on(&bus, &t1, 1).await[..] else { unreachable!() };
        assert_eq!((*message, end.how, end.asked, end.rebuilt), (sent.id, PromptEnd::Replied, 0, false));
        let counted = ants_proto::CallCount { calls: 2, failed: 0 };
        assert_eq!((end.calls.iter().collect::<Vec<_>>(), end.sense_calls), (vec![(&"other".to_owned(), &counted)], 0));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

#[tokio::test]
async fn a_prompt_too_large_even_for_a_new_session_goes_to_the_owner_with_the_thread_history_tried() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    bus.js.create_stream(crate::hub::files_config()).await.unwrap();
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    let mut hello = Envelope::on_thread(t1.clone(), ants_test_support::human(), bus.dev.clone(), "hello");
    let to = hello.clone();
    let notes = attach(&bus, |id| to.attachment_handle(id), "notes.txt", "text/plain", b"notes").await;
    hello.attachments = vec![notes.clone()];
    bus::publish_json(&bus.js, hello.subject(), &hello, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        assert_eq!(next_reply(&mut replies).await.0, t1);
        bus.send(&t1, "overflows").await;
        let notice = next_envelope(&mut replies).await;
        let why = "The prompt does not fit the context window of test's model, even in a new session: ";
        assert!(notice.text.starts_with(why), "{}", notice.text);
        assert!(notice.text.contains("Prompt is too long"), "{}", notice.text);
        assert!(notice.text.ends_with("; needs a decision. Last message from human:\noverflows"), "{}", notice.text);
        assert_eq!(notice.thread_id, t1);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let line = format!(
        "[ants] Attached: \"notes.txt\" (text/plain, 5 bytes), handle human.inbox.dev-a.{}; call read_attachment with \
         the handle to read it.",
        notes.id
    );
    // The fake harness echoes its prompt, the attachment's line included.
    let history = format!(
        "[ants] The thread's history, read back from ants, oldest first:\n\nhuman to dev-a:\nhello\n{line}\n\n\
         dev-a to human:\ns1: hello\n\n{line}\n\n[ants] End of the thread's history.\n\n[ants message from human]\noverflows"
    );
    let prompts = log.locked().prompts.clone();
    assert_eq!(prompts.len(), 3, "{prompts:?}");
    assert!(prompts[2].ends_with(&history), "{}", prompts[2]);
    assert_eq!(bus.unacked().await, 0);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty(), "no dead letter");
}

#[tokio::test]
async fn a_prompt_reaching_the_ants_tools_in_no_session_goes_to_the_owner() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "toolless").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        let why = "test cannot reach the ants tools, even in a new session: ";
        assert!(notice.text.starts_with(why), "{}", notice.text);
        assert!(notice.text.contains("ants MCP servers did not connect: ants: failed"), "{}", notice.text);
        assert!(notice.text.ends_with("; needs a decision. Last message from human:\ntoolless"), "{}", notice.text);
        assert_eq!(notice.thread_id, t1);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let prompts = log.locked().prompts.clone();
    assert_eq!(prompts.len(), 2, "once in a new session: {prompts:?}");
    assert!(prompts[1].contains("could not reach the ants tools, so this one starts over"), "{}", prompts[1]);
    assert_eq!(bus.unacked().await, 0);
    assert!(dead::list(&bus.stream).await.unwrap().is_empty(), "no dead letter");
}

#[tokio::test]
async fn a_prompt_past_its_limit_is_cancelled_and_the_human_told() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    bus.limits.timeout = Some(Duration::from_millis(100));
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "stall").await;
    bus.send(&t1, "after").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut replies).await;
        let text = "partial\n\n[ants] Prompt time limit reached (100ms); the prompt was cancelled.";
        assert_eq!(notice.text, text);
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "after".to_owned()), "and nothing else");
        let ends: Vec<_> = ends_on(&bus, &t1, 2).await.into_iter().map(|(_, end)| end).collect();
        assert_eq!(ends.iter().map(|end| end.how).collect::<Vec<_>>(), [PromptEnd::Capped, PromptEnd::Replied]);
        assert!(ends[0].duration_ms >= 100, "{ends:?}");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().cancelled, 1);
    assert_eq!(bus.unacked().await, 0);
}

/// The silent prompt dev-a's colony entry shows, as its next heartbeat stamps it.
fn shown_silent(workload: &crate::colony::Workload) -> Option<ants_proto::SilentPrompt> {
    let mut entry = ants_test_support::colony_entry("dev-a", "m1");
    workload.stamp(&mut entry);
    entry.silent
}

#[tokio::test]
async fn cancelling_a_reported_stall_updates_the_escalation_at_level_two() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.limits = PromptLimits {
        timeout: None,
        stall_report: Some(Duration::from_secs(1)),
        stall_cancel: Some(Duration::from_secs(3)),
        ..PromptLimits::default()
    };
    let [lead, boss, dev_b] = ants(["lead", "boss", "dev-b"]);
    bus.chain = Chain { escalate_to: vec![lead.clone()], after: None, ..Chain::default() };
    bus.put_colony(&lead, std::slice::from_ref(&boss)).await;
    let [mut to_lead, mut to_boss, mut to_dev_b] = inboxes(&bus, &[lead.clone(), boss.clone(), dev_b.clone()]).await;
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send_from(dev_b.clone(), &t1, "stall").await;
    bus.send_from(dev_b.clone(), &t1, "after").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let report = next_envelope(&mut to_lead).await;
        let silent = "The prompt shows no progress for 1s (no tool call started or changed, no text)";
        assert_eq!(report.thread_id, t1, "on the thread");
        assert!(
            report.text.contains(&format!("{silent}; it is cancelled after 3s; needs a decision.")),
            "{}",
            report.text
        );
        assert_eq!(log.locked().cancelled, 0, "reported, not cancelled yet");
        assert_eq!(shown_silent(&bus.workload).map(|silent| silent.thread), Some(t1.clone()));
        let one = report.escalation.expect("a stall escalation");
        let ants_proto::Hop::Chain { escalation: two, .. } = one.up(std::slice::from_ref(&boss), 2) else {
            panic!("lead can climb to boss");
        };
        let climbed =
            Envelope::on_thread(t1.clone(), lead, bus.dev.clone(), "[ants] lead escalated").with_escalation(Some(*two));
        assert!(bus.escalator().took_climb(&climbed).await.unwrap());
        assert_eq!(bus.ledger.pending(&t1).await.unwrap().unwrap().escalation.level, 2);

        let reply = next_envelope(&mut to_dev_b).await;
        assert_eq!(reply.text, "partial\n\n[ants] No progress for 3s; the prompt was cancelled.");
        assert_eq!(shown_silent(&bus.workload), None, "the cancel clears it");
        assert_eq!(next_reply(&mut to_dev_b).await, (t1.clone(), "after".to_owned()), "the thread goes on");
        let pending = bus.ledger.pending(&t1).await.unwrap().expect("terminal cap");
        assert_eq!((pending.escalation.level, &pending.escalation.leader, pending.to), (2, &boss, vec![boss.clone()]));
        assert!(pending.stall_report.is_none(), "the cap replaces the report");
        let cancelled = next_envelope(&mut to_boss).await;
        assert_eq!(cancelled.escalation.as_deref().map(|e| (e.level, &e.leader)), Some((2, &boss)));
        assert!(cancelled.text.contains("No progress for 3s; needs a decision."), "{}", cancelled.text);
        let quiet = Duration::from_millis(300);
        assert!(timeout(quiet, to_lead.next()).await.is_err(), "no new level-one escalation or recovery notice");
        assert!(timeout(quiet, to_boss.next()).await.is_err(), "no additional notice to boss");
        assert!(timeout(quiet, to_human.next()).await.is_err(), "no escalation to the human");
        let ends: Vec<_> = ends_on(&bus, &t1, 2).await.into_iter().map(|(_, end)| end.how).collect();
        assert_eq!(ends, [PromptEnd::Capped, PromptEnd::Replied]);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().cancelled, 1);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_prompt_reported_that_goes_on_closes_the_report_and_tells_the_chain() {
    let Some((mut bus, _to_human)) = Bus::start().await else { return };
    bus.limits = PromptLimits {
        timeout: None,
        stall_report: Some(Duration::from_secs(1)),
        stall_cancel: Some(Duration::from_secs(60)),
        ..PromptLimits::default()
    };
    let lead: UserId = "lead".parse().unwrap();
    bus.chain = Chain { escalate_to: vec![lead.clone()], after: None, ..Chain::default() };
    let (launch, _, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    let (mut to_lead, mut to_dev_b) = (
        bus.client.subscribe(subject::inbox_of(&lead)).await.unwrap(),
        bus.client.subscribe(subject::inbox_of(&dev_b)).await.unwrap(),
    );
    bus.client.flush().await.unwrap();
    let t1 = ThreadId::generate();
    bus.send_from(dev_b.clone(), &t1, "hold tools 1 hold-again").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        for _ in 0..2 {
            let report = next_envelope(&mut to_lead).await;
            assert!(report.text.contains("The prompt shows no progress for 1s"), "{}", report.text);
            assert!(report.escalation.is_some(), "an escalation");
            assert!(bus.ledger.pending(&t1).await.unwrap().is_some());
            let silent = shown_silent(&bus.workload).expect("the colony shows the silent prompt");
            assert_eq!(silent.thread, t1);
            assert!(silent.since <= chrono::Utc::now() - chrono::TimeDelta::seconds(1), "since its last progress");
            gate.add_permits(1);
            let recovered = next_envelope(&mut to_lead).await;
            assert_eq!(recovered.notice, Some(ants_proto::NoticeKind::Stalled));
            assert!(recovered.text.contains("made progress again"), "{}", recovered.text);
            assert_eq!(recovered.escalation, None, "nothing to decide");
            assert_eq!(shown_silent(&bus.workload), None, "progress clears it");
        }
        let (thread, reply) = next_reply(&mut to_dev_b).await;
        assert_eq!(thread, t1);
        assert!(reply.ends_with("hold tools 1 hold-again"), "{reply}");
        assert_eq!(bus.ledger.pending(&t1).await.unwrap(), None, "the report is closed, holding back no later one");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_running_tool_report_keeps_the_actual_last_progress_in_the_colony() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.limits.stall_report = Some(Duration::from_secs(10));
    let (launch, _, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 1, IDLE);
    let thread = ThreadId::generate();
    let mut statuses = bus.client.subscribe(subject::status(&bus.dev, &thread)).await.unwrap();
    bus.client.flush().await.unwrap();
    bus.send(&thread, "hold tools 1 hold-again").await;

    let stop = Arc::new(Semaphore::new(0));
    let check = async {
        gate.add_permits(1);
        let tool_at = loop {
            let msg = timeout(WAIT, statuses.next()).await.expect("no tool status").unwrap();
            let event: StatusEvent = serde_json::from_slice(&msg.payload).unwrap();
            if matches!(event.update, StatusUpdate::Tool { id, .. } if id == "call-0") {
                break event.at;
            }
        };
        let report = next_envelope(&mut to_human).await;
        assert_eq!(report.notice, Some(ants_proto::NoticeKind::Stalled));
        let silent = shown_silent(&bus.workload).expect("the colony publishes the reported prompt");
        assert_eq!(silent.thread, thread);
        assert!(silent.since >= tool_at - chrono::TimeDelta::milliseconds(500), "{silent:?} at {tool_at}");
        assert!(silent.since <= tool_at + chrono::TimeDelta::milliseconds(500), "{silent:?} at {tool_at}");
        assert!(report.sent_at - tool_at >= chrono::TimeDelta::seconds(10), "the running tool gets report grace");
        gate.add_permits(1);
        let recovered = next_envelope(&mut to_human).await;
        assert!(recovered.text.contains("made progress again"), "{}", recovered.text);
        next_reply(&mut to_human).await;
        assert_eq!(shown_silent(&bus.workload), None);
        stop.add_permits(1);
    };
    timeout(WAIT, async { tokio::join!(bus.serve(&pool, &stop), check) }).await.unwrap();
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_human_whose_prompt_shows_no_progress_is_told_in_a_notice_and_the_chain_is_not() {
    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    bus.limits = PromptLimits {
        timeout: None,
        stall_report: Some(Duration::from_secs(1)),
        stall_cancel: Some(Duration::from_secs(3)),
        ..PromptLimits::default()
    };
    let lead: UserId = "lead".parse().unwrap();
    bus.chain = Chain { escalate_to: vec![lead.clone()], after: None, ..Chain::default() };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let mut to_lead = bus.client.subscribe(subject::inbox_of(&lead)).await.unwrap();
    bus.client.flush().await.unwrap();
    let t1 = ThreadId::generate();
    bus.send(&t1, "stall").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let notice = next_envelope(&mut to_human).await;
        assert_eq!((notice.notice, notice.escalation.is_none()), (Some(ants_proto::NoticeKind::Stalled), true));
        assert_eq!(notice.thread_id, t1, "on the thread");
        assert!(
            notice.text.contains("no progress for 1s") && notice.text.contains("cancelled after 3s"),
            "{}",
            notice.text
        );
        assert_eq!(log.locked().cancelled, 0, "reported, not cancelled yet");
        let reply = next_envelope(&mut to_human).await;
        assert_eq!(reply.text, "partial\n\n[ants] No progress for 3s; the prompt was cancelled.");
        let quiet = Duration::from_millis(300);
        assert!(timeout(quiet, to_lead.next()).await.is_err(), "no escalation on a human's thread");
        assert_eq!(bus.ledger.pending(&t1).await.unwrap(), None);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(log.locked().cancelled, 1);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_reply_names_the_thread_branch_holding_new_commits() {
    let Some(repo) = crate::test_support::repo("daemon-branch-ahead") else { return };
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let home = repo.parent().unwrap().join("home");
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    let setup = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let worktree = setup.checkout(&t1).await.unwrap().cwd;
    crate::test_support::commit(&worktree, "work of t1");
    let (launch, _, _) = fake::launch();
    let worktrees = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let pool = Pool::new(launch.in_dir(repo.clone()), SessionStore::memory(), 2, IDLE).with_worktrees(worktrees);
    bus.send(&t1, "one").await;
    bus.send(&t2, "two").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let mut texts = HashMap::new();
        for _ in 0..2 {
            let reply = next_envelope(&mut replies).await;
            texts.insert(reply.thread_id, reply.text);
        }
        let named = format!("one\n\n[ants] Branch ants/dev-a/{t1} holds 1 commit not in the repository's HEAD.");
        assert!(texts[&t1].ends_with(&named), "{}", texts[&t1]);
        assert!(texts[&t2].ends_with("two"), "no commits on its branch: {}", texts[&t2]);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    std::fs::remove_dir_all(repo.parent().unwrap()).unwrap();
}

/// A fake gh in `dir`, logging its arguments to `dir/gh.log`: `pr create` prints a pull request's URL, which `pr list`
/// prints from then on.
#[cfg(unix)]
fn fake_gh(dir: &std::path::Path) -> PathBuf {
    let gh = dir.join("gh");
    let script = r#"#!/bin/sh
dir=$(dirname "$0")
printf '[%s]' "$@" >> "$dir/gh.log"
echo >> "$dir/gh.log"
case "$1 $2" in
"pr list") cat "$dir/open" 2>/dev/null || true ;;
"pr create") echo "Creating draft pull request"; echo https://github.test/o/r/pull/7 | tee "$dir/open" ;;
esac
"#;
    ants_test_support::executable(&gh, script);
    gh
}

#[cfg(unix)]
#[tokio::test]
async fn a_thread_branch_with_new_commits_is_pushed_with_a_draft_pull_request() {
    use crate::test_support::{commit, run};
    let Some(repo) = crate::test_support::repo("daemon-publish") else { return };
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let dir = repo.parent().unwrap().to_owned();
    let remote = dir.join("remote.git");
    run(&dir, &["init", "--quiet", "--bare", remote.to_str().unwrap()]);
    run(&repo, &["remote", "add", "origin", remote.to_str().unwrap()]);
    bus.js.create_stream(crate::hub::threads_config()).await.unwrap();
    let titles = crate::records::direct_kv::DirectKv::new(&bus.js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    bus.publisher = Some(crate::publish::Publisher::new(bus.dev.clone()).with_gh(fake_gh(&dir)).with_titles(titles));
    let (events, mut heard) = crate::tasks::attempts::Events::channel();
    bus.attempts = events;
    let home = dir.join("home");
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    let mut title = ants_proto::ThreadTitle::new(t1.clone(), "Lunch plans", ants_test_support::human()).unwrap();
    let sealed =
        ants_proto::Sealed { v: 1, device: ants_proto::DeviceId::generate(), keys: Vec::new(), body: title.title };
    (title.title, title.sealed) = (String::new(), Some(Box::new(sealed)));
    let key = format!("$KV.{}.{}", ants_proto::THREADS_BUCKET, ants_proto::title_key(&t1));
    bus.js.publish(key, serde_json::to_vec(&title).unwrap().into()).await.unwrap().await.unwrap();
    let setup = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let (w1, w2) = (setup.checkout(&t1).await.unwrap().cwd, setup.checkout(&t2).await.unwrap().cwd);
    commit(&w1, "work of t1");
    commit(&w2, "work of t2");
    let (launch, _, _) = fake::launch();
    let allow = Allowlist::parse(&["execute:git push origin ants/dev-a/*"]).unwrap();
    let launch = launch.in_dir(repo.clone()).with_policy(PermissionPolicy::new(allow, None));
    let worktrees = Worktrees::find(&bus.dev, &repo, &home).await.unwrap();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE).with_worktrees(worktrees);
    let branch = format!("ants/dev-a/{t1}");

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.send(&t1, "  Fix the build\nthen test it").await;
        let pushed = format!("[ants] Branch {branch} was pushed to origin, with draft pull request ");
        let text = next_envelope(&mut replies).await.text;
        assert!(text.ends_with(&format!("{pushed}https://github.test/o/r/pull/7.")), "{text}");
        assert_eq!(run(&repo, &["ls-remote", "--heads", "origin"]).matches(&branch).count(), 1);
        let log = std::fs::read_to_string(dir.join("gh.log")).unwrap();
        assert!(log.starts_with(&format!("[pr][list][--head][{branch}][--state][open]")), "{log}");
        let titled = log.contains("[--title][Fix the build][--body]");
        assert!(log.contains("[--draft][--head]") && titled, "the opening line, as the title is sealed: {log}");
        assert!(log.contains(&format!("thread {t1}, which `ants thread show {t1}` shows")), "{log}");
        let published = loop {
            match heard.try_recv() {
                Ok(crate::tasks::attempts::Event::Published { thread, url }) => break (thread, url),
                Ok(_) => {}
                Err(error) => panic!("the pull request opened reaches the task's attempts: {error}"),
            }
        };
        assert_eq!(published, (t1.clone(), "https://github.test/o/r/pull/7".to_owned()), "the task's result");

        bus.send(&t1, "nothing new").await;
        let text = next_envelope(&mut replies).await.text;
        assert!(text.ends_with("not in the repository's HEAD."), "pushed as it is: {text}");
        commit(&w1, "more work of t1");
        bus.send(&t1, "more").await;
        let text = next_envelope(&mut replies).await.text;
        let updated = format!("[ants] Branch {branch} was pushed to origin, updating pull request ");
        assert!(text.ends_with(&format!("{updated}https://github.test/o/r/pull/7.")), "{text}");
        assert_eq!(std::fs::read_to_string(dir.join("gh.log")).unwrap().matches("[pr][create]").count(), 1);

        // Another ant's message narrows the thread's rules to what it carries.
        let dev_b: UserId = "dev-b".parse().unwrap();
        let mut to_dev_b = bus.client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
        bus.client.flush().await.unwrap();
        let narrowed =
            Envelope::on_thread(t2.clone(), dev_b, bus.dev.clone(), "two").with_allow(Some(vec!["read".to_owned()]));
        bus::publish_json(&bus.js, narrowed.subject(), &narrowed, None).await.unwrap();
        let text = next_envelope(&mut to_dev_b).await.text;
        let rejected = format!(
            "[ants] Branch ants/dev-a/{t2} was not pushed: `git push origin ants/dev-a/{t2}` was rejected. An allow \
             rule such as `execute:git push origin ants/dev-a/*` lets it run unasked."
        );
        assert!(text.ends_with(&rejected), "outside the thread's narrowed rules: {text}");
        assert!(!run(&repo, &["ls-remote", "--heads", "origin"]).contains(t2.as_str()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Start the MCP server of `bus`'s ant with `stored` as its `mcp.json`, as left by an earlier run.
async fn with_mcp_state(bus: &mut Bus, stored: &serde_json::Value) {
    let home = bus._server.dir().join("late");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(home.join("mcp.json"), stored.to_string()).unwrap();
    let (outbox, colony) = (crate::mcp::jetstream_outbox(bus.js.clone()), crate::mcp::jetstream_colony(bus.js.clone()));
    let notes = Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone()));
    let mcp = Mcp::start(bus.dev.clone(), &home, outbox, colony, notes, bus.humans.clone(), None).await;
    bus.mcp = Some(mcp.unwrap());
}

#[tokio::test]
async fn the_next_prompt_mentions_late_replies_waiting_on_its_thread() {
    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    let (launch, _log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    let (t1, t2) = (ThreadId::generate(), ThreadId::generate());
    // Two late replies on t1 kept by an earlier run, their prompts still to come.
    let late = [1, 2].map(|_| {
        let ask = Envelope::on_thread(t1.clone(), bus.dev.clone(), dev_b.clone(), "?");
        ask.reply(dev_b.clone(), "late", Role::Ant).unwrap()
    });
    with_mcp_state(&mut bus, &serde_json::json!({"asks": [], "routed": [], "late": late, "taken": [], "prompted": []}))
        .await;
    bus.send(&t1, "a").await;
    bus.send(&t2, "b").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let mut got = [next_reply(&mut replies).await, next_reply(&mut replies).await];
        got.sort_by_key(|(thread, _)| thread != &t1);
        let note = "[ants] 2 late replies to ask_ant are waiting on this thread; call check_inbox to read them.";
        assert_eq!(got, [(t1.clone(), format!("{note}\n\na")), (t2.clone(), "b".to_owned())]);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
}

#[tokio::test]
async fn a_late_reply_arriving_as_the_asking_turn_ends_is_prompted_after_it_to_pass_the_answer_on() {
    use super::super::prompt::text::late_reply_note;
    use ants_proto::{NoReplyWhy, TimelineEntry};

    let Some((mut bus, mut to_human)) = Bus::start().await else { return };
    let (launch, log, gate) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    let [mut to_dev_b] = inboxes(&bus, std::slice::from_ref(&dev_b).try_into().unwrap()).await;
    let thread = ThreadId::generate();
    // An ask_ant call of the turn on the thread that gave up, and one whose late reply check_inbox took.
    let [ask, read] = [1, 2].map(|_| Envelope::on_thread(thread.clone(), bus.dev.clone(), dev_b.clone(), "?"));
    let taken = read.reply(dev_b.clone(), "read already", Role::Ant).unwrap();
    let asks = [(ask.id, &ask.to)];
    with_mcp_state(
        &mut bus,
        &serde_json::json!({"asks": asks, "routed": [], "late": [], "taken": [taken.id], "prompted": []}),
    )
    .await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        bus.send(&thread, "hold: what is 6*7?").await;
        until("the prompt to start", || log.locked().prompted != 0).await;
        // The reply lands while the asking turn runs, after its last check_inbox.
        let reply = ask.reply(dev_b.clone(), "42", Role::Ant).unwrap();
        let seq = bus::publish_json(&bus.js, reply.subject(), &reply, None).await.unwrap();
        let taken_seq = bus::publish_json(&bus.js, taken.subject(), &taken, None).await.unwrap();
        gate.add_permits(1);
        let answered = next_envelope(&mut to_human).await;
        assert!(answered.text.ends_with("hold: what is 6*7?"), "{}", answered.text);

        let (message, entry) = no_reply_on(&bus, &thread).await;
        let TimelineEntry::NoReply { why: NoReplyWhy::ReplyToOwn, text, .. } = entry else { panic!("{entry:?}") };
        let prompt = format!("{}\n\n42", late_reply_note(&dev_b, false));
        assert!(message == reply.id && text.ends_with(&format!(": {prompt}")), "{text}");
        bus.until_acked(seq).await;
        bus.until_acked(taken_seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    assert_eq!(bus.unacked().await, 0);
    let prompts = log.locked().prompts.clone();
    assert_eq!(prompts.len(), 2, "the reply check_inbox took is no prompt: {prompts:?}");
    let quiet = Duration::from_millis(200);
    assert!(timeout(quiet, to_dev_b.next()).await.is_err(), "nothing goes back to dev-b");
}

#[tokio::test]
async fn a_human_s_answer_to_the_ant_s_questions_is_prompted_once_with_an_ants_line_for_each() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, _log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let thread = ThreadId::generate();
    let ship = ants_proto::Question::new("Ship it?", &["yes".to_owned(), "not yet".to_owned()], false).unwrap();
    let regions = ants_proto::Question::new("Which regions?", &["eu".to_owned(), "us".to_owned()], false).unwrap();
    let questions = ants_proto::Questions::new(vec![ship.headed("Ship"), regions.multi()]).unwrap();
    let asked = Envelope::asking(thread.clone(), bus.dev.clone(), ants_test_support::human(), questions);
    bus::publish_json(&bus.js, asked.subject(), &asked, None).await.unwrap();
    timeout(WAIT, replies.next()).await.expect("the question").unwrap();
    let picks = vec![Pick::option(2), Pick::Options(vec![1, 2])];
    let picked = Envelope::answering(&asked, ants_test_support::human(), picks).unwrap();
    bus::publish_json(&bus.js, picked.subject(), &picked, None).await.unwrap();
    // No such option: an ordinary message.
    let mut wrong = picked.clone();
    wrong.id = Uuid::now_v7();
    wrong.answer.as_mut().unwrap().picks[0] = Pick::option(3);
    bus::publish_json(&bus.js, wrong.subject(), &wrong, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let id = asked.id;
        let lines = format!(
            "[ants] human answers question 1 of 2 asked with ask_human as message {id} (\"Ship it?\") with option 2, \
             \"not yet\".\n[ants] human answers question 2 of 2 asked with ask_human as message {id} (\"Which \
             regions?\") with option 1, \"eu\" and option 2, \"us\"."
        );
        let text = "Ship: not yet\nQ2: eu, us";
        assert_eq!(next_reply(&mut replies).await, (thread.clone(), format!("{lines}\n\n{text}")));
        assert_eq!(next_reply(&mut replies).await, (thread.clone(), text.to_owned()));
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
}

/// Store `bytes` as a new attachment named `name` of type `mime`, under the handle `handle` gives its id.
async fn attach(
    bus: &Bus,
    handle: impl Fn(Uuid) -> AttachmentHandle,
    name: &str,
    mime: &str,
    bytes: &[u8],
) -> Attachment {
    let attachment = crate::files::reference(name, mime, bytes).unwrap();
    crate::files::put(&bus.js, &handle(attachment.id), &attachment, bytes).await.unwrap();
    attachment
}

#[tokio::test]
async fn attachments_reach_a_harness_taking_images_as_images_and_any_other_as_a_line() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    bus.js.create_stream(crate::hub::files_config()).await.unwrap();
    let (launch, log, _) = fake::launch();
    log.locked().knobs.takes_images = true;
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (ops, mut posts) = bus.channel("ops", &["dev-a"]).await;
    let line = |a: &Attachment, handle: &AttachmentHandle| {
        format!("[ants] Attached: {:?} ({}, {} bytes), handle {handle}", a.name, a.mime, a.size)
    };

    let mut message = Envelope::on_thread(ThreadId::generate(), ants_test_support::human(), bus.dev.clone(), "look");
    let to = message.clone();
    let handle = |id| to.attachment_handle(id);
    let shot = attach(&bus, handle, "shot.png", "image/png", b"\x89PNG shot").await;
    let log_file = attach(&bus, handle, "build.log", "text/plain", b"error: E0308").await;
    // Stored as other bytes than its reference says: unavailable, with no chunk missing to wait for.
    let gone = crate::files::reference("gone.png", "image/png", b"as referenced").unwrap();
    let other = Attachment { id: gone.id, ..crate::files::reference("gone.png", "image/png", b"other").unwrap() };
    crate::files::put(&bus.js, &handle(gone.id), &other, b"other").await.unwrap();
    message.attachments = vec![shot.clone(), log_file.clone(), gone.clone()];
    bus::publish_json(&bus.js, message.subject(), &message, None).await.unwrap();

    let mut post = ChannelPost::new(ops.clone(), ants_test_support::human(), "@dev-a see the chart");
    let on = post.clone();
    let chart = attach(&bus, |id| on.attachment_handle(id), "chart.webp", "image/webp", b"RIFF chart").await;
    post.attachments = vec![chart.clone()];

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        next_reply(&mut replies).await;
        bus.post(&post).await;
        next_post(&mut posts).await;
        // A harness started now takes no images.
        log.locked().knobs.takes_images = false;
        let mut plain = Envelope::on_thread(ThreadId::generate(), ants_test_support::human(), bus.dev.clone(), "again");
        plain.attachments = vec![attach(&bus, |id| plain.attachment_handle(id), "shot.png", "image/png", b"x").await];
        bus::publish_json(&bus.js, plain.subject(), &plain, None).await.unwrap();
        next_reply(&mut replies).await;
        ctrl_c.add_permits(1);
        plain
    };
    let ((), plain) = tokio::join!(bus.serve(&pool, &ctrl_c), check);

    let log = log.locked();
    let [first, second, third] = &log.prompts[..] else { panic!("{:?}", log.prompts) };
    let shown = format!("{}; shown as an image after this text.", line(&shot, &handle(shot.id)));
    let named = format!("{}; call read_attachment with the handle to read it.", line(&log_file, &handle(log_file.id)));
    assert!(first.starts_with("look\n\n") && first.contains(&format!("{shown}\n{named}\n")), "{first}");
    let unavailable =
        format!("{}: unavailable now (attachment {} does not match", line(&gone, &handle(gone.id)), handle(gone.id));
    assert!(
        first.contains(&unavailable) && first.ends_with("call read_attachment with the handle to try again."),
        "{first}"
    );
    let chart_handle = post.attachment_handle(chart.id);
    assert_eq!(chart_handle.to_string(), format!("human.chan.ops.{}", chart.id), "under the post's channel");
    assert!(
        second.ends_with(&format!("{}; shown as an image after this text.", line(&chart, &chart_handle))),
        "{second}"
    );
    let image = |mime: &str, bytes: &[u8]| (mime.to_owned(), data_encoding::BASE64.encode(bytes));
    assert_eq!(log.images, [image("image/png", b"\x89PNG shot"), image("image/webp", b"RIFF chart")]);

    let only = &plain.attachments[0];
    let named =
        format!("{}; call read_attachment with the handle to read it.", line(only, &plain.attachment_handle(only.id)));
    assert!(third.ends_with(&format!("again\n\n{named}")), "{third}");
}

#[tokio::test]
async fn the_messenger_answers_a_post_mentioning_nobody_with_the_members_it_concerns() {
    let Some((bus, _)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    // dev-a is the channel's messenger, not a member.
    let mut entry = ChannelEntry::new("ops".parse().unwrap());
    entry.add_member("dev-b".parse().unwrap());
    entry.add_member("dev-c".parse().unwrap());
    entry.messenger = Some(bus.dev.clone());
    bus.channels.put(entry.key(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let mut replies = bus.client.subscribe(subject::chan(&entry.channel, &bus.dev)).await.unwrap();
    bus.client.flush().await.unwrap();
    let colony = bus::ensure_colony(&bus.js, ants_proto::COLONY_TTL).await.unwrap();
    let dev_b = ants_proto::ColonyEntry {
        capabilities: vec!["ci".to_owned()],
        whoami: Some("Keeps the build green.".to_owned()),
        ..ants_test_support::colony_entry("dev-b", "m")
    };
    colony.put(dev_b.key(), serde_json::to_vec(&dev_b).unwrap().into()).await.unwrap();
    let post = ChannelPost::new(entry.channel.clone(), ants_test_support::human(), "the build is red");
    let seq = bus.post(&post).await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let answer = next_post(&mut replies).await;
        assert_eq!((&answer.thread_id, answer.in_reply_to), (&post.thread_id, Some(post.id)));
        assert_eq!(answer.turn_budget, DEFAULT_TURN_BUDGET - 1);
        bus.until_posts_acked(seq).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let prompt = log.locked().answered[0].clone();
    assert!(prompt.contains(channel::TRIAGE_RULES), "{prompt}");
    let members = "- @dev-b [ci]: Keeps the build green.\n- @dev-c (offline: not in the colony)\n";
    assert!(prompt.contains(members), "{prompt}");
}

#[test]
fn an_unnarrowing_harness_is_warned_of_once_per_sender_within_a_bounded_set() {
    let p = |name: &str| -> UserId { name.parse().unwrap() };
    let unnarrowed = Unnarrowed::default();
    let (nightly, deploys) = (p("nightly"), p("deploys"));
    assert!(unnarrowed.first(&nightly));
    assert!(!unnarrowed.first(&nightly), "the same schedule again");
    assert!(unnarrowed.first(&deploys), "another webhook");
    for n in 2..Unnarrowed::MAX {
        unnarrowed.first(&p(&format!("hook-{n}")));
    }
    assert!(unnarrowed.first(&p("one-too-many")), "past the bound, the set starts over");
    assert_eq!(unnarrowed.0.locked().len(), 1);
    assert!(unnarrowed.first(&nightly), "forgotten when the set started over");
}

#[tokio::test]
async fn the_first_prompt_of_a_session_carries_the_provider_s_brief_asked_with_the_ant_s_context() {
    use ants_proto::provider::{BriefReason, Origin, Starter};

    let Some((mut bus, mut replies)) = Bus::start().await else { return };
    crate::hub::create_identities(&bus.js).await.unwrap();
    let identity = crate::profile::identity::Identity::new(&bus.js, None, &bus.dev).await.unwrap();
    let born = identity.ensure().await.unwrap().unwrap();
    bus.identity = Some(identity.clone());
    let home = bus._server.dir().join("briefed");
    std::fs::create_dir_all(&home).unwrap();
    let (outbox, colony) = (crate::mcp::jetstream_outbox(bus.js.clone()), crate::mcp::jetstream_colony(bus.js.clone()));
    let notes = Arc::new(crate::stream::notes::JetStreamNotes::new(bus.js.clone(), bus.dev.clone()));
    let mcp = Mcp::start(bus.dev.clone(), &home, outbox, colony, notes, bus.humans.clone(), None).await.unwrap();
    let answer = crate::provider::brief::fake::Answer::Text("Working on the parser.".to_owned());
    let (provider, fake) = crate::provider::brief::fake::connected(answer, true).await;
    mcp.with_provider(provider);
    mcp.with_callers(crate::provider::context::Callers::new(bus.dev.clone(), "test-machine".to_owned(), identity));
    bus.mcp = Some(mcp);
    let (launch, _, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let t1 = ThreadId::generate();
    bus.send(&t1, "a").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let briefed = "[ants brief from fake]\nWorking on the parser.\n\n[ants message from human]\na".to_owned();
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), briefed));
        bus.send(&t1, "b").await;
        assert_eq!(next_reply(&mut replies).await, (t1.clone(), "b".to_owned()), "only the first prompt");
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let asked = fake.asked.lock().unwrap();
    let [request] = asked.as_slice() else { panic!("{asked:?}") };
    let context = &request.context;
    assert_eq!((request.reason, &context.ant, &context.identity), (BriefReason::Started, &bus.dev, &born.id));
    assert_eq!((&context.thread, context.harness.as_str(), context.machine.as_str()), (&t1, "test", "test-machine"));
    assert_eq!(context.origin, Origin { by: Starter::Human { user: ants_test_support::human() }, channel: None });
}

/// A member's first prompt of a session opens with the note of its team, read as the session starts, and a message
/// sent to the team it leads opens with the line telling so; a later prompt of the session has neither.
#[tokio::test]
async fn a_member_s_session_starts_with_its_team_note_and_a_message_to_its_team_says_so() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    bus.js.create_stream(crate::hub::teams_config()).await.unwrap();
    let kv = crate::teams::open(&bus.js, None).await.unwrap();
    let backend: UserId = "backend".parse().unwrap();
    let mut directory = ants_proto::TeamDirectory::default();
    directory
        .create(ants_proto::Team::new(backend.clone(), bus.dev.clone(), ants_test_support::human()), None)
        .unwrap();
    assert!(crate::teams::write(&kv, &directory, 0).await.unwrap());
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let dev_b: UserId = "dev-b".parse().unwrap();
    let mut to_dev_b = bus.client.subscribe(subject::inbox_of(&dev_b)).await.unwrap();
    bus.client.flush().await.unwrap();
    let thread = ThreadId::generate();
    let asked = Envelope::on_thread(thread.clone(), dev_b.clone(), bus.dev.clone(), "build it");
    let asked = Envelope { team: Some(backend.clone()), ..asked };
    bus::publish_json(&bus.js, asked.subject(), &asked, None).await.unwrap();

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        next_envelope(&mut to_dev_b).await;
        bus.send(&thread, "and now?").await;
        next_envelope(&mut to_human).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let answered = log.locked().answered.clone();
    let note = directory.note_for(&bus.dev).unwrap();
    assert!(note.starts_with("[ants] You are a member of team backend."), "{note}");
    assert!(answered[0].starts_with(&format!("{note}\n\n")), "{}", answered[0]);
    let line = super::super::prompt::text::team_line(&dev_b, &backend);
    assert!(line.starts_with("[ants] dev-b sent this message to team backend, which this ant leads."), "{line}");
    assert!(answered[0].contains(&format!("{line}\n\nbuild it")), "{}", answered[0]);
    let later = &answered[1];
    assert!(!later.contains("member of team") && !later.contains("sent this message to team"), "{later}");
}

/// The first prompt of a session of an ant with a task due goes on after its team note with its work note, which lists
/// the task and states the turn-end rule; a later prompt of the session has none.
#[tokio::test]
async fn a_session_of_an_ant_with_a_task_due_starts_with_its_work_note_after_its_team_note() {
    let Some((bus, mut to_human)) = Bus::start().await else { return };
    crate::tasks::keeper::tests::with_board(&bus.js).await;
    let asker = crate::tasks::keeper::Asker::local(bus.client.clone(), &bus.js, None).await.unwrap();
    let mut draft = ants_proto::TaskDraft::new("Parse dates", 1);
    draft.assignee = Some(ants_proto::Assignee::Ant { ant: bus.dev.clone() });
    let create = ants_proto::TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft };
    let human = ants_proto::Requester::Human(ants_test_support::human());
    let Some(ants_proto::TaskOutcome::Applied { task, .. }) =
        asker.ask(&ants_proto::TaskRequest::new(&human, create)).await.unwrap()
    else {
        panic!("created")
    };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let thread = ThreadId::generate();
    bus.send(&thread, "hello").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        next_envelope(&mut to_human).await;
        bus.send(&thread, "and now?").await;
        next_envelope(&mut to_human).await;
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let answered = log.locked().answered.clone();
    let team = answered[0].find("[ants] You are a member of team backend").expect("the team note");
    let work = answered[0].find("[ants] Task board: ").expect("the work note");
    assert!(team < work, "{}", answered[0]);
    let listed = format!("\n\nThis ant holds, or has due:\n- {task} (priority 1): ready, not started\n\n");
    let rule = format!("{} {}", crate::tasks::note::TURN_END_RULE, crate::tasks::note::UNDECLARED);
    assert!(answered[0].contains(&format!("{listed}{rule}\n\n")), "{}", answered[0]);
    assert!(answered[0].ends_with("hello"), "{}", answered[0]);
    assert!(!answered[1].contains("Task board"), "{}", answered[1]);
}

#[tokio::test]
async fn an_answer_mentioning_several_users_is_prompted_again_and_sent_once() {
    let Some((bus, mut replies)) = Bus::start().await else { return };
    let (launch, log, _) = fake::launch();
    let pool = Pool::new(launch, SessionStore::memory(), 2, IDLE);
    let (several, one) = (ThreadId::generate(), ThreadId::generate());
    bus.send(&several, "@zelda @impa PR #51 is up").await;
    bus.send(&one, "@zelda PR #52 is up").await;

    let ctrl_c = Arc::new(Semaphore::new(0));
    let check = async {
        let mut got = std::collections::HashMap::new();
        for _ in 0..2 {
            let (thread, text) = next_reply(&mut replies).await;
            assert!(got.insert(thread, text).is_none(), "one reply a thread");
        }
        let again = &got[&several];
        assert!(
            again.contains("[ants] The answer of this turn was not sent. Not sent: the text mentions @zelda and @impa"),
            "{again}"
        );
        assert!(
            again.ends_with("[ants] Only human receives this message, not @zelda and @impa, though mentioned."),
            "{again}"
        );
        assert!(got[&one].ends_with("@zelda PR #52 is up"), "{}", got[&one]);
        ctrl_c.add_permits(1);
    };
    tokio::join!(bus.serve(&pool, &ctrl_c), check);
    let prompts = log.locked().prompts.clone();
    assert_eq!(prompts.len(), 3, "the answer mentioning several prompted again, once: {prompts:?}");
}
