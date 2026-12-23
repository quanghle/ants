//! Harness reply segments, streaming, and error lines that are a provider limit rather than an answer.

use agent_client_protocol::v1::schema::MessageId;
use ants_proto::StatusUpdate;

use super::*;

/// A fake harness that streams each `|`-separated piece of a prompt as a chunk of its reply, then ends the turn.
fn echoing() -> Launch {
    let connect: Connector = Arc::new(|| {
        DynConnectTo::new(plain("echo").on_receive_request(
            async move |prompt: PromptRequest, responder, cx| {
                let ContentBlock::Text(t) = &prompt.prompt[0] else { unreachable!() };
                for piece in t.text.split('|') {
                    let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new(piece)));
                    cx.send_notification(SessionNotification::new(
                        prompt.session_id.clone(),
                        SessionUpdate::AgentMessageChunk(chunk),
                    ))?;
                }
                responder.respond(PromptResponse::new(StopReason::EndTurn))
            },
            agent_client_protocol::on_receive_request!(),
        ))
    });
    Launch::with_transport(connect, PathBuf::from("/"), Default::default())
}

fn message(id: Option<&str>, text: &str) -> SessionUpdate {
    let chunk = ContentChunk::new(ContentBlock::Text(TextContent::new(text)));
    let chunk = if let Some(id) = id { chunk.message_id(MessageId::new(id)) } else { chunk };
    SessionUpdate::AgentMessageChunk(chunk)
}

fn segmented(updates: Vec<SessionUpdate>) -> Launch {
    let connect: Connector = Arc::new(move || {
        let updates = updates.clone();
        DynConnectTo::new(plain("segments").on_receive_request(
            async move |prompt: PromptRequest, responder, cx| {
                for update in &updates {
                    cx.send_notification(SessionNotification::new(prompt.session_id.clone(), update.clone()))?;
                }
                responder.respond(PromptResponse::new(StopReason::EndTurn))
            },
            agent_client_protocol::on_receive_request!(),
        ))
    });
    Launch::with_transport(connect, PathBuf::from("/"), Default::default())
}

fn tool() -> SessionUpdate {
    SessionUpdate::ToolCall(ToolCall::new("t1", "Read"))
}

fn tool_end() -> SessionUpdate {
    SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
        "t1",
        ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
    ))
}

#[tokio::test]
async fn a_harness_reply_separates_messages_but_keeps_their_chunks_together() {
    let session = Session::start(
        &segmented(vec![
            message(Some("a"), "I will "),
            message(Some("a"), "read it."),
            tool(),
            tool_end(),
            message(Some("b"), "{"),
            message(Some("b"), "\"ok\":true}"),
            message(Some("c"), "After."),
        ]),
        None,
    )
    .await
    .unwrap();
    let (progress, mut updates) = tokio::sync::mpsc::channel(16);
    let reply = session.run(Prompt { progress: Some(progress), ..Prompt::new("go") }).await.unwrap();
    assert_eq!(reply.text, "I will read it.\n\n{\"ok\":true}\n\nAfter.");
    let mut text = String::new();
    while let Ok(update) = updates.try_recv() {
        if let StatusUpdate::Message { text: chunk } = update {
            text.push_str(&chunk);
        }
    }
    assert_eq!(text, reply.text, "streamed progress has the same message boundaries");
    assert_eq!(session.prompt("again").await.unwrap(), reply.text, "the next prompt starts fresh");
    session.close().await;
}

#[tokio::test]
async fn untagged_chunks_separate_after_a_tool_but_a_known_message_can_continue_through_it() {
    let session = Session::start(
        &segmented(vec![
            message(None, "Before"),
            message(None, "."),
            tool(),
            tool_end(),
            message(None, "After"),
            message(None, "."),
        ]),
        None,
    )
    .await
    .unwrap();
    assert_eq!(session.prompt("go").await.unwrap(), "Before.\n\nAfter.");
    session.close().await;

    let session = Session::start(
        &segmented(vec![
            message(Some("a"), "Be"),
            tool(),
            tool_end(),
            message(Some("a"), "fore"),
            message(Some("b"), "\n\nAfter"),
        ]),
        None,
    )
    .await
    .unwrap();
    assert_eq!(session.prompt("go").await.unwrap(), "Before\n\nAfter");
    session.close().await;

    let session =
        Session::start(&segmented(vec![message(None, " \n"), tool(), tool_end(), message(None, "After")]), None)
            .await
            .unwrap();
    assert_eq!(session.prompt("go").await.unwrap(), " \nAfter", "whitespace before any text is not a segment");
    session.close().await;
}

#[tokio::test]
async fn only_missing_newlines_are_added_to_a_harness_reply() {
    for (before, after, expected) in [
        ("Before\n", "After", "Before\n\nAfter"),
        ("Before", "\nAfter", "Before\n\nAfter"),
        ("Before\r\n", "After", "Before\r\n\r\nAfter"),
        ("Before\r\n", "\r\nAfter", "Before\r\n\r\nAfter"),
        ("Before\n\n", "After", "Before\n\nAfter"),
    ] {
        let session = Session::start(&segmented(vec![message(Some("a"), before), message(Some("b"), after)]), None)
            .await
            .unwrap();
        assert_eq!(session.prompt("go").await.unwrap(), expected);
        session.close().await;
    }
}

#[tokio::test]
async fn error_like_chunks_are_ordinary_text_after_an_answer_begins() {
    for error in ["Error: the build failed.", "Info: a detail.", "API Error: a detail.", "⚠ a detail."] {
        let session = Session::start(
            &segmented(vec![message(Some("a"), "Checking."), message(Some("b"), error), message(Some("b"), " More.")]),
            None,
        )
        .await
        .unwrap();
        assert_eq!(session.prompt("go").await.unwrap(), format!("Checking.\n\n{error} More."));
        session.close().await;
    }
    let session = Session::start(
        &segmented(vec![
            message(Some("a"), "Checking."),
            message(Some("b"), "Error:"),
            message(Some("b"), " handling in Rust uses Result."),
        ]),
        None,
    )
    .await
    .unwrap();
    assert_eq!(session.prompt("go").await.unwrap(), "Checking.\n\nError: handling in Rust uses Result.");
    session.close().await;
}

#[tokio::test]
async fn leading_error_like_messages_are_separated_without_breaking_retry_notice_stripping() {
    for (leading, expected) in [
        ("Error: build failed", "Error: build failed\n\nFixed."),
        ("Info: Request failed due to a transient API error. Retrying...", "Fixed."),
        ("⚠ API error (attempt 1): Resource exhausted.\n", "Fixed."),
    ] {
        let session = Session::start(
            &segmented(vec![message(Some("a"), leading), tool(), tool_end(), message(Some("b"), "Fixed.")]),
            None,
        )
        .await
        .unwrap();
        assert_eq!(session.prompt("go").await.unwrap(), expected);
        session.close().await;
    }
}

#[tokio::test]
async fn a_reply_of_error_lines_reporting_a_limit_is_no_answer() {
    let session = Session::start(&echoing(), None).await.unwrap();
    let limited = |reply: Result<String>| reply.err().and_then(|e| e.downcast_ref::<Limited>().map(|l| l.kind));
    let overloaded = "Info: Request failed due to a transient API error. Retrying...|Error: Failed to get response \
                          from the AI model; retried 5 times (total retry wait time: 16.07 seconds) Last error: 529 \
                          Overloaded";
    assert_eq!(limited(session.prompt(overloaded).await), Some(LimitKind::RateLimit));
    let answers = [
        "A provider |answers 429 |when a rate limit is hit.",
        "Error:| handling in Rust uses Result.",
        "Error: Failed to get response from the AI model; retried 5 times Last error: 500 Internal Server Error",
    ];
    for answer in answers {
        assert_eq!(session.prompt(answer).await.unwrap(), answer.replace('|', ""), "the session lives on");
    }
    // Retry notices before an attempt that succeeds, as Copilot CLI and Antigravity stream them, are no part of it.
    let retried = [
        "Info: Request failed due to a transient API error. Retrying...|Hello| there.",
        "\n⚠ API error (attempt 1): Error 429, Message: Resource exhausted. Please retry in 1.0s.\n|Hello| there.",
    ];
    for reply in retried {
        assert_eq!(session.prompt(reply).await.unwrap(), "Hello there.", "{reply}");
    }
    session.close().await;
}

#[tokio::test]
async fn measures_first_reply_text_even_when_the_progress_channel_is_full() {
    let session = Session::start(&echoing(), None).await.unwrap();
    let first_output = Arc::default();
    let (progress, _unread) = tokio::sync::mpsc::channel(1);
    let notice = "Info: Request failed due to a transient API error. Retrying...";
    let prompt = |text| Prompt {
        first_output: Some(Arc::clone(&first_output)),
        progress: Some(progress.clone()),
        ..Prompt::new(text)
    };
    session.run(prompt(format!("{notice}|  "))).await.unwrap();
    assert!(first_output.get().is_none(), "retry notices and whitespace are not output");
    let reply = session.run(prompt("Hello| there".to_owned())).await.unwrap();
    assert_eq!(reply.text, "Hello there");
    assert!(first_output.get().is_some(), "output is measured without delivery of progress updates");
    session.close().await;
}
