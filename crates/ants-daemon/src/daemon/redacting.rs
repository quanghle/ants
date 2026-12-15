//! The ant's redactor and the redacting wrappers of what it publishes ([`crate::secrets::redact`]).

use ants_proto::{ChannelPost, Envelope, ThreadId};
use anyhow::Result;

use crate::escalation;
use crate::secrets::redact::Redactor;
use crate::stream::notes::{self, NotesStore};

use super::settings::HarnessSettings;

/// What hides the ant's secrets: the values of its env, its harness's and its fallback harnesses', the daemon's
/// environment variables named like secrets, and the common patterns; nothing with `redact = false`.
pub(super) fn redactor(redact: bool, harness: &HarnessSettings) -> Redactor {
    if !redact {
        return Redactor::off();
    }
    let redactor = Redactor::default().with_env(&harness.env);
    let harnesses = std::iter::once(&harness.harness).chain(harness.fallbacks.iter().map(|fallback| &fallback.harness));
    harnesses
        .fold(redactor, |redactor, harness| {
            redactor.with_env(harness.redaction_env()).with_http_headers(harness.redaction_headers())
        })
        .with_process_env()
}

/// Redact what the ant wrote of `envelope`: its text, its title, the text, header and options of its questions and the
/// typed picks of its answer. Questions no longer valid once redacted, grown past a limit, go as the text alone, which
/// renders them.
pub(super) fn redact_sent(redactor: &Redactor, envelope: &mut Envelope) {
    redactor.redact_string(&mut envelope.text);
    if let Some(title) = &mut envelope.title {
        redactor.redact_string(title);
    }
    if let Some(asked) = &mut envelope.question {
        for question in &mut asked.questions {
            redactor.redact_string(&mut question.text);
            question.header.iter_mut().for_each(|header| redactor.redact_string(header));
            for option in &mut question.options {
                redactor.redact_string(&mut option.label);
                option.description.iter_mut().for_each(|description| redactor.redact_string(description));
            }
        }
        if asked.check().is_err() {
            envelope.question = None;
        }
    }
    if let Some(answer) = &mut envelope.answer {
        for pick in &mut answer.picks {
            if let ants_proto::Pick::Typed(typed) = pick {
                redactor.redact_string(typed);
            }
        }
    }
}

/// `outbox`, redacting what the ant sends with its MCP tools ([`redact_sent`]).
pub(super) fn redacting_outbox(outbox: crate::mcp::Outbox, redactor: std::sync::Arc<Redactor>) -> crate::mcp::Outbox {
    std::sync::Arc::new(move |mut envelope: Envelope| {
        redact_sent(&redactor, &mut envelope);
        outbox(envelope)
    })
}

/// `channels`, redacting the text and title of what the ant posts with its MCP tools.
pub(super) fn redacting_posts(
    channels: crate::mcp::ChannelAccess,
    redactor: std::sync::Arc<Redactor>,
) -> crate::mcp::ChannelAccess {
    let post = channels.post;
    crate::mcp::ChannelAccess {
        post: std::sync::Arc::new(move |mut posted: ChannelPost, source| {
            redactor.redact_string(&mut posted.text);
            posted.title.iter_mut().for_each(|title| redactor.redact_string(title));
            post(posted, source)
        }),
        ..channels
    }
}

/// `sender`, redacting the escalations it stores, among them the questions an ant asks its human's assistant first
/// ([`redact_sent`]).
pub(super) fn redacting_sender(sender: escalation::Sender, redactor: std::sync::Arc<Redactor>) -> escalation::Sender {
    std::sync::Arc::new(move |mut envelope: Envelope, id| {
        redact_sent(&redactor, &mut envelope);
        sender(envelope, id)
    })
}

/// `sender`, redacting the text of the notes posts it stores.
pub(super) fn redacting_notes_sender(
    sender: escalation::NotesSender,
    redactor: std::sync::Arc<Redactor>,
) -> escalation::NotesSender {
    std::sync::Arc::new(move |mut post: ants_proto::NotesPost, id| {
        redactor.redact_string(&mut post.text);
        sender(post, id)
    })
}

/// Thread notes whose posts are redacted before they are stored.
pub(super) struct RedactingNotes<N> {
    pub(super) notes: N,
    pub(super) redactor: std::sync::Arc<Redactor>,
}

impl<N: NotesStore> NotesStore for RedactingNotes<N> {
    fn read<'a>(&'a self, thread: &'a ThreadId) -> futures::future::BoxFuture<'a, Result<notes::Notes>> {
        self.notes.read(thread)
    }

    fn post<'a>(
        &'a self,
        post: &'a ants_proto::NotesPost,
        last_seq: u64,
    ) -> futures::future::BoxFuture<'a, Result<bool>> {
        match self.redactor.redact(&post.text) {
            std::borrow::Cow::Borrowed(_) => self.notes.post(post, last_seq),
            std::borrow::Cow::Owned(text) => {
                let post = ants_proto::NotesPost { text, ..post.clone() };
                Box::pin(async move { self.notes.post(&post, last_seq).await })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! Runtime redaction includes optional servers from the main harness and its fallbacks.

    use std::path::Path;

    use super::*;

    #[test]
    fn redacts_optional_mcp_environment_and_headers() {
        let text = r#"
harness = "custom"
human = "alice"
messenger = false
[harnesses.custom]
command = "acp"
mcp_servers = [
    { type = "stdio", name = "local", command = "mcp", env = { CUSTOM = "opaque41029" } },
    { type = "http", name = "primary", url = "https://example.org/mcp", headers = { Authorization = "Bearer primarycredential" } },
]
[harnesses.backup]
command = "acp"
mcp_servers = [{ type = "http", name = "remote", url = "https://example.org/mcp", headers = { "X-Api-Key" = "secret words", "pRoXy-aUtHoRiZaTiOn" = "Bearer backupcredential", Accept = "application/json" } }]
[[ant]]
name = "dev-a"
workdir = "."
fallback = ["backup"]
"#;
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let loaded = crate::config::parse(text, &dir.join("config.toml"), dir).unwrap();
        let ant = loaded.ants.into_iter().find(|ant| ant.name.as_str() == "dev-a").unwrap();
        let config = ant.into_config("nats://localhost:4222", &loaded.harnesses).unwrap();
        let redact = redactor(true, &config.harness);
        assert_eq!(redact.redact("opaque41029 and secret words"), "[redacted] and [redacted]");
        assert_eq!(redact.redact("Bearer primarycredential and Bearer backupcredential"), "[redacted] and [redacted]");
        assert_eq!(redact.redact("primarycredential and backupcredential"), "[redacted] and [redacted]");
        assert_eq!(redact.redact("application/json"), "application/json");
    }
}
