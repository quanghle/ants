//! The dead letters the hub's stream holds, as `ants dead` lists, shows, replays and drops them.

use std::pin::pin;

use ants_proto::{DeadLetter, Envelope, subject};
use anyhow::{Context as _, Result, bail};
use async_nats::HeaderMap;
use async_nats::jetstream;
use async_nats::jetstream::stream::{self, RawMessageErrorKind};
use futures::{Stream, TryStreamExt as _};

use crate::bus;
use crate::bus::relayed::{self, Read};

/// The messages `stream` holds on `subject`, dead letters by their subject, oldest first: each one's stream sequence
/// with the dead letter read from it, or why it is none.
pub(super) fn letters_on<'a, I>(
    stream: &'a stream::Stream<I>,
    subject: &'a str,
    from: u64,
) -> impl Stream<Item = Result<(u64, Result<DeadLetter>)>> + 'a {
    futures::stream::try_unfold(from, move |from| async move {
        if from == 0 {
            return Ok(None);
        }
        match stream.get_first_raw_message_by_subject(subject, from).await {
            Ok(msg) => {
                let dead = letter(&msg.subject, Some(&msg.headers), &msg.payload);
                Ok(Some(((msg.sequence, dead), msg.sequence.checked_add(1).unwrap_or(0))))
            }
            Err(e) if e.kind() == RawMessageErrorKind::NoMessageFound => Ok(None),
            Err(e) => Err(e).context("reading dead letters"),
        }
    })
}

/// Every dead letter in the stream, oldest first, with its stream sequence. Needs the human's credentials.
pub async fn list<I>(stream: &stream::Stream<I>) -> Result<Vec<(u64, DeadLetter)>> {
    let mut letters = Vec::new();
    let mut stored = pin!(letters_on(stream, subject::DEAD_ALL, 1));
    while let Some((seq, letter)) = stored.try_next().await? {
        match letter {
            Ok(dead) => letters.push((seq, dead)),
            Err(e) => tracing::warn!(seq, error = format!("{e:#}"), "skipping unreadable dead letter"),
        }
    }
    Ok(letters)
}

/// A page of valid dead letters on `subject`, oldest first; `None` when no more valid letters follow.
pub async fn page<I>(
    stream: &stream::Stream<I>,
    subject: &str,
    from: u64,
    limit: usize,
) -> Result<(Vec<(u64, DeadLetter)>, Option<u64>)> {
    let mut stored = pin!(letters_on(stream, subject, from));
    let mut letters = Vec::new();
    while let Some((seq, letter)) = stored.try_next().await? {
        match letter {
            Ok(dead) => {
                if letters.len() == limit {
                    let cursor = letters.last().map(|(seq, _)| *seq);
                    return Ok((letters, cursor));
                }
                letters.push((seq, dead));
            }
            Err(e) => tracing::warn!(seq, error = format!("{e:#}"), "skipping unreadable dead letter"),
        }
    }
    Ok((letters, None))
}

#[derive(Debug)]
struct NotDead;

impl std::fmt::Display for NotDead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("message is not a dead letter")
    }
}

impl std::error::Error for NotDead {}

#[derive(Debug)]
struct NotReplayable;

impl std::fmt::Display for NotReplayable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("dead letter cannot be replayed")
    }
}

impl std::error::Error for NotReplayable {}

/// Whether a sequence is absent or is a message that is not a dead letter, rather than a store failure.
pub fn missing(error: &anyhow::Error) -> bool {
    error.is::<NotDead>()
        || error
            .downcast_ref::<stream::RawMessageError>()
            .is_some_and(|error| error.kind() == RawMessageErrorKind::NoMessageFound)
}

/// Whether the dead letter cannot be replayed, rather than the store failing.
pub fn refused(error: &anyhow::Error) -> bool {
    error.is::<NotReplayable>()
}

/// The dead letter at stream sequence `seq`.
pub async fn get<I>(stream: &stream::Stream<I>, seq: u64) -> Result<DeadLetter> {
    let msg = stream.get_raw_message(seq).await.with_context(|| format!("reading message {seq}"))?;
    if ants_proto::subject::parse_dead(&msg.subject).is_none() {
        return Err(NotDead).with_context(|| format!("message {seq} is on {}, not a dead letter", msg.subject));
    }
    letter(&msg.subject, Some(&msg.headers), &msg.payload).with_context(|| format!("dead letter {seq}"))
}

/// The dead letter stored on `subject` with `headers`, as a consumer or a message get reads it. Credentials pin the
/// ant of a dead letter subject, so one naming another ant, or one a stream relayed there, is forged.
pub(super) fn letter(subject: &str, headers: Option<&HeaderMap>, payload: &[u8]) -> Result<DeadLetter> {
    if relayed::stored_relayed(headers, payload, Read::Consumer) {
        bail!("a message a stream relayed onto {subject}, not a dead letter");
    }
    let dead: DeadLetter = serde_json::from_slice(payload)?;
    if dead.subject() != subject {
        return Err(NotDead).with_context(|| format!("dead letter of {} arrived on {subject}", dead.ant));
    }
    Ok(dead)
}

/// Send the message of dead letter `seq` to its inbox again, as it was, then remove the dead letter. The human's
/// credentials may send under any sender, so only a message to the ant that buried it is replayed: an ant
/// cannot have the human deliver a message of its own making to another ant.
pub async fn replay(js: &jetstream::Context, stream: &stream::Stream, seq: u64) -> Result<Envelope> {
    let dead = get(stream, seq).await?;
    let Some(envelope) = dead.envelope else {
        return Err(NotReplayable).with_context(|| {
            format!("dead letter {seq} holds no envelope to replay; `ants dead drop {seq}` removes it")
        });
    };
    if envelope.to != dead.ant {
        return Err(NotReplayable).with_context(|| {
            format!(
                "dead letter {seq} of {} holds a message to {}; `ants dead drop {seq}` removes it",
                dead.ant, envelope.to
            )
        });
    }
    // The message id makes a second replay after a crash before the removal store nothing.
    bus::publish_json(js, envelope.subject(), &envelope, Some(&format!("replay-{seq}"))).await?;
    stream.delete_message(seq).await.with_context(|| format!("removing dead letter {seq}"))?;
    Ok(envelope)
}

/// Remove dead letter `seq` without replaying it.
pub async fn discard(stream: &stream::Stream, seq: u64) -> Result<DeadLetter> {
    let dead = get(stream, seq).await?;
    stream.delete_message(seq).await.with_context(|| format!("removing dead letter {seq}"))?;
    Ok(dead)
}
