//! Tool requests and inbox decisions shared by assistant consent and the CLI: only the latest assistant decision
//! stands, and a requester's escalation chain can settle it.

use std::collections::HashMap;

use ants_proto::{
    Act, ApprovalDecision, ApprovalRequest, CHAINS_BUCKET, COLONY_BUCKET, ColonyEntry, Envelope, UserId, Uuid, Verdict,
    subject,
};
use anyhow::{Context as _, Result};
use async_nats::jetstream;
use async_nats::jetstream::stream::{LastRawMessageErrorKind, Stream};
use chrono::{DateTime, Utc};

use crate::bus::relayed::{self, GuardedKv as _, Read};
use crate::records::chains;

/// A decision an ant of the requester's escalate_to sent to its inbox.
#[derive(Debug, Clone)]
pub struct AntDecision {
    by: UserId,
    decision: ApprovalDecision,
    sent_at: DateTime<Utc>,
}

impl AntDecision {
    /// The decision as `request`'s ant takes it, if it came in time: a verdict not offered counts as a rejection.
    pub fn on(&self, request: &ApprovalRequest) -> Option<(UserId, ApprovalDecision)> {
        if self.sent_at >= request.expires_at {
            return None;
        }
        let decision =
            ApprovalDecision { decided_at: self.decision.decided_at, ..request.decide(self.decision.verdict) };
        Some((self.by.clone(), decision))
    }
}

/// An assistant's decision for its human, held until the human consents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldAct {
    pub human: UserId,
    pub assistant: UserId,
    pub verdict: Verdict,
    pub sent_at: DateTime<Utc>,
}

impl HeldAct {
    /// The act as the human answers it.
    pub fn act(&self, request: &ApprovalRequest) -> Act {
        Act::Decision { ant: request.ant.clone(), request_id: request.id, verdict: self.verdict }
    }
}

/// Decisions in an ant's inbox on its requests, by request id.
#[derive(Debug, Default)]
pub struct InboxDecisions {
    /// The first of an ant of its escalate_to on each.
    pub chain: HashMap<Uuid, AntDecision>,
    /// The latest of each assistant for its human on each.
    pub held: HashMap<Uuid, Vec<HeldAct>>,
}

/// The escalate_to of `ant`: its colony entry's, else the chain kept in `ants_chains`, else none.
pub async fn chain_of(js: &jetstream::Context, ant: &UserId) -> Result<Vec<UserId>> {
    if let Ok(kv) = js.get_key_value(COLONY_BUCKET).await
        && let Some(value) =
            kv.guarded_get(ant.as_str()).await.with_context(|| format!("reading {ant} in the colony"))?
    {
        match serde_json::from_slice::<ColonyEntry>(&value).map_err(anyhow::Error::from).and_then(|entry| {
            entry.check_key(ant.as_str())?;
            Ok(entry)
        }) {
            Ok(entry) => return Ok(entry.escalate_to),
            Err(e) => tracing::warn!(%ant, error = %e, "skipping a colony entry"),
        }
    }
    match js.get_key_value(CHAINS_BUCKET).await {
        Ok(kv) => Ok(chains::read(&kv, ant).await?.unwrap_or_default()),
        Err(_) => Ok(Vec::new()),
    }
}

/// The decisions on `ant`'s requests, from inbox sequence `from` up to `until` (excluded), as far as the stream holds.
pub async fn ant_decisions(
    stream: &Stream,
    ant: &UserId,
    chain: &[UserId],
    from: u64,
    until: Option<u64>,
) -> Result<InboxDecisions> {
    let mut found = InboxDecisions::default();
    let inbox = subject::inbox_of(ant);
    let mut next = from;
    while until.is_none_or(|until| next < until) {
        let msg = match stream.get_first_raw_message_by_subject(&inbox, next).await {
            Ok(msg) => msg,
            Err(e) if e.kind() == LastRawMessageErrorKind::NoMessageFound => break,
            Err(e) => return Err(e).with_context(|| format!("reading the inbox of {ant}")),
        };
        next = msg.sequence + 1;
        if until.is_some_and(|until| msg.sequence >= until) {
            break;
        }
        if relayed::stored_relayed(Some(&msg.headers), &msg.payload, Read::Consumer) {
            continue;
        }
        let Ok(envelope) = serde_json::from_slice::<Envelope>(&msg.payload) else { continue };
        let Some(decision) = &envelope.approval else { continue };
        let ours = &envelope.to == ant && &decision.ant == ant && envelope.check_subject(&msg.subject).is_ok();
        if !ours {
            continue;
        }
        if let Some(human) = &envelope.on_behalf_of {
            let held = found.held.entry(decision.request_id).or_default();
            held.retain(|h| !(h.human == *human && h.assistant == envelope.from));
            let (human, assistant) = (human.clone(), envelope.from.clone());
            held.push(HeldAct { human, assistant, verdict: decision.verdict, sent_at: envelope.sent_at });
        } else if envelope.is_from_chain(chain) {
            found.chain.entry(decision.request_id).or_insert_with(|| AntDecision {
                by: envelope.from.clone(),
                decision: (**decision).clone(),
                sent_at: envelope.sent_at,
            });
        }
    }
    Ok(found)
}

/// Requests, oldest first, with their stream sequence. A cancelled copy updates its earlier request.
pub async fn requests(stream: &Stream) -> Result<Vec<(u64, ApprovalRequest)>> {
    let mut requests = Vec::new();
    let mut from = 1;
    loop {
        let msg = match stream.get_first_raw_message_by_subject(subject::ALL_APPROVAL_REQUESTS, from).await {
            Ok(msg) => msg,
            Err(e) if e.kind() == LastRawMessageErrorKind::NoMessageFound => return Ok(requests),
            Err(e) => return Err(e).context("reading tool requests"),
        };
        from = msg.sequence + 1;
        if relayed::stored_relayed(Some(&msg.headers), &msg.payload, Read::Consumer) {
            tracing::warn!(seq = msg.sequence, "skipping a tool request a stream relayed");
            continue;
        }
        match serde_json::from_slice::<ApprovalRequest>(&msg.payload) {
            Ok(request) => match request.check_subject(&msg.subject) {
                Ok(()) if request.cancelled_at.is_some() => {
                    let same = |(_, r): &&mut (u64, ApprovalRequest)| r.ant == request.ant && r.id == request.id;
                    match requests.iter_mut().rev().find(same) {
                        Some((_, earlier)) => earlier.cancelled_at = request.cancelled_at,
                        None => tracing::debug!(seq = msg.sequence, "skipping the cancellation of a request not kept"),
                    }
                }
                Ok(()) => requests.push((msg.sequence, request)),
                Err(e) => tracing::warn!(seq = msg.sequence, error = %e, "skipping a request for another ant"),
            },
            Err(e) => tracing::warn!(seq = msg.sequence, error = %e, "skipping unreadable tool request"),
        }
    }
}

/// The first stored human decision and the sequence of the last message on its subject (0 for none).
pub async fn decisions(stream: &Stream, request: &ApprovalRequest) -> Result<(Option<ApprovalDecision>, u64)> {
    let mut last = 0;
    loop {
        let msg = match stream.get_first_raw_message_by_subject(&request.decision_subject(), last + 1).await {
            Ok(msg) => msg,
            Err(e) if e.kind() == LastRawMessageErrorKind::NoMessageFound => return Ok((None, last)),
            Err(e) => return Err(e).with_context(|| format!("reading the decision on request {}", request.id)),
        };
        last = msg.sequence;
        match serde_json::from_slice::<ApprovalDecision>(&msg.payload) {
            Ok(_) if relayed::stored_relayed(Some(&msg.headers), &msg.payload, Read::Consumer) => {
                tracing::warn!(seq = msg.sequence, "ignoring a decision a stream relayed");
            }
            Ok(d) if d.request_id == request.id && d.ant == request.ant => return Ok((Some(d), last)),
            _ => tracing::warn!(seq = msg.sequence, "ignoring a malformed decision"),
        }
    }
}
