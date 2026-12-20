//! An admin's proof ([`AdminProof`]) that a request or message came from a human device carrying the admin role, for
//! answering a person or input wait on a task the wait does not name the admin for. The proof is the device's user
//! JWT and its key's signature over the carrier's bytes, each carrier with its own context: a task request
//! ([`TASK_ADMIN_SIGNING_CONTEXT`]), a message ([`ENVELOPE_ADMIN_SIGNING_CONTEXT`]) or a channel post
//! ([`CHANNEL_POST_ADMIN_SIGNING_CONTEXT`]). A message's or post's proof reaches the task keeper, which hears no
//! message, as [`PersonAnswerEvidence`]: the fixed-size fields the signature covers, so the keeper checks the admin's
//! own signature.
//!
//! No I/O here: whether the proof's key is revoked the caller looks up in [`DEVICES_BUCKET`] first.

use chrono::{DateTime, SecondsFormat, Utc};
use data_encoding::HEXLOWER;
use nkeys::{KeyPair, KeyPairType};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

#[cfg(doc)]
use crate::{ADMIN_TAG, DEVICES_BUCKET, TaskChange, WEB_TAG};
use crate::{
    ChannelId, ChannelPost, Envelope, JwtError, ORDER_CLOCK_SKEW, Task, TaskRequest, TaskState, ThreadId, UserId,
    VerifiedUser, WaitKind, canonical_json, verified_jwt, verify_admin,
};

/// What starts the bytes an admin signs for a task request ([`TaskRequest::admin_signed`]).
pub const TASK_ADMIN_SIGNING_CONTEXT: &str = "ants-task-admin-v1";
/// What starts the bytes an admin signs for a message ([`Envelope::admin_signed`]).
pub const ENVELOPE_ADMIN_SIGNING_CONTEXT: &str = "ants-envelope-admin-v1";
/// What starts the bytes an admin signs for a channel post ([`ChannelPost::admin_signed`]).
pub const CHANNEL_POST_ADMIN_SIGNING_CONTEXT: &str = "ants-channel-post-admin-v1";

/// Proof that a request or message was signed by a human device carrying [`ADMIN_TAG`], never [`WEB_TAG`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct AdminProof {
    /// The device's user JWT, signed by the bus's account.
    pub credentials: String,
    /// The signature by the JWT's key of the carrier's signed bytes, base64url without padding.
    pub signature: String,
}

impl AdminProof {
    /// The public key (`U...`) of the credentials, as their JWT says before anything checks it: the key whose
    /// revocation record to look up before [`AdminProof::verify`]. None unless it is a user NKey, so no other text
    /// reaches a key-value subject.
    pub fn signing_key(&self) -> Option<String> {
        let (claims, _) = verified_jwt(&self.credentials).ok()?;
        KeyPair::from_public_key(&claims.sub)
            .is_ok_and(|key| key.key_pair_type() == KeyPairType::User)
            .then_some(claims.sub)
    }

    /// Check that the credentials are an admin's of the bus ([`verify_admin`]: signed by one of `accounts`, unexpired
    /// at `at`, seconds since the epoch, carrying [`ADMIN_TAG`] and not [`WEB_TAG`]), name `actor`, are not revoked as
    /// `revoked` says of their key, and signed `payload`.
    pub fn verify<'a>(
        &self,
        actor: &UserId,
        payload: &[u8],
        accounts: impl IntoIterator<Item = &'a str>,
        revoked: impl FnOnce(&str) -> bool,
        at: u64,
    ) -> Result<VerifiedUser, AdminProofError> {
        let admin = verify_admin(&self.credentials, accounts, payload, &self.signature, at)?;
        if admin.id != *actor {
            return Err(AdminProofError::NotTheActor { named: admin.id, actor: actor.clone() });
        }
        if revoked(&admin.public_key) {
            return Err(AdminProofError::Revoked(admin.public_key));
        }
        Ok(admin)
    }
}

/// Why a reader refuses an [`AdminProof`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AdminProofError {
    #[error("the admin's credentials: {0}")]
    Credentials(#[from] JwtError),
    #[error("signed by the credentials of {named}, not of {actor}")]
    NotTheActor { named: UserId, actor: UserId },
    #[error("signed by revoked credentials ({0})")]
    Revoked(String),
    #[error("sent at {0}, ahead of the time it was checked")]
    Ahead(DateTime<Utc>),
    #[error("sent on behalf of another: an assistant never answers as an admin")]
    OnBehalfOf,
    #[error("no account key vouches for an admin here")]
    NoAccounts,
    #[error("the revocation records cannot be read: {0}")]
    Unchecked(String),
    #[error("malformed evidence: {0}")]
    Malformed(&'static str),
    #[error("the answer does not end the person wait armed: {0}")]
    NotForTheWait(&'static str),
}

/// Lowercase hex SHA-256 of `bytes`.
fn sha256_hex(bytes: &[u8]) -> String {
    HEXLOWER.encode(&Sha256::digest(bytes))
}

fn rfc3339(at: &DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn seconds(at: DateTime<Utc>) -> u64 {
    u64::try_from(at.timestamp()).unwrap_or_default()
}

/// Refuse a carrier sent more than [`ORDER_CLOCK_SKEW`] after `at`, or on behalf of another.
fn check_carrier(sent_at: DateTime<Utc>, on_behalf_of: bool, at: DateTime<Utc>) -> Result<(), AdminProofError> {
    if on_behalf_of {
        return Err(AdminProofError::OnBehalfOf);
    }
    if sent_at > at + ORDER_CLOCK_SKEW {
        return Err(AdminProofError::Ahead(sent_at));
    }
    Ok(())
}

/// The lines a message's or a post's proof signs, after its context and own fields.
struct Signed<'a> {
    context: &'static str,
    id: Uuid,
    head: [&'a str; 3],
    sent_at: DateTime<Utc>,
    text_sha256: &'a str,
    meta_sha256: &'a str,
    on_behalf_of: &'a str,
}

impl Signed<'_> {
    fn bytes(&self) -> Vec<u8> {
        let id = self.id.to_string();
        let sent_at = rfc3339(&self.sent_at);
        let [a, b, c] = self.head;
        [self.context, &id, a, b, c, &sent_at, self.text_sha256, self.meta_sha256, self.on_behalf_of]
            .join("\n")
            .into_bytes()
    }
}

impl TaskRequest {
    /// What an admin's key signs for the request ([`TaskRequest::admin_proof`]): lines joined by `\n`,
    /// [`TASK_ADMIN_SIGNING_CONTEXT`], the id, the requester, `human` when it asks as one, the op as canonical JSON
    /// ([`canonical_json`]), the fence, the last record and the thread (each empty when absent), and the times it was
    /// requested and expires in RFC 3339 with nanoseconds and `Z`.
    pub fn admin_signed(&self) -> Vec<u8> {
        let op = canonical_json(&serde_json::to_value(&self.op).expect("an op serializes"));
        let number = |n: Option<u64>| n.map_or_else(String::new, |n| n.to_string());
        [
            TASK_ADMIN_SIGNING_CONTEXT,
            &self.id.to_string(),
            self.by.as_str(),
            if self.human { "human" } else { "" },
            &op,
            &number(self.fence),
            &number(self.last),
            self.thread_id.as_ref().map_or("", ThreadId::as_str),
            &rfc3339(&self.requested_at),
            &rfc3339(&self.expires_at),
        ]
        .join("\n")
        .into_bytes()
    }

    /// Check the request's [`TaskRequest::admin_proof`], if any, at `now`: asked as a human, requested no further
    /// ahead of `now` than [`ORDER_CLOCK_SKEW`], by the admin it names ([`AdminProof::verify`]). None without a proof.
    pub fn verify_admin_proof<'a>(
        &self,
        accounts: impl IntoIterator<Item = &'a str>,
        revoked: impl FnOnce(&str) -> bool,
        now: DateTime<Utc>,
    ) -> Option<Result<VerifiedUser, AdminProofError>> {
        let proof = self.admin_proof.as_ref()?;
        if !self.human {
            return Some(Err(AdminProofError::Malformed("only a human proves the admin role")));
        }
        Some(
            check_carrier(self.requested_at, false, now)
                .and_then(|()| proof.verify(&self.by, &self.admin_signed(), accounts, revoked, seconds(now))),
        )
    }
}

impl Envelope {
    /// Lowercase hex SHA-256 of the canonical JSON ([`canonical_json`]) of what the message answers and carries
    /// beside its text: `in_reply_to`, `quote`, `attachments` and `answer`.
    pub fn admin_meta_sha256(&self) -> String {
        let meta = json!({
            "in_reply_to": self.in_reply_to,
            "quote": self.quote,
            "attachments": self.attachments,
            "answer": self.answer,
        });
        sha256_hex(canonical_json(&meta).as_bytes())
    }

    /// What an admin's key signs for the message ([`Envelope::admin_proof`]): lines joined by `\n`,
    /// [`ENVELOPE_ADMIN_SIGNING_CONTEXT`], the id, the thread, the sender, the recipient, `sent_at` in RFC 3339 with
    /// nanoseconds and `Z`, the text's SHA-256 and [`Envelope::admin_meta_sha256`] in lowercase hex, and
    /// `on_behalf_of` (empty when absent).
    pub fn admin_signed(&self) -> Vec<u8> {
        Signed {
            context: ENVELOPE_ADMIN_SIGNING_CONTEXT,
            id: self.id,
            head: [self.thread_id.as_str(), self.from.as_str(), self.to.as_str()],
            sent_at: self.sent_at,
            text_sha256: &sha256_hex(self.text.as_bytes()),
            meta_sha256: &self.admin_meta_sha256(),
            on_behalf_of: self.on_behalf_of.as_ref().map_or("", UserId::as_str),
        }
        .bytes()
    }

    /// Check the message's [`Envelope::admin_proof`], if any, for the time `at` it was stored: not on behalf of
    /// another, sent no further ahead of `at` than [`ORDER_CLOCK_SKEW`], by its sender as an admin
    /// ([`AdminProof::verify`]). None without a proof.
    pub fn verify_admin_proof<'a>(
        &self,
        accounts: impl IntoIterator<Item = &'a str>,
        revoked: impl FnOnce(&str) -> bool,
        at: DateTime<Utc>,
    ) -> Option<Result<VerifiedUser, AdminProofError>> {
        let proof = self.admin_proof.as_ref()?;
        Some(
            check_carrier(self.sent_at, self.on_behalf_of.is_some(), at)
                .and_then(|()| proof.verify(&self.from, &self.admin_signed(), accounts, revoked, seconds(at))),
        )
    }
}

impl ChannelPost {
    /// Lowercase hex SHA-256 of the canonical JSON ([`canonical_json`]) of what the post answers and carries beside
    /// its text: `in_reply_to`, `quote` and `attachments`.
    pub fn admin_meta_sha256(&self) -> String {
        let meta = json!({ "in_reply_to": self.in_reply_to, "quote": self.quote, "attachments": self.attachments });
        sha256_hex(canonical_json(&meta).as_bytes())
    }

    /// What an admin's key signs for the post ([`ChannelPost::admin_proof`]): lines joined by `\n`,
    /// [`CHANNEL_POST_ADMIN_SIGNING_CONTEXT`], the id, the channel, the thread, the author, `sent_at` in RFC 3339 with
    /// nanoseconds and `Z`, the text's SHA-256 and [`ChannelPost::admin_meta_sha256`] in lowercase hex, and
    /// `on_behalf_of` (empty when absent).
    pub fn admin_signed(&self) -> Vec<u8> {
        Signed {
            context: CHANNEL_POST_ADMIN_SIGNING_CONTEXT,
            id: self.id,
            head: [self.channel.as_str(), self.thread_id.as_str(), self.from.as_str()],
            sent_at: self.sent_at,
            text_sha256: &sha256_hex(self.text.as_bytes()),
            meta_sha256: &self.admin_meta_sha256(),
            on_behalf_of: self.on_behalf_of.as_ref().map_or("", UserId::as_str),
        }
        .bytes()
    }

    /// Check the post's [`ChannelPost::admin_proof`], if any, as [`Envelope::verify_admin_proof`] does.
    pub fn verify_admin_proof<'a>(
        &self,
        accounts: impl IntoIterator<Item = &'a str>,
        revoked: impl FnOnce(&str) -> bool,
        at: DateTime<Utc>,
    ) -> Option<Result<VerifiedUser, AdminProofError>> {
        let proof = self.admin_proof.as_ref()?;
        Some(
            check_carrier(self.sent_at, self.on_behalf_of.is_some(), at)
                .and_then(|()| proof.verify(&self.from, &self.admin_signed(), accounts, revoked, seconds(at))),
        )
    }
}

/// What carried an admin's answer to a person wait, with the target its signature binds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AnswerCarrier {
    /// A message to `to`, the ant of the waiting attempt.
    Envelope { to: UserId },
    /// A post in `channel`, the channel of the attempt's thread.
    ChannelPost { channel: ChannelId },
}

/// An admin's answer to a person wait on another, as the ant's daemon forwards it to the keeper with the
/// [`TaskChange::WaitFired`] it ends ([`TaskRequest::answer_evidence`]): the fields of the message or post the admin's
/// signature covers, its text and the rest hashed, so the keeper checks that signature itself, whatever the size of
/// the message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PersonAnswerEvidence {
    pub carrier: AnswerCarrier,
    pub message_id: Uuid,
    pub thread_id: ThreadId,
    pub from: UserId,
    pub sent_at: DateTime<Utc>,
    /// Lowercase hex SHA-256 of the text.
    pub text_sha256: String,
    /// [`Envelope::admin_meta_sha256`] or [`ChannelPost::admin_meta_sha256`].
    pub meta_sha256: String,
    pub proof: AdminProof,
}

impl PersonAnswerEvidence {
    /// The evidence of `message`, if it carries a proof.
    pub fn of_envelope(message: &Envelope) -> Option<Self> {
        Some(Self {
            carrier: AnswerCarrier::Envelope { to: message.to.clone() },
            message_id: message.id,
            thread_id: message.thread_id.clone(),
            from: message.from.clone(),
            sent_at: message.sent_at,
            text_sha256: sha256_hex(message.text.as_bytes()),
            meta_sha256: message.admin_meta_sha256(),
            proof: *message.admin_proof.clone()?,
        })
    }

    /// The evidence of `post`, if it carries a proof.
    pub fn of_post(post: &ChannelPost) -> Option<Self> {
        Some(Self {
            carrier: AnswerCarrier::ChannelPost { channel: post.channel.clone() },
            message_id: post.id,
            thread_id: post.thread_id.clone(),
            from: post.from.clone(),
            sent_at: post.sent_at,
            text_sha256: sha256_hex(post.text.as_bytes()),
            meta_sha256: post.admin_meta_sha256(),
            proof: *post.admin_proof.clone()?,
        })
    }

    /// The bytes the admin signed: those of [`Envelope::admin_signed`] or [`ChannelPost::admin_signed`] of the
    /// message or post, which no assistant sent on behalf of another.
    pub fn signed_bytes(&self) -> Vec<u8> {
        let (context, head) = match &self.carrier {
            AnswerCarrier::Envelope { to } => {
                (ENVELOPE_ADMIN_SIGNING_CONTEXT, [self.thread_id.as_str(), self.from.as_str(), to.as_str()])
            }
            AnswerCarrier::ChannelPost { channel } => {
                (CHANNEL_POST_ADMIN_SIGNING_CONTEXT, [channel.as_str(), self.thread_id.as_str(), self.from.as_str()])
            }
        };
        Signed {
            context,
            id: self.message_id,
            head,
            sent_at: self.sent_at,
            text_sha256: &self.text_sha256,
            meta_sha256: &self.meta_sha256,
            on_behalf_of: "",
        }
        .bytes()
    }

    /// Check the evidence at `now`: its hashes well formed, sent no further ahead of `now` than [`ORDER_CLOCK_SKEW`],
    /// and signed by its sender as an admin whose credentials are unexpired at `now` ([`AdminProof::verify`]).
    pub fn verify<'a>(
        &self,
        accounts: impl IntoIterator<Item = &'a str>,
        revoked: impl FnOnce(&str) -> bool,
        now: DateTime<Utc>,
    ) -> Result<VerifiedUser, AdminProofError> {
        let hex = |s: &str| s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !hex(&self.text_sha256) || !hex(&self.meta_sha256) {
            return Err(AdminProofError::Malformed("a hash is not 64 lowercase hex digits"));
        }
        check_carrier(self.sent_at, false, now)?;
        self.proof.verify(&self.from, &self.signed_bytes(), accounts, revoked, seconds(now))
    }

    /// Check that the evidence answers the person wait armed at `task`'s live attempt: on the attempt's thread, sent to
    /// its ant or posted in the thread's channel, and no earlier than [`ORDER_CLOCK_SKEW`] before the wait was set, so
    /// no older answer on the thread ends a later wait.
    pub fn check_answers(&self, task: &Task) -> Result<(), AdminProofError> {
        let wrong = |why| Err(AdminProofError::NotForTheWait(why));
        let Some(attempt) = task.live_attempt() else { return wrong("the task has no live attempt") };
        let Some(wait) = task
            .wait
            .as_ref()
            .filter(|w| w.is_armed() && w.kind == WaitKind::Person && task.state == TaskState::Waiting)
        else {
            return wrong("no person wait is armed");
        };
        if self.thread_id != attempt.thread {
            return wrong("sent on another thread than the attempt's");
        }
        match &self.carrier {
            AnswerCarrier::Envelope { to } if *to != attempt.ant => {
                return wrong("sent to another than the attempt's ant");
            }
            AnswerCarrier::ChannelPost { channel } if task.thread_channel(&attempt.thread) != Some(channel) => {
                return wrong("posted in another channel than the thread's");
            }
            _ => {}
        }
        if self.sent_at < wait.set_at - ORDER_CLOCK_SKEW {
            return wrong("sent before the wait was set");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
