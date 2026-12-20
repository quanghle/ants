//! Stable HTTP errors and their typed operation refusals.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// All stable RFC 9457 error codes. A 5xx or timeout is never an absence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidRequest,
    InvalidCursor,
    Unauthenticated,
    BadSignature,
    ClockSkew,
    Replayed,
    Expired,
    Revoked,
    Forbidden,
    CapabilityMissing,
    NotYours,
    NotFound,
    Conflict,
    IdempotencyConflict,
    Fenced,
    Refused,
    Gone,
    PayloadTooLarge,
    Invalid,
    VersionMismatch,
    RateLimited,
    Unavailable,
}

impl ErrorCode {
    pub const ALL: &[Self] = &[
        Self::InvalidRequest,
        Self::InvalidCursor,
        Self::Unauthenticated,
        Self::BadSignature,
        Self::ClockSkew,
        Self::Replayed,
        Self::Expired,
        Self::Revoked,
        Self::Forbidden,
        Self::CapabilityMissing,
        Self::NotYours,
        Self::NotFound,
        Self::Conflict,
        Self::IdempotencyConflict,
        Self::Fenced,
        Self::Refused,
        Self::Gone,
        Self::PayloadTooLarge,
        Self::Invalid,
        Self::VersionMismatch,
        Self::RateLimited,
        Self::Unavailable,
    ];

    pub const fn status(self) -> u16 {
        match self {
            Self::InvalidRequest | Self::InvalidCursor => 400,
            Self::Unauthenticated
            | Self::BadSignature
            | Self::ClockSkew
            | Self::Replayed
            | Self::Expired
            | Self::Revoked => 401,
            Self::Forbidden | Self::CapabilityMissing | Self::NotYours => 403,
            Self::NotFound => 404,
            Self::Conflict | Self::IdempotencyConflict | Self::Fenced | Self::Refused => 409,
            Self::Gone => 410,
            Self::PayloadTooLarge => 413,
            Self::Invalid => 422,
            Self::VersionMismatch => 426,
            Self::RateLimited => 429,
            Self::Unavailable => 503,
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::InvalidCursor => "invalid_cursor",
            Self::Unauthenticated => "unauthenticated",
            Self::BadSignature => "bad_signature",
            Self::ClockSkew => "clock_skew",
            Self::Replayed => "replayed",
            Self::Expired => "expired",
            Self::Revoked => "revoked",
            Self::Forbidden => "forbidden",
            Self::CapabilityMissing => "capability_missing",
            Self::NotYours => "not_yours",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::IdempotencyConflict => "idempotency_conflict",
            Self::Fenced => "fenced",
            Self::Refused => "refused",
            Self::Gone => "gone",
            Self::PayloadTooLarge => "payload_too_large",
            Self::Invalid => "invalid",
            Self::VersionMismatch => "version_mismatch",
            Self::RateLimited => "rate_limited",
            Self::Unavailable => "unavailable",
        }
    }

    pub const fn retry(self) -> bool {
        matches!(self, Self::RateLimited | Self::Unavailable)
    }
}

/// The operation's own refusal; generic trails remain explicit until their own types are typed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Refusal {
    Task { reason: crate::TaskRefusal },
    Channel { reason: crate::Refusal },
    Team { reason: crate::TeamRefusal },
    Trail { reason: String },
}

/// RFC 9457 problem, with a stable machine-readable `code`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Problem {
    pub r#type: String,
    pub status: u16,
    pub title: String,
    pub code: ErrorCode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<Refusal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_time: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pruned_before: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_protocol: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix: Option<String>,
}

impl Problem {
    pub fn new(code: ErrorCode) -> Self {
        Self {
            r#type: "about:blank".into(),
            status: code.status(),
            title: code.name().into(),
            code,
            detail: None,
            refusal: None,
            server_time: None,
            pruned_before: None,
            protocol: None,
            min_protocol: None,
            fix: None,
        }
    }

    /// Protocol mismatch always names the action that repairs this side of the pair.
    pub fn version(client: u32, server: u32, min: u32) -> Self {
        let mut problem = Self::new(ErrorCode::VersionMismatch);
        problem.protocol = Some(server);
        problem.min_protocol = Some(min);
        problem.fix = Some(
            if client < min { "ants update (or reload the page)" } else { "ants-server update (hub first)" }.into(),
        );
        problem
    }
}
