//! Durable lead-digest work and delivery receipts exchanged over task-admin.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::BoardPrefix;
use crate::UserId;

/// The keeper's public projection of a missing first approval, without forge credentials or private evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ReviewBlocker {
    pub task: super::TaskId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub episode: Option<String>,
    pub pull_request: String,
    pub head: Option<String>,
    pub verified_nanos: u64,
    pub status: ReviewBlockerStatus,
    pub cause_code: String,
    pub cause: String,
    pub next_safe_action: String,
}

/// The last published digest for a missing-review episode; elapsed time is deliberately absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ReviewBlockerDigest {
    pub id: String,
    pub change: String,
}

/// A missing-review episode as a reader may show it. Held and unknown are outside blocker counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReviewBlockerStatus {
    Gap,
    Unknown,
    Held,
    Resolved,
}

/// The strict threshold, in verified nanoseconds, for a prolonged missing first approval.
pub const REVIEW_BLOCKER_AFTER_NS: u64 = 600_000_000_000;

/// The number of routes represented in one digest. Overflow routes remain eligible for the next batch.
pub const MAX_BLOCKER_BATCH_ITEMS: usize = 20;

/// An episode as routed to one lead at one tier of a board's current lead chain.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BlockerReceiptKey {
    pub board: BoardPrefix,
    pub recipient: UserId,
    pub tier: usize,
    pub incident_id: String,
    pub episode_id: String,
}

impl BlockerReceiptKey {
    /// Maximum UTF-8 byte length of either route ID accepted by the keeper.
    pub const MAX_ROUTE_ID_BYTES: usize = 256;

    /// Route a canonical wait-cycle incident without changing its evidence or episode ID.
    pub fn for_wait_cycle(
        board: BoardPrefix,
        recipient: UserId,
        tier: usize,
        canonical_incident_id: &str,
        episode_id: String,
    ) -> Self {
        let incident_id = if canonical_incident_id.len() <= Self::MAX_ROUTE_ID_BYTES {
            canonical_incident_id.to_owned()
        } else {
            let digest = data_encoding::HEXLOWER.encode(&Sha256::digest(canonical_incident_id.as_bytes()));
            format!("wait_cycle_sha256:{digest}")
        };
        Self { board, recipient, tier, incident_id, episode_id }
    }

    /// Route a missing first approval without changing the incident across causes or heads.
    pub fn for_missing_review(
        board: BoardPrefix,
        recipient: UserId,
        tier: usize,
        task: &super::TaskId,
        episode: String,
    ) -> Self {
        Self { board, recipient, tier, incident_id: format!("missing_review:{task}"), episode_id: episode }
    }
}

/// The receipt for a route represented in a successfully handled lead digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BlockerReceipt {
    pub key: BlockerReceiptKey,
    pub first_alerted_at: DateTime<Utc>,
    pub batch_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_digest: Option<ReviewBlockerDigest>,
    /// When this receipt last changed its published missing-review wake ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_digest_at: Option<DateTime<Utc>>,
}

/// A represented route and its bounded, redacted line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BlockerBatchItem {
    pub key: BlockerReceiptKey,
    pub line: String,
}

impl BlockerBatchItem {
    /// Maximum UTF-8 byte length of one rendered digest line.
    pub const MAX_LINE_BYTES: usize = 1024;
}

/// The routes proposed for a digest in prompt order. All delivery identity and state come from the keeper.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BlockerBatchDraft {
    pub items: Vec<BlockerBatchItem>,
    pub overflow_count: u32,
}

/// The durable stage of a digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "stage", rename_all = "snake_case")]
pub enum BlockerBatchState {
    Prepared,
    Dispatched { message_id: Uuid, dispatched_at: DateTime<Utc> },
    Accepted { owner_message_id: Uuid, accepted_at: DateTime<Utc> },
}

/// The one digest the keeper is preparing, dispatching or waiting to settle for this recipient.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PendingBlockerBatch {
    pub batch_id: String,
    pub created_at: DateTime<Utc>,
    pub state: BlockerBatchState,
    pub items: Vec<BlockerBatchItem>,
    pub overflow_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces: Option<String>,
}

/// A recipient's delivery state as viewed through the current board-lead scope.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BlockerLedger {
    /// Advances on each preparation, including replacements. Fences a stale prepare after an empty ledger recurs.
    pub generation: u64,
    pub receipts: Vec<BlockerReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_batch: Option<PendingBlockerBatch>,
}
