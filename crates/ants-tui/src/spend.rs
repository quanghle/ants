//! Shared spend row for a thread.
use ants_proto::api::Spent;
use ants_proto::{ThreadId, UserId};
use serde::Serialize;
/// What an ant spent on one thread since a human's last message on it, and in all.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ThreadReport {
    pub ant: UserId,
    pub thread: ThreadId,
    #[serde(flatten)]
    pub spent: Spent,
    /// What it spent on the thread in all, whatever humans' messages there gave it fresh allowances.
    pub total: Spent,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caps: Option<ants_proto::api::Caps>,
}
