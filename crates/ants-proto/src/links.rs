//! Links to threads passed between users.

use crate::{ThreadId, UserId};

/// A link to a thread passed on, as the links bucket keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Passed {
    pub from: UserId,
    pub to: UserId,
    /// The thread of the message that passed it on, when read: the linked thread, or one spun off it.
    pub on: Option<ThreadId>,
}
