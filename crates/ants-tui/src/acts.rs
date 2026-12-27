//! What the thread view changes and reads of the open thread besides its messages: pinning, muting, archiving,
//! snoozing on home and marking it done for the human, as `ants thread pin|mute|archive|done` do, and reading every while what the side
//! panel shows of it: those marks, and what its ants spent.

use crate::spend::ThreadReport;

use ants_proto::{ThreadDone, ThreadId, ThreadMarks};
use anyhow::Result;
use chrono::{DateTime, Utc};

pub use crate::model::Change;

/// What the side panel shows of a thread besides its messages.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct About {
    pub marks: ThreadMarks,
    /// Until when its notices are held back.
    pub muted: Option<DateTime<Utc>>,
    pub done: Option<ThreadDone>,
    /// What each ant on it spent since a human's last message there; None when that could not be read.
    pub spend: Option<Vec<ThreadReport>>,
}

/// Something done or read.
pub enum Acted {
    About(ThreadId, Result<About>),
    Changed(ThreadId, Change, Result<bool>),
}
