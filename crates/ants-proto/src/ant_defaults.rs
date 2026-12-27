//! The ant's command-line and config defaults shared by clients and the daemon.

use std::time::Duration;

pub const MAX_HARNESSES: usize = 4;
pub const IDLE_TIMEOUT: Duration = Duration::from_mins(10);
pub const APPROVAL_TIMEOUT: Duration = Duration::from_mins(5);
pub const PROMPT_TIMEOUT: Duration = Duration::from_mins(30);
pub const MAX_TOOL_CALLS: usize = 300;
pub const STALL_REPORT: Duration = Duration::from_mins(10);
pub const STALL_CANCEL: Duration = Duration::from_mins(20);
pub const SPEND_WARN_PERCENT: u8 = 80;
