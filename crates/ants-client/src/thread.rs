//! Thread helpers shared by clients and terminal views.
use chrono::{DateTime, Utc};
use std::time::Duration;
/// The time threads last active then or before count as archived.
pub fn idle_before(auto_archive: Option<Duration>, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    now.checked_sub_signed(chrono::TimeDelta::from_std(auto_archive?).ok()?)
}
