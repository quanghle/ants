//! Shared quiet defaults.
use std::time::Duration;
pub const MUTE_FOR: Duration = Duration::from_hours(30 * 24);
pub const MAX_HOLD: Duration = Duration::from_hours(365 * 24);

pub fn status_lines(prefs: &ants_proto::NotifyPrefs) -> Vec<String> {
    let local =
        |at: chrono::DateTime<chrono::Utc>| at.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M").to_string();
    let mut lines = vec![if let Some(until) = prefs.snoozed_until {
        format!("snoozed until {}", local(until))
    } else {
        "not snoozed".to_owned()
    }];
    for (thread, until) in &prefs.muted {
        lines.push(format!("muted thread {thread} until {}", local(*until)));
    }
    for (channel, level) in &prefs.channels {
        lines.push(format!("#{channel} notifies {level} ({})", level.describe()));
    }
    lines
}
