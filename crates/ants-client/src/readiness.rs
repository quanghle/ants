//! Public worker settings and ability to take work at the time a client reads a heartbeat.

use ants_proto::ColonyEntry;
use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::teams::is_live;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Settings<'a> {
    pub harness: &'a str,
    pub model: Option<&'a str>,
    pub reasoning_effort: Option<&'a str>,
}

#[derive(Debug, Serialize)]
pub struct Readiness<'a> {
    pub effective: Settings<'a>,
    pub requested: Option<Settings<'a>>,
    pub drain_started_at: Option<DateTime<Utc>>,
    pub drain_seconds: Option<u64>,
    pub drain_deadline: Option<DateTime<Utc>>,
    pub accepting: Option<bool>,
    pub next_action: &'static str,
}

impl<'a> Readiness<'a> {
    pub fn of(e: &'a ColonyEntry, now: DateTime<Utc>) -> Self {
        let primary = Settings {
            harness: &e.harness,
            model: e.model.as_ref().and_then(|m| m.model.as_deref()),
            reasoning_effort: e.model.as_ref().and_then(|m| m.reasoning_effort.as_deref()),
        };
        let effective = e.fallback.as_ref().map_or(primary, |f| {
            let (harness, model) = f.name.split_once(':').map_or((f.name.as_str(), None), |(h, m)| (h, Some(m)));
            Settings { harness, model, reasoning_effort: None }
        });
        let live = is_live(e, now);
        let drain = e.unserved.as_ref().and_then(|status| status.reload.as_ref().map(|reload| (status, reload)));
        let drain_started_at = drain.map(|(status, _)| status.since);
        let drain_deadline = drain.and_then(|(status, reload)| reload.requested.as_ref().map(|_| status.retry_at));
        let requested = if let Some((_, reload)) = drain {
            reload.requested.as_ref().map(|r| Settings {
                harness: &r.harness,
                model: r.model.as_deref(),
                reasoning_effort: r.reasoning_effort.as_deref(),
            })
        } else if e.accepting.is_some() {
            Some(primary)
        } else {
            None
        };
        let (mut accepting, mut next_action) = if let Some((status, reload)) = drain {
            let action = match &reload.requested {
                None => "Wait for removal",
                Some(_) if now >= status.retry_at => "Reload overdue. Inspect daemon logs before retrying",
                Some(_) => "Wait for reload",
            };
            (Some(false), action)
        } else if e.unserved.is_some() {
            (Some(false), "Check the serving error and retry time")
        } else if e.accepting == Some(true) {
            (Some(true), "No action needed")
        } else if e.paused.is_some() {
            (Some(false), "Check the pause before resuming")
        } else if e.fallback.is_none() && e.signed_out.is_some() {
            (Some(false), "Sign in to the harness")
        } else if e.fallback.is_none() && e.failing.is_some() {
            (Some(false), "Check the harness startup error")
        } else if e.fallback.is_none() && e.limited.is_some() {
            (Some(false), "Wait for the provider limit to clear")
        } else {
            (e.accepting, "Check daemon status and logs")
        };
        if !live {
            accepting = None;
            next_action = "Check the daemon and bus connection";
        }
        let drain_seconds = drain_started_at.map(|start| {
            let end = if live { now } else { e.heartbeat_at };
            (end - start).to_std().unwrap_or_default().as_secs()
        });
        Self { effective, requested, drain_started_at, drain_seconds, drain_deadline, accepting, next_action }
    }

    /// Whether a worker needs an operator's look: it is not known to accept work, a drain is under way, or the settings
    /// requested differ from the effective ones.
    pub fn needs_attention(&self) -> bool {
        self.accepting != Some(true)
            || self.drain_started_at.is_some()
            || self.requested.is_some_and(|requested| requested != self.effective)
    }
}
