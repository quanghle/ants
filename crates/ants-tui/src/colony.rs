//! The colony choices and selection shown by a terminal chat.

/// The colonies ants chat knows of, and the one it is connected to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Colonies {
    /// The colony connected to, if the connection came from a profile of the config file.
    pub active: Option<String>,
    /// The colonies the config file defines.
    pub names: Vec<String>,
    /// Whether the header names the active colony: with several colonies defined, or one asked for with `--colony`.
    pub shown: bool,
}

impl Colonies {
    /// The colonies with `names`, `active` the one connected to; `asked` whether `--colony` or `ANTS_COLONY` named it.
    pub fn of(names: impl IntoIterator<Item = String>, active: Option<&str>, asked: bool) -> Self {
        let names: Vec<_> = names.into_iter().collect();
        let shown = active.is_some() && (names.len() > 1 || asked);
        Self { active: active.map(str::to_owned), names, shown }
    }

    /// The header's mark of the colony: `[work] `, or nothing while the header does not name it.
    pub fn mark(&self) -> String {
        match &self.active {
            Some(active) if self.shown => format!("[{active}] "),
            _ => String::new(),
        }
    }

    /// The colonies other than the active one, where there is a choice.
    pub fn others(&self) -> impl Iterator<Item = &str> {
        let several = self.names.len() > 1;
        self.names.iter().map(String::as_str).filter(move |name| several && self.active.as_deref() != Some(name))
    }

    /// The names the config file defines, worded for a message.
    pub fn defined(&self) -> String {
        if self.names.is_empty() {
            return "the config file defines none (`ants colony add` or `ants login --colony` adds one)".to_owned();
        }
        format!("the config file defines {}", self.names.join(", "))
    }
}

#[cfg(test)]
mod tests {
    use super::Colonies;

    #[test]
    fn selection_names_a_single_colony_only_when_asked_and_lists_the_others() {
        let names = || ["home".to_owned(), "work".to_owned()];
        assert_eq!(Colonies::of(names().into_iter().take(1), Some("home"), false).mark(), "");
        assert_eq!(Colonies::of(names().into_iter().take(1), Some("home"), true).mark(), "[home] ");
        assert_eq!(Colonies::of(names(), None, true).mark(), "");
        let colonies = Colonies::of(names(), Some("home"), false);
        assert_eq!(colonies.mark(), "[home] ");
        assert_eq!(colonies.others().collect::<Vec<_>>(), ["work"]);
        assert!(Colonies::default().defined().contains("defines none"));
    }
}

use crate::text::{short, since};
use ants_client::readiness::{Readiness, Settings};
use ants_proto::{ColonyEntry, LimitKind, UserId};
use chrono::{DateTime, Utc};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Live,
    Stale,
}

impl State {
    pub fn of(entry: &ColonyEntry, now: DateTime<Utc>) -> Self {
        if ants_client::teams::is_live(entry, now) { Self::Live } else { Self::Stale }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Stale => "stale",
        }
    }
}

pub fn held(entries: &[ColonyEntry], now: DateTime<Utc>) -> Vec<String> {
    entries
        .iter()
        .flat_map(|e| {
            let inbox = unserved_line(e, now)
                .or_else(|| paused_line(e, now))
                .or_else(|| held_line(e, now))
                .or_else(|| fallback_line(e, now));
            let dispatch = (!e.dispatches())
                .then(|| format!("{}: messages only (dispatch = false); starts no board tasks.", e.ant));
            let cap = e.spend_cap.as_ref().filter(|cap| cap.until > now).map(|cap| {
                format!(
                    "{}: held for the daily spend cap for {}; it renews at 00:00 UTC, even with a fallback.",
                    e.ant,
                    short(since(cap.since, now))
                )
            });
            [inbox, dispatch, cap].into_iter().flatten()
        })
        .collect()
}

/// The oldest silent prompt of each ant, and how to stop it; an ant's inbox is not held by it.
pub fn silent(entries: &[ColonyEntry], now: DateTime<Utc>) -> Vec<String> {
    entries
        .iter()
        .filter_map(|entry| {
            entry.silent.as_ref().map(|silent| ants_client::readiness::silent_prompt(&entry.ant, silent, now))
        })
        .collect()
}

fn unserved_line(e: &ColonyEntry, now: DateTime<Utc>) -> Option<String> {
    let unserved = e.unserved.as_ref()?;
    if unserved.reload.is_some() {
        return Some(format!("{}: inbox draining on {}, messages wait queued.", e.ant, e.machine));
    }
    let retry = match (unserved.retry_at - now).to_std() {
        Ok(wait) if !wait.is_zero() => format!("tried again in {}", short(wait)),
        _ => "tried again now".to_owned(),
    };
    Some(format!(
        "{}: not served on {} for {} ({}); messages to {} wait queued, {retry}.",
        e.ant,
        e.machine,
        short(since(unserved.since, now)),
        unserved.error,
        e.ant
    ))
}

fn paused_line(e: &ColonyEntry, now: DateTime<Utc>) -> Option<String> {
    let paused = e.paused.as_ref()?;
    let by = paused.by.as_ref().map_or_else(|| " by its config".to_owned(), |by| format!(" by {by}"));
    Some(format!(
        "{}: paused for {}{by}; it takes no new prompt and messages to {} wait queued. Run `ants ant resume {}`.",
        e.ant,
        short(since(paused.since, now)),
        e.ant,
        e.ant
    ))
}

fn held_line(e: &ColonyEntry, now: DateTime<Utc>) -> Option<String> {
    signed_out_line(e, now).or_else(|| failing_line(e, now)).or_else(|| limited_line(e, now))
}

/// What becomes of the messages to the ant of `e` meanwhile: `wait`, unless a fallback answers them.
fn meanwhile(e: &ColonyEntry, now: DateTime<Utc>, wait: String) -> String {
    match &e.fallback {
        Some(fallback) => {
            format!(
                "fallback {} answers messages to {} (for {})",
                fallback.name,
                e.ant,
                short(since(fallback.since, now))
            )
        }
        None => wait,
    }
}

fn fallback_line(e: &ColonyEntry, now: DateTime<Utc>) -> Option<String> {
    e.fallback.as_ref()?;
    Some(format!("{}: {} until harness {} answers again.", e.ant, meanwhile(e, now, String::new()), e.harness))
}

fn failing_line(e: &ColonyEntry, now: DateTime<Utc>) -> Option<String> {
    let failing = e.failing.as_ref()?;
    let wait = format!("messages to {} wait, spending no attempts", e.ant);
    Some(format!(
        "{}: harness {} failing to start for {} ({}); {}. Run `ants-node harness check --harness {}` on {}.",
        e.ant,
        e.harness,
        short(since(failing.since, now)),
        failing.error,
        meanwhile(e, now, wait),
        e.harness,
        e.machine
    ))
}

fn limited_line(e: &ColonyEntry, now: DateTime<Utc>) -> Option<String> {
    let limited = e.limited.as_ref()?;
    let what = match limited.kind {
        LimitKind::Quota => "out of quota",
        LimitKind::RateLimit => "rate limited",
        LimitKind::OpenFiles => "out of open files on its machine",
        LimitKind::ModelUnavailable => "held for its model (not available)",
        LimitKind::DailyCap => "held for a provider daily cap",
        LimitKind::Unknown => "held back by a provider limit",
    };
    let wait = format!("messages to {} wait, spending no attempts", e.ant);
    Some(format!(
        "{}: harness {} {what} for {}; {}, until {} (in {}).",
        e.ant,
        e.harness,
        short(since(limited.since, now)),
        meanwhile(e, now, wait),
        limited.until.format("%H:%M:%SZ"),
        short(since(now, limited.until))
    ))
}

fn signed_out_line(e: &ColonyEntry, now: DateTime<Utc>) -> Option<String> {
    let out = e.signed_out.as_ref()?;
    let how = match &out.sign_in {
        Some(command) => format!("Run `{command}` on {}", e.machine),
        None => format!("Sign {} in on {}", e.harness, e.machine),
    };
    Some(format!(
        "{}: harness {} signed out for {}; {}. {how} as the user the daemon runs as.",
        e.ant,
        e.harness,
        short(since(out.since, now)),
        meanwhile(e, now, format!("messages to {} wait", e.ant)),
    ))
}

/// One line per ant whose machine is low on memory: since when, how much is available and how many harnesses run.
pub fn memory_low(entries: &[ColonyEntry], now: DateTime<Utc>) -> Vec<String> {
    entries
        .iter()
        .filter_map(|e| {
            let low = e.memory_low.as_ref()?;
            let harnesses = if low.max_harnesses == 1 { "harness runs" } else { "harnesses run" };
            Some(format!(
                "{}: memory low on {} for {} ({} available); idle harnesses stop at once and at most {} {harnesses} \
                 until it recovers.",
                e.ant,
                e.machine,
                short(since(low.since, now)),
                crate::colony::show_size(low.available),
                low.max_harnesses
            ))
        })
        .collect()
}

/// One line per ant whose sense, its provider, keeps none of its data ([`ColonyEntry::sense_unkept`]): it is served
/// without memories, tasks or brief.
pub fn sense_unkept(entries: &[ColonyEntry]) -> Vec<String> {
    entries
        .iter()
        .filter_map(|e| {
            let why = e.sense_unkept.as_deref()?;
            Some(format!(
                "{}: served on {} without memories, tasks or brief, sense keeping none of its data: {why}.",
                e.ant, e.machine
            ))
        })
        .collect()
}

/// What a colony without an entry for an ant says of it ([`unserved`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Absent {
    /// The colony lists other ants, and an escalation chain is kept for this one.
    Known,
    /// The colony lists other ants, but no escalation chain is kept for this one either: the name may be wrong.
    Unknown,
    /// The colony lists no ant at all: no daemon beats, or the hub's memory store, full, refuses every heartbeat.
    Empty,
}

/// A note for a colony listing no ant at all ([`Absent::Empty`]).
pub const EMPTY_COLONY: &str = "no daemon beats, or the hub's JetStream memory store is full and refuses their \
                                heartbeats (`ants doctor` shows its usage)";

/// Why no daemon serves `ant` now, given its colony entry, or None when one does: no entry (with no escalation chain
/// kept for it either, the name may be wrong; with no ant in the colony at all, the store may be full: `absent`), a
/// stale entry, a daemon that cannot serve it, a pause, or a harness signed out or held back by a provider limit with no
/// fallback answering for it.
pub fn unserved(ant: &UserId, entry: Option<&ColonyEntry>, absent: Absent, now: DateTime<Utc>) -> Option<String> {
    let Some(entry) = entry else {
        return Some(match absent {
            Absent::Known => format!("{ant} is not in the colony: no daemon serves {ant} now"),
            Absent::Unknown => format!(
                "{ant} is not in the colony: no daemon serves {ant} now (`ants colony` lists the ants served: check the \
                 name)"
            ),
            Absent::Empty => format!("{ant} is not in the colony, which lists no ant: {EMPTY_COLONY}"),
        });
    };
    if State::of(entry, now) == State::Stale {
        return Some(format!(
            "{ant} is stale in the colony: the daemon on {} last beat {} ago and may not serve {ant} now",
            entry.machine,
            short(since(entry.heartbeat_at, now))
        ));
    }
    if let Some(line) = unserved_line(entry, now).or_else(|| paused_line(entry, now)) {
        return Some(line);
    }
    if entry.fallback.is_some() {
        return None;
    }
    held_line(entry, now)
}

pub fn worker(e: &ColonyEntry, now: DateTime<Utc>) -> String {
    let report = Readiness::of(e, now);
    let settings = |s: Settings<'_>| {
        let model = s.model.unwrap_or("default");
        let effort = s.reasoning_effort.unwrap_or("default");
        ants_proto::one_line(&format!("{} {model} (effort {effort})", s.harness), 240)
    };
    let requested = report.requested.map_or_else(|| "unavailable".to_owned(), settings);
    let accepting = match report.accepting {
        Some(true) => "yes",
        Some(false) => "no",
        None => "unknown",
    };
    let drain = match (report.drain_started_at, report.drain_seconds, report.drain_deadline) {
        (Some(start), Some(seconds), Some(deadline)) => {
            format!(", draining since {start} ({seconds}s), deadline {deadline}")
        }
        (Some(start), Some(seconds), None) => format!(", draining since {start} ({seconds}s)"),
        _ => String::new(),
    };
    format!(
        "effective {}, requested {requested}{drain}, handling {}, accepting {accepting}. {}",
        settings(report.effective),
        e.handling,
        report.next_action
    )
}

fn show_size(bytes: u64) -> String {
    let units = ["B", "KB", "MB", "GB", "TB"];
    let at = (0..units.len()).rev().find(|i| bytes >> (10 * i) > 0).unwrap_or(0);
    if at == 0 {
        return format!("{bytes} B");
    }
    let value = bytes as f64 / (1u64 << (10 * at)) as f64;
    format!("{value:.1} {}", units[at])
}
