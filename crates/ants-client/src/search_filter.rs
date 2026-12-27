//! Shared thread search filters.
use crate::entry::{Entry, Kind};
use ants_proto::{ChannelId, UserId};

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use std::{collections::BTreeSet, time::Duration};
/// A time bound as `--since` and `--until` take it: a duration back from now, or a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum When {
    Ago(Duration),
    At(DateTime<Utc>),
}

impl When {
    /// The time this names, `now` being now; None for no bound (a duration of zero).
    pub fn at(self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            Self::Ago(ago) if ago.is_zero() => None,
            Self::Ago(ago) => chrono::Duration::from_std(ago).ok().and_then(|ago| now.checked_sub_signed(ago)),
            Self::At(at) => Some(at),
        }
    }
}

/// Parse a time bound: a duration back from now (`90m`, `2h`, `3d`, `0` for no bound), an RFC 3339 time
/// (`2026-11-14T09:30:00+09:00`), or a date or a date and time without an offset (`2026-11-14`,
/// `2026-11-14 09:30`, `2026-11-14T09:30:15`), taken in UTC as `ants thread` prints times.
pub fn parse_when(text: &str) -> Result<When, String> {
    let text = text.trim();
    if let Ok(ago) = ants_proto::duration::parse(text) {
        return Ok(When::Ago(ago));
    }
    if let Ok(at) = DateTime::parse_from_rfc3339(text) {
        return Ok(When::At(at.with_timezone(&Utc)));
    }
    for format in ["%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M"] {
        if let Ok(at) = NaiveDateTime::parse_from_str(text, format) {
            return Ok(When::At(at.and_utc()));
        }
    }
    if let Ok(day) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        return Ok(When::At(day.and_hms_opt(0, 0, 0).expect("midnight").and_utc()));
    }
    Err(format!(
        "invalid time {text:?}: a duration back from now (such as 90m, 2h or 3d, 0 for no bound), an RFC 3339 time \
         (2026-11-14T09:30:00+09:00), or a date or date and time in UTC (2026-11-14, 2026-11-14 09:30)"
    ))
}

/// What `ants thread search` keeps: messages matching every filter set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Search {
    /// Only messages this ant or human sent (a human's decision on a tool request names no sender).
    pub from: Option<UserId>,
    /// Only messages to this ant or human: inbox messages, and the decisions and dead letters of this ant.
    pub to: Option<UserId>,
    /// Only posts to this channel and the mentions telling of them.
    pub channel: Option<ChannelId>,
    /// Only messages of these kinds; every kind when empty.
    pub kinds: BTreeSet<Kind>,
    /// Only messages whose text contains this, whatever the case.
    pub grep: Option<String>,
    /// Only messages stored at or after this.
    pub since: Option<DateTime<Utc>>,
    /// Only messages stored before this.
    pub until: Option<DateTime<Utc>>,
    /// Only the latest matches, this many.
    pub limit: usize,
}

impl Search {
    /// The kinds a match may be of: those asked for, less those the other filters rule out.
    pub fn kinds(&self) -> BTreeSet<Kind> {
        let mut kinds: BTreeSet<Kind> =
            if self.kinds.is_empty() { Kind::MESSAGES.into_iter().collect() } else { self.kinds.clone() };
        if self.channel.is_some() {
            kinds.retain(|k| matches!(k, Kind::Post | Kind::Mention));
        }
        if self.to.is_some() {
            kinds.retain(|k| !matches!(k, Kind::Post | Kind::Note | Kind::Approval));
        }
        kinds
    }

    /// Whether `entry` matches every filter.
    pub fn keeps(&self, kinds: &BTreeSet<Kind>, entry: &Entry) -> bool {
        kinds.contains(&entry.kind)
            && self.from.as_ref().is_none_or(|from| entry.from.as_ref() == Some(from))
            && self.to.as_ref().is_none_or(|to| entry.to.as_ref() == Some(to))
            && self.channel.as_ref().is_none_or(|channel| entry.channel.as_ref() == Some(channel))
            && self.since.is_none_or(|since| entry.stored_at >= since)
            && self.until.is_none_or(|until| entry.stored_at < until)
            && self.grep.as_deref().is_none_or(|grep| entry.matchable() && matched(&entry.text, grep).is_some())
    }
}

fn time(at: DateTime<Utc>) -> String {
    at.format("%Y-%m-%d %H:%M:%S").to_string()
}

type Bounds = (Option<DateTime<Utc>>, Option<DateTime<Utc>>);

pub fn bounds(since: Option<When>, until: Option<When>, now: DateTime<Utc>) -> Result<Bounds, String> {
    let until = until.and_then(|until| until.at(now));
    let since = match since {
        Some(since) => since.at(now),
        None => until
            .unwrap_or(now)
            .checked_sub_signed(chrono::Duration::from_std(Duration::from_hours(24)).map_err(|e| e.to_string())?),
    };
    if let (Some(since), Some(until)) = (since, until)
        && since >= until
    {
        return Err(format!("--since {} is not before --until {}", time(since), time(until)));
    }
    Ok((since, until))
}

pub fn matched<'a>(text: &'a str, grep: &str) -> Option<&'a str> {
    let grep = grep.to_lowercase();
    text.lines().find(|line| line.to_lowercase().contains(&grep))
}
