//! Reminders: `b` on a message in the thread view, or on a thread on home or in work, asks in the footer when to be
//! reminded of it and what to note, `1h` unless edited, as `/remind DURATION|TIME [NOTE]` sets without asking. Once
//! due, the reminder is a home item on all the human's devices, and `ants webhook serve` pushes it once
//! ([`Reminders`]); `d` on the item or `/unremind` clears it. `/reminders` shows every reminder, those not due yet
//! too, in the pager as `ants remind list` prints them (`listed`).

#[cfg(doc)]
use ants_proto::Reminders;
use ants_proto::{Reminder, ThreadId, Uuid};
use anyhow::Result;
use chrono::{DateTime, Local, LocalResult, NaiveDateTime, NaiveTime, TimeDelta, TimeZone as _, Utc};

use super::acts::Change;
use super::model::{Action, Model, Prompt};
use super::snooze;

impl Model {
    /// `b` on `thread`, or on `message` on it: ask when to be reminded of it.
    pub fn remind(&mut self, thread: ThreadId, message: Option<Uuid>) -> Option<Action> {
        self.prompt = Some(Prompt::Snooze(snooze::Prompt::remind(thread, message)));
        None
    }

    /// Remind of `thread`, or of `message` on it, as `text` (`DURATION|TIME [NOTE]`) says, from `now`.
    pub fn remind_as(
        &mut self,
        thread: ThreadId,
        message: Option<Uuid>,
        text: &str,
        now: DateTime<Utc>,
    ) -> Result<Action, String> {
        let (due, note) = crate::remind::parse(text, now)?;
        let reminder = Reminder { at: now, due, message, note, pushed: false };
        Ok(self.set_reminder(thread, Some(reminder)))
    }

    /// Remind of `thread` with `reminder`, or clear its reminder for none: here at once, not once the reminders are
    /// read back, and on all the human's devices through the action.
    pub fn set_reminder(&mut self, thread: ThreadId, reminder: Option<Reminder>) -> Action {
        match &reminder {
            Some(reminder) => self.data.cards.reminders.remind(&thread, reminder.clone()),
            None => _ = self.data.cards.reminders.clear(&thread),
        }
        let last = self.data.live.summary(&thread).map_or(0, |s| s.last_reopening);
        Action::Change(thread, Change::Remind(reminder), last)
    }
}

#[cfg(test)]
mod tests;

pub fn parse(text: &str, now: DateTime<Utc>) -> Result<(DateTime<Utc>, String), String> {
    const FORMS: &str =
        "a duration such as 90m or 1d2h from now, the next HH:MM, YYYY-MM-DDTHH:MM, or an RFC 3339 time";
    let text = text.trim();
    let (time, note) = text.split_once(char::is_whitespace).unwrap_or((text, ""));
    if time.is_empty() {
        return Err(format!("when to remind: {FORMS}"));
    }
    let at = if time.len() == 5
        && time.as_bytes()[2] == b':'
        && let Ok(time) = NaiveTime::parse_from_str(time, "%H:%M")
    {
        let today = now.with_timezone(&Local).date_naive();
        (0..=8)
            .find_map(|days| {
                let date = today.checked_add_signed(TimeDelta::days(days))?;
                instant(date.and_time(time)).filter(|at| *at > now)
            })
            .ok_or_else(|| format!("{time}: no such local time to come"))?
    } else if let Ok(at) = NaiveDateTime::parse_from_str(time, "%Y-%m-%dT%H:%M") {
        instant(at).ok_or_else(|| format!("{time}: no such local time"))?
    } else if let Ok(at) = DateTime::parse_from_rfc3339(time) {
        at.with_timezone(&Utc)
    } else {
        let duration = ants_proto::duration::parse(time).map_err(|_| format!("{time:?} is no time: {FORMS}"))?;
        TimeDelta::from_std(duration)
            .ok()
            .and_then(|duration| now.checked_add_signed(duration))
            .ok_or_else(|| format!("{time}: too long"))?
    };
    if at <= now {
        return Err(format!("{time} is past: a reminder is due later"));
    }
    Ok((at, note.trim().to_owned()))
}

fn instant(at: NaiveDateTime) -> Option<DateTime<Utc>> {
    (0..=24 * 60).find_map(|minutes| match Local.from_local_datetime(&(at + TimeDelta::minutes(minutes))) {
        LocalResult::Single(at) | LocalResult::Ambiguous(at, _) => Some(at.with_timezone(&Utc)),
        LocalResult::None => None,
    })
}
