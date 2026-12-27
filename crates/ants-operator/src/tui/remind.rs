//! Native chat remind adapter.
use super::exec::{Ctx, Done};
use crate::threads::remind;
use anyhow::Result;
use chrono::Utc;

/// The human's reminders as `ants remind list` prints them, for the pager.
pub async fn listed(ctx: &Ctx) -> Result<Done> {
    let (reminders, titles) = remind::read(ctx.meta()?).await?;
    if reminders.remind.is_empty() {
        return Ok(Done { line: "no reminders".to_owned(), ..Done::default() });
    }
    let now = Utc::now();
    let due = reminders.remind.values().filter(|r| r.due <= now).count();
    let line = match reminders.remind.len() {
        1 => format!("1 reminder, {due} due: the pager lists it"),
        n => format!("{n} reminders, {due} due: the pager lists them"),
    };
    Ok(Done { line, page: Some(remind::table(&reminders, &titles, now)), ..Done::default() })
}

#[cfg(test)]
mod tests;
