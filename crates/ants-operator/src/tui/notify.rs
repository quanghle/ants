//! Native chat notify adapter.
use super::exec::{Ctx, Done};
use crate::people::quiet;
use ants_proto::NotifyPrefs;
pub use ants_tui::notify::Job;
use anyhow::Result;

pub(super) trait Run {
    fn run(self, ctx: &Ctx) -> impl Future<Output = Result<Done>>;
}
impl Run for Job {
    async fn run(self, ctx: &Ctx) -> Result<Done> {
        let me = &ctx.me.id;
        match self {
            Self::Snooze(hold) => Ok(Done::line(quiet::snoozed(&ctx.js, me, hold).await?)),
            Self::Resume => Ok(Done::line(quiet::resumed(&ctx.js, me).await?)),
            Self::Status => status(ctx).await,
        }
    }
}

/// What holds the human's push notifications back now, as `ants notify status` shows it.
async fn status(ctx: &Ctx) -> Result<Done> {
    Ok(shown(&quiet::holding(&ctx.js, &ctx.me.id).await?))
}

/// The holds `prefs` as `/notify status` shows them: the snooze on the status line, with the counts of the muted
/// threads and the channels' notify levels when the pager lists them too.
fn shown(prefs: &NotifyPrefs) -> Done {
    let lines = quiet::status_lines(prefs);
    let snooze = lines[0].clone();
    if lines.len() == 1 {
        return Done { line: snooze, ..Done::default() };
    }
    let counts = [
        (prefs.muted.len(), "muted thread", "muted threads"),
        (prefs.channels.len(), "channel's notify level", "channels' notify levels"),
    ];
    let counts = counts.into_iter().filter(|(n, ..)| *n > 0).map(|(n, one, many)| match n {
        1 => format!("1 {one}"),
        n => format!("{n} {many}"),
    });
    let line = std::iter::once(snooze).chain(counts).collect::<Vec<_>>().join(", ");
    let page = lines.iter().map(|line| format!("{line}\n")).collect();
    Done { line: format!("{line}: the pager lists them"), page: Some(page), ..Done::default() }
}

#[cfg(test)]
mod tests;
