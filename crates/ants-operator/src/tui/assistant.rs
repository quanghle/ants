//! Native chat assistant adapter.
use super::exec::{Ctx, Done};
use crate::cmd::assistant::{self, AssistantCommand};
use crate::text::Say;
use anyhow::Result;

/// Run `command` as `ants assistant` does for the human of the chat, `disable` retiring the dedicated assistant only
/// with `--retire`: its lines, or its error after them.
pub(super) async fn run(ctx: &Ctx, command: AssistantCommand) -> Result<Done> {
    let nats = ctx.reach.nats()?;
    let mut say = Say::Gather(Vec::new());
    let done = assistant::act(&nats, command, |_| Ok(false), &mut say).await;
    let lines = say.into_lines();
    match done {
        Ok(()) => Ok(said(lines, "ants assistant")),
        Err(e) if lines.is_empty() => Err(e),
        Err(e) => Err(e.context(lines.join(" · "))),
    }
}

/// What the bar shows of `lines` printed by `command`: those of `warning: ` as warnings, the others on the status line,
/// else their first there and all of them in the pager.
pub(super) fn said(lines: Vec<String>, command: &str) -> Done {
    let page = lines.join("\n");
    let (warnings, lines): (Vec<String>, Vec<String>) = lines.into_iter().partition(|l| l.starts_with("warning: "));
    let warnings = warnings.into_iter().map(|w| w["warning: ".len()..].to_owned()).collect();
    match &lines[..] {
        [] | [_] | [_, _] => Done { line: lines.join(" · "), warnings, ..Done::default() },
        [first, ..] => {
            let line = format!("{first} · the pager shows all {command} printed");
            Done { line, warnings, page: Some(page), ..Done::default() }
        }
    }
}
