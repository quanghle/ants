//! Native bus adapter for chat board.
use super::exec::{Ctx, Done};
use crate::cmd::board::BoardCommand;
use crate::cmd::milestone::MilestoneCommand;
use crate::cmd::task::TaskCommand;
pub use ants_tui::board::Boards;

/// `/task`: `command` run as `ants task` does, what it prints on the status line, in the pager when more than two
/// lines; the boards read again after.
pub(super) async fn task(ctx: &Ctx, command: TaskCommand) -> anyhow::Result<Done> {
    let nats = ctx.reach.nats()?;
    let lines = Box::pin(crate::cmd::task::exec(&nats, command)).await?;
    Ok(Done { boards: true, ..super::assistant::said(lines, "ants task") })
}

/// `/milestone`: `command` run as `ants milestone` does, as [`task`] runs `ants task`. A refusal shows as the CLI
/// prints it, in the pager when more than two lines; a removal whose preview changed is not asked again, its new
/// preview showing with the new digest to approve.
pub(super) async fn milestone(ctx: &Ctx, command: MilestoneCommand) -> anyhow::Result<Done> {
    let nats = ctx.reach.nats()?;
    let args = crate::cmd::milestone::MilestoneArgs { command, json: false };
    match Box::pin(crate::cmd::milestone::exec(&nats, args, |_| None)).await {
        Ok(lines) => Ok(Done { boards: true, ..super::assistant::said(lines, "ants milestone") }),
        Err(e) => match e.downcast::<crate::cmd::milestone::Refused>() {
            Ok(refused) if refused.text.lines().count() > 2 => {
                let first = refused.text.lines().next().unwrap_or_default();
                let line = format!("refused: {first} · the pager shows all ants milestone printed");
                Ok(Done { line, page: Some(refused.text), ..Done::default() })
            }
            Ok(refused) => Err(anyhow::anyhow!(refused.text.replace('\n', " · "))),
            Err(e) => Err(e),
        },
    }
}

/// `/board`: `command` run as `ants board` does, as [`task`] runs `ants task`.
pub(super) async fn board(ctx: &Ctx, command: BoardCommand) -> anyhow::Result<Done> {
    let nats = ctx.reach.nats()?;
    let lines = Box::pin(crate::cmd::board::exec(&nats, command)).await?;
    Ok(Done { boards: true, ..super::assistant::said(lines, "ants board") })
}
