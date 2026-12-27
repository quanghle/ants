//! `ants assistant`: designate, withdraw, enable and disable the human's assistant, enroll it for sealed messages,
//! and sign the human's consent to its decisions ([`crate::people::assistant`]).

use anyhow::Result;

use crate::connection::{Connection, Nats};
use crate::people::assistant::{self, dedicated};
use crate::signing::retire;
use crate::text::Say;
pub(crate) use ants_tui::cmd::assistant::{AssistantCommand, SealCommand};

/// `ants assistant`, connecting through `conn` for the subcommands that need it.
pub(crate) async fn run(conn: &Connection<'_>, command: AssistantCommand) -> Result<()> {
    let nats = || conn.nats();
    match command {
        AssistantCommand::Seal(SealCommand::On { key }) => assistant::seal_on(&nats()?, key).await,
        AssistantCommand::Seal(SealCommand::Off) => assistant::seal_off(&nats()?).await,
        AssistantCommand::Key { ant } => assistant::key(&ant),
        AssistantCommand::Confirm { act, deny, json } => {
            Box::pin(assistant::consent::confirm(&nats()?, act.as_deref(), deny, json)).await
        }
        command => {
            let ask = |question: &str| Ok(crate::tty::confirm_on_stdout(question)?.unwrap_or(false));
            act(&nats()?, command, ask, &mut Say::Print).await
        }
    }
}

/// `ants assistant enable|disable|set|clear|show|allow` as the human of `nats`, which `/assistant` in `ants chat`
/// runs too: `ask` asks whether `disable` without --retire retires the dedicated assistant too, `say` tells what is
/// done.
pub(crate) async fn act(
    nats: &Nats<'_>,
    command: AssistantCommand,
    ask: impl FnOnce(&str) -> Result<bool>,
    say: &mut Say,
) -> Result<()> {
    match command {
        AssistantCommand::Enable(args) => dedicated::enable(nats, *args, say).await,
        AssistantCommand::Disable(args) => dedicated::disable_with(nats, args, retire::STOP_WAIT, ask, say).await,
        AssistantCommand::Set { ant } => assistant::set(nats, &ant, say).await,
        AssistantCommand::Clear => assistant::clear(nats, say).await,
        AssistantCommand::Show { human, json } => assistant::show(nats, human, json, say).await,
        AssistantCommand::Allow { rules, remove, clear, json } => {
            assistant::consent::allow(nats, rules, remove, clear, json, say).await
        }
        AssistantCommand::Seal(_) | AssistantCommand::Key { .. } | AssistantCommand::Confirm { .. } => {
            unreachable!("run takes them")
        }
    }
}
