//! The parity of `ants milestone` with `ants chat` and the MCP `milestone` tool: every subcommand has exactly one row
//! of [`PARITY`], naming where each of the others does the same, and the actions the rows name are the tool's.

use std::collections::BTreeSet;

use clap::CommandFactory as _;

use super::super::PARITY;
use super::Cli;

/// The words of every subcommand without subcommands of its own, under `prefix`.
fn leaves(command: &clap::Command, prefix: &str) -> Vec<String> {
    let mut found = Vec::new();
    for sub in command.get_subcommands().filter(|sub| sub.get_name() != "help") {
        let words = format!("{prefix} {}", sub.get_name());
        if sub.has_subcommands() { found.extend(leaves(sub, &words)) } else { found.push(words) }
    }
    found
}

#[test]
fn every_subcommand_has_one_row_and_every_row_a_subcommand() {
    let commands: BTreeSet<String> = leaves(&Cli::command(), "milestone").into_iter().collect();
    let rows: Vec<&str> = PARITY.iter().map(|(cli, _, _)| *cli).collect();
    let mapped: BTreeSet<String> = rows.iter().map(|row| (*row).to_owned()).collect();
    assert_eq!(rows.len(), mapped.len(), "a subcommand has two rows");
    let missing: Vec<_> = commands.difference(&mapped).collect();
    let extra: Vec<_> = mapped.difference(&commands).collect();
    assert!(missing.is_empty() && extra.is_empty(), "without a row: {missing:?}; naming none: {extra:?}");
    for (cli, chat, mcp) in PARITY {
        assert!(!chat.is_empty() && !mcp.is_empty(), "{cli} names no place in ants chat or the MCP tool");
    }
}

#[test]
fn the_rows_name_every_action_of_the_mcp_tool_and_no_other() {
    let named: BTreeSet<&str> = PARITY.iter().flat_map(|(_, _, mcp)| mcp.split(", ")).collect();
    let actions: BTreeSet<&str> = ants_daemon::mcp::MILESTONE_ACTIONS.iter().copied().collect();
    assert_eq!(named, actions);
}
