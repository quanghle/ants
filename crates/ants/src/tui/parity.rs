//! Independent chat parity against its own CLI and the host's own MCP tools.

use clap::CommandFactory as _;
use std::ffi::OsStr;

#[test]
fn independent_cli_and_mcp_have_no_open_chat_gap() {
    let command = crate::Cli::command();
    let mut commands = operations(&command);
    assert!(commands.iter().any(|command| command == "trail run"));
    let keys = |view| {
        ants_tui::keymap::entries(view)
            .iter()
            .flat_map(|entry| entry.keys.iter().map(|key| (*key, entry.short)))
            .collect()
    };
    ants_tui::parity::independent(&commands, ants_daemon::mcp::own_names(), keys);
    ants_tui::parity::places_exist(keys);
    commands.push("task frobnicate".to_owned());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            ants_tui::parity::independent(&commands, ants_daemon::mcp::own_names(), keys);
        }))
        .is_err()
    );
}

fn operations(command: &clap::Command) -> Vec<String> {
    use crate::completions;
    let mut commands: Vec<String> = command
        .get_subcommands()
        .filter(|command| !command.is_hide_set() && command.get_name() != "help")
        .map(|command| command.get_name().to_owned())
        .collect();
    for sub in command.get_subcommands().filter(|command| !command.is_hide_set() && command.get_name() != "help") {
        let root = sub.get_name();
        let operation = sub.get_arguments().find(|arg| arg.get_id() == "operation");
        let Some(operation) = operation else { continue };
        let current = OsStr::new("");
        let dynamic = match root {
            "assistant" => Some(completions::assistant_operations(current)),
            "board" => Some(completions::board_operations(current)),
            "channel" => Some(completions::channel_operations(current)),
            "login" => Some(completions::login_operations(current)),
            "milestone" => Some(completions::milestone_operations(current)),
            "task" => Some(completions::task_operations(current)),
            "team" => Some(completions::team_operations(current)),
            "thread" => Some(completions::thread_operations(current)),
            "trail" => Some(completions::trail_operations(current)),
            _ => None,
        };
        let values = if let Some(dynamic) = dynamic {
            dynamic.iter().map(|value| value.get_value().to_string_lossy().into_owned()).collect::<Vec<_>>()
        } else {
            operation
                .get_possible_values()
                .iter()
                .filter(|value| !value.is_hide_set())
                .map(|value| value.get_name().to_owned())
                .collect::<Vec<_>>()
        };
        assert!(!values.is_empty(), "{root} operation has no completion or Clap values");
        commands.extend(values.into_iter().map(|op| format!("{root} {op}")));
    }
    commands
}

#[test]
fn an_unmapped_positional_operation_is_rejected() {
    let command = crate::Cli::command();
    let task = command.find_subcommand("task").unwrap();
    assert!(operations(&command).contains(&"task abandon".to_owned()));
    assert!(task.get_arguments().any(|arg| arg.get_id() == "operation"));
    let commands = ["task frobnicate".to_owned()];
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ants_tui::parity::independent(&commands, ants_daemon::mcp::own_names(), |_| Vec::new());
    }));
    assert!(result.is_err());
}
