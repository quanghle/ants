//! The independently installable CLI; its user commands move here one area at a time.

use anyhow::Result;
use clap::{Parser, Subcommand};

mod http;

#[derive(Parser)]
#[command(name = "ants", version, about = "Agent teams messaging from the terminal")]
struct Cli {
    /// Service URL; never a NATS address.
    #[arg(long, global = true, env = "ANTS_SERVER")]
    server: Option<String>,
    /// The device's credentials file.
    #[arg(long, global = true, env = "ANTS_CREDS")]
    creds: Option<std::path::PathBuf>,
    /// The colony profile to use.
    #[arg(long, global = true, env = "ANTS_COLONY")]
    colony: Option<String>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// The client and the service it reaches.
    Doctor,
    /// Read the unsigned service version.
    Version,
    /// Pair this device with a service.
    Login,
    /// The human's terminal UI.
    Chat,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Some(Command::Doctor | Command::Version) => {
            let server = cli.server.as_deref().unwrap_or("http://127.0.0.1:8425");
            let api = http::HttpApi::new(server)?;
            let answer = api.version().await?;
            println!("{}", serde_json::to_string(&answer)?);
            Ok(())
        }
        Some(Command::Login) => {
            anyhow::bail!("HTTP device registration is implemented with the service's registration routes")
        }
        Some(Command::Chat) => anyhow::bail!("the SSE terminal UI is implemented with the CLI user commands"),
        None => anyhow::bail!("ants chat: the SSE terminal UI is implemented with the CLI user commands"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory as _;

    #[test]
    fn the_cli_has_no_bus_options() {
        let cli = Cli::command();
        let names: Vec<_> = cli.get_arguments().map(|arg| arg.get_long().unwrap_or_default()).collect();
        assert!(names.contains(&"server"));
        assert!(names.contains(&"creds"));
        assert!(names.contains(&"colony"));
        assert!(!names.contains(&"nats"));
        assert!(!names.contains(&"js-domain"));
    }

    fn long_flags(command: &clap::Command, path: &str, flags: &mut std::collections::BTreeMap<String, String>) {
        for arg in command.get_arguments().filter(|arg| !arg.is_hide_set()) {
            if let Some(long) = arg.get_long().filter(|long| !["help", "version"].contains(long)) {
                flags.entry((*long).to_owned()).or_insert_with(|| path.to_owned());
            }
        }
        for sub in command.get_subcommands().filter(|sub| !sub.is_hide_set()) {
            long_flags(sub, &format!("{path} {}", sub.get_name()), flags);
        }
    }

    fn markdown(dir: &std::path::Path, text: &mut String) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                markdown(&path, text);
            } else if path.extension().is_some_and(|ext| ext == "md") {
                text.push_str(&std::fs::read_to_string(&path).unwrap());
            }
        }
    }

    fn names(text: &str, flag: &str) -> bool {
        text.match_indices(flag)
            .any(|(at, _)| !text[at + flag.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '-'))
    }

    #[test]
    fn readme_or_docs_name_every_cli_long_flag() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let readme = std::fs::read_to_string(root.join("README.md")).unwrap();
        let cli_docs = std::fs::read_to_string(root.join("docs/cli.md")).unwrap();
        assert!(names(&readme, "--server"), "README.md names the CLI service URL");
        assert!(
            names(&cli_docs, "--server") && cli_docs.contains("ANTS_SERVER"),
            "docs/cli.md names --server and ANTS_SERVER"
        );
        let mut docs = readme;
        markdown(&root.join("docs"), &mut docs);
        let mut flags = std::collections::BTreeMap::new();
        long_flags(&Cli::command(), "ants", &mut flags);
        assert!(flags.contains_key("server"), "the CLI parser is included");
        let missing: Vec<_> = flags
            .iter()
            .filter(|(flag, _)| !names(&docs, &format!("--{flag}")))
            .map(|(flag, path)| format!("--{flag} ({path})"))
            .collect();
        assert!(missing.is_empty(), "named in neither README.md nor docs/: {}", missing.join(", "));
    }
}
