//! The independently runnable authenticated HTTP service.

use std::path::PathBuf;

use anyhow::{Context as _, Result};
use clap::{Parser, Subcommand};

use ants_server::{Config, Service};

#[derive(Parser)]
#[command(name = "ants-server", version, about = "The ants HTTP service")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve authenticated colony HTTP requests and revocations.
    Serve {
        /// Configuration file (default: ~/.ants/config.toml).
        #[arg(long, env = "ANTS_CONFIG")]
        config: Option<PathBuf>,
    },
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Serve { config } => {
            let path = config_path(config)?;
            let config = Config::load(&path)?;
            let service = Service::new(config).context("configuring ants-server")?;
            Box::pin(service.run()).await
        }
    }
}

fn config_path(config: Option<PathBuf>) -> Result<PathBuf> {
    config.map_or_else(ants_daemon::config::default_path, Ok)
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory as _, FromArgMatches as _};

    use super::*;

    #[test]
    fn serve_config_flag() {
        let cli = Cli::try_parse_from(["ants-server", "serve", "--config", "custom.toml"]).unwrap();
        let Command::Serve { config } = cli.command;
        assert_eq!(config_path(config).unwrap(), PathBuf::from("custom.toml"));
    }

    #[test]
    fn serve_config_default() {
        let command =
            Cli::command().mut_subcommand("serve", |serve| serve.mut_arg("config", |arg| arg.env(None::<&str>)));
        let matches = command.try_get_matches_from(["ants-server", "serve"]).unwrap();
        let cli = Cli::from_arg_matches(&matches).unwrap();
        let Command::Serve { config } = cli.command;
        assert!(config.is_none());
        assert_eq!(config_path(config).unwrap(), std::env::home_dir().unwrap().join(".ants/config.toml"));
    }
}
