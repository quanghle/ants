//! The independently runnable authenticated HTTP service.

#![cfg_attr(
    all(any(test, debug_assertions), target_os = "macos"),
    allow(linker_messages, reason = "a debug binary's unwind tables outgrow what ld64 encodes compactly (16 MB)")
)]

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
        /// Check for a replaced executable and exit 75 for the service manager.
        #[arg(long, value_name = "DURATION", env = "ANTS_UPGRADE_CHECK", default_value = "30s",
              value_parser = ants_proto::duration::parse)]
        upgrade_check: std::time::Duration,
    },
}

fn main() -> Result<()> {
    let (command, args) = ants_server::leading(std::env::args().skip(1));
    if command.as_deref() == Some("host") {
        #[cfg(all(unix, feature = "host"))]
        return ants_server::host(std::iter::once("ants-server host".to_owned()).chain(args).collect());
        #[cfg(not(all(unix, feature = "host")))]
        {
            let _ = args;
            anyhow::bail!("host: build ants-server with --features host on Linux or macOS");
        }
    }
    if matches!(command.as_deref(), Some("serve")) {
        ants_operator::logging();
        return tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(serve(args));
    }
    if matches!(command.as_deref(), Some("--help" | "-h") | None) {
        use clap::CommandFactory as _;
        print!("{}", Cli::command().render_help());
        println!(
            "\nservice and operator roles: serve, signer, keeper, init, setup, auth, enroll, bridge, webhook, channel serve, db, doctor, update, host (with --features host).\nGlobal options: --nats URL, --creds FILE, --js-domain DOMAIN, --colony NAME"
        );
        return Ok(());
    }
    if matches!(command.as_deref(), Some("--version" | "-V")) {
        println!("ants-server {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    ants_operator::service()
}

async fn serve(args: Vec<String>) -> Result<()> {
    let cli = Cli::parse_from(
        std::iter::once("ants-server".to_owned()).chain(std::iter::once("serve".to_owned())).chain(args),
    );
    match cli.command {
        Command::Serve { config, upgrade_check } => {
            // Capture the running executable before the service can bind its listener.
            let replaced = ants_operator::executable_replaced(upgrade_check);
            let path = config_path(config)?;
            let config = Config::load(&path)?;
            let service = Service::new(config).context("configuring ants-server")?;
            let serving = Box::pin(service.clone().run());
            tokio::select! {
                result = serving => result,
                () = replaced => {
                    service.drain().await;
                    ants_operator::upgrade_exit()
                }
                () = stopped() => { service.drain().await; Ok(()) }
            }
        }
    }
}

async fn stopped() {
    #[cfg(unix)]
    {
        if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            tokio::select! {
                _ = term.recv() => return,
                _ = tokio::signal::ctrl_c() => return,
            }
        }
    }
    let _ = tokio::signal::ctrl_c().await;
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
        let Command::Serve { config, .. } = cli.command;
        assert_eq!(config_path(config).unwrap(), PathBuf::from("custom.toml"));
    }

    #[test]
    fn serve_config_default() {
        let command =
            Cli::command().mut_subcommand("serve", |serve| serve.mut_arg("config", |arg| arg.env(None::<&str>)));
        let matches = command.try_get_matches_from(["ants-server", "serve"]).unwrap();
        let cli = Cli::from_arg_matches(&matches).unwrap();
        let Command::Serve { config, .. } = cli.command;
        assert!(config.is_none());
        assert_eq!(config_path(config).unwrap(), std::env::home_dir().unwrap().join(".ants/config.toml"));
    }
}
