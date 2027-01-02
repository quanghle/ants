//! `ants keeper`: answer ants' reactions requests, trail saves, team and task changes, holding no account key.

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Result;

use crate::connection::Connection;
use crate::keeper;
use crate::release::upgrade;

/// `ants-server keeper`.
#[derive(clap::Args, Debug)]
pub(crate) struct KeeperArgs {
    /// Serve GET /healthz and GET /metrics (Prometheus text format) for reply feedback (default: off).
    #[arg(long, value_name = "ADDR")]
    pub(crate) metrics: Option<SocketAddr>,
    /// Leave task changes to `ants-server serve`; still serve teams, trails and reactions.
    #[arg(long)]
    pub(crate) no_tasks: bool,
    /// Configuration file for [server] nats and creds, which select the HTTP service as task keeper (default: the
    /// active colony's). A selected colony's profile gives the bus and JetStream domain; without --colony or
    /// ANTS_COLONY, this file gives them.
    #[expect(rustdoc::broken_intra_doc_links, reason = "clap help text: brackets name config tables")]
    #[arg(long, value_name = "FILE", env = "ANTS_CONFIG")]
    pub(crate) config: Option<PathBuf>,
    #[command(flatten)]
    pub(crate) upgrade: upgrade::UpgradeArgs,
}

pub(crate) async fn run(conn: &Connection<'_>, args: KeeperArgs) -> Result<()> {
    let KeeperArgs { metrics, no_tasks, config, upgrade } = args;
    let config = keeper::config_path(config)?;
    let no_tasks = no_tasks || keeper::service_tasks(&config)?;
    match conn.creds {
        Some(creds) => eprintln!(
            "keeping {}teams, trails and reactions with the credentials {}; Ctrl-C stops",
            if no_tasks { "" } else { "tasks, " },
            creds.display()
        ),
        None => eprintln!(
            "keeping {}teams, trails and reactions as no one, behind a leaf node; Ctrl-C stops",
            if no_tasks { "" } else { "tasks, " }
        ),
    }
    let options = keeper::Options { metrics, no_tasks, ..keeper::Options::default() };
    let stop = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let serving = keeper::serve(conn.nats, conn.creds, conn.js_domain, &options, stop);
    Box::pin(upgrade::or_exit(serving, &upgrade)).await
}
