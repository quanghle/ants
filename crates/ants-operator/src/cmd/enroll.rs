//! `ants enroll`: approve, reject and renew the credentials ants and webhooks ask for.

use std::path::PathBuf;

use ants_proto::{BoardPrefix, ChannelId, UserId};
use anyhow::{Context as _, Result};
use clap::Subcommand;

use crate::auth::team_dir;
use crate::channel;
use crate::connection::Connection;
use crate::credentials::approver;

#[derive(Subcommand, Debug)]
pub(crate) enum EnrollCommand {
    /// List the enrollment requests heard, the latest of each ant and key; machines repeat theirs every few
    /// seconds while they wait.
    List {
        /// Auth directory holding the signing keys (default: ~/.config/ants/auth).
        #[arg(long, env = "ANTS_AUTH_DIR")]
        dir: Option<PathBuf>,
        /// One JSON object per request: `ant`, `public_key`, `host`, `sent_at`, and `leaf` and `host_creds` naming
        /// the machine when the request has them.
        #[arg(long)]
        json: bool,
    },
    /// Sign the credentials an ant asks for, with the rights `ants-server auth user` gives, for the hub's --js-domain if
    /// it has one, and send them to the asking machine, with the machine's host credentials when it asks for them too
    /// (`ants-node add --enroll` on a machine without any) and nothing tells they are another machine's. With --webhook,
    /// those of a webhook asking with `ants-server webhook add --enroll`.
    #[command(group = clap::ArgGroup::new("targets").args(["to", "channels", "boards"]).multiple(true))]
    Approve {
        /// The ant, or with --webhook the webhook.
        ant: UserId,
        /// The asking machine's public key, needed when several ask for the ant.
        #[arg(long, value_name = "KEY")]
        public_key: Option<String>,
        /// Approve the ant alone, without the host credentials its machine asks for too.
        #[arg(long, conflicts_with = "webhook")]
        no_host: bool,
        /// Sign a webhook's credentials, with the rights `ants-server auth user --webhook` gives: it may only message the
        /// ants of --to, post to the channels of --channel and create tasks of untrusted origin on the boards of
        /// --board.
        #[arg(long, requires = "targets")]
        webhook: bool,
        /// With --webhook: an ant the webhook may message (repeatable).
        #[arg(long, value_name = "ANT", requires = "webhook")]
        to: Vec<UserId>,
        /// With --webhook: a channel the webhook may post to (repeatable).
        #[arg(long = "channel", value_name = "CHANNEL", value_parser = channel::parse_channel, requires = "webhook")]
        channels: Vec<ChannelId>,
        /// With --webhook: a board the webhook may create tasks on (repeatable).
        #[arg(long = "board", value_name = "BOARD", requires = "webhook")]
        boards: Vec<BoardPrefix>,
        /// Auth directory holding the signing keys (default: ~/.config/ants/auth).
        #[arg(long, env = "ANTS_AUTH_DIR")]
        dir: Option<PathBuf>,
    },
    /// List the renewal requests heard (`ants renew`), the latest of each name and key, but those of credentials a
    /// registration granted (`ants login`), which `ants-server signer` renews.
    Renewals {
        /// Auth directory holding the signing keys (default: ~/.config/ants/auth).
        #[arg(long, env = "ANTS_AUTH_DIR")]
        dir: Option<PathBuf>,
        /// One JSON object per request: `name`, `holder`, `public_key`, `host` and `sent_at`.
        #[arg(long)]
        json: bool,
    },
    /// Renew the credentials NAME asks for (`ants renew`): valid, unrevoked credentials of the bus, for the new key,
    /// with the same name, kind, members, device and --js-domain, and the permissions their kind has in this version.
    /// With --auto, renew all credentials asking, as they ask, until stopped. Credentials a registration granted
    /// (`ants login`) are left to `ants-server signer`.
    Renew {
        /// The name the credentials carry: an ant, a human, a webhook, an observer, channel-manager or leaf-<machine>.
        #[arg(required_unless_present = "auto")]
        name: Option<String>,
        /// The asking holder's new public key, needed when several ask for NAME.
        #[arg(long, value_name = "KEY", conflicts_with = "auto")]
        public_key: Option<String>,
        /// Keep running and renew all credentials whose holders ask, without approving each.
        #[arg(long, conflicts_with = "name")]
        auto: bool,
        /// Auth directory holding the signing keys (default: ~/.config/ants/auth).
        #[arg(long, env = "ANTS_AUTH_DIR")]
        dir: Option<PathBuf>,
    },
    /// Refuse the credentials an ant asks for, to every machine asking for it or the one of --public-key.
    Reject {
        ant: UserId,
        /// The asking machine's public key.
        #[arg(long, value_name = "KEY")]
        public_key: Option<String>,
        /// Reason shown to the asking machine.
        #[arg(long)]
        reason: Option<String>,
        /// Auth directory holding the signing keys (default: ~/.config/ants/auth).
        #[arg(long, env = "ANTS_AUTH_DIR")]
        dir: Option<PathBuf>,
    },
}

pub(crate) async fn run(conn: &Connection<'_>, command: EnrollCommand) -> Result<()> {
    let domain = conn.js_domain;
    let dir = |dir| team_dir(dir);
    match command {
        EnrollCommand::List { dir: d, json } => {
            approver::Approver::connect(conn.nats, &dir(d)?, domain, approver::LISTEN).await?.list(json).await
        }
        EnrollCommand::Approve { ant, public_key, webhook: true, to, channels, boards, dir: d, .. } => {
            let dir = dir(d)?;
            let approver = approver::Approver::connect(conn.nats, &dir, domain, approver::LISTEN).await?;
            let destinations = crate::cmd::auth::webhook_destinations(to, channels, boards);
            let key = approver.approve_webhook(&dir, &ant, &destinations, public_key.as_deref()).await?;
            println!("webhook {ant} approved for {key}");
            Ok(())
        }
        EnrollCommand::Approve { ant, public_key, no_host, dir: d, .. } => {
            let dir = dir(d)?;
            let approver = approver::Approver::connect(conn.nats, &dir, domain, approver::LISTEN).await?;
            let approved = approver.approve_with(&dir, &ant, public_key.as_deref(), !no_host).await?;
            println!("{ant} approved for {}", approved.public_key);
            if let Some(host) = &approved.host {
                println!("{}", host.describe());
            }
            if let Some(leaf) = &approved.leaf {
                println!("the uplink credentials of {} renewed to carry {ant}", leaf.machine);
                if leaf.outbox {
                    println!("the hub's stream takes {ant}'s messages from the outbox of {}", leaf.machine);
                } else {
                    println!("{} has no outbox (`ants-node leaf outbox`) to admit {ant} from", leaf.machine);
                }
            }
            Ok(())
        }
        EnrollCommand::Renewals { dir: d, json } => {
            let approver = approver::Approver::connect(conn.nats, &dir(d)?, domain, approver::LISTEN).await?;
            approver.list_renewals(json).await
        }
        EnrollCommand::Renew { name: None, auto: true, dir: d, .. } => {
            let dir = dir(d)?;
            eprintln!("renewing credentials as their holders ask (Ctrl-C stops)");
            let stop = async {
                let _ = tokio::signal::ctrl_c().await;
            };
            let connect = async || approver::Approver::connect(conn.nats, &dir, domain, approver::LISTEN).await;
            approver::renewals::auto(connect, approver::AUTO_RECONNECT, approver::renewals::print_renewed, stop).await
        }
        EnrollCommand::Renew { name, public_key, dir: d, .. } => {
            let dir = dir(d)?;
            let name = name.context("name the credentials to renew, or give --auto")?;
            let approver = approver::Approver::connect(conn.nats, &dir, domain, approver::LISTEN).await?;
            let (request, renewed) = approver.renew(&dir, &name, public_key.as_deref()).await?;
            approver::renewals::print_renewed(&request, &renewed);
            Ok(())
        }
        EnrollCommand::Reject { ant, public_key, reason, dir: d } => {
            let approver = approver::Approver::connect(conn.nats, &dir(d)?, domain, approver::LISTEN).await?;
            for key in approver.reject(&ant, public_key.as_deref(), reason.as_deref()).await? {
                println!("{ant} rejected for {key}");
            }
            Ok(())
        }
    }
}
