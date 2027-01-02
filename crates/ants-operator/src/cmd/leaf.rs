//! `ants-node leaf`: a machine's leaf node, and its outbox on the hub.

use std::path::PathBuf;

use ants_proto::{JsDomain, Machine};
use anyhow::{Context as _, Result};
use clap::Subcommand;

use crate::auth;
use crate::auth::team_dir;
use crate::connection::Connection;
use crate::node::{leaf, members, natsd, outbox};

#[derive(Subcommand, Debug)]
pub(crate) enum LeafCommand {
    /// Write the nats-server configuration of the machine's leaf node: listening on localhost only, with one uplink
    /// to the hub, and a JetStream of its own (domain: the machine name) for the outbox. Run it again to switch the
    /// uplink: it reloads the leaf node service (ants.nats, ants-nats) running the file, or says how.
    Config(ConfigArgs),
    /// As a human, with the leaf node of the machine up and connected: create the machine's outbox, which keeps
    /// what its ants and humans send while the hub is out of reach, and have the hub's stream take from it what
    /// they may send once the uplink is back, through the outbox's durable consumer, so the hub goes on within
    /// seconds of the leaf node or the hub returning. Run it again when the machine's ants or humans change; without
    /// members, it takes those its uplink credentials carry, and to have the hub ask for the outbox at once after it
    /// stopped hearing from it. Fails if the hub does not hear from the outbox within 10 s, as without the feature
    /// flag js_api_reply_v2 on the hub, which the server.conf of `ants-server auth init` turns on.
    Outbox {
        /// Machine name, as given to `ants-node leaf config`.
        machine: Machine,
        #[command(flatten)]
        members: members::OutboxArgs,
        /// Leaf node configuration whose uplink credentials name the members when --ant and --human do not
        /// (default: active colony leaf config, else ~/.config/ants/leaf.conf).
        #[arg(long, value_name = "FILE")]
        leaf_config: Option<PathBuf>,
        /// Stop taking anything from the machine's outbox instead.
        #[arg(long, conflicts_with_all = ["ants", "humans", "add_ants", "add_humans", "remove_ants", "remove_humans", "leaf_config"])]
        remove: bool,
    },
}

/// `ants-node leaf config`.
#[derive(clap::Args, Debug)]
pub(crate) struct ConfigArgs {
    /// Machine name, as given to `ants-server auth leaf`.
    pub(crate) machine: Machine,
    /// Hub URL: nats-leaf:// or tls:// for its leafnode port (also through `devtunnel connect`), ws:// or wss://
    /// for its websocket listener (a leaf node asks for <path>/leafnode). Repeatable, all of one scheme.
    #[arg(long = "uplink", value_name = "URL", required = true)]
    pub(crate) uplinks: Vec<String>,
    /// Uplink credentials from `ants-server auth leaf` (default: <dir>/leaf-<machine>.creds).
    #[arg(long)]
    pub(crate) uplink_creds: Option<PathBuf>,
    /// System account credentials from `ants-server auth leaf`, for the third uplink bringing the account updates
    /// `ants-server auth push` sends the hub, revocations included (default: leaf-<machine>.system.creds beside the
    /// uplink credentials). A colony on a shared cluster has none: with no such file beside the uplink credentials
    /// and a leaf-server.conf, the leaf node has two uplinks only.
    #[arg(long, conflicts_with = "no_system")]
    pub(crate) system_creds: Option<PathBuf>,
    /// A colony on a shared cluster (`ants-server auth init --shared`): no third uplink to the hub's system account, and
    /// the leaf-server.conf of `ants-server auth leaf` in place of server.conf, which the leaf node checks its clients'
    /// credentials against, revocations included.
    #[arg(long)]
    pub(crate) no_system: bool,
    /// The bus's server.conf from `ants-server auth init`, or for a colony on a shared cluster the leaf-server.conf from
    /// `ants-server auth leaf` (default: <dir>/server.conf, or <dir>/leaf-server.conf when the leaf has no system account
    /// credentials).
    #[arg(long)]
    pub(crate) server_conf: Option<PathBuf>,
    /// Auth directory holding server.conf and the credentials (default: ~/.config/ants/auth).
    #[arg(long, env = "ANTS_AUTH_DIR")]
    pub(crate) dir: Option<PathBuf>,
    /// CA certificate of a hub the platform does not trust (tls:// and wss:// uplinks).
    #[arg(long)]
    pub(crate) ca_file: Option<PathBuf>,
    /// HTTP CONNECT forward proxy for the uplink, http://host:port or https://host:port.
    #[arg(long, value_name = "URL")]
    pub(crate) proxy: Option<String>,
    /// Address for the machine's ants processes; loopback only.
    #[arg(long, default_value = leaf::DEFAULT_LISTEN)]
    pub(crate) listen: String,
    /// Where to write the configuration (default: active colony leaf config, else ~/.config/ants/leaf.conf).
    #[arg(long)]
    pub(crate) out: Option<PathBuf>,
}

pub(crate) async fn run(conn: &Connection<'_>, command: LeafCommand) -> Result<()> {
    match command {
        LeafCommand::Config(args) => config(conn.js_domain, args),
        LeafCommand::Outbox { machine, members, leaf_config, remove } => {
            outbox(conn, machine, members, leaf_config, remove).await
        }
    }
}

/// What a leaf node of a machine trusts and whether it has a system account uplink.
struct Trust {
    system_creds: PathBuf,
    server_conf: PathBuf,
    /// A colony on a shared cluster: no system account uplink, the colony's own `leaf-server.conf`.
    shared: bool,
}

/// The trust of the leaf node with uplink credentials `creds`, for the auth directory `dir`: shared with `no_system`,
/// or when no system account credentials were named and none lie beside `creds`, and the server configuration, named
/// or `leaf-server.conf` in `dir` when that exists, is a `leaf-server.conf`. A self-hosted colony missing its system
/// account credentials is no shared one: its leaf node still asks for them.
fn trust(
    dir: &std::path::Path,
    creds: &std::path::Path,
    system_creds: Option<PathBuf>,
    no_system: bool,
    server_conf: Option<PathBuf>,
) -> Trust {
    let named_system = system_creds.is_some();
    let system_creds = system_creds.unwrap_or_else(|| auth::leaf_system_creds(creds));
    let without_system = no_system || (!named_system && !system_creds.is_file());
    let leaf_conf = dir.join(auth::LEAF_SERVER_CONF);
    let server_conf = server_conf.unwrap_or_else(|| {
        if without_system && (no_system || leaf_conf.is_file()) { leaf_conf } else { dir.join(auth::SERVER_CONF) }
    });
    let shared = no_system
        || (without_system && std::fs::read_to_string(&server_conf).is_ok_and(|text| auth::is_leaf_server_conf(&text)));
    Trust { system_creds, server_conf, shared }
}

/// `ants-node leaf config`, for the hub's JetStream `domain` if it has one.
fn config(domain: Option<&JsDomain>, args: ConfigArgs) -> Result<()> {
    let ConfigArgs {
        machine,
        uplinks,
        uplink_creds,
        system_creds,
        no_system,
        server_conf,
        dir,
        ca_file,
        proxy,
        listen,
        out,
    } = args;
    let dir = team_dir(dir)?;
    let creds = uplink_creds.unwrap_or_else(|| dir.join(format!("leaf-{machine}.creds")));
    let Trust { system_creds, server_conf, shared } = trust(&dir, &creds, system_creds, no_system, server_conf);
    let default_out = out.is_none();
    let out = match out {
        Some(out) => out,
        None => crate::node::leaf::active_path()?,
    };
    let config = leaf::Leaf {
        machine: &machine,
        hub_domain: domain,
        uplinks: &uplinks,
        creds: &creds,
        system_creds: Some(&system_creds),
        shared,
        server_conf: &server_conf,
        ca_file: ca_file.as_deref(),
        proxy: proxy.as_deref(),
        listen: &listen,
    };
    let old = std::fs::read_to_string(&out).ok();
    leaf::write(&config, &out)?;
    ants_daemon::secrets::creds::warn(&creds);
    ants_daemon::secrets::creds::warn(&auth::leaf_store_creds(&creds));
    if !shared {
        ants_daemon::secrets::creds::warn(&system_creds);
    }
    let new = std::fs::read_to_string(&out).with_context(|| format!("reading {}", out.display()))?;
    let taken = leaf::take(&out, old.as_deref(), &new, |action| natsd::apply(&out, action));
    let revocations = if shared {
        format!("\nrevocations: {} (it checks the credentials of its clients)", leaf::SHARED_REVOCATION)
    } else {
        String::new()
    };
    println!(
        "{}\n{taken}\n\
         switch the uplink: run this again\n\
         clients on this machine: nats://{listen} (the default) with the hub's --js-domain{revocations}\n\
         once the leaf is up: ants-node leaf outbox {machine}{1}",
        out.display(),
        if default_out { String::new() } else { format!(" --leaf-config {}", out.display()) }
    );
    Ok(())
}

/// `ants-node leaf outbox`.
async fn outbox(
    conn: &Connection<'_>,
    machine: Machine,
    members: members::OutboxArgs,
    leaf_config: Option<PathBuf>,
    remove: bool,
) -> Result<()> {
    if remove {
        let (_, js) = conn.nats()?.connect("ants-cli").await?;
        outbox::remove(&js, &machine).await?;
        println!("the hub no longer takes anything from the outbox of {machine}");
        return Ok(());
    }
    let mut change = members::Change::from(members);
    let kept = if change.lists() {
        None
    } else {
        let conf = match leaf_config {
            Some(path) => path,
            None => crate::node::leaf::active_path()?,
        };
        let members = members::uplink(&conf, &machine).with_context(|| {
            format!("no --ant or --human given: reading the members of {machine} from {}", conf.display())
        })?;
        Some(members)
    };
    let nats = conn.nats()?;
    let (_, js) = nats.connect("ants-cli").await?;
    let dir = team_dir(None)?;
    for ant in outbox::left_already(&js, &machine, &dir, &mut change, kept.as_ref()).await? {
        println!("{ant} left the members of {machine} already: the hub takes nothing more of it from the outbox");
    }
    let set = change.apply(&machine, kept, || anyhow::anyhow!("no members of {machine}"))?;
    let leaf = outbox::connect(conn.nats, conn.creds, &nats.me.id).await?;
    outbox::admit(&leaf, &js, &machine, &set.roles()).await?;
    outbox::sourced(&js, &machine, outbox::SOURCE_WAIT).await?;
    println!("outbox of {machine} ready; the hub takes from it what its members send ({set})");
    Ok(())
}

#[cfg(test)]
mod tests {
    //! Tests of `ants-node leaf config`'s choice between a self-hosted colony's leaf node and a shared cluster's.

    use ants_proto::{Machine, Role};
    use ants_test_support::{remove_scratch, scratch_dir};

    use super::*;
    use crate::node::members::EnrollApprover;

    fn issued(init: fn(&std::path::Path) -> Result<()>, name: &str) -> (PathBuf, PathBuf) {
        let dir = scratch_dir(name);
        init(&dir).unwrap();
        let creds = dir.join("leaf-m1.creds");
        let machine: Machine = "m1".parse().unwrap();
        let ants = [("dev-a".parse().unwrap(), Role::Ant)];
        auth::issue_leaf(&dir, &machine, &ants, &[], EnrollApprover::Without, None, &creds).unwrap();
        (dir, creds)
    }

    #[test]
    fn a_leaf_without_system_credentials_and_with_a_leaf_server_conf_is_a_shared_cluster_s() {
        let (dir, creds) = issued(auth::init_shared, "leaf-trust-shared");
        let found = trust(&dir, &creds, None, false, None);
        assert!(found.shared);
        assert_eq!(found.server_conf, dir.join(auth::LEAF_SERVER_CONF));
        let forced = trust(&dir, &creds, None, true, Some(dir.join("copy.conf")));
        assert!(forced.shared && forced.server_conf == dir.join("copy.conf"));
        remove_scratch(&dir);
    }

    #[test]
    fn a_self_hosted_leaf_stays_one_with_or_without_its_system_credentials() {
        let (dir, creds) = issued(auth::init, "leaf-trust-hosted");
        let found = trust(&dir, &creds, None, false, None);
        assert!(!found.shared && found.server_conf == dir.join(auth::SERVER_CONF));
        assert_eq!(found.system_creds, auth::leaf_system_creds(&creds));
        std::fs::remove_file(&found.system_creds).unwrap();
        let missing = trust(&dir, &creds, None, false, None);
        assert!(!missing.shared && missing.server_conf == dir.join(auth::SERVER_CONF), "a mistake, not a shared one");
        remove_scratch(&dir);
    }
}
