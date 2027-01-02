//! `ants doctor`: check the setup of this machine.

use std::path::{Path, PathBuf};

use anyhow::Result;

use crate::auth::team_dir;
use crate::connection::Connection;
use crate::{auth, doctor, webhook};

/// `ants doctor`.
#[derive(clap::Args, Debug)]
pub(crate) struct DoctorArgs {
    /// Config file of the machine's ants (default: ~/.ants/config.toml).
    #[arg(long, env = "ANTS_CONFIG")]
    pub(crate) config: Option<PathBuf>,
    /// Leaf node configuration (default: the one the config file's daemon inspects: its `leaf_config`, else its
    /// `[nats_server]` configuration, else the one `ants-node leaf config` writes, ~/.config/ants/leaf.conf, with the default
    /// auth directory, else leaf.conf in its `auth_dir`).
    #[arg(long)]
    pub(crate) leaf_config: Option<PathBuf>,
    /// Skip starting each ant's harness for an ACP handshake, which may take up to a minute.
    #[arg(long)]
    pub(crate) no_harness: bool,
    /// Print one JSON object per check.
    #[arg(long)]
    pub(crate) json: bool,
    /// Auth directory of `ants-server auth` (default: ~/.config/ants/auth); where it holds the account keys, the hub is asked
    /// whether it keeps pushed accounts across restarts.
    #[arg(long = "dir", env = "ANTS_AUTH_DIR")]
    pub(crate) team: Option<PathBuf>,
    /// Config file of `ants-server webhook serve` (default: ~/.ants/webhooks.toml), checked when it is there.
    #[arg(long)]
    pub(crate) webhook_config: Option<PathBuf>,
    /// A nats-server configuration kept outside ants' directories, such as a hub's in /etc or a container's, whose
    /// websocket listener is checked too.
    #[arg(long, value_name = "FILE")]
    pub(crate) nats_conf: Option<PathBuf>,
    #[arg(long, hide = true)]
    pub(crate) service_role: bool,
}

/// The leaf node configuration `ants doctor` checks without `--leaf-config`: the one the daemon of the config file
/// inspects ([`ants_daemon::config::Dirs::leaf_config`]). A config file that cannot be read or parsed fails, rather
/// than leaving another colony's leaf node to be checked in its place.
fn leaf_of(config: &Path) -> Result<PathBuf> {
    Ok(ants_daemon::config::Summary::load(config)?.leaf_config)
}

pub(crate) async fn run(conn: &Connection<'_>, args: DoctorArgs) -> Result<()> {
    let DoctorArgs { config, leaf_config, no_harness, json, team, webhook_config, nats_conf, service_role } = args;
    let config_path = match config {
        Some(path) => path,
        None => crate::defaults::config_file()?,
    };
    let setup = doctor::Setup {
        nats: conn.nats.to_owned(),
        creds: conn.creds.map(Path::to_path_buf),
        human: conn.human.cloned(),
        js_domain: conn.js_domain.cloned(),
        config: config_path.clone(),
        leaf_config: match leaf_config {
            Some(path) => path,
            None => leaf_of(&config_path)?,
        },
        hub_config: auth::default_dir()?.with_file_name("nats.conf"),
        nats_conf,
        harnesses: !no_harness,
        team: team_dir(team)?,
        webhooks: match webhook_config {
            Some(path) => path,
            None => webhook::default_path()?,
        },
        home: std::env::home_dir(),
        worker: doctor::trail_worker(std::env::home_dir(), crate::service::active_colony()),
    };
    let checks =
        if service_role { Box::pin(doctor::run_service(&setup)).await } else { Box::pin(doctor::run(&setup)).await };
    let checks = checks.into_iter().filter(|check| local_role(check, service_role)).collect::<Vec<_>>();
    for check in &checks {
        if json { println!("{}", serde_json::to_string(check)?) } else { println!("{check}") }
    }
    let failed = checks.iter().filter(|c| c.status == doctor::Status::Fail).count();
    match failed {
        0 => Ok(()),
        _ => anyhow::bail!("{failed} of {} checks failed", checks.len()),
    }
}

fn local_role(check: &doctor::Check, service: bool) -> bool {
    let name = check.check.as_str();
    if service {
        !["ants", "harness", "workdir", "leaf", "outbox", "open files", "mcp"].iter().any(|part| name.starts_with(part))
    } else {
        ![
            "hub",
            "resolver",
            "store account",
            "account keys",
            "account revocations",
            "webhooks",
            "tunnel",
            "devtunnel",
            "bridge",
        ]
        .iter()
        .any(|part| name.starts_with(part))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doctor_separates_service_and_worker_machine_checks() {
        let worker = doctor::Check {
            check: "harness dev".into(),
            status: doctor::Status::Ok,
            detail: String::new(),
            fix: Vec::new(),
        };
        let service = doctor::Check {
            check: "hub stream".into(),
            status: doctor::Status::Ok,
            detail: String::new(),
            fix: Vec::new(),
        };
        assert!(local_role(&worker, false) && !local_role(&worker, true));
        assert!(local_role(&service, true) && !local_role(&service, false));
        let trail = doctor::Check { check: "trail worker".into(), ..worker };
        assert!(local_role(&trail, true) && local_role(&trail, false));
        for name in [
            "store account",
            "account keys backup",
            "account revocations bus",
            "devtunnel service",
            "devtunnel host service",
            "devtunnel token",
            "devtunnel login",
            "bridge service",
            "bridge serve service",
        ] {
            let check = doctor::Check {
                check: name.into(),
                status: doctor::Status::Ok,
                detail: String::new(),
                fix: Vec::new(),
            };
            assert!(local_role(&check, true) && !local_role(&check, false), "{name}");
        }
        let storage = doctor::Check {
            check: "storage".into(),
            status: doctor::Status::Ok,
            detail: String::new(),
            fix: Vec::new(),
        };
        assert!(local_role(&storage, false), "node checks storage");
    }

    #[test]
    fn the_leaf_node_checked_is_the_one_the_config_files_daemon_inspects() {
        let dir = ants_test_support::scratch_dir("doctor-leaf").canonicalize().unwrap();
        let leaf = |text: &str| {
            let path = dir.join("config.toml");
            std::fs::write(&path, text).unwrap();
            leaf_of(&path).unwrap()
        };
        let default = crate::node::leaf::default_path().unwrap();
        assert_eq!(leaf(""), default, "a machine of one colony");
        assert_eq!(leaf("[nats_server]\nconfig = \"managed.conf\"\n"), dir.join("managed.conf"));
        assert_eq!(leaf("leaf_config = \"mine.conf\"\n"), dir.join("mine.conf"));
        let own = leaf("auth_dir = \"colony\"\n");
        assert_eq!(own, dir.join("colony/leaf.conf"), "a colony of its own has not the machine's leaf node");
        assert_eq!(leaf("auth_dir = \"colony\"\nleaf_config = \"mine.conf\"\n"), dir.join("mine.conf"));
        assert_eq!(leaf_of(&dir.join("none.toml")).unwrap(), default, "no file");
        std::fs::write(dir.join("config.toml"), "auth_dir = [").unwrap();
        let err = format!("{:#}", leaf_of(&dir.join("config.toml")).unwrap_err());
        assert!(
            err.contains("parsing config"),
            "a config that does not parse is no reason to check another colony: {err}"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
