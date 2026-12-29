//! `ants doctor`: check a machine's ants setup end to end, reporting each check with the command that fixes it.
//!
//! It changes nothing: the hub's stream and buckets are looked up ([`hub::check`]), not created when missing as the
//! first connection of other commands does, and only the requests the credentials
//! allow are made, so none just times out. Every network check has a timeout; a harness handshake has its own.
//!
//! [`hub::check`]: ants_daemon::hub::check

use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_daemon::config;
use ants_daemon::harness::{self, Harnesses};
use ants_daemon::secrets::creds;
use ants_proto::{ColonyEntry, JsDomain, UserId};
use async_nats::jetstream;
use serde::Serialize;

use self::ants::{
    check_ants, check_bypassed, check_caps, check_conditions_and_watchers, check_git_helpers, check_host,
    check_machine_name, check_mcp_sockets, check_open_files, check_reactions, check_sense_kept, check_sense_logs,
    check_shared_workdirs, check_trail_gates, check_trail_saves, check_turn_budgets,
};
use self::channels::check_channels;
use self::credentials::{check_backup, check_cli_creds, check_keeper_isolation_for_config, check_revocations};
use self::humans::check_config_humans;
use self::leaf_node::{Leaf, check_leaf, check_uplink_keys};
use self::moves::check_moves;
use self::schedules::check_schedules;
use self::server::{check_resolver, check_storage, check_store_account, reach};
use self::services::{check_services, check_webhook_trails, check_webhooks};
use self::summaries::check_summary_tokens;
use self::tasks::{check_task_changes, check_tasks};
use self::teams::{check_team_changes, check_teams};
pub use self::trails::trail_worker;
use self::trails::{check_map, check_navigator, check_runs, check_worker};
use self::transports::{check_transports, installed_transports, same_address};
use self::updates::{check_update, latest_release};
use self::web::check_web_listeners;
use self::worktrees::check_worktrees;
use crate::auth;
use crate::people::humans::{Me, Rights};
use crate::service::Services;
use crate::webhook;

mod ants;
mod channels;
mod colony;
mod credentials;
mod humans;
mod leaf_node;
mod moves;
mod schedules;
mod server;
mod services;
mod summaries;
mod tasks;
mod teams;
mod trails;
mod transports;
mod updates;
mod web;
mod worktrees;

/// How long a network check may take.
const NETWORK_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Ok,
    Warn,
    Fail,
    /// The check could not run, for the reason its detail gives.
    Skip,
}

/// The outcome of one check, with the commands fixing a warning or a failure.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Check {
    pub check: String,
    pub status: Status,
    pub detail: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub fix: Vec<String>,
}

impl Check {
    fn new(check: impl Into<String>, status: Status, detail: impl Into<String>, fix: Vec<String>) -> Self {
        Self { check: check.into(), status, detail: detail.into(), fix }
    }

    fn ok(check: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::new(check, Status::Ok, detail, Vec::new())
    }

    fn skip(check: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::new(check, Status::Skip, detail, Vec::new())
    }

    fn warn(check: impl Into<String>, detail: impl Into<String>, fix: Vec<String>) -> Self {
        Self::new(check, Status::Warn, detail, fix)
    }

    fn fail(check: impl Into<String>, detail: impl Into<String>, fix: Vec<String>) -> Self {
        Self::new(check, Status::Fail, detail, fix)
    }
}

impl fmt::Display for Check {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let status = match self.status {
            Status::Ok => "ok",
            Status::Warn => "warn",
            Status::Fail => "fail",
            Status::Skip => "skip",
        };
        write!(f, "{status:<5} {}: {}", self.check, self.detail)?;
        for fix in &self.fix {
            write!(f, "\n      fix: {fix}")?;
        }
        Ok(())
    }
}

/// What to check: the connection the CLI resolved, and the machine's files.
pub struct Setup {
    pub nats: String,
    pub creds: Option<PathBuf>,
    pub js_domain: Option<JsDomain>,
    /// Whom the CLI acts as without credentials.
    pub human: Option<UserId>,
    /// The config file of the machine's ants.
    pub config: PathBuf,
    /// The leaf node configuration of `ants leaf config`.
    pub leaf_config: PathBuf,
    /// The local hub's nats-server configuration of `ants setup`, whose service is checked when it is there and the
    /// leaf node configuration is not.
    pub hub_config: PathBuf,
    /// A nats-server configuration elsewhere, `--nats-conf`, whose WebSocket listener is checked too.
    pub nats_conf: Option<PathBuf>,
    /// Whether to start each harness for an ACP handshake.
    pub harnesses: bool,
    /// The auth directory of `ants auth`, whose system account key, when it is there, asks the hub how it keeps
    /// pushed accounts.
    pub team: PathBuf,
    /// The config file of `ants webhook serve`, checked when it is there.
    pub webhooks: PathBuf,
    /// The home directory whose installed services are checked; None for none.
    pub home: Option<PathBuf>,
    /// The `ants` a daemon here starts as its trail worker, `ants subprocess` ([`trail_worker`]); None leaves it
    /// unchecked.
    pub worker: Option<PathBuf>,
}

/// Whether `ants keeper` answers each ant's team changes and task changes, asked at once.
async fn check_changes(ants: &[config::Ant], setup: &Setup) -> Vec<Check> {
    let (teams, tasks) = tokio::join!(
        check_team_changes(ants, setup, NETWORK_TIMEOUT),
        check_task_changes(ants, setup, NETWORK_TIMEOUT)
    );
    [teams, tasks].concat()
}

/// The service's own diagnostics; the node's daemon, harnesses and per-ant files are not service checks.
pub async fn run_service(setup: &Setup) -> Vec<Check> {
    let now = auth::now().unwrap_or_default();
    let mut checks = Vec::new();
    let loaded = check_config(&setup.config, &mut checks);
    checks.extend(check_service_config(&setup.config));
    let identity = check_cli_creds(setup, now, &mut checks);
    let leaf = Leaf::read(&setup.leaf_config);
    let managed = loaded.as_ref().and_then(|l| l.nats_server.as_ref()).map(|n| n.config.as_path());
    let through_leaf =
        leaf.as_ref().and_then(|l| l.as_ref().ok()).is_some_and(|l| same_address(&setup.nats, &l.listen));
    let (reached, connected) =
        reach(setup, identity.as_ref(), leaf.as_ref().and_then(|l| l.as_ref().ok()), managed).await;
    checks.extend(reached);
    checks.extend(check_storage(connected.as_ref(), setup, loaded.as_ref().map_or_default(|l| l.storage)).await);
    checks.push(check_resolver(setup, through_leaf).await);
    checks.push(check_store_account(setup, through_leaf).await);
    checks.extend(check_backup(&setup.team));
    checks.extend(check_revocations(&setup.team, now));
    let mut services = Services::under(setup.home.clone()).colony(crate::service::active_colony());
    let local = check_services(setup, &mut services, managed);
    let transports = installed_transports(&mut services);
    checks.extend(local.into_iter().filter(|check| check.check != "daemon service"));
    checks.extend(check_web_listeners(setup, managed));
    checks.extend(check_webhooks(&setup.webhooks).await);
    checks.extend(check_transports(transports, now).await);
    checks
}

/// Run every check, in order: the config file, the CLI's credentials, the server, JetStream, the hub's stream and
/// buckets, the versions of ants running across the colony, the JetStream storage, each ant's credentials, harness,
/// workdir, reactions responder, trail saves, team changes and task changes, the moves of ants between
/// machines stuck and the homes they left here, the trail worker and the runs of trails stuck, the team
/// directory, the CLI's human's task changes and the task boards (teams without a lead, tasks assigned to ants no daemon
/// serves, stalled and overdue tasks) and the trail rule switched off or mostly skipped, the channels, the humans the config file names, the hub's account resolver and store account, the
/// account keys' backup, the leaf node and outbox, the installed services, the WebSocket listeners' origins, the
/// webhooks' config file and notification sinks, the config file's schedules (one firing no more or sending to an ant
/// no daemon serves), the harnesses of the summary ant served here reporting the tokens `summaries = "ahead"` counts,
/// and the Dev
/// Tunnel and HTTPS bridge services installed.
#[expect(clippy::too_many_lines, reason = "each check of ants doctor in turn")]
pub async fn run(setup: &Setup) -> Vec<Check> {
    let now = auth::now().unwrap_or_default();
    let mut checks = Vec::new();
    let loaded = check_config(&setup.config, &mut checks);
    let identity = check_cli_creds(setup, now, &mut checks);
    let leaf = Leaf::read(&setup.leaf_config);
    let ants = loaded.as_ref().map_or_default(|l| l.ants.as_slice());
    // The nats-server configuration `ants daemon` runs itself, from `[nats_server]`.
    let managed = loaded.as_ref().and_then(|l| l.nats_server.as_ref()).map(|n| n.config.as_path());
    let reach = reach(setup, identity.as_ref(), leaf.as_ref().and_then(|l| l.as_ref().ok()), managed);
    let ants_checked = async {
        match &loaded {
            Some(loaded) => check_ants(&loaded.ants, &loaded.harnesses, setup, now).await,
            None => vec![Check::skip("ants", "no config file read: no ants to check")],
        }
    };
    let through_leaf =
        leaf.as_ref().and_then(|l| l.as_ref().ok()).is_some_and(|l| same_address(&setup.nats, &l.listen));
    let resolver = check_resolver(setup, through_leaf);
    let reactions = check_reactions(ants, setup, NETWORK_TIMEOUT);
    let trail_saves = check_trail_saves(ants, setup, NETWORK_TIMEOUT);
    let changes = check_changes(ants, setup);
    let auto_update = loaded.as_ref().map_or_default(|l| l.auto_update);
    let latest = latest_release(auto_update);
    let worker = async {
        match (&loaded, &setup.worker) {
            (None, _) => Check::skip("trail worker", "no config file read: no daemon here conducts runs"),
            (Some(loaded), _) if loaded.ants.is_empty() => {
                Check::skip("trail worker", "no ants served here: no daemon here conducts runs")
            }
            (Some(_), None) => Check::skip("trail worker", "no ants executable found to start as the worker"),
            (Some(_), Some(program)) => check_worker(program, ants_trail::GRACE).await,
        }
    };
    let ((reached, connected), ants_checked, resolver, reactions, trail_saves, changes, latest, worker) =
        tokio::join!(reach, ants_checked, resolver, reactions, trail_saves, changes, latest, worker);
    checks.extend(check_update(auto_update, latest, connected.as_ref()).await);
    checks.extend(reached);
    let settings = loaded.as_ref().map_or_default(|l| l.storage);
    checks.extend(check_storage(connected.as_ref(), setup, settings).await);
    checks.extend(ants_checked);
    let hostname = ants_daemon::colony::machine().await;
    let host = loaded.as_ref().map(|l| &l.host);
    checks.extend(host.map(|host| check_host(host, ants, &hostname, now)));
    let read_colony = connected.as_ref().and_then(|c| c.colony.as_ref().ok()).map(Vec::as_slice);
    let colony = read_colony.unwrap_or_default();
    // Without a config file read, the host settings an ant described by flags goes by.
    let unread;
    let kept_host = match host {
        Some(host) => host,
        None => {
            unread = config::Summary::load(&setup.config).map_or_default(|s| s.host);
            &unread
        }
    };
    checks.extend(check_moves(connected.as_ref(), ants, &kept_host.named(&hostname), setup.home.as_deref()).await);
    checks.extend(check_sense_kept(kept_host, ants, &hostname, colony, chrono::Utc::now()));
    checks.extend(host.and_then(|host| check_machine_name(host, &hostname)));
    checks.extend(check_shared_workdirs(ants, &setup.config));
    checks.extend(check_git_helpers(ants, &setup.config, |name: &str| std::env::var_os(name)));
    checks.extend(check_mcp_sockets(ants, &setup.config));
    checks.extend(check_open_files(ants, ants_daemon::limits::files::reachable()));
    checks.extend(check_sense_logs(ants));
    checks.extend(check_worktrees(ants, loaded.as_ref().map(|l| l.dirs.homes.as_path()), chrono::Utc::now()));
    checks.extend(check_conditions_and_watchers(ants));
    checks.extend(check_turn_budgets(ants));
    checks.extend(reactions);
    checks.extend(trail_saves);
    checks.extend(changes);
    let webhooks = setup.webhooks.exists().then(|| webhook::Config::read(&setup.webhooks).ok()).flatten();
    let webhooks = webhooks.as_ref().map_or_default(|c| c.webhooks.as_slice());
    if let Some(loaded) = &loaded {
        checks.extend(check_bypassed(loaded, webhooks));
        checks.extend(check_caps(loaded));
        checks.extend(check_trail_gates(loaded));
        let summaries = config::CliDefaults::load(&setup.config).map_or_default(|cli| cli.summaries);
        checks.extend(check_summary_tokens(loaded, &summaries));
        checks.extend(check_schedules(&loaded.schedules, read_colony, chrono::Utc::now()));
    }
    checks.push(worker);
    checks.extend(check_runs(connected.as_ref(), chrono::Utc::now()).await);
    checks.extend(check_map(connected.as_ref(), chrono::Utc::now()).await);
    checks.extend(check_navigator(connected.as_ref(), setup).await);
    if let Ok(local) = crate::trails::saved::local_dir() {
        checks.extend(check_webhook_trails(webhooks, connected.as_ref(), &local).await);
    }
    checks.extend(check_teams(connected.as_ref(), setup, chrono::Utc::now()).await);
    let human = identity.as_ref().filter(|i| i.finding.is_some()).map(|i| &i.me).filter(|me| me.role.is_human());
    checks.extend(check_tasks(connected.as_ref(), human, setup, ants).await);
    checks.extend(check_channels(connected.as_ref(), setup).await);
    checks.extend(check_config_humans(connected.as_ref(), loaded.as_ref(), &setup.config).await);
    checks.push(resolver);
    // After the CLI's connection, which has the hub load the bus's account if no member connected yet.
    checks.push(check_store_account(setup, through_leaf).await);
    checks.extend(check_backup(&setup.team));
    checks.extend(check_revocations(&setup.team, now));
    checks.push(check_uplink_keys(setup, leaf.as_ref().and_then(|l| l.as_ref().ok()), through_leaf).await);
    checks.extend(check_leaf(setup, leaf, ants, human, connected.as_ref(), managed, now).await);
    let (services, transports, keeper_installed) = {
        let mut services = Services::under(setup.home.clone()).colony(crate::service::active_colony());
        let keeper = services.unit(crate::service::Service::Keeper).is_some();
        (check_services(setup, &mut services, managed), installed_transports(&mut services), keeper)
    };
    checks.extend(services);
    checks.extend(check_keeper_isolation_for_config(&setup.team, keeper_installed, Some(&setup.config)));
    checks.extend(check_web_listeners(setup, managed));
    checks.extend(check_webhooks(&setup.webhooks).await);
    checks.extend(check_transports(transports, now).await);
    checks
}

/// Whether `a` and `b` name the same file: their canonical paths when both are there, else their absolute paths.
pub(crate) fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => std::path::absolute(a).ok().is_some_and(|a| std::path::absolute(b).is_ok_and(|b| a == b)),
    }
}

/// Who the CLI connects as.
struct Identity {
    me: Me,
    rights: Rights,
    /// None without credentials.
    finding: Option<creds::Finding>,
}

/// A connection to the server, as [`Identity`].
struct Connected {
    js: jetstream::Context,
    rights: Rights,
    /// The colony's entries, else why they are unread.
    colony: Result<Vec<ColonyEntry>, String>,
}

fn check_config(path: &Path, checks: &mut Vec<Check>) -> Option<config::Loaded> {
    if !path.exists() {
        checks.push(Check::skip("config", format!("no config file at {}: no ants on this machine", path.display())));
        return None;
    }
    match config::load(path) {
        Ok(loaded) => {
            let names: Vec<&str> = loaded.ants.iter().map(|ant| ant.name.as_str()).collect();
            let elsewhere: String = loaded
                .elsewhere
                .iter()
                .map(|left| {
                    format!(
                        "; the built-in {name}, without credentials at {} here, is left to another machine, unless \
                         served with credentials kept elsewhere: ants daemon --config {} --ant {name} --creds CREDS",
                        left.creds.display(),
                        path.display(),
                        name = left.ant.name,
                    )
                })
                .collect();
            if names.is_empty() && loaded.host.creds.is_none() {
                let detail = format!(
                    "{} lists no ants to serve here, as on a machine where only humans run the CLI{elsewhere}",
                    path.display()
                );
                checks.push(Check::ok("config", detail));
            } else if names.is_empty() {
                let detail = format!("{} lists no ants{elsewhere}", path.display());
                let fix = format!("add an [[ant]] to {}, or copy a built-in ant's credentials here", path.display());
                checks.push(Check::fail("config", format!("{detail}: nothing to serve here"), vec![fix]));
            } else {
                let detail = format!("{} lists {}{elsewhere}", path.display(), names.join(", "));
                checks.push(Check::ok("config", detail));
            }
            for warning in &loaded.warnings {
                let fix = vec![format!("correct {}", path.display())];
                checks.push(Check::warn("config", warning.clone(), fix));
            }
            Some(loaded)
        }
        Err(e) => {
            let mut fix = vec![format!("correct {}; `ants daemon --config {0}` refuses it as it is", path.display())];
            if harness::Unset::caused(&e) {
                let builtin = Harnesses::builtin().names().collect::<Vec<_>>().join(", ");
                fix.insert(
                    0,
                    format!(
                        "add `harness = \"NAME\"` at the top of {}, NAME a built-in harness ({builtin}) or a \
                         [harnesses.NAME] table; `ants setup` lists the ones installed here",
                        path.display()
                    ),
                );
            }
            checks.push(Check::fail("config", format!("{e:#}"), fix));
            None
        }
    }
}

fn check_service_config(path: &Path) -> Vec<Check> {
    let mut checks = Vec::new();
    let Ok(text) = std::fs::read_to_string(path) else { return checks };
    let Ok(config) = toml::from_str::<toml::Table>(&text) else { return checks };
    let Some(server) = config.get("server") else { return checks };
    let Some(server) = server.as_table() else {
        checks.push(Check::fail("service config", "[server] must be a table", vec!["correct [server]".into()]));
        return checks;
    };
    if let Some(listen) = server.get("listen").and_then(toml::Value::as_str) {
        if listen.parse::<std::net::SocketAddr>().is_err() {
            checks.push(Check::fail(
                "service listener",
                format!("invalid listener {listen}"),
                vec!["set [server] listen to an IP:port".into()],
            ));
        } else {
            checks.push(Check::ok("service listener", listen.to_owned()));
        }
    }
    for key in ["tls_cert", "tls_key"] {
        if let Some(value) = server.get(key).and_then(toml::Value::as_str) {
            let file = Path::new(value);
            let file = if file.is_absolute() {
                file.to_path_buf()
            } else {
                path.parent().unwrap_or_else(|| Path::new(".")).join(file)
            };
            if file.is_file() {
                checks.push(Check::ok(format!("service {key}"), file.display().to_string()));
            } else {
                checks.push(Check::fail(
                    format!("service {key}"),
                    format!("{} is missing", file.display()),
                    vec![format!("install [server] {key}")],
                ));
            }
        }
    }
    if let Some(origins) = server.get("allowed_origins").and_then(toml::Value::as_array) {
        let mut seen = std::collections::BTreeSet::new();
        for origin in origins.iter().filter_map(toml::Value::as_str) {
            if !origin.starts_with("http://") && !origin.starts_with("https://")
                || origin.split_once("://").is_none_or(|(_, rest)| rest.is_empty() || rest.contains(['/', '?', '#']))
                || !seen.insert(origin)
            {
                checks.push(Check::fail(
                    "service allowed origins",
                    format!("invalid or repeated origin {origin}"),
                    vec!["use distinct http(s) origins without a path".into()],
                ));
            }
        }
    }
    checks
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod service_config_tests {
    use super::*;

    #[test]
    fn service_config_checks_listener_certificate_key_and_origins() {
        let dir = ants_test_support::scratch_dir("doctor-service-config");
        let file = dir.join("service.toml");
        std::fs::write(&file, "[server]\nlisten = 'not-an-address'\ntls_cert = 'missing.crt'\ntls_key = 'missing.key'\nallowed_origins = ['https://good.example', 'https://bad.example/path']\n").unwrap();
        let checks = check_service_config(&file);
        assert_eq!(checks.len(), 4);
        assert!(checks.iter().all(|check| check.status == Status::Fail));
        ants_test_support::remove_scratch(&dir);
    }
}
