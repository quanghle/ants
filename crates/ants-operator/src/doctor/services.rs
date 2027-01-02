//! The services installed on the machine, and the webhooks' config file with its notification sinks.

use std::path::{Path, PathBuf};

use hyper::StatusCode;

use super::credentials::keeper_isolation_fix_for_config;
use super::{Check, Connected, NETWORK_TIMEOUT, Setup, Status, same_file};
use crate::notify;
use crate::service::{Service, Services, State};
use crate::webhook::{self, SecretSource};

/// The daemon, HTTP and keeper services of the config file, the nats-server service of the leaf node configuration,
/// and that of the local hub's configuration when there is no leaf node one, as scripts/install-units.sh installs
/// them. A nats-server
/// configuration `managed`, the `[nats_server]` config of the config file, is run by the daemon instead: its check
/// follows the daemon service, and an ants-nats service running it too fails it.
pub(super) fn check_services(setup: &Setup, services: &mut Services, managed: Option<&Path>) -> Vec<Check> {
    let daemon = ("daemon service", Service::Daemon, setup.config.as_path(), "--config");
    let server = ("HTTP service", Service::Server, setup.config.as_path(), "--server-service --config");
    let server = std::fs::read_to_string(&setup.config)
        .ok()
        .and_then(|text| toml::from_str::<toml::Value>(&text).ok())
        .and_then(|file| file.get("server").cloned())
        .is_some()
        .then_some(server);
    let nats = ("leaf node service", Service::Nats, setup.leaf_config.as_path(), "--nats-conf");
    // `ants setup` runs a local hub only on a machine with no leaf node, from the same unit.
    let hub = ("hub service", Service::Nats, setup.hub_config.as_path(), "--nats-conf");
    let hub = (setup.hub_config.exists() && !setup.leaf_config.exists()).then_some(hub);
    let other = managed
        .filter(|m| !same_file(m, &setup.leaf_config) && !same_file(m, &setup.hub_config))
        .map(|m| ("nats-server service", Service::Nats, m, "--nats-conf"));
    // Only a machine with the webhooks' config file serves them.
    let webhook = ("webhook service", Service::Webhook, setup.webhooks.as_path(), "--webhook --webhook-config");
    let webhook = setup.webhooks.exists().then_some(webhook);
    let keeper_creds = services
        .unit(Service::Keeper)
        .and_then(|unit| unit.flag("--creds").map(PathBuf::from))
        .or_else(|| (hub.is_some() && crate::auth::holds_colony(&setup.team)).then(|| setup.team.join("keeper.creds")));
    let keeper =
        keeper_creds.as_deref().map(|creds| ("keeper service", Service::Keeper, creds, "--no-daemon --keeper"));
    let mut checks: Vec<_> = [Some(daemon), server, Some(nats), hub, other, webhook, keeper]
        .into_iter()
        .flatten()
        .map(|(check, service, file, flag)| {
            if service == Service::Nats && managed.is_some_and(|m| same_file(m, file)) {
                return check_managed(setup, services, check, file);
            }
            let install = if service == Service::Keeper && crate::auth::holds_colony(&setup.team) {
                keeper_isolation_fix_for_config(&setup.team, Some(&setup.config))
            } else {
                let no_tasks =
                    service == Service::Keeper && crate::keeper::service_tasks(&setup.config).is_ok_and(|tasks| tasks);
                let flag = if service == Service::Keeper { "--no-daemon --no-nats --keeper" } else { flag };
                format!(
                    "scripts/install-units.sh {flag} {}{}",
                    file.display(),
                    if no_tasks { " --no-tasks" } else { "" }
                )
            };
            let file_shown = file.display();
            if !file.exists() {
                return Check::skip(check, format!("no {file_shown}"));
            }
            match services.state(service, file) {
                State::Unsupported => Check::skip(check, "no service manager ants installs units for here"),
                State::NotInstalled if service == Service::Keeper && crate::auth::holds_colony(&setup.team) => {
                    Check::warn(
                        check,
                        format!(
                            "none installed to run {file_shown}; run it as an OS user that cannot read {}",
                            setup.team.display()
                        ),
                        vec![install],
                    )
                }
                State::NotInstalled => Check::warn(check, format!("none installed to run {file_shown}"), vec![install]),
                State::Other(unit) => {
                    Check::warn(check, format!("{} runs another file than {file_shown}", unit.display()), vec![install])
                }
                State::Stopped(start) => {
                    Check::fail(check, format!("installed for {file_shown}, not running"), vec![start])
                }
                State::Running => Check::ok(check, format!("running {file_shown}")),
                State::Unknown(command, e) => Check::warn(check, format!("{command}: {e}"), vec![install]),
            }
        })
        .collect();
    if let Some(unit) = services.unit(Service::Keeper) {
        match crate::keeper::service_tasks(&setup.config) {
            Ok(true) if !unit.args.iter().any(|arg| arg == "--no-tasks") => {
                let path = unit.flag("--config").map(Path::new);
                let owned = path.map_or(Ok(false), crate::keeper::service_tasks);
                if !matches!(owned, Ok(true)) {
                    let fix = format!(
                        "set --config {} or --no-tasks on the standalone keeper; run exactly one task keeper",
                        setup.config.display()
                    );
                    checks.push(Check::warn(
                        "task keeper ownership",
                        "ants-server serve owns task changes, but the standalone keeper unit does not name its config",
                        vec![fix],
                    ));
                }
            }
            Ok(_) => {}
            Err(error) => checks.push(Check::fail(
                "task keeper ownership",
                format!("{}: {error:#}", setup.config.display()),
                vec![format!("correct [server] nats and creds in {}", setup.config.display())],
            )),
        }
    }
    checks
}

/// The check `check` of the nats-server running `conf` that `ants daemon` runs from the config file's `[nats_server]`:
/// as the daemon service runs, failed when an ants-nats service runs `conf` too.
fn check_managed(setup: &Setup, services: &mut Services, check: &str, conf: &Path) -> Check {
    let config = setup.config.display();
    let shown = conf.display();
    let table = format!("[nats_server] of {config}");
    if !conf.exists() {
        let fix = format!("write {shown} (`ants-node leaf config`), or correct config in {table}");
        return Check::fail(check, format!("no {shown}, the configuration {table} names"), vec![fix]);
    }
    if let State::Running | State::Stopped(_) = services.state(Service::Nats, conf) {
        let mut fix: Vec<String> = services.removal(Service::Nats).into_iter().collect();
        fix.push(format!("or remove {table}"));
        let detail =
            format!("two owners of {shown}: an ants-nats service runs it, and `ants-node daemon` too, from {table}");
        return Check::fail(check, detail, fix);
    }
    let install = format!("scripts/install-units.sh --managed-nats --config {config}");
    let managed = format!("{shown} is run by `ants-node daemon` ({table})");
    match services.state(Service::Daemon, &setup.config) {
        State::Running => Check::ok(check, format!("{managed}, whose service runs")),
        State::Stopped(start) => Check::fail(check, format!("{managed}, whose service is not running"), vec![start]),
        State::NotInstalled => Check::warn(check, format!("{managed}; no daemon service installed"), vec![install]),
        State::Other(unit) => Check::warn(
            check,
            format!("{managed}; {} runs another config file than {config}", unit.display()),
            vec![install],
        ),
        State::Unsupported => Check::skip(check, format!("{managed}; no service manager ants installs units for here")),
        State::Unknown(command, e) => Check::warn(check, format!("{managed}; {command}: {e}"), vec![install]),
    }
}

/// The command starting the nats-server running `conf`, for a check finding it down: the daemon's, when it runs `conf`
/// from `[nats_server]` (the config file's `managed`), else the nats-server service's.
pub(super) fn start_server(setup: &Setup, conf: &Path, managed: Option<&Path>) -> String {
    let config = setup.config.display();
    if managed.is_some_and(|m| same_file(m, conf)) {
        return match Services::active().state(Service::Daemon, &setup.config) {
            State::Stopped(start) => start,
            State::Running => format!(
                "the log of `ants-node daemon` tells why the nats-server of [nats_server] in {config} is down \
                 (~/Library/Logs/ants/daemon.log on macOS, journalctl --user -u ants-daemon on Linux)"
            ),
            _ => format!(
                "ants-node daemon --config {config} starts it ([nats_server]), or scripts/install-units.sh --managed-nats \
                 to run the daemon as a service"
            ),
        };
    }
    match Services::active().state(Service::Nats, conf) {
        State::Stopped(start) => start,
        _ => format!("nats-server -c {}, or scripts/install-units.sh to run it as a service", conf.display()),
    }
}

/// The webhooks' config file at `path`, when it is there: its secret files, present and private to their owner, the
/// file itself as `ants webhook serve` reads it, the programs of its exec sinks, and whether `public_url` reaches it.
pub(super) async fn check_webhooks(path: &Path) -> Vec<Check> {
    if !path.exists() {
        return Vec::new();
    }
    let shown = path.display();
    let refused = || format!("correct {shown}; `ants-server webhook serve --config {shown}` refuses it as it is");
    let outline = match webhook::outline(path) {
        Ok(outline) => outline,
        Err(e) => return vec![Check::fail("webhooks", format!("{e:#}"), vec![refused()])],
    };
    let mut checks = Vec::new();
    let mut unset = Vec::new();
    for (what, source) in &outline.secrets {
        match source {
            SecretSource::File(file) => {
                let fix = format!("write the secret into {} (mode 0600)", file.display());
                match private_file(file, fix) {
                    Ok(_) => {}
                    Err(problem) => checks.push(problem.named("webhook secrets", what, Status::Fail)),
                }
            }
            SecretSource::Env(var) if std::env::var_os(var).is_none() => unset.push((what, var)),
            SecretSource::Env(_) => {}
        }
    }
    let files = outline.secrets.iter().filter(|(_, s)| matches!(s, SecretSource::File(_))).count();
    if checks.is_empty() && files > 0 {
        checks.push(Check::ok("webhook secrets", format!("{files} secret files of {shown}, each with mode 0600")));
    }
    for (what, var) in &unset {
        let detail =
            format!("{what}: {var} is not set here; only the environment of `ants-server webhook serve` may hold it");
        checks.push(Check::warn("webhook secrets", detail, vec![format!("export {var}, or name a secret_file")]));
    }
    if checks.iter().any(|c| c.status != Status::Ok) {
        checks.push(Check::skip("webhooks", format!("{shown} not read: its secrets are not all readable here")));
    } else {
        checks.push(match webhook::Config::read(path) {
            Ok(config) => {
                let humans: Vec<&str> = config.humans.iter().map(|h| h.name.as_str()).collect();
                let hooks = config.webhooks.len();
                match humans.as_slice() {
                    [] => Check::ok("webhooks", format!("{shown} lists {hooks} webhooks and no human to notify")),
                    _ => Check::ok(
                        "webhooks",
                        format!(
                            "{shown} lists {hooks} webhooks and notifies {}; `ants-server webhook notify-test HUMAN` tries \
                             each sink",
                            humans.join(", ")
                        ),
                    ),
                }
            }
            Err(e) => Check::fail("webhooks", format!("{e:#}"), vec![refused()]),
        });
    }
    checks.extend(outline.commands.iter().map(|(what, program)| check_command(what, program)));
    if let Some(public_url) = &outline.public_url {
        checks.push(check_public_url(public_url).await);
    }
    checks
}

/// For each webhook starting a trail, whether the trail is saved: in the colony, read over `connected`, else in
/// `local`, the directory of this machine's trails, which serves a conductor running here.
pub(super) async fn check_webhook_trails(
    webhooks: &[webhook::Webhook],
    connected: Option<&Connected>,
    local: &Path,
) -> Vec<Check> {
    let mut checks = Vec::new();
    for hook in webhooks {
        let Some(trail) = hook.trail.as_ref().and_then(|start| start.trail.as_ref()) else { continue };
        let check = format!("webhook {} trail", hook.name);
        let file = local.join(format!("{trail}.py"));
        let colony = match connected {
            Some(connected) => crate::trails::saved::get(&connected.js, trail).await.map_err(|e| format!("{e:#}")),
            None => Err("not connected".to_owned()),
        };
        checks.push(match colony {
            Ok(Some(_)) => Check::ok(check, format!("starts trail {trail}, saved in the colony")),
            _ if file.is_file() => Check::ok(check, format!("starts trail {trail}, saved in {}", file.display())),
            Ok(None) => Check::fail(
                check,
                format!(
                    "starts trail {trail}, saved neither in the colony nor in {}: each event's run fails",
                    local.display()
                ),
                vec![format!("ants trail save FILE --name {trail}")],
            ),
            Err(e) => Check::skip(
                check,
                format!("trail {trail} is not in {}, and the colony's saved trails are unread: {e}", local.display()),
            ),
        });
    }
    checks
}

/// Whether the program of an exec sink is there to run: an executable file at its path, or one on `PATH` here.
fn check_command(what: &str, program: &str) -> Check {
    let check = "notify commands";
    let executable = |path: &Path| {
        let Ok(metadata) = std::fs::metadata(path) else { return false };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
        }
        #[cfg(not(unix))]
        metadata.is_file()
    };
    if program.contains(std::path::is_separator) {
        return if executable(Path::new(program)) {
            Check::ok(check, format!("{what}: {program} is executable"))
        } else {
            Check::fail(
                check,
                format!("{what}: {program} is no executable file"),
                vec![format!("put the program at {program} and chmod +x it, or correct command")],
            )
        };
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    match std::env::split_paths(&path).map(|dir| dir.join(program)).find(|p| executable(p)) {
        Some(found) => Check::ok(check, format!("{what}: {program} is {} here", found.display())),
        None => Check::warn(
            check,
            format!("{what}: {program} is not on PATH here"),
            vec![format!("give the full path of {program} in command")],
        ),
    }
}

/// Whether `public_url`, the approval links' address, reaches `ants webhook serve`: its page for a link without a
/// query.
async fn check_public_url(public_url: &str) -> Check {
    let check = "public_url";
    let url = format!("{}{}", public_url.trim_end_matches('/'), notify::APPROVAL_PATH);
    let fix = || {
        vec![format!(
            "route {public_url} to `ants-server webhook serve` (its listen address and path), or correct public_url"
        )]
    };
    match notify::probe_links(public_url, NETWORK_TIMEOUT).await {
        Ok((StatusCode::BAD_REQUEST, page)) if page.contains("The link is incomplete.") => {
            Check::ok(check, format!("{url} answers as `ants-server webhook serve` does"))
        }
        Ok((status, _)) => {
            Check::warn(check, format!("{url} answered {status}, not as `ants-server webhook serve` does"), fix())
        }
        Err(e) => Check::warn(check, format!("{url}: {e:#}; approval links from notices may not open"), fix()),
    }
}

/// Why a secret file does not do: its check's detail and fix, and how bad it is.
pub(super) struct Problem {
    detail: String,
    fix: String,
    /// The file is there, readable by others.
    exposed: bool,
}

impl Problem {
    /// The check `check` of the file holding `what`: `exposed` warns or fails as `status` says.
    pub(super) fn named(self, check: &str, what: &str, exposed: Status) -> Check {
        let status = if self.exposed { exposed } else { Status::Fail };
        Check::new(check, status, format!("{what}: {}", self.detail), vec![self.fix])
    }
}

/// The modification time of `file`, a regular file only its owner may read; else what to do about it, `write`
/// when it is missing.
pub(super) fn private_file(file: &Path, write: String) -> Result<std::fs::Metadata, Problem> {
    let shown = file.display();
    let metadata = match std::fs::metadata(file) {
        Ok(metadata) if metadata.is_file() => metadata,
        Ok(_) => return Err(Problem { detail: format!("{shown} is not a file"), fix: write, exposed: false }),
        Err(e) => return Err(Problem { detail: format!("{shown}: {e}"), fix: write, exposed: false }),
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = metadata.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            let detail = format!("{shown} has mode {mode:04o}, readable by others");
            return Err(Problem { detail, fix: format!("chmod 600 {shown}"), exposed: true });
        }
    }
    Ok(metadata)
}
