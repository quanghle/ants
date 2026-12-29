//! `ants setup`: bring up ants on a single machine, step by step, each step left alone when already done: the
//! harness of a new config file ([`pick`]), a local nats-server with JetStream and its service ([`nats`]), the hub's
//! stream and buckets (`ants init`), the config file with the messenger and optionally one ant ([`config`]), the
//! harness check, the machine's host credentials, the daemon and keeper services, the shell completions, and last
//! `ants doctor`.
//! It never overwrites a file: one already there is reported and kept.
//!
//! The daemon is the nats-server's only owner when the config file names `[nats_server]`; `--managed-nats` also adds
//! that table to a new config file. No nats-server service is installed, and the hub's stream and buckets wait for the
//! daemon service to start it.

mod config;
mod nats;
mod pick;

use std::io::IsTerminal as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use ants_daemon::config::Summary;
use ants_daemon::harness;
use ants_native::completions::Shell;
use ants_proto::UserId;
use anyhow::{Context as _, Result, bail};

use crate::cmd::harness::HarnessPick;
use crate::connection::Connection;
use crate::node::natsd::bundled;
use crate::service::{self, Action, Installed, Outcome, Service, Services, Values};
use crate::{auth, doctor};

#[derive(clap::Args, Debug)]
pub struct SetupArgs {
    /// Also list this ant in the config file (lowercase letters, digits and '-'), working in --workdir.
    #[arg(long, value_name = "NAME", requires = "workdir")]
    pub ant: Option<UserId>,
    /// The working directory of --ant.
    #[arg(long, value_name = "DIR", requires = "ant")]
    pub workdir: Option<PathBuf>,
    /// The harness of a new config file, its top-level `harness`: built in (`copilot`, `claude`, `codex`,
    /// `antigravity`) or defined under `[harnesses.NAME]` (default: the only built-in one installed, else asked for
    /// on a terminal).
    #[arg(long)]
    pub harness: Option<String>,
    /// Config file of the machine's ants (default: ~/.ants/config.toml).
    #[arg(long, env = "ANTS_CONFIG")]
    pub config: Option<PathBuf>,
    /// The default human a new config file names, its top-level `human`, who gets escalations of threads with no
    /// owner and whom the CLI acts as without credentials (default: the config's `human` or ANTS_HUMAN, else the
    /// login name).
    #[arg(long, value_name = "NAME")]
    pub human: Option<UserId>,
    /// nats-server binary for its service, or with --managed-nats the `command` of `[nats_server]` (default: the one
    /// beside the ants executable, in ~/.ants/bin or on PATH, else the pinned release downloaded into ~/.ants/bin).
    #[arg(long, value_name = "PATH")]
    pub nats_server: Option<PathBuf>,
    /// Have `ants daemon` run the local nats-server: a new config file gets a `[nats_server]` table naming its
    /// configuration; an existing table is honored with or without this flag, with no nats-server service installed.
    #[arg(long)]
    pub managed_nats: bool,
    /// Install and start no services; print how to start nats-server, or with --managed-nats the daemon, instead.
    #[arg(long)]
    pub no_services: bool,
    /// Skip starting the harness for an ACP handshake.
    #[arg(long)]
    pub no_harness: bool,
    /// Install no shell completions.
    #[arg(long)]
    pub no_completions: bool,
    /// Only say what each step would do; write, start and check nothing.
    #[arg(long)]
    pub dry_run: bool,
}

/// What came of a step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mark {
    Done,
    /// Already done before.
    Exists,
    Skip,
    Fail,
}

/// How setup found or added the daemon's nats-server.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Managed {
    /// No managed server: the config file there has no `[nats_server]` for it.
    Off,
    /// The new config file's `[nats_server]` is to name this nats-server configuration.
    New(PathBuf),
    /// The config file there names it in its `[nats_server]` already.
    Kept,
}

/// The steps' outcomes, printed as they come.
struct Report {
    dry_run: bool,
    failed: usize,
    #[cfg(test)]
    lines: Vec<String>,
}

impl Report {
    fn step(&mut self, mark: Mark, step: &str, detail: impl std::fmt::Display) {
        let mark = match mark {
            Mark::Done if self.dry_run => "would",
            Mark::Done => "done",
            Mark::Exists => "exists",
            Mark::Skip => "skip",
            Mark::Fail => {
                self.failed += 1;
                "fail"
            }
        };
        let line = format!("{mark:<6} {step}: {detail}");
        println!("{line}");
        #[cfg(test)]
        self.lines.push(line);
    }
}

/// Where `ants setup` writes and looks.
struct Paths {
    home: PathBuf,
    /// The config file of the machine's ants.
    config: PathBuf,
    /// The configuration of the machine's leaf node, its nats-server when there is one.
    leaf_conf: PathBuf,
    /// The configuration of the local nats-server set up otherwise.
    nats_conf: PathBuf,
    /// The auth directory, holding the account keys on the machine that holds them.
    auth: PathBuf,
}

/// What the steps share: the report they add to, the flags, the server, the machine's services and the paths.
struct Steps<'a> {
    report: Report,
    args: &'a SetupArgs,
    connection: &'a Connection<'a>,
    services: Services,
    paths: &'a Paths,
}

fn insert_config(file: &str, offset: usize, line: &str) -> String {
    let (before, after) = file.split_at(offset);
    let newline = if file.contains("\r\n") { "\r\n" } else { "\n" };
    let separator = if before.is_empty() || before.ends_with('\n') { "" } else { newline };
    let line = line.replace('\n', newline);
    format!("{before}{separator}{line}{newline}{after}")
}

fn server_header(line: &str) -> bool {
    let line = line.split('#').next().unwrap_or_default().trim();
    let Some(inner) = line.strip_prefix('[').and_then(|line| line.strip_suffix(']')) else { return false };
    matches!(inner.trim(), "server" | "\"server\"" | "'server'")
}

fn replace_config(path: &Path, text: &str) -> Result<()> {
    use std::io::Write as _;
    let path = std::fs::canonicalize(path).with_context(|| format!("resolving {}", path.display()))?;
    let name = path.file_name().context("config names no file")?;
    let mut temporary = name.to_owned();
    temporary.push(format!(".{}.tmp", uuid::Uuid::new_v4()));
    let temporary = path.with_file_name(temporary);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .with_context(|| format!("creating {}", temporary.display()))?;
    let written = (|| -> Result<()> {
        file.set_permissions(std::fs::metadata(&path)?.permissions())?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        Ok(())
    })();
    drop(file);
    let written = written
        .and_then(|()| std::fs::rename(&temporary, &path).with_context(|| format!("replacing {}", path.display())));
    if let Err(error) = &written
        && let Err(cleanup) = std::fs::remove_file(&temporary)
        && cleanup.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(%error, %cleanup, path = %temporary.display(), "removing temporary setup config");
    }
    written
}

/// The login name of the user running the command, when it is a user name.
fn login_name() -> Option<UserId> {
    let name = std::env::var("USER").or_else(|_| std::env::var("USERNAME")).ok()?;
    name.to_lowercase().parse().ok()
}

/// Run the steps of `ants setup`, then `ants doctor`; fail when a step or a check fails.
pub async fn run(connection: &Connection<'_>, args: SetupArgs) -> Result<()> {
    let home = std::env::home_dir().context("no home directory")?;
    let config = match &args.config {
        Some(path) => std::path::absolute(path)?,
        None => ants_daemon::config::default_path()?,
    };
    let leaf_conf = crate::node::leaf::default_path()?;
    let auth = auth::default_dir()?;
    let nats_conf = auth.with_file_name("nats.conf");
    let paths = Paths { home, config, leaf_conf, nats_conf, auth };
    let human = args.human.clone().or_else(|| connection.human.cloned()).or_else(login_name).context(
        "no default human: name one with --human NAME (lowercase letters, digits and '-'), as the login name is no \
         user name",
    )?;
    let connection = &Connection { human: Some(&human), ..*connection };
    let report = Report {
        dry_run: args.dry_run,
        failed: 0,
        #[cfg(test)]
        lines: Vec::new(),
    };
    let mut steps = Steps { report, args: &args, connection, services: Services::local(), paths: &paths };
    let harness = steps.pick_harness()?;

    let listen = nats::local_listen(connection.nats);
    let (started, managed) = match &listen {
        None if args.managed_nats => {
            steps.report.step(
                Mark::Fail,
                "nats-server",
                format!("{} is not on this machine, and --managed-nats runs a local nats-server", connection.nats),
            );
            bail!(
                "--managed-nats needs a server on this machine (nats://127.0.0.1:PORT): give --nats, or drop \
                 --managed-nats"
            );
        }
        None => {
            steps.report.step(
                Mark::Skip,
                "nats-server",
                format!("{} is not on this machine: no local nats-server set up", connection.nats),
            );
            (false, Managed::Off)
        }
        Some(listen) => steps.local_nats(listen).await?,
    };
    if started && !args.dry_run {
        nats::wait_listening(listen.as_deref().unwrap_or_default()).await;
    }

    // The daemon starts a managed nats-server: only once its service runs is there one to set up.
    let after_daemon = managed != Managed::Off;
    if !after_daemon {
        steps.init(listen.as_deref(), false).await;
    }
    let appended = steps.config_file(harness.as_deref(), &managed);
    steps.harness_check(harness).await;
    steps.host_creds().await;
    let restart = matches!(managed, Managed::New(_));
    let daemon_up = steps.daemon_service(appended, restart);
    if let Ok(exe) = std::env::current_exe() {
        steps.server_service(&exe);
    }
    if after_daemon {
        if daemon_up && !args.dry_run {
            nats::wait_listening(listen.as_deref().unwrap_or_default()).await;
        }
        steps.init(listen.as_deref(), true).await;
    }
    if std::env::current_exe()
        .is_ok_and(|exe| exe.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("ants-server")))
    {
        steps.keeper_service(listen.is_some() && !paths.leaf_conf.exists());
    }
    steps.shell_completions();

    if args.dry_run {
        println!("would run ants doctor");
        return Ok(());
    }
    let unstarted = steps.unstarted(listen.as_deref(), after_daemon).await;
    Box::pin(steps.doctor_checks(unstarted)).await
}

impl Steps<'_> {
    /// What the units of the services are written with.
    fn values(&self) -> Result<Values> {
        self.values_for(&std::env::current_exe()?, false)
    }

    /// Issue keeper credentials on a hub holding account keys and install their keyless service.
    fn keeper_service(&mut self, local_hub: bool) {
        let step = "keeper service";
        let dir = &self.paths.auth;
        if !local_hub {
            return self.report.step(
                Mark::Skip,
                step,
                "no local hub: issue keeper credentials where the account keys are, then run \
                 scripts/install-units.sh --keeper-only CREDS",
            );
        }
        if !auth::holds_colony(dir) {
            return self.report.step(
                Mark::Skip,
                step,
                format!(
                    "no account keys in {}: issue keeper credentials on the machine holding them, then \
                     scripts/install-units.sh --keeper-only CREDS",
                    dir.display()
                ),
            );
        }
        let creds = dir.join("keeper.creds");
        if self.args.no_services {
            return self.report.step(
                Mark::Skip,
                step,
                format!("--no-services; run it: ants-server --creds {} keeper", creds.display()),
            );
        }
        if !creds.exists() {
            if self.args.dry_run {
                self.report.step(Mark::Done, "keeper credentials", format!("issue {}", creds.display()));
            } else if let Err(error) = auth::issue_keeper(dir, self.connection.js_domain, &creds) {
                return self.report.step(Mark::Fail, "keeper credentials", format!("{error:#}"));
            } else {
                self.report.step(Mark::Done, "keeper credentials", creds.display());
            }
        }
        let values = match self.values() {
            Ok(values) => values,
            Err(error) => return self.report.step(Mark::Fail, step, format!("{error:#}")),
        };
        let installed = self.services.install(Service::Keeper, &creds, &values, self.args.dry_run);
        self.installed(step, installed, Service::Keeper, None);
    }

    fn values_for(&self, exe: &Path, daemon: bool) -> Result<Values> {
        let nats_server = match &self.args.nats_server {
            Some(path) => std::path::absolute(path)?,
            None => bundled::find().unwrap_or_default(),
        };
        let path = std::env::var("PATH").unwrap_or_default();
        let ants = if daemon {
            daemon_binary(exe, Some(std::ffi::OsStr::new(&path)), &self.paths.home)?
        } else {
            exe.to_owned()
        };
        Ok(Values { ants, nats_server, path, keeper_config: Some(self.paths.config.clone()) })
    }

    fn server_service(&mut self, exe: &Path) -> bool {
        if exe.file_name().and_then(|n| n.to_str()).is_none_or(|n| n != "ants-server" && n != "ants-server.exe") {
            return false;
        }
        let step = "HTTP service";
        if !self.paths.config.is_file() {
            self.report.step(
                Mark::Skip,
                "HTTP service config",
                "set [server] colony in the config before starting ants-server serve",
            );
            return false;
        }
        match std::fs::read_to_string(&self.paths.config)
            .and_then(|text| toml::from_str::<toml::Value>(&text).map_err(std::io::Error::other))
        {
            Ok(file)
                if !file.get("server").is_some_and(|s| {
                    s.get("colony").is_some()
                        || s.get("colonies").and_then(toml::Value::as_table).is_some_and(|c| !c.is_empty())
                }) =>
            {
                let auth = match Summary::load(&self.paths.config) {
                    Ok(summary) => summary.auth_dir.unwrap_or_else(|| self.paths.home.join(".config/ants/auth")),
                    Err(error) => {
                        self.report.step(Mark::Fail, "HTTP service config", format!("{error:#}"));
                        return false;
                    }
                };
                if auth.join(auth::ACCOUNT_SEED).is_file() {
                    match self.configure_service_colony(&auth) {
                        Ok(true) => self.report.step(
                            Mark::Done,
                            "HTTP service config",
                            "set [server] colony to the bus account public key",
                        ),
                        Ok(false) => {}
                        Err(error) => {
                            self.report.step(Mark::Fail, "HTTP service config", format!("{error:#}"));
                            return false;
                        }
                    }
                } else {
                    self.report.step(Mark::Skip, "HTTP service config", "set [server] colony to the bus account public key (or colonies for a hosted service) before starting ants-server serve");
                    return false;
                }
            }
            Err(error) => {
                self.report.step(Mark::Fail, "HTTP service config", format!("{error}"));
                return false;
            }
            _ => {}
        }
        if self.args.no_services {
            self.report.step(
                Mark::Skip,
                step,
                format!("--no-services; run it: ants-server serve --config {}", self.paths.config.display()),
            );
            return false;
        }
        let values = match self.values_for(exe, false) {
            Ok(values) => values,
            Err(error) => {
                self.report.step(Mark::Fail, step, format!("{error:#}"));
                return false;
            }
        };
        let installed = self.services.install(Service::Server, &self.paths.config, &values, self.args.dry_run);
        self.installed(step, installed, Service::Server, Some(exe))
    }

    fn configure_service_colony(&self, auth: &Path) -> Result<bool> {
        let key = auth::account_key(auth)?;
        let file = std::fs::read_to_string(&self.paths.config)?;
        let mut parsed: toml::Value = toml::from_str(&file)?;
        let root = parsed.as_table_mut().context("config is not a TOML table")?;
        let had_server = root.contains_key("server");
        let server = root.entry("server").or_insert_with(|| toml::Value::Table(toml::map::Map::new()));
        let server = server.as_table_mut().context("[server] is not a TOML table")?;
        if server.contains_key("colony")
            || server.get("colonies").and_then(toml::Value::as_table).is_some_and(|c| !c.is_empty())
        {
            return Ok(false);
        }
        let header = |line: &str| line.split('#').next().unwrap_or_default().trim().starts_with('[');
        let lines = file.split_inclusive('\n');
        let position = lines.clone().position(server_header);
        let edited = if let Some(position) = position {
            let offset = lines.clone().take(position + 1).map(str::len).sum::<usize>();
            insert_config(&file, offset, &format!("colony = '{key}'"))
        } else if had_server {
            let position = lines.clone().position(header);
            let offset = position.map_or(file.len(), |position| lines.take(position).map(str::len).sum());
            insert_config(&file, offset, &format!("server.colony = '{key}'"))
        } else {
            insert_config(&file, file.len(), &format!("[server]\ncolony = '{key}'"))
        };
        let hint = format!("add colony = '{key}' to [server] by hand; the config was left untouched");
        let parsed: toml::Value = toml::from_str(&edited).with_context(|| hint.clone())?;
        if parsed.get("server").and_then(|server| server.get("colony")).and_then(toml::Value::as_str)
            != Some(key.as_str())
        {
            bail!(hint);
        }
        if !self.args.dry_run {
            replace_config(&self.paths.config, &edited)?;
        }
        Ok(true)
    }

    /// The harness of a new config file: --harness, else the only built-in one installed, else one asked for on a
    /// terminal; None for a file there. Fails, listing the harnesses, when none can be picked.
    fn pick_harness(&mut self) -> Result<Option<String>> {
        let config = &self.paths.config;
        let step = "harness choice";
        if self.args.harness.is_some() || config.exists() {
            return Ok(self.args.harness.clone());
        }
        let detected = pick::detect(&std::env::var_os("PATH").unwrap_or_default());
        let (mut input, mut output) = (std::io::stdin().lock(), std::io::stdout());
        let terminal = input.is_terminal();
        let prompt: Option<(&mut dyn std::io::BufRead, &mut dyn std::io::Write)> =
            terminal.then_some((&mut input, &mut output));
        match pick::choose(&detected, prompt) {
            Ok((name, how)) => {
                self.report.step(Mark::Done, step, how);
                Ok(Some(name))
            }
            Err(e) => {
                self.report.step(Mark::Fail, step, format!("{e:#}"));
                bail!("no harness for {}: install one or pass --harness NAME", config.display())
            }
        }
    }

    /// Create the hub's stream and buckets, as `ants init` does; with `managed`, on the server the daemon of the config
    /// file runs.
    async fn init(&mut self, listen: Option<&str>, managed: bool) {
        let connection = self.connection;
        let step = "ants init";
        if self.args.dry_run {
            return self.report.step(Mark::Done, step, format!("stream and buckets on {}", connection.nats));
        }
        if let Some(listen) = listen
            && !nats::listening(listen).await
        {
            let then = if !managed {
                "run `ants init` once one does".to_owned()
            } else if self.args.no_services {
                let config = self.paths.config.display();
                format!("start `ants-node daemon --config {config}`, which runs it, then `ants init`")
            } else {
                "the daemon service starts it (its log tells why not), then run `ants init`".to_owned()
            };
            return self.report.step(Mark::Skip, step, format!("no server listens on {listen}; {then}"));
        }
        let done = async {
            let nats = connection.nats()?;
            crate::cmd::init::hub(&nats, false).await
        };
        match done.await {
            Ok(lines) => self.report.step(Mark::Done, step, lines.join("\n       ")),
            Err(e) => self.report.step(Mark::Fail, step, format!("{e:#}")),
        }
    }

    /// Issue the machine's host credentials where the daemon finds them, `host-<machine>.creds` in the auth directory,
    /// when the config file's ants have credentials, the account keys are here and the daemon finds none.
    async fn host_creds(&mut self) {
        let (connection, config) = (self.connection, &self.paths.config);
        let step = "host credentials";
        let summary = match Summary::load(config) {
            Ok(summary) => summary,
            Err(e) => return self.report.step(Mark::Skip, step, format!("{e:#}")),
        };
        if let Some(creds) = &summary.host.creds {
            return self.report.step(Mark::Exists, step, creds.display());
        }
        if summary.ants.iter().all(|(_, creds)| creds.is_none()) {
            return self.report.step(Mark::Skip, step, "the ants connect as no one, and so does the machine's host");
        }
        let hostname = ants_daemon::colony::machine().await;
        let machine = summary.host.machine_or(&hostname);
        let dir = match auth::default_dir() {
            Ok(dir) if auth::holds_colony(&dir) => dir,
            _ => {
                let hint = format!(
                    "run `ants auth host {machine}` on the machine holding the account keys and copy the file to \
                     ~/.config/ants/auth/host.creds here, for the daemon to record the machine's ants"
                );
                return self.report.step(Mark::Skip, step, hint);
            }
        };
        let out = dir.join(format!("{}.creds", ants_proto::host_user(&machine)));
        if self.args.dry_run {
            return self.report.step(Mark::Done, step, format!("issue {}", out.display()));
        }
        match auth::issue_host(&dir, &machine, connection.js_domain, &out) {
            Ok(()) => self.report.step(Mark::Done, step, out.display()),
            Err(e) => self.report.step(Mark::Fail, step, format!("{e:#}")),
        }
    }

    /// Start `harness`, else the one of the config file, for an ACP handshake, as `ants harness check` does.
    async fn harness_check(&mut self, harness: Option<String>) {
        let step = "harness";
        if self.args.no_harness {
            return self.report.step(Mark::Skip, step, "--no-harness");
        }
        if self.args.dry_run {
            return self.report.step(Mark::Done, step, "ants harness check");
        }
        let pick = HarnessPick { harness, config: Some(self.paths.config.clone()) };
        let checked = async {
            let harness = pick.resolve()?;
            let agent = harness::check(&harness).await?;
            anyhow::Ok(format!("{harness}: {agent}"))
        };
        match checked.await {
            Ok(agent) => self.report.step(Mark::Done, step, agent),
            Err(e) => self.report.step(Mark::Fail, step, format!("{e:#}")),
        }
    }

    /// Install and start the daemon service of the config file; when running and the file changed, reload it, or
    /// restart it with `restart`, for what only a start reads (`[nats_server]`). Returns whether it runs.
    fn daemon_service(&mut self, changed: bool, restart: bool) -> bool {
        let step = "daemon service";
        if self.args.no_services {
            self.report.step(
                Mark::Skip,
                step,
                format!("--no-services; run it: ants-node daemon --config {}", self.paths.config.display()),
            );
            return false;
        }
        match std::env::current_exe() {
            Ok(exe) => self.daemon_service_with(changed, restart, &exe),
            Err(e) => {
                self.report.step(Mark::Fail, step, format!("{e:#}"));
                false
            }
        }
    }

    fn daemon_service_with(&mut self, changed: bool, restart: bool, exe: &Path) -> bool {
        let config = &self.paths.config;
        let step = "daemon service";
        let values = match self.values_for(exe, true) {
            Ok(values) => values,
            Err(e) => {
                self.report.step(Mark::Fail, step, format!("{e:#}"));
                return false;
            }
        };
        let (action, done) = if restart { (Action::Restart, "restarted") } else { (Action::Reload, "reloaded") };
        match self.services.install(Service::Daemon, config, &values, self.args.dry_run) {
            Installed::Running if changed => match self.services.apply(Service::Daemon, action, config) {
                Outcome::Done(command) => {
                    self.report.step(Mark::Done, step, format!("running; {done}: {command}"));
                    true
                }
                outcome => {
                    let manual = service::manual(Service::Daemon, action);
                    let how = format!(
                        "{}{} it: {manual}",
                        service::failure(outcome),
                        if restart { "restart" } else { "reload" }
                    );
                    self.report.step(Mark::Fail, step, how);
                    false
                }
            },
            Installed::Running => {
                self.report.step(Mark::Exists, step, "installed and running");
                true
            }
            outcome => self.installed(step, outcome, Service::Daemon, Some(&values.ants)),
        }
    }

    /// Report what [`Services::install`] did; returns whether it started the service.
    fn installed(&mut self, step: &str, installed: Installed, service: Service, expected: Option<&Path>) -> bool {
        let isolation = if service == Service::Keeper {
            "; ants doctor warns when this user can read the account keys: run the keeper as an OS user that cannot \
             read them (scripts/install-units.sh --keeper-only CREDS)"
        } else {
            ""
        };
        match installed {
            Installed::New(unit, command) => {
                self.report.step(
                    Mark::Done,
                    step,
                    format!("installed {} and started it ({command}){isolation}", unit.display()),
                );
                true
            }
            Installed::Started(command) => {
                self.report.step(Mark::Done, step, format!("installed already, started: {command}{isolation}"));
                true
            }
            Installed::Running => {
                self.report.step(Mark::Exists, step, format!("installed and running{isolation}"));
                false
            }
            Installed::Other(unit) => {
                self.report.step(
                    Mark::Skip,
                    step,
                    format!(
                        "{} runs another file; left alone (switch: {})",
                        unit.display(),
                        self.switch_command(service, expected)
                    ),
                );
                false
            }
            Installed::Different { unit, program, expected } => {
                let old = program.as_deref().map_or_else(
                    || "does not name a program".to_owned(),
                    |program| format!("runs {}", program.display()),
                );
                self.report.step(
                    Mark::Skip,
                    step,
                    format!(
                        "{} {old}, not {}; left alone (switch: {})",
                        unit.display(),
                        expected.display(),
                        self.switch_command(service, Some(&expected))
                    ),
                );
                false
            }
            Installed::Unsupported => {
                self.report.step(Mark::Skip, step, "no service manager ants installs units for here");
                false
            }
            Installed::Failed(command, e) => {
                self.report.step(Mark::Fail, step, format!("`{command}` failed: {e}"));
                false
            }
        }
    }

    fn switch_command(&self, service: Service, expected: Option<&Path>) -> String {
        if service == Service::Keeper {
            return "scripts/install-units.sh --keeper-only CREDS".to_owned();
        }
        use std::fmt::Write as _;
        let binary = match service {
            Service::Daemon => expected.map_or_else(|| "ants-node".to_owned(), service::shell_path),
            Service::Server => expected.map_or_else(|| "ants-server".to_owned(), service::shell_path),
            _ => "ants-node".to_owned(),
        };
        let mut setup = format!("{binary} setup --config {}", service::shell_path(&self.paths.config));
        if self.connection.nats != crate::cli::DEFAULT_NATS {
            write!(setup, " --nats {}", service::shell_path(Path::new(self.connection.nats))).unwrap();
        }
        if self.args.managed_nats {
            setup.push_str(" --managed-nats");
        }
        let nats = if service == Service::Nats {
            expected.or(self.args.nats_server.as_deref())
        } else {
            self.args.nats_server.as_deref()
        };
        if let Some(nats) = nats.filter(|path| !path.as_os_str().is_empty()) {
            write!(setup, " --nats-server {}", service::shell_path(nats)).unwrap();
        }
        match self.services.removal(service) {
            Some(remove) => format!("{remove}; then run setup again: {setup}"),
            None => format!("remove the installed unit; then run setup again: {setup}"),
        }
    }

    /// Register through `ants`, never the node or service binary that is running setup.
    fn shell_completions(&mut self) {
        let step = "completions";
        if self.args.no_completions {
            return self.report.step(Mark::Skip, step, "--no-completions");
        }
        let Some(shell) = Shell::login() else {
            return self.report.step(
                Mark::Skip,
                step,
                "$SHELL is not bash, zsh or fish; run ants completions --install SHELL",
            );
        };
        let exe = match std::env::current_exe() {
            Ok(exe) => exe,
            Err(error) => return self.report.step(Mark::Fail, step, format!("locating ants: {error}")),
        };
        let binary = cli_binary(&exe, std::env::var_os("PATH").as_deref(), &self.paths.home);
        let Some(binary) = binary else {
            return self.report.step(
                Mark::Skip,
                step,
                "independent ants CLI not found; install ants beside this binary, in ~/.ants/bin or on PATH, then run ants completions --install",
            );
        };
        if self.args.dry_run {
            return self.report.step(Mark::Done, step, format!("{} completions --install {shell}", binary.display()));
        }
        match run_cli_completions(&binary, Some(shell), true) {
            Ok(output) => self.report.step(
                if output.contains("completions up to date") { Mark::Exists } else { Mark::Done },
                step,
                output.trim(),
            ),
            Err(error) => self.report.step(Mark::Fail, step, format!("{error:#}")),
        }
    }

    /// The address of the local server --no-services left to start, when it does not listen yet, and the command that
    /// starts it: the daemon of the config file for a `managed` one, else nats-server on the leaf node or local hub
    /// configuration.
    async fn unstarted(&self, listen: Option<&str>, managed: bool) -> Option<(String, String)> {
        let Paths { config, leaf_conf, nats_conf, .. } = self.paths;
        let listen = listen.filter(|_| self.args.no_services)?;
        if nats::listening(listen).await {
            return None;
        }
        let start = if managed {
            format!("ants-node daemon --config {}", config.display())
        } else {
            format!("nats-server -c {}", if leaf_conf.exists() { leaf_conf } else { nats_conf }.display())
        };
        Some((listen.to_owned(), start))
    }

    /// Run `ants doctor` on the config file and the leaf node and local hub configurations; fail when a check failed,
    /// or a step before. `unstarted` is the address and start command of a server --no-services left to start, not
    /// listening yet ([`left_to_start`]).
    async fn doctor_checks(&self, unstarted: Option<(String, String)>) -> Result<()> {
        println!("ants doctor:");
        let (connection, paths) = (self.connection, self.paths);
        let setup = doctor::Setup {
            nats: connection.nats.to_owned(),
            creds: connection.creds.map(Path::to_owned),
            human: connection.human.cloned(),
            js_domain: connection.js_domain.cloned(),
            config: paths.config.clone(),
            leaf_config: paths.leaf_conf.clone(),
            hub_config: paths.nats_conf.clone(),
            nats_conf: None,
            harnesses: false,
            team: auth::default_dir()?,
            webhooks: paths.config.with_file_name("webhooks.toml"),
            worker: doctor::trail_worker(Some(paths.home.clone()), None),
            home: Some(paths.home.clone()),
        };
        let mut checks = Box::pin(doctor::run(&setup)).await;
        if let Some((listen, start)) = unstarted {
            left_to_start(&mut checks, &listen, &start);
        }
        for check in &checks {
            println!("{check}");
        }
        let doctor_failed = checks.iter().filter(|c| c.status == doctor::Status::Fail).count();
        match (self.report.failed, doctor_failed) {
            (0, 0) => Ok(()),
            (0, n) => bail!("{n} of {} checks failed", checks.len()),
            (n, _) => bail!("{n} setup steps failed"),
        }
    }
}

/// The independent CLI shipped beside the node/service, in the user's bin, or on PATH.
fn cli_binary(exe: &Path, path: Option<&std::ffi::OsStr>, home: &Path) -> Option<PathBuf> {
    let name = if cfg!(windows) { "ants.exe" } else { "ants" };
    let mut candidates = Vec::new();
    if let Some(dir) = exe.parent() {
        candidates.push(dir.join(name));
    }
    if let Ok(real) = exe.canonicalize()
        && let Some(dir) = real.parent()
    {
        candidates.push(dir.join(name));
    }
    candidates.push(home.join(".ants/bin").join(name));
    if let Some(path) = path {
        candidates.extend(std::env::split_paths(path).map(|dir| dir.join(name)));
    }
    candidates.into_iter().find(|path| path.is_file() && executable(path) && independent_cli(path))
}

fn independent_cli(path: &Path) -> bool {
    let Ok(output) = Command::new(path).arg("--help").env_remove("ANTS_COMPLETE").output() else { return false };
    if !output.status.success() {
        return false;
    }
    let help = String::from_utf8_lossy(&output.stdout);
    help.contains("--server") && !help.contains("--nats")
}

fn run_cli_completions(binary: &Path, shell: Option<Shell>, install: bool) -> Result<String> {
    let mut command = Command::new(binary);
    command.arg("completions").stdin(Stdio::null()).env_remove("ANTS_COMPLETE");
    if install {
        command.arg("--install");
    }
    if let Some(shell) = shell {
        command.arg(shell.name());
    }
    let output = command.output().with_context(|| format!("running {} completions", binary.display()))?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        let error = error.trim();
        bail!(
            "{} completions failed ({}): {}",
            binary.display(),
            output.status,
            if error.is_empty() { "no error output" } else { error }
        );
    }
    String::from_utf8(output.stdout).context("decoding ants completions output")
}

/// The daemon is always `ants-node`, even when `ants-server setup` installs it. The service archive puts it beside
/// the service; an installation may instead put it in `~/.ants/bin` or on PATH.
fn daemon_binary(exe: &Path, path: Option<&std::ffi::OsStr>, home: &Path) -> Result<PathBuf> {
    if exe
        .file_name()
        .and_then(|name| name.to_str())
        .is_none_or(|name| name != "ants-server" && name != "ants-server.exe")
    {
        return Ok(exe.to_owned());
    }
    let name = if cfg!(windows) { "ants-node.exe" } else { "ants-node" };
    let real = exe.canonicalize().unwrap_or_else(|_| exe.to_owned());
    let mut candidates = Vec::new();
    if let Some(dir) = real.parent() {
        candidates.push(dir.join(name));
    }
    candidates.push(home.join(".ants").join("bin").join(name));
    if let Some(path) = path {
        candidates.extend(std::env::split_paths(path).map(|dir| dir.join(name)));
    }
    candidates
        .into_iter()
        .find(|path| path.is_file() && executable(path))
        .with_context(|| format!("ants-server setup needs {name} for the daemon; install ants-node beside ants-server, in ~/.ants/bin or on PATH"))
}

fn executable(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::metadata(path).is_ok_and(|meta| meta.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        true
    }
}

/// Skip the checks of `checks` failing as no server listens on `listen`, one --no-services left to start with
/// `start`: the setup did what it was asked, and `ants doctor` checks the server once it runs.
fn left_to_start(checks: &mut [doctor::Check], listen: &str, start: &str) {
    for check in checks {
        if check.status == doctor::Status::Fail && ["server", "leaf node"].contains(&check.check.as_str()) {
            check.status = doctor::Status::Skip;
            check.detail = format!(
                "no server listens on {listen} yet: --no-services leaves it to start ({start}); run `ants doctor` \
                 once it runs"
            );
            check.fix.clear();
        }
    }
}

/// Write `text` to a new file at `path`; fails when there is one.
fn write_new(path: &Path, text: &str) -> Result<()> {
    use std::io::Write as _;
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .with_context(|| format!("creating {}", path.display()))?;
    file.write_all(text.as_bytes()).with_context(|| format!("writing {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn managed_args(nats_server: Option<&str>) -> SetupArgs {
        SetupArgs {
            ant: None,
            workdir: None,
            harness: None,
            config: None,
            human: None,
            nats_server: nats_server.map(PathBuf::from),
            managed_nats: true,
            no_services: false,
            no_harness: true,
            no_completions: true,
            dry_run: false,
        }
    }

    /// The paths of a setup under `home`, a scratch directory.
    pub(super) fn paths(home: &Path) -> Paths {
        Paths {
            home: home.to_owned(),
            config: home.join("config.toml"),
            leaf_conf: home.join("leaf.conf"),
            nats_conf: home.join("nats.conf"),
            auth: home.join("auth"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_local_hub_s_setup_issues_the_keeper_s_credentials_and_installs_its_service() {
        let home = ants_test_support::scratch_dir("setup-keeper").canonicalize().unwrap();
        let paths = paths(&home);
        let args = SetupArgs { managed_nats: false, ..managed_args(Some("/bin/nats-server")) };
        let mut steps = steps(&args, &paths);
        steps.keeper_service(true);
        assert!(steps.report.lines.iter().any(|line| line.contains("scripts/install-units.sh --keeper-only CREDS")));
        assert!(!paths.auth.exists());
        auth::init(&paths.auth).unwrap();
        steps.services = Services::answering(&home, |command| service::Ran {
            ok: command == "id -u" || !command.starts_with("launchctl print") && !command.contains("is-active"),
            stdout: if command == "id -u" { "501\n".to_owned() } else { String::new() },
            stderr: String::new(),
        });
        steps.keeper_service(false);
        assert!(!paths.auth.join("keeper.creds").exists());
        assert!(steps.report.lines.iter().any(|line| line.contains("scripts/install-units.sh --keeper-only CREDS")));
        steps.keeper_service(true);
        let creds = paths.auth.join("keeper.creds");
        assert_eq!(ants_daemon::secrets::creds::check(&creds).unwrap().kind, ants_daemon::secrets::creds::Kind::Keeper);
        let unit = steps.services.unit(Service::Keeper).unwrap();
        assert_eq!(unit.flag("--creds"), Some(creds.to_str().unwrap()));
        assert_eq!(unit.args.get(1).map(String::as_str), Some("keeper"));
        assert!(steps.report.lines.iter().any(|line| line.contains("scripts/install-units.sh --keeper-only CREDS")));
        let issued = std::fs::read(&creds).unwrap();
        steps.keeper_service(true);
        assert_eq!(std::fs::read(&creds).unwrap(), issued);
        assert_eq!(steps.report.failed, 0);
        ants_test_support::remove_scratch(&home);
    }

    /// The steps of a setup with `args` on `paths`, at the default server, nothing reported yet.
    pub(super) fn steps<'a>(args: &'a SetupArgs, paths: &'a Paths) -> Steps<'a> {
        const CONNECTION: Connection<'static> =
            Connection { nats: crate::cli::DEFAULT_NATS, creds: None, js_domain: None, human: None };
        let report = Report {
            dry_run: false,
            failed: 0,
            #[cfg(test)]
            lines: Vec::new(),
        };
        Steps { report, args, connection: &CONNECTION, services: Services::local(), paths }
    }

    #[test]
    fn setup_skips_registration_when_explicitly_disabled() {
        let dir = ants_test_support::scratch_dir("setup-disabled-completions");
        let paths = paths(&dir);
        let mut args = managed_args(None);
        assert!(!dir.join(".local/share/bash-completion/completions/ants").exists());
        assert!(!dir.join(".local/share/zsh/site-functions/_ants").exists());
        assert!(!dir.join(".config/fish/completions/ants.fish").exists());
        args.no_completions = true;
        let mut steps = steps(&args, &paths);
        steps.shell_completions();
        assert_eq!(steps.report.failed, 0);
        ants_test_support::remove_scratch(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn setup_finds_the_independent_cli_beside_the_operator_or_on_path_and_calls_it() {
        let dir = ants_test_support::scratch_dir("setup-cli-completions");
        let binaries = dir.join("binaries");
        let path = dir.join("path");
        let home = dir.join("home");
        for dir in [&binaries, &path, &home] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let node = binaries.join("ants-node");
        let service = binaries.join("ants-server");
        std::fs::write(&node, "").unwrap();
        std::fs::write(&service, "").unwrap();
        assert!(cli_binary(&node, Some(path.as_os_str()), &home).is_none());
        let binary = binaries.join("ants");
        ants_test_support::executable(
            &binary,
            "#!/bin/sh\nif [ \"$1\" = '--help' ]; then printf '%s\\n' '--server'; exit 0; fi\nprintf '%s\\n' \"$*\"\n",
        );
        assert_eq!(cli_binary(&node, Some(path.as_os_str()), &home), Some(binary.clone()));
        assert_eq!(cli_binary(&service, Some(path.as_os_str()), &home), Some(binary.clone()));
        assert_eq!(run_cli_completions(&binary, Some(Shell::Fish), true).unwrap(), "completions --install fish\n");
        assert_eq!(run_cli_completions(&binary, Some(Shell::Zsh), false).unwrap(), "completions zsh\n");
        std::fs::remove_file(&binary).unwrap();
        let binary = home.join(".ants/bin/ants");
        std::fs::create_dir_all(binary.parent().unwrap()).unwrap();
        ants_test_support::executable(&binary, "#!/bin/sh\nprintf '%s\\n' '--server'\n");
        assert_eq!(cli_binary(&node, Some(path.as_os_str()), &home), Some(binary.clone()));
        std::fs::remove_file(&binary).unwrap();
        let binary = path.join("ants");
        ants_test_support::executable(
            &binary,
            "#!/bin/sh\nif [ \"$1\" = '--help' ]; then printf '%s\\n' '--nats --server'; exit 0; fi\nexit 1\n",
        );
        assert!(cli_binary(&service, Some(path.as_os_str()), &home).is_none(), "an older monolith is not the CLI");
        ants_test_support::executable(
            &binary,
            "#!/bin/sh\nif [ \"$1\" = '--help' ]; then printf '%s\\n' '--server'; exit 0; fi\nexit 1\n",
        );
        assert_eq!(cli_binary(&service, Some(path.as_os_str()), &home), Some(binary.clone()));
        assert!(run_cli_completions(&binary, Some(Shell::Bash), true).unwrap_err().to_string().contains("failed"));
        ants_test_support::remove_scratch(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn service_setup_installs_a_node_daemon_and_refuses_without_a_node() {
        let dir = ants_test_support::scratch_dir("setup-service-daemon").canonicalize().unwrap();
        let home = dir.join("home");
        let binaries = dir.join("binaries");
        let on_path = dir.join("path");
        for path in [&home, &binaries, &on_path] {
            std::fs::create_dir_all(path).unwrap();
        }
        let service = binaries.join("ants-server");
        std::fs::write(&service, "").unwrap();
        let paths = paths(&home);
        let args = managed_args(None);
        let mut steps = steps(&args, &paths);
        steps.services = Services::answering(&home, |command| service::Ran {
            ok: true,
            stdout: if command == "id -u" { "501\n" } else { "" }.to_owned(),
            stderr: String::new(),
        });
        let path = std::ffi::OsStr::new(&on_path);
        assert!(daemon_binary(&service, Some(path), &home).unwrap_err().to_string().contains("install ants-node"));
        assert_eq!(steps.values_for(&service, false).unwrap().ants, service);
        let node = binaries.join("ants-node");
        ants_test_support::executable(&node, "#!/bin/sh\nexit 0\n");
        assert_eq!(daemon_binary(&service, Some(path), &home).unwrap(), node);
        assert!(steps.daemon_service_with(false, false, &service));
        let colony = nkeys::KeyPair::new_account().public_key();
        std::fs::write(&paths.config, format!("[server]\ncolony = '{colony}'\n")).unwrap();
        assert!(steps.server_service(&service));
        let server_unit = if cfg!(target_os = "macos") {
            home.join("Library/LaunchAgents/ants.server.plist")
        } else {
            home.join(".config/systemd/user/ants-server.service")
        };
        let text = std::fs::read_to_string(server_unit).unwrap();
        assert!(text.contains(service.to_str().unwrap()) && text.contains("serve"), "{text}");
        assert!(
            text.contains(if cfg!(target_os = "macos") { "KeepAlive" } else { "RestartForceExitStatus=75" }),
            "{text}"
        );
        assert!(!steps.server_service(&node));
        let unit = if cfg!(target_os = "macos") {
            home.join("Library/LaunchAgents/ants.daemon.plist")
        } else {
            home.join(".config/systemd/user/ants-daemon.service")
        };
        let text = std::fs::read_to_string(unit).unwrap();
        assert!(text.contains(node.to_str().unwrap()) && !text.contains(service.to_str().unwrap()), "{text}");
        std::fs::remove_file(&node).unwrap();
        let elsewhere = home.join(".ants/bin/ants-node");
        std::fs::create_dir_all(elsewhere.parent().unwrap()).unwrap();
        ants_test_support::executable(&elsewhere, "#!/bin/sh\nexit 0\n");
        assert_eq!(daemon_binary(&service, Some(path), &home).unwrap(), elsewhere);
        std::fs::remove_file(&elsewhere).unwrap();
        let elsewhere = on_path.join("ants-node");
        ants_test_support::executable(&elsewhere, "#!/bin/sh\nexit 0\n");
        assert_eq!(daemon_binary(&service, Some(path), &home).unwrap(), elsewhere);
        assert_eq!(daemon_binary(&node, Some(path), &home).unwrap(), node);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn review_service_setup_never_installs_without_a_colony_and_uses_an_available_account() {
        let dir = ants_test_support::scratch_dir("setup-service-colony");
        let home = dir.join("home");
        std::fs::create_dir_all(&home).unwrap();
        let service = dir.join("ants-server");
        std::fs::write(&service, "").unwrap();
        let paths = paths(&home);
        let args = managed_args(None);
        let mut steps = steps(&args, &paths);
        steps.services = Services::answering(&home, |command| service::Ran {
            ok: true,
            stdout: if command == "id -u" { "501\n" } else { "" }.to_owned(),
            stderr: String::new(),
        });
        assert!(!steps.server_service(&service));
        std::fs::write(&paths.config, "[server]\nlisten = '127.0.0.1:8425'\n").unwrap();
        assert!(!steps.server_service(&service));
        assert_eq!(steps.report.failed, 0);
        assert!(!steps.services.unit(Service::Server).is_some());
        let auth = home.join(".config/ants/auth");
        auth::init(&auth).unwrap();
        let account = auth::account_key(&auth).unwrap();
        let mut dry = managed_args(None);
        dry.dry_run = true;
        steps.args = &dry;
        assert!(steps.server_service(&service));
        assert!(!std::fs::read_to_string(&paths.config).unwrap().contains(&account));
        assert!(!steps.services.unit(Service::Server).is_some());
        steps.args = &args;
        assert!(steps.server_service(&service));
        let text = std::fs::read_to_string(&paths.config).unwrap();
        assert!(text.contains(&format!("colony = '{account}'")), "{text}");
        assert!(steps.services.unit(Service::Server).is_some());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn review_service_setup_uses_the_config_auth_dir_without_falling_back_to_the_machine_colony() {
        let dir = ants_test_support::scratch_dir("setup-service-colonies");
        let home = dir.join("home");
        std::fs::create_dir_all(&home).unwrap();
        let service = dir.join("ants-server");
        std::fs::write(&service, "").unwrap();
        let paths = paths(&home);
        let default = home.join(".config/ants/auth");
        let work = home.join("work-auth");
        auth::init(&default).unwrap();
        auth::init(&work).unwrap();
        let default_account = auth::account_key(&default).unwrap();
        let work_account = auth::account_key(&work).unwrap();
        assert_ne!(default_account, work_account);
        std::fs::write(&paths.config, "auth_dir = 'work-auth'\n[server]\nlisten = '127.0.0.1:8425'\n").unwrap();
        let args = managed_args(None);
        let mut steps = steps(&args, &paths);
        steps.services = Services::answering(&home, |command| service::Ran {
            ok: true,
            stdout: if command == "id -u" { "501\n" } else { "" }.to_owned(),
            stderr: String::new(),
        });
        assert!(steps.server_service(&service));
        let text = std::fs::read_to_string(&paths.config).unwrap();
        assert!(text.contains(&work_account) && !text.contains(&default_account), "{text}");
        assert!(steps.services.unit(Service::Server).is_some());

        std::fs::write(&paths.config, "auth_dir = 'missing-auth'\n[server]\nlisten = '127.0.0.1:8425'\n").unwrap();
        let other = dir.join("other-home");
        std::fs::create_dir_all(&other).unwrap();
        let mut other_steps = self::steps(&args, &paths);
        other_steps.services = Services::answering(&other, |_| service::Ran {
            ok: true,
            stdout: "501\n".to_owned(),
            stderr: String::new(),
        });
        assert!(!other_steps.server_service(&service));
        assert_eq!(other_steps.report.failed, 0);
        assert!(other_steps.services.unit(Service::Server).is_none());
        assert!(default.join(auth::ACCOUNT_SEED).is_file());
        assert!(!std::fs::read_to_string(&paths.config).unwrap().contains(&default_account));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn service_setup_refuses_inline_table_without_corrupting_the_config() {
        let dir = ants_test_support::scratch_dir("setup-service-inline");
        let paths = paths(&dir);
        let args = managed_args(None);
        let mut steps = steps(&args, &paths);
        steps.services =
            Services::answering(&dir, |_| service::Ran { ok: true, stdout: "501\n".to_owned(), stderr: String::new() });
        let service = dir.join("ants-server");
        std::fs::write(&service, "").unwrap();
        let auth = dir.join(".config/ants/auth");
        auth::init(&auth).unwrap();
        let account = auth::account_key(&auth).unwrap();
        let original = "server = { listen = '127.0.0.1:8425' }\n";
        std::fs::write(&paths.config, original).unwrap();
        assert!(!steps.server_service(&service));
        assert_eq!(steps.report.failed, 1);
        assert_eq!(std::fs::read_to_string(&paths.config).unwrap(), original);
        assert!(steps.services.unit(Service::Server).is_none());
        let mut dry = managed_args(None);
        dry.dry_run = true;
        steps.args = &dry;
        assert!(!steps.server_service(&service));
        assert_eq!(steps.report.failed, 2);
        assert_eq!(std::fs::read_to_string(&paths.config).unwrap(), original);
        assert!(steps.services.unit(Service::Server).is_none());
        steps.args = &args;
        let error = steps.configure_service_colony(&auth).unwrap_err();
        assert!(error.to_string().contains(&format!("colony = '{account}'")), "{error:#}");
        assert_eq!(std::fs::read_to_string(&paths.config).unwrap(), original);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn service_setup_accepts_spaced_server_headers_and_preserves_existing_permissions() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = ants_test_support::scratch_dir("setup-service-header");
        let paths = paths(&dir);
        let args = managed_args(None);
        let steps = steps(&args, &paths);
        let auth = dir.join(".config/ants/auth");
        auth::init(&auth).unwrap();
        let account = auth::account_key(&auth).unwrap();
        let original = "[ server ] # service\nlisten = '127.0.0.1:8425'\n[other]\nvalue = true\n";
        std::fs::write(&paths.config, original).unwrap();
        std::fs::set_permissions(&paths.config, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert!(steps.configure_service_colony(&auth).unwrap());
        let edited = std::fs::read_to_string(&paths.config).unwrap();
        let parsed: toml::Value = toml::from_str(&edited).unwrap();
        assert_eq!(parsed["server"]["colony"].as_str(), Some(account.as_str()));
        assert_eq!(parsed["server"]["listen"].as_str(), Some("127.0.0.1:8425"));
        assert_eq!(parsed["other"]["value"].as_bool(), Some(true));
        assert_eq!(std::fs::metadata(&paths.config).unwrap().permissions().mode() & 0o777, 0o640);
        assert!(!steps.configure_service_colony(&auth).unwrap());
        assert_eq!(std::fs::read_to_string(&paths.config).unwrap(), edited);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn service_setup_replaces_the_target_of_a_config_symlink() {
        let dir = ants_test_support::scratch_dir("setup-service-symlink");
        let auth = dir.join(".config/ants/auth");
        auth::init(&auth).unwrap();
        let account = auth::account_key(&auth).unwrap();
        let target = dir.join("shared.toml");
        let original = "server.listen = '127.0.0.1:8425'\n[other]\nvalue = true\n";
        std::fs::write(&target, original).unwrap();
        let paths = paths(&dir);
        std::os::unix::fs::symlink(&target, &paths.config).unwrap();
        let args = managed_args(None);
        assert!(steps(&args, &paths).configure_service_colony(&auth).unwrap());
        assert!(std::fs::symlink_metadata(&paths.config).unwrap().file_type().is_symlink());
        let edited = std::fs::read_to_string(&target).unwrap();
        assert_eq!(edited, std::fs::read_to_string(&paths.config).unwrap());
        let parsed: toml::Value = toml::from_str(&edited).unwrap();
        assert_eq!(parsed["server"]["colony"].as_str(), Some(account.as_str()));
        assert_eq!(parsed["server"]["listen"].as_str(), Some("127.0.0.1:8425"));
        assert_eq!(parsed["other"]["value"].as_bool(), Some(true));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_existing_http_unit_for_another_config_names_the_switch_command() {
        let dir = ants_test_support::scratch_dir("setup-service-other");
        let paths = paths(&dir);
        let args = managed_args(None);
        let mut steps = steps(&args, &paths);
        let expected = dir.join("ants-server");
        assert!(!steps.installed("HTTP service", Installed::Other(dir.join("unit")), Service::Server, Some(&expected)));
        let hint = steps.switch_command(Service::Server, Some(&expected));
        assert!(steps.report.lines.last().unwrap().contains(&hint), "{:?}", steps.report.lines);
        assert!(hint.contains("then run setup again:"), "{hint}");
        assert!(!hint.contains("install-units.sh"), "{hint}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_existing_keeper_unit_names_its_isolated_install_command() {
        let dir = ants_test_support::scratch_dir("setup-keeper-other");
        let paths = paths(&dir);
        let args = managed_args(None);
        let mut steps = steps(&args, &paths);
        let expected = dir.join("ants-server");
        let mismatch = Installed::Different { unit: dir.join("unit"), program: None, expected: expected.clone() };
        assert!(!steps.installed("keeper", mismatch, Service::Keeper, Some(&expected)));
        assert!(!steps.installed("keeper", Installed::Other(dir.join("unit")), Service::Keeper, None));
        let hint = "scripts/install-units.sh --keeper-only CREDS";
        assert!(steps.report.lines.iter().all(|line| line.contains(hint)), "{:?}", steps.report.lines);
        assert!(!steps.switch_command(Service::Keeper, None).contains("setup --config"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_daemon_unit_for_another_config_prints_removal_and_setup_without_leaf_conf() {
        let dir = ants_test_support::scratch_dir("setup-other-daemon").canonicalize().unwrap();
        let paths = paths(&dir);
        std::fs::write(&paths.nats_conf, "listen: 127.0.0.1:4222\n").unwrap();
        let old = dir.join("other.toml");
        let node = dir.join("ants-node");
        std::fs::write(&old, "harness = 'copilot'\n").unwrap();
        Services::install_for_test(&dir, None, Service::Daemon, "/bin/ants", &old);
        let unit = if cfg!(target_os = "macos") {
            dir.join("Library/LaunchAgents/ants.daemon.plist")
        } else {
            dir.join(".config/systemd/user/ants-daemon.service")
        };
        let original = std::fs::read_to_string(&unit).unwrap();
        let args = managed_args(None);
        let mut steps = steps(&args, &paths);
        steps.services = Services::running_under(&dir, None);
        assert!(!steps.daemon_service_with(false, false, &node));
        assert_eq!(std::fs::read_to_string(&unit).unwrap(), original);
        let hint = steps.switch_command(Service::Daemon, Some(&node));
        assert!(steps.report.lines.iter().any(|line| line.contains(&hint)), "{:?}", steps.report.lines);
        assert!(hint.contains(&format!("then run setup again: {} setup --config", node.display())), "{hint}");
        assert!(!hint.contains("install-units.sh"), "{hint}");
        assert!(!paths.leaf_conf.exists());
        let (remove, _) = hint.split_once("; then run setup again: ").unwrap();
        assert_eq!(remove, steps.services.removal(Service::Daemon).unwrap());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn setup_skips_a_v017_daemon_unit_instead_of_starting_the_old_program() {
        let dir = ants_test_support::scratch_dir("setup-old-daemon");
        let paths = paths(&dir);
        let config = &paths.config;
        let old = dir.join("ants");
        let node = dir.join("ants-node");
        Services::install_for_test(&dir, None, Service::Daemon, old.to_str().unwrap(), config);
        let unit = if cfg!(target_os = "macos") {
            dir.join("Library/LaunchAgents/ants.daemon.plist")
        } else {
            dir.join(".config/systemd/user/ants-daemon.service")
        };
        let original = std::fs::read_to_string(&unit).unwrap();
        let args = managed_args(None);
        for dry_run in [false, true] {
            let mut args = managed_args(None);
            args.dry_run = dry_run;
            let mut steps = steps(&args, &paths);
            steps.services = Services::answering(&dir, |command| service::Ran {
                ok: command != "systemctl --user is-active --quiet ants-daemon"
                    && !command.starts_with("launchctl print"),
                stdout: if command == "id -u" { "501\n" } else { "" }.to_owned(),
                stderr: String::new(),
            });
            assert!(!steps.daemon_service_with(false, false, &node));
            assert_eq!(std::fs::read_to_string(&unit).unwrap(), original);
        }
        let mut steps = steps(&args, &paths);
        steps.services = Services::running_under(&dir, None);
        let hint = steps.switch_command(Service::Daemon, Some(&node));
        assert!(hint.contains("ants.daemon") || hint.contains("ants-daemon"), "{hint}");
        assert!(hint.contains("then run setup again"), "{hint}");
        assert!(hint.contains(&format!("{} setup --config {}", node.display(), config.display())), "{hint}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    fn switch_layout(home: &Path, layout: &str, service: Service) -> (Paths, PathBuf, PathBuf) {
        std::fs::create_dir_all(home).unwrap();
        let paths = paths(home);
        let old = home.join("ants");
        let expected = home.join(if service == Service::Daemon { "ants-node" } else { "ants-server" });
        std::fs::write(&expected, "").unwrap();
        let colony = nkeys::KeyPair::new_account().public_key();
        let mut config = format!("[server]\ncolony = '{colony}'\n");
        if layout == "nats.conf only" {
            std::fs::write(&paths.nats_conf, "listen: 127.0.0.1:4222\n").unwrap();
        } else if layout == "managed with leaf.conf" {
            std::fs::write(&paths.leaf_conf, "listen: 127.0.0.1:4222\n").unwrap();
            config = format!(
                "{config}[nats_server]\nconfig = {}\n",
                crate::node::conf::quote(&paths.leaf_conf.to_string_lossy())
            );
        }
        std::fs::write(&paths.config, config).unwrap();
        Services::install_for_test(home, None, service, old.to_str().unwrap(), &paths.config);
        let unit = if cfg!(target_os = "macos") {
            home.join("Library/LaunchAgents").join(if service == Service::Daemon {
                "ants.daemon.plist"
            } else {
                "ants.server.plist"
            })
        } else {
            home.join(".config/systemd/user").join(if service == Service::Daemon {
                "ants-daemon.service"
            } else {
                "ants-server.service"
            })
        };
        (paths, expected, unit)
    }

    #[cfg(unix)]
    #[test]
    fn printed_switch_removes_old_units_and_setup_reinstalls_for_each_nats_layout() {
        const REMOTE: Connection<'static> =
            Connection { nats: "nats://hub.example:4222", creds: None, js_domain: None, human: None };
        let dir = ants_test_support::scratch_dir("setup-switch").canonicalize().unwrap();
        let bin = dir.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        for name in ["launchctl", "systemctl"] {
            ants_test_support::executable(
                &bin.join(name),
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$SWITCH_LOG\"\nif [ \"$1\" = bootout ] && [ \"${SWITCH_UNLOADED:-0}\" = 1 ]; then exit 3; fi\n",
            );
        }
        let shell_path = format!("{}:/usr/bin:/bin", bin.display());
        for layout in ["nats.conf only", "managed with leaf.conf", "remote without local config"] {
            for service in [Service::Daemon, Service::Server] {
                let home = dir.join(format!("machine {layout} '{service:?}'"));
                let (paths, expected, unit) = switch_layout(&home, layout, service);
                let mut args = managed_args(None);
                args.managed_nats = layout == "managed with leaf.conf";
                let mut steps = steps(&args, &paths);
                steps.services = Services::running_under(&home, None);
                if layout == "remote without local config" {
                    steps.connection = &REMOTE;
                }
                let values = Values {
                    ants: expected.clone(),
                    nats_server: "/bin/nats-server".into(),
                    path: "/bin".into(),
                    keeper_config: None,
                };
                let mismatch = steps.services.install(service, &paths.config, &values, false);
                assert!(matches!(&mismatch, Installed::Different { .. }), "{mismatch:?}");
                assert!(!steps.installed("test", mismatch, service, Some(&expected)));
                assert!(unit.exists());
                let hint = steps.switch_command(service, Some(&expected));
                let (remove, setup) = hint.split_once("; then run setup again: ").unwrap();
                assert_eq!(remove, steps.services.removal(service).unwrap());
                assert!(remove.contains(&service::shell_path(&unit)), "{remove}");
                assert!(
                    setup.starts_with(&format!(
                        "{} setup --config {}",
                        service::shell_path(&expected),
                        service::shell_path(&paths.config)
                    )),
                    "{setup}"
                );
                assert_eq!(setup.contains("--managed-nats"), args.managed_nats, "{setup}");
                assert_eq!(
                    setup.contains("--nats nats://hub.example:4222"),
                    layout == "remote without local config",
                    "{setup}"
                );
                assert!(!hint.contains("install-units.sh"), "{hint}");
                assert!(!hint.contains("leaf config"), "{hint}");
                let log = home.join("manager.log");
                let output = std::process::Command::new("/bin/sh")
                    .args(["-c", remove])
                    .env("PATH", &shell_path)
                    .env("SWITCH_LOG", &log)
                    .env("SWITCH_UNLOADED", if layout == "remote without local config" { "1" } else { "0" })
                    .output()
                    .unwrap();
                assert!(output.status.success(), "{:?}", output);
                assert!(!unit.exists());
                let called = std::fs::read_to_string(log).unwrap();
                assert!(
                    called.contains("ants.daemon")
                        || called.contains("ants-daemon")
                        || called.contains("ants.server")
                        || called.contains("ants-server"),
                    "{called}"
                );
                assert!(if service == Service::Daemon {
                    steps.daemon_service_with(false, false, &expected)
                } else {
                    steps.server_service(&expected)
                });
                assert_eq!(steps.services.unit(service).unwrap().args[0], expected.to_str().unwrap());
                assert!(steps.services.unit(Service::Nats).is_none());
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_nats_program_switch_removes_its_unit_and_preserves_the_explicit_binary() {
        let dir = ants_test_support::scratch_dir("setup-switch-nats").canonicalize().unwrap();
        let paths = paths(&dir);
        let expected = dir.join("new nats-server");
        let args = managed_args(Some(expected.to_str().unwrap()));
        let mut steps = steps(&args, &paths);
        steps.services = Services::running_under(&dir, None);
        let hint = steps.switch_command(Service::Nats, Some(&expected));
        assert!(hint.contains("ants.nats") || hint.contains("ants-nats"), "{hint}");
        assert!(hint.contains("then run setup again: ants-node setup --config"), "{hint}");
        assert!(hint.contains(&format!("--nats-server {}", service::shell_path(&expected))), "{hint}");
        assert!(hint.contains("--managed-nats"), "{hint}");
        assert!(!hint.contains("install-units.sh"), "{hint}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_server_left_to_start_fails_no_check() {
        use doctor::Status::{Fail, Skip};
        let check = |check: &str, status, detail: &str| doctor::Check {
            check: check.to_owned(),
            status,
            detail: detail.to_owned(),
            fix: vec!["a fix".to_owned()],
        };
        let mut checks = vec![
            check("server", Fail, "nats://127.0.0.1:4222 does not answer"),
            check("leaf node", Fail, "nothing listens on 127.0.0.1:4222"),
            check("config", Fail, "unreadable"),
            check("hub", Skip, "JetStream does not answer"),
        ];
        left_to_start(&mut checks, "127.0.0.1:4222", "ants daemon --config /c.toml");
        let statuses: Vec<_> = checks.iter().map(|c| c.status).collect();
        assert_eq!(statuses, [Skip, Skip, Fail, Skip]);
        assert_eq!(
            checks[0].detail,
            "no server listens on 127.0.0.1:4222 yet: --no-services leaves it to start (ants daemon --config \
             /c.toml); run `ants doctor` once it runs"
        );
        assert!(checks[0].fix.is_empty() && checks[1].fix.is_empty());
        assert_eq!(checks[2].fix, ["a fix"], "a failure of its own");
    }
}
