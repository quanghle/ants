//! The user services `scripts/install-units.sh` installs from contrib/: launchd agents on macOS
//! (`~/Library/LaunchAgents/<label>.plist`, in the domain `gui/<uid>`) and systemd user units on Linux
//! (`~/.config/systemd/user/<unit>.service`). Reloads or restarts the one running a given file, when it is installed
//! and running; otherwise says how to do it by hand. Installs and starts the nats-server and daemon units for
//! `ants setup`, rendered from the same templates.

use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context as _, Result};

/// A service of contrib/.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    /// `ants-server serve`.
    Server,
    /// `ants daemon --config FILE`.
    Daemon,
    /// `nats-server -c FILE`: the machine's leaf node, or the hub.
    Nats,
    /// `ants webhook serve --config FILE`.
    Webhook,
    /// `devtunnel connect TUNNEL`, a leaf node's uplink through a Dev Tunnel.
    DevTunnel,
    /// `devtunnel host TUNNEL`, on the hub machine.
    DevTunnelHost,
    /// `ants bridge connect URL`, a leaf node's uplink through the HTTPS fallback bridge.
    Bridge,
    /// `ants bridge serve`, on the hub machine.
    BridgeServe,
    /// `ants keeper --creds FILE`: the colony's keeper, holding no account key.
    Keeper,
}

impl Service {
    /// Whether one machine runs a service of this kind for each colony it serves: the daemon, the nats-server and the
    /// keeper ([`Services::colony`]). The others are the machine's.
    fn per_colony(self) -> bool {
        matches!(self, Service::Daemon | Service::Nats | Service::Keeper)
    }

    /// The launchd label: `ants.daemon`, and `ants.daemon.<colony>` of the daemon of a colony named.
    fn label_of(self, colony: Option<&str>) -> String {
        match colony.filter(|_| self.per_colony()) {
            Some(colony) => format!("{}.{colony}", self.label()),
            None => self.label().to_owned(),
        }
    }

    /// The systemd unit: `ants-daemon`, and `ants-daemon@<colony>` of the daemon of a colony named.
    fn unit_of(self, colony: Option<&str>) -> String {
        match colony.filter(|_| self.per_colony()) {
            Some(colony) => format!("{}@{colony}", self.unit()),
            None => self.unit().to_owned(),
        }
    }

    fn label(self) -> &'static str {
        match self {
            Service::Server => "ants.server",
            Service::Daemon => "ants.daemon",
            Service::Nats => "ants.nats",
            Service::Webhook => "ants.webhook",
            Service::DevTunnel => "ants.devtunnel",
            Service::DevTunnelHost => "ants.devtunnel-host",
            Service::Bridge => "ants.bridge",
            Service::BridgeServe => "ants.bridge-serve",
            Service::Keeper => "ants.keeper",
        }
    }

    fn unit(self) -> &'static str {
        match self {
            Service::Server => "ants-server",
            Service::Daemon => "ants-daemon",
            Service::Nats => "ants-nats",
            Service::Webhook => "ants-webhook",
            Service::DevTunnel => "ants-devtunnel",
            Service::DevTunnelHost => "ants-devtunnel-host",
            Service::Bridge => "ants-bridge",
            Service::BridgeServe => "ants-bridge-serve",
            Service::Keeper => "ants-keeper",
        }
    }
}

/// What an installed unit runs, as [`Services::unit`] reads it.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Unit {
    /// The program and its arguments.
    pub args: Vec<String>,
    /// The file on its standard input.
    pub stdin: Option<PathBuf>,
    /// The environment it sets.
    pub env: Vec<(String, String)>,
}

impl Unit {
    /// The value following the argument `flag`.
    pub fn flag(&self, flag: &str) -> Option<&str> {
        self.args.iter().position(|a| a == flag).and_then(|i| self.args.get(i + 1)).map(String::as_str)
    }

    pub fn env(&self, name: &str) -> Option<&str> {
        self.env.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// SIGHUP.
    Reload,
    /// Stop and start again.
    Restart,
    /// Start a service that is not running.
    Start,
}

/// Whether a service is installed to run a given file, and whether it runs ([`Services::state`]).
#[derive(Debug, PartialEq, Eq)]
pub enum State {
    /// The platform has no service manager ants installs units for.
    Unsupported,
    NotInstalled,
    /// Installed, from this unit file, to run another file.
    Other(PathBuf),
    /// Installed and not running; this command starts it.
    Stopped(String),
    Running,
    /// This command, finding where the service runs, failed for this reason.
    Unknown(String, String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Manager {
    Launchd,
    Systemd,
}

/// What came of [`Services::apply`].
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Done with this command.
    Done(String),
    /// The service of the file is installed but not running: it reads the file when it starts.
    NotRunning,
    /// No service of the file is installed.
    Unmanaged,
    /// This command failed, for this reason.
    Failed(String, String),
}

/// What a command run gave: whether it succeeded, its standard output and its standard error.
pub struct Ran {
    pub ok: bool,
    pub stdout: String,
    pub stderr: String,
}

type Runner = Box<dyn FnMut(&[&str]) -> std::io::Result<Ran>>;

/// The services of this machine and user.
pub struct Services {
    manager: Option<Manager>,
    home: PathBuf,
    run: Runner,
    /// The colony whose daemon and nats-server these are, where the machine serves several: `ants-daemon@<colony>`
    /// and `ants.daemon.<colony>` in place of `ants-daemon` and `ants.daemon`. None for the machine's one colony.
    colony: Option<String>,
}

/// The daemon and trail worker are always `ants-node` when `exe` is `ants-server`; a node runs itself. The service
/// archive puts the node beside the service; an installation may instead put it in `~/.ants/bin` or on `path`.
pub(crate) fn node_binary(exe: &Path, path: Option<&std::ffi::OsStr>, home: Option<&Path>) -> Result<PathBuf> {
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
    if let Some(home) = home {
        candidates.push(home.join(".ants").join("bin").join(name));
    }
    if let Some(path) = path {
        candidates.extend(std::env::split_paths(path).map(|dir| dir.join(name)));
    }
    candidates
        .into_iter()
        .find(|path| path.is_file() && executable(path))
        .with_context(|| format!("install {name} beside ants-server, in ~/.ants/bin or on PATH"))
}

pub(crate) fn executable(path: &Path) -> bool {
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

impl Services {
    /// The services of the current user, found under `$HOME` and driven with launchctl on macOS and systemctl on Linux;
    /// none elsewhere.
    pub fn local() -> Self {
        Self::under(std::env::home_dir())
    }

    /// The services of the current user for the daemon and nats-server of the active colony, where it names a daemon
    /// config of its own (`[colonies.<name>].config`), as the commands reading that file reach the daemon serving it;
    /// otherwise [`Self::local`].
    pub fn active() -> Self {
        Self::local().colony(active_colony())
    }

    /// The services of the current user whose units are under `home`.
    pub fn under(home: Option<PathBuf>) -> Self {
        let manager = match std::env::consts::OS {
            "macos" => Some(Manager::Launchd),
            "linux" => Some(Manager::Systemd),
            _ => None,
        };
        Services {
            manager: manager.filter(|_| home.is_some()),
            home: home.unwrap_or_default(),
            run: Box::new(run),
            colony: None,
        }
    }

    /// The services under `home` of this platform's manager, answering commands with `answer`.
    #[cfg(all(test, unix))]
    pub(crate) fn answering(home: &Path, answer: impl Fn(&str) -> Ran + 'static) -> Self {
        let manager = if cfg!(target_os = "macos") { Manager::Launchd } else { Manager::Systemd };
        let run = move |args: &[&str]| Ok(answer(&args.join(" ")));
        Services { manager: Some(manager), home: home.to_owned(), run: Box::new(run), colony: None }
    }

    /// The services under `home` of this platform's manager, every one running, for the colony `colony` ([`Self::colony`]):
    /// those the units installed by [`Self::install_for_test`] define.
    #[cfg(all(test, unix))]
    pub(crate) fn running_under(home: &Path, colony: Option<&str>) -> Self {
        Self::answering(home, |command| Ran {
            ok: true,
            stdout: match command {
                "id -u" => "501\n".to_owned(),
                c if c.starts_with("launchctl print") => "\tstate = running\n\tpid = 7\n".to_owned(),
                _ => String::new(),
            },
            stderr: String::new(),
        })
        .colony(colony)
    }

    /// Install the unit of `service` under `home`, for the colony `colony` or the machine's own, running `ants` with
    /// the config `file`, with no manager command run for real.
    #[cfg(all(test, unix))]
    pub(crate) fn install_for_test(home: &Path, colony: Option<&str>, service: Service, ants: &str, file: &Path) {
        let values = Values {
            ants: ants.into(),
            nats_server: "/bin/nats-server".into(),
            path: "/bin:/usr/bin".into(),
            keeper_config: None,
        };
        let installed = Self::running_under(home, colony).install(service, file, &values, false);
        assert!(matches!(installed, Installed::New(..)), "{installed:?}");
    }

    /// These services for the daemon and nats-server of the colony `colony` ([`Services::colony`]), the machine's one
    /// colony for None.
    #[must_use]
    pub fn colony(mut self, colony: Option<&str>) -> Self {
        self.colony = colony.map(str::to_owned);
        self
    }

    /// `action` on the installed `service` running `file`, when it runs; the service of another file is left alone.
    pub fn apply(&mut self, service: Service, action: Action, file: &Path) -> Outcome {
        let (manager, target) = match self.locate(service, Some(file)) {
            Ok(found) => found,
            Err(State::Unknown(command, e)) => return Outcome::Failed(command, e),
            Err(_) => return Outcome::Unmanaged,
        };
        if self.running(manager, &target) != Some(true) {
            return Outcome::NotRunning;
        }
        let command = command(manager, action, &target);
        let args: Vec<&str> = command.iter().map(String::as_str).collect();
        match self.output(&args) {
            Ok(_) => Outcome::Done(command.join(" ")),
            Err(e) => Outcome::Failed(command.join(" "), e),
        }
    }

    /// Whether `service` is installed to run `file`, and whether it runs.
    pub fn state(&mut self, service: Service, file: &Path) -> State {
        self.state_of(service, Some(file))
    }

    /// Whether `service` is installed, to run whatever file, and whether it runs.
    pub fn status(&mut self, service: Service) -> State {
        self.state_of(service, None)
    }

    /// What `service` runs, when installed.
    pub fn unit(&self, service: Service) -> Option<Unit> {
        let manager = self.manager?;
        let text = std::fs::read_to_string(self.unit_file(manager, service)).ok()?;
        Some(match manager {
            Manager::Launchd => plist_unit(&text),
            Manager::Systemd => systemd_unit(&text),
        })
    }

    /// An installed unit whose program differs from `expected`, left alone rather than started.
    pub(crate) fn different(&self, service: Service, expected: &Path) -> Option<Installed> {
        let unit = self.unit_file(self.manager?, service);
        let program = self.unit(service).and_then(|unit| unit.args.into_iter().next()).map(PathBuf::from);
        if program.as_deref().is_some_and(|program| same_program(program, expected)) {
            return None;
        }
        Some(Installed::Different { unit, program, expected: expected.to_owned() })
    }

    /// The commands doing `action` on `service` by hand, on macOS and on Linux, for the colony these services are of.
    pub fn manual(&self, service: Service, action: Action) -> String {
        manual_for(service, action, self.instance())
    }

    /// The command doing `action` on the installed `service` by hand, on this machine.
    pub fn by_hand(&self, service: Service, action: Action) -> Option<String> {
        Some(
            match self.manager? {
                Manager::Launchd => {
                    command(Manager::Launchd, action, &format!("gui/$(id -u)/{}", service.label_of(self.instance())))
                }
                Manager::Systemd => command(Manager::Systemd, action, &service.unit_of(self.instance())),
            }
            .join(" "),
        )
    }

    /// The commands removing the installed `service` by hand, on this machine: stop it for good, then delete its unit
    /// file. launchd exit 3 means it is already unloaded.
    pub fn removal(&self, service: Service) -> Option<String> {
        let manager = self.manager?;
        let unit = self.unit_file(manager, service);
        Some(match manager {
            Manager::Launchd => {
                format!(
                    "(launchctl bootout gui/$(id -u)/{} || test $? -eq 3) && rm {}",
                    service.label_of(self.instance()),
                    shell_path(&unit)
                )
            }
            Manager::Systemd => {
                format!(
                    "systemctl --user disable --now {} && rm {}",
                    service.unit_of(self.instance()),
                    shell_path(&unit)
                )
            }
        })
    }

    fn state_of(&mut self, service: Service, file: Option<&Path>) -> State {
        match self.locate(service, file) {
            Ok((manager, target)) => match self.running(manager, &target) {
                Some(true) => State::Running,
                Some(false) => State::Stopped(command(manager, Action::Start, &target).join(" ")),
                None => {
                    let unit = self.unit_file(manager, service);
                    State::Stopped(format!("launchctl bootstrap {} {}", launchd_domain(&target), unit.display()))
                }
            },
            Err(state) => state,
        }
    }

    fn instance(&self) -> Option<&str> {
        self.colony.as_deref()
    }

    fn unit_file(&self, manager: Manager, service: Service) -> PathBuf {
        match manager {
            Manager::Launchd => {
                self.home.join("Library/LaunchAgents").join(format!("{}.plist", service.label_of(self.instance())))
            }
            Manager::Systemd => {
                self.home.join(".config/systemd/user").join(format!("{}.service", service.unit_of(self.instance())))
            }
        }
    }

    /// The manager and target (`gui/<uid>/<label>`, or the unit) of `service` installed to run `file` (any file when
    /// None), or the state of a service not installed so.
    fn locate(&mut self, service: Service, file: Option<&Path>) -> Result<(Manager, String), State> {
        let Some(manager) = self.manager else { return Err(State::Unsupported) };
        let unit_file = self.unit_file(manager, service);
        match std::fs::read_to_string(&unit_file) {
            Ok(text) if file.is_none_or(|file| runs(manager, &text, file)) => {}
            Ok(_) => return Err(State::Other(unit_file)),
            Err(_) => return Err(State::NotInstalled),
        }
        let target = match manager {
            Manager::Launchd => match self.output(&["id", "-u"]) {
                Ok(uid) => format!("gui/{}/{}", uid.trim(), service.label_of(self.instance())),
                Err(e) => return Err(State::Unknown("id -u".to_owned(), e)),
            },
            Manager::Systemd => service.unit_of(self.instance()),
        };
        Ok((manager, target))
    }

    /// Whether the service `target` runs; None for a launchd agent not loaded at all.
    fn running(&mut self, manager: Manager, target: &str) -> Option<bool> {
        match manager {
            Manager::Launchd => match self.output(&["launchctl", "print", target]) {
                Ok(out) => Some(out.lines().any(|l| l.starts_with("\tpid = "))),
                Err(_) => None,
            },
            Manager::Systemd => Some(self.output(&["systemctl", "--user", "is-active", "--quiet", target]).is_ok()),
        }
    }

    /// The standard output of the command `args`, or why it failed.
    fn output(&mut self, args: &[&str]) -> Result<String, String> {
        match (self.run)(args) {
            Ok(ran) if ran.ok => Ok(ran.stdout),
            Ok(ran) if ran.stderr.trim().is_empty() => Err("failed".to_owned()),
            Ok(ran) => Err(ran.stderr.trim().to_owned()),
            Err(e) => Err(e.to_string()),
        }
    }
}

/// A path as one shell word, for commands the operator copies.
pub(crate) fn shell_path(path: &Path) -> String {
    let text = path.to_string_lossy();
    if text.chars().all(|c| c.is_ascii_alphanumeric() || "/._-:".contains(c)) && !text.is_empty() {
        text.into_owned()
    } else {
        format!("'{}'", text.replace('\'', "'\\''"))
    }
}

/// What a unit runs: the executables, the environment and where launchd agents log.
pub struct Values {
    pub ants: PathBuf,
    pub nats_server: PathBuf,
    /// The daemon's `PATH`, on which it finds harnesses and tools.
    pub path: String,
    /// The keeper's config: task ownership follows `[server]` in this file.
    pub keeper_config: Option<PathBuf>,
}

/// What came of [`Services::install`].
#[derive(Debug, PartialEq, Eq)]
pub enum Installed {
    /// The unit file was written there and the service started with this command; with a dry run, would be.
    New(PathBuf, String),
    /// Installed for the file already; it was not running and this command started it, or with a dry run would.
    Started(String),
    /// Installed for the file already, and running.
    Running,
    /// This unit file runs another file: left alone.
    Other(PathBuf),
    /// The unit runs another program: left alone instead of starting it.
    Different { unit: PathBuf, program: Option<PathBuf>, expected: PathBuf },
    /// The platform has no service manager ants installs units for.
    Unsupported,
    /// This command failed, for this reason.
    Failed(String, String),
}

/// A launchd agent with no file of its own to run: the log rotation of the other agents.
const LOGROTATE: &str = "ants.logrotate";

impl Services {
    /// Install `service` to run `file`, as scripts/install-units.sh does, and start it, unless it is installed for a
    /// file already: then start it when it is not running and its program matches. A unit for another file or program
    /// is left alone. On macOS also install the agent rotating the logs, if missing. With `dry_run`, only say what
    /// would be done.
    pub fn install(&mut self, service: Service, file: &Path, values: &Values, dry_run: bool) -> Installed {
        let Some(manager) = self.manager else { return Installed::Unsupported };
        let file = std::path::absolute(file).unwrap_or_else(|_| file.to_owned());
        let installed = match self.locate(service, Some(&file)) {
            Ok((manager, target)) => {
                let unit = self.unit_file(manager, service);
                let expected = if service == Service::Nats { &values.nats_server } else { &values.ants };
                if let Some(different) = self.different(service, expected) {
                    return different;
                }
                match self.running(manager, &target) {
                    Some(true) => return Installed::Running,
                    Some(false) => self.started(command(manager, Action::Start, &target), dry_run),
                    None => {
                        let bootstrap = ["launchctl", "bootstrap", launchd_domain(&target), &unit.to_string_lossy()];
                        self.started(bootstrap.map(str::to_owned).to_vec(), dry_run)
                    }
                }
            }
            Err(State::NotInstalled) => {
                let Some(template) = template(manager, service) else { return Installed::Unsupported };
                let unit = self.unit_file(manager, service);
                let text = render(manager, (service, self.instance()), template, &file, values, &self.logs());
                self.write_and_start(manager, &unit, &text, dry_run)
            }
            Err(State::Other(unit)) => Installed::Other(unit),
            Err(State::Unknown(command, e)) => Installed::Failed(command, e),
            Err(_) => Installed::Unsupported,
        };
        if manager == Manager::Launchd && !matches!(installed, Installed::Failed(..)) {
            let unit = self.home.join("Library/LaunchAgents").join(format!("{LOGROTATE}.plist"));
            if !unit.exists() {
                let logs = self.home.join("Library/Logs/ants");
                let text = render(
                    manager,
                    (Service::Daemon, None),
                    include_str!("../../../contrib/launchd/ants.logrotate.plist"),
                    &file,
                    values,
                    &logs,
                );
                if let Installed::Failed(command, e) = self.write_and_start(manager, &unit, &text, dry_run) {
                    return Installed::Failed(command, e);
                }
            }
        }
        installed
    }

    /// Where launchd agents log: `~/Library/Logs/ants`, and `~/Library/Logs/ants/<colony>` of the agents of a colony
    /// ([`Self::colony`]), which the log rotation reaches one directory down.
    fn logs(&self) -> PathBuf {
        let logs = self.home.join("Library/Logs/ants");
        match self.instance() {
            Some(colony) => logs.join(colony),
            None => logs,
        }
    }

    fn started(&mut self, command: Vec<String>, dry_run: bool) -> Installed {
        let shown = command.join(" ");
        if dry_run {
            return Installed::Started(shown);
        }
        let args: Vec<&str> = command.iter().map(String::as_str).collect();
        match self.output(&args) {
            Ok(_) => Installed::Started(shown),
            Err(e) => Installed::Failed(shown, e),
        }
    }

    /// Write `text` to `unit` and start the service it defines: bootstrap a launchd agent, enable a systemd unit.
    fn write_and_start(&mut self, manager: Manager, unit: &Path, text: &str, dry_run: bool) -> Installed {
        let commands: Vec<Vec<String>> = match manager {
            Manager::Launchd => {
                let domain = match self.output(&["id", "-u"]) {
                    Ok(uid) => format!("gui/{}", uid.trim()),
                    Err(e) => return Installed::Failed("id -u".to_owned(), e),
                };
                vec![vec!["launchctl".into(), "bootstrap".into(), domain, unit.to_string_lossy().into_owned()]]
            }
            Manager::Systemd => {
                let name = unit.file_name().map_or_default(|n| n.to_string_lossy().into_owned());
                let reload = ["systemctl", "--user", "daemon-reload"];
                let enable = ["systemctl", "--user", "enable", "--now", &name];
                vec![reload.map(str::to_owned).to_vec(), enable.map(str::to_owned).to_vec()]
            }
        };
        let shown = commands.iter().map(|c| c.join(" ")).collect::<Vec<_>>().join(" && ");
        if dry_run {
            return Installed::New(unit.to_owned(), shown);
        }
        let written = (|| {
            std::fs::create_dir_all(unit.parent().unwrap_or(Path::new(".")))?;
            if manager == Manager::Launchd {
                std::fs::create_dir_all(self.logs())?;
            }
            std::fs::write(unit, text)
        })();
        if let Err(e) = written {
            return Installed::Failed(format!("writing {}", unit.display()), e.to_string());
        }
        for command in &commands {
            let args: Vec<&str> = command.iter().map(String::as_str).collect();
            if let Err(e) = self.output(&args) {
                return Installed::Failed(command.join(" "), e);
            }
        }
        Installed::New(unit.to_owned(), shown)
    }
}

/// The contrib/ template of `service` for `manager`, for the services [`Services::install`] installs.
fn template(manager: Manager, service: Service) -> Option<&'static str> {
    Some(match (manager, service) {
        (Manager::Launchd, Service::Daemon) => include_str!("../../../contrib/launchd/ants.daemon.plist"),
        (Manager::Launchd, Service::Server) => include_str!("../../../contrib/launchd/ants.server.plist"),
        (Manager::Launchd, Service::Nats) => include_str!("../../../contrib/launchd/ants.nats.plist"),
        (Manager::Systemd, Service::Daemon) => include_str!("../../../contrib/systemd/ants-daemon.service"),
        (Manager::Systemd, Service::Server) => include_str!("../../../contrib/systemd/ants-server.service"),
        (Manager::Systemd, Service::Nats) => include_str!("../../../contrib/systemd/ants-nats.service"),
        (Manager::Launchd, Service::Keeper) => include_str!("../../../contrib/launchd/ants.keeper.plist"),
        (Manager::Systemd, Service::Keeper) => include_str!("../../../contrib/systemd/ants-keeper.service"),
        _ => return None,
    })
}

/// `template` with its placeholders filled in as scripts/install-units.sh fills them, for a unit of `service` running
/// `file` (the daemon's config file, nats-server's configuration, or the keeper's credentials), as the unit of the
/// `colony` named: its label or unit name, and the unit of the nats-server it waits for, carrying the colony's name,
/// and the lines marked for a colony (`@IF_COLONY@`) kept, those for none (`@IF_NO_COLONY@`) dropped.
fn render(
    manager: Manager,
    (service, colony): (Service, Option<&str>),
    template: &str,
    file: &Path,
    values: &Values,
    logs: &Path,
) -> String {
    let escape = |value: &str| match manager {
        Manager::Launchd => value.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;"),
        Manager::Systemd => value.replace('%', "%%"),
    };
    let colony = colony.filter(|_| service.per_colony());
    let file = file.to_string_lossy();
    let values = [
        ("@ANTS@", values.ants.to_string_lossy()),
        ("@NATS_SERVER@", values.nats_server.to_string_lossy()),
        ("@NATS_CONF@", file.clone()),
        ("@CONFIG@", file.clone()),
        (
            "@KEEPER_CONFIG@",
            values
                .keeper_config
                .clone()
                .or_else(|| ants_daemon::config::default_path().ok())
                .unwrap_or_else(|| PathBuf::from(".ants/config.toml"))
                .to_string_lossy()
                .into_owned()
                .into(),
        ),
        ("@KEEPER_TASKS@", "".into()),
        ("@CREDS@", file),
        ("@COLONY@", colony.unwrap_or_default().into()),
        ("@PATH@", values.path.as_str().into()),
        ("@LOGS@", logs.to_string_lossy()),
    ];
    let template = colony_lines(template, colony.is_some());
    let text = values.iter().fold(template, |text, (placeholder, value)| text.replace(placeholder, &escape(value)));
    let Some(colony) = colony else { return text };
    match manager {
        Manager::Launchd => text.replace(
            &format!("<string>{}</string>", service.label()),
            &format!("<string>{}</string>", service.label_of(Some(colony))),
        ),
        Manager::Systemd => [Service::Nats, Service::Daemon, Service::Keeper].into_iter().fold(text, |text, of| {
            text.replace(&format!("{}.service", of.unit()), &format!("{}.service", of.unit_of(Some(colony))))
        }),
    }
}

/// The lines of `template` for a unit of a colony named (`colony`) or of the machine's one: a line marked
/// `@IF_COLONY@` kept only for the first, one marked `@IF_NO_COLONY@` only for the second, the marker removed, as
/// scripts/install-units.sh does.
fn colony_lines(template: &str, colony: bool) -> String {
    let mut out = String::with_capacity(template.len());
    for line in template.split_inclusive('\n') {
        let (keep, marker) = if line.contains("@IF_COLONY@") {
            (colony, "@IF_COLONY@")
        } else if line.contains("@IF_NO_COLONY@") {
            (!colony, "@IF_NO_COLONY@")
        } else {
            (true, "")
        };
        if !keep {
            continue;
        }
        if marker.is_empty() {
            out.push_str(line);
        } else if let Some(at) = line.find(&format!("<!-- {marker} -->")) {
            out.push_str(line[..at].trim_end());
            out.push_str(&line[at + marker.len() + 9..]);
        } else {
            out.push_str(&line.replacen(marker, "", 1));
        }
    }
    out
}

/// `outcome` of a failed command, as the start of a message.
pub fn failure(outcome: Outcome) -> String {
    match outcome {
        Outcome::Failed(command, error) => format!("`{command}` failed ({error}): "),
        _ => String::new(),
    }
}

/// The active colony ([`crate::defaults::active`]) when it names a daemon config of its own, whose daemon and
/// nats-server are then the colony's services ([`Services::colony`]).
pub fn active_colony() -> Option<&'static str> {
    crate::defaults::active().filter(|active| active.config.is_some()).map(|active| active.name.as_str())
}

/// The commands doing `action` on `service` by hand, on macOS and on Linux.
pub fn manual(service: Service, action: Action) -> String {
    manual_for(service, action, None)
}

/// [`manual`] for the service of the active colony ([`active_colony`]), as [`Services::active`] acts on it.
pub fn manual_active(service: Service, action: Action) -> String {
    manual_for(service, action, active_colony())
}

/// [`manual`] for the service of the colony named, where the machine serves several ([`Services::colony`]).
pub fn manual_for(service: Service, action: Action, colony: Option<&str>) -> String {
    format!(
        "macOS: {}, Linux: {}",
        command(Manager::Launchd, action, &format!("gui/$(id -u)/{}", service.label_of(colony))).join(" "),
        command(Manager::Systemd, action, &service.unit_of(colony)).join(" ")
    )
}

/// The command doing `action` on the service `target`: `gui/<uid>/<label>` for launchd, the unit for systemd.
fn command(manager: Manager, action: Action, target: &str) -> Vec<String> {
    let args: &[&str] = match (manager, action) {
        (Manager::Launchd, Action::Reload) => &["launchctl", "kill", "SIGHUP"],
        (Manager::Launchd, Action::Restart) => &["launchctl", "kickstart", "-k"],
        (Manager::Systemd, Action::Reload) => &["systemctl", "--user", "reload"],
        (Manager::Systemd, Action::Restart) => &["systemctl", "--user", "restart"],
        (Manager::Launchd, Action::Start) => &["launchctl", "kickstart"],
        (Manager::Systemd, Action::Start) => &["systemctl", "--user", "start"],
    };
    args.iter().copied().chain([target]).map(str::to_owned).collect()
}

/// The launchd domain `gui/<uid>` of the service target `gui/<uid>/<label>`.
fn launchd_domain(target: &str) -> &str {
    target.rsplit_once('/').map_or(target, |(domain, _)| domain)
}

/// Whether the unit file `text`, as install-units.sh fills it in, runs `file`: names it as an argument of its own.
fn runs(manager: Manager, text: &str, file: &Path) -> bool {
    let names = [std::path::absolute(file).ok(), file.canonicalize().ok()];
    names.into_iter().flatten().filter_map(|p| p.to_str().map(str::to_owned)).any(|p| match manager {
        Manager::Launchd => {
            let p = p.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
            text.contains(&format!("<string>{p}</string>"))
        }
        Manager::Systemd => text.contains(&format!("\"{}\"", p.replace('%', "%%"))),
    })
}

/// Whether two unit programs name the same executable, including symlinks and a bare name looked up on PATH.
fn same_program(program: &Path, expected: &Path) -> bool {
    if program == expected {
        return true;
    }
    let resolve = |path: &Path| -> Option<PathBuf> {
        if path.components().count() == 1
            && path.file_name().is_some()
            && let Some(path) = std::env::var_os("PATH")
                .and_then(|paths| std::env::split_paths(&paths).map(|dir| dir.join(path)).find(|path| path.is_file()))
        {
            return path.canonicalize().ok();
        }
        path.canonicalize().ok()
    };
    resolve(program).is_some_and(|program| Some(program) == resolve(expected))
}

/// The text between `start` and the following `end` in `text`, after `from`.
fn between<'a>(text: &'a str, from: usize, start: &str, end: &str) -> Option<(&'a str, usize)> {
    let at = from + text[from..].find(start)? + start.len();
    let len = text[at..].find(end)?;
    Some((&text[at..at + len], at + len + end.len()))
}

fn xml_unescape(text: &str) -> String {
    text.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'").replace("&amp;", "&")
}

/// What a launchd property list runs: its `ProgramArguments`, `StandardInPath` and `EnvironmentVariables`.
fn plist_unit(text: &str) -> Unit {
    let mut unit = Unit::default();
    let value = |key: &str, open: &str, close: &str| {
        let at = text.find(&format!("<key>{key}</key>"))?;
        between(text, at, open, close).map(|(inner, _)| inner)
    };
    let strings = |inner: &str| {
        let mut found = Vec::new();
        let mut from = 0;
        while let Some((s, next)) = between(inner, from, "<string>", "</string>") {
            found.push(xml_unescape(s));
            from = next;
        }
        found
    };
    if let Some(array) = value("ProgramArguments", "<array>", "</array>") {
        unit.args = strings(array);
    }
    unit.stdin = value("StandardInPath", "<string>", "</string>").map(|p| PathBuf::from(xml_unescape(p)));
    if let Some(dict) = value("EnvironmentVariables", "<dict>", "</dict>") {
        let mut from = 0;
        while let Some((key, next)) = between(dict, from, "<key>", "</key>") {
            let Some((value, after)) = between(dict, next, "<string>", "</string>") else { break };
            unit.env.push((xml_unescape(key), xml_unescape(value)));
            from = after;
        }
    }
    unit
}

/// The words of a systemd command line or value: double quotes group, a backslash escapes, `%%` is `%`.
fn systemd_words(line: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word: Option<String> = None;
    let mut quoted = false;
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                quoted = !quoted;
                word.get_or_insert_default();
            }
            '\\' => word.get_or_insert_default().extend(chars.next()),
            c if c.is_whitespace() && !quoted => words.extend(word.take()),
            c => word.get_or_insert_default().push(c),
        }
    }
    words.extend(word);
    words.into_iter().map(|w| w.replace("%%", "%")).collect()
}

/// What a systemd unit runs: its `ExecStart`, `StandardInput=file:` and `Environment`.
fn systemd_unit(text: &str) -> Unit {
    let mut unit = Unit::default();
    let joined = text.replace("\\\n", " ");
    for line in joined.lines().map(str::trim) {
        if let Some(exec) = line.strip_prefix("ExecStart=") {
            unit.args = systemd_words(exec);
        } else if let Some(file) = line.strip_prefix("StandardInput=file:") {
            unit.stdin = Some(PathBuf::from(file.replace("%%", "%")));
        } else if let Some(env) = line.strip_prefix("Environment=") {
            for pair in systemd_words(env) {
                if let Some((name, value)) = pair.split_once('=') {
                    unit.env.push((name.to_owned(), value.to_owned()));
                }
            }
        }
    }
    unit
}

fn run(args: &[&str]) -> std::io::Result<Ran> {
    let out = Command::new(args[0]).args(&args[1..]).stdin(std::process::Stdio::null()).output()?;
    Ok(Ran {
        ok: out.status.success(),
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    })
}

#[cfg(test)]
mod tests;
