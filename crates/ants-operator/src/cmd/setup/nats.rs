//! The steps of `ants setup` about the machine's nats-server: its configuration, its executable, and who runs it, the
//! ants-nats service or, when the config file names `[nats_server]`, the daemon.

use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_daemon::config;
use anyhow::{Result, bail};

use super::{Managed, Mark, Steps};
use crate::doctor;
use crate::node::conf::quote as quoted;
use crate::node::natsd::bundled;
use crate::service::{self, Action, Service, State, Values};

/// How to get nats-server, when not found and not downloaded.
const NATS_INSTALL: &str =
    "install it: https://docs.nats.io/running-a-nats-service/introduction/installation, or give --nats-server";

/// How long to wait for a nats-server just started to listen.
const LISTEN_WAIT: Duration = Duration::from_secs(10);

impl Steps<'_> {
    /// Choose the local server's owner from the config file first, even without `--managed-nats`. The flag also
    /// offers a managed server to a new config file; an existing file without the table stays untouched.
    pub(super) async fn local_nats(&mut self, listen: &str) -> Result<(bool, Managed)> {
        if self.paths.config.exists() {
            match self.managed_config() {
                Ok(Some(conf)) => {
                    if doctor::same_file(&conf, &self.paths.leaf_conf) {
                        self.leaf_node();
                    } else if doctor::same_file(&conf, &self.paths.nats_conf) {
                        self.nats_config(listen);
                    }
                    return self.managed_nats(&conf, listen).await.map(|managed| (false, managed));
                }
                Ok(None) => {}
                Err(e) => {
                    self.report.step(
                        Mark::Fail,
                        "nats-server service",
                        format!("{} does not load: {e:#}", self.paths.config.display()),
                    );
                    return Err(e);
                }
            }
        }
        if self.args.managed_nats {
            let conf = if self.paths.leaf_conf.exists() {
                self.leaf_node();
                &self.paths.leaf_conf
            } else {
                self.nats_config(listen);
                &self.paths.nats_conf
            };
            return self.managed_nats(conf, listen).await.map(|managed| (false, managed));
        }
        if self.paths.leaf_conf.exists() {
            self.leaf_node();
            return Ok((false, Managed::Off));
        }
        self.nats_config(listen);
        Ok((self.nats_service(listen).await, Managed::Off))
    }

    fn managed_config(&self) -> Result<Option<PathBuf>> {
        config::load(&self.paths.config).map(|loaded| loaded.nats_server.map(|server| server.config))
    }

    /// Write the local nats-server's configuration, unless there is one: listening on `listen`, with JetStream keeping
    /// its data in ~/.ants/jetstream.
    pub(super) fn nats_config(&mut self, listen: &str) {
        let (path, home) = (&self.paths.nats_conf, &self.paths.home);
        if path.exists() {
            return self.report.step(Mark::Exists, "nats-server config", format!("{} kept", path.display()));
        }
        let store = home.join(".ants/jetstream");
        let text = format!(
            "# The machine's local nats-server for ants, written by `ants-node setup`: JetStream on, listening on this \
             machine only.\nlisten: {}\njetstream {{\n  store_dir: {}\n}}\nfeature_flags {{ js_ack_fc_v2: true }}\n",
            quoted(listen),
            quoted(&store.to_string_lossy())
        );
        let written = if self.report.dry_run { Ok(()) } else { super::write_new(path, &text) };
        match written {
            Ok(()) => self.report.step(
                Mark::Done,
                "nats-server config",
                format!("{} (JetStream in {})", path.display(), store.display()),
            ),
            Err(e) => self.report.step(Mark::Fail, "nats-server config", format!("{e:#}")),
        }
    }

    /// Report the machine's leaf node as its nats-server, none being set up beside it.
    pub(super) fn leaf_node(&mut self) {
        let leaf_conf = &self.paths.leaf_conf;
        let how = format!("the leaf node of {} is the machine's nats-server", leaf_conf.display());
        self.report.step(Mark::Skip, "nats-server", how);
    }

    /// Install and start the service running nats-server with the local configuration, unless a server listens on
    /// `listen` already. Returns whether it started one.
    pub(super) async fn nats_service(&mut self, listen: &str) -> bool {
        let conf = &self.paths.nats_conf;
        let step = "nats-server service";
        let up = listening(listen).await;
        if self.args.no_services {
            if up {
                self.report.step(Mark::Skip, step, format!("--no-services; a server listens on {listen}"));
            } else {
                self.report.step(
                    Mark::Skip,
                    step,
                    format!("--no-services; start one: nats-server -c {}", conf.display()),
                );
            }
            return false;
        }
        let state = self.services.state(Service::Nats, conf);
        if let State::Other(unit) = state {
            return self.installed(
                step,
                service::Installed::Other(unit),
                Service::Nats,
                self.args.nats_server.as_deref(),
            );
        }
        if state == State::Running {
            let expected = match &self.args.nats_server {
                Some(path) => match std::path::absolute(path) {
                    Ok(path) => path,
                    Err(error) => {
                        self.report.step(Mark::Fail, step, format!("{error}"));
                        return false;
                    }
                },
                None => bundled::find().unwrap_or_default(),
            };
            if !expected.as_os_str().is_empty()
                && let Some(installed @ service::Installed::Different { .. }) =
                    self.services.different(Service::Nats, &expected)
            {
                return self.installed(step, installed, Service::Nats, Some(&expected));
            }
            self.report.step(Mark::Exists, step, format!("running {}", conf.display()));
            return false;
        }
        if up {
            self.report.step(
                Mark::Skip,
                step,
                format!("a server listens on {listen} already; none installed for {}", conf.display()),
            );
            return false;
        }
        let Some(nats_server) = self.nats_server_binary().await else {
            return false;
        };
        let values = match self.values() {
            Ok(values) => Values { nats_server, ..values },
            Err(e) => {
                self.report.step(Mark::Fail, step, format!("{e:#}"));
                return false;
            }
        };
        let installed = self.services.install(Service::Nats, conf, &values, self.args.dry_run);
        self.installed(step, installed, Service::Nats, Some(&values.nats_server))
    }

    /// Check that the daemon of the config file can be the only owner of the nats-server running `conf`, listening on
    /// `listen`. Fails when an ants-nats service runs `conf`, or, for a new config file, when a server listens on
    /// `listen` already, which the daemon would not replace.
    pub(super) async fn managed_nats(&mut self, conf: &Path, listen: &str) -> Result<Managed> {
        let config = &self.paths.config;
        let step = "nats-server service";
        let named = if config.exists() {
            match self.managed_config() {
                Ok(named) => named,
                Err(e) => {
                    self.report.step(Mark::Fail, step, format!("{} does not load: {e:#}", config.display()));
                    return Err(e);
                }
            }
        } else {
            None
        };
        let conf = named.as_deref().unwrap_or(conf);
        let (shown, config_shown) = (conf.display(), config.display());
        if let State::Running | State::Stopped(_) = self.services.state(Service::Nats, conf) {
            let remove = self.services.removal(Service::Nats).unwrap_or_default();
            let instead = if named.is_none() && self.args.managed_nats {
                "or drop --managed-nats".to_owned()
            } else {
                format!("or remove [nats_server] from {config_shown}")
            };
            self.report.step(
                Mark::Fail,
                step,
                format!(
                    "an ants-nats service runs {shown}, which the daemon runs: remove the service ({remove}), {instead}"
                ),
            );
            bail!("two owners for the nats-server of {shown}: the ants-nats service and the daemon");
        }
        if config.exists() {
            let to_add = format!("[nats_server] config = {}", quoted(&conf.to_string_lossy()));
            return Ok(match named {
                Some(_) => {
                    let how = format!("none; the daemon of {config_shown} runs {shown} ([nats_server])");
                    self.report.step(Mark::Exists, step, how);
                    Managed::Kept
                }
                None => {
                    let how = format!(
                        "{config_shown} kept, without [nats_server]: add `{to_add}` to it, then restart the daemon \
                         service ({})",
                        service::manual(Service::Daemon, Action::Restart)
                    );
                    self.report.step(Mark::Fail, step, how);
                    Managed::Off
                }
            });
        }
        if listening(listen).await {
            self.report.step(
                Mark::Fail,
                step,
                format!(
                    "a server listens on {listen} already, and the daemon starts none while another runs: stop it, or \
                     drop --managed-nats"
                ),
            );
            bail!("--managed-nats: a server listens on {listen} already");
        }
        self.nats_server_binary().await;
        let how = if self.args.no_services {
            format!(
                "--no-services; `ants-node daemon --config {config_shown}` runs nats-server -c {shown} ([nats_server])"
            )
        } else {
            format!("none; the daemon service runs nats-server -c {shown} ([nats_server] of {config_shown})")
        };
        self.report.step(Mark::Skip, step, how);
        Ok(Managed::New(conf.to_owned()))
    }

    /// The nats-server executable: --nats-server, else the one found ([`bundled::find`]), else the pinned release
    /// downloaded into ~/.ants/bin; none when the download failed.
    async fn nats_server_binary(&mut self) -> Option<PathBuf> {
        let step = "nats-server binary";
        if let Some(path) = &self.args.nats_server {
            return std::path::absolute(path).ok();
        }
        if let Some(found) = bundled::find() {
            return Some(found);
        }
        let (version, dry_run) = (bundled::version(), self.report.dry_run);
        let downloaded = async {
            let dir = bundled::dir()?;
            if dry_run {
                return Ok(dir.join(bundled::EXE));
            }
            bundled::download(&dir).await
        };
        match downloaded.await {
            Ok(exe) => {
                self.report.step(Mark::Done, step, format!("nats-server {version} into {}", exe.display()));
                Some(exe)
            }
            Err(e) => {
                let how = format!("none found {}, and the download failed: {e:#} ({NATS_INSTALL})", bundled::LOOKED_UP);
                self.report.step(Mark::Fail, step, how);
                None
            }
        }
    }
}

/// The address a local nats-server for the URL `url` listens on: its host and port, when a loopback `nats://` one.
pub(super) fn local_listen(url: &str) -> Option<String> {
    let rest = url.strip_prefix("nats://").or_else(|| (!url.contains("://")).then_some(url))?;
    let authority = rest.split(['/', '?', ',']).next()?;
    let authority = authority.rsplit_once('@').map_or(authority, |(_, host)| host);
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) if !host.ends_with(']') || authority.starts_with('[') => (host, port.parse::<u16>().ok()?),
        _ => (authority, 4222),
    };
    let host = match host {
        "localhost" | "127.0.0.1" => "127.0.0.1",
        "[::1]" | "::1" => "[::1]",
        _ => return None,
    };
    Some(format!("{host}:{port}"))
}

/// Whether something accepts connections on `listen`.
pub(super) async fn listening(listen: &str) -> bool {
    let connect = tokio::net::TcpStream::connect(listen);
    matches!(tokio::time::timeout(Duration::from_secs(1), connect).await, Ok(Ok(_)))
}

pub(super) async fn wait_listening(listen: &str) {
    let deadline = tokio::time::Instant::now() + LISTEN_WAIT;
    while !listening(listen).await && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use super::super::config::nats_server_table;
    #[cfg(unix)]
    use super::super::tests::{managed_args, paths, steps};
    use super::*;
    #[cfg(unix)]
    use crate::service::Services;

    #[test]
    fn a_local_server_listens_on_the_loopback_address_of_the_url() {
        assert_eq!(local_listen("nats://127.0.0.1:4222").as_deref(), Some("127.0.0.1:4222"));
        assert_eq!(local_listen("nats://localhost").as_deref(), Some("127.0.0.1:4222"));
        assert_eq!(local_listen("nats://me:pw@localhost:4333").as_deref(), Some("127.0.0.1:4333"));
        assert_eq!(local_listen("nats://[::1]:4222").as_deref(), Some("[::1]:4222"));
        assert_eq!(local_listen("127.0.0.1:5000").as_deref(), Some("127.0.0.1:5000"));
        assert_eq!(local_listen("nats://hub.example:4222"), None);
        assert_eq!(local_listen("tls://127.0.0.1:4222"), None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn setup_honors_the_configured_nats_owner_with_or_without_the_flag() {
        let home = ants_test_support::scratch_dir("setup-existing-nats-owner").canonicalize().unwrap();
        for layout in ["nats.conf", "custom", "custom with leaf.conf"] {
            let home = home.join(layout);
            std::fs::create_dir_all(&home).unwrap();
            let paths = paths(&home);
            std::fs::write(&paths.nats_conf, "listen: 127.0.0.1:4222\n").unwrap();
            let conf = if layout == "nats.conf" { paths.nats_conf.clone() } else { home.join("custom.conf") };
            if layout == "custom with leaf.conf" {
                std::fs::write(&paths.leaf_conf, "listen: 127.0.0.1:4222\n").unwrap();
            }
            if layout != "nats.conf" {
                std::fs::write(&conf, "listen: 127.0.0.1:4222\n").unwrap();
            }
            let relative = conf.strip_prefix(&home).unwrap();
            let config = format!(
                "harness = \"copilot\"\nhuman = \"human\"\nmessenger = true\n{}",
                nats_server_table(relative, None)
            );
            std::fs::write(&paths.config, &config).unwrap();
            let free = tokio::net::TcpSocket::new_v4().unwrap();
            free.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let listen = free.local_addr().unwrap().to_string();
            for flag in [false, true] {
                let mut args = managed_args(Some("/bin/sh"));
                args.managed_nats = flag;
                let mut steps = steps(&args, &paths);
                steps.services = Services::running_under(&home, None);
                assert_eq!(steps.local_nats(&listen).await.unwrap(), (false, Managed::Kept), "{layout}, flag={flag}");
                assert!(steps.services.unit(Service::Nats).is_none(), "{layout}, flag={flag}");
                assert!(
                    steps.report.lines.iter().any(|line| line.contains(&format!("runs {}", conf.display()))),
                    "{:?}",
                    steps.report.lines
                );
                assert_eq!(steps.report.failed, 0);
                assert_eq!(std::fs::read_to_string(&paths.config).unwrap(), config);
                assert!(paths.nats_conf.is_file());
                assert_eq!(paths.leaf_conf.exists(), layout == "custom with leaf.conf");
            }
        }
        std::fs::remove_dir_all(&home).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn setup_refuses_a_separate_service_for_the_named_config_not_another_file() {
        let home = ants_test_support::scratch_dir("setup-existing-nats-conflict").canonicalize().unwrap();
        let paths = paths(&home);
        let named = home.join("custom.conf");
        std::fs::write(&paths.nats_conf, "listen: 127.0.0.1:4222\n").unwrap();
        std::fs::write(&named, "listen: 127.0.0.1:4222\n").unwrap();
        std::fs::write(
            &paths.config,
            format!("harness = \"copilot\"\nmessenger = true\n{}", nats_server_table(&named, None)),
        )
        .unwrap();
        let free = tokio::net::TcpSocket::new_v4().unwrap();
        free.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listen = free.local_addr().unwrap().to_string();
        let unit = if cfg!(target_os = "macos") {
            home.join("Library/LaunchAgents/ants.nats.plist")
        } else {
            home.join(".config/systemd/user/ants-nats.service")
        };
        for flag in [false, true] {
            let mut args = managed_args(Some("/bin/sh"));
            args.managed_nats = flag;
            let mut steps = steps(&args, &paths);
            steps.services = Services::running_under(&home, None);
            Services::install_for_test(&home, None, Service::Nats, "/bin/ants", &paths.nats_conf);
            assert_eq!(steps.local_nats(&listen).await.unwrap(), (false, Managed::Kept));
            assert!(steps.report.lines.iter().all(|line| !line.contains("two owners")));
            std::fs::remove_file(&unit).unwrap();
            Services::install_for_test(&home, None, Service::Nats, "/bin/ants", &named);
            let err = steps.local_nats(&listen).await.unwrap_err();
            assert!(err.to_string().contains("two owners"), "{err:#}");
            assert!(
                steps.report.lines.iter().any(|line| line.contains("remove [nats_server]")),
                "{:?}",
                steps.report.lines
            );
            std::fs::remove_file(&unit).unwrap();
        }
        std::fs::remove_dir_all(&home).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_existing_nats_unit_for_another_config_prints_a_working_switch_without_leaf_conf() {
        let dir = ants_test_support::scratch_dir("setup-other-nats").canonicalize().unwrap();
        let home = dir.join("machine with space");
        std::fs::create_dir_all(&home).unwrap();
        let paths = paths(&home);
        std::fs::write(&paths.nats_conf, "listen: 127.0.0.1:4222\n").unwrap();
        let old = home.join("other.conf");
        std::fs::write(&old, "listen: 127.0.0.1:4222\n").unwrap();
        Services::install_for_test(&home, None, Service::Nats, "/bin/ants", &old);
        let unit = if cfg!(target_os = "macos") {
            home.join("Library/LaunchAgents/ants.nats.plist")
        } else {
            home.join(".config/systemd/user/ants-nats.service")
        };
        let original = std::fs::read_to_string(&unit).unwrap();
        let free = tokio::net::TcpSocket::new_v4().unwrap();
        free.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let mut args = managed_args(Some("/bin/sh"));
        args.managed_nats = false;
        let mut steps = steps(&args, &paths);
        steps.services = Services::running_under(&home, None);
        assert_eq!(steps.local_nats(&free.local_addr().unwrap().to_string()).await.unwrap(), (false, Managed::Off));
        assert_eq!(steps.report.failed, 0);
        assert_eq!(std::fs::read_to_string(&unit).unwrap(), original);
        let line = steps.report.lines.last().unwrap();
        let hint = steps.switch_command(Service::Nats, Some(Path::new("/bin/sh")));
        assert!(line.contains(&hint), "{line}");
        assert!(!hint.contains("install-units.sh"), "{hint}");
        assert!(hint.contains(&format!("--config {}", service::shell_path(&paths.config))), "{hint}");
        assert!(hint.contains("--nats-server /bin/sh"), "{hint}");
        assert!(!paths.leaf_conf.exists());
        let (remove, setup) = hint.split_once("; then run setup again: ").unwrap();
        assert_eq!(remove, steps.services.removal(Service::Nats).unwrap());
        assert!(setup.starts_with("ants-node setup"), "{setup}");
        let bin = dir.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        for name in ["launchctl", "systemctl"] {
            ants_test_support::executable(&bin.join(name), "#!/bin/sh\nexit 0\n");
        }
        let output = std::process::Command::new("/bin/sh")
            .args(["-c", remove])
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(!unit.exists());
        assert_eq!(steps.local_nats(&free.local_addr().unwrap().to_string()).await.unwrap(), (true, Managed::Off));
        assert!(steps.services.state(Service::Nats, &paths.nats_conf) == State::Running);
        assert!(!paths.leaf_conf.exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn running_nats_setup_skips_another_program_and_keeps_its_unit() {
        let home = ants_test_support::scratch_dir("setup-nats-program").canonicalize().unwrap();
        let paths = paths(&home);
        Services::install_for_test(&home, None, Service::Nats, "/bin/ants", &paths.nats_conf);
        let unit = if cfg!(target_os = "macos") {
            home.join("Library/LaunchAgents/ants.nats.plist")
        } else {
            home.join(".config/systemd/user/ants-nats.service")
        };
        let original = std::fs::read_to_string(&unit).unwrap();
        let free = tokio::net::TcpSocket::new_v4().unwrap();
        free.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let args = managed_args(Some("/bin/other-nats-server"));
        let mut steps = steps(&args, &paths);
        steps.services = Services::running_under(&home, None);
        assert!(!steps.nats_service(&free.local_addr().unwrap().to_string()).await);
        assert_eq!(steps.report.failed, 0);
        assert_eq!(std::fs::read_to_string(&unit).unwrap(), original);
        assert!(matches!(
            steps.services.different(Service::Nats, Path::new("/bin/other-nats-server")),
            Some(service::Installed::Different { program: Some(program), .. }) if program == Path::new("/bin/nats-server")
        ));
        std::fs::remove_dir_all(&home).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_daemon_owns_the_managed_nats_server_alone() {
        let home = ants_test_support::scratch_dir("setup-managed-owner").canonicalize().unwrap();
        let paths = paths(&home);
        let (conf, config) = (&paths.leaf_conf, &paths.config);
        std::fs::write(conf, "listen: 127.0.0.1:4222\n").unwrap();
        let services = || {
            Services::answering(&home, |command| {
                let stdout = match command {
                    "id -u" => "501\n",
                    c if c.starts_with("launchctl print") => "\tstate = running\n\tpid = 7\n",
                    _ => "",
                };
                service::Ran { ok: true, stdout: stdout.to_owned(), stderr: String::new() }
            })
        };
        // Bound and not listening: connections are refused, and no server of another test can take the port.
        let free = tokio::net::TcpSocket::new_v4().unwrap();
        free.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let free_listen = free.local_addr().unwrap().to_string();
        let busy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let busy_listen = busy.local_addr().unwrap().to_string();
        let args = managed_args(Some("/bin/sh"));
        let mut steps = steps(&args, &paths);
        let mut owner = async |listen: &str| {
            steps.services = services();
            steps.managed_nats(conf, listen).await.map_err(|e| e.to_string())
        };

        assert_eq!(owner(&free_listen).await, Ok(Managed::New(conf.clone())), "a new config file names it");
        let listens = owner(&busy_listen).await.unwrap_err();
        assert_eq!(listens, format!("--managed-nats: a server listens on {busy_listen} already"));

        std::fs::write(config, "harness = \"copilot\"\nhuman = \"human\"\nmessenger = true\n").unwrap();
        assert_eq!(owner(&busy_listen).await, Ok(Managed::Off), "a config file there is not edited");
        assert_eq!(
            std::fs::read_to_string(config).unwrap(),
            "harness = \"copilot\"\nhuman = \"human\"\nmessenger = true\n"
        );
        std::fs::write(
            config,
            format!("harness = \"copilot\"\nhuman = \"human\"\nmessenger = true\n{}", nats_server_table(conf, None)),
        )
        .unwrap();
        assert_eq!(owner(&busy_listen).await, Ok(Managed::Kept), "the daemon of the file there runs it");

        let unit = if cfg!(target_os = "macos") {
            home.join("Library/LaunchAgents/ants.nats.plist")
        } else {
            home.join(".config/systemd/user/ants-nats.service")
        };
        std::fs::create_dir_all(unit.parent().unwrap()).unwrap();
        let runs = format!("ExecStart=\"/bin/nats-server\" -c \"{0}\"\n<string>{0}</string>\n", conf.display());
        std::fs::write(&unit, runs).unwrap();
        let two = owner(&free_listen).await.unwrap_err();
        assert_eq!(
            two,
            format!("two owners for the nats-server of {}: the ants-nats service and the daemon", conf.display())
        );
        drop(owner);
        assert_eq!(steps.report.failed, 3, "the busy address, the file without the table, the ants-nats service");
        drop((busy, free));
        std::fs::remove_dir_all(&home).unwrap();
    }
}
