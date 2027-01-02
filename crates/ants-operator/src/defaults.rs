//! The global `--nats`, `--creds` and `--js-domain`, defaulted from the config file where neither a flag nor the
//! environment sets them, and the human the CLI acts as without credentials (`ANTS_HUMAN`, else the file's `human`).
//! A colony of the file's `[colonies]` (`--colony`, `ANTS_COLONY`, else `[cli]` `colony`) gives the defaults instead of
//! `[cli]` and the top level, and the auth directory and daemon config of the commands that take them ([`active`]).

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use ants_daemon::config::{self, CliDefaults};
use anyhow::{Context as _, Result};
#[cfg(test)]
use clap::Parser as _;
use clap::parser::ValueSource;
use clap::{ArgMatches, CommandFactory as _, FromArgMatches as _};

use crate::cli::{Ants, DaemonCommand, HUMAN_ENV};
use crate::cli::{Cli, Command};

/// Parse the command line, then fill in the connection it leaves to the config file.
pub fn parse() -> Result<Cli> {
    parse_args(std::env::args_os())
}

/// Parse arguments including the executable name, as the process supplies them.
pub(crate) fn parse_args(args: impl IntoIterator<Item = OsString>) -> Result<Cli> {
    let args: Vec<_> = args.into_iter().collect();
    if is_daemon(args.clone()) {
        let named = args.iter().any(|arg| arg.to_str().is_some_and(|a| a == "--colony" || a.starts_with("--colony=")));
        if named {
            let message = "a colony's daemon serves the config file of that colony: give --config FILE, not --colony";
            crate::cli::operator(Ants::<DaemonCommand>::command())
                .error(clap::error::ErrorKind::ArgumentConflict, message)
                .exit();
        }
        let command = crate::cli::operator(Ants::<DaemonCommand>::command());
        return Ok(daemon(Ants::from_arg_matches(&command.get_matches_from(args))?));
    }
    let matches = crate::cli::operator(Cli::command()).get_matches_from(args);
    let mut cli = Cli::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
    if cli.compact && cli.command.is_some() {
        let message = "--compact goes with bare `ants`, or after `ants chat`";
        Cli::command().error(clap::error::ErrorKind::ArgumentConflict, message).exit();
    }
    if !is_local(&cli.command) {
        let path = command_config(&cli).map_or_else(path, |config| Ok(config.to_owned()))?;
        if let Some(active) = apply(&mut cli, &matches, &path)? {
            let _ = ACTIVE.set(active);
        }
    }
    Ok(cli)
}

/// The command's own config file when it gives the connection defaults instead of a selected colony's profile.
fn command_config(cli: &Cli) -> Option<&Path> {
    match &cli.command {
        Some(Command::Keeper(args)) if cli.colony.is_none() => args.config.as_deref(),
        _ => None,
    }
}

/// Whether the command line is `ants daemon`: its first argument that is no global connection option or value of one.
/// Anything else, `--help` and `--version` included, goes through the whole command line.
fn is_daemon(args: impl IntoIterator<Item = OsString>) -> bool {
    let mut args = args.into_iter().skip(1);
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--nats" | "--creds" | "--js-domain" | "--colony") => {
                args.next();
            }
            Some(arg)
                if ["--nats=", "--creds=", "--js-domain=", "--colony="]
                    .iter()
                    .any(|option| arg.starts_with(option)) => {}
            arg => return arg == Some("daemon"),
        }
    }
    false
}

/// The whole command line of a parsed `ants daemon`.
fn daemon(lean: Ants<DaemonCommand>) -> Cli {
    let Ants { nats, creds, js_domain, colony, human, compact, command } = lean;
    Cli { nats, creds, js_domain, colony, human, compact, command: command.map(Command::Daemon) }
}

/// The config file `ANTS_CONFIG` names, else `~/.ants/config.toml`.
pub(crate) fn path() -> Result<PathBuf> {
    match std::env::var_os(config::ENV) {
        Some(path) if !path.is_empty() => Ok(path.into()),
        _ => config::default_path(),
    }
}

/// How long a thread goes without a message before it counts as archived for the CLI's human: `auto_archive` of the
/// config file's `[cli]`; None for never.
pub fn auto_archive() -> Result<Option<std::time::Duration>> {
    Ok(CliDefaults::load(&path()?)?.auto_archive)
}

/// When and whom the CLI asks for catch-up summaries: the summary keys of the config file's `[cli]`.
pub fn summaries() -> Result<config::SummaryConfig> {
    Ok(CliDefaults::load(&path()?)?.summaries)
}

/// The `[cli]` defaults of the config file.
pub fn cli() -> Result<CliDefaults> {
    CliDefaults::load(&path()?)
}

/// The colony a command acts in, when the command line, `ANTS_COLONY` or `[cli]` `colony` selected one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Active {
    pub name: String,
    /// Where `ants-server auth` and the commands taking `--dir` look without it ([`crate::auth::team_dir`]).
    pub auth_dir: Option<PathBuf>,
    /// The daemon config `ants doctor`, `ants signer` and `ants-server auth` read without `--config` ([`config_file`]).
    pub config: Option<PathBuf>,
    /// The origin of the colony's forge, if the profile names one.
    pub forge: Option<String>,
}

static ACTIVE: OnceLock<Active> = OnceLock::new();

/// The colony of this run, once [`parse`] selected one.
pub fn active() -> Option<&'static Active> {
    ACTIVE.get()
}

/// The daemon config without `--config`: the active colony's `config`, else `~/.ants/config.toml`.
pub fn config_file() -> Result<PathBuf> {
    match active().and_then(|active| active.config.clone()) {
        Some(config) => Ok(config),
        None => config::default_path(),
    }
}

/// Whether `command` works on the config file or registers a device, and reads no connection from it: its failing
/// on a config that names an unknown colony would stop the commands that repair it.
fn is_local(command: &Option<Command>) -> bool {
    match command {
        Some(Command::Colony { command: Some(command), .. }) => command.is_local(),
        Some(Command::Login(args)) => args.operation.is_none(),
        _ => false,
    }
}

/// Set the global connection flags that neither the command line nor the environment set from the file at `path`,
/// if it exists, except for `ants daemon` and `ants add`: their flags describe ants, and they read the file's
/// top-level keys themselves. The colony `--colony`, `ANTS_COLONY` or `[cli]` `colony` selects gives the connection
/// where the file is read, and is returned. Without credentials then, the human the CLI acts as comes from
/// [`HUMAN_ENV`], else the file.
fn apply(cli: &mut Cli, matches: &ArgMatches, path: &Path) -> Result<Option<Active>> {
    if is_local(&cli.command) {
        return Ok(None);
    }
    let colony = cli.colony.clone();
    let mut active = None;
    if matches!(cli.command, Some(Command::Add(_))) {
        // The flags of `ants-node add` describe the ant, so the colony gives none of them; it gives the config file and the
        // auth directory, and the daemon the ant is added to.
        active = active_of(CliDefaults::load_in(path, colony.as_deref())?.colony);
    } else if !matches!(cli.command, Some(Command::Daemon(_))) {
        active = connection(cli, matches, path)?;
    }
    if cli.creds.is_none() {
        cli.human = match std::env::var(HUMAN_ENV).ok().filter(|h| !h.is_empty()) {
            Some(human) => Some(human.parse().with_context(|| format!("{HUMAN_ENV}={human:?}"))?),
            None => CliDefaults::load_in(path, colony.as_deref())?.human,
        };
    }
    Ok(active)
}

/// The connection part of [`apply`]. With the three options given and no colony named, the file is not required to
/// load: the colony it makes the default is looked for all the same.
fn connection(cli: &mut Cli, matches: &ArgMatches, path: &Path) -> Result<Option<Active>> {
    let given = |id| matches!(matches.value_source(id), Some(ValueSource::CommandLine | ValueSource::EnvVariable));
    let (nats, creds, js_domain) = (given("nats"), given("creds"), given("js_domain"));
    if nats && creds && js_domain && cli.colony.is_none() {
        return Ok(CliDefaults::load(path).ok().and_then(|defaults| active_of(defaults.colony)));
    }
    let defaults = CliDefaults::load_in(path, cli.colony.as_deref())?;
    if let (false, Some(url)) = (nats, defaults.nats) {
        cli.nats = url;
    }
    if !creds && defaults.creds.is_some() {
        cli.creds = defaults.creds;
    }
    if !js_domain && defaults.js_domain.is_some() {
        cli.js_domain = defaults.js_domain;
    }
    Ok(active_of(defaults.colony))
}

fn active_of(colony: Option<config::colonies::Colony>) -> Option<Active> {
    colony.map(|colony| Active {
        name: colony.name,
        auth_dir: colony.auth_dir,
        config: colony.config,
        forge: colony.forge,
    })
}

/// The `--colony` value: a colony name.
pub(crate) fn colony_name(name: &str) -> Result<String, String> {
    config::colonies::check_name(name).map(|()| name.to_owned()).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolved(args: &str, file: &Path) -> Result<Cli> {
        Ok(resolved_in(args, file)?.0)
    }

    fn resolved_in(args: &str, file: &Path) -> Result<(Cli, Option<Active>)> {
        let matches = Cli::command().try_get_matches_from(["ants"].into_iter().chain(args.split(' ')))?;
        let mut cli = Cli::from_arg_matches(&matches)?;
        let active = apply(&mut cli, &matches, file)?;
        Ok((cli, active))
    }

    fn connection(cli: &Cli) -> (&str, Option<&str>, Option<&str>) {
        (
            &cli.nats,
            cli.creds.as_deref().and_then(Path::to_str),
            cli.js_domain.as_ref().map(ants_proto::JsDomain::as_str),
        )
    }

    #[test]
    fn ants_daemon_parses_the_same_without_the_other_commands() {
        let args = |line: &str| line.split(' ').map(OsString::from).collect::<Vec<_>>();
        for line in ["ants-node daemon", "ants --nats nats://hub:4222 --creds=a.creds daemon --ant a --harness h"] {
            assert!(is_daemon(args(line)), "{line}");
            let lean = daemon(Ants::try_parse_from(args(line)).unwrap());
            let whole = Cli::try_parse_from(args(line)).unwrap();
            assert_eq!(connection(&lean), connection(&whole), "{line}");
            assert_eq!(format!("{:?}", lean.command), format!("{:?}", whole.command), "{line}");
        }
        for line in ["ants", "ants --nats daemon", "ants --compact daemon", "ants --help daemon", "ants ask daemon"] {
            assert!(!is_daemon(args(line)), "{line}");
        }
        for line in ["ants-node daemon --help", "ants --js-domain hub daemon --ant", "ants-node daemon --bogus"] {
            let lean = Ants::<DaemonCommand>::try_parse_from(args(line)).err().unwrap();
            let whole = Cli::try_parse_from(args(line)).err().unwrap();
            assert_eq!((lean.kind(), lean.to_string()), (whole.kind(), whole.to_string()), "{line}");
        }
    }

    #[test]
    fn flags_override_the_file_which_overrides_the_built_in_defaults() {
        let dir = ants_test_support::scratch_dir("cli-defaults").canonicalize().unwrap();
        let file = dir.join("config.toml");
        let none = resolved("colony", &file).unwrap();
        assert_eq!(connection(&none), ("nats://127.0.0.1:4222", None, None), "no file");

        std::fs::write(&file, "nats = \"nats://leaf:4222\"\njs_domain = \"hub\"\n[cli]\ncreds = \"alice.creds\"\n")
            .unwrap();
        let creds = dir.join("alice.creds");
        let from_file = resolved("colony", &file).unwrap();
        assert_eq!(connection(&from_file), ("nats://leaf:4222", creds.to_str(), Some("hub")));
        let listing = resolved("login --server https://hub.example/ants list", &file).unwrap();
        assert_eq!(listing.creds, Some(creds.clone()), "an approver takes configured member credentials");
        let flags = resolved("colony --nats nats://hub:4222 --creds bob.creds --js-domain own", &file).unwrap();
        assert_eq!(connection(&flags), ("nats://hub:4222", Some("bob.creds"), Some("own")));
        let before = resolved("--js-domain own thread list", &file).unwrap();
        assert_eq!(connection(&before), ("nats://leaf:4222", creds.to_str(), Some("own")));

        let daemon = resolved("daemon", &file).unwrap();
        assert_eq!(connection(&daemon), ("nats://127.0.0.1:4222", None, None), "the daemon reads the file itself");

        std::fs::write(&file, "[cli]\nnats = \"nats://leaf:4222\"\ncred = \"alice.creds\"\n").unwrap();
        let err = format!("{:#}", resolved("colony", &file).err().unwrap());
        assert!(err.contains("config.toml") && err.contains("cred"), "{err}");
        assert!(resolved("colony --nats nats://hub:4222 --creds b.creds --js-domain own", &file).is_ok(), "not read");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn keeper_config_supplies_bus_defaults_without_overriding_flags() {
        let dir = ants_test_support::scratch_dir("keeper-connection-defaults").canonicalize().unwrap();
        let default = dir.join("default.toml");
        let explicit = dir.join("keeper.toml");
        std::fs::write(&default, "nats = 'nats://default:4222'\njs_domain = 'default'\n").unwrap();
        std::fs::write(
            &explicit,
            "nats = 'nats://top:4222'\njs_domain = 'top'\n[cli]\nnats = 'nats://keeper:4222'\njs_domain = 'keeper'\n",
        )
        .unwrap();
        let parse = |config: Option<&Path>, flags: &[&str]| {
            let mut args = vec!["ants".to_owned()];
            args.extend(flags.iter().map(|flag| (*flag).to_owned()));
            args.push("keeper".to_owned());
            if let Some(config) = config {
                args.extend(["--config".to_owned(), config.to_str().unwrap().to_owned()]);
            }
            let args = args.into_iter().map(OsString::from);
            let matches = Cli::command().try_get_matches_from(args).unwrap();
            let mut cli = Cli::from_arg_matches(&matches).unwrap();
            let path = command_config(&cli).unwrap_or(&default).to_owned();
            apply(&mut cli, &matches, &path).unwrap();
            cli
        };
        assert_eq!(connection(&parse(None, &[])), ("nats://default:4222", None, Some("default")));
        assert_eq!(connection(&parse(Some(&explicit), &[])), ("nats://keeper:4222", None, Some("keeper")));
        assert_eq!(
            connection(&parse(Some(&explicit), &["--nats", "nats://flag:4222"])),
            ("nats://flag:4222", None, Some("keeper"))
        );
        assert_eq!(
            connection(&parse(Some(&explicit), &["--js-domain", "flag"])),
            ("nats://keeper:4222", None, Some("flag"))
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn keeper_named_colony_takes_connection_defaults_from_its_profile_not_its_config() {
        let dir = ants_test_support::scratch_dir("keeper-colony-connection-defaults").canonicalize().unwrap();
        let default = dir.join("default.toml");
        let explicit = dir.join("keeper.toml");
        std::fs::write(
            &default,
            "nats = 'nats://default:4222'\n[colonies.work]\nnats = 'nats://work:4222'\ncreds = 'work.creds'\njs_domain = 'work'\nconfig = 'work.toml'\n",
        )
        .unwrap();
        std::fs::write(&explicit, "nats = 'nats://wrong:4222'\njs_domain = 'wrong'\n").unwrap();
        let parse = |config: Option<&Path>, flags: &[&str]| {
            let mut args = vec!["ants".to_owned(), "--colony".to_owned(), "work".to_owned()];
            args.extend(flags.iter().map(|flag| (*flag).to_owned()));
            args.push("keeper".to_owned());
            if let Some(config) = config {
                args.extend(["--config".to_owned(), config.to_str().unwrap().to_owned()]);
            }
            let matches = Cli::command().try_get_matches_from(args).unwrap();
            let mut cli = Cli::from_arg_matches(&matches).unwrap();
            assert!(command_config(&cli).is_none());
            let active = apply(&mut cli, &matches, &default).unwrap().unwrap();
            assert_eq!(active.name, "work");
            assert_eq!(active.config, Some(dir.join("work.toml")));
            cli
        };
        let creds = dir.join("work.creds");
        for file in [Some(explicit.as_path()), Some(&dir.join("missing.toml")), None] {
            assert_eq!(connection(&parse(file, &[])), ("nats://work:4222", creds.to_str(), Some("work")));
        }
        assert_eq!(
            connection(&parse(Some(&explicit), &["--nats", "nats://flag:4222", "--js-domain", "flag"])),
            ("nats://flag:4222", creds.to_str(), Some("flag"))
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn flags_then_the_colony_flag_then_the_default_colony_then_cli_give_the_connection() {
        let dir = ants_test_support::scratch_dir("cli-colonies").canonicalize().unwrap();
        let file = dir.join("config.toml");
        let text = "nats = \"nats://top:4222\"\n[cli]\ncolony = \"work\"\nnats = \"nats://legacy:4222\"\ncreds = \"legacy.creds\"\n\
                    [colonies.work]\nnats = \"wss://work.example/nats\"\ncreds = \"work.creds\"\njs_domain = \"hub\"\n\
                    auth_dir = \"work-auth\"\nconfig = \"work.toml\"\n\
                    [colonies.home]\nnats = \"wss://home.example/nats\"\ncreds = \"home.creds\"\n";
        std::fs::write(&file, text).unwrap();
        let path = |name: &str| dir.join(name);

        let (default, active) = resolved_in("thread list", &file).unwrap();
        assert_eq!(connection(&default), ("wss://work.example/nats", path("work.creds").to_str(), Some("hub")));
        let active = active.unwrap();
        assert_eq!(
            (active.name.as_str(), active.auth_dir, active.config),
            ("work", Some(path("work-auth")), Some(path("work.toml")))
        );

        let (add, active) = resolved_in("--colony work add dev-a", &file).unwrap();
        assert_eq!(
            connection(&add),
            ("nats://127.0.0.1:4222", None, None),
            "the flags of `ants-node add` describe the ant"
        );
        let active = active.unwrap();
        assert_eq!((active.name.as_str(), active.config), ("work", Some(path("work.toml"))), "its config and daemon");

        let (flag, active) = resolved_in("--colony home thread list", &file).unwrap();
        assert_eq!(connection(&flag), ("wss://home.example/nats", path("home.creds").to_str(), None));
        assert_eq!(active.unwrap().name, "home", "--colony over [cli] colony, with none of the default colony's keys");

        let (mixed, active) =
            resolved_in("--colony home --nats nats://hub:4222 --js-domain own thread list", &file).unwrap();
        assert_eq!(
            connection(&mixed),
            ("nats://hub:4222", path("home.creds").to_str(), Some("own")),
            "flags over --colony"
        );
        assert_eq!(active.unwrap().name, "home");
        let (all, active) =
            resolved_in("--nats nats://h:1 --creds c.creds --js-domain own thread list", &file).unwrap();
        assert_eq!(connection(&all), ("nats://h:1", Some("c.creds"), Some("own")));
        assert_eq!(active.unwrap().name, "work", "the default colony still gives the auth directory");

        let without = text.replace("colony = \"work\"\n", "");
        std::fs::write(&file, &without).unwrap();
        let (legacy, active) = resolved_in("thread list", &file).unwrap();
        assert_eq!(connection(&legacy), ("nats://legacy:4222", path("legacy.creds").to_str(), None));
        assert!(active.is_none());
        let (named, _) = resolved_in("--colony work thread list", &file).unwrap();
        assert_eq!(connection(&named).0, "wss://work.example/nats");

        let err = format!("{:#}", resolved("--colony play thread list", &file).err().unwrap());
        assert!(err.contains("\"play\"") && err.contains("home, work"), "{err}");
        assert!(resolved("--colony Bad thread list", &file).is_err(), "not a colony name");

        std::fs::write(&file, text.replace("colony = \"work\"", "colony = \"gone\"")).unwrap();
        assert!(resolved("thread list", &file).is_err(), "[cli] colony names no colony");
        for repair in
            ["colony use work", "colony list", "colony remove home", "login --server https://h/ants --name alice"]
        {
            assert!(resolved(repair, &file).is_ok(), "{repair} works on the file, so it reads no connection from it");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
