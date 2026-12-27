//! Legacy node shell registration and dynamic candidates: subcommands, flags and values over NATS.
//! Operator setup registers through the independent CLI instead.
//! A lookup gives up after [`TIMEOUT`], and on any error completes nothing: it never prints an error or asks for a
//! password, and reads no seed from the OS credential store.

use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::time::Duration;

use ants_daemon::config::{CliDefaults, Summary};
use ants_daemon::delivery::dead;
use ants_daemon::secrets::keystore::Store;
use ants_daemon::{bus, colony};
use ants_proto::{CHANNELS_BUCKET, COLONY_BUCKET, JsDomain, STREAM, UserId};
use anyhow::{Result, anyhow};
use async_nats::jetstream;
use clap::CommandFactory as _;
use clap_complete::engine::{ArgValueCandidates, CompletionCandidate};
use clap_complete::env::CompleteEnv;
use futures::TryStreamExt as _;

use crate::people::humans;
use crate::threads::{thread, thread_meta};
use crate::{defaults, tools};

pub use ants_native::completions::{Shell, VAR};

/// How long a lookup of values over NATS may take.
const TIMEOUT: Duration = Duration::from_secs(2);

/// How many messages a completion of a message id offers at most.
const MESSAGES: usize = 50;

/// Print or install legacy registration for an explicit operator invocation.
pub fn run(shell: Option<Shell>, install: bool) -> Result<()> {
    ants_native::completions::run(shell, install)
}

/// When a script asks for completions, print them and exit; otherwise return. Runs before anything else may print.
pub fn answer() {
    CompleteEnv::with_factory(command).var(VAR).complete();
}

type Dynamic = (&'static [&'static str], &'static str, fn() -> Vec<CompletionCandidate>);
const DYNAMIC: &[Dynamic] = &[
    (&["assistant", "set"], "ant", ants),
    (&["assistant", "key"], "ant", ants),
    (&["board", "create"], "team", teams),
    (&["board", "create"], "channel", channels),
    (&["board", "set"], "team", teams),
    (&["board", "set"], "channel", channels),
    (&["colony", "use"], "name", colonies),
    (&["colony", "remove"], "name", colonies),
    (&["channel", "create"], "members", ants),
    (&["channel", "create"], "messenger", ants),
    (&["channel", "create"], "owner", ants),
    (&["channel", "set"], "channel", channels),
    (&["channel", "set"], "members", ants),
    (&["channel", "set"], "messenger", ants),
    (&["channel", "set"], "owner", ants),
    (&["channel", "add"], "channel", channels),
    (&["channel", "add"], "users", ants),
    (&["channel", "remove"], "channel", channels),
    (&["channel", "remove"], "users", ants),
    (&["channel", "read"], "channel", channels),
    (&["channel", "read"], "thread", threads),
    (&["channel", "delete"], "channel", channels),
    (&["channel", "notify"], "channel", channels),
];

fn command() -> clap::Command {
    let mut command = crate::cli::Cli::command();
    for &(path, arg, candidates) in DYNAMIC {
        command = candidates_at(command, path, arg, candidates);
    }
    command
}

fn candidates_at(
    command: clap::Command,
    path: &[&str],
    arg: &'static str,
    candidates: fn() -> Vec<CompletionCandidate>,
) -> clap::Command {
    if let Some((name, rest)) = path.split_first() {
        command.mut_subcommand(*name, |sub| candidates_at(sub, rest, arg, candidates))
    } else {
        command.mut_args(|a| if a.get_id() == arg { a.add(ArgValueCandidates::new(candidates)) } else { a })
    }
}

/// The ants of the config file and the colony, and the messenger.
pub fn ants() -> Vec<CompletionCandidate> {
    let mut ants = known_ants();
    ants.sort();
    ants.dedup();
    ants.into_iter().map(CompletionCandidate::new).collect()
}

/// [`ants`] as `@ant`, the recipient of `ants ask` or a mention.
pub fn mentions() -> Vec<CompletionCandidate> {
    let mut ants = known_ants();
    ants.sort();
    ants.dedup();
    ants.into_iter().map(|ant| CompletionCandidate::new(format!("@{ant}"))).collect()
}

/// The channels.
pub fn channels() -> Vec<CompletionCandidate> {
    lookup(async |js, _| {
        let kv = js.get_key_value(CHANNELS_BUCKET).await?;
        let keys: Vec<String> = kv.keys().await?.try_collect().await?;
        Ok(keys.into_iter().map(CompletionCandidate::new).collect())
    })
}

/// The colonies of the config file's `[colonies]`.
pub fn colonies() -> Vec<CompletionCandidate> {
    let config = Connection::of(&words()).config;
    let Ok(profiles) = ants_daemon::config::colonies::Profiles::load(&config) else { return Vec::new() };
    profiles
        .colonies
        .into_values()
        .map(|colony| CompletionCandidate::new(colony.name).help(Some(colony.server.unwrap_or(colony.nats).into())))
        .collect()
}

/// The teams.
pub fn teams() -> Vec<CompletionCandidate> {
    let domain = Connection::of(&words()).js_domain;
    lookup(async |js, _| {
        let Some(directory) = crate::teams::read_of(js, domain.as_ref()).await? else { return Ok(Vec::new()) };
        Ok(directory.teams.iter().map(|t| CompletionCandidate::new(t.team.as_str())).collect())
    })
}

/// `last` and the threads the CLI's human took part in recently, most recent first, each with its title, else its
/// latest text.
pub fn threads() -> Vec<CompletionCandidate> {
    let last = CompletionCandidate::new("last").help(Some("the latest thread".into()));
    let creds = Connection::of(&words()).creds;
    let rights = humans::Rights::from_creds(creds.as_deref());
    let titled = rights.is_ok_and(|r| r.may_publish(&thread_meta::titles_right()));
    let recent = lookup(async |js, me| {
        let entries = thread::recent_threads(js, me).await?;
        let mut titles = if titled {
            match thread_meta::Meta::open(js, None, me).await {
                Ok(meta) => meta
                    .opening(
                        crate::people::sealed::Keyring::lazy(creds.as_deref(), &NoStore, js).map(std::sync::Arc::new),
                    )
                    .titles(entries.iter().map(|e| &e.thread_id))
                    .await
                    .unwrap_or_default(),
                Err(_) => Default::default(),
            }
        } else {
            Default::default()
        };
        Ok(entries
            .into_iter()
            .enumerate()
            .map(|(i, e)| {
                let help = match titles.remove(&e.thread_id) {
                    Some(title) => title.title,
                    None => e.text.lines().next().unwrap_or_default().chars().take(60).collect::<String>(),
                };
                CompletionCandidate::new(e.thread_id.to_string()).help(Some(help.into())).display_order(Some(i))
            })
            .collect())
    });
    std::iter::once(last).chain(recent).collect()
}

/// The latest messages to or from the CLI's human whose id starts with `current`, most recent first, each with its
/// route and first line.
pub fn messages(current: &OsStr) -> Vec<CompletionCandidate> {
    let current = current.to_string_lossy().to_ascii_lowercase();
    lookup(async |js, me| {
        let messages = thread::recent_messages(js, me).await?;
        Ok(messages
            .into_iter()
            .filter_map(|e| Some((e.id?.hyphenated().to_string(), e)))
            .filter(|(id, _)| id.starts_with(&current))
            .take(MESSAGES)
            .enumerate()
            .map(|(i, (id, e))| {
                let help = format!("{}: {}", e.route(), crate::text::excerpt(&e.text, 60));
                CompletionCandidate::new(id).help(Some(help.into())).display_order(Some(i))
            })
            .collect())
    })
}

/// The reactions suggested ([`ants_daemon::records::reactions::SUGGESTED`]); any other of the same syntax is taken too.
pub fn reactions() -> Vec<CompletionCandidate> {
    ants_daemon::records::reactions::SUGGESTED.into_iter().map(CompletionCandidate::new).collect()
}

/// The pending tool requests, as `<ant>/<id>`.
pub fn tool_requests() -> Vec<CompletionCandidate> {
    lookup(async |js, _| {
        let stream = js.get_stream(STREAM).await?;
        let pending = tools::pending(js, &stream, chrono::Utc::now()).await?;
        Ok(pending
            .iter()
            .map(|r| CompletionCandidate::new(tools::qualified(r)).help(Some(r.tool.title.clone().into())))
            .collect())
    })
}

/// The dead letters' sequence numbers.
pub fn dead_letters() -> Vec<CompletionCandidate> {
    lookup(async |js, _| {
        let stream = js.get_stream(STREAM).await?;
        let letters = dead::list(&stream).await?;
        Ok(letters
            .into_iter()
            .map(|(seq, l)| {
                let error = l.error.lines().next().unwrap_or_default().chars().take(50).collect::<String>();
                CompletionCandidate::new(seq.to_string()).help(Some(format!("{}: {error}", l.ant).into()))
            })
            .collect())
    })
}

fn known_ants() -> Vec<String> {
    let connection = Connection::of(&words());
    let mut ants = vec![UserId::messenger().to_string()];
    if let Ok(summary) = Summary::load(&connection.config) {
        ants.extend(summary.ants.into_iter().map(|(ant, _)| ant.to_string()));
    }
    ants.extend(lookup(async |js, _| {
        let kv = js.get_key_value(COLONY_BUCKET).await?;
        let entries = colony::list_entries(&kv).await?;
        Ok(entries.into_iter().map(|e| e.ant.to_string()).collect())
    }));
    ants
}

/// The command line being completed: the words after the script's `--`.
fn words() -> Vec<String> {
    let args: Vec<String> = std::env::args_os().map(|a| a.to_string_lossy().into_owned()).collect();
    match args.iter().position(|a| a == "--") {
        Some(i) => args[i + 1..].to_vec(),
        None => Vec::new(),
    }
}

/// How the command being completed would reach NATS, as far as its own flags, the environment and the config file
/// say.
#[derive(Debug, PartialEq, Eq)]
struct Connection {
    nats: String,
    creds: Option<PathBuf>,
    js_domain: Option<JsDomain>,
    human: Option<UserId>,
    config: PathBuf,
}

impl Connection {
    fn of(words: &[String]) -> Self {
        let flag = |name: &str| {
            let long = format!("--{name}");
            let mut found = None;
            for (i, word) in words.iter().enumerate() {
                if word == "--" {
                    break;
                }
                if *word == long {
                    found = words.get(i + 1).cloned().or(found);
                } else if let Some(value) = word.strip_prefix(&format!("{long}=")) {
                    found = Some(value.to_owned());
                }
            }
            found.or_else(|| std::env::var_os(env_of(name)).map(|v: OsString| v.to_string_lossy().into_owned()))
        };
        fn env_of(name: &str) -> &'static str {
            match name {
                "nats" => "ANTS_NATS_URL",
                "creds" => "ANTS_CREDS",
                "js-domain" => "ANTS_JS_DOMAIN",
                "colony" => "ANTS_COLONY",
                _ => ants_daemon::config::ENV,
            }
        }
        let config = flag("config").filter(|c| !c.is_empty()).map(PathBuf::from).or_else(|| defaults::path().ok());
        let config = config.unwrap_or_default();
        let colony = flag("colony").filter(|c| !c.is_empty());
        let file = CliDefaults::load_in(&config, colony.as_deref()).unwrap_or_default();
        Connection {
            nats: flag("nats").or(file.nats).unwrap_or_else(|| crate::cli::DEFAULT_NATS.to_owned()),
            creds: flag("creds").map(PathBuf::from).or(file.creds),
            js_domain: flag("js-domain").and_then(|d| d.parse().ok()).or(file.js_domain),
            human: std::env::var(crate::cli::HUMAN_ENV).ok().and_then(|h| h.parse().ok()).or(file.human),
            config,
        }
    }
}

/// A seed store that has none, so a lookup never reads the OS credential store, which may ask for a password.
struct NoStore;

impl Store for NoStore {
    fn get(&self, _: &str) -> Result<Option<String>> {
        Ok(None)
    }

    fn set(&self, _: &str, _: &str) -> Result<()> {
        Err(anyhow!("no credential store while completing"))
    }

    fn delete(&self, _: &str) -> Result<()> {
        Err(anyhow!("no credential store while completing"))
    }
}

/// What `find` finds over NATS, connected as the command being completed would be, within [`TIMEOUT`]; nothing
/// on any error.
fn lookup<T>(find: impl AsyncFnOnce(&jetstream::Context, &UserId) -> Result<Vec<T>>) -> Vec<T> {
    let connection = Connection::of(&words());
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread().enable_all().build() else { return Vec::new() };
    runtime.block_on(async {
        let found = tokio::time::timeout(TIMEOUT, async {
            let me = humans::Me::from_creds(connection.creds.as_deref(), connection.human.as_ref())?;
            let creds = connection.creds.as_deref();
            let domain = connection.js_domain.as_ref();
            let (_client, js) =
                bus::connect_with(&connection.nats, creds, &NoStore, domain, &me.id, "ants-cli complete").await?;
            find(&js, &me.id).await
        });
        found.await.ok().and_then(Result::ok).unwrap_or_default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notify_completes_its_channel() {
        let mut root = command();
        root.clone().debug_assert();
        root.build();
        let channel = root.find_subcommand("channel").unwrap().find_subcommand("notify").unwrap();
        let positional =
            channel.get_positionals().map(|arg| (arg.get_id().as_str(), arg.get_index())).collect::<Vec<_>>();
        assert_eq!(positional, [("channel", Some(1)), ("level", Some(2))]);
    }

    #[test]
    fn every_dynamic_row_names_an_argument_with_value_candidates() {
        let root = command();
        for &(path, name, _) in DYNAMIC {
            let sub = path.iter().fold(&root, |command, name| {
                command.find_subcommand(*name).unwrap_or_else(|| panic!("missing command {path:?}"))
            });
            let arg = sub
                .get_arguments()
                .find(|arg| arg.get_id() == name)
                .unwrap_or_else(|| panic!("missing argument {name} on {path:?}"));
            assert!(arg.get::<ArgValueCandidates>().is_some(), "missing value candidates for {name} on {path:?}");
        }
    }

    fn words(line: &str) -> Vec<String> {
        line.split(' ').map(str::to_owned).collect()
    }

    #[test]
    fn the_connection_comes_from_the_command_line_being_completed_then_the_config_file() {
        let dir = ants_test_support::scratch_dir("complete-connection").canonicalize().unwrap();
        let config = dir.join("config.toml");
        std::fs::write(&config, "nats = \"nats://leaf:4222\"\n[cli]\ncreds = \"me.creds\"\n").unwrap();
        let config_flag = format!("--config={}", config.display());
        let from_file = Connection::of(&words(&format!("ants spend {config_flag} ")));
        assert_eq!(from_file.nats, "nats://leaf:4222");
        assert_eq!(from_file.creds, Some(dir.join("me.creds")));
        let line = format!("ants --nats nats://hub:4222 spend --creds=other.creds {config_flag} --js-domain hub x");
        let flags = Connection::of(&words(&line));
        assert_eq!(flags.nats, "nats://hub:4222");
        assert_eq!(flags.creds, Some(PathBuf::from("other.creds")));
        assert_eq!(flags.js_domain.as_ref().map(JsDomain::as_str), Some("hub"));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
