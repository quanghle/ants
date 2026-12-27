//! `ants chat`, which bare `ants` runs on a terminal: the full-screen chat UI. A nav of home (what waits for the
//! human), work (the threads by state), the human's channels, the ants and the people, beside the view selected in it,
//! kept live from what the CLI's own connection reads and hears ([`live::Feed`], [`reads::Reads`], [`people::Io`]),
//! and searched ([`search::Searches`]).
//!
//! What it shows and how keys change it is the [`model::Model`]; each view and component has a module of its own,
//! which draws it and takes its keys.

mod acts;
mod ant;
mod ant_io;
mod approvals;
pub(crate) use ants_tui::armed;
mod assistant;
pub(crate) mod attach;
mod board;
mod cards;
mod catchup;
mod channel;
mod chat_loop;
mod clipboard;
mod colonies;
mod command;
mod compact;
mod complete;
mod credentials;
mod dead;
mod dm;
mod exec;
mod faces;
pub(crate) use ants_tui::fold;
mod fold_keys;
mod frame;
mod held;
mod help;
mod home;
mod host;
mod hyperlinks;
mod images;
pub(crate) use ants_tui::{input, markdown, select, style};
mod interrupt;
mod keymap;
pub(crate) use ants_tui::listed;
mod mcp;
mod memories;
mod milestones;
mod model;
mod mouse;
mod nav;
pub(crate) use ants_tui::{notices, react};
mod notify;
mod palette;
#[cfg(test)]
mod parity {
    use super::{keymap, parity_inputs};

    #[test]
    fn every_command_has_a_row() {
        ants_tui::parity::commands_have_rows(&parity_inputs::commands());
    }

    #[test]
    fn every_row_is_taken_by_a_command() {
        ants_tui::parity::rows_have_commands(&parity_inputs::commands());
    }

    #[test]
    fn every_tool_has_a_row_and_every_row_a_tool() {
        ants_tui::parity::tools_have_rows(parity_inputs::tools());
    }

    #[test]
    fn every_place_named_is_in_ants_chat() {
        ants_tui::parity::places_exist(|view| {
            keymap::entries(view).iter().flat_map(|entry| entry.keys.iter().map(|key| (*key, entry.short))).collect()
        });
    }
}
#[cfg(test)]
mod parity_inputs {
    use clap::CommandFactory as _;

    pub(super) fn commands() -> clap::Command {
        crate::cli::Cli::command()
    }

    pub(super) fn tools() -> &'static std::collections::HashSet<String> {
        ants_daemon::mcp::own_names()
    }
}
mod people;
mod question;
mod reads;
mod remind;
mod search;
mod settings;
mod snooze;
mod status;
mod steps;
mod team;
pub(crate) use ants_tui::terminal;
#[cfg(test)]
mod shared_tests;
#[cfg(test)]
mod test_support;
mod thread;
pub(crate) use ants_tui::timeline;
mod trail;
mod tree;
mod tree_io;
mod watched;
mod work;

use std::io::IsTerminal as _;
use std::path::Path;
use std::time::Duration;

use ants_daemon::config::colonies::{Colony, Profiles};
use ants_proto::Following;
use anyhow::{Result, anyhow, bail};
use async_nats::ConnectErrorKind;
use chrono::Utc;
use clap::CommandFactory as _;

use self::acts::Acts;
use self::chat_loop::Chat;
use self::colonies::Colonies;
use self::exec::Exec;
use self::host::BusHost;
use self::model::{Level, Model};
use self::reads::Reads;
use self::search::Searches;
use self::watched::Watched;
use crate::auth::team_dir;
use crate::credentials::approver;
use crate::live;
use crate::people::{presence, sealed};
use crate::threads::thread_meta;

pub use self::status::run as status;

/// How far back `ants chat` reads threads unless told otherwise, as `ants` alone does.
pub const SINCE: Duration = Duration::from_hours(7 * 24);
/// How long reaching the server may take before the first-run hint shows.
const CONNECT_WITHIN: Duration = Duration::from_secs(5);
/// How often keys are read and the screen redrawn when something changed.
const TICK: Duration = Duration::from_millis(50);
/// How often the screen is redrawn anyway, for the ages it shows.
const REDRAW: Duration = Duration::from_secs(1);

/// For bare `ants` without a terminal on stdin and stdout: print the usage and exit 2, as a missing command does.
pub fn usage_without_terminal() {
    if !(std::io::stdin().is_terminal() && std::io::stdout().is_terminal()) {
        eprint!("{}", crate::cli::Cli::command().render_help());
        std::process::exit(2);
    }
}

/// Refuse to run without a terminal to draw on and read keys from, naming the commands that do the same in scripts.
fn terminal_check(stdin: bool, stdout: bool) -> Result<()> {
    if stdin && stdout {
        return Ok(());
    }
    bail!(
        "`ants chat` needs a terminal on stdin and stdout; without one, `ants inbox` reads the replies, `ants thread \
         list` and `ants thread show THREAD` the threads, `ants channel read CHANNEL` a channel, `ants colony` the \
         ants, `ants tools list` the tool requests, and `ants ask` and `ants post` send"
    )
}

/// Why connecting failed, when it is likely for want of a server or of credentials, as on a first run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unreached {
    /// No server answered in time, or none listens there.
    NoServer,
    /// The server refused the connection, and no credentials were given.
    Refused,
}

impl Unreached {
    /// How connecting failed with `e`, if for want of a server or of credentials; `creds` tells whether any were given.
    fn of(e: &anyhow::Error, creds: bool) -> Option<Self> {
        let kind = e.chain().find_map(|e| e.downcast_ref::<async_nats::ConnectError>())?.kind();
        match kind {
            ConnectErrorKind::Io | ConnectErrorKind::TimedOut | ConnectErrorKind::Dns => Some(Self::NoServer),
            ConnectErrorKind::AuthorizationViolation | ConnectErrorKind::Authentication if !creds => {
                Some(Self::Refused)
            }
            _ => None,
        }
    }

    /// What to do about it, the server at `url`.
    fn hint(self, url: &str) -> String {
        let what = match self {
            Self::NoServer => format!("no ants server answered at {} within 5s", host(url)),
            Self::Refused => format!("the server at {} refused a connection without credentials", host(url)),
        };
        format!(
            "{what}. On a first machine, `ants setup` sets up a local server and an ant; to join a hub, `ants login`; \
             `ants --help` lists the commands"
        )
    }
}

/// The server `url` names, without its scheme, any user and password, and the servers after the first.
fn host(url: &str) -> &str {
    let first = url.split(',').next().unwrap_or(url);
    let rest = first.split_once("://").map_or(first, |(_, rest)| rest);
    let rest = rest.rsplit_once('@').map_or(rest, |(_, host)| host);
    rest.split(['/', '?', '#']).next().unwrap_or(rest)
}

/// `ants chat`, as the two-line pane when `compact`, connected as `nats` says; `asked` whether `--colony` or
/// `ANTS_COLONY` named the colony. `/colony use` ends a session and starts the next one in the other colony, as
/// `ants chat --colony` would, nothing of the old carried over; one that cannot be started puts the chat back where it
/// was, saying why.
pub async fn run(nats: &crate::connection::Nats<'_>, since: Duration, compact: bool, asked: bool) -> Result<()> {
    terminal_check(std::io::stdin().is_terminal(), std::io::stdout().is_terminal())?;
    let file = crate::defaults::path()?;
    let load = |file: &Path| {
        Profiles::load(file).unwrap_or_else(|e| {
            tracing::debug!("not reading the colonies of the config file: {e:#}");
            Profiles::default()
        })
    };
    let active = crate::defaults::active().map(|active| active.name.as_str());
    let mut colonies = Colonies::of(load(&file).colonies.keys().cloned(), active, asked);
    // The colony the session is connected to, none for the connection the command line gave.
    let mut at: Option<Colony> = None;
    // Where a failing switch goes back to.
    let mut back: Option<(Option<Colony>, Colonies)> = None;
    let mut notice = None;
    loop {
        let mut started = false;
        let ran = match &at {
            None => {
                let start = Start { keys: team_dir(None), forge: first_forge(), notice: notice.take() };
                Box::pin(session(nats, since, compact, &colonies, start, &mut started)).await
            }
            Some(colony) => {
                match crate::connection::Nats::new(&colony.nats, Some(&colony.creds), colony.js_domain.as_ref(), None) {
                    Ok(own) => {
                        let keys = colony.auth_dir.clone().map_or_else(crate::auth::default_dir, Ok);
                        let start = Start { keys, forge: colony.forge.clone(), notice: notice.take() };
                        Box::pin(session(&own, since, compact, &colonies, start, &mut started)).await
                    }
                    Err(e) => Err(e),
                }
            }
        };
        match ran {
            Ok(None) => return Ok(()),
            Ok(Some(name)) => {
                let profiles = load(&file);
                match profiles.colonies.get(&name) {
                    Some(colony) => {
                        back = Some((at.take(), colonies));
                        colonies = Colonies::of(profiles.colonies.keys().cloned(), Some(&name), true);
                        at = Some(colony.clone());
                    }
                    None => {
                        notice = Some(format!("no colony {name}: {}", profiles.names()));
                        colonies = Colonies::of(profiles.colonies.keys().cloned(), colonies.active.as_deref(), true);
                    }
                }
            }
            Err(e) => match back.take().filter(|_| !started) {
                Some((previous, before)) => {
                    let name = colonies.active.clone().unwrap_or_default();
                    notice = Some(format!("not switched to colony {name}: {e:#}"));
                    (at, colonies) = (previous, before);
                }
                None => return Err(e),
            },
        }
    }
}

/// What a session starts with besides its connection: the auth directory of the colony, where the account key of a
/// hub this machine holds would be; the origin of its forge, if it has one; and the error to show first.
struct Start {
    keys: Result<std::path::PathBuf>,
    forge: Option<String>,
    notice: Option<String>,
}

/// One run of the chat as `nats` connects, until it quits or switches colonies: the colony to switch to. `keys` is the
/// auth directory of the colony, where the account key of a hub this machine holds would be.
async fn session(
    nats: &crate::connection::Nats<'_>,
    since: Duration,
    compact: bool,
    colonies: &Colonies,
    start: Start,
    started: &mut bool,
) -> Result<Option<String>> {
    let me = &nats.me.id;
    if !nats.me.role.is_human() {
        bail!("the credentials of {me} are an ant's; `ants chat` shows what a human reads and answers");
    }
    let chat_state = catchup::state_path(colonies.active.as_deref());
    let kept = chat_state.as_deref().map_or_else(|_| Ok(catchup::ChatState::default()), catchup::load)?;
    // The connection's log lines would go on the main screen before the full screen takes it.
    let _held = live::HeldLogs::hold();
    let (client, js) = reach(nats).await?;
    nats.prepare(&js).await;
    let meta = thread_meta::open(nats, &js).await.map_err(|e| format!("{e:#}"));
    let sealing = sealed::Sealing::of(nats);
    let summaries = catchup::Io::open(nats, client.clone(), js.clone()).await;
    let (feed, state) = live::start(nats, client.clone(), js.clone(), since).await?;
    let meta = meta.map(|m| m.checking(feed.behalf()));
    let ctx = exec::Ctx {
        client,
        js: js.clone(),
        me: nats.me.clone(),
        domain: nats.domain.cloned(),
        meta,
        sealing,
        account: nats.account.clone(),
        keyring: feed.keyring(),
        admin: crate::admin::orders::Admin::of(nats).map_err(|e| format!("{e:#}")),
        reach: nats.reach(),
        forge: start.forge.clone(),
    };
    let feed = feed.with_timelines();
    let reads = Reads::new(js.clone(), nats.domain.cloned(), me.clone(), crate::channel::reads::allowed(nats));
    let acts = Acts::new(
        js.clone(),
        nats.domain.cloned(),
        me.clone(),
        thread_meta::open(nats, &js).await.map(|m| m.checking(feed.behalf())),
    );
    let searches = Searches::new(js.clone(), feed.keyring(), feed.behalf());
    let trees = tree::Io::new(js.clone(), nats.domain.cloned(), me.clone());
    let ants = ant::Io::new(js.clone(), nats.domain.cloned(), me.clone());
    let memories = memories::Io::new(nats, js.clone());
    let mcp = mcp::Io::new(nats, js.clone());
    let settings = settings::Io::new(nats, js.clone());
    let (credentials, holder) =
        credentials::Io::new(js.clone(), nats.url, nats.domain.cloned(), start.keys, approver::LISTEN);
    let creds = crate::people::assistant::signing_creds(nats).map(Path::to_path_buf).map_err(|e| format!("{e:#}"));
    let held = held::Io::new(js.clone(), me.clone(), nats.account.clone(), creds);
    let cards = cards::Io::new(cards::Source::open(nats, &js).await.checking(feed.behalf()));
    let mut model = fresh(state, host(nats.url), compact, colonies, start.forge.clone(), start.notice);
    model.data.credentials.holder = Some(holder);
    restore(&mut model, kept, chat_state.as_deref().ok(), colonies.active.as_deref())?;
    model.catchup.ahead = summaries.ahead();
    let cli = appearance(&mut model)?;
    // The UI shows the replies and the tool requests as they come, so notifications spare this device theirs meanwhile.
    let shown = async {
        let mut screen = live::chat_screen()?;
        let _interaction = terminal::Session::open(cli.mouse);
        let images = cli.inline_images.then(|| images::Io::new(images::picker(), js.clone(), feed.keyring()));
        let watched = Watched {
            acts,
            people: people::Io::new(js.clone()),
            searches,
            trees,
            steps: steps::Io::new(js.clone()),
            ants,
            memories,
            mcp,
            settings,
            credentials,
            held,
            cards,
            summaries,
            images,
            looks: faces::Io::new(js.clone()),
            milestones: milestones::io::Io::new(crate::shared::client(nats, ctx.client.clone(), "ants-chat")),
        };
        let chat = Chat {
            host: BusHost::new(feed, reads, Exec::new(ctx), watched, me.clone()),
            model,
            handover: None,
            attention: terminal::Attention::new(attention_for(cli.notify)),
            home: home::Queue::default(),
            clipboard: None,
            mouse: mouse::Mouse::default(),
            hyperlinks: hyperlinks::supported(),
            switching: None,
        };
        *started = true;
        let ran = Box::pin(chat.run(&mut screen.terminal)).await;
        // A switch ends no chat: the next colony catches up from where the last one left off.
        if !matches!(ran, Ok(Some(_)))
            && let Err(e) = chat_state.and_then(|path| catchup::keep(&path, |kept| kept.ended = Some(Utc::now())))
        {
            tracing::debug!("not keeping when ants chat ended: {e:#}");
        }
        ran
    };
    let (domain, device) = (nats.domain, nats.device);
    let approvals = presence::while_following(&js, domain, me, device, Following::Approvals, shown);
    Box::pin(presence::while_following(&js, domain, me, device, Following::Inbox, Box::pin(approvals))).await
}

fn attention_for(notify: ants_daemon::config::Notify) -> terminal::Notify {
    match notify {
        ants_daemon::config::Notify::Bell => terminal::Notify::Bell,
        ants_daemon::config::Notify::Terminal => terminal::Notify::Terminal,
        ants_daemon::config::Notify::Off => terminal::Notify::Off,
    }
}

/// The forge of the connection the command line gave: the selected colony's, else `[cli]`'s.
fn first_forge() -> Option<String> {
    match crate::defaults::active() {
        Some(active) => active.forge.clone(),
        None => crate::defaults::cli().ok().and_then(|cli| cli.forge),
    }
}

/// The model of a session just starting: nothing of the colony read yet, `notice` the error to show first.
fn fresh(
    state: live::State,
    server: &str,
    compact: bool,
    colonies: &Colonies,
    forge: Option<String>,
    notice: Option<String>,
) -> Model {
    let mut model = Model::new(state, server.to_owned());
    model.compact = compact;
    model.data.colonies = colonies.clone();
    model.data.forge = forge;
    if let Some(notice) = notice {
        model.notify(notice, Level::Error, Utc::now());
    }
    model
}

/// Connect to the server within [`CONNECT_WITHIN`]; failing, say how to reach one when it is the first run's fault.
async fn reach(nats: &crate::connection::Nats<'_>) -> Result<(async_nats::Client, async_nats::jetstream::Context)> {
    match tokio::time::timeout(CONNECT_WITHIN, nats.connect_only("ants-chat")).await {
        Ok(Ok(connected)) => Ok(connected),
        Ok(Err(e)) => match Unreached::of(&e, nats.creds.is_some()) {
            Some(unreached) => Err(anyhow!(unreached.hint(nats.url))),
            None => Err(e),
        },
        Err(_) => Err(anyhow!(Unreached::NoServer.hint(nats.url))),
    }
}

fn appearance(model: &mut Model) -> Result<ants_daemon::config::CliDefaults> {
    let cli = crate::defaults::cli()?;
    model.ui.inline_images = cli.inline_images;
    // Before the alternate screen takes the terminal, which then answers no query of its background.
    model.data.looks = faces::Looks::of_terminal();
    Ok(cli)
}

/// Set `model` as the previous `ants chat` of the colony `colony` left it.
fn restore(model: &mut Model, kept: catchup::ChatState, path: Option<&Path>, colony: Option<&str>) -> Result<()> {
    model.catchup.since = kept.ended;
    model.ui.tools = kept.tools;
    model.ui.channel_tabs = kept.channel_tabs;
    model.ui.fold.folds = kept.folds;
    model.load_history(path.map(|path| path.with_file_name(catchup::scoped(command::HISTORY_FILE, colony))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn without_a_terminal_chat_names_the_commands_for_scripts() {
        assert!(terminal_check(true, true).is_ok());
        for (stdin, stdout) in [(false, true), (true, false), (false, false)] {
            let e = terminal_check(stdin, stdout).unwrap_err().to_string();
            assert!(e.starts_with("`ants chat` needs a terminal"), "{e}");
            assert!(e.contains("`ants inbox`") && e.contains("`ants thread list`"), "{e}");
        }
    }

    #[test]
    fn the_server_shows_without_scheme_user_or_other_servers() {
        assert_eq!(host("nats://127.0.0.1:4222"), "127.0.0.1:4222");
        assert_eq!(host("tls://alice:secret@hub.example:4222,tls://b:4222"), "hub.example:4222");
        assert_eq!(host("wss://hub.example/nats"), "hub.example");
        assert_eq!(host("hub:4222"), "hub:4222");
    }

    #[tokio::test]
    async fn a_first_run_without_a_server_gets_a_hint_instead_of_the_connection_error() {
        // Nothing listens on port 1.
        let me = "human".parse().unwrap();
        let e = ants_daemon::bus::connect("nats://127.0.0.1:1", None, None, &me, "test").await.unwrap_err();
        assert_eq!(Unreached::of(&e, false), Some(Unreached::NoServer), "{e:#}");
        assert_eq!(Unreached::of(&e, true), Some(Unreached::NoServer), "{e:#}");
        let hint = Unreached::NoServer.hint("nats://127.0.0.1:1");
        assert!(hint.starts_with("no ants server answered at 127.0.0.1:1 within 5s."), "{hint}");
        assert!(hint.contains("`ants setup`") && hint.contains("`ants login`") && hint.contains("`ants --help`"));
        assert_eq!(Unreached::of(&anyhow!("reading the stream"), false), None);
    }
}
