//! `ants chat`, which bare `ants` runs on a terminal: the full-screen chat UI. A nav of home (what waits for the
//! human), work (the threads by state), the human's channels, the ants and the people, beside the view selected in it,
//! kept live from what the CLI's own connection reads and hears ([`live::Feed`], [`reads::Reads`], [`people::Io`]),
//! and searched ([`search::Searches`]).
//!
//! What it shows and how keys change it is the [`model::Model`]; each view and component has a module of its own,
//! which draws it and takes its keys.

mod acts;
mod ant;
mod approvals;
mod armed;
mod assistant;
pub(crate) mod attach;
mod board;
mod cards;
mod catchup;
mod channel;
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
mod fold;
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
mod listed;
mod mcp;
mod memories;
mod milestones;
mod model;
mod mouse;
mod nav;
mod notices;
mod notify;
mod palette;
#[cfg(test)]
mod parity;
mod people;
mod question;
mod react;
mod reads;
mod remind;
mod search;
mod settings;
mod snooze;
mod status;
mod steps;
mod team;
mod terminal;
#[cfg(test)]
mod test_support;
mod thread;
mod timeline;
mod trail;
mod tree;
mod watched;
mod work;

use std::io::IsTerminal as _;
use std::ops::ControlFlow;
use std::path::Path;
use std::time::{Duration, Instant};

use ants_daemon::config::colonies::{Colony, Profiles};
use ants_proto::Following;
use anyhow::{Context as _, Result, anyhow, bail};
use async_nats::ConnectErrorKind;
use chrono::Utc;
use clap::CommandFactory as _;
use ratatui::DefaultTerminal;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use self::acts::Acts;
use self::colonies::Colonies;
use self::exec::{Exec, Finished};
use self::host::{BusHost, BusRead, Command};
use self::model::{Action, Key, Level, Model};
use self::reads::Reads;
use self::search::Searches;
use self::watched::Watched;
use crate::auth::team_dir;
use crate::credentials::approver;
use crate::live::{self, Screen};
use crate::messages::{compose, progress};
use crate::people::{presence, sealed};
use crate::threads::thread_meta;
use ants_tui::host::Host as _;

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
    let mut colonies = Colonies::of(&load(&file), active, asked);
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
                        colonies = Colonies::of(&profiles, Some(&name), true);
                        at = Some(colony.clone());
                    }
                    None => {
                        notice = Some(format!("no colony {name}: {}", profiles.names()));
                        colonies = Colonies::of(&profiles, colonies.active.as_deref(), true);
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
        let mut screen = Screen::open_telling_keys_apart()?;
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
            host: BusHost::new(feed, reads, Exec::new(ctx), watched),
            model,
            handover: None,
            attention: terminal::Attention::new(cli.notify),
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

/// The key `key` is to the UI, if any.
fn key_of(key: KeyEvent) -> Option<Key> {
    if key.code == KeyCode::Enter && key.modifiers.intersects(KeyModifiers::ALT | KeyModifiers::SHIFT) {
        return Some(Key::Newline);
    }
    let (ctrl, alt) = (key.modifiers.contains(KeyModifiers::CONTROL), key.modifiers.contains(KeyModifiers::ALT));
    // AltGr, which the Windows console reports as Ctrl with Alt, types its character.
    if let KeyCode::Char(c) = key.code
        && ctrl
        && alt
        && !c.is_ascii_alphabetic()
    {
        return Some(Key::Char(c));
    }
    if ctrl {
        return match key.code {
            KeyCode::Char('c') => Some(Key::Interrupt),
            // Ctrl-J sends a line feed, which a terminal in raw mode tells from Enter's carriage return.
            KeyCode::Char('j') => Some(Key::Newline),
            // As a terminal without the kitty keyboard protocol sends it.
            KeyCode::Enter => Some(Key::Enter),
            KeyCode::Left => Some(Key::WordLeft),
            KeyCode::Right => Some(Key::WordRight),
            KeyCode::Home => Some(Key::CtrlHome),
            KeyCode::End => Some(Key::CtrlEnd),
            // Ctrl-\ comes as Ctrl-4 from a terminal that sends its control code, as most do.
            KeyCode::Char('4') => Some(Key::Ctrl('\\')),
            KeyCode::Char(c) => Some(Key::Ctrl(c)),
            _ => None,
        };
    }
    if alt {
        match key.code {
            KeyCode::Char(c) => return Some(Key::Alt(c)),
            KeyCode::Backspace => return Some(Key::AltBackspace),
            KeyCode::Left => return Some(Key::WordLeft),
            KeyCode::Right => return Some(Key::WordRight),
            _ => {}
        }
    }
    Some(match key.code {
        KeyCode::Up => Key::Up,
        KeyCode::Down => Key::Down,
        KeyCode::PageUp => Key::PageUp,
        KeyCode::PageDown => Key::PageDown,
        KeyCode::Home => Key::Home,
        KeyCode::End => Key::End,
        KeyCode::Tab | KeyCode::BackTab => Key::Tab,
        KeyCode::Enter => Key::Enter,
        KeyCode::Esc => Key::Esc,
        KeyCode::Backspace => Key::Backspace,
        KeyCode::Delete => Key::Delete,
        KeyCode::Left => Key::Left,
        KeyCode::Right => Key::Right,
        KeyCode::Char(c) => Key::Char(c),
        _ => return None,
    })
}

/// The UI: what it shows, and what it reads it from.
struct Chat {
    host: BusHost,
    model: Model,
    /// What to hand the terminal over to next.
    handover: Option<Handover>,
    attention: terminal::Attention,
    home: home::Queue,
    clipboard: Option<tokio::task::JoinHandle<Result<String>>>,
    mouse: mouse::Mouse,
    hyperlinks: bool,
    /// The colony to start over in, once the UI ended for it.
    switching: Option<String>,
}

/// What takes the terminal for a while.
enum Handover {
    /// The editor, on the command bar's text.
    Edit(String),
    /// The pager, on a message's text.
    Page(String),
    Suspend,
}

impl Chat {
    /// Move the head of the ant shown to its next frame; whether the frame changed.
    fn animate(&mut self, started: Instant) -> bool {
        let now = Utc::now();
        let shown = self.model.ant_wanted().map(|ant| {
            let mood = faces::mood(&self.model.data, &ant, now);
            (ant, mood)
        });
        self.model.data.looks.tick(shown, started.elapsed().as_secs_f64())
    }

    /// Whether a spinner on screen is due its next frame since the screen was `drawn`.
    fn spin(&self, drawn: Instant) -> bool {
        let frame = |at: chrono::DateTime<Utc>| at.timestamp_millis() / thread::SPIN_MS;
        let now = Utc::now();
        self.model.spinning()
            && frame(now) != frame(now - chrono::TimeDelta::from_std(drawn.elapsed()).unwrap_or_default())
    }

    /// Read the terminal and draw what changed, or everything every `REDRAW`.
    fn tick(
        &mut self,
        terminal: &mut DefaultTerminal,
        dirty: &mut bool,
        drawn: &mut Instant,
        logged: &mut Option<String>,
        started: Instant,
    ) -> Result<ControlFlow<()>> {
        if self.read_terminal(dirty)?.is_break() {
            return Ok(ControlFlow::Break(()));
        }
        if self.home.refresh(&self.model.data, Utc::now(), *dirty, Instant::now()) {
            self.attention.update(self.home.waiting(), &mut std::io::stdout()).context("announcing waiting items")?;
        }
        *dirty |= self.held_log(logged);
        self.host.watched.cards.threads(&self.model.data.live.order);
        *dirty |= self.animate(started);
        *dirty |= self.spin(*drawn);
        if *dirty || drawn.elapsed() >= REDRAW {
            self.model.look(Utc::now());
            self.model.follow_drafts();
            if self.model.ui.history.unsaved() {
                self.model.keep_history(Utc::now());
            }
            let frame =
                terminal.draw(|f| frame::draw_home(f, &self.model, Utc::now(), &self.home.items)).context("drawing")?;
            if self.hyperlinks {
                let links = hyperlinks::find(frame.buffer, &self.model);
                hyperlinks::draw(&links, &mut std::io::stdout()).context("drawing hyperlinks")?;
            }
            (*dirty, *drawn) = (false, Instant::now());
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Show the UI until it quits, keeping the bar's history and drafts: the colony it ended for, if it did.
    async fn run(mut self, terminal: &mut DefaultTerminal) -> Result<Option<String>> {
        let ran = self.serve(terminal).await;
        self.model.keep_history(Utc::now());
        ran.map(|()| self.switching.take())
    }

    async fn serve(&mut self, terminal: &mut DefaultTerminal) -> Result<()> {
        let mut ticks = tokio::time::interval(TICK);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let (mut dirty, mut drawn, mut logged, started) = (true, Instant::now(), None, Instant::now());
        // Keys typed while the terminal was asked of its background.
        for key in crate::tty::typed_keys() {
            if self.key(key).is_break() {
                return Ok(());
            }
        }
        loop {
            if let Some(action) = self.model.link(self.host.feed.connected(), Utc::now())
                && self.act(action).is_break()
            {
                return Ok(());
            }
            // Anything but a tick changes what shows.
            let actions = tokio::select! {
                _ = ticks.tick() => {
                    if self.tick(terminal, &mut dirty, &mut drawn, &mut logged, started)?.is_break() {
                        return Ok(());
                    }
                    None
                }
                actions = self.changed() => Some(actions),
            };
            dirty |= actions.is_some();
            for action in actions.into_iter().flatten().chain(self.model.mark_shown()) {
                if self.act(action).is_break() {
                    return Ok(());
                }
            }
            if let Some(handover) = self.handover.take() {
                match handover {
                    Handover::Edit(text) => self.edit_in(terminal, text).await,
                    Handover::Page(text) => self.page_in(terminal, text).await,
                    Handover::Suspend => {
                        if let Err(e) = hand_over(terminal, "suspend", || Ok(terminal::suspend()?)).await {
                            self.model.notify(format!("suspending: {e:#}"), Level::Error, Utc::now());
                        }
                        self.redraw_images();
                    }
                }
                self.attention.resumed();
                dirty = true;
            }
            self.host.watch(&self.model.wanted());
            self.host.watched.watch(&mut self.model);
        }
    }

    /// Wait for word from anything but the ticks, take it in, and return the actions it calls for.
    async fn changed(&mut self) -> Vec<Action> {
        tokio::select! {
            copied = next_clipboard(self.clipboard.as_mut()) => {
                self.clipboard = None;
                let result = copied.context("running clipboard command").and_then(|result| result);
                let (text, level) = match result {
                    Ok(text) => (text, Level::Info),
                    Err(e) => (format!("copying: {e:#}"), Level::Error),
                };
                self.model.notify(text, level, Utc::now());
                Vec::new()
            }
            event = self.host.next() => match event {
                ants_tui::host::Update::Read { value: BusRead::Feed(event), .. } => self.model.take(event, Utc::now()),
                ants_tui::host::Update::Read { value: BusRead::Read(read), .. } => {
                    self.model.read(read, Utc::now());
                    Vec::new()
                }
                ants_tui::host::Update::Outcome { detail: Some(BusRead::Finished(Finished::Requested(_, outcome))), .. } => {
                    self.host.watched.cards.refresh();
                    if outcome.result.as_ref().is_ok_and(|done| done.channel.is_some() || done.teams) {
                        self.host.reads.read_directory();
                    }
                    if outcome.result.as_ref().is_ok_and(|done| done.boards) {
                        self.host.reads.read_boards();
                    }
                    self.model.outcome(*outcome).into_iter().collect()
                }
                ants_tui::host::Update::Read { value: BusRead::Finished(Finished::Warnings { line, warnings }), .. } => {
                    self.model.send_warnings(line, warnings, Utc::now());
                    Vec::new()
                }
                ants_tui::host::Update::Read { value: BusRead::Viewed(event), .. } => self.model.view_event(event, Utc::now()),
                ants_tui::host::Update::Failed { text, .. } | ants_tui::host::Update::Ended(text) => {
                    self.model.notify(text, Level::Error, Utc::now());
                    Vec::new()
                }
                _ => {
                    tracing::debug!("chat host returned an update not yet supplied by the bus");
                    Vec::new()
                }
            },
        }
    }

    /// Edit `text` in the editor, which takes the terminal meanwhile, and take in what it left.
    async fn edit_in(&mut self, terminal: &mut DefaultTerminal, text: String) {
        let edited = hand_over(terminal, "the editor", move || compose::edit_text(&text)).await;
        self.model.edited(edited);
        self.redraw_images();
    }

    /// Show `text` in the pager, which takes the terminal meanwhile.
    async fn page_in(&mut self, terminal: &mut DefaultTerminal, text: String) {
        if let Err(e) = hand_over(terminal, "the pager", move || compose::page_text(&text)).await {
            self.model.notify(format!("{e:#}"), Level::Error, Utc::now());
        }
        self.redraw_images();
    }

    /// Have the images drawn again, after the terminal was handed over.
    fn redraw_images(&mut self) {
        self.host.watched.redraw_images(&mut self.model);
    }

    /// Tell of a warning the progress log held since it was `logged`, whether one shows.
    fn held_log(&mut self, logged: &mut Option<String>) -> bool {
        let log = progress::last_held_log();
        if log == *logged {
            return false;
        }
        let warning = log.as_deref().and_then(live::warning);
        *logged = log;
        let Some(warning) = warning else { return false };
        self.model.notify(warning, Level::Error, Utc::now());
        true
    }

    /// Act on the keys pressed, setting `dirty` when the screen is to be drawn again; breaks on quitting.
    fn read_terminal(&mut self, dirty: &mut bool) -> Result<ControlFlow<()>> {
        while event::poll(Duration::ZERO).context("reading the terminal")? {
            match event::read().context("reading the terminal")? {
                Event::Key(key) if key.kind != KeyEventKind::Release => {
                    *dirty = true;
                    if self.key(key).is_break() {
                        return Ok(ControlFlow::Break(()));
                    }
                }
                Event::Paste(text) => {
                    *dirty = true;
                    self.model.paste(&text, Utc::now());
                }
                Event::Resize(..) => *dirty = true,
                Event::FocusGained => self.attention.focus(true),
                Event::FocusLost => self.attention.focus(false),
                Event::Mouse(event) if terminal::mouse() => {
                    *dirty = true;
                    if let Some(action) = self.mouse.event(&mut self.model, event, Utc::now())
                        && self.act(action).is_break()
                    {
                        return Ok(ControlFlow::Break(()));
                    }
                }
                _ => {}
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Act on `key` pressed; breaks on quitting.
    fn key(&mut self, key: KeyEvent) -> ControlFlow<()> {
        match key_of(key).and_then(|key| self.model.key(key, Utc::now())) {
            Some(action) => self.act(action),
            None => ControlFlow::Continue(()),
        }
    }

    /// Keep `what` in the chat's state file as `change` sets it, a failure told in a notice.
    fn keep(&mut self, what: &str, change: impl FnOnce(&mut catchup::ChatState)) {
        let colony = self.model.data.colonies.active.as_deref();
        if let Err(e) = catchup::state_path(colony).and_then(|path| catchup::keep(&path, change)) {
            self.model.notify(format!("keeping {what}: {e:#}"), Level::Error, Utc::now());
        }
    }

    fn act(&mut self, action: Action) -> ControlFlow<()> {
        match action {
            Action::Quit => return ControlFlow::Break(()),
            Action::Switch(name) => {
                self.switching = Some(name);
                return ControlFlow::Break(());
            }
            Action::Suspend => self.handover = Some(Handover::Suspend),
            Action::Open(thread) => {
                self.host.start(Command::Open(thread));
            }
            Action::Change(thread, change, last) => {
                if change == acts::Change::Done(true) {
                    self.host.start(Command::MarkRead(thread.clone()));
                }
                self.host.watched.acts.change(thread, change, last);
            }
            Action::Copy(text) => {
                if self.clipboard.is_some() {
                    self.model.notify("clipboard command already running", Level::Error, Utc::now());
                } else {
                    self.clipboard = Some(tokio::spawn(clipboard::copy(text)));
                }
            }
            Action::MarkRead(thread) => self.host.start(Command::MarkRead(thread)),
            Action::MarkUnread(thread, seqs) => self.host.start(Command::MarkUnread(thread, seqs)),
            Action::Run(job, text) => {
                self.model.data.answering.extend(job.answers());
                self.host.start(Command::Run(job, text));
            }
            Action::Decide(request, verdict) => {
                self.model.data.settled.deciding(&request);
                self.host.feed.decide(*request, verdict, self.model.data.me().clone());
            }
            Action::AllowAll(requests) => {
                for request in &requests {
                    self.model.data.settled.deciding(request);
                }
                self.host.feed.allow_all(requests, self.model.data.me().clone());
            }
            Action::Edit(text) => self.handover = Some(Handover::Edit(text)),
            Action::Page(text) => self.handover = Some(Handover::Page(text)),
            Action::MarkChannel(channel, marks) => self.host.start(Command::MarkChannel(channel, marks)),
            Action::Reactions(_) => {} // The loop watches the model's current list once, including an empty view.
            Action::React(message, reaction, remove) => self.host.start(Command::React(message, reaction, remove)),
            Action::Settings(ask) => self.host.watched.settings.ask(ask),
            Action::KeepTools(tools) => self.keep("how tool calls show", |kept| kept.tools = tools),
            Action::KeepChannelTab(channel, tab) => {
                self.keep("the channel's tab", |kept| channel::keep_tab(&mut kept.channel_tabs, channel, tab));
            }
            Action::KeepFolds(folds) => self.keep("what folds", |kept| kept.folds = folds),
            Action::Search(search) => self.host.watched.searches.start(search),
            Action::Summarise(ask) => self.host.watched.summaries.ask(ask),
            Action::CancelSubtree(prompts) => {
                let text = format!("asking {} ants to cancel their prompts…", prompts.len());
                self.model.notify(text, Level::Info, Utc::now());
                self.host.watched.trees.cancel(prompts);
            }
            Action::Credentials(order) => {
                if !self.host.watched.credentials.order(order) {
                    self.model.data.credentials.busy = None;
                    self.model.notify("another answer to a request runs", Level::Error, Utc::now());
                }
            }
            Action::Answer(answer) => {
                if !self.host.watched.held.answer(answer) {
                    self.model.data.held.busy = None;
                    self.model.notify("another answer to what is held runs", Level::Error, Utc::now());
                }
            }
            Action::Refresh => {
                self.host.feed.refresh();
                self.host.reads.refresh();
                self.host.watched.refresh();
                if let Some(thread) = self.model.open_thread() {
                    self.host.feed.load_history(thread, true);
                }
            }
        }
        ControlFlow::Continue(())
    }
}

async fn next_clipboard(
    copying: Option<&mut tokio::task::JoinHandle<Result<String>>>,
) -> std::result::Result<Result<String>, tokio::task::JoinError> {
    match copying {
        Some(copying) => copying.await,
        None => std::future::pending().await,
    }
}

/// Run `run`, as the editor or pager `what` names, with the terminal handed over to it meanwhile.
async fn hand_over<T: Send + 'static>(
    terminal: &mut DefaultTerminal,
    what: &str,
    run: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    terminal::pause();
    live::keyboard(false);
    live::bracket_pastes(false);
    ratatui::restore();
    let ran = tokio::task::spawn_blocking(run).await;
    terminal::restore_raw().context("setting up the terminal")?;
    live::bracket_pastes(true);
    live::keyboard(true);
    terminal.clear().context("drawing")?;
    ran.with_context(|| format!("running {what}"))?
}

/// The OSC 52 sequence that has the terminal put `text` on its clipboard, through SSH and tmux alike.
fn osc52(text: &str) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::with_capacity(text.len().div_ceil(3) * 4);
    for chunk in text.as_bytes().chunks(3) {
        let bytes = [chunk[0], chunk.get(1).copied().unwrap_or(0), chunk.get(2).copied().unwrap_or(0)];
        let n = u32::from(bytes[0]) << 16 | u32::from(bytes[1]) << 8 | u32::from(bytes[2]);
        for at in 0..4 {
            let sextet = (n >> (18 - 6 * at)) & 63;
            encoded.push(if at <= chunk.len() { char::from(ALPHABET[sextet as usize]) } else { '=' });
        }
    }
    format!("\x1b]52;c;{encoded}\x07")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_is_the_text_in_base64_in_an_osc_52_sequence() {
        assert_eq!(osc52(""), "\x1b]52;c;\x07");
        assert_eq!(osc52("f"), "\x1b]52;c;Zg==\x07");
        assert_eq!(osc52("fo"), "\x1b]52;c;Zm8=\x07");
        assert_eq!(osc52("foo"), "\x1b]52;c;Zm9v\x07");
        assert_eq!(osc52("héllo wörld"), "\x1b]52;c;aMOpbGxvIHfDtnJsZA==\x07");
    }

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
    fn ctrl_keys_but_ctrl_c_are_left_to_the_views() {
        let key = |code, modifiers| key_of(KeyEvent::new(code, modifiers));
        assert_eq!(key(KeyCode::Char('c'), KeyModifiers::CONTROL), Some(Key::Interrupt));
        assert_eq!(key(KeyCode::Char('k'), KeyModifiers::CONTROL), Some(Key::Ctrl('k')));
        assert_eq!(key(KeyCode::Char('4'), KeyModifiers::CONTROL), Some(Key::Ctrl('\\')), "Ctrl-\\ as sent");
        assert_eq!(key(KeyCode::Char('?'), KeyModifiers::SHIFT), Some(Key::Char('?')));
        assert_eq!(key(KeyCode::BackTab, KeyModifiers::SHIFT), Some(Key::Tab));
        assert_eq!(key(KeyCode::F(1), KeyModifiers::NONE), None);
        assert_eq!(key(KeyCode::Enter, KeyModifiers::ALT), Some(Key::Newline));
        assert_eq!(key(KeyCode::Enter, KeyModifiers::SHIFT), Some(Key::Newline));
        assert_eq!(key(KeyCode::Char('j'), KeyModifiers::CONTROL), Some(Key::Newline), "a line feed");
        assert_eq!(key(KeyCode::Enter, KeyModifiers::CONTROL), Some(Key::Enter));
        assert_eq!(key(KeyCode::Char('b'), KeyModifiers::ALT), Some(Key::Alt('b')), "not typed");
        assert_eq!(key(KeyCode::Backspace, KeyModifiers::ALT), Some(Key::AltBackspace));
        assert_eq!(key(KeyCode::Left, KeyModifiers::CONTROL), Some(Key::WordLeft));
        assert_eq!(key(KeyCode::Right, KeyModifiers::ALT), Some(Key::WordRight));
        let alt_gr = KeyModifiers::CONTROL | KeyModifiers::ALT;
        assert_eq!(key(KeyCode::Char('@'), alt_gr), Some(Key::Char('@')), "AltGr on Windows types");
        assert_eq!(key(KeyCode::Char('€'), alt_gr), Some(Key::Char('€')));
        assert_eq!(key(KeyCode::Enter, KeyModifiers::NONE), Some(Key::Enter));
        assert_eq!(key(KeyCode::Backspace, KeyModifiers::NONE), Some(Key::Backspace));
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
