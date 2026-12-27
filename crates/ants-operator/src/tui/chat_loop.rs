//! The chat event loop and terminal handover.

use std::ops::ControlFlow;
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use chrono::Utc;
use ratatui::DefaultTerminal;
use ratatui::crossterm::event::{self, Event, KeyEvent, KeyEventKind};

use super::exec::Finished;
use super::host::{BusHost, BusRead};
use super::model::{Action, Level, Model};
use super::{REDRAW, TICK, acts, catchup, channel, clipboard, faces, frame, home, hyperlinks, mouse, terminal, thread};
use crate::live;
use crate::messages::{compose, progress};
use ants_tui::host::{Command, Host as _, Read};

/// The UI: what it shows, and what it reads it from.
pub(super) struct Chat {
    pub(super) host: BusHost,
    pub(super) model: Model,
    /// What to hand the terminal over to next.
    pub(super) handover: Option<Handover>,
    pub(super) attention: terminal::Attention,
    pub(super) home: home::Queue,
    pub(super) clipboard: Option<tokio::task::JoinHandle<Result<String>>>,
    pub(super) mouse: mouse::Mouse,
    pub(super) hyperlinks: bool,
    /// The colony to start over in, once the UI ended for it.
    pub(super) switching: Option<String>,
}

/// What takes the terminal for a while.
pub(super) enum Handover {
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
    pub(super) async fn run(mut self, terminal: &mut DefaultTerminal) -> Result<Option<String>> {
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
                ants_tui::host::Update::Messages { part, opening, messages } => {
                    if self.model.openings.accepts(&part, opening) {
                        self.model.part(part, messages, Utc::now())
                    } else {
                        Vec::new()
                    }
                }
                ants_tui::host::Update::Gone(part) => {
                    self.model.gone(&part);
                    Vec::new()
                }
                ants_tui::host::Update::Read { value: Read::Value(BusRead::History(thread, read, opening)), .. } => {
                    self.model.history(thread, read, Some(opening), Utc::now())
                }
                ants_tui::host::Update::Read { value: Read::Value(BusRead::Feed(event)), .. } => {
                    self.model.take(event, Utc::now())
                },
                ants_tui::host::Update::Read { value: Read::Value(BusRead::Read(read)), .. } => {
                    self.model.read(read, Utc::now());
                    Vec::new()
                }
                ants_tui::host::Update::Outcome { detail: Some(Read::Value(BusRead::Finished(Finished::Requested(_, outcome)))), result, .. } => {
                    if let Ok(outcome) = result {
                        for part in outcome.refresh {
                            match part {
                                ants_tui::host::Part::Views => self.host.reads.read_directory(),
                                ants_tui::host::Part::Boards => self.host.reads.read_boards(),
                                _ => {}
                            }
                        }
                    }
                    self.model.outcome(*outcome).into_iter().collect()
                }
                ants_tui::host::Update::Outcome { detail: Some(Read::Value(BusRead::Feed(event))), .. } => self.model.take(event, Utc::now()),
                ants_tui::host::Update::Outcome { detail: Some(Read::Value(BusRead::History(thread, read, opening))), .. } => self.model.history(thread, read, Some(opening), Utc::now()),
                ants_tui::host::Update::Outcome { detail: Some(Read::Value(BusRead::Read(read))), .. } => {
                    self.model.read(read, Utc::now());
                    Vec::new()
                }
                ants_tui::host::Update::Outcome { detail: Some(Read::Value(BusRead::Viewed(event))), .. } => self.model.view_event(event, Utc::now()),
                ants_tui::host::Update::Outcome { result: Err(text), .. } => {
                    self.model.notify(text, Level::Error, Utc::now());
                    Vec::new()
                }
                ants_tui::host::Update::Read { value: Read::Warnings { line, warnings }, .. } => {
                    self.model.send_warnings(line, warnings, Utc::now());
                    Vec::new()
                }
                ants_tui::host::Update::Read { value: Read::Value(BusRead::Viewed(event)), .. } => self.model.view_event(event, Utc::now()),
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
        match terminal::key_of(key).and_then(|key| self.model.key(key, Utc::now())) {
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
                self.host.watch(&self.model.wanted());
                self.host.start(Command::Open(thread));
            }
            Action::Change(thread, change, last) => {
                if change == acts::Change::Done(true) {
                    self.host.start(Command::MarkRead(thread.clone()));
                }
                self.host.action(Action::Change(thread, change, last));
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
                self.host.action(Action::Decide(request, verdict));
            }
            Action::AllowAll(requests) => {
                for request in &requests {
                    self.model.data.settled.deciding(request);
                }
                self.host.action(Action::AllowAll(requests));
            }
            Action::Edit(text) => self.handover = Some(Handover::Edit(text)),
            Action::Page(text) => self.handover = Some(Handover::Page(text)),
            Action::MarkChannel(channel, marks) => self.host.start(Command::MarkChannel(channel, marks)),
            Action::Reactions(_) => {} // The loop watches the model's current list once, including an empty view.
            Action::React(message, reaction, remove) => self.host.start(Command::React(message, reaction, remove)),
            Action::Settings(ask) => self.host.action(Action::Settings(ask)),
            Action::KeepTools(tools) => self.keep("how tool calls show", |kept| kept.tools = tools),
            Action::KeepChannelTab(channel, tab) => {
                self.keep("the channel's tab", |kept| channel::keep_tab(&mut kept.channel_tabs, channel, tab));
            }
            Action::KeepFolds(folds) => self.keep("what folds", |kept| kept.folds = folds),
            Action::Search(search) => self.host.action(Action::Search(search)),
            Action::Summarise(ask) => self.host.action(Action::Summarise(ask)),
            Action::CancelSubtree(prompts) => {
                let text = format!("asking {} ants to cancel their prompts…", prompts.len());
                self.model.notify(text, Level::Info, Utc::now());
                self.host.action(Action::CancelSubtree(prompts));
            }
            Action::Credentials(order) => {
                self.host.action(Action::Credentials(order));
            }
            Action::Answer(answer) => {
                self.host.action(Action::Answer(answer));
            }
            Action::Refresh => {
                self.host.feed.refresh();
                self.host.reads.refresh();
                self.host.watched.refresh();
                if let Some(thread) = self.model.open_thread() {
                    self.host.watch(&self.model.wanted());
                    self.host.refresh_history(thread);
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
