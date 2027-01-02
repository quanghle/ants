//! The chat event loop and terminal handover.

use std::ops::ControlFlow;
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use chrono::Utc;
use ratatui::DefaultTerminal;
use ratatui::crossterm::event::{self, Event, KeyEvent, KeyEventKind};

use super::exec::Finished;
use super::host::{Event as HostEvent, Host};
use super::model::{Action, Level, Model};
use super::{REDRAW, TICK, acts, catchup, channel, clipboard, faces, frame, home, hyperlinks, mouse, terminal, thread};
use crate::host::{Command, Part, Read, Request, Update};
use crate::live;

/// The UI: what it shows, and what it reads it from.
pub struct Chat<H> {
    pub host: H,
    pub model: Model,
    pub editor: fn(&str) -> Result<String>,
    pub pager: fn(&str) -> Result<()>,
    pub state: Result<std::path::PathBuf>,
    /// What to hand the terminal over to next.
    pub handover: Option<Handover>,
    pub attention: terminal::Attention,
    pub home: home::Queue,
    pub clipboard: Option<tokio::task::JoinHandle<Result<String>>>,
    pub mouse: mouse::Mouse,
    pub hyperlinks: bool,
    /// The colony to start over in, once the UI ended for it.
    pub switching: Option<String>,
}

/// What takes the terminal for a while.
pub enum Handover {
    /// The editor, on the command bar's text.
    Edit(String),
    /// The pager, on a message's text.
    Page(String),
    Suspend,
}

impl<H: Host> Chat<H> {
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
        started: Instant,
    ) -> Result<ControlFlow<()>> {
        if self.read_terminal(dirty)?.is_break() {
            return Ok(ControlFlow::Break(()));
        }
        if self.home.refresh(&self.model.data, Utc::now(), *dirty, Instant::now()) {
            let count = if self.model.data.home_remote && !self.model.data.home_fresh {
                None
            } else if self.model.data.home_remote {
                Some(self.home.items.len())
            } else {
                Some(self.home.waiting().len())
            };
            self.attention
                .update_count(self.home.waiting(), count, &mut std::io::stdout())
                .context("announcing waiting items")?;
        }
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
    pub async fn run(mut self, terminal: &mut DefaultTerminal, typed_keys: Vec<KeyEvent>) -> Result<Option<String>> {
        let ran = self.serve(terminal, typed_keys).await;
        self.model.keep_history(Utc::now());
        ran.map(|()| self.switching.take())
    }

    async fn serve(&mut self, terminal: &mut DefaultTerminal, typed_keys: Vec<KeyEvent>) -> Result<()> {
        let mut ticks = tokio::time::interval(TICK);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let (mut dirty, mut drawn, started) = (true, Instant::now(), Instant::now());
        // Keys typed while the terminal was asked of its background.
        for key in typed_keys {
            if self.key(key).is_break() {
                return Ok(());
            }
        }
        self.host.watch(&self.model.wanted());
        loop {
            // Anything but a tick changes what shows.
            let actions = tokio::select! {
                _ = ticks.tick() => {
                    if self.tick(terminal, &mut dirty, &mut drawn, started)?.is_break() {
                        return Ok(());
                    }
                    None
                }
                actions = self.changed() => Some(actions?),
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
        }
    }

    /// Wait for word from anything but the ticks, take it in, and return the actions it calls for.
    pub async fn changed(&mut self) -> Result<Vec<Action>> {
        tokio::select! {
            copied = next_clipboard(self.clipboard.as_mut()) => {
                self.clipboard = None;
                let result = copied.context("running clipboard command").and_then(|result| result);
                let (text, level) = match result {
                    Ok(text) => (text, Level::Info),
                    Err(e) => (format!("copying: {e:#}"), Level::Error),
                };
                self.model.notify(text, level, Utc::now());
                Ok(Vec::new())
            }
            event = self.host.next() => match event {
                Update::Messages { part, opening, messages } => {
                    if self.model.openings.accepts(&part, opening) {
                        Ok(self.model.part(part, messages, Utc::now()))
                    } else {
                        Ok(Vec::new())
                    }
                }
                Update::Gone(part) => {
                    self.model.gone(&part);
                    Ok(Vec::new())
                }
                Update::Link(link) => {
                    Ok(self.model.host_link(link, Utc::now()).into_iter().collect())
                }
                Update::Read { part, opening, value } => {
                    if self.model.openings.accepts(&part, opening) {
                        Ok(self.read(value))
                    } else {
                        Ok(Vec::new())
                    }
                }
                Update::Outcome { result, detail, .. } => {
                    let has_detail = detail.is_some();
                    let finished = matches!(&detail, Some(Read::Value(HostEvent::Finished(Finished::Requested(..)))));
                    let mut actions = Vec::new();
                    match result {
                        Ok(outcome) => {
                            for part in outcome.refresh {
                                self.refresh(part);
                            }
                            if !finished && let Some(text) = outcome_text(outcome.lines, outcome.warnings) {
                                self.model.notify(text, Level::Info, Utc::now());
                            }
                        }
                        Err(text) if !has_detail => self.model.notify(text, Level::Error, Utc::now()),
                        Err(_) => {}
                    }
                    if let Some(value) = detail {
                        actions.extend(self.read(value));
                    }
                    Ok(actions)
                }
                Update::Failed { part, opening, text } => {
                    if self.model.openings.accepts(&part, opening) {
                        self.model.failed_history(&part);
                        self.model.notify(text, Level::Error, Utc::now());
                    }
                    Ok(Vec::new())
                }
                Update::Ended(text) => Err(anyhow::anyhow!(text)),
                Update::Unanswered { .. } => Ok(Vec::new()),
            },
        }
    }

    fn read(&mut self, value: Read) -> Vec<Action> {
        match value {
            Read::Value(HostEvent::History(thread, read, opening)) => {
                self.model.history(thread, read, Some(opening), Utc::now())
            }
            Read::Value(HostEvent::Feed(event)) => self.model.take(*event, Utc::now()),
            Read::Value(HostEvent::Home(home, count)) => {
                self.model.data.home_source = Some((*home, count));
                self.model.data.home_fresh = true;
                Vec::new()
            }
            Read::Value(HostEvent::HomeStale) => {
                self.model.data.home_fresh = false;
                Vec::new()
            }
            Read::Value(HostEvent::Read(read)) => {
                self.model.read(read, Utc::now());
                Vec::new()
            }
            Read::Value(HostEvent::Finished(Finished::Requested(_, outcome))) => {
                self.model.outcome(*outcome).into_iter().collect()
            }
            Read::Value(HostEvent::Finished(Finished::Warnings { line, warnings }))
            | Read::Warnings { line, warnings } => {
                self.model.send_warnings(line, warnings, Utc::now());
                Vec::new()
            }
            Read::Value(HostEvent::Viewed(event)) => self.model.view_event(*event, Utc::now()),
            Read::Value(HostEvent::Log(line)) => {
                if let Some(warning) = live::warning(&line) {
                    self.model.notify(warning, Level::Error, Utc::now());
                }
                Vec::new()
            }
        }
    }

    fn refresh(&mut self, part: Part) {
        match part {
            Part::Thread(thread) => {
                if self.model.open() == Some(&thread) {
                    self.start(Command::RefreshHistory(thread));
                }
            }
            Part::Views | Part::Boards => self.start(Command::RefreshPart(part)),
            _ => {}
        }
    }

    /// Edit `text` in the editor, which takes the terminal meanwhile, and take in what it left.
    async fn edit_in(&mut self, terminal: &mut DefaultTerminal, text: String) {
        let edit = self.editor;
        let edited = hand_over(terminal, "the editor", move || edit(&text)).await;
        self.model.edited(edited);
        self.redraw_images();
    }

    /// Show `text` in the pager, which takes the terminal meanwhile.
    async fn page_in(&mut self, terminal: &mut DefaultTerminal, text: String) {
        let page = self.pager;
        if let Err(e) = hand_over(terminal, "the pager", move || page(&text)).await {
            self.model.notify(format!("{e:#}"), Level::Error, Utc::now());
        }
        self.redraw_images();
    }

    /// Have the images drawn again, after the terminal was handed over.
    fn redraw_images(&mut self) {
        self.model.data.images.clear();
        self.start(Command::RedrawImages);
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

    fn start(&mut self, command: Command) {
        self.host.start(Request { id: ants_proto::Uuid::new_v4(), command });
    }

    /// Keep `what` in the chat's state file as `change` sets it, a failure told in a notice.
    fn keep(&mut self, what: &str, change: impl FnOnce(&mut catchup::ChatState)) {
        if let Err(e) =
            self.state.as_ref().map_err(|e| anyhow::anyhow!("{e:#}")).and_then(|path| catchup::keep(path, change))
        {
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
                self.start(Command::Open(thread));
            }
            Action::Change(thread, change, last) => {
                if change == acts::Change::Done(true) {
                    self.start(Command::MarkRead(thread.clone()));
                }
                self.start(Command::Other(Action::Change(thread, change, last)));
            }
            Action::Copy(text) => {
                if self.clipboard.is_some() {
                    self.model.notify("clipboard command already running", Level::Error, Utc::now());
                } else {
                    self.clipboard = Some(tokio::spawn(clipboard::copy(text)));
                }
            }
            Action::MarkRead(thread) => self.start(Command::MarkRead(thread)),
            Action::MarkUnread(thread, seqs) => self.start(Command::MarkUnread(thread, seqs)),
            Action::Run(job, text) => {
                self.model.data.answering.extend(job.answers());
                self.start(Command::Run(job, text));
            }
            Action::Decide(request, verdict) => {
                self.model.data.settled.deciding(&request);
                self.start(Command::Other(Action::Decide(request, verdict)));
            }
            Action::AllowAll(requests) => {
                for request in &requests {
                    self.model.data.settled.deciding(request);
                }
                self.start(Command::Other(Action::AllowAll(requests)));
            }
            Action::Edit(text) => self.handover = Some(Handover::Edit(text)),
            Action::Page(text) => self.handover = Some(Handover::Page(text)),
            Action::MarkChannel(channel, marks) => self.start(Command::MarkChannel(channel, marks)),
            Action::Reactions(_) => {} // The loop watches the model's current list once, including an empty view.
            Action::React(message, reaction, remove) => self.start(Command::React(message, reaction, remove)),
            Action::Settings(ask) => self.start(Command::Other(Action::Settings(ask))),
            Action::KeepTools(tools) => self.keep("how tool calls show", |kept| kept.tools = tools),
            Action::KeepChannelTab(channel, tab) => {
                self.keep("the channel's tab", |kept| channel::keep_tab(&mut kept.channel_tabs, channel, tab));
            }
            Action::KeepFolds(folds) => self.keep("what folds", |kept| kept.folds = folds),
            Action::Search(search) => self.start(Command::Other(Action::Search(search))),
            Action::Summarise(ask) => self.start(Command::Other(Action::Summarise(ask))),
            Action::CancelSubtree(prompts) => {
                let text = format!("asking {} ants to cancel their prompts…", prompts.len());
                self.model.notify(text, Level::Info, Utc::now());
                self.start(Command::Other(Action::CancelSubtree(prompts)));
            }
            Action::Credentials(order) => {
                self.start(Command::Other(Action::Credentials(order)));
            }
            Action::Answer(answer) => {
                self.start(Command::Other(Action::Answer(answer)));
            }
            Action::Refresh => {
                self.start(Command::Refresh);
                if let Some(thread) = self.model.open_thread() {
                    self.host.watch(&self.model.wanted());
                    self.start(Command::RefreshHistory(thread));
                }
            }
        }
        ControlFlow::Continue(())
    }
}

fn outcome_text(lines: Vec<String>, warnings: Vec<String>) -> Option<String> {
    let text = lines.into_iter().chain(warnings).collect::<Vec<_>>().join(" · ");
    (!text.is_empty()).then_some(text)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host::{Opening, Outcome, scripted};
    use ants_proto::ThreadId;

    fn chat() -> Chat<scripted::Host> {
        Chat {
            host: scripted::Host::default(),
            model: crate::test_support::model(),
            editor: |_| Ok(String::new()),
            pager: |_| Ok(()),
            state: Err(anyhow::anyhow!("unused")),
            handover: None,
            attention: terminal::Attention::new(terminal::Notify::Off),
            home: home::Queue::default(),
            clipboard: None,
            mouse: mouse::Mouse::default(),
            hyperlinks: false,
            switching: None,
        }
    }

    #[tokio::test]
    async fn chat_home_is_loading_then_fresh_and_cached_after_reconnect() {
        let mut chat = chat();
        chat.model.data.home_remote = true;
        let opening = chat.model.wanted().into_iter().find(|w| w.part == Part::Home).unwrap().opening;
        chat.host.watch(&chat.model.wanted());
        chat.host.updates.push_back(Update::Link(crate::Link::Connected));
        assert!(chat.changed().await.unwrap().is_empty());
        assert!(home::loading(&chat.model.data));
        assert!(home::waiting_unavailable(&chat.model.data));
        let now = Utc::now();
        let thread = ThreadId::generate();
        let home = ants_proto::api::Home {
            colony: "colony".into(),
            human: "alice".into(),
            epoch: 1,
            revision: 1,
            authorization_epoch: 1,
            observed_at: now,
            basis: ants_proto::api::AssistantBasis::Excluded,
            count: Some(1),
            items: vec![ants_proto::api::HomeItem {
                why: ants_proto::api::HomeReason::Question,
                thread: thread.to_string(),
                at: now,
                latest: now,
                text: "cached question".into(),
                who: None,
                seq: None,
                count: 1,
                also: Vec::new(),
            }],
            evidence: ants_proto::api::HomeEvidence {
                grant: ants_proto::api::Lookup::Absent {
                    key: ants_proto::assistant_grant_key(&"alice".parse().unwrap()),
                    revision: 0,
                },
                record: ants_proto::api::Lookup::NotQueried,
                key_status: ants_proto::api::KeyStatus::NotQueried,
                authorization_epoch: 1,
            },
        };
        let mut refreshed = home.clone();
        refreshed.revision = 2;
        refreshed.count = Some(0);
        refreshed.items.clear();
        chat.host.updates.push_back(Update::Read {
            part: Part::Home,
            opening,
            value: Read::Value(HostEvent::Home(Box::new(home), Some(1))),
        });
        assert!(chat.changed().await.unwrap().is_empty());
        assert!(!home::loading(&chat.model.data));
        assert!(!home::waiting_unavailable(&chat.model.data));
        assert_eq!(home::items(&chat.model.data, now)[0].thread, thread);
        chat.host.updates.push_back(Update::Link(crate::Link::Down(Utc::now())));
        assert!(chat.changed().await.unwrap().is_empty());
        assert!(home::waiting_unavailable(&chat.model.data));
        assert!(chat.model.data.home_source.is_some());
        assert_eq!(home::items(&chat.model.data, now)[0].thread, thread);
        chat.host.updates.push_back(Update::Link(crate::Link::Connected));
        assert!(matches!(chat.changed().await.unwrap().as_slice(), [Action::Refresh]));
        assert!(home::waiting_unavailable(&chat.model.data));
        assert!(!home::loading(&chat.model.data));
        assert_eq!(home::items(&chat.model.data, now)[0].thread, thread);
        chat.host.updates.push_back(Update::Read {
            part: Part::Home,
            opening,
            value: Read::Value(HostEvent::Home(Box::new(refreshed), Some(0))),
        });
        assert!(chat.changed().await.unwrap().is_empty());
        assert!(!home::waiting_unavailable(&chat.model.data));
        assert_eq!(chat.model.data.home_source.as_ref().unwrap().0.revision, 2);
        assert!(home::items(&chat.model.data, now).is_empty());
    }

    #[tokio::test]
    async fn chat_uses_only_host_updates_and_fences_late_view_reads() {
        let mut chat = chat();
        let wanted = chat.model.wanted();
        let views = wanted.iter().find(|wanted| wanted.part == Part::Views).unwrap();
        chat.host.watch(&wanted);
        let failed = |opening, text: &str| Update::Failed { part: Part::Views, opening, text: text.to_owned() };
        chat.host.updates.push_back(failed(Opening(views.opening.0 + 1), "stale"));
        chat.host.updates.push_back(failed(views.opening, "current"));
        assert!(chat.changed().await.unwrap().is_empty());
        assert!(chat.model.notice_at(Utc::now()).is_none());
        assert!(chat.changed().await.unwrap().is_empty());
        assert_eq!(chat.model.notice_at(Utc::now()).unwrap().text, "current");
        chat.host.updates.push_back(Update::Ended("upgrade needed".to_owned()));
        assert_eq!(chat.changed().await.unwrap_err().to_string(), "upgrade needed");
    }

    #[tokio::test]
    async fn chat_shows_a_host_log_only_for_the_current_views_opening() {
        let mut chat = chat();
        let wanted = chat.model.wanted();
        let views = wanted.iter().find(|wanted| wanted.part == Part::Views).unwrap();
        let log = |opening, text: &str| Update::Read {
            part: Part::Views,
            opening,
            value: Read::Value(HostEvent::Log(text.to_owned())),
        };
        chat.host.updates.push_back(log(Opening(0), "2026-11-14T22:08:00Z WARN ants: stale"));
        chat.host.updates.push_back(log(views.opening, "2026-11-14T22:08:00Z WARN ants: current"));
        assert!(chat.changed().await.unwrap().is_empty());
        assert!(chat.model.notice_at(Utc::now()).is_none());
        assert!(chat.changed().await.unwrap().is_empty());
        assert_eq!(chat.model.notice_at(Utc::now()).unwrap().text, "2026-11-14T22:08:00Z WARN ants: current");
    }

    #[tokio::test]
    async fn chat_sends_shared_commands_and_applies_outcome_refreshes_and_text() {
        let mut chat = chat();
        assert!(chat.act(Action::Refresh).is_continue());
        assert!(matches!(chat.host.requests.last().unwrap().command, Command::Refresh));
        assert!(chat.changed().await.unwrap().is_empty());
        let id = ants_proto::Uuid::new_v4();
        chat.host.updates.push_back(Update::Outcome {
            id,
            result: Ok(Outcome { lines: vec!["done".to_owned()], warnings: Vec::new(), refresh: vec![Part::Boards] }),
            detail: None,
        });
        assert!(chat.changed().await.unwrap().is_empty());
        assert!(matches!(chat.host.requests.last().unwrap().command, Command::RefreshPart(Part::Boards)));
        assert_eq!(chat.model.notice_at(Utc::now()).unwrap().text, "done");
        assert!(chat.changed().await.unwrap().is_empty());
        let since = Utc::now();
        chat.host.updates.push_back(Update::Link(crate::Link::Down(since)));
        chat.host.updates.push_back(Update::Link(crate::Link::Connected));
        assert!(chat.changed().await.unwrap().is_empty());
        assert_eq!(chat.model.data.live.link, crate::Link::Down(since));
        assert!(matches!(chat.changed().await.unwrap().as_slice(), [Action::Refresh]));
    }
}
