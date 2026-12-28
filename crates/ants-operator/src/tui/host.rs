//! The legacy chat host: today's bus feed, reads, exec and watched views behind the shared seam.

use std::collections::{HashMap, HashSet, VecDeque};

use ants_proto::{ChannelId, Reaction, ThreadId, UserId, Uuid};
use ants_tui::host::{Command, Event, Host, Opening, Part, Read, Request, Update, Wanted};

use super::exec::{Exec, Finished};
use super::model::Action;
use super::reads::{self, Reads};
use super::watched::{ViewEvent, Watched};
use crate::live::{self, Feed};

type Pending<K> = HashMap<K, VecDeque<Uuid>>;

pub struct BusHost {
    pub feed: Feed,
    pub reads: Reads,
    pub exec: Exec,
    pub watched: Watched,
    reactions: Vec<Uuid>,
    /// Keep each request id for the session so retries cannot replay it, even after its outcome was delivered.
    seen: HashSet<Uuid>,
    opening: Pending<ThreadId>,
    history_openings: HashMap<ThreadId, Opening>,
    marked: Pending<ThreadId>,
    unmarked: Pending<ThreadId>,
    channels: Pending<ChannelId>,
    reacted: Pending<(Uuid, Reaction, bool)>,
    ready: VecDeque<Update>,
    wanted: HashMap<Part, Opening>,
    link: Option<ants_tui::Link>,
    logged: Option<String>,
    views: HashMap<ViewKey, VecDeque<Uuid>>,
    decisions: VecDeque<(Uuid, Action)>,
    deciding: Option<Uuid>,
    me: UserId,
}

fn classified<T>(result: anyhow::Result<T>) -> anyhow::Result<T> {
    result.map_err(|e| {
        if e.is::<ants_tui::live::Unanswered>() {
            e
        } else if ants_daemon::bus::unanswered(&e) {
            anyhow::Error::new(ants_tui::live::Unanswered).context(format!("{e:#}"))
        } else {
            anyhow::anyhow!("{e:#}")
        }
    })
}

fn classify(value: Event) -> Event {
    use ants_tui::live::Event as LiveEvent;
    use ants_tui::reads::Read;
    match value {
        Event::Feed(event) => Event::Feed(Box::new(match *event {
            LiveEvent::HubReached(result) => LiveEvent::HubReached(classified(result)),
            LiveEvent::Stored(result) => LiveEvent::Stored(classified(result)),
            LiveEvent::FollowEnded(result) => LiveEvent::FollowEnded(classified(result)),
            LiveEvent::Colony(result) => LiveEvent::Colony(classified(result)),
            LiveEvent::Decided(result) => LiveEvent::Decided(classified(result)),
            other => other,
        })),
        Event::History(thread, result, opening) => Event::History(thread, classified(result), opening),
        Event::Read(read) => Event::Read(match read {
            Read::Marker(result) => Read::Marker(classified(result)),
            Read::ChannelMarkers(result) => Read::ChannelMarkers(classified(result)),
            Read::Directory(result) => Read::Directory(classified(result)),
            Read::Teams(result) => Read::Teams(classified(result)),
            Read::ChannelMarked(channel, result) => Read::ChannelMarked(channel, classified(result)),
            Read::BoardsFailed(error) => Read::BoardsFailed(classified::<()>(Err(error)).unwrap_err()),
            Read::Marked(thread, result) => Read::Marked(thread, classified(result)),
            Read::OpenMarked(thread, result) => Read::OpenMarked(thread, classified(result)),
            Read::Unmarked(thread, result) => Read::Unmarked(thread, classified(result)),
            Read::Reacted(message, reaction, remove, result) => {
                Read::Reacted(message, reaction, remove, classified(result))
            }
            other => other,
        }),
        Event::Finished(Finished::Requested(id, mut outcome)) => {
            outcome.result = classified(outcome.result);
            Event::Finished(Finished::Requested(id, outcome))
        }
        Event::Viewed(event) => Event::Viewed(Box::new(classify_view(*event))),
        other => other,
    }
}

fn classify_view(event: ViewEvent) -> ViewEvent {
    use super::{acts, ant, cards, catchup, people, steps, tree};
    match event {
        ViewEvent::Acted(acts::Acted::About(thread, result)) => {
            ViewEvent::Acted(acts::Acted::About(thread, classified(result)))
        }
        ViewEvent::Acted(acts::Acted::Changed(thread, change, result)) => {
            ViewEvent::Acted(acts::Acted::Changed(thread, change, classified(result)))
        }
        ViewEvent::People(people::Event::Online(result)) => {
            ViewEvent::People(people::Event::Online(classified(result)))
        }
        ViewEvent::Found(result) => ViewEvent::Found(classified(result)),
        ViewEvent::Cards(cards::Read { titles, meta, done_acting, spend, today, reminders }) => {
            ViewEvent::Cards(cards::Read {
                titles: classified(titles),
                meta: classified(meta),
                done_acting,
                spend: classified(spend),
                today: classified(today),
                reminders: classified(reminders),
            })
        }
        ViewEvent::Summarised(catchup::Summarised { ask, result, warnings }) => {
            ViewEvent::Summarised(catchup::Summarised { ask, result: classified(result), warnings })
        }
        ViewEvent::Tree(tree::Event::Cancelled(outcomes)) => ViewEvent::Tree(tree::Event::Cancelled(
            outcomes.into_iter().map(|(ant, thread, result)| (ant, thread, classified(result))).collect(),
        )),
        ViewEvent::Steps(steps::Event(thread, result)) => ViewEvent::Steps(steps::Event(thread, classified(result))),
        ViewEvent::Ant(ant::Event::Move(ant, result)) => ViewEvent::Ant(ant::Event::Move(ant, classified(result))),
        other => other,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ViewKey {
    Change(ThreadId),
    Search,
    Summarise(super::catchup::Ask),
    Cancel(Vec<(UserId, ThreadId)>),
    Credentials,
    Answer,
    Settings(UserId),
    ReadSettings(UserId),
}

impl BusHost {
    pub fn new(feed: Feed, reads: Reads, exec: Exec, watched: Watched, me: UserId) -> Self {
        Self {
            feed,
            reads,
            exec,
            watched,
            reactions: Vec::new(),
            seen: HashSet::new(),
            opening: HashMap::new(),
            history_openings: HashMap::new(),
            marked: HashMap::new(),
            unmarked: HashMap::new(),
            channels: HashMap::new(),
            reacted: HashMap::new(),
            ready: VecDeque::new(),
            wanted: HashMap::new(),
            link: Some(ants_tui::Link::Connected),
            logged: None,
            views: HashMap::new(),
            decisions: VecDeque::new(),
            deciding: None,
            me,
        }
    }

    fn completed(&mut self, ids: Vec<Uuid>, result: Result<(), String>, detail: Event) -> Update {
        let detail = classify(detail);
        let refresh = match &detail {
            Event::Read(reads::Read::Marked(..) | reads::Read::OpenMarked(..) | reads::Read::Unmarked(..)) => {
                vec![Part::Inbox]
            }
            Event::Read(reads::Read::ChannelMarked(channel, _)) => vec![Part::Channel(channel.clone())],
            Event::Read(reads::Read::Reacted(message, ..)) => vec![Part::Reactions(*message)],
            Event::Viewed(event) => match event.as_ref() {
                ViewEvent::Acted(super::acts::Acted::Changed(thread, ..)) => vec![Part::Thread(thread.clone())],
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        let mut ids = ids.into_iter();
        let id = ids.next().expect("a requested outcome");
        for id in ids {
            self.ready.push_back(Update::Outcome {
                id,
                result: result.clone().map(|()| outcome_with(refresh.clone())),
                detail: None,
            });
        }
        Update::Outcome { id, result: result.map(|()| outcome_with(refresh)), detail: Some(Read::Value(detail)) }
    }

    fn supersede(&mut self, except: Option<&ThreadId>) {
        self.opening.retain(|old, ids| {
            if except == Some(old) || self.wanted.contains_key(&Part::Thread(old.clone())) {
                return true;
            }
            for id in ids.drain(..) {
                self.ready.push_back(Update::Outcome { id, result: Ok(outcome()), detail: None });
            }
            false
        });
    }

    fn fence(&mut self, thread: &ThreadId, opening: Opening) {
        if self.history_openings.get(thread).is_some_and(|old| *old != opening) {
            for id in self.opening.remove(thread).into_iter().flatten() {
                self.ready.push_back(Update::Outcome { id, result: Ok(outcome()), detail: None });
            }
        }
    }

    pub fn refresh_history(&mut self, thread: ThreadId) {
        self.supersede(Some(&thread));
        let opening = self.wanted.get(&Part::Thread(thread.clone())).copied().unwrap_or_default();
        self.fence(&thread, opening);
        self.history_openings.insert(thread.clone(), opening);
        self.feed.load_history(thread, true);
    }

    fn start_view(&mut self, id: Uuid, action: Action) {
        let key = match &action {
            Action::Change(thread, ..) => Some(ViewKey::Change(thread.clone())),
            Action::Search(_) => Some(ViewKey::Search),
            Action::Summarise(ask) => Some(ViewKey::Summarise(ask.clone())),
            Action::CancelSubtree(prompts) => Some(ViewKey::Cancel(sorted(prompts))),
            Action::Credentials(_) => Some(ViewKey::Credentials),
            Action::Answer(_) => Some(ViewKey::Answer),
            Action::Settings(super::settings::Ask::Read(ant) | super::settings::Ask::Set(ant, ..)) => {
                Some(match &action {
                    Action::Settings(super::settings::Ask::Read(_)) => ViewKey::ReadSettings(ant.clone()),
                    _ => ViewKey::Settings(ant.clone()),
                })
            }
            _ => None,
        };
        if let Some(key) = key {
            if matches!(key, ViewKey::ReadSettings(_)) {
                let replaced = self
                    .views
                    .keys()
                    .filter(|key| matches!(key, ViewKey::ReadSettings(_)))
                    .cloned()
                    .collect::<Vec<_>>();
                for key in replaced {
                    self.supersede_view(&key);
                }
            } else if matches!(key, ViewKey::Search) {
                self.supersede_view(&key);
            }
            self.views.entry(key).or_default().push_back(id);
        }
        match action {
            Action::Change(thread, change, last) => self.watched.acts.change(thread, change, last),
            Action::Search(search) => self.watched.searches.start(search),
            Action::Summarise(ask) => self.watched.summaries.ask(ask),
            Action::CancelSubtree(prompts) => self.watched.trees.cancel(prompts),
            Action::Credentials(order) => {
                if !self.watched.credentials.order(order.clone()) {
                    self.views.get_mut(&ViewKey::Credentials).and_then(VecDeque::pop_back);
                    let text = "another answer to a request runs".to_owned();
                    self.ready.push_back(Update::Outcome {
                        id,
                        result: Err(text.clone()),
                        detail: Some(Read::Value(Event::Viewed(Box::new(ViewEvent::Credentials(
                            super::credentials::Event::Done(order, Err(text)),
                        ))))),
                    });
                }
            }
            Action::Answer(answer) => {
                if !self.watched.held.answer(answer.clone()) {
                    self.views.get_mut(&ViewKey::Answer).and_then(VecDeque::pop_back);
                    let text = "another answer to what is held runs".to_owned();
                    self.ready.push_back(Update::Outcome {
                        id,
                        result: Err(text.clone()),
                        detail: Some(Read::Value(Event::Viewed(Box::new(ViewEvent::Held(super::held::Event::Done(
                            Box::new(answer),
                            Err(text),
                        )))))),
                    });
                }
            }
            Action::Settings(ask) => self.watched.settings.ask(ask),
            Action::Decide(..) | Action::AllowAll(_) => {
                self.decisions.push_back((id, action));
                self.next_decision();
            }
            _ => self.ready.push_back(Update::Outcome {
                id,
                result: Err("not a watched chat request".to_owned()),
                detail: None,
            }),
        }
    }

    fn supersede_view(&mut self, key: &ViewKey) {
        for id in self.views.remove(key).into_iter().flatten() {
            self.ready.push_back(Update::Outcome { id, result: Ok(outcome()), detail: None });
        }
    }

    fn replaced_settings(&mut self) {
        for ant in self.watched.settings.replaced() {
            self.supersede_view(&ViewKey::ReadSettings(ant));
        }
    }

    fn next_decision(&mut self) {
        if self.deciding.is_some() {
            return;
        }
        let Some((id, action)) = self.decisions.pop_front() else { return };
        self.deciding = Some(id);
        match action {
            Action::Decide(request, verdict) => self.feed.decide(*request, verdict, self.me.clone()),
            Action::AllowAll(requests) => self.feed.allow_all(requests, self.me.clone()),
            _ => unreachable!("only decisions are queued"),
        }
    }

    fn view_outcome(&mut self, event: &ViewEvent) -> Option<(Uuid, Result<(), String>)> {
        let (key, result) = match event {
            ViewEvent::Acted(super::acts::Acted::Changed(thread, _, result)) => {
                (ViewKey::Change(thread.clone()), result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}")))
            }
            ViewEvent::Found(result) => (ViewKey::Search, result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"))),
            ViewEvent::Summarised(summary) => (
                ViewKey::Summarise(summary.ask.clone()),
                summary.result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}")),
            ),
            ViewEvent::Tree(super::tree::Event::Cancelled(outcomes)) => {
                let prompts = outcomes.iter().map(|(ant, thread, _)| (ant.clone(), thread.clone())).collect::<Vec<_>>();
                let failed = outcomes.iter().find_map(|(_, _, result)| result.as_ref().err());
                (ViewKey::Cancel(sorted(&prompts)), failed.map_or(Ok(()), |e| Err(format!("{e:#}"))))
            }
            ViewEvent::Credentials(super::credentials::Event::Done(_, result)) => {
                (ViewKey::Credentials, result.clone().map(|_| ()))
            }
            ViewEvent::Held(super::held::Event::Done(_, result)) => (ViewKey::Answer, result.clone().map(|_| ())),
            ViewEvent::Settings(super::settings::Event::Sent(ant, sent)) => {
                let result = match sent {
                    super::settings::Sent::Sending => return None,
                    super::settings::Sent::Failed(e) | super::settings::Sent::Refused(_, e) => Err(e.clone()),
                    _ => Ok(()),
                };
                (ViewKey::Settings(ant.clone()), result)
            }
            ViewEvent::Settings(super::settings::Event::Read(ant, result)) => {
                (ViewKey::ReadSettings(ant.clone()), result.as_ref().map(|_| ()).map_err(Clone::clone))
            }
            _ => return None,
        };
        let id = pop(&mut self.views, &key)?.pop()?;
        Some((id, result))
    }
}

fn pop<K: Eq + std::hash::Hash>(pending: &mut Pending<K>, key: &K) -> Option<Vec<Uuid>> {
    let ids = pending.get_mut(key)?;
    let id = ids.pop_front()?;
    if ids.is_empty() {
        pending.remove(key);
    }
    Some(vec![id])
}

fn take<K: Eq + std::hash::Hash>(pending: &mut Pending<K>, key: &K) -> Option<Vec<Uuid>> {
    pending.remove(key).map(Vec::from)
}

fn sorted(prompts: &[(UserId, ThreadId)]) -> Vec<(UserId, ThreadId)> {
    let mut prompts = prompts.to_vec();
    prompts.sort();
    prompts
}

fn outcome() -> ants_tui::host::Outcome {
    outcome_with(Vec::new())
}

fn outcome_with(refresh: Vec<Part>) -> ants_tui::host::Outcome {
    ants_tui::host::Outcome { lines: Vec::new(), warnings: Vec::new(), refresh }
}

impl Host for BusHost {
    fn watch(&mut self, wanted: &[Wanted]) {
        self.wanted = wanted.iter().map(|wanted| (wanted.part.clone(), wanted.opening)).collect();
        for wanted in wanted {
            if let Some(views) = &wanted.views {
                self.watched.watch(views);
            }
        }
        if let Some(reactions) = changed_reactions(&self.reactions, wanted) {
            self.reactions = reactions.clone();
            self.reads.watch_reactions(reactions);
        }
        let link =
            if self.feed.connected() { ants_tui::Link::Connected } else { ants_tui::Link::Down(chrono::Utc::now()) };
        let changed = match (self.link, link) {
            (Some(ants_tui::Link::Down(_)), ants_tui::Link::Down(_)) => false,
            (Some(ants_tui::Link::Unreached(_)), ants_tui::Link::Unreached(_)) => false,
            (old, new) => old != Some(new),
        };
        if changed {
            self.link = Some(link);
            self.ready.push_back(Update::Link(link));
        }
        let log = crate::messages::progress::last_held_log();
        if let Some(opening) = self.wanted.get(&Part::Views)
            && log != self.logged
        {
            self.logged.clone_from(&log);
            if let Some(line) = log {
                self.ready.push_back(Update::Read {
                    part: Part::Views,
                    opening: *opening,
                    value: Read::Value(Event::Log(line)),
                });
            }
        }
    }

    fn start(&mut self, request: Request) {
        if !self.seen.insert(request.id) {
            return;
        }
        match request.command {
            Command::Run(job, text) => self.exec.run_request(job, text, request.id),
            Command::Other(action) => self.start_view(request.id, action),
            Command::Refresh => {
                self.feed.refresh();
                self.reads.refresh();
                self.watched.refresh();
                self.ready.push_back(Update::Outcome { id: request.id, result: Ok(outcome()), detail: None });
            }
            Command::RefreshHistory(thread) => {
                self.refresh_history(thread);
                self.ready.push_back(Update::Outcome { id: request.id, result: Ok(outcome()), detail: None });
            }
            Command::RefreshPart(part) => {
                match &part {
                    Part::Views => self.reads.read_directory(),
                    Part::Boards => self.reads.read_boards(),
                    _ => {}
                }
                self.ready.push_back(Update::Outcome { id: request.id, result: Ok(outcome()), detail: None });
            }
            Command::RedrawImages => {
                self.watched.redraw_images();
                self.ready.push_back(Update::Outcome { id: request.id, result: Ok(outcome()), detail: None });
            }
            Command::Open(thread) => {
                self.supersede(Some(&thread));
                let opening = self.wanted.get(&Part::Thread(thread.clone())).copied().unwrap_or_default();
                self.fence(&thread, opening);
                let same = self.opening.contains_key(&thread);
                self.opening.entry(thread.clone()).or_default().push_back(request.id);
                if !same {
                    self.history_openings.insert(thread.clone(), opening);
                    self.feed.load_history(thread.clone(), true);
                }
                self.reads.mark_open(thread);
            }
            Command::MarkRead(thread) => {
                self.marked.entry(thread.clone()).or_default().push_back(request.id);
                self.reads.mark_read(thread);
            }
            Command::MarkUnread(thread, seqs) => {
                self.unmarked.entry(thread.clone()).or_default().push_back(request.id);
                self.reads.mark_unread(thread, seqs);
            }
            Command::MarkChannel(channel, mark) => {
                if self.reads.mark_channel(channel.clone(), mark) {
                    self.channels.entry(channel).or_default().push_back(request.id);
                } else {
                    self.ready.push_back(Update::Outcome {
                        id: request.id,
                        result: Err("the credentials cannot mark channel posts read".to_owned()),
                        detail: None,
                    });
                }
            }
            Command::React(message, reaction, remove) => {
                self.reacted.entry((message, reaction.clone(), remove)).or_default().push_back(request.id);
                self.reads.react(message, reaction, remove);
            }
        }
    }

    async fn next(&mut self) -> Update {
        self.replaced_settings();
        if let Some(update) = self.ready.pop_front() {
            return update;
        }
        let (part, value) = tokio::select! {
            event = self.feed.next() => {
                if let live::Event::Stored(Ok(entries)) = event {
                    let opening = self.wanted.get(&Part::Feed).copied().unwrap_or(Opening(1));
                    return Update::Messages { part: Part::Feed, opening, messages: ants_tui::host::Messages::Stored(entries) };
                } else if let live::Event::History(thread, read) = event {
                    let result = read.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"));
                    let opening = self.history_openings.remove(&thread).unwrap_or_else(|| self.wanted.get(&Part::Thread(thread.clone())).copied().unwrap_or_default());
                    let detail = Event::History(thread.clone(), read, opening);
                    if let Some(ids) = take(&mut self.opening, &thread) {
                        return self.completed(ids, result, detail);
                    }
                    (Part::Thread(thread), detail)
                } else if let live::Event::Decided(result) = event {
                    if let Some(id) = self.deciding.take() {
                        let value = result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"));
                        self.next_decision();
                        return self.completed(vec![id], value, Event::Feed(Box::new(live::Event::Decided(result))));
                    }
                    (Part::Feed, Event::Feed(Box::new(live::Event::Decided(result))))
                } else {
                    (Part::Feed, Event::Feed(Box::new(event)))
                }
            },
            read = self.reads.next() => {
                let part = read_part(&read);
                let (ids, result) = match &read {
                    reads::Read::Marked(thread, result) => (pop(&mut self.marked, thread), result.as_ref().copied().map_err(|e| format!("{e:#}"))),
                    reads::Read::Unmarked(thread, result) => (pop(&mut self.unmarked, thread), result.as_ref().copied().map_err(|e| format!("{e:#}"))),
                    reads::Read::ChannelMarked(channel, result) => (pop(&mut self.channels, channel), result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"))),
                    reads::Read::Reacted(message, reaction, remove, result) => (pop(&mut self.reacted, &(*message, reaction.clone(), *remove)), result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"))),
                    _ => (None, Ok(())),
                };
                if let Some(ids) = ids {
                    return self.completed(ids, result, Event::Read(read));
                }
                (part, Event::Read(read))
            },
            finished = self.exec.next() => match finished {
                Finished::Requested(id, outcome) => {
                    self.watched.cards.refresh();
                    let result = match &outcome.result {
                        Ok(done) => {
                            let mut refresh = Vec::new();
                            if done.channel.is_some() || done.teams { refresh.push(Part::Views); }
                            if done.boards { refresh.push(Part::Boards); }
                            if let Some(thread) = &done.open { refresh.push(Part::Thread(thread.clone())); }
                            Ok(ants_tui::host::Outcome { lines: vec![done.line.clone()], warnings: done.warnings.clone(), refresh })
                        }
                        Err(e) => Err(format!("{e:#}")),
                    };
                    return Update::Outcome { id, result, detail: Some(Read::Value(classify(Event::Finished(Finished::Requested(id, outcome))))) };
                }
                Finished::Warnings { line, warnings } => {
                    let opening = self.wanted.get(&Part::Commands).copied().unwrap_or(Opening(0));
                    return Update::Read { part: Part::Commands, opening, value: Read::Warnings { line, warnings } };
                }
            },
            event = self.watched.next() => {
                self.replaced_settings();
                if let Some((id, result)) = self.view_outcome(&event) {
                    return self.completed(vec![id], result, Event::Viewed(Box::new(event)));
                }
                (Part::Views, Event::Viewed(Box::new(event)))
            },
        };
        let (part, opening) = if let Event::History(_, _, opening) = &value {
            (part, *opening)
        } else if let Some(opening) = self.wanted.get(&part) {
            (part, *opening)
        } else if let Some(opening) = self.wanted.get(&Part::Views) {
            (Part::Views, *opening)
        } else {
            (part, Opening(0))
        };
        Update::Read { part, opening, value: Read::Value(classify(value)) }
    }
}

/// A shown thread or channel explicitly replaces its list, even when empty; other views leave the last one watched.
fn changed_reactions(current: &[Uuid], wanted: &[Wanted]) -> Option<Vec<Uuid>> {
    let mut shown = false;
    let mut reactions = Vec::new();
    for wanted in wanted {
        match &wanted.part {
            Part::Reactions(message) => {
                shown = true;
                reactions.push(*message);
            }
            Part::Thread(_) | Part::Channel(_) => shown = true,
            _ => {}
        }
    }
    (shown && current != reactions).then_some(reactions)
}

fn read_part(read: &reads::Read) -> Part {
    match read {
        reads::Read::Marker(_) => Part::Inbox,
        reads::Read::ChannelMarked(channel, _) => Part::Channel(channel.clone()),
        reads::Read::Marked(thread, _) | reads::Read::OpenMarked(thread, _) | reads::Read::Unmarked(thread, _) => {
            Part::Thread(thread.clone())
        }
        reads::Read::Reactions(messages, _) if messages.len() == 1 => Part::Reactions(messages[0]),
        reads::Read::Reacted(message, _, _, _) => Part::Reactions(*message),
        _ => Part::Views,
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;

    use ants_daemon::records::reactions::Reactions;
    use ants_daemon::sync::MutexExt as _;
    use ants_proto::{ChannelPost, Reacted, Reaction};

    use super::super::exec;
    use super::*;
    use crate::test_support::live::{at, user};
    use crate::tui::model::Page;
    use crate::tui::test_support::{model, post};
    use crate::tui::{nav, thread};

    #[test]
    fn real_unanswered_errors_are_classified_without_hiding_textual_failures() {
        use async_nats::jetstream::context::{GetStreamError, GetStreamErrorKind, RequestError, RequestErrorKind};
        let real =
            GetStreamError::with_source(GetStreamErrorKind::Request, RequestError::new(RequestErrorKind::NoResponders));
        let real = anyhow::Error::from(real).context("opening bucket ants_channels");
        let error = classified::<()>(Err(real)).unwrap_err();
        assert!(error.downcast_ref::<GetStreamError>().is_none());
        assert!(ants_tui::live::read_error("channels", &error).is_none());
        let text = anyhow::anyhow!("real timeout in application");
        assert!(
            ants_tui::live::read_error("channels", &classified::<()>(Err(text)).unwrap_err())
                .unwrap()
                .contains("real timeout")
        );
    }

    async fn host(server: &crate::test_support::Server) -> BusHost {
        use crate::connection::Nats;
        use crate::tui::{
            cards, catchup, credentials, faces, held, images, mcp, memories, milestones, people, search, settings,
            steps,
        };
        let me = user("alice");
        let creds = server.creds_as(&me, ants_proto::Role::Human);
        let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
        let (client, js) = nats.connect("test").await.unwrap();
        nats.prepare(&js).await;
        let feed = Feed::new(client.clone(), js.clone(), std::time::Duration::from_hours(24)).await.unwrap();
        let ctx = exec::Ctx {
            client: client.clone(),
            js: js.clone(),
            me: nats.me.clone(),
            domain: None,
            meta: Err("unused".to_owned()),
            sealing: crate::people::sealed::Sealing::of(&nats),
            account: None,
            keyring: None,
            admin: Err("unused".to_owned()),
            reach: nats.reach(),
            forge: None,
        };
        let (credentials, _) = credentials::Io::new(
            js.clone(),
            nats.url,
            None,
            Err(anyhow::anyhow!("unused")),
            std::time::Duration::from_secs(1),
        );
        let watched = Watched {
            acts: super::super::acts::Acts::new(js.clone(), None, me.clone(), Err(anyhow::anyhow!("unused"))),
            people: people::Io::new(js.clone()),
            searches: search::Searches::new(js.clone(), None, None),
            trees: crate::tui::tree_io::Io::new(js.clone(), None, me.clone()),
            steps: steps::Io::new(js.clone()),
            ants: crate::tui::ant_io::Io::new(js.clone(), None, me.clone()),
            memories: memories::Io::new(&nats, js.clone()),
            mcp: mcp::Io::new(&nats, js.clone()),
            settings: settings::Io::new(&nats, js.clone()),
            credentials,
            held: held::Io::new(js.clone(), me.clone(), None, Err("unused".to_owned())),
            cards: cards::Io::new(cards::Source::open(&nats, &js).await),
            summaries: catchup::Io::open(&nats, client.clone(), js.clone()).await,
            images: None::<images::Io>,
            looks: faces::Io::new(js.clone()),
            milestones: milestones::io::Io::new(crate::shared::client(&nats, client, "test")),
        };
        BusHost::new(feed, Reads::new(js, None, me.clone(), true), Exec::new(ctx), watched, me)
    }

    #[tokio::test]
    async fn bus_host_supersedes_opens_silently_and_retains_outcomes_when_next_is_cancelled() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let (a, b) = (ThreadId::generate(), ThreadId::generate());
        let (first, second) = (Uuid::new_v4(), Uuid::new_v4());
        let mut pending = false;
        for _ in 0..20 {
            let mut next = Box::pin(Host::next(&mut host));
            if std::future::poll_fn(|cx| std::task::Poll::Ready(next.as_mut().poll(cx))).await.is_pending() {
                pending = true;
                break;
            }
        }
        assert!(pending, "the host waits once its startup updates are drained");
        Host::start(&mut host, Request { id: first, command: Command::Open(a) });
        Host::start(&mut host, Request { id: second, command: Command::Open(b) });
        let next = Box::pin(Host::next(&mut host));
        drop(next);
        assert!(
            matches!(host.ready.pop_front(), Some(Update::Outcome { id, result: Ok(_), detail: None }) if id == first)
        );
        Host::start(&mut host, Request { id: second, command: Command::Open(ThreadId::generate()) });
        assert_eq!(host.opening.values().map(VecDeque::len).sum::<usize>(), 1);
        assert!(host.ready.is_empty());
    }

    #[tokio::test]
    async fn bus_host_refresh_silently_supersedes_an_open_for_another_thread() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let a = ThreadId::generate();
        let b = ThreadId::generate();
        let id = Uuid::new_v4();
        Host::start(&mut host, Request { id, command: Command::Open(a) });
        host.refresh_history(b);
        assert!(
            matches!(host.ready.pop_front(), Some(Update::Outcome { id: got, result: Ok(_), detail: None }) if got == id)
        );
        assert!(host.opening.is_empty());
    }

    #[tokio::test]
    async fn bus_host_watches_shared_view_data_and_completes_shared_refreshes() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let mut model = model();
        let ant = user("dev-a");
        model.select(nav::Item::Ant(ant.clone()));
        let wanted = model.wanted();
        Host::watch(&mut host, &wanted);
        assert_eq!(host.wanted.get(&Part::Views), Some(&Opening(1)));
        let views = wanted.iter().find(|wanted| wanted.part == Part::Views).unwrap().views.as_ref().unwrap();
        assert_eq!(views.ant, Some(ant));
        for command in [Command::Refresh, Command::RefreshPart(Part::Boards), Command::RedrawImages] {
            let id = Uuid::new_v4();
            Host::start(&mut host, Request { id, command });
            assert!(host.ready.iter().any(
                |update| matches!(update, Update::Outcome { id: got, result: Ok(_), detail: None } if *got == id)
            ));
        }
    }

    #[tokio::test]
    async fn bus_host_sends_held_warnings_with_the_watched_opening_once() {
        use std::io::Write as _;
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let mut model = model();
        let _guard = crate::messages::progress::TEST_HELD.locked();
        let _held = crate::live::HeldLogs::hold();
        let line = "2026-11-14T22:08:00Z WARN ants: lost";
        crate::messages::progress::log_writer().write_all(format!("{line}\n").as_bytes()).unwrap();
        Host::watch(&mut host, &model.wanted());
        Host::watch(&mut host, &model.wanted());
        crate::messages::progress::release_logs();
        let logs = host
            .ready
            .iter()
            .filter_map(|update| match update {
                Update::Read { part: Part::Views, opening, value: Read::Value(Event::Log(text)) } => {
                    Some((*opening, text.as_str()))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(logs.len(), 1);
        assert!(model.wanted().iter().any(|wanted| wanted.part == Part::Views && wanted.opening == logs[0].0));
        assert_eq!(logs[0].1, line);
    }

    #[tokio::test]
    async fn stacked_threads_each_finish_their_history_and_refresh_preserves_the_covered_read() {
        let Some(server) = crate::test_support::Server::start() else { return };
        for refresh in [false, true] {
            let mut host = Box::pin(host(&server)).await;
            let (a, b) = (ThreadId::generate(), ThreadId::generate());
            let (first, second) = (Uuid::new_v4(), Uuid::new_v4());
            Host::watch(&mut host, &[Wanted::new(Part::Thread(a.clone()), Opening(1))]);
            Host::start(&mut host, Request { id: first, command: Command::Open(a.clone()) });
            Host::watch(
                &mut host,
                &[Wanted::new(Part::Thread(a.clone()), Opening(1)), Wanted::new(Part::Thread(b.clone()), Opening(2))],
            );
            if refresh {
                host.refresh_history(b.clone());
            } else {
                Host::start(&mut host, Request { id: second, command: Command::Open(b.clone()) });
            }
            let expected = if refresh { vec![first] } else { vec![first, second] };
            let mut got = Vec::new();
            let mut saw_b = false;
            tokio::time::timeout(std::time::Duration::from_secs(8), async {
                while got.len() < expected.len() || (refresh && !saw_b) {
                    match Host::next(&mut host).await {
                        Update::Outcome { id, result, detail } if expected.contains(&id) => {
                            assert!(result.is_ok(), "{id}: {result:?}");
                            if let Some(Read::Value(Event::History(thread, _, _))) = detail {
                                if thread == b {
                                    saw_b = true;
                                }
                            } else {
                                panic!("an open needs its history");
                            }
                            got.push(id);
                        }
                        Update::Read { value: Read::Value(Event::History(thread, _, _)), .. } if thread == b => {
                            saw_b = true;
                        }
                        _ => {}
                    }
                }
            })
            .await
            .unwrap_or_else(|_| panic!("missing histories: {got:?}, expected: {expected:?}, refresh: {refresh}"));
            for id in expected {
                assert_eq!(got.iter().filter(|got| **got == id).count(), 1);
            }
        }
    }

    #[tokio::test]
    async fn covered_reopening_before_history_fences_the_old_request_but_keeps_the_new_one() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let thread = ThreadId::generate();
        let (old, new) = (Uuid::new_v4(), Uuid::new_v4());
        Host::watch(&mut host, &[Wanted::new(Part::Thread(thread.clone()), Opening(1))]);
        Host::start(&mut host, Request { id: old, command: Command::Open(thread.clone()) });
        Host::watch(&mut host, &[Wanted::new(Part::Thread(thread.clone()), Opening(2))]);
        Host::start(&mut host, Request { id: new, command: Command::Open(thread.clone()) });
        assert!(
            matches!(host.ready.pop_front(), Some(Update::Outcome { id, result: Ok(_), detail: None }) if id == old)
        );
        assert_eq!(host.opening.get(&thread).and_then(VecDeque::front), Some(&new));
        assert_eq!(host.history_openings.get(&thread), Some(&Opening(2)));
        assert!(host.ready.is_empty());
    }

    #[tokio::test]
    async fn bus_host_completes_each_shared_request_once_including_failures_and_retries() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let (thread, channel) = (ThreadId::generate(), "ops".parse().unwrap());
        let requests = [
            Command::Open(thread.clone()),
            Command::MarkRead(thread.clone()),
            Command::MarkUnread(thread, vec![1]),
            Command::MarkChannel(channel, ants_tui::host::Mark::Through(1)),
            Command::React(Uuid::new_v4(), "eyes".parse().unwrap(), false),
            Command::Run(exec::Job::Pull("not a pull".to_owned()), "bad pull".to_owned()),
        ];
        for (index, command) in requests.into_iter().enumerate() {
            let id = Uuid::new_v4();
            Host::start(&mut host, Request { id, command });
            let update = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let update = Host::next(&mut host).await;
                    if matches!(&update, Update::Outcome { id: got, .. } if *got == id) {
                        break update;
                    }
                }
            })
            .await
            .unwrap();
            assert!(
                matches!(update, Update::Outcome { result, detail: Some(_), .. } if if index == 5 { result.is_err() } else { result.is_ok() })
            );
            Host::start(&mut host, Request { id, command: Command::Open(ThreadId::generate()) });
            assert!(!host.ready.iter().any(|update| matches!(update, Update::Outcome { id: got, .. } if *got == id)));
        }
        let id = Uuid::new_v4();
        Host::start(&mut host, Request { id, command: Command::Other(Action::Quit) });
        assert!(
            matches!(host.ready.pop_front(), Some(Update::Outcome { id: got, result: Err(_), detail: None }) if got == id)
        );
    }

    #[tokio::test]
    async fn bus_host_reports_distinct_marks_and_open_marks_never_consume_explicit_requests() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let thread = ThreadId::generate();
        let (first, second) = (Uuid::new_v4(), Uuid::new_v4());
        host.reads.mark_open(thread.clone());
        Host::start(&mut host, Request { id: first, command: Command::MarkRead(thread.clone()) });
        Host::start(&mut host, Request { id: second, command: Command::MarkRead(thread.clone()) });
        let mut got = Vec::new();
        while got.len() < 2 {
            let update = tokio::time::timeout(std::time::Duration::from_secs(5), Host::next(&mut host)).await.unwrap();
            if let Update::Outcome { id, .. } = update {
                got.push(id);
            }
        }
        assert_eq!(got, [first, second]);
    }

    #[test]
    fn pending_helpers_pop_one_explicit_request_or_take_all_retried_requests() {
        let thread = ThreadId::generate();
        let mut pending = Pending::new();
        let (one, two) = (Uuid::new_v4(), Uuid::new_v4());
        pending.entry(thread.clone()).or_default().extend([one, two]);
        assert_eq!(pop(&mut pending, &thread), Some(vec![one]));
        assert_eq!(pop(&mut pending, &thread), Some(vec![two]));
        assert!(pop(&mut pending, &thread).is_none());
        pending.entry(thread.clone()).or_default().extend([one, two]);
        assert_eq!(take(&mut pending, &thread), Some(vec![one, two]));
        assert!(take(&mut pending, &thread).is_none());
    }

    #[test]
    fn leaving_a_channel_keeps_its_posts_watched_and_notices_reactions_while_home_shows() {
        let ops = "ops".parse().unwrap();
        let first = ChannelPost::new(ops, user("bob"), "the site is down");
        let mut m = model();
        m.stored(vec![post(1, &first)], at(1));
        m.select(nav::Item::Channel(first.channel.clone()));
        let mut watched = Vec::new();
        if let Some(reactions) = changed_reactions(&watched, &m.wanted()) {
            watched = reactions;
        }
        assert_eq!(watched, [first.id]);
        let eyes: Reaction = "eyes".parse().unwrap();
        let read = |by: &str| -> Reactions { [(first.id, vec![Reacted::new(eyes.clone(), vec![user(by)])])].into() };
        m.read(reads::Read::Reactions(watched.clone(), read("bob")), at(2));
        m.select(nav::Item::Home);
        assert!(changed_reactions(&watched, &m.wanted()).is_none());
        m.read(reads::Read::Reactions(watched.clone(), read("dev-a")), at(3));
        assert!(
            m.data.activity.of(&first.channel).any(|event| event.at == at(3) && event.by.as_deref() == Some("dev-a"))
        );
        assert!(m.data.reactions.contains_key(&first.id));
        m.push(Page::Thread(thread::Page::new(first.thread_id.clone())));
        assert_eq!(changed_reactions(&watched, &m.wanted()), Some(Vec::new()));
        m.select(nav::Item::Channel(first.channel.clone()));
        assert_eq!(changed_reactions(&[], &m.wanted()), Some(vec![first.id]));
        m.select(nav::Item::Channel("empty".parse().unwrap()));
        assert_eq!(changed_reactions(&watched, &m.wanted()), Some(Vec::new()));
    }

    #[tokio::test]
    async fn settings_reads_and_sets_keep_distinct_outcomes_and_sets_queue() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let ant = user("dev-a");
        let machine = "m1".parse().unwrap();
        let read = Uuid::new_v4();
        let one = Uuid::new_v4();
        let two = Uuid::new_v4();
        host.start_view(read, Action::Settings(super::super::settings::Ask::Read(ant.clone())));
        host.start_view(
            one,
            Action::Settings(super::super::settings::Ask::Set(
                ant.clone(),
                machine,
                ants_proto::AdminOp::Restart { now: false },
            )),
        );
        host.start_view(
            two,
            Action::Settings(super::super::settings::Ask::Set(
                ant.clone(),
                "m2".parse().unwrap(),
                ants_proto::AdminOp::Restart { now: true },
            )),
        );
        assert_eq!(host.watched.settings.queued_len(), 1);
        assert_eq!(
            host.view_outcome(&ViewEvent::Settings(super::super::settings::Event::Sent(
                ant.clone(),
                super::super::settings::Sent::Failed("one".to_owned())
            ))),
            Some((one, Err("one".to_owned())))
        );
        assert_eq!(
            host.view_outcome(&ViewEvent::Settings(super::super::settings::Event::Read(
                ant.clone(),
                Err("read".to_owned())
            ))),
            Some((read, Err("read".to_owned())))
        );
        assert_eq!(
            host.view_outcome(&ViewEvent::Settings(super::super::settings::Event::Sent(
                ant.clone(),
                super::super::settings::Sent::Applied(Uuid::new_v4())
            ))),
            Some((two, Ok(())))
        );
        assert!(
            host.view_outcome(&ViewEvent::Settings(super::super::settings::Event::Sent(
                ant,
                super::super::settings::Sent::Applied(Uuid::new_v4())
            )))
            .is_none()
        );
    }

    #[tokio::test]
    async fn superseded_settings_reads_and_sets_keep_exactly_one_outcome_each() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let ant = user("dev-a");
        let old = Uuid::new_v4();
        let new = Uuid::new_v4();
        host.start_view(old, Action::Settings(super::super::settings::Ask::Read(ant.clone())));
        host.start_view(new, Action::Settings(super::super::settings::Ask::Read(ant.clone())));
        let event = ViewEvent::Settings(super::super::settings::Event::Read(ant, Err("new".to_owned())));
        assert_eq!(host.view_outcome(&event), Some((new, Err("new".to_owned()))));
        assert!(host.view_outcome(&event).is_none());
        assert!(
            matches!(host.ready.pop_front(), Some(Update::Outcome { id, result: Ok(_), detail: None }) if id == old)
        );
        assert!(host.ready.is_empty());

        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let mut set = |id, ant: &UserId| {
            host.start_view(
                id,
                Action::Settings(super::super::settings::Ask::Set(
                    ant.clone(),
                    "m1".parse().unwrap(),
                    ants_proto::AdminOp::Restart { now: false },
                )),
            );
        };
        let ant = user("dev-a");
        set(first, &ant);
        set(second, &ant);
        assert_eq!(host.watched.settings.queued_len(), 1);
        let failed = ViewEvent::Settings(super::super::settings::Event::Sent(
            ant.clone(),
            super::super::settings::Sent::Failed("old set".to_owned()),
        ));
        assert_eq!(host.view_outcome(&failed), Some((first, Err("old set".to_owned()))));
        let applied = ViewEvent::Settings(super::super::settings::Event::Sent(
            ant.clone(),
            super::super::settings::Sent::Applied(Uuid::new_v4()),
        ));
        assert_eq!(host.view_outcome(&applied), Some((second, Ok(()))));
        assert!(host.view_outcome(&applied).is_none());
        assert!(host.ready.is_empty());
    }

    #[tokio::test]
    async fn settings_read_of_another_ant_supersedes_the_old_request() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let (one, two) = (user("dev-a"), user("dev-b"));
        let (old, new) = (Uuid::new_v4(), Uuid::new_v4());
        host.start_view(old, Action::Settings(super::super::settings::Ask::Read(one)));
        host.start_view(new, Action::Settings(super::super::settings::Ask::Read(two.clone())));
        assert!(
            matches!(host.ready.pop_front(), Some(Update::Outcome { id, result: Ok(_), detail: None }) if id == old)
        );
        let event = ViewEvent::Settings(super::super::settings::Event::Read(two, Err("new".to_owned())));
        assert_eq!(host.view_outcome(&event), Some((new, Err("new".to_owned()))));
        assert!(host.views.is_empty());
    }

    #[tokio::test]
    async fn an_implicit_settings_watch_also_supersedes_the_previous_ant() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let old = Uuid::new_v4();
        let one = user("dev-a");
        let two = user("dev-b");
        host.start_view(old, Action::Settings(super::super::settings::Ask::Read(one)));
        host.watched.settings.watch(Some(two.clone()), true);
        host.replaced_settings();
        assert!(
            matches!(host.ready.pop_front(), Some(Update::Outcome { id, result: Ok(_), detail: None }) if id == old)
        );
        let new = Uuid::new_v4();
        host.start_view(new, Action::Settings(super::super::settings::Ask::Read(two.clone())));
        let event = ViewEvent::Settings(super::super::settings::Event::Read(two, Err("new".to_owned())));
        assert_eq!(host.view_outcome(&event), Some((new, Err("new".to_owned()))));
        assert!(host.views.is_empty());
        assert!(host.ready.is_empty());
    }

    #[tokio::test]
    async fn each_view_action_has_one_matching_outcome_and_decisions_queue_in_order() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let mut host = Box::pin(host(&server)).await;
        let ant = user("dev-a");
        let thread = ThreadId::generate();
        let ask = super::super::catchup::Ask::Tldr { thread: thread.clone(), ahead: false };
        let change = super::super::acts::Change::Pin(true);
        let order = super::super::credentials::Order::Approve(ant.clone(), "key".to_owned());
        let admin =
            ants_proto::AdminOrder::new(user("pa"), "m1".parse().unwrap(), ant.clone(), ants_proto::AdminOp::Pause, "");
        let answer = super::super::held::Answer {
            held: super::super::held::Item::Order(Box::new(admin)),
            answer: ants_proto::ActAnswer::Confirm,
        };
        let cases = [
            (
                ViewKey::Change(thread.clone()),
                ViewEvent::Acted(super::super::acts::Acted::Changed(thread.clone(), change, Ok(true))),
            ),
            (ViewKey::Search, ViewEvent::Found(Ok((Vec::new(), 0)))),
            (
                ViewKey::Summarise(ask.clone()),
                ViewEvent::Summarised(super::super::catchup::Summarised {
                    ask,
                    result: Ok(super::super::catchup::Got::Empty),
                    warnings: Vec::new(),
                }),
            ),
            (
                ViewKey::Cancel(vec![(ant.clone(), thread.clone())]),
                ViewEvent::Tree(super::super::tree::Event::Cancelled(vec![(ant, thread, Ok(Some(true)))])),
            ),
            (
                ViewKey::Credentials,
                ViewEvent::Credentials(super::super::credentials::Event::Done(order, Err("failed".to_owned()))),
            ),
            (
                ViewKey::Answer,
                ViewEvent::Held(super::super::held::Event::Done(Box::new(answer), Ok("done".to_owned()))),
            ),
        ];
        for (key, event) in cases {
            let id = Uuid::new_v4();
            host.views.entry(key.clone()).or_default().push_back(id);
            let (got, result) = host.view_outcome(&event).unwrap();
            assert_eq!(got, id);
            assert_eq!(result.is_err(), key == ViewKey::Credentials);
            assert!(host.view_outcome(&event).is_none());
        }
        let request = crate::test_support::live::request("dev-a", "first", vec![ants_proto::Verdict::AllowOnce]);
        let one = Uuid::new_v4();
        let two = Uuid::new_v4();
        host.start_view(one, Action::Decide(Box::new(request.clone()), ants_proto::Verdict::AllowOnce));
        host.start_view(two, Action::AllowAll(vec![request]));
        assert_eq!(host.deciding, Some(one));
        assert_eq!(host.decisions.front().map(|(id, _)| *id), Some(two));
    }
}
