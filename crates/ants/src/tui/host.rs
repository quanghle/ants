//! The HTTP host of the shared model: scoped SSE and ordinary signed HTTP reads and writes.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use ants_client::api::{Api, ApiError, Event as ApiEvent, Events};
use ants_client::entry::Entry;
use ants_proto::api::{ChangeOp, EntityKind, Event, Scope};
use ants_proto::{ThreadId, UserId, Uuid};
use ants_tui::host::{
    Command, Event as HostEvent, Host, Messages, Opening, Outcome, Part, Read, Request, Update, Wanted,
};
use ants_tui::{exec, live, model::Action};
use anyhow::{Context, Result};
use chrono::Utc;
use futures::{StreamExt, future::LocalBoxFuture, stream::FuturesUnordered};
use serde::de::DeserializeOwned;

use crate::http::HttpApi;
use crate::remote::{path, request};

const POLL: Duration = Duration::from_millis(100);
const RETRY: Duration = Duration::from_secs(1);

type OpenedEvent = (Event, Option<String>, Option<String>);

pub(super) struct HttpHost {
    api: HttpApi,
    base: String,
    human: UserId,
    stream: Uuid,
    scopes: Vec<Scope>,
    opening: HashMap<Part, Opening>,
    watched: HashMap<Part, Wanted>,
    events: Option<Box<dyn Events>>,
    connecting: Option<LocalBoxFuture<'static, Result<Box<dyn Events>, ApiError>>>,
    event: Option<LocalBoxFuture<'static, OpenedEvent>>,
    device: Option<crate::remote::Device>,
    cursor: Option<String>,
    connected: bool,
    down: Option<chrono::DateTime<Utc>>,
    retry: Option<Instant>,
    backoff: Duration,
    ready: VecDeque<Update>,
    seen: HashSet<Uuid>,
    revisions: HashMap<(String, EntityKind, String), u64>,
    batches: HashMap<String, Vec<Entry>>,
    parser: ants_client::parser::Parser,
    jobs: FuturesUnordered<LocalBoxFuture<'static, Update>>,
    colony: Vec<ants_proto::ColonyEntry>,
    channels: Vec<ants_proto::ChannelEntry>,
    humans: Option<ants_proto::Humans>,
    approvals: HashMap<Uuid, ants_proto::ApprovalRequest>,
    cards: Vec<ThreadId>,
    revoked: HashSet<Part>,
    snapshot_sets: HashMap<(String, EntityKind), HashSet<String>>,
    resynced: HashSet<String>,
}

impl HttpHost {
    pub(super) fn new(api: HttpApi, base: String, human: UserId) -> Self {
        Self {
            api,
            base,
            human,
            stream: Uuid::new_v4(),
            scopes: Vec::new(),
            opening: HashMap::new(),
            watched: HashMap::new(),
            events: None,
            connecting: None,
            event: None,
            device: None,
            cursor: None,
            connected: false,
            down: None,
            retry: None,
            ready: VecDeque::new(),
            seen: HashSet::new(),
            revisions: HashMap::new(),
            batches: HashMap::new(),
            parser: ants_client::parser::Parser::default(),
            jobs: FuturesUnordered::new(),
            colony: Vec::new(),
            channels: Vec::new(),
            humans: None,
            approvals: HashMap::new(),
            cards: Vec::new(),
            revoked: HashSet::new(),
            backoff: RETRY,
            snapshot_sets: HashMap::new(),
            resynced: HashSet::new(),
        }
    }

    pub(super) fn with_device(mut self, device: crate::remote::Device) -> Self {
        self.device = Some(device);
        self
    }

    fn scopes(&self, wanted: &[Wanted]) -> Result<Vec<Scope>> {
        let mut names = vec![
            "messages".to_owned(),
            "colony".to_owned(),
            "channels".to_owned(),
            "teams".to_owned(),
            "boards".to_owned(),
            "milestones".to_owned(),
            "trail-runs".to_owned(),
            "status".to_owned(),
            "presence".to_owned(),
            "humans".to_owned(),
            format!("home:{}", self.human),
            format!("thread-states:{}", self.human),
            format!("inbox:{}", self.human),
            format!("read-marks:{}", self.human),
        ];
        for item in wanted {
            match &item.part {
                Part::Thread(thread) => names.push(format!("thread:{thread}")),
                Part::Channel(channel) => names.push(format!("channel:{channel}")),
                Part::Reactions(_) if !names.iter().any(|name| name == "reactions") => names.push("reactions".into()),
                _ => {}
            }
        }
        names.retain(|name| self.scope_part(name).is_none_or(|part| !self.revoked.contains(&part)));
        names.sort();
        names.dedup();
        names.into_iter().map(Scope::new).collect::<Result<_, _>>().map_err(|e| anyhow::anyhow!("{e:?}"))
    }

    fn scope_part(&self, scope: &str) -> Option<Part> {
        if scope == "messages" {
            return Some(Part::Feed);
        }
        if scope == format!("home:{}", self.human) {
            return Some(Part::Home);
        }
        if scope == format!("inbox:{}", self.human) {
            return Some(Part::Inbox);
        }
        if scope == "boards" {
            return Some(Part::Boards);
        }
        if let Some(id) = scope.strip_prefix("thread:") {
            return id.parse().ok().map(Part::Thread);
        }
        if let Some(id) = scope.strip_prefix("channel:") {
            return id.parse().ok().map(Part::Channel);
        }
        None
    }

    fn opening(&self, part: &Part) -> Opening {
        self.opening.get(part).copied().unwrap_or_default()
    }

    fn read(&mut self, part: Part, value: HostEvent) {
        if let Some(opening) = self.opening.get(&part).copied() {
            self.ready.push_back(Update::Read { part, opening, value: Read::Value(value) });
        }
    }

    fn spawn(&mut self, part: Part, opening: Opening, tail: String) {
        let (api, base, device) = (self.api.clone(), self.base.clone(), self.device.clone());
        self.jobs.push(Box::pin(async move {
            let result = async {
                let mut value =
                    crate::remote::call(&api, request("GET", path(&base, &tail), None::<()>, None)?).await?;
                if matches!(part, Part::Thread(_) | Part::Channel(_)) {
                    let mut seen = HashSet::new();
                    loop {
                        let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(value.clone())?;
                        let Some(cursor) = page.next_cursor else { break };
                        anyhow::ensure!(seen.insert(cursor.clone()), "history repeated a cursor");
                        let separator = if tail.contains('?') { '&' } else { '?' };
                        let next = format!("{tail}{separator}cursor={}", ants_proto::api::encode_query(&cursor));
                        let more =
                            crate::remote::call(&api, request("GET", path(&base, &next), None::<()>, None)?).await?;
                        let more: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(more)?;
                        if let Some(items) = value.get_mut("items").and_then(serde_json::Value::as_array_mut) {
                            items.extend(more.items);
                        }
                        value["next_cursor"] = more.next_cursor.into();
                    }
                }
                if let Some(device) = &device {
                    crate::remote::sealed::read(&api, &base, device, &mut value).await?;
                }
                Ok::<_, anyhow::Error>(value)
            }
            .await;
            match result {
                Ok(value) => match part {
                    Part::Thread(thread) => history(part_for_thread(&thread), opening, value),
                    Part::Channel(channel) => history(Part::Channel(channel), opening, value),
                    Part::Reactions(message) => {
                        match serde_json::from_value::<ants_proto::api::MessageReactions>(value) {
                            Ok(reactions) => Update::Read {
                                part: Part::Reactions(message),
                                opening,
                                value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Reactions(
                                    vec![message],
                                    reactions.into_iter().collect(),
                                ))),
                            },
                            Err(e) => failed(Part::Reactions(message), opening, e),
                        }
                    }
                    Part::Home => match serde_json::from_value::<ants_proto::api::Home>(value) {
                        Ok(home) => match home.available_count(&base, Utc::now()) {
                            Ok(count) => Update::Read {
                                part: Part::Home,
                                opening,
                                value: Read::Value(HostEvent::Home(Box::new(home), count)),
                            },
                            Err(_) => Update::Read {
                                part: Part::Home,
                                opening,
                                value: Read::Value(HostEvent::Home(Box::new(home), None)),
                            },
                        },
                        Err(e) => failed(Part::Home, opening, e),
                    },
                    _ => Update::Unanswered { part, opening },
                },
                Err(e) => {
                    if e.downcast_ref::<ApiError>()
                        .is_some_and(|e| e.http_answer().is_some_and(|a| a.status == 403 || a.status == 404))
                    {
                        Update::Gone(part)
                    } else {
                        failed(part, opening, e)
                    }
                }
            }
        }));
    }

    fn directory(&mut self, opening: Opening) {
        let (api, base) = (self.api.clone(), self.base.clone());
        self.jobs.push(Box::pin(async move {
            let result = async {
                let channels: ants_proto::api::Page<ants_proto::ChannelEntry> =
                    get(&api, &base, "channels?limit=1000").await?;
                let humans: ants_proto::api::Page<ants_proto::HumanEntry> =
                    get(&api, &base, "humans?limit=1000").await?;
                let mut known = ants_proto::Humans::default();
                for human in humans.items {
                    let key = human.human.to_string();
                    known.add(&key, human)?;
                }
                Ok::<_, anyhow::Error>((channels.items, known))
            }
            .await;
            Update::Read {
                part: Part::Views,
                opening,
                value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Directory(result))),
            }
        }));
    }

    fn cards(&mut self, opening: Opening, threads: Vec<ThreadId>) {
        let (api, base, human, device) = (self.api.clone(), self.base.clone(), self.human.clone(), self.device.clone());
        self.jobs.push(Box::pin(async move {
            let result = async {
                let mut titles = HashMap::new();
                let mut summaries = HashMap::new();
                let mut done = HashMap::new();
                let mut spend = HashMap::new();
                for thread in threads {
                    let mut value = crate::remote::call(
                        &api,
                        request("GET", path(&base, &format!("threads/{thread}")), None::<()>, None)?,
                    )
                    .await?;
                    if let Some(device) = &device {
                        crate::remote::sealed::read(&api, &base, device, &mut value).await?;
                    }
                    let meta: ants_proto::api::ThreadMetadata = serde_json::from_value(value)?;
                    if let Some(title) = meta.title {
                        titles.insert(thread.clone(), title.title);
                    }
                    if let Some(summary) = meta.summary {
                        summaries.insert(thread.clone(), summary);
                    }
                    if let Some(state) = optional::<ants_proto::ThreadDone>(
                        &api,
                        &base,
                        &format!("thread-states/{human}/done?thread={thread}"),
                    )
                    .await?
                    {
                        done.insert(thread.clone(), state);
                    }
                    let reports: ants_proto::api::Page<ants_proto::api::ThreadSpendReport> =
                        get(&api, &base, &format!("spend?thread={thread}")).await?;
                    spend.insert(thread, reports.items.into_iter().map(|report| (report.ant, report.spent)).collect());
                }
                let reminders =
                    optional::<ants_proto::Reminders>(&api, &base, &format!("thread-states/{human}/reminders"))
                        .await?
                        .unwrap_or_default();
                let today: ants_proto::api::Page<ants_proto::api::SpendReport> =
                    get(&api, &base, "spend?days=1").await?;
                let today = today.items.into_iter().map(|report| (report.ant, report.total)).collect();
                Ok::<_, anyhow::Error>(ants_tui::cards::Read {
                    titles: Ok(titles),
                    meta: Ok((done, summaries)),
                    done_acting: HashMap::new(),
                    spend: Ok(spend),
                    today: Ok(today),
                    reminders: Ok(reminders),
                })
            }
            .await;
            match result {
                Ok(read) => Update::Read {
                    part: Part::Views,
                    opening,
                    value: Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Cards(read)))),
                },
                Err(e) => failed(Part::Views, opening, e),
            }
        }));
    }

    fn entity(&mut self, scope: &str, kind: EntityKind, key: String, rev: u64, body: Option<serde_json::Value>) {
        let id = (scope.to_owned(), kind, key.clone());
        if self.revisions.get(&id).is_some_and(|seen| *seen >= rev) {
            return;
        }
        self.revisions.insert(id, rev);
        let Some(body) = body else {
            self.deleted(kind, key);
            return;
        };
        match kind {
            EntityKind::Message => self.message(scope, rev, body),
            EntityKind::Home => match serde_json::from_value::<ants_proto::api::Home>(body) {
                Ok(home) => {
                    let count = match home.available_count(&self.base, Utc::now()) {
                        Ok(count) => count,
                        Err(error) => {
                            if let Some(opening) = self.opening.get(&Part::Home).copied() {
                                self.read(Part::Home, HostEvent::Home(Box::new(home), None));
                                self.ready.push_back(failed(Part::Home, opening, error));
                            }
                            return;
                        }
                    };
                    self.read(Part::Home, HostEvent::Home(Box::new(home), count));
                }
                Err(e) => {
                    if let Some(opening) = self.opening.get(&Part::Home).copied() {
                        self.ready.push_back(failed(Part::Home, opening, e));
                    }
                }
            },
            EntityKind::Ant => {
                if let Ok(entry) = serde_json::from_value::<ants_proto::ColonyEntry>(body) {
                    self.colony.retain(|old| old.ant != entry.ant);
                    self.colony.push(entry);
                    self.ready.retain(|update| !matches!(update, Update::Read { part: Part::Feed, value: Read::Value(HostEvent::Feed(event)), .. } if matches!(event.as_ref(), live::Event::Colony(_))));
                    self.read(
                        Part::Feed,
                        HostEvent::Feed(Box::new(live::Event::Colony(Ok(live::Snapshot {
                            entries: self.colony.clone(),
                            started: Utc::now(),
                        })))),
                    );
                }
            }
            EntityKind::Channel => {
                if let Ok(channel) = serde_json::from_value::<ants_proto::ChannelEntry>(body) {
                    self.channels.retain(|old| old.channel != channel.channel);
                    self.channels.push(channel);
                    if let Some(humans) = &self.humans {
                        self.read(
                            Part::Views,
                            HostEvent::Read(ants_tui::reads::Read::Directory(Ok((
                                self.channels.clone(),
                                humans.clone(),
                            )))),
                        );
                    }
                }
            }
            EntityKind::Human => {
                if let Ok(human) = serde_json::from_value::<ants_proto::HumanEntry>(body) {
                    let humans = self.humans.get_or_insert_with(ants_proto::Humans::default);
                    let key = human.human.to_string();
                    let result = humans.add(&key, human);
                    let event = match result {
                        Ok(()) => HostEvent::Read(ants_tui::reads::Read::Directory(Ok((
                            self.channels.clone(),
                            humans.clone(),
                        )))),
                        Err(error) => HostEvent::Log(format!("reading human: {error}")),
                    };
                    self.read(Part::Views, event);
                }
            }
            EntityKind::ReadMarker => {
                if let Ok(marker) = serde_json::from_value(body) {
                    self.read(Part::Inbox, HostEvent::Read(ants_tui::reads::Read::Marker(Ok(marker))));
                }
            }
            EntityKind::ChannelReadMarkers => {
                if let Ok(markers) = serde_json::from_value(body) {
                    self.read(Part::Inbox, HostEvent::Read(ants_tui::reads::Read::ChannelMarkers(Ok(markers))));
                }
            }
            EntityKind::ThreadState => self.thread_state(key, body),
            EntityKind::Reaction => {
                if let Some((_, message, _)) = ants_proto::parse_reaction_key(&key)
                    && self.opening.contains_key(&Part::Reactions(message))
                {
                    let opening = self.opening(&Part::Reactions(message));
                    self.spawn(Part::Reactions(message), opening, format!("reactions?message={message}"));
                }
            }
            _ => {}
        }
    }

    fn deleted(&mut self, kind: EntityKind, key: String) {
        match kind {
            EntityKind::Ant => self.colony.retain(|entry| entry.ant.as_str() != key),
            EntityKind::Channel => self.channels.retain(|entry| entry.channel.as_str() != key),
            EntityKind::Human => {
                if let Some(humans) = &mut self.humans
                    && let Ok(human) = key.parse()
                {
                    humans.remove(&human);
                }
            }
            EntityKind::ThreadState => {
                if key == "marks" || key == ants_proto::marks_key(&self.human) {
                    self.read(
                        Part::Views,
                        HostEvent::Read(ants_tui::reads::Read::Marks(ants_proto::ThreadMarks::default())),
                    );
                } else if key == "reminders" || key == ants_proto::reminders_key(&self.human) {
                    self.read(
                        Part::Views,
                        HostEvent::Read(ants_tui::reads::Read::Reminders(ants_proto::Reminders::default())),
                    );
                } else if let Some(thread) = key.strip_prefix("done.").and_then(|thread| thread.parse().ok()) {
                    self.read(Part::Views, HostEvent::Read(ants_tui::reads::Read::Undone(thread)));
                } else if let Some(thread) = key.strip_prefix("title.").and_then(|thread| thread.parse().ok()) {
                    self.read(Part::Views, HostEvent::Read(ants_tui::reads::Read::Untitled(thread)));
                }
                return;
            }
            _ => return,
        }
        if kind == EntityKind::Ant {
            self.read(
                Part::Feed,
                HostEvent::Feed(Box::new(live::Event::Colony(Ok(live::Snapshot {
                    entries: self.colony.clone(),
                    started: Utc::now(),
                })))),
            );
        } else if (kind == EntityKind::Channel || kind == EntityKind::Human)
            && let Some(humans) = &self.humans
        {
            self.read(
                Part::Views,
                HostEvent::Read(ants_tui::reads::Read::Directory(Ok((self.channels.clone(), humans.clone())))),
            );
        }
    }

    fn thread_state(&mut self, key: String, body: serde_json::Value) {
        if (key == "marks" || key == ants_proto::marks_key(&self.human))
            && let Ok(marks) = serde_json::from_value::<ants_proto::ThreadMarks>(body.clone())
        {
            self.read(Part::Views, HostEvent::Read(ants_tui::reads::Read::Marks(marks)));
        } else if (key == "reminders" || key == ants_proto::reminders_key(&self.human))
            && let Ok(reminders) = serde_json::from_value::<ants_proto::Reminders>(body.clone())
        {
            self.read(Part::Views, HostEvent::Read(ants_tui::reads::Read::Reminders(reminders)));
        } else if key.starts_with("done.")
            && let Ok(done) = serde_json::from_value::<ants_proto::ThreadDone>(body.clone())
        {
            self.read(Part::Views, HostEvent::Read(ants_tui::reads::Read::Done(done)));
        } else if key.starts_with("title.")
            && let Ok(title) = serde_json::from_value::<ants_proto::ThreadTitle>(body)
        {
            self.read(Part::Views, HostEvent::Read(ants_tui::reads::Read::Title(title.thread_id, title.title)));
        }
    }

    fn message(&mut self, scope: &str, rev: u64, body: serde_json::Value) {
        if let Ok(message) = serde_json::from_value::<ants_proto::api::Message>(body.clone()) {
            match message {
                ants_proto::api::Message::ApprovalRequest(request) => {
                    if request.human.as_ref() == Some(&self.human) {
                        self.approvals.insert(request.id, request.clone());
                        self.read(
                            Part::Feed,
                            HostEvent::Feed(Box::new(live::Event::Approval(ants_tui::tools::Update::Pending(request)))),
                        );
                    }
                }
                ants_proto::api::Message::ApprovalDecision(decision) => {
                    if let Some(request) = self.approvals.remove(&decision.request_id) {
                        let state = if decision.ant == self.human {
                            ants_tui::tools::State::Decided(decision)
                        } else {
                            ants_tui::tools::State::DecidedByAnt(decision.ant.clone(), decision)
                        };
                        self.read(
                            Part::Feed,
                            HostEvent::Feed(Box::new(live::Event::Approval(ants_tui::tools::Update::Resolved(
                                request, state,
                            )))),
                        );
                    }
                }
                _ => {}
            }
        }
        if let Some(entry) = message(&mut self.parser, rev, &body) {
            self.batches.entry(scope.to_owned()).or_default().push(entry);
        }
    }

    fn snapshot_history(&mut self, scope: &str, part: &Part, opening: Opening, history: bool) -> bool {
        let resynced = self.resynced.remove(scope);
        if resynced && history {
            match part {
                Part::Thread(thread) => {
                    self.spawn(part.clone(), opening, format!("threads/{thread}/messages?limit=1000"));
                }
                Part::Channel(channel) => {
                    self.spawn(part.clone(), opening, format!("channels/{channel}/messages?limit=100"));
                }
                _ => {}
            }
        }
        resynced || !history
    }

    fn event(&mut self, event: Event) -> Option<Update> {
        match event {
            Event::Snapshot(snapshot) => {
                if snapshot.part == 0 {
                    let scope = snapshot.scope.as_str();
                    self.revisions.retain(|(s, _, _), _| s != scope);
                    self.batches.remove(scope);
                    for kind in [EntityKind::Ant, EntityKind::Channel, EntityKind::Human] {
                        self.snapshot_sets.insert((scope.to_owned(), kind), HashSet::new());
                    }
                }
                for entity in snapshot.entities {
                    if matches!(entity.kind, EntityKind::Ant | EntityKind::Channel | EntityKind::Human) {
                        self.snapshot_sets
                            .entry((snapshot.scope.as_str().to_owned(), entity.kind))
                            .or_default()
                            .insert(entity.key.clone());
                    }
                    self.entity(snapshot.scope.as_str(), entity.kind, entity.key, entity.rev, entity.body);
                }
                if snapshot.last {
                    let scope = snapshot.scope.as_str();
                    for kind in [EntityKind::Ant, EntityKind::Channel, EntityKind::Human] {
                        if let Some(keys) = self.snapshot_sets.remove(&(scope.to_owned(), kind)) {
                            self.snapshot_set(scope, kind, keys);
                        }
                    }
                    let rows = self.batches.remove(scope).unwrap_or_default();
                    if snapshot.scope.as_str() == "messages"
                        || snapshot.scope.as_str().starts_with("thread:")
                        || snapshot.scope.as_str().starts_with("channel:")
                    {
                        let part = self.scope_part(scope)?;
                        let opening = self.opening.get(&part).copied()?;
                        let mut rows = rows;
                        rows.sort_by_key(|row| row.seq);
                        let complete = self.snapshot_history(scope, &part, opening, snapshot.history.is_some());
                        return Some(Update::Messages {
                            part,
                            opening,
                            messages: Messages::Snapshot {
                                from: if complete { None } else { rows.first().map(|row| row.seq) },
                                through: snapshot.watermark,
                                entries: rows,
                            },
                        });
                    }
                }
            }
            Event::Change(change) => {
                let scope = change.scope.as_str();
                let body = if change.op == ChangeOp::Delete { None } else { change.body };
                if change.op == ChangeOp::Delete && change.kind == EntityKind::Message {
                    self.entity(scope, change.kind, change.key, change.rev, None);
                    if let Some(part) = self.scope_part(scope).filter(|part| self.opening.contains_key(part)) {
                        let opening = self.opening(&part);
                        return Some(Update::Messages {
                            part,
                            opening,
                            messages: Messages::Snapshot {
                                from: Some(change.rev),
                                through: change.rev,
                                entries: Vec::new(),
                            },
                        });
                    }
                    return None;
                }
                self.entity(scope, change.kind, change.key, change.rev, body);
                if change.kind == EntityKind::Message
                    && let Some(rows) = self.batches.remove(scope)
                    && let Some(part) = self.scope_part(scope).filter(|part| self.opening.contains_key(part))
                {
                    let opening = self.opening(&part);
                    return Some(Update::Messages { part, opening, messages: Messages::Stored(rows) });
                }
            }
            Event::ResyncRequired(resync) => {
                if resync.reason == ants_proto::api::ResyncReason::ScopeRevoked {
                    let part = self.scope_part(resync.scope.as_str())?;
                    self.revoked.insert(part.clone());
                    return Some(Update::Gone(part));
                }
                let scope = resync.scope.as_str();
                self.revisions.retain(|(s, _, _), _| s != scope);
                self.batches.remove(scope);
                self.resynced.insert(scope.to_owned());
            }
            Event::Revoked(revoked) => return Some(Update::Ended(revoked.reason)),
            Event::Status(status) => {
                self.read(Part::Feed, HostEvent::Feed(Box::new(live::Event::Status(*status))));
            }
            Event::Presence(_) => {}
        }
        None
    }

    fn snapshot_set(&mut self, scope: &str, kind: EntityKind, keys: HashSet<String>) {
        match kind {
            EntityKind::Ant => self.colony.retain(|entry| keys.contains(entry.ant.as_str())),
            EntityKind::Channel => self.channels.retain(|entry| keys.contains(entry.channel.as_str())),
            EntityKind::Human => {
                if let Some(humans) = &mut self.humans {
                    let removed =
                        humans.iter().filter(|human| !keys.contains(human.as_str())).cloned().collect::<Vec<_>>();
                    for human in removed {
                        humans.remove(&human);
                    }
                }
            }
            _ => {}
        }
        if scope == "colony" {
            self.read(
                Part::Feed,
                HostEvent::Feed(Box::new(live::Event::Colony(Ok(live::Snapshot {
                    entries: self.colony.clone(),
                    started: Utc::now(),
                })))),
            );
        } else if (scope == "channels" || scope == "humans")
            && let Some(humans) = &self.humans
        {
            self.read(
                Part::Views,
                HostEvent::Read(ants_tui::reads::Read::Directory(Ok((self.channels.clone(), humans.clone())))),
            );
        }
    }

    fn begin_connect(&mut self) {
        if self.connecting.is_some() {
            return;
        }
        let mut tail = format!("events?stream={}", self.stream);
        for scope in &self.scopes {
            tail.push_str("&scope=");
            tail.push_str(&ants_proto::api::encode_query(scope.as_str()));
        }
        let mut req = match request("GET", path(&self.base, &tail), None::<()>, None) {
            Ok(req) => req,
            Err(error) => {
                self.ready.push_back(Update::Ended(format!("{error:#}")));
                return;
            }
        };
        if let Some(cursor) = &self.cursor {
            req = req.header("Last-Event-ID", cursor);
        }
        let api = self.api.clone();
        self.connecting = Some(Box::pin(async move { api.stream(req).await }));
    }

    fn connected(&mut self, events: Box<dyn Events>) {
        self.events = Some(events);
        self.connected = true;
        self.down = None;
        self.retry = None;
        self.backoff = RETRY;
        self.ready.push_back(Update::Link(ants_tui::Link::Connected));
    }

    async fn connect(&mut self) -> Result<()> {
        self.begin_connect();
        if let Some(future) = &mut self.connecting {
            let result = future.await;
            self.connecting = None;
            match result {
                Ok(events) => self.connected(events),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn disconnected_after(&mut self, error: Option<&ApiError>) {
        self.events = None;
        self.connecting = None;
        self.event = None;
        self.connected = false;
        let now = Utc::now();
        self.down.get_or_insert(now);
        let wait = error.map_or(self.backoff, |error| crate::remote::retry_after(error, self.backoff));
        self.retry = Some(Instant::now() + wait);
        self.backoff = self.backoff.saturating_mul(2).min(Duration::from_secs(30));
        self.ready.push_back(Update::Link(ants_tui::Link::Down(self.down.unwrap_or(now))));
    }

    fn command(&mut self, request: Request) {
        let (api, base, human, device) = (self.api.clone(), self.base.clone(), self.human.clone(), self.device.clone());
        let connected = self.connected;
        let job = match &request.command {
            Command::Run(job, text) => Some((text.clone(), job.quoting(), job.answers())),
            _ => None,
        };
        self.jobs.push(Box::pin(async move {
            let id = request.id;
            if !connected
                && !matches!(request.command, Command::Refresh | Command::RedrawImages | Command::RefreshPart(_))
            {
                let error = anyhow::anyhow!("disconnected: writes are not queued");
                failed_command(id, error, job)
            } else {
                match command(api, base, human, device, request).await {
                    Ok(update) => update,
                    Err(e) => failed_command(id, e, job),
                }
            }
        }));
    }

    fn refresh(&mut self) {
        for (part, wanted) in self.watched.clone() {
            match part {
                Part::Thread(thread) => self.spawn(
                    Part::Thread(thread.clone()),
                    wanted.opening,
                    format!("threads/{thread}/messages?limit=1000"),
                ),
                Part::Channel(channel) => self.spawn(
                    Part::Channel(channel.clone()),
                    wanted.opening,
                    format!("channels/{channel}/messages?limit=100"),
                ),
                Part::Home => self.spawn(Part::Home, wanted.opening, format!("home/{}", self.human)),
                Part::Views => {
                    self.directory(wanted.opening);
                    if !self.cards.is_empty() {
                        self.cards(wanted.opening, self.cards.clone());
                    }
                }
                _ => {}
            }
        }
    }
}

impl Host for HttpHost {
    fn watch(&mut self, wanted: &[Wanted]) {
        for item in wanted {
            self.revoked.remove(&item.part);
        }
        let next = match self.scopes(wanted) {
            Ok(scopes) => scopes,
            Err(e) => {
                self.ready.push_back(Update::Ended(e.to_string()));
                return;
            }
        };
        if next != self.scopes {
            self.scopes = next;
            self.events = None;
            self.connecting = None;
            self.event = None;
            self.retry = None;
        }
        for item in wanted {
            let old = self.watched.get(&item.part).cloned();
            self.opening.insert(item.part.clone(), item.opening);
            if item.part == Part::Views
                && let Some(views) = &item.views
                && (old.is_none() || self.cards != views.cards)
            {
                self.cards.clone_from(&views.cards);
                self.cards(item.opening, views.cards.clone());
            }
            if old.as_ref() == Some(item) {
                continue;
            }
            if old.map(|old| old.opening) != Some(item.opening) {
                match &item.part {
                    Part::Thread(thread) => {
                        self.spawn(item.part.clone(), item.opening, format!("threads/{}/messages?limit=1000", thread));
                    }
                    Part::Channel(channel) => {
                        self.spawn(item.part.clone(), item.opening, format!("channels/{}/messages?limit=100", channel));
                    }
                    Part::Reactions(message) => {
                        self.spawn(item.part.clone(), item.opening, format!("reactions?message={message}"));
                    }
                    Part::Home => self.spawn(item.part.clone(), item.opening, format!("home/{}", self.human)),
                    Part::Views => self.directory(item.opening),
                    _ => {}
                }
            }
            self.watched.insert(item.part.clone(), item.clone());
        }
        self.watched.retain(|part, _| wanted.iter().any(|item| &item.part == part));
        self.opening.retain(|part, _| wanted.iter().any(|item| &item.part == part));
    }

    fn start(&mut self, request: Request) {
        if !self.seen.insert(request.id) {
            return;
        }
        if let Command::Refresh = request.command {
            self.refresh();
            if self.events.is_none() {
                self.retry = None;
            }
        }
        if let Command::RefreshHistory(thread) = &request.command {
            let opening = self.opening(&Part::Thread(thread.clone()));
            self.spawn(Part::Thread(thread.clone()), opening, format!("threads/{thread}/messages?limit=1000"));
        }
        if let Command::Open(thread) = &request.command
            && !self.watched.contains_key(&Part::Thread(thread.clone()))
        {
            let opening = self.opening(&Part::Thread(thread.clone()));
            self.spawn(Part::Thread(thread.clone()), opening, format!("threads/{thread}/messages?limit=1000"));
        }
        self.command(request);
    }

    async fn next(&mut self) -> Update {
        loop {
            if let Some(update) = self.ready.pop_front() {
                return update;
            }
            if self.events.is_none()
                && self.connecting.is_none()
                && self.retry.is_none_or(|retry| retry <= Instant::now())
            {
                self.begin_connect();
            }
            if let Some(pending) = &mut self.event {
                tokio::select! {
                    (event, cursor, error) = pending => {
                        self.event = None;
                        if let Some(cursor) = cursor { self.cursor = Some(cursor); }
                        if let Some(error) = error { self.ready.push_back(Update::Read { part: Part::Feed, opening: self.opening(&Part::Feed), value: Read::Value(HostEvent::Log(format!("opening chat event: {error:#}"))) }); }
                        if let Some(update) = self.event(event) { return update; }
                    }
                    update = self.jobs.next(), if !self.jobs.is_empty() => if let Some(update) = update { return update; },
                }
            } else if let Some(pending) = &mut self.connecting {
                tokio::select! {
                    result = pending => {
                        self.connecting = None;
                        match result {
                            Ok(events) => self.connected(events),
                            Err(error) => {
                                if error.http_answer().is_some_and(|a| a.status == 426) {
                                    return Update::Ended(format!("service upgrade required: {error:#}"));
                                }
                                if matches!(&error, ApiError::Problem(problem) if problem.problem.code == ants_proto::api::ErrorCode::Revoked) {
                                    return Update::Ended(error.to_string());
                                }
                                self.disconnected_after(Some(&error));
                            }
                        }
                    }
                    update = self.jobs.next(), if !self.jobs.is_empty() => if let Some(update) = update { return update; },
                }
            } else if let Some(events) = &mut self.events {
                tokio::select! {
                    event = events.next(Some(POLL)) => match event {
                        Ok(ApiEvent::Api(event)) => {
                            let cursor = events.cursor().map(str::to_owned);
                            if let Some(device) = self.device.clone() {
                                let (api, base) = (self.api.clone(), self.base.clone());
                                self.event = Some(Box::pin(async move { let mut event = event; let error = open_event(&api, &base, &device, &mut event).await.err().map(|e| format!("{e:#}")); (event, cursor, error) }));
                            } else if let Some(update) = self.event(event) {
                                if let Some(cursor) = cursor { self.cursor = Some(cursor); }
                                return update;
                            } else if let Some(cursor) = cursor { self.cursor = Some(cursor); }
                        }
                        Ok(ApiEvent::Message(_)) => {}
                        Err(ApiError::TimedOut) => {}
                        Err(ApiError::Problem(problem)) if problem.problem.code == ants_proto::api::ErrorCode::Revoked => {
                            return Update::Ended(problem.problem.title.clone());
                        }
                        Err(error) => self.disconnected_after(Some(&error)),
                    },
                    update = self.jobs.next(), if !self.jobs.is_empty() => if let Some(update) = update { return update; },
                }
            } else {
                let wait = self.retry.map_or(RETRY, |retry| retry.saturating_duration_since(Instant::now()));
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    update = self.jobs.next(), if !self.jobs.is_empty() => if let Some(update) = update { return update; },
                }
            }
        }
    }
}

fn part_for_thread(thread: &ThreadId) -> Part {
    Part::Thread(thread.clone())
}

fn history(part: Part, opening: Opening, value: serde_json::Value) -> Update {
    let parsed = serde_json::from_value::<ants_proto::api::Page<serde_json::Value>>(value);
    match parsed {
        Ok(page) => {
            let entries = parse_entries(page.items);
            let through = entries.last().map_or(u64::MAX, |entry| entry.seq);
            Update::Messages { part, opening, messages: Messages::Snapshot { from: None, through, entries } }
        }
        Err(e) => failed(part, opening, e),
    }
}

fn parse_entries(rows: Vec<serde_json::Value>) -> Vec<Entry> {
    let mut rows = rows.into_iter().filter_map(|row| Some((row.get("seq")?.as_u64()?, row))).collect::<Vec<_>>();
    // The parser needs questions and approval requests before their answers and decisions.
    rows.sort_by_key(|(seq, _)| *seq);
    let mut parser = ants_client::parser::Parser::default();
    rows.into_iter().filter_map(|(seq, row)| message(&mut parser, seq, &row)).collect()
}

fn failed(part: Part, opening: Opening, e: impl std::fmt::Display) -> Update {
    Update::Failed { part, opening, text: e.to_string() }
}

fn message(parser: &mut ants_client::parser::Parser, seq: u64, body: &serde_json::Value) -> Option<Entry> {
    let stored = body
        .get("stored_at")
        .and_then(|v| v.as_str())
        .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
        .map(|v| v.with_timezone(&Utc));
    let state =
        body.get("sealed").and_then(|value| serde_json::from_value::<ants_client::sealed::State>(value.clone()).ok());
    let mut value = body.clone();
    if state.is_some() {
        value.as_object_mut()?.remove("sealed");
    }
    let message: ants_proto::api::Message = serde_json::from_value(value.clone()).ok()?;
    let (subject, at) = match &message {
        ants_proto::api::Message::Envelope(message) => (message.subject(), message.sent_at),
        ants_proto::api::Message::Channel(message) => (message.subject(), message.sent_at),
        ants_proto::api::Message::Notes(message) => (message.subject(), message.sent_at),
        ants_proto::api::Message::ApprovalRequest(message) => (message.subject(), message.requested_at),
        ants_proto::api::Message::ApprovalDecision(message) => (message.subject(), message.decided_at),
        ants_proto::api::Message::Dead(message) => (message.subject(), message.died_at),
        ants_proto::api::Message::Timeline(message) => (message.subject(), message.at),
        ants_proto::api::Message::Admin(_) => return None,
    };
    if let Some(state) = state {
        struct Opened(ants_client::sealed::State);
        impl ants_client::parser::Lookups for Opened {
            fn read(
                &self,
                envelope: ants_proto::Envelope,
            ) -> (ants_proto::Envelope, Option<ants_client::sealed::State>) {
                (envelope, Some(self.0))
            }
        }
        if let ants_proto::api::Message::Envelope(envelope) = message {
            return Some(parser.envelope_with(&Opened(state), seq, stored.unwrap_or(at), &subject, *envelope));
        }
    }
    parser.entry(seq, stored.unwrap_or(at), &subject, &serde_json::to_vec(&message).ok()?)
}

async fn open_event(api: &HttpApi, base: &str, device: &crate::remote::Device, event: &mut Event) -> Result<()> {
    match event {
        Event::Snapshot(snapshot) => {
            for entity in &mut snapshot.entities {
                if (entity.kind == EntityKind::Message
                    || entity.kind == EntityKind::ThreadState && entity.key.starts_with("title."))
                    && let Some(body) = &mut entity.body
                {
                    crate::remote::sealed::read(api, base, device, body).await?;
                }
            }
        }
        Event::Change(change)
            if change.kind == EntityKind::Message
                || change.kind == EntityKind::ThreadState && change.key.starts_with("title.") =>
        {
            if let Some(body) = &mut change.body {
                crate::remote::sealed::read(api, base, device, body).await?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn outcome(lines: Vec<String>, refresh: Vec<Part>) -> Outcome {
    Outcome { lines, warnings: Vec::new(), refresh }
}

type JobContext = (String, Option<(ThreadId, exec::Quoted)>, Option<Uuid>);

fn failed_command(id: Uuid, error: anyhow::Error, job: Option<JobContext>) -> Update {
    let text = format!("{error:#}");
    let detail = job.map(|(text, quoting, answered)| {
        Read::Value(HostEvent::Finished(exec::Finished::Requested(
            id,
            Box::new(exec::Outcome { result: Err(error), text, quoting, answered }),
        )))
    });
    Update::Outcome { id, result: Err(text), detail }
}

async fn get<T: DeserializeOwned>(api: &HttpApi, base: &str, tail: &str) -> Result<T> {
    serde_json::from_value(crate::remote::call(api, request("GET", path(base, tail), None::<()>, None)?).await?)
        .context("invalid chat read")
}

async fn optional<T: DeserializeOwned>(api: &HttpApi, base: &str, tail: &str) -> Result<Option<T>> {
    let answer = api.call(request("GET", path(base, tail), None::<()>, None)?).await?;
    if answer.status == 404 {
        return Ok(None);
    }
    if answer.status >= 400 {
        return Err(answer.into_error().into());
    }
    serde_json::from_slice(&answer.body).map(Some).context("invalid chat read")
}

async fn run_job(
    api: HttpApi,
    base: String,
    human: UserId,
    device: Option<crate::remote::Device>,
    id: Uuid,
    job: exec::Job,
    text: String,
) -> Result<Update> {
    let mut done = exec::Done::default();
    let quoting = job.quoting();
    let answered = job.answers();
    let (job, files, queue) = match job {
        exec::Job::Attached { job, files } => (*job, files.to_vec(), false),
        exec::Job::Later(job) => (*job, Vec::new(), true),
        job => (job, Vec::new(), false),
    };
    let (job, files, queue) = if let exec::Job::Later(job) = job { (*job, files, true) } else { (job, files, queue) };
    match job {
        job @ (exec::Job::Ask { .. }
        | exec::Job::Unaddressed { .. }
        | exec::Job::Reply { .. }
        | exec::Job::Post { .. }
        | exec::Job::Notes { .. }) => {
            send_job(&api, &base, &human, device.as_ref(), job, (files, queue), &mut done).await?;
        }
        exec::Job::Reminders => {
            let reminders: ants_proto::Reminders =
                get(&api, &base, &format!("thread-states/{human}/reminders")).await?;
            reminders_page(&mut done, reminders);
        }
        job @ (exec::Job::Title { .. }
        | exec::Job::React { .. }
        | exec::Job::Cancel { .. }
        | exec::Job::Mark { .. }
        | exec::Job::Mute { .. }
        | exec::Job::Unmute { .. }
        | exec::Job::ColonyList { .. }) => {
            done.line = job_control(&api, &base, &human, device.as_ref(), id, job).await?;
        }
        exec::Job::Grant { thread, text } => {
            done.line = grant(&api, &base, &human, device.as_ref(), thread, text, files).await?;
        }
        exec::Job::Answer { thread, question, picks } => {
            let entries = thread_entries(&api, &base, device.as_ref(), &thread).await?;
            ants_tui::work::entries::waiting(&entries, &human, &thread, question)?;
            let stored = crate::remote::client(&api, &base, &human)
                .http_message(&question)
                .await?
                .context("question not found")?;
            let ants_proto::api::Message::Envelope(question) = stored else { anyhow::bail!("not a question message") };
            let answer = ants_proto::Envelope::answering(&question, human.clone(), picks)?;
            crate::remote::client(&api, &base, &human)
                .http_write_message(ants_proto::api::WritableMessage::Envelope(Box::new(answer.clone())), &answer.id)
                .await?;
            done.line = "answered".into();
        }
        exec::Job::Done { thread, done: set } => {
            let tail = path(&base, &format!("thread-states/{human}/done?thread={thread}"));
            if set {
                let seq = latest(&api, &base, &thread).await?;
                let state = ants_proto::ThreadDone::new(thread, human.clone(), ants_proto::LogSeq::of_stream(seq));
                crate::remote::call(&api, request("PUT", tail, Some(state), Some(&id.to_string()))?).await?;
            } else {
                let answer = api.call(request("DELETE", tail, None::<()>, Some(&id.to_string()))?).await?;
                if answer.status >= 400 && answer.status != 404 {
                    return Err(answer.into_error().into());
                }
            }
            done.line = if set { "done" } else { "no longer done" }.into();
        }
        exec::Job::Forward { to, source, note, team } => {
            source.check()?;
            let mut files = files;
            if let ants_tui::forward::Source::Message(entry) = &source
                && !entry.attachments.is_empty()
            {
                let device = device.as_ref().context("device credentials are needed to forward attachments")?;
                for listed in &entry.attachments {
                    ants_tui::attach::available(listed)?;
                    let (attachment, bytes) =
                        crate::remote::attachment_value(&api, &base, device, &listed.handle).await?;
                    let attachment = ants_tui::attachments::reference(&attachment.name, &attachment.mime, &bytes)?;
                    files.push(ants_tui::attachments::File { attachment, bytes });
                }
            }
            let mut e = ants_client::sending::ask_envelope(&human, true, None, to, source.text(&note));
            e.team = team;
            let value = send_envelope(&api, &base, device.as_ref(), e, files).await?;
            done.open = value.get("thread_id").and_then(serde_json::Value::as_str).and_then(|s| s.parse().ok());
            done.line = "forwarded".into();
        }
        job @ (exec::Job::Open(_) | exec::Job::Save(_, _)) => {
            attachment_job(&api, &base, device.as_ref(), job, &mut done).await?;
        }
        _ => anyhow::bail!("this chat command has no HTTP operation yet; tracked in ants-jbg.18.4, .5 or .6"),
    }

    let detail = Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(
        id,
        Box::new(exec::Outcome { result: Ok(done), text, quoting, answered }),
    ))));
    Ok(Update::Outcome { id, result: Ok(outcome(Vec::new(), Vec::new())), detail })
}

fn reminders_page(done: &mut exec::Done, reminders: ants_proto::Reminders) {
    let due = reminders.remind.values().filter(|r| r.due <= Utc::now()).count();
    done.line = if reminders.remind.is_empty() {
        "no reminders".into()
    } else {
        format!("{} reminders, {due} due: the pager lists them", reminders.remind.len())
    };
    if !reminders.remind.is_empty() {
        let mut lines = Vec::new();
        for (thread, reminder) in &reminders.remind {
            let when = if reminder.due <= Utc::now() { "due" } else { "later" };
            let note = if reminder.note.is_empty() { String::new() } else { format!(": {}", reminder.note) };
            lines.push(format!("{thread} {when} {}{note}", reminder.due.format("%Y-%m-%d %H:%M UTC")));
        }
        done.page = Some(lines.join("\n"));
    }
}

async fn send_job(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: Option<&crate::remote::Device>,
    job: exec::Job,
    (files, queue): (Vec<ants_tui::attachments::File>, bool),
    done: &mut exec::Done,
) -> Result<()> {
    match job {
        exec::Job::Ask { to, thread, text, quote, team } => {
            let mut e = ants_client::sending::ask_envelope(human, true, thread.clone(), to, text);
            e.thread_id = thread.unwrap_or_else(ThreadId::generate);
            e.team = team;
            e.queue = queue;
            if let Some(q) = quote {
                let quote = quote_for(api, base, device, &e.to, q.clone()).await?;
                e = e.quoting(q.id, quote);
            }
            let value = send_envelope(api, base, device, e, files).await?;
            done.open = value.get("thread_id").and_then(serde_json::Value::as_str).and_then(|s| s.parse().ok());
            done.line = "sent".into();
        }
        exec::Job::Unaddressed { text } => {
            let to = unaddressed(api, base, human).await?;
            let e = ants_client::sending::ask_envelope(human, true, None, to, text);
            let value = send_envelope(api, base, device, e, files).await?;
            done.open = value.get("thread_id").and_then(serde_json::Value::as_str).and_then(|s| s.parse().ok());
            done.line = "sent".into();
        }
        exec::Job::Reply { thread, to, text, quote } => {
            let to = if let Some(to) = to {
                to
            } else {
                let entries = thread_entries(api, base, device, &thread).await?;
                let mut humans = ants_proto::Humans::default();
                let page: ants_proto::api::Page<ants_proto::HumanEntry> = get(api, base, "humans?limit=1000").await?;
                for entry in page.items {
                    let key = entry.human.to_string();
                    humans.add(&key, entry)?;
                }
                if let Some(to) = ants_client::sending::bar::reply_to(&entries, human, |user| humans.contains(user))
                    .or_else(|| ants_client::sending::bar::dm_with(&entries, human, |user| humans.contains(user)))
                {
                    to
                } else {
                    unaddressed(api, base, human).await?
                }
            };
            let mut e = ants_client::sending::ask_envelope(human, true, Some(thread), to, text);
            e.queue = queue;
            if let Some(q) = quote {
                let quote = quote_for(api, base, device, &e.to, q.clone()).await?;
                e = e.quoting(q.id, quote);
            }
            send_envelope(api, base, device, e, files).await?;
            done.line = "sent".into();
        }
        exec::Job::Post { channel, thread, text, quote } => {
            let mut post = ants_proto::ChannelPost::new(channel, human.clone(), text);
            if let Some(thread) = thread {
                post.thread_id = thread;
            }
            post.quote = quote.map(|q| q.quote(false));
            post.queue = queue;
            post.attachments = files.iter().map(|file| file.attachment.clone()).collect();
            for file in &files {
                crate::remote::client(api, base, &post.from)
                    .http_attachment(&post.attachment_handle(file.attachment.id), &file.attachment, file.bytes.clone())
                    .await?;
            }
            let value = crate::remote::call(
                api,
                request("POST", path(base, "messages"), Some(&post), Some(&post.id.to_string()))?,
            )
            .await?;
            done.open = value.get("thread_id").and_then(serde_json::Value::as_str).and_then(|s| s.parse().ok());
            done.line = "posted".into();
        }
        exec::Job::Notes { thread, text } => {
            let mut post = ants_proto::NotesPost::new(thread, human.clone(), text);
            post.attachments = files.iter().map(|file| file.attachment.clone()).collect();
            for file in &files {
                crate::remote::client(api, base, &post.from)
                    .http_attachment(&post.attachment_handle(file.attachment.id), &file.attachment, file.bytes.clone())
                    .await?;
            }
            crate::remote::call(api, request("POST", path(base, "messages"), Some(&post), Some(&post.id.to_string()))?)
                .await?;
            done.line = "noted".into();
        }
        _ => unreachable!(),
    }
    Ok(())
}

async fn attachment_job(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    job: exec::Job,
    done: &mut exec::Done,
) -> Result<()> {
    match job {
        exec::Job::Open(listed) => {
            let listed = ants_tui::attach::available(&listed)?;
            let device = device.context("device credentials are needed to open an attachment")?;
            let (attachment, bytes) = crate::remote::attachment_value(api, base, device, &listed.handle).await?;
            let dir = std::env::temp_dir().join(format!("ants-attachment-{}-{}", attachment.id, Uuid::now_v7()));
            let builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            let builder = {
                use std::os::unix::fs::DirBuilderExt as _;
                let mut builder = builder;
                builder.mode(0o700);
                builder
            };
            builder.create(&dir).with_context(|| format!("creating {}", dir.display()))?;
            let path = dir.join(&attachment.name);
            std::fs::OpenOptions::new().write(true).create_new(true).open(&path)?.write_all(&bytes)?;
            let viewer = if cfg!(target_os = "macos") {
                "open"
            } else if cfg!(windows) {
                "explorer"
            } else if std::env::var_os("WSL_DISTRO_NAME").is_some() {
                "wslview"
            } else {
                "xdg-open"
            };
            let status = tokio::process::Command::new(viewer)
                .arg(&path)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .await
                .with_context(|| format!("running {viewer} to open {}", path.display()))?;
            anyhow::ensure!(status.success(), "{viewer} {status} opening {}", path.display());
            done.line = format!(
                "opened {} ({}) with {viewer}",
                attachment.name,
                ants_client::attachments::size(bytes.len() as u64)
            );
        }
        exec::Job::Save(listed, out) => {
            let listed = ants_tui::attach::available(&listed)?;
            let device = device.context("device credentials are needed to save an attachment")?;
            if let Some(out) = out.as_ref().filter(|out| !out.is_dir()) {
                anyhow::ensure!(!out.exists(), "{} exists: not overwriting it", out.display());
            }
            let (attachment, bytes) = crate::remote::attachment_value(api, base, device, &listed.handle).await?;
            let path = match out {
                Some(out) if out.is_dir() => out.join(&attachment.name),
                Some(out) => out,
                None => PathBuf::from(&attachment.name),
            };
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .with_context(|| format!("opening {}", path.display()))?
                .write_all(&bytes)?;
            done.line = format!(
                "saved {} ({}, {}) to {}",
                attachment.name,
                ants_client::attachments::size(bytes.len() as u64),
                attachment.mime,
                path.display()
            );
        }
        _ => unreachable!(),
    }
    Ok(())
}

async fn unaddressed(api: &HttpApi, base: &str, human: &UserId) -> Result<UserId> {
    let standing: ants_proto::api::AssistantStanding = get(api, base, &format!("assistants/{human}")).await?;
    Ok(ants_client::sending::unaddressed(human, if standing.verified { standing.assistant } else { None }).to)
}

async fn thread_entries(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    thread: &ThreadId,
) -> Result<Vec<Entry>> {
    let mut value = crate::remote::call(
        api,
        request("GET", path(base, &format!("threads/{thread}/messages?limit=1000")), None::<()>, None)?,
    )
    .await?;
    let mut rows = Vec::new();
    let mut seen = HashSet::new();
    loop {
        if let Some(device) = device {
            crate::remote::sealed::read(api, base, device, &mut value).await?;
        }
        let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(value)?;
        rows.extend(page.items);
        let Some(cursor) = page.next_cursor else { break };
        anyhow::ensure!(seen.insert(cursor.clone()), "history repeated a cursor");
        value = crate::remote::call(
            api,
            request(
                "GET",
                path(
                    base,
                    &format!("threads/{thread}/messages?limit=1000&cursor={}", ants_proto::api::encode_query(&cursor)),
                ),
                None::<()>,
                None,
            )?,
        )
        .await?;
    }
    Ok(parse_entries(rows))
}

async fn send_envelope(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    mut e: ants_proto::Envelope,
    files: Vec<ants_tui::attachments::File>,
) -> Result<serde_json::Value> {
    ants_client::sending::one_recipient(&e.from, &e.to, &e.text)?;
    let mut attachments = files.into_iter().map(|file| (file.attachment, file.bytes)).collect::<Vec<_>>();
    e.attachments = attachments.iter().map(|(reference, _)| reference.clone()).collect();
    if crate::remote::sealed::human(api, base, &e.to).await? {
        if let Some(device) = device {
            crate::remote::sealed::prepare(api, base, device, &mut e, &mut attachments).await?;
        } else {
            anyhow::bail!("sending to human {} needs device encryption credentials", e.to);
        }
    } else if crate::remote::sealed::keyed(api, base, &e.to).await? {
        anyhow::bail!("{} has device encryption keys but no human entry", e.to);
    }
    for (attachment, bytes) in attachments {
        crate::remote::client(api, base, &e.from)
            .http_attachment(&e.attachment_handle(attachment.id), &attachment, bytes)
            .await?;
    }

    crate::remote::call(api, request("POST", path(base, "messages"), Some(&e), Some(&e.id.to_string()))?).await
}

async fn quote_for(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    to: &UserId,
    q: exec::Quoted,
) -> Result<ants_proto::Quote> {
    let sealed = if q.sealed && device.is_some() { crate::remote::sealed::human(api, base, to).await? } else { false };
    Ok(q.quote(sealed))
}

async fn latest(api: &HttpApi, base: &str, thread: &ThreadId) -> Result<u64> {
    let page: ants_proto::api::Page<serde_json::Value> =
        get(api, base, &format!("threads/{thread}/messages?limit=1")).await?;
    Ok(page.items.iter().filter_map(|row| row.get("seq").and_then(serde_json::Value::as_u64)).max().unwrap_or(0))
}

async fn job_control(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: Option<&crate::remote::Device>,
    id: Uuid,
    job: exec::Job,
) -> Result<String> {
    match job {
        exec::Job::React { thread, message, reaction } => {
            let message = if let Some(message) = message {
                Some(message)
            } else {
                ants_tui::work::entries::latest(&thread_entries(api, base, device, &thread).await?, human)
            };
            react_job(api, base, human, message, reaction).await
        }
        exec::Job::Grant { thread, text } => grant(api, base, human, device, thread, text, Vec::new()).await,
        exec::Job::Mark { thread, marking } => mark_job(api, base, human, id, thread, marking).await,
        job @ (exec::Job::Mute { .. } | exec::Job::Unmute { .. }) => {
            let tail = path(base, &format!("notifications/{human}"));
            let (thread, until) = match job {
                exec::Job::Mute { thread, hold } => (thread, Some(Utc::now() + chrono::TimeDelta::from_std(hold)?)),
                exec::Job::Unmute { thread } => (thread, None),
                _ => unreachable!(),
            };
            for _ in 0..3 {
                let (mut prefs, rev): (ants_proto::NotifyPrefs, _) = crate::remote::revision_read(api, &tail).await?;
                match until {
                    Some(until) => {
                        prefs.muted.insert(thread.clone(), until);
                    }
                    None => {
                        prefs.muted.remove(&thread);
                    }
                }
                let mut req = request("PUT", tail.clone(), Some(&prefs), Some(&Uuid::now_v7().to_string()))?;
                if let Some(rev) = rev {
                    req = req.header("If-Match", rev);
                }
                match crate::remote::call(api, req).await {
                    Ok(_) => return Ok(if until.is_some() { "muted" } else { "unmuted" }.into()),
                    Err(error)
                        if error
                            .downcast_ref::<ApiError>()
                            .is_some_and(|e| e.http_answer().is_some_and(|a| a.status == 409)) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            }
            anyhow::bail!("notification preferences changed repeatedly; try again")
        }
        exec::Job::Reminders => {
            let reminders: ants_proto::Reminders = get(api, base, &format!("thread-states/{human}/reminders")).await?;
            Ok(serde_json::to_string(&reminders)?)
        }
        exec::Job::ColonyList { active, json } => {
            let config = crate::remote::completion_config()?;
            let names = config
                .get("colonies")
                .and_then(toml::Value::as_table)
                .into_iter()
                .flat_map(|table| table.keys().cloned())
                .collect::<Vec<_>>();
            Ok(if json {
                serde_json::to_string(&names)?
            } else {
                names
                    .into_iter()
                    .map(|name| if active.as_ref() == Some(&name) { format!("* {name}") } else { name })
                    .collect::<Vec<_>>()
                    .join("\n")
            })
        }
        exec::Job::Title { thread, text } => title_job(api, base, human, device, id, thread, text).await,
        exec::Job::Cancel { thread, ants } => {
            for ant in ants {
                let op = ants_proto::CancelRequest::new(ant, thread.clone(), human.clone());
                crate::remote::call(
                    api,
                    request("POST", path(base, "queue"), Some(op.clone()), Some(&op.id.to_string()))?,
                )
                .await?;
            }
            Ok("cancelled".into())
        }
        _ => anyhow::bail!("this chat command has no HTTP operation yet; tracked in ants-jbg.18.4, .5 or .6"),
    }
}

async fn title_job(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: Option<&crate::remote::Device>,
    id: Uuid,
    thread: ThreadId,
    text: String,
) -> Result<String> {
    let mut title = ants_proto::ThreadTitle::new(thread.clone(), &text, human.clone())?;
    let entries = thread_entries(api, base, device, &thread).await?;
    let page: ants_proto::api::Page<ants_proto::HumanEntry> = get(api, base, "humans?limit=1000").await?;
    let mut humans = ants_proto::Humans::default();
    for entry in page.items {
        let key = entry.human.to_string();
        humans.add(&key, entry)?;
    }
    if let Some(to) = ants_client::sending::bar::dm_with(&entries, human, |user| humans.contains(user)) {
        let device = device.context("sealing a title needs device encryption credentials")?;
        crate::remote::sealed::title(api, base, device, &mut title, &to).await?;
    }
    let tail = path(base, &format!("threads/{thread}/title"));
    let rev = match crate::remote::revision_read::<serde_json::Value>(api, &tail).await {
        Ok((_, rev)) => rev,
        Err(error)
            if error.downcast_ref::<ApiError>().is_some_and(|e| e.http_answer().is_some_and(|a| a.status == 404)) =>
        {
            None
        }
        Err(error) => return Err(error),
    };
    let mut req = request("PUT", tail, Some(title), Some(&id.to_string()))?;
    if let Some(rev) = rev {
        req = req.header("If-Match", rev);
    }
    crate::remote::call(api, req).await?;
    Ok("title set".into())
}

async fn react_job(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    message: Option<Uuid>,
    reaction: ants_proto::Reaction,
) -> Result<String> {
    let message = message.context("reaction names no message")?;
    let body =
        ants_proto::ReactionsRequest::change(human.clone(), message, ants_proto::ReactionChange::new(reaction, false));
    crate::remote::call(api, request("POST", path(base, "reactions"), Some(&body), Some(&body.id.to_string()))?)
        .await?;
    Ok("reacted".into())
}

async fn grant(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: Option<&crate::remote::Device>,
    thread: ThreadId,
    text: String,
    files: Vec<ants_tui::attachments::File>,
) -> Result<String> {
    let entries = thread_entries(api, base, device, &thread).await?;
    let ant = ants_tui::work::entries::stuck(&entries).context("no ant is stuck on this thread")?;
    let mut e = ants_proto::Envelope::new(human.clone(), ant, text);
    e.thread_id = thread;
    send_envelope(api, base, device, e, files).await?;
    Ok("sent".into())
}

async fn mark_job(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    thread: ThreadId,
    marking: ants_tui::model::Marking,
) -> Result<String> {
    let tail = path(base, &format!("thread-states/{human}/marks"));
    for attempt in 0..3 {
        let (mut marks, rev): (ants_proto::ThreadMarks, _) = crate::remote::revision_read(api, &tail).await?;
        match marking {
            ants_tui::model::Marking::Pin => {
                marks.pin(&thread);
            }
            ants_tui::model::Marking::Unpin => {
                marks.unpin(&thread);
            }
            ants_tui::model::Marking::Archive => {
                let page: ants_proto::api::Page<serde_json::Value> =
                    get(api, base, &format!("threads/{thread}/messages?limit=1")).await?;
                let seq = page
                    .items
                    .iter()
                    .filter_map(|row| row.get("seq").and_then(serde_json::Value::as_u64))
                    .max()
                    .unwrap_or(0);
                marks.archive(&thread, ants_proto::LogSeq::of_stream(seq));
            }
            ants_tui::model::Marking::Unarchive => {
                marks.unarchive(&thread);
            }
        }
        let key = if attempt == 0 { id } else { Uuid::now_v7() };
        let mut req = request("PUT", tail.clone(), Some(&marks), Some(&key.to_string()))?;
        if let Some(rev) = rev {
            req = req.header("If-Match", rev);
        }
        match crate::remote::call(api, req).await {
            Ok(_) => return Ok("thread marks changed".into()),
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|e| e.http_answer().is_some_and(|a| a.status == 409)) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        }
    }
    anyhow::bail!("thread marks changed repeatedly; try again")
}

async fn command(
    api: HttpApi,
    base: String,
    human: UserId,
    device: Option<crate::remote::Device>,
    req: Request,
) -> Result<Update> {
    let id = req.id;
    let (mut lines, mut refresh) = (Vec::new(), Vec::new());
    let mut detail = None;
    let mut failure = None;
    match req.command {
        Command::Run(job, text) => return run_job(api, base, human, device, id, job, text).await,
        Command::Other(Action::Reactions(messages)) => {
            for message in messages {
                let reactions: ants_proto::api::MessageReactions =
                    get(&api, &base, &format!("reactions?message={message}")).await?;
                detail = Some(Read::Value(HostEvent::Read(ants_tui::reads::Read::Reactions(
                    vec![message],
                    reactions.into_iter().collect(),
                ))));
            }
        }
        Command::React(message, reaction, remove) => {
            let body =
                ants_proto::ReactionsRequest::change(human, message, ants_proto::ReactionChange::new(reaction, remove));
            crate::remote::call(
                &api,
                request("POST", path(&base, "reactions"), Some(&body), Some(&body.id.to_string()))?,
            )
            .await?;
            refresh.push(Part::Reactions(message));
        }
        Command::MarkRead(thread) | Command::Open(thread) => {
            return mark_thread(&api, &base, &human, id, thread, false, Vec::new()).await;
        }
        Command::MarkUnread(thread, seqs) => {
            return mark_thread(&api, &base, &human, id, thread, true, seqs).await;
        }
        Command::MarkChannel(channel, marking) => {
            return mark_channel(&api, &base, &human, id, channel, marking).await;
        }
        Command::Other(Action::Decide(approval, verdict)) => {
            decide(&api, &base, id, approval.id, verdict).await?;
            lines.push("decision stored".into());
        }
        Command::Other(Action::AllowAll(requests)) => {
            for approval in requests {
                decide(&api, &base, Uuid::new_v4(), approval.id, ants_proto::Verdict::AllowOnce).await?;
            }
        }
        Command::Other(Action::Change(thread, change, last)) => {
            let result = change_thread(&api, &base, &human, &thread, change.clone(), last).await;
            let changed = result.as_ref().copied().unwrap_or(false);
            failure = result.as_ref().err().map(|e| format!("{e:#}"));
            let event = ants_tui::watched::ViewEvent::Acted(ants_tui::acts::Acted::Changed(thread, change, result));
            detail = Some(Read::Value(HostEvent::Viewed(Box::new(event))));
            if changed {
                lines.push("changed".into());
            }
        }
        Command::Other(Action::Search(search)) => {
            let result = search_messages(&api, &base, device.as_ref(), search).await;
            failure = result.as_ref().err().map(|e| format!("{e:#}"));
            detail = Some(Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Found(result)))));
        }
        Command::Other(Action::CancelSubtree(prompts)) => {
            let mut outcomes = Vec::new();
            for (ant, thread) in prompts {
                let op = ants_proto::CancelRequest::new(ant.clone(), thread.clone(), human.clone());
                let result = crate::remote::call(
                    &api,
                    request("POST", path(&base, "queue"), Some(&op), Some(&op.id.to_string()))?,
                )
                .await;
                outcomes.push((ant, thread, result.map(|_| Some(true))));
            }
            detail = Some(Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Tree(
                ants_tui::tree::Event::Cancelled(outcomes),
            )))));
        }
        Command::Other(Action::Summarise(ask)) => {
            let result = summarise(&api, &base, device.as_ref(), &ask).await;
            failure = result.as_ref().err().map(|e| format!("{e:#}"));
            detail = Some(Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Summarised(
                ants_tui::catchup::Summarised { ask, result, warnings: Vec::new() },
            )))));
        }
        Command::Refresh | Command::RefreshHistory(_) | Command::RefreshPart(_) | Command::RedrawImages => {}
        _ => anyhow::bail!("this chat action has no HTTP operation yet; tracked in ants-jbg.18.4, .5 or .6"),
    }

    Ok(Update::Outcome { id, result: failure.map_or_else(|| Ok(outcome(lines, refresh)), Err), detail })
}

async fn decide(api: &HttpApi, base: &str, id: Uuid, approval: Uuid, verdict: ants_proto::Verdict) -> Result<()> {
    let body = ants_proto::api::Decision {
        id: approval.to_string(),
        decision: serde_json::json!({"request_id":approval,"verdict":verdict}),
    };
    crate::remote::call(
        api,
        request("POST", path(base, &format!("tool-requests/{approval}/decision")), Some(body), Some(&id.to_string()))?,
    )
    .await?;
    Ok(())
}

async fn change_thread(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    thread: &ThreadId,
    change: ants_tui::model::Change,
    last: u64,
) -> Result<bool> {
    use ants_tui::model::Change;
    match change {
        Change::Pin(set) => {
            mark_job(
                api,
                base,
                human,
                Uuid::now_v7(),
                thread.clone(),
                if set { ants_tui::model::Marking::Pin } else { ants_tui::model::Marking::Unpin },
            )
            .await?;
        }
        Change::Archive(set) => {
            mark_job(
                api,
                base,
                human,
                Uuid::now_v7(),
                thread.clone(),
                if set { ants_tui::model::Marking::Archive } else { ants_tui::model::Marking::Unarchive },
            )
            .await?;
        }
        Change::Done(set) => {
            let tail = path(base, &format!("thread-states/{human}/done?thread={thread}"));
            if set {
                let state =
                    ants_proto::ThreadDone::new(thread.clone(), human.clone(), ants_proto::LogSeq::of_stream(last));
                crate::remote::call(api, request("PUT", tail, Some(state), Some(&Uuid::now_v7().to_string()))?).await?;
            } else {
                let answer = api.call(request("DELETE", tail, None::<()>, Some(&Uuid::now_v7().to_string()))?).await?;
                if answer.status >= 400 && answer.status != 404 {
                    return Err(answer.into_error().into());
                }
            }
        }
        Change::Mute(set) => {
            let job = if set {
                exec::Job::Mute { thread: thread.clone(), hold: Duration::from_hours(720) }
            } else {
                exec::Job::Unmute { thread: thread.clone() }
            };
            job_control(api, base, human, None, Uuid::now_v7(), job).await?;
        }
        Change::Snooze(until) => {
            reminders_change(api, base, human, thread, Change::Snooze(until)).await?;
        }
        Change::Remind(reminder) => {
            reminders_change(api, base, human, thread, Change::Remind(reminder)).await?;
        }
    }
    Ok(true)
}

async fn reminders_change(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    thread: &ThreadId,
    change: ants_tui::model::Change,
) -> Result<()> {
    use ants_tui::model::Change;
    let tail = path(base, &format!("thread-states/{human}/reminders"));
    for _ in 0..3 {
        let (mut reminders, rev): (ants_proto::Reminders, _) = crate::remote::revision_read(api, &tail).await?;
        match &change {
            Change::Snooze(Some(until)) => reminders.snoozed.snooze(thread, Utc::now(), *until),
            Change::Snooze(None) => {
                reminders.snoozed.wake(thread, Utc::now());
            }
            Change::Remind(Some(reminder)) => reminders.remind(thread, reminder.clone()),
            Change::Remind(None) => {
                reminders.clear(thread);
            }
            _ => unreachable!(),
        }
        let mut req = request("PUT", tail.clone(), Some(&reminders), Some(&Uuid::now_v7().to_string()))?;
        if let Some(rev) = rev {
            req = req.header("If-Match", rev);
        }
        match crate::remote::call(api, req).await {
            Ok(_) => return Ok(()),
            Err(e)
                if e.downcast_ref::<ApiError>().is_some_and(|e| e.http_answer().is_some_and(|a| a.status == 409)) =>
            {
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    anyhow::bail!("reminders changed repeatedly; try again");
}

async fn search_messages(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    search: ants_client::search_filter::Search,
) -> Result<(Vec<Entry>, usize)> {
    let mut entries = Vec::new();
    let mut cursor: Option<String> = None;
    let mut seen = HashSet::new();
    let mut parser = ants_client::parser::Parser::default();
    loop {
        let mut query = "messages/search?limit=100".to_owned();
        if let Some(from) = &search.from {
            let _ = write!(query, "&from={from}");
        }
        if let Some(to) = &search.to {
            let _ = write!(query, "&to={to}");
        }
        if let Some(channel) = &search.channel {
            let _ = write!(query, "&channel={channel}");
        }
        if !search.kinds.is_empty() {
            let _ = write!(
                query,
                "&type={}",
                search.kinds.iter().copied().map(ants_client::entry::Kind::as_str).collect::<Vec<_>>().join(",")
            );
        }
        if let Some(since) = search.since {
            let _ = write!(query, "&since={}", ants_proto::api::encode_query(&since.to_rfc3339()));
        }
        if let Some(until) = search.until {
            let _ = write!(query, "&until={}", ants_proto::api::encode_query(&until.to_rfc3339()));
        }
        if let Some(cursor) = &cursor {
            let _ = write!(query, "&cursor={}", ants_proto::api::encode_query(cursor));
        }
        let mut value = crate::remote::call(api, request("GET", path(base, &query), None::<()>, None)?).await?;
        if let Some(device) = device {
            crate::remote::sealed::read(api, base, device, &mut value).await?;
        }
        let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(value)?;
        for row in page.items {
            if let Some(seq) = row.get("seq").and_then(serde_json::Value::as_u64)
                && let Some(entry) = message(&mut parser, seq, &row)
                && search.keeps(&search.kinds(), &entry)
            {
                entries.push(entry);
            }
        }
        if entries.len() >= search.limit || page.next_cursor.as_ref().is_none_or(|next| !seen.insert(next.clone())) {
            break;
        }
        cursor = page.next_cursor;
    }
    entries.sort_by_key(|entry| entry.seq);
    let omitted = entries.len().saturating_sub(search.limit);
    if omitted > 0 {
        entries.drain(..omitted);
    }
    Ok((entries, omitted))
}

async fn summarise(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    ask: &ants_tui::catchup::Ask,
) -> Result<ants_tui::catchup::Got> {
    use ants_tui::catchup::{Ask, Got};
    match ask {
        Ask::Tldr { thread, ahead } => {
            let device = device.context("summarising needs device credentials")?;
            if *ahead {
                let meta: ants_proto::api::ThreadMetadata = get(api, base, &format!("threads/{thread}")).await?;
                if let Some(summary) = meta.summary {
                    return Ok(Got::Tldr(summary));
                }
            }
            Ok(Got::Tldr(crate::remote::tldr_value(api, base, device, thread, false).await?))
        }
        Ask::Digest(since) => {
            let device = device.context("summarising needs device credentials")?;
            Ok(crate::remote::digest_value(api, base, device, *since, &since.to_rfc3339()).await?.map_or(
                Got::Empty,
                |reply| Got::Digest {
                    by: reply.from,
                    text: reply.text,
                    tokens: reply.summary.and_then(|summary| summary.tokens).unwrap_or_default(),
                },
            ))
        }
    }
}
async fn mark_thread(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    thread: ThreadId,
    unread: bool,
    seqs: Vec<u64>,
) -> Result<Update> {
    let detail = if !unread {
        let page: ants_proto::api::Page<serde_json::Value> =
            get(api, base, &format!("inbox?thread={thread}&limit=1000")).await?;
        for item in page.items {
            if let Some(seq) = item.get("seq").and_then(serde_json::Value::as_u64) {
                crate::remote::mark_reply(api, base, human, seq).await?;
            }
        }
        Read::Value(HostEvent::Read(ants_tui::reads::Read::Marked(thread, Ok(()))))
    } else {
        let tail = path(base, &format!("read-marks/{human}"));
        for _ in 0..3 {
            let (mut marker, rev): (ants_proto::ReadMarker, _) = crate::remote::revision_read(api, &tail).await?;
            for seq in &seqs {
                marker.unmark(ants_proto::LogSeq::of_stream(*seq));
            }
            let mut req = request("PUT", tail.clone(), Some(marker), Some(&Uuid::now_v7().to_string()))?;
            if let Some(rev) = rev {
                req = req.header("If-Match", rev);
            }
            match crate::remote::call(api, req).await {
                Ok(_) => {
                    return Ok(Update::Outcome {
                        id,
                        result: Ok(outcome(Vec::new(), Vec::new())),
                        detail: Some(Read::Value(HostEvent::Read(ants_tui::reads::Read::Unmarked(thread, Ok(()))))),
                    });
                }
                Err(error)
                    if error
                        .downcast_ref::<ApiError>()
                        .is_some_and(|error| error.http_answer().is_some_and(|a| a.status == 409)) =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
        anyhow::bail!("read marker changed repeatedly; try again")
    };
    Ok(Update::Outcome { id, result: Ok(outcome(Vec::new(), Vec::new())), detail: Some(detail) })
}

async fn mark_channel(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    channel: ants_proto::ChannelId,
    marking: ants_tui::host::Mark,
) -> Result<Update> {
    let tail = path(base, &format!("channel-marks/{human}"));
    for _ in 0..3 {
        let (mut markers, rev): (ants_proto::ChannelReadMarkers, _) = crate::remote::revision_read(api, &tail).await?;
        match &marking {
            ants_tui::host::Mark::Through(seq) => {
                markers.mark_through(&channel, ants_proto::LogSeq::of_stream(*seq));
            }
            ants_tui::host::Mark::Posts(seqs) => {
                for seq in seqs {
                    markers.mark(&channel, ants_proto::LogSeq::of_stream(*seq));
                }
            }
        }
        let mut req = request("PUT", tail.clone(), Some(&markers), Some(&Uuid::now_v7().to_string()))?;
        if let Some(rev) = rev {
            req = req.header("If-Match", rev);
        }
        match crate::remote::call(api, req).await {
            Ok(_) => {
                let detail = Read::Value(HostEvent::Read(ants_tui::reads::Read::ChannelMarked(
                    channel,
                    Ok(get(api, base, &format!("channel-marks/{human}")).await?),
                )));
                return Ok(Update::Outcome { id, result: Ok(outcome(Vec::new(), Vec::new())), detail: Some(detail) });
            }
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|a| a.status == 409)) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        }
    }
    anyhow::bail!("channel markers changed repeatedly; try again")
}

#[cfg(test)]
mod tests;
