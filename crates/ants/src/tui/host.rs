//! The HTTP host of the shared model: scoped SSE and ordinary signed HTTP reads and writes.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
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
use futures::{FutureExt, StreamExt, future::LocalBoxFuture, stream::FuturesUnordered};
use serde::de::DeserializeOwned;

use crate::http::HttpApi;
use crate::remote::{path, request};

mod approvals;
mod work;

const POLL: Duration = Duration::from_millis(100);
const RETRY: Duration = Duration::from_secs(1);

type OpenedEvent = (Event, Option<String>, Option<String>);
type ApprovalKey = (UserId, Uuid);
type ConsentRecords = (Option<UserId>, Option<ants_proto::Confirmations>, Option<ants_proto::PreAllow>);

enum ApprovalJob {
    History(Uuid, Result<Vec<(u64, ants_proto::api::Message)>>),
    Consent(ApprovalKey, ants_tui::tools::HeldAct, Box<Result<ConsentRecords>>),
}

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
    forge: Option<String>,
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
    identities: ants_tui::avatars::Identities,
    presence: HashMap<(UserId, ants_proto::DeviceId, ants_proto::Following), Instant>,
    approvals: approvals::Approvals,
    approval_history: Option<Uuid>,
    approval_jobs: FuturesUnordered<LocalBoxFuture<'static, ApprovalJob>>,
    consent_next: HashMap<(ApprovalKey, UserId), Instant>,
    cards: Vec<ThreadId>,
    ant: Option<UserId>,
    ant_next: Option<Instant>,
    memories: Option<(UserId, u32)>,
    mcp: Option<(UserId, u32)>,
    mcp_sign: Option<(UserId, u32)>,
    settings: Option<UserId>,
    settings_orders: Option<Instant>,
    open: Option<ThreadId>,
    open_read: Option<Instant>,
    tree: Option<(ThreadId, Vec<ThreadId>)>,
    tree_next: Option<Instant>,
    held: Option<Instant>,
    held_in_flight: bool,
    held_decisions: HashMap<(UserId, Uuid), ants_proto::ApprovalRequest>,
    picker: Option<ants_tui::images::Picker>,
    images: Vec<ants_client::attachments::Listed>,
    asked_images: HashSet<ants_proto::AttachmentHandle>,
    credentials: Option<Instant>,
    registrations: HashMap<String, chrono::DateTime<Utc>>,
    board_read: Option<Instant>,
    board_in_flight: bool,
    board_pending: bool,
    milestones: Option<ants_tui::milestones::io::Wanted>,
    milestone_read: Option<Instant>,
    milestone_in_flight: bool,
    milestone_pending: bool,
    steps: Option<ants_tui::steps::Shown>,
    step_read: Option<Instant>,
    step_in_flight: bool,
    step_pending: bool,
    revoked: HashSet<Part>,
    snapshot_sets: HashMap<(String, EntityKind), HashSet<String>>,
    resynced: HashSet<String>,
    home_generation: Arc<AtomicU64>,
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
            forge: None,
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
            identities: Default::default(),
            presence: HashMap::new(),
            approvals: approvals::Approvals::default(),
            approval_history: None,
            approval_jobs: FuturesUnordered::new(),
            consent_next: HashMap::new(),
            cards: Vec::new(),
            ant: None,
            ant_next: None,
            memories: None,
            mcp: None,
            mcp_sign: None,
            settings: None,
            settings_orders: None,
            open: None,
            open_read: None,
            tree: None,
            tree_next: None,
            held: None,
            held_in_flight: false,
            held_decisions: HashMap::new(),
            picker: Some(ants_tui::images::Picker::halfblocks()),
            images: Vec::new(),
            asked_images: HashSet::new(),
            credentials: None,
            registrations: HashMap::new(),
            board_read: None,
            board_in_flight: false,
            board_pending: false,
            milestones: None,
            milestone_read: None,
            milestone_in_flight: false,
            milestone_pending: false,
            steps: None,
            step_read: None,
            step_in_flight: false,
            step_pending: false,
            revoked: HashSet::new(),
            backoff: RETRY,
            snapshot_sets: HashMap::new(),
            resynced: HashSet::new(),
            home_generation: Arc::new(AtomicU64::new(0)),
        }
    }

    pub(super) fn with_device(mut self, device: crate::remote::Device) -> Self {
        self.device = Some(device);
        self
    }

    pub(super) fn with_forge(mut self, forge: Option<String>) -> Self {
        self.forge = forge;
        self
    }

    pub(super) fn with_images(mut self, picker: Option<ants_tui::images::Picker>) -> Self {
        self.picker = picker;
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
            "identities".to_owned(),
            format!("home:{}", self.human),
            format!("thread-states:{}", self.human),
            format!("inbox:{}", self.human),
            format!("read-marks:{}", self.human),
            format!("queue:{}", self.human),
        ];
        for item in wanted {
            match &item.part {
                Part::Thread(thread) => names.push(format!("thread:{thread}")),
                Part::Channel(channel) => names.push(format!("channel:{channel}")),
                Part::Board(board) => names.push(format!("board:{board}")),
                Part::Milestone(milestone) => names.push(format!("milestone:{milestone}")),
                Part::Reactions(_) if !names.iter().any(|name| name == "reactions") => names.push("reactions".into()),
                Part::Views => {
                    if let Some(ant) = item.views.as_ref().and_then(|views| views.ant.as_ref()) {
                        for entry in self.colony.iter().filter(|entry| &entry.ant == ant) {
                            if let Ok(machine) = entry.machine.parse::<ants_proto::Machine>() {
                                names.push(format!("admin:{machine}"));
                            }
                        }
                    }
                }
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
        if let Some(prefix) = scope.strip_prefix("board:") {
            return prefix.parse().ok().map(Part::Board);
        }
        if let Some(id) = scope.strip_prefix("milestone:") {
            return id.parse().ok().map(Part::Milestone);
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

    fn approval_updates(&mut self, updates: Vec<ants_tui::tools::Update>) {
        for update in updates {
            self.read(Part::Feed, HostEvent::Feed(Box::new(live::Event::Approval(update))));
        }
    }

    fn approval_history(&mut self) {
        if !self.opening.contains_key(&Part::Feed) {
            return;
        }
        let (api, base, token) = (self.api.clone(), self.base.clone(), Uuid::now_v7());
        self.approval_history = Some(token);
        self.approval_jobs.push(Box::pin(async move {
            let result = async {
                let mut rows = page_items::<ants_proto::api::SequencedMessage>(
                    &api,
                    &base,
                    "messages/search?type=approval,decision&since=0&limit=1000",
                )
                .await?
                .into_iter()
                .map(|row| (row.seq, row.message))
                .collect::<Vec<_>>();
                rows.sort_by_key(|(seq, _)| *seq);
                Ok(rows)
            }
            .await;
            ApprovalJob::History(token, result)
        }));
    }

    fn check_consents(&mut self) {
        if !self.connected {
            return;
        }
        let (api, base, human) = (self.api.clone(), self.base.clone(), self.human.clone());
        let now = Instant::now();
        let assistants = self.approvals.assistants();
        self.consent_next
            .retain(|(key, assistant), _| assistants.iter().any(|(of, act)| of == key && &act.assistant == assistant));
        for (key, act) in assistants {
            let consent_key = (key.clone(), act.assistant.clone());
            if self.consent_next.get(&consent_key).is_some_and(|next| *next > now) {
                continue;
            }
            self.consent_next.insert(consent_key, now + Duration::from_secs(15));
            let (api, base, human) = (api.clone(), base.clone(), human.clone());
            self.approval_jobs.push(Box::pin(async move {
                let result = async {
                    let root = format!("humans/{human}/assistant");
                    let standing =
                        optional::<ants_proto::api::AssistantStanding>(&api, &base, &format!("assistants/{human}"))
                            .await?
                            .filter(|standing| standing.verified && !standing.signer_revoked)
                            .and_then(|standing| standing.assistant);
                    let confirmations =
                        optional::<ants_proto::Confirmations>(&api, &base, &format!("{root}/confirmations")).await?;
                    if let Some(record) = &confirmations {
                        record.verify(&ants_proto::confirmations_key(&human), &base, Utc::now())?;
                    }
                    let pre_allow = optional::<ants_proto::PreAllow>(&api, &base, &format!("{root}/pre-allow")).await?;
                    if let Some(record) = &pre_allow {
                        record.verify(&ants_proto::pre_allow_key(&human), &base, Utc::now())?;
                    }
                    Ok((standing, confirmations, pre_allow))
                }
                .await;
                ApprovalJob::Consent(key, act, Box::new(result))
            }));
        }
    }

    fn approval_job(&mut self, job: ApprovalJob) {
        match job {
            ApprovalJob::History(token, result) if self.approval_history == Some(token) => match result {
                Ok(rows) => {
                    for (_, message) in rows {
                        let updates = self.approval_message(message);
                        self.approval_updates(updates);
                    }
                    self.check_consents();
                }
                Err(error) => {
                    self.read(Part::Feed, HostEvent::Log(format!("reading pending tool requests: {error:#}")));
                }
            },
            ApprovalJob::History(_, _) => {}
            ApprovalJob::Consent(key, act, result) => match *result {
                Ok((standing, confirmations, pre_allow)) => {
                    let updates = self.approvals.consent(
                        &key,
                        &act,
                        standing.as_ref(),
                        confirmations.as_ref(),
                        pre_allow.as_ref(),
                    );
                    self.approval_updates(updates);
                }
                Err(error) => self.read(Part::Feed, HostEvent::Log(format!("reading assistant consent: {error:#}"))),
            },
        }
    }

    fn approval_message(&mut self, message: ants_proto::api::Message) -> Vec<ants_tui::tools::Update> {
        match message {
            ants_proto::api::Message::ApprovalRequest(request) => {
                let mut updates = self.approvals.request(request, &self.human, Utc::now());
                updates.extend(self.approvals.colony(&self.colony));
                updates
            }
            ants_proto::api::Message::ApprovalDecision(decision) => self.approvals.decision(decision),
            ants_proto::api::Message::Envelope(envelope) => {
                self.approvals.envelope(*envelope, &self.human, &self.colony)
            }
            _ => Vec::new(),
        }
    }

    fn spawn(&mut self, part: Part, opening: Opening, tail: String) {
        let (api, base, device) = (self.api.clone(), self.base.clone(), self.device.clone());
        let generation =
            (part == Part::Home).then(|| (self.home_generation.clone(), self.home_generation.load(Ordering::Acquire)));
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
            if generation.is_some_and(|(current, started)| current.load(Ordering::Acquire) != started) {
                return Update::Unanswered { part, opening };
            }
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
                        Err(_) => Update::Unanswered { part: Part::Home, opening },
                    },
                    _ => Update::Unanswered { part, opening },
                },
                Err(e) => {
                    if part == Part::Home {
                        return Update::Unanswered { part, opening };
                    }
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
        self.humans.get_or_insert_with(ants_proto::Humans::default);
        let (api, base) = (self.api.clone(), self.base.clone());
        self.jobs.push(Box::pin(async move {
            let result = async {
                let channels = page_items::<ants_proto::ChannelEntry>(&api, &base, "channels?limit=1000").await?;
                let known = humans(&api, &base).await?;
                Ok::<_, anyhow::Error>((channels, known))
            }
            .await;
            Update::Read {
                part: Part::Views,
                opening,
                value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Directory(result))),
            }
        }));
    }

    fn directory_reads(&mut self, opening: Opening) {
        self.directory(opening);
        self.credentials(opening);
        let (api, base, human) = (self.api.clone(), self.base.clone(), self.human.clone());
        self.jobs.push(Box::pin(async move {
            let teams = get::<ants_proto::TeamDirectory>(&api, &base, "teams").await.map(Some);
            Update::Read {
                part: Part::Views,
                opening,
                value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Teams(teams))),
            }
        }));
        let (api, base) = (self.api.clone(), self.base.clone());
        self.jobs.push(Box::pin(async move {
            match get::<ants_proto::NotifyPrefs>(&api, &base, &format!("notifications/{human}")).await {
                Ok(prefs) => Update::Read {
                    part: Part::Views,
                    opening,
                    value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Levels(prefs.channels))),
                },
                Err(error) => Update::Read {
                    part: Part::Views,
                    opening,
                    value: Read::Value(HostEvent::Log(format!("reading the channels' notify levels: {error:#}"))),
                },
            }
        }));
        let (api, base) = (self.api.clone(), self.base.clone());
        self.jobs.push(Box::pin(async move {
            match page_items::<ants_proto::AntIdentity>(&api, &base, "identities?limit=1000").await {
                Ok(items) => Update::Read {
                    part: Part::Views,
                    opening,
                    value: Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Looks(
                        items.into_iter().map(|identity| (identity.ant.clone(), identity)).collect(),
                    )))),
                },
                Err(error) => Update::Read {
                    part: Part::Views,
                    opening,
                    value: Read::Value(HostEvent::Log(format!("reading the ants' identities: {error:#}"))),
                },
            }
        }));
    }

    fn ant(&mut self, opening: Opening, ant: UserId) {
        let (api, base) = (self.api.clone(), self.base.clone());
        let for_queue = ant.clone();
        self.jobs.push(Box::pin(async move {
            let result = get::<ants_proto::api::AntQueue>(&api, &base, &format!("ants/{for_queue}/queue")).await;
            let queue = match result {
                Ok(ants_proto::api::AntQueue::Read { waiting, more }) => ants_tui::ant::Queue::Read(waiting, more),
                Ok(ants_proto::api::AntQueue::Unanswered) => ants_tui::ant::Queue::Unanswered,
                Err(error) => ants_tui::ant::Queue::Failed(format!("{error:#}")),
            };
            Update::Read {
                part: Part::Views,
                opening,
                value: Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Ant(
                    ants_tui::ant::Event::Queue(for_queue, queue),
                )))),
            }
        }));
        self.moves(opening, ant);
    }

    fn credentials(&mut self, opening: Opening) {
        let (api, base) = (self.api.clone(), self.base.clone());
        let known = self.registrations.clone();
        self.jobs.push(Box::pin(async move {
            let result: anyhow::Result<Vec<_>> = async {
                let items =
                    page_items::<ants_proto::api::RegistrationPending>(&api, &base, "registrations?limit=1000").await?;
                let now = Utc::now();
                Ok(items
                    .into_iter()
                    .map(|item| {
                        let at = known.get(&item.id).copied().unwrap_or(now);
                        (item.id.clone(), at, item)
                    })
                    .collect::<Vec<_>>())
            }
            .await;
            let event = match result {
                Ok(items) => ants_tui::credentials::Event::Heard(Ok(items
                    .into_iter()
                    .map(|(_, at, item)| ants_tui::credentials::Asked::Device(item, at))
                    .collect())),
                Err(error) => ants_tui::credentials::Event::Heard(Err(format!("{error:#}"))),
            };
            viewed(Part::Views, opening, ants_tui::watched::ViewEvent::Credentials(event))
        }));
    }

    fn held(&mut self, opening: Opening) {
        if self.held_in_flight {
            return;
        }
        self.held_in_flight = true;
        let (api, base, human) = (self.api.clone(), self.base.clone(), self.human.clone());
        let previous = self.held_decisions.clone();
        self.jobs.push(Box::pin(async move {
            let result =
                get::<ants_proto::api::AssistantHeld>(&api, &base, &format!("humans/{human}/assistant/held")).await;
            let mut updates = Vec::new();
            let event = match result {
                Ok(held) => {
                    let mut grouped = HashMap::<(UserId, Uuid), (ants_proto::ApprovalRequest, Vec<_>)>::new();
                    for decision in &held.decisions {
                        let act = match decision.act {
                            ants_proto::Act::Decision { verdict, .. } => ants_tui::tools::HeldAct {
                                human: human.clone(),
                                assistant: decision.assistant.clone(),
                                verdict,
                                sent_at: decision.sent_at,
                            },
                            ants_proto::Act::Order { .. } => continue,
                        };
                        grouped
                            .entry((decision.request.ant.clone(), decision.request.id))
                            .or_insert_with(|| (decision.request.clone(), Vec::new()))
                            .1
                            .push(act);
                    }
                    for (key, (request, acts)) in &grouped {
                        if !previous.contains_key(key) {
                            updates.push(ants_tui::tools::Update::Pending(request.clone()));
                        }
                        updates.push(ants_tui::tools::Update::Held(request.clone(), acts.clone()));
                    }
                    for (key, request) in previous {
                        if !grouped.contains_key(&key) {
                            updates.push(ants_tui::tools::Update::Held(request, Vec::new()));
                        }
                    }
                    Ok(held.orders)
                }
                Err(error) => Err(format!("{error:#}")),
            };
            viewed(Part::Views, opening, ants_tui::watched::ViewEvent::HeldBatch(updates, event))
        }));
    }

    fn about(&mut self, opening: Opening, thread: ThreadId) {
        let (api, base, human) = (self.api.clone(), self.base.clone(), self.human.clone());
        self.jobs.push(Box::pin(async move {
            let about = async {
                let marks =
                    get::<ants_proto::ThreadMarks>(&api, &base, &format!("thread-states/{human}/marks")).await?;
                let done = optional::<ants_proto::ThreadDone>(
                    &api,
                    &base,
                    &format!("thread-states/{human}/done?thread={thread}"),
                )
                .await?;
                let prefs = optional::<ants_proto::NotifyPrefs>(&api, &base, &format!("notifications/{human}"))
                    .await?
                    .unwrap_or_default();
                let spend =
                    page_items::<ants_proto::api::ThreadSpendReport>(&api, &base, &format!("spend?thread={thread}"))
                        .await
                        .inspect_err(|e| tracing::debug!(%thread, "reading the thread spend: {e:#}"))
                        .ok()
                        .map(|items| {
                            items
                                .into_iter()
                                .map(|item| ants_tui::spend::ThreadReport {
                                    ant: item.ant,
                                    thread: item.thread,
                                    spent: item.spent,
                                    total: item.total,
                                    caps: None,
                                })
                                .collect()
                        });
                Ok(ants_tui::acts::About { marks, muted: prefs.muted.get(&thread).copied(), done, spend })
            }
            .await;
            viewed(
                Part::Views,
                opening,
                ants_tui::watched::ViewEvent::Acted(ants_tui::acts::Acted::About(thread, about)),
            )
        }));
    }

    fn tree(&mut self, opening: Opening, root: ThreadId, threads: Vec<ThreadId>) {
        let (api, base) = (self.api.clone(), self.base.clone());
        self.jobs.push(Box::pin(async move {
            let links = get::<Vec<ants_proto::api::ThreadLink>>(&api, &base, &format!("threads/{root}/links"))
                .await
                .inspect_err(|e| tracing::debug!("reading the tree links: {e:#}"))
                .ok()
                .map(|links| {
                    links
                        .into_iter()
                        .map(|link| ants_tui::host::Passed { from: link.from, to: link.to, on: link.on })
                        .collect::<Vec<_>>()
                });
            let mut threads = threads;
            for on in links.iter().flatten().filter_map(|link| link.on.as_ref()) {
                if !threads.contains(on) {
                    threads.push(on.clone());
                }
            }
            let mut spend = Some(Vec::new());
            for thread in threads {
                match page_items::<ants_proto::api::ThreadSpendReport>(
                    &api,
                    &base,
                    &format!("spend?thread={thread}&limit=1000"),
                )
                .await
                {
                    Ok(reports) => {
                        if let Some(spend) = &mut spend {
                            spend.extend(reports.into_iter().map(|report| ants_tui::spend::ThreadReport {
                                ant: report.ant,
                                thread: report.thread,
                                spent: report.spent,
                                total: report.total,
                                caps: None,
                            }));
                        }
                    }
                    Err(error) => {
                        spend = None;
                        tracing::debug!(%thread, "reading the tree spend: {error:#}");
                    }
                }
            }
            viewed(
                Part::Views,
                opening,
                ants_tui::watched::ViewEvent::Tree(ants_tui::tree::Event::Read(root, links, spend)),
            )
        }));
    }

    fn images(&mut self, opening: Opening) {
        let Some(picker) = self.picker.clone() else { return };
        for listed in &self.images {
            if !self.asked_images.insert(listed.handle.clone()) {
                continue;
            }
            let (api, base, device, picker, listed) =
                (self.api.clone(), self.base.clone(), self.device.clone(), picker.clone(), listed.clone());
            self.jobs.push(Box::pin(async move {
                let image = async {
                    let device = device.as_ref().context("device credentials are needed to open an image")?;
                    let (_, bytes) = crate::remote::attachment_value(&api, &base, device, &listed.handle).await?;
                    tokio::task::spawn_blocking(move || ants_tui::images::encode(&picker, &bytes)).await?
                }
                .await
                .inspect_err(|e| tracing::debug!(handle = %listed.handle, "showing an image: {e:#}"))
                .ok();
                viewed(Part::Views, opening, ants_tui::watched::ViewEvent::Image(listed.handle, image))
            }));
        }
    }

    fn settings(&mut self, opening: Opening, ant: UserId, read: bool) {
        let (api, base, device) = (self.api.clone(), self.base.clone(), self.device.clone());
        self.jobs.push(Box::pin(async move {
            let reading = settings_read(&api, &base, device.as_ref(), &ant, read).await;
            let event = if read {
                ants_tui::settings::Event::Read(ant, reading.map_err(|e| format!("{e:#}")))
            } else {
                ants_tui::settings::Event::Listed(ant, reading.map(|r| r.orders).map_err(|e| format!("{e:#}")))
            };
            viewed(Part::Views, opening, ants_tui::watched::ViewEvent::Settings(event))
        }));
    }

    fn moves(&mut self, opening: Opening, ant: UserId) {
        let (api, base) = (self.api.clone(), self.base.clone());
        self.jobs.push(Box::pin(async move {
            let result = async {
                let items = page_items::<ants_proto::Move>(&api, &base, "moves?limit=1000").await?;
                Ok(items.into_iter().rfind(|moving| moving.ant == ant && moving.in_progress()).map(Box::new))
            }
            .await;
            Update::Read {
                part: Part::Views,
                opening,
                value: Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Ant(
                    ants_tui::ant::Event::Move(ant, result),
                )))),
            }
        }));
    }

    fn memories(&mut self, ant: UserId, asked: u32, opening: Opening) {
        let (api, base) = (self.api.clone(), self.base.clone());
        let admin = self.device.clone();
        self.jobs.push(Box::pin(async move {
            let read = async {
                if let Some(device) = admin.as_ref().filter(|device| {
                    ants_proto::verified_jwt(&device.jwt).is_ok_and(|(_, body)| {
                        body["nats"]["tags"]
                            .as_array()
                            .is_some_and(|tags| tags.iter().any(|tag| tag.as_str() == Some(ants_proto::ADMIN_TAG)))
                    })
                }) {
                    let identity =
                        match get::<ants_proto::AntIdentity>(&api, &base, &format!("ants/{ant}/avatar")).await {
                            Ok(identity) => Some(identity),
                            Err(error)
                                if error.downcast_ref::<ApiError>().is_some_and(|error| {
                                    error.http_answer().is_some_and(|answer| answer.status == 404)
                                }) =>
                            {
                                None
                            }
                            Err(error) => return Err(error),
                        };
                    let outcome = ant_admin(
                        &api,
                        &base,
                        device,
                        &ant,
                        ants_proto::AdminOp::ReadMemories { identity: identity.map(|identity| identity.id) },
                        Duration::from_secs(15),
                    )
                    .await?;
                    return Ok(serde_json::from_value(outcome.result.context("the ant's memories are missing")?)?);
                }
                let reply: ants_proto::MemoriesReply = get(&api, &base, &format!("ants/{ant}/memories")).await?;
                match reply.outcome {
                    ants_proto::MemoriesOutcome::Read(shown) => Ok(ants_proto::Memories {
                        core: shown.core,
                        provider: shown.provider,
                        skipped: shown.skipped,
                        ..ants_proto::Memories::default()
                    }),
                    ants_proto::MemoriesOutcome::Refused { error } => anyhow::bail!("{error}"),
                }
            }
            .await
            .map_err(|error: anyhow::Error| format!("{error:#}"));
            viewed(
                Part::Views,
                opening,
                ants_tui::watched::ViewEvent::Memories(ants_tui::memories::Event(ant, asked, read)),
            )
        }));
    }

    fn mcp(&mut self, ant: UserId, asked: u32, opening: Opening) {
        let (api, base, device) = (self.api.clone(), self.base.clone(), self.device.clone());
        self.jobs.push(Box::pin(async move {
            let read = async {
                let device = device.as_ref().context("MCP reads need device credentials")?;
                let outcome =
                    ant_admin(&api, &base, device, &ant, ants_proto::AdminOp::ReadMcp, Duration::from_secs(10)).await?;
                Ok(serde_json::from_value(outcome.result.context("the ant's MCP servers are missing")?)?)
            }
            .await
            .map_err(|error: anyhow::Error| format!("{error:#}"));
            viewed(
                Part::Views,
                opening,
                ants_tui::watched::ViewEvent::Mcp(ants_tui::mcp::Event::Read(ant, asked, read)),
            )
        }));
    }

    fn mcp_sign(&mut self, ant: UserId, sign: u32, server: String, callback: Option<String>, opening: Opening) {
        let (api, base, device) = (self.api.clone(), self.base.clone(), self.device.clone());
        self.jobs.push(Box::pin(async move {
            let read = async {
                let device = device.as_ref().context("MCP sign-in needs device credentials")?;
                let outcome = ant_admin(
                    &api,
                    &base,
                    device,
                    &ant,
                    ants_proto::AdminOp::McpSignIn { server, callback },
                    Duration::from_secs(30),
                )
                .await?;
                Ok(serde_json::from_value(outcome.result.context("the MCP sign-in is missing")?)?)
            }
            .await
            .map_err(|error: anyhow::Error| format!("{error:#}"));
            viewed(
                Part::Views,
                opening,
                ants_tui::watched::ViewEvent::Mcp(ants_tui::mcp::Event::Signed(ant, sign, read)),
            )
        }));
    }

    fn markers(&mut self, opening: Opening) {
        let (api, base, human) = (self.api.clone(), self.base.clone(), self.human.clone());
        self.jobs.push(Box::pin(async move {
            let marker = get::<ants_proto::ReadMarker>(&api, &base, &format!("read-marks/{human}")).await;
            Update::Read {
                part: Part::Inbox,
                opening,
                value: Read::Value(HostEvent::Read(ants_tui::reads::Read::Marker(marker))),
            }
        }));
        let (api, base, human) = (self.api.clone(), self.base.clone(), self.human.clone());
        self.jobs.push(Box::pin(async move {
            let markers = get::<ants_proto::ChannelReadMarkers>(&api, &base, &format!("channel-marks/{human}")).await;
            Update::Read {
                part: Part::Inbox,
                opening,
                value: Read::Value(HostEvent::Read(ants_tui::reads::Read::ChannelMarkers(markers))),
            }
        }));
    }

    fn presence(&mut self, presence: ants_proto::Presence) -> Option<Update> {
        self.presence.insert((presence.human, presence.device, presence.following), Instant::now());
        self.online()
    }

    fn online(&self) -> Option<Update> {
        let opening = self.opening.get(&Part::Views).copied()?;
        Some(Update::Read {
            part: Part::Views,
            opening,
            value: Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::People(
                ants_tui::people::Event::Online(Ok(self.presence.keys().map(|(human, _, _)| human.clone()).collect())),
            )))),
        })
    }

    fn expire_presence(&mut self) -> Option<Update> {
        let before = self.presence.len();
        self.presence.retain(|_, at| at.elapsed() < ants_proto::PRESENCE_TTL);
        (before != self.presence.len()).then(|| self.online()).flatten()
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
            self.deleted(scope, kind, key);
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
            EntityKind::Ant | EntityKind::Channel | EntityKind::Human => self.directory_entity(kind, body),
            EntityKind::Team if key == ants_proto::TEAM_DIRECTORY_KEY => {
                if let Ok(teams) = serde_json::from_value::<ants_proto::TeamDirectory>(body) {
                    self.read(Part::Views, HostEvent::Read(ants_tui::reads::Read::Teams(Ok(Some(teams)))));
                }
            }
            EntityKind::Identity => {
                if let Ok(identity) = serde_json::from_value::<ants_proto::AntIdentity>(body) {
                    self.identities.insert(identity.ant.clone(), identity);
                    self.read(
                        Part::Views,
                        HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Looks(self.identities.clone()))),
                    );
                }
            }
            EntityKind::Moves if scope.starts_with("admin:") => {
                if let Some(ant) = self.ant.clone() {
                    let opening = self.opening(&Part::Views);
                    self.moves(opening, ant);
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
            EntityKind::Board => work::board(self, key, body),
            EntityKind::Task | EntityKind::Queue => work::entry(self, scope, kind, key, body),
            EntityKind::Milestone => work::milestone(self, key, body),
            EntityKind::TrailRun | EntityKind::TrailProgress => work::trail(self),
            _ => {}
        }
    }

    fn directory_entity(&mut self, kind: EntityKind, body: serde_json::Value) {
        match kind {
            EntityKind::Ant => {
                if let Ok(entry) = serde_json::from_value::<ants_proto::ColonyEntry>(body) {
                    self.colony.retain(|old| old.ant != entry.ant);
                    self.colony.push(entry);
                    let updates = self.approvals.colony(&self.colony);
                    self.approval_updates(updates);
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
            _ => {}
        }
    }

    fn deleted(&mut self, scope: &str, kind: EntityKind, key: String) {
        match kind {
            EntityKind::Ant => self.colony.retain(|entry| entry.ant.as_str() != key),
            EntityKind::Channel => self.channels.retain(|entry| entry.channel.as_str() != key),
            EntityKind::Board => work::board(self, key, serde_json::Value::Null),
            EntityKind::Task | EntityKind::Queue => work::entry(self, scope, kind, key, serde_json::Value::Null),
            EntityKind::Milestone => work::milestone(self, key, serde_json::Value::Null),
            EntityKind::TrailRun | EntityKind::TrailProgress => work::trail(self),
            EntityKind::Human => {
                if let Some(humans) = &mut self.humans
                    && let Ok(human) = key.parse()
                {
                    humans.remove(&human);
                }
            }
            EntityKind::Team if key == ants_proto::TEAM_DIRECTORY_KEY => {
                self.read(Part::Views, HostEvent::Read(ants_tui::reads::Read::Teams(Ok(None))));
                return;
            }
            EntityKind::Identity => {
                if let Ok(ant) = key.parse() {
                    self.identities.remove(&ant);
                    self.read(
                        Part::Views,
                        HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Looks(self.identities.clone()))),
                    );
                }
                return;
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
            let updates = self.approval_message(message);
            self.approval_updates(updates);
            self.check_consents();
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
                    for kind in [EntityKind::Ant, EntityKind::Channel, EntityKind::Human, EntityKind::Identity] {
                        self.snapshot_sets.insert((scope.to_owned(), kind), HashSet::new());
                    }
                }
                for entity in snapshot.entities {
                    if matches!(
                        entity.kind,
                        EntityKind::Ant | EntityKind::Channel | EntityKind::Human | EntityKind::Identity
                    ) {
                        self.snapshot_sets
                            .entry((snapshot.scope.as_str().to_owned(), entity.kind))
                            .or_default()
                            .insert(entity.key.clone());
                    }
                    self.entity(snapshot.scope.as_str(), entity.kind, entity.key, entity.rev, entity.body);
                }
                if snapshot.last {
                    let scope = snapshot.scope.as_str();
                    for kind in [EntityKind::Ant, EntityKind::Channel, EntityKind::Human, EntityKind::Identity] {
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
                if scope == "messages" {
                    self.approval_history();
                }
            }
            Event::Revoked(revoked) => return Some(Update::Ended(revoked.reason)),
            Event::Status(status) => {
                self.read(Part::Feed, HostEvent::Feed(Box::new(live::Event::Status(*status))));
            }
            Event::Presence(presence) => return self.presence(presence),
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
            EntityKind::Identity => {
                self.identities.retain(|ant, _| keys.contains(ant.as_str()));
                if scope == "identities" {
                    self.read(
                        Part::Views,
                        HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Looks(self.identities.clone()))),
                    );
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
        if self.device.is_some() {
            tail.push_str("&following=inbox&following=approvals");
        }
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
        self.presence.clear();
        if let Some(update) = self.online() {
            self.ready.push_back(update);
        }
        self.approval_history();
    }

    #[cfg(test)]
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
        self.home_generation.fetch_add(1, Ordering::AcqRel);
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
        let forge = self.forge.clone();
        let connected = self.connected;
        let job = match &request.command {
            Command::Run(job, text) => Some((text.clone(), job.quoting(), job.answers())),
            _ => None,
        };
        let action = match &request.command {
            Command::Other(action) => Some(action.clone()),
            _ => None,
        };
        self.jobs.push(Box::pin(async move {
            let id = request.id;
            if !connected
                && !matches!(request.command, Command::Refresh | Command::RedrawImages | Command::RefreshPart(_))
            {
                let error = anyhow::anyhow!("disconnected: writes are not queued");
                failed_command(id, error, job, action.as_ref())
            } else {
                match command_with_forge(api, base, human, device, forge, request).await {
                    Ok(update) => update,
                    Err(e) => failed_command(id, e, job, action.as_ref()),
                }
            }
        }));
    }

    fn poll(&mut self) {
        self.check_consents();
        if self.ant_next.is_some_and(|next| next <= Instant::now())
            && let Some(ant) = self.ant.clone()
            && let Some(opening) = self.opening.get(&Part::Views).copied()
        {
            self.ant_next = Some(Instant::now() + Duration::from_secs(10));
            self.ant(opening, ant);
        }
        if self.credentials.is_some_and(|next| next <= Instant::now())
            && let Some(opening) = self.opening.get(&Part::Views).copied()
        {
            self.credentials = Some(Instant::now() + Duration::from_secs(15));
            self.credentials(opening);
        }
        if self.held.is_some_and(|next| next <= Instant::now())
            && let Some(opening) = self.opening.get(&Part::Views).copied()
        {
            self.held = Some(Instant::now() + Duration::from_secs(15));
            self.held(opening);
        }
        if self.tree_next.is_some_and(|next| next <= Instant::now())
            && let Some((root, threads)) = self.tree.clone()
            && let Some(opening) = self.opening.get(&Part::Views).copied()
        {
            self.tree_next = Some(Instant::now() + Duration::from_secs(10));
            self.tree(opening, root, threads);
        }
        if self.open_read.is_some_and(|next| next <= Instant::now())
            && let Some(thread) = self.open.clone()
            && let Some(opening) = self.opening.get(&Part::Views).copied()
        {
            self.open_read = Some(Instant::now() + Duration::from_secs(10));
            self.about(opening, thread);
        }
        if self.settings_orders.is_some_and(|next| next <= Instant::now())
            && let Some(ant) = self.settings.clone()
            && let Some(opening) = self.opening.get(&Part::Views).copied()
        {
            self.settings_orders = Some(Instant::now() + Duration::from_secs(10));
            self.settings(opening, ant, false);
        }
        work::poll(self);
    }

    fn refresh(&mut self) {
        self.approval_history();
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
                Part::Inbox => self.markers(wanted.opening),
                Part::Boards => work::boards(self, wanted.opening),
                Part::Milestone(_) => {
                    if let Some(opening) = self.opening.get(&Part::Views).copied() {
                        work::milestones(self, opening);
                    }
                }
                Part::Views => {
                    self.directory_reads(wanted.opening);
                    if !self.cards.is_empty() {
                        self.cards(wanted.opening, self.cards.clone());
                    }
                    self.held(wanted.opening);
                    if let Some((root, threads)) = self.tree.clone() {
                        self.tree(wanted.opening, root, threads);
                    }
                    if let Some(ant) = &self.ant {
                        self.ant(wanted.opening, ant.clone());
                    }
                    if let Some(thread) = &self.open {
                        self.about(wanted.opening, thread.clone());
                    }
                }
                _ => {}
            }
        }
    }

    fn watch_views(&mut self, views: &ants_tui::host::Views, opening: Opening, old: Option<&Wanted>) {
        let ants_tui::host::Views { cards, open, tree, steps, ant, memories, mcp, settings, milestones, images } =
            views;
        if old.is_none() || self.cards != *cards {
            self.cards.clone_from(cards);
            self.cards(opening, cards.clone());
        }
        if let Some(thread) = open
            && !cards.contains(thread)
            && old.and_then(|old| old.views.as_ref()).and_then(|views| views.open.as_ref()) != Some(thread)
        {
            self.cards(opening, vec![thread.clone()]);
        }
        if self.open.as_ref() != open.as_ref() {
            self.open.clone_from(open);
            self.open_read = open.as_ref().map(|_| Instant::now() + Duration::from_secs(10));
            if let Some(thread) = open {
                self.about(opening, thread.clone());
            }
        }
        if self.milestones.as_ref() != Some(milestones) {
            self.milestones = Some(milestones.clone());
            work::milestones(self, opening);
        }
        if self.steps.as_ref() != steps.as_ref() {
            self.steps = steps.clone();
            if self.steps.is_some() {
                work::steps(self, opening);
            }
        }
        if tree != &self.tree {
            self.tree = tree.clone();
            self.tree_next = tree.as_ref().map(|_| Instant::now() + Duration::from_secs(10));
            if let Some((root, threads)) = tree {
                self.tree(opening, root.clone(), threads.clone());
            }
        }
        if let Some(held) = &mut self.held {
            if old.is_none() {
                *held = Instant::now();
            }
        } else {
            self.held = Some(Instant::now());
        }
        self.images.clone_from(images);
        self.asked_images.retain(|handle| images.iter().any(|listed| &listed.handle == handle));
        self.images(opening);
        if let Some(ant) = ant
            && (self.ant.as_ref() != Some(ant) || old.is_none_or(|old| old.opening != opening))
        {
            self.ant = Some(ant.clone());
            self.ant_next = Some(Instant::now() + Duration::from_secs(10));
            self.ant(opening, ant.clone());
        } else if ant.is_none() {
            self.ant = None;
            self.ant_next = None;
        }
        if let Some((ant, asked)) = memories
            && self.memories.as_ref() != Some(&(ant.clone(), *asked))
        {
            self.memories = Some((ant.clone(), *asked));
            self.memories(ant.clone(), *asked, opening);
        }
        if let Some(mcp) = mcp {
            if self.mcp.as_ref() != Some(&(mcp.ant.clone(), mcp.asked)) {
                self.mcp = Some((mcp.ant.clone(), mcp.asked));
                self.mcp(mcp.ant.clone(), mcp.asked, opening);
            }
            if let Some((sign, server, callback)) = &mcp.sign
                && self.mcp_sign.as_ref() != Some(&(mcp.ant.clone(), *sign))
            {
                self.mcp_sign = Some((mcp.ant.clone(), *sign));
                self.mcp_sign(mcp.ant.clone(), *sign, server.clone(), callback.clone(), opening);
            }
        }
        if let Some((ant, read)) = settings {
            if *read && self.settings.as_ref() != Some(ant) {
                self.settings = Some(ant.clone());
                self.settings_orders = Some(Instant::now() + Duration::from_secs(10));
                self.settings(opening, ant.clone(), true);
            } else if !read {
                self.settings = Some(ant.clone());
                if self.settings_orders.is_none() {
                    self.settings_orders = Some(Instant::now() + Duration::from_secs(10));
                }
            }
        } else {
            self.settings = None;
            self.settings_orders = None;
        }
        if self.credentials.is_none() {
            self.credentials = Some(Instant::now() + Duration::from_secs(15));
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
            if self.connected {
                self.home_generation.fetch_add(1, Ordering::AcqRel);
                self.read(Part::Home, HostEvent::HomeStale);
                if let Some(opening) = self.opening.get(&Part::Home).copied()
                    && wanted.iter().any(|item| item.part == Part::Home && item.opening == opening)
                {
                    self.spawn(Part::Home, opening, format!("home/{}", self.human));
                }
            }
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
            {
                self.watch_views(views, item.opening, old.as_ref());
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
                    Part::Inbox => self.markers(item.opening),
                    Part::Views => self.directory_reads(item.opening),
                    Part::Boards => work::boards(self, item.opening),
                    Part::Board(_) | Part::Milestone(_) => {}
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
        if let Command::RedrawImages = request.command {
            self.asked_images.clear();
            if let Some(opening) = self.opening.get(&Part::Views).copied() {
                self.images(opening);
            }
        }
        if let Command::RefreshHistory(thread) = &request.command {
            let opening = self.opening(&Part::Thread(thread.clone()));
            self.spawn(Part::Thread(thread.clone()), opening, format!("threads/{thread}/messages?limit=1000"));
        }
        if let Command::RefreshPart(Part::Views) = &request.command
            && let Some(wanted) = self.watched.get(&Part::Views).cloned()
        {
            self.directory_reads(wanted.opening);
        }
        if let Command::Refresh = &request.command
            && let Some(opening) = self.opening.get(&Part::Views).copied()
        {
            self.credentials(opening);
            self.held(opening);
            if let Some(ant) = self.settings.clone() {
                self.settings = None;
                self.settings(opening, ant, true);
            }
        }
        if let Command::RefreshPart(part) = &request.command
            && let Some(opening) = self.opening.get(part).copied()
        {
            match part {
                Part::Boards => work::boards(self, opening),
                Part::Views => work::milestones(self, opening),
                _ => {}
            }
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
            if let Some(update) = self.expire_presence() {
                return update;
            }
            let updates = self.approvals.expire(Utc::now());
            self.approval_updates(updates);
            if !self.approval_jobs.is_empty()
                && let Some(Some(job)) = self.approval_jobs.next().now_or_never()
            {
                self.approval_job(job);
            }
            self.poll();
            if let Some(update) = self.ready.pop_front() {
                return update;
            }
            let wait = self.approvals.next_expiry(Utc::now()).unwrap_or(POLL);
            if self.events.is_none()
                && self.connecting.is_none()
                && self.retry.is_none_or(|retry| retry <= Instant::now())
            {
                self.begin_connect();
            }
            if let Some(pending) = &mut self.event {
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    job = self.approval_jobs.next(), if !self.approval_jobs.is_empty() => if let Some(job) = job { self.approval_job(job); },
                    (event, cursor, error) = pending => {
                        self.event = None;
                        if let Some(cursor) = cursor { self.cursor = Some(cursor); }
                        if let Some(error) = error { self.ready.push_back(Update::Read { part: Part::Feed, opening: self.opening(&Part::Feed), value: Read::Value(HostEvent::Log(format!("opening chat event: {error:#}"))) }); }
                        if let Some(update) = self.event(event) { return update; }
                    }
                    update = self.jobs.next(), if !self.jobs.is_empty() => if let Some(update) = update { return self.completed(update); },
                }
            } else if let Some(pending) = &mut self.connecting {
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    job = self.approval_jobs.next(), if !self.approval_jobs.is_empty() => if let Some(job) = job { self.approval_job(job); },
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
                    update = self.jobs.next(), if !self.jobs.is_empty() => if let Some(update) = update { return self.completed(update); },
                }
            } else if let Some(events) = &mut self.events {
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    job = self.approval_jobs.next(), if !self.approval_jobs.is_empty() => if let Some(job) = job { self.approval_job(job); },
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
                    update = self.jobs.next(), if !self.jobs.is_empty() => if let Some(update) = update { return self.completed(update); },
                }
            } else {
                let wait = self.retry.map_or(RETRY, |retry| retry.saturating_duration_since(Instant::now()));
                tokio::select! {
                    job = self.approval_jobs.next(), if !self.approval_jobs.is_empty() => if let Some(job) = job { self.approval_job(job); },
                    _ = tokio::time::sleep(wait) => {}
                    update = self.jobs.next(), if !self.jobs.is_empty() => if let Some(update) = update { return self.completed(update); },
                }
            }
        }
    }
}

impl HttpHost {
    fn completed(&mut self, update: Update) -> Update {
        work::completed(self, &update);
        if let Update::Read { part, opening, value: Read::Value(HostEvent::Viewed(event)) } = &update
            && let ants_tui::watched::ViewEvent::Acted(ants_tui::acts::Acted::About(thread, _)) = event.as_ref()
            && self.open.as_ref() != Some(thread)
        {
            return Update::Unanswered { part: part.clone(), opening: *opening };
        }
        if let Update::Read { part, opening, value: Read::Value(HostEvent::Viewed(event)) } = &update
            && let ants_tui::watched::ViewEvent::Image(handle, _) = event.as_ref()
            && !self.asked_images.contains(handle)
        {
            return Update::Unanswered { part: part.clone(), opening: *opening };
        }
        if let Update::Read { part, opening, value: Read::Value(HostEvent::Viewed(event)) } = &update
            && let ants_tui::watched::ViewEvent::HeldBatch(updates, held) = event.as_ref()
        {
            return self.held_completed(part.clone(), *opening, updates, held);
        }
        if let Update::Outcome { detail: Some(Read::Value(HostEvent::Viewed(event))), .. } = &update {
            match event.as_ref() {
                ants_tui::watched::ViewEvent::Acted(ants_tui::acts::Acted::Changed(thread, ..)) => {
                    if self.open.as_ref() == Some(thread)
                        && let Some(opening) = self.opening.get(&Part::Views).copied()
                    {
                        self.about(opening, thread.clone());
                    }
                }
                ants_tui::watched::ViewEvent::Settings(ants_tui::settings::Event::Sent(
                    ant,
                    ants_tui::settings::Sent::Applied(_),
                )) => {
                    if let Some(opening) = self.opening.get(&Part::Views).copied() {
                        self.settings(opening, ant.clone(), true);
                    }
                }
                ants_tui::watched::ViewEvent::Held(ants_tui::held::Event::Done(answer, result)) => {
                    self.held = Some(Instant::now());
                    if result.is_ok()
                        && answer.answer == ants_proto::ActAnswer::Confirm
                        && let ants_tui::held::Item::Decision(decision) = &answer.held
                    {
                        let updates = self.approvals.confirmed(decision.request.clone(), decision.act.clone());
                        self.approval_updates(updates);
                    }
                }
                _ => {}
            }
        }
        if let Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } = &update
            && let ants_tui::watched::ViewEvent::Credentials(ants_tui::credentials::Event::Heard(Ok(asked))) =
                event.as_ref()
        {
            for item in asked {
                if let ants_tui::credentials::Asked::Device(item, at) = item {
                    self.registrations.entry(item.id.clone()).or_insert(*at);
                }
            }
            self.registrations.retain(|id, _| {
                asked
                    .iter()
                    .any(|asked| matches!(asked, ants_tui::credentials::Asked::Device(item, _) if &item.id == id))
            });
        }
        update
    }

    fn held_completed(
        &mut self,
        part: Part,
        opening: Opening,
        updates: &[ants_tui::tools::Update],
        held: &Result<Vec<ants_proto::AdminOrder>, String>,
    ) -> Update {
        self.held_in_flight = false;
        let before = if held.is_ok() { std::mem::take(&mut self.held_decisions) } else { HashMap::new() };
        if held.is_ok() {
            for update in updates {
                if let ants_tui::tools::Update::Held(request, acts) = update
                    && !acts.is_empty()
                {
                    self.held_decisions.insert((request.ant.clone(), request.id), request.clone());
                }
            }
        }
        for update in updates {
            let updates = match update {
                ants_tui::tools::Update::Pending(request) => {
                    self.approvals.request(request.clone(), &self.human, Utc::now())
                }
                ants_tui::tools::Update::Held(request, acts) if !acts.is_empty() => {
                    let mut updates = self.approvals.held(request.clone(), acts.clone(), &self.human, Utc::now());
                    let key = (request.ant.clone(), request.id);
                    if !before.contains_key(&key)
                        && !updates.iter().any(|update| matches!(update, ants_tui::tools::Update::Held(..)))
                    {
                        updates.extend(self.approvals.offered(&key));
                    }
                    updates
                }
                _ => vec![update.clone()],
            };
            self.approval_updates(updates);
        }
        self.check_consents();
        let held = viewed(part, opening, ants_tui::watched::ViewEvent::Held(ants_tui::held::Event::Read(held.clone())));
        if let Some(update) = self.ready.pop_front() {
            self.ready.push_back(held);
            return update;
        }
        held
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

fn failed_command(id: Uuid, error: anyhow::Error, job: Option<JobContext>, action: Option<&Action>) -> Update {
    let text = format!("{error:#}");
    let detail = if let Some(action) = action {
        action_failure(action, error)
    } else {
        job.map(|(text, quoting, answered)| {
            Read::Value(HostEvent::Finished(exec::Finished::Requested(
                id,
                Box::new(exec::Outcome { result: Err(error), text, quoting, answered }),
            )))
        })
    };
    Update::Outcome { id, result: Err(text), detail }
}

fn action_failure(action: &Action, error: anyhow::Error) -> Option<Read> {
    use ants_tui::{catchup, credentials, held, settings, watched::ViewEvent};
    let text = format!("{error:#}");
    let event = match action {
        Action::Decide(..) | Action::AllowAll(_) => HostEvent::Feed(Box::new(live::Event::Decided(Err(error)))),
        Action::Answer(answer) => {
            HostEvent::Viewed(Box::new(ViewEvent::Held(held::Event::Done(Box::new(answer.clone()), Err(text)))))
        }
        Action::Credentials(order) => {
            HostEvent::Viewed(Box::new(ViewEvent::Credentials(credentials::Event::Done(order.clone(), Err(text)))))
        }
        Action::Settings(settings::Ask::Set(ant, _, _)) => HostEvent::Viewed(Box::new(ViewEvent::Settings(
            settings::Event::Sent(ant.clone(), settings::Sent::Failed(text)),
        ))),
        Action::Settings(settings::Ask::Read(ant)) => {
            HostEvent::Viewed(Box::new(ViewEvent::Settings(settings::Event::Read(ant.clone(), Err(text)))))
        }
        Action::Summarise(ask) => HostEvent::Viewed(Box::new(ViewEvent::Summarised(catchup::Summarised {
            ask: ask.clone(),
            result: Err(error),
            warnings: Vec::new(),
        }))),
        Action::Search(_) => HostEvent::Viewed(Box::new(ViewEvent::Found(Err(error)))),
        Action::Change(thread, change, _) => HostEvent::Viewed(Box::new(ViewEvent::Acted(
            ants_tui::acts::Acted::Changed(thread.clone(), change.clone(), Err(error)),
        ))),
        Action::CancelSubtree(prompts) => {
            let failed = prompts
                .iter()
                .map(|(ant, thread)| (ant.clone(), thread.clone(), Err(anyhow::anyhow!("{text}"))))
                .collect();
            HostEvent::Viewed(Box::new(ViewEvent::Tree(ants_tui::tree::Event::Cancelled(failed))))
        }
        Action::Open(_)
        | Action::MarkRead(_)
        | Action::MarkUnread(_, _)
        | Action::MarkChannel(_, _)
        | Action::Reactions(_)
        | Action::Copy(_)
        | Action::Suspend
        | Action::Refresh
        | Action::Run(_, _)
        | Action::Switch(_)
        | Action::Edit(_)
        | Action::Page(_)
        | Action::React(_, _, _)
        | Action::KeepTools(_)
        | Action::KeepChannelTab(_, _)
        | Action::KeepFolds(_)
        | Action::Quit => return None,
    };
    Some(Read::Value(event))
}

async fn get<T: DeserializeOwned>(api: &HttpApi, base: &str, tail: &str) -> Result<T> {
    serde_json::from_value(crate::remote::call(api, request("GET", path(base, tail), None::<()>, None)?).await?)
        .context("invalid chat read")
}

async fn page_items<T: DeserializeOwned>(api: &HttpApi, base: &str, tail: &str) -> Result<Vec<T>> {
    let mut items = Vec::new();
    let mut cursor: Option<String> = None;
    let mut seen = HashSet::new();
    loop {
        let suffix = cursor.as_ref().map_or_else(String::new, |cursor| {
            let separator = if tail.contains('?') { '&' } else { '?' };
            format!("{separator}cursor={}", ants_proto::api::encode_query(cursor))
        });
        let page: ants_proto::api::Page<T> = get(api, base, &format!("{tail}{suffix}")).await?;
        items.extend(page.items);
        let Some(next) = page.next_cursor else { break };
        anyhow::ensure!(seen.insert(next.clone()), "{tail} repeated a cursor");
        cursor = Some(next);
    }
    Ok(items)
}

async fn humans(api: &HttpApi, base: &str) -> Result<ants_proto::Humans> {
    let entries = page_items::<ants_proto::HumanEntry>(api, base, "humans?limit=1000").await?;
    let mut known = ants_proto::Humans::default();
    for entry in entries {
        let key = entry.human.to_string();
        known.add(&key, entry)?;
    }
    Ok(known)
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
    forge: Option<String>,
    (id, job, text): (Uuid, exec::Job, String),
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
        job @ (exec::Job::Notify(_)
        | exec::Job::Colony(_)
        | exec::Job::Schedules(_)
        | exec::Job::Assistant(_)
        | exec::Job::DeadReplay(_)
        | exec::Job::DeadDrop(_)
        | exec::Job::Pull(_)
        | exec::Job::Queue(_)) => {
            done = remaining_job(&api, &base, &human, device.as_ref(), forge.as_deref(), id, job).await?;
        }
        job @ (exec::Job::Task(_) | exec::Job::Board(_) | exec::Job::Milestone(_) | exec::Job::Trail(_)) => {
            done = work::command(&api, &base, &human, id, job).await?;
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
        job @ (exec::Job::Answer { .. } | exec::Job::Done { .. } | exec::Job::Forward { .. }) => {
            thread_job(&api, &base, &human, device.as_ref(), job, (id, files), &mut done).await?;
        }
        job @ (exec::Job::Open(_) | exec::Job::Save(_, _)) => {
            attachment_job(&api, &base, device.as_ref(), job, &mut done).await?;
        }
        job @ (exec::Job::Channel { .. } | exec::Job::ManageChannel { .. } | exec::Job::ChannelNotify { .. }) => {
            channel_job(&api, &base, &human, id, job, &mut done).await?;
        }
        job @ (exec::Job::Team { .. } | exec::Job::TeamCreate(_) | exec::Job::TeamDelete { .. }) => {
            team_job(&api, &base, &human, id, job, &mut done).await?;
        }
        job @ (exec::Job::Restart { .. }
        | exec::Job::Pause { .. }
        | exec::Job::Add(_)
        | exec::Job::Clone(_)
        | exec::Job::Move(_)
        | exec::Job::Retire { .. }) => {
            ant_job(&api, &base, device.as_ref(), job, &mut done).await?;
        }
        job @ exec::Job::Withdraw { .. } => {
            withdraw_job(&api, &base, &human, device.as_ref(), job, &mut done).await?;
        }
        job => anyhow::bail!("{}", unsupported_job(&job)),
    }

    let mut refresh = Vec::new();
    if done.channel.is_some() || done.teams {
        refresh.push(Part::Views);
    }
    if done.boards {
        refresh.push(Part::Boards);
    }
    let detail = Some(Read::Value(HostEvent::Finished(exec::Finished::Requested(
        id,
        Box::new(exec::Outcome { result: Ok(done), text, quoting, answered }),
    ))));
    Ok(Update::Outcome { id, result: Ok(outcome(Vec::new(), refresh)), detail })
}

async fn remaining_job(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: Option<&crate::remote::Device>,
    forge: Option<&str>,
    id: Uuid,
    job: exec::Job,
) -> Result<exec::Done> {
    let mut done = exec::Done::default();
    match job {
        exec::Job::Notify(job) => done = notify_job(api, base, human, job).await?,
        exec::Job::Colony(command) => {
            done.line = colony_job(api, base, command).await?;
        }
        exec::Job::Schedules(machine) => {
            let Some(machine) = machine else {
                anyhow::bail!(
                    "reading schedules on this machine belongs to ants-node; use /schedules --machine MACHINE to read them remotely"
                );
            };
            let device = device.context("reading a machine's schedules needs admin credentials")?;
            let ant = page_items::<ants_proto::ColonyEntry>(api, base, "ants?limit=1000")
                .await?
                .into_iter()
                .find(|entry| entry.machine == machine.as_str())
                .context(format!("no ant is known on {machine} to carry the schedule order"))?
                .ant;
            let outcome =
                ant_admin(api, base, device, &ant, ants_proto::AdminOp::ReadSchedules, Duration::from_secs(10)).await?;
            let schedules: ants_proto::Schedules =
                serde_json::from_value(outcome.result.context("the daemon returned no schedules")?)?;
            done.line = format!("{} schedules on {machine}", schedules.schedules.len());
            done.page = Some(serde_json::to_string_pretty(&schedules)?);
        }
        exec::Job::Assistant(command) => {
            let device = device.context("assistant changes need device credentials")?;
            let args = assistant_args(command)?;
            if matches!(args.first().map(String::as_str), Some("set" | "clear")) {
                let line = crate::remaining::assistant_text(api, base, human, device, &args).await?;
                done = ants_tui::assistant::said(vec![line], "ants assistant");
            } else {
                let value = crate::remaining::assistant_value(api, base, human, device, &args).await?;
                done = assistant_done(human, &args, value)?;
            }
        }
        job @ (exec::Job::DeadReplay(_) | exec::Job::DeadDrop(_)) => {
            let (seq, op) = match job {
                exec::Job::DeadReplay(seq) => (seq, "replay"),
                exec::Job::DeadDrop(seq) => (seq, "drop"),
                _ => unreachable!(),
            };
            let value = crate::remote::call(
                api,
                request("POST", path(base, &format!("dead/{seq}/{op}")), None::<()>, Some(&id.to_string()))?,
            )
            .await?;
            done.line = format!("dead letter {seq} {op}: {}", value);
            done.dead = Some(seq);
        }
        job @ (exec::Job::Pull(_) | exec::Job::Queue(_)) => {
            let origin = forge.context("the colony has no forge: `forge` in the config file names one")?;
            let device = device.context("the CLI has no credentials to sign in to the forge with")?;
            done = match job {
                exec::Job::Pull(text) => super::forge::pull(origin, device, &text).await?,
                exec::Job::Queue(text) => super::forge::queue(origin, device, &text).await?,
                _ => unreachable!(),
            };
        }
        _ => anyhow::bail!("this is not a remaining chat job"),
    }
    Ok(done)
}

async fn notify_job(api: &HttpApi, base: &str, human: &UserId, job: ants_tui::notify::Job) -> Result<exec::Done> {
    let tail = path(base, &format!("notifications/{human}"));
    if job == ants_tui::notify::Job::Status {
        let prefs = get::<ants_proto::NotifyPrefs>(api, base, &format!("notifications/{human}")).await?;
        return Ok(ants_tui::notify::shown(&prefs));
    }
    for attempt in 0..3 {
        let (mut prefs, revision): (ants_proto::NotifyPrefs, _) = crate::remote::revision_read(api, &tail).await?;
        prefs.snoozed_until = match job {
            ants_tui::notify::Job::Snooze(hold) => Some(Utc::now() + chrono::TimeDelta::from_std(hold)?),
            _ => None,
        };
        match crate::remote::revision_write(api, &tail, &prefs, revision).await {
            Ok(_) => {
                let line =
                    if prefs.snoozed_until.is_some() { "notifications snoozed" } else { "notifications resumed" };
                return Ok(exec::Done { line: line.into(), ..Default::default() });
            }
            Err(error)
                if attempt < 2
                    && error
                        .downcast_ref::<ApiError>()
                        .is_some_and(|e| e.http_answer().is_some_and(|a| a.status == 409)) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        }
    }
    anyhow::bail!("notification settings changed repeatedly; try again")
}

async fn colony_job(
    api: &HttpApi,
    base: &str,
    command: Option<ants_tui::cmd::colony::ColonyCommand>,
) -> Result<String> {
    let tail = path(base, "settings");
    if let Some(ants_tui::cmd::colony::ColonyCommand::Set { trails, navigator, json }) = command {
        let (mut settings, revision): (ants_proto::ColonySettings, _) =
            crate::remote::revision_read(api, &tail).await?;
        anyhow::ensure!(trails.is_some() || navigator.is_some(), "nothing to change");
        if let Some(trails) = trails {
            settings.trails = trails;
        }
        if let Some(navigator) = navigator {
            settings.navigator = navigator.0;
        }
        let value = crate::remote::revision_write(api, &tail, &settings, revision).await?;
        if json {
            Ok(serde_json::to_string(&value)?)
        } else {
            Ok(format!("colony settings: {}", serde_json::to_string(&value)?))
        }
    } else {
        let settings = get::<ants_proto::ColonySettings>(api, base, "settings").await?;
        Ok(serde_json::to_string(&settings)?)
    }
}

fn assistant_args(command: ants_tui::cmd::assistant::AssistantCommand) -> Result<Vec<String>> {
    use ants_tui::cmd::assistant::{AssistantCommand, SealCommand};
    let mut args = Vec::new();
    match command {
        AssistantCommand::Show { human, json } => {
            args.push("show".into());
            args.extend(human.map(|human| human.to_string()));
            if json {
                args.push("--json".into());
            }
        }
        AssistantCommand::Set { ant } => args.extend(["set".into(), ant.to_string()]),
        AssistantCommand::Clear => args.push("clear".into()),
        AssistantCommand::Allow { rules, remove, clear, json } => {
            args.push("allow".into());
            if remove {
                args.push("--remove".into());
            }
            if clear {
                args.push("--clear".into());
            }
            if json {
                args.push("--json".into());
            }
            args.extend(rules);
        }
        AssistantCommand::Seal(SealCommand::On { key }) => {
            args.extend(["seal".into(), "on".into()]);
            if let Some(key) = key {
                args.extend(["--key".into(), key.to_string()]);
            }
        }
        AssistantCommand::Seal(SealCommand::Off) => args.extend(["seal".into(), "off".into()]),
        AssistantCommand::Confirm { act, deny, json } => {
            args.push("confirm".into());
            args.extend(act);
            if deny {
                args.push("--deny".into());
            }
            if json {
                args.push("--json".into());
            }
        }
        _ => anyhow::bail!("this assistant operation is local/operator-owned; use ants-node"),
    };
    Ok(args)
}

fn assistant_done(human: &UserId, args: &[String], value: serde_json::Value) -> Result<exec::Done> {
    use serde_json::{Value, json};
    let op = args.first().map_or("show", String::as_str);
    let json_requested = args.iter().any(|arg| arg == "--json");
    let field = |name: &str| value.get(name).and_then(Value::as_str).unwrap_or_default().to_owned();
    let mut lines = Vec::new();
    match op {
        "show" => {
            if json_requested {
                let mut safe = value.clone();
                if let Some(object) = safe.as_object_mut() {
                    object.remove("grant");
                }
                lines.push(serde_json::to_string(&safe)?);
            } else if let Some(refused) = value.get("refused").and_then(Value::as_str) {
                lines.push(format!("{} has no assistant: its grant is not honoured ({refused})", field("human")));
            } else if let Some(assistant) = value.get("assistant").and_then(Value::as_str) {
                lines.push(format!("{} has assistant {assistant}", field("human")));
            } else {
                lines.push(format!("{} has no assistant", field("human")));
            }
        }
        "set" | "clear" => {
            if let Some(assistant) = value.get("assistant").and_then(Value::as_str) {
                lines.push(format!("{human} has assistant {assistant}"));
            } else {
                lines.push(format!("{human} has no assistant"));
            }
        }
        "allow" => {
            let assistant = field("assistant");
            let rules = value.get("rules").and_then(Value::as_array).cloned().unwrap_or_default();
            if json_requested {
                let stored = !rules.is_empty();
                lines.push(serde_json::to_string(&json!({
                    "human": human, "assistant": stored.then_some(assistant), "stand": stored, "rules": rules
                }))?);
            } else if rules.is_empty() {
                lines.push(format!("{human} has no pre-allow rules"));
            } else {
                lines.push(format!("decisions of {assistant} for {human} take effect unconfirmed on:"));
                lines.extend(rules.iter().filter_map(Value::as_str).map(|rule| format!("  {rule}")));
            }
        }
        "confirm" if args.len() == 1 || (args.len() == 2 && json_requested) => {
            let held: ants_proto::api::AssistantHeld = serde_json::from_value(value)?;
            for order in held.orders {
                let act =
                    ants_proto::Act::Order { machine: order.machine.clone(), ant: order.ant.clone(), id: order.id };
                lines.push(format!("{}: {} ({})", act.qualified(), order.admin, order.op.describe()));
            }
            for decision in held.decisions {
                lines.push(format!("{}: {}", decision.act.qualified(), decision.assistant));
            }
            if lines.is_empty() {
                lines.push("nothing waits for confirmation".into());
            }
        }
        "confirm" => {
            lines.push(if args.iter().any(|arg| arg == "--deny") { "denied".into() } else { "confirmed".into() });
        }
        "seal" => lines.push("assistant sealing changed".into()),
        _ => anyhow::bail!("this assistant operation is local/operator-owned; use ants-node"),
    }
    Ok(ants_tui::assistant::said(lines, "ants assistant"))
}

async fn thread_job(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: Option<&crate::remote::Device>,
    job: exec::Job,
    (id, files): (Uuid, Vec<ants_tui::attachments::File>),
    done: &mut exec::Done,
) -> Result<()> {
    match job {
        exec::Job::Answer { thread, question, picks } => {
            let entries = thread_entries(api, base, device, &thread).await?;
            ants_tui::work::entries::waiting(&entries, human, &thread, question)?;
            let stored =
                crate::remote::client(api, base, human).http_message(&question).await?.context("question not found")?;
            let ants_proto::api::Message::Envelope(question) = stored else { anyhow::bail!("not a question message") };
            let answer = ants_proto::Envelope::answering(&question, human.clone(), picks)?;
            crate::remote::client(api, base, human)
                .http_write_message(ants_proto::api::WritableMessage::Envelope(Box::new(answer.clone())), &answer.id)
                .await?;
            done.line = "answered".into();
        }
        exec::Job::Done { thread, done: set } => {
            let tail = path(base, &format!("thread-states/{human}/done?thread={thread}"));
            if set {
                let seq = latest(api, base, &thread).await?;
                let state = ants_proto::ThreadDone::new(thread, human.clone(), ants_proto::LogSeq::of_stream(seq));
                crate::remote::call(api, request("PUT", tail, Some(state), Some(&id.to_string()))?).await?;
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
                let device = device.context("device credentials are needed to forward attachments")?;
                for listed in &entry.attachments {
                    ants_tui::attach::available(listed)?;
                    let (attachment, bytes) =
                        crate::remote::attachment_value(api, base, device, &listed.handle).await?;
                    let attachment = ants_tui::attachments::reference(&attachment.name, &attachment.mime, &bytes)?;
                    files.push(ants_tui::attachments::File { attachment, bytes });
                }
            }
            let mut e = ants_client::sending::ask_envelope(human, true, None, to, source.text(&note));
            e.team = team;
            let value = send_envelope(api, base, device, e, files).await?;
            done.open = value.get("thread_id").and_then(serde_json::Value::as_str).and_then(|s| s.parse().ok());
            done.line = "forwarded".into();
        }
        _ => unreachable!(),
    }
    Ok(())
}

async fn channel_job(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    job: exec::Job,
    done: &mut exec::Done,
) -> Result<()> {
    match job {
        exec::Job::Channel { channel, change } => {
            let changed = change_channel(api, base, id, &channel, &change, false).await?;
            done.channel = Some(channel.clone());
            done.line = channel_changed_line(&channel, &change, &changed.entry, &changed.added, &changed.removed);
            done.warnings = changed.warnings;
        }
        exec::Job::ManageChannel { channel, manage } => {
            done.channel = Some(channel.clone());
            match manage {
                ants_tui::channel::Manage::Create(change) => {
                    let changed = change_channel(api, base, id, &channel, &change, true).await?;
                    done.line = format!("created {}", channel_description(&changed.entry));
                    done.warnings = changed.warnings;
                }
                ants_tui::channel::Manage::Change(change) => {
                    let changed = change_channel(api, base, id, &channel, &change, false).await?;
                    done.line = channel_description(&changed.entry);
                    done.warnings = changed.warnings;
                }
                ants_tui::channel::Manage::Delete => {
                    let tail = path(base, &format!("channels/{channel}"));
                    crate::remote::call(api, request("DELETE", tail, None::<()>, Some(&id.to_string()))?).await?;
                    done.line = format!("deleted #{channel}; the posts to #{channel} stay in the stream");
                }
            }
        }
        exec::Job::ChannelNotify { channel, level } => {
            let tail = path(base, &format!("notifications/{human}"));
            let mut stored = false;
            for attempt in 0..3 {
                let (mut prefs, rev): (ants_proto::NotifyPrefs, _) = crate::remote::revision_read(api, &tail).await?;
                prefs.set_channel(&channel, level);
                let key = if attempt == 0 { id } else { Uuid::now_v7() };
                let mut req = request("PUT", tail.clone(), Some(&prefs), Some(&key.to_string()))?;
                if let Some(rev) = rev {
                    req = req.header("If-Match", rev);
                }
                match crate::remote::call(api, req).await {
                    Ok(_) => {
                        stored = true;
                        break;
                    }
                    Err(error)
                        if error
                            .downcast_ref::<ApiError>()
                            .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            }
            anyhow::ensure!(stored, "channel notify preferences changed repeatedly; try again");
            done.line = format!("#{channel}: {}", level.describe());
        }
        _ => unreachable!(),
    }
    Ok(())
}

async fn team_job(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    job: exec::Job,
    done: &mut exec::Done,
) -> Result<()> {
    match job {
        exec::Job::Team { team, change } => {
            let mut ops = Vec::new();
            for member in &change.add {
                ops.push(ants_proto::TeamOp::AddMember { member: member.clone() });
            }
            if let Some(lead) = &change.lead {
                ops.push(
                    lead.as_ref()
                        .map_or(ants_proto::TeamOp::ClearLead, |ant| ants_proto::TeamOp::SetLead { ant: ant.clone() }),
                );
            }
            if let Some(owner) = &change.owner {
                ops.push(owner.as_ref().map_or(ants_proto::TeamOp::ClearOwner, |owner| ants_proto::TeamOp::SetOwner {
                    owner: owner.clone(),
                }));
            }
            if let Some(description) = &change.description {
                ops.push(description.as_ref().map_or(ants_proto::TeamOp::ClearDescription, |description| {
                    ants_proto::TeamOp::SetDescription { description: description.clone() }
                }));
            }
            for member in &change.remove {
                ops.push(ants_proto::TeamOp::RemoveMember { member: member.clone() });
            }
            let changed = team_write(api, base, human, id, &team, ops).await?;
            done.line = changed.join("; ");
            done.teams = true;
        }
        exec::Job::TeamCreate(create) => {
            let mut ops = vec![ants_proto::TeamOp::CreateTeam {
                team: create.team.clone(),
                lead: create.lead.clone(),
                description: create.description.clone(),
                owner: create.owner.clone(),
            }];
            for member in &create.members {
                if Some(member) != create.lead.as_ref() {
                    ops.push(ants_proto::TeamOp::AddMember { member: member.clone() });
                }
            }
            let changed = team_write(api, base, human, id, &create.team, ops).await?;
            done.line = changed.join("; ");
            done.teams = true;
        }
        exec::Job::TeamDelete { team } => {
            let changed =
                team_write(api, base, human, id, &team, vec![ants_proto::TeamOp::DeleteTeam { team: team.clone() }])
                    .await?;
            done.line = changed.join("; ");
            done.teams = true;
        }
        _ => unreachable!(),
    }
    Ok(())
}

async fn ant_job(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    job: exec::Job,
    done: &mut exec::Done,
) -> Result<()> {
    match job {
        exec::Job::Restart { ant, now } => {
            done.line = ant_order(api, base, device, &ant, ants_proto::AdminOp::Restart { now }).await?;
        }
        exec::Job::Pause { ant, paused } => {
            done.line = ant_order(
                api,
                base,
                device,
                &ant,
                if paused { ants_proto::AdminOp::Pause } else { ants_proto::AdminOp::Resume },
            )
            .await?;
        }
        exec::Job::Add(add) => {
            let device = device.context("an ant add needs admin credentials")?;
            done.line = signed_order(
                api,
                base,
                device,
                add.machine,
                &add.name,
                ants_proto::AdminOp::Add { settings: add.settings, assistant_of: None },
                add.wait,
            )
            .await?;
        }
        exec::Job::Clone(clone) => {
            let device = device.context("an ant clone needs admin credentials")?;
            let machine = match clone.machine {
                Some(machine) => machine,
                None => ant_machine(api, base, &clone.src).await?,
            };
            done.line = signed_order(
                api,
                base,
                device,
                machine,
                &clone.src,
                ants_proto::AdminOp::Clone { new: clone.new, settings: clone.settings },
                clone.wait,
            )
            .await?;
        }
        exec::Job::Move(order) => {
            let operation = ants_proto::AdminOp::Move {
                to: order.to.clone(),
                settings: order.settings,
                check: order.check,
                ignore_missing: order.ignore_missing,
            };
            let device = device.context("an ant move needs admin credentials")?;
            let machine = match order.machine {
                Some(machine) => machine,
                None => ant_machine(api, base, &order.ant).await?,
            };
            if let Some(existing) =
                crate::remote::active_move(api, base, &order.ant, &device.human, &machine, &operation).await?
            {
                let outcome = crate::remote::repeat_move(api, base, &order.ant, &existing.id).await?;
                let outcome = crate::remote::move_wait(
                    api,
                    base,
                    &order.ant,
                    &existing.id,
                    (&machine, &order.to),
                    outcome,
                    order.wait,
                )
                .await?;
                done.line = move_told(api, base, &order.ant, &machine, &order.to, order.check, outcome).await?;
            } else {
                anyhow::ensure!(machine != order.to, "{} is on {} already", order.ant, order.to);
                done.line = signed_order(api, base, device, machine, &order.ant, operation, order.wait).await?;
            }
        }
        exec::Job::Retire { ant } => {
            done.line = ant_order(api, base, device, &ant, ants_proto::AdminOp::Retire).await?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

async fn withdraw_job(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: Option<&crate::remote::Device>,
    job: exec::Job,
    done: &mut exec::Done,
) -> Result<()> {
    let exec::Job::Withdraw { ants, message, edit } = job else { unreachable!() };
    let (mut lines, mut warnings) = (Vec::new(), Vec::new());
    let stored = crate::remote::client(api, base, human)
        .http_message(&message)
        .await
        .with_context(|| format!("reading message {message} to withdraw"))?
        .context("message not found")?;
    let thread = match stored {
        ants_proto::api::Message::Envelope(message) => message.thread_id,
        ants_proto::api::Message::Channel(message) => message.thread_id,
        ants_proto::api::Message::Notes(message) => message.thread_id,
        _ => anyhow::bail!("message has no thread"),
    };
    for ant in &ants {
        let op = ants_proto::CancelRequest::new(ant.clone(), thread.clone(), human.clone()).withdrawing(message);
        let result =
            crate::remote::call(api, request("POST", path(base, "queue"), Some(&op), Some(&op.id.to_string()))?)
                .await
                .with_context(|| format!("withdrawing message {message} from {ant}"));
        match result {
            Ok(value) if value["cancelled"] == true => lines.push(format!("withdrawn from {ant}")),
            Ok(value) if ants.len() == 1 => anyhow::bail!("{ant}: message was not withdrawn: {value}"),
            Ok(value) => warnings.push(format!("{ant}: message was not withdrawn: {value}")),
            Err(error) if ants.len() == 1 => return Err(error),
            Err(error) => warnings.push(format!("{ant}: {error:#}")),
        }
    }
    anyhow::ensure!(!lines.is_empty(), "{}", warnings.join("; "));
    done.withdrew = Some(message);
    if let Some(edit) = edit {
        let mut files = Vec::new();
        for listed in &edit.files {
            let fetched = async {
                ants_tui::attach::available(listed)?;
                let (attachment, bytes) = crate::remote::attachment_value(
                    api,
                    base,
                    device.context("opening a withdrawn attachment needs device credentials")?,
                    &listed.handle,
                )
                .await?;
                attachment_file(&attachment, &bytes)
            }
            .await;
            match fetched {
                Ok(path) => files.push(path),
                Err(error) => {
                    warnings.push(format!("{} not attached again: {error:#}", listed.attachment.name));
                }
            }
        }
        done.edit = Some((edit.text, files));
    }
    done.line = lines.join("; ");
    done.warnings = warnings;
    Ok(())
}

fn viewed(part: Part, opening: Opening, event: ants_tui::watched::ViewEvent) -> Update {
    Update::Read { part, opening, value: Read::Value(HostEvent::Viewed(Box::new(event))) }
}

fn channel_write(change: &ants_tui::channel::Change) -> ants_proto::ChannelWrite {
    ants_proto::ChannelWrite {
        channel: None,
        members: change.members.clone(),
        add: change.add.clone(),
        remove: change.remove.clone(),
        messenger: change.messenger.clone(),
        owner: change.owner.clone(),
        description: change.description.clone(),
    }
}

struct ChannelChanged {
    entry: ants_proto::ChannelEntry,
    added: Vec<UserId>,
    removed: Vec<UserId>,
    warnings: Vec<String>,
}

async fn change_channel(
    api: &HttpApi,
    base: &str,
    id: Uuid,
    channel: &ants_proto::ChannelId,
    change: &ants_tui::channel::Change,
    create: bool,
) -> Result<ChannelChanged> {
    let known = humans(api, base).await?;
    let removing = *change == ants_tui::channel::Change { remove: change.remove.clone(), ..Default::default() };
    let mut warnings = Vec::new();
    let teams = if removing {
        None
    } else {
        match get::<ants_proto::TeamDirectory>(api, base, "teams").await {
            Ok(teams) => Some(teams),
            Err(error)
                if matches!(
                    error.downcast_ref::<ApiError>(),
                    Some(ApiError::Problem(problem))
                        if matches!(problem.refusal.as_ref(), Some(ants_proto::api::Refusal::Team {
                            reason: ants_proto::TeamRefusal::NoDirectory
                        }))
                ) =>
            {
                None
            }
            Err(error) => {
                warnings.push(format!("not checking whether the users named are teams: {error:#}"));
                None
            }
        }
    };
    change.check(channel, &known, teams.as_ref())?;
    let mut write = channel_write(change);
    if create {
        write.channel = Some(channel.clone());
    }
    let tail = if create { path(base, "channels") } else { path(base, &format!("channels/{channel}")) };
    for attempt in 0..3 {
        let key = if attempt == 0 { id } else { Uuid::now_v7() };
        let mut req = request(if create { "POST" } else { "PUT" }, tail.clone(), Some(&write), Some(&key.to_string()))?;
        let mut prior = None;
        if !create {
            let (entry, rev) = crate::remote::revision_read::<ants_proto::ChannelEntry>(api, &tail).await?;
            prior = Some(entry);
            if let Some(rev) = rev {
                req = req.header("If-Match", rev);
            }
        }
        match crate::remote::call(api, req).await {
            Ok(value) => {
                let entry: ants_proto::ChannelEntry = serde_json::from_value(value)?;
                let (added, removed) = if let Some(mut prior) = prior {
                    change.apply(&mut prior)
                } else {
                    (change.add.clone(), Vec::new())
                };
                if !create {
                    for user in change.add.iter().filter(|user| !added.contains(user)) {
                        warnings.push(format!("{user} is already a member of #{channel}"));
                    }
                    for user in change.remove.iter().filter(|user| !removed.contains(user)) {
                        warnings.push(format!("{user} is no member of #{channel}"));
                    }
                }
                let named = change.members.iter().flatten().chain(&added);
                let named = named.chain(change.messenger.iter().flatten()).chain(change.owner.iter().flatten());
                let named: Vec<_> = named.filter(|user| !known.contains(user)).cloned().collect();
                warnings.extend(channel_unserved(api, base, &named).await);
                return Ok(ChannelChanged { entry, added, removed, warnings });
            }
            Err(error)
                if !create
                    && error
                        .downcast_ref::<ApiError>()
                        .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        }
    }
    anyhow::bail!("channel changed repeatedly; try again")
}

async fn channel_unserved(api: &HttpApi, base: &str, ants: &[UserId]) -> Vec<String> {
    let mut warnings = Vec::new();
    for ant in ants {
        let result = async {
            let entry = optional::<ants_proto::ColonyEntry>(api, base, &format!("ants/{ant}")).await?;
            let absent = if entry.is_none() {
                let colony = page_items::<ants_proto::ColonyEntry>(api, base, "ants?limit=1000").await?;
                if colony.is_empty() { ants_tui::colony::Absent::Empty } else { ants_tui::colony::Absent::Known }
            } else {
                ants_tui::colony::Absent::Known
            };
            Ok::<_, anyhow::Error>(ants_tui::colony::unserved(ant, entry.as_ref(), absent, Utc::now()))
        };
        if let Ok(Ok(Some(warning))) = tokio::time::timeout(Duration::from_secs(3), result).await {
            warnings.push(warning);
        }
    }
    warnings
}

fn channel_description(entry: &ants_proto::ChannelEntry) -> String {
    let members = if entry.members.is_empty() {
        "-".into()
    } else {
        entry.members.iter().map(UserId::as_str).collect::<Vec<_>>().join(",")
    };
    let messenger =
        entry.messenger.as_ref().map_or_else(|| format!("{} (default)", UserId::messenger()), ToString::to_string);
    let owner = entry.owner.as_ref().map_or_else(String::new, |owner| format!("; owner {owner}"));
    let description =
        entry.description.as_ref().map_or_else(String::new, |description| format!("\ndescription: {description}"));
    format!("#{}: members {members}; messenger {messenger}{owner}{description}", entry.channel)
}

fn channel_changed_line(
    channel: &ants_proto::ChannelId,
    change: &ants_tui::channel::Change,
    entry: &ants_proto::ChannelEntry,
    added: &[UserId],
    removed: &[UserId],
) -> String {
    let names = |users: &[UserId]| users.iter().map(UserId::as_str).collect::<Vec<_>>().join(", ");
    let mut parts = Vec::new();
    if let Some(members) = &change.members {
        parts.push(format!("members now {}", names(members)));
    }
    if !added.is_empty() {
        parts.push(format!("added {}", names(added)));
    }
    if !removed.is_empty() {
        parts.push(format!("removed {}", names(removed)));
    }
    match &change.messenger {
        Some(Some(messenger)) => parts.push(format!("messenger now {messenger}")),
        Some(None) => parts.push("messenger back to the default".into()),
        None => {}
    }
    match &change.owner {
        Some(Some(owner)) => parts.push(format!("owner now {owner}")),
        Some(None) => parts.push("no owner".into()),
        None => {}
    }
    match (&change.description, &entry.description) {
        (Some(_), Some(_)) => parts.push("description changed".into()),
        (Some(_), None) => parts.push("no description".into()),
        (None, _) => {}
    }
    if parts.is_empty() {
        format!("nothing changed in #{channel}")
    } else {
        format!("#{channel}: {}", parts.join(", "))
    }
}

async fn team_write(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    team: &UserId,
    ops: Vec<ants_proto::TeamOp>,
) -> Result<Vec<String>> {
    let tail = path(base, "teams");
    for attempt in 0..3 {
        let (directory, rev): (ants_proto::TeamDirectory, _) = crate::remote::revision_read(api, &tail).await?;
        let last = rev.and_then(|rev| rev.trim_matches('"').parse().ok()).context("team directory has no revision")?;
        let parent = if let [ants_proto::TeamOp::DeleteTeam { team: deleted }] = ops.as_slice() {
            directory.holder(deleted).map_or_else(|| team.clone(), |entry| entry.team.clone())
        } else {
            team.clone()
        };
        let mut req = ants_proto::TeamAdminRequest::new(human.clone(), parent, ops.clone(), last);
        req.id = if attempt == 0 { id } else { Uuid::now_v7() };
        let value =
            match crate::remote::call(api, request("POST", tail.clone(), Some(&req), Some(&req.id.to_string()))?).await
            {
                Ok(value) => value,
                Err(error)
                    if error.downcast_ref::<ApiError>().is_some_and(|error| {
                        error.http_answer().is_some_and(|answer| {
                            answer.status == 409
                                && !answer.problem().ok().flatten().is_some_and(|problem| problem.refusal.is_some())
                        })
                    }) =>
                {
                    continue;
                }
                Err(error) => {
                    if let Some(ants_proto::api::Refusal::Team { reason }) = error
                        .downcast_ref::<ApiError>()
                        .and_then(ApiError::http_answer)
                        .and_then(|answer| answer.problem().ok().flatten())
                        .and_then(|problem| problem.refusal)
                    {
                        anyhow::bail!("{reason}");
                    }
                    return Err(error);
                }
            };
        let reply: ants_proto::TeamAdminReply = serde_json::from_value(value)?;
        match reply.outcome {
            ants_proto::TeamAdminOutcome::Applied { changed, .. } => return Ok(changed),
            ants_proto::TeamAdminOutcome::Changed => continue,
            ants_proto::TeamAdminOutcome::Refused { refusal } => anyhow::bail!("{refusal}"),
            ants_proto::TeamAdminOutcome::Repair { .. } => anyhow::bail!("unexpected team repair outcome"),
        }
    }
    anyhow::bail!("team directory changed repeatedly; try again")
}

async fn ant_admin(
    api: &HttpApi,
    base: &str,
    device: &crate::remote::Device,
    ant: &UserId,
    op: ants_proto::AdminOp,
    wait: Duration,
) -> Result<ants_proto::AdminOutcome> {
    let entry: ants_proto::ColonyEntry = get(api, base, &format!("ants/{ant}")).await?;
    let mut order =
        ants_proto::AdminOrder::new(device.human.clone(), entry.machine.parse()?, ant.clone(), op, device.jwt.clone());
    order.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&order.signed())?);
    let outcome = serde_json::from_value(
        crate::remote::call(
            api,
            request("POST", path(base, "admin-orders"), Some(&order), Some(&order.id.to_string()))?,
        )
        .await?,
    )?;
    let outcome = crate::remote::admin_wait(api, base, &order.id, outcome, wait).await?;
    if outcome.state == ants_proto::OrderState::Refused {
        anyhow::bail!("{}", outcome.reason.as_deref().unwrap_or("the daemon refused the order"));
    }
    anyhow::ensure!(outcome.state == ants_proto::OrderState::Applied, "the daemon did not answer in time");
    Ok(outcome)
}

async fn ant_machine(api: &HttpApi, base: &str, ant: &UserId) -> Result<ants_proto::Machine> {
    let entry: ants_proto::ColonyEntry = get(api, base, &format!("ants/{ant}")).await?;
    Ok(entry.machine.parse()?)
}

async fn settings_read(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    ant: &UserId,
    fresh: bool,
) -> Result<ants_tui::settings::Reading> {
    use ants_tui::settings::{Read, Reading, SharedRecord};
    let mut orders =
        page_items::<ants_proto::AdminOrderItem>(api, base, &format!("ants/{ant}/orders?limit=1000")).await?;
    orders.sort_by_key(|item| item.id);
    let mut stale = None;
    let admin = device.filter(|device| {
        ants_proto::verified_jwt(&device.jwt).is_ok_and(|(_, claims)| {
            claims["nats"]["tags"]
                .as_array()
                .is_some_and(|tags| tags.iter().any(|tag| tag.as_str() == Some(ants_proto::ADMIN_TAG)))
        })
    });
    if fresh {
        if let Some(device) = admin {
            if let Some(pending) = orders.iter().rev().find(|o| {
                o.op == Some(ants_proto::AdminOp::ReadSettings)
                    && matches!(
                        o.state,
                        ants_proto::OrderState::Pending
                            | ants_proto::OrderState::Underway
                            | ants_proto::OrderState::Held
                    )
            }) {
                if !orders.iter().any(|o| {
                    o.op == Some(ants_proto::AdminOp::ReadSettings) && o.state == ants_proto::OrderState::Applied
                }) {
                    let machine = pending.machine.clone();
                    let id = pending.id;
                    let outcome = get::<ants_proto::AdminOutcome>(api, base, &format!("admin-orders/{id}")).await?;
                    let outcome = crate::remote::admin_wait(api, base, &id, outcome, Duration::from_secs(5)).await?;
                    if outcome.state != ants_proto::OrderState::Applied {
                        stale = Some(format!("the read waits for the daemon of {machine}: {}", outcome.state.as_str()));
                    }
                    orders = page_items(api, base, &format!("ants/{ant}/orders?limit=1000")).await?;
                    orders.sort_by_key(|item| item.id);
                } else {
                    stale = Some(format!("the read waits for the daemon of {}", pending.machine));
                }
            } else {
                let machine = ant_machine(api, base, ant).await?;
                let mut order = ants_proto::AdminOrder::new(
                    device.human.clone(),
                    machine,
                    ant.clone(),
                    ants_proto::AdminOp::ReadSettings,
                    device.jwt.clone(),
                );
                order.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&order.signed())?);
                let outcome = crate::remote::admin_send(api, base, &order).await?;
                let outcome = crate::remote::admin_wait(api, base, &order.id, outcome, Duration::from_secs(5)).await?;
                if outcome.state != ants_proto::OrderState::Applied {
                    stale = Some(format!(
                        "the read waits for the daemon of {}: {}",
                        outcome.machine,
                        outcome.reason.as_deref().unwrap_or(outcome.state.as_str())
                    ));
                }
                orders = page_items(api, base, &format!("ants/{ant}/orders?limit=1000")).await?;
                orders.sort_by_key(|item| item.id);
                if outcome.state == ants_proto::OrderState::Applied
                    && !orders.iter().any(|o| o.id == order.id && o.state == ants_proto::OrderState::Applied)
                {
                    orders.push(outcome.into());
                }
            }
        } else {
            stale = Some("as last read: an admin's credentials read them afresh".into());
        }
    }
    let read = orders.iter().rev().find_map(|item| {
        if item.op != Some(ants_proto::AdminOp::ReadSettings) || item.state != ants_proto::OrderState::Applied {
            return None;
        }
        Some(Read {
            machine: item.machine.clone(),
            order: item.id,
            read_at: item.decided_at?,
            settings: serde_json::from_value(item.result.clone()?).ok()?,
        })
    });
    let shared = get::<ants_proto::api::AntSharedSettings>(api, base, &format!("ants/{ant}/settings")).await?;
    let shared = shared.record.map(|record| {
        Box::new(match shared.unverified {
            Some(why) => SharedRecord::Unverified(record, why),
            None => SharedRecord::Verified(record),
        })
    });
    Ok(Reading { read, stale, orders, shared })
}

async fn settings_set(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    ant: &UserId,
    machine: ants_proto::Machine,
    op: ants_proto::AdminOp,
) -> Result<ants_tui::settings::Sent> {
    let device = device.context("changing settings needs an admin device's credentials")?;
    let mut order = ants_proto::AdminOrder::new(device.human.clone(), machine, ant.clone(), op, device.jwt.clone());
    order.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&order.signed())?);
    let outcome = crate::remote::admin_send(api, base, &order).await?;
    let outcome = crate::remote::admin_wait(api, base, &order.id, outcome, Duration::from_secs(10)).await?;
    Ok(match outcome.state {
        ants_proto::OrderState::Applied => ants_tui::settings::Sent::Applied(outcome.id),
        ants_proto::OrderState::Refused => {
            ants_tui::settings::Sent::Refused(outcome.id, outcome.reason.unwrap_or_default())
        }
        _ => ants_tui::settings::Sent::Pending(outcome.id, outcome.machine),
    })
}

async fn registration_order(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    id: Uuid,
    order: &ants_tui::credentials::Order,
) -> Result<ants_tui::credentials::Event> {
    use ants_tui::credentials::{Event, Order};
    let (registration, decision) = match order {
        Order::Device(registration, decision) => (registration, decision.clone()),
        Order::Fresh(registration, challenge, file) => {
            let current = device.context("a device is required to confirm an admin grant")?;
            let fresh = crate::remote::device(Some(file), None)?;
            anyhow::ensure!(
                fresh.human == current.human && fresh.account == current.account,
                "fresh credentials must be for the same human and colony"
            );
            anyhow::ensure!(
                fresh.key.public_key() != current.key.public_key(),
                "fresh credentials must name a distinct device"
            );
            let signature = data_encoding::BASE64URL_NOPAD
                .encode(&fresh.key.sign(&[b"ants-registration-fresh-v1\n".as_slice(), challenge.as_bytes()].concat())?);
            (
                registration,
                ants_proto::api::RegistrationDecisionKind::ConfirmAdmin {
                    grant: ants_proto::api::AdminGrant::Admin,
                    challenge: challenge.clone(),
                    proof: serde_json::json!({"credentials":fresh.jwt,"signature":signature}),
                },
            )
        }
        _ => anyhow::bail!("this enrollment or renewal needs the account key on the operator machine; use ants-node"),
    };
    let body = ants_proto::api::RegistrationDecision { id: registration.clone(), decision };
    let reply = get_registration_decision(api, base, id, registration, body).await?;
    Ok(match reply {
        ants_proto::api::RegistrationDecisionReply::Challenge { challenge } => Event::Challenge(challenge),
        ants_proto::api::RegistrationDecisionReply::Accepted { id } => {
            Event::Done(order.clone(), Ok(format!("registration {id} decided")))
        }
    })
}

async fn get_registration_decision(
    api: &HttpApi,
    base: &str,
    id: Uuid,
    registration: &str,
    body: ants_proto::api::RegistrationDecision,
) -> Result<ants_proto::api::RegistrationDecisionReply> {
    let result = crate::remote::call(
        api,
        request(
            "POST",
            path(base, &format!("registrations/{}/decision", ants_proto::api::encode_query(registration))),
            Some(body),
            Some(&id.to_string()),
        )?,
    )
    .await?;
    Ok(serde_json::from_value(result)?)
}

async fn ant_order(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    ant: &UserId,
    operation: ants_proto::AdminOp,
) -> Result<String> {
    let device = device.context("an ant order needs admin credentials")?;
    let machine = ant_machine(api, base, ant).await?;
    let wait =
        if matches!(operation, ants_proto::AdminOp::Retire) { Duration::from_mins(8) } else { Duration::from_secs(10) };
    signed_order(api, base, device, machine, ant, operation, wait).await
}

async fn signed_order(
    api: &HttpApi,
    base: &str,
    device: &crate::remote::Device,
    machine: ants_proto::Machine,
    ant: &UserId,
    operation: ants_proto::AdminOp,
    wait: Duration,
) -> Result<String> {
    let mut order =
        ants_proto::AdminOrder::new(device.human.clone(), machine, ant.clone(), operation, device.jwt.clone());
    order.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&order.signed())?);
    let value = crate::remote::call(
        api,
        request("POST", path(base, "admin-orders"), Some(&order), Some(&order.id.to_string()))?,
    )
    .await?;
    let mut outcome: ants_proto::AdminOutcome = serde_json::from_value(value)?;
    if let ants_proto::AdminOp::Move { to, check, .. } = &order.op {
        outcome =
            crate::remote::move_wait(api, base, &order.ant, &order.id, (&order.machine, to), outcome, wait).await?;
        return move_told(api, base, ant, &order.machine, to, *check, outcome).await;
    } else {
        outcome = crate::remote::admin_wait(api, base, &order.id, outcome, wait).await?;
    }
    anyhow::ensure!(
        outcome.state != ants_proto::OrderState::Refused,
        "order {} refused: {}",
        outcome.id,
        outcome.reason.as_deref().unwrap_or("no reason given")
    );
    if outcome.state == ants_proto::OrderState::Applied {
        match &order.op {
            ants_proto::AdminOp::Add { .. } => {
                let key = outcome.result.as_ref().and_then(|r| r["key"].as_str()).map(|k| format!(" with key {k}"));
                return Ok(format!(
                    "{ant} added on {}{}; its daemon starts it.",
                    order.machine,
                    key.unwrap_or_default()
                ));
            }
            ants_proto::AdminOp::Clone { new, .. } => {
                let result = outcome.result.unwrap_or_default();
                let mut lines = vec![format!("{ant} cloned as {new} on {}; its daemon starts {new}.", order.machine)];
                let list = |key: &str| -> Vec<&str> {
                    result[key].as_array().into_iter().flatten().filter_map(serde_json::Value::as_str).collect()
                };
                if let Some(home) = result["home"].as_str() {
                    lines.push(format!("Home: {home}."));
                }
                let (forked, restarted) = (list("forked"), list("restarted"));
                if !forked.is_empty() {
                    lines.push(format!("Sessions forked: {}.", forked.join(", ")));
                }
                if !restarted.is_empty() {
                    lines.push(format!("Sessions starting over from the thread's history: {}.", restarted.join(", ")));
                }
                let worktrees = list("worktrees");
                if !worktrees.is_empty() {
                    lines.push(format!("Worktree branches: {}.", worktrees.join(", ")));
                }
                return Ok(lines.join("\n"));
            }
            _ => {}
        }
    }
    Ok(format!("order {}: {}", outcome.id, outcome.state.as_str()))
}

async fn move_told(
    api: &HttpApi,
    base: &str,
    ant: &UserId,
    from: &ants_proto::Machine,
    to: &ants_proto::Machine,
    check: bool,
    outcome: ants_proto::AdminOutcome,
) -> Result<String> {
    let items = crate::remote::move_history(api, base, ant).await?;
    let state =
        |machine: &ants_proto::Machine| {
            items.iter().find(|item| item.id == outcome.id && &item.machine == machine).map_or(
                if &outcome.machine == machine { outcome.state } else { ants_proto::OrderState::Pending },
                |item| item.state,
            )
        };
    let (source, target) = (state(from), state(to));
    let refusal = |machine: &ants_proto::Machine| {
        items
            .iter()
            .find(|item| {
                item.id == outcome.id && &item.machine == machine && item.state == ants_proto::OrderState::Refused
            })
            .and_then(|item| item.reason.as_deref())
            .or_else(|| {
                if &outcome.machine == machine && outcome.state == ants_proto::OrderState::Refused {
                    outcome.reason.as_deref()
                } else {
                    None
                }
            })
    };
    if let Some(reason) = refusal(from).or_else(|| refusal(to)) {
        anyhow::bail!("{ant} {} from {from} to {to}: {reason}", if check { "cannot move" } else { "did not move" });
    }
    if target != ants_proto::OrderState::Applied {
        return Ok(format!(
            "order {} sent; {}; {}: `ants ant moves` shows how far it is, and the same command again waits for it",
            outcome.id,
            move_open(from, source),
            move_open(to, target)
        ));
    }
    let report = |machine: &ants_proto::Machine| {
        items
            .iter()
            .find(|item| item.id == outcome.id && &item.machine == machine)
            .and_then(|item| item.result.clone())
            .or_else(|| if &outcome.machine == machine { outcome.result.clone() } else { None })
            .and_then(|result| serde_json::from_value::<ants_proto::MoveReport>(result).ok())
            .unwrap_or_default()
    };
    let (left, taken) = (report(from), report(to));
    let mut lines = vec![format!(
        "{ant} {} from {from} to {to}{}.",
        if check { "can move" } else { "moved" },
        if check { "" } else { "; its daemon there starts it" }
    )];
    lines.extend(taken.workdir.map(|dir| format!("Workdir on {to}: {}.", dir.display())));
    lines.extend(taken.home.map(|home| format!("Home on {to}: {}.", home.display())));
    if check && taken.size > 0 {
        lines.push(format!("To copy: about {}.", ants_client::attachments::size(taken.size)));
    }
    lines.extend(taken.busy.map(|busy| format!("Busy now, which the move waits 2m for: {busy}.")));
    lines.extend(
        taken.missing.iter().map(|m| format!("Missing on {to}: {}, named by {}.", m.path.display(), m.named_by)),
    );
    let work = if left.left.is_empty() { taken.left } else { left.left };
    lines.extend(work.iter().map(|work| {
        let mut has = Vec::new();
        if work.uncommitted {
            has.push("uncommitted changes".to_owned());
        }
        if work.unpushed > 0 {
            has.push(format!("{} commits on no remote", work.unpushed));
        }
        format!("Left on {from}: {} on branch {} with {}.", work.path.display(), work.branch, has.join(" and "))
    }));
    if !check {
        lines.extend(left.home.map(|home| format!("Old home on {from}, kept for 7 days: {}.", home.display())));
    }
    for (machine, notes) in [(to, taken.notes), (from, left.notes)] {
        lines.extend(notes.iter().map(|note| format!("{machine}: {note}")));
    }
    if source != ants_proto::OrderState::Applied && !check {
        lines.push(format!("{from} still removes what it had of {ant}: `ants ant moves` shows how far it is."));
    }
    Ok(lines.join("\n"))
}

fn move_open(machine: &ants_proto::Machine, state: ants_proto::OrderState) -> String {
    match state {
        ants_proto::OrderState::Pending | ants_proto::OrderState::Held => {
            format!("the daemon of {machine} has not taken it yet")
        }
        ants_proto::OrderState::Underway => format!("the daemon of {machine} carries it out"),
        ants_proto::OrderState::Applied | ants_proto::OrderState::Refused => {
            format!("the daemon of {machine} is done with it")
        }
    }
}

fn unsupported_job(job: &exec::Job) -> String {
    format!("this chat command has no HTTP operation: {job:?}")
}

fn attachment_file(attachment: &ants_proto::Attachment, bytes: &[u8]) -> Result<PathBuf> {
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
    std::fs::OpenOptions::new().write(true).create_new(true).open(&path)?.write_all(bytes)?;
    Ok(path)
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
                let humans = humans(api, base).await?;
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
        job => anyhow::bail!("{}", unsupported_job(&job)),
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
    let humans = humans(api, base).await?;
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

#[cfg(test)]
fn command(
    api: HttpApi,
    base: String,
    human: UserId,
    device: Option<crate::remote::Device>,
    req: Request,
) -> LocalBoxFuture<'static, Result<Update>> {
    Box::pin(command_with_forge(api, base, human, device, None, req))
}

async fn command_with_forge(
    api: HttpApi,
    base: String,
    human: UserId,
    device: Option<crate::remote::Device>,
    forge: Option<String>,
    req: Request,
) -> Result<Update> {
    let id = req.id;
    let mut refresh = Vec::new();
    match req.command {
        Command::Run(job, text) => return run_job(api, base, human, device, forge, (id, job, text)).await,
        Command::React(message, reaction, remove) | Command::Other(Action::React(message, reaction, remove)) => {
            let body =
                ants_proto::ReactionsRequest::change(human, message, ants_proto::ReactionChange::new(reaction, remove));
            crate::remote::call(
                &api,
                request("POST", path(&base, "reactions"), Some(&body), Some(&body.id.to_string()))?,
            )
            .await?;
            refresh.push(Part::Reactions(message));
        }
        Command::MarkRead(thread)
        | Command::Open(thread)
        | Command::Other(Action::Open(thread) | Action::MarkRead(thread)) => {
            return mark_thread(&api, &base, &human, id, thread, false, Vec::new()).await;
        }
        Command::MarkUnread(thread, seqs) | Command::Other(Action::MarkUnread(thread, seqs)) => {
            return mark_thread(&api, &base, &human, id, thread, true, seqs).await;
        }
        Command::MarkChannel(channel, marking) | Command::Other(Action::MarkChannel(channel, marking)) => {
            return mark_channel(&api, &base, &human, id, channel, marking).await;
        }
        Command::Other(action) => return action_command(&api, &base, &human, device.as_ref(), id, action).await,
        Command::Refresh | Command::RefreshHistory(_) | Command::RefreshPart(_) | Command::RedrawImages => {}
    }
    Ok(Update::Outcome { id, result: Ok(outcome(Vec::new(), refresh)), detail: None })
}

async fn action_command(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: Option<&crate::remote::Device>,
    id: Uuid,
    action: Action,
) -> Result<Update> {
    let mut lines = Vec::new();
    let detail;
    let mut failure = None;
    match action {
        Action::Reactions(messages) => {
            detail = reactions(api, base, messages).await?;
        }
        Action::Decide(approval, verdict) => {
            let result = decide(api, base, id, approval.id, verdict).await.map(|()| {
                format!("answered request {}/{}: {}", approval.ant, approval.id, ants_client::text::spelling(verdict))
            });
            failure = result.as_ref().err().map(|e| format!("{e:#}"));
            detail = Some(Read::Value(HostEvent::Feed(Box::new(live::Event::Decided(result)))));
        }
        Action::AllowAll(requests) => {
            let result = allow_all(api, base, &requests).await;
            failure = result.as_ref().err().map(|e| format!("{e:#}"));
            detail = Some(Read::Value(HostEvent::Feed(Box::new(live::Event::Decided(result)))));
        }
        Action::Change(thread, change, last) => {
            let result = change_thread(api, base, human, &thread, change.clone(), last).await;
            let changed = result.as_ref().copied().unwrap_or(false);
            failure = result.as_ref().err().map(|e| format!("{e:#}"));
            let event = ants_tui::watched::ViewEvent::Acted(ants_tui::acts::Acted::Changed(thread, change, result));
            detail = Some(Read::Value(HostEvent::Viewed(Box::new(event))));
            if changed {
                lines.push("changed".into());
            }
        }
        Action::Search(search) => {
            let result = search_messages(api, base, device, search).await;
            failure = result.as_ref().err().map(|e| format!("{e:#}"));
            detail = Some(Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Found(result)))));
        }
        Action::CancelSubtree(prompts) => {
            detail = Some(Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Tree(
                ants_tui::tree::Event::Cancelled(cancel_subtree(api, base, human, prompts).await?),
            )))));
        }
        Action::Summarise(ask) => {
            let result = summarise(api, base, device, &ask).await;
            failure = result.as_ref().err().map(|e| format!("{e:#}"));
            detail = Some(Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Summarised(
                ants_tui::catchup::Summarised { ask, result, warnings: Vec::new() },
            )))));
        }
        action @ (Action::Settings(_) | Action::Credentials(_)) => {
            detail =
                Some(Read::Value(HostEvent::Viewed(Box::new(settings_action(api, base, device, id, action).await?))));
        }
        Action::Answer(answer) => {
            let result = answer_held(api, base, human, device, &answer).await;
            failure = result.as_ref().err().cloned();
            detail = Some(Read::Value(HostEvent::Viewed(Box::new(ants_tui::watched::ViewEvent::Held(
                ants_tui::held::Event::Done(Box::new(answer), result),
            )))));
        }
        Action::Open(_)
        | Action::MarkRead(_)
        | Action::MarkUnread(_, _)
        | Action::MarkChannel(_, _)
        | Action::Copy(_)
        | Action::Suspend
        | Action::Refresh
        | Action::Run(_, _)
        | Action::Switch(_)
        | Action::Edit(_)
        | Action::Page(_)
        | Action::React(_, _, _)
        | Action::KeepTools(_)
        | Action::KeepChannelTab(_, _)
        | Action::KeepFolds(_)
        | Action::Quit => anyhow::bail!("this chat action is handled by the chat loop, not by HTTP"),
    }
    Ok(Update::Outcome { id, result: failure.map_or_else(|| Ok(outcome(lines, Vec::new())), Err), detail })
}

async fn reactions(api: &HttpApi, base: &str, messages: Vec<Uuid>) -> Result<Option<Read>> {
    let mut detail = None;
    for message in messages {
        let reactions: ants_proto::api::MessageReactions =
            get(api, base, &format!("reactions?message={message}")).await?;
        detail = Some(Read::Value(HostEvent::Read(ants_tui::reads::Read::Reactions(
            vec![message],
            reactions.into_iter().collect(),
        ))));
    }
    Ok(detail)
}

async fn answer_held(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    device: Option<&crate::remote::Device>,
    answer: &ants_tui::held::Answer,
) -> Result<String, String> {
    async {
        let device = device.context("answering a held act needs device credentials")?;
        crate::remaining::assistant_answer(api, base, human, device, &answer.held, answer.answer).await
    }
    .await
    .map_err(|e: anyhow::Error| format!("{}: {e:#}", answer.describe()))
}

async fn cancel_subtree(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    prompts: Vec<(UserId, ThreadId)>,
) -> Result<Vec<(UserId, ThreadId, Result<Option<bool>>)>> {
    let mut outcomes = Vec::new();
    for (ant, thread) in prompts {
        let op = ants_proto::CancelRequest::new(ant.clone(), thread.clone(), human.clone());
        let result =
            crate::remote::call(api, request("POST", path(base, "queue"), Some(&op), Some(&op.id.to_string()))?).await;
        outcomes.push((ant, thread, result.map(|_| Some(true))));
    }
    Ok(outcomes)
}

async fn settings_action(
    api: &HttpApi,
    base: &str,
    device: Option<&crate::remote::Device>,
    id: Uuid,
    action: Action,
) -> Result<ants_tui::watched::ViewEvent> {
    use ants_tui::settings::{Ask, Event, Sent};
    use ants_tui::watched::ViewEvent;
    Ok(match action {
        Action::Settings(Ask::Set(ant, machine, op)) => {
            let result = settings_set(api, base, device, &ant, machine, op).await;
            let sent = result.unwrap_or_else(|e| Sent::Failed(format!("{e:#}")));
            ViewEvent::Settings(Event::Sent(ant, sent))
        }
        Action::Settings(Ask::Read(ant)) => {
            let result = settings_read(api, base, device, &ant, true).await;
            ViewEvent::Settings(Event::Read(ant, result.map_err(|e| format!("{e:#}"))))
        }
        Action::Credentials(order) => {
            let event = registration_order(api, base, device, id, &order)
                .await
                .unwrap_or_else(|e| ants_tui::credentials::Event::Done(order, Err(format!("{e:#}"))));
            ViewEvent::Credentials(event)
        }
        _ => anyhow::bail!("this is not a settings or credentials action"),
    })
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

async fn allow_all(api: &HttpApi, base: &str, requests: &[ants_proto::ApprovalRequest]) -> Result<String> {
    let mut allowed = 0;
    let mut failed = Vec::new();
    for request in requests {
        match decide(api, base, Uuid::now_v7(), request.id, ants_proto::Verdict::AllowOnce).await {
            Ok(()) => allowed += 1,
            Err(e) => failed.push(format!("{}: {e:#}", ants_tui::tools::qualified(request))),
        }
    }
    let (ant, kind) = requests.first().map_or(("", ""), |r| (r.ant.as_str(), r.tool.kind.as_str()));
    let mut text = format!("allowed once {allowed} of {} {kind} requests of {ant}", requests.len());
    if !failed.is_empty() {
        let _ = write!(text, "; {} failed: {}", failed.len(), failed.join("; "));
        if allowed == 0 {
            anyhow::bail!(text);
        }
    }
    Ok(text)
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
