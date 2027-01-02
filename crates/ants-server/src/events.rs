//! Resumable, scoped SSE; JetStream supplies positions and live commit notices.

pub(crate) mod presence;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use std::time::Duration;

use ants_client::requests::{Position, Stored};
use ants_daemon::bus::relayed::{Gets, Got};
use ants_proto::UserId;
use ants_proto::api::{
    Change, ChangeOp, Cursor, CursorCodec, CursorSource, Entity, EntityKind, ErrorCode, Event, Message, ResyncReason,
    ResyncRequired, Role, Scope, Snapshot,
};
use anyhow::{Context as _, Result};
use async_nats::jetstream::{
    self,
    consumer::{AckPolicy, DeliverPolicy, pull},
};
use chrono::Utc;
use futures::{
    StreamExt as _,
    future::BoxFuture,
    stream::{BoxStream, FuturesUnordered},
};
use serde_json::Value;
use tokio::sync::{Notify, broadcast, mpsc};
use uuid::Uuid;

use crate::{ApiResult, failure, listener_auth::Principal, state::Colony};

const BUFFER: usize = 1 << 20;
const SNAPSHOT: usize = 128;
const BODY: usize = 256 << 10;
pub const EVENTS: &str = "/v1/colonies/{c}/events";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Source {
    Messages,
    Kv(&'static str),
    Revocations,
    Home,
    Status,
    Presence,
}

impl Source {
    fn of(scope: &Scope) -> Self {
        match scope.as_str().split(':').next().unwrap_or_default() {
            "messages" | "thread" | "channel" | "inbox" => Self::Messages,
            "read-marks" => Self::Kv(ants_proto::READ_BUCKET),
            "reactions" => Self::Kv(ants_proto::REACTIONS_BUCKET),
            "thread-states" => Self::Kv(ants_proto::THREADS_BUCKET),
            "boards" => Self::Kv(ants_proto::BOARDS_BUCKET),
            "board" | "task" => Self::Kv(ants_proto::TASKS_BUCKET),
            "queue" => Self::Kv(ants_proto::TASK_QUEUE_BUCKET),
            "milestones" | "milestone" => Self::Kv(ants_proto::TASKS_BUCKET),
            "trail-runs" | "trail-run" => Self::Kv(ants_proto::TRAIL_RUNS_BUCKET),
            "colony" => Self::Kv(ants_proto::COLONY_BUCKET),
            "humans" => Self::Kv(ants_proto::HUMANS_BUCKET),
            "identities" => Self::Kv(ants_proto::IDENTITIES_BUCKET),
            "teams" => Self::Kv(ants_proto::TEAMS_BUCKET),
            "channels" => Self::Kv(ants_proto::CHANNELS_BUCKET),
            "admin" => Self::Kv(ants_proto::MACHINES_BUCKET),
            "revocations" => Self::Revocations,
            "home" => Self::Home,
            "status" => Self::Status,
            "presence" => Self::Presence,
            _ => Self::Status,
        }
    }

    fn stream(self) -> Option<&'static str> {
        match self {
            Self::Messages => Some(ants_proto::STREAM),
            Self::Kv(bucket) => Some(match bucket {
                ants_proto::THREADS_BUCKET => "KV_ants_threads",
                ants_proto::READ_BUCKET => "KV_ants_read",
                ants_proto::REACTIONS_BUCKET => "KV_ants_reactions",
                ants_proto::BOARDS_BUCKET => "KV_ants_boards",
                ants_proto::TASKS_BUCKET => "KV_ants_tasks",
                ants_proto::TASK_QUEUE_BUCKET => "KV_ants_task_queue",
                ants_proto::TRAIL_RUNS_BUCKET => "KV_ants_trail_runs",
                ants_proto::COLONY_BUCKET => "KV_ants_colony",
                ants_proto::HUMANS_BUCKET => "KV_ants_humans",
                ants_proto::IDENTITIES_BUCKET => "KV_ants_identities",
                ants_proto::TEAMS_BUCKET => "KV_ants_teams",
                ants_proto::CHANNELS_BUCKET => "KV_ants_channels",
                ants_proto::MACHINES_BUCKET => "KV_ants_machines",
                _ => return None,
            }),
            _ => None,
        }
    }

    fn filter(self) -> Option<String> {
        match self {
            Self::Messages => Some("ants.>".into()),
            Self::Kv(bucket) => Some(format!("$KV.{bucket}.>")),
            _ => None,
        }
    }

    fn scope_filter(self, scope: &Scope) -> Option<String> {
        if self == Self::Messages {
            match scope.as_str().split_once(':') {
                Some(("inbox", id)) => return id.parse().ok().map(|id| ants_proto::subject::inbox_of(&id)),
                Some(("channel", id)) => return id.parse().ok().map(|id| ants_proto::subject::chan_room(&id)),
                _ => {}
            }
        }
        self.filter()
    }

    fn position(self, incarnation: String, pos: u64) -> ants_proto::api::Position {
        ants_proto::api::Position { pos, source: CursorSource { kind: "js".into(), incarnation } }
    }
}

#[derive(Clone)]
pub(crate) struct Head {
    pub(crate) incarnation: String,
    pub(crate) pos: u64,
}

impl Head {
    fn local() -> Self {
        Self { incarnation: "service".into(), pos: 0 }
    }
}

async fn head(js: Option<&jetstream::Context>, source: Source) -> Result<Head> {
    let Some(name) = source.stream() else { return Ok(Head::local()) };
    let Some(js) = js else { return Ok(Head::local()) };
    let stream = js.get_stream(name).await.with_context(|| format!("opening {name}"))?;
    let info = stream.get_info().await.with_context(|| format!("reading {name}"))?;
    let incarnation = if source == Source::Kv(ants_proto::TRAIL_RUNS_BUCKET) {
        chrono::DateTime::<Utc>::from(std::time::SystemTime::from(info.created))
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
    } else {
        info.created.unix_timestamp_nanos().to_string()
    };
    Ok(Head { incarnation, pos: info.state.last_sequence })
}

async fn source_head(js: Option<&jetstream::Context>, source: Source, colony: &Colony) -> Result<Head> {
    if source == Source::Revocations {
        Ok(Head { incarnation: "service".into(), pos: colony.epoch() })
    } else if source == Source::Home {
        Ok(Head::local())
    } else {
        head(js, source).await
    }
}

async fn exact(js: Option<&jetstream::Context>, source: Source, seq: u64) -> Result<Option<chrono::DateTime<Utc>>> {
    if seq == 0 {
        return Ok(None);
    }
    let Some(js) = js else { return Ok(None) };
    let Some(name) = source.stream() else { return Ok(None) };
    let stream = js.get_stream(name).await?;
    // The stock service role can direct-get every KV bucket, but cannot raw-get them.
    match stream.direct_get(seq).await {
        Ok(row) => Ok(Some(
            chrono::DateTime::from_timestamp(row.time.unix_timestamp(), row.time.nanosecond())
                .context("invalid stream timestamp")?,
        )),
        Err(error) if error.kind() == async_nats::jetstream::stream::DirectGetErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

struct Rows {
    gets: Option<Gets>,
    head: u64,
}

impl Rows {
    async fn open(js: Option<&jetstream::Context>, source: Source, after: u64, head: u64) -> Result<Self> {
        Self::filtered(js, source, source.filter(), after, head).await
    }

    async fn scoped(
        js: Option<&jetstream::Context>,
        source: Source,
        scope: &Scope,
        after: u64,
        head: u64,
    ) -> Result<Self> {
        Self::filtered(js, source, source.scope_filter(scope), after, head).await
    }

    async fn filtered(
        js: Option<&jetstream::Context>,
        source: Source,
        filter: Option<String>,
        after: u64,
        head: u64,
    ) -> Result<Self> {
        if after >= head {
            return Ok(Self { gets: None, head });
        }
        let Some(js) = js else { return Ok(Self { gets: None, head }) };
        let Some(name) = source.stream() else { return Ok(Self { gets: None, head }) };
        let filter = filter.context("source has no filter")?;
        Ok(Self { gets: Some(Gets::open(js, name, filter, Position::from_seq(after + 1)).await?), head })
    }

    async fn next(&mut self) -> Result<Option<Stored>> {
        let Some(gets) = &mut self.gets else { return Ok(None) };
        loop {
            match gets.next().await.map_err(|e| anyhow::anyhow!("{e:?}"))? {
                Got::Stored(stored) if stored.seq <= self.head => return Ok(Some(stored)),
                Got::Stored(_) | Got::End => return Ok(None),
                Got::Relayed { .. } | Got::More => continue,
            }
        }
    }
}

pub(crate) fn entity(scope: &Scope, source: Source, row: &Stored, principal: &Principal) -> Option<Entity> {
    if crate::trails::is_trail_scope(scope.as_str()) {
        let key = ants_proto::subject::kv_key(ants_proto::TRAIL_RUNS_BUCKET, &row.subject)?;
        let value = (operation(row) == ChangeOp::Put).then_some(row.payload.as_slice());
        let (kind, key, body) = crate::trails::entity(key, value)?;
        if !crate::trails::matches_scope(scope, &key, kind) {
            return None;
        }
        return Some(Entity { kind, key, rev: row.seq, body: crate::trails::bounded(body) });
    }
    if matches!(scope.as_str().split(':').next(), Some("board" | "task")) {
        return crate::tasks::event(scope, row);
    }
    if scope.as_str() == "milestones" || scope.as_str().starts_with("milestone:") {
        return None;
    }
    let deleted = operation(row) == ChangeOp::Delete;
    let mut value = if deleted { None } else { Some(serde_json::from_slice::<Value>(&row.payload).ok()?) };
    let (kind, key) = match source {
        Source::Messages => (EntityKind::Message, scoped_message_key(scope, row, principal, value.as_ref())?),
        Source::Kv(bucket) => {
            let key = ants_proto::subject::kv_key(bucket, &row.subject)?;
            let kind = kv_kind(bucket, key)?;
            check_reaction_key(bucket, key, value.as_ref())?;
            if kind == EntityKind::Channel
                && let Some(value) = &value
            {
                let entry = serde_json::from_value::<ants_proto::ChannelEntry>(value.clone()).ok()?;
                if entry.check_key(key).is_err() {
                    return None;
                }
            }
            if let Some((prefix, id)) = scope.as_str().split_once(':') {
                match prefix {
                    "board" if kind != EntityKind::Task || !key.starts_with(&format!("{id}.")) => return None,
                    "task" if key != id.parse::<ants_proto::TaskId>().ok()?.key() => return None,
                    "queue" if !key.starts_with(&format!("{id}.")) => return None,
                    "milestone"
                        if kind != EntityKind::Milestone
                            || key != id.parse::<ants_proto::MilestoneId>().ok()?.key() =>
                    {
                        return None;
                    }
                    "trail-run" if ants_proto::parse_trail_run_key(key)?.1.as_str() != id => return None,
                    "admin" if !admin_key(key, id) => {
                        return None;
                    }
                    "thread-states"
                        if !thread_state_for(key, id)
                            || (key.starts_with("summary.") && !summary_reader(principal)) =>
                    {
                        return None;
                    }
                    "read-marks" if key != id && key != format!("{id}.chan") => return None,
                    _ => {}
                }
            } else if scope.as_str() == "milestones" && kind != EntityKind::Milestone {
                return None;
            }
            if !deleted {
                match kind {
                    EntityKind::Human => {
                        let entry = human_entry(key, &row.payload)?;
                        value = Some(serde_json::to_value(entry).ok()?);
                    }
                    EntityKind::Identity => {
                        let entry = identity_entry(key, &row.payload)?;
                        value = Some(serde_json::to_value(entry).ok()?);
                    }
                    EntityKind::Moves if moves_entry(key, &row.payload).is_none() => return None,
                    _ => {}
                }
            }
            (kind, key.to_owned())
        }
        _ => return None,
    };
    let body = if row.payload.len() > BODY { None } else { value };
    Some(Entity { kind, key, rev: row.seq, body })
}

fn check_reaction_key(bucket: &str, key: &str, value: Option<&Value>) -> Option<()> {
    if bucket != ants_proto::REACTIONS_BUCKET {
        return Some(());
    }
    let (by, message, reaction) = ants_proto::parse_reaction_key(key)?;
    if let Some(value) = value {
        let entry = serde_json::from_value::<ants_proto::ReactionEntry>(value.clone()).ok()?;
        if entry.by != by || entry.message != message || entry.reaction != reaction {
            return None;
        }
    }
    Some(())
}

type MessageKey = (String, Option<String>, Option<UserId>, Option<ants_proto::ChannelId>);

fn scoped_message_key(scope: &Scope, row: &Stored, principal: &Principal, value: Option<&Value>) -> Option<String> {
    let message = serde_json::from_slice::<Message>(&row.payload).ok()?;
    let (key, thread, to, channel) = message_key(&row.subject, &message, value, row.seq)?;
    if !message_readable(principal, &row.subject) {
        return None;
    }
    if let Some((prefix, id)) = scope.as_str().split_once(':') {
        match prefix {
            "thread"
                if thread.as_deref() != Some(id)
                    && !matches!(ants_proto::subject::parse_approvals(&row.subject), Some((_, Some(_)))) =>
            {
                return None;
            }
            "channel" if channel.as_ref().is_none_or(|channel| channel.as_str() != id) => return None,
            "inbox" if to.as_ref().is_none_or(|to| to.as_str() != id) => return None,
            _ => {}
        }
    }
    Some(key)
}

pub(crate) fn message_key(subject: &str, message: &Message, value: Option<&Value>, seq: u64) -> Option<MessageKey> {
    if !value.map_or_else(
        || crate::messaging::message_on_subject(message, subject),
        |value| crate::messaging::message_value_on_subject(message, subject, value),
    ) {
        return None;
    }
    let field = |name| value?.get(name)?.as_str().map(str::to_owned);
    let id = || field("id");
    let thread = || field("thread_id");
    if let Some((to, _)) = ants_proto::subject::parse_inbox(subject) {
        Some((id()?, thread(), Some(to), None))
    } else if let Some((thread, _)) = ants_proto::subject::parse_notes(subject) {
        Some((id()?, Some(thread.to_string()), None, None))
    } else if let Some((channel, _)) = ants_proto::subject::parse_chan(subject) {
        Some((id()?, thread(), None, Some(channel)))
    } else if let Some((_, request)) = ants_proto::subject::parse_approvals(subject) {
        let key = if request.is_some() {
            field("request_id")?;
            decision_key(seq)
        } else {
            id()?
        };
        Some((key, thread(), None, None))
    } else if ants_proto::subject::parse_dead(subject).is_some() {
        let thread = value
            .and_then(|value| value.get("envelope"))
            .and_then(|value| value.get("thread_id"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        Some((dead_key(seq), thread, None, None))
    } else if let Some((thread, _)) = ants_proto::subject::parse_timeline(subject) {
        field("message")?;
        Some((timeline_key(seq), Some(thread.to_string()), None, None))
    } else if ants_proto::subject::parse_admin_order(subject).is_some() {
        Some((id()?, None, None, None))
    } else {
        None
    }
}

fn message_sequence_key(tag: u128, seq: u64) -> String {
    Uuid::from_u128((tag << 112) | u128::from(seq)).to_string()
}

fn decision_key(seq: u64) -> String {
    message_sequence_key(0xdec1, seq)
}

fn dead_key(seq: u64) -> String {
    message_sequence_key(0xdead, seq)
}

fn timeline_key(seq: u64) -> String {
    message_sequence_key(0xfeed, seq)
}

fn message_readable(principal: &Principal, subject: &str) -> bool {
    if principal.role != Role::Ant {
        return true;
    }
    if let Some((to, from)) = ants_proto::subject::parse_inbox(subject) {
        return to == principal.user.id || from == principal.user.id;
    }
    if ants_proto::subject::parse_notes(subject).is_some() || ants_proto::subject::parse_chan(subject).is_some() {
        return true;
    }
    if let Some((ant, _)) = ants_proto::subject::parse_approvals(subject) {
        return ant == principal.user.id.as_str();
    }
    if let Some(ant) = ants_proto::subject::parse_dead(subject) {
        return ant == principal.user.id.as_str();
    }
    if let Some((_, ant)) = ants_proto::subject::parse_timeline(subject) {
        return ant == principal.user.id;
    }
    false
}

#[derive(Default)]
struct ApprovalIndex {
    through: u64,
    requests: HashMap<String, (u64, ants_proto::ThreadId)>,
}

#[derive(Default)]
pub(crate) struct ApprovalRequests {
    ants: HashMap<String, ApprovalIndex>,
    #[cfg(test)]
    scans: usize,
}

impl ApprovalRequests {
    pub(crate) async fn thread(
        &mut self,
        js: Option<&jetstream::Context>,
        ant: &str,
        request: &str,
        through: u64,
    ) -> Result<Option<ants_proto::ThreadId>> {
        self.advance(js, ant, through).await?;
        Ok(self
            .ants
            .get(ant)
            .and_then(|index| index.requests.get(request))
            .filter(|(seq, _)| *seq <= through)
            .map(|(_, thread)| thread.clone()))
    }

    async fn advance(&mut self, js: Option<&jetstream::Context>, ant: &str, through: u64) -> Result<()> {
        let Some(js) = js else { return Ok(()) };
        let Ok(ant_id) = ant.parse::<UserId>() else { return Ok(()) };
        let index = self.ants.entry(ant.to_owned()).or_default();
        if index.through < through {
            #[cfg(test)]
            {
                self.scans += 1;
            }
            // Advance only this ant's request subject, and never through the decision itself.
            let filter = ants_proto::subject::approvals(&ant_id);
            let mut gets = Gets::open(js, ants_proto::STREAM, &filter, Position::from_seq(index.through + 1)).await?;
            loop {
                match gets.next().await.map_err(|e| anyhow::anyhow!("{e:?}"))? {
                    Got::Stored(row) if row.seq <= through => {
                        let Some((Message::ApprovalRequest(request), _)) =
                            crate::messaging::stored_message(&row.payload, &row.subject)
                        else {
                            continue;
                        };
                        // The first valid publication owns the request, even if it is later repeated.
                        index.requests.entry(request.id.to_string()).or_insert((row.seq, request.thread_id));
                    }
                    Got::Stored(_) | Got::End => break,
                    Got::Relayed { seq, .. } if seq > through => break,
                    Got::Relayed { .. } | Got::More => continue,
                }
            }
            index.through = through;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn scans(&self) -> usize {
        self.scans
    }
}

async fn scoped_entity(
    js: Option<&jetstream::Context>,
    scope: &Scope,
    source: Source,
    row: &Stored,
    principal: &Principal,
    requests: &mut ApprovalRequests,
    head: Option<u64>,
) -> Result<Option<Entity>> {
    let entity = entity(scope, source, row, principal);
    if source == Source::Kv(ants_proto::REACTIONS_BUCKET) && principal.role == Role::Ant {
        let Some(entity) = entity else { return Ok(None) };
        let key = ants_proto::subject::kv_key(ants_proto::REACTIONS_BUCKET, &row.subject);
        let Some((_, message, _)) = key.and_then(ants_proto::parse_reaction_key) else { return Ok(None) };
        if !ants_daemon::records::reactions::readable(
            js.context("reading reaction message visibility")?,
            &principal.user.id,
            message,
        )
        .await?
        {
            return Ok(None);
        }
        return Ok(Some(entity));
    }
    if source != Source::Messages || !scope.as_str().starts_with("thread:") {
        return Ok(entity);
    }
    let Some((ant, Some(request))) = ants_proto::subject::parse_approvals(&row.subject) else { return Ok(entity) };
    if entity.is_none() {
        return Ok(None);
    }
    if let Some(head) = head {
        requests.advance(js, ant, head).await?;
    }
    let thread = requests.thread(js, ant, request, row.seq.saturating_sub(1)).await?;
    Ok(entity.filter(|_| {
        thread.as_ref().is_some_and(|thread| Some(thread.as_str()) == scope.as_str().strip_prefix("thread:"))
    }))
}

pub(crate) fn thread_state_for(key: &str, human: &str) -> bool {
    if let Some(rest) =
        key.strip_prefix("done.").or_else(|| key.strip_prefix("title.")).or_else(|| key.strip_prefix("summary."))
    {
        return rest.parse::<ants_proto::ThreadId>().is_ok();
    }
    ["marks", "reminders"].iter().any(|prefix| {
        key.strip_prefix(&format!("{prefix}.")).is_some_and(|rest| {
            rest == human || rest.strip_prefix(&format!("{human}.")).is_some_and(|assistant| !assistant.contains('.'))
        })
    })
}

pub(crate) fn summary_reader(principal: &Principal) -> bool {
    matches!(principal.role, Role::Human | Role::Admin | Role::Web | Role::AssistantOf | Role::Server)
}

fn kv_kind(bucket: &str, key: &str) -> Option<EntityKind> {
    match bucket {
        ants_proto::READ_BUCKET if key.ends_with(".chan") => Some(EntityKind::ChannelReadMarkers),
        ants_proto::READ_BUCKET if key.parse::<UserId>().is_ok() => Some(EntityKind::ReadMarker),
        ants_proto::REACTIONS_BUCKET if ants_proto::parse_reaction_key(key).is_some() => Some(EntityKind::Reaction),
        ants_proto::THREADS_BUCKET
            if key.starts_with("title.")
                || key.starts_with("summary.")
                || key.starts_with("done.")
                || key.starts_with("marks.")
                || key.starts_with("reminders.") =>
        {
            Some(EntityKind::ThreadState)
        }
        ants_proto::BOARDS_BUCKET => Some(EntityKind::Board),
        ants_proto::TASKS_BUCKET if key.starts_with(ants_proto::MILESTONE_KEYS) => Some(EntityKind::Milestone),
        ants_proto::TASKS_BUCKET if ants_proto::TaskId::from_key(key).is_ok() => Some(EntityKind::Task),
        ants_proto::TASK_QUEUE_BUCKET => Some(EntityKind::Queue),
        ants_proto::TRAIL_RUNS_BUCKET => ants_proto::parse_trail_run_key(key).map(|_| EntityKind::TrailRun),
        ants_proto::COLONY_BUCKET => Some(EntityKind::Ant),
        ants_proto::HUMANS_BUCKET if key.parse::<UserId>().is_ok() => Some(EntityKind::Human),
        ants_proto::IDENTITIES_BUCKET if key.parse::<UserId>().is_ok() => Some(EntityKind::Identity),
        ants_proto::TEAMS_BUCKET => Some(EntityKind::Team),
        ants_proto::CHANNELS_BUCKET => Some(EntityKind::Channel),
        ants_proto::MACHINES_BUCKET
            if key.strip_suffix(".moves").is_some_and(|machine| machine.parse::<ants_proto::Machine>().is_ok()) =>
        {
            Some(EntityKind::Moves)
        }
        ants_proto::MACHINES_BUCKET if ants_proto::admin_outcome_of(key).is_some() => Some(EntityKind::AdminOrder),
        _ => None,
    }
}

fn human_entry(key: &str, bytes: &[u8]) -> Option<ants_proto::HumanEntry> {
    let entry = serde_json::from_slice::<ants_proto::HumanEntry>(bytes).ok()?;
    entry.check_key(key).ok()?;
    Some(entry)
}

fn identity_entry(key: &str, bytes: &[u8]) -> Option<ants_proto::AntIdentity> {
    let entry = serde_json::from_slice::<ants_proto::AntIdentity>(bytes).ok()?;
    entry.check_key(key).ok()?;
    Some(entry)
}

fn moves_entry(key: &str, bytes: &[u8]) -> Option<ants_proto::Moves> {
    let machine = key.strip_suffix(".moves")?.parse::<ants_proto::Machine>().ok()?;
    let moves = serde_json::from_slice::<ants_proto::Moves>(bytes).ok()?;
    if moves
        .moves
        .iter()
        .any(|record| record.machine != machine || (record.source() != &machine && record.target() != Some(&machine)))
    {
        return None;
    }
    Some(moves)
}

fn admin_key(key: &str, machine: &str) -> bool {
    if let Some((owner, _, _)) = ants_proto::admin_outcome_of(key) {
        return owner.as_str() == machine;
    }
    key.strip_suffix(".moves") == Some(machine)
}

fn operation(row: &Stored) -> ChangeOp {
    if row
        .headers
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case("KV-Operation") && matches!(value.as_str(), "DEL" | "PURGE"))
    {
        ChangeOp::Delete
    } else {
        ChangeOp::Put
    }
}

fn allowed(principal: &Principal, scope: &Scope) -> bool {
    ants_proto::api::route("GET", EVENTS).is_some_and(|route| {
        route.allows_scope_for(
            principal.role,
            scope.as_str(),
            principal.user.id.as_str(),
            principal.assistant_of.as_ref().map(UserId::as_str),
        )
    })
}

fn snapshot(colony: &str, scope: &Scope, entities: Vec<Entity>, watermark: u64) -> impl Iterator<Item = Event> + use<> {
    let history = if Source::of(scope) == Source::Messages {
        let path = match scope.as_str().split_once(':') {
            Some(("thread", id)) => format!("/v1/colonies/{colony}/threads/{id}/messages"),
            Some(("channel", id)) => format!("/v1/colonies/{colony}/channels/{id}/messages"),
            Some(("inbox", _)) => format!("/v1/colonies/{colony}/inbox"),
            _ => format!("/v1/colonies/{colony}/messages"),
        };
        entities.first().map(|entity| format!("{path}?before={}", entity.key))
    } else {
        None
    };
    let mut entities = entities.into_iter().peekable();
    let mut part = 0;
    let scope = scope.clone();
    std::iter::from_fn(move || {
        if part > 0 && entities.peek().is_none() {
            return None;
        }
        let mut chunk = Vec::new();
        let mut size = 0;
        while let Some(entity) = entities.peek() {
            let next = entity.body.as_ref().map_or(0, |body| body.to_string().len());
            if !chunk.is_empty() && (chunk.len() >= SNAPSHOT || size + next > BUFFER / 2) {
                break;
            }
            size += next;
            if let Some(entity) = entities.next() {
                chunk.push(entity);
            }
        }
        let last = entities.peek().is_none();
        let event = Event::Snapshot(Snapshot {
            scope: scope.clone(),
            part,
            last,
            watermark,
            entities: chunk,
            history: history.clone(),
        });
        part += 1;
        Some(event)
    })
}

pub(crate) async fn history(
    js: Option<&jetstream::Context>,
    scope: &Scope,
    principal: &Principal,
    before: Option<Uuid>,
    after: Option<Uuid>,
    limit: usize,
) -> Result<ants_proto::api::Page<ants_proto::api::SequencedMessage>> {
    let head = head(js, Source::Messages).await?;
    if before.is_none() && after.is_none() && (scope.as_str() == "messages" || scope.as_str().starts_with("channel:")) {
        return newest_history(js, scope, principal, limit, head.pos).await;
    }
    let (filter, at) = match scope.as_str().split_once(':') {
        Some(("channel", id)) => (ants_proto::subject::chan_room(&id.parse()?), Position::all()),
        Some(("inbox", id)) => (ants_proto::subject::inbox_of(&id.parse()?), Position::all()),
        Some(("thread", id)) => {
            let thread = id.parse::<ants_proto::ThreadId>()?;
            let at = crate::messaging::thread_start(&thread).map_or_else(Position::all, Position::since);
            (ants_proto::subject::ALL.to_owned(), at)
        }
        _ => (ants_proto::subject::ALL.to_owned(), Position::all()),
    };
    let mut rows = Rows {
        gets: match js.filter(|_| head.pos != 0) {
            Some(js) => Some(Gets::open(js, ants_proto::STREAM, filter, at).await?),
            None => None,
        },
        head: head.pos,
    };
    let mut page = VecDeque::new();
    let mut found = before.is_none() && after.is_none();
    let mut requests = ApprovalRequests::default();
    while let Some(row) = rows.next().await? {
        let Some(entity) =
            scoped_entity(js, scope, Source::Messages, &row, principal, &mut requests, Some(head.pos)).await?
        else {
            continue;
        };
        if before.is_some() && Uuid::parse_str(&entity.key).ok() == before {
            found = true;
            break;
        }
        if !found && after.is_some() {
            if Uuid::parse_str(&entity.key).ok() == after {
                found = true;
            }
            continue;
        }
        let Some(body) = serde_json::from_slice::<Message>(&row.payload).ok() else { continue };
        page.push_back((entity.key, entity.rev, body, row.stored_at));
        if after.is_some() && page.len() > limit {
            break;
        }
        if after.is_none() && page.len() > limit + 1 {
            page.pop_front();
        }
    }
    if !found {
        return Ok(ants_proto::api::Page { items: Vec::new(), next_cursor: None });
    }
    let more = page.len() > limit;
    if more {
        if after.is_some() {
            page.pop_back();
        } else {
            page.pop_front();
        }
    }
    let next_cursor = if more {
        if after.is_some() {
            page.back().map(|(key, _, _, _)| format!("after:{key}"))
        } else {
            page.front().map(|(key, _, _, _)| key.clone())
        }
    } else {
        None
    };
    Ok(ants_proto::api::Page {
        items: page
            .into_iter()
            .map(|(_, seq, message, stored_at)| ants_proto::api::SequencedMessage {
                message,
                seq,
                stored_at: Some(stored_at),
            })
            .collect(),
        next_cursor,
    })
}

async fn newest_history(
    js: Option<&jetstream::Context>,
    scope: &Scope,
    principal: &Principal,
    limit: usize,
    head: u64,
) -> Result<ants_proto::api::Page<ants_proto::api::SequencedMessage>> {
    let Some(js) = js else {
        return Ok(ants_proto::api::Page { items: Vec::new(), next_cursor: None });
    };
    let filter = if let Some(("channel", id)) = scope.as_str().split_once(':') {
        ants_proto::subject::chan_room(&id.parse()?)
    } else {
        ants_proto::subject::ALL.to_owned()
    };
    let mut page = VecDeque::new();
    let mut requests = ApprovalRequests::default();
    for (start, end) in crate::messaging::newest_windows(head) {
        let mut rows = Rows {
            gets: Some(Gets::open(js, ants_proto::STREAM, filter.clone(), Position::from_seq(start)).await?),
            head: end,
        };
        while let Some(row) = rows.next().await? {
            let Some(entity) =
                scoped_entity(Some(js), scope, Source::Messages, &row, principal, &mut requests, Some(head)).await?
            else {
                continue;
            };
            let Ok(body) = serde_json::from_slice::<Message>(&row.payload) else { continue };
            page.push_back((entity.key, entity.rev, body, row.stored_at));
        }
        if page.len() > limit {
            break;
        }
    }
    let more = page.len() > limit;
    let mut newest = page.into_iter().collect::<Vec<_>>();
    newest.sort_by_key(|(_, seq, _, _)| *seq);
    if more {
        page = newest.into_iter().rev().take(limit + 1).collect();
        page.make_contiguous().reverse();
        page.pop_front();
    } else {
        page = newest.into();
    }
    let next_cursor = more.then(|| page.front().map(|(key, _, _, _)| key.clone())).flatten();
    Ok(ants_proto::api::Page {
        items: page
            .into_iter()
            .map(|(_, seq, message, stored_at)| ants_proto::api::SequencedMessage {
                message,
                seq,
                stored_at: Some(stored_at),
            })
            .collect(),
        next_cursor,
    })
}

fn frame(
    event: &Event,
    cursor: &mut Cursor,
    codec: &CursorCodec,
    pos: Option<ants_proto::api::Position>,
) -> Result<String> {
    if let Some(pos) = pos {
        let scope = match event {
            Event::Snapshot(event) => &event.scope,
            Event::Change(event) => &event.scope,
            _ => return Ok(event.frame(None)?),
        };
        if !scope.ephemeral() {
            cursor.scopes.insert(scope.to_string(), pos);
        }
    }
    if let Event::ResyncRequired(ResyncRequired { scope, .. }) = event {
        cursor.scopes.remove(scope.as_str());
    }
    if event.carries_id() {
        event.frame(Some(&codec.colony(cursor)?)).map_err(Into::into)
    } else {
        event.frame(None).map_err(Into::into)
    }
}

fn resync(scope: &Scope, reason: ResyncReason) -> Event {
    Event::ResyncRequired(ResyncRequired { scope: scope.clone(), reason })
}

pub(crate) fn revoked(reason: &str) -> String {
    Event::Revoked(ants_proto::api::Revoked { reason: reason.into() }).frame(None).expect("revoked event serializes")
}

fn reports(colony: &Colony) -> Vec<Entity> {
    colony
        .reports()
        .into_iter()
        .map(|(rev, value)| Entity {
            kind: EntityKind::Revocation,
            key: value.key.clone(),
            rev,
            body: serde_json::to_value(value).ok(),
        })
        .collect()
}

pub struct Live {
    source: Source,
    js: Option<jetstream::Context>,
    name: String,
    head: u64,
    notices: BoxStream<'static, Notice>,
    _home: Option<Arc<crate::messaging::HomeWatch>>,
}

#[derive(Debug)]
pub(crate) enum Notice {
    Commit,
    Frame(String),
    Home(Entity),
    Failed(String),
    Ended,
}

async fn live(js: Option<&jetstream::Context>, source: Source, head: u64) -> Result<Option<Live>> {
    let Some(js) = js else { return Ok(None) };
    if source == Source::Status {
        let messages = ants_daemon::bus::relayed::subscribe(&js.client(), ants_proto::subject::ALL_STATUS).await?;
        let notices = messages
            .filter_map(|message| async move {
                let status = serde_json::from_slice::<ants_proto::StatusEvent>(&message.payload).ok()?;
                status.check_subject(&message.subject).ok()?;
                Event::Status(Box::new(status)).frame(None).ok().map(Notice::Frame)
            })
            .boxed();
        return Ok(Some(Live { source, js: Some(js.clone()), name: String::new(), head, notices, _home: None }));
    }
    if source == Source::Presence {
        let notices = presence::watch(js).await?;
        return Ok(Some(Live { source, js: Some(js.clone()), name: String::new(), head, notices, _home: None }));
    }
    let Some(stream) = source.stream() else { return Ok(None) };
    let name = format!("sse-{}", Uuid::new_v4());
    let stream = js.get_stream(stream).await?;
    let consumer = stream
        .create_consumer(pull::Config {
            name: Some(name.clone()),
            durable_name: None,
            deliver_policy: DeliverPolicy::ByStartSequence { start_sequence: head + 1 },
            ack_policy: AckPolicy::None,
            filter_subject: if source == Source::Messages {
                String::new()
            } else {
                source.filter().context("live source has no filter")?
            },
            inactive_threshold: Duration::from_secs(10),
            ..Default::default()
        })
        .await?;
    let messages = consumer.messages().await?;
    let notices = futures::stream::unfold(messages, |mut messages| async move {
        loop {
            match messages.next().await {
                Some(Ok(_)) => return Some((Notice::Commit, messages)),
                Some(Err(error))
                    if error.kind() == async_nats::jetstream::consumer::pull::MessagesErrorKind::MissingHeartbeat =>
                {
                    tracing::debug!(%error, "SSE commit notice heartbeat");
                }
                Some(Err(error)) => {
                    return Some((Notice::Failed(error.to_string()), messages));
                }
                None => return None,
            }
        }
    })
    .boxed();
    Ok(Some(Live { source, js: Some(js.clone()), name, head, notices, _home: None }))
}

fn live_home(
    home: Arc<crate::messaging::HomeWatch>,
    receiver: tokio::sync::watch::Receiver<crate::messaging::HomeValue>,
    js: jetstream::Context,
) -> Live {
    Live {
        source: Source::Home,
        js: Some(js),
        name: String::new(),
        head: 0,
        notices: home_notices(receiver),
        _home: Some(home),
    }
}

fn home_notices(receiver: tokio::sync::watch::Receiver<crate::messaging::HomeValue>) -> BoxStream<'static, Notice> {
    let prior = receiver.borrow().current().cloned();
    futures::stream::unfold((receiver, prior), |(mut receiver, mut prior)| async move {
        loop {
            match receiver.changed().await {
                Ok(()) => {
                    let value = receiver.borrow_and_update().current().cloned();
                    if prior == value {
                        continue;
                    }
                    prior = value.clone();
                    match value {
                        Some(Ok(entity)) => return Some((Notice::Home(entity), (receiver, prior))),
                        Some(Err(error)) => return Some((Notice::Failed(error), (receiver, prior))),
                        None => {}
                    }
                }
                Err(_) => return None,
            }
        }
    })
    .boxed()
}

async fn open_home(
    colony: &Arc<Colony>,
    js: &jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    scope: &Scope,
    initial: &mut Initial,
    epoch: bool,
) -> ApiResult<Live> {
    let human = scope
        .home_human()
        .and_then(|human| human.parse::<UserId>().ok())
        .ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    let home = colony.home_watch(js, domain, &human);
    let receiver = home.subscribe();
    if epoch {
        initial.event(resync(scope, ResyncReason::Epoch), None);
    }
    initial.frames.push_back(InitialFrame::Home { scope: scope.clone(), receiver: home.subscribe() });
    Ok(live_home(home, receiver, js.clone()))
}

pub struct Initial {
    frames: VecDeque<InitialFrame>,
    cursor: Cursor,
    ephemeral_positions: BTreeMap<String, ants_proto::api::Position>,
    scopes: Vec<Scope>,
    codec: CursorCodec,
    deadline: tokio::time::Instant,
    metrics: Arc<Metrics>,
    task_milestones: BTreeMap<Scope, BTreeMap<String, Option<Value>>>,
    domain: Option<ants_proto::JsDomain>,
    reads: Arc<tokio::sync::Semaphore>,
}

enum InitialFrame {
    Raw(String),
    Event(Event, Option<ants_proto::api::Position>),
    Advance(String, ants_proto::api::Position),
    Snapshot { source: Source, scope: Scope, info: Head, entities: Vec<Entity> },
    Read { source: Source, scope: Scope, info: Head, task: Read },
    Home { scope: Scope, receiver: tokio::sync::watch::Receiver<crate::messaging::HomeValue> },
    Replay { source: Source, scope: Scope, info: Head, pos: u64 },
    Milestones { source: Source, scope: Scope, info: Head, pos: u64 },
}

struct Read(tokio::task::JoinHandle<Result<(u64, Vec<Entity>)>>);

impl Drop for Read {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Initial {
    fn event(&mut self, event: Event, position: Option<ants_proto::api::Position>) {
        self.frames.push_back(InitialFrame::Event(event, position));
    }
}

fn cursor_codec(
    codec: &CursorCodec,
    colony: &Colony,
    principal: &Principal,
    server: &str,
    token: Option<&str>,
) -> ApiResult<(CursorCodec, String)> {
    let Some(token) = token else { return Ok((codec.clone(), server.to_owned())) };
    if codec.decode_colony(token, server, &colony.key, &principal.cursor()).is_ok() {
        return Ok((codec.clone(), server.to_owned()));
    }
    let fallback = colony.cursor_codec().map_err(unavailable)?;
    if fallback.decode_colony(token, "ants-server", &colony.key, &principal.cursor()).is_ok() {
        return Ok((fallback, "ants-server".into()));
    }
    Ok((codec.clone(), server.to_owned()))
}

pub(crate) fn validate_cursor(
    state: &crate::state::State,
    colony: &Colony,
    principal: &Principal,
    token: Option<&str>,
) -> ApiResult<()> {
    let Some(token) = token else { return Ok(()) };
    let (codec, server) = cursor_codec(&state.cursor, colony, principal, &state.server, Some(token))?;
    codec
        .decode_colony(token, &server, &colony.key, &principal.cursor())
        .map(|_| ())
        .map_err(|_| failure(ErrorCode::InvalidCursor))
}

#[expect(
    clippy::too_many_arguments,
    reason = "the authenticated open carries its cursor and source bindings separately"
)]
pub async fn open(
    colony: &Arc<Colony>,
    js: Option<&jetstream::Context>,
    keeper: Option<&Arc<ants_daemon::tasks::keeper::Keeper>>,
    principal: &Principal,
    token: Option<&str>,
    state: &crate::state::State,
    scopes: Vec<Scope>,
    opened: std::time::Instant,
) -> ApiResult<(Initial, Vec<Live>)> {
    let server = &state.server;
    let (codec, cursor_server) = cursor_codec(&state.cursor, colony, principal, server, token)?;
    let window = state.replay_window;
    let metrics = state.metrics.clone();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3600).saturating_sub(opened.elapsed());
    let mut cursor = match token {
        Some(token) => codec
            .decode_colony(token, &cursor_server, &colony.key, &principal.cursor())
            .map_err(|_| failure(ErrorCode::InvalidCursor))?,
        None => Cursor {
            v: 1,
            epoch: colony.stream_epoch(),
            colony: colony.key.clone(),
            scopes: BTreeMap::new(),
            server: server.into(),
            principal: principal.cursor(),
        },
    };
    cursor
        .scopes
        .retain(|scope, _| scopes.iter().any(|requested| requested.as_str() == scope && !requested.ephemeral()));
    let epoch_changed = token.is_some() && cursor.epoch != colony.stream_epoch();
    let mut initial = Initial {
        frames: VecDeque::new(),
        cursor: cursor.clone(),
        ephemeral_positions: BTreeMap::new(),
        scopes: scopes.clone(),
        codec: codec.clone(),
        deadline,
        metrics,
        task_milestones: BTreeMap::new(),
        domain: state.bus.as_ref().and_then(|bus| bus.js_domain.clone()),
        reads: Arc::new(tokio::sync::Semaphore::new(8)),
    };
    if epoch_changed {
        initial.cursor.epoch = colony.stream_epoch();
        initial.cursor.scopes.clear();
    }
    initial.frames.push_back(InitialFrame::Raw("retry: 1000\n\n".into()));
    if epoch_changed {
        for scope in scopes.iter().filter(|scope| !scope.ephemeral()) {
            initial.event(resync(scope, ResyncReason::Epoch), None);
        }
    }
    let mut live_sources = HashMap::new();
    let mut home_sources = Vec::new();
    let mut home_frames = Vec::new();
    let mut current: HashMap<Source, Head> = HashMap::new();
    let mut ordered = scopes.iter().collect::<Vec<_>>();
    ordered.sort_by_key(|scope| scope.as_str().starts_with("thread:"));
    for scope in ordered {
        if !allowed(principal, scope) {
            return Err(failure(ErrorCode::Forbidden));
        }
        let source = Source::of(scope);
        if source == Source::Status || source == Source::Presence {
            if js.is_some() && !live_sources.contains_key(&source) {
                live_sources.insert(source, 0);
            }
            continue;
        }
        if source == Source::Home {
            if let Some(js) = js {
                let domain = state.bus.as_ref().and_then(|bus| bus.js_domain.as_ref());
                let before = initial.frames.len();
                home_sources.push(open_home(colony, js, domain, scope, &mut initial, false).await?);
                home_frames.extend(initial.frames.drain(before..));
            } else {
                return Err(failure(ErrorCode::Unavailable));
            }
            continue;
        }
        open_scope(colony, js, keeper, principal, scope, &cursor, token.is_some(), window, &mut current, &mut initial)
            .await?;
        if source.stream().is_some()
            && js.is_some()
            && !live_sources.contains_key(&source)
            && let Some(info) = current.get(&source)
        {
            live_sources.insert(source, info.pos);
        }
    }
    group_message_reads(&mut initial, js, principal);
    initial.frames.extend(home_frames);
    initial.cursor.epoch = colony.stream_epoch();
    let mut live_sources_open = home_sources;
    for (source, pos) in live_sources {
        if let Some(source) = live(js, source, pos).await.map_err(unavailable)? {
            live_sources_open.push(source);
        }
    }
    Ok((initial, live_sources_open))
}

fn group_message_reads(initial: &mut Initial, js: Option<&jetstream::Context>, principal: &Principal) {
    let Some(js) = js else { return };
    if initial
        .frames
        .iter()
        .filter(|frame| {
            matches!(frame, InitialFrame::Read { source: Source::Messages, scope, .. } if grouped_message_scope(scope))
        })
        .count()
        < 2
    {
        return;
    }
    let mut senders = BTreeMap::new();
    let mut head = None;
    let closed = Arc::new(tokio::sync::Notify::new());
    for frame in &mut initial.frames {
        let InitialFrame::Read { source: Source::Messages, scope, info, task } = frame else { continue };
        if !grouped_message_scope(scope) {
            continue;
        }
        task.0.abort();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let closed = closed.clone();
        let mut guard = ReadGuard { closed, done: false };
        task.0 = tokio::spawn(async move {
            let value = receiver.await;
            guard.finish();
            value.map_err(|error| anyhow::anyhow!("{error}"))?
        });
        senders.insert(scope.clone(), sender);
        head = Some(info.clone());
    }
    let Some(head) = head else { return };
    let js = js.clone();
    let principal = principal.clone();
    let (metrics, reads) = (initial.metrics.clone(), initial.reads.clone());
    tokio::spawn(async move {
        let mut wait = 1;
        loop {
            let permit = reads.acquire().await.expect("SSE read semaphore is never closed");
            let result = tokio::select! {
                _ = closed.notified() => return,
                result = message_snapshot_group(&js, &mut senders, &principal, &head) => result,
            };
            drop(permit);
            match result {
                Ok(()) => return,
                Err(error) => {
                    metrics.read_failed();
                    tracing::warn!(%error, wait, "retrying grouped SSE snapshot");
                    tokio::time::sleep(Duration::from_secs(wait)).await;
                    wait = (wait * 2).min(30);
                }
            }
        }
    });
}

fn grouped_message_scope(scope: &Scope) -> bool {
    !matches!(scope.as_str().split_once(':'), Some(("inbox" | "channel", _)))
}

struct ReadGuard {
    closed: Arc<tokio::sync::Notify>,
    done: bool,
}

impl ReadGuard {
    fn finish(&mut self) {
        self.done = true;
    }
}

impl Drop for ReadGuard {
    fn drop(&mut self) {
        if !self.done {
            self.closed.notify_one();
        }
    }
}

#[expect(clippy::too_many_arguments, reason = "opening one scope binds its principal, keeper and cursor state")]
async fn open_scope(
    colony: &Arc<Colony>,
    js: Option<&jetstream::Context>,
    keeper: Option<&Arc<ants_daemon::tasks::keeper::Keeper>>,
    principal: &Principal,
    scope: &Scope,
    cursor: &Cursor,
    resumed: bool,
    window: Duration,
    current: &mut HashMap<Source, Head>,
    initial: &mut Initial,
) -> ApiResult<()> {
    let source = Source::of(scope);
    let info = match current.get(&source) {
        Some(info) => info.clone(),
        None => {
            let info = source_head(js, source, colony).await.map_err(unavailable)?;
            current.insert(source, info.clone());
            info
        }
    };
    if scope.ephemeral() {
        initial.ephemeral_positions.insert(scope.to_string(), source.position(info.incarnation.clone(), info.pos));
    }
    let previous = if resumed && cursor.epoch == colony.stream_epoch() && !scope.ephemeral() {
        cursor.scopes.get(scope.as_str())
    } else {
        None
    };
    let reason = reason(js, source, &info, previous, false, window).await.map_err(unavailable)?;
    if let Some(reason) = reason {
        initial.event(resync(scope, reason), None);
    }
    if source == Source::Home || previous.is_none() || reason.is_some() {
        if js.is_some() {
            let (colony, js, keeper, principal, scope_owned, info_owned, domain) = (
                colony.clone(),
                js.cloned(),
                keeper.cloned(),
                principal.clone(),
                scope.clone(),
                info.clone(),
                initial.domain.clone(),
            );
            let metrics = initial.metrics.clone();
            let reads = initial.reads.clone();
            let task = tokio::spawn(async move {
                let mut wait = 1;
                loop {
                    let permit = reads.acquire().await.expect("SSE read semaphore is never closed");
                    let result = scope_snapshot(
                        &colony,
                        js.as_ref(),
                        keeper.as_deref(),
                        &principal,
                        &scope_owned,
                        &info_owned,
                        domain.as_ref(),
                    )
                    .await;
                    drop(permit);
                    match result {
                        Ok(value) => return Ok(value),
                        Err(error) => {
                            metrics.read_failed();
                            tracing::warn!(%scope_owned, %error, wait, "retrying initial SSE snapshot");
                            tokio::time::sleep(Duration::from_secs(wait)).await;
                            wait = (wait * 2).min(30);
                        }
                    }
                }
            });
            initial.frames.push_back(InitialFrame::Read { source, scope: scope.clone(), info, task: Read(task) });
        } else {
            let (head, entities) =
                scope_snapshot(colony, js, keeper.map(AsRef::as_ref), principal, scope, &info, initial.domain.as_ref())
                    .await
                    .map_err(unavailable)?;
            milestone_cache(initial, scope, &entities);
            initial.frames.push_back(InitialFrame::Snapshot {
                source,
                scope: scope.clone(),
                info: Head { pos: head, ..info.clone() },
                entities,
            });
        }
    } else if let Some(previous) = previous {
        if matches!(scope.as_str().split(':').next(), Some("milestones" | "milestone")) {
            if info.pos > previous.pos {
                initial.frames.push_back(InitialFrame::Milestones {
                    source,
                    scope: scope.clone(),
                    info: info.clone(),
                    pos: previous.pos,
                });
            } else {
                initial.frames.push_back(InitialFrame::Advance(
                    scope.to_string(),
                    source.position(info.incarnation.clone(), info.pos),
                ));
            }
        } else {
            resume(colony, source, scope, &info, previous.pos, initial).map_err(unavailable)?;
        }
    }
    Ok(())
}

fn milestone_cache(initial: &mut Initial, scope: &Scope, entities: &[Entity]) {
    if matches!(scope.as_str().split(':').next(), Some("milestones" | "milestone")) {
        initial
            .task_milestones
            .insert(scope.clone(), entities.iter().map(|entity| (entity.key.clone(), entity.body.clone())).collect());
    }
}

async fn scope_snapshot(
    colony: &Colony,
    js: Option<&jetstream::Context>,
    keeper: Option<&ants_daemon::tasks::keeper::Keeper>,
    principal: &Principal,
    scope: &Scope,
    info: &Head,
    domain: Option<&ants_proto::JsDomain>,
) -> Result<(u64, Vec<Entity>)> {
    if crate::tasks::is_scope(scope) && keeper.is_some() {
        return crate::tasks::projection_at(keeper, principal, scope).await;
    }
    if crate::tasks::is_scope(scope) && js.is_none() {
        return Ok((info.pos, Vec::new()));
    }
    Ok((
        info.pos,
        fresh(colony, (js, &mut ApprovalRequests::default()), domain, Source::of(scope), scope, principal, info)
            .await?,
    ))
}

pub(crate) async fn reason(
    js: Option<&jetstream::Context>,
    source: Source,
    info: &Head,
    previous: Option<&ants_proto::api::Position>,
    epoch: bool,
    window: Duration,
) -> Result<Option<ResyncReason>> {
    if epoch {
        return Ok(Some(ResyncReason::Epoch));
    }
    if let Some(previous) = previous {
        if previous.source != source.position(info.incarnation.clone(), 0).source {
            return Ok(Some(ResyncReason::Source));
        }
        if previous.pos > info.pos {
            return Ok(Some(ResyncReason::Gap));
        }
        if previous.pos > 0 && source.stream().is_some() && js.is_some() {
            return match exact(js, source, previous.pos).await? {
                Some(stored_at)
                    if Utc::now().signed_duration_since(stored_at).to_std().unwrap_or_default() > window =>
                {
                    Ok(Some(ResyncReason::StaleCursor))
                }
                None => Ok(Some(ResyncReason::Gap)),
                _ => Ok(None),
            };
        }
    }
    Ok(None)
}

pub(crate) async fn fresh(
    colony: &Colony,
    (js, requests): (Option<&jetstream::Context>, &mut ApprovalRequests),
    domain: Option<&ants_proto::JsDomain>,
    source: Source,
    scope: &Scope,
    principal: &Principal,
    info: &Head,
) -> Result<Vec<Entity>> {
    if scope.ephemeral() && scope.as_str() == "reactions" {
        return Ok(Vec::new());
    }
    if crate::trails::is_trail_scope(scope.as_str()) {
        let Some(js) = js else { return Ok(Vec::new()) };
        let kv = ants_daemon::records::direct_kv::DirectKv::whole(js, domain, ants_proto::TRAIL_RUNS_BUCKET).await?;
        return Ok(crate::trails::snapshot(&kv, scope).await?.0.entities);
    }
    if source == Source::Revocations {
        return Ok(reports(colony));
    }
    if source == Source::Home {
        if let Some(js) = js
            && scope.home_human().is_some()
        {
            let entity = crate::messaging::home_snapshot(js, domain, principal, colony, scope)
                .await
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            return Ok(vec![entity]);
        }
        return Ok(Vec::new());
    }
    if source == Source::Messages {
        return message_snapshot(js, scope, principal, requests, info).await;
    }
    if let Source::Kv(bucket) = source {
        let Some(js) = js else { return Ok(Vec::new()) };
        let kv = ants_daemon::records::direct_kv::DirectKv::whole(js, domain, bucket).await?;
        let latest = kv.lasts_through(">", info.pos).await?;
        let mut entities = Vec::new();
        for entry in latest.messages {
            let row = Stored {
                seq: entry.seq,
                stored_at: Utc::now(),
                subject: ants_proto::subject::kv(bucket, &entry.key),
                headers: if entry.value.is_none() { vec![("KV-Operation".into(), "DEL".into())] } else { Vec::new() },
                payload: entry.value.unwrap_or_default(),
            };
            if operation(&row) == ChangeOp::Put
                && let Some(entity) =
                    scoped_entity(Some(js), scope, source, &row, principal, requests, Some(info.pos)).await?
            {
                entities.push(entity);
            }
        }
        entities.sort_by(|a, b| a.key.cmp(&b.key));
        return Ok(entities);
    }
    let mut latest = BTreeMap::new();
    let mut rows = Rows::scoped(js, source, scope, 0, info.pos).await?;
    while let Some(row) = rows.next().await? {
        if let Some(entity) = scoped_entity(js, scope, source, &row, principal, requests, Some(info.pos)).await? {
            latest.insert(entity.key.clone(), (entity, operation(&row)));
        }
    }
    Ok(latest.into_values().filter_map(|(entity, op)| (op == ChangeOp::Put).then_some(entity)).collect())
}

async fn message_snapshot(
    js: Option<&jetstream::Context>,
    scope: &Scope,
    principal: &Principal,
    requests: &mut ApprovalRequests,
    info: &Head,
) -> Result<Vec<Entity>> {
    let mut messages = BTreeMap::new();
    let mut end = info.pos;
    let mut window = 256;
    let floor = message_floor(js).await?;
    while end >= floor {
        let start = end.saturating_sub(window - 1).max(floor);
        let mut rows = Rows::scoped(js, Source::Messages, scope, start - 1, end).await?;
        let mut batch = Vec::new();
        while let Some(row) = rows.next().await? {
            batch.push(row);
        }
        for row in batch.into_iter().rev() {
            if let Some(entity) =
                scoped_entity(js, scope, Source::Messages, &row, principal, requests, Some(info.pos)).await?
            {
                messages.insert(row.seq, entity);
                if messages.len() == 100 {
                    return Ok(messages.into_values().collect());
                }
            }
        }
        if start == floor {
            break;
        }
        end = start - 1;
        window = window.saturating_mul(2).min(4096);
    }
    Ok(messages.into_values().collect())
}

async fn message_floor(js: Option<&jetstream::Context>) -> Result<u64> {
    let Some(js) = js else { return Ok(1) };
    let stream = js.get_stream(ants_proto::STREAM).await?;
    Ok(stream.get_info().await?.state.first_sequence.max(1))
}

type SnapshotSender = tokio::sync::oneshot::Sender<Result<(u64, Vec<Entity>)>>;
type SnapshotRead = (Source, Scope, Head, Result<Result<(u64, Vec<Entity>)>, tokio::task::JoinError>);
type ReplayRead = (Source, Scope, Head, Result<Vec<(Event, ants_proto::api::Position)>>);

async fn message_snapshot_group(
    js: &jetstream::Context,
    senders: &mut BTreeMap<Scope, SnapshotSender>,
    principal: &Principal,
    info: &Head,
) -> Result<()> {
    let mut messages = senders.keys().map(|scope| (scope.clone(), BTreeMap::new())).collect::<BTreeMap<_, _>>();
    let mut requests = ApprovalRequests::default();
    let mut end = info.pos;
    let mut window = 256;
    let floor = message_floor(Some(js)).await?;
    while end >= floor {
        let start = end.saturating_sub(window - 1).max(floor);
        let mut rows = Rows::open(Some(js), Source::Messages, start - 1, end).await?;
        let mut batch = Vec::new();
        while let Some(row) = rows.next().await? {
            batch.push(row);
        }
        for row in batch.into_iter().rev() {
            for (scope, entities) in &mut messages {
                if entities.len() == 100 {
                    continue;
                }
                if let Some(entity) =
                    scoped_entity(Some(js), scope, Source::Messages, &row, principal, &mut requests, Some(info.pos))
                        .await?
                {
                    entities.insert(row.seq, entity);
                    if entities.len() == 100
                        && let Some(sender) = senders.remove(scope)
                    {
                        let _ = sender.send(Ok((info.pos, entities.values().cloned().collect())));
                    }
                }
            }
            if senders.is_empty() {
                return Ok(());
            }
        }
        if start == floor {
            break;
        }
        end = start - 1;
        window = window.saturating_mul(2).min(4096);
    }
    for (scope, entities) in messages {
        if let Some(sender) = senders.remove(&scope) {
            let _ = sender.send(Ok((info.pos, entities.into_values().collect())));
        }
    }
    Ok(())
}

fn replay(colony: &Colony, source: Source, scope: &Scope, info: &Head, pos: u64, initial: &mut Initial) -> Result<()> {
    if source == Source::Revocations {
        for (rev, value) in colony.reports().into_iter().filter(|(rev, _)| *rev > pos) {
            let event = Event::Change(Change {
                scope: scope.clone(),
                kind: EntityKind::Revocation,
                key: value.key.clone(),
                rev,
                op: ChangeOp::Put,
                body: serde_json::to_value(value).ok(),
            });
            initial.event(event, Some(source.position(info.incarnation.clone(), rev)));
        }
    }
    Ok(())
}

fn resume(colony: &Colony, source: Source, scope: &Scope, info: &Head, pos: u64, initial: &mut Initial) -> Result<()> {
    if source == Source::Revocations {
        replay(colony, source, scope, info, pos, initial)?;
        initial
            .frames
            .push_back(InitialFrame::Advance(scope.to_string(), source.position(info.incarnation.clone(), info.pos)));
    } else {
        initial.frames.push_back(InitialFrame::Replay { source, scope: scope.clone(), info: info.clone(), pos });
    }
    Ok(())
}

async fn replay_events(
    colony: Arc<Colony>,
    principal: Principal,
    js: Option<jetstream::Context>,
    source: Source,
    scope: Scope,
    info: Head,
    pos: u64,
) -> Result<Vec<(Event, ants_proto::api::Position)>> {
    let mut rows = Rows::scoped(js.as_ref(), source, &scope, pos, info.pos).await?;
    let mut requests = ApprovalRequests::default();
    let mut events = Vec::new();
    while let Some(row) = rows.next().await? {
        if colony.check(&principal).is_err() {
            break;
        }
        let Some(entity) =
            scoped_entity(js.as_ref(), &scope, source, &row, &principal, &mut requests, Some(info.pos)).await?
        else {
            continue;
        };
        let op = operation(&row);
        let event = Event::Change(Change {
            scope: scope.clone(),
            kind: entity.kind,
            key: entity.key,
            rev: entity.rev,
            op,
            body: (op == ChangeOp::Put).then_some(entity.body).flatten(),
        });
        events.push((event, source.position(info.incarnation.clone(), row.seq)));
        tokio::task::yield_now().await;
    }
    Ok(events)
}

async fn milestone_events(
    js: Option<jetstream::Context>,
    keeper: Option<Arc<ants_daemon::tasks::keeper::Keeper>>,
    principal: Principal,
    source: Source,
    scope: Scope,
    info: Head,
    previous: u64,
) -> Result<Vec<(Event, ants_proto::api::Position)>> {
    let mut rows = Rows::open(js.as_ref(), source, previous, info.pos).await?;
    let mut replay = crate::tasks::milestone_replay(keeper.as_deref(), &principal, &scope, previous).await?;
    let mut old = crate::tasks::milestone_snapshot(previous, &replay)?
        .into_iter()
        .map(|entity| (entity.key, entity.body))
        .collect::<BTreeMap<_, _>>();
    let mut last = previous;
    let mut output = Vec::new();
    while let Some(row) = rows.next().await? {
        replay.take(&row);
        let key = ants_proto::subject::kv_key(ants_proto::TASKS_BUCKET, &row.subject);
        let milestone = key
            .and_then(|key| key.strip_prefix(ants_proto::MILESTONE_KEYS))
            .and_then(|id| id.parse::<ants_proto::MilestoneId>().ok());
        if key.is_none()
            || (milestone.is_none()
                && key != Some(ants_proto::FOCUS_KEY)
                && !ants_proto::TaskId::from_key(key.unwrap_or_default()).is_ok())
        {
            last = row.seq;
            continue;
        }
        let entities = crate::tasks::milestone_snapshot(row.seq, &replay)?;
        let seen = entities.iter().map(|entity| (entity.key.clone(), entity.body.clone())).collect::<BTreeMap<_, _>>();
        let mut events = Vec::new();
        if milestone
            .as_ref()
            .is_some_and(|id| scope.as_str().strip_prefix("milestone:").is_none_or(|only| only == id.as_str()))
        {
            for entity in entities {
                events.push(Event::Change(Change {
                    scope: scope.clone(),
                    kind: entity.kind,
                    key: entity.key,
                    rev: row.seq,
                    op: ChangeOp::Put,
                    body: entity.body,
                }));
            }
        } else if milestone.is_none() {
            for entity in entities {
                if old.get(&entity.key) != Some(&entity.body) {
                    events.push(Event::Change(Change {
                        scope: scope.clone(),
                        kind: entity.kind,
                        key: entity.key,
                        rev: row.seq,
                        op: ChangeOp::Put,
                        body: entity.body,
                    }));
                }
            }
        }
        for key in old.keys().filter(|key| !seen.contains_key(*key)) {
            events.push(Event::Change(Change {
                scope: scope.clone(),
                kind: EntityKind::Milestone,
                key: key.clone(),
                rev: row.seq,
                op: ChangeOp::Delete,
                body: None,
            }));
        }
        let count = events.len();
        for (index, event) in events.into_iter().enumerate() {
            let pos = if index + 1 == count { row.seq } else { last };
            output.push((event, source.position(info.incarnation.clone(), pos)));
        }
        old = seen;
        last = row.seq;
        tokio::task::yield_now().await;
    }
    Ok(output)
}

async fn retry_replay<F, Fut>(
    scope: &Scope,
    metrics: &Metrics,
    reads: &Arc<tokio::sync::Semaphore>,
    mut read: F,
) -> Result<Vec<(Event, ants_proto::api::Position)>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<(Event, ants_proto::api::Position)>>>,
{
    let mut wait = 1;
    loop {
        let permit = reads.acquire().await.expect("SSE read semaphore is never closed");
        let result = read().await;
        drop(permit);
        match result {
            Ok(events) => return Ok(events),
            Err(error) => {
                metrics.read_failed();
                tracing::warn!(%scope, %error, wait, "retrying initial SSE replay");
                tokio::time::sleep(Duration::from_secs(wait)).await;
                wait = (wait * 2).min(30);
            }
        }
    }
}

fn unavailable(error: impl std::fmt::Display) -> Box<ants_proto::api::Problem> {
    tracing::error!(%error, "reading service SSE sources");
    failure(ErrorCode::Unavailable)
}

pub struct Engine {
    colony: Arc<Colony>,
    principal: Principal,
    revoked: crate::state::Receiver,
    live: Vec<Live>,
    initial: Initial,
    output: mpsc::UnboundedSender<String>,
    size: Arc<AtomicUsize>,
    drain: Arc<Notify>,
    pending: VecDeque<String>,
    closed: bool,
    keeper: Option<Arc<ants_daemon::tasks::keeper::Keeper>>,
    homes: HashMap<String, Entity>,
    pending_homes: HashSet<String>,
    home_initials: FuturesUnordered<BoxFuture<'static, (Scope, ApiResult<Entity>)>>,
    home_notices: Option<BoxStream<'static, Notice>>,
    reads: FuturesUnordered<BoxFuture<'static, SnapshotRead>>,
    replays: FuturesUnordered<BoxFuture<'static, ReplayRead>>,
    ready: HashSet<String>,
    approvals: ApprovalRequests,
    _presence: Vec<presence::Lease>,
}

impl Engine {
    #[expect(clippy::too_many_arguments, reason = "the engine owns transport, cursor and task projection separately")]
    pub fn new(
        colony: Arc<Colony>,
        principal: Principal,
        revoked: crate::state::Receiver,
        live: Vec<Live>,
        initial: Initial,
        output: mpsc::UnboundedSender<String>,
        capacity: (Arc<AtomicUsize>, Arc<Notify>),
        keeper: Option<Arc<ants_daemon::tasks::keeper::Keeper>>,
        presence: Vec<presence::Lease>,
    ) -> Self {
        let (size, drain) = capacity;
        Self {
            colony,
            principal,
            revoked,
            live,
            initial,
            output,
            size,
            drain,
            pending: VecDeque::new(),
            closed: false,
            keeper,
            homes: HashMap::new(),
            pending_homes: HashSet::new(),
            home_initials: FuturesUnordered::new(),
            home_notices: None,
            reads: FuturesUnordered::new(),
            replays: FuturesUnordered::new(),
            ready: HashSet::new(),
            approvals: ApprovalRequests::default(),
            _presence: presence,
        }
    }

    pub async fn run(mut self) {
        let mut notices = Vec::new();
        let mut cleanup = Vec::new();
        for live in &mut self.live {
            let source = live.source;
            cleanup.push((live.js.clone(), live.source, live.name.clone()));
            let stream = std::mem::replace(&mut live.notices, futures::stream::empty().boxed());
            if source == Source::Home {
                self.home_notices = Some(stream.chain(futures::stream::once(async { Notice::Ended })).boxed());
                continue;
            }
            notices.push(
                stream
                    .map(move |notice| (source, notice))
                    .chain(futures::stream::once(async move { (source, Notice::Ended) }))
                    .boxed(),
            );
        }
        let mut notices = futures::stream::select_all(notices);
        let mut ticks = tokio::time::interval(Duration::from_secs(15));
        ticks.tick().await;
        self.initial_frames().await;
        while !self.closed {
            if let Some(frame) = self.pending.pop_front() {
                if !self.notice(frame).await {
                    break;
                }
                continue;
            }
            tokio::select! {
                _ = self.output.closed() => break,
                _ = tokio::time::sleep_until(self.initial.deadline) => break,
                _ = ticks.tick() => { if !self.send(": keepalive\n\n".into()).await { break; } }
                Some(read) = self.reads.next() => if !self.initial_read(read).await { break; },
                Some(read) = self.replays.next() => if !self.initial_replay(read).await { break; },
                Some((scope, entity)) = self.home_initials.next() => {
                    if !self.initial_home(scope, entity).await { break; }
                }
                Some(notice) = async { match self.home_notices.as_mut() { Some(stream) => stream.next().await, None => std::future::pending().await } } => {
                    if !self.home_notice(notice).await { break; }
                }
                notice = self.revoked.recv() => match notice {
                    Ok(Some(frame)) => { if !self.notice(frame).await { break; } }
                    Ok(None) | Err(broadcast::error::RecvError::Closed) => break,
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if !self.slow(None).await { break; } break;
                    }
                },
                Some((source, notice)) = notices.next() => {
                    match notice {
                        Notice::Frame(frame) => if !self.send(frame).await { break; },
                        Notice::Home(entity) => if let Err(error) = self.home(entity).await {
                            tracing::error!(%error, "delivering Home SSE");
                            break;
                        },
                        Notice::Commit => if let Err(error) = self.deliver(source, false).await {
                            tracing::error!(%error, "delivering SSE");
                            break;
                        },
                        Notice::Ended => {
                            tracing::warn!(?source, "SSE source ended");
                            break;
                        }
                        Notice::Failed(error) => {
                            tracing::warn!(?source, %error, "SSE source failed");
                            break;
                        }
                    }
                }
            }
        }
        for (js, source, name) in cleanup {
            if let Some(js) = js
                && let Some(stream) = source.stream()
                && let Ok(stream) = js.get_stream(stream).await
                && let Err(error) = stream.delete_consumer(&name).await
            {
                tracing::debug!(%error, "deleting SSE consumer");
            }
        }
        self.initial.metrics.close();
    }

    async fn initial_read(&mut self, (source, scope, info, result): SnapshotRead) -> bool {
        let (head, entities) = match result {
            Ok(Ok(value)) => value,
            Ok(Err(error)) => {
                tracing::error!(%error, "reading initial SSE");
                return false;
            }
            Err(error) => {
                tracing::error!(%error, "joining initial SSE");
                return false;
            }
        };
        milestone_cache(&mut self.initial, &scope, &entities);
        if !self.snapshot(source, &scope, &Head { pos: head, ..info }, entities).await {
            return false;
        }
        self.ready.insert(scope.to_string());
        if source.stream().is_some()
            && let Err(error) = self.deliver(source, true).await
        {
            tracing::error!(%error, "catching up initial SSE");
            return false;
        }
        true
    }

    async fn initial_replay(&mut self, (source, scope, info, result): ReplayRead) -> bool {
        let events = match result {
            Ok(events) => events,
            Err(error) => {
                tracing::error!(%error, "replaying initial SSE");
                return false;
            }
        };
        for (event, pos) in events {
            match frame(&event, &mut self.initial.cursor, &self.initial.codec, Some(pos)) {
                Ok(frame) => {
                    if !self.send(frame).await {
                        return false;
                    }
                }
                Err(error) => {
                    tracing::error!(%error, "framing replay SSE");
                    return false;
                }
            }
        }
        self.initial.cursor.scopes.insert(scope.to_string(), source.position(info.incarnation.clone(), info.pos));
        self.ready.insert(scope.to_string());
        if let Err(error) = self.deliver(source, true).await {
            tracing::error!(%error, "catching up replay SSE");
            return false;
        }
        true
    }

    async fn initial_home(&mut self, scope: Scope, entity: ApiResult<Entity>) -> bool {
        self.pending_homes.remove(scope.as_str());
        match entity {
            Ok(entity) => {
                if !self.snapshot(Source::Home, &scope, &Head::local(), vec![entity]).await {
                    return false;
                }
                self.ready.insert(scope.to_string());
            }
            Err(error) => {
                tracing::error!(?error, "reading initial Home SSE");
                self.initial.metrics.read_failed();
                self.pending_homes.insert(scope.to_string());
                self.retry_home(&scope);
            }
        }
        true
    }

    async fn home_notice(&mut self, notice: Notice) -> bool {
        match notice {
            Notice::Home(entity) => {
                if let Err(error) = self.home(entity).await {
                    tracing::error!(%error, "delivering Home SSE");
                    return false;
                }
            }
            Notice::Ended | Notice::Failed(_) if !self.pending_homes.is_empty() => {
                if let Some(scope) = self.pending_homes.iter().next().cloned().and_then(|scope| Scope::new(&scope).ok())
                {
                    self.retry_home(&scope);
                }
            }
            Notice::Ended | Notice::Failed(_) => {
                tracing::warn!(?notice, "SSE Home source ended");
                return false;
            }
            _ => {}
        }
        true
    }

    async fn initial_frames(&mut self) {
        for part in std::mem::take(&mut self.initial.frames) {
            if tokio::time::Instant::now() >= self.initial.deadline {
                self.closed = true;
                return;
            }
            let frame = match part {
                InitialFrame::Raw(frame) => frame,
                InitialFrame::Snapshot { source, scope, info, entities } => {
                    if !self.snapshot(source, &scope, &info, entities).await {
                        return;
                    }
                    continue;
                }
                InitialFrame::Read { source, scope, info, mut task } => {
                    self.reads.push(Box::pin(async move {
                        let result = (&mut task.0).await;
                        (source, scope, info, result)
                    }));
                    continue;
                }
                InitialFrame::Home { scope, mut receiver } => {
                    self.pending_homes.insert(scope.to_string());
                    self.home_initials.push(Box::pin(async move {
                        let entity = crate::messaging::HomeWatch::read(&mut receiver).await;
                        (scope, entity)
                    }));
                    continue;
                }
                InitialFrame::Replay { source, scope, info, pos } => {
                    let js = self.live.iter().find(|live| live.source == source).and_then(|live| live.js.clone());
                    let colony = self.colony.clone();
                    let principal = self.principal.clone();
                    let (metrics, reads) = (self.initial.metrics.clone(), self.initial.reads.clone());
                    self.replays.push(Box::pin(async move {
                        let result = retry_replay(&scope, &metrics, &reads, || {
                            replay_events(
                                colony.clone(),
                                principal.clone(),
                                js.clone(),
                                source,
                                scope.clone(),
                                info.clone(),
                                pos,
                            )
                        })
                        .await;
                        (source, scope, info, result)
                    }));
                    continue;
                }
                InitialFrame::Milestones { source, scope, info, pos } => {
                    let js = self.live.iter().find(|live| live.source == source).and_then(|live| live.js.clone());
                    let keeper = self.keeper.clone();
                    let principal = self.principal.clone();
                    let (metrics, reads) = (self.initial.metrics.clone(), self.initial.reads.clone());
                    self.replays.push(Box::pin(async move {
                        let result = retry_replay(&scope, &metrics, &reads, || {
                            milestone_events(
                                js.clone(),
                                keeper.clone(),
                                principal.clone(),
                                source,
                                scope.clone(),
                                info.clone(),
                                pos,
                            )
                        })
                        .await;
                        (source, scope, info, result)
                    }));
                    continue;
                }
                InitialFrame::Event(event, pos) => {
                    match frame(&event, &mut self.initial.cursor, &self.initial.codec, pos) {
                        Ok(frame) => frame,
                        Err(error) => {
                            tracing::error!(%error, "framing initial SSE");
                            self.closed = true;
                            return;
                        }
                    }
                }
                InitialFrame::Advance(scope, pos) => {
                    self.ready.insert(scope.clone());
                    if self.initial.scopes.iter().any(|requested| requested.as_str() == scope && requested.ephemeral())
                    {
                        self.initial.ephemeral_positions.insert(scope, pos);
                    } else {
                        self.initial.cursor.scopes.insert(scope, pos);
                    }
                    continue;
                }
            };
            if !self.send(frame).await {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    fn retry_home(&mut self, scope: &Scope) {
        let Some(live) = self.live.iter_mut().find(|live| live.source == Source::Home) else { return };
        let Some(js) = &live.js else { return };
        let Some(human) = scope.home_human().and_then(|human| human.parse::<ants_proto::UserId>().ok()) else {
            return;
        };
        let home = if live._home.as_ref().is_some_and(|home| !home.ended()) {
            live._home.as_ref().expect("home checked").clone()
        } else {
            let home = self.colony.home_watch(js, self.initial.domain.as_ref(), &human);
            live._home = Some(home.clone());
            self.home_notices = Some(home_notices(home.subscribe()));
            home
        };
        let mut receiver = home.subscribe();
        let scope = scope.clone();
        self.home_initials.push(Box::pin(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let entity = crate::messaging::HomeWatch::read(&mut receiver).await;
            (scope, entity)
        }));
    }

    async fn snapshot(&mut self, source: Source, scope: &Scope, info: &Head, entities: Vec<Entity>) -> bool {
        if source == Source::Home {
            for entity in &entities {
                self.homes.insert(scope.to_string(), entity.clone());
            }
        }
        let info = if source == Source::Home {
            Head { pos: entities.first().map_or(0, |entity| entity.rev), ..info.clone() }
        } else {
            info.clone()
        };
        for event in snapshot(&self.colony.key, scope, entities, info.pos) {
            let pos = event.carries_id().then(|| source.position(info.incarnation.clone(), info.pos));
            match frame(&event, &mut self.initial.cursor, &self.initial.codec, pos) {
                Ok(frame) => {
                    if !self.send(frame).await {
                        self.closed = true;
                        return false;
                    }
                    tokio::task::yield_now().await;
                }
                Err(error) => {
                    tracing::error!(%error, "framing initial SSE");
                    self.closed = true;
                    return false;
                }
            }
        }
        true
    }

    async fn row(&mut self, rows: &mut Rows) -> Result<Option<Stored>> {
        if self.output.is_closed() {
            self.closed = true;
            return Ok(None);
        }
        tokio::select! {
            _ = self.output.closed() => { self.closed = true; Ok(None) }
            result = rows.next() => result,
        }
    }

    async fn notice(&mut self, frame: String) -> bool {
        if frame.starts_with("event: change\n") {
            if let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: "))
                && let Ok(change) = serde_json::from_str::<Change>(data)
                && let Some(scope) = self.initial.scopes.iter().find(|scope| scope.as_str() == "revocations")
            {
                let event = Event::Change(Change { scope: scope.clone(), ..change });
                let pos = Source::Revocations.position("service".into(), change.rev);
                if let Ok(frame) =
                    crate::events::frame(&event, &mut self.initial.cursor, &self.initial.codec, Some(pos))
                {
                    return self.send(frame).await;
                }
            }
            true
        } else if frame.starts_with("event: resync_required\n") {
            let scope = frame
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .and_then(|data| serde_json::from_str::<ResyncRequired>(data).ok())
                .map(|event| event.scope);
            self.slow(scope.as_ref().map(Scope::as_str)).await
        } else {
            let revoked = frame.starts_with("event: revoked\n");
            if !self.emit(frame) || revoked {
                self.closed = true;
                return false;
            }
            true
        }
    }

    async fn send(&mut self, frame: String) -> bool {
        let len = frame.len();
        if self.colony.check(&self.principal).is_err() {
            let terminal = (self.revoked.terminal())().unwrap_or_else(|| revoked("revoked"));
            self.emit(terminal);
            self.closed = true;
            return false;
        }
        let reserved = loop {
            if tokio::time::Instant::now() >= self.initial.deadline {
                self.closed = true;
                return false;
            }
            let drain = self.drain.clone();
            let notified = drain.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self
                .size
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |size| {
                    (size + len <= BUFFER - 8192).then_some(size + len)
                })
                .is_ok()
            {
                break true;
            }
            tokio::select! {
                _ = &mut notified => {}
                _ = tokio::time::sleep_until(self.initial.deadline) => { self.closed = true; return false; }
                _ = self.output.closed() => { self.closed = true; break false; }
                notice = self.revoked.recv() => match notice {
                    Ok(Some(frame)) if frame.starts_with("event: revoked\n") => {
                        self.emit(frame);
                        self.closed = true;
                        break false;
                    }
                    Ok(Some(frame)) => self.pending.push_back(frame),
                    Ok(None) | Err(broadcast::error::RecvError::Closed) => { self.closed = true; break false; }
                    Err(broadcast::error::RecvError::Lagged(_)) => { self.slow(None).await; break false; }
                },
                _ = tokio::time::sleep(Duration::from_secs(5)) => break false,
            }
        };
        if !reserved {
            if self.closed {
                return false;
            }
            let scope = frame
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .and_then(|data| serde_json::from_str::<Value>(data).ok())
                .and_then(|data| data.get("scope").and_then(Value::as_str).map(str::to_owned));
            return self.slow(scope.as_deref()).await;
        }
        if self.output.send(frame).is_err() {
            self.size.fetch_sub(len, Ordering::Relaxed);
            self.closed = true;
            return false;
        }
        #[cfg(test)]
        self.initial.metrics.frame();
        true
    }

    fn emit(&self, frame: String) -> bool {
        let len = frame.len();
        self.size.fetch_add(len, Ordering::Relaxed);
        if self.output.send(frame).is_err() {
            self.size.fetch_sub(len, Ordering::Relaxed);
            return false;
        }
        #[cfg(test)]
        self.initial.metrics.frame();
        true
    }

    async fn slow(&mut self, target: Option<&str>) -> bool {
        self.initial.metrics.slow();
        for scope in &self.initial.scopes {
            if matches!(Source::of(scope), Source::Status | Source::Presence)
                || target.is_some_and(|target| scope.as_str() != target)
            {
                continue;
            }
            let event = resync(scope, ResyncReason::SlowConsumer);
            if let Ok(frame) = frame(&event, &mut self.initial.cursor, &self.initial.codec, None) {
                self.emit(frame);
            }
        }
        self.closed = true;
        false
    }

    fn revoke(&mut self) {
        let terminal = (self.revoked.terminal())().unwrap_or_else(|| revoked("revoked"));
        self.emit(terminal);
        self.closed = true;
    }

    async fn home(&mut self, entity: Entity) -> Result<()> {
        for scope in self.initial.scopes.clone().iter().filter(|scope| Source::of(scope) == Source::Home) {
            if self.colony.check(&self.principal).is_err() {
                return Ok(());
            }
            if scope.home_human() != Some(entity.key.as_str()) {
                continue;
            }
            if self.pending_homes.contains(scope.as_str()) {
                continue;
            }
            if self.homes.get(scope.as_str()).is_some_and(|old| old.rev == entity.rev && old.body == entity.body) {
                continue;
            }
            let event = Event::Change(Change {
                scope: scope.clone(),
                kind: entity.kind,
                key: entity.key.clone(),
                rev: entity.rev,
                op: ChangeOp::Put,
                body: entity.body.clone(),
            });
            let frame = frame(
                &event,
                &mut self.initial.cursor,
                &self.initial.codec,
                Some(Source::Home.position("service".into(), entity.rev)),
            )?;
            if !self.send(frame).await {
                return Ok(());
            }
            self.homes.insert(scope.to_string(), entity.clone());
        }
        Ok(())
    }

    fn advance(&mut self, source: Source, pos: u64) {
        if let Some(live) = self.live.iter_mut().find(|live| live.source == source) {
            live.head = pos;
        }
    }

    async fn deliver(&mut self, source: Source, force: bool) -> Result<()> {
        let Some(live) = self.live.iter().find(|live| live.source == source) else {
            return Ok(());
        };
        let js = live.js.clone();
        let old = live.head;
        let current = head(js.as_ref(), source).await?;
        if current.pos <= old && !force && !self.source_changed(source, &current) {
            return Ok(());
        }
        for scope in self.initial.scopes.clone() {
            if Source::of(&scope) != source || !self.ready.contains(scope.as_str()) {
                continue;
            }
            if !allowed(&self.principal, &scope) {
                let event = resync(&scope, ResyncReason::ScopeRevoked);
                let frame = frame(&event, &mut self.initial.cursor, &self.initial.codec, None)?;
                if !self.send(frame).await {
                    return Ok(());
                }
                continue;
            }
            if self.colony.check(&self.principal).is_err() {
                return Ok(());
            }
            let Some(previous) = self
                .initial
                .cursor
                .scopes
                .get(scope.as_str())
                .or_else(|| self.initial.ephemeral_positions.get(scope.as_str()))
            else {
                continue;
            };
            if previous.source.incarnation != current.incarnation {
                if !self.source_reset(&scope, source, &current, js.as_ref()).await? {
                    return Ok(());
                }
                continue;
            }
            let previous = previous.pos;
            if matches!(scope.as_str().split(':').next(), Some("milestones" | "milestone")) {
                self.task_milestones(&scope, source, &current, previous).await?;
                continue;
            }
            let mut rows = Rows::scoped(js.as_ref(), source, &scope, previous, current.pos).await?;
            while let Some(row) = self.row(&mut rows).await? {
                if self.colony.check(&self.principal).is_err() {
                    return Ok(());
                }
                let Some(entity) =
                    scoped_entity(js.as_ref(), &scope, source, &row, &self.principal, &mut self.approvals, None)
                        .await?
                else {
                    continue;
                };
                let op = operation(&row);
                let event = Event::Change(Change {
                    scope: scope.clone(),
                    kind: entity.kind,
                    key: entity.key,
                    rev: entity.rev,
                    op,
                    body: (op == ChangeOp::Put).then_some(entity.body).flatten(),
                });
                let frame = frame(
                    &event,
                    &mut self.initial.cursor,
                    &self.initial.codec,
                    Some(source.position(current.incarnation.clone(), row.seq)),
                )?;
                if !self.send(frame).await {
                    return Ok(());
                }
                tokio::task::yield_now().await;
            }
            let pos = source.position(current.incarnation.clone(), current.pos);
            if scope.ephemeral() {
                self.initial.ephemeral_positions.insert(scope.to_string(), pos);
            } else {
                self.initial.cursor.scopes.insert(scope.to_string(), pos);
            }
        }
        self.advance(source, current.pos);
        Ok(())
    }

    pub(super) async fn source_reset(
        &mut self,
        scope: &Scope,
        source: Source,
        current: &Head,
        js: Option<&jetstream::Context>,
    ) -> Result<bool> {
        if source == Source::Messages {
            self.approvals = ApprovalRequests::default();
        }
        let event = resync(scope, ResyncReason::Source);
        let frame = frame(&event, &mut self.initial.cursor, &self.initial.codec, None)?;
        if !self.send(frame).await {
            return Ok(false);
        }
        let (head, entities) = if crate::tasks::is_scope(scope) {
            crate::tasks::projection_at(self.keeper.as_deref(), &self.principal, scope).await?
        } else {
            (
                current.pos,
                fresh(
                    &self.colony,
                    (js, &mut self.approvals),
                    self.initial.domain.as_ref(),
                    source,
                    scope,
                    &self.principal,
                    current,
                )
                .await?,
            )
        };
        if matches!(scope.as_str().split(':').next(), Some("milestones" | "milestone")) {
            self.initial.task_milestones.insert(
                scope.clone(),
                entities.iter().map(|entity| (entity.key.clone(), entity.body.clone())).collect(),
            );
        }
        if scope.ephemeral() {
            self.initial
                .ephemeral_positions
                .insert(scope.to_string(), source.position(current.incarnation.clone(), head));
        }
        for event in snapshot(&self.colony.key, scope, entities, head) {
            let frame = crate::events::frame(
                &event,
                &mut self.initial.cursor,
                &self.initial.codec,
                if event.carries_id() { Some(source.position(current.incarnation.clone(), head)) } else { None },
            )?;
            if !self.send(frame).await {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn source_changed(&self, source: Source, current: &Head) -> bool {
        self.initial.scopes.iter().any(|scope| {
            Source::of(scope) == source
                && self
                    .initial
                    .cursor
                    .scopes
                    .get(scope.as_str())
                    .or_else(|| self.initial.ephemeral_positions.get(scope.as_str()))
                    .is_some_and(|previous| previous.source.incarnation != current.incarnation)
        })
    }

    pub(super) async fn task_milestones(
        &mut self,
        scope: &Scope,
        source: Source,
        current: &Head,
        previous: u64,
    ) -> Result<()> {
        if previous >= current.pos {
            return Ok(());
        }
        if self.colony.check(&self.principal).is_err() {
            self.revoke();
            return Ok(());
        }
        let js = self.live.iter().find(|live| live.source == source).and_then(|live| live.js.clone());
        let mut rows = Rows::open(js.as_ref(), source, previous, current.pos).await?;
        let mut replay =
            crate::tasks::milestone_replay(self.keeper.as_deref(), &self.principal, scope, previous).await?;
        let mut old = if let Some(old) = self.initial.task_milestones.get(scope) {
            old.clone()
        } else {
            crate::tasks::milestone_snapshot(previous, &replay)?
                .into_iter()
                .map(|entity| (entity.key, entity.body))
                .collect()
        };
        let mut last = previous;
        while let Some(row) = self.row(&mut rows).await? {
            replay.take(&row);
            let key = ants_proto::subject::kv_key(ants_proto::TASKS_BUCKET, &row.subject);
            let milestone = key
                .and_then(|key| key.strip_prefix(ants_proto::MILESTONE_KEYS))
                .and_then(|id| id.parse::<ants_proto::MilestoneId>().ok());
            if key.is_none()
                || (milestone.is_none()
                    && key != Some(ants_proto::FOCUS_KEY)
                    && !ants_proto::TaskId::from_key(key.unwrap_or_default()).is_ok())
            {
                last = row.seq;
                continue;
            }
            let entities = crate::tasks::milestone_snapshot(row.seq, &replay)?;
            let seen: BTreeMap<_, _> =
                entities.iter().map(|entity| (entity.key.clone(), entity.body.clone())).collect();
            let mut events = Vec::new();
            if milestone
                .as_ref()
                .is_some_and(|id| scope.as_str().strip_prefix("milestone:").is_none_or(|only| only == id.as_str()))
            {
                for entity in entities {
                    events.push(Event::Change(Change {
                        scope: scope.clone(),
                        kind: entity.kind,
                        key: entity.key,
                        rev: row.seq,
                        op: ChangeOp::Put,
                        body: entity.body,
                    }));
                }
            } else if milestone.is_none() {
                for entity in entities {
                    if old.get(&entity.key) != Some(&entity.body) {
                        events.push(Event::Change(Change {
                            scope: scope.clone(),
                            kind: entity.kind,
                            key: entity.key,
                            rev: row.seq,
                            op: ChangeOp::Put,
                            body: entity.body,
                        }));
                    }
                }
            }
            for key in old.keys().filter(|key| !seen.contains_key(*key)) {
                events.push(Event::Change(Change {
                    scope: scope.clone(),
                    kind: EntityKind::Milestone,
                    key: key.clone(),
                    rev: row.seq,
                    op: ChangeOp::Delete,
                    body: None,
                }));
            }
            for (index, event) in events.iter().enumerate() {
                let pos = if index + 1 == events.len() { row.seq } else { last };
                let frame = frame(
                    event,
                    &mut self.initial.cursor,
                    &self.initial.codec,
                    Some(source.position(current.incarnation.clone(), pos)),
                )?;
                if !self.send(frame).await {
                    return Ok(());
                }
                tokio::task::yield_now().await;
            }
            old = seen;
            last = row.seq;
        }
        self.initial.task_milestones.insert(scope.clone(), old);
        self.initial.cursor.scopes.insert(scope.to_string(), source.position(current.incarnation.clone(), current.pos));
        Ok(())
    }
}

#[derive(Default)]
pub struct Metrics {
    opens: AtomicU64,
    active: AtomicU64,
    replays: AtomicU64,
    slow: AtomicU64,
    read_failures: AtomicU64,
    #[cfg(test)]
    frames: AtomicU64,
}

impl Metrics {
    pub fn open(&self) {
        self.opens.fetch_add(1, Ordering::Relaxed);
        self.active.fetch_add(1, Ordering::Relaxed);
    }
    pub fn close(&self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }
    pub fn replay(&self) {
        self.replays.fetch_add(1, Ordering::Relaxed);
    }
    pub fn slow(&self) {
        self.slow.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn read_failed(&self) {
        self.read_failures.fetch_add(1, Ordering::Relaxed);
    }
    #[cfg(test)]
    pub fn active(&self) -> u64 {
        self.active.load(Ordering::Relaxed)
    }
    #[cfg(test)]
    pub fn slow_count(&self) -> u64 {
        self.slow.load(Ordering::Relaxed)
    }
    #[cfg(test)]
    pub fn frame(&self) {
        self.frames.fetch_add(1, Ordering::Relaxed);
    }
    #[cfg(test)]
    pub fn frames(&self) -> u64 {
        self.frames.load(Ordering::Relaxed)
    }
    pub fn render(&self, out: &mut ants_daemon::monitoring::metrics::Exposition) {
        use ants_daemon::monitoring::metrics::Kind;
        for (name, kind, help, value) in [
            ("ants_sse_opens_total", Kind::Counter, "SSE streams opened", self.opens.load(Ordering::Relaxed)),
            ("ants_sse_active", Kind::Gauge, "SSE streams open", self.active.load(Ordering::Relaxed)),
            ("ants_sse_replays_total", Kind::Counter, "SSE streams resumed", self.replays.load(Ordering::Relaxed)),
            (
                "ants_sse_slow_total",
                Kind::Counter,
                "SSE streams shed for backpressure",
                self.slow.load(Ordering::Relaxed),
            ),
            (
                "ants_sse_snapshot_read_failures_total",
                Kind::Counter,
                "SSE snapshot reads that failed and were retried",
                self.read_failures.load(Ordering::Relaxed),
            ),
        ] {
            out.single(name, kind, help, value as f64);
        }
    }
}

impl ants_daemon::monitoring::metrics::Source for Metrics {
    fn healthy(&self) -> bool {
        true
    }
    fn render(&self, out: &mut ants_daemon::monitoring::metrics::Exposition) {
        Metrics::render(self, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_replay_retries_without_ending_its_scope() {
        let scope = Scope::new("messages").unwrap();
        let metrics = Metrics::default();
        let reads = Arc::new(tokio::sync::Semaphore::new(1));
        let held = reads.acquire().await.unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let (started, mut received) = tokio::sync::mpsc::unbounded_channel();
        let replay_reads = reads.clone();
        let replay_attempts = attempts.clone();
        let replay = tokio::spawn(async move {
            retry_replay(&scope, &metrics, &replay_reads, || {
                let attempt = replay_attempts.fetch_add(1, Ordering::Relaxed);
                let _ = started.send(());
                std::future::ready(if attempt == 0 { Err(anyhow::anyhow!("retry")) } else { Ok(Vec::new()) })
            })
            .await
        });
        assert!(tokio::time::timeout(Duration::from_millis(100), received.recv()).await.is_err());
        drop(held);
        assert!(tokio::time::timeout(Duration::from_secs(3), received.recv()).await.unwrap().is_some());
        assert!(tokio::time::timeout(Duration::from_secs(3), replay).await.unwrap().unwrap().is_ok());
        assert_eq!(attempts.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn dropping_a_snapshot_read_aborts_its_pending_work() {
        let (started, received) = tokio::sync::oneshot::channel();
        let (ended, finished) = tokio::sync::oneshot::channel();
        let mut started = Some(started);
        let mut ended = Some(ended);
        let read = Read(tokio::spawn(async move {
            struct End(Option<tokio::sync::oneshot::Sender<()>>);
            impl Drop for End {
                fn drop(&mut self) {
                    let _ = self.0.take().unwrap().send(());
                }
            }
            let _end = End(ended.take());
            started.take().unwrap().send(()).unwrap();
            std::future::pending::<Result<(u64, Vec<Entity>)>>().await
        }));
        received.await.unwrap();
        drop(read);
        tokio::time::timeout(Duration::from_secs(1), finished).await.unwrap().unwrap();
    }
}
