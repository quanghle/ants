//! Colony directory, settings and admin order routes over the service's internal bus.

use std::{ops::ControlFlow, time::Duration};

use ants_daemon::bus::relayed;
use ants_daemon::colony::{self, settings};
use ants_daemon::records::direct_kv::{DirectKv, Lookup};
use ants_daemon::stream::reading::{self, Reading};
use ants_daemon::teams::{self, keeper};
use ants_proto::api::{self, ErrorCode, Page, Refusal, Role, Route};
use ants_proto::{
    ACCOUNT_HOLDER_KEY, AccountHolder, AdminOrder, AdminOrderHistory, AdminOutcome, AntIdentity, COLONY_BUCKET,
    ColonySettings, HUMANS_BUCKET, HumanEntry, Humans, IDENTITIES_BUCKET, JsDomain, MACHINES_BUCKET, MachineRecord,
    MemoriesOutcome, MemoriesReply, MemoriesRequest, OrderState, Team, TeamAdminOutcome, TeamAdminReply,
    TeamAdminRequest, TeamChange, TeamOp, TeamRefusal, UserId, subject,
};
use anyhow::Result;
use async_nats::{
    Client,
    jetstream::{self, consumer::DeliverPolicy},
};
use chrono::Utc;
use futures::StreamExt as _;
use hyper::Response;
use hyper::header::{ETAG, HeaderMap, HeaderValue, IF_MATCH};
use serde::de::DeserializeOwned;

use crate::listener_auth::Principal;
use crate::{ApiResult, Body, failure, json};

const WAIT: Duration = Duration::from_secs(15);
const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 1000;

pub(crate) struct Routes<'a> {
    pub principal: &'a Principal,
    pub colony: &'a crate::state::Colony,
    pub client: &'a Client,
    pub js: &'a jetstream::Context,
    pub domain: Option<&'a JsDomain>,
}

pub(crate) async fn handle(
    route: &Route,
    path: &str,
    headers: &HeaderMap,
    body: &[u8],
    routes: Routes<'_>,
) -> ApiResult<Response<Body>> {
    match (route.method, route.path) {
        _ if route.assistant() || route.path.starts_with("/v1/colonies/{c}/spend") => {
            crate::assistant::handle(route, path, headers, body, routes).await
        }
        ("GET", "/v1/colonies/{c}/ants") => routes.ants(path).await,
        ("GET", "/v1/colonies/{c}/ants/moves" | "/v1/colonies/{c}/moves") => routes.moves(path).await,
        ("GET", "/v1/colonies/{c}/ants/{name}") => routes.ant(path).await,
        ("GET", "/v1/colonies/{c}/ants/{name}/avatar") => routes.avatar(path).await,
        ("GET", "/v1/colonies/{c}/ants/{name}/settings") => routes.ant_settings(path).await,
        ("PUT", "/v1/colonies/{c}/ants/{name}/avatar") => routes.set_avatar(path, headers, body).await,
        ("GET", "/v1/colonies/{c}/ants/{name}/memories") => routes.memories(path).await,
        ("GET", "/v1/colonies/{c}/ants/{name}/orders") => routes.orders(path).await,
        ("GET", "/v1/colonies/{c}/ants/{name}/queue") => routes.queue(path).await,
        ("GET", "/v1/colonies/{c}/humans") => routes.humans(path).await,
        ("POST", "/v1/colonies/{c}/ants/{name}/orders/{id}/repeat") => routes.repeat_order(path).await,
        ("GET", "/v1/colonies/{c}/humans/{name}") => routes.human(path).await,
        ("GET", "/v1/colonies/{c}/identities") => routes.identities(path).await,
        ("GET", "/v1/colonies/{c}/teams") => routes.teams().await,
        ("POST", "/v1/colonies/{c}/teams" | "/v1/colonies/{c}/teams/repair") => {
            routes.team(headers, body, route.path.ends_with("/repair")).await
        }
        ("GET", "/v1/colonies/{c}/teams/repair") => routes.team_repair().await,
        ("GET", "/v1/colonies/{c}/machines") => routes.machines(path).await,
        ("GET", "/v1/colonies/{c}/settings") => routes.settings().await,
        ("PUT", "/v1/colonies/{c}/settings") => routes.set_settings(headers, body).await,
        ("POST", "/v1/colonies/{c}/admin-orders") => routes.order(path, headers, body).await,
        ("GET", "/v1/colonies/{c}/admin-orders/{id}") => routes.order_outcome(path).await,
        _ => Err(failure(ErrorCode::NotFound)),
    }
}

impl Routes<'_> {
    async fn ants(&self, path: &str) -> ApiResult<Response<Body>> {
        let js = self.js;
        let domain = self.domain;
        let kv = DirectKv::whole(js, domain, COLONY_BUCKET).await.map_err(unavailable)?;
        let mut entries = Vec::new();
        for message in kv.lasts("*").await.map_err(unavailable)?.messages {
            if let Some(bytes) = message.value
                && let Some(entry) = colony::entry_in(&message.key, &bytes)
            {
                entries.push(entry);
            }
        }
        entries.sort_by(|a, b| a.ant.cmp(&b.ant));
        page(path, entries)
    }

    async fn ant(&self, path: &str) -> ApiResult<Response<Body>> {
        let js = self.js;
        let domain = self.domain;
        let name = name(path)?;
        let kv = DirectKv::whole(js, domain, COLONY_BUCKET).await.map_err(unavailable)?;
        let (value, rev) = kv.lookup_last(name.as_str()).await.map_err(unavailable)?;
        let entry = match value {
            Lookup::Value(bytes) => {
                colony::entry_in(name.as_str(), &bytes).ok_or_else(|| failure(ErrorCode::NotFound))?
            }
            Lookup::NoValue => return Err(failure(ErrorCode::NotFound)),
            Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
        };
        revision(json(entry)?, rev)
    }

    async fn moves(&self, path: &str) -> ApiResult<Response<Body>> {
        if let Some(name) = query(path, "name") {
            return if name == "moves" { self.ant(path).await } else { Err(failure(ErrorCode::InvalidRequest)) };
        }
        let kv = DirectKv::whole(self.js, self.domain, MACHINES_BUCKET).await.map_err(unavailable)?;
        let mut records = Vec::new();
        for message in kv.lasts("*.moves").await.map_err(unavailable)?.messages {
            let Some(bytes) = message.value else { continue };
            let moves = match serde_json::from_slice::<ants_proto::Moves>(&bytes) {
                Ok(moves) => moves,
                Err(error) => {
                    tracing::warn!(key = %message.key, %error, "skipping a machine's malformed moves");
                    continue;
                }
            };
            records
                .extend(moves.moves.into_iter().filter(|record| ants_proto::moves_key(&record.machine) == message.key));
        }
        let mut moves = ants_proto::merge_moves(records);
        moves.retain(ants_proto::Move::in_progress);
        page(path, moves)
    }

    async fn avatar(&self, path: &str) -> ApiResult<Response<Body>> {
        let ant = name(path)?;
        let kv = DirectKv::whole(self.js, self.domain, IDENTITIES_BUCKET).await.map_err(unavailable)?;
        let (record, rev) = identity(&kv, &ant).await?;
        revision(json(record)?, rev)
    }

    async fn ant_settings(&self, path: &str) -> ApiResult<Response<Body>> {
        use ants_daemon::profile::shared::{Bucket, Found};
        let ant = name(path)?;
        let identities = DirectKv::whole(self.js, self.domain, IDENTITIES_BUCKET).await.map_err(unavailable)?;
        let devices = DirectKv::whole(self.js, self.domain, ants_proto::DEVICES_BUCKET).await.map_err(unavailable)?;
        let accounts = [self.colony.key.clone()];
        let bucket = Bucket { identities: &identities, devices: &devices, accounts: &accounts };
        let found = ants_daemon::profile::shared::read(bucket, &ant).await.map_err(unavailable)?;
        let (record, unverified) = match found {
            Found::Record(record, _) => (Some(record), None),
            Found::Unverified(record, why, _) => (Some(*record), Some(why.to_string())),
            Found::Malformed(why, _) => return Err(unavailable(anyhow::anyhow!("{why}"))),
            Found::None(_) | Found::NoBucket => (None, None),
        };
        json(ants_proto::api::AntSharedSettings { record, unverified })
    }

    async fn set_avatar(&self, path: &str, headers: &HeaderMap, body: &[u8]) -> ApiResult<Response<Body>> {
        let ant = name(path)?;
        let request: ants_proto::AvatarRequest = parse(body)?;
        if !request.changes() {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        if let Err(error) = request.validate() {
            let mut problem = failure(ErrorCode::Invalid);
            problem.detail = Some(error);
            return Err(problem);
        }
        let expected = headers
            .get(IF_MATCH)
            .map(|value| {
                let value = value.to_str().map_err(|_| failure(ErrorCode::InvalidRequest))?;
                let value = if value.starts_with('"') {
                    value
                        .strip_prefix('"')
                        .and_then(|value| value.strip_suffix('"'))
                        .ok_or_else(|| failure(ErrorCode::InvalidRequest))?
                } else {
                    value
                };
                if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(failure(ErrorCode::InvalidRequest));
                }
                value.parse::<u64>().map_err(|_| failure(ErrorCode::InvalidRequest))
            })
            .transpose()?;
        let kv = DirectKv::whole(self.js, self.domain, IDENTITIES_BUCKET).await.map_err(unavailable)?;
        let id = crate::idempotency(headers)?.to_string();
        for _ in 0..5 {
            let (mut record, rev) = identity(&kv, &ant).await?;
            if expected.is_some_and(|expected| expected != rev) {
                return Err(failure(ErrorCode::Conflict));
            }
            let before = record.clone();
            request.apply(&mut record).map_err(|error| {
                let mut problem = failure(ErrorCode::Invalid);
                problem.detail = Some(error);
                problem
            })?;
            if record == before {
                return revision(json(record)?, rev);
            }
            if let Some(written) = kv
                .update_as_revision(ant.as_str(), serde_json::to_vec(&record).map_err(unavailable)?, rev, &id)
                .await
                .map_err(unavailable)?
            {
                return revision(json(record)?, written);
            }
        }
        Err(failure(ErrorCode::Conflict))
    }

    async fn memories(&self, path: &str) -> ApiResult<Response<Body>> {
        let client = self.client;
        let principal = self.principal;
        let name = name(path)?;
        if !matches!(principal.role, Role::Human | Role::Admin | Role::Web) {
            return Err(failure(ErrorCode::Forbidden));
        }
        let request = MemoriesRequest::new(name, principal.user.id.clone());
        let mut replies = relayed::subscribe(client, request.reply_subject()).await.map_err(unavailable)?;
        client
            .publish(request.subject(), serde_json::to_vec(&request).map_err(unavailable)?.into())
            .await
            .map_err(unavailable)?;
        client.flush().await.map_err(unavailable)?;
        let deadline = tokio::time::Instant::now() + WAIT;
        while let Ok(Some(message)) = tokio::time::timeout_at(deadline, replies.next()).await {
            let Ok(reply) = serde_json::from_slice::<MemoriesReply>(&message.payload) else { continue };
            if reply.request_id != request.id || reply.check_subject(&message.subject).is_err() {
                continue;
            }
            return match &reply.outcome {
                MemoriesOutcome::Read(_) => json(reply),
                MemoriesOutcome::Refused { error } => {
                    let mut problem = failure(ErrorCode::Refused);
                    problem.detail = Some(error.clone());
                    Err(problem)
                }
            };
        }
        Err(failure(ErrorCode::Unavailable))
    }

    async fn human(&self, path: &str) -> ApiResult<Response<Body>> {
        let js = self.js;
        let domain = self.domain;
        let raw = parameter(path, 5)?;
        let name = raw.parse::<UserId>().map_err(|_| failure(ErrorCode::NotFound))?;
        let kv = DirectKv::whole(js, domain, HUMANS_BUCKET).await.map_err(unavailable)?;
        let (value, rev) = kv.lookup_last(name.as_str()).await.map_err(unavailable)?;
        let entry = match value {
            Lookup::Value(bytes) => serde_json::from_slice::<HumanEntry>(&bytes).map_err(unavailable)?,
            Lookup::NoValue => return Err(failure(ErrorCode::NotFound)),
            Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
        };
        entry.check_key(name.as_str()).map_err(|_| failure(ErrorCode::NotFound))?;
        revision(json(entry)?, rev)
    }

    async fn humans(&self, path: &str) -> ApiResult<Response<Body>> {
        let kv = DirectKv::whole(self.js, self.domain, HUMANS_BUCKET).await.map_err(unavailable)?;
        let mut entries = Vec::new();
        for message in kv.lasts("*").await.map_err(unavailable)?.messages {
            if let Some(bytes) = message.value
                && let Some(entry) = human_entry(&message.key, &bytes)
            {
                entries.push(entry);
            }
        }
        entries.sort_by(|a, b| a.human.cmp(&b.human));
        page(path, entries)
    }

    async fn identities(&self, path: &str) -> ApiResult<Response<Body>> {
        let kv = DirectKv::whole(self.js, self.domain, IDENTITIES_BUCKET).await.map_err(unavailable)?;
        let mut entries = Vec::new();
        for message in kv.lasts("*").await.map_err(unavailable)?.messages {
            if let Some(bytes) = message.value
                && let Some(entry) = identity_entry(&message.key, &bytes)
            {
                entries.push(entry);
            }
        }
        entries.sort_by(|a, b| a.ant.cmp(&b.ant));
        page(path, entries)
    }

    async fn queue(&self, path: &str) -> ApiResult<Response<Body>> {
        let ant = name(path)?;
        let humans = async {
            let kv = DirectKv::whole(self.js, self.domain, HUMANS_BUCKET).await?;
            let mut humans = Humans::default();
            for message in kv.lasts("*").await?.messages {
                if let Some(bytes) = message.value
                    && let Some(entry) = human_entry(&message.key, &bytes)
                {
                    humans.add(&message.key, entry)?;
                }
            }
            Ok(humans)
        };
        let queue =
            ants_daemon::delivery::queue::read_queue(self.js, self.domain, &ant, &self.principal.user.id, humans)
                .await
                .map_err(unavailable)?;
        json(queue.map_or(api::AntQueue::Unanswered, |(waiting, more)| api::AntQueue::Read { waiting, more }))
    }

    async fn teams(&self) -> ApiResult<Response<Body>> {
        let js = self.js;
        let domain = self.domain;
        let kv = teams::open(js, domain).await.map_err(unavailable)?;
        let read =
            teams::read(&kv).await.map_err(unavailable)?.ok_or_else(|| team_refusal(TeamRefusal::NoDirectory))?;
        let directory = read.directory.map_err(team_refusal)?;
        revision(json(directory)?, read.last)
    }

    async fn team_repair(&self) -> ApiResult<Response<Body>> {
        let kv = teams::open(self.js, self.domain).await.map_err(unavailable)?;
        let request = TeamAdminRequest::repair(self.principal.user.id.clone(), false, 0);
        let outcome = repair_team(&kv, self.client, &request, false, None).await?;
        match outcome {
            TeamAdminOutcome::Repair { last, .. } => revision(json(outcome)?, last),
            TeamAdminOutcome::Refused { refusal } => Err(team_refusal(refusal)),
            _ => Err(failure(ErrorCode::Unavailable)),
        }
    }

    async fn team(&self, headers: &HeaderMap, body: &[u8], repair: bool) -> ApiResult<Response<Body>> {
        let js = self.js;
        let domain = self.domain;
        let client = self.client;
        let principal = self.principal;
        let request: TeamAdminRequest = parse(body)?;
        if request.id != crate::idempotency(headers)? {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        if repair && !matches!(request.ops.as_slice(), [TeamOp::Repair { .. }]) {
            return Err(team_refusal(TeamRefusal::Invalid { why: "give only the repair operation".to_owned() }));
        }
        let kv = teams::open(js, domain).await.map_err(unavailable)?;
        let identities = DirectKv::whole(js, domain, IDENTITIES_BUCKET).await.map_err(unavailable)?;
        let humans = DirectKv::whole(js, domain, HUMANS_BUCKET).await.map_err(unavailable)?;
        let outcome = if matches!(principal.role, Role::Ant | Role::AssistantOf) {
            keeper::answer(&kv, Some(&identities), Some(&humans), &request).await.map_err(unavailable)?
        } else {
            if request.check_human(matches!(principal.role, Role::Human | Role::Admin | Role::Web)).is_err() {
                return Err(team_refusal(TeamRefusal::HumanOnly));
            }
            human_team(&kv, &identities, &humans, client, &request).await?
        };
        match &outcome {
            TeamAdminOutcome::Refused { refusal } => return Err(team_refusal(refusal.clone())),
            TeamAdminOutcome::Changed => return Err(failure(ErrorCode::Conflict)),
            TeamAdminOutcome::Applied { changed, .. } if !changed.is_empty() => {
                if let Some(directory) = teams::read_quickly(&kv).await {
                    teams::tell(client, &request.ant, &directory, &teams::changes_of(&request.team, &request.ops));
                }
            }
            TeamAdminOutcome::Applied { .. } => {}
            TeamAdminOutcome::Repair { .. } => {}
        }
        let reply = TeamAdminReply { request_id: request.id, ant: request.ant, outcome };
        json(reply)
    }

    async fn machines(&self, path: &str) -> ApiResult<Response<Body>> {
        let js = self.js;
        let domain = self.domain;
        let kv = DirectKv::whole(js, domain, MACHINES_BUCKET).await.map_err(unavailable)?;
        let mut records = Vec::new();
        let mut account_holder = None;
        for message in kv.lasts("*").await.map_err(unavailable)?.messages {
            if message.key == ACCOUNT_HOLDER_KEY {
                if let Some(bytes) = message.value {
                    match serde_json::from_slice::<AccountHolder>(&bytes) {
                        Ok(holder) => account_holder = Some(holder),
                        Err(error) => tracing::warn!(%error, "skipping a malformed account holder"),
                    }
                }
                continue;
            }
            if message.key.contains('.') || message.key.starts_with('_') {
                continue;
            }
            let Some(bytes) = message.value else { continue };
            match serde_json::from_slice::<MachineRecord>(&bytes) {
                Ok(record) if record.key() == message.key => records.push(record),
                Ok(_) => tracing::warn!(key = %message.key, "skipping the record of another machine"),
                Err(error) => tracing::warn!(key = %message.key, %error, "skipping a malformed machine record"),
            }
        }
        records.sort_by(|a, b| a.machine.cmp(&b.machine));
        let page = page_items(path, records)?;
        json(api::MachinePage { items: page.items, next_cursor: page.next_cursor, account_holder })
    }

    async fn settings(&self) -> ApiResult<Response<Body>> {
        let js = self.js;
        let domain = self.domain;
        let kv = settings::open(js, domain).await.map_err(unavailable)?;
        let Some(read) = settings::read(&kv).await.map_err(unavailable)? else {
            return revision(json(ColonySettings::default())?, 0);
        };
        let settings = read.settings.map_err(unavailable)?;
        revision(json(settings)?, read.last)
    }

    async fn set_settings(&self, headers: &HeaderMap, body: &[u8]) -> ApiResult<Response<Body>> {
        let js = self.js;
        let domain = self.domain;
        let principal = self.principal;
        if !matches!(principal.role, Role::Human | Role::Admin | Role::Keeper | Role::Server) {
            return Err(failure(ErrorCode::Forbidden));
        }
        let requested: ColonySettings = parse(body)?;
        let kv = settings::open(js, domain).await.map_err(unavailable)?;
        for _ in 0..10 {
            let read =
                settings::read(&kv).await.map_err(unavailable)?.ok_or_else(|| failure(ErrorCode::Unavailable))?;
            read.settings.map_err(unavailable)?;
            if let Some(expected) = headers.get(IF_MATCH)
                && expected.to_str().ok() != Some(quoted(read.last).as_str())
                && expected.to_str().ok() != Some(read.last.to_string().as_str())
            {
                return Err(failure(ErrorCode::Conflict));
            }
            let stored = ColonySettings {
                trails: requested.trails,
                navigator: requested.navigator.clone(),
                by: Some(principal.user.id.clone()),
                updated_at: Some(Utc::now()),
            };
            if settings::write(&kv, &stored, read.last).await.map_err(unavailable)? {
                let (_, rev) = kv.lookup_last(ants_proto::COLONY_SETTINGS_KEY).await.map_err(unavailable)?;
                return revision(json(stored)?, rev);
            }
        }
        Err(failure(ErrorCode::Conflict))
    }

    async fn order(&self, path: &str, headers: &HeaderMap, body: &[u8]) -> ApiResult<Response<Body>> {
        let js = self.js;
        let domain = self.domain;
        let principal = self.principal;
        let order: AdminOrder = parse(body)?;
        if order.id != crate::idempotency(headers)?
            || order.id.get_version_num() != 7
            || order.signing_key().as_deref() != Some(principal.user.public_key.as_str())
        {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        let account = colony_account(path)?;
        order
            .verify(&order.subject(), [account.as_str()], |_| false, Utc::now())
            .map_err(|_| failure(ErrorCode::BadSignature))?;
        for subject in order.subjects() {
            let message = jetstream::message::PublishMessage::build()
                .payload(body.to_vec().into())
                .message_id(order.message_id(&subject));
            let ack = js.send_publish(subject.clone(), message).await.map_err(unavailable)?;
            ack.await.map_err(unavailable)?;
        }
        let kv = DirectKv::whole(js, domain, MACHINES_BUCKET).await.map_err(unavailable)?;
        match kv.lookup(&order.outcome_key()).await.map_err(unavailable)? {
            Lookup::Value(bytes) => {
                let outcome = serde_json::from_slice::<AdminOutcome>(&bytes).map_err(unavailable)?;
                if outcome.id == order.id && outcome.key() == order.outcome_key() {
                    return json(outcome);
                }
            }
            Lookup::NoValue | Lookup::NoBucket => {}
        }
        json(AdminOutcome::of(&order, OrderState::Pending, None, None))
    }

    async fn order_outcome(&self, path: &str) -> ApiResult<Response<Body>> {
        let js = self.js;
        let domain = self.domain;
        let principal = self.principal;
        let colony = self.colony;
        let id = parameter(path, 5)?.parse().map_err(|_| failure(ErrorCode::InvalidRequest))?;
        let kv = DirectKv::whole(js, domain, MACHINES_BUCKET).await.map_err(unavailable)?;
        if let Some((outcome, rev)) = outcome(&kv, &id, colony.order_source(&id).as_ref()).await? {
            return revision(json(outcome)?, rev);
        }
        let pending =
            colony.pending_order(&principal.user.public_key, &id).ok_or_else(|| failure(ErrorCode::NotFound))?;
        revision(json(pending)?, 0)
    }

    async fn orders(&self, path: &str) -> ApiResult<Response<Body>> {
        let ant = name(path)?;
        let kv = DirectKv::whole(self.js, self.domain, MACHINES_BUCKET).await.map_err(unavailable)?;
        let mut history = AdminOrderHistory::default();
        for message in kv.lasts(&format!("*.{ant}.*")).await.map_err(unavailable)?.messages {
            if let Some(bytes) = message.value {
                match serde_json::from_slice::<AdminOutcome>(&bytes) {
                    Ok(outcome) => history.record(&message.key, &ant, outcome),
                    Err(error) => tracing::warn!(key = %message.key, %error, "skipping a malformed order outcome"),
                }
            }
        }
        reading::read_back(
            self.js,
            "",
            Reading::Gets,
            &subject::admin_orders_to(&ant),
            DeliverPolicy::All,
            |_, _, subject, payload| {
                if let Some((machine, found_ant)) = subject::parse_admin_order(subject)
                    && found_ant == ant
                {
                    match serde_json::from_slice(payload) {
                        Ok(order) => history.pending(order, machine, &ant),
                        Err(error) => tracing::warn!(subject, %error, "skipping a malformed admin order"),
                    }
                }
                ControlFlow::Continue(())
            },
        )
        .await
        .map_err(unavailable)?;
        page(path, history.items())
    }

    async fn repeat_order(&self, path: &str) -> ApiResult<Response<Body>> {
        let ant = name(path)?;
        let id = parameter(path, 7)?.parse::<uuid::Uuid>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
        let mut found = None;
        reading::read_back(
            self.js,
            "",
            Reading::Gets,
            &subject::admin_orders_to(&ant),
            DeliverPolicy::All,
            |_, _, subject, payload| {
                if let Some((machine, found_ant)) = subject::parse_admin_order(subject)
                    && found_ant == ant
                    && let Ok(order) = serde_json::from_slice::<AdminOrder>(payload)
                    && order.id == id
                    && order.ant == ant
                    && (order.machine == machine
                        || matches!(&order.op, ants_proto::AdminOp::Move { to, .. } if *to == machine))
                {
                    found = Some(order);
                }
                ControlFlow::Continue(())
            },
        )
        .await
        .map_err(unavailable)?;
        let order = found.ok_or_else(|| failure(ErrorCode::NotFound))?;
        if order.admin != self.principal.user.id
            || order.signing_key().as_deref() != Some(self.principal.user.public_key.as_str())
        {
            return Err(failure(ErrorCode::NotYours));
        }
        if !matches!(order.op, ants_proto::AdminOp::Move { .. }) {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        let account = colony_account(path)?;
        order
            .verify(&order.subject(), [account.as_str()], |_| false, Utc::now())
            .map_err(|_| failure(ErrorCode::BadSignature))?;
        let kv = DirectKv::whole(self.js, self.domain, MACHINES_BUCKET).await.map_err(unavailable)?;
        let mut outcomes = Vec::new();
        for subject in order.subjects() {
            if let Some((machine, _)) = subject::parse_admin_order(&subject)
                && let (Lookup::Value(bytes), _) =
                    kv.lookup_last(&ants_proto::admin_outcome_key(&machine, &ant, &id)).await.map_err(unavailable)?
            {
                let value: AdminOutcome = serde_json::from_slice(&bytes).map_err(unavailable)?;
                if value.id == id && value.machine == machine && value.ant == ant {
                    outcomes.push(value);
                }
            }
        }
        if let Some(refused) = outcomes.iter().find(|value| value.state == ants_proto::OrderState::Refused) {
            return json(refused.clone());
        }
        if outcomes.len() == 2 && outcomes.iter().all(|value| value.state == ants_proto::OrderState::Applied) {
            return json(
                outcomes
                    .iter()
                    .find(|value| value.machine == order.machine)
                    .cloned()
                    .unwrap_or_else(|| outcomes[0].clone()),
            );
        }
        let body = serde_json::to_vec(&order).map_err(unavailable)?;
        for subject in order.subjects() {
            let message = jetstream::message::PublishMessage::build()
                .payload(body.clone().into())
                .message_id(order.message_id(&subject));
            self.js.send_publish(subject, message).await.map_err(unavailable)?.await.map_err(unavailable)?;
        }
        if let Some((outcome, _)) = outcome(&kv, &id, Some(&order.machine)).await? {
            return json(outcome);
        }
        json(AdminOutcome::of(&order, OrderState::Pending, None, None))
    }
}

async fn identity(kv: &DirectKv, ant: &UserId) -> ApiResult<(ants_proto::AntIdentity, u64)> {
    match kv.lookup_last(ant.as_str()).await.map_err(unavailable)? {
        (Lookup::Value(bytes), rev) => {
            let record = serde_json::from_slice::<ants_proto::AntIdentity>(&bytes).map_err(unavailable)?;
            record.check_key(ant.as_str()).map_err(|_| failure(ErrorCode::NotFound))?;
            Ok((record, rev))
        }
        (Lookup::NoValue, _) => Err(failure(ErrorCode::NotFound)),
        (Lookup::NoBucket, _) => Err(failure(ErrorCode::Unavailable)),
    }
}

async fn human_team(
    kv: &DirectKv,
    identities: &DirectKv,
    humans: &DirectKv,
    client: &Client,
    request: &TeamAdminRequest,
) -> ApiResult<TeamAdminOutcome> {
    if request.is_expired(Utc::now()) {
        return Ok(TeamAdminOutcome::Refused { refusal: TeamRefusal::Expired });
    }
    if let Err(refusal) = request.check_ops() {
        return Ok(TeamAdminOutcome::Refused { refusal });
    }
    if let Some(TeamOp::Repair { apply }) = request.ops.first() {
        return repair_team(kv, client, request, *apply, Some(request.last)).await;
    }
    let Some(read) = teams::read(kv).await.map_err(unavailable)? else {
        return Ok(TeamAdminOutcome::Refused { refusal: TeamRefusal::NoDirectory });
    };
    if read.last != request.last {
        return Ok(TeamAdminOutcome::Changed);
    }
    let mut directory = match read.directory {
        Ok(directory) => directory,
        Err(refusal) => return Ok(TeamAdminOutcome::Refused { refusal }),
    };
    let changed = match team_changes(&mut directory, identities, humans, request).await? {
        Ok(changed) => changed,
        Err(refusal) => return Ok(TeamAdminOutcome::Refused { refusal }),
    };
    if let Err(refusal) = directory.check() {
        return Ok(TeamAdminOutcome::Refused { refusal });
    }
    if changed.is_empty() {
        return Ok(TeamAdminOutcome::Applied { last: read.last, changed });
    }
    if !teams::write(kv, &directory, read.last).await.map_err(unavailable)? {
        return Ok(TeamAdminOutcome::Changed);
    }
    let (_, last) = kv.lookup_last(ants_proto::TEAM_DIRECTORY_KEY).await.map_err(unavailable)?;
    Ok(TeamAdminOutcome::Applied { last, changed })
}

async fn team_changes(
    directory: &mut ants_proto::TeamDirectory,
    identities: &DirectKv,
    humans: &DirectKv,
    request: &TeamAdminRequest,
) -> ApiResult<std::result::Result<Vec<String>, TeamRefusal>> {
    let mut changed = Vec::new();
    for op in &request.ops {
        match op {
            TeamOp::AddMember { member } => {
                if !directory.is_team(member) && !known(identities, member).await.map_err(unavailable)? {
                    return Ok(Err(TeamRefusal::UnknownAnt { name: member.clone() }));
                }
                if match directory.add(&request.team, member) {
                    Ok(changed) => changed,
                    Err(refusal) => return Ok(Err(refusal)),
                } {
                    changed.push(format!("added {member} to team {}", request.team));
                }
            }
            TeamOp::RemoveMember { member } => {
                if match directory.remove(&request.team, member) {
                    Ok(changed) => changed,
                    Err(refusal) => return Ok(Err(refusal)),
                } {
                    changed.push(format!("removed {member} from team {}", request.team));
                }
            }
            TeamOp::SetLead { ant } => {
                if match directory.set_lead(&request.team, ant) {
                    Ok(changed) => changed,
                    Err(refusal) => return Ok(Err(refusal)),
                } {
                    changed.push(format!("{ant} leads team {}", request.team));
                }
            }
            TeamOp::ClearLead => {
                if match directory.clear_lead(&request.team) {
                    Ok(changed) => changed,
                    Err(refusal) => return Ok(Err(refusal)),
                } {
                    changed.push(format!("team {} has no lead of its own", request.team));
                }
            }
            TeamOp::SetDescription { .. } | TeamOp::ClearDescription => {
                let description = match op {
                    TeamOp::SetDescription { description } => Some(description.as_str()),
                    _ => None,
                };
                if match team_description(directory, &request.team, description) {
                    Ok(changed) => changed,
                    Err(refusal) => return Ok(Err(refusal)),
                } {
                    changed.push(if description.is_some() {
                        format!("described team {}", request.team)
                    } else {
                        format!("cleared the description of team {}", request.team)
                    });
                }
            }
            TeamOp::SetOwner { owner } => {
                if match team_owner(directory, humans, &request.team, Some(owner)).await? {
                    Ok(changed) => changed,
                    Err(refusal) => return Ok(Err(refusal)),
                } {
                    changed.push(format!("{owner} owns team {}", request.team));
                }
            }
            TeamOp::ClearOwner => {
                if match team_owner(directory, humans, &request.team, None).await? {
                    Ok(changed) => changed,
                    Err(refusal) => return Ok(Err(refusal)),
                } {
                    changed.push(format!("team {} has no owner", request.team));
                }
            }
            TeamOp::CreateTeam { team, lead, description, owner } => {
                let new =
                    NewTeam { team, lead: lead.as_ref(), description: description.as_deref(), owner: owner.as_ref() };
                match create_team(directory, identities, humans, request, new).await? {
                    Ok(lines) => changed.extend(lines),
                    Err(refusal) => return Ok(Err(refusal)),
                };
            }
            TeamOp::DeleteTeam { team } => {
                if *team != request.team && directory.holder(team).is_none_or(|holder| holder.team != request.team) {
                    return Ok(Err(TeamRefusal::NotBeneath { team: team.clone(), parent: request.team.clone() }));
                }
                match directory.delete(team) {
                    Ok(lines) => changed.extend(lines),
                    Err(refusal) => return Ok(Err(refusal)),
                }
            }
            TeamOp::Repair { .. } => {
                return Ok(Err(TeamRefusal::Invalid { why: "repair must be the only operation".to_owned() }));
            }
        }
    }
    Ok(Ok(changed))
}

fn team_description(
    directory: &mut ants_proto::TeamDirectory,
    team: &UserId,
    description: Option<&str>,
) -> std::result::Result<bool, TeamRefusal> {
    let entry = directory
        .teams
        .iter_mut()
        .find(|t| t.team == *team)
        .ok_or_else(|| TeamRefusal::NoSuchTeam { team: team.clone() })?;
    entry.set_description(description).map_err(|error| TeamRefusal::Invalid { why: error.to_string() })
}

async fn team_owner(
    directory: &mut ants_proto::TeamDirectory,
    humans: &DirectKv,
    team: &UserId,
    owner: Option<&UserId>,
) -> ApiResult<std::result::Result<bool, TeamRefusal>> {
    if let Some(owner) = owner
        && !known_human(humans, owner).await.map_err(unavailable)?
    {
        return Ok(Err(TeamRefusal::UnknownHuman { name: owner.clone() }));
    }
    let Some(entry) = directory.teams.iter_mut().find(|t| t.team == *team) else {
        return Ok(Err(TeamRefusal::NoSuchTeam { team: team.clone() }));
    };
    if entry.owner.as_ref() == owner {
        return Ok(Ok(false));
    }
    entry.owner = owner.cloned();
    Ok(Ok(true))
}

struct NewTeam<'a> {
    team: &'a UserId,
    lead: Option<&'a UserId>,
    description: Option<&'a str>,
    owner: Option<&'a UserId>,
}

async fn create_team(
    directory: &mut ants_proto::TeamDirectory,
    identities: &DirectKv,
    humans: &DirectKv,
    request: &TeamAdminRequest,
    new: NewTeam<'_>,
) -> ApiResult<std::result::Result<Vec<String>, TeamRefusal>> {
    let NewTeam { team, lead, description, owner } = new;
    if team.is_reserved()
        || known(identities, team).await.map_err(unavailable)?
        || known(humans, team).await.map_err(unavailable)?
    {
        return Ok(Err(TeamRefusal::NameTaken { name: team.clone() }));
    }
    if let Some(lead) = lead
        && !known(identities, lead).await.map_err(unavailable)?
        && directory.holder(lead).is_none_or(|holder| holder.team != request.team)
    {
        return Ok(Err(TeamRefusal::UnknownAnt { name: lead.clone() }));
    }
    if let Some(owner) = owner
        && !known_human(humans, owner).await.map_err(unavailable)?
    {
        return Ok(Err(TeamRefusal::UnknownHuman { name: owner.clone() }));
    }
    let mut created = match lead {
        Some(lead) => Team::new(team.clone(), lead.clone(), request.ant.clone()),
        None => Team::unled(team.clone(), request.ant.clone()),
    };
    if let Err(error) = created.set_description(description) {
        return Ok(Err(TeamRefusal::Invalid { why: error.to_string() }));
    }
    created.owner = owner.cloned();
    let parent = if request.team == *team && !directory.is_team(team) { None } else { Some(&request.team) };
    Ok(directory.create(created, parent))
}

async fn repair_team(
    kv: &DirectKv,
    client: &Client,
    request: &TeamAdminRequest,
    apply: bool,
    initial: Option<u64>,
) -> ApiResult<TeamAdminOutcome> {
    let (found, last) = kv.lookup_last(ants_proto::TEAM_DIRECTORY_KEY).await.map_err(unavailable)?;
    if initial.is_some_and(|revision| revision != last) {
        return Ok(TeamAdminOutcome::Changed);
    }
    let bytes = match found {
        Lookup::NoBucket => return Ok(TeamAdminOutcome::Refused { refusal: TeamRefusal::NoDirectory }),
        Lookup::NoValue => return Ok(TeamAdminOutcome::Repair { last, broken: Vec::new(), applied: false }),
        Lookup::Value(bytes) => bytes,
    };
    let directory: ants_proto::TeamDirectory = match serde_json::from_slice(&bytes) {
        Ok(directory) => directory,
        Err(error) => {
            return Ok(TeamAdminOutcome::Refused { refusal: TeamRefusal::Unreadable { why: error.to_string() } });
        }
    };
    let repaired = ants_client::teams::repair::repair(directory.clone());
    let broken = repaired.broken.iter().map(ToString::to_string).collect();
    if !apply || repaired.broken.is_empty() {
        return Ok(TeamAdminOutcome::Repair { last, broken, applied: false });
    }
    if !teams::write(kv, &repaired.directory, last).await.map_err(unavailable)? {
        return Ok(TeamAdminOutcome::Changed);
    }
    let (_, last) = kv.lookup_last(ants_proto::TEAM_DIRECTORY_KEY).await.map_err(unavailable)?;
    let changed = repaired.directory.teams.iter()
        .filter(|team| directory.team(&team.team) != Some(*team)
            || repaired.broken.iter().any(|broken| matches!(broken, ants_client::teams::repair::Broken::TeamTwice { team: id, .. } if *id == team.team)))
        .map(|team| (team.team.clone(), TeamChange::Changed))
        .collect::<Vec<_>>();
    teams::tell(client, &request.ant, &repaired.directory, &changed);
    Ok(TeamAdminOutcome::Repair { last, broken, applied: true })
}

async fn known(kv: &DirectKv, name: &UserId) -> Result<bool> {
    Ok(matches!(kv.lookup(name.as_str()).await?, Lookup::Value(_)))
}

async fn known_human(kv: &DirectKv, name: &UserId) -> Result<bool> {
    let Lookup::Value(bytes) = kv.lookup(name.as_str()).await? else { return Ok(false) };
    match serde_json::from_slice::<HumanEntry>(&bytes) {
        Ok(entry) if entry.check_key(name.as_str()).is_ok() => Ok(true),
        Ok(entry) => {
            tracing::warn!(key = %name, human = %entry.human, "skipping a human entry naming another key");
            Ok(false)
        }
        Err(error) => {
            tracing::warn!(key = %name, %error, "skipping a malformed human entry");
            Ok(false)
        }
    }
}

async fn outcome(
    kv: &DirectKv,
    id: &uuid::Uuid,
    source: Option<&ants_proto::Machine>,
) -> ApiResult<Option<(AdminOutcome, u64)>> {
    let filter = format!("*.*.{id}");
    let mut outcomes = Vec::new();
    for message in kv.lasts(&filter).await.map_err(unavailable)?.messages {
        if let Some(bytes) = message.value
            && let Some((machine, ant, found)) = ants_proto::admin_outcome_of(&message.key)
            && found == *id
        {
            let outcome = serde_json::from_slice::<AdminOutcome>(&bytes).map_err(unavailable)?;
            if outcome.id == *id && outcome.machine == machine && outcome.ant == ant {
                outcomes.push((outcome, message.seq));
            }
        }
    }
    // A move is recorded at both machines, but the order's machine (the source) is authoritative.
    let target = outcomes.iter().find_map(|(outcome, _)| match &outcome.op {
        Some(ants_proto::AdminOp::Move { to, .. }) => Some(to.clone()),
        _ => None,
    });
    Ok(outcomes.into_iter().max_by(|(left, left_seq), (right, right_seq)| {
        let rank = |outcome: &AdminOutcome| {
            if let Some(source) = source
                && outcome.machine == *source
            {
                return 2;
            }
            if let Some(target) = target.as_ref()
                && outcome.machine != *target
            {
                return 1;
            }
            0
        };
        (rank(left), left_seq).cmp(&(rank(right), right_seq))
    }))
}

pub(crate) fn page<T: serde::Serialize>(path: &str, items: Vec<T>) -> ApiResult<Response<Body>> {
    json(page_items(path, items)?)
}

fn page_items<T>(path: &str, items: Vec<T>) -> ApiResult<Page<T>> {
    let limit = match query(path, "limit") {
        None => DEFAULT_LIMIT,
        Some(value) => value
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=MAX_LIMIT).contains(n))
            .ok_or_else(|| failure(ErrorCode::InvalidRequest))?,
    };
    let offset = match query(path, "cursor") {
        None => 0,
        Some(value) => data_encoding::BASE64URL_NOPAD
            .decode(value.as_bytes())
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|n| *n > 0 && *n < items.len())
            .ok_or_else(|| failure(ErrorCode::InvalidCursor))?,
    };
    let end = offset.saturating_add(limit).min(items.len());
    let next = (end < items.len()).then(|| data_encoding::BASE64URL_NOPAD.encode(end.to_string().as_bytes()));
    Ok(Page { items: items.into_iter().skip(offset).take(end - offset).collect(), next_cursor: next })
}

fn human_entry(key: &str, bytes: &[u8]) -> Option<HumanEntry> {
    if key.parse::<UserId>().is_err() {
        return None;
    }
    let entry = serde_json::from_slice::<HumanEntry>(bytes).ok()?;
    entry.check_key(key).ok()?;
    Some(entry)
}

fn identity_entry(key: &str, bytes: &[u8]) -> Option<AntIdentity> {
    if key.parse::<UserId>().is_err() {
        return None;
    }
    let entry = serde_json::from_slice::<AntIdentity>(bytes).ok()?;
    entry.check_key(key).ok()?;
    Some(entry)
}

fn query<'a>(path: &'a str, key: &str) -> Option<&'a str> {
    crate::query(path, key).into_iter().next()
}

pub(crate) fn parameter(path: &str, index: usize) -> ApiResult<&str> {
    path.split('?')
        .next()
        .and_then(|path| path.split('/').nth(index))
        .filter(|value| !value.is_empty())
        .ok_or_else(|| failure(ErrorCode::InvalidRequest))
}

pub(crate) fn name(path: &str) -> ApiResult<UserId> {
    crate::decode(parameter(path, 5)?).parse().map_err(|_| failure(ErrorCode::InvalidRequest))
}

pub(crate) fn colony_account(path: &str) -> ApiResult<String> {
    Ok(crate::decode(parameter(path, 3)?))
}

pub(crate) fn parse<T: DeserializeOwned>(body: &[u8]) -> ApiResult<T> {
    serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))
}

pub(crate) fn revision(mut response: Response<Body>, rev: u64) -> ApiResult<Response<Body>> {
    response
        .headers_mut()
        .insert(ETAG, HeaderValue::from_str(&quoted(rev)).map_err(|_| failure(ErrorCode::Unavailable))?);
    Ok(response)
}

fn quoted(rev: u64) -> String {
    format!("\"{rev}\"")
}

fn team_refusal(reason: TeamRefusal) -> Box<api::Problem> {
    let mut problem = failure(ErrorCode::Refused);
    problem.refusal = Some(Refusal::Team { reason });
    problem
}

pub(crate) fn unavailable(error: impl std::fmt::Display) -> Box<api::Problem> {
    tracing::error!(%error, "colony route storage or transport failed");
    failure(ErrorCode::Unavailable)
}
