//! Trail HTTP operations and resumable progress from the conductor's JetStream records.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use ants_daemon::{
    bus::relayed,
    records::direct_kv::{DirectKv, Entry, Lookup},
};
use ants_proto::api::{self, Change, ChangeOp, Entity, EntityKind, ErrorCode, Event, Refusal, Scope, Snapshot};
use ants_proto::{
    CreditSource, MapCredit, RatingOutcome, RunId, SaveTrailOutcome, SaveTrailReply, SaveTrailRequest, SavedTrail,
    Saver, StatusEvent, StatusUpdate, TRAIL_MAP_BUCKET, TRAIL_RUNS_BUCKET, TRAIL_TIPS_BUCKET, TRAILS_BUCKET, ThreadId,
    TrailAction, TrailChange, TrailName, TrailOutcome, TrailReply, TrailRequest, TrailRun, UserId, subject,
};
use anyhow::Result;
use async_nats::jetstream::consumer::{self, pull};
use chrono::Utc;
use futures::{StreamExt as _, future::BoxFuture};
use hyper::header::{HeaderMap, HeaderValue};
use hyper::{Response, header};
use serde::Serialize;
use uuid::Uuid;

use crate::listener_auth::Principal;
use crate::state::{Bus, Colony};
use crate::{ApiResult, Body, Service, decode, failure, idempotency, json, query};

const WAIT: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(250);

struct TrailHttp<'a> {
    js: &'a async_nats::jetstream::Context,
    domain: Option<&'a ants_proto::JsDomain>,
    path: &'a str,
    headers: &'a HeaderMap,
    body: &'a [u8],
    principal: &'a Principal,
}

impl<'a> TrailHttp<'a> {
    fn parts(&self) -> Vec<&'a str> {
        self.path.split('?').next().unwrap_or(self.path).split('/').collect()
    }

    fn name(&self) -> Option<String> {
        let parts = self.parts();
        if parts.get(4) == Some(&"trail-map") {
            parts.get(6).and_then(|part| selector(part))
        } else {
            parts.get(5).and_then(|part| selector(part))
        }
    }

    fn op(&self) -> Option<&'a str> {
        let parts = self.parts();
        if parts.get(4) == Some(&"trail-map") { parts.get(7).copied() } else { parts.get(6).copied() }
    }
}

pub(super) fn is_trail_scope(name: &str) -> bool {
    name == "trail-runs" || name.starts_with("trail-run:")
}

fn scope_matches(scope: &Scope) -> bool {
    is_trail_scope(scope.as_str())
}

fn scope_matches_name(name: &str) -> bool {
    is_trail_scope(name)
}

async fn presence_watch(
    js: &async_nats::jetstream::Context,
    scopes: &[Scope],
) -> ApiResult<Option<futures::stream::BoxStream<'static, crate::events::Notice>>> {
    if scopes.iter().any(|scope| scope.as_str() == "presence") {
        let watch = crate::events::presence::watch(js).await.map_err(internal)?;
        Ok(Some(presence_notices(watch)))
    } else {
        Ok(None)
    }
}

pub(super) fn presence_notices(
    watch: futures::stream::BoxStream<'static, crate::events::Notice>,
) -> futures::stream::BoxStream<'static, crate::events::Notice> {
    watch.chain(futures::stream::once(async { crate::events::Notice::Ended })).boxed()
}

impl Service {
    fn bus(&self) -> ApiResult<&Bus> {
        self.state.bus.as_ref().ok_or_else(|| failure(ErrorCode::Unavailable))
    }

    pub(crate) async fn start_progress(&self) -> Result<()> {
        let Some(bus) = &self.state.bus else { return Ok(()) };
        self.progress
            .get_or_try_init(|| async {
                let (_, js) = bus.connection().await?;
                let stream = js.get_stream(ants_proto::STREAM).await?;
                if !stream.cached_info().config.subjects.iter().any(|subject| {
                    subject == ants_proto::subject::ALL_TRAIL_PROGRESS || subject == "ants.trail_progress.>"
                        || subject == "ants.>" || subject == ">"
                }) {
                    anyhow::bail!("the ANTS stream does not capture durable trail progress; run ants init with a human's credentials");
                }
                let consumer = stream
                    .get_or_create_consumer(
                        "trail-progress-service",
                        pull::Config {
                            durable_name: Some("trail-progress-service".into()),
                            filter_subject: ants_proto::subject::ALL_TRAIL_PROGRESS.into(),
                            deliver_policy: consumer::DeliverPolicy::All,
                            ack_policy: consumer::AckPolicy::Explicit,
                            max_ack_pending: 1,
                            max_deliver: -1,
                            ..Default::default()
                        },
                    )
                    .await?;
                let js = js.clone();
                let domain = bus.js_domain.clone();
                let task = tokio::spawn(async move {
                    loop {
                        if let Err(error) = Self::collect_progress(&consumer, &js, domain.as_ref()).await {
                            tracing::error!(%error, "collecting durable trail progress");
                        }
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                });
                Ok::<_, anyhow::Error>(task)
            })
            .await?;
        Ok(())
    }

    async fn collect_progress(
        consumer: &consumer::PullConsumer,
        js: &async_nats::jetstream::Context,
        domain: Option<&ants_proto::JsDomain>,
    ) -> Result<()> {
        let mut messages = consumer.messages().await?;
        while let Some(message) = messages.next().await {
            let message = message?;
            let event = serde_json::from_slice::<StatusEvent>(&message.payload).ok();
            if let Some(event) =
                event.filter(|event| event.trail_progress_subject().as_deref() == Some(message.subject.as_str()))
            {
                if let Err(error) = Self::store_progress(js, domain, &event).await {
                    tracing::warn!(%error, ant = %event.ant, "storing durable trail progress");
                    ants_daemon::bus::nak(&message, Some(Duration::from_secs(1))).await;
                    continue;
                }
            } else {
                tracing::warn!(subject = %message.subject, "dropping invalid durable trail progress");
            }
            message.ack().await.map_err(anyhow::Error::from_boxed)?;
        }
        anyhow::bail!("the durable trail progress consumer ended")
    }

    async fn store_progress(
        js: &async_nats::jetstream::Context,
        domain: Option<&ants_proto::JsDomain>,
        event: &StatusEvent,
    ) -> Result<()> {
        let Some((run, part)) = progress_key(event) else { return Ok(()) };
        let key = format!("server.progress.{run}.{part}");
        let kv = DirectKv::whole(js, domain, TRAIL_RUNS_BUCKET).await?;
        let value = serde_json::to_vec(event)?;
        match kv.lookup(&key).await? {
            Lookup::Value(prior) if prior == value => return Ok(()),
            Lookup::NoBucket => anyhow::bail!("trail progress bucket {TRAIL_RUNS_BUCKET} is missing"),
            _ => {}
        }
        kv.put(&key, value).await?;
        Ok(())
    }

    pub(crate) async fn trails(
        &self,
        route: &api::Route,
        path: &str,
        headers: &HeaderMap,
        body: &[u8],
        principal: &Principal,
        _colony: &Colony,
    ) -> ApiResult<Response<Body>> {
        let thread = (route.path == "/v1/colonies/{c}/threads/{t}/trail-runs").then(|| thread_id(path)).transpose()?;
        let (client, js) = self.bus()?.connection().await.map_err(internal)?;
        let domain = self.state.bus.as_ref().and_then(|bus| bus.js_domain.as_ref());
        let http = TrailHttp { js, domain, path, headers, body, principal };
        if let Some(thread) = thread {
            thread_runs(js.clone(), domain.cloned(), thread).await
        } else if route.path.starts_with("/v1/colonies/{c}/trails") {
            saved_routes(route, &http).await
        } else if route.path.starts_with("/v1/colonies/{c}/trail-map") {
            map_routes(route, &http).await
        } else if route.path.starts_with("/v1/colonies/{c}/trail-runs") {
            run_routes(route, &http, client).await
        } else {
            Err(failure(ErrorCode::NotFound))
        }
    }
}

fn thread_id(path: &str) -> ApiResult<ThreadId> {
    if path.contains('?') {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    path.split('/').nth(5).and_then(|id| decode(id).parse().ok()).ok_or_else(|| failure(ErrorCode::InvalidRequest))
}

fn thread_runs(
    js: async_nats::jetstream::Context,
    domain: Option<ants_proto::JsDomain>,
    thread: ThreadId,
) -> BoxFuture<'static, ApiResult<Response<Body>>> {
    Box::pin(async move {
        let kv = DirectKv::whole(&js, domain.as_ref(), TRAIL_RUNS_BUCKET).await.map_err(internal)?.past_relays();
        let mut conductors = BTreeSet::new();
        for filter in [
            format!("*.{}.{}.*", ants_proto::TRAIL_STEPS_ON, thread),
            format!("*.{}.{}", ants_proto::TRAIL_STEPS, thread),
            format!("*.{}", ants_proto::TRAIL_RUNS_INDEX),
        ] {
            for message in kv.lasts(&filter).await.map_err(internal)?.messages {
                if message.value.is_some()
                    && let Some(ant) = message.key.split('.').next().and_then(|key| key.parse().ok())
                {
                    conductors.insert(ant);
                }
            }
        }
        let conductors: Vec<_> = conductors.into_iter().collect();
        let read = move |filter: String| -> BoxFuture<'static, Result<Vec<ants_client::trails::Put>>> {
            let kv = kv.clone();
            Box::pin(async move {
                if !filter.contains(['*', '>']) {
                    let (value, _, at) = kv.lookup_stored(&filter).await?;
                    return match (value, at) {
                        (Lookup::Value(value), Some(at)) => {
                            Ok(vec![ants_client::trails::Put { key: filter, value, at: at.into() }])
                        }
                        (Lookup::NoValue, _) => Ok(Vec::new()),
                        (Lookup::NoBucket, _) => anyhow::bail!("trail runs bucket {TRAIL_RUNS_BUCKET} is missing"),
                        (Lookup::Value(_), None) => anyhow::bail!("reading {filter}: a stored entry has no timestamp"),
                    };
                }
                let mut last = BTreeMap::new();
                for entry in kv.entries_from(&filter, ants_client::requests::Position::all()).await? {
                    if let Entry::Put { seq, key, value, at } = entry {
                        last.entry(key)
                            .and_modify(|old: &mut (u64, Option<Vec<u8>>, std::time::SystemTime)| {
                                if seq > old.0 {
                                    *old = (seq, value.clone(), at);
                                }
                            })
                            .or_insert((seq, value, at));
                    }
                }
                let mut last: Vec<_> = last.into_iter().collect();
                last.sort_unstable_by_key(|(_, (seq, _, _))| *seq);
                Ok(last
                    .into_iter()
                    .filter_map(|(key, (_, value, at))| {
                        value.map(|value| ants_client::trails::Put { key, value, at: at.into() })
                    })
                    .collect())
            })
        };
        let items = ants_client::trails::read_on(read, &conductors, &thread).await.map_err(internal)?;
        json(api::ThreadTrailRuns { items: items.into_iter().map(|(thread, on)| on.into_api(thread)).collect() })
    })
}

async fn saved_routes(route: &api::Route, http: &TrailHttp<'_>) -> ApiResult<Response<Body>> {
    let TrailHttp { js, domain: js_domain, path, headers, body, principal } = *http;
    let name = http.name();
    let parts = http.parts();
    match (route.method, route.path) {
        ("POST", "/v1/colonies/{c}/trails") => {
            human(principal)?;
            let input: api::TrailScriptRequest =
                serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
            let meta = ants_trail::check(&input.script).map_err(|error| trail_refusal(&error.to_string()))?;
            let name = match input.name {
                Some(name) => name,
                None => meta.name.parse().map_err(|error| trail_refusal(&format!("invalid trail name: {error}")))?,
            };
            let trail = SavedTrail {
                name,
                description: meta.description,
                phases: meta.phases,
                places: meta.places,
                script: input.script,
                saved_by: Saver::Human { user: principal.user.id.clone() },
                saved_from: None,
                saved_at: Utc::now(),
            };
            trail.check().map_err(|error| trail_refusal(&error.to_string()))?;
            json(trail)
        }
        ("GET", "/v1/colonies/{c}/trails") => {
            let mut items = saved(js, js_domain).await.map_err(internal)?;
            items.sort_by(|a, b| a.name.cmp(&b.name));
            page(items, path)
        }
        ("GET", "/v1/colonies/{c}/trails/{name}") => {
            let name = trail_name(name.as_deref())?;
            let kv = DirectKv::whole(js, js_domain, TRAILS_BUCKET).await.map_err(internal)?;
            let (found, rev) = kv.lookup_last(name.as_str()).await.map_err(internal)?;
            let value = match found {
                Lookup::Value(value) => value,
                Lookup::NoValue => return Err(failure(ErrorCode::NotFound)),
                Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
            };
            let trail = checked::<SavedTrail>(name.as_str(), &value, |trail| trail.check_key(name.as_str()))
                .ok_or_else(|| failure(ErrorCode::NotFound))?;
            let mut response = json(trail)?;
            if let Ok(value) = HeaderValue::from_str(&rev.to_string()) {
                response.headers_mut().insert(header::ETAG, value);
            }
            Ok(response)
        }
        ("PUT", "/v1/colonies/{c}/trails/{name}") => {
            save(js, js_domain, &trail_name(name.as_deref())?, headers, body, principal).await
        }
        ("DELETE", "/v1/colonies/{c}/trails/{name}") => {
            remove(js, js_domain, &trail_name(name.as_deref())?, headers, principal).await
        }
        ("GET", "/v1/colonies/{c}/trails/{name}/tips") => {
            tips(js, js_domain, &trail_name(name.as_deref())?, path).await
        }
        ("GET", "/v1/colonies/{c}/trails/{name}/ratings") => {
            let name = trail_name(name.as_deref())?;
            ratings(js, js_domain, &name, path).await
        }
        ("POST", "/v1/colonies/{c}/trails/{name}/tips/{id}/retire") => {
            let name = trail_name(name.as_deref())?;
            let tip = parts
                .get(7)
                .map(|part| decode(part))
                .and_then(|id| id.parse().ok())
                .ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
            let supplied: api::TipRetireRequest = if body.is_empty() {
                Default::default()
            } else {
                serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?
            };
            let writers = query(path, "writer");
            if writers.len() > 1 {
                return Err(failure(ErrorCode::InvalidRequest));
            }
            let writer = writers
                .first()
                .map(|value| decode(value).parse().map_err(|_| failure(ErrorCode::InvalidRequest)))
                .transpose()?;
            if supplied.writer.is_some() && writer.is_some() && supplied.writer != writer {
                return Err(failure(ErrorCode::InvalidRequest));
            }
            retire_tip(js, js_domain, &name, &tip, writer.as_ref().or(supplied.writer.as_ref()), principal).await
        }
        _ => Err(failure(ErrorCode::NotFound)),
    }
}

async fn tips(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    name: &TrailName,
    path: &str,
) -> ApiResult<Response<Body>> {
    let board = tip_board(js, domain, name).await.map_err(internal)?;
    let kv = DirectKv::whole(js, domain, TRAILS_BUCKET).await.map_err(internal)?;
    let (saved, _) = kv.lookup_last(name.as_str()).await.map_err(internal)?;
    let script = match saved {
        Lookup::Value(value) => {
            let trail = checked::<SavedTrail>(name.as_str(), &value, |trail| trail.check_key(name.as_str()))
                .ok_or_else(|| failure(ErrorCode::Unavailable))?;
            Some(ants_proto::script_sha256(&trail.script))
        }
        Lookup::NoValue | Lookup::NoBucket => None,
    };
    let keys = query(path, "key");
    let all = query(path, "all");
    if keys.len() > 1 || all.len() > 1 {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let key = keys.first().map(|value| decode(value));
    if key.as_deref().is_some_and(|key| ants_proto::check_tip_key(key).is_err()) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let all = match all.first().copied() {
        Some("true") => true,
        Some("false") | None => false,
        _ => return Err(failure(ErrorCode::InvalidRequest)),
    };
    let now = Utc::now();
    let items = board
        .ranked(now, script.as_deref())
        .into_iter()
        .filter(|tip| {
            (all || tip.status.is_live()) && key.as_deref().is_none_or(|key| tip.tip.tip_key.as_deref() == Some(key))
        })
        .map(ants_proto::RankedTip::from)
        .collect();
    page(items, path)
}

async fn ratings(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    name: &TrailName,
    path: &str,
) -> ApiResult<Response<Body>> {
    let kv = DirectKv::whole(js, domain, ants_proto::TRAIL_RATINGS_BUCKET).await.map_err(internal)?;
    let entries = kv.lasts(&format!("{name}.>")).await.map_err(internal)?;
    let now = Utc::now();
    let mut items = Vec::new();
    for message in entries.messages {
        let Some(value) = message.value else { continue };
        if let Some(rating) =
            checked::<ants_proto::TrailRating>(&message.key, &value, |rating| rating.check_key(&message.key))
            && rating.trail == *name
            && rating.dated(now)
        {
            items.push(rating);
        }
    }
    items.sort_by(|a, b| (b.at, &b.run, &b.conductor).cmp(&(a.at, &a.run, &a.conductor)));
    page(items, path)
}

async fn map_routes(route: &api::Route, http: &TrailHttp<'_>) -> ApiResult<Response<Body>> {
    let TrailHttp { js, domain: js_domain, path, body, principal, .. } = *http;
    let name = http.name();
    let op = http.op();
    match (route.method, route.path) {
        ("GET", "/v1/colonies/{c}/trail-map") => map(js, js_domain, path).await,
        ("GET", "/v1/colonies/{c}/trail-map/proposals") => map_proposals(js, js_domain, path).await,
        ("GET", "/v1/colonies/{c}/trail-map/places/{place}") => {
            let selected = name
                .as_deref()
                .and_then(|name| name.parse::<ants_proto::Place>().ok())
                .ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
            map_place(js, js_domain, &selected, path).await
        }
        ("POST", "/v1/colonies/{c}/trail-map/edges") => {
            let request = serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
            mark(js, js_domain, "new", None, request, principal).await
        }
        ("PUT", "/v1/colonies/{c}/trail-map/edges/{id}")
        | ("POST", "/v1/colonies/{c}/trail-map/edges/{id}/pin")
        | ("POST", "/v1/colonies/{c}/trail-map/edges/{id}/ban")
        | ("POST", "/v1/colonies/{c}/trail-map/edges/{id}/unpin") => {
            let id = name
                .as_deref()
                .filter(|id| *id == "new" || ants_client::trails::map::is_edge_id(id))
                .ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
            let request: api::TrailMapMarkRequest = if body.is_empty() && op.is_some() {
                api::TrailMapMarkRequest { edge: None, from: None, to: None, outcome: None, mark: None, why: None }
            } else {
                serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?
            };
            mark(js, js_domain, id, op, request, principal).await
        }
        ("PUT", "/v1/colonies/{c}/trail-map/places/{place}")
        | ("POST", "/v1/colonies/{c}/trail-map/places/{place}/retire")
        | ("POST", "/v1/colonies/{c}/trail-map/places/{place}/restore") => {
            let selected: ants_proto::Place =
                name.as_deref().and_then(|name| name.parse().ok()).ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
            let request = if let Some(op) = op {
                let request: api::TrailMapPlaceActionRequest = if body.is_empty() {
                    api::TrailMapPlaceActionRequest::default()
                } else {
                    serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?
                };
                api::TrailMapPlaceRequest { retired: request.retired.unwrap_or(op == "retire"), why: request.why }
            } else {
                serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?
            };
            place(js, js_domain, &selected, op, request, principal).await
        }
        _ => Err(failure(ErrorCode::NotFound)),
    }
}

async fn run_routes(
    route: &api::Route,
    http: &TrailHttp<'_>,
    client: &async_nats::Client,
) -> ApiResult<Response<Body>> {
    let TrailHttp { js, domain: js_domain, path, headers, body, principal } = *http;
    let name = http.name();
    let op = http.op();
    match (route.method, route.path) {
        ("GET", "/v1/colonies/{c}/trail-runs") => {
            let runs = list(js, js_domain).await.map_err(internal)?;
            page(runs, path)
        }
        ("GET", "/v1/colonies/{c}/trail-runs/{id}") => {
            let run = run_id(name.as_deref())?;
            let found = find(js, js_domain, &run).await.map_err(internal)?;
            let Some((run, rev)) = found else {
                return Err(failure(ErrorCode::NotFound));
            };
            let mut response = json(run)?;
            if let Ok(value) = HeaderValue::from_str(&rev.to_string()) {
                response.headers_mut().insert(header::ETAG, value);
            }
            Ok(response)
        }
        ("GET", "/v1/colonies/{c}/trail-runs/{id}/journal")
        | ("GET", "/v1/colonies/{c}/trail-runs/{id}/pending")
        | ("GET", "/v1/colonies/{c}/trail-runs/{id}/children") => {
            run_detail(js, js_domain, &run_id(name.as_deref())?, op.unwrap_or_default(), path).await
        }
        ("POST", "/v1/colonies/{c}/trail-runs/{id}/rate") => {
            let run = run_id(name.as_deref())?;
            let request: api::TrailRateRequest =
                serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
            if request.id != idempotency(headers)? {
                return Err(failure(ErrorCode::InvalidRequest));
            }
            rate(js, js_domain, &run, request, principal).await
        }
        ("POST", "/v1/colonies/{c}/trail-runs")
        | ("POST", "/v1/colonies/{c}/trail-runs/{id}/stop")
        | ("POST", "/v1/colonies/{c}/trail-runs/{id}/resume")
        | ("POST", "/v1/colonies/{c}/trail-runs/{id}/credit") => {
            control(client, js, js_domain, (name.as_deref(), op), headers, body, principal).await
        }
        _ => Err(failure(ErrorCode::NotFound)),
    }
}

impl Service {
    pub(crate) async fn trail_events(
        &self,
        path: &str,
        headers: &HeaderMap,
        principal: &Principal,
        colony: &Arc<Colony>,
        following: Vec<ants_proto::Following>,
    ) -> ApiResult<Response<Body>> {
        let values = query(path, "scope");
        let values = values.iter().map(|value| decode(value)).collect::<Vec<_>>();
        let scopes = api::scopes(&values.iter().map(String::as_str).collect::<Vec<_>>()).map_err(failure)?;
        let route = api::route("GET", "/v1/colonies/{c}/events").expect("events route");
        if scopes.iter().any(|scope| {
            !route.allows_scope_for(
                principal.role,
                scope.as_str(),
                principal.user.id.as_str(),
                principal.assistant_of.as_ref().map(UserId::as_str),
            )
        }) {
            return Err(failure(ErrorCode::Forbidden));
        }
        let stream = crate::event_stream(path)?;
        let cursor = event_cursor(headers)?;
        let (js_domain, js) = match self.state.bus.as_ref() {
            Some(bus) => (bus.js_domain.as_ref(), &bus.connection().await.map_err(internal)?.1),
            None => return Err(failure(ErrorCode::Unavailable)),
        };
        let kv = DirectKv::whole(js, js_domain, TRAIL_RUNS_BUCKET).await.map_err(internal)?;
        let source = source(js).await.map_err(internal)?;
        let codec = cursor_codec(colony)?;
        let old = cursor.map(|cursor| trail_cursor(&codec, &self.state, colony, principal, cursor)).transpose()?;
        let messaging_cursor =
            old.as_ref().map(|old| cursor_token(&codec, colony, principal, &old.scopes)).transpose()?;
        let mut initial = Vec::new();
        let mut positions = BTreeMap::new();
        let messaging = scopes
            .iter()
            .filter(|scope| scope.as_str() != "revocations" && scope.as_str() != "presence" && !scope_matches(scope))
            .cloned()
            .collect::<Vec<_>>();
        if let Some(old) = &old {
            for scope in &scopes {
                if let Some(position) = old.scopes.get(scope.as_str()) {
                    positions.insert(scope.to_string(), position.clone());
                }
            }
        }
        let mut messaging_live = crate::LiveState::default();
        let mut messaging_initial = Vec::new();
        if !messaging.is_empty() {
            let frames =
                crate::messaging::snapshots(&self.state, principal, colony, &messaging, messaging_cursor.as_deref())
                    .await?;
            messaging_live = crate::LiveState::new(messaging_cursor.as_deref(), &frames).map_err(internal)?;
            messaging_initial = messaging_frames(frames, &mut positions, &messaging, &codec, colony, principal)?;
        }
        let mut requested = scopes.iter().filter(|scope| scope_matches(scope)).collect::<Vec<_>>();
        requested.sort();
        requested.dedup();
        for scope in requested {
            let (events, position) =
                replay(js, &kv, scope, old.as_ref(), &source, colony.restore_epoch()).await.map_err(internal)?;
            initial.extend(events);
            positions.insert(scope.to_string(), position);
        }
        self.start_progress().await.map_err(internal)?;
        let presence_watch = presence_watch(js, &scopes).await?;
        let (receiver, opened) =
            colony.open_stream(principal, stream, scopes.iter().any(|scope| scope.as_str() == "revocations"))?;
        let mut frames = match initial_frames(initial, &positions, old.as_ref(), &source, &codec, colony, principal) {
            Ok(frames) => frames,
            Err(error) => {
                colony.close_stream(principal, stream, opened);
                return Err(error);
            }
        };
        frames.extend(messaging_initial.into_iter().rev());
        let presence = colony.follow(Some(js), principal, stream, opened, following).await?;
        let state = Live {
            receiver,
            kv,
            source,
            codec,
            colony: colony.clone(),
            principal: principal.clone(),
            scopes,
            positions,
            pending: frames,
            closed: false,
            messaging,
            messaging_live,
            state: self.state.clone(),
            tick: tokio::time::interval(POLL),
            heartbeat: tokio::time::interval(Duration::from_secs(15)),
            stop: self.stop.subscribe(),
            _presence: presence,
            presence_watch,
        };
        let mut response = Response::new(Body::new(http_body_util::StreamBody::new(Live::stream(state))));
        response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
        response.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        Ok(response)
    }
}

fn event_cursor(headers: &HeaderMap) -> ApiResult<Option<&str>> {
    let cursor = headers
        .get("last-event-id")
        .map(|value| value.to_str().map_err(|_| failure(ErrorCode::InvalidCursor)))
        .transpose()?;
    if cursor.is_some_and(|cursor| {
        cursor.is_empty()
            || cursor.len() > 16_384
            || data_encoding::BASE64URL_NOPAD.decode(cursor.as_bytes()).map_or(true, |value| value.len() < 32)
    }) {
        return Err(failure(ErrorCode::InvalidCursor));
    }
    Ok(cursor)
}

fn trail_cursor(
    codec: &api::CursorCodec,
    state: &crate::state::State,
    colony: &Colony,
    principal: &Principal,
    cursor: &str,
) -> ApiResult<api::Cursor> {
    codec
        .decode_colony(cursor, &server_id(colony), &colony.key, &principal.cursor())
        .or_else(|_| state.cursor.decode_colony(cursor, &state.server, &colony.key, &principal.cursor()))
        .or_else(|_| {
            api::CursorCodec::new(&[&colony.trail_cursor_key]).and_then(|codec| {
                codec.decode_colony(
                    cursor,
                    &ants_proto::script_sha256(&data_encoding::HEXLOWER.encode(&colony.trail_cursor_key)),
                    &colony.key,
                    &principal.cursor(),
                )
            })
        })
        .map_err(|_| failure(ErrorCode::InvalidCursor))
}

struct Live {
    receiver: crate::state::Receiver,
    kv: DirectKv,
    source: api::CursorSource,
    codec: api::CursorCodec,
    colony: Arc<Colony>,
    principal: Principal,
    scopes: Vec<Scope>,
    positions: BTreeMap<String, api::Position>,
    pending: Vec<String>,
    closed: bool,
    messaging: Vec<Scope>,
    messaging_live: crate::LiveState,
    state: Arc<crate::state::State>,
    tick: tokio::time::Interval,
    heartbeat: tokio::time::Interval,
    stop: tokio::sync::watch::Receiver<bool>,
    _presence: Vec<crate::events::presence::Lease>,
    presence_watch: Option<futures::stream::BoxStream<'static, crate::events::Notice>>,
}

pub(super) fn initial_frames(
    initial: Vec<Event>,
    positions: &BTreeMap<String, api::Position>,
    old: Option<&api::Cursor>,
    source: &api::CursorSource,
    codec: &api::CursorCodec,
    colony: &Colony,
    principal: &Principal,
) -> ApiResult<Vec<String>> {
    let mut frames = Vec::new();
    let mut sent = BTreeMap::new();
    for event in initial {
        match &event {
            Event::Snapshot(snapshot) => {
                sent.insert(
                    snapshot.scope.to_string(),
                    api::Position { pos: snapshot.watermark, source: source.clone() },
                );
            }
            Event::Change(change) => {
                sent.insert(change.scope.to_string(), api::Position { pos: change.rev, source: source.clone() });
            }
            _ => {}
        }
        if event.carries_id() {
            for (scope, position) in positions {
                if !scope_matches_name(scope) && !sent.contains_key(scope) {
                    sent.insert(scope.clone(), position.clone());
                } else if !sent.contains_key(scope)
                    && let Some(previous) = old.and_then(|old| old.scopes.get(scope))
                {
                    sent.insert(scope.clone(), previous.clone());
                }
            }
        }
        frames.push(frame(event, codec, &server_id(colony), colony, principal, &sent).map_err(internal)?);
    }
    frames.reverse();
    Ok(frames)
}

fn messaging_frames(
    frames: Vec<String>,
    positions: &mut BTreeMap<String, api::Position>,
    scopes: &[Scope],
    codec: &api::CursorCodec,
    colony: &Colony,
    principal: &Principal,
) -> ApiResult<Vec<String>> {
    let mut output = Vec::new();
    for frame in frames {
        let Some(id) = frame.lines().find_map(|line| line.strip_prefix("id: ")) else {
            output.push(frame);
            continue;
        };
        let cursor = codec
            .decode_colony(id, &server_id(colony), &colony.key, &principal.cursor())
            .map_err(|_| failure(ErrorCode::InvalidCursor))?;
        for scope in scopes {
            if let Some(position) = cursor.scopes.get(scope.as_str()) {
                positions.insert(scope.to_string(), position.clone());
            }
        }
        let token = cursor_token(codec, colony, principal, positions)?;
        let frame = frame
            .lines()
            .map(|line| if line.starts_with("id: ") { format!("id: {token}") } else { line.to_owned() })
            .collect::<Vec<_>>()
            .join("\n");
        let frame = format!("{frame}\n");
        output.push(frame);
    }
    Ok(output)
}

fn cursor_token(
    codec: &api::CursorCodec,
    colony: &Colony,
    principal: &Principal,
    positions: &BTreeMap<String, api::Position>,
) -> ApiResult<String> {
    codec
        .colony(&api::Cursor {
            v: api::CursorCodec::VERSION,
            epoch: colony.restore_epoch(),
            colony: colony.key.clone(),
            scopes: positions.clone(),
            server: server_id(colony),
            principal: principal.cursor(),
        })
        .map_err(internal)
}

async fn replay(
    js: &async_nats::jetstream::Context,
    kv: &DirectKv,
    scope: &Scope,
    old: Option<&api::Cursor>,
    source: &api::CursorSource,
    epoch: u64,
) -> Result<(Vec<Event>, api::Position)> {
    let previous = old.and_then(|old| old.scopes.get(scope.as_str()));
    if let Some(previous) =
        previous.filter(|previous| old.is_some_and(|old| old.epoch == epoch) && previous.source == *source)
    {
        let (first, head) = head(js).await?;
        let stale = if previous.pos > 0 {
            kv.entries_after(">", previous.pos - 1).await?.first().is_some_and(|entry| match entry {
                Entry::Put { seq, at, .. } => {
                    *seq == previous.pos
                        && SystemTime::now().duration_since(*at).unwrap_or_default() > api::REPLAY_WINDOW
                }
                _ => false,
            })
        } else {
            false
        };
        if stale {
            return resnapshot(kv, scope, source, Some(api::ResyncReason::StaleCursor)).await;
        }
        if previous.pos > head || (previous.pos > 0 && previous.pos < first) {
            return resnapshot(kv, scope, source, Some(api::ResyncReason::Gap)).await;
        }
        let mut events = Vec::new();
        for entry in kv.entries_after(">", previous.pos).await? {
            if let Entry::Put { seq, key, value, at } = entry
                && let Some((kind, entity, body)) = entity(&key, value.as_deref())
                && matches_scope(scope, &entity, kind)
            {
                if SystemTime::now().duration_since(at).unwrap_or_default() > api::REPLAY_WINDOW {
                    return resnapshot(kv, scope, source, Some(api::ResyncReason::StaleCursor)).await;
                }
                events.push(Event::Change(Change {
                    scope: scope.clone(),
                    kind,
                    key: entity,
                    rev: seq,
                    op: if body.is_some() { ChangeOp::Put } else { ChangeOp::Delete },
                    body: bounded(body),
                }));
            }
        }
        let position = events
            .last()
            .and_then(|event| if let Event::Change(change) = event { Some(change.rev) } else { None })
            .map_or_else(|| previous.clone(), |pos| api::Position { pos, source: source.clone() });
        return Ok((events, position));
    }
    let reason = previous.map(|_| {
        if old.is_some_and(|old| old.epoch != epoch) { api::ResyncReason::Epoch } else { api::ResyncReason::Source }
    });
    resnapshot(kv, scope, source, reason).await
}

async fn resnapshot(
    kv: &DirectKv,
    scope: &Scope,
    source: &api::CursorSource,
    reason: Option<api::ResyncReason>,
) -> Result<(Vec<Event>, api::Position)> {
    let mut events = Vec::new();
    if let Some(reason) = reason {
        events.push(Event::ResyncRequired(api::ResyncRequired { scope: scope.clone(), reason }));
    }
    let (snapshot, pos) = snapshot(kv, scope).await?;
    events.push(Event::Snapshot(snapshot));
    Ok((events, api::Position { pos, source: source.clone() }))
}

impl Live {
    fn stream(
        mut state: Self,
    ) -> impl futures::Stream<Item = Result<hyper::body::Frame<hyper::body::Bytes>, std::convert::Infallible>>
    + Send
    + Sync
    + 'static {
        state.tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        state.heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        state.heartbeat.reset_immediately();
        let (sender, updates) = tokio::sync::mpsc::channel(8);
        let guard = (state.receiver.clone(), state.colony.clone(), state.principal.clone(), state.stop.clone());
        let mut stop = state.stop.clone();
        let receiver = state.receiver.clone();
        tokio::spawn(async move {
            let mut state = state;
            state.heartbeat.tick().await;
            loop {
                tokio::select! {
                    biased;
                    () = crate::stop_set(&mut stop) => return,
                    _ = sender.closed() => return,
                    next = Self::next(state) => match next {
                        Some((frame, next)) => {
                            state = next;
                            tokio::select! {
                                biased;
                                () = crate::stop_set(&mut stop) => return,
                                () = receiver.closed() => return,
                                sent = sender.send(frame) => if sent.is_err() { return; },
                            }
                        }
                        None => return,
                    }
                }
            }
        });
        futures::stream::unfold(Some((updates, guard)), |state| async move {
            let (mut updates, (receiver, colony, principal, mut stop)) = state?;
            let terminal = || {
                (receiver.terminal())().or_else(|| match colony.check(&principal) {
                    Err(error) if error.code == ErrorCode::Revoked => Some(crate::events::revoked("revoked")),
                    Err(error) if error.code == ErrorCode::Fenced => Some(crate::events::revoked("role_changed")),
                    _ => None,
                })
            };
            let emit = |frame: String| Ok(hyper::body::Frame::data(hyper::body::Bytes::from(frame)));
            if let Some(frame) = terminal() {
                return Some((emit(frame), None));
            }
            if *stop.borrow_and_update() {
                return None;
            }
            let frame = tokio::select! {
                biased;
                () = crate::stop_set(&mut stop) => return None,
                frame = updates.recv() => frame,
            };
            let Some(frame) = frame else {
                return terminal().map(|frame| (emit(frame), None));
            };
            if let Some(terminal) = terminal() {
                return Some((emit(terminal), None));
            }
            if frame
                .as_ref()
                .ok()
                .and_then(hyper::body::Frame::data_ref)
                .is_some_and(|data| data.starts_with(b"event: revoked\n"))
            {
                return Some((frame, None));
            }
            Some((frame, Some((updates, (receiver, colony, principal, stop)))))
        })
    }

    async fn next(
        mut self,
    ) -> Option<(Result<hyper::body::Frame<hyper::body::Bytes>, std::convert::Infallible>, Self)> {
        loop {
            if self.closed {
                return None;
            }
            if let Some(frame) = self.pending.pop() {
                return Some((Ok(hyper::body::Frame::data(hyper::body::Bytes::from(frame))), self));
            }
            tokio::select! {
                Some(notice) = async {
                    match self.presence_watch.as_mut() {
                        Some(watch) => watch.next().await,
                        None => std::future::pending().await,
                    }
                } => match notice {
                    crate::events::Notice::Frame(frame) => {
                        return Some((Ok(hyper::body::Frame::data(hyper::body::Bytes::from(frame))), self));
                    }
                    crate::events::Notice::Failed(error) => {
                        tracing::warn!(%error, "SSE presence source failed");
                        return None;
                    }
                    _ => return None,
                },
                value = self.receiver.recv() => match value {
                    Ok(Some(frame)) => {
                        if frame.starts_with("event: resync_required\n") || frame.starts_with("event: revoked\n") {
                            self.closed = true;
                        }
                        return Some((Ok(hyper::body::Frame::data(hyper::body::Bytes::from(frame))), self));
                    }
                    Ok(None) | Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        self.pending.extend(self.scopes.iter().filter(|scope| scope_matches(scope)).filter_map(|scope| {
                            Event::ResyncRequired(api::ResyncRequired { scope: (*scope).clone(), reason: api::ResyncReason::SlowConsumer }).frame(None).ok()
                        }));
                    }
                },
                _ = self.heartbeat.tick() => return Some((Ok(hyper::body::Frame::data(hyper::body::Bytes::from_static(b": keepalive\n\n"))), self)),
                _ = self.tick.tick() => {
                    if self.colony.check(&self.principal).is_err() { return None; }
                    if let Err(error) = self.poll().await {
                        tracing::error!(%error, "reading live trail progress");
                        return None;
                    }
                }
            }
        }
    }

    async fn poll(&mut self) -> Result<()> {
        let start = self
            .positions
            .iter()
            .filter(|(scope, _)| scope_matches_name(scope))
            .map(|(_, pos)| pos.pos)
            .min()
            .unwrap_or_default();
        let entries = self.kv.entries_after(">", start).await?;
        for entry in entries {
            let Entry::Put { seq, key, value, .. } = entry else { continue };
            if let Some((kind, entity, body)) = entity(&key, value.as_deref()) {
                for scope in &self.scopes {
                    if !matches_scope(scope, &entity, kind)
                        || self.positions.get(scope.as_str()).is_some_and(|position| position.pos >= seq)
                    {
                        continue;
                    }
                    let event = Event::Change(Change {
                        scope: scope.clone(),
                        kind,
                        key: entity.clone(),
                        rev: seq,
                        op: if body.is_some() { ChangeOp::Put } else { ChangeOp::Delete },
                        body: bounded(body.clone()),
                    });
                    self.positions.insert(scope.to_string(), api::Position { pos: seq, source: self.source.clone() });
                    if let Ok(frame) = frame(
                        event,
                        &self.codec,
                        &server_id(&self.colony),
                        &self.colony,
                        &self.principal,
                        &self.positions,
                    ) {
                        self.pending.push(frame);
                    }
                }
            }
        }
        if !self.messaging.is_empty() {
            let token = cursor_token(&self.codec, &self.colony, &self.principal, &self.positions)
                .map_err(|error| anyhow::anyhow!("{error:?}"))?;
            let frames =
                crate::messaging::snapshots(&self.state, &self.principal, &self.colony, &self.messaging, Some(&token))
                    .await
                    .map_err(|error| anyhow::anyhow!("{error:?}"))?;
            let mut forwarded = Vec::new();
            for frame in frames {
                forwarded.extend(self.messaging_live.forward(frame)?);
            }
            let frames = messaging_frames(
                forwarded,
                &mut self.positions,
                &self.messaging,
                &self.codec,
                &self.colony,
                &self.principal,
            )
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
            self.pending.extend(frames);
        }
        self.pending.reverse();
        Ok(())
    }
}

fn internal(error: impl std::fmt::Display) -> Box<api::Problem> {
    tracing::error!(%error, "trail service operation failed");
    failure(ErrorCode::Unavailable)
}

fn trail_name(name: Option<&str>) -> ApiResult<TrailName> {
    name.and_then(|name| name.parse::<TrailName>().ok())
        .filter(|name| Uuid::try_parse(name.as_str()).is_err())
        .ok_or_else(|| failure(ErrorCode::InvalidRequest))
}

fn selector(value: &str) -> Option<String> {
    let mut bytes = value.bytes();
    let mut decoded = Vec::new();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let hi = char::from(bytes.next()?).to_digit(16)?;
            let lo = char::from(bytes.next()?).to_digit(16)?;
            decoded.push(u8::try_from(hi * 16 + lo).ok()?);
        } else {
            decoded.push(byte);
        }
    }
    String::from_utf8(decoded).ok()
}

fn run_id(name: Option<&str>) -> ApiResult<RunId> {
    name.and_then(|name| name.parse().ok()).ok_or_else(|| failure(ErrorCode::InvalidRequest))
}

fn checked<T: serde::de::DeserializeOwned>(
    key: &str,
    value: &[u8],
    check: impl FnOnce(&T) -> Result<(), ants_proto::Error>,
) -> Option<T> {
    let value = serde_json::from_slice::<T>(value)
        .inspect_err(|error| tracing::warn!(key, %error, "skipping malformed trail entry"))
        .ok()?;
    if let Err(error) = check(&value) {
        tracing::warn!(key, %error, "skipping malformed trail entry");
        return None;
    }
    Some(value)
}

async fn saved(js: &async_nats::jetstream::Context, domain: Option<&ants_proto::JsDomain>) -> Result<Vec<SavedTrail>> {
    let kv = DirectKv::whole(js, domain, TRAILS_BUCKET).await?;
    let entries = kv.lasts("*").await?;
    Ok(entries
        .messages
        .into_iter()
        .filter_map(|message| {
            let value = message.value?;
            checked::<SavedTrail>(&message.key, &value, |trail| trail.check_key(&message.key))
        })
        .collect())
}

async fn tip_board(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    name: &TrailName,
) -> Result<ants_proto::TipBoard> {
    let kv = DirectKv::whole(js, domain, TRAIL_TIPS_BUCKET).await?;
    let entries = kv.lasts(&format!("{name}.>")).await?;
    Ok(ants_proto::TipBoard::new(
        name.clone(),
        entries.messages.into_iter().filter_map(|message| Some((message.key, message.value?))),
    ))
}

async fn map(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    path: &str,
) -> ApiResult<Response<Body>> {
    let (from, outcome) = map_selectors(path)?;
    let colony = saved(js, domain).await.map_err(internal)?;
    if let Some(ants_client::trails::map::Leaving::Place(place)) = &from {
        validate_place(place, outcome.as_deref(), &colony, false)?;
    }
    let mut map = map_records(js, domain).await?;
    map.saved(colony.iter().map(|trail| trail.name.clone()));
    let listed = ants_client::trails::map::listed(&map, from.as_ref(), outcome.as_deref());
    let items = listed
        .into_iter()
        .map(|listed| api::TrailMapEdge { summary: listed.summary, id: listed.id, rate: listed.rate })
        .collect();
    let page: api::Page<api::TrailMapEdge> = page_value(items, path)?;
    json(api::TrailMapPage {
        edges: page.items.clone(),
        items: page.items,
        retired: map.retired().cloned().collect(),
        next_cursor: page.next_cursor,
    })
}

fn map_selectors(path: &str) -> ApiResult<(Option<ants_client::trails::map::Leaving>, Option<String>)> {
    let from = query(path, "from")
        .into_iter()
        .chain(query(path, "place"))
        .map(|value| selector(value).ok_or_else(|| failure(ErrorCode::InvalidRequest)))
        .collect::<ApiResult<Vec<_>>>()?;
    if from.len() > 1 {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let from = from
        .first()
        .map(|from| from.parse::<ants_client::trails::map::Leaving>().map_err(|_| failure(ErrorCode::InvalidRequest)))
        .transpose()?;
    let outcomes = query(path, "outcome");
    if outcomes.len() > 1 {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let outcome =
        outcomes.first().map(|value| selector(value).ok_or_else(|| failure(ErrorCode::InvalidRequest))).transpose()?;
    if outcome.as_deref().is_some_and(|outcome| !ants_proto::is_outcome_name(outcome)) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    Ok((from, outcome))
}

async fn map_records(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
) -> ApiResult<ants_proto::TrailMap> {
    let kv = DirectKv::whole(js, domain, TRAIL_MAP_BUCKET).await.map_err(internal)?;
    let entries = kv.lasts(">").await.map_err(internal)?;
    Ok(ants_client::trails::map::read(
        Utc::now(),
        entries.messages.into_iter().filter_map(|message| Some((message.key, message.value?))),
    ))
}

async fn map_proposals(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    path: &str,
) -> ApiResult<Response<Body>> {
    use ants_client::trails::map::{listed, proposals};

    let (from, outcome) = map_selectors(path)?;
    let colony = if from.is_some() || outcome.is_some() { saved(js, domain).await.map_err(internal)? } else { vec![] };
    if let Some(ants_client::trails::map::Leaving::Place(place)) = &from {
        validate_place(place, outcome.as_deref(), &colony, false)?;
    }
    let mut map = map_records(js, domain).await?;
    if from.is_some() || outcome.is_some() {
        map.saved(colony.iter().map(|trail| trail.name.clone()));
    }
    let places = if from.is_some() || outcome.is_some() {
        let edges = listed(&map, from.as_ref(), outcome.as_deref());
        proposals::shown_places(from.as_ref(), outcome.as_deref(), &edges)
    } else {
        None
    };
    let items = proposals::listed(&map, places.as_deref())
        .into_iter()
        .map(|proposed| api::TrailMapProposal { ant: proposed.ant, dream: proposed.dream, proposal: proposed.proposal })
        .collect();
    page(items, path)
}

async fn map_place(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    place: &ants_proto::Place,
    path: &str,
) -> ApiResult<Response<Body>> {
    let outcomes = query(path, "outcome");
    if outcomes.len() > 1 {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let outcome =
        outcomes.first().map(|value| selector(value).ok_or_else(|| failure(ErrorCode::InvalidRequest))).transpose()?;
    if outcome.as_deref().is_some_and(|outcome| !ants_proto::is_outcome_name(outcome)) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let colony = saved(js, domain).await.map_err(internal)?;
    validate_place(place, outcome.as_deref(), &colony, true)?;
    let trail = colony.iter().find(|trail| trail.name == place.trail).ok_or_else(|| failure(ErrorCode::NotFound))?;
    let description = ants_proto::trail_places(&trail.name, &trail.description, &trail.places)
        .into_iter()
        .find_map(|(known, description)| (known == *place).then_some(description))
        .ok_or_else(|| failure(ErrorCode::NotFound))?;
    let board = tip_board(js, domain, &trail.name).await.map_err(internal)?;
    let tips = board
        .under(&ants_proto::fork_tip_key(place), Utc::now(), Some(&ants_proto::script_sha256(&trail.script)))
        .into_iter()
        .take(5)
        .map(|ranked| ranked.tip.clone())
        .collect();
    let map = map_records(js, domain).await?;
    let proposals = ants_client::trails::map::proposals::listed(&map, Some(std::slice::from_ref(place)))
        .into_iter()
        .map(|proposed| api::TrailMapProposal { ant: proposed.ant, dream: proposed.dream, proposal: proposed.proposal })
        .collect();
    json(api::TrailMapPlace { place: place.clone(), description, tips, proposals })
}

fn validate_place(
    place: &ants_proto::Place,
    outcome: Option<&str>,
    colony: &[SavedTrail],
    known: bool,
) -> ApiResult<()> {
    if Uuid::try_parse(place.trail.as_str()).is_ok() {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    if let Some(trail) = colony.iter().find(|trail| trail.name == place.trail) {
        ants_client::trails::map::check(place, outcome, &trail.name, &trail.description, &trail.places)
            .map_err(|_| failure(ErrorCode::InvalidRequest))
    } else if known {
        Err(failure(ErrorCode::NotFound))
    } else {
        Ok(())
    }
}

fn map_reason(why: Option<String>) -> ApiResult<Option<String>> {
    let why = why.as_deref().map(str::trim).filter(|why| !why.is_empty());
    if why.is_some_and(|why| why.chars().count() > ants_proto::MAX_CREDIT_WHY) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    Ok(why.map(|why| ants_proto::one_line(why, ants_proto::MAX_CREDIT_WHY)))
}

fn trail_refusal(reason: &str) -> Box<api::Problem> {
    let mut problem = failure(ErrorCode::Refused);
    problem.refusal = Some(Refusal::Trail { reason: reason.to_owned() });
    problem
}

fn human(principal: &Principal) -> ApiResult<()> {
    if matches!(principal.role, api::Role::Human | api::Role::Admin | api::Role::Server) {
        Ok(())
    } else {
        Err(failure(ErrorCode::Forbidden))
    }
}

fn trail_problem(code: ErrorCode, detail: String) -> Box<api::Problem> {
    let mut problem = failure(code);
    problem.detail = Some(detail);
    problem
}

async fn mark(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    id: &str,
    op: Option<&str>,
    request: api::TrailMapMarkRequest,
    principal: &Principal,
) -> ApiResult<Response<Body>> {
    human(principal)?;
    let explicit = request.edge.is_some() || request.to.is_some();
    let edge = if let Some(edge) = request.edge {
        if request.from.is_some() || request.to.is_some() || request.outcome.is_some() {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        ants_proto::MapEdge {
            from: edge
                .from
                .map(|from| from.from().ok_or_else(|| failure(ErrorCode::InvalidRequest)))
                .transpose()?
                .flatten(),
            outcome: edge.outcome,
            to: edge.to.place().ok_or_else(|| failure(ErrorCode::InvalidRequest))?,
        }
    } else if let Some(to) = request.to {
        ants_proto::MapEdge {
            from: request
                .from
                .map(|from| from.from().ok_or_else(|| failure(ErrorCode::InvalidRequest)))
                .transpose()?
                .flatten(),
            outcome: request.outcome,
            to: to.place().ok_or_else(|| failure(ErrorCode::InvalidRequest))?,
        }
    } else {
        if id == "new" || request.from.is_some() || request.outcome.is_some() {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        let kv = DirectKv::whole(js, domain, TRAIL_MAP_BUCKET).await.map_err(internal)?;
        let entries = kv.lasts(">").await.map_err(internal)?;
        let map = ants_client::trails::map::read(
            Utc::now(),
            entries.messages.into_iter().filter_map(|message| Some((message.key, message.value?))),
        );
        ants_client::trails::map::by_id(&map, id).ok_or_else(|| failure(ErrorCode::NotFound))?
    };
    if edge.to.to_string().parse::<ants_proto::Place>().as_ref() != Ok(&edge.to)
        || edge.from.as_ref().is_some_and(|from| from.to_string().parse::<ants_proto::Place>().as_ref() != Ok(from))
        || edge.check().is_err()
        || (id != "new" && id != edge.id())
    {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let colony = saved(js, domain).await.map_err(internal)?;
    if explicit {
        if let Some(from) = &edge.from {
            validate_place(from, edge.outcome.as_deref(), &colony, true)?;
        }
        validate_place(&edge.to, None, &colony, true)?;
    }
    let mark = match op {
        Some("pin") if request.mark.is_none_or(|mark| mark == ants_proto::EdgeMark::Pinned) => {
            Some(ants_proto::EdgeMark::Pinned)
        }
        Some("ban") if request.mark.is_none_or(|mark| mark == ants_proto::EdgeMark::Banned) => {
            Some(ants_proto::EdgeMark::Banned)
        }
        Some("unpin") if request.mark.is_none() => None,
        Some(_) => return Err(failure(ErrorCode::InvalidRequest)),
        None => request.mark,
    };
    let why = map_reason(request.why)?;
    let kv = DirectKv::whole(js, domain, TRAIL_MAP_BUCKET).await.map_err(internal)?;
    let key = ants_proto::trail_map_mark_key(&edge);
    let (found, last) = kv.lookup_last(&key).await.map_err(internal)?;
    let earlier = match found {
        Lookup::Value(value) => checked::<ants_proto::MapMark>(&key, &value, |mark| mark.check_key(&key)),
        Lookup::NoValue => None,
        Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
    };
    let stored = match mark {
        Some(mark) => {
            Some(ants_proto::MapMark { edge: edge.clone(), mark, by: principal.user.id.clone(), why, at: Utc::now() })
        }
        None if earlier.is_none() => return Err(trail_refusal(&format!("edge {edge} is neither pinned nor banned"))),
        None => None,
    };
    let updated = if let Some(stored) = &stored {
        kv.update(&key, serde_json::to_vec(stored).map_err(internal)?, last).await.map_err(internal)?
    } else {
        kv.delete_expecting(&key, last, None).await.map_err(internal)?
    };
    if !updated {
        return Err(failure(ErrorCode::Conflict));
    }
    json(api::TrailMapMarkReply { id: edge.id(), edge, mark: stored })
}

async fn place(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    place: &ants_proto::Place,
    op: Option<&str>,
    request: api::TrailMapPlaceRequest,
    principal: &Principal,
) -> ApiResult<Response<Body>> {
    human(principal)?;
    if place.to_string().parse::<ants_proto::Place>().as_ref() != Ok(place) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    if matches!((op, request.retired), (Some("retire"), false) | (Some("restore"), true)) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let colony = saved(js, domain).await.map_err(internal)?;
    if request.retired {
        validate_place(place, None, &colony, true)?;
    }
    let why = map_reason(request.why)?;
    let kv = DirectKv::whole(js, domain, TRAIL_MAP_BUCKET).await.map_err(internal)?;
    let key = ants_proto::trail_map_retired_key(place);
    let (found, last) = kv.lookup_last(&key).await.map_err(internal)?;
    let earlier = match found {
        Lookup::Value(value) => checked::<ants_proto::PlaceRetired>(&key, &value, |retired| retired.check_key(&key)),
        Lookup::NoValue => None,
        Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
    };
    let stored = if request.retired {
        Some(ants_proto::PlaceRetired { place: place.clone(), by: principal.user.id.clone(), why, at: Utc::now() })
    } else if earlier.is_some() {
        None
    } else {
        return Err(trail_refusal(&format!("place {place} is not retired")));
    };
    let updated = if let Some(stored) = &stored {
        kv.update(&key, serde_json::to_vec(stored).map_err(internal)?, last).await.map_err(internal)?
    } else {
        kv.delete_expecting(&key, last, None).await.map_err(internal)?
    };
    if !updated {
        return Err(failure(ErrorCode::Conflict));
    }
    json(api::TrailMapPlaceReply { place: place.clone(), retired: stored })
}

async fn retire_tip(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    name: &TrailName,
    id: &ants_proto::TipId,
    writer: Option<&UserId>,
    principal: &Principal,
) -> ApiResult<Response<Body>> {
    human(principal)?;
    let board = tip_board(js, domain, name).await.map_err(internal)?;
    let now = Utc::now();
    let mut tip = match board.tip(id, writer, now, None) {
        Ok(ranked) if ranked.status.is_live() => ranked.tip.clone(),
        Ok(_) => return Err(trail_refusal(&format!("tip {id} of trail {name} is retired already"))),
        Err(writers) if writers.is_empty() => return Err(failure(ErrorCode::NotFound)),
        Err(_) if writer.is_some() => return Err(failure(ErrorCode::NotFound)),
        Err(writers) => {
            let writers = writers.iter().map(ToString::to_string).collect::<Vec<_>>();
            return Err(trail_problem(
                ErrorCode::Conflict,
                format!("tips of {} on trail {name} share id {id}: name the tip's writer", writers.join(", ")),
            ));
        }
    };
    let retired = ants_proto::TipRetired { by: Some(principal.user.id.clone()), at: now };
    let kv = DirectKv::whole(js, domain, TRAIL_TIPS_BUCKET).await.map_err(internal)?;
    let key = tip.retired_key();
    let (found, last) = kv.lookup_last(&key).await.map_err(internal)?;
    match found {
        Lookup::Value(_) => return Err(trail_refusal(&format!("tip {id} of trail {name} is retired already"))),
        Lookup::NoValue => {}
        Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
    }
    if !kv.update(&key, serde_json::to_vec(&retired).map_err(internal)?, last).await.map_err(internal)? {
        return Err(failure(ErrorCode::Conflict));
    }
    tip.retired = Some(retired);
    json(tip)
}

async fn rate(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    id: &RunId,
    request: api::TrailRateRequest,
    principal: &Principal,
) -> ApiResult<Response<Body>> {
    let (run, _) = find(js, domain, id).await.map_err(internal)?.ok_or_else(|| failure(ErrorCode::NotFound))?;
    if principal.user.id != run.conductor {
        return Err(failure(ErrorCode::NotYours));
    }
    if matches!(run.state, ants_proto::RunState::Running | ants_proto::RunState::Waiting) {
        return Err(trail_refusal(&format!("run {id} is still {}", run.state.name())));
    }
    if request.task.trim().is_empty()
        || request.task.chars().count() > ants_proto::MAX_RATING_TASK
        || request.why.trim().is_empty()
        || request.why.chars().count() > ants_proto::MAX_RATING_WHY
    {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let colony = saved(js, domain).await.map_err(internal)?;
    let mut ratings = Vec::new();
    let mut unsaved = Vec::new();
    for (trail, script) in ants_proto::route_trails(&run) {
        if !colony.iter().any(|saved| saved.name == trail) {
            unsaved.push(trail);
        } else {
            ratings.push((trail, script));
        }
    }
    for trail in &colony {
        if matches!(&trail.saved_by, Saver::Ant { user } if *user == run.conductor)
            && trail.saved_from.as_ref() == Some(id)
            && !ratings.iter().any(|(name, _)| name == &trail.name)
        {
            ratings.push((trail.name.clone(), ants_proto::script_sha256(&trail.script)));
        }
    }
    let kv = DirectKv::whole(js, domain, ants_proto::TRAIL_RATINGS_BUCKET).await.map_err(internal)?;
    let mut trails = Vec::new();
    for (trail, script) in ratings {
        let rating = ants_proto::TrailRating {
            trail,
            conductor: principal.user.id.clone(),
            run: id.clone(),
            outcome: request.outcome,
            task: request.task.trim().to_owned(),
            why: request.why.trim().to_owned(),
            script,
            untrusted: !run.origin.trusted(),
            at: Utc::now(),
        };
        rating.check().map_err(|_| failure(ErrorCode::InvalidRequest))?;
        kv.put(rating.key(), serde_json::to_vec(&rating).map_err(internal)?).await.map_err(internal)?;
        trails.push(rating.trail);
    }
    if run.route.iter().any(|leg| ants_proto::leg_place(leg).is_some()) {
        let credit = MapCredit {
            conductor: run.conductor.clone(),
            run: id.clone(),
            outcome: request.outcome,
            source: CreditSource::Own,
            by: principal.user.id.clone(),
            task: Some(request.task.trim().to_owned()),
            why: Some(request.why.trim().to_owned()),
            at: Utc::now(),
        };
        let kv = DirectKv::whole(js, domain, TRAIL_MAP_BUCKET).await.map_err(internal)?;
        let mut updated = false;
        for _ in 0..8 {
            let (found, last) = kv.lookup_last(credit.key()).await.map_err(internal)?;
            let earlier = match found {
                Lookup::Value(value) => {
                    checked::<MapCredit>(&credit.key(), &value, |credit| credit.check_key(&credit.key()))
                }
                Lookup::NoValue => None,
                Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
            };
            if earlier.as_ref().is_some_and(|earlier| !credit.outweighs(earlier)) {
                updated = true;
                break;
            }
            if kv.update(credit.key(), serde_json::to_vec(&credit).map_err(internal)?, last).await.map_err(internal)? {
                updated = true;
                break;
            }
        }
        if !updated {
            return Err(failure(ErrorCode::Conflict));
        }
    }
    json(api::TrailRateReply { run: id.clone(), trails, unsaved })
}

fn page<T: Serialize>(items: Vec<T>, path: &str) -> ApiResult<Response<Body>> {
    json(page_value(items, path)?)
}

fn page_value<T>(items: Vec<T>, path: &str) -> ApiResult<api::Page<T>> {
    let limits = query(path, "limit");
    let cursors = query(path, "cursor");
    if limits.len() > 1 || cursors.len() > 1 {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let limit = limits
        .first()
        .map(|value| value.parse::<usize>().map_err(|_| failure(ErrorCode::InvalidRequest)))
        .transpose()?
        .unwrap_or(100);
    if !(1..=1000).contains(&limit) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let cursor = cursors
        .first()
        .map(|value| {
            let bytes = data_encoding::BASE64URL_NOPAD
                .decode(value.as_bytes())
                .map_err(|_| failure(ErrorCode::InvalidCursor))?;
            let text = std::str::from_utf8(&bytes).map_err(|_| failure(ErrorCode::InvalidCursor))?;
            text.parse::<usize>().map_err(|_| failure(ErrorCode::InvalidCursor))
        })
        .transpose()?
        .unwrap_or_default();
    let next = cursor
        .checked_add(limit)
        .filter(|next| *next < items.len())
        .map(|next| data_encoding::BASE64URL_NOPAD.encode(next.to_string().as_bytes()));
    let items = items.into_iter().skip(cursor).take(limit).collect::<Vec<_>>();
    Ok(api::Page { items, next_cursor: next })
}

fn save_reply(request: &SaveTrailRequest, outcome: SaveTrailOutcome) -> ApiResult<Response<Body>> {
    json(SaveTrailReply { request_id: request.id, ant: request.ant.clone(), outcome })
}

fn save_reply_for(principal: &Principal, headers: &HeaderMap, outcome: SaveTrailOutcome) -> ApiResult<Response<Body>> {
    json(SaveTrailReply { request_id: idempotency(headers)?, ant: principal.user.id.clone(), outcome })
}

async fn save(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    name: &TrailName,
    headers: &HeaderMap,
    body: &[u8],
    principal: &Principal,
) -> ApiResult<Response<Body>> {
    let request: SaveTrailRequest = serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
    if request.id != idempotency(headers)? || request.ant != principal.user.id {
        return Err(failure(ErrorCode::NotYours));
    }
    let TrailChange::Save { trail, last } = &request.change else { return Err(failure(ErrorCode::InvalidRequest)) };
    if trail.name != *name || trail.saved_by.user() != &principal.user.id {
        return Err(failure(ErrorCode::NotYours));
    }
    if matches!(principal.role, api::Role::Ant | api::Role::AssistantOf) && !matches!(trail.saved_by, Saver::Ant { .. })
        || matches!(principal.role, api::Role::Human | api::Role::Admin)
            && !matches!(trail.saved_by, Saver::Human { .. })
    {
        return Err(failure(ErrorCode::NotYours));
    }
    trail.check().map_err(|_| failure(ErrorCode::InvalidRequest))?;
    let kv = DirectKv::whole(js, domain, TRAILS_BUCKET).await.map_err(internal)?;
    let (found, seq) = kv.lookup_last(name.as_str()).await.map_err(internal)?;
    let (old, actual) = match found {
        Lookup::Value(value) => (serde_json::from_slice::<SavedTrail>(&value).ok(), Some(seq)),
        Lookup::NoValue => (None, None),
        Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
    };
    if last != &actual {
        return save_reply(&request, SaveTrailOutcome::Changed);
    }
    if matches!(principal.role, api::Role::Ant | api::Role::AssistantOf)
        && old.as_ref().is_some_and(|old| old.saved_by != Saver::Ant { user: principal.user.id.clone() })
    {
        return save_reply(&request, SaveTrailOutcome::Refused { why: format!("trail {name} is another's") });
    }
    if !kv.update(name.as_str(), serde_json::to_vec(trail).map_err(internal)?, seq).await.map_err(internal)? {
        return save_reply(&request, SaveTrailOutcome::Changed);
    }
    json(SaveTrailReply { request_id: request.id, ant: request.ant, outcome: SaveTrailOutcome::Done })
}

async fn remove(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    name: &TrailName,
    headers: &HeaderMap,
    principal: &Principal,
) -> ApiResult<Response<Body>> {
    let kv = DirectKv::whole(js, domain, TRAILS_BUCKET).await.map_err(internal)?;
    let (found, seq) = kv.lookup_last(name.as_str()).await.map_err(internal)?;
    let old = match found {
        Lookup::Value(value) => serde_json::from_slice::<SavedTrail>(&value).ok(),
        Lookup::NoValue => None,
        Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
    };
    if old.is_none() {
        return Err(failure(ErrorCode::NotFound));
    }
    if matches!(principal.role, api::Role::Ant | api::Role::AssistantOf)
        && old.as_ref().is_some_and(|old| old.saved_by != Saver::Ant { user: principal.user.id.clone() })
    {
        return save_reply_for(
            principal,
            headers,
            SaveTrailOutcome::Refused { why: format!("trail {name} is another's") },
        );
    }
    if !kv.delete_expecting(name.as_str(), seq, None).await.map_err(internal)? {
        return save_reply_for(principal, headers, SaveTrailOutcome::Changed);
    }
    for bucket in [TRAIL_TIPS_BUCKET, ants_proto::TRAIL_RATINGS_BUCKET] {
        let kv = DirectKv::whole(js, domain, bucket).await.map_err(internal)?;
        let entries = kv.lasts(&format!("{name}.>")).await.map_err(internal)?;
        for message in entries.messages {
            if message.value.is_some() {
                kv.delete(&message.key).await.map_err(internal)?;
            }
        }
    }
    save_reply_for(principal, headers, SaveTrailOutcome::Done)
}

async fn control(
    client: &async_nats::Client,
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    selection: (Option<&str>, Option<&str>),
    headers: &HeaderMap,
    body: &[u8],
    principal: &Principal,
) -> ApiResult<Response<Body>> {
    let (name, op) = selection;
    let request: TrailRequest = serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
    if request.by != principal.user.id {
        return Err(failure(ErrorCode::NotYours));
    }
    if request.id != idempotency(headers)? {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let selected = name.map(|id| run_id(Some(id))).transpose()?;
    let action_run = match &request.action {
        TrailAction::Start { .. } => None,
        TrailAction::Stop { run } | TrailAction::Resume { run, .. } | TrailAction::Credit { run, .. } => Some(run),
    };
    if selected.as_ref().is_some() && selected.as_ref() != action_run
        || selected.is_none() && action_run.is_some()
        || selected.is_some() && action_run.is_none()
    {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let kind = match &request.action {
        TrailAction::Start { .. } => None,
        TrailAction::Stop { .. } => Some("stop"),
        TrailAction::Resume { .. } => Some("resume"),
        TrailAction::Credit { .. } => Some("credit"),
    };
    if kind != op {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    if let Some(run) = action_run {
        let found = find(js, domain, run).await.map_err(internal)?;
        let Some((found, _)) = found else { return Err(failure(ErrorCode::NotFound)) };
        if found.conductor != request.ant {
            return Err(failure(ErrorCode::NotYours));
        }
        if matches!(request.action, TrailAction::Credit { .. }) {
            if !matches!(principal.role, api::Role::Human | api::Role::Admin | api::Role::Server) {
                return Err(failure(ErrorCode::Forbidden));
            }
            let TrailAction::Credit { outcome, why, .. } = &request.action else { unreachable!() };
            credit(js, domain, &found, *outcome, why.as_deref(), &request.by).await?;
            return json(request.answer(TrailOutcome::Credited { run: run.clone() }));
        }
        if matches!(principal.role, api::Role::Ant | api::Role::AssistantOf)
            && (request.ant != principal.user.id || !matches!(request.action, TrailAction::Stop { .. }))
        {
            return Err(failure(ErrorCode::Forbidden));
        }
    } else if matches!(principal.role, api::Role::Ant | api::Role::AssistantOf) {
        return Err(failure(ErrorCode::Forbidden));
    }
    let response = ask(client, &request).await?;
    json(response)
}

async fn list(js: &async_nats::jetstream::Context, domain: Option<&ants_proto::JsDomain>) -> Result<Vec<TrailRun>> {
    let kv = DirectKv::whole(js, domain, TRAIL_RUNS_BUCKET).await?;
    let entries = kv.lasts("*.*").await?;
    let mut runs = Vec::new();
    for message in entries.messages {
        if ants_proto::parse_trail_run_key(&message.key).is_none() {
            continue;
        }
        let Some(value) = message.value else { continue };
        if let Some(run) = checked::<TrailRun>(&message.key, &value, |run| {
            if run.key() == message.key {
                Ok(())
            } else {
                Err(ants_proto::Error::ForeignUser {
                    kind: "trail run",
                    user: run.conductor.clone(),
                    at: message.key.clone(),
                })
            }
        }) {
            runs.push(run);
        }
    }
    runs.sort_by(|a, b| (a.started_at, &a.run).cmp(&(b.started_at, &b.run)));
    Ok(runs)
}

async fn find(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    run: &RunId,
) -> Result<Option<(TrailRun, u64)>> {
    let kv = DirectKv::whole(js, domain, TRAIL_RUNS_BUCKET).await?;
    let entries = kv.lasts(&format!("*.{run}")).await?;
    for message in entries.messages {
        let Some(value) = message.value else { continue };
        if let Some(found) = checked::<TrailRun>(&message.key, &value, |found| {
            if found.run == *run && found.key() == message.key {
                Ok(())
            } else {
                Err(ants_proto::Error::ForeignUser {
                    kind: "trail run",
                    user: found.conductor.clone(),
                    at: message.key.clone(),
                })
            }
        }) {
            return Ok(Some((found, message.seq)));
        }
    }
    Ok(None)
}

async fn run_detail(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    run: &RunId,
    op: &str,
    path: &str,
) -> ApiResult<Response<Body>> {
    let (run, _) = find(js, domain, run).await.map_err(internal)?.ok_or_else(|| failure(ErrorCode::NotFound))?;
    let kv = DirectKv::whole(js, domain, TRAIL_RUNS_BUCKET).await.map_err(internal)?;
    match op {
        "journal" => {
            let key = format!("{}.call.", ants_proto::trail_run_key(&run.conductor, &run.run));
            let entries = kv.lasts(&format!("{key}*")).await.map_err(internal)?;
            let mut items = Vec::new();
            for entry in entries.messages {
                let Some(value) = entry.value else { continue };
                let Some(call) = entry.key.strip_prefix(&key).and_then(|call| call.parse::<u32>().ok()) else {
                    continue;
                };
                if let Some(item) = checked::<ants_proto::JournalEntry>(&entry.key, &value, |item| {
                    if item.call == call {
                        Ok(())
                    } else {
                        Err(ants_proto::Error::InvalidId { kind: "trail journal call", value: entry.key.clone() })
                    }
                }) {
                    items.push(item);
                }
            }
            items.sort_by_key(|item| item.call);
            page(items, path)
        }
        "pending" => {
            if run.finished() {
                return json(api::TrailRunPending::default());
            }
            let key = ants_proto::trail_session_key(&run.conductor, &run.run);
            let (value, _) = kv.lookup_last(&key).await.map_err(internal)?;
            let session = match value {
                Lookup::Value(value) => Some(
                    serde_json::from_slice::<ants_proto::TrailSession>(&value)
                        .map_err(|error| anyhow::anyhow!("reading trail session {key}: {error}"))
                        .map_err(internal)?,
                ),
                Lookup::NoValue => None,
                Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
            };
            let (pending, queued, changes) =
                session.map_or_default(|session| (session.pending, session.queued, session.changes));
            json(api::TrailRunPending { pending, queued, changes })
        }
        "children" => {
            let entries = kv.lasts(&format!("{}.*", run.conductor)).await.map_err(internal)?;
            let mut items = Vec::new();
            for entry in entries.messages {
                if ants_proto::parse_trail_run_key(&entry.key).is_none() {
                    continue;
                }
                let Some(value) = entry.value else { continue };
                if let Some(child) = checked::<TrailRun>(&entry.key, &value, |child| {
                    if child.conductor == run.conductor && child.key() == entry.key {
                        Ok(())
                    } else {
                        Err(ants_proto::Error::ForeignUser {
                            kind: "trail run",
                            user: child.conductor.clone(),
                            at: entry.key.clone(),
                        })
                    }
                }) && child.parent.as_ref().is_some_and(|parent| parent.run == run.run)
                {
                    items.push(child);
                }
            }
            items.sort_by(|a, b| (a.started_at, &a.run).cmp(&(b.started_at, &b.run)));
            page(items, path)
        }
        _ => Err(failure(ErrorCode::NotFound)),
    }
}

async fn ask(client: &async_nats::Client, request: &TrailRequest) -> ApiResult<TrailReply> {
    let mut answers = relayed::subscribe(client, request.reply_subject()).await.map_err(internal)?;
    client.publish(request.subject(), serde_json::to_vec(request).map_err(internal)?.into()).await.map_err(internal)?;
    client.flush().await.map_err(internal)?;
    let deadline = tokio::time::Instant::now() + WAIT;
    while let Ok(Some(message)) = tokio::time::timeout_at(deadline, answers.next()).await {
        let Ok(reply) = serde_json::from_slice::<TrailReply>(&message.payload) else { continue };
        if reply.request_id != request.id || reply.check_subject(&message.subject).is_err() {
            continue;
        }
        if let TrailOutcome::Refused { error } = &reply.outcome {
            let mut problem = failure(ErrorCode::Refused);
            problem.refusal = Some(Refusal::Trail { reason: error.clone() });
            return Err(problem);
        }
        return Ok(reply);
    }
    Err(failure(ErrorCode::Unavailable))
}

async fn credit(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    run: &TrailRun,
    outcome: RatingOutcome,
    why: Option<&str>,
    by: &UserId,
) -> ApiResult<()> {
    if !run.route.iter().any(|leg| ants_proto::leg_place(leg).is_some()) {
        return Err(failure(ErrorCode::Refused));
    }
    let why = why.map(str::trim).filter(|why| !why.is_empty());
    if why.is_some_and(|why| why.chars().count() > ants_proto::MAX_CREDIT_WHY) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let credit = MapCredit {
        conductor: run.conductor.clone(),
        run: run.run.clone(),
        outcome,
        source: CreditSource::Human,
        by: by.clone(),
        task: None,
        why: why.map(str::to_owned),
        at: Utc::now(),
    };
    let kv = DirectKv::whole(js, domain, TRAIL_MAP_BUCKET).await.map_err(internal)?;
    for _ in 0..8 {
        let (_, last) = kv.lookup_last(credit.key()).await.map_err(internal)?;
        if kv.update(&credit.key(), serde_json::to_vec(&credit).map_err(internal)?, last).await.map_err(internal)? {
            return Ok(());
        }
    }
    Err(failure(ErrorCode::Conflict))
}

fn progress_key(event: &StatusEvent) -> Option<(&RunId, String)> {
    ants_client::trails::progress_run(event)?;
    match &event.update {
        StatusUpdate::Step { run, call, step_thread, .. } => Some((run, format!("step.{call}.{step_thread}"))),
        StatusUpdate::Phase { run, .. } => Some((run, "phase".into())),
        StatusUpdate::Leg { run, leg, .. } => Some((run, format!("leg.{leg}"))),
        StatusUpdate::Navigation { run, .. } => Some((run, "navigation".into())),
        StatusUpdate::RunEnded { run, .. } => Some((run, "end".into())),
        _ => None,
    }
}

pub(super) fn entity(key: &str, value: Option<&[u8]>) -> Option<(EntityKind, String, Option<serde_json::Value>)> {
    if let Some((conductor, id)) = ants_proto::parse_trail_run_key(key) {
        if let Some(value) = value {
            let run = checked::<TrailRun>(key, value, |run| {
                if run.conductor == conductor && run.run == id && run.key() == key {
                    Ok(())
                } else {
                    Err(ants_proto::Error::ForeignUser {
                        kind: "trail run",
                        user: conductor.clone(),
                        at: key.to_owned(),
                    })
                }
            })?;
            return Some((EntityKind::TrailRun, run.run.to_string(), serde_json::to_value(run).ok()));
        }
        return Some((EntityKind::TrailRun, id.to_string(), None));
    }
    let mut parts = key.split('.');
    if parts.next()? != "server" || parts.next()? != "progress" {
        return None;
    }
    let run = parts.next()?;
    let part = parts.collect::<Vec<_>>().join(".");
    if part.is_empty() {
        return None;
    }
    if let Some(value) = value {
        let event = serde_json::from_slice::<StatusEvent>(value).ok()?;
        let (found, found_part) = progress_key(&event)?;
        if found.as_str() != run || found_part != part {
            return None;
        }
        return Some((EntityKind::TrailProgress, format!("{run}.{part}"), serde_json::to_value(event).ok()));
    }
    Some((EntityKind::TrailProgress, format!("{run}.{part}"), None))
}

pub(super) fn matches_scope(scope: &Scope, key: &str, kind: EntityKind) -> bool {
    match scope.as_str() {
        "trail-runs" => true,
        value => value.strip_prefix("trail-run:").is_some_and(|id| match kind {
            EntityKind::TrailRun => key == id,
            EntityKind::TrailProgress => key.split('.').next() == Some(id),
            _ => false,
        }),
    }
}

async fn source(js: &async_nats::jetstream::Context) -> Result<api::CursorSource> {
    let mut stream = js.get_stream(subject::kv_stream(TRAIL_RUNS_BUCKET)).await?;
    let info = stream.info().await?;
    let created = chrono::DateTime::<Utc>::from(SystemTime::from(info.created));
    Ok(api::CursorSource {
        kind: "js".into(),
        incarnation: created.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
    })
}

async fn head(js: &async_nats::jetstream::Context) -> Result<(u64, u64)> {
    let mut stream = js.get_stream(subject::kv_stream(TRAIL_RUNS_BUCKET)).await?;
    let info = stream.info().await?;
    Ok((info.state.first_sequence, info.state.last_sequence))
}

pub(super) async fn snapshot(kv: &DirectKv, scope: &Scope) -> Result<(Snapshot, u64)> {
    let found = kv.lasts(">").await?;
    let mut entities = Vec::new();
    for message in found.messages {
        let Some(value) = message.value else { continue };
        if let Some((kind, key, body)) = entity(&message.key, Some(&value))
            && matches_scope(scope, &key, kind)
        {
            entities.push(Entity { kind, key, rev: message.seq, body: bounded(body) });
        }
    }
    Ok((
        Snapshot { scope: scope.clone(), part: 0, last: true, watermark: found.upto, entities, history: None },
        found.upto,
    ))
}

pub(super) fn bounded(body: Option<serde_json::Value>) -> Option<serde_json::Value> {
    body.filter(|value| serde_json::to_vec(value).is_ok_and(|bytes| bytes.len() <= 256 * 1024))
}

pub(super) fn cursor_codec(colony: &Colony) -> ApiResult<api::CursorCodec> {
    colony.cursor_codec().map_err(|_| failure(ErrorCode::Unavailable))
}

pub(super) fn server_id(colony: &Colony) -> String {
    let _ = colony;
    "ants-server".to_owned()
}

fn frame(
    event: Event,
    codec: &api::CursorCodec,
    server: &str,
    colony: &Colony,
    principal: &Principal,
    positions: &BTreeMap<String, api::Position>,
) -> Result<String> {
    let cursor = api::Cursor {
        v: api::CursorCodec::VERSION,
        epoch: colony.restore_epoch(),
        colony: colony.key.clone(),
        scopes: positions.clone(),
        server: server.to_owned(),
        principal: principal.cursor(),
    };
    let frame = event.frame(Some(&codec.colony(&cursor)?))?;
    Ok(format!("{frame}retry: 1000\n\n"))
}
