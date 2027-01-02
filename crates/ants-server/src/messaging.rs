//! Messaging HTTP operations over the internal JetStream stores.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;

use ants_client::{facts::Facts, home, parser::Parser};
use ants_daemon::{
    bus,
    delivery::{attempts, dead, queue as delivery_queue},
    records::{
        direct_kv::{DirectKv, Lookup},
        links, reactions,
    },
    stream::reading::{self, Reading},
};
use ants_proto::{
    api::{self, ErrorCode, Route},
    *,
};
use async_nats::jetstream::{self, consumer::DeliverPolicy};
use chrono::{DateTime, Utc};
use futures::{StreamExt as _, TryStreamExt as _};
use hyper::{HeaderMap, Response, StatusCode, header};
use tokio::sync::{Notify, watch};

use crate::{ApiResult, Body, decode, failure, json, listener_auth::Principal, query, state::State};

mod metadata;
mod search;

const RECENT_MESSAGES: u64 = 256;

pub(crate) fn newest_windows(head: u64) -> impl Iterator<Item = (u64, u64)> {
    let mut end = head;
    let mut size = RECENT_MESSAGES;
    std::iter::from_fn(move || {
        if end == 0 {
            return None;
        }
        let start = end.saturating_sub(size - 1).max(1);
        let window = (start, end);
        end = start - 1;
        size = size.saturating_mul(2);
        Some(window)
    })
}

pub(crate) async fn handle(
    route: &Route,
    path: &str,
    headers: &HeaderMap,
    body: &[u8],
    principal: &Principal,
    state: &State,
) -> ApiResult<Response<Body>> {
    let js = connection(state).await?;
    let parts: Vec<_> = path.split('?').next().unwrap_or(path).split('/').collect();
    let part = |i| parts.get(i).copied().map(decode);
    let human = |i| part(i).and_then(|s| s.parse::<UserId>().ok()).ok_or_else(|| failure(ErrorCode::InvalidRequest));
    let uuid = |i| {
        part(i)
            .and_then(|s| Uuid::parse_str(&s).ok())
            .filter(|id| id.get_version_num() == 7)
            .ok_or_else(|| failure(ErrorCode::InvalidRequest))
    };
    let domain = state.bus.as_ref().and_then(|bus| bus.js_domain.as_ref());
    let (method, route_path) = (route.method, route.path);
    let colony = state.colonies.get(&crate::routes::colony_account(path)?).map(AsRef::as_ref);
    let request = MessagingRequest { js, domain, path, headers, body, principal, route, colony };
    match (method, route_path) {
        ("GET", "/v1/colonies/{c}/threads") => search::threads(&request).await,
        ("GET", "/v1/colonies/{c}/messages/search") => search::messages(&request).await,
        ("GET", "/v1/colonies/{c}/threads/{t}") => metadata::thread(&request).await,
        ("GET" | "PUT" | "DELETE", "/v1/colonies/{c}/threads/{t}/title" | "/v1/colonies/{c}/threads/{t}/summary") => {
            metadata::thread_value(&request).await
        }
        ("GET", "/v1/colonies/{c}/channels" | "/v1/colonies/{c}/channels/{name}") => metadata::channels(&request).await,
        ("POST", "/v1/colonies/{c}/channels") | ("PUT" | "DELETE", "/v1/colonies/{c}/channels/{name}") => {
            metadata::channel_write(&request).await
        }
        ("GET" | "PUT", "/v1/colonies/{c}/notifications/{human}") => metadata::notifications(&request).await,
        ("POST", "/v1/colonies/{c}/messages") => message_write(&request).await,
        ("GET", "/v1/colonies/{c}/messages/{id}") => {
            let id = uuid(5)?;
            let message =
                find_message(js, principal, Some(id), None, MessageRange::default(), 1, MessageMode::Messages).await?;
            let message = message.into_iter().next().ok_or_else(|| failure(ErrorCode::NotFound))?;
            with_rev(json(message.body)?, message.rev)
        }
        ("GET", "/v1/colonies/{c}/threads/{t}/messages") => thread_messages(&request).await,
        ("GET", "/v1/colonies/{c}/threads/{t}/links") => thread_links(&request).await,
        ("GET", "/v1/colonies/{c}/inbox") => {
            let limit = limit(path)?;
            let after = query(path, "cursor")
                .first()
                .map(|s| decode(s).parse::<u64>())
                .transpose()
                .map_err(|_| failure(ErrorCode::InvalidRequest))?;
            let messages = find_message(
                js,
                principal,
                None,
                None,
                MessageRange { after, through: None },
                limit,
                MessageMode::Inbox,
            )
            .await?;
            page(messages)
        }
        ("GET" | "PUT", "/v1/colonies/{c}/read-marks/{name}" | "/v1/colonies/{c}/channel-marks/{human}") => {
            read_mark(&request).await
        }
        ("GET", "/v1/colonies/{c}/reactions") => list_reactions(&request).await,
        ("POST", "/v1/colonies/{c}/reactions") => reaction(&request).await,
        ("POST", "/v1/colonies/{c}/attachments") => attachment_write(&request).await,
        ("GET", "/v1/colonies/{c}/attachments/{id}") => attachment_read(&request).await,
        (
            "GET" | "PUT" | "DELETE",
            "/v1/colonies/{c}/thread-states/{human}/reminders"
            | "/v1/colonies/{c}/thread-states/{human}/snoozes"
            | "/v1/colonies/{c}/thread-states/{human}/marks"
            | "/v1/colonies/{c}/thread-states/{human}/done",
        ) => thread_state(&request).await,
        ("GET", "/v1/colonies/{c}/home/{human}") => {
            let human = human(5)?;
            if !principal.owns(human.as_str()) {
                return Err(failure(ErrorCode::NotYours));
            }
            let colony = state.colonies.get(parts[3]).ok_or_else(|| failure(ErrorCode::NotFound))?;
            let home = if let Some(watch) = colony.home_watcher(&human) {
                let entity = tokio::time::timeout(Duration::from_secs(4), watch.get())
                    .await
                    .map_err(|_| failure(ErrorCode::Unavailable))??;
                serde_json::from_value(entity.body.ok_or_else(|| failure(ErrorCode::Unavailable))?)
                    .map_err(unavailable)?
            } else {
                tokio::time::timeout(Duration::from_secs(4), make_home(js, domain, colony, &human))
                    .await
                    .map_err(|_| failure(ErrorCode::Unavailable))??
            };
            json(home)
        }
        ("POST", "/v1/colonies/{c}/tool-requests/{id}/decision") => decision(&request).await,
        ("GET", "/v1/colonies/{c}/dead") => dead_page(&request).await,
        ("POST", "/v1/colonies/{c}/dead/{id}/replay" | "/v1/colonies/{c}/dead/{id}/drop") => dead(&request).await,
        ("POST", "/v1/colonies/{c}/queue") => queue(&request).await,
        ("POST", "/v1/colonies/{c}/channels/{name}/admin") => channel_admin(&request).await,
        _ => Err(failure(ErrorCode::Unavailable)),
    }
}

async fn thread_messages(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let thread = r
        .path
        .split('/')
        .nth(5)
        .map(decode)
        .and_then(|s| s.parse::<ThreadId>().ok())
        .ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    let limit = limit(r.path)?;
    let after = query(r.path, "after")
        .first()
        .copied()
        .or_else(|| query(r.path, "cursor").first().copied())
        .map(|s| decode(s).parse::<u64>())
        .transpose()
        .map_err(|_| failure(ErrorCode::InvalidRequest))?;
    let messages = find_message(
        r.js,
        r.principal,
        None,
        Some(&thread),
        MessageRange { after, through: None },
        limit,
        MessageMode::Messages,
    )
    .await?;
    page(messages)
}

async fn thread_links(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let thread = r
        .path
        .split('/')
        .nth(5)
        .map(decode)
        .and_then(|s| s.parse::<ThreadId>().ok())
        .ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    if r.path.contains('?') {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let mut links = links::passed_in(r.js, r.domain, &thread)
        .await
        .map_err(unavailable)?
        .into_iter()
        .map(|link| api::ThreadLink { from: link.from, to: link.to, on: link.on })
        .collect::<Vec<_>>();
    links.sort_by(|a, b| (&a.from, &a.to, &a.on).cmp(&(&b.from, &b.to, &b.on)));
    json(links)
}

async fn connection(state: &State) -> ApiResult<&jetstream::Context> {
    if let Some(js) = state.js.get() {
        return Ok(js);
    }
    state.bus.as_ref().ok_or_else(|| failure(ErrorCode::Unavailable))?.connect().await.map_err(unavailable)
}

struct MessagingRequest<'a> {
    js: &'a jetstream::Context,
    domain: Option<&'a JsDomain>,
    path: &'a str,
    headers: &'a HeaderMap,
    body: &'a [u8],
    principal: &'a Principal,
    route: &'a Route,
    colony: Option<&'a crate::state::Colony>,
}

async fn message_write(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let (js, domain, headers, body, principal) = (r.js, r.domain, r.headers, r.body, r.principal);

    if let Ok(envelope) = serde_json::from_slice::<Envelope>(body) {
        if envelope.from != principal.user.id
            || envelope.id.get_version_num() != 7
            || envelope.check_subject(&envelope.subject()).is_err()
        {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        if envelope.sealed.is_some()
            && (!matches!(
                principal.role,
                api::Role::Human | api::Role::Admin | api::Role::Web | api::Role::AssistantOf
            ) || (principal.role == api::Role::AssistantOf && envelope.on_behalf_of.is_none())
                || (principal.role != api::Role::AssistantOf && !metadata::human(js, domain, &envelope.from).await?)
                || envelope.webhook
                || !metadata::human(js, domain, &envelope.to).await?)
        {
            return Err(failure(ErrorCode::NotYours));
        }
        if let Some(on_behalf) = &envelope.on_behalf_of
            && principal.assistant_of.as_ref() != Some(on_behalf)
        {
            return Err(failure(ErrorCode::NotYours));
        }
        if let Some(owner) = &envelope.owner
            && matches!(principal.role, api::Role::Human | api::Role::Admin)
            && owner != &principal.user.id
        {
            return Err(failure(ErrorCode::NotYours));
        }
        if envelope.id != crate::idempotency(headers)? {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        if let Some(owner) = &envelope.owner
            && matches!(principal.role, api::Role::Human | api::Role::Admin)
        {
            ants_daemon::records::owners::record(js, domain, &envelope.thread_id, &envelope.to, owner)
                .await
                .map_err(unavailable)?;
        }
        stored(js, &envelope.subject(), &envelope, &envelope.id.to_string()).await?;
        return json(envelope);
    }
    let value: serde_json::Value = serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
    if value.get("channel").is_some() {
        let post: ChannelPost = serde_json::from_value(value).map_err(|_| failure(ErrorCode::InvalidRequest))?;
        if post.on_behalf_of.as_ref().is_some_and(|h| principal.assistant_of.as_ref() != Some(h)) {
            return Err(failure(ErrorCode::NotYours));
        }
        if post.from != principal.user.id || post.id != crate::idempotency(headers)? {
            return Err(failure(ErrorCode::NotYours));
        }
        stored(js, &post.subject(), &post, &post.id.to_string()).await?;
        json(post)
    } else {
        let post: NotesPost = serde_json::from_value(value).map_err(|_| failure(ErrorCode::InvalidRequest))?;
        if post.on_behalf_of.as_ref().is_some_and(|h| principal.assistant_of.as_ref() != Some(h)) {
            return Err(failure(ErrorCode::NotYours));
        }
        if post.from != principal.user.id || post.id != crate::idempotency(headers)? {
            return Err(failure(ErrorCode::NotYours));
        }
        stored(js, &post.subject(), &post, &post.id.to_string()).await?;
        json(post)
    }
}

async fn reaction(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let (js, domain, headers, body, principal) = (r.js, r.domain, r.headers, r.body, r.principal);

    let request: ReactionsRequest = serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
    if request.ant != principal.user.id || request.id != crate::idempotency(headers)? {
        return Err(failure(ErrorCode::NotYours));
    }
    if request
        .change
        .as_ref()
        .and_then(|c| c.on_behalf_of.as_ref())
        .is_some_and(|h| principal.assistant_of.as_ref() != Some(h))
    {
        return Err(failure(ErrorCode::NotYours));
    }
    let outcome = if matches!(principal.role, api::Role::Human | api::Role::Admin) {
        if readable_reactions(r, &[request.message]).await?.is_empty() {
            ReactionsOutcome::Unknown
        } else {
            match &request.change {
                Some(change) if change.remove => ReactionsOutcome::Applied {
                    changed: reactions::remove(js, domain, &request.ant, &request.message, &change.reaction)
                        .await
                        .map_err(unavailable)?,
                },
                Some(change) => ReactionsOutcome::Applied {
                    changed: reactions::add_for(
                        js,
                        domain,
                        &request.ant,
                        &request.message,
                        &change.reaction,
                        change.on_behalf_of.clone(),
                    )
                    .await
                    .map_err(unavailable)?,
                },
                None => ReactionsOutcome::Listed {
                    reactions: reactions::load(js, &[request.message])
                        .await
                        .map_err(unavailable)?
                        .remove(&request.message)
                        .unwrap_or_default(),
                },
            }
        }
    } else {
        reactions::answer(js, domain, &request).await.map_err(unavailable)?
    };
    json(ReactionsReply {
        request_id: request.id,
        ant: request.ant,
        message: request.message,
        outcome,
        responder: ReactionsResponder::Keeper,
    })
}

async fn list_reactions(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    if r.path.split_once('?').is_some_and(|(_, query)| {
        query.split('&').any(|pair| decode(pair.split('=').next().unwrap_or_default()) != "message")
    }) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let messages = query(r.path, "message");
    if messages.is_empty() || messages.len() > api::MAX_REACTION_MESSAGES {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let mut ids = std::collections::BTreeSet::new();
    for message in messages {
        let id = Uuid::parse_str(&decode(message))
            .ok()
            .filter(|id| id.get_version_num() == 7)
            .ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
        ids.insert(id);
    }
    let ids = ids.into_iter().collect::<Vec<_>>();
    let readable = readable_reactions(r, &ids).await?.into_iter().collect::<Vec<_>>();
    let mut loaded = reactions::load(r.js, &readable).await.map_err(unavailable)?;
    let mut result = api::MessageReactions::new();
    for id in readable {
        result.insert(id, loaded.remove(&id).unwrap_or_default());
    }
    json(result)
}

async fn readable_reactions(r: &MessagingRequest<'_>, ids: &[Uuid]) -> ApiResult<HashSet<Uuid>> {
    reactions::readable_many(r.js, ids, |subject, payload| {
        if r.principal.role == api::Role::Ant {
            return subject::readable_by(&r.principal.user.id, subject);
        }
        if !can_read(r.principal, subject)
            || !(subject::parse_inbox(subject).is_some()
                || subject::parse_notes(subject).is_some()
                || subject::parse_chan(subject).is_some()
                || subject::parse_approvals(subject).is_some()
                || subject::parse_dead(subject).is_some()
                || subject::parse_timeline(subject).is_some()
                || subject::parse_admin_order(subject).is_some())
        {
            return false;
        }
        if let Ok(envelope) = serde_json::from_slice::<Envelope>(payload)
            && (subject::parse_inbox(subject).is_some() || subject::parse_notes(subject).is_some())
        {
            return envelope.check_subject(subject).is_ok();
        }
        true
    })
    .await
    .map_err(unavailable)
}

async fn attachment_write(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let (js, path, headers, body, principal) = (r.js, r.path, r.headers, r.body, r.principal);
    let parts: Vec<_> = path.split('?').next().unwrap_or(path).split('/').collect();
    let part = |i| parts.get(i).copied().map(decode);
    let uuid = |i| {
        part(i)
            .and_then(|s| Uuid::parse_str(&s).ok())
            .filter(|id| id.get_version_num() == 7)
            .ok_or_else(|| failure(ErrorCode::InvalidRequest))
    };

    let id = uuid(5).or_else(|_| {
        query(path, "id")
            .first()
            .and_then(|s| Uuid::parse_str(&decode(s)).ok())
            .filter(|id| id.get_version_num() == 7)
            .ok_or_else(|| failure(ErrorCode::InvalidRequest))
    })?;
    if id != crate::idempotency(headers)? {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let message =
        query(path, "message").first().map(|s| decode(s)).ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    let handle = api::attachment_handle(&message, id).ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    if handle.from != principal.user.id {
        return Err(failure(ErrorCode::NotYours));
    }
    let name = query(path, "name").first().map(|s| decode(s)).ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    let mime = query(path, "mime").first().map(|s| decode(s)).ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    if body.len() as u64 > MAX_ATTACHMENT_SIZE {
        return Err(failure(ErrorCode::PayloadTooLarge));
    }
    let mut attachment =
        ants_daemon::files::reference(&name, &mime, body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
    attachment.id = id;
    if ants_daemon::files::put(js, &handle, &attachment, body).await.map_err(unavailable)? != bus::Stored::Hub {
        return Err(failure(ErrorCode::Unavailable));
    }
    json(attachment)
}

async fn attachment_read(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let (js, path, headers, principal) = (r.js, r.path, r.headers, r.principal);
    let parts: Vec<_> = path.split('?').next().unwrap_or(path).split('/').collect();
    let part = |i| parts.get(i).copied().map(decode);
    let uuid = |i| {
        part(i)
            .and_then(|s| Uuid::parse_str(&s).ok())
            .filter(|id| id.get_version_num() == 7)
            .ok_or_else(|| failure(ErrorCode::InvalidRequest))
    };

    let id = uuid(5)?;
    let message =
        query(path, "message").first().map(|s| decode(s)).ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    let handle = api::attachment_handle(&message, id).ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    if !can_read(principal, &message) {
        return Err(failure(ErrorCode::NotFound));
    }
    let (attachment, bytes) = ants_daemon::files::get_within(js, &handle, None, Duration::ZERO)
        .await
        .map_err(|e| if ants_daemon::files::missing(&e) { failure(ErrorCode::NotFound) } else { unavailable(e) })?;
    if headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|v| v.trim() == "application/json"))
    {
        return json(attachment);
    }
    let mut response = Response::new(Body::new(http_body_util::Full::new(hyper::body::Bytes::from(bytes))));
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, hyper::header::HeaderValue::from_static("application/octet-stream"));
    response.headers_mut().insert(header::CONTENT_DISPOSITION, hyper::header::HeaderValue::from_static("attachment"));
    response.headers_mut().insert("x-content-type-options", hyper::header::HeaderValue::from_static("nosniff"));
    let digest = data_encoding::BASE64
        .encode(&data_encoding::HEXLOWER.decode(attachment.sha256.as_bytes()).map_err(unavailable)?);
    for (key, value) in [
        ("ants-attachment-type", api::encode_query(&attachment.mime)),
        ("ants-attachment-name", api::encode_query(&attachment.name)),
        ("content-digest", format!("sha-256=:{digest}:")),
    ] {
        if let Ok(value) = hyper::header::HeaderValue::from_str(&value) {
            response.headers_mut().insert(key, value);
        }
    }
    Ok(response)
}

async fn decision(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let (js, body, principal, path) = (r.js, r.body, r.principal, r.path);
    let parts: Vec<_> = path.split('?').next().unwrap_or(path).split('/').collect();
    let part = |i| parts.get(i).copied().map(decode);
    let uuid = |i| {
        part(i)
            .and_then(|s| Uuid::parse_str(&s).ok())
            .filter(|id| id.get_version_num() == 7)
            .ok_or_else(|| failure(ErrorCode::InvalidRequest))
    };

    let id = uuid(5)?;
    let decision: api::Decision = serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
    if decision.id != id.to_string() {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    if decision.decision.get("request_id").and_then(serde_json::Value::as_str) != Some(decision.id.as_str()) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let verdict: Verdict = serde_json::from_value(
        decision.decision.get("verdict").cloned().ok_or_else(|| failure(ErrorCode::InvalidRequest))?,
    )
    .map_err(|_| failure(ErrorCode::InvalidRequest))?;
    let request = approval_request(js, id).await?.ok_or_else(|| failure(ErrorCode::NotFound))?;
    if !matches!(principal.role, api::Role::Human | api::Role::Admin | api::Role::Web | api::Role::Server) {
        return Err(failure(ErrorCode::Forbidden));
    }
    if request.cancelled_at.is_some() || request.is_expired(Utc::now()) {
        return Err(failure(ErrorCode::Gone));
    }
    if !request.options.contains(&verdict) {
        return Err(failure(ErrorCode::Invalid));
    }
    let stream = js.get_stream(STREAM).await.map_err(unavailable)?;
    match stream.get_last_raw_message_by_subject(&request.decision_subject()).await {
        Ok(message) => {
            let prior: ApprovalDecision = serde_json::from_slice(&message.payload).map_err(unavailable)?;
            return json(api::Decision {
                id: id.to_string(),
                decision: serde_json::to_value(prior).map_err(unavailable)?,
            });
        }
        Err(e) if e.kind() == jetstream::stream::LastRawMessageErrorKind::NoMessageFound => {}
        Err(e) => return Err(unavailable(e)),
    }
    let mut decision = request.decide(verdict);
    decision.by = Some(principal.user.id.clone());
    let message = jetstream::message::PublishMessage::build()
        .payload(serde_json::to_vec(&decision).map_err(unavailable)?.into())
        .expected_last_subject_sequence(0);
    match js.send_publish(decision.subject(), message).await {
        Ok(ack) => match ack.await {
            Ok(_) => {}
            Err(e) if e.kind() == jetstream::context::PublishErrorKind::WrongLastSequence => {
                return Err(failure(ErrorCode::Conflict));
            }
            Err(e) => return Err(unavailable(e)),
        },
        Err(e) => return Err(unavailable(e)),
    }
    json(api::Decision { id: id.to_string(), decision: serde_json::to_value(decision).map_err(unavailable)? })
}

async fn approval_request(js: &jetstream::Context, id: Uuid) -> ApiResult<Option<ApprovalRequest>> {
    let mut found = None;
    let start =
        id_start(id).map(|at| DeliverPolicy::ByStartTime { start_time: std::time::SystemTime::from(at).into() });
    for policy in [start, Some(DeliverPolicy::All)].into_iter().flatten() {
        reading::read_back(js, "", Reading::Gets, subject::ALL_APPROVAL_REQUESTS, policy, |_, _, subject, payload| {
            if let Ok(request) = serde_json::from_slice::<ApprovalRequest>(payload)
                && request.id == id
                && request.check_subject(subject).is_ok()
            {
                found = Some(request);
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        })
        .await
        .map_err(unavailable)?;
        if found.is_some() {
            break;
        }
    }
    Ok(found)
}

async fn queue(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let (js, headers, body, principal) = (r.js, r.headers, r.body, r.principal);

    let operation: api::QueueOperation =
        serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
    if let api::QueueOperation::Cancel(request) = operation {
        if request.by != principal.user.id || request.id != crate::idempotency(headers)? {
            return Err(failure(ErrorCode::NotYours));
        }
        if request.withdraw.is_some() && matches!(principal.role, api::Role::Human | api::Role::Admin) {
            if request.on_behalf_of.is_some() {
                return Err(failure(ErrorCode::NotYours));
            }
            return human_withdrawal(r, &request).await;
        }
        if request.on_behalf_of.as_ref().is_some_and(|h| principal.assistant_of.as_ref() != Some(h))
            || (request.on_behalf_of.is_none() && principal.role == api::Role::AssistantOf)
        {
            return Err(failure(ErrorCode::NotYours));
        }
        let client = js.client();
        let mut replies = bus::relayed::subscribe(&client, request.reply_subject()).await.map_err(unavailable)?;
        client
            .publish(request.subject(), serde_json::to_vec(&request).map_err(unavailable)?.into())
            .await
            .map_err(unavailable)?;
        client.flush().await.map_err(unavailable)?;
        let reply = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(message) = replies.next().await {
                if let Ok(reply) = serde_json::from_slice::<CancelReply>(&message.payload)
                    && reply.request_id == request.id
                    && reply.check_subject(&message.subject).is_ok()
                {
                    return Some(reply);
                }
            }
            None
        })
        .await
        .unwrap_or(None)
        .ok_or_else(|| failure(ErrorCode::Unavailable))?;
        return json(reply);
    }
    let api::QueueOperation::Queue(request) = operation else {
        return Err(failure(ErrorCode::InvalidRequest));
    };
    if request.by != principal.user.id || request.id != crate::idempotency(headers)? {
        return Err(failure(ErrorCode::NotYours));
    }
    if request.on_behalf_of.as_ref().is_some_and(|h| principal.assistant_of.as_ref() != Some(h)) {
        return Err(failure(ErrorCode::NotYours));
    }
    let client = js.client();
    let mut replies = bus::relayed::subscribe(&client, request.reply_subject()).await.map_err(unavailable)?;
    client
        .publish(request.subject(), serde_json::to_vec(&request).map_err(unavailable)?.into())
        .await
        .map_err(unavailable)?;
    client.flush().await.map_err(unavailable)?;
    let reply = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = replies.next().await {
            if let Ok(reply) = serde_json::from_slice::<QueueReply>(&message.payload)
                && reply.request_id == request.id
                && reply.check_subject(&message.subject).is_ok()
            {
                return Some(reply);
            }
        }
        None
    })
    .await
    .unwrap_or(None)
    .ok_or_else(|| failure(ErrorCode::Unavailable))?;
    json(reply)
}

async fn human_withdrawal(r: &MessagingRequest<'_>, request: &CancelRequest) -> ApiResult<Response<Body>> {
    let message = request.withdraw.ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    let kv = DirectKv::new(r.js, r.domain, ATTEMPTS_BUCKET)
        .await
        .map_err(|e| unavailable(format!("opening the attempts bucket for withdrawal: {e:#}")))?;
    let found = delivery_queue::mark(&kv, &request.ant, &message)
        .await
        .map_err(|e| unavailable(format!("reading the mark for withdrawal: {e:#}")))?;
    if let Some(
        MessageMark::Started { thread_id, .. }
        | MessageMark::Finished { thread_id, .. }
        | MessageMark::Retrying { thread_id, .. },
    ) = &found
        && thread_id != &request.thread_id
    {
        return Err(failure(ErrorCode::NotFound));
    }
    if let Some(mark @ (MessageMark::Withdrawn { .. } | MessageMark::Finished { .. } | MessageMark::Started { .. })) =
        found
    {
        return withdrawal_mark(request, mark);
    }
    let query = QueueRequest::new(request.ant.clone(), request.by.clone());
    let answers = delivery_queue::ask(&r.js.client(), &query)
        .await
        .map_err(|e| unavailable(format!("asking the queue for withdrawal: {e:#}")))?;
    if let Some(answers) = &answers {
        let humans = queue_humans(r.js, r.domain).await?;
        let (waiting, _) = delivery_queue::waiting(r.js, &kv, &request.ant, humans, answers, usize::MAX)
            .await
            .map_err(|e| unavailable(format!("reading the queue for withdrawal: {e:#}")))?;
        if !waiting.iter().any(|m| m.id == message && m.thread_id == request.thread_id) {
            return Err(failure(ErrorCode::NotFound));
        }
    }
    match attempts::withdraw(&kv, &request.ant, &message, &request.by, None)
        .await
        .map_err(|e| unavailable(format!("storing the withdrawal: {e:#}")))?
    {
        Some(mark) => withdrawal_mark(request, mark),
        None => json(request.answer(true)),
    }
}

fn withdrawal_mark(request: &CancelRequest, mark: MessageMark) -> ApiResult<Response<Body>> {
    if let MessageMark::Withdrawn { by, on_behalf_of: None, .. } = &mark
        && by == &request.by
    {
        return json(request.answer(true));
    }
    json(request.found(mark))
}

async fn queue_humans(js: &jetstream::Context, domain: Option<&JsDomain>) -> ApiResult<Humans> {
    let kv = DirectKv::whole(js, domain, HUMANS_BUCKET).await.map_err(unavailable)?;
    let keys = kv.keys(">").await.map_err(unavailable)?;
    let mut humans = Humans::default();
    for key in keys.into_iter().filter(|key| !key.contains('.')) {
        let (Lookup::Value(value), _) = kv.lookup_last(&key).await.map_err(unavailable)? else { continue };
        let entry: HumanEntry = serde_json::from_slice(&value).map_err(unavailable)?;
        if let Err(error) = humans.add(&key, entry) {
            tracing::warn!(%key, %error, "skipping a human entry naming another human");
        }
    }
    Ok(humans)
}

async fn channel_admin(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let (js, headers, body, principal, path) = (r.js, r.headers, r.body, r.principal, r.path);
    let parts: Vec<_> = path.split('?').next().unwrap_or(path).split('/').collect();
    let part = |i| parts.get(i).copied().map(decode);

    let request: ChannelAdminRequest = serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
    if request.ant != principal.user.id
        || request.id != crate::idempotency(headers)?
        || request.channel.as_str() != part(5).as_deref().unwrap_or_default()
    {
        return Err(failure(ErrorCode::NotYours));
    }
    if request.on_behalf_of.as_ref().is_some_and(|h| principal.assistant_of.as_ref() != Some(h)) {
        return Err(failure(ErrorCode::NotYours));
    }
    let client = js.client();
    let reply = format!("{}.{}", inbox_prefix(&request.ant), Uuid::now_v7());
    let mut replies = bus::relayed::subscribe(&client, reply.clone()).await.map_err(unavailable)?;
    client
        .publish_with_reply(request.subject(), reply, serde_json::to_vec(&request).map_err(unavailable)?.into())
        .await
        .map_err(unavailable)?;
    client.flush().await.map_err(unavailable)?;
    let reply = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(message) = replies.next().await {
            if let Ok(reply) = serde_json::from_slice::<ChannelAdminReply>(&message.payload)
                && reply.request_id == request.id
            {
                return Some(reply);
            }
        }
        None
    })
    .await
    .unwrap_or(None)
    .ok_or_else(|| failure(ErrorCode::Unavailable))?;
    json(reply)
}

async fn read_mark(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    #[derive(PartialEq, Eq, serde::Serialize)]
    #[serde(untagged)]
    enum Marker {
        Inbox(ReadMarker),
        Channel(ChannelReadMarkers),
    }

    let (js, domain, headers, body, principal, path) = (r.js, r.domain, r.headers, r.body, r.principal, r.path);
    let parts: Vec<_> = path.split('?').next().unwrap_or(path).split('/').collect();
    let part = |i| parts.get(i).copied().map(decode);
    let human = |i| part(i).and_then(|s| s.parse::<UserId>().ok()).ok_or_else(|| failure(ErrorCode::InvalidRequest));

    let user = human(5)?;
    if !principal.owns(user.as_str()) {
        return Err(failure(ErrorCode::NotYours));
    }
    let channel = r.route.path.contains("/channel-marks/");
    let key = if channel { channel_reads_key(&user) } else { user.to_string() };
    let kv = DirectKv::new(js, domain, READ_BUCKET).await.map_err(unavailable)?;
    let (current, rev) = kv.lookup_last(&key).await.map_err(unavailable)?;
    let previous = match current {
        Lookup::Value(bytes) if channel => Marker::Channel(serde_json::from_slice(&bytes).map_err(unavailable)?),
        Lookup::Value(bytes) => Marker::Inbox(serde_json::from_slice(&bytes).map_err(unavailable)?),
        Lookup::NoValue => {
            if channel {
                Marker::Channel(ChannelReadMarkers::default())
            } else {
                Marker::Inbox(ReadMarker::default())
            }
        }
        Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
    };
    if r.route.method == "GET" {
        return with_rev(json(previous)?, rev);
    }
    let value = if channel {
        Marker::Channel(serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?)
    } else {
        Marker::Inbox(serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?)
    };
    if rev != 0 && value == previous {
        return with_rev(json(value)?, rev);
    }
    let expected = headers
        .get(header::IF_MATCH)
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(|s| s.strip_prefix('"').and_then(|s| s.strip_suffix('"')).or(Some(s)))
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| failure(ErrorCode::InvalidRequest))
        })
        .transpose()?;
    if expected.is_some_and(|e| e != rev) {
        return Err(failure(ErrorCode::Conflict));
    }
    let rev = update(&kv, &key, body, rev).await?.ok_or_else(|| failure(ErrorCode::Conflict))?;
    with_rev(json(value)?, rev)
}

async fn thread_state(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let (js, domain, path, headers, body, principal, method) =
        (r.js, r.domain, r.path, r.headers, r.body, r.principal, r.route.method);
    let parts: Vec<_> = path.split('?').next().unwrap_or(path).split('/').collect();
    let part = |i| parts.get(i).copied().map(decode);
    let human = |i| part(i).and_then(|s| s.parse::<UserId>().ok()).ok_or_else(|| failure(ErrorCode::InvalidRequest));

    let human = human(5)?;
    if !principal.owns(human.as_str()) {
        return Err(failure(ErrorCode::NotYours));
    }
    let selector = query(path, "thread");
    validate_thread_selector(path, selector.len())?;
    let state_key = if let Some(thread) = selector.first() {
        if parts.get(6) != Some(&"done") {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        let thread = decode(thread).parse::<ThreadId>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
        done_key(&thread)
    } else {
        match parts.get(6).copied() {
            Some("reminders") => reminders_key(&human),
            Some("snoozes") => reminders_key(&human),
            Some("marks") => marks_key(&human),
            Some("done") => return Err(failure(ErrorCode::InvalidRequest)),
            _ => return Err(failure(ErrorCode::NotFound)),
        }
    };
    let kv = DirectKv::new(js, domain, THREADS_BUCKET).await.map_err(unavailable)?;
    if method == "GET" {
        let (value, rev) = kv.lookup_last(&state_key).await.map_err(unavailable)?;
        let value = match value {
            Lookup::Value(value) => serde_json::from_slice::<serde_json::Value>(&value).map_err(unavailable)?,
            _ => match parts.get(6).copied() {
                Some("reminders") => serde_json::to_value(Reminders::default()).map_err(unavailable)?,
                Some("marks") => serde_json::to_value(ThreadMarks::default()).map_err(unavailable)?,
                Some("snoozes") => serde_json::json!({}),
                Some("done") => return Err(failure(ErrorCode::NotFound)),
                _ => return Err(failure(ErrorCode::NotFound)),
            },
        };
        let value = if parts.get(6) == Some(&"snoozes") && value.is_object() {
            value.get("snoozed").cloned().unwrap_or_else(|| serde_json::json!({}))
        } else if value.is_null() && parts.get(6) == Some(&"snoozes") {
            serde_json::json!({})
        } else {
            value
        };
        return with_rev(json(value)?, rev);
    }
    let (found, rev) = kv.lookup_last(&state_key).await.map_err(unavailable)?;
    let expected = headers
        .get(header::IF_MATCH)
        .map(|v| v.to_str().ok().and_then(|s| s.parse::<u64>().ok()).ok_or_else(|| failure(ErrorCode::InvalidRequest)))
        .transpose()?;
    if expected.is_some_and(|e| e != rev) {
        return Err(failure(ErrorCode::Conflict));
    }
    if method == "DELETE" {
        return clear_done(&kv, &state_key, found, rev, parts.get(6).copied()).await;
    }
    let value: serde_json::Value = serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
    let value = match parts.get(6).copied() {
        Some("reminders") => {
            let _: Reminders = serde_json::from_value(value.clone()).map_err(|_| failure(ErrorCode::InvalidRequest))?;
            value
        }
        Some("snoozes") => {
            let snoozed: ThreadSnoozes =
                serde_json::from_value(value).map_err(|_| failure(ErrorCode::InvalidRequest))?;
            let mut reminders = state_value::<Reminders>(&kv, &state_key).await?.unwrap_or_default();
            reminders.snoozed = snoozed;
            serde_json::to_value(reminders).map_err(unavailable)?
        }
        Some("marks") => {
            let _: ThreadMarks =
                serde_json::from_value(value.clone()).map_err(|_| failure(ErrorCode::InvalidRequest))?;
            value
        }
        Some("done") => {
            let done: ThreadDone = serde_json::from_value(value).map_err(|_| failure(ErrorCode::InvalidRequest))?;
            if done.by != principal.user.id || done_key(&done.thread_id) != state_key {
                return Err(failure(ErrorCode::NotYours));
            }
            mark_done(&kv, &done).await?;
            serde_json::to_value(done).map_err(unavailable)?
        }
        _ => return Err(failure(ErrorCode::NotFound)),
    };
    let rev = update(&kv, &state_key, &serde_json::to_vec(&value).map_err(unavailable)?, rev)
        .await?
        .ok_or_else(|| failure(ErrorCode::Conflict))?;
    let answer = if parts.get(6) == Some(&"snoozes") {
        value.get("snoozed").cloned().unwrap_or_else(|| serde_json::json!({}))
    } else {
        value
    };
    with_rev(json(answer)?, rev)
}

async fn mark_done(kv: &DirectKv, done: &ThreadDone) -> ApiResult<()> {
    let marking = done_mark_key(&done.thread_id, &Uuid::now_v7());
    let bytes = serde_json::to_vec(done).map_err(unavailable)?;
    kv.put_for(&marking, bytes, ants_daemon::provider::events::done::MARKING_KEPT).await.map_err(unavailable)
}

fn validate_thread_selector(path: &str, count: usize) -> ApiResult<()> {
    if count > 1
        || path.split_once('?').is_some_and(|(_, query)| {
            query.split('&').any(|pair| decode(pair.split('=').next().unwrap_or_default()) != "thread")
        })
    {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    Ok(())
}

async fn clear_done(
    kv: &DirectKv,
    key: &str,
    found: Lookup,
    rev: u64,
    selector: Option<&str>,
) -> ApiResult<Response<Body>> {
    if selector != Some("done") {
        return Err(failure(ErrorCode::NotFound));
    }
    if matches!(found, Lookup::Value(_))
        && !kv.delete_with_marker(key, rev, Some(bus::RETENTION), THREAD_UNDONE).await.map_err(unavailable)?
    {
        return Err(failure(ErrorCode::Conflict));
    }
    Ok(crate::empty(StatusCode::NO_CONTENT))
}

async fn update(kv: &DirectKv, key: &str, bytes: &[u8], last: u64) -> ApiResult<Option<u64>> {
    let mut sequence = 0;
    let stored = kv
        .put_sequenced(key, Some(last), |seq| {
            sequence = seq;
            Ok(bytes.to_vec())
        })
        .await
        .map_err(unavailable)?;
    Ok(stored.then_some(sequence))
}

async fn dead_page(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let cursor = query(r.path, "cursor");
    if r.path.split_once('?').is_some_and(|(_, query)| {
        query
            .split('&')
            .any(|pair| !matches!(decode(pair.split('=').next().unwrap_or_default()).as_str(), "cursor" | "limit"))
    }) || query(r.path, "limit").len() > 1
    {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    if cursor.len() > 1 {
        return Err(failure(ErrorCode::InvalidCursor));
    }
    let from = match cursor.first() {
        Some(cursor) => decode(cursor)
            .parse::<u64>()
            .ok()
            .filter(|seq| *seq != 0)
            .ok_or_else(|| failure(ErrorCode::InvalidCursor))?
            .checked_add(1),
        None => Some(1),
    };
    let limit = limit(r.path)?;
    let own = subject::dead(&r.principal.user.id);
    let subject = if matches!(
        r.principal.role,
        api::Role::Human | api::Role::Admin | api::Role::Web | api::Role::Keeper | api::Role::Server
    ) {
        subject::DEAD_ALL
    } else {
        &own
    };
    let stream = r.js.get_stream(STREAM).await.map_err(unavailable)?;
    let (letters, next) = match from {
        Some(from) => dead::page(&stream, subject, from, limit).await.map_err(unavailable)?,
        None => (Vec::new(), None),
    };
    json(api::DeadLetterPage {
        items: letters.into_iter().map(|(seq, dead)| api::DeadLetterRow { seq, dead }).collect(),
        next_cursor: next.map(|seq| seq.to_string()),
    })
}

async fn dead(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let (js, route_path, path) = (r.js, r.route.path, r.path);
    let parts: Vec<_> = path.split('?').next().unwrap_or(path).split('/').collect();
    let part = |i| parts.get(i).copied().map(decode);

    let id = part(5)
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|seq| *seq != 0)
        .ok_or_else(|| failure(ErrorCode::InvalidRequest))?;
    let stream = js.get_stream(STREAM).await.map_err(unavailable)?;
    if route_path.ends_with("/replay") {
        json(dead::replay(js, &stream, id).await.map_err(dead_error)?)
    } else {
        let dead = dead::discard(&stream, id).await.map_err(dead_error)?;
        match dead.envelope {
            Some(envelope) => json(envelope),
            None => Ok(crate::empty(hyper::StatusCode::NO_CONTENT)),
        }
    }
}

fn dead_error(error: anyhow::Error) -> Box<api::Problem> {
    if dead::missing(&error) {
        failure(ErrorCode::NotFound)
    } else if dead::refused(&error) {
        failure(ErrorCode::Refused)
    } else {
        unavailable(error)
    }
}

fn unavailable(error: impl std::fmt::Display) -> Box<api::Problem> {
    tracing::error!(%error, "messaging store operation failed");
    failure(ErrorCode::Unavailable)
}

pub(crate) async fn board_questions(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    colony: &crate::state::Colony,
    principal: &Principal,
    tasks: &[ants_client::tasks::StoredTask],
) -> ApiResult<Vec<ants_proto::OpenQuestion>> {
    use ants_client::questions::Unanswered;
    let kv = DirectKv::whole(js, domain, HUMANS_BUCKET).await.map_err(unavailable)?;
    let mut humans = std::collections::BTreeSet::new();
    for entry in kv.lasts("*").await.map_err(unavailable)?.messages {
        let Some(value) = entry.value else { continue };
        let human: HumanEntry = serde_json::from_slice(&value).map_err(unavailable)?;
        if human.check_key(&entry.key).is_ok() {
            humans.insert(human.human);
        }
    }
    if matches!(principal.role, api::Role::Human | api::Role::Admin | api::Role::Web) {
        humans.insert(principal.user.id.clone());
    } else if let Some(human) = &principal.assistant_of {
        humans.insert(human.clone());
    }
    let now = Utc::now();
    let window = std::time::SystemTime::now()
        .checked_sub(Duration::from_hours(30 * 24))
        .ok_or_else(|| failure(ErrorCode::Unavailable))?;
    let mut unanswered = Unanswered::default();
    let mut asked = Vec::new();
    let mut sent = Vec::new();
    for human in humans {
        let (basis, evidence, _) = authority(js, domain, colony, &human, now).await?;
        if let api::AssistantBasis::Unavailable = basis {
            return Err(failure(ErrorCode::Unavailable));
        }
        if let api::Lookup::Present { value, .. } = evidence.grant {
            let bytes = data_encoding::BASE64URL_NOPAD.decode(value.as_bytes()).map_err(unavailable)?;
            serde_json::from_slice::<AssistantGrant>(&bytes).map_err(unavailable)?;
        }
        let assistant = match basis {
            api::AssistantBasis::Included { ant, .. } => Some(ant.parse::<UserId>().map_err(unavailable)?),
            _ => None,
        };
        let filter = subject::inbox_of(&human);
        reading::read_back(
            js,
            "",
            Reading::Gets,
            &filter,
            DeliverPolicy::ByStartTime { start_time: window.into() },
            |seq, at, subject, payload| {
                match ants_client::inbox::parse(subject, payload) {
                    Ok(envelope) if envelope.to == human => asked.push((seq, DateTime::<Utc>::from(at), envelope)),
                    Ok(_) | Err(ants_client::inbox::ParseError::Forged(_)) => {}
                    Err(ants_client::inbox::ParseError::Malformed(error)) => {
                        tracing::warn!(%subject, seq, %error, "skipping malformed board question message");
                    }
                }
                ControlFlow::Continue(())
            },
        )
        .await
        .map_err(unavailable)?;
        for who in std::iter::once(human.clone()).chain(assistant) {
            let filter = subject::inbox_from(&who);
            reading::read_back(
                js,
                "",
                Reading::Gets,
                &filter,
                DeliverPolicy::ByStartTime { start_time: window.into() },
                |seq, _, subject, payload| {
                    match ants_client::inbox::parse(subject, payload) {
                        Ok(envelope) if envelope.answer.is_some() => sent.push((human.clone(), envelope)),
                        Ok(_) | Err(ants_client::inbox::ParseError::Forged(_)) => {}
                        Err(ants_client::inbox::ParseError::Malformed(error)) => {
                            tracing::warn!(%subject, seq, %error, "skipping malformed board question message");
                        }
                    }
                    ControlFlow::Continue(())
                },
            )
            .await
            .map_err(unavailable)?;
        }
    }
    asked.sort_by_key(|(seq, _, _)| *seq);
    for (seq, at, envelope) in asked {
        unanswered.ask(seq, at, &envelope);
    }
    for (human, envelope) in sent {
        let by = if envelope.from != human && envelope.on_behalf_of.as_ref() == Some(&human) {
            human
        } else {
            envelope.from.clone()
        };
        unanswered.answer(&envelope, by);
    }
    let mut open = unanswered.open();
    open.retain(|question| tasks.iter().any(|stored| question.on_task(&stored.task)));
    open.sort_by_key(|question| (question.at, question.seq));
    Ok(open)
}

async fn stored<T: serde::Serialize>(js: &jetstream::Context, subject: &str, value: &T, id: &str) -> ApiResult<()> {
    match bus::store_in_hub(js, subject.to_owned(), value, id).await.map_err(unavailable)? {
        Some(_) => Ok(()),
        None => Err(failure(ErrorCode::Unavailable)),
    }
}

fn can_read(principal: &Principal, subject: &str) -> bool {
    if matches!(
        principal.role,
        api::Role::Human
            | api::Role::Admin
            | api::Role::Web
            | api::Role::AssistantOf
            | api::Role::Server
            | api::Role::Keeper
    ) {
        return true;
    }
    subject::readable_by(&principal.user.id, subject)
        || subject::parse_approvals(subject).is_some_and(|(ant, _)| ant == principal.user.id.as_str())
        || subject::parse_dead(subject).is_some_and(|ant| ant == principal.user.id.as_str())
        || subject::parse_timeline(subject).is_some_and(|(_, ant)| ant == principal.user.id)
        || subject::parse_admin_order(subject).is_some_and(|(_, ant)| ant == principal.user.id)
}

pub(crate) fn limit(path: &str) -> ApiResult<usize> {
    query(path, "limit")
        .first()
        .map_or(Ok(100), |s| decode(s).parse::<usize>().map_err(|_| failure(ErrorCode::InvalidRequest)))
        .and_then(|n| if n == 0 || n > 1000 { Err(failure(ErrorCode::InvalidRequest)) } else { Ok(n) })
}

#[derive(Clone, Copy)]
enum MessageMode {
    Inbox,
    InboxReplay,
    Messages,
    Title,
    ThreadReplay,
    LatestThread,
    LatestInbox,
    LatestMessages,
}

pub(crate) fn thread_start(thread: &ThreadId) -> Option<DateTime<Utc>> {
    thread.started_at().and_then(|at| at.checked_sub_signed(ants_client::client::threads::THREAD_START_SLACK))
}

fn id_start(id: Uuid) -> Option<DateTime<Utc>> {
    if id.get_version_num() != 7 {
        return None;
    }
    let (secs, nanos) = id.get_timestamp()?.to_unix();
    DateTime::from_timestamp(i64::try_from(secs).ok()?, nanos)
        .and_then(|at| at.checked_sub_signed(ants_client::client::threads::THREAD_START_SLACK))
}

fn message_filters(
    principal: &Principal,
    id: Option<Uuid>,
    thread: Option<&ThreadId>,
    mode: MessageMode,
) -> Vec<String> {
    if let Some(thread) = thread {
        if matches!(mode, MessageMode::Title) {
            return vec![subject::ALL_INBOXES.to_owned()];
        }
        if principal.role != api::Role::Ant {
            return vec![
                subject::notes_of(thread),
                subject::ALL_INBOXES.to_owned(),
                subject::ALL_CHANNELS.to_owned(),
                format!("ants.timeline.{thread}.*"),
                subject::ALL_APPROVALS.to_owned(),
                subject::DEAD_ALL.to_owned(),
            ];
        }
        vec![
            subject::notes_of(thread),
            subject::inbox_of(&principal.user.id),
            subject::inbox_from(&principal.user.id),
            subject::ALL_CHANNELS.to_owned(),
            format!("ants.timeline.{thread}.*"),
            subject::approvals(&principal.user.id),
            subject::approval_decisions_of(Some(&principal.user.id)),
            subject::dead(&principal.user.id),
        ]
    } else if matches!(mode, MessageMode::Inbox | MessageMode::InboxReplay | MessageMode::LatestInbox) {
        vec![subject::inbox_of(principal.assistant_of.as_ref().unwrap_or(&principal.user.id))]
    } else if id.is_some() {
        vec![subject::ALL.to_owned()]
    } else if principal.role == api::Role::Human
        || principal.role == api::Role::Admin
        || principal.role == api::Role::Web
        || principal.role == api::Role::Server
    {
        let mut filters =
            vec![subject::ALL_INBOXES.to_owned(), subject::ALL_NOTES.to_owned(), subject::ALL_CHANNELS.to_owned()];
        if !matches!(mode, MessageMode::Inbox | MessageMode::InboxReplay | MessageMode::LatestInbox) {
            filters.extend([
                subject::ALL_APPROVALS.to_owned(),
                subject::DEAD_ALL.to_owned(),
                subject::ALL_TIMELINE.to_owned(),
                subject::ALL_ADMIN_ORDERS.to_owned(),
            ]);
        }
        filters
    } else {
        let mut filters = vec![subject::inbox_of(&principal.user.id), subject::inbox_from(&principal.user.id)];
        if !matches!(mode, MessageMode::Inbox | MessageMode::InboxReplay | MessageMode::LatestInbox) {
            filters.extend([
                subject::ALL_NOTES.to_owned(),
                subject::ALL_CHANNELS.to_owned(),
                subject::approvals(&principal.user.id),
                subject::approval_decisions_of(Some(&principal.user.id)),
                subject::dead(&principal.user.id),
                subject::timeline_from(&principal.user.id),
                subject::admin_orders_to(&principal.user.id),
            ]);
        }
        filters
    }
}

#[derive(Default)]
struct MessageRange {
    after: Option<u64>,
    through: Option<u64>,
}

struct FoundMessage {
    rev: u64,
    subject: String,
    message: api::Message,
    body: serde_json::Value,
}

#[derive(Clone, Copy)]
struct MessageTarget<'a> {
    id: Option<Uuid>,
    thread: Option<&'a ThreadId>,
}

impl MessageRange {
    fn through(after: Option<u64>, head: u64) -> Self {
        Self { after, through: Some(head) }
    }
}

async fn find_message(
    js: &jetstream::Context,
    principal: &Principal,
    id: Option<Uuid>,
    thread: Option<&ThreadId>,
    range: MessageRange,
    limit: usize,
    mode: MessageMode,
) -> ApiResult<Vec<FoundMessage>> {
    let MessageRange { after, through } = range;
    if matches!(mode, MessageMode::Inbox | MessageMode::InboxReplay | MessageMode::LatestInbox)
        || (id.is_none() && thread.is_none() && matches!(mode, MessageMode::LatestMessages))
    {
        return newest_scoped(js, principal, after, through, limit, mode).await;
    }
    let last = if let Some(last) = through {
        last
    } else {
        reading::last_sequence(js, "", Reading::Gets, STREAM)
            .await
            .map_err(|e| unavailable(format!("finding the last ANTS stream sequence: {e:#}")))?
    };
    let last = if after.is_some()
        && ((thread.is_some() && !matches!(mode, MessageMode::ThreadReplay)) || matches!(mode, MessageMode::Inbox))
    {
        last.min(after.unwrap_or_default().saturating_sub(1))
    } else {
        last
    };
    if last == 0 {
        return Ok(Vec::new());
    }
    if after.is_none()
        && (thread.is_some() || matches!(mode, MessageMode::Inbox | MessageMode::LatestInbox))
        && !matches!(mode, MessageMode::ThreadReplay | MessageMode::InboxReplay | MessageMode::Title)
        && last > RECENT_MESSAGES
    {
        let start = last - RECENT_MESSAGES + 1;
        let recent = find_message_window(
            js,
            principal,
            MessageTarget { id, thread },
            Some(DeliverPolicy::ByStartSequence { start_sequence: start }),
            last,
            limit,
            mode,
        )
        .await?;
        if recent.len() == limit {
            return Ok(recent);
        }
    }
    let start = if let Some(id) = id {
        id_start(id).map(|at| DeliverPolicy::ByStartTime { start_time: std::time::SystemTime::from(at).into() })
    } else if let Some(thread) = thread.filter(|_| !matches!(mode, MessageMode::ThreadReplay)) {
        thread_start(thread).map(|at| DeliverPolicy::ByStartTime { start_time: std::time::SystemTime::from(at).into() })
    } else if matches!(mode, MessageMode::Inbox) {
        None
    } else {
        after.map(|seq| DeliverPolicy::ByStartSequence { start_sequence: seq.saturating_add(1) })
    };
    let mut found = find_message_window(js, principal, MessageTarget { id, thread }, start, last, limit, mode).await?;
    if found.is_empty()
        && start.is_some()
        && (id.is_some() || (thread.is_some() && !matches!(mode, MessageMode::ThreadReplay)))
    {
        found = find_message_window(js, principal, MessageTarget { id, thread }, None, last, limit, mode).await?;
    }
    Ok(found)
}

async fn newest_scoped(
    js: &jetstream::Context,
    principal: &Principal,
    after: Option<u64>,
    through: Option<u64>,
    limit: usize,
    mode: MessageMode,
) -> ApiResult<Vec<FoundMessage>> {
    let head = if let Some(head) = through {
        head
    } else {
        reading::last_sequence(js, "", Reading::Gets, STREAM).await.map_err(unavailable)?
    };
    let target = MessageTarget { id: None, thread: None };
    if matches!(mode, MessageMode::InboxReplay) {
        let start = after.map(|seq| DeliverPolicy::ByStartSequence { start_sequence: seq.saturating_add(1) });
        return find_message_window(js, principal, target, start, head, limit, mode).await;
    }
    let head = if matches!(mode, MessageMode::Inbox) {
        after.map_or(head, |seq| head.min(seq.saturating_sub(1)))
    } else {
        head
    };
    let mut found = Vec::new();
    for (start, end) in newest_windows(head) {
        let window = find_message_window(
            js,
            principal,
            target,
            Some(DeliverPolicy::ByStartSequence { start_sequence: start }),
            end,
            limit,
            mode,
        )
        .await?;
        found.extend(window);
        if found.len() >= limit {
            break;
        }
    }
    Ok(message_page(found, None, limit, mode))
}

async fn find_message_window(
    js: &jetstream::Context,
    principal: &Principal,
    target: MessageTarget<'_>,
    start: Option<DeliverPolicy>,
    last: u64,
    limit: usize,
    mode: MessageMode,
) -> ApiResult<Vec<FoundMessage>> {
    let MessageTarget { id, thread } = target;
    let mut found = Vec::<FoundMessage>::new();
    let mut decisions = BTreeMap::new();
    for filter in message_filters(principal, id, thread, mode) {
        reading::read_back_until(
            js,
            &filter,
            start.unwrap_or(DeliverPolicy::All),
            last,
            |seq, stored_at, subject, payload| {
                if !can_read(principal, subject) || found.iter().any(|message| message.rev == seq) {
                    return ControlFlow::Continue(());
                }
                let Some((message, mut value)) = stored_message(payload, subject) else {
                    return ControlFlow::Continue(());
                };
                if let Some(id) = id
                    && message_id(&message) != Some(id)
                {
                    return ControlFlow::Continue(());
                }
                if let Some(thread) = thread
                    && message_thread(&message) != Some(thread)
                {
                    if let api::Message::ApprovalDecision(decision) = &message {
                        decisions.insert(seq, (decision.ant.clone(), decision.request_id));
                    } else {
                        return ControlFlow::Continue(());
                    }
                }
                if matches!(mode, MessageMode::Inbox | MessageMode::InboxReplay | MessageMode::LatestInbox)
                    && subject::parse_inbox(subject)
                        .is_none_or(|(to, _)| to != *principal.assistant_of.as_ref().unwrap_or(&principal.user.id))
                {
                    return ControlFlow::Continue(());
                }
                if ((thread.is_some() && matches!(mode, MessageMode::Messages)) || matches!(mode, MessageMode::Inbox))
                    && let Some(object) = value.as_object_mut()
                {
                    object.insert(
                        "stored_at".into(),
                        serde_json::json!(chrono::DateTime::<chrono::Utc>::from(stored_at)),
                    );
                }
                found.push(FoundMessage { rev: seq, subject: subject.to_owned(), message, body: value });
                if id.is_some() { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
            },
        )
        .await
        .map_err(|e| unavailable(format!("reading message filter {filter}: {e:#}")))?;
        if id.is_some() && !found.is_empty() {
            break;
        }
    }
    if let Some(thread) = thread {
        filter_decisions(js, thread, &mut found, &decisions).await?;
    }
    Ok(message_page(found, thread, limit, mode))
}

fn message_page(
    mut found: Vec<FoundMessage>,
    thread: Option<&ThreadId>,
    limit: usize,
    mode: MessageMode,
) -> Vec<FoundMessage> {
    found.sort_by_key(|message| message.rev);
    if (thread.is_some() && !matches!(mode, MessageMode::ThreadReplay))
        || matches!(
            mode,
            MessageMode::Inbox | MessageMode::LatestThread | MessageMode::LatestInbox | MessageMode::LatestMessages
        )
    {
        found.reverse();
    }
    if found.len() > limit {
        found.truncate(limit);
    }
    if matches!(mode, MessageMode::LatestThread | MessageMode::LatestInbox | MessageMode::LatestMessages) {
        found.reverse();
    }
    found
}

async fn filter_decisions(
    js: &jetstream::Context,
    thread: &ThreadId,
    found: &mut Vec<FoundMessage>,
    decisions: &BTreeMap<u64, (UserId, Uuid)>,
) -> ApiResult<()> {
    let mut requests = crate::events::ApprovalRequests::default();
    let retained = retained_decisions(js, thread, decisions, &mut requests).await?;
    found.retain(|message| !decisions.contains_key(&message.rev) || retained.contains(&message.rev));
    Ok(())
}

pub(crate) async fn retained_decisions(
    js: &jetstream::Context,
    thread: &ThreadId,
    decisions: &BTreeMap<u64, (UserId, Uuid)>,
    requests: &mut crate::events::ApprovalRequests,
) -> ApiResult<HashSet<u64>> {
    let mut retained = HashSet::new();
    for (seq, (ant, request)) in decisions.iter().rev() {
        if requests
            .thread(Some(js), ant.as_str(), &request.to_string(), seq.saturating_sub(1))
            .await
            .map_err(unavailable)?
            .as_ref()
            == Some(thread)
        {
            retained.insert(*seq);
        }
    }
    Ok(retained)
}

pub(crate) fn message_on_subject(message: &api::Message, subject: &str) -> bool {
    match message {
        api::Message::Envelope(message) => {
            subject::parse_inbox(subject).is_some() && message.check_subject(subject).is_ok()
        }
        api::Message::Channel(message) => {
            subject::parse_chan(subject).is_some() && message.check_subject(subject).is_ok()
        }
        api::Message::Notes(message) => {
            subject::parse_notes(subject).is_some() && message.check_subject(subject).is_ok()
        }
        api::Message::ApprovalRequest(message) => {
            subject::parse_approvals(subject).is_some_and(|(_, request)| request.is_none())
                && message.check_subject(subject).is_ok()
        }
        api::Message::ApprovalDecision(message) => {
            subject::parse_approvals(subject).is_some_and(|(_, request)| request.is_some())
                && message.subject() == subject
        }
        api::Message::Dead(message) => subject::parse_dead(subject).is_some() && message.subject() == subject,
        api::Message::Timeline(message) => {
            subject::parse_timeline(subject).is_some() && message.check_subject(subject).is_ok()
        }
        api::Message::Admin(message) => {
            subject::parse_admin_order(subject).is_some() && message.subjects().iter().any(|own| own == subject)
        }
    }
}

pub(crate) fn message_value_on_subject(message: &api::Message, subject: &str, value: &serde_json::Value) -> bool {
    message_on_subject(message, subject)
        && serde_json::from_value::<api::Message>(value.clone())
            .ok()
            .is_some_and(|message| message_on_subject(&message, subject))
}

pub(crate) fn stored_message(payload: &[u8], subject: &str) -> Option<(api::Message, serde_json::Value)> {
    let message = serde_json::from_slice::<api::Message>(payload).ok()?;
    let value = serde_json::from_slice::<serde_json::Value>(payload).ok()?;
    message_value_on_subject(&message, subject, &value).then_some((message, value))
}

fn message_id(message: &api::Message) -> Option<Uuid> {
    match message {
        api::Message::Envelope(message) => Some(message.id),
        api::Message::Channel(message) => Some(message.id),
        api::Message::Notes(message) => Some(message.id),
        api::Message::ApprovalRequest(message) => Some(message.id),
        api::Message::Admin(message) => Some(message.id),
        api::Message::ApprovalDecision(_) | api::Message::Dead(_) | api::Message::Timeline(_) => None,
    }
}

fn message_thread(message: &api::Message) -> Option<&ThreadId> {
    match message {
        api::Message::Envelope(message) => Some(&message.thread_id),
        api::Message::Channel(message) => Some(&message.thread_id),
        api::Message::Notes(message) => Some(&message.thread_id),
        api::Message::ApprovalRequest(message) => Some(&message.thread_id),
        api::Message::Dead(message) => message.envelope.as_ref().map(|message| &message.thread_id),
        api::Message::Timeline(message) => Some(&message.thread_id),
        api::Message::ApprovalDecision(_) | api::Message::Admin(_) => None,
    }
}

fn page(messages: Vec<FoundMessage>) -> ApiResult<Response<Body>> {
    let next_cursor = messages.last().map(|message| message.rev.to_string());
    json(api::Page {
        items: messages
            .into_iter()
            .map(|message| {
                let mut body = message.body;
                if let Some(object) = body.as_object_mut() {
                    object.insert("seq".into(), message.rev.into());
                }
                body
            })
            .collect::<Vec<_>>(),
        next_cursor,
    })
}

fn with_rev(mut response: Response<Body>, rev: u64) -> ApiResult<Response<Body>> {
    if let Ok(value) = hyper::header::HeaderValue::from_str(&rev.to_string()) {
        response.headers_mut().insert(header::ETAG, value);
    }
    Ok(response)
}

pub(crate) async fn snapshots(
    state: &crate::state::State,
    principal: &Principal,
    colony: &crate::state::Colony,
    scopes: &[api::Scope],
    cursor: Option<&str>,
) -> ApiResult<Vec<String>> {
    let js = state.bus.as_ref().ok_or_else(|| failure(ErrorCode::Unavailable))?.connect().await.map_err(unavailable)?;
    snapshots_with_js(js, state.bus.as_ref().and_then(|bus| bus.js_domain.as_ref()), principal, colony, scopes, cursor)
        .await
}

pub(crate) async fn home_snapshot(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    principal: &Principal,
    colony: &crate::state::Colony,
    scope: &api::Scope,
) -> ApiResult<api::Entity> {
    let frames = snapshots_with_js(js, domain, principal, colony, std::slice::from_ref(scope), None).await?;
    let frame = frames.first().ok_or_else(|| failure(ErrorCode::Unavailable))?;
    let data =
        frame.lines().find_map(|line| line.strip_prefix("data: ")).ok_or_else(|| failure(ErrorCode::Unavailable))?;
    let snapshot: api::Snapshot = serde_json::from_str(data).map_err(unavailable)?;
    snapshot.entities.into_iter().next().ok_or_else(|| failure(ErrorCode::Unavailable))
}

async fn snapshots_with_js(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    principal: &Principal,
    colony: &crate::state::Colony,
    scopes: &[api::Scope],
    cursor: Option<&str>,
) -> ApiResult<Vec<String>> {
    let codec = colony.cursor_codec().map_err(unavailable)?;
    let prior = cursor
        .map(|token| {
            codec
                .decode_colony(token, "ants-server", &colony.key, &principal.cursor())
                .map_err(|_| failure(ErrorCode::InvalidCursor))
        })
        .transpose()?;
    let mut frames = Vec::new();
    let changed_epoch = prior.as_ref().is_some_and(|prior| prior.epoch != colony.restore_epoch());
    let mut positions =
        prior.as_ref().filter(|_| !changed_epoch).map_or_else(Default::default, |cursor| cursor.scopes.clone());
    positions.retain(|name, _| !api::Scope::new(name).is_ok_and(|scope| scope.ephemeral()));
    for scope in scopes {
        let name = scope.as_str();
        if name == "revocations" {
            continue;
        }
        let position = if scope.ephemeral() {
            None
        } else {
            prior.as_ref().filter(|_| !changed_epoch).and_then(|cursor| cursor.scopes.get(name))
        };
        let kind = scope_kind(name);
        let stream = scope_stream(kind);
        let (incarnation, head) = source_info(js, &stream).await?;
        let reason = if changed_epoch {
            Some(api::ResyncReason::Epoch)
        } else if position.is_some_and(|position| {
            position.source.kind != kind_name(kind) || position.source.incarnation != incarnation
        }) {
            Some(api::ResyncReason::Source)
        } else {
            None
        };
        if let Some(reason) = reason {
            positions.remove(name);
            frames.push(
                api::Event::ResyncRequired(api::ResyncRequired { scope: scope.clone(), reason })
                    .frame(None)
                    .map_err(unavailable)?,
            );
        }
        let after = position.filter(|_| reason.is_none() && !name.starts_with("home:")).map(|position| position.pos);
        let Some((kind, entities, cut)) = scope_snapshot(domain, principal, colony, js, name, after, head).await?
        else {
            continue;
        };
        if after.is_some() {
            let mut delivered = after.unwrap_or_default();
            for (index, entity) in entities.iter().enumerate() {
                let pos = if entities.get(index + 1).is_some_and(|next| next.rev == entity.rev) {
                    delivered
                } else {
                    entity.rev
                };
                positions.insert(
                    name.to_string(),
                    api::Position {
                        pos,
                        source: api::CursorSource { kind: kind_name(kind).into(), incarnation: incarnation.clone() },
                    },
                );
                delivered = pos;
                let token = cursor_token(&codec, colony, principal, &positions)?;
                let entity = event_entity(entity.clone())?;
                let event = api::Event::Change(api::Change {
                    scope: scope.clone(),
                    kind: entity.kind,
                    key: entity.key.clone(),
                    rev: entity.rev,
                    op: api::ChangeOp::Put,
                    body: entity.body,
                });
                frames.push(event.frame(Some(&token)).map_err(unavailable)?);
            }
            continue;
        }
        let watermark = if kind == api::EntityKind::Home {
            entities.iter().map(|entity| entity.rev).max().unwrap_or_default()
        } else {
            cut
        };
        let history = message_history(kind, &entities);
        if !scope.ephemeral() {
            positions.insert(
                name.to_string(),
                api::Position {
                    pos: watermark,
                    source: api::CursorSource { kind: kind_name(kind).into(), incarnation },
                },
            );
        }
        let token = cursor_token(&codec, colony, principal, &positions)?;
        frames.extend(snapshot_frames(scope.clone(), watermark, entities, history, &token)?);
    }
    Ok(frames)
}

const SNAPSHOT_PART_BYTES: usize = 256 * 1024;
const ENTITY_BODY_BYTES: usize = 256 * 1024;

fn scope_stream(kind: api::EntityKind) -> String {
    match kind {
        api::EntityKind::ThreadState => subject::kv_stream(THREADS_BUCKET),
        api::EntityKind::ReadMarker => subject::kv_stream(READ_BUCKET),
        api::EntityKind::Reaction => subject::kv_stream(REACTIONS_BUCKET),
        _ => STREAM.into(),
    }
}

fn event_entity(mut entity: api::Entity) -> ApiResult<api::Entity> {
    if let Some(body) = &entity.body
        && serde_json::to_vec(body).map_err(unavailable)?.len() > ENTITY_BODY_BYTES
    {
        entity.body = None;
    }
    Ok(entity)
}

fn snapshot_frames(
    scope: api::Scope,
    watermark: u64,
    entities: Vec<api::Entity>,
    history: Option<String>,
    token: &str,
) -> ApiResult<Vec<String>> {
    let mut parts = Vec::new();
    let mut current = Vec::new();
    let mut size = 0;
    for entity in entities {
        let entity = event_entity(entity)?;
        let length = serde_json::to_vec(&entity).map_err(unavailable)?.len();
        if !current.is_empty() && size + length > SNAPSHOT_PART_BYTES {
            parts.push(std::mem::take(&mut current));
            size = 0;
        }
        size += length;
        current.push(entity);
    }
    if !current.is_empty() || parts.is_empty() {
        parts.push(current);
    }
    let mut frames = Vec::new();
    let count = parts.len();
    for (index, entities) in parts.into_iter().enumerate() {
        let last = index + 1 == count;
        let event = api::Event::Snapshot(api::Snapshot {
            scope: scope.clone(),
            part: u32::try_from(index).map_err(unavailable)?,
            last,
            watermark,
            entities,
            history: if last { history.clone() } else { None },
        });
        frames.push(event.frame(last.then_some(token)).map_err(unavailable)?);
    }
    Ok(frames)
}

fn message_history(kind: api::EntityKind, entities: &[api::Entity]) -> Option<String> {
    (kind == api::EntityKind::Message)
        .then(|| entities.iter().map(|entity| entity.rev).min().filter(|seq| *seq > 1).map(|seq| seq.to_string()))
        .flatten()
}

fn scope_kind(name: &str) -> api::EntityKind {
    match name.split_once(':') {
        Some(("thread-states", _)) => api::EntityKind::ThreadState,
        Some(("read-marks", _)) => api::EntityKind::ReadMarker,
        Some(("home", _)) => api::EntityKind::Home,
        _ if name == "reactions" => api::EntityKind::Reaction,
        _ => api::EntityKind::Message,
    }
}

fn cursor_token(
    codec: &api::CursorCodec,
    colony: &crate::state::Colony,
    principal: &Principal,
    positions: &std::collections::BTreeMap<String, api::Position>,
) -> ApiResult<String> {
    codec
        .colony(&api::Cursor {
            v: api::CursorCodec::VERSION,
            epoch: colony.restore_epoch(),
            colony: colony.key.clone(),
            scopes: positions.clone(),
            server: "ants-server".into(),
            principal: principal.cursor(),
        })
        .map_err(unavailable)
}

async fn scope_snapshot(
    domain: Option<&JsDomain>,
    principal: &Principal,
    colony: &crate::state::Colony,
    js: &jetstream::Context,
    name: &str,
    after: Option<u64>,
    head: u64,
) -> ApiResult<Option<(api::EntityKind, Vec<api::Entity>, u64)>> {
    Ok(Some(match name.split_once(':') {
        Some(("read-marks", human)) => {
            let human = human.parse::<UserId>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
            if !principal.owns(human.as_str()) {
                return Err(failure(ErrorCode::NotYours));
            }
            read_marks_snapshot(js, domain, &human, after).await?
        }
        Some(("home", human)) => {
            let human = human.parse::<UserId>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
            if !principal.owns(human.as_str()) {
                return Err(failure(ErrorCode::NotYours));
            }
            let home = make_home(js, domain, colony, &human).await?;
            (
                api::EntityKind::Home,
                vec![api::Entity {
                    kind: api::EntityKind::Home,
                    key: human.to_string(),
                    rev: home.revision,
                    body: Some(serde_json::to_value(home).map_err(unavailable)?),
                }],
                head,
            )
        }
        Some(("thread-states", human)) => {
            let human = human.parse::<UserId>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
            if !principal.owns(human.as_str()) {
                return Err(failure(ErrorCode::NotYours));
            }
            let (entities, cut) = thread_state_entities(js, domain, principal, &human).await?;
            let mut entities =
                entities.into_iter().filter(|e| after.is_none_or(|after| e.rev > after)).collect::<Vec<_>>();
            entities.sort_by_key(|entity| entity.rev);
            (api::EntityKind::ThreadState, entities, cut)
        }
        Some(("thread", thread)) => {
            let thread = thread.parse::<ThreadId>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
            let (mode, limit) = if after.is_some() {
                (MessageMode::ThreadReplay, usize::MAX)
            } else {
                (MessageMode::LatestThread, 100)
            };
            let entries =
                find_message(js, principal, None, Some(&thread), MessageRange::through(after, head), limit, mode)
                    .await?;
            (api::EntityKind::Message, entries.into_iter().filter_map(message_entity).collect(), head)
        }
        Some(("inbox", human)) => {
            let human = human.parse::<UserId>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
            if !principal.owns(human.as_str()) {
                return Err(failure(ErrorCode::NotYours));
            }
            let (mode, limit) =
                if after.is_some() { (MessageMode::InboxReplay, usize::MAX) } else { (MessageMode::LatestInbox, 100) };
            let entries =
                find_message(js, principal, None, None, MessageRange::through(after, head), limit, mode).await?;
            (api::EntityKind::Message, entries.into_iter().filter_map(message_entity).collect(), head)
        }
        Some(("channel", channel)) => {
            let channel = channel.parse::<ChannelId>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
            channel_snapshot(js, principal, &channel, after, head).await?
        }
        _ if name == "messages" => {
            let (mode, limit) =
                if after.is_some() { (MessageMode::Messages, usize::MAX) } else { (MessageMode::LatestMessages, 100) };
            let entries =
                find_message(js, principal, None, None, MessageRange::through(after, head), limit, mode).await?;
            (api::EntityKind::Message, entries.into_iter().filter_map(message_entity).collect(), head)
        }
        _ if name == "reactions" => (api::EntityKind::Reaction, Vec::new(), head),
        _ => return Ok(None),
    }))
}

async fn channel_snapshot(
    js: &jetstream::Context,
    principal: &Principal,
    channel: &ChannelId,
    after: Option<u64>,
    head: u64,
) -> ApiResult<(api::EntityKind, Vec<api::Entity>, u64)> {
    let mut entries = Vec::new();
    let windows =
        if let Some(after) = after { vec![(after.saturating_add(1), head)] } else { newest_windows(head).collect() };
    for (start, end) in windows {
        if start > end {
            continue;
        }
        reading::read_back_until(
            js,
            &subject::chan_room(channel),
            DeliverPolicy::ByStartSequence { start_sequence: start },
            end,
            |rev, _, subject, payload| {
                if subject::parse_chan(subject).is_some_and(|(id, _)| id == *channel)
                    && can_read(principal, subject)
                    && let Some((message, body)) = stored_message(payload, subject)
                    && let Some(entity) =
                        message_entity(FoundMessage { rev, subject: subject.to_owned(), message, body })
                {
                    entries.push(entity);
                }
                ControlFlow::Continue(())
            },
        )
        .await
        .map_err(unavailable)?;
        if after.is_none() && entries.len() >= 100 {
            break;
        }
    }
    entries.sort_by_key(|entity| entity.rev);
    if after.is_none() && entries.len() > 100 {
        entries.drain(..entries.len() - 100);
    }
    Ok((api::EntityKind::Message, entries, head))
}

async fn read_marks_snapshot(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    human: &UserId,
    after: Option<u64>,
) -> ApiResult<(api::EntityKind, Vec<api::Entity>, u64)> {
    let kv = DirectKv::whole(js, domain, READ_BUCKET).await.map_err(unavailable)?;
    let latest = kv.lasts(">").await.map_err(unavailable)?;
    let channel = channel_reads_key(human);
    let mut entities = Vec::new();
    for entry in latest.messages {
        if entry.key != human.as_str() && entry.key != channel {
            continue;
        }
        let Some(value) = entry.value else { continue };
        let body = serde_json::from_slice(&value).map_err(unavailable)?;
        let kind = if entry.key == channel { api::EntityKind::ChannelReadMarkers } else { api::EntityKind::ReadMarker };
        entities.push(api::Entity { kind, key: entry.key, rev: entry.seq, body: Some(body) });
    }
    entities.sort_by_key(|entity| entity.rev);
    let entities = entities.into_iter().filter(|e| after.is_none_or(|after| e.rev > after)).collect();
    Ok((api::EntityKind::ReadMarker, entities, latest.upto))
}

async fn thread_state_entities(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    principal: &Principal,
    human: &UserId,
) -> ApiResult<(Vec<api::Entity>, u64)> {
    let kv = DirectKv::whole(js, domain, THREADS_BUCKET).await.map_err(unavailable)?;
    let latest = kv.lasts(">").await.map_err(unavailable)?;
    let mut entities = Vec::new();
    for entry in latest.messages {
        let (key, rev) = (entry.key, entry.seq);
        if let Some(thread) = key.strip_prefix("title.").or_else(|| key.strip_prefix("summary.")) {
            let Ok(thread) = thread.parse::<ThreadId>() else { continue };
            if key.starts_with("summary.") && !crate::events::summary_reader(principal) {
                continue;
            }
            let Some(value) = entry.value else { continue };
            let value: serde_json::Value = serde_json::from_slice(&value).map_err(unavailable)?;
            if value.get("thread_id").and_then(serde_json::Value::as_str) != Some(thread.as_str()) {
                continue;
            }
            entities.push(api::Entity { kind: api::EntityKind::ThreadState, key, rev, body: Some(value) });
            continue;
        }
        let kind = if key == reminders_key(human) {
            "reminders"
        } else if key == marks_key(human) {
            "marks"
        } else {
            "done"
        };
        if kind == "done" {
            if !key.starts_with("done.") {
                continue;
            }
            let Some(value) = entry.value else { continue };
            let done: ThreadDone = serde_json::from_slice(&value).map_err(unavailable)?;
            if &done.by == human {
                entities.push(api::Entity {
                    kind: api::EntityKind::ThreadState,
                    key,
                    rev,
                    body: Some(serde_json::to_value(done).map_err(unavailable)?),
                });
            }
            continue;
        }
        if let Some(value) = entry.value {
            let body: serde_json::Value = serde_json::from_slice(&value).map_err(unavailable)?;
            if kind == "reminders"
                && let Some(snoozes) = body.get("snoozed")
            {
                entities.push(api::Entity {
                    kind: api::EntityKind::ThreadState,
                    key: "snoozes".to_owned(),
                    rev,
                    body: Some(snoozes.clone()),
                });
            }
            entities.push(api::Entity {
                kind: api::EntityKind::ThreadState,
                key: kind.to_string(),
                rev,
                body: Some(body),
            });
        }
    }
    Ok((entities, latest.upto))
}

fn message_entity(message: FoundMessage) -> Option<api::Entity> {
    let (key, _, _, _) =
        crate::events::message_key(&message.subject, &message.message, Some(&message.body), message.rev)?;
    Some(api::Entity { kind: api::EntityKind::Message, key, rev: message.rev, body: Some(message.body) })
}

fn kind_name(_: api::EntityKind) -> &'static str {
    "js"
}

async fn source_info(js: &jetstream::Context, stream: &str) -> ApiResult<(String, u64)> {
    let stream = js.get_stream(stream).await.map_err(unavailable)?;
    let info = stream.cached_info();
    Ok((info.created.unix_timestamp_nanos().to_string(), info.state.last_sequence))
}

async fn state_value<T: serde::de::DeserializeOwned>(kv: &DirectKv, key: &str) -> ApiResult<Option<T>> {
    match kv.lookup(key).await.map_err(unavailable)? {
        Lookup::Value(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(unavailable),
        _ => Ok(None),
    }
}

pub(super) struct HomeSource {
    human: UserId,
    facts: Facts,
    threads: Vec<ThreadId>,
    humans: HashSet<UserId>,
    history: u64,
    marker: ReadMarker,
    reminders: Reminders,
    marks: ThreadMarks,
    done: HashMap<ThreadId, ThreadDone>,
    requests: BTreeMap<Uuid, ApprovalRequest>,
    decisions: HashMap<Uuid, u64>,
    decisions_read: bool,
}

impl home::Source for HomeSource {
    type Settled = ();
    fn me(&self) -> &UserId {
        &self.human
    }
    fn facts(&self) -> &Facts {
        &self.facts
    }
    fn threads(&self) -> impl Iterator<Item = &ThreadId> {
        self.threads.iter()
    }
    fn is_human(&self, user: &UserId) -> bool {
        self.humans.contains(user) || user == &self.human
    }
    fn unread(&self, seq: u64) -> bool {
        !self.marker.is_read(LogSeq::of_stream(seq))
    }
    fn done(&self, thread: &ThreadId) -> bool {
        self.done.get(thread).is_some_and(|done| {
            self.facts.get(thread).is_some_and(|fact| done.holds(LogSeq::of_stream(fact.last_reopening)))
        })
    }
    fn requests(&self, now: DateTime<Utc>) -> Vec<(ApprovalRequest, Option<()>)> {
        self.requests
            .values()
            .filter(|request| !request.is_expired(now) && request.cancelled_at.is_none())
            .filter(|request| !self.decisions.contains_key(&request.id))
            .cloned()
            .map(|request| (request, None))
            .collect()
    }
    fn reminders(&self) -> &Reminders {
        &self.reminders
    }
    fn snoozes(&self) -> &ThreadSnoozes {
        &self.reminders.snoozed
    }
}

fn add(fingerprint: &mut u64, key: &str, rev: u64) {
    for byte in key.bytes() {
        *fingerprint = fingerprint.wrapping_mul(31).wrapping_add(u64::from(byte));
    }
    *fingerprint = fingerprint.wrapping_mul(31).wrapping_add(rev);
}

async fn home_humans(humans: &DirectKv, source: &mut HomeSource, fingerprint: &mut u64) -> ApiResult<()> {
    source.humans.clear();
    let mut entries = humans.lasts("*").await.map_err(unavailable)?.messages;
    entries.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    for message in entries {
        if message.key.parse::<UserId>().is_err() {
            continue;
        }
        add(fingerprint, &message.key, message.seq);
        if let Some(value) = message.value {
            let entry: HumanEntry = match serde_json::from_slice(&value) {
                Ok(entry) => entry,
                Err(error) => {
                    tracing::warn!(%error, key = %message.key, "ignoring malformed Home human entry");
                    continue;
                }
            };
            if entry.check_key(&message.key).is_ok() {
                source.humans.insert(entry.human);
            }
        }
    }
    Ok(())
}

pub(super) async fn home_history(
    js: &jetstream::Context,
    human: &UserId,
    head: u64,
    source: &mut HomeSource,
) -> ApiResult<()> {
    let mut parser = Parser::default();
    let mut entries = Vec::new();
    let mut revision = 0;
    let mut fingerprint = 0;
    let mut threads = HashSet::new();
    for filter in [subject::inbox_of(human), subject::ALL_CHANNELS.to_owned(), subject::ALL_NOTES.to_owned()] {
        reading::read_back_until(js, &filter, DeliverPolicy::All, head, |seq, at, subject, payload| {
            revision = revision.max(seq);
            add(&mut fingerprint, subject, seq);
            if let Some(entry) = parser.entry(seq, DateTime::<Utc>::from(at), subject, payload) {
                if threads.insert(entry.thread_id.clone()) {
                    source.threads.push(entry.thread_id.clone());
                }
                entries.push(entry);
            }
            ControlFlow::Continue(())
        })
        .await
        .map_err(unavailable)?;
    }
    source.facts.add_many(&entries, human);
    add(&mut fingerprint, "messages", revision);
    reading::read_back_until(
        js,
        subject::ALL_APPROVAL_REQUESTS,
        DeliverPolicy::All,
        head,
        |seq, _, subject, payload| {
            if let Ok(request) = serde_json::from_slice::<ApprovalRequest>(payload)
                && request.check_subject(subject).is_ok()
            {
                add(&mut fingerprint, &request.id.to_string(), seq);
                source.requests.insert(request.id, request);
            }
            ControlFlow::Continue(())
        },
    )
    .await
    .map_err(unavailable)?;
    source.history = fingerprint;
    Ok(())
}

async fn home_done(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    source: &mut HomeSource,
    fingerprint: &mut u64,
) -> ApiResult<()> {
    source.done.clear();
    if source.threads.is_empty() {
        return Ok(());
    }
    let threads = DirectKv::whole(js, domain, THREADS_BUCKET).await.map_err(unavailable)?;
    let latest = threads.lasts("done.*").await.map_err(unavailable)?;
    let mut keys = HashMap::new();
    for message in latest.messages {
        keys.insert(message.key, (message.seq, message.value));
    }
    for thread in &source.threads {
        let key = done_key(thread);
        let (revision, value) = keys.remove(&key).unwrap_or_default();
        add(fingerprint, &key, revision);
        if let Some(value) = value {
            let done = serde_json::from_slice(&value).map_err(unavailable)?;
            source.done.insert(thread.clone(), done);
        }
    }
    Ok(())
}

async fn make_home(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    colony: &crate::state::Colony,
    human: &UserId,
) -> ApiResult<api::Home> {
    compute_home(js, domain, colony, human).await.map(|(home, _)| home)
}

async fn compute_home(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    colony: &crate::state::Colony,
    human: &UserId,
) -> ApiResult<(api::Home, Option<DateTime<Utc>>)> {
    compute_home_at(js, domain, colony, human, Utc::now).await
}

pub(crate) async fn compute_home_at(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    colony: &crate::state::Colony,
    human: &UserId,
    now: impl Fn() -> DateTime<Utc>,
) -> ApiResult<(api::Home, Option<DateTime<Utc>>)> {
    let guard = colony.home_guard(human);
    let _held = guard.lock().await;
    let mut prior = None;
    let mut head = 0;
    let mut source = HomeSource::new(human);
    for _ in 0..4 {
        let epochs = (colony.epoch(), colony.restore_epoch());
        if prior.is_none() {
            #[cfg(test)]
            colony.home_history_read();
            head = js
                .get_stream(STREAM)
                .await
                .map_err(unavailable)?
                .get_info()
                .await
                .map_err(unavailable)?
                .state
                .last_sequence;
            source = HomeSource::new(human);
            home_history(js, human, head, &mut source).await?;
        }
        let (mut home, fingerprint, expiry) =
            home_inputs_once(js, domain, colony, human, head, now(), &mut source).await?;
        #[cfg(test)]
        colony.home_after_pass().await;
        if epochs != (colony.epoch(), colony.restore_epoch()) || expiry.is_some_and(|at| at <= now()) {
            prior = None;
            continue;
        }
        if prior == Some(fingerprint) {
            let (revision, observed_at) = colony.home_revision(human, fingerprint);
            home.revision = revision;
            home.observed_at = observed_at;
            if epochs != (colony.epoch(), colony.restore_epoch()) || expiry.is_some_and(|at| at <= now()) {
                prior = None;
                continue;
            }
            return Ok((home, expiry));
        }
        prior = Some(fingerprint);
    }
    Err(failure(ErrorCode::Unavailable))
}

#[derive(Clone, Default)]
pub(crate) struct HomeValue {
    value: Option<Result<api::Entity, String>>,
    expiry: Option<DateTime<Utc>>,
    started: Option<tokio::time::Instant>,
    notice: Option<tokio::time::Instant>,
}

impl HomeValue {
    fn of(value: Result<api::Entity, String>, expiry: Option<DateTime<Utc>>) -> Self {
        Self { value: Some(value), expiry, ..Self::default() }
    }

    pub(crate) fn current(&self) -> Option<&Result<api::Entity, String>> {
        if self.expiry.is_some_and(|expiry| expiry <= Utc::now()) {
            return None;
        }
        self.value.as_ref()
    }

    fn fresh(&self, notice: Option<tokio::time::Instant>) -> bool {
        self.current().is_some_and(Result::is_err)
            || self.current().is_some()
                && notice.is_none_or(|notice| self.started.is_some_and(|started| started >= notice))
    }
}

pub(crate) struct HomeWatch {
    value: watch::Sender<HomeValue>,
    wake: Arc<Notify>,
    generation: Arc<AtomicU64>,
    ended: Arc<AtomicBool>,
    #[cfg(test)]
    pub(crate) scans: Arc<std::sync::atomic::AtomicUsize>,
}

struct HomeEnd(Arc<AtomicBool>);

impl Drop for HomeEnd {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl HomeWatch {
    pub(crate) fn new() -> Self {
        Self {
            value: watch::Sender::new(HomeValue::default()),
            wake: Arc::new(Notify::new()),
            generation: Arc::new(AtomicU64::new(0)),
            ended: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            scans: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    pub(crate) fn ended(&self) -> bool {
        self.ended.load(Ordering::SeqCst)
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<HomeValue> {
        self.value.subscribe()
    }

    pub(crate) async fn get(&self) -> ApiResult<api::Entity> {
        let mut receiver = self.subscribe();
        Self::read(&mut receiver).await
    }

    pub(crate) async fn read(receiver: &mut watch::Receiver<HomeValue>) -> ApiResult<api::Entity> {
        let notice = receiver.borrow_and_update().notice;
        let value = receiver.wait_for(|value| value.fresh(notice)).await.map_err(unavailable)?;
        value.current().cloned().unwrap_or_else(|| Err("Home watch ended".into())).map_err(|error| {
            tracing::error!(%error, "reading shared Home");
            failure(ErrorCode::Unavailable)
        })
    }

    pub(crate) fn wake(&self) {
        invalidate(&self.value, &self.generation, &self.wake);
    }
}

fn invalidate(value: &watch::Sender<HomeValue>, generation: &AtomicU64, wake: &Notify) {
    value.send_if_modified(|value| {
        generation.fetch_add(1, Ordering::SeqCst);
        *value = HomeValue { notice: value.notice, ..HomeValue::default() };
        true
    });
    wake.notify_one();
}

fn data_notice(value: &watch::Sender<HomeValue>) {
    value.send_if_modified(|value| {
        value.notice = Some(tokio::time::Instant::now());
        true
    });
}

fn expire_home(
    expiry: &mut Option<tokio::time::Instant>,
    value: &watch::Sender<HomeValue>,
    generation: &AtomicU64,
    wake: &Notify,
) {
    if expiry.is_some_and(|at| tokio::time::Instant::now() >= at) {
        *expiry = None;
        invalidate(value, generation, wake);
    }
}

fn publish_home(
    value: &watch::Sender<HomeValue>,
    generation: &AtomicU64,
    current: u64,
    started: tokio::time::Instant,
    human: &UserId,
    home: api::Home,
    next: Option<DateTime<Utc>>,
) -> anyhow::Result<(Option<tokio::time::Instant>, bool, bool)> {
    let expiry = next.and_then(|at| {
        at.signed_duration_since(Utc::now()).to_std().ok().map(|delay| tokio::time::Instant::now() + delay)
    });
    let recovery = matches!(home.basis, api::AssistantBasis::Unavailable);
    let rev = home.revision;
    let body = serde_json::to_value(home)?;
    let entity = api::Entity { kind: api::EntityKind::Home, key: human.to_string(), rev, body: Some(body) };
    let published = value.send_if_modified(|value| {
        if generation.load(Ordering::SeqCst) != current {
            return false;
        }
        if value.current().is_some_and(|old| old.as_ref().ok() == Some(&entity)) {
            value.started = Some(started);
            value.expiry = next;
            return true;
        }
        *value = HomeValue { started: Some(started), notice: value.notice, ..HomeValue::of(Ok(entity), next) };
        true
    });
    Ok((expiry, recovery, published))
}

async fn home_timer(next: Option<tokio::time::Instant>) {
    if let Some(next) = next {
        tokio::time::sleep_until(next).await;
    } else {
        std::future::pending::<()>().await;
    }
}

async fn open_home_sources(
    js: &jetstream::Context,
    human: &UserId,
    value: &watch::Sender<HomeValue>,
) -> Option<(Vec<(String, String)>, Vec<HomeNotices>)> {
    let mut failed = 0;
    loop {
        match home_sources(js, human).await {
            Ok(sources) => return Some(sources),
            Err(error) => {
                failed = (failed * 2).clamp(1, 30);
                tracing::warn!(%error, %human, failed, "retrying Home invalidation source");
                tokio::select! {
                    _ = value.closed() => return None,
                    _ = tokio::time::sleep(Duration::from_secs(failed)) => {}
                }
            }
        }
    }
}

enum HomeCompute {
    Closed,
    Discarded,
    Result(ApiResult<(Box<api::Home>, Option<DateTime<Utc>>)>),
}

struct HomeComputeState<'a> {
    value: &'a watch::Sender<HomeValue>,
    generation: &'a AtomicU64,
    wake: &'a Notify,
    notices: &'a mut futures::stream::SelectAll<HomeNotices>,
    invalidated: &'a mut Option<tokio::time::Instant>,
}

async fn home_compute(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    colony: &crate::state::Colony,
    human: &UserId,
    started: tokio::time::Instant,
    state: &mut HomeComputeState<'_>,
) -> HomeCompute {
    let compute = compute_home(js, domain, colony, human);
    tokio::pin!(compute);
    loop {
        tokio::select! {
            biased;
            _ = state.value.closed() => return HomeCompute::Closed,
            notice = state.notices.next() => match notice {
                Some(Ok(true)) => {
                    data_notice(state.value);
                    *state.invalidated = Some(started + Duration::from_secs(1));
                }
                Some(Ok(false)) => {
                    invalidate(state.value, state.generation, state.wake);
                    *state.invalidated = Some(tokio::time::Instant::now());
                    return HomeCompute::Discarded;
                }
                Some(Err(error)) => {
                    tracing::error!(%error, %human, "Home invalidation source failed");
                    state.value.send_replace(HomeValue::of(Err(error), None));
                    return HomeCompute::Closed;
                }
                None => {
                    state.value.send_replace(HomeValue::of(Err("Home invalidation sources ended".into()), None));
                    return HomeCompute::Closed;
                }
            },
            result = &mut compute => return HomeCompute::Result(result.map(|(home, next)| (Box::new(home), next))),
        }
    }
}

pub(crate) fn watch_home(
    colony: Weak<crate::state::Colony>,
    js: jetstream::Context,
    domain: Option<JsDomain>,
    human: UserId,
    watch: &Arc<HomeWatch>,
) {
    let value = watch.value.clone();
    let wake = watch.wake.clone();
    let generation = watch.generation.clone();
    let ended = watch.ended.clone();
    #[cfg(test)]
    let scans = watch.scans.clone();
    tokio::spawn(async move {
        let _ended = HomeEnd(ended);
        let mut failed = 0;
        let Some((cleanup, sources)) = open_home_sources(&js, &human, &value).await else { return };
        let mut notices = futures::stream::select_all(sources);
        let mut expiry = None;
        let mut recovery = false;
        let mut last = None;
        let mut invalidated = None;
        'watch: loop {
            if value.receiver_count() == 0 {
                break;
            }
            let now = tokio::time::Instant::now();
            if invalidated.is_some_and(|at| now >= at) || last.is_none() {
                let Some(colony) = colony.upgrade() else { break };
                let started = tokio::time::Instant::now();
                let current = generation.load(Ordering::SeqCst);
                #[cfg(test)]
                scans.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                last = Some(started);
                invalidated = None;
                let mut state = HomeComputeState {
                    value: &value,
                    generation: &generation,
                    wake: &wake,
                    notices: &mut notices,
                    invalidated: &mut invalidated,
                };
                let result = home_compute(&js, domain.as_ref(), &colony, &human, started, &mut state).await;
                match result {
                    HomeCompute::Closed => break 'watch,
                    HomeCompute::Discarded => continue,
                    HomeCompute::Result(Ok((home, next))) => {
                        if next.is_some_and(|at| at <= Utc::now()) {
                            invalidated = Some(tokio::time::Instant::now());
                            continue;
                        }
                        match publish_home(&value, &generation, current, started, &human, *home, next) {
                            Ok((next, retry, true)) => {
                                expiry = next;
                                recovery = retry;
                                failed = 0;
                            }
                            Ok((_, _, false)) => invalidated = Some(tokio::time::Instant::now()),
                            Err(error) => {
                                tracing::error!(%error, %human, "encoding shared Home");
                                value.send_replace(HomeValue::of(Err(format!("{error:?}")), None));
                                break;
                            }
                        }
                    }
                    HomeCompute::Result(Err(error)) => {
                        failed = (failed * 2).clamp(1, 30);
                        tracing::warn!(?error, %human, failed, "retrying shared Home");
                        invalidated = Some(tokio::time::Instant::now() + Duration::from_secs(failed));
                    }
                }
            }
            let next = next_home(expiry, invalidated, recovery, last);
            let timer = home_timer(next);
            tokio::select! {
                _ = value.closed() => break,
                _ = wake.notified() => {
                    invalidated = Some(last.map_or_else(tokio::time::Instant::now, |last| last + Duration::from_secs(1)));
                }
                _ = timer => {
                    expire_home(&mut expiry, &value, &generation, &wake);
                    invalidated = Some(tokio::time::Instant::now());
                }
                notice = notices.next() => match notice {
                    Some(Ok(history)) => {
                        if history {
                            data_notice(&value);
                            wake.notify_one();
                        } else {
                            invalidate(&value, &generation, &wake);
                        }
                        invalidated = Some(last.map_or_else(tokio::time::Instant::now, |last| last + Duration::from_secs(1)));
                    }
                    Some(Err(error)) => {
                        tracing::error!(%error, %human, "Home invalidation source failed");
                        value.send_replace(HomeValue::of(Err(error), None));
                        break;
                    }
                    None => {
                        value.send_replace(HomeValue::of(Err("Home invalidation sources ended".into()), None));
                        break;
                    }
                }
            }
        }
        cleanup_home(&js, cleanup).await;
    });
}

fn next_home(
    expiry: Option<tokio::time::Instant>,
    invalidated: Option<tokio::time::Instant>,
    recovery: bool,
    last: Option<tokio::time::Instant>,
) -> Option<tokio::time::Instant> {
    expiry
        .into_iter()
        .chain(invalidated)
        .chain(recovery.then(|| last.map_or_else(tokio::time::Instant::now, |last| last + Duration::from_secs(1))))
        .min()
}

type HomeNotices = futures::stream::BoxStream<'static, Result<bool, String>>;

pub(crate) fn home_source_notices<T: 'static>(
    name: String,
    source: futures::stream::BoxStream<'static, Result<T, String>>,
) -> futures::stream::BoxStream<'static, Result<T, String>> {
    source.chain(futures::stream::once(async move { Err(format!("Home invalidation source {name} ended")) })).boxed()
}

async fn home_sources(
    js: &jetstream::Context,
    human: &UserId,
) -> anyhow::Result<(Vec<(String, String)>, Vec<HomeNotices>)> {
    let mut cleanup = Vec::new();
    let mut sources = Vec::new();
    for (stream, filters) in [
        (
            STREAM.to_owned(),
            vec![
                subject::inbox_of(human),
                subject::ALL_CHANNELS.to_owned(),
                subject::ALL_NOTES.to_owned(),
                subject::ALL_APPROVALS.to_owned(),
            ],
        ),
        (format!("KV_{THREADS_BUCKET}"), vec![format!("$KV.{THREADS_BUCKET}.>")]),
        (format!("KV_{READ_BUCKET}"), vec![format!("$KV.{READ_BUCKET}.>")]),
        (format!("KV_{HUMANS_BUCKET}"), vec![format!("$KV.{HUMANS_BUCKET}.>")]),
        (format!("KV_{DEVICES_BUCKET}"), vec![format!("$KV.{DEVICES_BUCKET}.>")]),
        (format!("KV_{TASKS_BUCKET}"), vec![format!("$KV.{TASKS_BUCKET}.>")]),
    ] {
        match home_source(js, &stream, filters).await {
            Ok((name, source)) => {
                let history = stream == STREAM
                    || stream == format!("KV_{THREADS_BUCKET}")
                    || stream == format!("KV_{READ_BUCKET}")
                    || stream == format!("KV_{TASKS_BUCKET}");
                let source = home_source_notices(stream.clone(), source).map_ok(move |()| history).boxed();
                cleanup.push((stream, name));
                sources.push(source);
            }
            Err(error)
                if stream == format!("KV_{TASKS_BUCKET}")
                    && error.downcast_ref::<jetstream::context::GetStreamError>().is_some_and(|error| {
                        matches!(error.kind(), jetstream::context::GetStreamErrorKind::JetStream(error)
                            if error.error_code() == jetstream::ErrorCode::STREAM_NOT_FOUND)
                    }) => {}
            Err(error) => {
                cleanup_home(js, cleanup).await;
                return Err(error);
            }
        }
    }
    Ok((cleanup, sources))
}

async fn cleanup_home(js: &jetstream::Context, cleanup: Vec<(String, String)>) {
    for (stream, name) in cleanup {
        match js.get_stream(stream).await {
            Ok(stream) => {
                if let Err(error) = stream.delete_consumer(&name).await {
                    tracing::debug!(%error, "deleting Home invalidation consumer");
                }
            }
            Err(error) => tracing::debug!(%error, "opening Home invalidation stream for cleanup"),
        }
    }
}

async fn home_source(
    js: &jetstream::Context,
    stream: &str,
    filters: Vec<String>,
) -> anyhow::Result<(String, futures::stream::BoxStream<'static, Result<(), String>>)> {
    use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, pull};
    let stream = js.get_stream(stream).await?;
    let head = stream.get_info().await?.state.last_sequence;
    let name = format!("home-{}", Uuid::new_v4());
    let consumer = stream
        .create_consumer(pull::Config {
            name: Some(name.clone()),
            durable_name: None,
            deliver_policy: DeliverPolicy::ByStartSequence { start_sequence: head + 1 },
            ack_policy: AckPolicy::None,
            filter_subjects: filters,
            inactive_threshold: Duration::from_secs(10),
            ..Default::default()
        })
        .await?;
    let messages = match consumer.messages().await {
        Ok(messages) => messages,
        Err(error) => {
            if let Err(cleanup) = stream.delete_consumer(&name).await {
                tracing::debug!(%cleanup, "deleting Home invalidation consumer after failed subscription");
            }
            return Err(error.into());
        }
    };
    let notices = futures::stream::unfold(messages, |mut messages| async move {
        loop {
            match messages.next().await {
                Some(Ok(message)) => {
                    if subject::kv_key(THREADS_BUCKET, &message.subject)
                        .is_some_and(|key| key.starts_with("title.") || key.starts_with("summary."))
                    {
                        continue;
                    }
                    return Some((Ok(()), messages));
                }
                Some(Err(error)) if error.kind() == pull::MessagesErrorKind::MissingHeartbeat => {
                    tracing::debug!(%error, "Home invalidation heartbeat");
                }
                Some(Err(error)) => return Some((Err(error.to_string()), messages)),
                None => return None,
            }
        }
    })
    .boxed();
    Ok((name, notices))
}

pub(super) async fn home_inputs_once(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    colony: &crate::state::Colony,
    human: &UserId,
    head: u64,
    now: DateTime<Utc>,
    source: &mut HomeSource,
) -> ApiResult<(api::Home, u64, Option<DateTime<Utc>>)> {
    let threads = DirectKv::new(js, domain, THREADS_BUCKET).await.map_err(unavailable)?;
    let reads = DirectKv::new(js, domain, READ_BUCKET).await.map_err(unavailable)?;
    let humans = DirectKv::whole(js, domain, HUMANS_BUCKET).await.map_err(unavailable)?;
    let (marker, marker_rev) = reads.lookup_last(human.as_str()).await.map_err(unavailable)?;
    let (reminders, reminders_rev) = threads.lookup_last(&reminders_key(human)).await.map_err(unavailable)?;
    let (marks, marks_rev) = threads.lookup_last(&marks_key(human)).await.map_err(unavailable)?;
    source.reset(marker, reminders, marks)?;
    let mut fingerprint = colony.epoch();
    add(&mut fingerprint, "history", source.history);
    add(&mut fingerprint, "restore", colony.restore_epoch());
    add(&mut fingerprint, "marker", marker_rev);
    add(&mut fingerprint, "reminders", reminders_rev);
    add(&mut fingerprint, "marks", marks_rev);
    home_humans(&humans, source, &mut fingerprint).await?;
    home_done(js, domain, source, &mut fingerprint).await?;
    let mut expiry = home_decisions(js, head, now, source, &mut fingerprint).await?;
    let (basis, evidence, authority_expiry) = authority(js, domain, colony, human, now).await?;
    if let Some(at) = authority_expiry {
        expiry = Some(expiry.map_or(at, |prior: DateTime<Utc>| prior.min(at)));
    }
    for byte in serde_json::to_vec(&evidence).map_err(unavailable)? {
        fingerprint = fingerprint.wrapping_mul(31).wrapping_add(u64::from(byte));
    }
    if let api::AssistantBasis::Included { ant, .. } = &basis {
        let ant = ant.parse::<UserId>().map_err(|_| failure(ErrorCode::Unavailable))?;
        let (value, rev) = threads.lookup_last(&assisted_marks_key(human, &ant)).await.map_err(unavailable)?;
        add(&mut fingerprint, &assisted_marks_key(human, &ant), rev);
        if let Lookup::Value(value) = value {
            let marks: ThreadMarks = serde_json::from_slice(&value).map_err(unavailable)?;
            source.marks = std::mem::take(&mut source.marks).with_assisted(&marks);
        }
        let (value, rev) = threads.lookup_last(&assisted_reminders_key(human, &ant)).await.map_err(unavailable)?;
        add(&mut fingerprint, &assisted_reminders_key(human, &ant), rev);
        if let Lookup::Value(value) = value {
            let reminders: Reminders = serde_json::from_slice(&value).map_err(unavailable)?;
            source.reminders.snoozed =
                std::mem::take(&mut source.reminders.snoozed).with_assisted(&reminders.snoozed, now);
        }
    }
    timed_inputs(&source.reminders, now, &mut fingerprint);
    for at in source
        .reminders
        .remind
        .values()
        .map(|reminder| reminder.due)
        .chain(source.reminders.snoozed.0.values().map(|snooze| snooze.until))
        .filter(|at| *at > now)
    {
        expiry = Some(expiry.map_or(at, |prior: DateTime<Utc>| prior.min(at)));
    }
    let items = home::waiting(source, now);
    let count = if matches!(basis, api::AssistantBasis::Unavailable) { None } else { Some(items.len() as u64) };
    let items: Vec<_> = items.into_iter().map(home_item).collect();
    for byte in serde_json::to_vec(&(&basis, count, &items)).map_err(unavailable)? {
        fingerprint = fingerprint.wrapping_mul(31).wrapping_add(u64::from(byte));
    }
    Ok((
        api::Home {
            colony: colony.key.clone(),
            human: human.to_string(),
            epoch: colony.restore_epoch(),
            revision: 0,
            authorization_epoch: colony.epoch(),
            observed_at: now,
            basis,
            count,
            items,
            evidence,
        },
        fingerprint,
        expiry,
    ))
}

async fn home_decisions(
    js: &jetstream::Context,
    head: u64,
    now: DateTime<Utc>,
    source: &mut HomeSource,
    fingerprint: &mut u64,
) -> ApiResult<Option<DateTime<Utc>>> {
    let mut expiry = None;
    if !source.decisions_read {
        let subjects = source
            .requests
            .values()
            .filter(|request| !request.is_expired(now) && request.cancelled_at.is_none())
            .map(ApprovalRequest::decision_subject)
            .collect();
        for message in reading::lasts_until(js, subjects, head).await.map_err(unavailable)? {
            let decision: ApprovalDecision = serde_json::from_slice(&message.payload).map_err(unavailable)?;
            if source
                .requests
                .get(&decision.request_id)
                .is_some_and(|request| request.ant == decision.ant && request.decision_subject() == message.subject)
            {
                source.decisions.insert(decision.request_id, message.seq);
            }
        }
        source.decisions_read = true;
    }
    for request in source.requests.values() {
        add(fingerprint, &request.id.to_string(), u64::from(request.is_expired(now)));
        add(fingerprint, "expires", u64::try_from(request.expires_at.timestamp()).unwrap_or_default());
        if request.expires_at > now {
            expiry = Some(expiry.map_or(request.expires_at, |at: DateTime<Utc>| at.min(request.expires_at)));
        }
        if let Some(cancelled) = request.cancelled_at {
            add(fingerprint, "cancelled", u64::try_from(cancelled.timestamp()).unwrap_or_default());
        }
        if request.is_expired(now) || request.cancelled_at.is_some() {
            continue;
        }
        add(fingerprint, "decision", source.decisions.get(&request.id).copied().unwrap_or_default());
    }
    Ok(expiry)
}

impl HomeSource {
    pub(super) fn new(human: &UserId) -> Self {
        Self {
            human: human.clone(),
            facts: Facts::default(),
            threads: Vec::new(),
            humans: HashSet::new(),
            history: 0,
            marker: ReadMarker::default(),
            reminders: Reminders::default(),
            marks: ThreadMarks::default(),
            done: HashMap::new(),
            requests: BTreeMap::new(),
            decisions: HashMap::new(),
            decisions_read: false,
        }
    }

    fn reset(&mut self, marker: Lookup, reminders: Lookup, marks: Lookup) -> ApiResult<()> {
        let marker = if let Lookup::Value(bytes) = marker {
            serde_json::from_slice(&bytes).map_err(unavailable)?
        } else {
            ReadMarker::default()
        };
        let reminders = if let Lookup::Value(bytes) = reminders {
            serde_json::from_slice(&bytes).map_err(unavailable)?
        } else {
            Reminders::default()
        };
        let marks = if let Lookup::Value(bytes) = marks {
            serde_json::from_slice(&bytes).map_err(unavailable)?
        } else {
            ThreadMarks::default()
        };
        self.marker = marker;
        self.reminders = reminders;
        self.marks = marks;
        Ok(())
    }
}

fn timed_inputs(reminders: &Reminders, now: DateTime<Utc>, fingerprint: &mut u64) {
    for reminder in reminders.remind.values() {
        if reminder.due > now {
            add(fingerprint, "reminder", u64::try_from(reminder.due.timestamp()).unwrap_or_default());
        }
    }
    for snooze in reminders.snoozed.0.values() {
        if snooze.until > now {
            add(fingerprint, "snooze", u64::try_from(snooze.until.timestamp()).unwrap_or_default());
        }
    }
}

fn home_item(i: home::Item<()>) -> api::HomeItem {
    api::HomeItem {
        why: match i.why {
            home::Why::Approval => api::HomeReason::Approval,
            home::Why::Question => api::HomeReason::Question,
            home::Why::Stuck => api::HomeReason::Stuck,
            home::Why::Task => api::HomeReason::Task,
            home::Why::Message => api::HomeReason::Message,
            home::Why::Mention => api::HomeReason::Mention,
            home::Why::Reminder => api::HomeReason::Reminder,
            home::Why::Finished => api::HomeReason::Finished,
        },
        thread: i.thread.to_string(),
        at: i.at,
        latest: i.latest,
        text: i.text,
        who: i.who.map(|u| u.to_string()),
        seq: i.seq,
        count: i.count as u64,
        also: i
            .also
            .into_iter()
            .map(|(why, n)| {
                (
                    match why {
                        home::Why::Approval => api::HomeReason::Approval,
                        home::Why::Question => api::HomeReason::Question,
                        home::Why::Stuck => api::HomeReason::Stuck,
                        home::Why::Task => api::HomeReason::Task,
                        home::Why::Message => api::HomeReason::Message,
                        home::Why::Mention => api::HomeReason::Mention,
                        home::Why::Reminder => api::HomeReason::Reminder,
                        home::Why::Finished => api::HomeReason::Finished,
                    },
                    n as u64,
                )
            })
            .collect(),
    }
}

async fn authority(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    colony: &crate::state::Colony,
    human: &UserId,
    now: DateTime<Utc>,
) -> ApiResult<(api::AssistantBasis, api::HomeEvidence, Option<DateTime<Utc>>)> {
    let humans = DirectKv::new(js, domain, HUMANS_BUCKET).await.map_err(unavailable)?;
    let devices = DirectKv::new(js, domain, DEVICES_BUCKET).await.map_err(unavailable)?;
    let grant_key = assistant_grant_key(human);
    let grant = lookup(&humans, &grant_key, colony).await?;
    let mut evidence = api::HomeEvidence {
        grant,
        record: api::Lookup::NotQueried,
        key_status: api::KeyStatus::NotQueried,
        authorization_epoch: colony.epoch(),
    };
    let grant = match &evidence.grant {
        api::Lookup::Present { value, .. } => {
            let bytes = data_encoding::BASE64URL_NOPAD.decode(value.as_bytes()).map_err(unavailable)?;
            let Ok(grant) = serde_json::from_slice::<AssistantGrant>(&bytes) else {
                return Ok((api::AssistantBasis::Excluded, evidence, None));
            };
            match grant.verify(&grant_key, &colony.key, now) {
                Ok(g) => g,
                Err(_) => return Ok((api::AssistantBasis::Excluded, evidence, None)),
            }
        }
        api::Lookup::Absent { .. } => return Ok((api::AssistantBasis::Excluded, evidence, None)),
        _ => return Ok((api::AssistantBasis::Unavailable, evidence, None)),
    };
    let Some(ant) = grant.assistant.clone() else {
        return Ok((api::AssistantBasis::Excluded, evidence, None));
    };
    let key = assistant_record_key(&ant);
    evidence.record = lookup(&devices, &key, colony).await?;
    let record = match &evidence.record {
        api::Lookup::Present { value, .. } => {
            let bytes = data_encoding::BASE64URL_NOPAD.decode(value.as_bytes()).map_err(unavailable)?;
            let record: AssistantRecord = serde_json::from_slice(&bytes).map_err(unavailable)?;
            record
        }
        api::Lookup::Absent { .. } => return Ok((api::AssistantBasis::Excluded, evidence, None)),
        _ => return Ok((api::AssistantBasis::Unavailable, evidence, None)),
    };
    let Ok(user) = record.verify(&ant, [colony.key.as_str()], u64::try_from(now.timestamp()).unwrap_or_default())
    else {
        return Ok((api::AssistantBasis::Excluded, evidence, None));
    };
    if !grant.honours(&ant, AssistantOf::from_tags(user.tags.iter().map(String::as_str)).as_ref()) {
        return Ok((api::AssistantBasis::Excluded, evidence, None));
    }
    let expiry = user.expires_at.and_then(|at| i64::try_from(at).ok()).and_then(|at| DateTime::from_timestamp(at, 0));
    let key = revoked_device_key(&user.public_key);
    match devices.lookup_last(&key).await {
        Ok((Lookup::Value(_), revision)) => {
            evidence.key_status = api::KeyStatus::Revoked { key: user.public_key, revision, epoch: colony.epoch() };
            Ok((api::AssistantBasis::Excluded, evidence, None))
        }
        Ok((Lookup::NoValue, revision)) => {
            evidence.key_status =
                api::KeyStatus::Unrevoked { key: user.public_key.clone(), revision, epoch: colony.epoch() };
            Ok((api::AssistantBasis::Included { ant: ant.to_string(), key: user.public_key }, evidence, expiry))
        }
        _ => {
            evidence.key_status = api::KeyStatus::Unavailable { key: user.public_key };
            Ok((api::AssistantBasis::Unavailable, evidence, None))
        }
    }
}

async fn lookup(kv: &DirectKv, key: &str, colony: &crate::state::Colony) -> ApiResult<api::Lookup<String>> {
    #[cfg(test)]
    if colony.home_lookup_failure() {
        return Ok(api::Lookup::Unavailable { key: key.into() });
    }

    let _ = colony;
    Ok(match kv.lookup_last(key).await {
        Ok((Lookup::Value(value), revision)) => {
            api::Lookup::Present { key: key.into(), revision, value: data_encoding::BASE64URL_NOPAD.encode(&value) }
        }
        Ok((Lookup::NoValue, revision)) => api::Lookup::Absent { key: key.into(), revision },
        _ => api::Lookup::Unavailable { key: key.into() },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid_start_bounds_allow_sender_clock_skew() {
        let id = Uuid::new_v7(uuid::Timestamp::from_unix(uuid::NoContext, 1_700_000_000, 0));
        let timestamp = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        assert_eq!(id_start(id), timestamp.checked_sub_signed(ants_client::client::threads::THREAD_START_SLACK));
        assert!(id_start(Uuid::nil()).is_none());
    }

    #[test]
    fn revocation_between_compute_and_publish_cannot_replace_the_cleared_value() {
        let watch = HomeWatch::new();
        let receiver = watch.subscribe();
        let human = "alice".parse().unwrap();
        let mut home: api::Home = serde_json::from_value(serde_json::json!({
            "colony": "colony", "human": "alice", "epoch": 0, "revision": 1, "authorization_epoch": 0,
            "observed_at": Utc::now(), "basis": {"kind": "excluded"}, "count": 0, "items": [],
            "evidence": {"grant": {"kind": "absent", "key": "alice.assistant", "revision": 0},
                "record": {"kind": "not_queried"}, "key_status": {"kind": "not_queried"}, "authorization_epoch": 0}
        }))
        .unwrap();
        let started = tokio::time::Instant::now();
        let current = watch.generation.load(Ordering::SeqCst);
        assert!(publish_home(&watch.value, &watch.generation, current, started, &human, home.clone(), None).unwrap().2);
        assert!(receiver.borrow().current().is_some());
        home.revision = 2;
        watch.wake();
        assert!(receiver.borrow().current().is_none());
        assert!(
            !publish_home(&watch.value, &watch.generation, current, started, &human, home.clone(), None).unwrap().2
        );
        assert!(receiver.borrow().current().is_none());
        let current = watch.generation.load(Ordering::SeqCst);
        assert!(publish_home(&watch.value, &watch.generation, current, started, &human, home, None).unwrap().2);
        assert_eq!(receiver.borrow().current().unwrap().as_ref().unwrap().rev, 2);
    }
}
