//! Shared thread titles and summaries, channel directory and a human's notification preferences.

use ants_daemon::records::direct_kv::{DirectKv, Lookup};
use ants_proto::{api, *};
use chrono::Utc;
use hyper::{Response, StatusCode, header};
use serde::de::DeserializeOwned;

use super::{MessageMode, MessageRange, MessagingRequest, find_message, unavailable};
use crate::{ApiResult, Body, decode, failure, json};

fn part(path: &str, index: usize) -> ApiResult<String> {
    path.split('?')
        .next()
        .and_then(|path| path.split('/').nth(index))
        .map(decode)
        .ok_or_else(|| failure(api::ErrorCode::InvalidRequest))
}

fn thread_id(r: &MessagingRequest<'_>) -> ApiResult<ThreadId> {
    part(r.path, 5)?.parse().map_err(|_| failure(api::ErrorCode::InvalidRequest))
}

fn revision(r: &MessagingRequest<'_>) -> ApiResult<Option<u64>> {
    r.headers
        .get(header::IF_MATCH)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.strip_prefix('"').and_then(|value| value.strip_suffix('"')).or(Some(value)))
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| failure(api::ErrorCode::InvalidRequest))
        })
        .transpose()
}

fn etag(mut response: Response<Body>, rev: u64) -> ApiResult<Response<Body>> {
    response.headers_mut().insert(header::ETAG, format!("\"{rev}\"").parse().map_err(unavailable)?);
    Ok(response)
}

fn check_revision(expected: Option<u64>, rev: u64) -> ApiResult<()> {
    if expected.is_some_and(|expected| expected != rev) {
        return Err(failure(api::ErrorCode::Conflict));
    }
    Ok(())
}

async fn read<T: DeserializeOwned>(kv: &DirectKv, key: &str) -> ApiResult<(Option<T>, u64)> {
    let (value, rev) = kv.lookup_last(key).await.map_err(unavailable)?;
    match value {
        Lookup::Value(bytes) => Ok((Some(serde_json::from_slice(&bytes).map_err(unavailable)?), rev)),
        Lookup::NoValue => Ok((None, rev)),
        Lookup::NoBucket => Err(failure(api::ErrorCode::Unavailable)),
    }
}

fn writable(principal: &crate::listener_auth::Principal) -> bool {
    matches!(principal.role, api::Role::Human | api::Role::Admin | api::Role::AssistantOf | api::Role::Server)
}

fn summary_reader(principal: &crate::listener_auth::Principal) -> bool {
    matches!(
        principal.role,
        api::Role::Human | api::Role::Admin | api::Role::Web | api::Role::AssistantOf | api::Role::Server
    )
}

pub(super) async fn thread(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let thread = thread_id(r)?;
    let kv = DirectKv::new(r.js, r.domain, THREADS_BUCKET).await.map_err(unavailable)?;
    let (title, _) = read::<ThreadTitle>(&kv, &title_key(&thread)).await?;
    let (summary, _) =
        if summary_reader(r.principal) { read::<ThreadSummary>(&kv, &summary_key(&thread)).await? } else { (None, 0) };
    json(api::ThreadMetadata {
        title: title.filter(|title| title.thread_id == thread),
        summary: summary.filter(|summary| summary.thread_id == thread),
        thread_id: thread,
    })
}

pub(super) async fn thread_value(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let thread = thread_id(r)?;
    let title = r.route.path.ends_with("/title");
    if !title && !summary_reader(r.principal) {
        return Err(failure(api::ErrorCode::Forbidden));
    }
    if r.route.method != "GET" && !writable(r.principal) {
        return Err(failure(api::ErrorCode::Forbidden));
    }
    let key = if title { title_key(&thread) } else { summary_key(&thread) };
    let kv = DirectKv::new(r.js, r.domain, THREADS_BUCKET).await.map_err(unavailable)?;
    let (current, rev) = read::<serde_json::Value>(&kv, &key).await?;
    let current =
        current.filter(|value| value.get("thread_id").and_then(serde_json::Value::as_str) == Some(thread.as_str()));
    if r.route.method == "GET" {
        return etag(json(current.ok_or_else(|| failure(api::ErrorCode::NotFound))?)?, rev);
    }
    let expected = revision(r)?;
    check_revision(expected, rev)?;
    if r.route.method == "DELETE" {
        if current.is_some() && !kv.delete_expecting(&key, rev, None).await.map_err(unavailable)? {
            return Err(failure(api::ErrorCode::Conflict));
        }
        return Ok(crate::empty(StatusCode::NO_CONTENT));
    }
    let value: serde_json::Value =
        serde_json::from_slice(r.body).map_err(|_| failure(api::ErrorCode::InvalidRequest))?;
    if title {
        let title: ThreadTitle = serde_json::from_value(value).map_err(|_| failure(api::ErrorCode::InvalidRequest))?;
        let (parties, suggested) = title_context(r, &thread, &title).await?;
        let suggestion = title.by != r.principal.user.id
            && matches!(r.principal.role, api::Role::Human | api::Role::Admin)
            && title.on_behalf_of.is_none()
            && title.sealed.is_none()
            && ((rev == 0 && suggested)
                || current.as_ref().is_some_and(|value| {
                    serde_json::from_value::<ThreadTitle>(value.clone()).ok().as_ref() == Some(&title)
                }));
        if title.thread_id != thread
            || (title.by != r.principal.user.id && !suggestion)
            || title.on_behalf_of.as_ref().is_some_and(|human| r.principal.assistant_of.as_ref() != Some(human))
            || (r.principal.role == api::Role::AssistantOf
                && title.on_behalf_of.as_ref() != r.principal.assistant_of.as_ref())
        {
            return Err(failure(api::ErrorCode::NotYours));
        }
        if title.sealed.is_some() {
            if !title.title.is_empty()
                || title.sealed.as_ref().is_some_and(|sealed| sealed.keys.is_empty() || sealed.body.is_empty())
            {
                return Err(failure(api::ErrorCode::InvalidRequest));
            }
        } else if ThreadTitle::new(thread.clone(), &title.title, title.by.clone()).is_err() {
            return Err(failure(api::ErrorCode::InvalidRequest));
        }
        if let Some((from, to)) = parties
            && (title.sealed.is_none() || ![&from, &to].contains(&title.on_behalf_of.as_ref().unwrap_or(&title.by)))
        {
            return Err(failure(api::ErrorCode::NotYours));
        }
        if current.as_ref() == Some(&serde_json::to_value(&title).map_err(unavailable)?) {
            return etag(json(title)?, rev);
        }
        let new = super::update(&kv, &key, &serde_json::to_vec(&title).map_err(unavailable)?, rev)
            .await?
            .ok_or_else(|| failure(api::ErrorCode::Conflict))?;
        etag(json(title)?, new)
    } else {
        let summary: ThreadSummary =
            serde_json::from_value(value).map_err(|_| failure(api::ErrorCode::InvalidRequest))?;
        if summary.thread_id != thread
            || (r.principal.role == api::Role::AssistantOf && r.principal.assistant_of.as_ref() != Some(&summary.asker))
        {
            return Err(failure(api::ErrorCode::NotYours));
        }
        if current.as_ref() == Some(&serde_json::to_value(&summary).map_err(unavailable)?) {
            return etag(json(summary)?, rev);
        }
        let new = super::update(&kv, &key, &serde_json::to_vec(&summary).map_err(unavailable)?, rev)
            .await?
            .ok_or_else(|| failure(api::ErrorCode::Conflict))?;
        etag(json(summary)?, new)
    }
}

async fn title_context(
    r: &MessagingRequest<'_>,
    thread: &ThreadId,
    title: &ThreadTitle,
) -> ApiResult<(Option<(UserId, UserId)>, bool)> {
    let messages =
        find_message(r.js, r.principal, None, Some(thread), MessageRange::default(), usize::MAX, MessageMode::Messages)
            .await?;
    let mut parties = None;
    let mut suggested = false;
    for (_, value) in messages {
        let Ok(envelope) = serde_json::from_value::<Envelope>(value) else { continue };
        if envelope.sealed.is_some() {
            if parties.is_none() {
                parties = sealed_parties(r, &envelope).await?;
            }
        } else if envelope.from == title.by && envelope.title.as_ref() == Some(&title.title) {
            suggested = true;
        }
    }
    Ok((parties, suggested))
}

pub(super) async fn sealed_parties(
    r: &MessagingRequest<'_>,
    envelope: &Envelope,
) -> ApiResult<Option<(UserId, UserId)>> {
    if envelope.sealed.is_none() || envelope.webhook || !human(r.js, r.domain, &envelope.to).await? {
        return Ok(None);
    }
    if human(r.js, r.domain, &envelope.from).await? {
        return Ok(Some((envelope.from.clone(), envelope.to.clone())));
    }
    if let Some(claim) = &envelope.on_behalf_of
        && human(r.js, r.domain, claim).await?
        && honoured_assistant(r, &envelope.from, claim).await?
    {
        return Ok(Some((claim.clone(), envelope.to.clone())));
    }
    Ok(None)
}

pub(super) async fn human(
    js: &async_nats::jetstream::Context,
    domain: Option<&JsDomain>,
    user: &UserId,
) -> ApiResult<bool> {
    let kv = DirectKv::new(js, domain, HUMANS_BUCKET).await.map_err(unavailable)?;
    match kv.lookup(user.as_str()).await.map_err(unavailable)? {
        Lookup::Value(value) => {
            let entry: HumanEntry = serde_json::from_slice(&value).map_err(unavailable)?;
            Ok(entry.check_key(user.as_str()).is_ok())
        }
        Lookup::NoValue | Lookup::NoBucket => Ok(false),
    }
}

async fn honoured_assistant(r: &MessagingRequest<'_>, assistant: &UserId, human: &UserId) -> ApiResult<bool> {
    let Some(colony) = r.colony else { return Ok(false) };
    let (basis, _, _) = super::authority(r.js, r.domain, colony, human, Utc::now()).await?;
    Ok(matches!(basis, api::AssistantBasis::Included { ant, .. } if ant == assistant.as_str()))
}

pub(super) async fn channels(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let kv = DirectKv::whole(r.js, r.domain, CHANNELS_BUCKET).await.map_err(unavailable)?;
    if r.route.path.ends_with("/{name}") {
        let channel: ChannelId = part(r.path, 5)?.parse().map_err(|_| failure(api::ErrorCode::InvalidRequest))?;
        let (value, rev) = kv.lookup_last(channel.as_str()).await.map_err(unavailable)?;
        let entry = match value {
            Lookup::Value(value) => match serde_json::from_slice::<ChannelEntry>(&value) {
                Ok(entry) if entry.channel == channel => entry,
                Ok(_) => {
                    tracing::warn!(%channel, "skipping a channel naming another key");
                    return Err(failure(api::ErrorCode::NotFound));
                }
                Err(error) => {
                    tracing::warn!(%channel, %error, "skipping a malformed channel");
                    return Err(failure(api::ErrorCode::NotFound));
                }
            },
            Lookup::NoValue => return Err(failure(api::ErrorCode::NotFound)),
            Lookup::NoBucket => return Err(failure(api::ErrorCode::Unavailable)),
        };
        return etag(json(entry)?, rev);
    }
    let mut entries = Vec::new();
    for message in kv.lasts("*").await.map_err(unavailable)?.messages {
        if let Some(value) = message.value {
            match serde_json::from_slice::<ChannelEntry>(&value) {
                Ok(entry) if entry.channel.as_str() == message.key => entries.push(entry),
                Ok(_) => tracing::warn!(key = %message.key, "skipping a channel naming another key"),
                Err(error) => tracing::warn!(key = %message.key, %error, "skipping a malformed channel"),
            }
        }
    }
    entries.sort_by(|a, b| a.channel.cmp(&b.channel));
    crate::routes::page(r.path, entries)
}

pub(super) async fn notifications(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let human: UserId = part(r.path, 5)?.parse().map_err(|_| failure(api::ErrorCode::InvalidRequest))?;
    if r.principal.role != api::Role::Server && r.principal.user.id != human {
        return Err(failure(api::ErrorCode::NotYours));
    }
    if r.route.method == "GET" {
        let kv = DirectKv::new(r.js, r.domain, NOTIFY_BUCKET).await.map_err(unavailable)?;
        let (value, rev) = read::<NotifyPrefs>(&kv, human.as_str()).await?;
        return etag(json(value.unwrap_or_default())?, rev);
    }
    if !matches!(r.principal.role, api::Role::Human | api::Role::Admin | api::Role::Server) {
        return Err(failure(api::ErrorCode::Forbidden));
    }
    let mut prefs: NotifyPrefs = serde_json::from_slice(r.body).map_err(|_| failure(api::ErrorCode::InvalidRequest))?;
    prefs.prune(Utc::now());
    let kv = DirectKv::new(r.js, r.domain, NOTIFY_BUCKET).await.map_err(unavailable)?;
    let (value, rev) = read::<NotifyPrefs>(&kv, human.as_str()).await?;
    check_revision(revision(r)?, rev)?;
    if value.as_ref() == Some(&prefs) {
        return etag(json(prefs)?, rev);
    }
    let new = super::update(&kv, human.as_str(), &serde_json::to_vec(&prefs).map_err(unavailable)?, rev)
        .await?
        .ok_or_else(|| failure(api::ErrorCode::Conflict))?;
    etag(json(prefs)?, new)
}
