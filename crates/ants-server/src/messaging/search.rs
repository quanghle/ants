//! Filtered message search and thread listing over the service's stored history.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::ControlFlow;
use std::time::SystemTime;

use ants_client::{
    entry::{Entry, Kind},
    parser::Parser,
};
use ants_daemon::{records::direct_kv::DirectKv, stream::reading};
use ants_proto::{api, *};
use async_nats::jetstream::{self, consumer::DeliverPolicy};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use hyper::Response;
use serde::{Deserialize, Serialize};

use super::{MessagingRequest, can_read, unavailable};
use crate::{ApiResult, Body, decode, failure, json, query};

fn parameters(path: &str, allowed: &[&str]) -> ApiResult<()> {
    if let Some((_, params)) = path.split_once('?') {
        for part in params.split('&') {
            let key = decode(part.split('=').next().unwrap_or_default());
            if !allowed.contains(&key.as_str()) {
                return Err(failure(api::ErrorCode::InvalidRequest));
            }
        }
    }
    Ok(())
}

fn one(path: &str, key: &str) -> ApiResult<Option<String>> {
    let values = query(path, key);
    if values.len() > 1 {
        return Err(failure(api::ErrorCode::InvalidRequest));
    }
    Ok(values.first().map(|value| decode(value)))
}

fn user(path: &str, key: &str) -> ApiResult<Option<UserId>> {
    one(path, key)?.map(|value| value.parse().map_err(|_| failure(api::ErrorCode::InvalidRequest))).transpose()
}

// The outer option distinguishes an absent parameter from an explicit unbounded `0`.
fn time(path: &str, key: &str, now: DateTime<Utc>) -> ApiResult<Option<Option<DateTime<Utc>>>> {
    let Some(value) = one(path, key)? else { return Ok(None) };
    if let Ok(duration) = ants_proto::duration::parse(&value) {
        return Ok(Some(if duration.is_zero() {
            None
        } else {
            Some(
                now.checked_sub_signed(
                    chrono::Duration::from_std(duration).map_err(|_| failure(api::ErrorCode::InvalidRequest))?,
                )
                .ok_or_else(|| failure(api::ErrorCode::InvalidRequest))?,
            )
        }));
    }
    if let Ok(at) = DateTime::parse_from_rfc3339(&value) {
        return Ok(Some(Some(at.with_timezone(&Utc))));
    }
    for format in ["%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M"] {
        if let Ok(at) = NaiveDateTime::parse_from_str(&value, format) {
            return Ok(Some(Some(at.and_utc())));
        }
    }
    if let Ok(at) = NaiveDate::parse_from_str(&value, "%Y-%m-%d") {
        return at
            .and_hms_opt(0, 0, 0)
            .map(|at| Some(Some(at.and_utc())))
            .ok_or_else(|| failure(api::ErrorCode::InvalidRequest));
    }
    Err(failure(api::ErrorCode::InvalidRequest))
}

fn kinds(path: &str) -> ApiResult<BTreeSet<Kind>> {
    let mut kinds = BTreeSet::new();
    for value in query(path, "type") {
        for value in decode(value).split(',') {
            kinds.insert(value.parse().map_err(|_| failure(api::ErrorCode::InvalidRequest))?);
        }
    }
    Ok(kinds)
}

fn bool(path: &str, key: &str) -> ApiResult<bool> {
    match one(path, key)?.as_deref() {
        None => Ok(false),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        _ => Err(failure(api::ErrorCode::InvalidRequest)),
    }
}

fn limit(path: &str) -> ApiResult<usize> {
    match one(path, "limit")?.as_deref() {
        None => Ok(50),
        Some(value) => value
            .parse()
            .ok()
            .filter(|limit| (1..=1000).contains(limit))
            .ok_or_else(|| failure(api::ErrorCode::InvalidRequest)),
    }
}

fn cursor<T: serde::de::DeserializeOwned>(path: &str) -> ApiResult<Option<T>> {
    one(path, "cursor")?
        .map(|value| {
            data_encoding::BASE64URL_NOPAD
                .decode(value.as_bytes())
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                .ok_or_else(|| failure(api::ErrorCode::InvalidCursor))
        })
        .transpose()
}

fn encode<T: Serialize>(cursor: &T) -> ApiResult<String> {
    Ok(data_encoding::BASE64URL_NOPAD.encode(&serde_json::to_vec(cursor).map_err(unavailable)?))
}

#[derive(Serialize, Deserialize)]
struct SearchCursor {
    seq: u64,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
}

#[derive(Serialize, Deserialize)]
struct ThreadCursor {
    pinned: bool,
    last_at: DateTime<Utc>,
    thread_id: ThreadId,
    since: Option<DateTime<Utc>>,
}

fn window(
    explicit: Option<Option<DateTime<Utc>>>,
    default: Option<DateTime<Utc>>,
    cursor: Option<Option<DateTime<Utc>>>,
) -> ApiResult<Option<DateTime<Utc>>> {
    if let Some(since) = cursor.or(explicit) {
        return Ok(since);
    }
    default
        .map(|now| {
            now.checked_sub_signed(chrono::Duration::hours(24))
                .ok_or_else(|| failure(api::ErrorCode::InvalidRequest))
                .and_then(|since| {
                    bound(since, api::ErrorCode::InvalidRequest)?;
                    Ok(since)
                })
        })
        .transpose()
}

fn bound(at: DateTime<Utc>, error: api::ErrorCode) -> ApiResult<()> {
    // The exclusive end also rejects a leap second that normalizes into year 10000.
    if (-62_167_219_200_000..253_402_300_800_000).contains(&at.timestamp_millis()) {
        Ok(())
    } else {
        Err(failure(error))
    }
}

fn bounds(since: Option<DateTime<Utc>>, until: Option<DateTime<Utc>>, error: api::ErrorCode) -> ApiResult<()> {
    if let Some(until) = until {
        bound(until, error)?;
    }
    if let Some(since) = since {
        bound(since, error)?;
    }
    Ok(())
}

struct Search {
    from: Option<UserId>,
    to: Option<UserId>,
    channel: Option<ChannelId>,
    kinds: BTreeSet<Kind>,
    grep: Option<String>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
    limit: usize,
    cursor: Option<SearchCursor>,
}

impl Search {
    fn new(path: &str) -> ApiResult<Self> {
        parameters(path, &["from", "to", "channel", "type", "grep", "since", "until", "limit", "cursor"])?;
        let now = Utc::now();
        let since = time(path, "since", now)?;
        let until = time(path, "until", now)?;
        bounds(since.flatten(), until.flatten(), api::ErrorCode::InvalidRequest)?;
        let cursor: Option<SearchCursor> = cursor(path)?;
        if cursor.as_ref().is_some_and(|cursor| cursor.seq == 0) {
            return Err(failure(api::ErrorCode::InvalidCursor));
        }
        if let Some(cursor) = &cursor {
            bounds(cursor.since, cursor.until, api::ErrorCode::InvalidCursor)?;
        }
        let until = cursor.as_ref().map_or(until.flatten(), |cursor| cursor.until);
        let since = window(since, Some(until.unwrap_or(now)), cursor.as_ref().map(|cursor| cursor.since))?;
        if since.zip(until).is_some_and(|(since, until)| since >= until) {
            return Err(failure(api::ErrorCode::InvalidRequest));
        }
        Ok(Self {
            from: user(path, "from")?,
            to: user(path, "to")?,
            channel: one(path, "channel")?
                .map(|value| value.parse().map_err(|_| failure(api::ErrorCode::InvalidRequest)))
                .transpose()?,
            kinds: kinds(path)?,
            grep: one(path, "grep")?,
            since,
            until,
            limit: limit(path)?,
            cursor,
        })
    }

    fn filters(&self) -> Vec<String> {
        let kinds = if self.kinds.is_empty() { Kind::MESSAGES.into_iter().collect() } else { self.kinds.clone() };
        let mut filters = Vec::new();
        let mut add = |filter: String| {
            if !filters.contains(&filter) {
                filters.push(filter);
            }
        };
        if kinds.iter().any(|k| matches!(k, Kind::Message | Kind::Escalation | Kind::Mention | Kind::Decision)) {
            add(subject::inboxes(self.to.as_ref(), self.from.as_ref()));
            add(subject::webhook_inboxes(self.to.as_ref(), self.from.as_ref()));
        }
        if kinds.contains(&Kind::Post) && self.to.is_none() {
            add(subject::chans(self.channel.as_ref(), self.from.as_ref()));
            add(subject::webhook_chans(self.channel.as_ref(), self.from.as_ref()));
        }
        if kinds.contains(&Kind::Note) && self.to.is_none() && self.channel.is_none() {
            add(subject::notes_by(self.from.as_ref()));
        }
        if kinds.contains(&Kind::Approval) && self.to.is_none() && self.channel.is_none() {
            add(subject::approvals_of(self.from.as_ref()));
        }
        if kinds.contains(&Kind::Decision) && self.from.is_none() {
            add(subject::approvals_of(self.to.as_ref()));
            add(subject::approval_decisions_of(self.to.as_ref()));
        }
        if kinds.contains(&Kind::Dead) && self.channel.is_none() {
            add(subject::dead_of(self.to.as_ref()));
        }
        filters
    }

    fn keeps(&self, entry: &Entry) -> bool {
        (self.kinds.is_empty() || self.kinds.contains(&entry.kind))
            && self.from.as_ref().is_none_or(|from| entry.from.as_ref() == Some(from))
            && self.to.as_ref().is_none_or(|to| entry.to.as_ref() == Some(to))
            && self.channel.as_ref().is_none_or(|channel| entry.channel.as_ref() == Some(channel))
            && self.since.is_none_or(|since| entry.stored_at >= since)
            && self.until.is_none_or(|until| entry.stored_at < until)
            && self.grep.as_deref().is_none_or(|grep| entry.matchable() && matched(&entry.text, grep).is_some())
            && !entry.forged
    }
}

fn matched<'a>(text: &'a str, grep: &str) -> Option<&'a str> {
    let grep = grep.to_lowercase();
    text.lines().find(|line| line.to_lowercase().contains(&grep))
}

struct Row {
    at: DateTime<Utc>,
    subject: String,
    payload: Vec<u8>,
}

async fn rows(
    js: &jetstream::Context,
    filters: Vec<String>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
) -> ApiResult<BTreeMap<u64, Row>> {
    let head = reading::last_sequence(js, "", reading::Reading::Gets, STREAM).await.map_err(unavailable)?;
    let mut rows = BTreeMap::new();
    let start = since
        .map_or(DeliverPolicy::All, |since| DeliverPolicy::ByStartTime { start_time: SystemTime::from(since).into() });
    for filter in filters {
        reading::read_back_until(js, &filter, start, head, |seq, stored, subject, payload| {
            let at = DateTime::<Utc>::from(stored);
            if since.is_some_and(|since| at < since) || until.is_some_and(|until| at >= until) {
                return ControlFlow::Continue(());
            }
            rows.entry(seq).or_insert_with(|| Row { at, subject: subject.to_owned(), payload: payload.to_vec() });
            ControlFlow::Continue(())
        })
        .await
        .map_err(unavailable)?;
    }
    Ok(rows)
}

fn entries(rows: BTreeMap<u64, Row>, principal: &crate::listener_auth::Principal) -> Vec<(Entry, serde_json::Value)> {
    let mut parser = Parser::default();
    rows.into_iter()
        .filter_map(|(seq, row)| {
            if !can_read(principal, &row.subject) {
                return None;
            }
            let (_, value) = super::stored_message(&row.payload, &row.subject)?;
            let entry = parser.entry(seq, row.at, &row.subject, &row.payload)?;
            (!entry.forged).then_some((entry, value))
        })
        .collect()
}

pub(super) async fn messages(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    let search = Search::new(r.path)?;
    let rows = rows(r.js, search.filters(), search.since, search.until).await?;
    let mut found = Vec::new();
    for (entry, mut value) in entries(rows, r.principal) {
        if search.cursor.as_ref().is_some_and(|cursor| entry.seq >= cursor.seq) || !search.keeps(&entry) {
            continue;
        }
        if let Some(object) = value.as_object_mut() {
            object.insert("seq".to_owned(), entry.seq.into());
        }
        found.push((entry.seq, value));
    }
    let more = found.len() > search.limit;
    if more {
        found.drain(..found.len() - search.limit);
    }
    let next = if more {
        found
            .first()
            .map(|(seq, _)| encode(&SearchCursor { seq: *seq, since: search.since, until: search.until }))
            .transpose()?
    } else {
        None
    };
    json(api::Page { items: found.into_iter().map(|(_, value)| value).collect::<Vec<_>>(), next_cursor: next })
}

pub(super) async fn threads(r: &MessagingRequest<'_>) -> ApiResult<Response<Body>> {
    parameters(r.path, &["ant", "owner", "grep", "escalated", "pinned", "archived", "since", "limit", "cursor"])?;
    let ant = user(r.path, "ant")?;
    let owner = user(r.path, "owner")?;
    let grep = one(r.path, "grep")?;
    let (escalated, pinned, archived) =
        (bool(r.path, "escalated")?, bool(r.path, "pinned")?, bool(r.path, "archived")?);
    if pinned && archived {
        return Err(failure(api::ErrorCode::InvalidRequest));
    }
    let humans = escalation_humans(r, escalated).await?;
    let now = Utc::now();
    let since = time(r.path, "since", now)?;
    bounds(since.flatten(), None, api::ErrorCode::InvalidRequest)?;
    let cursor: Option<ThreadCursor> = cursor(r.path)?;
    if let Some(cursor) = &cursor {
        bounds(cursor.since, None, api::ErrorCode::InvalidCursor)?;
    }
    let since = window(since, (!pinned && !archived).then_some(now), cursor.as_ref().map(|cursor| cursor.since))?;
    let filters =
        [subject::ALL_INBOXES, subject::ALL_NOTES, subject::ALL_CHANNELS, subject::ALL_APPROVALS, subject::DEAD_ALL]
            .map(str::to_owned)
            .to_vec();
    let rows = rows(r.js, filters, since, None).await?;
    let threads = collect_threads(r, entries(rows, r.principal), grep.as_deref(), escalated, &humans).await?;
    let human = if matches!(r.principal.role, api::Role::Human | api::Role::Admin | api::Role::Web) {
        Some(&r.principal.user.id)
    } else {
        r.principal.assistant_of.as_ref()
    };
    let kv = DirectKv::new(r.js, r.domain, THREADS_BUCKET).await.map_err(unavailable)?;
    let marks = marks(r, &kv, human).await?;
    let mut items = Vec::new();
    for (thread, (mut item, catch_up, open, last_reopening, last_seq)) in threads {
        if catch_up
            || ant.as_ref().is_some_and(|ant| !item.users.contains(ant))
            || owner.as_ref().is_some_and(|owner| item.owner.as_ref() != Some(owner))
            || (grep.is_some() && item.matched.is_none())
            || (escalated && open.is_none())
        {
            continue;
        }
        item.escalated = open;
        item.users.sort();
        item.channels.sort();
        match marks.mark_at(&thread, LogSeq::of_stream(last_seq), item.last_at, None) {
            Some(Mark::Pinned) => item.pinned = true,
            Some(Mark::Archived { new_activity }) => (item.archived, item.new_activity) = (true, new_activity),
            _ => {}
        }
        if (pinned && !item.pinned)
            || (!archived && item.archived && !item.new_activity)
            || (archived && !item.archived)
        {
            continue;
        }
        if let Some(title) = super::state_value::<ThreadTitle>(&kv, &title_key(&thread)).await?
            && title.thread_id == thread
        {
            item.title = Some(title);
        }
        if let Some(done) = super::state_value::<ThreadDone>(&kv, &done_key(&thread)).await?
            && done.thread_id == thread
            && done.holds(LogSeq::of_stream(last_reopening))
        {
            item.done = Some(done);
        }
        items.push(item);
    }
    items.sort_by(|a, b| (a.pinned, a.last_at, &a.thread_id).cmp(&(b.pinned, b.last_at, &b.thread_id)));
    items.reverse();
    thread_page(r.path, items, cursor.as_ref(), since)
}

async fn marks(r: &MessagingRequest<'_>, kv: &DirectKv, human: Option<&UserId>) -> ApiResult<ThreadMarks> {
    let Some(human) = human else { return Ok(ThreadMarks::default()) };
    let marks = super::state_value::<ThreadMarks>(kv, &marks_key(human)).await?.unwrap_or_default();
    let colony = r.colony.ok_or_else(|| failure(api::ErrorCode::Unavailable))?;
    let (basis, _, _) = super::authority(r.js, r.domain, colony, human, Utc::now()).await?;
    match basis {
        api::AssistantBasis::Included { ant, .. } => {
            let ant = ant.parse().map_err(|_| failure(api::ErrorCode::Unavailable))?;
            let assisted = super::state_value::<ThreadMarks>(kv, &assisted_marks_key(human, &ant)).await?;
            Ok(if let Some(assisted) = assisted { marks.with_assisted(&assisted) } else { marks })
        }
        api::AssistantBasis::Excluded => Ok(marks),
        api::AssistantBasis::Unavailable => Err(failure(api::ErrorCode::Unavailable)),
    }
}

async fn escalation_humans(r: &MessagingRequest<'_>, escalated: bool) -> ApiResult<HashSet<UserId>> {
    let mut humans = HashSet::new();
    if matches!(r.principal.role, api::Role::Human | api::Role::Admin | api::Role::Web) {
        humans.insert(r.principal.user.id.clone());
    }
    if escalated {
        let kv = DirectKv::whole(r.js, r.domain, HUMANS_BUCKET).await.map_err(unavailable)?;
        for message in kv.lasts("*").await.map_err(unavailable)?.messages {
            if message.key.parse::<UserId>().is_err() {
                continue;
            }
            if let Some(bytes) = message.value {
                let entry: HumanEntry = serde_json::from_slice(&bytes).map_err(unavailable)?;
                if entry.check_key(&message.key).is_ok() {
                    humans.insert(entry.human);
                }
            }
        }
    }
    Ok(humans)
}

type Threads = BTreeMap<ThreadId, (api::ThreadListItem, bool, Option<String>, u64, u64)>;

async fn collect_threads(
    r: &MessagingRequest<'_>,
    rows: Vec<(Entry, serde_json::Value)>,
    grep: Option<&str>,
    escalated: bool,
    humans: &HashSet<UserId>,
) -> ApiResult<Threads> {
    let mut threads = Threads::new();
    for (entry, value) in rows {
        let (item, catch_up, open, last_reopening, last_seq) =
            threads.entry(entry.thread_id.clone()).or_insert_with(|| {
                (
                    api::ThreadListItem {
                        thread_id: entry.thread_id.clone(),
                        owner: None,
                        users: Vec::new(),
                        channels: Vec::new(),
                        first_at: entry.stored_at,
                        last_at: entry.stored_at,
                        messages: 0,
                        opening: entry.text.lines().next().unwrap_or_default().to_owned(),
                        matched: None,
                        escalated: None,
                        title: None,
                        suggestion: None,
                        sealed: false,
                        pinned: false,
                        archived: false,
                        new_activity: false,
                        done: None,
                    },
                    false,
                    None,
                    0,
                    0,
                )
            });
        *catch_up |= entry.summary.is_some();
        if !item.sealed
            && entry.sealed.is_some()
            && let Ok(envelope) = serde_json::from_value::<Envelope>(value)
        {
            item.sealed = super::metadata::sealed_parties(r, &envelope).await?.is_some();
        }
        item.messages += 1;
        *last_seq = (*last_seq).max(entry.seq);
        item.first_at = item.first_at.min(entry.stored_at);
        item.last_at = item.last_at.max(entry.stored_at);
        if item.owner.is_none() {
            item.owner.clone_from(&entry.owner);
        }
        if item.suggestion.is_none()
            && let (Some(ant), Some(text)) = (&entry.from, &entry.suggested_title)
        {
            item.suggestion = Some(api::ThreadTitleSuggestion { ant: ant.clone(), text: text.clone() });
        }
        for user in entry.users() {
            if !item.users.contains(user) {
                item.users.push(user.clone());
            }
        }
        if let Some(channel) = &entry.channel
            && !item.channels.contains(channel)
        {
            item.channels.push(channel.clone());
        }
        if let Some(grep) = grep
            && item.matched.is_none()
            && entry.matchable()
        {
            item.matched = matched(&entry.text, grep)
                .map(|line| format!("{}: {}", entry.from.as_ref().map_or("(a human)", UserId::as_str), line.trim()));
        }
        if entry.kind.reopens() {
            *last_reopening = (*last_reopening).max(entry.seq);
        }
        if escalated
            && entry.kind == Kind::Escalation
            && entry.to.as_ref().is_some_and(|to| humans.contains(to))
            && entry.reason.is_some_and(|reason| reason != EscalationReason::Approval)
        {
            if open.is_none() {
                *open = Some(entry.note.clone().unwrap_or_default());
            }
        } else if escalated
            && matches!(entry.kind, Kind::Message | Kind::Post)
            && entry.from.as_ref().is_some_and(|from| humans.contains(from))
        {
            open.take();
        }
    }
    Ok(threads)
}

fn thread_page(
    path: &str,
    items: Vec<api::ThreadListItem>,
    cursor: Option<&ThreadCursor>,
    since: Option<DateTime<Utc>>,
) -> ApiResult<Response<Body>> {
    let limit = limit(path)?;
    let items = items
        .into_iter()
        .filter(|item| {
            cursor.is_none_or(|cursor| {
                (item.pinned, item.last_at, &item.thread_id) < (cursor.pinned, cursor.last_at, &cursor.thread_id)
            })
        })
        .collect::<Vec<_>>();
    let next = if items.len() > limit {
        let last = &items[limit - 1];
        Some(encode(&ThreadCursor {
            pinned: last.pinned,
            last_at: last.last_at,
            thread_id: last.thread_id.clone(),
            since,
        })?)
    } else {
        None
    };
    json(api::Page { items: items.into_iter().take(limit).collect(), next_cursor: next })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Datelike;

    #[test]
    fn explicit_until_anchors_the_default_window_and_the_cursor_keeps_it() {
        let search = Search::new("/v1/colonies/A/messages/search?until=2000-01-02T00:00:00Z").unwrap();
        assert_eq!(search.until.unwrap().to_rfc3339(), "2000-01-02T00:00:00+00:00");
        assert_eq!(search.since.unwrap().to_rfc3339(), "2000-01-01T00:00:00+00:00");
        let cursor = encode(&SearchCursor { seq: 1, since: search.since, until: search.until }).unwrap();
        let continued = Search::new(&format!("/v1/colonies/A/messages/search?cursor={cursor}")).unwrap();
        assert_eq!(continued.since, search.since);
        assert_eq!(continued.until, search.until);
        let continued =
            Search::new(&format!("/v1/colonies/A/messages/search?since=2h&until=1h&cursor={cursor}")).unwrap();
        assert_eq!(continued.since, search.since);
        assert_eq!(continued.until, search.until);
        assert_eq!(window(time("?since=0", "since", Utc::now()).unwrap(), Some(Utc::now()), None).unwrap(), None);
        assert_eq!(
            window(time("?since=2h", "since", Utc::now()).unwrap(), Some(Utc::now()), Some(None)).unwrap(),
            None
        );
        let cursor = encode(&SearchCursor { seq: 1, since: None, until: None }).unwrap();
        let continued =
            Search::new(&format!("/v1/colonies/A/messages/search?since=2h&until=1h&cursor={cursor}")).unwrap();
        assert_eq!(continued.since, None);
        assert_eq!(continued.until, None);
    }

    #[test]
    fn window_dates_are_bounded_before_default_arithmetic_and_cursor_use() {
        let at = time("?since=-10000-01-01", "since", Utc::now()).unwrap().flatten().unwrap();
        assert_eq!(at.year(), -10000);
        assert!(bounds(Some(at), None, api::ErrorCode::InvalidCursor).is_err());
        let encoded = encode(&SearchCursor { seq: 1, since: Some(at), until: None }).unwrap();
        let decoded = cursor::<SearchCursor>(&format!("?cursor={encoded}")).unwrap().unwrap();
        assert_eq!(decoded.since, Some(at));
        let at = time("?until=0000-01-01", "until", Utc::now()).unwrap().flatten().unwrap();
        assert!(bounds(None, Some(at), api::ErrorCode::InvalidRequest).is_ok());
        assert!(window(None, Some(at), None).is_err());
        assert_eq!(window(Some(None), Some(at), None).unwrap(), None);
    }

    #[test]
    fn leap_seconds_are_bounded_by_their_instant() {
        for value in ["9999-12-31T23:59:60Z", "9999-12-31T23:59:60"] {
            let at = time(&format!("?since={value}"), "since", Utc::now()).unwrap().flatten().unwrap();
            assert!(bound(at, api::ErrorCode::InvalidRequest).is_err(), "{value}");
        }
        for value in ["0000-01-01T00:00:00Z", "2016-12-31T23:59:60Z", "9999-12-31T23:59:59.999999999Z"] {
            let at = time(&format!("?since={value}"), "since", Utc::now()).unwrap().flatten().unwrap();
            assert!(bound(at, api::ErrorCode::InvalidRequest).is_ok(), "{value}");
        }
    }

    #[test]
    fn timestamp_ranges_and_malformed_cursor_encodings_keep_distinct_errors() {
        for value in ["-0001-01-01", "+10000-01-01", "4400000d"] {
            let path = format!("?since={value}");
            assert_eq!(Search::new(&path).err().unwrap().code, api::ErrorCode::InvalidRequest);
        }
        for value in ["0000-01-01", "9999-12-31"] {
            let path = format!("?since={value}");
            let at = time(&path, "since", Utc::now()).unwrap().flatten().unwrap();
            assert!(bound(at, api::ErrorCode::InvalidCursor).is_ok());
        }
        assert_eq!(cursor::<ThreadCursor>("?cursor=bad").err().unwrap().code, api::ErrorCode::InvalidCursor);
        assert_eq!(cursor::<ThreadCursor>("?cursor=e30").err().unwrap().code, api::ErrorCode::InvalidCursor);
        let at = time("?since=-0001-01-01", "since", Utc::now()).unwrap().flatten().unwrap();
        assert_eq!(bound(at, api::ErrorCode::InvalidCursor).err().unwrap().code, api::ErrorCode::InvalidCursor);
    }
}
