//! Human-signed assistant consent and human/admin/assistant spend reports on the service's bus.

use std::collections::{BTreeMap, HashMap};

use ants_daemon::admin::held::try_held_orders;
use ants_daemon::assistant_decisions::{
    InboxDecisions, ant_decisions, chain_of, decisions as stored_decisions, requests,
};
use ants_daemon::limits::caps;
use ants_daemon::records::direct_kv::{DirectKv, Lookup};
use ants_proto::api::{self, ErrorCode, Route};
use ants_proto::{
    Act, AssistantGrant, Confirmations, HUMANS_BUCKET, MACHINES_BUCKET, ORDER_HOLD, PreAllow, SESSIONS_BUCKET, STREAM,
    ThreadId, UserId, UserJwt, Verdict, assistant_grant_key, confirmations_key, parse_daily_spend_key,
    parse_thread_spend_key, pre_allow_key,
};
use anyhow::Result;
use chrono::{DateTime, Days, NaiveDate, Utc};
use hyper::{Response, header::HeaderMap};
use serde::{Serialize, de::DeserializeOwned};

use super::routes::{Routes, colony_account, name, page, parameter, parse, revision, unavailable};
use crate::{ApiResult, Body, failure, json};

pub(crate) async fn handle(
    route: &Route,
    path: &str,
    headers: &HeaderMap,
    body: &[u8],
    routes: Routes<'_>,
) -> ApiResult<Response<Body>> {
    if route.path.starts_with("/v1/colonies/{c}/spend") {
        return spend(path, routes).await;
    }
    let human = name(path)?;
    let account = colony_account(path)?;
    let kv = DirectKv::whole(routes.js, routes.domain, HUMANS_BUCKET).await.map_err(unavailable)?;
    if route.path.ends_with("/held") {
        return held(&routes, &kv, &human, &account).await;
    }
    let key = if route.path.ends_with("/pre-allow") {
        pre_allow_key(&human)
    } else if route.path.ends_with("/confirmations") {
        confirmations_key(&human)
    } else {
        assistant_grant_key(&human)
    };
    if route.method == "GET" {
        return read_record(route, &routes, &kv, &key, &human, &account).await;
    }
    if route.path.ends_with("/pre-allow") {
        let record: PreAllow = parse(body)?;
        if record.human != human || record.assistant == human {
            return Err(failure(ErrorCode::InvalidRequest));
        }
        record.verify(&key, &account, Utc::now()).map_err(consent_error)?;
        if signer_revoked(&record.jwt, routes.colony) {
            return Err(failure(ErrorCode::Refused));
        }
        for rule in &record.rules {
            ants_daemon::permission::check_pre_allow(rule).map_err(|_| failure(ErrorCode::InvalidRequest))?;
        }
        if !standing(&kv, &human, &account).await?.is_some_and(|assistant| assistant == record.assistant) {
            return Err(failure(ErrorCode::Refused));
        }
        return store(
            &kv,
            &key,
            headers,
            &record,
            |before: &PreAllow| before.verify(&key, &account, Utc::now()).ok().map(|_| before.issued_at),
            record.issued_at,
        )
        .await;
    }
    if route.path.ends_with("/confirmations") {
        return confirmations(&routes, &kv, &key, &human, &account, headers, body).await;
    }
    let record: AssistantGrant = parse(body)?;
    if record.human != human || record.assistant.as_ref() == Some(&human) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    record.verify(&key, &account, Utc::now()).map_err(grant_error)?;
    if signer_revoked(&record.jwt, routes.colony) {
        return Err(failure(ErrorCode::Refused));
    }
    if let Some(ant) = &record.assistant {
        let humans = DirectKv::whole(routes.js, routes.domain, HUMANS_BUCKET).await.map_err(unavailable)?;
        if matches!(humans.lookup(ant.as_str()).await.map_err(unavailable)?, Lookup::Value(_)) {
            return Err(failure(ErrorCode::Refused));
        }
    }
    store(
        &kv,
        &key,
        headers,
        &record,
        |before: &AssistantGrant| before.verify(&key, &account, Utc::now()).ok().map(|_| before.issued_at),
        record.issued_at,
    )
    .await
}

async fn read_record(
    route: &Route,
    routes: &Routes<'_>,
    kv: &DirectKv,
    key: &str,
    human: &UserId,
    account: &str,
) -> ApiResult<Response<Body>> {
    let (value, rev) = kv.lookup_last(key).await.map_err(unavailable)?;
    if route.path == "/v1/colonies/{c}/assistants/{human}" {
        return assistant_standing(&value, rev, key, human, routes);
    }
    let value = match value {
        Lookup::Value(value) => value,
        Lookup::NoValue => return Err(failure(ErrorCode::NotFound)),
        Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
    };
    let now = Utc::now();
    if route.path.ends_with("/pre-allow") {
        let record: PreAllow = serde_json::from_slice(&value).map_err(unavailable)?;
        if let Err(error) = record.verify(key, account, now) {
            return stored_refusal(error, rev);
        }
        if signer_revoked(&record.jwt, routes.colony) {
            return stored_refusal("the signing key is revoked", rev);
        }
        return revision(json(record)?, rev);
    }
    if route.path.ends_with("/confirmations") {
        let record: Confirmations = serde_json::from_slice(&value).map_err(unavailable)?;
        if let Err(error) = record.verify(key, account, now) {
            return stored_refusal(error, rev);
        }
        if signer_revoked(&record.jwt, routes.colony) {
            return stored_refusal("the signing key is revoked", rev);
        }
        return revision(json(record)?, rev);
    }
    let record: AssistantGrant = serde_json::from_slice(&value).map_err(unavailable)?;
    if let Err(error) = record.verify(key, account, now) {
        return stored_refusal(error, rev);
    }
    if signer_revoked(&record.jwt, routes.colony) {
        return stored_refusal("the signing key is revoked", rev);
    }
    revision(json(record)?, rev)
}

async fn confirmations(
    routes: &Routes<'_>,
    kv: &DirectKv,
    key: &str,
    human: &UserId,
    account: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> ApiResult<Response<Body>> {
    let record: Confirmations = parse(body)?;
    if record.human != *human {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    record.verify(key, account, Utc::now()).map_err(consent_error)?;
    if signer_revoked(&record.jwt, routes.colony) {
        return Err(failure(ErrorCode::Refused));
    }
    if record.acts.iter().any(|a| a.assistant == *human || a.until <= Utc::now()) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    if !record.acts.is_empty() {
        let before: Option<Confirmations> = record_at(kv, key)
            .await
            .map_err(unavailable)?
            .filter(|before: &Confirmations| before.verify(key, account, Utc::now()).is_ok());
        let new = record.acts.iter().any(|act| !before.as_ref().is_some_and(|before| before.acts.contains(act)));
        let pending = if new { Some(pending(routes, kv, human, account).await?) } else { None };
        for act in &record.acts {
            if before.as_ref().is_some_and(|before| before.acts.contains(act)) {
                continue;
            }
            let assistant = standing(kv, human, account).await?.ok_or_else(|| failure(ErrorCode::Refused))?;
            if act.assistant != assistant {
                return Err(failure(ErrorCode::Refused));
            }
            let pending = pending.as_ref().ok_or_else(|| failure(ErrorCode::Refused))?;
            let order = match &act.act {
                Act::Order { .. } => pending.orders.iter().any(|order| {
                    act.act == Act::Order { machine: order.machine.clone(), ant: order.ant.clone(), id: order.id }
                        && act.until == order.sent_at + ORDER_HOLD
                }),
                Act::Decision { .. } => pending
                    .decisions
                    .iter()
                    .any(|decision| decision.act == act.act && act.until == decision.request.expires_at),
            };
            if !order {
                return Err(failure(ErrorCode::Refused));
            }
        }
    }
    store(
        kv,
        key,
        headers,
        &record,
        |before: &Confirmations| before.verify(key, account, Utc::now()).ok().map(|_| before.issued_at),
        record.issued_at,
    )
    .await
}

fn signer_revoked(jwt: &str, colony: &crate::state::Colony) -> bool {
    UserJwt::verify(jwt).is_ok_and(|jwt| colony.key_revoked(&jwt.sub, jwt.claims["iat"].as_i64()))
}

fn stored_refusal(error: impl std::fmt::Display, rev: u64) -> ApiResult<Response<Body>> {
    let mut problem = failure(ErrorCode::Refused);
    problem.detail = Some(error.to_string());
    revision(crate::problem(problem), rev)
}

fn assistant_standing(
    value: &Lookup,
    rev: u64,
    key: &str,
    human: &UserId,
    routes: &Routes<'_>,
) -> ApiResult<Response<Body>> {
    let mut answer = api::AssistantStanding {
        human: human.clone(),
        assistant: None,
        verified: false,
        signer_revoked: false,
        issued_at: None,
        device: None,
        sealing: None,
        refused: None,
        grant: None,
    };
    if let Lookup::Value(value) = value {
        let record: AssistantGrant = serde_json::from_slice(value).map_err(unavailable)?;
        match record.verify(key, &routes.colony.key, Utc::now()) {
            Ok(grant) => {
                answer.assistant = grant.assistant;
                answer.verified = true;
                answer.signer_revoked = signer_revoked(&record.jwt, routes.colony);
                answer.issued_at = Some(grant.issued_at);
                answer.device = Some(grant.device);
                answer.sealing = grant.sealing;
                answer.grant = Some(record);
            }
            Err(error) => answer.refused = Some(error.to_string()),
        }
    } else if matches!(value, Lookup::NoBucket) {
        return Err(failure(ErrorCode::Unavailable));
    }
    revision(json(answer)?, rev)
}

async fn assistant_live(routes: &Routes<'_>, assistant: &UserId, human: &UserId, account: &str) -> ApiResult<bool> {
    let kv = DirectKv::whole(routes.js, routes.domain, ants_proto::DEVICES_BUCKET).await.map_err(unavailable)?;
    let key = ants_proto::assistant_record_key(assistant);
    let record: ants_proto::AssistantRecord = match kv.lookup(&key).await.map_err(unavailable)? {
        Lookup::Value(value) => serde_json::from_slice(&value).map_err(unavailable)?,
        Lookup::NoValue => return Ok(false),
        Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
    };
    let now = u64::try_from(Utc::now().timestamp()).unwrap_or_default();
    let Ok(user) = record.verify(assistant, [account], now) else {
        return Ok(false);
    };
    if user.assistant_of().as_ref() != Some(human) {
        return Ok(false);
    }
    Ok(matches!(
        kv.lookup(&ants_proto::revoked_device_key(&user.public_key)).await.map_err(unavailable)?,
        Lookup::NoValue
    ))
}

fn grant_error(error: ants_proto::GrantError) -> Box<api::Problem> {
    match error {
        ants_proto::GrantError::BadSignature | ants_proto::GrantError::Signer(_) => failure(ErrorCode::BadSignature),
        _ => failure(ErrorCode::InvalidRequest),
    }
}

fn consent_error(error: ants_proto::ConsentError) -> Box<api::Problem> {
    match error {
        ants_proto::ConsentError::Device(ants_proto::GrantError::BadSignature | ants_proto::GrantError::Signer(_)) => {
            failure(ErrorCode::BadSignature)
        }
        _ => failure(ErrorCode::InvalidRequest),
    }
}

async fn standing(kv: &DirectKv, human: &UserId, account: &str) -> ApiResult<Option<UserId>> {
    let key = assistant_grant_key(human);
    let value = match kv.lookup(&key).await.map_err(unavailable)? {
        Lookup::Value(value) => value,
        Lookup::NoValue => return Ok(None),
        Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
    };
    let Ok(grant) = serde_json::from_slice::<AssistantGrant>(&value) else { return Ok(None) };
    Ok(grant.verify(&key, account, Utc::now()).ok().and_then(|g| g.assistant))
}

async fn store<T: Serialize + DeserializeOwned>(
    kv: &DirectKv,
    key: &str,
    headers: &HeaderMap,
    record: &T,
    issued: impl Fn(&T) -> Option<DateTime<Utc>>,
    at: DateTime<Utc>,
) -> ApiResult<Response<Body>> {
    let expected =
        headers.get("if-match").map(|v| v.to_str().map_err(|_| failure(ErrorCode::InvalidRequest))).transpose()?;
    let expected = expected
        .map(|v| v.trim_matches('"').parse::<u64>().map_err(|_| failure(ErrorCode::InvalidRequest)))
        .transpose()?;
    let (before, rev) = kv.lookup_last(key).await.map_err(unavailable)?;
    if expected.is_some_and(|expected| expected != rev) {
        return Err(failure(ErrorCode::Conflict));
    }
    if let Lookup::Value(before) = before
        && serde_json::from_slice::<T>(&before)
            .ok()
            .and_then(|before| issued(&before))
            .is_some_and(|before| at <= before)
    {
        return Err(failure(ErrorCode::Conflict));
    }
    let value = serde_json::to_vec(record).map_err(unavailable)?;
    let rev = kv
        .update_as_revision(key, value, rev, &crate::idempotency(headers)?.to_string())
        .await
        .map_err(unavailable)?
        .ok_or_else(|| failure(ErrorCode::Conflict))?;
    revision(json(record)?, rev)
}

async fn held(routes: &Routes<'_>, humans: &DirectKv, human: &UserId, account: &str) -> ApiResult<Response<Body>> {
    json(pending(routes, humans, human, account).await?)
}

async fn pending(
    routes: &Routes<'_>,
    humans: &DirectKv,
    human: &UserId,
    account: &str,
) -> ApiResult<api::AssistantHeld> {
    let now = Utc::now();
    let mut answer = api::AssistantHeld::default();
    let machines = DirectKv::whole(routes.js, routes.domain, MACHINES_BUCKET).await.map_err(unavailable)?;
    let entries = machines.lasts("*.held").await.map_err(unavailable)?;
    for message in entries.messages {
        if let Some(value) = message.value {
            answer.orders.extend(
                try_held_orders(&value)
                    .map_err(unavailable)?
                    .into_iter()
                    .filter(|order| order.on_behalf_of.as_ref() == Some(human) && order.sent_at + ORDER_HOLD > now),
            );
        }
    }
    answer.orders.sort_by_key(|order| order.sent_at);
    let Some(assistant) = standing(humans, human, account).await? else {
        answer.orders.clear();
        return Ok(answer);
    };
    answer.orders.retain(|order| order.admin == assistant);
    let confirmations: Option<Confirmations> =
        record_at(humans, &confirmations_key(human)).await.map_err(unavailable)?;
    let pre_allow: Option<PreAllow> = record_at(humans, &pre_allow_key(human)).await.map_err(unavailable)?;
    let confirmations = confirmations.filter(|c| c.verify(&confirmations_key(human), account, now).is_ok());
    let pre_allow = pre_allow.filter(|p| p.verify(&pre_allow_key(human), account, now).is_ok());
    answer.orders.retain(|order| {
        let act = Act::Order { machine: order.machine.clone(), ant: order.ant.clone(), id: order.id };
        let consent = confirmations
            .as_ref()
            .filter(|c| c.issued_at < order.sent_at + ORDER_HOLD)
            .and_then(|c| c.answer(&assistant, &act));
        consent.is_none()
            && !pre_allow.as_ref().is_some_and(|p| {
                p.assistant == assistant
                    && p.rules.iter().any(|r| {
                        ants_proto::pre_allow_rule(r).is_some_and(|(ant, rule)| {
                            ant.as_ref().is_none_or(|ant| ant == &order.ant)
                                && ants_proto::covers_order(rule, &order.op)
                        })
                    })
            })
    });
    answer.decisions = decisions(routes, human, account, &assistant, &confirmations, &pre_allow, now).await?;
    Ok(answer)
}

async fn decisions(
    routes: &Routes<'_>,
    human: &UserId,
    account: &str,
    assistant: &UserId,
    confirmations: &Option<Confirmations>,
    pre_allow: &Option<PreAllow>,
    now: DateTime<Utc>,
) -> ApiResult<Vec<api::AssistantDecision>> {
    let mut found: Vec<api::AssistantDecision> = Vec::new();
    let stream = routes.js.get_stream(STREAM).await.map_err(unavailable)?;
    let mut undecided = Vec::new();
    for (seq, request) in requests(&stream).await.map_err(unavailable)? {
        if !request.is_expired(now)
            && request.cancelled_at.is_none()
            && stored_decisions(&stream, &request).await.map_err(unavailable)?.0.is_none()
        {
            undecided.push((seq, request));
        }
    }
    let mut inboxes: HashMap<UserId, InboxDecisions> = HashMap::new();
    for (seq, request) in &undecided {
        if inboxes.contains_key(&request.ant) {
            continue;
        }
        let chain = chain_of(routes.js, &request.ant).await.map_err(unavailable)?;
        let inbox = ant_decisions(&stream, &request.ant, &chain, seq + 1, None).await.map_err(unavailable)?;
        inboxes.insert(request.ant.clone(), inbox);
    }
    let mut live = None;
    for (_, request) in undecided {
        let Some(inbox) = inboxes.get(&request.ant) else { continue };
        if inbox.chain.get(&request.id).and_then(|decision| decision.on(&request)).is_some() {
            continue;
        }
        let Some(decision) = inbox.held.get(&request.id).and_then(|held| {
            held.iter()
                .find(|held| held.human == *human && held.assistant == *assistant && held.sent_at < request.expires_at)
        }) else {
            continue;
        };
        if live.is_none() {
            live = Some(assistant_live(routes, assistant, human, account).await?);
        }
        if live == Some(false) {
            continue;
        }
        let act = decision.act(&request);
        let consent =
            confirmations.as_ref().filter(|c| c.issued_at < request.expires_at).and_then(|c| c.answer(assistant, &act));
        if consent.is_some()
            || (decision.verdict != Verdict::AllowAlways
                && pre_allow.as_ref().is_some_and(|p| {
                    p.assistant == *assistant
                        && p.rules_for(&request.ant).any(|rule| ants_daemon::permission::covers(rule, &request.tool))
                }))
        {
            continue;
        }
        let decision = api::AssistantDecision { assistant: assistant.clone(), act, request, sent_at: decision.sent_at };
        found.push(decision);
    }
    Ok(found)
}

async fn record_at<T: DeserializeOwned>(kv: &DirectKv, key: &str) -> Result<Option<T>> {
    match kv.lookup(key).await? {
        Lookup::Value(value) => Ok(serde_json::from_slice(&value).ok()),
        Lookup::NoValue => Ok(None),
        Lookup::NoBucket => anyhow::bail!("missing {key}"),
    }
}

async fn spend(path: &str, routes: Routes<'_>) -> ApiResult<Response<Body>> {
    let days = crate::query(path, "days");
    let thread = crate::query(path, "thread");
    if days.len() > 1 || thread.len() > 1 || (!days.is_empty() && !thread.is_empty()) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let ant = if path.split('?').next().unwrap_or(path).split('/').count() > 5 {
        Some(parameter(path, 5)?.parse::<UserId>().map_err(|_| failure(ErrorCode::InvalidRequest))?)
    } else {
        None
    };
    let kv = DirectKv::whole(routes.js, routes.domain, SESSIONS_BUCKET).await.map_err(unavailable)?;
    if let Some(thread) = thread.first() {
        let selector = crate::decode(thread);
        let selector = selector.parse::<ThreadId>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
        let thread = if selector.as_str() == "last" {
            last_thread(&routes).await?
        } else if uuid::Uuid::try_parse(selector.as_str())
            .is_ok_and(|id| id.hyphenated().to_string() == selector.as_str())
        {
            selector
        } else {
            let keys =
                kv.keys(&format!("{}.*.spend", ant.as_ref().map_or("*", UserId::as_str))).await.map_err(unavailable)?;
            let mut found = keys
                .iter()
                .filter_map(|key| parse_thread_spend_key(key))
                .map(|(_, thread)| thread)
                .filter(|thread| thread.as_str().starts_with(selector.as_str()))
                .collect::<Vec<_>>();
            found.sort();
            found.dedup();
            if found.contains(&selector) {
                selector
            } else {
                match found.as_slice() {
                    [thread] => thread.clone(),
                    [] => return Err(failure(ErrorCode::NotFound)),
                    _ => return Err(failure(ErrorCode::InvalidRequest)),
                }
            }
        };
        return page(path, thread_reports(&kv, ant.as_ref(), &thread).await.map_err(unavailable)?);
    }
    let count = days
        .first()
        .map(|v| v.parse::<u32>().map_err(|_| failure(ErrorCode::InvalidRequest)))
        .transpose()?
        .unwrap_or(7);
    if !(1..=366).contains(&count) {
        return Err(failure(ErrorCode::InvalidRequest));
    }
    let today = Utc::now().date_naive();
    let days = window(today, count);
    let mut found: BTreeMap<UserId, BTreeMap<String, caps::Spent>> = BTreeMap::new();
    if let Some(ant) = &ant {
        found.insert(ant.clone(), BTreeMap::new());
    }
    for key in kv.keys(&format!("{}.day.*", ant.as_ref().map_or("*", UserId::as_str))).await.map_err(unavailable)? {
        let Some((ant, day)) = parse_daily_spend_key(&key).filter(|(_, day)| days.contains(day)) else {
            continue;
        };
        if let Some(spent) = caps::day_spent(&kv, &ant, &day).await.map_err(unavailable)? {
            found.entry(ant).or_default().insert(day, spent);
        }
    }
    let mut reports = Vec::new();
    for (name, spent) in found {
        let days = days
            .iter()
            .map(|day| api::SpendDay { day: day.clone(), spent: spent_of(spent.get(day).copied().unwrap_or_default()) })
            .collect::<Vec<_>>();
        let total = days.iter().fold(api::Spent::default(), |mut total, day| {
            total.tokens += day.spent.tokens;
            total.cost += day.spent.cost;
            total
        });
        let mut threads = Vec::new();
        if ant.is_some() {
            for key in kv.keys(&format!("{name}.*.spend")).await.map_err(unavailable)? {
                let Some((ant, thread)) = parse_thread_spend_key(&key) else {
                    continue;
                };
                if let Some(spent) = caps::thread_spent(&kv, &ant, &thread).await.map_err(unavailable)?
                    && (spent.tokens > 0 || spent.cost > 0.0)
                {
                    threads.push(api::SpendThread { thread, spent: spent_of(spent) });
                }
            }
            threads.sort_by(|a, b| b.spent.cost.total_cmp(&a.spent.cost).then(b.spent.tokens.cmp(&a.spent.tokens)));
        }
        reports.push(api::SpendReport { ant: name, days, total, threads: ant.as_ref().map(|_| threads) });
    }
    page(path, reports)
}

async fn thread_reports(kv: &DirectKv, ant: Option<&UserId>, thread: &ThreadId) -> Result<Vec<api::ThreadSpendReport>> {
    let mut reports = Vec::new();
    for key in kv.keys(&format!("{}.{thread}.spend", ant.map_or("*", UserId::as_str))).await? {
        let Some((ant, thread)) = parse_thread_spend_key(&key) else { continue };
        if let Some((spent, total)) = caps::thread_spent_and_total(kv, &ant, &thread).await? {
            reports.push(api::ThreadSpendReport { ant, thread, spent: spent_of(spent), total: spent_of(total) });
        }
    }
    reports.sort_by(|a, b| a.ant.cmp(&b.ant));
    Ok(reports)
}

async fn last_thread(routes: &Routes<'_>) -> ApiResult<ThreadId> {
    ants_operator::last_thread(routes.js, &routes.principal.user.id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| failure(ErrorCode::NotFound))
}

fn spent_of(spent: caps::Spent) -> api::Spent {
    api::Spent { tokens: spent.tokens, cost: spent.cost }
}

fn window(today: NaiveDate, days: u32) -> Vec<String> {
    (0..days)
        .map_while(|n| today.checked_sub_days(Days::new(n.into())))
        .map(|day| day.format("%Y-%m-%d").to_string())
        .collect()
}
