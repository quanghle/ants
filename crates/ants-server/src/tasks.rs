//! Task, board, queue and milestone HTTP routes and their scoped event snapshots.

use std::collections::BTreeMap;

use ants_daemon::records::direct_kv::Lookup;
use ants_daemon::tasks::keeper::Keeper;
use ants_proto::api::{Entity, EntityKind, ErrorCode, Page, Scope};
use ants_proto::{
    Board, BoardPause, BoardPrefix, BoardWrite, ChannelId, HumanEntry, ListMilestonesQuery, MilestoneId,
    ShowMilestoneQuery, TaskId, TaskReadOp, TaskReadOutcome, TaskReadReply, TaskReadRequest, TaskReadRoute, TaskReply,
    TaskRequest, TeamDirectory, UserId,
};
use anyhow::Context as _;
use chrono::Utc;
use hyper::header::{HeaderMap, HeaderValue};
use hyper::{Response, header};

use crate::listener_auth::Principal;
use crate::state::Colony;
use crate::{ApiResult, Body, Service, failure, json, query};

const LIMIT: usize = 100;
const MAX_LIMIT: usize = 500;
const BOARD_ATTEMPTS: usize = 10;

pub(crate) fn is_route(route: &ants_proto::api::Route) -> bool {
    matches!(
        route.path,
        "/v1/colonies/{c}/tasks/requests"
            | "/v1/colonies/{c}/tasks/{id}"
            | "/v1/colonies/{c}/tasks/{id}/history"
            | "/v1/colonies/{c}/boards"
            | "/v1/colonies/{c}/boards/{b}"
            | "/v1/colonies/{c}/boards/{b}/pause"
            | "/v1/colonies/{c}/boards/{b}/resume"
            | "/v1/colonies/{c}/boards/{b}/tasks"
            | "/v1/colonies/{c}/boards/{b}/questions"
            | "/v1/colonies/{c}/queue/{holder}"
            | "/v1/colonies/{c}/tasks/{id}/why"
            | "/v1/colonies/{c}/review-blockers"
            | "/v1/colonies/{c}/milestones"
            | "/v1/colonies/{c}/milestones/{id}"
            | "/v1/colonies/{c}/milestones/removal-preview"
    )
}

pub(crate) fn keeper_route(route: &ants_proto::api::Route) -> bool {
    is_route(route) && !board_write(route)
}

fn board_write(route: &ants_proto::api::Route) -> bool {
    matches!(
        (route.method, route.path),
        ("POST", "/v1/colonies/{c}/boards")
            | ("PUT", "/v1/colonies/{c}/boards/{b}")
            | ("POST", "/v1/colonies/{c}/boards/{b}/pause" | "/v1/colonies/{c}/boards/{b}/resume")
    )
}

pub(crate) fn is_scope(scope: &Scope) -> bool {
    scope.as_str() == "boards"
        || scope.as_str() == "milestones"
        || scope
            .as_str()
            .split_once(':')
            .is_some_and(|(kind, _)| matches!(kind, "board" | "task" | "queue" | "milestone"))
}

pub(crate) fn validate_scope(scope: &Scope) -> ApiResult<()> {
    match scope.as_str().split_once(':') {
        Some(("board", id)) => {
            id.parse::<BoardPrefix>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
        }
        Some(("task", id)) => {
            id.parse::<TaskId>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
        }
        Some(("queue", id)) => {
            id.parse::<UserId>().map_err(|_| failure(ErrorCode::InvalidRequest))?;
        }
        Some(("milestone", id)) => {
            milestone_id(id)?;
        }
        _ => {}
    }
    Ok(())
}

fn keeper(service: &Service) -> ApiResult<&Keeper> {
    service.state.keeper.get().map(AsRef::as_ref).ok_or_else(|| failure(ErrorCode::Unavailable))
}

fn parts(path: &str) -> Vec<&str> {
    path.split('?').next().unwrap_or_default().split('/').skip(4).collect()
}

fn unavailable(error: impl Into<anyhow::Error>) -> Box<ants_proto::api::Problem> {
    let error = error.into();
    tracing::warn!(error = format!("{error:#}"), "reading or changing the service task stores");
    failure(ErrorCode::Unavailable)
}

fn invalid() -> Box<ants_proto::api::Problem> {
    failure(ErrorCode::InvalidRequest)
}

fn not_found() -> Box<ants_proto::api::Problem> {
    failure(ErrorCode::NotFound)
}

fn task_id(value: &str) -> ApiResult<TaskId> {
    value.parse().map_err(|_| invalid())
}

fn board_id(value: &str) -> ApiResult<BoardPrefix> {
    value.parse().map_err(|_| invalid())
}

fn milestone_id(value: &str) -> ApiResult<MilestoneId> {
    value.parse().map_err(|_| invalid())
}

fn number(path: &str, name: &str) -> ApiResult<Option<u32>> {
    match query(path, name).first() {
        Some(value) => value.parse().map(Some).map_err(|_| invalid()),
        None => Ok(None),
    }
}

fn limit(path: &str) -> ApiResult<usize> {
    match number(path, "limit")? {
        Some(value) if value > 0 && value <= u32::try_from(MAX_LIMIT).expect("small constant") => {
            Ok(usize::try_from(value).expect("bounded limit"))
        }
        Some(_) => Err(invalid()),
        None => Ok(LIMIT),
    }
}

fn parameter<'a>(path: &'a str, name: &str) -> Option<&'a str> {
    query(path, name).first().copied()
}

fn etag(mut response: Response<Body>, revision: u64) -> ApiResult<Response<Body>> {
    let value = HeaderValue::from_str(&format!("\"{revision}\"")).map_err(|_| failure(ErrorCode::Unavailable))?;
    response.headers_mut().insert(header::ETAG, value);
    Ok(response)
}

fn page<T: serde::Serialize>(
    service: &Service,
    principal: &Principal,
    colony: &Colony,
    scope: &str,
    path: &str,
    items: Vec<T>,
) -> ApiResult<Response<Body>> {
    json(page_value(service, principal, colony, scope, path, items)?)
}

fn page_value<T>(
    service: &Service,
    principal: &Principal,
    colony: &Colony,
    scope: &str,
    path: &str,
    mut items: Vec<T>,
) -> ApiResult<Page<T>> {
    let limit = limit(path)?;
    let start = match parameter(path, "cursor") {
        None => 0,
        Some(token) => {
            let cursor = service
                .state
                .cursor
                .decode_colony(&crate::decode(token), "ants-server", &colony.key, &principal.cursor())
                .map_err(|_| failure(ErrorCode::InvalidCursor))?;
            let position = cursor.scopes.get(scope).ok_or_else(|| failure(ErrorCode::InvalidCursor))?;
            if position.source.kind != "js" || position.source.incarnation != format!("page:{scope}") {
                return Err(failure(ErrorCode::InvalidCursor));
            }
            usize::try_from(position.pos).map_err(|_| failure(ErrorCode::InvalidCursor))?
        }
    };
    if start > items.len() {
        return Err(failure(ErrorCode::InvalidCursor));
    }
    let next = start.checked_add(limit).filter(|next| *next < items.len());
    let next_cursor = next
        .map(|next| {
            let mut scopes = BTreeMap::new();
            scopes.insert(
                scope.to_owned(),
                ants_proto::api::Position {
                    pos: u64::try_from(next).expect("bounded page"),
                    source: ants_proto::api::CursorSource { kind: "js".into(), incarnation: format!("page:{scope}") },
                },
            );
            let cursor = ants_proto::api::Cursor {
                v: 1,
                epoch: 0,
                colony: colony.key.clone(),
                scopes,
                server: "ants-server".into(),
                principal: principal.cursor(),
            };
            service.state.cursor.colony(&cursor).map_err(|_| failure(ErrorCode::Unavailable))
        })
        .transpose()?;
    items = items.into_iter().skip(start).take(limit).collect();
    Ok(Page { items, next_cursor })
}

fn read_request(principal: &Principal, op: TaskReadOp) -> TaskReadRequest {
    let requested_at = Utc::now();
    TaskReadRequest {
        id: uuid::Uuid::now_v7(),
        by: principal.user.id.clone(),
        route: match principal.role {
            ants_proto::api::Role::Web => TaskReadRoute::Web,
            ants_proto::api::Role::Human | ants_proto::api::Role::Admin => TaskReadRoute::Person,
            _ => TaskReadRoute::Ant,
        },
        op,
        requested_at,
        expires_at: requested_at + chrono::Duration::seconds(60),
    }
}

async fn read(keeper: &Keeper, request: &TaskReadRequest) -> ApiResult<TaskReadReply> {
    let outcome = keeper.answer_read(request).await.map_err(unavailable)?.ok_or_else(|| failure(ErrorCode::Expired))?;
    Ok(TaskReadReply { request_id: request.id, by: request.by.clone(), route: request.route, outcome })
}

fn denial(outcome: &TaskReadOutcome) -> Option<Box<ants_proto::api::Problem>> {
    match outcome {
        TaskReadOutcome::Denied(ants_proto::TaskReadDenial::NotFound { .. }) => Some(not_found()),
        TaskReadOutcome::Denied(ants_proto::TaskReadDenial::Invalid { .. }) => Some(invalid()),
        _ => None,
    }
}

async fn history(
    service: &Service,
    keeper: &Keeper,
    path: &str,
    principal: &Principal,
    colony: &Colony,
    id: &str,
) -> ApiResult<Response<Body>> {
    let id = task_id(id)?;
    let stored = keeper.stores().task(&id).await.map_err(unavailable)?.ok_or_else(not_found)?;
    let scope = format!("task:{id}");
    let page = page_value(service, principal, colony, &scope, path, stored.events)?;
    json(ants_proto::api::TaskHistoryPage {
        task: stored.task,
        last: stored.last,
        events: page.items.clone(),
        items: page.items.into_iter().map(Into::into).collect(),
        next_cursor: page.next_cursor,
    })
}

pub(crate) async fn route(
    service: &Service,
    route: &ants_proto::api::Route,
    path: &str,
    headers: &HeaderMap,
    body: &[u8],
    principal: &Principal,
    colony: &Colony,
) -> ApiResult<Response<Body>> {
    let keeper = keeper(service)?;
    let stores = keeper.stores();
    let parts = parts(path);
    if board_write(route) {
        return board_route(service, route, path, headers, body, principal, &parts).await;
    }
    match (route.method, route.path) {
        ("POST", "/v1/colonies/{c}/tasks/requests") => {
            let request: TaskRequest = serde_json::from_slice(body).map_err(|_| invalid())?;
            if request.id != crate::idempotency(headers)?
                || request.by != principal.user.id
                || request.human
                    != matches!(
                        principal.role,
                        ants_proto::api::Role::Human | ants_proto::api::Role::Admin | ants_proto::api::Role::Web
                    )
                || request.webhook
            {
                return Err(invalid());
            }
            let outcome = keeper.answer(&request).await.map_err(unavailable)?;
            json(TaskReply { request_id: request.id, by: request.by, outcome })
        }
        ("GET", "/v1/colonies/{c}/tasks/{id}") => {
            let id = task_id(parts[1])?;
            if matches!(stores.tasks.lookup(&id.key()).await.map_err(unavailable)?, Lookup::NoValue | Lookup::NoBucket)
            {
                return Err(not_found());
            }
            let stored = stores.task(&id).await.map_err(unavailable)?.ok_or_else(not_found)?;
            etag(json(stored.task)?, stored.last)
        }
        ("GET", "/v1/colonies/{c}/tasks/{id}/history") => {
            history(service, keeper, path, principal, colony, parts[1]).await
        }
        ("GET", "/v1/colonies/{c}/boards") => {
            let mut boards = stores.boards().await.map_err(unavailable)?;
            boards.sort_by(|a, b| a.prefix.cmp(&b.prefix));
            page(service, principal, colony, "boards", path, boards)
        }
        ("GET", "/v1/colonies/{c}/boards/{b}") => {
            let board = board_id(parts[1])?;
            let (value, rev) = stores.boards.lookup_last(board.as_str()).await.map_err(unavailable)?;
            let Lookup::Value(value) = value else { return Err(not_found()) };
            let board =
                serde_json::from_slice::<ants_proto::Board>(&value).map_err(|_| failure(ErrorCode::Unavailable))?;
            etag(json(board)?, rev)
        }
        ("GET", "/v1/colonies/{c}/boards/{b}/tasks") => {
            board_tasks(service, principal, colony, stores, path, parts[1]).await
        }
        ("GET", "/v1/colonies/{c}/boards/{b}/questions") => {
            board_questions(service, principal, colony, stores, path, parts[1]).await
        }
        ("GET", "/v1/colonies/{c}/queue/{holder}") => {
            let holder: UserId = parts[1].parse().map_err(|_| invalid())?;
            let due = stores.due(&holder).await.map_err(unavailable)?;
            page(service, principal, colony, &format!("queue:{holder}"), path, due)
        }
        ("GET", "/v1/colonies/{c}/tasks/{id}/why") => {
            let request = read_request(principal, TaskReadOp::TaskWhy { task: task_id(parts[1])? });
            let reply = read(keeper, &request).await?;
            if let TaskReadOutcome::TaskWhy(value) = &reply.outcome {
                let revision = value.log_seq;
                return etag(json(reply)?, revision);
            }
            json(reply)
        }
        ("GET", "/v1/colonies/{c}/review-blockers") => {
            let op = TaskReadOp::ReviewBlockers {
                board: parameter(path, "board").map(|value| board_id(&crate::decode(value))).transpose()?,
                task: parameter(path, "task").map(|value| task_id(&crate::decode(value))).transpose()?,
            };
            json(read(keeper, &read_request(principal, op)).await?)
        }
        ("GET", "/v1/colonies/{c}/milestones")
        | ("GET", "/v1/colonies/{c}/milestones/{id}")
        | ("POST", "/v1/colonies/{c}/milestones/removal-preview") => {
            milestone_route(keeper, route, path, headers, body, principal, &parts).await
        }
        _ => Err(not_found()),
    }
}

async fn board_questions(
    service: &Service,
    principal: &Principal,
    colony: &Colony,
    stores: &ants_daemon::tasks::Stores,
    path: &str,
    board: &str,
) -> ApiResult<Response<Body>> {
    let board = board_id(board)?;
    let (value, _) = stores.boards.lookup_last(board.as_str()).await.map_err(unavailable)?;
    if matches!(value, Lookup::NoBucket) {
        return Err(failure(ErrorCode::Unavailable));
    }
    if matches!(value, Lookup::NoValue) {
        return Err(not_found());
    }
    if let Lookup::Value(value) = value {
        let stored = serde_json::from_slice::<ants_proto::Board>(&value).map_err(unavailable)?;
        stored.check(board.as_str()).map_err(unavailable)?;
    }
    let tasks = stores.board_tasks(&board).await.map_err(unavailable)?;
    if tasks
        .unreadable
        .iter()
        .any(|refusal| !matches!(refusal, ants_proto::TaskRefusal::Unreadable { why, .. } if why == "deleted"))
    {
        return Err(unavailable(anyhow::anyhow!("unreadable board task records: {:?}", tasks.unreadable)));
    }
    let (js, domain) = {
        let bus = service.state.bus.as_ref().ok_or_else(|| failure(ErrorCode::Unavailable))?;
        (bus.connect().await.map_err(unavailable)?, bus.js_domain.as_ref())
    };
    let items = crate::messaging::board_questions(js, domain, colony, principal, &tasks.tasks).await?;
    page(service, principal, colony, &format!("board:{board}-questions"), path, items)
}

async fn board_tasks(
    service: &Service,
    principal: &Principal,
    colony: &Colony,
    stores: &ants_daemon::tasks::Stores,
    path: &str,
    board: &str,
) -> ApiResult<Response<Body>> {
    let board = board_id(board)?;
    if stores.board(&board).await.map_err(unavailable)?.is_none() {
        return Err(not_found());
    }
    let tasks = stores.board_tasks(&board).await.map_err(unavailable)?;
    if tasks
        .unreadable
        .iter()
        .any(|refusal| !matches!(refusal, ants_proto::TaskRefusal::Unreadable { why, .. } if why == "deleted"))
    {
        return Err(failure(ErrorCode::Unavailable));
    }
    let mut tasks = tasks.tasks;
    tasks.sort_by(|a, b| a.task.id.cmp(&b.task.id));
    page(
        service,
        principal,
        colony,
        &format!("board:{board}"),
        path,
        tasks.into_iter().map(|stored| stored.task).collect(),
    )
}

fn revision(headers: &HeaderMap) -> ApiResult<Option<u64>> {
    headers
        .get(header::IF_MATCH)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| {
                    if value.starts_with('"') && value.ends_with('"') && value.len() >= 2 {
                        value.get(1..value.len() - 1)
                    } else {
                        Some(value)
                    }
                })
                .filter(|value| !value.is_empty() && value.bytes().all(|c| c.is_ascii_digit()))
                .and_then(|value| value.parse().ok())
                .ok_or_else(invalid)
        })
        .transpose()
}

fn refusal(detail: impl Into<String>) -> Box<ants_proto::api::Problem> {
    let mut problem = failure(ErrorCode::Refused);
    problem.detail = Some(detail.into());
    problem
}

async fn board_current(
    stores: &ants_daemon::tasks::Stores,
    board: &BoardPrefix,
) -> ApiResult<(Option<Board>, u64, Option<String>)> {
    let (value, rev, id) = stores.boards.lookup_last_with_id(board.as_str()).await.map_err(unavailable)?;
    match value {
        Lookup::NoBucket => Err(failure(ErrorCode::Unavailable)),
        Lookup::NoValue => Ok((None, rev, id)),
        Lookup::Value(value) => {
            let stored: Board = serde_json::from_slice(&value).map_err(unavailable)?;
            if stored.prefix != *board {
                return Err(unavailable(anyhow::anyhow!("board names another prefix")));
            }
            Ok((Some(stored), rev, id))
        }
    }
}

async fn directory(stores: &ants_daemon::tasks::Stores) -> ApiResult<TeamDirectory> {
    let (value, _) = stores.teams.lookup_last(ants_proto::TEAM_DIRECTORY_KEY).await.map_err(unavailable)?;
    match value {
        Lookup::NoBucket => Err(failure(ErrorCode::Unavailable)),
        Lookup::NoValue => Ok(TeamDirectory::default()),
        Lookup::Value(value) => TeamDirectory::read(&value)
            .map_err(|error| unavailable(anyhow::anyhow!("reading the board's team directory: {error}"))),
    }
}

async fn human(stores: &ants_daemon::tasks::Stores, user: &UserId) -> ApiResult<bool> {
    let value = stores.humans.lookup(user.as_str()).await.map_err(unavailable)?;
    match value {
        Lookup::NoBucket => Err(failure(ErrorCode::Unavailable)),
        Lookup::NoValue => Ok(false),
        Lookup::Value(value) => {
            let entry: HumanEntry = serde_json::from_slice(&value).map_err(unavailable)?;
            if let Err(error) = entry.check_key(user.as_str()) {
                tracing::warn!(%user, %error, "skipping a human entry naming another human");
                return Ok(false);
            }
            Ok(true)
        }
    }
}

async fn channel(service: &Service, channel: &ChannelId) -> ApiResult<Option<ants_proto::ChannelEntry>> {
    let js = service.state.js.get().ok_or_else(|| failure(ErrorCode::Unavailable))?;
    let domain = service.state.bus.as_ref().and_then(|bus| bus.js_domain.as_ref());
    let kv = ants_daemon::records::direct_kv::DirectKv::whole(js, domain, ants_proto::CHANNELS_BUCKET)
        .await
        .map_err(unavailable)?;
    let value = kv.lookup(channel.as_str()).await.map_err(unavailable)?;
    match value {
        Lookup::NoBucket => Err(failure(ErrorCode::Unavailable)),
        Lookup::NoValue => Ok(None),
        Lookup::Value(value) => {
            let entry: ants_proto::ChannelEntry = serde_json::from_slice(&value).map_err(unavailable)?;
            if let Err(error) = entry.check_key(channel.as_str()) {
                tracing::warn!(%channel, %error, "skipping a channel naming another key");
                return Ok(None);
            }
            Ok(Some(entry))
        }
    }
}

async fn check_board(stores: &ants_daemon::tasks::Stores, service: &Service, board: &Board) -> ApiResult<()> {
    board.check(board.prefix.as_str()).map_err(|error| {
        let mut problem = invalid();
        problem.detail = Some(error.to_string());
        problem
    })?;
    let teams = directory(stores).await?;
    if !teams.is_team(&board.team) {
        return Err(refusal(format!("no team {}", board.team)));
    }
    if !human(stores, &board.owner).await? {
        return Err(refusal(format!("no human {}: a board's owner is a human", board.owner)));
    }
    for rule in &board.reviews {
        for reviewer in std::iter::once(&rule.by).chain(&rule.alternate) {
            let known = match reviewer {
                ants_proto::Assignee::Ant { ant } => {
                    match stores.identities.lookup(ant.as_str()).await.map_err(unavailable)? {
                        Lookup::Value(_) => true,
                        Lookup::NoValue => false,
                        Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
                    }
                }
                ants_proto::Assignee::Team { team } => teams.is_team(team),
                ants_proto::Assignee::Human { human: reviewer } => human(stores, reviewer).await?,
            };
            if !known {
                return Err(refusal(format!(
                    "the review of {} names {reviewer}, which the bus does not know",
                    rule.aspect
                )));
            }
        }
    }
    if let Some(channel) = &board.channel
        && self::channel(service, channel).await?.is_none()
    {
        return Err(refusal(format!("no channel #{channel}")));
    }
    Ok(())
}

async fn join_team(stores: &ants_daemon::tasks::Stores, service: &Service, board: &Board) {
    let Some(channel) = &board.channel else { return };
    let result = async {
        let js = service.state.js.get().ok_or_else(|| failure(ErrorCode::Unavailable))?;
        let domain = service.state.bus.as_ref().and_then(|bus| bus.js_domain.as_ref());
        let kv = ants_daemon::records::direct_kv::DirectKv::whole(js, domain, ants_proto::CHANNELS_BUCKET)
            .await
            .map_err(unavailable)?;
        let ants = directory(stores).await?.ants_under(&board.team);
        for _ in 0..BOARD_ATTEMPTS {
            let (value, rev) = kv.lookup_last(channel.as_str()).await.map_err(unavailable)?;
            let value = match value {
                Lookup::Value(value) => value,
                Lookup::NoValue => return Ok(()),
                Lookup::NoBucket => return Err(failure(ErrorCode::Unavailable)),
            };
            let mut entry: ants_proto::ChannelEntry = serde_json::from_slice(&value).map_err(unavailable)?;
            if entry.channel != *channel {
                return Ok(());
            }
            let mut changed = false;
            for ant in &ants {
                changed |= entry.add_member(ant.clone());
            }
            if !changed {
                return Ok(());
            }
            let value = serde_json::to_vec(&entry).map_err(unavailable)?;
            if kv.update(channel.as_str(), value, rev).await.map_err(unavailable)? {
                return Ok(());
            }
        }
        Err(failure(ErrorCode::Conflict))
    }
    .await;
    if let Err(error) = result {
        tracing::warn!(%channel, board = %board.prefix, ?error, "adding the board's team to its channel; the channel manager adds each ant as it starts a task");
    }
}

fn board_action(route: &ants_proto::api::Route) -> &'static str {
    if route.path.ends_with("/pause") {
        "pause"
    } else if route.path.ends_with("/resume") {
        "resume"
    } else {
        route.method
    }
}

fn board_marker(id: uuid::Uuid, credential: &str, action: &str, board: &BoardPrefix, body: &[u8]) -> (String, String) {
    let prefix = format!("{id}-{credential}-{action}-{board}-");
    let digest = data_encoding::HEXLOWER.encode(ring::digest::digest(&ring::digest::SHA256, body).as_ref());
    let exact = format!("{prefix}{digest}-");
    (prefix, exact)
}

async fn board_change(
    stores: &ants_daemon::tasks::Stores,
    service: &Service,
    current: Option<Board>,
    board: &BoardPrefix,
    write: &BoardWrite,
    action: &str,
    principal: &Principal,
) -> ApiResult<Board> {
    let mut board = if let Some(current) = current {
        current
    } else {
        Board {
            prefix: board.clone(),
            title: write.title.clone().unwrap_or_default(),
            description: None,
            team: write.team.clone().ok_or_else(invalid)?,
            owner: write.owner.clone().unwrap_or_else(|| principal.user.id.clone()),
            created_by: principal.user.id.clone(),
            created_at: Utc::now(),
            paused: None,
            reviews: Vec::new(),
            channel: None,
        }
    };
    if action == "PUT" {
        if let Some(title) = &write.title {
            board.title.clone_from(title);
        }
        if let Some(team) = &write.team {
            board.team.clone_from(team);
        }
        if let Some(owner) = &write.owner {
            board.owner.clone_from(owner);
        }
    }
    if matches!(action, "POST" | "PUT") {
        if let Some(description) = &write.description {
            board.description.clone_from(description);
        }
        if let Some(reviews) = &write.reviews {
            board.reviews = reviews.clone().unwrap_or_default();
        }
        if let Some(channel) = &write.channel {
            board.channel.clone_from(channel);
        }
        check_board(stores, service, &board).await?;
    } else if action == "pause" {
        if board.paused.is_some() {
            return Err(failure(ErrorCode::Conflict));
        }
        board.paused = Some(BoardPause { by: principal.user.id.clone(), at: Utc::now() });
    } else if board.paused.take().is_none() {
        return Err(failure(ErrorCode::Conflict));
    }
    Ok(board)
}

async fn board_route(
    service: &Service,
    route: &ants_proto::api::Route,
    path: &str,
    headers: &HeaderMap,
    body: &[u8],
    principal: &Principal,
    parts: &[&str],
) -> ApiResult<Response<Body>> {
    if path.contains('?') {
        return Err(invalid());
    }
    let action = board_action(route);
    let write = if matches!(action, "POST" | "PUT") {
        serde_json::from_slice::<BoardWrite>(body).map_err(|_| invalid())?
    } else {
        if !body.is_empty()
            && !serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(body)
                .map_err(|_| invalid())?
                .is_empty()
        {
            return Err(invalid());
        }
        BoardWrite::default()
    };
    let board = if route.method == "POST" && route.path == "/v1/colonies/{c}/boards" {
        if write.prefix.is_none() || write.title.is_none() || write.team.is_none() {
            return Err(invalid());
        }
        if principal.role == ants_proto::api::Role::Server && write.owner.is_none() {
            return Err(invalid());
        }
        write.prefix.clone().ok_or_else(invalid)?
    } else {
        let board = board_id(parts.get(1).ok_or_else(invalid)?)?;
        if write.prefix.as_ref().is_some_and(|prefix| prefix != &board) {
            return Err(invalid());
        }
        if action == "PUT" && write.is_empty() {
            return Err(invalid());
        }
        board
    };
    let stores = keeper(service)?.stores();
    let expected = revision(headers)?;
    let id = crate::idempotency(headers)?;
    let (prefix, exact) = board_marker(id, &principal.user.public_key, action, &board, body);
    for _ in 0..BOARD_ATTEMPTS {
        let (current, rev, marker) = board_current(stores, &board).await?;
        #[cfg(test)]
        service.state.board_gate("snapshot").await;
        if let Some(marker) = marker.as_deref().filter(|marker| marker.starts_with(&prefix)) {
            #[cfg(test)]
            service.state.board_gate("marker").await;
            if !marker.starts_with(&exact) {
                return Err(failure(ErrorCode::IdempotencyConflict));
            }
            if let Some(board) = current {
                return etag(json(board)?, rev);
            }
        }
        if action == "POST" && current.is_some() {
            return Err(failure(ErrorCode::Conflict));
        }
        if action != "POST" && current.is_none() {
            return Err(not_found());
        }
        if expected.is_some_and(|expected| expected != rev) {
            return Err(failure(ErrorCode::Conflict));
        }
        let board_value = board_change(stores, service, current, &board, &write, action, principal).await?;
        let value = serde_json::to_vec(&board_value).map_err(unavailable)?;
        let message_id = format!("{exact}{rev}");
        let written = stores
            .boards
            .update_as_revision_checked(board.as_str(), value, rev, &message_id)
            .await
            .map_err(unavailable)?;
        if let Some((rev, false)) = written {
            if matches!(action, "POST" | "PUT") && write.channel.as_ref().is_some_and(Option::is_some) {
                join_team(stores, service, &board_value).await;
            }
            return etag(json(board_value)?, rev);
        }
        if matches!(written, Some((_, true))) {
            continue;
        }
    }
    Err(failure(ErrorCode::Conflict))
}

async fn milestone_route(
    keeper: &Keeper,
    route: &ants_proto::api::Route,
    path: &str,
    headers: &HeaderMap,
    body: &[u8],
    principal: &Principal,
    parts: &[&str],
) -> ApiResult<Response<Body>> {
    match (route.method, route.path) {
        ("GET", "/v1/colonies/{c}/milestones") => {
            let list = ListMilestonesQuery {
                board: parameter(path, "board").map(board_id).transpose()?,
                phase: parameter(path, "phase")
                    .map(|value| serde_json::from_value(serde_json::Value::String(crate::decode(value))))
                    .transpose()
                    .map_err(|_| invalid())?,
                include_completed: match parameter(path, "all").or_else(|| parameter(path, "include_completed")) {
                    Some("true") => true,
                    Some("false") | None => false,
                    _ => return Err(invalid()),
                },
                cursor: parameter(path, "cursor").map(|value| milestone_id(&crate::decode(value))).transpose()?,
                limit: number(path, "limit")?,
            };
            let reply = read(keeper, &read_request(principal, TaskReadOp::ListMilestones(list))).await?;
            if let Some(error) = denial(&reply.outcome) {
                return Err(error);
            }
            match reply.outcome {
                TaskReadOutcome::Milestones(value) => etag(json(&value)?, value.log_seq),
                _ => Err(failure(ErrorCode::Unavailable)),
            }
        }
        ("GET", "/v1/colonies/{c}/milestones/{id}") => {
            let milestone = milestone_id(parts[1])?;
            let board = parameter(path, "board").map(board_id).transpose()?;
            let task_scope = match parameter(path, "task_scope") {
                Some("all") => ants_proto::MilestoneTaskScope::All,
                Some("open") | None => ants_proto::MilestoneTaskScope::Open,
                _ => return Err(invalid()),
            };
            let cursor = parameter(path, "cursor").map(crate::decode);
            let limit = number(path, "limit")?;
            let query = ShowMilestoneQuery { milestone, board, task_scope, cursor, limit };
            let reply = read(keeper, &read_request(principal, TaskReadOp::ShowMilestone(query))).await?;
            if let Some(error) = denial(&reply.outcome) {
                return Err(error);
            }
            match reply.outcome {
                TaskReadOutcome::Milestone(value) => etag(json(&value)?, value.log_seq),
                _ => Err(failure(ErrorCode::Unavailable)),
            }
        }
        ("POST", "/v1/colonies/{c}/milestones/removal-preview") => {
            let request: TaskReadRequest = serde_json::from_slice(body).map_err(|_| invalid())?;
            if request.by != principal.user.id
                || request.id != crate::idempotency(headers)?
                || !matches!(request.op, TaskReadOp::RemovalPreview { .. })
            {
                return Err(invalid());
            }
            json(read(keeper, &request).await?)
        }
        _ => Err(not_found()),
    }
}

fn scope_entities(
    keeper: &Keeper,
    scope: &Scope,
) -> impl std::future::Future<Output = anyhow::Result<(u64, Vec<Entity>)>> {
    let scope = scope.clone();
    async move {
        let stores = keeper.stores();
        let mut entities = Vec::new();
        let mut tasks = Vec::new();
        let head = if scope.as_str() == "boards" {
            0
        } else if let Some(id) = scope.as_str().strip_prefix("task:") {
            let id: TaskId = id.parse()?;
            let (value, revision) = stores.tasks.lookup_last(&id.key()).await?;
            if matches!(value, Lookup::NoValue | Lookup::NoBucket) {
                return Ok((revision, entities));
            }
            let Some(history) = stores.task(&id).await? else {
                return Ok((0, entities));
            };
            entities.push(Entity {
                kind: EntityKind::Task,
                key: id.to_string(),
                rev: history.last,
                body: Some(serde_json::to_value(history.task)?),
            });
            history.last
        } else if let Some(board) = scope.as_str().strip_prefix("board:") {
            let board: BoardPrefix = board.parse()?;
            let lasts = stores.tasks.lasts(&format!("{board}.>")).await?;
            let mut read = ants_client::tasks::board_tasks_of(
                lasts.messages.into_iter().filter(|message| message.value.is_some()),
            );
            anyhow::ensure!(read.unreadable.is_empty(), "unreadable task rows: {:?}", read.unreadable);
            tasks = std::mem::take(&mut read.tasks);
            lasts.upto
        } else if let Some(holder) = scope.as_str().strip_prefix("queue:") {
            let holder: UserId = holder.parse()?;
            let lasts = stores.queue.lasts(&format!("{holder}.>")).await?;
            for message in lasts.messages {
                let Some(value) = message.value else { continue };
                let due: ants_proto::TaskDue = serde_json::from_slice(&value)?;
                entities.push(Entity {
                    kind: EntityKind::Queue,
                    key: due.key(),
                    rev: message.seq,
                    body: Some(serde_json::to_value(due)?),
                });
            }
            lasts.upto
        } else {
            0
        };
        if scope.as_str() == "boards" {
            let lasts = stores.boards.lasts(">").await?;
            for message in lasts.messages {
                let Some(value) = message.value else { continue };
                let board: ants_proto::Board = serde_json::from_slice(&value)?;
                entities.push(Entity {
                    kind: EntityKind::Board,
                    key: board.prefix.to_string(),
                    rev: message.seq,
                    body: Some(serde_json::to_value(board)?),
                });
            }
            return Ok((lasts.upto, entities));
        }
        for stored in tasks.drain(..) {
            entities.push(Entity {
                kind: EntityKind::Task,
                key: stored.task.id.to_string(),
                rev: stored.last,
                body: Some(serde_json::to_value(stored.task)?),
            });
        }
        Ok((head, entities))
    }
}

async fn milestone_entities(keeper: &Keeper, principal: &Principal, scope: &Scope) -> ApiResult<(u64, Vec<Entity>)> {
    let id = scope.as_str().strip_prefix("milestone:").map(milestone_id).transpose()?;
    let route = read_request(principal, TaskReadOp::ListMilestones(Default::default())).route;
    let (head, snapshots) = keeper.milestone_scope(&principal.user.id, route, id).await.map_err(unavailable)?;
    let entities = milestone_values(head, snapshots)?;
    Ok((head, entities))
}

fn milestone_values(head: u64, snapshots: Vec<ants_proto::MilestoneSnapshot>) -> ApiResult<Vec<Entity>> {
    let entities = snapshots
        .into_iter()
        .map(|value| {
            Ok(Entity {
                kind: EntityKind::Milestone,
                key: value.milestone.summary.id.to_string(),
                rev: head,
                body: Some(serde_json::to_value(value).map_err(|_| failure(ErrorCode::Unavailable))?),
            })
        })
        .collect::<ApiResult<Vec<_>>>()?;
    Ok(entities)
}

pub(crate) async fn milestone_replay(
    keeper: Option<&Keeper>,
    principal: &Principal,
    scope: &Scope,
    at: u64,
) -> anyhow::Result<ants_daemon::tasks::keeper::MilestoneReplay> {
    let keeper = keeper.context("task keeper unavailable")?;
    let id = scope
        .as_str()
        .strip_prefix("milestone:")
        .map(milestone_id)
        .transpose()
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let route = read_request(principal, TaskReadOp::ListMilestones(Default::default())).route;
    keeper.milestone_replay(&principal.user.id, route, id, at).await
}

pub(crate) fn milestone_snapshot(
    at: u64,
    replay: &ants_daemon::tasks::keeper::MilestoneReplay,
) -> anyhow::Result<Vec<Entity>> {
    milestone_values(at, replay.snapshots()?).map_err(|error| anyhow::anyhow!("{error:?}"))
}

pub(crate) async fn projection_at(
    keeper: Option<&Keeper>,
    principal: &Principal,
    scope: &Scope,
) -> anyhow::Result<(u64, Vec<Entity>)> {
    if let Some(keeper) = keeper {
        if scope.as_str() == "milestones" || scope.as_str().starts_with("milestone:") {
            return milestone_entities(keeper, principal, scope).await.map_err(|error| anyhow::anyhow!("{error:?}"));
        }
        return scope_entities(keeper, scope).await;
    }
    anyhow::bail!("task keeper unavailable")
}

pub(crate) fn event(scope: &Scope, row: &ants_client::requests::Stored) -> Option<Entity> {
    let key = ants_proto::subject::kv_key(ants_proto::TASKS_BUCKET, &row.subject)?;
    if scope.as_str() == "milestones" || scope.as_str().starts_with("milestone:") {
        return None;
    }
    if let Some(board) = scope.as_str().strip_prefix("board:") {
        let id = TaskId::from_key(key).ok()?;
        if id.board().as_str() != board {
            return None;
        }
    } else {
        let task = scope.as_str().strip_prefix("task:")?;
        if key != task.parse::<TaskId>().ok()?.key() {
            return None;
        }
    }
    if row
        .headers
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case("KV-Operation") && matches!(value.as_str(), "DEL" | "PURGE"))
    {
        return Some(Entity {
            kind: EntityKind::Task,
            key: TaskId::from_key(key).ok()?.to_string(),
            rev: row.seq,
            body: None,
        });
    }
    let record = ants_proto::TaskRecord::read(&row.payload, key, row.seq).ok()?;
    Some(Entity {
        kind: EntityKind::Task,
        key: record.task.id.to_string(),
        rev: row.seq,
        body: serde_json::to_value(record.task).ok(),
    })
}
