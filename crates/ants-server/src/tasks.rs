//! Task, board, queue and milestone HTTP routes and their scoped event snapshots.

use std::collections::BTreeMap;

use ants_daemon::records::direct_kv::Lookup;
use ants_daemon::tasks::keeper::Keeper;
use ants_proto::api::{Entity, EntityKind, ErrorCode, Page, Scope};
use ants_proto::{
    BoardPrefix, ListMilestonesQuery, MilestoneId, ShowMilestoneQuery, TaskId, TaskReadOp, TaskReadOutcome,
    TaskReadReply, TaskReadRequest, TaskReadRoute, TaskReply, TaskRequest, UserId,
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

pub(crate) fn is_route(route: &ants_proto::api::Route) -> bool {
    matches!(
        route.path,
        "/v1/colonies/{c}/tasks/requests"
            | "/v1/colonies/{c}/tasks/{id}"
            | "/v1/colonies/{c}/tasks/{id}/history"
            | "/v1/colonies/{c}/boards"
            | "/v1/colonies/{c}/boards/{b}"
            | "/v1/colonies/{c}/boards/{b}/tasks"
            | "/v1/colonies/{c}/queue/{holder}"
            | "/v1/colonies/{c}/tasks/{id}/why"
            | "/v1/colonies/{c}/review-blockers"
            | "/v1/colonies/{c}/milestones"
            | "/v1/colonies/{c}/milestones/{id}"
            | "/v1/colonies/{c}/milestones/removal-preview"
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

fn unavailable(error: anyhow::Error) -> Box<ants_proto::api::Problem> {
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
            let board = board_id(parts[1])?;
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
