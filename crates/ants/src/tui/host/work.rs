//! Work, boards, milestones and trails of the HTTP chat host.

use std::time::Instant;

use ants_client::api::Api;
use ants_proto::{
    Board, BoardPrefix, BoardWrite, MilestoneOp, Task, TaskChange, TaskDue, TaskId, TaskOp, TaskOutcome, TaskReadOp,
    TaskReadOutcome, TaskRequest, TaskSet, UserId, Uuid,
};
use ants_tui::{board::Boards, cmd, exec, host::*, reads::BoardChanges};
use anyhow::{Context, Result, bail};
use chrono::Utc;
use serde::Serialize;

use super::{HttpHost, failed, get};
use crate::http::HttpApi;
use crate::remote::{call, client, path, request, review_evidence, with_evidence};

const READ_EVERY: std::time::Duration = std::time::Duration::from_secs(10);

fn said(value: impl Serialize) -> Result<exec::Done> {
    let value = serde_json::to_value(value)?;
    if let Ok(outcome) = serde_json::from_value::<TaskOutcome>(value.clone()) {
        return Ok(ants_tui::assistant::said(ants_tui::milestones::render::outcome(&outcome), "ants"));
    }
    Ok(exec::Done {
        line: value.to_string(),
        page: Some(serde_json::to_string_pretty(&value)?),
        ..exec::Done::default()
    })
}

fn value(opening: Opening, part: Part, event: Event) -> Update {
    Update::Read { part, opening, value: Read::Value(event) }
}

fn evidence_warning(evidence: &crate::remote::ReviewEvidence) -> Vec<String> {
    evidence.review_error.as_ref().map(|error| format!("review evidence unavailable: {error}")).into_iter().collect()
}

fn evidence_page(
    line: String,
    primary: impl Serialize,
    evidence: &crate::remote::ReviewEvidence,
) -> Result<exec::Done> {
    let page = with_evidence(primary, evidence)?;
    Ok(exec::Done {
        line,
        page: Some(serde_json::to_string_pretty(&page)?),
        warnings: evidence_warning(evidence),
        ..exec::Done::default()
    })
}

fn evidence_only(evidence: &crate::remote::ReviewEvidence) -> Result<exec::Done> {
    let mut done = said(evidence)?;
    done.warnings = evidence_warning(evidence);
    Ok(done)
}

fn page(line: String, lines: Vec<String>, warnings: Vec<String>) -> exec::Done {
    exec::Done { line, page: Some(lines.join("\n")), warnings, ..exec::Done::default() }
}

fn blockers(evidence: &crate::remote::ReviewEvidence) -> Vec<String> {
    ants_tui::tasks::blocker_lines(
        &evidence.blockers.blockers.iter().collect::<Vec<_>>(),
        &evidence.blockers.unknown_detectors,
    )
}

async fn board_questions(
    client: &ants_client::client::Client,
    board: &BoardPrefix,
    warnings: &mut Vec<String>,
) -> Vec<ants_proto::OpenQuestion> {
    match client.board_questions(board).await {
        Ok(questions) => questions,
        Err(error) => {
            warnings.push(format!("open questions unavailable: {error:#}"));
            Vec::new()
        }
    }
}

async fn colony(client: &ants_client::client::Client, warnings: &mut Vec<String>) -> Vec<ants_proto::ColonyEntry> {
    match client.colony().await {
        Ok(colony) => colony,
        Err(error) => {
            warnings.push(format!("colony entries unavailable; resume evidence unavailable: {error:#}"));
            Vec::new()
        }
    }
}

async fn task_set(client: &ants_client::client::Client) -> Result<(Vec<Board>, TaskSet)> {
    let boards = client.boards().await?;
    let mut tasks = Vec::new();
    for board in &boards {
        let read = client.board_tasks(&board.prefix).await?;
        if !read.unreadable.is_empty() {
            bail!("unreadable tasks: {:?}", read.unreadable);
        }
        tasks.extend(read.tasks.into_iter().map(|stored| stored.task));
    }
    Ok((boards, TaskSet::new(tasks)))
}

fn scope_error(line: &str, error: anyhow::Error) -> anyhow::Error {
    anyhow::anyhow!("{line}\n{error:#}")
}

fn outcome_value(result: Option<TaskOutcome>) -> Result<TaskOutcome> {
    match result {
        Some(TaskOutcome::Refused { refusal }) => {
            bail!("{}", ants_tui::milestones::render::refused(&refusal).join("\n"))
        }
        Some(TaskOutcome::Changed { task }) => bail!("task {task} changed; read it again"),
        Some(TaskOutcome::MilestoneChanged { milestone }) => bail!("milestone {milestone} changed; read it again"),
        Some(TaskOutcome::FocusChanged { board }) => bail!("board {board} focus changed; read it again"),
        Some(outcome) => Ok(outcome),
        None => bail!("no task keeper answer"),
    }
}

async fn all<T: serde::de::DeserializeOwned>(api: &HttpApi, base: &str, tail: &str) -> Result<Vec<T>> {
    let mut cursor: Option<String> = None;
    let mut items = Vec::new();
    loop {
        let at = if let Some(cursor) = &cursor {
            let mark = if tail.contains('?') { '&' } else { '?' };
            format!("{tail}{mark}cursor={}", ants_proto::api::encode_query(cursor))
        } else {
            tail.to_owned()
        };
        let page: ants_proto::api::Page<T> = get(api, base, &at).await?;
        items.extend(page.items);
        match page.next_cursor {
            Some(next) if cursor.as_ref() != Some(&next) => cursor = Some(next),
            Some(_) => bail!("work read repeated a cursor"),
            None => return Ok(items),
        }
    }
}

pub(super) fn board(host: &mut HttpHost, key: String, body: serde_json::Value) {
    let deleted = body.is_null();
    let board = if deleted { None } else { serde_json::from_value::<Board>(body).ok() };
    if board.is_none() && !deleted {
        host.read(
            Part::Boards,
            Event::Read(ants_tui::reads::Read::BoardsFailed(anyhow::anyhow!("invalid board {key}"))),
        );
        return;
    }
    let change = BoardChanges { boards: vec![(key, board)], ..BoardChanges::default() };
    host.read(Part::Boards, Event::Read(ants_tui::reads::Read::BoardChanges(change)));
}

pub(super) fn entry(
    host: &mut HttpHost,
    scope: &str,
    kind: ants_proto::api::EntityKind,
    key: String,
    body: serde_json::Value,
) {
    if kind == ants_proto::api::EntityKind::Queue { queue(host, key, body) } else { task(host, scope, key, body) }
}

fn task(host: &mut HttpHost, scope: &str, key: String, body: serde_json::Value) {
    let part = scope
        .strip_prefix("board:")
        .and_then(|board| board.parse::<BoardPrefix>().ok())
        .map(Part::Board)
        .filter(|part| host.opening.contains_key(part))
        .unwrap_or(Part::Boards);
    let deleted = body.is_null();
    let task = if deleted { None } else { serde_json::from_value::<Task>(body).ok() };
    if task.is_none() && !deleted {
        host.read(part, Event::Read(ants_tui::reads::Read::BoardsFailed(anyhow::anyhow!("invalid task {key}"))));
        return;
    }
    let key = if let Ok(id) = key.parse::<TaskId>() { id.key() } else { key };
    let change = BoardChanges { tasks: vec![(key, task)], ..BoardChanges::default() };
    host.read(part, Event::Read(ants_tui::reads::Read::BoardChanges(change)));
}

fn queue(host: &mut HttpHost, key: String, body: serde_json::Value) {
    let deleted = body.is_null();
    let due = if deleted { None } else { serde_json::from_value::<TaskDue>(body).ok() };
    if due.is_none() && !deleted {
        host.read(
            Part::Boards,
            Event::Read(ants_tui::reads::Read::BoardsFailed(anyhow::anyhow!("invalid task queue entry {key}"))),
        );
        return;
    }
    let change = BoardChanges { queue: vec![(key, due)], ..BoardChanges::default() };
    host.read(Part::Boards, Event::Read(ants_tui::reads::Read::BoardChanges(change)));
}

pub(super) fn milestone(host: &mut HttpHost, key: String, body: serde_json::Value) {
    let Ok(id) = key.parse() else {
        host.read(Part::Views, Event::Log(format!("invalid milestone key: {key}")));
        return;
    };
    let outcome = if body.is_null() {
        Err("milestone is gone".into())
    } else {
        serde_json::from_value::<ants_proto::MilestoneSnapshot>(body)
            .map(|snapshot| TaskReadOutcome::Milestone(Box::new(snapshot)))
            .map_err(|error| format!("invalid milestone {key}: {error}"))
    };
    let event = ants_tui::milestones::io::Event(ants_tui::milestones::io::show(id), outcome);
    host.read(Part::Views, Event::Viewed(Box::new(ants_tui::watched::ViewEvent::Milestones(event))));
}

pub(super) fn trail(host: &mut HttpHost) {
    if let Some(opening) = host.opening.get(&Part::Views).copied()
        && host.steps.is_some()
    {
        if host.step_in_flight {
            host.step_pending = true;
        } else {
            steps(host, opening);
        }
    }
}

pub(super) fn boards(host: &mut HttpHost, opening: Opening) {
    if host.board_in_flight {
        host.board_pending = true;
        return;
    }
    host.board_in_flight = true;
    let (api, base, human) = (host.api.clone(), host.base.clone(), host.human.clone());
    host.board_read = Some(Instant::now());
    host.jobs.push(Box::pin(async move {
        let result = async {
            let client = client(&api, &base, &human);
            let (boards, set) = task_set(&client).await?;
            let mut holders = ants_client::blockers::holders(&set);
            holders.insert(human.clone());
            let mut queue = Vec::new();
            for holder in holders {
                queue.extend(all::<TaskDue>(&api, &base, &format!("queue/{holder}")).await?);
            }
            Ok::<_, anyhow::Error>(Boards::new(boards, set, queue))
        }
        .await;
        match result {
            Ok(boards) => value(opening, Part::Boards, Event::Read(ants_tui::reads::Read::Boards(boards))),
            Err(error) => failed(Part::Boards, opening, error),
        }
    }));
}

pub(super) fn milestones(host: &mut HttpHost, opening: Opening) {
    let Some(wanted) = host.milestones.clone() else { return };
    if host.milestone_in_flight {
        host.milestone_pending = true;
        return;
    }
    host.milestone_in_flight = true;
    let (api, base, human) = (host.api.clone(), host.base.clone(), host.human.clone());
    host.milestone_read = Some(Instant::now());
    let mut ops = vec![ants_tui::milestones::io::list()];
    if let Some(id) = wanted.milestone {
        ops.push(ants_tui::milestones::io::show(id));
    }
    if let Some(task) = wanted.task {
        ops.push(TaskReadOp::TaskWhy { task });
    }
    host.jobs.push(Box::pin(async move {
        let mut events = Vec::new();
        for op in ops {
            let outcome = client(&api, &base, &human).read_tasks(op.clone()).await.map_err(|e| e.to_string());
            events.push(ants_tui::milestones::io::Event(op, outcome));
        }
        value(opening, Part::Views, Event::Viewed(Box::new(ants_tui::watched::ViewEvent::MilestoneBatch(events))))
    }));
}

pub(super) fn steps(host: &mut HttpHost, opening: Opening) {
    let Some(wanted) = host.steps.clone() else { return };
    if host.step_in_flight {
        host.step_pending = true;
        return;
    }
    host.step_in_flight = true;
    let (api, base) = (host.api.clone(), host.base.clone());
    host.step_read = Some(Instant::now());
    host.jobs.push(Box::pin(async move {
        let thread = wanted.thread.clone();
        let result = async {
            let found: ants_proto::api::ThreadTrailRuns =
                get(&api, &base, &format!("threads/{thread}/trail-runs")).await?;
            let mut runs = Vec::new();
            for item in found.items {
                let on = ants_client::trails::OnThread {
                    runs: item
                        .runs
                        .into_iter()
                        .map(serde_json::to_value)
                        .collect::<Result<Vec<_>, _>>()?
                        .into_iter()
                        .map(serde_json::from_value)
                        .collect::<Result<Vec<_>, _>>()?,
                    steps: item
                        .steps
                        .into_iter()
                        .map(serde_json::to_value)
                        .collect::<Result<Vec<_>, _>>()?
                        .into_iter()
                        .map(serde_json::from_value)
                        .collect::<Result<Vec<_>, _>>()?,
                    step_of: item
                        .step_of
                        .map(serde_json::to_value)
                        .transpose()?
                        .map(serde_json::from_value)
                        .transpose()?,
                };
                runs.push((item.thread, on));
            }
            Ok::<_, anyhow::Error>(runs)
        }
        .await;
        value(
            opening,
            Part::Views,
            Event::Viewed(Box::new(ants_tui::watched::ViewEvent::Steps(ants_tui::steps::Event(thread, result)))),
        )
    }));
}

pub(super) fn poll(host: &mut HttpHost) {
    let now = Instant::now();
    if let Some(opening) = host.opening.get(&Part::Boards).copied()
        && !host.board_in_flight
        && host.board_read.is_some_and(|read| now.duration_since(read) >= READ_EVERY)
    {
        boards(host, opening);
    }
    if let Some(opening) = host.opening.get(&Part::Views).copied() {
        if host.milestones.is_some()
            && !host.milestone_in_flight
            && host.milestone_read.is_some_and(|read| now.duration_since(read) >= READ_EVERY)
        {
            milestones(host, opening);
        }
        if host.steps.is_some()
            && !host.step_in_flight
            && host.step_read.is_some_and(|read| now.duration_since(read) >= READ_EVERY)
        {
            steps(host, opening);
        }
    }
}

pub(super) fn completed(host: &mut HttpHost, update: &Update) {
    let (part, opening, value) = match update {
        Update::Read { part, opening, value } => (part, opening, Some(value)),
        Update::Failed { part, opening, .. } => (part, opening, None),
        _ => return,
    };
    if *part == Part::Boards && host.opening.get(part) == Some(opening) {
        host.board_in_flight = false;
        if std::mem::take(&mut host.board_pending) {
            boards(host, *opening);
        }
    }
    if let Some(Read::Value(Event::Viewed(event))) = value
        && *part == Part::Views
        && host.opening.get(part) == Some(opening)
    {
        match event.as_ref() {
            ants_tui::watched::ViewEvent::MilestoneBatch(_) => {
                host.milestone_in_flight = false;
                if std::mem::take(&mut host.milestone_pending) {
                    milestones(host, *opening);
                }
            }
            ants_tui::watched::ViewEvent::Steps(_) => {
                host.step_in_flight = false;
                if std::mem::take(&mut host.step_pending) {
                    steps(host, *opening);
                }
            }
            _ => {}
        }
    }
}

pub(super) async fn command(api: &HttpApi, base: &str, human: &UserId, id: Uuid, job: exec::Job) -> Result<exec::Done> {
    let boards = !matches!(&job, exec::Job::Trail(_));
    let mut done = match job {
        exec::Job::Task(command) => task_command(api, base, human, id, command).await?,
        exec::Job::Board(command) => board_command(api, base, human, id, command).await?,
        exec::Job::Milestone(command) => milestone_command(api, base, human, id, command).await?,
        exec::Job::Trail(command) => trail_command(api, base, human, id, command).await?,
        _ => bail!("not a work command"),
    };
    done.boards = boards;
    Ok(done)
}

async fn ask(api: &HttpApi, base: &str, human: &UserId, id: Uuid, op: TaskOp) -> Result<exec::Done> {
    let created = matches!(&op, TaskOp::Create { .. });
    let outcome = ask_value(api, base, human, id, op).await?;
    if let TaskOutcome::Applied { task, .. } = &outcome {
        let line = match client(api, base, human).task(task).await? {
            Some(stored) => ants_tui::tasks::line(&stored.task),
            None => task.to_string(),
        };
        return Ok(exec::Done::line(if created { format!("created {line}") } else { line }));
    }
    said(outcome)
}

async fn ask_value(api: &HttpApi, base: &str, human: &UserId, id: Uuid, op: TaskOp) -> Result<TaskOutcome> {
    let mut req = TaskRequest::new(&ants_proto::Requester::Human(human.clone()), op);
    req.id = id;
    let result = client(api, base, human).ask_task(&req).await?;
    outcome_value(result)
}

async fn task_command(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    command: cmd::task::TaskCommand,
) -> Result<exec::Done> {
    use cmd::task::TaskCommand as C;
    let client = client(api, base, human);
    match command {
        C::Show { id, json } => {
            let task = client.task(&id).await?.context("task not found")?;
            let evidence = review_evidence(api, base, human, None, Some(&id)).await?;
            if json {
                evidence_page(task.task.title.clone(), task, &evidence)
            } else {
                let (_, set) = task_set(&client).await?;
                let mut warnings = evidence_warning(&evidence);
                let questions = board_questions(&client, &id.board(), &mut warnings).await;
                let colony = colony(&client, &mut warnings).await;
                let resume = ants_client::tasks::Resume::of(&task.task, &colony, Utc::now());
                let mut lines =
                    ants_tui::tasks::show_lines(&set, &task.task, task.last, &questions, resume.as_ref(), Utc::now());
                lines.extend(blockers(&evidence));
                Ok(page(task.task.title.clone(), lines, warnings))
            }
        }
        C::History { id, json } => {
            let task = client.task(&id).await?.context("task not found")?;
            Ok(ants_tui::assistant::said(ants_client::tasks::history_lines(&task, json)?, "ants task"))
        }
        C::Why { id, json } => {
            let why = client.task_why(&id).await?;
            let evidence = review_evidence(api, base, human, None, Some(&id)).await?;
            if json {
                evidence_page(format!("task {id}: why"), why, &evidence)
            } else {
                let task = client.task(&id).await?.context("task not found")?;
                let (_, set) = task_set(&client).await?;
                let mut lines = ants_tui::tasks::why_lines(&set, &task.task, Utc::now());
                lines.extend(blockers(&evidence));
                Ok(page(format!("task {id}: why"), lines, evidence_warning(&evidence)))
            }
        }
        C::List { filter, all, state, json } => {
            let (_, set) = task_set(&client).await?;
            let tasks = set
                .tasks()
                .filter(|task| {
                    filter.keeps(task)
                        && (all || state.as_ref().map_or(!task.state.is_closed(), |state| *state == task.state))
                })
                .collect::<Vec<_>>();
            if json {
                return said(tasks);
            }
            let mut warnings = Vec::new();
            let colony = colony(&client, &mut warnings).await;
            Ok(page(
                format!("{} tasks", tasks.len()),
                vec![ants_tui::tasks::table(&set, tasks, &colony, Utc::now())],
                warnings,
            ))
        }
        C::Ready { filter, json } => {
            let (_, set) = task_set(&client).await?;
            let tasks = set.ready(Utc::now()).into_iter().filter(|task| filter.keeps(task)).collect::<Vec<_>>();
            if json {
                return said(tasks);
            }
            let mut warnings = Vec::new();
            let colony = colony(&client, &mut warnings).await;
            Ok(page(
                format!("{} ready tasks", tasks.len()),
                vec![ants_tui::tasks::table(&set, tasks.iter().copied(), &colony, Utc::now())],
                warnings,
            ))
        }
        other => task_change(api, base, human, id, other).await,
    }
}

async fn task_change(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    command: cmd::task::TaskCommand,
) -> Result<exec::Done> {
    use cmd::task::TaskCommand as C;
    let client = client(api, base, human);
    let op = match command {
        C::Create(args) => {
            let milestone = args.milestone.clone();
            let (board, parent, draft) = task_draft(api, base, human, &args).await?;
            if let Some(milestone) = milestone {
                let result = ask_value(api, base, human, id, TaskOp::Create { board, parent, draft }).await?;
                let TaskOutcome::Applied { task, .. } = &result else { bail!("task creation did not return a task") };
                let added = ask(
                    api,
                    base,
                    human,
                    Uuid::new_v5(&id, b"task-milestone"),
                    TaskOp::Milestone(MilestoneOp::ScopeAdd {
                        milestone,
                        tasks: vec![task.clone()],
                        blocker: false,
                        reason: None,
                    }),
                )
                .await;
                let added = match added {
                    Ok(added) => added,
                    Err(error) => return Err(scope_error(&format!("created {}", task), error)),
                };
                let line = match client.task(task).await? {
                    Some(stored) => format!("created {}", ants_tui::tasks::line(&stored.task)),
                    None => format!("created {task}"),
                };
                return Ok(exec::Done { line: format!("{line} · {}", added.line), ..exec::Done::default() });
            }
            TaskOp::Create { board, parent, draft }
        }
        C::Update(args) => {
            let task = args.id.clone();
            if let Some(milestone) = args.milestone.clone() {
                let change = args.clone().change();
                if let Some(change) = change {
                    ask(api, base, human, id, TaskOp::Change { task: task.clone(), change }).await?;
                }
                let added = ask(
                    api,
                    base,
                    human,
                    Uuid::new_v5(&id, b"task-milestone"),
                    TaskOp::Milestone(MilestoneOp::ScopeAdd {
                        milestone,
                        tasks: vec![args.id.clone()],
                        blocker: false,
                        reason: None,
                    }),
                )
                .await;
                return added.map_err(|error| scope_error(&format!("task {task} changed"), error));
            }
            TaskOp::Change { task, change: args.change().context("give a task change")? }
        }
        other => return task_change_rest(api, base, human, id, &client, other).await,
    };
    ask(api, base, human, id, op).await
}

async fn task_draft(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    args: &cmd::task::CreateArgs,
) -> Result<(BoardPrefix, Option<TaskId>, ants_proto::TaskDraft)> {
    if let (Some(board), Some(parent)) = (&args.board, &args.parent)
        && board != &parent.board()
    {
        bail!("{parent} is not on board {board}: give --parent alone, or a parent of board {board}");
    }
    let board = args.board.clone().or_else(|| args.parent.as_ref().map(TaskId::board)).context("give a board")?;
    let mut deps = args
        .blocked_by
        .iter()
        .map(|on| ants_proto::Dependency { kind: ants_proto::DepKind::Blocks, on: on.clone() })
        .collect::<Vec<_>>();
    deps.extend(
        args.discovered_from
            .iter()
            .map(|on| ants_proto::Dependency { kind: ants_proto::DepKind::DiscoveredFrom, on: on.clone() }),
    );
    deps.extend(
        args.related.iter().map(|on| ants_proto::Dependency { kind: ants_proto::DepKind::Related, on: on.clone() }),
    );
    let assignee = match &args.assign {
        Some(ants_tui::tasks::Who::Is(who)) => Some(who.clone()),
        Some(ants_tui::tasks::Who::Named(name)) => Some(resolve(api, base, human, name.clone()).await?),
        None => None,
    };
    let draft = ants_proto::TaskDraft {
        body: args.body.clone().unwrap_or_default(),
        acceptance: args.acceptance.clone().unwrap_or_default(),
        kind: args.kind,
        area: args.area.clone(),
        assignee,
        deps,
        defer_until: args.defer_until,
        no_trail: args.no_trail,
        recoverable: args.recoverable,
        ..ants_proto::TaskDraft::new(args.title.clone(), args.priority)
    };
    Ok((board, args.parent.clone(), draft))
}

async fn task_change_rest(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    client: &ants_client::client::Client,
    command: cmd::task::TaskCommand,
) -> Result<exec::Done> {
    use cmd::task::TaskCommand as C;
    let op = match command {
        C::AddReference { id, label, url } => {
            TaskOp::Change { task: id, change: TaskChange::Linked { link: ants_proto::Link::Reference { label, url } } }
        }
        C::RemoveReference { id, url } => TaskOp::Change { task: id, change: TaskChange::ReferenceRemoved { url } },
        C::Assign { id, who, no_assignee, recoverable } => {
            let to = match who {
                Some(ants_tui::tasks::Who::Is(who)) => Some(who),
                Some(ants_tui::tasks::Who::Named(name)) => Some(resolve(api, base, human, name).await?),
                None if no_assignee => None,
                None => bail!("give an assignee"),
            };
            TaskOp::Change { task: id, change: TaskChange::Assigned { to, recoverable } }
        }
        C::AddDependency { id, on, kind } => TaskOp::Change {
            task: id,
            change: TaskChange::DependencyAdded { dep: ants_proto::Dependency { kind, on } },
        },
        C::RemoveDependency { id, on, kind } => TaskOp::Change {
            task: id,
            change: TaskChange::DependencyRemoved { dep: ants_proto::Dependency { kind, on } },
        },
        C::Defer { id, until } => TaskOp::Change { task: id, change: TaskChange::Deferred { until } },
        C::Undefer { id } => TaskOp::Change { task: id, change: TaskChange::Undeferred },
        C::Close { id, reason, failed, verdict, duplicate } => TaskOp::Change {
            task: id,
            change: TaskChange::Closed {
                resolution: if failed { ants_proto::Resolution::Failed } else { ants_proto::Resolution::Done },
                verdict,
                duplicate: duplicate.terms(&reason, human, Utc::now()),
                reason,
            },
        },
        C::Reopen { id, reason } => TaskOp::Change { task: id, change: TaskChange::Reopened { reason } },
        C::Accept { id } => TaskOp::Change { task: id, change: TaskChange::Accepted },
        C::SupplyInput { id: task_id, input, wait_revision } => {
            let task = client.task(&task_id).await?.context("task not found")?;
            let mut request = TaskRequest::supply_input(
                &ants_proto::Requester::Human(human.clone()),
                &task.task,
                wait_revision,
                input,
            )?;
            request.id = id;
            let outcome = outcome_value(client.ask_task(&request).await?)?;
            if let TaskOutcome::Applied { task, .. } = &outcome {
                let line = match client.task(task).await? {
                    Some(stored) => ants_tui::tasks::line(&stored.task),
                    None => task.to_string(),
                };
                return Ok(exec::Done::line(line));
            }
            return said(outcome);
        }
        C::Handoff { id, target, pr } => {
            result(client, id, pr, ants_proto::ResultAction::Handoff { task: target }).await?
        }
        C::Hold { id, reason, until, pr } => {
            result(client, id, pr, ants_proto::ResultAction::Hold { reason, until }).await?
        }
        C::Resume { id, pr } => result(client, id, pr, ants_proto::ResultAction::Resume).await?,
        C::Abandon { id, reason, pr } => result(client, id, pr, ants_proto::ResultAction::Abandon { reason }).await?,
        _ => bail!("not a task change"),
    };
    ask(api, base, human, id, op).await
}

async fn resolve(api: &HttpApi, base: &str, human: &UserId, name: UserId) -> Result<ants_proto::Assignee> {
    let directory = client(api, base, human).teams().await?.directory;
    let humans: ants_proto::api::Page<ants_proto::HumanEntry> = get(api, base, "humans?limit=1000").await?;
    let mut known = ants_proto::Humans::default();
    for entry in humans.items {
        known.add(&entry.human.to_string(), entry)?;
    }
    Ok(ants_tui::tasks::Who::Named(name).resolve(&directory, &known))
}

async fn result(
    client: &ants_client::client::Client,
    id: TaskId,
    pr: Option<String>,
    action: ants_proto::ResultAction,
) -> Result<TaskOp> {
    let url = match pr {
        Some(url) => url,
        None => client
            .task(&id)
            .await?
            .and_then(|task| task.task.unlanded_result().map(str::to_owned))
            .with_context(|| format!("task {id} has no unlanded result; name one with --pr"))?,
    };
    Ok(TaskOp::Change { task: id, change: TaskChange::ResultResponsibility { url, action } })
}

async fn board_command(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    command: cmd::board::BoardCommand,
) -> Result<exec::Done> {
    use cmd::board::BoardCommand as C;
    let (method, tail, body) = match command {
        C::List { json } => {
            let boards: Vec<Board> = all(api, base, "boards").await?;
            return if json {
                said(boards)
            } else {
                let (_, set) = task_set(&client(api, base, human)).await?;
                Ok(page(
                    format!("{} boards", boards.len()),
                    vec![ants_tui::tasks::board_table(&boards, &set, Utc::now())],
                    Vec::new(),
                ))
            };
        }
        C::Show { prefix, json, .. } => return board_show(api, base, human, &prefix, json).await,
        C::Blockers { prefix, json } => {
            let evidence = review_evidence(api, base, human, prefix.as_ref(), None).await?;
            return if json {
                evidence_only(&evidence)
            } else {
                Ok(page("all ants printed".into(), blockers(&evidence), evidence_warning(&evidence)))
            };
        }
        C::Create { prefix, title, team, owner, description, reviews, channel } => (
            "POST",
            "boards".into(),
            Some(BoardWrite {
                prefix: Some(prefix),
                title: Some(title),
                team: Some(team),
                owner,
                description: description.map(Some),
                reviews: (!reviews.is_empty()).then_some(Some(reviews)),
                channel: channel.map(Some),
            }),
        ),
        C::Set {
            prefix,
            title,
            team,
            owner,
            description,
            no_description,
            reviews,
            no_reviews,
            channel,
            no_channel,
        } => (
            "PUT",
            format!("boards/{prefix}"),
            Some(BoardWrite {
                prefix: None,
                title,
                team,
                owner,
                description: if no_description { Some(None) } else { description.map(Some) },
                reviews: if no_reviews {
                    Some(None)
                } else if !reviews.is_empty() {
                    Some(Some(reviews))
                } else {
                    None
                },
                channel: if no_channel { Some(None) } else { channel.map(Some) },
            }),
        ),
        C::Pause { prefix } => ("POST", format!("boards/{prefix}/pause"), None),
        C::Resume { prefix } => ("POST", format!("boards/{prefix}/resume"), None),
    };
    board_write(api, base, id, method, &tail, body).await
}

async fn board_show(api: &HttpApi, base: &str, human: &UserId, prefix: &BoardPrefix, json: bool) -> Result<exec::Done> {
    let board: Board = get(api, base, &format!("boards/{prefix}")).await?;
    let tasks: Vec<Task> = all(api, base, &format!("boards/{prefix}/tasks")).await?;
    let evidence = review_evidence(api, base, human, Some(prefix), None).await?;
    if json {
        let mut value = with_evidence(&board, &evidence)?;
        value["board"] = serde_json::to_value(&board)?;
        value["tasks"] = serde_json::to_value(tasks)?;
        return Ok(exec::Done {
            line: board.title.clone(),
            page: Some(serde_json::to_string_pretty(&value)?),
            warnings: evidence_warning(&evidence),
            ..exec::Done::default()
        });
    }
    let (_, set) = task_set(&client(api, base, human)).await?;
    let client = client(api, base, human);
    let mut warnings = evidence_warning(&evidence);
    let directory = match client.teams().await {
        Ok(directory) => directory.directory,
        Err(error) => {
            warnings.push(format!("board team directory unavailable: {error:#}"));
            ants_proto::TeamDirectory::default()
        }
    };
    let colony = colony(&client, &mut warnings).await;
    let questions = board_questions(&client, prefix, &mut warnings).await;
    let mut queue = Vec::new();
    for holder in ants_client::blockers::holders(&set) {
        match all::<TaskDue>(api, base, &format!("queue/{holder}")).await {
            Ok(due) => queue.extend(due),
            Err(error) => warnings.push(format!("board queue for {holder} unavailable: {error:#}")),
        }
    }
    let now = Utc::now();
    let view = ants_tui::tasks::BoardView::of(&board, &set, &directory, now)
        .with_questions(&set, &questions)
        .with_queue(&queue)
        .with_caps(&colony, now)
        .with_resumes(&set, &colony, now)
        .with_blockers(&evidence.blockers);
    Ok(exec::Done { line: board.title, page: Some(view.text(now)), warnings, ..exec::Done::default() })
}

async fn board_write(
    api: &HttpApi,
    base: &str,
    id: Uuid,
    method: &str,
    tail: &str,
    body: Option<BoardWrite>,
) -> Result<exec::Done> {
    let mut req = request(method, path(base, tail), body, Some(&id.to_string()))?;
    if method == "PUT" || tail.ends_with("/pause") || tail.ends_with("/resume") {
        let board = tail.split('/').take(2).collect::<Vec<_>>().join("/");
        let answer = api.call(request("GET", path(base, &board), None::<()>, None)?).await?;
        if let Some(etag) = answer.header_value("etag") {
            req = req.header("If-Match", etag);
        }
    }
    let board: Board = serde_json::from_value(call(api, req).await?)?;
    let line = ants_tui::tasks::board_line(&board);
    let line = if method == "POST" && tail == "boards" {
        format!("created {line}")
    } else if tail.ends_with("/pause") {
        format!(
            "paused board {}: no new attempt starts on it (the keeper refuses each from now, the queue offers none within a minute); live attempts go on",
            board.prefix
        )
    } else if tail.ends_with("/resume") {
        format!("resumed board {}: its ready tasks are due again within a minute", board.prefix)
    } else {
        line
    };
    Ok(exec::Done::line(line))
}

async fn milestone_command(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    command: cmd::milestone::MilestoneCommand,
) -> Result<exec::Done> {
    match command.ask(human, Utc::now()).map_err(anyhow::Error::msg)? {
        cmd::milestone::Ask::Change(op) => ask(api, base, human, id, op).await,
        cmd::milestone::Ask::Read(op) => {
            let answer = client(api, base, human).read_tasks(op).await?;
            if let TaskReadOutcome::Denied(denial) = answer {
                bail!("{denial}");
            }
            let lines = match &answer {
                TaskReadOutcome::Milestones(value) => ants_tui::milestones::render::list(value),
                TaskReadOutcome::Milestone(value) => ants_tui::milestones::render::show(value),
                TaskReadOutcome::RemovalPreview(value) => ants_tui::milestones::render::preview(value),
                TaskReadOutcome::TaskWhy(value) => ants_tui::milestones::render::why(value),
                _ => return said(answer),
            };
            Ok(page(lines.first().cloned().unwrap_or_default(), lines, Vec::new()))
        }
    }
}

pub(super) async fn trail_command(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    job: ants_tui::trail::Job,
) -> Result<exec::Done> {
    use ants_tui::trail::Job as J;
    let encoded = ants_proto::api::encode_query;
    match job {
        J::List => {
            let trails: Vec<ants_proto::SavedTrail> = all(api, base, "trails").await?;
            Ok(exec::Done {
                line: format!("{} saved trails", trails.len()),
                page: Some(
                    trails
                        .iter()
                        .map(|trail| format!("{} {}", trail.name, trail.description))
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                ..exec::Done::default()
            })
        }
        J::Show(what) => trail_show(api, base, human, what).await,
        J::Tips(args) => {
            if let Some(tip) = args.retire {
                let body = ants_proto::api::TipRetireRequest { writer: args.writer };
                let tip: ants_proto::TrailTip = serde_json::from_value(
                    call(
                        api,
                        request(
                            "POST",
                            path(
                                base,
                                &format!(
                                    "trails/{}/tips/{}/retire",
                                    encoded(args.name.as_str()),
                                    encoded(tip.as_str())
                                ),
                            ),
                            Some(body),
                            Some(&id.to_string()),
                        )?,
                    )
                    .await?,
                )?;
                return Ok(exec::Done::line(format!(
                    "retired tip {} of trail {}, left by {} {} ago: {}",
                    tip.id,
                    tip.trail,
                    tip.writer,
                    ants_tui::text::short(ants_tui::text::since(tip.written_at, Utc::now())),
                    ants_proto::one_line(&tip.text, 60)
                )));
            }
            let shown = client(api, base, human).trail_tips(&args.name, args.key.as_deref(), args.all).await?;
            Ok(page(
                format!("{} tips", shown.len()),
                vec![ants_tui::trails::tips::render(&shown, &args.name, args.key.as_deref(), args.all, Utc::now())],
                Vec::new(),
            ))
        }
        J::Runs => {
            let runs: Vec<ants_proto::TrailRun> = all(api, base, "trail-runs").await?;
            trail_runs(api, base, runs).await
        }
        other => trail_action(api, base, human, id, other).await,
    }
}

async fn trail_show(api: &HttpApi, base: &str, human: &UserId, what: ants_tui::trails::Shown) -> Result<exec::Done> {
    let encoded = ants_proto::api::encode_query;
    let (tail, line) = match what {
        ants_tui::trails::Shown::Trail(name) => (format!("trails/{}", encoded(name.as_str())), name.to_string()),
        ants_tui::trails::Shown::Run(run) => (format!("trail-runs/{}", encoded(run.as_str())), run.to_string()),
        ants_tui::trails::Shown::Pick(pick) => {
            let run = pick_run(api, base, &pick).await?;
            (format!("trail-runs/{}", encoded(run.run.as_str())), run.run.to_string())
        }
    };
    let value = call(api, request("GET", path(base, &tail), None::<()>, None)?).await?;
    let mut warnings = Vec::new();
    let page = if tail.starts_with("trails/") {
        let saved: ants_proto::SavedTrail = serde_json::from_value(value)?;
        let mut page = ants_tui::trails::saved::render(&saved, Utc::now());
        match all::<ants_proto::TrailRating>(api, base, &format!("{tail}/ratings")).await {
            Ok(ratings) => {
                let mut summary = ants_proto::RatingSummary::default();
                for rating in ratings {
                    summary.add(rating);
                }
                if summary.counts.total() > 0 {
                    page.push_str(&ants_tui::trails::ratings::section(&summary, Utc::now()));
                }
            }
            Err(error) => warnings.push(format!("trail ratings unavailable: {error:#}")),
        }
        page
    } else {
        let run: ants_proto::TrailRun = serde_json::from_value(value)?;
        let client = client(api, base, human);
        let journal = match client.trail_journal(&run.run).await {
            Ok(Some(journal)) => journal,
            Ok(None) => {
                warnings.push("run journal unavailable: service route not found".into());
                Vec::new()
            }
            Err(error) => {
                warnings.push(format!("run journal unavailable: {error}"));
                Vec::new()
            }
        };
        let pending = match client.trail_pending(&run.run).await {
            Ok(Some(pending)) => Some(pending),
            Ok(None) => {
                warnings.push("pending calls unavailable: service route not found".into());
                None
            }
            Err(error) => {
                warnings.push(format!("pending calls unavailable: {error}"));
                None
            }
        };
        let empty = ants_proto::api::TrailRunPending::default();
        let calls = pending.as_ref().unwrap_or(&empty);
        let children = match client.trail_children(&run.run).await {
            Ok(Some(children)) => children,
            Ok(None) => {
                warnings.push("run children unavailable: service route not found".into());
                Vec::new()
            }
            Err(error) => {
                warnings.push(format!("run children unavailable: {error}"));
                Vec::new()
            }
        };
        let ratings = trail_run_ratings(api, base, &run, &mut warnings).await;
        let navigation = trail_navigation(&run, pending.as_ref(), &mut warnings);
        let spend = match trail_spend(api, base, &run, &journal, &calls.pending).await {
            Ok(spend) => Some(ants_tui::trails::runs::spent(&spend)),
            Err(error) => {
                warnings.push(format!("run spend unavailable: {error:#}"));
                None
            }
        };
        ants_tui::trails::runs::render(
            ants_tui::trails::runs::Detail {
                run: &run,
                pending: &calls.pending,
                queued: &calls.queued,
                journal: &journal,
                children: &children,
                ratings: &ratings,
                navigation: navigation.as_ref(),
                spend: spend.as_deref(),
            },
            Utc::now(),
        )
    };
    Ok(exec::Done { line, page: Some(page), warnings, ..exec::Done::default() })
}

async fn trail_run_ratings(
    api: &HttpApi,
    base: &str,
    run: &ants_proto::TrailRun,
    warnings: &mut Vec<String>,
) -> Vec<ants_proto::TrailRating> {
    let mut ratings = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for (trail, _) in ants_proto::route_trails(run) {
        if !seen.insert(trail.clone()) {
            continue;
        }
        let tail = format!("trails/{}/ratings", ants_proto::api::encode_query(trail.as_str()));
        match all::<ants_proto::TrailRating>(api, base, &tail).await {
            Ok(found) => {
                ratings.extend(
                    found.into_iter().filter(|rating| rating.run == run.run && rating.conductor == run.conductor),
                );
            }
            Err(error) => warnings.push(format!("ratings unavailable for {trail}: {error:#}")),
        }
    }
    ratings.sort_by(|a, b| a.trail.cmp(&b.trail));
    ratings
}

fn trail_navigation(
    run: &ants_proto::TrailRun,
    pending: Option<&ants_proto::api::TrailRunPending>,
    warnings: &mut Vec<String>,
) -> Option<ants_proto::NavigationWait> {
    let navigation = ants_proto::NavigationWait::of(run, pending.map_or(&[][..], |pending| &pending.changes))
        .filter(|_| !run.finished());
    if let Some(wait) = &navigation
        && wait.navigation.kind == ants_proto::NavigationKind::Request
        && wait.change.is_none()
    {
        if pending.is_none() {
            warnings.push("route change details unavailable: pending calls could not be read".into());
        } else if let Some(call) = wait.navigation.call {
            warnings.push(format!("route change details unavailable: no held change for call {call}"));
        }
    }
    navigation
}

async fn trail_spend(
    api: &HttpApi,
    base: &str,
    run: &ants_proto::TrailRun,
    journal: &[ants_proto::JournalEntry],
    pending: &[ants_proto::PendingCall],
) -> Result<ants_tui::trails::runs::RunSpend> {
    let found: ants_proto::api::ThreadTrailRuns =
        get(api, base, &format!("threads/{}/trail-runs", run.thread)).await.context("step threads unavailable")?;
    let root = found
        .items
        .into_iter()
        .find(|item| item.thread == run.thread)
        .ok_or_else(|| anyhow::anyhow!("step threads unavailable: service omitted the run's thread"))?;
    let mut threads = std::collections::BTreeSet::new();
    let mut asked = std::collections::BTreeSet::new();
    for step in root.steps.into_iter().filter(|step| step.run == run.run && step.conductor == run.conductor) {
        if ants_tui::trails::runs::step_to_ant(step.call, &step.to, run.owner.as_ref(), journal, pending) {
            asked.insert(step.to);
        }
        threads.insert(step.thread);
    }
    let mut spent = std::collections::HashMap::new();
    for thread in threads {
        let reports: Vec<ants_proto::api::ThreadSpendReport> = all(api, base, &format!("spend?thread={thread}"))
            .await
            .with_context(|| format!("thread {thread} unavailable"))?;
        spent.insert(thread, reports.into_iter().map(|report| (report.ant, report.total)).collect());
    }
    Ok(ants_tui::trails::runs::run_spend(&spent, &asked))
}

async fn trail_runs(api: &HttpApi, base: &str, runs: Vec<ants_proto::TrailRun>) -> Result<exec::Done> {
    let mut ratings =
        std::collections::HashMap::<ants_proto::RunId, Vec<(ants_proto::TrailName, ants_proto::RatingOutcome)>>::new();
    let mut warnings = Vec::new();
    if runs.iter().any(|run| run.first_trail().is_none()) {
        warnings.push("ratings unavailable for inline runs: HTTP exposes ratings by saved trail".into());
    }
    let trails = runs
        .iter()
        .flat_map(ants_proto::route_trails)
        .map(|(trail, _)| trail)
        .collect::<std::collections::BTreeSet<_>>();
    for trail in trails {
        let path = format!("trails/{}/ratings", ants_proto::api::encode_query(trail.as_str()));
        match all::<ants_proto::TrailRating>(api, base, &path).await {
            Ok(found) => {
                for rating in found {
                    if runs.iter().any(|run| run.run == rating.run && run.conductor == rating.conductor) {
                        ratings.entry(rating.run).or_default().push((rating.trail, rating.outcome));
                    }
                }
            }
            Err(error) => warnings.push(format!("ratings unavailable for {trail}: {error:#}")),
        }
    }
    for rated in ratings.values_mut() {
        rated.sort_by(|(a, _), (b, _)| a.cmp(b));
    }
    let rows = ants_tui::trails::runs::table_with(
        &runs,
        Utc::now(),
        Some(&|run| {
            let rated = ratings.get(&run.run).map_or(&[][..], Vec::as_slice);
            match rated {
                [] => "-".into(),
                [(_, outcome)] => outcome.to_string(),
                several => {
                    several.iter().map(|(trail, outcome)| format!("{trail} {outcome}")).collect::<Vec<_>>().join(", ")
                }
            }
        }),
    );
    Ok(page(format!("{} runs", runs.len()), vec![rows], warnings))
}

async fn trail_action(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    job: ants_tui::trail::Job,
) -> Result<exec::Done> {
    use ants_tui::trail::Job as J;
    let encoded = ants_proto::api::encode_query;
    match job {
        J::Plan { source, conductor, args, limits, thread } => {
            let (plan, conductor) = match source {
                ants_tui::trail::Source::Goal(goal) => (ants_tui::trails::start::goal_plan(&goal)?, conductor),
                ants_tui::trail::Source::Saved(name) => {
                    let saved: ants_proto::SavedTrail =
                        get(api, base, &format!("trails/{}", encoded(name.as_str()))).await?;
                    (
                        ants_tui::trails::start::Plan {
                            name: saved.name.to_string(),
                            from: "saved for the colony".into(),
                            description: saved.description,
                            phases: saved.phases,
                            source: ants_proto::TrailSource::Saved(name),
                        },
                        conductor,
                    )
                }
            };
            let conductor = match conductor {
                Some(conductor) => conductor,
                None => {
                    let standing: ants_proto::api::AssistantStanding =
                        get(api, base, &format!("assistants/{human}")).await?;
                    ants_client::sending::unaddressed(human, standing.verified.then_some(standing.assistant).flatten())
                        .to
                }
            };
            let summary = ants_tui::trails::start::summary(&plan, &conductor, thread.as_ref(), &limits);
            let start = ants_tui::trails::start::Start {
                source: plan.source,
                args: args.unwrap_or(serde_json::Value::Null),
                conductor,
                thread: thread.unwrap_or_else(ants_proto::ThreadId::generate),
                limits,
            };
            Ok(exec::Done {
                line: format!("run on {}: y starts it", start.conductor),
                planned: Some(Box::new(ants_tui::trail::Planned { summary, start })),
                ..exec::Done::default()
            })
        }
        J::Start(start) => {
            let action = ants_proto::TrailAction::Start {
                trail: start.source.clone(),
                args: start.args.clone(),
                thread: start.thread.clone(),
                limits: start.limits,
            };
            let reply = trail_request(api, base, human, id, &start.conductor, "trail-runs", action).await?;
            if let ants_proto::TrailOutcome::Started { run } = reply.outcome {
                return Ok(exec::Done {
                    line: start.started(&run),
                    open: Some(start.thread.clone()),
                    ..exec::Done::default()
                });
            }
            said(reply.outcome)
        }
        J::Stop(pick) => {
            let run = pick_run(api, base, &pick).await?;
            let action = ants_proto::TrailAction::Stop { run: run.run.clone() };
            let reply = trail_request(
                api,
                base,
                human,
                id,
                &run.conductor,
                &format!("trail-runs/{}/stop", encoded(run.run.as_str())),
                action,
            )
            .await?;
            trail_outcome(&run, reply.outcome)
        }
        J::Resume { run: pick, limits } => trail_resume(api, base, human, id, &pick, limits).await,
        other => trail_map(api, base, human, id, other).await,
    }
}

async fn trail_resume(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    pick: &ants_tui::trails::runs::Pick,
    limits: ants_tui::trails::LimitArgs,
) -> Result<exec::Done> {
    let run = pick_run(api, base, pick).await?;
    let chosen = limits.given().then(|| limits.over(run.limits)).transpose()?;
    let action = ants_proto::TrailAction::Resume { run: run.run.clone(), limits: chosen };
    let tail = format!("trail-runs/{}/resume", ants_proto::api::encode_query(run.run.as_str()));
    let reply = trail_request(api, base, human, id, &run.conductor, &tail, action).await?;
    let mut done = trail_outcome(&run, reply.outcome)?;
    if let Some(chosen) = chosen {
        use std::fmt::Write as _;
        let _ = write!(done.line, " under {}", ants_tui::trails::start::limits_line(&chosen));
    }
    Ok(done)
}

async fn trail_map(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    job: ants_tui::trail::Job,
) -> Result<exec::Done> {
    use ants_tui::trail::Job as J;
    let encoded = ants_proto::api::encode_query;
    match job {
        J::Map(args) => trail_map_read(api, base, human, args).await,
        J::Mark(command) => trail_mark(api, base, id, command).await,
        J::Place(command) => {
            use ants_tui::trails::map::PlaceCommand;
            let (place, action, why) = match command {
                PlaceCommand::Retire { place, why } => (place, "retire", why),
                PlaceCommand::Restore { place } => (place, "restore", None),
            };
            let body = ants_proto::api::TrailMapPlaceActionRequest { retired: None, why };
            let retired: ants_proto::api::TrailMapPlaceReply = serde_json::from_value(
                call(
                    api,
                    request(
                        "POST",
                        path(base, &format!("trail-map/places/{}/{action}", encoded(&place.to_string()))),
                        Some(body),
                        Some(&id.to_string()),
                    )?,
                )
                .await?,
            )?;
            let line = match retired.retired {
                Some(_) => format!("retired place {place}: searches and navigators no longer offer it"),
                None => format!("restored place {place}: searches and navigators offer it again"),
            };
            Ok(exec::Done::line(line))
        }
        J::Credit { run: pick, outcome, why } => {
            let run = pick_run(api, base, &pick).await?;
            let action = ants_proto::TrailAction::Credit { run: run.run.clone(), outcome, why };
            let reply = trail_request(
                api,
                base,
                human,
                id,
                &run.conductor,
                &format!("trail-runs/{}/credit", encoded(run.run.as_str())),
                action,
            )
            .await?;
            let mut done = trail_outcome(&run, reply.outcome)?;
            done.line = format!(
                "credited run {} of {} {outcome} on the trail map: a human's credit, outweighing the conductor's rating and its task's outcome",
                run.run, run.conductor
            );
            Ok(done)
        }
        _ => bail!("not a trail map command"),
    }
}

async fn trail_map_read(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    args: ants_tui::trails::map::MapArgs,
) -> Result<exec::Done> {
    let map = trail_map_page(api, base, &args).await?;
    // A saved trail can drop a waypoint while its map edges remain; only the selected place needs a place read.
    let saved = all::<ants_proto::SavedTrail>(api, base, "trails").await;
    let evidence = trail_map_evidence(&client(api, base, human), &args, &map.edges, saved).await;
    let edges = map
        .edges
        .into_iter()
        .map(|edge| ants_client::trails::map::Listed { summary: edge.summary, id: edge.id, rate: edge.rate })
        .collect::<Vec<_>>();
    let shown = ants_tui::trails::map::Shown {
        args: &args,
        edges: &edges,
        retired: &map.retired,
        places: &evidence.places,
        tips: &evidence.tips,
        proposals: &evidence.proposals,
    };
    Ok(page(shown.summary(), vec![ants_tui::trails::map::render(&shown, Utc::now())], evidence.warnings))
}

#[derive(Default)]
struct TrailMapEvidence {
    places: Vec<(ants_proto::Place, String)>,
    tips: Vec<[String; 4]>,
    proposals: Vec<ants_client::trails::map::proposals::Proposed>,
    warnings: Vec<String>,
}

async fn trail_map_evidence(
    client: &ants_client::client::Client,
    args: &ants_tui::trails::map::MapArgs,
    edges: &[ants_proto::api::TrailMapEdge],
    saved: Result<Vec<ants_proto::SavedTrail>>,
) -> TrailMapEvidence {
    let mut evidence = TrailMapEvidence::default();
    let saved_available = saved.is_ok();
    match saved {
        Ok(saved) => {
            evidence.places = saved
                .iter()
                .flat_map(|trail| ants_proto::trail_places(&trail.name, &trail.description, &trail.places))
                .collect();
        }
        Err(error) => {
            evidence.warnings.push(format!("saved trail places unavailable: {error:#}"));
            let places = edges
                .iter()
                .flat_map(|edge| edge.summary.edge.from.iter().chain([&edge.summary.edge.to]))
                .chain(args.place.as_ref().and_then(ants_client::trails::map::Leaving::place));
            for place in places {
                evidence.places.push((place.clone(), "unavailable".into()));
            }
        }
    }
    match client.trail_map_proposals(args.place.as_ref(), args.outcome.as_deref()).await {
        Ok(proposals) => {
            evidence.proposals = proposals
                .into_iter()
                .map(|item| ants_client::trails::map::proposals::Proposed {
                    ant: item.ant,
                    dream: item.dream,
                    proposal: item.proposal,
                })
                .collect();
        }
        Err(error) => evidence.warnings.push(format!("trail map proposals unavailable: {error}")),
    }
    if let Some(place) = args.place.as_ref().and_then(ants_client::trails::map::Leaving::place) {
        match client.trail_map_place(place, args.outcome.as_deref()).await {
            Ok(Some(detail)) => {
                if let Some((_, description)) = evidence.places.iter_mut().find(|(known, _)| known == place) {
                    if !saved_available {
                        *description = detail.description;
                    }
                } else {
                    evidence.places.push((place.clone(), detail.description));
                }
                evidence.tips = trail_map_fork_tips(client, place, detail.tips, &mut evidence.warnings).await;
            }
            Ok(None) => {
                if saved_available && evidence.places.iter().any(|(known, _)| known == place) {
                    evidence.warnings.push(format!("fork tips for {place} unavailable: service route not found"));
                }
            }
            Err(error) => {
                evidence.warnings.push(format!("map place {place} unavailable: {error}"));
                if !evidence.places.iter().any(|(known, _)| known == place) {
                    evidence.places.push((place.clone(), "unavailable".into()));
                }
            }
        }
    }
    if !saved_available {
        for place in evidence.proposals.iter().flat_map(|proposed| &proposed.proposal.places) {
            if !evidence.places.iter().any(|(known, _)| known.trail == place.trail) {
                evidence.places.push((place.clone(), "unavailable".into()));
            }
        }
    }
    evidence
}

async fn trail_map_fork_tips(
    client: &ants_client::client::Client,
    place: &ants_proto::Place,
    tips: Vec<ants_proto::TrailTip>,
    warnings: &mut Vec<String>,
) -> Vec<[String; 4]> {
    if tips.is_empty() {
        return Vec::new();
    }
    let key = ants_proto::fork_tip_key(place);
    let ranked = match client.trail_tips(&place.trail, Some(&key), false).await {
        Ok(ranked) => Some(ranked),
        Err(error) => {
            warnings.push(format!("fork tip votes for {place} unavailable: {error}"));
            None
        }
    };
    tips.into_iter()
        .map(|tip| {
            let votes = match &ranked {
                Some(ranked) => {
                    match ranked.iter().find(|ranked| ranked.tip.id == tip.id && ranked.tip.writer == tip.writer) {
                        Some(ranked) => format!("+{} ~{} !{}", ranked.helpful, ranked.stale, ranked.wrong),
                        None => {
                            warnings.push(format!(
                                "fork tip votes for {place} unavailable: tip {} by {} missing from ranked tips",
                                tip.id, tip.writer
                            ));
                            "-".into()
                        }
                    }
                }
                None => "-".into(),
            };
            [tip.id.to_string(), tip.writer.to_string(), votes, ants_proto::one_line(&tip.text, 100)]
        })
        .collect()
}

async fn trail_map_page(
    api: &HttpApi,
    base: &str,
    args: &ants_tui::trails::map::MapArgs,
) -> Result<ants_proto::api::TrailMapPage> {
    let encoded = ants_proto::api::encode_query;
    let mut tail = "trail-map".to_owned();
    if let Some(place) = &args.place {
        tail = format!("{tail}?from={}", encoded(&place.to_string()));
    }
    if let Some(outcome) = &args.outcome {
        let separator = if args.place.is_some() { '&' } else { '?' };
        tail = format!("{tail}{separator}outcome={}", encoded(outcome));
    }
    let mut cursor: Option<String> = None;
    let mut seen = std::collections::BTreeSet::new();
    let mut edges = Vec::new();
    let mut retired = Vec::new();
    loop {
        let path = match &cursor {
            Some(cursor) => {
                let separator = if tail.contains('?') { '&' } else { '?' };
                format!("{tail}{separator}cursor={}", ants_proto::api::encode_query(cursor))
            }
            None => tail.to_owned(),
        };
        let page: ants_proto::api::TrailMapPage = get(api, base, &path).await?;
        edges.extend(page.edges);
        for place in page.retired {
            if !retired.iter().any(|known: &ants_proto::PlaceRetired| known.place == place.place) {
                retired.push(place);
            }
        }
        if page.next_cursor.as_ref().is_some_and(|next| !seen.insert(next.clone())) {
            bail!("trail map repeated a cursor");
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    Ok(ants_proto::api::TrailMapPage { items: edges.clone(), edges, retired, next_cursor: None })
}

async fn trail_mark(
    api: &HttpApi,
    base: &str,
    id: Uuid,
    command: ants_tui::trails::map::MapCommand,
) -> Result<exec::Done> {
    use ants_tui::trails::map::MapCommand;
    let encoded = ants_proto::api::encode_query;
    let (edge, mark, why) = match command {
        MapCommand::Pin { edge, why } => (edge, Some(ants_proto::EdgeMark::Pinned), why),
        MapCommand::Ban { edge, why } => (edge, Some(ants_proto::EdgeMark::Banned), why),
        MapCommand::Unpin { edge } => (edge, None, None),
    };
    let (tail, body) = if let Some(to) = edge.to {
        let from = edge.edge.parse::<ants_client::trails::map::Leaving>().map_err(anyhow::Error::msg)?;
        let from = match from {
            ants_client::trails::map::Leaving::Start => Some(ants_proto::api::TrailMapSelector::Name("start".into())),
            ants_client::trails::map::Leaving::Place(place) => Some(ants_proto::api::TrailMapSelector::Place(place)),
        };
        (
            "trail-map/edges".into(),
            ants_proto::api::TrailMapMarkRequest {
                edge: None,
                from,
                to: Some(ants_proto::api::TrailMapSelector::Place(to)),
                outcome: edge.outcome,
                mark,
                why,
            },
        )
    } else {
        (
            format!("trail-map/edges/{}", encoded(&edge.edge)),
            ants_proto::api::TrailMapMarkRequest { edge: None, from: None, to: None, outcome: None, mark, why },
        )
    };
    let method = if tail == "trail-map/edges" { "POST" } else { "PUT" };
    let marked: ants_proto::api::TrailMapMarkReply = serde_json::from_value(
        call(api, request(method, path(base, &tail), Some(body), Some(&id.to_string()))?).await?,
    )?;
    let line = match marked.mark.as_ref() {
        Some(mark) => match mark.mark {
            ants_proto::EdgeMark::Pinned => {
                format!("pinned edge {} ({}): searches and navigators rank it first", marked.edge, marked.id)
            }
            ants_proto::EdgeMark::Banned => {
                format!("banned edge {} ({}): searches and navigators rank it last", marked.edge, marked.id)
            }
        },
        None => format!("edge {} ({}) is neither pinned nor banned", marked.edge, marked.id),
    };
    Ok(exec::Done::line(line))
}

fn trail_outcome(run: &ants_proto::TrailRun, outcome: ants_proto::TrailOutcome) -> Result<exec::Done> {
    use ants_proto::TrailOutcome as O;
    match outcome {
        O::Stopped { run: id, waiting } => {
            let mut lines = vec![format!(
                "stopped run {id} on {}: no further step goes out until `ants trail resume {id}`, which sends the steps waited on anew",
                run.conductor
            )];
            if !waiting.is_empty() {
                lines.push("steps still waiting at other ants (queued: withdraw; running: cancel):".into());
                lines.extend(waiting.iter().map(|step| format!("  {}", step.line())));
            }
            Ok(ants_tui::assistant::said(lines, "ants trail stop"))
        }
        O::Stopping { run: id } => Ok(exec::Done::line(format!(
            "stop of run {id} pending on {}: its script computes, and the run stops once that pass ends; `ants trail stop {id}` then lists the steps still waiting at other ants",
            run.conductor
        ))),
        O::Resumed { run: id } => Ok(exec::Done::line(format!("resumed run {id} on {}", run.conductor))),
        O::Credited { run: id } => Ok(exec::Done::line(format!(
            "credited run {id} of {} on the trail map: a human's credit, outweighing the conductor's rating and its task's outcome",
            run.conductor
        ))),
        other => said(other),
    }
}

async fn pick_run(api: &HttpApi, base: &str, pick: &ants_tui::trails::runs::Pick) -> Result<ants_proto::TrailRun> {
    let mut cursor = None;
    let mut found = None;
    loop {
        let tail = cursor.as_ref().map_or_else(
            || "trail-runs".to_owned(),
            |cursor: &String| format!("trail-runs?cursor={}", ants_proto::api::encode_query(cursor)),
        );
        let runs: ants_proto::api::Page<ants_proto::TrailRun> = get(api, base, &tail).await?;
        for run in runs.items.into_iter().filter(|run| pick.starts(&run.run)) {
            if found.is_some() {
                bail!("run {pick} is ambiguous");
            }
            found = Some(run);
        }
        match runs.next_cursor {
            Some(next) if cursor.as_ref() != Some(&next) => cursor = Some(next),
            Some(_) => bail!("trail runs repeated a cursor"),
            None => break,
        }
    }
    found.with_context(|| format!("no run {pick}"))
}

async fn trail_request(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    id: Uuid,
    ant: &UserId,
    tail: &str,
    action: ants_proto::TrailAction,
) -> Result<ants_proto::TrailReply> {
    let request = ants_proto::TrailRequest { id, ant: ant.clone(), by: human.clone(), sent_at: Utc::now(), action };
    let value = call(api, request_http("POST", base, tail, Some(request), Some(&id.to_string()))?).await?;
    let reply: ants_proto::TrailReply = serde_json::from_value(value)?;
    match &reply.outcome {
        ants_proto::TrailOutcome::Refused { error } => bail!("{error}"),
        _ => Ok(reply),
    }
}

fn request_http(
    method: &str,
    base: &str,
    tail: &str,
    body: Option<impl Serialize>,
    key: Option<&str>,
) -> Result<ants_client::api::HttpRequest> {
    request(method, path(base, tail), body, key)
}
