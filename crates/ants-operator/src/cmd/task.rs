//! `ants task`: create, show, list and change the tasks of the boards as a human, each change asked of the keeper in
//! `ants signer` ([`crate::tasks::asker`]); which tasks are ready and why the others are not read from the task log
//! with [`ants_proto::TaskSet`], the rule every reader shares. Nothing here starts an attempt: an ant's daemon starts
//! the tasks due to it ([`ants_daemon::tasks::dispatch`]).

use ants_daemon::tasks::Stores;
use ants_daemon::tasks::keeper::Asker;
use ants_proto::{
    DepKind, Dependency, Link, MilestoneId, MilestoneOp, Requester, Resolution, ResultAction, TaskChange, TaskDraft,
    TaskId, TaskOp, TaskOutcome, TaskReadOp, TaskReadOutcome, TaskRefusal, TaskRequest, TaskState, TeamDirectory,
    UserId,
};
use anyhow::{Context as _, Result, bail};
use chrono::{DateTime, Utc};

use crate::connection::Nats;
use crate::messages::questions;
use crate::people::humans;
use crate::tasks::{self};
pub(crate) use ants_tui::cmd::task::{CreateArgs, Filter, TaskCommand};

pub(crate) async fn run(nats: &Nats<'_>, command: TaskCommand) -> Result<()> {
    for line in Box::pin(exec(nats, command)).await? {
        println!("{line}");
    }
    Ok(())
}

/// What `command` prints, a line each.
pub(crate) async fn exec(nats: &Nats<'_>, command: TaskCommand) -> Result<Vec<String>> {
    let (client, js) = nats.connect("ants-cli").await?;
    let stores = Stores::open(&js, nats.domain).await?;
    let now = Utc::now();
    let mut scope = None;
    let op = match command {
        TaskCommand::Show { id, json } => return show(nats, &client, &js, &stores, &id, json, now).await,
        TaskCommand::List { filter, all, state, json } => {
            return list(&js, &stores, filter, all, state, json, now).await;
        }
        TaskCommand::Ready { filter, json } => {
            let (_, read) = tasks::read_all(&stores).await?;
            let ready: Vec<_> = read.set.ready(now).into_iter().filter(|t| filter.keeps(t)).collect();
            let mut lines = unreadable(&read);
            if json {
                for task in ready {
                    lines.push(serde_json::to_string(task)?);
                }
            } else if ready.is_empty() {
                lines.push("no ready tasks".to_owned());
            } else {
                lines.push(tasks::table(&read.set, ready, &[], now));
            }
            return Ok(lines);
        }
        TaskCommand::Why { id, json } => return why(nats, &client, &js, &stores, &id, json, now).await,
        TaskCommand::History { id, json } => return history(&stores, id, json).await,
        TaskCommand::SupplyInput { id, input, wait_revision } => {
            let asker = tasks::asker(nats, &client, &js).await?;
            let admin = crate::admin::orders::Admin::proving(nats);
            return supply_input(&stores, &asker, &nats.me.id, admin.as_ref(), id, wait_revision, input).await;
        }
        TaskCommand::Create(mut args) => {
            scope = args.milestone.take();
            create_op(nats, &js, &stores, *args).await?
        }
        TaskCommand::Update(mut args) => {
            scope = args.milestone.take();
            let id = args.id.clone();
            match args.change() {
                Some(change) => TaskOp::Change { task: id, change },
                None => {
                    let asker = tasks::asker(nats, &client, &js).await?;
                    let milestone = scope.unwrap_or_else(|| unreachable!("clap asks for a change"));
                    return Ok(vec![scope_add(&asker, &nats.me.id, milestone, id).await?]);
                }
            }
        }
        TaskCommand::AddReference { id, label, url } => {
            TaskOp::Change { task: id, change: TaskChange::Linked { link: Link::Reference { label, url } } }
        }
        TaskCommand::RemoveReference { id, url } => {
            TaskOp::Change { task: id, change: TaskChange::ReferenceRemoved { url } }
        }
        TaskCommand::Assign { id, who, no_assignee: _, recoverable } => {
            let to = match who {
                Some(who) => Some(who.resolve(&directory(&stores).await?, &humans::load(&js, &nats.me).await)),
                None => None,
            };
            TaskOp::Change { task: id, change: TaskChange::Assigned { to, recoverable } }
        }
        TaskCommand::AddDependency { id, on, kind } => {
            TaskOp::Change { task: id, change: TaskChange::DependencyAdded { dep: Dependency { kind, on } } }
        }
        TaskCommand::RemoveDependency { id, on, kind } => {
            TaskOp::Change { task: id, change: TaskChange::DependencyRemoved { dep: Dependency { kind, on } } }
        }
        TaskCommand::Defer { id, until } => TaskOp::Change { task: id, change: TaskChange::Deferred { until } },
        TaskCommand::Undefer { id } => TaskOp::Change { task: id, change: TaskChange::Undeferred },
        TaskCommand::Close { id, reason, failed, verdict, duplicate } => {
            let resolution = if failed { Resolution::Failed } else { Resolution::Done };
            let duplicate = duplicate.terms(&reason, &nats.me.id, now);
            TaskOp::Change { task: id, change: TaskChange::Closed { resolution, reason, verdict, duplicate } }
        }
        TaskCommand::Reopen { id, reason } => TaskOp::Change { task: id, change: TaskChange::Reopened { reason } },
        TaskCommand::Accept { id } => TaskOp::Change { task: id, change: TaskChange::Accepted },
        TaskCommand::Handoff { id, target, pr } => {
            result_op(&stores, id, pr, ResultAction::Handoff { task: target }).await?
        }
        TaskCommand::Hold { id, reason, until, pr } => {
            result_op(&stores, id, pr, ResultAction::Hold { reason, until }).await?
        }
        TaskCommand::Resume { id, pr } => result_op(&stores, id, pr, ResultAction::Resume).await?,
        TaskCommand::Abandon { id, reason, pr } => result_op(&stores, id, pr, ResultAction::Abandon { reason }).await?,
    };
    let created = matches!(op, TaskOp::Create { .. });
    let asker = tasks::asker(nats, &client, &js).await?;
    let (id, _) = tasks::ask(&asker, &nats.me.id, op).await?;
    let line = match stores.task(&id).await? {
        Some(history) => tasks::line(&history.task),
        None => id.to_string(),
    };
    let line = if created { format!("created {line}") } else { line };
    let Some(milestone) = scope else { return Ok(vec![line]) };
    match scope_add(&asker, &nats.me.id, milestone, id).await {
        Ok(added) => Ok(vec![line, added]),
        Err(error) => Err(scope_failed(&line, &error)),
    }
}

async fn result_op(stores: &Stores, id: TaskId, pr: Option<String>, action: ResultAction) -> Result<TaskOp> {
    let url = match pr {
        Some(url) => url,
        None => stores
            .last(&id)
            .await?
            .and_then(|task| task.unlanded_result().map(str::to_owned))
            .with_context(|| format!("task {id} has no unlanded result; name one with --pr"))?,
    };
    Ok(TaskOp::Change { task: id, change: TaskChange::ResultResponsibility { url, action } })
}

/// The error of a `--milestone` that failed after its task was created or changed: the line saying so first, so the
/// task's id is not lost.
fn scope_failed(line: &str, error: &anyhow::Error) -> anyhow::Error {
    anyhow::anyhow!("{line}\n{error:#}")
}

/// Add task `id` to the scope of `milestone`, as `ants milestone scope-add` does: the line saying so, or the refusal.
async fn scope_add(asker: &Asker, me: &UserId, milestone: MilestoneId, id: TaskId) -> Result<String> {
    let op =
        MilestoneOp::ScopeAdd { milestone: milestone.clone(), tasks: vec![id.clone()], blocker: false, reason: None };
    let not_added = || format!("task {id} not added to milestone {milestone}");
    let answer = asker
        .ask(&TaskRequest::new(&Requester::Human(me.clone()), TaskOp::Milestone(op)))
        .await
        .with_context(not_added)?;
    match answer {
        Some(TaskOutcome::MilestoneApplied { last, .. }) => {
            Ok(format!("task {id} in the scope of milestone {milestone} (record {last})"))
        }
        Some(other) => bail!("{}: {}", not_added(), super::milestone::render::outcome(&other).join("; ")),
        None => {
            tasks::outcome(None).with_context(not_added)?;
            unreachable!("no answer is an error")
        }
    }
}

async fn supply_input(
    stores: &Stores,
    asker: &Asker,
    human: &UserId,
    admin: Option<&crate::admin::orders::Admin>,
    id: TaskId,
    wait_revision: Option<u64>,
    input: String,
) -> Result<Vec<String>> {
    let Some(task) = stores.last(&id).await? else { bail!(tasks::refusal(&TaskRefusal::NoSuchTask { task: id })) };
    let by = Requester::Human(human.clone());
    let mut request = TaskRequest::supply_input(&by, &task, wait_revision, input)
        .map_err(|why| anyhow::anyhow!(tasks::refusal(&why)))?;
    // An admin device proves its role when the wait names another and the board is not its human's, for the keeper
    // to take its input.
    if let Some(admin) = admin
        && task.input_wait().is_some_and(|wait| wait.on.as_deref() != Some(human.as_str()))
        && stores.board(&id.board()).await?.is_none_or(|board| board.owner != *human)
    {
        request.admin_proof = Some(admin.prove(&request.admin_signed())?);
    }
    let answer = asker.ask(&request).await?;
    if let Some(TaskOutcome::Refused { refusal: why @ TaskRefusal::NotAllowed { .. } }) = &answer {
        bail!("{why}");
    }
    tasks::outcome(answer)?;
    Ok(vec![format!("input supplied to task {id}; its attempt resumes on the task thread")])
}

/// The lines saying which task records cannot be read, ahead of a listing.
fn unreadable(read: &tasks::Tasks) -> Vec<String> {
    read.unreadable.iter().map(|r| format!("warning: {}", tasks::refusal(r))).collect()
}

/// Task `id` as `read` holds it, else as the log holds it (a task of a board no longer listed), else refused.
async fn known(stores: &Stores, read: &tasks::Tasks, id: &TaskId) -> Result<ants_proto::Task> {
    if let Some(stored) = read.get(id) {
        return Ok(stored.task.clone());
    }
    match stores.task(id).await? {
        Some(history) => Ok(history.task),
        None => bail!(tasks::refusal(&TaskRefusal::NoSuchTask { task: id.clone() })),
    }
}

async fn list(
    js: &async_nats::jetstream::Context,
    stores: &Stores,
    filter: Filter,
    all: bool,
    state: Option<TaskState>,
    json: bool,
    now: DateTime<Utc>,
) -> Result<Vec<String>> {
    use ants_client::tasks::Resume;

    let (_, read) = tasks::read_all(stores).await?;
    let shown: Vec<_> = read
        .tasks
        .iter()
        .filter(|s| filter.keeps(&s.task))
        .filter(|s| match state {
            Some(state) => s.task.state == state,
            None => all || !s.task.state.is_closed(),
        })
        .collect();
    let mut lines = unreadable(&read);
    let colony = if shown.iter().any(|stored| Resume::needs_evidence(&stored.task)) {
        resume_colony(js).await
    } else {
        Vec::new()
    };
    if shown.is_empty() {
        if !json {
            lines.push("no tasks".to_owned());
        }
    } else if json {
        for stored in shown {
            let mut row = serde_json::to_value(stored)?;
            if let Some(resume) = Resume::of(&stored.task, &colony, now) {
                row["resume"] = serde_json::to_value(resume)?;
            }
            lines.push(row.to_string());
        }
    } else {
        lines.push(tasks::table(&read.set, shown.iter().map(|s| &s.task), &colony, now));
    }
    Ok(lines)
}

/// How long `ants task why` waits for the keeper's read before printing without it: the keeper answers a read at
/// once, and the rest of `why` reads no keeper.
const WHY_WAIT: std::time::Duration = std::time::Duration::from_secs(3);

/// What the keeper projects of why task `id` is not ready or held: None when the credentials may not ask it.
async fn keeper_why(
    nats: &Nats<'_>,
    client: &async_nats::Client,
    id: &TaskId,
) -> Result<Option<Box<ants_proto::TaskWhySnapshot>>> {
    let Some(shared) = crate::shared::client(nats, client.clone(), "ants-cli") else { return Ok(None) };
    match super::milestone::read_within(&shared, TaskReadOp::TaskWhy { task: id.clone() }, WHY_WAIT).await? {
        TaskReadOutcome::TaskWhy(snapshot) => Ok(Some(snapshot)),
        TaskReadOutcome::Denied(denial) => bail!(super::milestone::render::denial(&denial)),
        _ => bail!("the keeper answered another read"),
    }
}

/// Why task `id` is not ready, as `ants task why` prints it at `now`, with the blockers naming it and the keeper's
/// focus hold.
async fn why(
    nats: &Nats<'_>,
    client: &async_nats::Client,
    js: &async_nats::jetstream::Context,
    stores: &Stores,
    id: &TaskId,
    json: bool,
    now: DateTime<Utc>,
) -> Result<Vec<String>> {
    let (boards, read) = tasks::read_all(stores).await?;
    let task = known(stores, &read, id).await?;
    let reviews = tasks::review_blockers(nats, client, None, Some(id)).await;
    let found = tasks::blockers(js, nats.domain, stores, &boards, &read, reviews).await;
    let blockers = found.naming(id);
    let keeper = keeper_why(nats, client, id).await;
    if json {
        let reasons = read.set.why(&task, now);
        let trail_gate = ants_client::tasks::trail_gate(&task);
        let why = serde_json::json!({
            "id": id, "ready": reasons.is_empty(), "reasons": reasons, "trail_gate": trail_gate,
            "blockers": blockers, "keeper": keeper.as_ref().ok().and_then(Option::as_ref),
            "keeper_error": keeper.as_ref().err().map(|e| format!("{e:#}")),
        });
        return Ok(vec![why.to_string()]);
    }
    let mut lines = tasks::why_lines(&read.set, &task, now);
    match &keeper {
        Ok(Some(snapshot)) => lines.extend(super::milestone::render::why_hold(snapshot)),
        Ok(None) => {}
        Err(e) => lines.push(format!("warning: no focus hold or rank read from the keeper: {e:#}")),
    }
    if !blockers.is_empty() {
        lines.extend(tasks::blocker_lines(&blockers, &[]));
    }
    Ok(lines)
}

async fn show(
    nats: &Nats<'_>,
    client: &async_nats::Client,
    js: &async_nats::jetstream::Context,
    stores: &Stores,
    id: &TaskId,
    json: bool,
    now: DateTime<Utc>,
) -> Result<Vec<String>> {
    let (boards, read) = tasks::read_all(stores).await?;
    let Some(history) = stores.task(id).await? else {
        bail!(tasks::refusal(&TaskRefusal::NoSuchTask { task: id.clone() }))
    };
    let colony = async {
        if ants_client::tasks::Resume::needs_evidence(&history.task) { resume_colony(js).await } else { Vec::new() }
    };
    let (asked, colony) = tokio::join!(questions::open_for_humans(nats, js), colony);
    let reviews = tasks::review_blockers(nats, client, None, Some(id)).await;
    let found = tasks::blockers(js, nats.domain, stores, &boards, &read, reviews).await;
    let asked = asked?.unwrap_or_default();
    let resume = ants_client::tasks::Resume::of(&history.task, &colony, now);
    let blockers = found.naming(id);
    if json {
        let why = read.set.why(&history.task, now);
        let trail_gate = ants_client::tasks::trail_gate(&history.task);
        let blocks: Vec<&TaskId> = read.set.dependents(id, DepKind::Blocks).into_iter().map(|t| &t.id).collect();
        let asks = ants_client::questions::on_task(&asked, &history.task);
        let mut shown = serde_json::json!({
            "task": history.task, "last": history.last, "why": why, "trail_gate": trail_gate, "blocks": blocks,
            "asks": asks, "blockers": blockers,
        });
        if let Some(resume) = resume {
            shown["resume"] = serde_json::to_value(resume)?;
        }
        return Ok(vec![shown.to_string()]);
    }
    let mut lines = tasks::show_lines(&read.set, &history.task, history.last, &asked, resume.as_ref(), now);
    if !blockers.is_empty() {
        lines.extend(tasks::blocker_lines(&blockers, &[]));
    }
    Ok(lines)
}

/// Resume evidence is optional, and an unreadable colony must not hide the task view.
async fn resume_colony(js: &async_nats::jetstream::Context) -> Vec<ants_proto::ColonyEntry> {
    tokio::time::timeout(std::time::Duration::from_secs(3), crate::ants::colony::read(js))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default()
}

async fn history(stores: &Stores, id: TaskId, json: bool) -> Result<Vec<String>> {
    let Some(history) = stores.task(&id).await? else { bail!(tasks::refusal(&TaskRefusal::NoSuchTask { task: id })) };
    Ok(ants_client::tasks::history_lines(&history, json)?)
}

/// The team directory of `stores`, empty when the bus keeps none.
async fn directory(stores: &Stores) -> Result<TeamDirectory> {
    Ok(crate::teams::read(&stores.teams).await?.unwrap_or_default())
}

/// The creation `args` ask for, its assignee resolved against the teams and humans of the bus.
async fn create_op(
    nats: &Nats<'_>,
    js: &async_nats::jetstream::Context,
    stores: &Stores,
    args: CreateArgs,
) -> Result<TaskOp> {
    let board = match (&args.board, &args.parent) {
        (Some(board), Some(parent)) if parent.board() != *board => {
            bail!("{parent} is not on board {board}: give --parent alone, or a parent of board {board}")
        }
        (Some(board), _) => board.clone(),
        (None, Some(parent)) => parent.board(),
        (None, None) => unreachable!("clap asks for --board without --parent"),
    };
    let assignee = match args.assign {
        Some(who) => Some(who.resolve(&directory(stores).await?, &humans::load(js, &nats.me).await)),
        None => None,
    };
    let dep = |kind, on: &TaskId| Dependency { kind, on: on.clone() };
    let mut deps: Vec<Dependency> = args.blocked_by.iter().map(|on| dep(DepKind::Blocks, on)).collect();
    deps.extend(args.discovered_from.iter().map(|on| dep(DepKind::DiscoveredFrom, on)));
    deps.extend(args.related.iter().map(|on| dep(DepKind::Related, on)));
    let draft = TaskDraft {
        body: args.body.unwrap_or_default(),
        acceptance: args.acceptance.unwrap_or_default(),
        kind: args.kind,
        area: args.area,
        assignee,
        deps,
        defer_until: args.defer_until,
        no_trail: args.no_trail,
        recoverable: args.recoverable,
        ..TaskDraft::new(args.title, args.priority)
    };
    Ok(TaskOp::Create { board, parent: args.parent, draft })
}
