//! `ants task`: create, show, list and change the tasks of the boards as a human, each change asked of the keeper in
//! `ants signer` ([`crate::tasks::asker`]); which tasks are ready and why the others are not read from the task log
//! with [`ants_proto::TaskSet`], the rule every reader shares. Nothing here starts an attempt: an ant's daemon starts
//! the tasks due to it ([`ants_daemon::tasks::dispatch`]).

use ants_daemon::tasks::Stores;
use ants_daemon::tasks::keeper::Asker;
use ants_proto::{
    BoardPrefix, CandidateDecision, CloseDuplicate, DepKind, Dependency, Link, MilestoneId, MilestoneOp, Requester,
    Resolution, ResultAction, ReviewVerdict, ScopeApproval, TaskChange, TaskDraft, TaskId, TaskKind, TaskOp,
    TaskOutcome, TaskReadOp, TaskReadOutcome, TaskRefusal, TaskRequest, TaskState, TeamDirectory, UserId,
};
use anyhow::{Context as _, Result, bail};
use chrono::{DateTime, Utc};
use clap::Subcommand;

use crate::connection::Nats;
use crate::messages::questions;
use crate::people::humans;
use crate::tasks::{self, Who, parse_kind, parse_state, parse_time};

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub(crate) enum TaskCommand {
    /// Create a task on a board, or as the next child of --parent, which then waits for it; the keeper picks its id.
    Create(Box<CreateArgs>),
    /// Change a task's title, body, acceptance or kind, or whether its attempts need a trail; the attempts started
    /// after take a change of the trail flag.
    Update(Box<UpdateArgs>),
    /// Add a labeled HTTPS reference to a task.
    AddReference {
        /// The task.
        id: TaskId,
        /// A short name for the reference.
        label: String,
        /// The absolute HTTPS URL.
        url: String,
    },
    /// Remove a labeled reference from a task by its exact URL; with no reference of it, the unmerged pull request link
    /// of it, linked by mistake.
    RemoveReference {
        /// The task.
        id: TaskId,
        /// The URL as shown on the task.
        url: String,
    },
    /// Show a task: its fields, its trail flag, dependencies, children, attempt with its trail rule and trail runs or
    /// reason for none, wait and links, and why it is not ready.
    Show {
        /// The task: `sq-1rm`, `sq-1rm.2`.
        id: TaskId,
        /// One JSON object: the task (its `no_trail` flag, and its attempt's `trails` rule, `trail_runs` and
        /// `no_trail` reason among its fields), the stream sequence of its last record as `last`, why it is not
        /// ready as `why`, `trail_gate` (the reason development is blocked, or null) and the `blockers` naming it.
        #[arg(long)]
        json: bool,
    },
    /// List the tasks of every board, or of --board, by id: those not closed, or with --all every one.
    List {
        #[command(flatten)]
        filter: Filter,
        /// Closed tasks too.
        #[arg(long, conflicts_with = "state")]
        all: bool,
        /// Only the tasks in this state: open, active, waiting, stalled, deferred, done or failed.
        #[arg(long, value_name = "STATE", value_parser = parse_state)]
        state: Option<TaskState>,
        /// One JSON object per task, with the stream sequence of its last record as `last`.
        #[arg(long)]
        json: bool,
    },
    /// List the ready tasks, in the ready order every reader shares: priority, then age, then id. A task is ready
    /// when it is open, not deferred, with no open blocker and no open child.
    Ready {
        #[command(flatten)]
        filter: Filter,
        /// One JSON object per task, in the ready order.
        #[arg(long)]
        json: bool,
    },
    /// Say every reason a task is not ready, or that it is, and, from the keeper, whether its board's focus holds it
    /// or where it ranks once ready.
    Why {
        /// The task.
        id: TaskId,
        /// One JSON object: the task's `id`, whether it is `ready`, the `reasons` it is not, `trail_gate`
        /// (the reason development is blocked, or null), the `blockers` naming it and `keeper`, the keeper's
        /// projection with its board's focus hold and dispatch rank (null when it cannot be read), and
        /// `keeper_error`, why it could not be read (null when it was, or the credentials may not ask it).
        #[arg(long)]
        json: bool,
    },
    /// Assign a task to an ant, a team (any of its ants may pull it) or a human, or with --no-assignee to none, back
    /// to its board's pool.
    Assign {
        /// The task.
        id: TaskId,
        /// Who: `NAME` (a team when a team holds the name, a human when a human does, else an ant), or `ant:NAME`,
        /// `team:NAME`, `human:NAME`.
        #[arg(value_name = "WHO", required_unless_present = "no_assignee")]
        who: Option<Who>,
        /// Leave the task unassigned, in its board's pool.
        #[arg(long, conflicts_with = "who")]
        no_assignee: bool,
        /// Mark the assignment to an ant recoverable: ready and unstarted past its assigned clock while the ant is
        /// held, at its cap or served by no daemon, the task goes back to its board's pool once. Without it, the
        /// assignment is pinned: assigning again to the same ant clears the mark.
        #[arg(long, conflicts_with = "no_assignee")]
        recoverable: bool,
    },
    /// Add a dependency to a task: another task, on any board, that blocks it (it is not ready while that one is open)
    /// or is related to it.
    AddDependency {
        /// The task that depends.
        id: TaskId,
        /// The task it depends on.
        on: TaskId,
        /// blocks (the default) or related.
        #[arg(long, value_name = "KIND", value_parser = tasks::parse_dep_kind, default_value = "blocks")]
        kind: DepKind,
    },
    /// Remove a dependency of a task, of the kind it was added with.
    RemoveDependency {
        /// The task that depends.
        id: TaskId,
        /// The task it depends on.
        on: TaskId,
        /// blocks (the default) or related.
        #[arg(long, value_name = "KIND", value_parser = tasks::parse_dep_kind, default_value = "blocks")]
        kind: DepKind,
    },
    /// Leave an open or stalled task until a time: no daemon starts it before.
    Defer {
        /// The task.
        id: TaskId,
        /// Until when: a duration from now (`2h`, `3d`) or an RFC 3339 time.
        #[arg(value_name = "UNTIL", value_parser = parse_time)]
        until: DateTime<Utc>,
    },
    /// Make a deferred task open again now.
    Undefer {
        /// The task.
        id: TaskId,
    },
    /// Close a task as done, or with --failed as failed, with a reason; any live attempt ends so.
    Close {
        /// The task.
        id: TaskId,
        /// Why it is closed, up to 2000 characters.
        #[arg(long, value_name = "TEXT")]
        reason: String,
        /// Close it as failed rather than done; a failed blocker blocks nothing. A review closed as failed was not
        /// made.
        #[arg(long, conflicts_with = "verdict")]
        failed: bool,
        /// A review's verdict, closing it as done: approve, or changes with --reason saying what to change. Needed
        /// on a review closed as done, refused on any other kind.
        #[arg(long, value_name = "VERDICT", value_parser = tasks::parse_verdict)]
        verdict: Option<ReviewVerdict>,
        #[command(flatten)]
        duplicate: DuplicateArgs,
    },
    /// Accept a task of untrusted origin out of its board lead's triage, as the lead or a human: it is then due as any
    /// other task. Assigning it accepts it too.
    Accept {
        /// The task.
        id: TaskId,
    },
    /// Hand a result pull request to a live task with a named owner; required before an override.
    Handoff {
        id: TaskId,
        target: TaskId,
        /// The linked pull request; defaults to the latest result.
        #[arg(long, value_name = "URL")]
        pr: Option<String>,
    },
    /// Hold a result with its owner and a condition for resumption.
    Hold {
        id: TaskId,
        #[arg(long, value_name = "TEXT")]
        reason: String,
        #[arg(long, value_name = "UNTIL", value_parser = parse_time)]
        until: DateTime<Utc>,
        #[arg(long, value_name = "URL")]
        pr: Option<String>,
    },
    /// Resume a held result; never merges or bypasses reviews.
    Resume {
        id: TaskId,
        #[arg(long, value_name = "URL")]
        pr: Option<String>,
    },
    /// Explicitly abandon a result; abandonment is not landing.
    Abandon {
        id: TaskId,
        #[arg(long, value_name = "TEXT")]
        reason: String,
        #[arg(long, value_name = "URL")]
        pr: Option<String>,
    },
    /// Open a closed or stalled task again; a stalled task's count of attempts ended lost or stalled starts over.
    Reopen {
        /// The task.
        id: TaskId,
        /// Why, up to 2000 characters.
        #[arg(long, value_name = "TEXT")]
        reason: Option<String>,
    },
    /// Show every change of a task, oldest first: who made it, when, and under which attempt.
    History {
        /// The task.
        id: TaskId,
        /// One JSON object per change: the stream sequence of its record as `seq`, and the `event`.
        #[arg(long)]
        json: bool,
    },
    /// Supply missing input as the named person. Resume the live attempt on its task thread.
    SupplyInput {
        /// The task waiting on input.
        id: TaskId,
        /// The path or other input, up to 2000 characters, kept in the task's log.
        #[arg(value_name = "TEXT")]
        input: String,
        /// Use the revision from a wait notice or task show; otherwise target the current input wait.
        #[arg(long)]
        wait_revision: Option<u64>,
    },
}

/// Which tasks a listing shows.
#[derive(clap::Args, Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Filter {
    /// Only the tasks of this board.
    #[arg(long, value_name = "BOARD")]
    board: Option<BoardPrefix>,
    /// Only the tasks assigned to this ant, team or human.
    #[arg(long, value_name = "NAME", value_parser = crate::teams::parse_name, conflicts_with = "unassigned")]
    assignee: Option<UserId>,
    /// Only the tasks assigned to none.
    #[arg(long)]
    unassigned: bool,
}

impl Filter {
    fn keeps(&self, task: &ants_proto::Task) -> bool {
        self.board.as_ref().is_none_or(|b| task.id.board() == *b)
            && self.assignee.as_ref().is_none_or(|a| task.assignee.as_ref().is_some_and(|t| t.user() == a))
            && (!self.unassigned || task.assignee.is_none())
    }
}

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub(crate) struct CreateArgs {
    /// One line of up to 200 characters.
    title: String,
    /// The board: its prefix, such as `sq`. Needed without --parent.
    #[arg(long, value_name = "BOARD", required_unless_present = "parent")]
    board: Option<BoardPrefix>,
    /// Create it as the next child of this task, `sq-1rm.N`, which waits for it.
    #[arg(long, value_name = "ID")]
    parent: Option<TaskId>,
    /// What the work is, up to 16000 characters.
    #[arg(long, value_name = "TEXT")]
    body: Option<String>,
    /// What must hold for it to be done, up to 4000 characters.
    #[arg(long, value_name = "TEXT")]
    acceptance: Option<String>,
    /// task, bug, review, decision or epic.
    #[arg(long, value_name = "KIND", value_parser = parse_kind, default_value = "task")]
    kind: TaskKind,
    /// 0 (the highest) to 4.
    #[arg(long, short = 'p', value_name = "N", default_value_t = 2, value_parser = clap::value_parser!(u8).range(0..=4))]
    priority: u8,
    /// The area of work, which an ant's capabilities name to pull it from its team's pool: 1-64 of a-z, 0-9 and '-'.
    #[arg(long, value_name = "AREA")]
    area: Option<String>,
    /// Who works on it, as `ants task assign` names it; none leaves it in its board's pool.
    #[arg(long, value_name = "WHO")]
    assign: Option<Who>,
    /// A task that blocks it: it is not ready while that one is open (repeatable, or comma-separated).
    #[arg(long = "blocked-by", value_name = "ID", value_delimiter = ',')]
    blocked_by: Vec<TaskId>,
    /// The task it was found while working on, which informs only.
    #[arg(long = "discovered-from", value_name = "ID")]
    discovered_from: Option<TaskId>,
    /// A related task, which informs only (repeatable, or comma-separated).
    #[arg(long, value_name = "ID", value_delimiter = ',')]
    related: Vec<TaskId>,
    /// Create it deferred until then: a duration from now (`2h`, `3d`) or an RFC 3339 time.
    #[arg(long, value_name = "UNTIL", value_parser = parse_time)]
    defer_until: Option<DateTime<Utc>>,
    /// Exempt its attempts from the trail rule: neither development nor `task_done` done waits for a trail run or a
    /// reason for none.
    #[arg(long)]
    no_trail: bool,
    /// Mark the assignment to an ant recoverable: ready and unstarted past its assigned clock while the ant is held, at
    /// its cap or served by no daemon, the task goes back to its board's pool once.
    #[arg(long, requires = "assign")]
    recoverable: bool,
    /// Add it to the scope of this milestone once created, as `ants milestone scope-add` does.
    #[arg(long, value_name = "MILESTONE")]
    milestone: Option<MilestoneId>,
}

/// A close as a duplicate of another task, and the terms of its leaving a milestone the original is not in.
#[derive(clap::Args, Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DuplicateArgs {
    /// Close it, as done, as a duplicate of this task: what it blocks and its open parents wait on the original
    /// instead, and in its milestone the original takes its place, or it leaves by the removal rules.
    #[arg(long, value_name = "ID", conflicts_with_all = ["failed", "verdict"])]
    duplicate_of: Option<TaskId>,
    /// The digest of the approved preview of its leaving the milestone (`sha256:…`), as `ants milestone remove
    /// MILESTONE ID --preview` shows it: needed when the original takes no place in that milestone.
    #[arg(long, value_name = "DIGEST", requires = "duplicate_of")]
    preview_digest: Option<String>,
    /// Ask that its open pull requests stay out of the release; it proves nothing left out.
    #[arg(long, requires = "preview_digest")]
    request_exclusion: bool,
    /// Approve its leaving the frozen milestone for its board, as one who acts for it.
    #[arg(long, requires = "preview_digest")]
    approve: bool,
    /// Void its board's pinned candidate, naming it VERSION@COMMIT, for the close's reason.
    #[arg(long, value_name = "VERSION@COMMIT", value_parser = super::milestone::parse_candidate, requires = "preview_digest")]
    void_candidate: Option<(String, String)>,
}

impl DuplicateArgs {
    /// What the close carries, by `by` at `now`, for `reason`.
    fn terms(self, reason: &str, by: &UserId, now: DateTime<Utc>) -> CloseDuplicate {
        CloseDuplicate {
            duplicate_of: self.duplicate_of,
            removal_preview_digest: self.preview_digest,
            request_exclusion: self.request_exclusion,
            approval: self.approve.then(|| ScopeApproval { by: by.clone(), at: now }),
            candidate_decision: self.void_candidate.map(|(version, commit)| CandidateDecision {
                version,
                commit,
                by: by.clone(),
                at: now,
                reason: reason.to_owned(),
            }),
            removal_action: None,
            pending: None,
        }
    }
}

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
#[command(group = clap::ArgGroup::new("change").multiple(true).required(true))]
pub(crate) struct UpdateArgs {
    /// The task.
    id: TaskId,
    /// One line of up to 200 characters.
    #[arg(long, value_name = "TEXT", group = "change")]
    title: Option<String>,
    /// What the work is, up to 16000 characters.
    #[arg(long, value_name = "TEXT", group = "change")]
    body: Option<String>,
    /// What must hold for it to be done, up to 4000 characters.
    #[arg(long, value_name = "TEXT", group = "change")]
    acceptance: Option<String>,
    /// task, bug, review, decision or epic.
    #[arg(long, value_name = "KIND", value_parser = parse_kind, group = "change")]
    kind: Option<TaskKind>,
    /// Exempt its attempts from the trail rule, from the next attempt on.
    #[arg(long, group = "change", conflicts_with = "trail")]
    no_trail: bool,
    /// Clear --no-trail: its attempts need a trail again, unless the colony or the ant says optional.
    #[arg(long, group = "change")]
    trail: bool,
    /// Add it to the scope of this milestone, as `ants milestone scope-add` does.
    #[arg(long, value_name = "MILESTONE", group = "change")]
    milestone: Option<MilestoneId>,
}

impl UpdateArgs {
    /// The change asked for, if any but the milestone.
    fn change(self) -> Option<TaskChange> {
        let no_trail = match (self.no_trail, self.trail) {
            (true, _) => Some(true),
            (_, true) => Some(false),
            _ => None,
        };
        let edited = self.title.is_some()
            || self.body.is_some()
            || self.acceptance.is_some()
            || self.kind.is_some()
            || no_trail.is_some();
        edited.then_some(TaskChange::Edited {
            title: self.title,
            body: self.body,
            acceptance: self.acceptance,
            kind: self.kind,
            no_trail,
        })
    }
}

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
    let mut answers = ants_proto::AnsweredFor::default();
    Ok(history
        .events
        .iter()
        .map(|(seq, event)| {
            let answered = answers.next(event);
            if json {
                serde_json::json!({ "seq": seq, "event": event }).to_string()
            } else {
                let answered = answered.map_or_default(|(on, by)| format!(" (answered for {on} by {by})"));
                format!("{}{answered}", tasks::event_line(*seq, event))
            }
        })
        .collect())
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
