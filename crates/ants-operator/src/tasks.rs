//! Tasks as humans run them from the command line (`ants task`, `ants board`): the tasks read from the log and the
//! boards ([`ants_daemon::tasks::Stores`]), which tasks are ready and why the others are not computed with
//! [`TaskSet`], the one rule every reader shares; a change asked of `ants keeper` with a human's
//! credentials, or kept by the CLI itself on an open server ([`asker`]); each refusal the keeper answers said as a
//! sentence telling what to do ([`refusal`]); and the tasks printed as lines and tables. The board as `ants board show`
//! prints it is [`board::BoardView`].

#[cfg(test)]
use ants_tui::tasks::{Who, parse_kind, parse_review, parse_state, parse_time};

use ants_client::blockers::{Blocker, UnknownDetector};
use ants_client::questions::Open;
use ants_client::tasks::{Resume, StoredTask};
pub use ants_client::tasks::{link_text, waits_on};
use ants_daemon::tasks::Stores;
use ants_daemon::tasks::keeper::Asker;
use ants_proto::{
    Board, ColonyEntry, DepKind, Requester, TASKADM_WAIT, TEAM_DIRECTORY_KEY, Task, TaskDue, TaskId, TaskOp,
    TaskOutcome, TaskRefusal, TaskRequest, TaskSet, TaskState, UserId,
};
use anyhow::{Context as _, Result, bail};
use chrono::{DateTime, Utc};

use crate::connection::Nats;
use crate::text::{columns, excerpt, short, since};

pub mod board {
    pub use ants_tui::tasks::BoardView;
}

/// How many characters of a title a table shows.
const TITLE_WIDTH: usize = 60;
/// How many characters of a reason or a note a line shows.
const REASON_WIDTH: usize = 200;
/// How many characters of an attempt's trail line `ants task show` prints: enough for every run linked, or its whole
/// reason for none.
const TRAIL_WIDTH: usize = 2000;

/// Every task of every board, each as its key's last record holds it, by board then id; the set of them that ready and
/// why are computed on; and why the last record of any other key cannot be read.
#[derive(Debug, Default)]
pub struct Tasks {
    pub tasks: Vec<StoredTask>,
    pub set: TaskSet,
    pub unreadable: Vec<TaskRefusal>,
    /// What is due or held across boards, as the keeper's queue says it.
    pub queue: Vec<TaskDue>,
}

impl Tasks {
    /// The tasks of `stored`, and those `unreadable`.
    pub fn new(stored: Vec<StoredTask>, unreadable: Vec<TaskRefusal>) -> Self {
        let set = TaskSet::new(stored.iter().map(|s| s.task.clone()));
        Self { tasks: stored, set, unreadable, queue: Vec::new() }
    }

    /// The task `id` with the stream sequence of its last record.
    pub fn get(&self, id: &TaskId) -> Option<&StoredTask> {
        self.tasks.iter().find(|s| s.task.id == *id)
    }
}

/// The boards of `stores`, and every task of them: a task blocked by or a child of a task of another board is ready or
/// not by that task as the log holds it, as for every reader.
pub async fn read_all(stores: &Stores) -> Result<(Vec<Board>, Tasks)> {
    let boards = stores.boards().await?;
    let (mut stored, mut unreadable) = (Vec::new(), Vec::new());
    for board in &boards {
        let read = stores.board_tasks(&board.prefix).await?;
        stored.extend(read.tasks);
        unreadable.extend(read.unreadable);
    }
    Ok((boards, Tasks::new(stored, unreadable)))
}

/// The boards and tasks plus what is due across their holders, for the board view's cap labels.
pub async fn read_all_with_queue(stores: &Stores) -> Result<(Vec<Board>, Tasks)> {
    let (boards, mut read) = read_all(stores).await?;
    read.queue = stores.all_due().await?;
    Ok((boards, read))
}

/// The blocked work of every board read (`boards`, `read`), derived as every client derives it
/// ([`ants_daemon::tasks::blockers`]), the colony's entries and the forge's state read here.
pub async fn blockers(
    js: &async_nats::jetstream::Context,
    domain: Option<&ants_proto::JsDomain>,
    stores: &Stores,
    boards: &[Board],
    read: &Tasks,
    reviews: Option<Vec<ants_proto::ReviewBlocker>>,
) -> ants_client::blockers::Blockers {
    let colony = crate::ants::colony::read(js).await.ok();
    let urls = read.set.result_urls();
    let forge = if urls.is_empty() {
        use ants_client::blockers::Forge;
        match ants_daemon::tasks::keeper::announcement(js, domain).await {
            Ok(None) => Forge::None,
            Ok(Some(_)) => Forge::Announced,
            Err(e) => Forge::Unreadable(format!("{e:#}")),
        }
    } else {
        ants_daemon::tasks::blockers::forge(stores, &urls).await
    };
    let read = ants_daemon::tasks::blockers::Read {
        boards,
        tasks: &read.tasks,
        set: &read.set,
        unreadable: &read.unreadable,
        colony: colony.as_deref(),
        forge,
        reviews,
    };
    ants_daemon::tasks::blockers::derive(stores, read, None).await
}

/// A CLI's public keeper read, scoped to a task or board when named.
pub async fn review_blockers(
    nats: &crate::connection::Nats<'_>,
    client: &async_nats::Client,
    board: Option<&ants_proto::BoardPrefix>,
    task: Option<&ants_proto::TaskId>,
) -> Option<Vec<ants_proto::ReviewBlocker>> {
    if nats.me.role.is_human() {
        let shared = crate::shared::client(nats, client.clone(), "ants-cli")?;
        let op = ants_proto::TaskReadOp::ReviewBlockers { board: board.cloned(), task: task.cloned() };
        match crate::cmd::milestone::read_within(&shared, op, std::time::Duration::from_secs(3)).await {
            Ok(ants_proto::TaskReadOutcome::ReviewBlockers { reviews }) => Some(reviews),
            Err(e) => {
                tracing::debug!(error = format!("{e:#}"), "reading missing reviews");
                None
            }
            _ => None,
        }
    } else {
        let keeping = ants_daemon::tasks::keeper::Keeping::keeper(client.clone());
        ants_daemon::tasks::blockers::reviews(&keeping, &nats.me.id, board, task).await.ok()
    }
}

/// `found` as lines under a `blockers:` heading ([`blocker_text`]), then the detectors of `unknown` that could not judge.
pub fn blocker_lines(found: &[&Blocker], unknown: &[UnknownDetector]) -> Vec<String> {
    let mut lines = vec![if found.is_empty() { "blockers: none" } else { "blockers:" }.to_owned()];
    lines.extend(found.iter().flat_map(|b| blocker_text(b)));
    lines.extend(unknown.iter().map(unknown_text));
    lines
}

/// A blocker in two lines: its kind, task, owner, elapsed time and cause; then its next safe action.
pub fn blocker_text(blocker: &Blocker) -> [String; 2] {
    let owner = &blocker.owner;
    let lead = owner.lead.as_ref().map_or_else(|| "no lead".to_owned(), |l| format!("lead {l}"));
    let assignee = owner.assignee.as_ref().map_or_default(|a| format!(", assignee {a}"));
    let board_owner = if blocker.kind == ants_client::blockers::BlockerKind::MissingReview {
        format!(", owner {}", owner.board_owner)
    } else {
        String::new()
    };
    let elapsed = blocker.elapsed_secs.map_or_else(
        || "for an unknown time".to_owned(),
        |secs| format!("for {}", short(std::time::Duration::from_secs(secs))),
    );
    [
        format!(
            "  [{}] {} (board {}, team {}, {lead}{assignee}{board_owner}) {elapsed}: {}",
            blocker.kind.as_str(),
            blocker.task.task,
            owner.board,
            owner.team,
            blocker.cause
        ),
        format!("    next: {}", blocker.next_safe_action),
    ]
}

/// A detector that could not judge, in a line.
pub fn unknown_text(detector: &UnknownDetector) -> String {
    let status = if detector.reason == ants_client::blockers::UnknownReason::Held { "held" } else { "unknown" };
    format!("  [{}] {status}: {}", detector.kind.as_str(), detector.detail)
}

/// Where the CLI asks for a change of the tasks: of `ants keeper` with a human's credentials, which write nothing of
/// the log; on an open server, without credentials, of a keeper of its own, which checks as `ants keeper` does. Refused
/// with an ant's credentials, naming the MCP tools through which an ant changes tasks.
pub async fn asker(nats: &Nats<'_>, client: &async_nats::Client, js: &async_nats::jetstream::Context) -> Result<Asker> {
    if !nats.me.role.is_human() {
        bail!(
            "changing tasks with `ants task` needs a human's credentials; those of {} are an ant's: an ant changes tasks \
             through the MCP tools `task`, `task_wait`, `task_done` and `task_release`, which ask the keeper in \
             `ants-server serve` or `ants-server keeper` as the ant",
            nats.me.id
        );
    }
    if nats.creds.is_none() {
        return Asker::local(client.clone(), js, nats.domain).await;
    }
    Ok(Asker::keeper(client.clone()))
}

/// Ask `asker` for `op` as the human `me`: the task changed and the stream sequence of its record, or why not, said as
/// [`outcome`] says it.
pub async fn ask(asker: &Asker, me: &UserId, op: TaskOp) -> Result<(TaskId, u64)> {
    let request = TaskRequest::new(&Requester::Human(me.clone()), op);
    outcome(asker.ask(&request).await.context("asking to change the tasks")?)
}

/// The task an answer of the keeper changed and the stream sequence of its record, or a sentence saying why nothing
/// changed and what to do: None is no keeper answering.
pub fn outcome(outcome: Option<TaskOutcome>) -> Result<(TaskId, u64)> {
    match outcome {
        Some(TaskOutcome::Applied { task, last }) => Ok((task, last)),
        Some(TaskOutcome::Changed { task }) => {
            bail!("task {task} changed meanwhile: `ants task show {task}` reads it again; then ask again")
        }
        Some(TaskOutcome::Refused { refusal: r }) => bail!(refusal(&r)),
        Some(_) => bail!("unexpected blocker ledger answer to a task change"),
        None => bail!(
            "nothing answered within {}: `ants keeper` changes the tasks, and `ants doctor` checks whether it \
             answers",
            short(TASKADM_WAIT)
        ),
    }
}

/// `refusal`, an answer of the keeper or a record read, as a sentence saying what to do.
pub fn refusal(refusal: &TaskRefusal) -> String {
    match refusal {
        TaskRefusal::NoSuchTask { .. } => format!("{refusal}: `ants task list` lists the tasks"),
        TaskRefusal::NoSuchBoard { board } => format!(
            "{refusal}: `ants board list` lists the boards, and `ants board create {board} --title TITLE --team TEAM` \
             makes it"
        ),
        TaskRefusal::TaskExists { task } => format!("{refusal}: `ants task show {task}` shows it"),
        TaskRefusal::NotAllowed { .. } => {
            format!("{refusal}: a human, or the lead of the board's team or of a team above it, makes that change")
        }
        TaskRefusal::WrongState { task, .. } => format!("{refusal} (`ants task show {task}` shows it)"),
        TaskRefusal::Cycle { .. } => format!(
            "{refusal}: leave out the closing dependency or replace the circular wait with a timed wait and ask the lead to resolve the order. Keep required reviews"
        ),
        TaskRefusal::LiveAttempt { task, .. } | TaskRefusal::NoLiveAttempt { task } => {
            format!("{refusal}: `ants task show {task}` shows its attempt")
        }
        TaskRefusal::Stale { task, .. } => format!("{refusal}: `ants task show {task}` reads it again"),
        TaskRefusal::NotReady { task, .. } => format!("{refusal}: `ants task why {task}` lists what holds it"),
        TaskRefusal::NoLog => refusal.to_string(),
        TaskRefusal::Unreadable { key, why } if key == TEAM_DIRECTORY_KEY => {
            format!("the team directory breaks the rules ({why}): `ants team repair` shows and repairs it")
        }
        TaskRefusal::Unreadable { .. } => {
            format!("{refusal}: a task whose last record is broken changes no more; `ants task list` lists the others")
        }
        TaskRefusal::Busy { .. } | TaskRefusal::TrailNeeded { .. } | TaskRefusal::ResultUnlanded { .. } => {
            refusal.to_string()
        }
        TaskRefusal::Expired => "the request expired before the keeper took it: check that the clocks of this machine \
                                 and of the one running `ants keeper` agree, then ask again"
            .to_owned(),
        TaskRefusal::Invalid { .. } => format!("{refusal}; correct it and ask again"),
        TaskRefusal::BoardPaused { board, .. } => format!("{refusal}: `ants board resume {board}` resumes it"),
        TaskRefusal::NoSuchMilestone { .. }
        | TaskRefusal::BoardNotParticipating { .. }
        | TaskRefusal::MilestoneWrongPhase { .. }
        | TaskRefusal::MilestoneHeld { .. }
        | TaskRefusal::QueueStale { .. }
        | TaskRefusal::RemovalPreviewRequired { .. }
        | TaskRefusal::RemovalPreviewInvalidated { .. }
        | TaskRefusal::DisarmHeadMismatch { .. }
        | TaskRefusal::DisarmContradictsForge { .. }
        | TaskRefusal::PullAlreadyClosed { .. }
        | TaskRefusal::PullAlreadyLanded { .. }
        | TaskRefusal::ApprovalRequired { .. }
        | TaskRefusal::DecisionRequired { .. }
        | TaskRefusal::BoardNotReady { .. } => refusal.to_string(),
    }
}

/// A board's review policy in a line, as `ants board` prints it.
pub fn reviews_text(rules: &[ants_proto::ReviewRule]) -> String {
    let rules: Vec<String> = rules
        .iter()
        .map(|r| match &r.alternate {
            Some(alternate) => format!("{} by {} (alternate {alternate})", r.aspect, r.by),
            None => format!("{} by {}", r.aspect, r.by),
        })
        .collect();
    rules.join(", ")
}

/// A task's state as a reader sees it at `now`: `ready` for an open task ready, `blocked` for an open one that is not,
/// else its state.
pub fn status(set: &TaskSet, task: &Task, now: DateTime<Utc>) -> &'static str {
    match task.state {
        TaskState::Open | TaskState::Deferred if set.is_ready(task, now) => "ready",
        TaskState::Open => "blocked",
        state => state.as_str(),
    }
}

/// Who a task is assigned to, `-` for none.
pub fn assignee_label(task: &Task) -> String {
    task.assignee.as_ref().map_or_else(|| "-".to_owned(), ToString::to_string)
}

/// `tasks` as a table: id, priority, state at `now`, assignee, area and title.
pub fn table<'a>(
    set: &TaskSet,
    tasks: impl IntoIterator<Item = &'a Task>,
    colony: &[ColonyEntry],
    now: DateTime<Utc>,
) -> String {
    let mut rows = vec![["ID", "P", "STATE", "ASSIGNEE", "AREA", "TITLE"].map(str::to_owned).to_vec()];
    for task in tasks {
        rows.push(vec![
            task.id.to_string(),
            task.priority.to_string(),
            Resume::of(task, colony, now).map_or_else(|| status(set, task, now).to_owned(), |resume| resume.label(now)),
            assignee_label(task),
            task.area.clone().unwrap_or_else(|| "-".to_owned()),
            excerpt(&task.title, TITLE_WIDTH),
        ]);
    }
    columns(&rows)
}

/// A task in one line, as a change prints it: `sq-1rm [open] P2 dev-a: title`.
pub fn line(task: &Task) -> String {
    let assignee = task.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
    format!("{} [{}] P{} {assignee}: {}", task.id, task.state.as_str(), task.priority, task.title)
}

/// Why `task` is not ready at `now`, a line each, or that it is ready; for a task neither open nor deferred, its state.
pub fn why_lines(set: &TaskSet, task: &Task, now: DateTime<Utc>) -> Vec<String> {
    let reasons = set.why(task, now);
    if reasons.is_empty() {
        return vec![format!("{} is ready", task.id)];
    }
    let mut lines = vec![format!("{} is not ready:", task.id)];
    lines.extend(reasons.iter().map(|r| format!("  {r}")));
    lines.extend(ants_client::tasks::trail_gate(task).map(|why| format!("  {why}")));
    lines
}

/// `question`, open on a task's thread, as `ants task show` tells it at `now`.
fn asks_text(question: &Open, now: DateTime<Utc>) -> String {
    let gist = crate::text::one_line(&ants_proto::lines(&question.gist()), REASON_WIDTH);
    let ago = crate::text::ago(question.at, now);
    format!(
        "{} asked {} {ago}, open: message {} on {}: {gist}",
        question.from, question.to, question.id, question.thread
    )
}

/// Task `task`, its last record at stream sequence `last`, as `ants task show` prints it at `now`, with the questions of
/// `asked` that are on its threads.
pub fn show_lines(
    set: &TaskSet,
    task: &Task,
    last: u64,
    asked: &[Open],
    resume: Option<&Resume>,
    now: DateTime<Utc>,
) -> Vec<String> {
    let mut lines = vec![format!("{} {}: {}", task.kind.as_str(), task.id, task.title)];
    let mut field = |label: &str, value: String| lines.push(format!("  {label}: {value}"));
    field("state", format!("{} (record {last})", status(set, task, now)));
    if let Some(resume) = resume {
        field("execution", resume.detail(now));
    }
    field("priority", task.priority.to_string());
    let recoverable = if task.recoverable { ", recoverable" } else { "" };
    field("assignee", task.assignee.as_ref().map_or_else(|| "none".to_owned(), |a| format!("{a}{recoverable}")));
    if let Some(area) = &task.area {
        field("area", area.clone());
    }
    if task.no_trail {
        field("no_trail", "new attempts are exempt from using a trail".to_owned());
    }
    if let Some(review) = &task.review {
        let head = review.head.as_deref().map_or_else(String::new, |h| format!(" at {h}"));
        let pull = review.pull_request.as_deref().map_or_else(String::new, |url| format!(" in {url}"));
        field("reviews", format!("{}{head}{pull}", review.aspect));
    }
    if let Some(until) = task.defer_until {
        field("deferred until", until.to_rfc3339());
    }
    if let Some(verdict) = task.verdict {
        field("verdict", verdict.as_str().to_owned());
    }
    if let Some(reason) = &task.reason {
        field("reason", crate::text::one_line(reason, REASON_WIDTH));
    }
    if let Some(result) = &task.result_responsibility {
        field("result responsibility", result.to_string());
    }
    for dep in &task.deps {
        let state = set.get(&dep.on).map_or("missing", |t| t.state.as_str());
        field(dep.kind.shown(), format!("{} ({state})", dep.on));
    }
    for (label, kind) in [("blocks", DepKind::Blocks), ("related by", DepKind::Related)] {
        let dependents: Vec<String> =
            set.dependents(&task.id, kind).iter().map(|t| format!("{} ({})", t.id, t.state.as_str())).collect();
        if !dependents.is_empty() {
            field(label, dependents.join(", "));
        }
    }
    let children: Vec<String> = set
        .children(&task.id)
        .filter_map(|id| set.get(id))
        .map(|child| format!("{} ({})", child.id, child.state.as_str()))
        .collect();
    if !children.is_empty() {
        field("children", children.join(", "));
    }
    if let Some(attempt) = &task.attempt {
        field("attempt", attempt_text(task, attempt, now));
        field("trail", crate::text::one_line(&ants_client::tasks::trail_text(attempt), TRAIL_WIDTH));
    }
    if let Some(why) = ants_client::tasks::trail_gate(task) {
        field("trail gate", why);
    }
    if let Some(wait) = &task.wait {
        field("wait", wait_text(wait, now));
    }
    for question in ants_client::questions::on_task(asked, task) {
        field("asks", asks_text(question, now));
    }
    for thread in &task.threads {
        let place = thread.channel.as_ref().map_or_else(|| " (the ant's own)".to_owned(), |c| format!(" in #{c}"));
        field("thread", format!("{} for {}{place}", thread.thread, thread.assignee));
    }
    if task.attempts > 0 {
        field("attempts", format!("{} ({} missed)", task.attempts, task.misses));
    }
    for link in &task.links {
        if let ants_proto::Link::Reference { label, url } = link {
            field("reference", format!("{label}: {url}"));
        } else {
            field("link", link_text(link));
        }
    }
    field("created", format!("{} by {}", task.created_at.to_rfc3339(), task.created_by));
    let body =
        |label: &str, text: &str| (!text.is_empty()).then(|| format!("{label}:{}", crate::text::after_colon(text)));
    lines.extend(body("body", &task.body));
    lines.extend(body("acceptance", &task.acceptance));
    if task.state == TaskState::Open || task.state == TaskState::Deferred {
        let reasons = set.why(task, now);
        if !reasons.is_empty() {
            lines.push("not ready:".to_owned());
            lines.extend(reasons.iter().map(|r| format!("  {r}")));
        }
    }
    lines
}

fn attempt_text(task: &Task, attempt: &ants_proto::Attempt, now: DateTime<Utc>) -> String {
    let ended = attempt.ended.as_ref().map_or_else(
        || format!("live for {}", short(since(attempt.started_at, now))),
        |e| format!("ended {} {} ago", e.end.as_str(), short(since(e.at, now))),
    );
    let branch = attempt
        .branch
        .as_ref()
        .map_or_default(|b| format!(", branch {}{}", b.name, if b.unpushed { " (commits not pushed)" } else { "" }));
    let place = task.thread_channel(&attempt.thread).map_or_default(|channel| format!(" in #{channel}"));
    format!(
        "{} by {} on {}{place} from {}, {ended}{branch}",
        attempt.fence, attempt.ant, attempt.thread, attempt.machine
    )
}

fn wait_text(wait: &ants_proto::Wait, now: DateTime<Utc>) -> String {
    let what = waits_on(wait.kind, wait.on.as_deref());
    match &wait.fired {
        Some(fired) => {
            let how = match &fired.supplier {
                Some(by) if fired.outcome == ants_proto::WaitOutcome::Answered => match &wait.on {
                    Some(on) => format!("answered for {on} by {by}"),
                    None => format!("answered by {by}"),
                },
                Some(by) => format!("supplied by {by}"),
                None => format!("fired ({:?})", fired.outcome),
            };
            format!("{what}, {how} {} ago", short(since(fired.at, now)))
        }
        None => {
            let revision = wait.revision.map_or_default(|rev| format!(", wait revision {rev}"));
            format!(
                "{what}, for {}, deadline {}{revision}",
                short(since(wait.set_at, now)),
                crate::text::left(wait.deadline, now)
            )
        }
    }
}

#[cfg(test)]
mod tests;
