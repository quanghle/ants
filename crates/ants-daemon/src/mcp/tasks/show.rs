//! What the task tools tell the model: a task, a board and the ant's queue as text, why a task is not ready, and a
//! refusal of the keeper, or its silence, as a sentence saying what to do next.

use std::fmt::Write as _;

use ants_client::tasks::{Resume, TaskHistory};
use ants_proto::{
    BoardPrefix, ColonyEntry, DepKind, DueReason, Link, NotReady, TASKADM_WAIT, Task, TaskChange, TaskDue, TaskEvent,
    TaskId, TaskRefusal, TaskSet, UserId, WaitKind, WaitSpec,
};
use chrono::Utc;
use futures::StreamExt as _;

use super::blocked;
use super::{QuestionReads, TaskAccess};
use crate::tasks::note::UNTRUSTED_TEXT;

/// How many tasks `task list` shows of a board.
const MAX_LISTED: usize = 50;
/// How many of a task's latest events `task show` shows.
const MAX_EVENTS: usize = 10;
/// How far back `task show` looks for the questions an ant asked on a task's threads.
const QUESTIONS_SINCE: std::time::Duration = std::time::Duration::from_hours(24 * 30);

/// Task `id` with its history, or why it cannot be read.
pub(super) async fn read_task(access: &TaskAccess, id: &TaskId) -> Result<TaskHistory, String> {
    match access.stores.task(id).await {
        Ok(Some(history)) => Ok(history),
        Ok(None) => Err(format!("there is no task {id}: `task list` with its board lists them")),
        Err(e) => Err(format!("cannot read task {id}: {e:#}")),
    }
}

/// `task list` of `board`: its open tasks, all with `all`, in id order.
pub(super) async fn list_board(
    access: &TaskAccess,
    board: &BoardPrefix,
    all: bool,
    colony: impl Future<Output = Vec<ColonyEntry>>,
) -> Result<String, String> {
    let read = access.stores.board_tasks(board).await.map_err(|e| format!("cannot read board {board}: {e:#}"))?;
    if read.tasks.is_empty() && access.stores.board(board).await.ok().flatten().is_none() {
        return Err(format!("there is no board {board}: `task list` without a board lists them"));
    }
    let set = TaskSet::new(read.tasks.iter().map(|s| s.task.clone()));
    let now = Utc::now();
    let mut shown: Vec<&Task> = set.tasks().filter(|t| all || !t.state.is_closed()).collect();
    shown.sort_by(|a, b| a.id.cmp(&b.id));
    if shown.is_empty() {
        return Ok(format!("Board {board} has no {}task.", if all { "" } else { "open " }));
    }
    let colony = if shown.iter().any(|task| Resume::needs_evidence(task)) { colony.await } else { Vec::new() };
    let mut text = format!("Board {board}, {} {}tasks:", shown.len(), if all { "" } else { "open " });
    for task in shown.iter().take(MAX_LISTED) {
        let status = match task.state {
            ants_proto::TaskState::Open if set.is_ready(task, now) => "ready",
            ants_proto::TaskState::Open => "blocked",
            state => state.as_str(),
        };
        let status = Resume::of(task, &colony, now).map_or_else(|| status.to_owned(), |resume| resume.label(now));
        let assignee = task.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
        let _ = write!(text, "\n- {} [{status}] P{} {assignee}: {}", task.id, task.priority, task.title);
        if task.state == ants_proto::TaskState::Waiting
            && let Some(marker) = task.wait.as_ref().and_then(ants_client::tasks::told_pull_blockers)
        {
            let _ = write!(text, " [{marker}]");
        }
    }
    if shown.len() > MAX_LISTED {
        let _ = write!(text, "\n- and {} more", shown.len() - MAX_LISTED);
    }
    for unreadable in &read.unreadable {
        let _ = write!(text, "\n- unreadable: {unreadable}");
    }
    Ok(text)
}

/// `task why`: every reason task `id` is not ready, its blockers read on whichever board they are, then the blocked
/// work naming it, a ready task's too ([`blocked::naming`]), read within `budget`; the colony's entries are `colony`'s.
pub(super) async fn why(
    access: &TaskAccess,
    id: &TaskId,
    ant: &UserId,
    colony: impl Future<Output = Option<Vec<ColonyEntry>>>,
    budget: std::time::Duration,
) -> Result<String, String> {
    let history = read_task(access, id).await?;
    let board = access.stores.board_tasks(&id.board()).await.map_err(|e| format!("cannot read its board: {e:#}"))?;
    let mut set = TaskSet::new(board.tasks.into_iter().map(|s| s.task));
    for blocker in history.task.blockers().filter(|b| b.board() != id.board()) {
        if let Ok(Some(other)) = access.stores.task(blocker).await {
            set.insert(other.task);
        }
    }
    let reasons: Vec<NotReady> = set.why(&history.task, Utc::now());
    let mut text = if reasons.is_empty() {
        format!("Task {id} is ready.")
    } else {
        let mut lines: Vec<String> = reasons.iter().map(|r| format!("- {r}")).collect();
        lines.extend(ants_client::tasks::trail_gate(&history.task).map(|why| format!("- {why}")));
        format!("Task {id} is not ready:\n{}", lines.join("\n"))
    };
    let blockers = async {
        let read = blocked::read_boards(access).await?;
        Ok::<_, String>(blocked::naming(access, &read, id, ant, colony.await.as_deref()).await)
    };
    let blockers = match tokio::time::timeout(budget, blockers).await {
        Ok(Ok(lines)) => lines,
        Ok(Err(e)) => vec![format!("blockers: not read ({e})")],
        Err(_) => vec!["blockers: not read (timed out)".to_owned()],
    };
    for line in blockers {
        let _ = write!(text, "\n{line}");
    }
    Ok(text)
}

/// The tasks of every board whose dependency names `id`, what it blocks and what is related to it, and the blocked work
/// naming it ([`blocked::naming`]), read from every board by `deadline`; the colony's entries are `colony`'s.
pub(super) async fn details(
    access: &TaskAccess,
    id: &TaskId,
    ant: &UserId,
    colony: impl Future<Output = Option<Vec<ColonyEntry>>>,
    deadline: tokio::time::Instant,
) -> Result<Details, String> {
    let read = blocked::read_boards(access).await?;
    let set = &read.set;
    let of = |kind| set.dependents(id, kind).into_iter().map(|t| format!("{} ({})", t.id, t.state.as_str())).collect();
    let dependents = Dependents { blocks: of(DepKind::Blocks), related: of(DepKind::Related) };
    let blockers = async { blocked::naming(access, &read, id, ant, colony.await.as_deref()).await };
    let blockers = tokio::time::timeout_at(deadline, blockers)
        .await
        .unwrap_or_else(|_| vec!["blockers: not read (timed out)".to_owned()]);
    Ok(Details { dependents, blockers })
}

/// What `task show` reads of every board: what depends on the task, and the lines of the blocked work naming it.
pub(super) struct Details {
    pub(super) dependents: Dependents,
    pub(super) blockers: Vec<String>,
}

/// What depends on a task, as `task show` lists it.
pub(super) struct Dependents {
    blocks: Vec<String>,
    related: Vec<String>,
}

/// The questions this ant asked on the threads of `task` that no answer was read to, or why they could not be read.
pub(super) async fn open_questions(
    access: &TaskAccess,
    task: &Task,
) -> Result<Vec<ants_client::questions::Open>, String> {
    let Some(QuestionReads { js, ant, reading, humans, behalf }) = &access.questions else { return Ok(Vec::new()) };
    let since = std::time::SystemTime::now() - QUESTIONS_SINCE;
    let open = crate::stream::questions::open_asked(js, ant, *reading, since, humans, behalf)
        .await
        .map_err(|e| format!("{e:#}"))?;
    Ok(ants_client::questions::on_task(&open, task).into_iter().cloned().collect())
}

/// The lines of `asked`, the questions to humans open on a task's threads, or why they could not be read.
fn asked_lines(text: &mut String, asked: &Result<Vec<ants_client::questions::Open>, String>) {
    match asked {
        Ok(open) => {
            for question in open {
                let _ = writeln!(
                    text,
                    "open question: message {} to {} on thread {}, no answer read yet: {}",
                    question.id,
                    question.to,
                    question.thread,
                    question.gist()
                );
            }
        }
        Err(e) => {
            let _ = writeln!(text, "open questions: not read ({e})");
        }
    }
}

fn dependent_lines(text: &mut String, details: &Result<Details, String>) {
    match details {
        Ok(Details { dependents, .. }) => {
            if !dependents.blocks.is_empty() {
                let _ = writeln!(text, "blocks: {}", dependents.blocks.join(", "));
            }
            if !dependents.related.is_empty() {
                let _ = writeln!(text, "related by: {}", dependents.related.join(", "));
            }
        }
        Err(e) => {
            let _ = writeln!(text, "dependents: not read ({e})");
        }
    }
}

fn blocker_lines(text: &mut String, details: &Result<Details, String>) {
    match details {
        Ok(Details { blockers, .. }) => {
            for line in blockers {
                let _ = writeln!(text, "{line}");
            }
        }
        Err(e) => {
            let _ = writeln!(text, "blockers: not read ({e})");
        }
    }
}

/// Neither a scan of every board nor a month of messages should hold up an already loaded task: `details` gets
/// the deadline `budget` sets, to cut its own reads short.
pub(super) async fn show_with_details<D>(
    history: &TaskHistory,
    details: impl FnOnce(tokio::time::Instant) -> D,
    questions: impl Future<Output = Result<Vec<ants_client::questions::Open>, String>>,
    colony: impl Future<Output = Vec<ColonyEntry>>,
    budget: std::time::Duration,
) -> String
where
    D: Future<Output = Result<Details, String>>,
{
    let deadline = tokio::time::Instant::now() + budget;
    let colony = async { if Resume::needs_evidence(&history.task) { colony.await } else { Vec::new() } };
    let (details, asked, colony) = tokio::join!(
        tokio::time::timeout_at(deadline, details(deadline.checked_sub(budget / 4).unwrap_or(deadline))),
        tokio::time::timeout_at(deadline, questions),
        tokio::time::timeout_at(deadline, colony),
    );
    let details = details.unwrap_or_else(|_| Err("timed out".into()));
    let asked = asked.unwrap_or_else(|_| Err("timed out".into()));
    show(history, &details, &asked, &colony.unwrap_or_default())
}

/// A task with its latest events, as `task show` shows it, what depends on it and the blocked work naming it
/// (`details`) and the questions to humans open on its threads (`asked`).
fn show(
    history: &TaskHistory,
    details: &Result<Details, String>,
    asked: &Result<Vec<ants_client::questions::Open>, String>,
    colony: &[ColonyEntry],
) -> String {
    let task = &history.task;
    let mut text = format!("Task {}: {}\n", task.id, task.title);
    if task.untrusted {
        let triage = if task.in_triage() { " It waits in the board lead's triage." } else { "" };
        let _ = writeln!(text, "{UNTRUSTED_TEXT}{triage}");
    }
    let assignee = task.assignee.as_ref().map_or_else(|| "none".to_owned(), |a| assigned(a, task.recoverable));
    let _ = writeln!(
        text,
        "{} {}, priority {}, assigned to {assignee}, created by {}",
        task.state.as_str(),
        task.kind.as_str(),
        task.priority,
        task.created_by
    );
    if let Some(area) = &task.area {
        let _ = writeln!(text, "area: {area}");
    }
    if task.no_trail {
        let _ = writeln!(text, "no_trail: new attempts are exempt from using a trail");
    }
    if let Some(review) = &task.review {
        let head = review.head.as_deref().map_or_else(String::new, |h| format!(" at the head {h}"));
        let pull = review.pull_request.as_deref().map_or_else(String::new, |url| format!(" in the pull request {url}"));
        let aspect = review
            .standing
            .as_ref()
            .map_or_else(|| format!("the {}", review.aspect), |member| format!("re-review by {member}"));
        let _ =
            writeln!(text, "reviews {} of {}{head}{pull}", aspect, task.id.parent().map_or_default(|p| p.to_string()));
    }
    if let Some(verdict) = task.verdict {
        let _ = writeln!(text, "verdict: {}", verdict.as_str());
    }
    if let Some(reason) = &task.reason {
        let _ = writeln!(text, "reason: {reason}");
    }
    if let Some(result) = &task.result_responsibility {
        let _ = writeln!(text, "result responsibility: {result}");
    }
    if let Some(until) = task.defer_until {
        let _ = writeln!(text, "deferred until {}", until.to_rfc3339());
    }
    for dep in &task.deps {
        let _ = writeln!(text, "{}: {}", dep.kind.shown(), dep.on);
    }
    dependent_lines(&mut text, details);
    for link in &task.links {
        if let Link::Reference { label, url } = link {
            let _ = writeln!(text, "reference: {label}: {url}");
        } else {
            let _ = writeln!(text, "link: {}", serde_json::to_string(link).unwrap_or_default());
        }
    }
    if let Some(attempt) = &task.attempt {
        let ended = attempt.ended.as_ref().map_or_else(|| "live".to_owned(), |e| format!("ended {}", e.end.as_str()));
        let place = task.thread_channel(&attempt.thread).map_or_default(|c| format!(" in channel {c}"));
        let _ = writeln!(
            text,
            "attempt {} of {}: {} on thread {}{place}, {ended}",
            task.attempts, attempt.ant, attempt.machine, attempt.thread
        );
        if let Some(branch) = &attempt.branch {
            let unpushed = if branch.unpushed { ", with commits not pushed" } else { "" };
            let _ = writeln!(text, "branch: {}{unpushed}", branch.name);
        }
        let _ = writeln!(text, "{}", ants_client::tasks::trail_text(attempt));
    }
    if let Some(why) = ants_client::tasks::trail_gate(task) {
        let _ = writeln!(text, "{why}");
    }
    for thread in &task.threads {
        let place =
            thread.channel.as_ref().map_or_else(|| " (the ant's own)".to_owned(), |c| format!(" in channel {c}"));
        let _ = writeln!(text, "thread {} for {}{place}", thread.thread, thread.assignee);
    }
    asked_lines(&mut text, asked);
    wait_lines(&mut text, task);
    let now = Utc::now();
    if let Some(resume) = Resume::of(task, colony, now) {
        let _ = writeln!(text, "execution: {}", resume.detail(now));
    }
    blocker_lines(&mut text, details);
    if !task.body.is_empty() {
        let _ = writeln!(text, "\n{}", task.body);
    }
    if !task.acceptance.is_empty() {
        let _ = writeln!(text, "\nAcceptance: {}", task.acceptance);
    }
    events(&mut text, history);
    text
}

fn wait_lines(text: &mut String, task: &Task) {
    if let Some(wait) = &task.wait {
        let spec = WaitSpec {
            kind: wait.kind,
            on: wait.on.clone(),
            deadline: wait.deadline,
            review_target: wait.review_target.clone(),
        };
        let state =
            wait.fired.as_ref().map_or_else(|| "armed".to_owned(), |f| format!("{:?}", f.outcome).to_lowercase());
        let _ = writeln!(text, "wait: {} ({state})", waited(&spec));
        if task.state == ants_proto::TaskState::Waiting
            && let Some(marker) = ants_client::tasks::told_pull_blockers(wait)
        {
            let _ = writeln!(text, "wait blocker: {marker}");
        }
        if let Some(revision) = wait.revision.filter(|_| wait.is_armed()) {
            let _ = writeln!(text, "input wait revision: {revision}");
        }
    }
}

/// The latest [`MAX_EVENTS`] events of the task's log, each answer for another marked with who answered for whom.
fn events(text: &mut String, history: &TaskHistory) {
    let skipped = history.events.len().saturating_sub(MAX_EVENTS);
    text.push_str(if skipped > 0 { "\nLatest events:" } else { "\nEvents:" });
    let mut answers = ants_proto::AnsweredFor::default();
    for (n, (_, event)) in history.events.iter().enumerate() {
        let answered = answers.next(event).map_or_default(|(on, by)| format!(" (answered for {on} by {by})"));
        if n >= skipped {
            let _ = write!(text, "\n- {}{answered}", event_line(event));
        }
    }
}

/// The assignee `to`, naming a recoverable assignment's mark.
fn assigned(to: &ants_proto::Assignee, recoverable: bool) -> String {
    let mark = if recoverable { " (recoverable: back to the pool once if held past its clock)" } else { "" };
    format!("{to}{mark}")
}

/// One event of a task's log, as `task show` lists it.
fn event_line(event: &TaskEvent) -> String {
    let at = event.at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let detail = match &event.change {
        TaskChange::Assigned { to: Some(to), recoverable } => {
            format!(" to {to}{}", if *recoverable { ", recoverable" } else { "" })
        }
        TaskChange::Assigned { to: None, .. } | TaskChange::Released { to: None, .. } => " to none".to_owned(),
        TaskChange::Recovered { reason } => format!(" back to the pool: {reason}"),
        TaskChange::AttemptStarted { thread, channel: None, .. } => format!(" on thread {thread}"),
        TaskChange::AttemptStarted { thread, channel: Some(channel), .. } => {
            format!(" on thread {thread} in channel {channel}")
        }
        TaskChange::WaitSet { wait } => format!(": {}", waited(wait)),
        TaskChange::InputSupplied { input, .. } => format!(": {input:?}"),
        TaskChange::Linked { link: Link::Reference { label, url } } => format!(" reference: {label}: {url}"),
        TaskChange::ReferenceRemoved { url } => format!(": {url}"),
        TaskChange::LinkReplaced {
            from: Link::PullRequest { url: from, .. },
            to: Link::PullRequest { url: to, merged, .. },
        } => format!(": {from} by {to}{}", if merged.is_some() { ", merged" } else { "" }),
        TaskChange::Noted { note } => format!(": {note}"),
        TaskChange::ResultResponsibility { url, action } => format!(": {url} {action}"),
        TaskChange::Closed { resolution, reason, verdict, .. } => {
            let verdict = verdict.map_or_default(|v| format!(" ({})", v.as_str()));
            format!(" {}{verdict}: {reason}", resolution.as_str())
        }
        TaskChange::AttemptTrailRun { run } => format!(" {run}"),
        TaskChange::AttemptNoTrail { reason } => format!(": {reason}"),
        TaskChange::Released { reason, to: Some(to) } => format!(" to {to}: {reason}"),
        TaskChange::Stalled { reason, .. } => format!(": {reason}"),
        _ => String::new(),
    };
    format!("{at} {} {}{detail}", event.by, event.change.name())
}

/// An entry of the ant's queue, as `task list` lists it.
pub(super) fn queued(entry: &TaskDue, resume: Option<&str>) -> String {
    let on = entry.thread.as_ref().map_or_default(|t| format!(" on thread {t}"));
    let state = match entry.reason {
        DueReason::Ready => "ready".to_owned(),
        DueReason::Pool => "ready in a pool".to_owned(),
        DueReason::Running => format!("being built{on}"),
        DueReason::Parked => {
            let wait = entry.wait.as_ref().map_or_else(|| "something".to_owned(), waited);
            format!("parked{on}, waiting on {wait}")
        }
        DueReason::WaitFired => format!("{}{on}", resume.unwrap_or("resume status unknown")),
    };
    format!("{} (priority {}): {state}", entry.task, entry.priority)
}

/// Read the current log records of entries whose wait fired. A replaced entry contributes no execution evidence.
pub(super) async fn held_resumes(access: &TaskAccess, due: &[TaskDue]) -> Vec<Task> {
    let waiting: Vec<_> = due
        .iter()
        .filter(|entry| entry.reason == DueReason::WaitFired)
        .map(|entry| (entry.task.clone(), entry.fence))
        .collect();
    let stores = &access.stores;
    let read = futures::stream::iter(waiting)
        .map(|(id, fence)| async move {
            let task = stores.last(&id).await.ok()??;
            task.attempt.as_ref().is_some_and(|attempt| Some(attempt.fence) == fence).then_some(task)
        })
        .buffer_unordered(8)
        .filter_map(std::future::ready)
        .collect();
    tokio::time::timeout(std::time::Duration::from_secs(3), read).await.unwrap_or_default()
}

/// What a wait waits on, and until when.
pub(super) fn waited(wait: &WaitSpec) -> String {
    let until = wait.deadline.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    match &wait.on {
        Some(on) if wait.kind == WaitKind::Review => format!("its reviews of the head {on} until {until}"),
        Some(on) if wait.kind == WaitKind::Input => format!("input from {on} or a board lead until {until}"),
        Some(on) => format!("{} {on} until {until}", wait.kind.as_str().replace('_', " ")),
        None if wait.kind == WaitKind::PullRequest => format!("its own pull request until {until}"),
        None if wait.kind == WaitKind::Review => format!("its reviews until {until}"),
        None => format!("the time {until}"),
    }
}

/// `refusal`, the keeper's answer to a change asked under an attempt when `declared`, as a sentence saying what to do.
pub(super) fn refused(refusal: &TaskRefusal, declared: bool) -> String {
    match refusal {
        TaskRefusal::Stale { task, .. } | TaskRefusal::NoLiveAttempt { task } if declared => format!(
            "the attempt at task {task} this call acted under has ended meanwhile (lost, or the task closed, \
             released or stalled elsewhere), so nothing was declared, and there is nothing to retry: `task show \
             {task}` shows where the task stands"
        ),
        TaskRefusal::NoSuchTask { .. } => format!("{refusal}: `task list` with its board lists the tasks"),
        TaskRefusal::NoSuchBoard { .. } => format!("{refusal}: `task list` without a board lists the boards"),
        TaskRefusal::TaskExists { task } => format!("{refusal}: `task show {task}` shows it"),
        TaskRefusal::NotAllowed { .. } => format!(
            "{refusal}: a human, or the lead of the board's team or of a team above it, makes that change; ask the \
             lead with send_message or ask_ant"
        ),
        TaskRefusal::WrongState { task, .. } => format!("{refusal}; `task show {task}` shows where it stands"),
        TaskRefusal::Cycle { .. } => format!(
            "{refusal}: leave out the closing dependency or replace the circular wait with a timed wait and ask the lead to resolve the order. Keep required reviews"
        ),
        TaskRefusal::LiveAttempt { task, .. } => format!("{refusal}: `task show {task}` shows whose"),
        TaskRefusal::NoLiveAttempt { task } | TaskRefusal::Stale { task, .. } => {
            format!("{refusal}: `task show {task}` shows where it stands")
        }
        TaskRefusal::NotReady { task, .. } => format!("{refusal}: `task why {task}` lists what holds it"),
        TaskRefusal::NoLog => format!("{refusal}; until a human does, the board cannot be used"),
        TaskRefusal::Unreadable { .. } => format!("{refusal}: a human repairs it; tell the thread's owner"),
        TaskRefusal::Busy { .. } => refusal.to_string(),
        TaskRefusal::Expired => "the request expired before the keeper took it: the clocks of this machine and of the \
                                 one running `ants keeper` disagree; tell the thread's owner"
            .to_owned(),
        TaskRefusal::Invalid { .. } => format!("{refusal}; correct it and call again"),
        TaskRefusal::TrailNeeded { .. } | TaskRefusal::ResultUnlanded { .. } => refusal.to_string(),
        TaskRefusal::BoardPaused { board, .. } => {
            format!("{refusal}: a human resumes it with `ants board resume {board}`; tell the thread's owner")
        }
        TaskRefusal::RemovalPreviewRequired { milestone }
        | TaskRefusal::RemovalPreviewInvalidated { milestone, .. } => {
            format!(
                "{refusal}: milestone(action: \"removal_preview\", milestone: \"{milestone}\", tasks: …) shows what \
                 leaving the scope does and its digest; once approved, ask again naming it (`preview_digest` on milestone's `remove`, \
                 `removal_preview_digest` on task's `close`)"
            )
        }
        TaskRefusal::NoSuchMilestone { .. }
        | TaskRefusal::BoardNotParticipating { .. }
        | TaskRefusal::MilestoneWrongPhase { .. }
        | TaskRefusal::MilestoneHeld { .. }
        | TaskRefusal::QueueStale { .. }
        | TaskRefusal::DisarmHeadMismatch { .. }
        | TaskRefusal::DisarmContradictsForge { .. }
        | TaskRefusal::PullAlreadyClosed { .. }
        | TaskRefusal::PullAlreadyLanded { .. }
        | TaskRefusal::ApprovalRequired { .. }
        | TaskRefusal::DecisionRequired { .. }
        | TaskRefusal::BoardNotReady { .. } => refusal.to_string(),
    }
}

/// What a change of `task` (none for a creation) left unanswered within [`TASKADM_WAIT`] tells.
pub(super) fn silent(task: Option<&TaskId>) -> String {
    let check = task.map_or_else(
        || "`task list` with the board tells whether it was".to_owned(),
        |task| format!("`task show {task}` tells whether it was"),
    );
    format!(
        "no keeper answered within {}s (`ants keeper`), so the change may not have been made: \
         {check}; while none answers, tell the thread's owner",
        TASKADM_WAIT.as_secs()
    )
}

#[cfg(test)]
mod tests {
    use ants_proto::TaskDraft;

    use super::*;

    #[tokio::test]
    async fn show_keeps_task_when_optional_reads_stall() {
        use std::future::{pending, ready};
        use std::time::Duration;
        let mut draft = TaskDraft::new("Ship it", 2);
        draft.body = "Read the report".into();
        draft.acceptance = "Verified".into();
        let task = draft.task(id(), &"dev-b".parse().unwrap(), Utc::now()).unwrap();
        let history = TaskHistory { task, last: 1, events: vec![], history_unavailable: false };
        let budget = Duration::ZERO;
        tokio::time::timeout(Duration::from_secs(1), async {
            let text = show_with_details(&history, |_| pending(), pending(), pending(), budget).await;
            for line in [
                "Read the report",
                "Acceptance: Verified",
                "dependents: not read (timed out)",
                "blockers: not read (timed out)",
                "open questions: not read (timed out)",
            ] {
                assert!(text.contains(line), "{text}");
            }
            let dependents = Dependents { blocks: vec!["sq-b2 (active)".into()], related: vec![] };
            let blockers = vec!["blockers:".to_owned(), "- wait cycle: task sq-a1".to_owned()];
            let details = Details { dependents, blockers };
            let text = show_with_details(&history, |_| ready(Ok(details)), pending(), pending(), budget).await;
            assert!(text.contains("blocks: sq-b2 (active)"), "{text}");
            assert!(text.contains("blockers:\n- wait cycle: task sq-a1\n"), "{text}");
        })
        .await
        .unwrap();
    }

    #[test]
    fn a_replaced_link_shows_both_urls() {
        let pull = |url: &str, merged| Link::PullRequest { url: url.to_owned(), number: Some(7), merged };
        let change = TaskChange::LinkReplaced {
            from: pull("https://hub.example/o/r/pulls/7", None),
            to: pull("https://hub.example/o/r#7", Some(ants_proto::MergedPull::default())),
        };
        let event = TaskEvent {
            task: id(),
            by: ants_proto::UserId::keeper(),
            at: Utc::now(),
            fence: None,
            request: None,
            change,
        };
        let line = event_line(&event);
        assert!(
            line.ends_with(" link_replaced: https://hub.example/o/r/pulls/7 by https://hub.example/o/r#7, merged"),
            "{line}"
        );
    }

    fn id() -> TaskId {
        "sq-a1".parse().unwrap()
    }

    #[test]
    fn a_stale_declaration_reads_as_an_ended_attempt_not_an_error_to_retry() {
        let stale = TaskRefusal::Stale { task: id(), fence: 7, live: None };
        let said = refused(&stale, true);
        assert!(said.starts_with("the attempt at task sq-a1 this call acted under has ended meanwhile"), "{said}");
        assert!(said.contains("nothing to retry") && !said.contains("try again"), "{said}");
        assert_eq!(refused(&TaskRefusal::NoLiveAttempt { task: id() }, true), said);
    }

    #[test]
    fn every_refusal_and_a_silent_keeper_say_what_to_do() {
        let refusals = [
            TaskRefusal::NoSuchTask { task: id() },
            TaskRefusal::NoSuchBoard { board: "sq".parse().unwrap() },
            TaskRefusal::TaskExists { task: id() },
            TaskRefusal::NotAllowed { by: "dev-a".parse().unwrap(), what: "assign sq-a1".to_owned() },
            TaskRefusal::WrongState { task: id(), state: ants_proto::TaskState::Done, why: "closed".to_owned() },
            TaskRefusal::Cycle { path: vec![id(), id()] },
            TaskRefusal::LiveAttempt { task: id(), fence: 3 },
            TaskRefusal::NoLiveAttempt { task: id() },
            TaskRefusal::Stale { task: id(), fence: 3, live: Some(9) },
            TaskRefusal::NotReady { task: id(), reasons: Vec::new() },
            TaskRefusal::NoLog,
            TaskRefusal::Unreadable { key: "sq.a1".to_owned(), why: "bad".to_owned() },
            TaskRefusal::Busy { task: id() },
            TaskRefusal::Expired,
            TaskRefusal::Invalid { why: "no title".to_owned() },
            TaskRefusal::BoardPaused { board: "sq".parse().unwrap(), by: "quang".parse().unwrap(), since: Utc::now() },
        ];
        for refusal in &refusals {
            let said = refused(refusal, false);
            let tells = ["`task", "lead", "human", "correct it", "try again", "owner", "leave out"];
            assert!(tells.iter().any(|t| said.contains(t)), "{refusal:?} tells nothing to do: {said}");
        }
        let said = silent(Some(&id()));
        assert!(said.starts_with("no keeper answered within 10s") && said.contains("`task show sq-a1`"), "{said}");
    }
}
