//! Shared task board view.
use crate::text::{after_colon, ago, columns, excerpt, left, one_line, short, since};
use ants_client::blockers::Blockers;
use ants_client::blockers::{Blocker, UnknownDetector};
use ants_client::questions::{Open, on_task};
use ants_client::tasks::waits_on;
use ants_client::tasks::{Resume, TrailMark, trail_mark};
use ants_proto::*;
use std::fmt::Write as _;
const TITLE_WIDTH: usize = 60;
use chrono::{DateTime, Utc};
use serde::Serialize;
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BoardView {
    pub board: Board,
    /// The lead of the board's team, its own or one from a team above it; None while it has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lead: Option<UserId>,
    /// The ants under the board's team, depth first in the order of members, then any other ant holding a task of the
    /// board.
    pub members: Vec<MemberView>,
    /// The open tasks of untrusted origin no one accepted yet, oldest first: the lead's to accept or assign.
    pub triage: Vec<TriageBrief>,
    /// The ready tasks unassigned or assigned to a team, in the ready order: any idle member may take them.
    pub unassigned: Vec<TaskBrief>,
    pub stalled: Vec<TaskBrief>,
    /// The members of the team holding no task.
    pub idle: Vec<UserId>,
    /// The blocked work naming a task of the board ([`BoardView::with_blockers`]).
    pub blockers: Vec<Blocker>,
    /// The detectors that could not judge the board.
    pub unknown_detectors: Vec<UnknownDetector>,
    /// Whether the blockers were read: a view without them shows no blockers section.
    #[serde(skip)]
    pub blockers_read: bool,
}

pub fn parse_kind(s: &str) -> Result<TaskKind, String> {
    serde_json::from_value(serde_json::Value::String(s.to_owned()))
        .map_err(|_| format!("{s}: a kind is task, bug, review, decision or epic"))
}
pub fn parse_dep_kind(s: &str) -> Result<DepKind, String> {
    DepKind::named_for_change(s).ok_or_else(|| format!("{s}: a dependency kind is blocks or related"))
}
pub fn parse_verdict(s: &str) -> Result<ants_proto::ReviewVerdict, String> {
    serde_json::from_value(serde_json::Value::String(s.to_owned()))
        .map_err(|_| format!("{s}: a verdict is approve or changes"))
}
pub fn parse_review(s: &str) -> Result<ants_proto::ReviewRule, String> {
    let usage = || format!("{s}: use ASPECT=ant:NAME[,ant:PEER], ASPECT=human:NAME[,human:PEER] or ASPECT=team:NAME");
    let (aspect, who) = s.split_once('=').ok_or_else(usage)?;
    let parse = |who: &str| {
        let (kind, name) = who.split_once(':').ok_or_else(usage)?;
        let name: UserId = name.trim().parse().map_err(|e| format!("{s}: {e}"))?;
        match kind.trim() {
            "ant" => Ok(Assignee::Ant { ant: name }),
            "team" => Ok(Assignee::Team { team: name }),
            "human" => Ok(Assignee::Human { human: name }),
            _ => Err(usage()),
        }
    };
    let (primary, alternate) = who.split_once(',').map_or((who, None), |(by, alternate)| (by, Some(alternate)));
    let rule = ants_proto::ReviewRule {
        aspect: aspect.trim().to_owned(),
        by: parse(primary)?,
        alternate: alternate.map(parse).transpose()?,
    };
    ants_proto::check_reviews(std::slice::from_ref(&rule)).map_err(|e| format!("{s}: {e}"))?;
    Ok(rule)
}
pub fn parse_state(s: &str) -> Result<TaskState, String> {
    serde_json::from_value(serde_json::Value::String(s.to_owned()))
        .map_err(|_| format!("{s}: a state is open, active, waiting, stalled, deferred, done or failed"))
}
pub fn parse_time(s: &str) -> Result<DateTime<Utc>, String> {
    if let Ok(duration) = ants_proto::duration::parse(s) {
        let delta = chrono::TimeDelta::from_std(duration).map_err(|e| format!("{s}: {e}"))?;
        return Ok(Utc::now() + delta);
    }
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|_| format!("{s}: give a duration from now, such as 2h or 3d, or an RFC 3339 time"))
}

/// A task's state at `now`, using the same readiness rule as every reader.
pub fn status(set: &TaskSet, task: &Task, now: DateTime<Utc>) -> &'static str {
    match task.state {
        TaskState::Open | TaskState::Deferred if set.is_ready(task, now) => "ready",
        TaskState::Open => "blocked",
        state => state.as_str(),
    }
}

pub fn assignee_label(task: &Task) -> String {
    task.assignee.as_ref().map_or_else(|| "-".to_owned(), ToString::to_string)
}

/// A task refusal as a human-readable sentence with the next safe command.
pub fn refusal(refusal: &TaskRefusal) -> String {
    match refusal {
            TaskRefusal::NoSuchTask { .. } => format!("{refusal}: `ants task list` lists the tasks"),
            TaskRefusal::NoSuchBoard { board } => format!("{refusal}: `ants board list` lists the boards, and `ants board create {board} --title TITLE --team TEAM` makes it"),
            TaskRefusal::TaskExists { task } => format!("{refusal}: `ants task show {task}` shows it"),
            TaskRefusal::NotAllowed { .. } => format!("{refusal}: a human, or the lead of the board's team or of a team above it, makes that change"),
            TaskRefusal::WrongState { task, .. } => format!("{refusal} (`ants task show {task}` shows it)"),
            TaskRefusal::Cycle { .. } => format!("{refusal}: leave out the closing dependency or replace the circular wait with a timed wait and ask the lead to resolve the order. Keep required reviews"),
            TaskRefusal::LiveAttempt { task, .. } | TaskRefusal::NoLiveAttempt { task } => format!("{refusal}: `ants task show {task}` shows its attempt"),
            TaskRefusal::Stale { task, .. } => format!("{refusal}: `ants task show {task}` reads it again"),
            TaskRefusal::NotReady { task, .. } => format!("{refusal}: `ants task why {task}` lists what holds it"),
            TaskRefusal::NoLog => format!("the bus keeps no {TASKS_BUCKET} (`ants-server init` creates it)"),
            TaskRefusal::Unreadable { key, why } if key == TEAM_DIRECTORY_KEY => format!("the team directory breaks the rules ({why}): `ants team repair` shows and repairs it"),
            TaskRefusal::Unreadable { .. } => format!("{refusal}: a task whose last record is broken changes no more; `ants task list` lists the others"),
            TaskRefusal::Busy { .. } | TaskRefusal::TrailNeeded { .. } | TaskRefusal::ResultUnlanded { .. } => refusal.to_string(),
            TaskRefusal::Expired => "the request expired before the keeper took it: check that the clocks of this machine and of the one running `ants-server keeper` agree, then ask again".to_owned(),
            TaskRefusal::Invalid { .. } => format!("{refusal}; correct it and ask again"),
            TaskRefusal::BoardPaused { board, .. } => format!("{refusal}: `ants board resume {board}` resumes it"),
            TaskRefusal::NoSuchMilestone { .. } | TaskRefusal::BoardNotParticipating { .. } | TaskRefusal::MilestoneWrongPhase { .. } | TaskRefusal::MilestoneHeld { .. } | TaskRefusal::QueueStale { .. } | TaskRefusal::RemovalPreviewRequired { .. } | TaskRefusal::RemovalPreviewInvalidated { .. } | TaskRefusal::DisarmHeadMismatch { .. } | TaskRefusal::DisarmContradictsForge { .. } | TaskRefusal::PullAlreadyClosed { .. } | TaskRefusal::PullAlreadyLanded { .. } | TaskRefusal::ApprovalRequired { .. } | TaskRefusal::DecisionRequired { .. } | TaskRefusal::BoardNotReady { .. } => refusal.to_string(),
        }
}

/// The task table shared by the CLI and chat.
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

pub fn line(task: &Task) -> String {
    let assignee = task.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
    format!("{} [{}] P{} {assignee}: {}", task.id, task.state.as_str(), task.priority, task.title)
}

pub fn board_line(board: &Board) -> String {
    let reviews = match board.reviews.as_slice() {
        [] => String::new(),
        rules => format!("; reviews {}", reviews_text(rules)),
    };
    let channel = board.channel.as_ref().map_or_else(String::new, |c| format!(", channel #{c}"));
    format!("board {}: {}; team {}, owner {}{channel}{reviews}", board.prefix, board.title, board.team, board.owner)
}

pub fn reviews_text(rules: &[ants_proto::ReviewRule]) -> String {
    rules
        .iter()
        .map(|r| match &r.alternate {
            Some(alternate) => format!("{} by {} (alternate {alternate})", r.aspect, r.by),
            None => format!("{} by {}", r.aspect, r.by),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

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

/// A task's fields and readiness, shared by the command and chat.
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
        let head = review.head.as_deref().map_or_default(|h| format!(" at {h}"));
        let pull = review.pull_request.as_deref().map_or_default(|url| format!(" in {url}"));
        field("reviews", format!("{}{head}{pull}", review.aspect));
    }
    if let Some(until) = task.defer_until {
        field("deferred until", until.to_rfc3339());
    }
    if let Some(verdict) = task.verdict {
        field("verdict", verdict.as_str().to_owned());
    }
    if let Some(reason) = &task.reason {
        field("reason", one_line(reason, 200));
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
        field("trail", one_line(&ants_client::tasks::trail_text(attempt), 2000));
    }
    if let Some(why) = ants_client::tasks::trail_gate(task) {
        field("trail gate", why);
    }
    if let Some(wait) = &task.wait {
        field("wait", wait_text(wait, now));
        if task.state == TaskState::Waiting
            && let Some(marker) = ants_client::tasks::told_pull_blockers(wait)
        {
            field("wait blocker", marker);
        }
    }
    task_conversations(task, asked, now, &mut field);
    if task.attempts > 0 {
        field("attempts", format!("{} ({} missed)", task.attempts, task.misses));
    }
    for link in &task.links {
        if let Link::Reference { label, url } = link {
            field("reference", format!("{label}: {url}"));
        } else {
            field("link", ants_client::tasks::link_text(link));
        }
    }
    field("created", format!("{} by {}", task.created_at.to_rfc3339(), task.created_by));
    let body = |label: &str, text: &str| (!text.is_empty()).then(|| format!("{label}:{}", after_colon(text)));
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

fn task_conversations(task: &Task, asked: &[Open], now: DateTime<Utc>, field: &mut impl FnMut(&str, String)) {
    for question in on_task(asked, task) {
        let gist = one_line(&ants_proto::lines(&question.gist()), 200);
        let ago = ago(question.at, now);
        field(
            "asks",
            format!(
                "{} asked {} {ago}, open: message {} on {}: {gist}",
                question.from, question.to, question.id, question.thread
            ),
        );
    }
    for thread in &task.threads {
        let place = thread.channel.as_ref().map_or_else(|| " (the ant's own)".to_owned(), |c| format!(" in #{c}"));
        field("thread", format!("{} for {}{place}", thread.thread, thread.assignee));
    }
}

fn attempt_text(task: &Task, attempt: &Attempt, now: DateTime<Utc>) -> String {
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

fn wait_text(wait: &Wait, now: DateTime<Utc>) -> String {
    let what = waits_on(wait.kind, wait.on.as_deref());
    match &wait.fired {
        Some(fired) => {
            let how = match &fired.supplier {
                Some(by) if fired.outcome == WaitOutcome::Answered => match &wait.on {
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
            format!("{what}, for {}, deadline {}{revision}", short(since(wait.set_at, now)), left(wait.deadline, now))
        }
    }
}
pub fn blocker_lines(found: &[&Blocker], unknown: &[UnknownDetector]) -> Vec<String> {
    let mut lines = vec![if found.is_empty() { "blockers: none" } else { "blockers:" }.to_owned()];
    lines.extend(found.iter().flat_map(|b| blocker_text(b)));
    lines.extend(unknown.iter().map(unknown_text));
    lines
}

/// The board table, including readiness across all boards.
pub fn board_table(boards: &[Board], set: &TaskSet, now: DateTime<Utc>) -> String {
    if boards.is_empty() {
        return "no boards".into();
    }
    let ready = set.ready(now);
    let mut rows =
        vec![["BOARD", "TITLE", "TEAM", "OWNER", "CHANNEL", "OPEN", "READY", "PAUSED"].map(str::to_owned).to_vec()];
    for board in boards {
        let on = |t: &Task| t.id.board() == board.prefix;
        rows.push(vec![
            board.prefix.to_string(),
            excerpt(&board.title, 40),
            board.team.to_string(),
            board.owner.to_string(),
            board.channel.as_ref().map_or_else(|| "-".to_owned(), |c| format!("#{c}")),
            set.tasks().filter(|t| on(t) && !t.state.is_closed()).count().to_string(),
            ready.iter().filter(|t| on(t)).count().to_string(),
            board
                .paused
                .as_ref()
                .map_or_else(|| "-".to_owned(), |p| format!("by {} for {}", p.by, short(since(p.at, now)))),
        ]);
    }
    columns(&rows)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Who {
    Named(UserId),
    Is(Assignee),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MemberView {
    pub ant: UserId,
    /// Whether it leads the board's team.
    pub lead: bool,
    /// Whether it is under the board's team; an ant elsewhere shows only while it holds a task of the board.
    pub on_team: bool,
    /// The tasks its live attempts work on, active or waiting.
    pub in_hand: Vec<InHand>,
    /// The ready tasks assigned to it, not started, in the ready order.
    pub ready: Vec<TaskId>,
    /// How many of the tasks in hand count against its `max_held`: those other than reviews.
    pub held: usize,
    /// The tasks it may hold before its daemon starts no new one ([`BoardView::with_caps`]); None while it has no cap
    /// or the colony's entry is unread.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_held: Option<u32>,
    /// An own ready task a parked entry waits on, whether on this board or another.
    #[serde(skip)]
    ready_dependency: bool,
}
impl MemberView {
    /// Whether the member holds as many tasks as its `max_held` allows and no own ready task a parked one waits on
    /// is due.
    pub fn at_cap(&self) -> bool {
        self.max_held.is_some_and(|max| self.held >= max as usize) && !self.ready_dependency
    }
}

/// A task a live attempt works on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InHand {
    pub task: TaskId,
    pub title: String,
    /// Active or waiting.
    pub state: TaskState,
    /// Since when it is in that state: its wait set, its wait fired, or its attempt started.
    pub since: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait: Option<WaitView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<Resume>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<Branch>,
    /// Its live trail gate, skip or exemption ([`trail_mark`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trail: Option<TrailMark>,
    /// The ids of the messages with questions to a human on the task's threads that no answer was read to, whatever
    /// the task waits on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub asking: Vec<Uuid>,
}

/// What a waiting task waits on, and until when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WaitView {
    pub kind: WaitKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on: Option<String>,
    pub deadline: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub told_blockers: Vec<String>,
}

/// A task in a line of the board's lists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TaskBrief {
    pub task: TaskId,
    pub title: String,
    pub priority: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub area: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub assignee: Option<Assignee>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Since when it is in its state, as near as the task tells: its attempt's end, else its last change.
    pub since: DateTime<Utc>,
    /// Its `no_trail` flag, or its latest attempt having skipped the trail ([`trail_mark`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trail: Option<TrailMark>,
}

/// A task in the lead's triage: who created it and when, its title data from outside trust.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TriageBrief {
    pub task: TaskId,
    pub title: String,
    pub priority: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub area: Option<String>,
    /// The ant, human or webhook that created it.
    pub created_by: UserId,
    pub created_at: DateTime<Utc>,
}

impl TriageBrief {
    fn of(task: &Task) -> Self {
        Self {
            task: task.id.clone(),
            title: task.title.clone(),
            priority: task.priority,
            area: task.area.clone(),
            created_by: task.created_by.clone(),
            created_at: task.created_at,
        }
    }
}

impl TaskBrief {
    fn of(task: &Task) -> Self {
        let since = task.attempt.as_ref().and_then(|a| a.ended.as_ref()).map_or(task.updated_at, |e| e.at);
        Self {
            task: task.id.clone(),
            title: task.title.clone(),
            priority: task.priority,
            area: task.area.clone(),
            assignee: task.assignee.clone(),
            reason: task.reason.clone(),
            since,
            trail: trail_mark(task),
        }
    }
}

impl BoardView {
    /// The view of `board` at `now`, its tasks those of `set` under its prefix, its members those of its team in
    /// `directory`.
    pub fn of(board: &Board, set: &TaskSet, directory: &TeamDirectory, now: DateTime<Utc>) -> Self {
        let tasks: Vec<&Task> = set.tasks().filter(|t| t.id.board() == board.prefix).collect();
        let all_ready = set.ready(now);
        let ready: Vec<&Task> = all_ready.iter().copied().filter(|t| t.id.board() == board.prefix).collect();
        let lead = directory.lead_of(&board.team).ok().cloned();
        let mut ants = directory.ants_under(&board.team);
        let team_size = ants.len();
        for task in &tasks {
            if let Some(attempt) = task.live_attempt()
                && !ants.contains(&attempt.ant)
            {
                ants.push(attempt.ant.clone());
            }
        }
        let members: Vec<MemberView> = ants
            .into_iter()
            .enumerate()
            .map(|(at, ant)| {
                let mut in_hand: Vec<InHand> = tasks
                    .iter()
                    .filter(|t| t.live_attempt().is_some_and(|a| a.ant == ant))
                    .map(|t| in_hand(t, now))
                    .collect();
                in_hand.sort_by(|a, b| (a.since, &a.task).cmp(&(b.since, &b.task)));
                let ready = ready
                    .iter()
                    .filter(|t| t.assignee.as_ref().is_some_and(|a| a.is_ant(&ant)))
                    .map(|t| t.id.clone())
                    .collect();
                let held = set
                    .tasks()
                    .filter(|t| t.kind != TaskKind::Review && t.live_attempt().is_some_and(|a| a.ant == ant))
                    .count();
                let ready_dependency = board.paused.is_none()
                    && all_ready.iter().any(|target| {
                        target.id.board() == board.prefix
                            && target.assignee.as_ref().is_some_and(|a| a.is_ant(&ant))
                            && set.tasks().any(|t| {
                                t.live_attempt()
                                    .filter(|a| a.ant == ant)
                                    .and_then(|a| t.wait.as_ref().filter(|w| w.fence == a.fence && w.is_armed()))
                                    .is_some_and(|w| {
                                        ants_client::readiness::task_waits_on(w.kind, w.on.as_deref(), &target.id)
                                    })
                            })
                    });
                MemberView {
                    lead: lead.as_ref() == Some(&ant),
                    on_team: at < team_size,
                    ant,
                    in_hand,
                    ready,
                    held,
                    max_held: None,
                    ready_dependency,
                }
            })
            .collect();
        let mut triage: Vec<TriageBrief> =
            tasks.iter().filter(|t| t.in_triage() && !t.state.is_closed()).map(|t| TriageBrief::of(t)).collect();
        triage.sort_by(|a, b| (a.created_at, &a.task).cmp(&(b.created_at, &b.task)));
        let unassigned = ready
            .iter()
            .filter(|t| matches!(t.assignee, None | Some(Assignee::Team { .. })))
            .map(|t| TaskBrief::of(t))
            .collect();
        let mut stalled: Vec<TaskBrief> =
            tasks.iter().filter(|t| t.state == TaskState::Stalled).map(|t| TaskBrief::of(t)).collect();
        stalled.sort_by(|a, b| (a.priority, a.since, &a.task).cmp(&(b.priority, b.since, &b.task)));
        let idle = members.iter().filter(|m| m.on_team && m.in_hand.is_empty()).map(|m| m.ant.clone()).collect();
        Self {
            board: board.clone(),
            lead,
            members,
            triage,
            unassigned,
            stalled,
            idle,
            blockers: Vec::new(),
            unknown_detectors: Vec::new(),
            blockers_read: false,
        }
    }

    /// The view with the blocked work of `found` naming a task of the board, and the detectors that could not judge
    /// it ([`Blockers::of_board`]).
    #[must_use]
    pub fn with_blockers(mut self, found: &Blockers) -> Self {
        let of_board = found.of_board(&self.board.prefix);
        self.blockers = of_board.blockers;
        self.unknown_detectors = of_board.unknown_detectors;
        self.blockers_read = true;
        self
    }

    /// The queue as the keeper holds it: it alone says whether an own ready dependency on another board is due
    /// rather than held by a milestone focus or a board pause. An empty or missing entry is not due.
    #[must_use]
    pub fn with_queue(mut self, queue: &[TaskDue]) -> Self {
        for member in &mut self.members {
            member.ready_dependency = queue.iter().any(|d| {
                d.holder.is_ant(&member.ant)
                    && !(d.task.board() == self.board.prefix && self.board.paused.is_some())
                    && ants_client::readiness::ready_dependency(queue, d)
            });
        }
        self
    }

    /// Whether `other` shows the same, the blockers' elapsed times aside: what `--follow` prints again on.
    pub fn same(&self, other: &Self) -> bool {
        let strip = |view: &Self| {
            let mut view = view.clone();
            view.blockers.iter_mut().for_each(|b| b.elapsed_secs = None);
            view
        };
        strip(self) == strip(other)
    }

    /// The view with each task in hand marked that has a question of `asked` on its threads, as `set` holds the task.
    #[must_use]
    pub fn with_questions(mut self, set: &TaskSet, asked: &[Open]) -> Self {
        for hand in self.members.iter_mut().flat_map(|m| &mut m.in_hand) {
            if let Some(task) = set.get(&hand.task) {
                hand.asking = on_task(asked, task).into_iter().map(|q| q.id).collect();
            }
        }
        self
    }

    /// The view with each member's `max_held` from the colony `entries` of its ant, as its daemon reads it: the live
    /// entry with the newest heartbeat at `now`. A member at its cap is no longer idle.
    #[must_use]
    pub fn with_caps(mut self, entries: &[ColonyEntry], now: DateTime<Utc>) -> Self {
        for member in &mut self.members {
            let live = entries.iter().filter(|e| e.ant == member.ant && ants_client::teams::is_live(e, now));
            member.max_held = live.max_by_key(|e| e.heartbeat_at).and_then(|e| e.max_held);
        }
        let capped: Vec<&UserId> = self.members.iter().filter(|m| m.at_cap()).map(|m| &m.ant).collect();
        self.idle.retain(|ant| !capped.contains(&ant));
        self
    }

    /// Attach resume evidence from the same colony snapshot used for member capacity.
    #[must_use]
    pub fn with_resumes(mut self, set: &TaskSet, entries: &[ColonyEntry], now: DateTime<Utc>) -> Self {
        for hand in self.members.iter_mut().flat_map(|member| &mut member.in_hand) {
            hand.resume = set.get(&hand.task).and_then(|task| Resume::of(task, entries, now));
        }
        self
    }

    /// The view as text at `now`.
    pub fn text(&self, now: DateTime<Utc>) -> String {
        self.lines(now).into_iter().map(|(_, line)| line).collect::<Vec<_>>().join("\n")
    }

    /// The view at `now` as the lines of [`Self::text`], each with the task it names first, if any: a member's task in
    /// hand, a row of the triage, of the unassigned ready tasks or of the stalled ones.
    pub fn lines(&self, now: DateTime<Utc>) -> Vec<(Option<TaskId>, String)> {
        let board = &self.board;
        let lead = self.lead.as_ref().map_or_else(|| "no lead".to_owned(), |l| format!("lead {l}"));
        let channel = board.channel.as_ref().map_or_default(|c| format!("; tasks' threads start in #{c}"));
        let mut lines = vec![
            (None, format!("board {}: {}", board.prefix, board.title)),
            (None, format!("  team {} ({lead}); owner {}{channel}", board.team, board.owner)),
        ];
        if let Some(description) = &board.description {
            lines.push((None, format!("  description:{}", after_colon(description))));
        }
        if let Some(pause) = &board.paused {
            lines.push((
                None,
                format!(
                    "  paused by {} for {}: no new attempt starts, the live ones go on; `ants board resume {}` resumes \
                     it",
                    pause.by,
                    short(since(pause.at, now)),
                    board.prefix
                ),
            ));
        }
        lines.push((None, "members:".to_owned()));
        if self.members.is_empty() {
            lines.push((None, format!("  none: team {} holds no ant", board.team)));
        }
        for member in &self.members {
            let mut name = member.ant.to_string();
            if member.lead {
                name.push_str(" ★ lead");
            }
            if !member.on_team {
                let _ = write!(name, " (not on team {})", board.team);
            }
            if let Some(max) = member.max_held {
                let _ =
                    write!(name, " (held {}/{max}{})", member.held, if member.at_cap() { ", at its cap" } else { "" });
            }
            let ready = match member.ready.as_slice() {
                [] => String::new(),
                ids => format!(
                    "; {} ready assigned: {}",
                    ids.len(),
                    ids.iter().map(TaskId::as_str).collect::<Vec<_>>().join(", ")
                ),
            };
            if member.in_hand.is_empty() {
                lines.push((member.ready.first().cloned(), format!("  {name}: idle{ready}")));
                continue;
            }
            for (i, hand) in member.in_hand.iter().enumerate() {
                let what = in_hand_text(hand, now);
                let ready = if i == 0 { ready.as_str() } else { "" };
                lines.push((Some(hand.task.clone()), format!("  {name}: {what}{ready}")));
            }
        }
        if self.members.iter().flat_map(|m| &m.in_hand).any(|h| h.trail == Some(TrailMark::Blocked)) {
            lines.push((
                None,
                "  [trail gate]: development waits for a linked trail run or a recorded skip reason.".to_owned(),
            ));
        }
        let rows = |lines: &mut Vec<(Option<TaskId>, String)>, ids: Vec<&TaskId>, rows: Vec<Vec<String>>| {
            let text = columns(&rows);
            lines.extend(ids.into_iter().zip(text.lines()).map(|(id, l)| (Some(id.clone()), format!("  {l}"))));
        };
        if self.triage.is_empty() {
            lines.push((None, "triage: none".to_owned()));
        } else {
            lines.push((None, "triage (of untrusted origin: the lead accepts or assigns each):".to_owned()));
            let ids = self.triage.iter().map(|b| &b.task).collect();
            rows(&mut lines, ids, self.triage.iter().map(|b| triage_row(b, now)).collect());
        }
        for (label, briefs, stalled) in
            [("unassigned ready", &self.unassigned, false), ("stalled", &self.stalled, true)]
        {
            if briefs.is_empty() {
                lines.push((None, format!("{label}: none")));
                continue;
            }
            lines.push((None, format!("{label}:")));
            let ids = briefs.iter().map(|b| &b.task).collect();
            rows(&mut lines, ids, briefs.iter().map(|b| brief_row(b, stalled, now)).collect());
        }
        let idle = if self.idle.is_empty() {
            "none".to_owned()
        } else {
            self.idle.iter().map(UserId::as_str).collect::<Vec<_>>().join(", ")
        };
        lines.push((None, format!("idle members: {idle}")));
        if self.blockers_read {
            lines.extend(self.blocker_lines());
        }
        lines
    }

    /// The blockers section of [`Self::lines`], each blocker's lines naming its task.
    fn blocker_lines(&self) -> Vec<(Option<TaskId>, String)> {
        let head = if self.blockers.is_empty() { "blockers: none" } else { "blockers:" };
        let mut lines = vec![(None, head.to_owned())];
        for blocker in &self.blockers {
            lines.extend(crate::tasks::blocker_text(blocker).map(|line| (Some(blocker.task.task.clone()), line)));
        }
        lines.extend(self.unknown_detectors.iter().map(|u| (None, crate::tasks::unknown_text(u))));
        lines
    }

    /// How many of the board's ready tasks the idle members of its team could take: those nobody holds and those
    /// assigned to an ant, not started.
    pub fn ready(&self) -> usize {
        self.unassigned.len() + self.members.iter().map(|m| m.ready.len()).sum::<usize>()
    }

    /// Whether the board runs empty: fewer ready tasks than idle members, as the owner's notice tells it
    /// ([`ants_proto::NoticeKind::BoardEmpty`]).
    pub fn running_empty(&self) -> bool {
        self.ready() < self.idle.len()
    }
}

fn in_hand(task: &Task, now: DateTime<Utc>) -> InHand {
    let attempt = task.live_attempt().expect("a task in hand has a live attempt");
    let wait = task.wait.as_ref().filter(|w| w.fence == attempt.fence);
    let since = match (task.state, wait) {
        (TaskState::Waiting, Some(w)) => w.set_at,
        (_, Some(w)) => w.fired.as_ref().map_or(attempt.started_at, |f| f.at),
        (_, None) => attempt.started_at,
    };
    let waiting = wait.filter(|w| w.is_armed() && task.state == TaskState::Waiting);
    InHand {
        task: task.id.clone(),
        title: task.title.clone(),
        state: task.state,
        since,
        wait: waiting.map(|w| WaitView {
            kind: w.kind,
            on: w.on.clone(),
            deadline: w.deadline,
            told_blockers: w.told_blockers.clone(),
        }),
        resume: Resume::of(task, &[], now),
        branch: attempt.branch.clone(),
        trail: trail_mark(task),
        asking: Vec::new(),
    }
}

/// A task in hand: `sq-1rm active for 12m: title`, `sq-1rm waiting for 1h on pull_request URL (deadline in 3h): title`,
/// marked before the title as [`trail_mark`] says.
fn in_hand_text(hand: &InHand, now: DateTime<Utc>) -> String {
    let long = short(since(hand.since, now));
    let status = hand.resume.as_ref().map_or_else(|| format!("{} for {long}", hand.state.as_str()), |r| r.label(now));
    let wait = hand.wait.as_ref().map_or_default(|w| {
        let blockers = if w.told_blockers.is_empty() {
            String::new()
        } else {
            format!(" [told blocker: only the ant clears: {}]", w.told_blockers.join("; "))
        };
        format!(" on {} (deadline in {}){blockers}", waits_on(w.kind, w.on.as_deref()), left(w.deadline, now))
    });
    let branch = hand.branch.as_ref().filter(|b| b.unpushed).map_or_default(|b| format!(" [{} not pushed]", b.name));
    let trail = hand.trail.map_or_default(|m| format!(" {}", m.as_str()));
    let asking = match hand.asking.as_slice() {
        [] => String::new(),
        ids => {
            let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
            format!(" [asks a human, unanswered: message {}]", ids.join(", "))
        }
    };
    format!("{} {status}{wait}{branch}{trail}{asking}: {}", hand.task, excerpt(&hand.title, TITLE_WIDTH))
}

/// A row of the board's lists: id, priority, area or assignee, and for a stalled task how long and why; its title
/// last, marked as [`trail_mark`] says.
fn brief_row(brief: &TaskBrief, stalled: bool, now: DateTime<Utc>) -> Vec<String> {
    let mut row = vec![brief.task.to_string(), format!("P{}", brief.priority)];
    if stalled {
        row.push(brief.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string));
        let why = brief.reason.as_deref().map_or_default(|r| format!(": {}", one_line(r, 80)));
        row.push(format!("for {}{why}", short(since(brief.since, now))));
    } else {
        let mut place = brief.area.clone().unwrap_or_else(|| "-".to_owned());
        if let Some(Assignee::Team { team }) = &brief.assignee {
            let _ = write!(place, " (team {team})");
        }
        row.push(place);
    }
    let trail = brief.trail.map_or_default(|m| format!(" {}", m.as_str()));
    row.push(format!("{}{trail}", excerpt(&brief.title, TITLE_WIDTH)));
    row
}

/// A row of the triage: id, priority, who created it and how long ago, and its title, data from outside trust.
fn triage_row(brief: &TriageBrief, now: DateTime<Utc>) -> Vec<String> {
    vec![
        brief.task.to_string(),
        format!("P{}", brief.priority),
        format!("by {} {} ago", brief.created_by, short(since(brief.created_at, now))),
        excerpt(&brief.title, TITLE_WIDTH),
    ]
}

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

impl std::str::FromStr for Who {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        let name = |s: &str| crate::cmd::parse_ant(s);
        Ok(match s.split_once(':') {
            Some(("ant", ant)) => Self::Is(Assignee::Ant { ant: name(ant)? }),
            Some(("team", team)) => Self::Is(Assignee::Team { team: name(team)? }),
            Some(("human", human)) => Self::Is(Assignee::Human { human: name(human)? }),
            Some((kind, _)) => return Err(format!("{kind}: name an ant:, team: or human:, or none")),
            None => Self::Named(name(s)?),
        })
    }
}

impl Who {
    /// The assignee named, a bare name taken as a team of `directory`, a human of `humans`, else an ant.
    pub fn resolve(self, directory: &TeamDirectory, humans: &Humans) -> Assignee {
        match self {
            Self::Is(assignee) => assignee,
            Self::Named(team) if directory.is_team(&team) => Assignee::Team { team },
            Self::Named(human) if humans.contains(&human) => Assignee::Human { human },
            Self::Named(ant) => Assignee::Ant { ant },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_task_log_names_the_service_command_that_creates_it() {
        assert_eq!(refusal(&TaskRefusal::NoLog), "the bus keeps no ants_tasks (`ants-server init` creates it)");
    }
}
