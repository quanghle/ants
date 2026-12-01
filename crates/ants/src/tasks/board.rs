//! A board as `ants board show` prints it ([`BoardView`]): whether it is paused, each member of the board's team with
//! the tasks in its hand, their state, what each waits on and for how long; then the tasks of untrusted origin in the
//! lead's triage, the ready tasks nobody holds, the stalled tasks and the idle members. A pure function of the board,
//! the tasks as the log holds them and the team directory.

use std::fmt::Write as _;

use ants_proto::{Assignee, Board, Branch, Task, TaskId, TaskSet, TaskState, TeamDirectory, UserId, WaitKind};
use chrono::{DateTime, Utc};
use serde::Serialize;

use super::{TITLE_WIDTH, waits_on};
use crate::text::{columns, excerpt, left, short, since};

/// What `ants board show` prints of a board.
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
}

/// A member and what it holds of the board.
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
    pub branch: Option<Branch>,
}

/// What a waiting task waits on, and until when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WaitView {
    pub kind: WaitKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on: Option<String>,
    pub deadline: DateTime<Utc>,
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
        }
    }
}

impl BoardView {
    /// The view of `board` at `now`, its tasks those of `set` under its prefix, its members those of its team in
    /// `directory`.
    pub fn of(board: &Board, set: &TaskSet, directory: &TeamDirectory, now: DateTime<Utc>) -> Self {
        let tasks: Vec<&Task> = set.tasks().filter(|t| t.id.board() == board.prefix).collect();
        let ready: Vec<&Task> = set.ready(now).into_iter().filter(|t| t.id.board() == board.prefix).collect();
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
                    .map(|t| in_hand(t))
                    .collect();
                in_hand.sort_by(|a, b| (a.since, &a.task).cmp(&(b.since, &b.task)));
                let ready = ready
                    .iter()
                    .filter(|t| t.assignee.as_ref().is_some_and(|a| a.is_ant(&ant)))
                    .map(|t| t.id.clone())
                    .collect();
                MemberView { lead: lead.as_ref() == Some(&ant), on_team: at < team_size, ant, in_hand, ready }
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
        Self { board: board.clone(), lead, members, triage, unassigned, stalled, idle }
    }

    /// The view as text at `now`.
    pub fn text(&self, now: DateTime<Utc>) -> String {
        let board = &self.board;
        let lead = self.lead.as_ref().map_or_else(|| "no lead".to_owned(), |l| format!("lead {l}"));
        let mut lines = vec![
            format!("board {}: {}", board.prefix, board.title),
            format!("  team {} ({lead}); owner {}", board.team, board.owner),
        ];
        if let Some(description) = &board.description {
            lines.push(format!("  description:{}", crate::text::after_colon(description)));
        }
        if let Some(pause) = &board.paused {
            lines.push(format!(
                "  paused by {} for {}: no new attempt starts, the live ones go on; `ants board resume {}` resumes it",
                pause.by,
                short(since(pause.at, now)),
                board.prefix
            ));
        }
        lines.push("members:".to_owned());
        if self.members.is_empty() {
            lines.push(format!("  none: team {} holds no ant", board.team));
        }
        for member in &self.members {
            let mut name = member.ant.to_string();
            if member.lead {
                name.push_str(" ★ lead");
            }
            if !member.on_team {
                let _ = write!(name, " (not on team {})", board.team);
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
                lines.push(format!("  {name}: idle{ready}"));
                continue;
            }
            for (i, hand) in member.in_hand.iter().enumerate() {
                let what = in_hand_text(hand, now);
                let ready = if i == 0 { ready.as_str() } else { "" };
                lines.push(format!("  {name}: {what}{ready}"));
            }
        }
        let list = |lines: &mut Vec<String>, label: &str, briefs: &[TaskBrief], stalled: bool| {
            if briefs.is_empty() {
                lines.push(format!("{label}: none"));
                return;
            }
            lines.push(format!("{label}:"));
            let rows: Vec<Vec<String>> = briefs.iter().map(|b| brief_row(b, stalled, now)).collect();
            lines.extend(columns(&rows).lines().map(|l| format!("  {l}")));
        };
        if self.triage.is_empty() {
            lines.push("triage: none".to_owned());
        } else {
            lines.push("triage (of untrusted origin: the lead accepts or assigns each):".to_owned());
            let rows: Vec<Vec<String>> = self.triage.iter().map(|b| triage_row(b, now)).collect();
            lines.extend(columns(&rows).lines().map(|l| format!("  {l}")));
        }
        list(&mut lines, "unassigned ready", &self.unassigned, false);
        list(&mut lines, "stalled", &self.stalled, true);
        let idle = if self.idle.is_empty() {
            "none".to_owned()
        } else {
            self.idle.iter().map(UserId::as_str).collect::<Vec<_>>().join(", ")
        };
        lines.push(format!("idle members: {idle}"));
        lines.join("\n")
    }
}

fn in_hand(task: &Task) -> InHand {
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
        wait: waiting.map(|w| WaitView { kind: w.kind, on: w.on.clone(), deadline: w.deadline }),
        branch: attempt.branch.clone(),
    }
}

/// A task in hand: `sq-1rm active for 12m: title`, `sq-1rm waiting for 1h on pull_request URL (deadline in 3h): title`.
fn in_hand_text(hand: &InHand, now: DateTime<Utc>) -> String {
    let long = short(since(hand.since, now));
    let wait = hand.wait.as_ref().map_or_default(|w| {
        format!(" on {} (deadline in {})", waits_on(w.kind, w.on.as_deref()), left(w.deadline, now))
    });
    let branch = hand.branch.as_ref().filter(|b| b.unpushed).map_or_default(|b| format!(" [{} not pushed]", b.name));
    format!("{} {} for {long}{wait}{branch}: {}", hand.task, hand.state.as_str(), excerpt(&hand.title, TITLE_WIDTH))
}

/// A row of the board's lists: id, priority, area or assignee, and for a stalled task how long and why.
fn brief_row(brief: &TaskBrief, stalled: bool, now: DateTime<Utc>) -> Vec<String> {
    let mut row = vec![brief.task.to_string(), format!("P{}", brief.priority)];
    if stalled {
        row.push(brief.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string));
        let why = brief.reason.as_deref().map_or_default(|r| format!(": {}", crate::text::one_line(r, 80)));
        row.push(format!("for {}{why}", short(since(brief.since, now))));
    } else {
        let mut place = brief.area.clone().unwrap_or_else(|| "-".to_owned());
        if let Some(Assignee::Team { team }) = &brief.assignee {
            let _ = write!(place, " (team {team})");
        }
        row.push(place);
    }
    row.push(excerpt(&brief.title, TITLE_WIDTH));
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
