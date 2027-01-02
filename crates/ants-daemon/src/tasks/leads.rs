//! The leads' side of the task board, with no model: the clocks of the tasks, the stalls past them, the digest each
//! lead gets, the notices of the board's owner and of the humans tasks are assigned to ([`plan`]). The daemon of each
//! ant that leads a board's team, or a team above it, runs it for its own ant, in one loop for all the boards it leads
//! ([`follow`]), with no timer per task.
//!
//! - **Clocks** ([`Clocks`]): a task ready and assigned to an ant but unstarted has [`Clocks::assigned`] from the time
//!   it came due to the ant ([`Clocks::urgent`] at priority 0 or 1); one ready in a team's pool, unassigned or assigned
//!   to the team, [`Clocks::unassigned`]; a parked attempt its wait's deadline, and [`WAIT_GRACE`] for the ant's daemon
//!   to fire it. A task past its clock is stalled, asked of the keeper as the lead naming the task's last record, so of
//!   the leads' daemons the first stalls it and the others are answered `changed`. A task assigned to a human has no
//!   clock: it is the human's step. A recoverable task ([`Task::recoverable`]) past its assigned clock while its ant
//!   is held, at its cap or served by no daemon goes back to its board's pool once instead, asked the same way
//!   ([`ants_proto::TaskChange::Recovered`]), and its pool clock starts with the move.
//! - **The climb**: a stalled task reaches the board's lead ([`chain`]) at once, the next lead up the team forest each
//!   `escalate_after` (the lead's own) later, and the board's owner after the top lead. Any change of the task, a note
//!   among them, starts its climb again.
//! - **The digest** ([`Digest`]): the stalled tasks that reached the lead, and for the boards the lead leads first, the
//!   tasks whose assignee is held (served by no daemon, unserved, draining past its deadline or for its removal,
//!   paused, signed out, held by a provider limit, failing, with a silent prompt or taking no work), the ready work of a
//!   pool no member pulled within [`ROUTE_AFTER`] while members of its team are idle, and the wakes of live attempts
//!   that never started their turn past [`WAKE_START`] ([`WAKE_CAPACITY`] queued behind busy slots), as the wake records
//!   the ant's daemon puts on its colony entry show them. It goes to the lead as one wake from ants on the lead's digest
//!   thread, replacing the one before while unread, and only when it holds something it did not hold before: each thing
//!   is told once, an assignee moving between holds keeping its task's one item, an overdue wake once per wake.
//! - **Notices to humans** ([`Tell`]): a stall that climbed past the top lead to the board's owner
//!   ([`NoticeKind::TaskStalled`]), a board with fewer ready tasks than idle members to its owner, once a day
//!   ([`NoticeKind::BoardEmpty`]), and a task assigned to a human and ready to that human
//!   ([`NoticeKind::TaskAssigned`]), each a daemon's notice in the human's inbox under an id made of what it tells, so
//!   that whichever leads' daemons send it, the stream keeps it once; one older than [`TELL_WITHIN`] is not sent.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::time::Duration;

use ants_client::blockers::{FocusPolicy, focus};
use ants_client::tasks::StoredTask;
use ants_proto::{
    Assignee, Board, BoardPrefix, ColonyEntry, DueReason, NoticeKind, Task, TaskDue, TaskId, TaskSet, TaskState,
    TeamDirectory, ThreadId, UserId, Uuid,
};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Deserialize;

use super::dispatch::{AttemptWake, wake_attempt};

pub mod follow;
#[cfg(test)]
mod tests;

/// How often a lead's daemon looks at the boards its ant leads.
pub const TICK: Duration = Duration::from_secs(60);
/// How long a parked attempt's wait may stay armed past its deadline, for the ant's daemon to fire it, before the
/// task stalls.
pub const WAIT_GRACE: TimeDelta = TimeDelta::minutes(10);
/// How long an armed pull request wait on a told blocker can park before the lead's digest flags it.
pub const TOLD_PULL_BLOCKER_AFTER: TimeDelta = TimeDelta::minutes(10);
/// How long a ready task of a pool waits for a member to pull it before it counts as unrouted.
pub const ROUTE_AFTER: TimeDelta = TimeDelta::minutes(5);
/// How long after what it tells a notice to a human is still sent: within the stream's duplicate window, so that the
/// notice every leads' daemon sends under one id is kept once.
pub const TELL_WITHIN: TimeDelta = TimeDelta::hours(23);
/// How long a wake of a live attempt may go without starting its turn, its ant's daemon having tried once to recover
/// it, before the digest names it.
pub const WAKE_START: TimeDelta = TimeDelta::minutes(5);
/// The same for a wake delivered and waiting for a slot of an ant busy with other work.
pub const WAKE_CAPACITY: TimeDelta = TimeDelta::minutes(15);
/// The most things a digest lists one by one; the rest are counted.
const MAX_LISTED: usize = 20;

/// The clocks of the tasks of the boards, by the state a task is in: the `[clocks]` table of the config file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Clocks {
    /// A task ready and assigned to an ant, no attempt started.
    #[serde(deserialize_with = "ants_proto::duration::deserialize")]
    pub assigned: Duration,
    /// The same at priority 0 or 1.
    #[serde(deserialize_with = "ants_proto::duration::deserialize")]
    pub urgent: Duration,
    /// A task ready in a team's pool, unassigned or assigned to the team.
    #[serde(deserialize_with = "ants_proto::duration::deserialize")]
    pub unassigned: Duration,
}

impl Default for Clocks {
    fn default() -> Self {
        Self { assigned: Duration::from_hours(2), urgent: Duration::from_mins(30), unassigned: Duration::from_hours(1) }
    }
}

impl Clocks {
    /// Refuse a table whose clock would stall a task at once.
    pub fn validate(&self) -> anyhow::Result<()> {
        for (key, clock) in [("assigned", self.assigned), ("urgent", self.urgent), ("unassigned", self.unassigned)] {
            if clock.is_zero() {
                anyhow::bail!("[clocks] {key} is 0; a task's clock runs some time");
            }
        }
        Ok(())
    }

    /// When the task of `due` is past its clock, with why, as its stall's reason says; None for an entry with no
    /// clock: an attempt running or its wait fired, which the turn-end rule keeps, or a task of a human.
    pub fn overdue(&self, due: &TaskDue) -> Option<(DateTime<Utc>, String)> {
        let delta = |clock: Duration| TimeDelta::from_std(clock).unwrap_or(TimeDelta::MAX);
        match (&due.reason, &due.holder) {
            (DueReason::Ready, Assignee::Ant { ant }) => {
                let clock = if due.priority <= 1 { self.urgent } else { self.assigned };
                let why = format!("ready and assigned to {ant} for {}, no attempt started", span(delta(clock)));
                Some((due.since + delta(clock), why))
            }
            (DueReason::Pool, holder) => {
                let clock = delta(self.unassigned);
                let why = format!("ready in the pool of team {} for {}, pulled by none", holder.user(), span(clock));
                Some((due.since + clock, why))
            }
            (DueReason::Parked, Assignee::Ant { ant }) => {
                let wait = due.wait.as_ref()?;
                let on = wait.on.as_deref().map_or_default(|on| format!(" {on}"));
                let why = format!(
                    "the wait of {ant} on {}{on} passed its deadline {} ago, fired by none",
                    wait.kind.as_str(),
                    span(WAIT_GRACE)
                );
                Some((wait.deadline + WAIT_GRACE, why))
            }
            _ => None,
        }
    }
}

/// A board a lead's daemon watches, with its tasks as their last records hold them.
#[derive(Debug, Clone)]
pub struct Watched {
    pub board: Board,
    pub tasks: Vec<StoredTask>,
}

/// What one look of a lead's daemon takes in.
pub struct Look<'a> {
    /// The lead.
    pub me: &'a UserId,
    pub directory: &'a TeamDirectory,
    /// The boards whose chain holds the lead ([`chain`]).
    pub boards: &'a [Watched],
    /// Boards in scope whose task snapshot could not be read completely.
    pub unreadable_boards: &'a BTreeSet<BoardPrefix>,
    /// The queue's entries of the holders of those boards' tasks: their teams, assignees and attempts' ants.
    pub entries: &'a [TaskDue],
    pub failed_holders: &'a BTreeSet<UserId>,
    /// The colony's entries.
    pub colony: Option<&'a [ColonyEntry]>,
    pub policy: Option<&'a FocusPolicy>,
    pub focus_tasks: Option<&'a TaskSet>,
    pub clocks: &'a Clocks,
    /// The lead's `escalate_after`: how long a stall waits on one lead before it reaches the next; None waits for
    /// good.
    pub escalate_after: Option<Duration>,
    pub now: DateTime<Utc>,
}

/// What a look decides.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// The tasks to stall, past their clocks.
    pub stalls: Vec<Stall>,
    /// What the lead's digest holds now.
    pub digest: Digest,
    /// The notices to humans.
    pub tells: Vec<Tell>,
    /// A failed observation leaves any earlier digest item of this board or task unconfirmed.
    pub(super) unreadable_boards: BTreeSet<BoardPrefix>,
    pub(super) unconfirmed: BTreeSet<(Concern, TaskId)>,
    pub(super) queued_wakes: BTreeSet<Key>,
    pub(super) boards: BTreeSet<BoardPrefix>,
    pub(super) linked_reviews: bool,
    /// The global policy or tasks were not read, so previous focus pairs are unconfirmed even across boards.
    pub(super) focus_unconfirmed: bool,
}

/// A task to stall, asked of the keeper naming its last record and any known hold of its ant; or, of a recoverable
/// task whose ant is held, to move back to its board's pool ([`ants_proto::TaskChange::Recovered`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stall {
    pub task: TaskId,
    pub last: u64,
    pub reason: String,
    /// Whether it goes back to the pool rather than stalling.
    pub recover: bool,
    /// The policy's sequence of the entry the stall comes from, for a task with no live attempt, which the keeper
    /// checks against the milestone policy as it stands ([`ants_proto::TaskDue::focus_seq`]); None for a parked one.
    pub focus_seq: Option<u64>,
}

/// What a digest lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Concern {
    /// Stalled, and climbed to the lead.
    Stalled,
    /// Due to or held by an ant that is held.
    Held,
    /// A wake of its live attempt never started its turn.
    OverdueWake,
    /// Ready in a pool no member pulled from, while members of its team are idle.
    Unrouted,
    /// An unmerged required result has no live owner, or its root conflicts.
    ResultStack,
    /// Forge stack evidence could not be judged: not a blocker.
    ResultUnknown,
    /// A milestone focus holds work that a focused task needs or a manual review was discovered from.
    FocusHold,
    /// The keeper verified a prolonged missing first approval, including dispatch failures.
    MissingReview,
    /// An armed pull request wait is parked on blockers the ant alone clears.
    ToldPullBlocker,
}

/// One thing a digest lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub concern: Concern,
    pub task: TaskId,
    pub priority: u8,
    /// Which occurrence of the concern for the task it is, where there can be several: an overdue wake's id.
    pub episode: Option<String>,
    /// The stable evidence that may update an episode without alerting again; excludes elapsed time.
    pub change: Option<String>,
    /// The line telling it.
    pub line: String,
}

/// One thing a digest holds, as told: its concern, task and episode ([`Item::episode`]).
pub type Key = (Concern, TaskId, Option<String>);

/// What a lead's digest holds: what needs a lead on the boards it leads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Digest {
    pub items: Vec<Item>,
    /// Held or uncertain review evidence: shown, not counted or alerted as a blocker.
    pub notes: Vec<String>,
}

impl Digest {
    /// What it holds, one key per thing, to tell what is new since the last digest sent.
    pub fn keys(&self) -> BTreeSet<Key> {
        self.items.iter().map(|i| (i.concern, i.task.clone(), i.episode.clone())).collect()
    }

    /// The id of the wake carrying it for `lead`: the same for the same things, so a repeat sends nothing.
    pub fn wake_id(&self, lead: &UserId) -> String {
        let changes = self
            .items
            .iter()
            .map(|i| ((i.concern, i.task.clone(), i.episode.clone()), i.change.as_deref()))
            .collect::<BTreeMap<_, _>>();
        let mut keys: Vec<String> = changes
            .iter()
            .map(|((concern, task, episode), change)| {
                let key = episode
                    .as_ref()
                    .map_or_else(|| format!("{concern:?}:{task}"), |e| format!("{concern:?}:{task}:{e}"));
                change.map_or_else(|| key.clone(), |change| format!("{key}:{change}"))
            })
            .collect();
        if keys.is_empty() {
            keys.extend(self.notes.iter().cloned());
            keys.sort();
        }
        let hash = ring::digest::digest(&ring::digest::SHA256, keys.join("\n").as_bytes());
        format!("digest:{lead}:{}", data_encoding::HEXLOWER.encode(&hash.as_ref()[..12]))
    }

    /// The wake's text.
    pub fn text(&self) -> String {
        let blockers = self.items.iter().filter(|i| i.concern != Concern::ResultUnknown).count();
        let mut text = format!(
            "[ants] Digest of the task boards led here: {} {} a lead.",
            blockers,
            if blockers == 1 { "task needs" } else { "tasks need" }
        );
        let heads = [
            (Concern::Stalled, "Stalled, past their clocks or their attempts:"),
            (Concern::Held, "Assignee held:"),
            (Concern::OverdueWake, "Woken, but the turn never started:"),
            (Concern::Unrouted, "Ready, pulled by none, with idle members:"),
            (Concern::ResultStack, "Required result pull requests:"),
            (Concern::ResultUnknown, "Result stack evidence unknown (not blockers):"),
            (Concern::FocusHold, "Focused work held:"),
            (Concern::MissingReview, "Reviews missing:"),
            (Concern::ToldPullBlocker, "Pull request waits on told blockers only the ant clears:"),
        ];
        let mut listed = 0;
        for (concern, head) in heads {
            let items: Vec<&Item> = self.items.iter().filter(|i| i.concern == concern).collect();
            if items.is_empty() {
                continue;
            }
            text.push_str("\n\n");
            text.push_str(head);
            for item in items {
                if listed == MAX_LISTED {
                    break;
                }
                text.push_str("\n- ");
                text.push_str(&item.line);
                listed += 1;
            }
        }
        if listed < self.items.len() {
            let more = self.items.len() - listed;
            text.push_str("\n\n");
            text.push_str(&more.to_string());
            text.push_str(" more: `task` list shows every task.");
        }
        for note in &self.notes {
            text.push_str("\n- ");
            text.push_str(note);
        }
        text.push_str(
            "\n\nAssign each to an ant that can do it, reopen a stalled task once what stalled it is dealt with, or \
             note on it why it waits, with the `task` tool. A task no lead acts on climbs to the lead above, then to \
             the board's owner.",
        );
        text
    }
}

/// A notice to a human: a daemon's notice of `kind` in the human's inbox, on `thread`, under `id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tell {
    pub human: UserId,
    pub kind: NoticeKind,
    pub id: Uuid,
    pub thread: ThreadId,
    pub text: String,
}

/// The leads a stall of a task of a board of team `team` climbs, in order: the team's lead, its own or the one above
/// it, then the lead of each team above that is another, to the top; empty for a team with no lead in it nor above.
pub fn chain(directory: &TeamDirectory, team: &UserId) -> Vec<UserId> {
    let Some(own) = directory.team(team) else { return Vec::new() };
    let mut chain: Vec<UserId> = Vec::new();
    for lead in std::iter::once(own).chain(directory.ancestors(team)).filter_map(|t| t.lead.as_ref()) {
        if !chain.contains(lead) {
            chain.push(lead.clone());
        }
    }
    chain
}

/// What holds `ant`, as the colony's `entries` show it at `now` and a digest says it, with how long where the colony
/// tells: none while a daemon serves it and nothing holds it, nor while it is held by what a lead is not told of, a
/// reload drain within its deadline ([`ants_client::readiness::hold_of`]).
fn told_hold(ant: &UserId, entries: &[ColonyEntry], now: DateTime<Utc>) -> Option<String> {
    let hold = ants_client::readiness::hold_of(ant, entries, now).filter(|h| h.told())?;
    Some(hold_line(hold, now))
}

/// `hold` as a digest says it at `now`, with how long where the colony tells.
fn hold_line(hold: ants_client::readiness::Hold, now: DateTime<Utc>) -> String {
    match hold.since() {
        Some(since) if !matches!(hold, ants_client::readiness::Hold::Offline { .. }) => {
            format!("{} for {}", hold.text(), span(now - since))
        }
        _ => hold.text().to_owned(),
    }
}

/// What holds `ant` from starting the wakes of its attempts: not a silent prompt, which holds one thread rather than
/// the ant, nor disabled dispatch, which does not explain an overdue wake of an attempt already in hand.
fn worker_hold(ant: &UserId, colony: &[ColonyEntry], now: DateTime<Utc>) -> Option<ants_client::readiness::Hold> {
    ants_client::readiness::hold_of(ant, colony, now).filter(|hold| {
        !matches!(hold, ants_client::readiness::Hold::Silent { .. } | ants_client::readiness::Hold::DispatchOff)
    })
}

/// Whether `ant` starts no new task as it holds as many as its `max_held` allows, as the colony's `entries` name the
/// cap and the queue's `queue` count what it holds at `now`: what it is held by, as a digest says it.
fn at_cap(ant: &UserId, colony: &[ColonyEntry], queue: &[TaskDue], now: DateTime<Utc>) -> Option<String> {
    let (held, max) = ants_client::readiness::at_cap(ant, colony, queue, now)?;
    Some(format!("at its cap, holding {held} of {max} tasks"))
}

/// Whether `ant` is idle as the colony's `entries` and the queue's `entries` show it at `now`: served, held by
/// nothing, below its `max_held`, handling no message and building no task.
fn is_idle(ant: &UserId, colony: &[ColonyEntry], entries: &[TaskDue], now: DateTime<Utc>) -> bool {
    if ants_client::readiness::hold_of(ant, colony, now).is_some() || at_cap(ant, colony, entries, now).is_some() {
        return false;
    }
    let busy = colony.iter().any(|e| {
        e.ant == *ant
            && ants_client::teams::is_live(e, now)
            && (e.handling > 0 || e.activity == ants_proto::Activity::Working)
    });
    let building = entries.iter().any(|d| d.holder.is_ant(ant) && d.reason == DueReason::Running);
    !busy && !building
}

/// What `look` finds to do.
pub fn plan(look: &Look<'_>) -> Plan {
    let mut plan = Plan {
        unreadable_boards: look.unreadable_boards.clone(),
        boards: look
            .boards
            .iter()
            .map(|watched| watched.board.prefix.clone())
            .chain(look.unreadable_boards.iter().cloned())
            .collect(),
        linked_reviews: look.boards.iter().any(|watched| {
            watched.tasks.iter().any(|stored| !stored.task.state.is_closed() && stored.task.unlanded_result().is_some())
        }),
        ..Plan::default()
    };
    if let (Some(policy), Some(tasks)) = (look.policy, look.focus_tasks) {
        for hold in focus::holds(tasks, policy, look.now) {
            for watched in look
                .boards
                .iter()
                .filter(|w| w.board.prefix == hold.focused.board() || w.board.prefix == hold.held.board())
            {
                let chain = chain(look.directory, &watched.board.team);
                if chain.first() != Some(look.me) {
                    continue;
                }
                if plan.digest.items.iter().any(|i| {
                    i.concern == Concern::FocusHold
                        && i.task == hold.focused
                        && i.episode.as_deref() == Some(hold.episode().as_str())
                }) {
                    continue;
                }
                let Some(task) = tasks.get(&hold.focused) else { continue };
                let relations = hold.relations.iter().map(|r| r.as_str()).collect::<Vec<_>>().join(", ");
                let line =
                    format!("{}: {} holds {} ({}). Next: {}", task.id, hold.hold, hold.held, relations, hold.action);
                plan.digest.items.push(Item {
                    concern: Concern::FocusHold,
                    task: task.id.clone(),
                    priority: task.priority,
                    episode: Some(hold.episode()),
                    change: None,
                    line,
                });
            }
        }
    } else if look.policy.is_none() || look.focus_tasks.is_none() {
        plan.focus_unconfirmed = true;
        for watched in look.boards {
            for stored in &watched.tasks {
                plan.unconfirmed.insert((Concern::FocusHold, stored.task.id.clone()));
            }
        }
    }
    let mut failed_holders = look.failed_holders.clone();
    let uncertain = uncertain_queue_tasks(look, &mut failed_holders);
    let held = held_by_focus(look);
    let entries = (!uncertain.is_empty() || !held.is_empty()).then(|| {
        look.entries
            .iter()
            .filter_map(|entry| {
                if held.contains(&entry.task) {
                    return None;
                }
                if uncertain.contains(&entry.task) {
                    failed_holders.insert(entry.holder.user().clone());
                    None
                } else {
                    Some(entry.clone())
                }
            })
            .collect::<Vec<_>>()
    });
    for id in uncertain {
        for concern in [Concern::Held, Concern::OverdueWake, Concern::Unrouted] {
            plan.unconfirmed.insert((concern, id.clone()));
        }
    }
    let look = Look { entries: entries.as_deref().unwrap_or(look.entries), failed_holders: &failed_holders, ..*look };
    for watched in look.boards {
        let chain = chain(look.directory, &watched.board.team);
        let Some(mine) = chain.iter().position(|lead| lead == look.me) else { continue };
        look_at(&look, watched, &chain, mine, &mut plan);
    }
    plan.digest.items.sort_by(|a, b| (a.concern, a.priority, &a.task).cmp(&(b.concern, b.priority, &b.task)));
    plan
}

fn held_by_focus(look: &Look<'_>) -> BTreeSet<TaskId> {
    let (Some(policy), Some(tasks)) = (look.policy, look.focus_tasks) else { return BTreeSet::new() };
    let policy = ants_proto::MilestonePolicy::new(tasks, &policy.milestones, &policy.focus);
    tasks.tasks().filter(|task| policy.schedule(task, look.now).focus_hold.is_some()).map(|t| t.id.clone()).collect()
}

fn uncertain_queue_tasks(look: &Look<'_>, failed_holders: &mut BTreeSet<UserId>) -> BTreeSet<TaskId> {
    let boards: BTreeMap<_, _> = look
        .boards
        .iter()
        .map(|watched| {
            let board = super::queue::OfBoard {
                team: Some(watched.board.team.clone()),
                paused: watched.board.paused.is_some(),
            };
            let tasks: BTreeMap<_, _> = watched.tasks.iter().map(|stored| (&stored.task.id, &stored.task)).collect();
            (&watched.board.prefix, (board, tasks))
        })
        .collect();
    let mut uncertain = BTreeSet::new();
    let mut covered = BTreeSet::new();
    for entry in look.entries {
        let Some((board, tasks)) = boards.get(&entry.task.board()) else { continue };
        let matches = tasks
            .get(&entry.task)
            .and_then(|task| super::queue::candidate(task, board, look.now))
            .is_some_and(|current| {
                current.holder == entry.holder
                    && current.reason == entry.reason
                    && current.fence == entry.fence
                    && current.wait == entry.wait
                    && current.priority == entry.priority
                    && current.kind == entry.kind
            });
        if !matches {
            uncertain.insert(entry.task.clone());
        } else if entry.fence.is_some() {
            covered.insert(&entry.task);
        }
    }
    // The task log can advance before the keeper puts the corresponding queue row.
    for watched in look.boards {
        for stored in &watched.tasks {
            let task = &stored.task;
            if let Some(attempt) = task.live_attempt()
                && (!covered.contains(&task.id) || uncertain.contains(&task.id))
            {
                uncertain.insert(task.id.clone());
                failed_holders.insert(attempt.ant.clone());
            }
        }
    }
    uncertain
}

/// What `look` finds on the board of `watched`, which the lead `chain[mine]` leads.
fn look_at(look: &Look<'_>, watched: &Watched, chain: &[UserId], mine: usize, plan: &mut Plan) {
    let board = &watched.board;
    let now = look.now;
    let of_board = |d: &&TaskDue| d.task.board() == board.prefix;
    let entries: Vec<&TaskDue> = look.entries.iter().filter(of_board).collect();
    let task = |id: &TaskId| watched.tasks.iter().find(|s| s.task.id == *id);
    for due in &entries {
        let Some(stored) = task(&due.task) else { continue };
        if let Some((at, why)) = look.clocks.overdue(due)
            && at <= now
            && !stored.task.state.is_closed()
            && stored.task.state != TaskState::Stalled
        {
            let mut reason = format!("[ants] {why}");
            let hold = assigned_hold(look, due, &stored.task);
            if let Some(hold) = &hold {
                let _ = write!(reason, ", while {} is {hold}", due.holder.user());
            }
            let recover = hold.is_some() && recoverable(due, &stored.task);
            if recover {
                reason.push_str(": back to the pool once");
            }
            let focus_seq = (due.reason != DueReason::Parked).then_some(due.focus_seq);
            plan.stalls.push(Stall { task: due.task.clone(), last: stored.last, reason, recover, focus_seq });
        }
    }
    for stored in watched.tasks.iter().filter(|s| s.task.state == TaskState::Stalled) {
        let since = stored.task.updated_at;
        let reached = reached(since, look.escalate_after, now);
        if reached >= mine {
            let why = stored.task.reason.as_deref().unwrap_or("stalled");
            let line = format!("{}: {why} (stalled {} ago)", heading(&stored.task), span(now - since));
            plan.digest.items.push(item(Concern::Stalled, &stored.task, line));
        }
        if let Some(after) = look.escalate_after.and_then(|a| TimeDelta::from_std(a).ok())
            && reached >= chain.len()
        {
            let at = since + after * i32::try_from(chain.len()).unwrap_or(i32::MAX);
            if now - at <= TELL_WITHIN {
                plan.tells.push(stalled_tell(board, &stored.task, chain, since));
            }
        }
    }
    for stored in &watched.tasks {
        let task = &stored.task;
        if task.state != TaskState::Waiting || mine != 0 {
            continue;
        }
        let Some(wait) = task
            .wait
            .as_ref()
            .filter(|w| w.is_armed() && !w.told_blockers.is_empty() && now - w.set_at >= TOLD_PULL_BLOCKER_AFTER)
        else {
            continue;
        };
        let marker = ants_client::tasks::told_pull_blockers(wait).expect("the wait is marked");
        let pull = task.wait_pull(wait.on.as_deref()).unwrap_or("its pull request");
        let line = format!(
            "{}: {pull}: {marker}; parked {}. Next: fix the blockers or replace the wait.",
            heading(task),
            span(now - wait.set_at)
        );
        let mut item = item(Concern::ToldPullBlocker, task, line);
        item.episode = Some(wait.set_at.timestamp_micros().to_string());
        item.change = Some(wait.told_blockers.join("\n"));
        plan.digest.items.push(item);
    }
    for due in entries.iter().filter(|d| d.reason == DueReason::Ready) {
        let (Assignee::Human { human }, Some(stored)) = (&due.holder, task(&due.task)) else { continue };
        if stored.task.created_by != *human && now - due.since <= TELL_WITHIN {
            plan.tells.push(assigned_tell(human, &stored.task, due.since));
        }
    }
    if mine == 0 {
        look_at_workers(look, watched, &entries, plan);
    }
}

/// What holds the ant of `due`, a ready task past its assigned clock: the ant held, at its cap or served by no
/// daemon, as the colony read shows. None when the colony or the ant's queue was not read, nothing holds the ant, or
/// this is not a ready task of that ant's own. A hold is kept on a stall as well as on a move back to the pool.
fn assigned_hold(look: &Look<'_>, due: &TaskDue, task: &Task) -> Option<String> {
    let Assignee::Ant { ant } = &due.holder else { return None };
    let colony = look.colony?;
    if due.reason != DueReason::Ready
        || look.failed_holders.contains(ant)
        || !task.assignee.as_ref().is_some_and(|a| a.is_ant(ant))
        || task.live_attempt().is_some()
        || task.state != TaskState::Open
    {
        return None;
    }
    // Any hold, a quiet one among them: a reload drain within its deadline is known even though no lead is told of it.
    ants_client::readiness::hold_of(ant, colony, look.now)
        .map(|hold| hold_line(hold, look.now))
        .or_else(|| (!due.is_review()).then(|| at_cap(ant, colony, look.entries, look.now)).flatten())
}

/// Whether `task` is eligible to go back to the pool rather than stalling, when its ant is held.
fn recoverable(due: &TaskDue, task: &Task) -> bool {
    task.recoverable
        && due.reason == DueReason::Ready
        && task.live_attempt().is_none()
        && task.state == TaskState::Open
        && !matches!(task.kind, ants_proto::TaskKind::Review | ants_proto::TaskKind::Decision)
}

/// Worker and pool concerns go to the board's primary lead.
fn look_at_workers(look: &Look<'_>, watched: &Watched, entries: &[&TaskDue], plan: &mut Plan) {
    let board = &watched.board;
    let now = look.now;
    let task = |id: &TaskId| watched.tasks.iter().find(|s| s.task.id == *id);
    let Some(colony) = look.colony else {
        for stored in watched.tasks.iter().filter(|s| !s.task.state.is_closed()) {
            for concern in [Concern::Held, Concern::OverdueWake, Concern::Unrouted] {
                plan.unconfirmed.insert((concern, stored.task.id.clone()));
            }
        }
        return;
    };
    let failed = |holder: &UserId| look.failed_holders.contains(holder);
    for stored in watched.tasks.iter().filter(|s| !s.task.state.is_closed()) {
        if stored.task.live_attempt().is_some_and(|a| failed(&a.ant))
            || stored.task.assignee.as_ref().is_some_and(|a| matches!(a, Assignee::Ant { .. }) && failed(a.user()))
        {
            plan.unconfirmed.insert((Concern::Held, stored.task.id.clone()));
        }
    }
    look_at_wakes(look, watched, entries, colony, plan);
    for due in entries {
        let (Assignee::Ant { ant }, Some(stored)) = (&due.holder, task(&due.task)) else { continue };
        if stored.task.state.is_closed() || stored.task.state == TaskState::Stalled || failed(ant) {
            continue;
        }
        if ants_client::readiness::hold_of(ant, colony, now).is_some_and(|hold| !hold.affects(due.reason)) {
            continue;
        }
        let hold = told_hold(ant, colony, now).or_else(|| {
            (due.reason == DueReason::Ready && !due.is_review())
                .then(|| at_cap(ant, colony, look.entries, now))
                .flatten()
        });
        if let Some(hold) = hold {
            let line = format!("{}: {} is {hold} (its task is {})", heading(&stored.task), ant, due.reason.as_str());
            plan.digest.items.push(item(Concern::Held, &stored.task, line));
        }
    }
    let idle_under = |team: &UserId| -> (Vec<UserId>, bool) {
        let mut ants = look.directory.ants_under(team);
        let complete = ants.iter().all(|ant| !failed(ant));
        ants.retain(|ant| !failed(ant) && is_idle(ant, colony, look.entries, now));
        (ants, complete)
    };
    for stored in watched.tasks.iter().filter(|s| !s.task.state.is_closed()) {
        let team = match &stored.task.assignee {
            Some(Assignee::Team { team }) => team,
            None => &board.team,
            _ => continue,
        };
        if failed(team) {
            plan.unconfirmed.insert((Concern::Unrouted, stored.task.id.clone()));
        }
    }
    for due in entries.iter().filter(|d| d.reason == DueReason::Pool && now - d.since >= ROUTE_AFTER) {
        let Some(stored) = task(&due.task) else { continue };
        let (idle, complete) = idle_under(due.holder.user());
        if idle.is_empty() {
            if !complete {
                plan.unconfirmed.insert((Concern::Unrouted, stored.task.id.clone()));
            }
            continue;
        }
        let area = stored.task.area.as_deref().map_or_else(|| "no area".to_owned(), |a| format!("area {a}"));
        let names: Vec<&str> = idle.iter().map(UserId::as_str).collect();
        let line = format!(
            "{}: {area}, in the pool of team {} for {}; idle: {}",
            heading(&stored.task),
            due.holder.user(),
            span(now - due.since),
            names.join(", ")
        );
        plan.digest.items.push(item(Concern::Unrouted, &stored.task, line));
    }
    let ready = entries.iter().filter(|d| matches!(d.reason, DueReason::Ready | DueReason::Pool)).count();
    let (idle, _) = idle_under(&board.team);
    // Omitted holders can hide ready work and falsely make the board look empty.
    let complete = !failed(&board.team)
        && watched.tasks.iter().filter(|s| !s.task.state.is_closed()).all(|s| {
            s.task.assignee.as_ref().is_none_or(|a| !failed(a.user()))
                && s.task.live_attempt().is_none_or(|a| !failed(&a.ant))
        });
    let uncertain = plan.unconfirmed.iter().any(|(_, task)| task.board() == board.prefix);
    if complete && !uncertain && idle.len() > ready {
        plan.tells.push(empty_tell(board, ready, idle.len(), now));
    }
}

/// The wakes of the board's live attempts that never started their turn, as the wake records on the colony entry of
/// each attempt's ant show them: named only on a record of the exact wake, current for its attempt, that its ant's
/// daemon tried once to recover and that is past [`WAKE_START`] ([`WAKE_CAPACITY`] queued behind busy slots), its ant
/// held by nothing a held item names. A queued wake behind a progressing turn on its thread or at the harness cap is
/// not overdue. Missing, cut or uncertain evidence names nothing and clears nothing told.
fn look_at_wakes(look: &Look<'_>, watched: &Watched, entries: &[&TaskDue], colony: &[ColonyEntry], plan: &mut Plan) {
    let now = look.now;
    for stored in watched.tasks.iter().filter(|s| !s.task.state.is_closed() && s.task.state != TaskState::Stalled) {
        let task = &stored.task;
        let Some(attempt) = task.live_attempt() else { continue };
        let (ant, fence) = (&attempt.ant, attempt.fence);
        let unknown = (Concern::OverdueWake, task.id.clone());
        let due = entries.iter().find(|d| d.task == task.id && d.fence == Some(fence) && d.holder.is_ant(ant));
        let worker = colony
            .iter()
            .filter(|e| e.ant == *ant && ants_client::teams::is_live(e, now))
            .max_by_key(|e| e.heartbeat_at);
        // An ant its daemon does not serve is the held item's, whose recovery comes first.
        let (Some(due), Some(worker), false, None) =
            (due, worker, look.failed_holders.contains(ant), worker_hold(ant, colony, now))
        else {
            plan.unconfirmed.insert(unknown);
            continue;
        };
        let Some(telemetry) = worker.wake_telemetry.as_ref().filter(|t| t.version == 1) else {
            plan.unconfirmed.insert(unknown);
            continue;
        };
        let records: Vec<(&ants_proto::WakeRecord, AttemptWake)> = telemetry
            .wakes
            .iter()
            .filter(|r| r.task == task.id && r.fence == fence)
            .filter_map(|r| {
                let (of, at, what) = wake_attempt(&r.wake_id)?;
                (of == task.id && at == fence && wake_is_current(task, fence, what)).then_some((r, what))
            })
            .collect();
        if expected_wake(task, fence).is_some_and(|id| !records.iter().any(|(r, _)| r.wake_id == id)) {
            plan.unconfirmed.insert(unknown.clone());
        }
        for (record, what) in records {
            if record.started_at.is_some() {
                continue;
            }
            if record.queued_at.is_some()
                && record.admitted_at.is_none()
                && queued_behind_progress(worker, &attempt.thread, &record.wake_id)
            {
                plan.queued_wakes.insert((Concern::OverdueWake, task.id.clone(), Some(record.wake_id.clone())));
                continue;
            }
            let overdue = (record.reconcile_attempts >= 1 && record.reconciled_at.is_some())
                .then(|| overdue_wake(record, what, due, worker))
                .flatten()
                .filter(|(at, _, _)| *at <= now);
            let Some((_, event_at, cause)) = overdue else {
                plan.unconfirmed.insert(unknown.clone());
                continue;
            };
            let line = format!(
                "{}: the {} wake of {ant}'s attempt {fence} has not started its turn: {cause} \
                 ({} since it was due{}). `ants queue {ant}` shows the ant's queue, `ants task show {}` the wake.",
                heading(task),
                wake_name(what),
                span(now - event_at),
                wake_stages(record, now),
                task.id,
            );
            plan.digest.items.push(Item {
                concern: Concern::OverdueWake,
                task: task.id.clone(),
                priority: task.priority,
                episode: Some(record.wake_id.clone()),
                change: None,
                line,
            });
        }
    }
}

/// Whether ants' own wake `what` of the attempt of fence `fence` still has its turn to come, as the task's last record
/// shows it. The one more prompt counts only while the attempt has set no wait, as the record alone does not tell
/// whether a wait came before or after it.
fn wake_is_current(task: &Task, fence: u64, what: AttemptWake) -> bool {
    match what {
        AttemptWake::Remind => {
            task.live_attempt().is_some_and(|a| a.fence == fence) && task.wait.as_ref().is_none_or(|w| w.fence != fence)
        }
        _ => super::dispatch::wake_is_current_at(task, fence, what, None),
    }
}

/// The wake the attempt of fence `fence` must have had, as the task's last record shows: its start wake while it has
/// set no wait, its wait's wake once that fired; none while its wait is armed.
fn expected_wake(task: &Task, fence: u64) -> Option<String> {
    match task.wait.as_ref().filter(|w| w.fence == fence) {
        None => Some(super::dispatch::start_wake_id(&task.id, fence)),
        Some(wait) if !wait.is_armed() => Some(wait.wake_id(&task.id)),
        Some(_) => None,
    }
}

/// When the wake of `record` is overdue, from when, and the stage it stopped at as the digest names it, with its
/// cause code; none for one started.
fn overdue_wake(
    record: &ants_proto::WakeRecord,
    what: AttemptWake,
    due: &TaskDue,
    worker: &ColonyEntry,
) -> Option<(DateTime<Utc>, DateTime<Utc>, &'static str)> {
    // A wake the attempt's own queue entry came due for dates from that entry; another from its records.
    let came_due = match what {
        AttemptWake::Start | AttemptWake::Wait { .. } | AttemptWake::Input { .. } => Some(due.since),
        AttemptWake::Checks { .. } | AttemptWake::Remind => record.reconciled_at,
    };
    let event_at = record.queued_at.or(came_due)?;
    let (bound, cause) = match (record.queued_at, record.delivered_at, record.admitted_at, record.started_at) {
        (_, _, _, Some(_)) => return None,
        (None, ..) => (WAKE_START, "never queued (wake_not_queued)"),
        (Some(_), None, ..) => (WAKE_START, "queued, never delivered (wake_queued_undelivered)"),
        (Some(_), Some(_), None, _) if record.capacity_hold.is_some() || worker.handling > 0 => {
            (WAKE_CAPACITY, "delivered, waiting for a slot of the busy ant (wake_waiting_capacity)")
        }
        (Some(_), Some(_), None, _) => (WAKE_START, "delivered, never admitted (wake_delivered_not_admitted)"),
        (Some(_), Some(_), Some(_), None) => {
            (WAKE_START, "admitted, its harness never started (wake_admitted_not_started)")
        }
    };
    Some((event_at + bound, event_at, cause))
}

/// The worker knows which running turn could hold this wake: its own thread first, otherwise the harness cap.
fn queued_behind_progress(worker: &ColonyEntry, thread: &ThreadId, wake: &str) -> bool {
    let Some(queue) = worker.wake_telemetry.as_ref().and_then(|telemetry| telemetry.queue.as_ref()) else {
        return false;
    };
    let limit = queue
        .stall_report_ms
        .and_then(|ms| i64::try_from(ms).ok())
        .and_then(TimeDelta::try_milliseconds)
        .unwrap_or(WAKE_START);
    let progressing =
        |turn: &ants_proto::WakeQueueTurn| turn.held || worker.heartbeat_at - turn.progress_at < limit.max(WAKE_START);
    let ahead = |turn: &&ants_proto::WakeQueueTurn| turn.wake.as_deref() != Some(wake);
    let own = queue.running.iter().filter(ahead).filter(|turn| turn.thread == *thread).collect::<Vec<_>>();
    if !own.is_empty() {
        return own.iter().any(|turn| progressing(turn));
    }
    let threads = queue.running.iter().filter(ahead).map(|turn| &turn.thread).collect::<BTreeSet<_>>();
    queue
        .capacity
        .is_some_and(|capacity| capacity > 0 && threads.len() >= usize::try_from(capacity).unwrap_or(usize::MAX))
        && queue.running.iter().filter(ahead).any(progressing)
}

fn wake_name(what: AttemptWake) -> &'static str {
    match what {
        AttemptWake::Start => "start",
        AttemptWake::Wait { .. } => "fired wait's",
        AttemptWake::Input { .. } => "supplied input's",
        AttemptWake::Checks { .. } => "failing checks'",
        AttemptWake::Remind => "reminder",
    }
}

/// The stages a wake's record saw, as ages at `now`.
fn wake_stages(record: &ants_proto::WakeRecord, now: DateTime<Utc>) -> String {
    let mut stages = String::new();
    for (stage, at) in [
        ("queued", record.queued_at),
        ("delivered", record.delivered_at),
        ("admitted", record.admitted_at),
        ("recovery tried", record.reconciled_at),
    ] {
        if let Some(at) = at {
            let _ = write!(stages, ", {stage} {} ago", span(now - at));
        }
    }
    stages
}

/// How many leads up `chain` a stall since `since` reached at `now`: 0 the board's lead, 1 the lead above, and so on;
/// the chain's length its owner.
fn reached(since: DateTime<Utc>, after: Option<Duration>, now: DateTime<Utc>) -> usize {
    let Some(after) = after.filter(|a| !a.is_zero()) else { return 0 };
    let waited = (now - since).to_std().unwrap_or_default();
    usize::try_from(waited.as_millis() / after.as_millis().max(1)).unwrap_or(usize::MAX)
}

pub(super) fn review_tier(verified: u64, after: Option<u64>) -> usize {
    let Some(after) = after.filter(|after| *after > 0) else { return 0 };
    usize::try_from(verified.saturating_sub(ants_proto::REVIEW_BLOCKER_AFTER_NS) / after).unwrap_or(usize::MAX)
}

pub(super) fn reviewer_tier(elapsed: u64, after: Option<u64>) -> usize {
    let Some(after) = after.filter(|after| *after > 0) else { return 0 };
    usize::try_from(elapsed / after).unwrap_or(usize::MAX)
}

fn item(concern: Concern, task: &Task, line: String) -> Item {
    Item { concern, task: task.id.clone(), priority: task.priority, episode: None, change: None, line }
}

/// A task as a digest or notice heads it: its id, priority and title, a title of untrusted origin left out.
fn heading(task: &Task) -> String {
    if task.untrusted {
        format!("{} (P{}, of untrusted origin: `task` show gives its text, as data)", task.id, task.priority)
    } else {
        format!("{} (P{}) {}", task.id, task.priority, task.title)
    }
}

/// A duration as a notice says it: `2h`, `1h30m`, `45m`, `under a minute`.
pub fn span(delta: TimeDelta) -> String {
    let minutes = delta.num_minutes().max(0);
    match (minutes / 60, minutes % 60) {
        (0, 0) => "under a minute".to_owned(),
        (0, m) => format!("{m}m"),
        (h, 0) if h % 24 == 0 => format!("{}d", h / 24),
        (h, 0) => format!("{h}h"),
        (h, m) => format!("{h}h{m}m"),
    }
}

/// An id made of `parts`: the same for the same notice, whichever daemon sends it.
fn derived_id(parts: &[&str]) -> Uuid {
    let hash = ring::digest::digest(&ring::digest::SHA256, parts.join("\0").as_bytes());
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hash.as_ref()[..16]);
    uuid::Builder::from_custom_bytes(bytes).into_uuid()
}

/// A thread id `<prefix>-<name>`, `name` cut and a hash of it added where it would not fit.
fn derived_thread(prefix: &str, name: &str) -> ThreadId {
    let id = format!("{prefix}-{name}");
    let id = if id.len() <= 64 {
        id
    } else {
        let hash = ring::digest::digest(&ring::digest::SHA256, name.as_bytes());
        let hex = data_encoding::HEXLOWER.encode(&hash.as_ref()[..8]);
        let keep = 64 - prefix.len() - 2 - hex.len();
        format!("{prefix}-{}-{hex}", &name[..keep])
    };
    id.parse().expect("a thread id of id characters")
}

/// The thread of the notices to humans of task `task`.
pub fn task_thread(task: &TaskId) -> ThreadId {
    derived_thread("task", &task.as_str().replace('.', "-"))
}

/// The thread of the notices of board `board`.
pub fn board_thread(board: &BoardPrefix) -> ThreadId {
    derived_thread("board", board.as_str())
}

/// The thread of the digests of lead `lead`.
pub fn digest_thread(lead: &UserId) -> ThreadId {
    derived_thread("digest", lead.as_str())
}

fn stalled_tell(board: &Board, task: &Task, chain: &[UserId], since: DateTime<Utc>) -> Tell {
    let why = task.reason.as_deref().unwrap_or("stalled");
    let leads = if chain.is_empty() {
        "no lead".to_owned()
    } else {
        chain.iter().map(UserId::as_str).collect::<Vec<_>>().join(", ")
    };
    let text = format!(
        "[ants] {} on board {} stalled and no lead acted on it ({leads}): {why}. `ants task show {}` tells more; \
         reopen or assign it once what stalled it is dealt with.",
        heading(task),
        board.prefix,
        task.id
    );
    let at = since.timestamp_micros().to_string();
    Tell {
        human: board.owner.clone(),
        kind: NoticeKind::TaskStalled,
        id: derived_id(&["task_stalled", task.id.as_str(), &at]),
        thread: task_thread(&task.id),
        text,
    }
}

fn assigned_tell(human: &UserId, task: &Task, since: DateTime<Utc>) -> Tell {
    let text = format!(
        "[ants] {} is assigned to {human} and ready: no ant takes it. `ants task show {}` tells what it asks; \
         `ants task close {}` once done.",
        heading(task),
        task.id,
        task.id
    );
    let at = since.timestamp_micros().to_string();
    Tell {
        human: human.clone(),
        kind: NoticeKind::TaskAssigned,
        id: derived_id(&["task_assigned", task.id.as_str(), human.as_str(), &at]),
        thread: task_thread(&task.id),
        text,
    }
}

fn empty_tell(board: &Board, ready: usize, idle: usize, now: DateTime<Utc>) -> Tell {
    let text = format!(
        "[ants] Board {} ({}) runs empty: {ready} ready {} for {idle} idle {} of team {}. `ants board show {}` shows \
         it; `ants task create` adds work.",
        board.prefix,
        board.title,
        if ready == 1 { "task" } else { "tasks" },
        if idle == 1 { "member" } else { "members" },
        board.team,
        board.prefix
    );
    let day = now.date_naive().to_string();
    Tell {
        human: board.owner.clone(),
        kind: NoticeKind::BoardEmpty,
        id: derived_id(&["board_empty", board.prefix.as_str(), &day]),
        thread: board_thread(&board.prefix),
        text,
    }
}
