//! The scheduling policy over small colonies of boards `ants`, `hub` and `web`: the start order a focus sets (fired
//! waits, reviews, P0, blockers and their prerequisites, scope, spillover, backlog, then priority, age and id), the
//! holds of freeze, spillover and backlog and their exceptions, the prerequisites walked across boards, children,
//! repeated paths and cycles, the projection onto blocked, live and closed tasks, paused and blocked boards, and a
//! board with no focus keeping today's order.

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};

use super::*;
use crate::tasks::milestone::{FocusChange, FocusEvent, MilestoneChange, MilestoneEvent};
use crate::{
    Attempt, AttemptTrails, DepKind, Dependency, TaskDraft, TaskState, Wait, WaitFiring, WaitKind, WaitOutcome, p,
};

fn at(minute: i64) -> DateTime<Utc> {
    "2026-12-16T12:00:00Z".parse::<DateTime<Utc>>().unwrap() + Duration::minutes(minute)
}

fn now() -> DateTime<Utc> {
    at(600)
}

fn t(s: &str) -> TaskId {
    s.parse().unwrap()
}

fn b(s: &str) -> BoardPrefix {
    s.parse().unwrap()
}

/// A colony's tasks, milestones and focus, each milestone and focus record at its own stream sequence.
#[derive(Default)]
struct Colony {
    tasks: BTreeMap<TaskId, Task>,
    milestones: BTreeMap<MilestoneId, Milestone>,
    focus: FocusTable,
    seq: u64,
}

impl Colony {
    /// Add open task `id` of priority `priority`, created at minute `minute`.
    fn task(&mut self, id: &str, priority: u8, minute: i64) -> &mut Self {
        let task = TaskDraft::new(format!("Task {id}"), priority).task(t(id), &p("quang"), at(minute)).unwrap();
        self.tasks.insert(task.id.clone(), task);
        self
    }

    fn get(&mut self, id: &str) -> &mut Task {
        self.tasks.get_mut(&t(id)).unwrap()
    }

    fn kind(&mut self, id: &str, kind: TaskKind) -> &mut Self {
        self.get(id).kind = kind;
        self
    }

    /// Add review `id` of its dotted parent, at priority `priority`.
    fn review(&mut self, id: &str, priority: u8, minute: i64) -> &mut Self {
        self.task(id, priority, minute).kind(id, TaskKind::Review)
    }

    fn blocked_by(&mut self, id: &str, on: &str) -> &mut Self {
        self.get(id).deps.push(Dependency { kind: DepKind::Blocks, on: t(on) });
        self
    }

    fn child_of(&mut self, id: &str, parent: &str) -> &mut Self {
        self.get(id).deps.push(Dependency { kind: DepKind::ParentChild, on: t(parent) });
        self
    }

    fn state(&mut self, id: &str, state: TaskState) -> &mut Self {
        self.get(id).state = state;
        self
    }

    /// Start an attempt at `id` at stream sequence `fence`, parked on a wait fired when `fired`.
    fn attempt(&mut self, id: &str, fence: u64, fired: bool) -> &mut Self {
        let task = self.get(id);
        task.state = TaskState::Waiting;
        task.attempt = Some(Attempt {
            fence,
            ant: p("worker"),
            thread: "019a7d2c-0000-7000-8000-000000000001".parse().unwrap(),
            machine: "m1".parse().unwrap(),
            started_at: at(1),
            branch: None,
            ended: None,
            trails: AttemptTrails::Required,
            trail_runs: Vec::new(),
            no_trail: None,
        });
        task.wait = Some(Wait {
            kind: WaitKind::Review,
            on: None,
            deadline: at(10_000),
            fence,
            set_at: at(2),
            revision: None,
            fired: fired.then(|| WaitFiring { outcome: WaitOutcome::Fired, at: at(3), supplier: None, output: None }),
        });
        self
    }

    fn next(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// Create milestone `base` on `owner`, every board of `boards` accepting it.
    fn milestone(&mut self, base: &str, owner: &str, boards: &[&str]) -> MilestoneId {
        let id = MilestoneId::new(base).unwrap();
        let created = MilestoneChange::Created {
            name: format!("Milestone {base}"),
            owner_board: b(owner),
            release_version: Some("1.0.0".into()),
            local_owner: p("quang"),
        };
        let seq = self.next();
        let m = Milestone::created(&self.event(&id, created), seq).unwrap();
        self.milestones.insert(id.clone(), m);
        for board in boards.iter().filter(|board| **board != owner) {
            self.record(&id, MilestoneChange::Invited { board: b(board) });
            let accepted =
                MilestoneChange::Accepted { board: b(board), local_owner: p("quang"), release_version: None };
            self.record(&id, accepted);
        }
        id
    }

    fn event(&self, id: &MilestoneId, change: MilestoneChange) -> MilestoneEvent {
        MilestoneEvent { milestone: id.clone(), by: p("quang"), at: at(0), request: None, change }
    }

    /// Record `change` on `id`, returning its stream sequence.
    fn record(&mut self, id: &MilestoneId, change: MilestoneChange) -> u64 {
        let seq = self.next();
        let event = self.event(id, change);
        self.milestones.get_mut(id).unwrap().apply(&event, seq).unwrap();
        seq
    }

    fn scope(&mut self, id: &MilestoneId, tasks: &[&str], blocker: bool) -> &mut Self {
        let tasks = tasks.iter().map(|task| t(task)).collect();
        self.record(id, MilestoneChange::ScopeAdded { tasks, blocker, reason: None });
        self
    }

    fn activate(&mut self, id: &MilestoneId) -> &mut Self {
        self.record(id, MilestoneChange::Activated { reason: None });
        self
    }

    /// Freeze `id`, returning the freeze's stream sequence.
    fn freeze(&mut self, id: &MilestoneId) -> u64 {
        self.record(id, MilestoneChange::Frozen { reason: "cut".into() })
    }

    fn except(&mut self, id: &MilestoneId, task: &str) -> &mut Self {
        self.record(id, MilestoneChange::ExceptionGranted { task: t(task), reason: "needed".into() });
        self
    }

    fn focus_on(&mut self, board: &str, milestone: Option<&MilestoneId>) -> &mut Self {
        let change = FocusChange::FocusSet { board: b(board), milestone: milestone.cloned(), reason: "plan".into() };
        self.focus_event(change)
    }

    fn settings(&mut self, board: &str, spillover: bool, backlog: bool) -> &mut Self {
        self.focus_event(FocusChange::PolicySet { board: b(board), spillover, backlog })
    }

    fn focus_event(&mut self, change: FocusChange) -> &mut Self {
        let seq = self.next();
        self.focus.apply(&FocusEvent { by: p("quang"), at: at(0), request: None, change }, seq);
        self
    }

    fn set(&self) -> TaskSet {
        TaskSet::new(self.tasks.values().cloned())
    }
}

/// Check `policy`'s decision on each task named against `expected`.
fn decisions(colony: &Colony, expected: &[(&str, ScheduleDecision)]) {
    let set = colony.set();
    let policy = MilestonePolicy::new(&set, colony.milestones.values(), &colony.focus);
    for (task, want) in expected {
        let got = policy.evaluate(set.get(&t(task)).unwrap());
        assert_eq!(&got, want, "{task}");
    }
}

fn eligible(rank: DispatchRank) -> ScheduleDecision {
    ScheduleDecision::Eligible { rank }
}

fn held_frozen(colony: &Colony, m: &MilestoneId) -> ScheduleDecision {
    let m = &colony.milestones[m];
    ScheduleDecision::Held(FocusHold::Frozen {
        milestone: m.id.clone(),
        milestone_name: m.name.clone(),
        phase: m.phase,
    })
}

/// The due tasks of `board`'s plan, in start order, with their slots and ranks.
fn due(colony: &Colony, board: &str, paused: bool) -> Vec<(String, PlanSlot, Option<DispatchRank>)> {
    let set = colony.set();
    let policy = MilestonePolicy::new(&set, colony.milestones.values(), &colony.focus);
    policy.plan(&b(board), paused, now()).due.into_iter().map(|p| (p.task.to_string(), p.slot, p.rank)).collect()
}

fn held(colony: &Colony, board: &str) -> Vec<(String, FocusHold)> {
    let set = colony.set();
    let policy = MilestonePolicy::new(&set, colony.milestones.values(), &colony.focus);
    policy.plan(&b(board), false, now()).held.into_iter().map(|(task, hold)| (task.to_string(), hold)).collect()
}

/// Board `ants` focused on active milestone `rel` with spillover and backlog on: a fired wait, a review, P0 work, a
/// blocker with a prerequisite on `hub`, a scoped task, a task of planned milestone `next`, and backlog.
fn focused() -> (Colony, MilestoneId, MilestoneId) {
    let mut c = Colony::default();
    c.task("ants-wait", 3, 50)
        .attempt("ants-wait", 1, true)
        .task("ants-rev", 2, 40)
        .attempt("ants-rev", 2, false)
        .review("ants-rev.1", 3, 41)
        .task("ants-p0", 0, 30)
        .task("ants-blk", 2, 20)
        .blocked_by("ants-blk", "ants-pre")
        .task("ants-pre", 4, 25)
        .task("ants-scope", 1, 10)
        .task("ants-other", 1, 5)
        .task("ants-back", 1, 1);
    let rel = c.milestone("rel", "ants", &["hub"]);
    let next = c.milestone("next", "ants", &[]);
    c.scope(&rel, &["ants-blk"], true).scope(&rel, &["ants-scope", "ants-rev"], false).activate(&rel);
    c.scope(&next, &["ants-other"], false);
    c.focus_on("ants", Some(&rel)).settings("ants", true, true);
    (c, rel, next)
}

#[test]
fn a_focus_orders_fired_waits_reviews_p0_blockers_scope_spillover_then_backlog() {
    let (c, _, _) = focused();
    use DispatchRank::*;
    use PlanSlot::*;
    let order = due(&c, "ants", false);
    let want = [
        ("ants-wait", FiredWait, None),
        ("ants-rev.1", Review, Some(FocusedScope)),
        ("ants-p0", New, Some(P0)),
        ("ants-pre", New, Some(BlockerOrPrereq)),
        ("ants-scope", New, Some(FocusedScope)),
        ("ants-other", New, Some(Spillover)),
        ("ants-back", New, Some(Backlog)),
    ];
    let want: Vec<_> = want.into_iter().map(|(task, slot, rank)| (task.to_owned(), slot, rank)).collect();
    assert_eq!(order, want, "the blocker itself waits on its prerequisite, the oldest backlog task comes last");
}

#[test]
fn within_a_rank_priority_then_age_then_id_decide() {
    let mut c = Colony::default();
    c.task("ants-late", 1, 9).task("ants-early", 1, 2).task("ants-urgent", 2, 1).task("ants-b", 1, 5);
    c.task("ants-a", 1, 5).task("ants-c", 2, 0);
    let rel = c.milestone("rel", "ants", &[]);
    c.scope(&rel, &["ants-late", "ants-early", "ants-a", "ants-b", "ants-c", "ants-urgent"], false).activate(&rel);
    c.focus_on("ants", Some(&rel));
    let order: Vec<_> = due(&c, "ants", false).into_iter().map(|(task, ..)| task).collect();
    assert_eq!(order, ["ants-early", "ants-a", "ants-b", "ants-late", "ants-c", "ants-urgent"]);
}

#[test]
fn spillover_and_backlog_hold_until_the_board_opts_in_each_apart() {
    let (mut c, rel, next) = focused();
    c.settings("ants", false, false);
    let focus_name = c.milestones[&rel].name.clone();
    let spill = FocusHold::SpilloverOff {
        board: b("ants"),
        focus: rel.clone(),
        focus_name: focus_name.clone(),
        task_milestone: next,
    };
    let back = FocusHold::BacklogOff { board: b("ants"), focus: rel, focus_name };
    decisions(
        &c,
        &[("ants-other", ScheduleDecision::Held(spill.clone())), ("ants-back", ScheduleDecision::Held(back.clone()))],
    );
    assert_eq!(held(&c, "ants"), [("ants-back".to_owned(), back.clone()), ("ants-other".to_owned(), spill.clone())]);

    c.settings("ants", true, false);
    decisions(&c, &[("ants-other", eligible(DispatchRank::Spillover)), ("ants-back", ScheduleDecision::Held(back))]);
    c.settings("ants", false, true);
    decisions(&c, &[("ants-other", ScheduleDecision::Held(spill)), ("ants-back", eligible(DispatchRank::Backlog))]);
}

#[test]
fn idle_capacity_beside_held_work_is_explained_by_each_hold() {
    let mut c = Colony::default();
    c.task("ants-x", 2, 1).task("ants-y", 3, 2).task("ants-done", 1, 0).state("ants-done", TaskState::Done);
    let rel = c.milestone("rel", "ants", &[]);
    c.scope(&rel, &["ants-done"], true).activate(&rel);
    c.focus_on("ants", Some(&rel));
    assert!(due(&c, "ants", false).is_empty(), "nothing in focus is left, and nothing else may start");
    let holds: Vec<_> = held(&c, "ants").into_iter().map(|(task, hold)| (task, hold.to_string())).collect();
    let why = "backlog off: board ants focuses on ms-rel (Milestone rel), and the task is in no milestone";
    assert_eq!(holds, [("ants-x".to_owned(), why.to_owned()), ("ants-y".to_owned(), why.to_owned())]);
}

#[test]
fn a_task_reopened_after_its_milestone_completed_is_backlog_not_spillover() {
    let (mut c, rel, _) = focused();
    c.task("ants-again", 2, 6);
    let done = c.milestone("done", "ants", &[]);
    c.scope(&done, &["ants-again"], false).activate(&done);
    c.record(&done, MilestoneChange::Completed { reason: None });
    c.settings("ants", false, true);
    decisions(&c, &[("ants-again", eligible(DispatchRank::Backlog))]);
    let set = c.set();
    assert!(MilestonePolicy::new(&set, c.milestones.values(), &c.focus).milestone_of(&t("ants-again")).is_none());

    c.settings("ants", true, false);
    let focus_name = c.milestones[&rel].name.clone();
    let back = FocusHold::BacklogOff { board: b("ants"), focus: rel, focus_name };
    decisions(&c, &[("ants-again", ScheduleDecision::Held(back))]);
}

#[test]
fn a_spilled_task_of_a_frozen_milestone_starts_only_as_its_bug_or_exception() {
    let (mut c, _, next) = focused();
    c.task("ants-bug", 2, 6).kind("ants-bug", TaskKind::Bug).task("ants-exc", 2, 7);
    c.scope(&next, &["ants-bug", "ants-exc"], false).activate(&next).except(&next, "ants-exc");
    c.freeze(&next);
    let frozen = held_frozen(&c, &next);
    decisions(
        &c,
        &[
            ("ants-other", frozen),
            ("ants-bug", eligible(DispatchRank::Spillover)),
            ("ants-exc", eligible(DispatchRank::Spillover)),
        ],
    );
    c.settings("ants", false, true);
    let ScheduleDecision::Held(FocusHold::SpilloverOff { .. }) =
        MilestonePolicy::new(&c.set(), c.milestones.values(), &c.focus).evaluate(&c.tasks[&t("ants-bug")])
    else {
        panic!("a frozen milestone's bug still needs the board's spillover");
    };
}

#[test]
fn a_frozen_focus_starts_its_bugs_exceptions_p0_and_holds_the_rest_whatever_the_settings() {
    let (mut c, rel, _) = focused();
    c.task("ants-bug", 2, 6).kind("ants-bug", TaskKind::Bug).task("ants-exc", 2, 7);
    c.scope(&rel, &["ants-bug", "ants-exc"], false).except(&rel, "ants-exc");
    c.task("ants-pre2", 3, 8).blocked_by("ants-blk", "ants-pre2").except(&rel, "ants-pre2");
    c.freeze(&rel);
    let frozen = held_frozen(&c, &rel);
    use DispatchRank::*;
    decisions(
        &c,
        &[
            ("ants-p0", eligible(P0)),
            ("ants-bug", eligible(FocusedScope)),
            ("ants-exc", eligible(FocusedScope)),
            ("ants-pre2", eligible(BlockerOrPrereq)),
            ("ants-pre", frozen.clone()),
            ("ants-scope", frozen.clone()),
            ("ants-other", frozen.clone()),
            ("ants-back", frozen),
        ],
    );
    assert_eq!(
        c.focus.board(&b("ants")),
        crate::BoardFocus { active_focus: Some(rel), spillover: true, backlog: true }
    );
}

#[test]
fn under_a_frozen_focus_reviews_go_on_for_its_tasks_p0_exceptions_and_earlier_attempts() {
    let (mut c, rel, _) = focused();
    // Attempts started before the freeze (fence below it) and after; each parent waits on its review.
    c.task("ants-old", 2, 11).attempt("ants-old", 3, false).review("ants-old.1", 2, 12);
    c.task("ants-new", 2, 13).review("ants-new.1", 2, 14);
    c.task("ants-urgent", 0, 15).attempt("ants-urgent", 4, false).review("ants-urgent.1", 2, 16);
    c.task("ants-exc", 2, 17).attempt("ants-exc", 5, false).review("ants-exc.1", 2, 18);
    c.task("ants-p0rev", 2, 19).attempt("ants-p0rev", 6, false).review("ants-p0rev.1", 0, 20);
    c.except(&rel, "ants-exc");
    let freeze = c.freeze(&rel);
    c.attempt("ants-new", freeze + 1, false);
    use DispatchRank::*;
    decisions(
        &c,
        &[
            ("ants-rev.1", eligible(FocusedScope)),
            ("ants-old.1", eligible(Backlog)),
            ("ants-urgent.1", eligible(P0)),
            ("ants-p0rev.1", eligible(P0)),
            ("ants-exc.1", eligible(Backlog)),
            ("ants-new.1", held_frozen(&c, &rel)),
        ],
    );
}

#[test]
fn a_frozen_milestone_holds_its_tasks_on_every_board_but_not_their_reviews() {
    let mut c = Colony::default();
    c.task("hub-a", 2, 1).task("hub-bug", 2, 2).kind("hub-bug", TaskKind::Bug);
    c.task("hub-r", 2, 3).attempt("hub-r", 9_999, false).review("hub-r.1", 2, 4).task("hub-free", 2, 5);
    let rel = c.milestone("rel", "ants", &["hub"]);
    c.scope(&rel, &["hub-a", "hub-bug", "hub-r"], false).activate(&rel);
    c.freeze(&rel);
    // hub focuses on nothing: the freeze binds rel's tasks there all the same, and nothing else.
    use DispatchRank::*;
    decisions(
        &c,
        &[
            ("hub-a", held_frozen(&c, &rel)),
            ("hub-bug", eligible(Unfocused)),
            ("hub-r.1", eligible(Unfocused)),
            ("hub-free", eligible(Unfocused)),
        ],
    );
}

#[test]
fn reviews_are_held_by_neither_spillover_nor_backlog() {
    let (mut c, _, _) = focused();
    c.settings("ants", false, false);
    c.task("ants-loose", 2, 3).attempt("ants-loose", 7, false).review("ants-loose.1", 2, 4);
    decisions(&c, &[("ants-loose.1", eligible(DispatchRank::Backlog))]);
}

#[test]
fn prerequisites_walk_blockers_and_children_across_boards_once_each() {
    let mut c = Colony::default();
    // ants-blk needs hub-mid and web-leaf; hub-mid needs web-leaf too (a diamond) and its child hub-mid.1.
    c.task("ants-blk", 1, 1).task("hub-mid", 2, 2).task("web-leaf", 3, 3).task("hub-mid.1", 2, 4);
    c.blocked_by("ants-blk", "hub-mid").blocked_by("ants-blk", "web-leaf").blocked_by("hub-mid", "web-leaf");
    // A closed prerequisite and what it needs are not pulled forward, nor what depends on the blocker, nor the
    // prerequisites of a scoped task that is no blocker.
    c.task("web-closed", 1, 5).state("web-closed", TaskState::Done).blocked_by("ants-blk", "web-closed");
    c.task("web-behind", 1, 6).blocked_by("web-closed", "web-behind");
    c.task("ants-after", 1, 7).blocked_by("ants-after", "ants-blk");
    c.task("ants-plain", 1, 8).task("hub-plainpre", 1, 9).blocked_by("ants-plain", "hub-plainpre");
    // A parent-child dependency counts as a dotted child does.
    c.task("web-adopted", 1, 10).child_of("web-adopted", "ants-blk");
    let rel = c.milestone("rel", "ants", &["hub", "web"]);
    c.scope(&rel, &["ants-blk"], true).scope(&rel, &["ants-plain"], false).activate(&rel);
    let set = c.set();
    let got: Vec<_> = prerequisites(&set, &c.milestones[&rel]).into_iter().map(|id| id.to_string()).collect();
    assert_eq!(got, ["ants-blk", "hub-mid", "hub-mid.1", "web-adopted", "web-leaf"]);
}

#[test]
fn a_cycle_in_the_graph_ends_the_walk() {
    let mut c = Colony::default();
    c.task("ants-a", 1, 1).task("hub-b", 1, 2).task("web-c", 1, 3);
    c.blocked_by("ants-a", "hub-b").blocked_by("hub-b", "web-c").blocked_by("web-c", "ants-a");
    let rel = c.milestone("rel", "ants", &[]);
    c.scope(&rel, &["ants-a"], true).activate(&rel);
    assert_eq!(prerequisites(&c.set(), &c.milestones[&rel]).len(), 3);
}

#[test]
fn a_prerequisite_ranks_first_only_on_a_board_focused_on_the_milestone() {
    let mut c = Colony::default();
    c.task("ants-blk", 1, 1).task("hub-pre", 3, 2).task("web-pre", 3, 3).task("dev-pre", 3, 4);
    c.blocked_by("ants-blk", "hub-pre").blocked_by("ants-blk", "web-pre").blocked_by("ants-blk", "dev-pre");
    let rel = c.milestone("rel", "ants", &["hub", "web"]);
    let own = c.milestone("own", "web", &[]);
    c.scope(&rel, &["ants-blk"], true).activate(&rel).activate(&own);
    // hub switched to rel; web keeps its own focus (rel pending there); dev takes no part and focuses on nothing.
    c.focus_on("ants", Some(&rel)).focus_on("hub", Some(&rel)).focus_on("web", Some(&own)).settings("web", false, true);
    use DispatchRank::*;
    decisions(
        &c,
        &[("hub-pre", eligible(BlockerOrPrereq)), ("web-pre", eligible(Backlog)), ("dev-pre", eligible(Unfocused))],
    );
}

#[test]
fn a_focus_on_a_planned_left_or_unknown_milestone_orders_nothing() {
    let mut c = Colony::default();
    c.task("ants-a", 2, 1).task("hub-a", 2, 2).task("web-a", 2, 3);
    let planned = c.milestone("plan", "ants", &[]);
    let rel = c.milestone("rel", "ants", &[]);
    c.activate(&rel);
    c.focus_on("ants", Some(&planned))
        .focus_on("hub", Some(&rel))
        .focus_on("web", Some(&MilestoneId::new("gone").unwrap()));
    let set = c.set();
    let policy = MilestonePolicy::new(&set, c.milestones.values(), &c.focus);
    for board in ["ants", "hub", "web"] {
        assert_eq!(policy.focus(&b(board)), None, "{board}");
    }
    decisions(&c, &[("ants-a", eligible(DispatchRank::Unfocused)), ("hub-a", eligible(DispatchRank::Unfocused))]);
}

#[test]
fn a_board_with_no_focus_keeps_today_s_order() {
    let mut c = Colony::default();
    for (i, (id, priority)) in
        [("ants-a", 2), ("ants-b", 0), ("ants-c", 4), ("ants-d", 2), ("ants-e", 1)].iter().enumerate()
    {
        c.task(id, *priority, 10 - i64::try_from(i).unwrap());
    }
    c.task("ants-blocked", 0, 0).blocked_by("ants-blocked", "ants-c");
    // Milestones elsewhere, one active and one frozen with none of ants's tasks, change nothing here.
    let rel = c.milestone("rel", "hub", &[]);
    c.activate(&rel);
    c.freeze(&rel);
    let set = c.set();
    let today: Vec<_> = set.ready(now()).into_iter().map(|t| t.id.to_string()).collect();
    let planned: Vec<_> = due(&c, "ants", false).into_iter().map(|(task, ..)| task).collect();
    assert_eq!(planned, today);
    assert!(held(&c, "ants").is_empty());
}

#[test]
fn schedule_ranks_only_ready_work_and_shows_holds_on_blocked_work() {
    let (mut c, rel, _) = focused();
    c.settings("ants", false, false);
    c.task("ants-done", 1, 1).state("ants-done", TaskState::Done);
    let set = c.set();
    let policy = MilestonePolicy::new(&set, c.milestones.values(), &c.focus);
    let schedule = |id: &str| policy.schedule(set.get(&t(id)).unwrap(), now());
    assert_eq!(
        schedule("ants-scope"),
        TaskSchedule { dispatch_rank: Some(DispatchRank::FocusedScope), focus_hold: None }
    );
    assert_eq!(schedule("ants-blk"), TaskSchedule::default(), "a blocked task eligible once ready ranks nowhere yet");
    assert_eq!(schedule("ants-wait"), TaskSchedule::default(), "a live attempt is never held");
    assert_eq!(schedule("ants-done"), TaskSchedule::default());

    c.blocked_by("ants-back", "ants-pre");
    let set = c.set();
    let policy = MilestonePolicy::new(&set, c.milestones.values(), &c.focus);
    let blocked = policy.schedule(set.get(&t("ants-back")).unwrap(), now());
    assert_eq!(blocked.dispatch_rank, None);
    assert!(
        matches!(blocked.focus_hold, Some(FocusHold::BacklogOff { ref focus, .. }) if *focus == rel),
        "what blocks it and what would hold it both show"
    );
}

#[test]
fn a_paused_board_starts_only_fired_waits_and_a_blocked_board_nothing() {
    let (mut c, _, _) = focused();
    c.settings("ants", false, false);
    let paused = due(&c, "ants", true);
    assert_eq!(paused, [("ants-wait".to_owned(), PlanSlot::FiredWait, None)]);
    assert_eq!(held(&c, "ants").len(), 2, "holds still explain the held work");

    let mut blocked = Colony::default();
    blocked.task("hub-a", 1, 1).task("hub-b", 1, 2).blocked_by("hub-a", "hub-b").blocked_by("hub-b", "web-x");
    blocked.task("web-x", 1, 3);
    assert!(due(&blocked, "hub", false).is_empty());
    assert!(held(&blocked, "hub").is_empty());
}

#[test]
fn the_plan_is_the_same_whatever_order_the_milestones_come_in() {
    let (c, _, _) = focused();
    let set = c.set();
    let forward = MilestonePolicy::new(&set, c.milestones.values(), &c.focus).plan(&b("ants"), false, now());
    let backward = MilestonePolicy::new(&set, c.milestones.values().rev(), &c.focus).plan(&b("ants"), false, now());
    assert_eq!(forward, backward);
}
