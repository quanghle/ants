//! Focus-held work as a blocker: separate and combined relationships, clearing, eligible prerequisites, freeze and
//! spillover, and a task that is truly unrelated or a review that follows its parent.

use ants_proto::{
    Attempt, AttemptTrails, Board, Dependency, FocusChange, FocusEvent, MilestoneChange, MilestoneEvent, TaskDraft,
    TaskState, Wait, WaitFiring, WaitKind, WaitOutcome,
};

use super::*;
use crate::p;

fn at(minute: i64) -> DateTime<Utc> {
    "2026-12-21T12:00:00Z".parse::<DateTime<Utc>>().unwrap() + chrono::TimeDelta::minutes(minute)
}

fn id(s: &str) -> TaskId {
    s.parse().unwrap()
}

fn task(s: &str) -> Task {
    TaskDraft::new(format!("Task {s}"), 2).task(id(s), &p("alice"), at(0)).unwrap()
}

fn dep(task: &mut Task, kind: DepKind, on: &str) {
    task.deps.push(Dependency { kind, on: id(on) });
}

fn event(m: &Milestone, change: MilestoneChange) -> MilestoneEvent {
    MilestoneEvent { milestone: m.id.clone(), by: p("alice"), at: at(0), request: None, change }
}

fn milestone() -> Milestone {
    let id = "ms-abc".parse().unwrap();
    let event = MilestoneEvent {
        milestone: id,
        by: p("alice"),
        at: at(0),
        request: None,
        change: MilestoneChange::Created {
            name: "Focus".into(),
            owner_board: "sq".parse().unwrap(),
            release_version: Some("1.0".into()),
            local_owner: p("alice"),
        },
    };
    let mut m = Milestone::created(&event, 1).unwrap();
    m.apply(&event_for(&m, MilestoneChange::Activated { reason: None }), 2).unwrap();
    m
}

fn event_for(m: &Milestone, change: MilestoneChange) -> MilestoneEvent {
    event(m, change)
}

fn scope(m: &mut Milestone, tasks: &[&str], blocker: bool) {
    m.apply(
        &event(m, MilestoneChange::ScopeAdded { tasks: tasks.iter().map(|s| id(s)).collect(), blocker, reason: None }),
        m.last_seq + 1,
    )
    .unwrap();
}

fn policy(m: Milestone) -> FocusPolicy {
    let mut p = FocusPolicy { milestones: vec![m], ..FocusPolicy::default() };
    let change = FocusChange::FocusSet {
        board: "sq".parse().unwrap(),
        milestone: Some("ms-abc".parse().unwrap()),
        reason: "focus".into(),
    };
    p.focus.apply(&FocusEvent { by: crate::p("alice"), at: at(0), request: None, change }, 10);
    p
}

fn board() -> Board {
    Board {
        prefix: "sq".parse().unwrap(),
        title: "SQ".into(),
        description: None,
        team: p("squid"),
        owner: p("alice"),
        created_by: p("alice"),
        created_at: at(0),
        paused: None,
        reviews: vec![],
        channel: None,
    }
}

fn wait(task: &mut Task, target: &str) {
    task.state = TaskState::Waiting;
    task.attempt = Some(Attempt {
        fence: 7,
        ant: p("worker"),
        thread: "019a7d2c-0000-7000-8000-000000000001".parse().unwrap(),
        machine: "m1".parse().unwrap(),
        started_at: at(0),
        branch: None,
        ended: None,
        trails: AttemptTrails::Required,
        trail_runs: vec![],
        no_trail: None,
    });
    task.wait = Some(Wait {
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: Vec::new(),
        review_target: None,
        kind: WaitKind::Task,
        on: Some(target.into()),
        deadline: at(100),
        fence: 7,
        set_at: at(1),
        revision: None,
        fired: None,
    });
}

#[test]
fn discovered_from_blocked_by_and_task_wait_each_name_the_focused_and_held_tasks() {
    let mut m = milestone();
    scope(&mut m, &["sq-focus"], false);
    let p = policy(m);
    let mut focused = task("sq-focus");
    let mut found = task("sq-found");
    dep(&mut found, DepKind::DiscoveredFrom, "sq-focus");
    let blocked = task("sq-blocked");
    dep(&mut focused, DepKind::Blocks, "sq-blocked");
    let waited = task("sq-waited");
    wait(&mut focused, "sq-waited");
    let unrelated = task("sq-unrelated");
    let set = TaskSet::new([focused, found, blocked, waited, unrelated]);
    let got = holds(&set, &p, at(50));
    let rows: Vec<_> = got
        .iter()
        .map(|h| (h.focused.as_str(), h.held.as_str(), h.relations.iter().map(|r| r.as_str()).collect::<Vec<_>>()))
        .collect();
    assert_eq!(
        rows,
        [
            ("sq-focus", "sq-blocked", vec!["blocked_by"]),
            ("sq-focus", "sq-found", vec!["discovered_from"]),
            ("sq-focus", "sq-waited", vec!["task wait"])
        ]
    );
    assert!(got.iter().all(|h| matches!(h.hold, FocusHold::BacklogOff { .. })
        && h.action == format!("`ants milestone scope-add ms-abc {}`", h.held)));
    let boards = [board()];
    let sources = super::super::Sources {
        boards: &boards,
        set: &set,
        unreadable_boards: &[],
        histories: &BTreeMap::new(),
        directory: None,
        colony: None,
        queue: &[],
        failed_holders: &BTreeSet::new(),
        policy: Some(&p),
        policy_error: None,
        forge: super::super::Forge::None,
        reviews: None,
        now: at(50),
        clock: super::super::Clock::Server,
    };
    let found = super::super::derive(&sources);
    assert_eq!(found.naming(&id("sq-focus")).len(), 3);
    for blocker in &found.blockers {
        assert_eq!(blocker.kind, BlockerKind::FocusHold);
        assert_eq!(blocker.task.task, id("sq-focus"));
        assert!(blocker.cause.contains(blocker.related_tasks[0].task.as_str()));
        assert!(blocker.next_safe_action.contains("ants milestone scope-add ms-abc"));
    }
}

#[test]
fn combined_edges_clear_on_scope_and_real_prerequisites_and_unrelated_backlog_do_not_alert() {
    let mut m = milestone();
    scope(&mut m, &["sq-focus"], true);
    let mut p = policy(m);
    let mut focused = task("sq-focus");
    let mut held = task("sq-held");
    dep(&mut held, DepKind::DiscoveredFrom, "sq-focus");
    dep(&mut focused, DepKind::Blocks, "sq-held");
    wait(&mut focused, "sq-held");
    let set = TaskSet::new([focused, held, task("sq-other")]);
    assert!(holds(&set, &p, at(50)).is_empty(), "the prerequisite of a scoped blocker ranks first");
    p.milestones[0].scope.get_mut(&id("sq-focus")).unwrap().is_blocker = false;
    let got = holds(&set, &p, at(50));
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].relations, BTreeSet::from([Relation::DiscoveredFrom, Relation::BlockedBy, Relation::TaskWait]));
    scope(&mut p.milestones[0], &["sq-held"], false);
    assert!(holds(&set, &p, at(50)).is_empty(), "explicit scoping clears the hold");
}

#[test]
fn closed_tasks_expired_waits_information_only_and_unfocused_sources_are_not_alerts() {
    let mut m = milestone();
    scope(&mut m, &["sq-focus"], false);
    let p = policy(m);
    let mut focused = task("sq-focus");
    let mut held = task("sq-held");
    dep(&mut held, DepKind::DiscoveredFrom, "sq-focus");
    dep(&mut focused, DepKind::Related, "sq-held");
    wait(&mut focused, "sq-held");
    focused.wait.as_mut().unwrap().deadline = at(20);
    let set = TaskSet::new([focused.clone(), held.clone(), task("sq-other")]);
    assert_eq!(holds(&set, &p, at(50))[0].relations, BTreeSet::from([Relation::DiscoveredFrom]));
    let mut fired = focused.clone();
    fired.wait.as_mut().unwrap().deadline = at(100);
    fired.wait.as_mut().unwrap().fired =
        Some(WaitFiring { outcome: WaitOutcome::Fired, at: at(2), supplier: None, output: None });
    let set = TaskSet::new([fired, held.clone()]);
    assert_eq!(holds(&set, &p, at(50))[0].relations, BTreeSet::from([Relation::DiscoveredFrom]));
    let mut closed = held;
    closed.state = TaskState::Done;
    assert!(holds(&TaskSet::new([focused, closed]), &p, at(50)).is_empty());
    let mut wrong = task("sq-wrong");
    dep(&mut wrong, DepKind::DiscoveredFrom, "sq-other");
    assert!(holds(&TaskSet::new([wrong, task("sq-other")]), &p, at(50)).is_empty());
}

#[test]
fn spillover_freeze_and_reviews_keep_the_policy_and_name_an_action_that_can_clear_them() {
    let mut m = milestone();
    scope(&mut m, &["sq-focus"], false);
    let mut p = policy(m);
    let focused = task("sq-focus");
    let mut held = task("sq-held");
    dep(&mut held, DepKind::DiscoveredFrom, "sq-focus");
    let mut other = milestone();
    other.id = "ms-other".parse().unwrap();
    scope(&mut other, &["sq-held"], false);
    p.milestones.push(other);
    let got = holds(&TaskSet::new([focused.clone(), held.clone()]), &p, at(50));
    assert!(matches!(got[0].hold, FocusHold::SpilloverOff { .. }));
    assert!(got[0].action.contains("carryover ms-other sq-held --to ms-abc"), "{}", got[0].action);
    p.milestones.pop();
    let frozen = event(&p.milestones[0], MilestoneChange::Frozen { reason: "cut".into() });
    p.milestones[0].apply(&frozen, 20).unwrap();
    let got = holds(&TaskSet::new([focused.clone(), held.clone()]), &p, at(50));
    assert!(matches!(got[0].hold, FocusHold::Frozen { .. }));
    assert!(
        got[0].action.contains("ants task why sq-held") && !got[0].action.contains("ants milestone scope-add"),
        "{}",
        got[0].action
    );
    held.kind = TaskKind::Review;
    assert!(holds(&TaskSet::new([focused, held]), &p, at(50))[0].action.contains("cannot be scoped apart"));
}

#[test]
fn the_episode_tracks_the_effective_hold_and_action_including_a_changed_focus_milestone() {
    let mut m = milestone();
    scope(&mut m, &["sq-focus"], false);
    let mut p = policy(m);
    let focused = task("sq-focus");
    let mut held = task("sq-held");
    dep(&mut held, DepKind::DiscoveredFrom, "sq-focus");
    let set = TaskSet::new([focused, held]);
    let backlog = holds(&set, &p, at(50)).pop().unwrap();
    assert_eq!(backlog.episode(), holds(&set, &p, at(50))[0].episode());
    assert!(backlog.action.contains("scope-add ms-abc"));

    let frozen = event(&p.milestones[0], MilestoneChange::Frozen { reason: "cut".into() });
    p.milestones[0].apply(&frozen, 20).unwrap();
    let frozen = holds(&set, &p, at(50)).pop().unwrap();
    assert_ne!(backlog.episode(), frozen.episode());
    assert_eq!(frozen.episode(), holds(&set, &p, at(50))[0].episode());
    assert!(frozen.action.contains("ants task why sq-held"), "{}", frozen.action);

    let mut next = milestone();
    next.id = "ms-next".parse().unwrap();
    scope(&mut next, &["sq-focus"], false);
    p.milestones = vec![next];
    p.focus.apply(
        &FocusEvent {
            by: crate::p("alice"),
            at: at(0),
            request: None,
            change: FocusChange::FocusSet {
                board: "sq".parse().unwrap(),
                milestone: Some("ms-next".parse().unwrap()),
                reason: "switch".into(),
            },
        },
        21,
    );
    let next = holds(&set, &p, at(50)).pop().unwrap();
    assert!(matches!(next.hold, FocusHold::BacklogOff { .. }));
    assert!(next.action.contains("scope-add ms-next"), "{}", next.action);
    assert_ne!(backlog.episode(), next.episode());
}

#[test]
fn switching_the_focused_boards_milestone_changes_the_episode_even_when_a_remote_hold_and_action_stay_the_same() {
    let mut m = milestone();
    scope(&mut m, &["sq-focus"], false);
    let mut p = policy(m);
    let web: ants_proto::BoardPrefix = "web".parse().unwrap();
    let mut other = milestone();
    other.id = "ms-other".parse().unwrap();
    let participation = other.boards[&"sq".parse().unwrap()].clone();
    other.boards.insert(web.clone(), participation);
    let frozen = event(&other, MilestoneChange::Frozen { reason: "remote cut".into() });
    other.apply(&frozen, 20).unwrap();
    p.milestones.push(other);
    let focus = |board, milestone: &str| FocusEvent {
        by: crate::p("alice"),
        at: at(0),
        request: None,
        change: FocusChange::FocusSet { board, milestone: Some(milestone.parse().unwrap()), reason: "focus".into() },
    };
    p.focus.apply(&focus(web, "ms-other"), 21);
    let focused = task("sq-focus");
    let mut held = task("web-held.1");
    held.kind = TaskKind::Review;
    dep(&mut held, DepKind::DiscoveredFrom, "sq-focus");
    let set = TaskSet::new([focused, held]);
    let before = holds(&set, &p, at(50)).pop().unwrap();
    assert!(matches!(&before.hold, FocusHold::Frozen { milestone, .. } if milestone.as_str() == "ms-other"));
    let mut next = p.milestones[0].clone();
    next.id = "ms-next".parse().unwrap();
    p.milestones[0] = next;
    p.focus.apply(&focus("sq".parse().unwrap(), "ms-next"), 22);
    let after = holds(&set, &p, at(50)).pop().unwrap();
    assert_eq!(before.hold, after.hold);
    assert_eq!(before.action, after.action);
    assert_ne!(before.episode(), after.episode());
}

#[test]
fn cross_board_holds_keep_untrusted_titles_out_and_redact_peer_board_titles() {
    let mut m = milestone();
    scope(&mut m, &["sq-focus"], false);
    let p = policy(m);
    let focused = task("sq-focus");
    let mut held = task("web-held");
    held.untrusted = true;
    dep(&mut held, DepKind::DiscoveredFrom, "sq-focus");
    let set = TaskSet::new([focused, held]);
    let got = holds(&set, &p, at(50));
    assert!(got.is_empty(), "the remote board has no hold when it has no focus");
    let mut p = p;
    let mut m = p.milestones[0].clone();
    let participation = m.boards[&"sq".parse().unwrap()].clone();
    m.boards.insert("web".parse().unwrap(), participation);
    p.milestones[0] = m;
    p.focus.apply(
        &FocusEvent {
            by: crate::p("alice"),
            at: at(0),
            request: None,
            change: FocusChange::FocusSet {
                board: "web".parse().unwrap(),
                milestone: Some("ms-abc".parse().unwrap()),
                reason: "focus".into(),
            },
        },
        11,
    );
    let held = set.get(&id("web-held")).unwrap().clone();
    let set = TaskSet::new([task("sq-focus"), held]);
    let mut web = board();
    web.prefix = "web".parse().unwrap();
    let boards = [board(), web];
    let sources = super::super::Sources {
        boards: &boards,
        set: &set,
        unreadable_boards: &[],
        histories: &BTreeMap::new(),
        directory: None,
        colony: None,
        queue: &[],
        failed_holders: &BTreeSet::new(),
        policy: Some(&p),
        policy_error: None,
        forge: super::super::Forge::None,
        reviews: None,
        now: at(50),
        clock: super::super::Clock::Server,
    };
    let found = super::super::derive(&sources);
    assert_eq!(found.blockers.len(), 1);
    let blocker = &found.blockers[0];
    assert_eq!(blocker.task.task, id("sq-focus"));
    assert_eq!(blocker.related_tasks[0].task, id("web-held"));
    assert!(blocker.related_tasks[0].untrusted);
    assert_eq!(blocker.related_tasks[0].title, None);
    let sq = found.of_board(&"sq".parse().unwrap());
    assert_eq!(sq.blockers[0].task.title.as_deref(), Some("Task sq-focus"));
    assert_eq!(sq.blockers[0].related_tasks[0].title, None);
}
