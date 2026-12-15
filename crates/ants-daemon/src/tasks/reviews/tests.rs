//! Review tasks as a board's policy names them: one child per rule at the parent's priority, a named reviewer or the
//! team's ant with the fewest open reviews other than the author and the other reviewers, a later wait asking each
//! again, the pull request under review kept current on open reviews and the verdict asked for there, a closed parent
//! closing its open reviews as not made, a wait refused without a policy, and how the wait stands as its reviews close
//! with their verdicts or not made.

use ants_proto::{Link, Machine, ReviewRule, ReviewVerdict, TaskEvent, TaskState, Team, ThreadId, WaitSpec};
use ants_test_support::user as p;

use super::*;

fn at(minute: i64) -> DateTime<Utc> {
    "2026-12-01T12:00:00Z".parse::<DateTime<Utc>>().unwrap() + chrono::TimeDelta::minutes(minute)
}

/// backend (lead dev-a): dev-a, dev-b, dev-c.
fn directory() -> TeamDirectory {
    let mut directory = TeamDirectory::default();
    let mut backend = Team::new(p("backend"), p("dev-a"), p("alice"));
    backend.members.extend([p("dev-b"), p("dev-c")]);
    directory.create(backend, None).unwrap();
    directory
}

fn board(reviews: Vec<ReviewRule>) -> Board {
    Board {
        prefix: "sq".parse().unwrap(),
        title: "Squid".to_owned(),
        description: None,
        team: p("backend"),
        owner: p("alice"),
        created_by: p("alice"),
        created_at: at(0),
        paused: None,
        reviews,
        channel: None,
    }
}

fn rule(aspect: &str, by: Assignee) -> ReviewRule {
    ReviewRule { aspect: aspect.to_owned(), by, alternate: None }
}

fn apply(task: Option<&Task>, id: &str, by: &str, minute: i64, fence: Option<u64>, change: TaskChange) -> Task {
    let event = TaskEvent { task: id.parse().unwrap(), by: p(by), at: at(minute), fence, request: None, change };
    Task::apply(task, &event).unwrap()
}

/// Task sq-a by dev-b, started by dev-b (fence 5) and waiting on review of `head` since minute `minute`.
fn waiting(head: Option<&str>, minute: i64) -> Task {
    let draft = TaskDraft { assignee: Some(Assignee::Ant { ant: p("dev-b") }), ..TaskDraft::new("Port tabs", 1) };
    let task = apply(None, "sq-a", "dev-b", 0, None, TaskChange::Created { draft });
    let thread: ThreadId = "019a7d2c-0000-7000-8000-000000000001".parse().unwrap();
    let machine: Machine = "m1".parse().unwrap();
    let mut task = apply(
        Some(&task),
        "sq-a",
        "dev-b",
        1,
        None,
        TaskChange::AttemptStarted { ant: p("dev-b"), thread, machine, trails: Default::default(), channel: None },
    );
    task.attempt.as_mut().unwrap().fence = 5;
    let wait = WaitSpec { kind: WaitKind::Review, on: head.map(str::to_owned), deadline: at(600) };
    apply(Some(&task), "sq-a", "dev-b", minute, Some(5), TaskChange::WaitSet { wait })
}

/// Take every follow-up of `task` into `set`, as the keeper appends them: the changes made.
fn settle(set: &mut TaskSet, board: &Board, task: &TaskId) -> Vec<FollowUp> {
    let mut made = Vec::new();
    while let Some(next) = {
        let last = set.tasks().filter(|t| t.id.parent().as_ref() == Some(task)).count();
        let task = set.get(task).unwrap();
        let plan =
            review_wait(task).map(|wait| Round::plan(set, board, &directory(), task, wait.on.clone(), None).unwrap());
        follow_up(set, board, task, u32::try_from(last).unwrap(), plan.as_ref())
    } {
        let prev = set.get(&next.task).cloned();
        let changed = apply(prev.as_ref(), next.task.as_str(), next.by.as_str(), 30, None, next.change.clone());
        set.insert(changed);
        made.push(next);
        assert!(made.len() < 10, "follow-ups end");
    }
    made
}

#[test]
fn a_wait_on_review_gets_a_review_per_rule_assigned_by_the_policy() {
    let board = board(vec![
        rule("architecture", Assignee::Ant { ant: p("dev-a") }),
        rule("code", Assignee::Team { team: p("backend") }),
    ]);
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    let a: TaskId = "sq-a".parse().unwrap();
    let made = settle(&mut set, &board, &a);
    assert_eq!(made.len(), 2);
    let arch = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!((arch.kind, arch.priority, arch.created_by.as_str()), (TaskKind::Review, 1, "dev-b"));
    assert_eq!(arch.assignee, Some(Assignee::Ant { ant: p("dev-a") }));
    let of = arch.review.as_ref().unwrap();
    assert_eq!((of.aspect.as_str(), of.head.as_deref(), of.round), ("architecture", Some("aaa1111"), at(2)));
    let code = set.get(&"sq-a.2".parse().unwrap()).unwrap();
    assert_eq!(code.assignee, Some(Assignee::Ant { ant: p("dev-c") }), "neither the author nor the other reviewer");
    assert!(code.title.starts_with("Review code of sq-a: Port tabs"), "{}", code.title);

    let open: Vec<Task> = set.tasks().filter(|t| t.id.is_under(&a) && t.id != a).cloned().collect();
    assert_eq!(verdict(&a, &open, at(2), &board.reviews), None, "both open");
    let close = |task: &Task, by: &str, minute, resolution, reason: &str, verdict| {
        let change = TaskChange::Closed { resolution, reason: reason.to_owned(), verdict };
        apply(Some(task), task.id.as_str(), by, minute, None, change)
    };
    let approved = close(&open[0], "dev-a", 40, Resolution::Done, "fine", Some(ReviewVerdict::Approve));
    assert_eq!(verdict(&a, &[approved.clone(), open[1].clone()], at(2), &board.reviews), None, "one still open");
    let changes = close(&open[1], "dev-c", 41, Resolution::Done, "rename it", Some(ReviewVerdict::Changes));
    let told = verdict(&a, &[open[0].clone(), changes.clone()], at(2), &board.reviews).unwrap();
    assert!(told.contains("sq-a.1 architecture by dev-a: still open"), "changes asked fire the wait: {told}");
    assert!(told.contains("sq-a.2 code by dev-c: changes asked: rename it"), "{told}");
    let both = [approved.clone(), changes];
    assert!(
        verdict(&a, &both, at(2), &board.reviews).unwrap().contains("sq-a.1 architecture by dev-a: approved: fine")
    );
    assert_eq!(verdict(&a, &both, at(3), &board.reviews), None, "reviews of another wait answer none of this one");

    let not_made = close(&open[1], "dev-c", 41, Resolution::Failed, "the pull request is gone", None);
    let told = verdict(&a, &[open[0].clone(), not_made], at(2), &board.reviews).unwrap();
    assert!(
        told.contains("sq-a.2 code by dev-c: not made: the pull request is gone"),
        "a review not made fires the wait: {told}"
    );
    let approvals = close(&open[1], "dev-c", 41, Resolution::Done, "good", Some(ReviewVerdict::Approve));
    assert_eq!(
        verdict(&a, &[open[0].clone(), approvals.clone()], at(2), &board.reviews),
        None,
        "an approval waits for the others"
    );
    assert!(verdict(&a, &[approved, approvals], at(2), &board.reviews).is_some(), "all approved");
}

#[test]
fn a_new_head_asks_each_review_again_and_reopens_those_closed() {
    let board = board(vec![rule("code", Assignee::Team { team: p("backend") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    settle(&mut set, &board, &a);
    let id: TaskId = "sq-a.1".parse().unwrap();
    let changes = TaskChange::Closed {
        resolution: Resolution::Done,
        reason: "rename".to_owned(),
        verdict: Some(ReviewVerdict::Changes),
    };
    set.insert(apply(set.get(&id), "sq-a.1", "dev-a", 40, None, changes));

    let mut again = waiting(Some("bbb2222"), 50);
    again.wait.as_mut().unwrap().fence = 5;
    set.insert(again);
    let made = settle(&mut set, &board, &a);
    assert_eq!(made.len(), 1, "the review is asked again, no second one made");
    assert!(matches!(made[0].change, TaskChange::ReviewAsked { .. }));
    let review = set.get(&id).unwrap();
    assert_eq!(review.state, TaskState::Open);
    assert_eq!(review.review.as_ref().unwrap().round, at(50));
    assert!(settle(&mut set, &board, &a).is_empty(), "asked once per wait");
}

/// The link of the pull request `url` as the task's result.
fn pull(url: &str) -> TaskChange {
    TaskChange::Linked { link: Link::PullRequest { url: url.to_owned(), number: None, merged: None } }
}

#[test]
fn a_review_names_the_pull_request_linked_before_the_wait() {
    let board = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let url = "https://dev.example/acme/nav/pulls/951";
    let mut set = TaskSet::new([apply(Some(&waiting(Some("aaa1111"), 2)), "sq-a", "dev-b", 3, None, pull(url))]);
    settle(&mut set, &board, &a);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!(review.review.as_ref().unwrap().pull_request.as_deref(), Some(url));
    assert!(!review.body.contains("aaa1111") && !review.body.contains(url), "the body copies neither: {}", review.body);
    let posted = "The verdict posted first, as the reviewer's own account, on the pull request under review that `task \
                  show` of this review names";
    assert!(review.acceptance.starts_with(posted), "{}", review.acceptance);
}

#[test]
fn a_pull_request_linked_after_the_wait_reaches_the_open_reviews_in_their_round() {
    let board = board(vec![
        rule("architecture", Assignee::Ant { ant: p("dev-a") }),
        rule("code", Assignee::Ant { ant: p("dev-c") }),
    ]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    settle(&mut set, &board, &a);
    let arch: TaskId = "sq-a.1".parse().unwrap();
    assert_eq!(set.get(&arch).unwrap().review.as_ref().unwrap().pull_request, None, "none linked yet");
    let approve = TaskChange::Closed {
        resolution: Resolution::Done,
        reason: "fine".to_owned(),
        verdict: Some(ReviewVerdict::Approve),
    };
    set.insert(apply(set.get(&arch), "sq-a.1", "dev-a", 20, None, approve));

    let url = "https://dev.example/acme/nav/pulls/951";
    set.insert(apply(set.get(&a), "sq-a", "dev-b", 30, None, pull(url)));
    let made = settle(&mut set, &board, &a);
    assert_eq!(made.len(), 1, "only the open review learns it: {made:?}");
    let code = set.get(&"sq-a.2".parse().unwrap()).unwrap();
    let of = code.review.as_ref().unwrap();
    assert_eq!((of.pull_request.as_deref(), of.head.as_deref(), of.round), (Some(url), Some("aaa1111"), at(2)));
    assert_eq!(code.state, TaskState::Open);
    let approved = set.get(&arch).unwrap();
    assert_eq!((approved.state, approved.review.as_ref().unwrap().pull_request.as_ref()), (TaskState::Done, None));
    assert!(settle(&mut set, &board, &a).is_empty(), "told once");

    let mut waits_on_nothing = set.get(&a).unwrap().clone();
    waits_on_nothing.wait = None;
    set.insert(apply(
        Some(&waits_on_nothing),
        "sq-a",
        "dev-b",
        40,
        None,
        pull("https://dev.example/acme/nav/pulls/952"),
    ));
    let made = settle(&mut set, &board, &a);
    assert_eq!(made.len(), 1, "a task waiting on no review still keeps its open reviews current");
}

#[test]
fn a_closed_task_closes_its_open_reviews() {
    let board = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(None, 2)]);
    settle(&mut set, &board, &a);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!(review.assignee, Some(Assignee::Ant { ant: p("dev-a") }));

    let link = TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() };
    let linked = apply(set.get(&a), "sq-a", "dev-b", 59, Some(5), link);
    let close = TaskChange::Closed { resolution: Resolution::Done, reason: "merged".to_owned(), verdict: None };
    set.insert(apply(Some(&linked), "sq-a", "dev-b", 60, Some(5), close));
    let made = settle(&mut set, &board, &a);
    assert_eq!(made.len(), 1);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!((review.state, review.verdict), (TaskState::Failed, None), "not made, with nothing left to review");
    assert!(review.reason.as_deref().is_some_and(|r| r.starts_with("not made")), "{:?}", review.reason);
}

#[test]
fn a_wait_on_review_needs_a_policy_and_a_task_that_is_no_review() {
    let task = waiting(None, 2);
    assert!(check_wait(&board(Vec::new()), &task).unwrap_err().to_string().contains("--review ASPECT=WHO"));
    let policy = board(vec![rule("code", Assignee::Human { human: p("alice") })]);
    assert!(check_wait(&policy, &task).is_ok());
    let review = Task { kind: TaskKind::Review, ..task };
    assert!(check_wait(&policy, &review).is_err());
}

#[test]
fn named_alternate_is_reserved_before_team_selection() {
    let mut dir = directory();
    let mut team = Team::new(p("solid-squid"), p("zelda"), p("alice"));
    team.members.extend([p("impa"), p("daruk"), p("other-peer")]);
    dir.create(team, None).unwrap();
    let policy = board(vec![
        rule("code", Assignee::Team { team: p("solid-squid") }),
        ReviewRule {
            aspect: "architecture".into(),
            by: Assignee::Ant { ant: p("impa") },
            alternate: Some(Assignee::Ant { ant: p("zelda") }),
        },
    ]);
    let task = waiting(None, 2);
    let set = TaskSet::new([task.clone()]);
    let selected = |author: Option<&str>, last_pusher| {
        let pull = ReviewHead { head: "aaa1111".into(), author: author.map(p), last_pusher: Some(p(last_pusher)) };
        Round::plan(&set, &policy, &dir, &task, None, Some(&pull))
    };
    let round = selected(Some("impa"), "daruk").unwrap();
    assert_eq!(round.assignees, [Assignee::Ant { ant: p("other-peer") }, Assignee::Ant { ant: p("zelda") }]);
    let round = selected(Some("zelda"), "daruk").unwrap();
    assert_eq!(round.assignees, [Assignee::Ant { ant: p("other-peer") }, Assignee::Ant { ant: p("impa") }]);
    let reason = selected(Some("impa"), "zelda").err().unwrap().to_string();
    assert!(reason.contains("no distinct eligible reviewer for architecture"), "{reason}");
    assert!(reason.contains("Ask the lead of sq to set a named alternate"), "{reason}");
    for forge_author in [Some("other-peer"), None] {
        let reason = selected(forge_author, "impa").err().unwrap().to_string();
        assert!(reason.contains("no distinct eligible reviewer for architecture"), "{reason}");
        assert!(reason.contains("last pusher") && reason.contains("correct the primary reviewer"), "{reason}");
    }
}

#[test]
fn a_named_self_review_or_duplicate_has_no_round() {
    let task = waiting(None, 2);
    let set = TaskSet::new([task.clone()]);
    let named = |aspect, name| rule(aspect, Assignee::Ant { ant: p(name) });
    for policy in [board(vec![named("code", "dev-b")]), board(vec![named("docs", "dev-a"), named("code", "dev-a")])] {
        assert!(Round::plan(&set, &policy, &directory(), &task, None, None).is_err());
    }
}

#[test]
fn the_task_worker_triggers_an_alternate_only_without_forge_provenance() {
    let task = waiting(None, 2);
    let set = TaskSet::new([task.clone()]);
    let mut code = rule("code", Assignee::Ant { ant: p("dev-b") });
    code.alternate = Some(Assignee::Ant { ant: p("dev-a") });
    let board = board(vec![code]);
    let select = |forge| Round::plan(&set, &board, &directory(), &task, None, forge);
    assert_eq!(select(None).unwrap().assignees, [Assignee::Ant { ant: p("dev-a") }]);
    let pull = ReviewHead { head: "aaa1111".into(), author: Some(p("dev-c")), last_pusher: None };
    let reason = select(Some(&pull)).err().unwrap().to_string();
    assert!(reason.contains("task worker") && reason.contains("correct the primary reviewer"), "{reason}");
}
