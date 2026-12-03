//! Review tasks as a board's policy names them: one child per rule at the parent's priority, a named reviewer or the
//! team's ant with the fewest open reviews other than the author and the other reviewers, a later wait asking each
//! again, a closed parent closing its open reviews, a review naming the pull request linked to the task and asking for
//! the verdict posted on it, a wait refused without a policy, and how the wait stands as its reviews close.

use ants_proto::{Machine, ReviewRule, TaskEvent, TaskState, Team, ThreadId, WaitSpec};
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
    }
}

fn rule(aspect: &str, by: Assignee) -> ReviewRule {
    ReviewRule { aspect: aspect.to_owned(), by }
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
    let mut task =
        apply(Some(&task), "sq-a", "dev-b", 1, None, TaskChange::AttemptStarted { ant: p("dev-b"), thread, machine });
    task.attempt.as_mut().unwrap().fence = 5;
    let wait = WaitSpec { kind: WaitKind::Review, on: head.map(str::to_owned), deadline: at(600) };
    apply(Some(&task), "sq-a", "dev-b", minute, Some(5), TaskChange::WaitSet { wait })
}

/// Take every follow-up of `task` into `set`, as the keeper appends them: the changes made.
fn settle(set: &mut TaskSet, board: &Board, task: &TaskId) -> Vec<FollowUp> {
    let mut made = Vec::new();
    while let Some(next) = {
        let last = set.tasks().filter(|t| t.id.parent().as_ref() == Some(task)).count();
        follow_up(set, board, &directory(), set.get(task).unwrap(), u32::try_from(last).unwrap())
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

    let children: Vec<Task> = set.tasks().filter(|t| t.id.is_under(&a) && t.id != a).cloned().collect();
    assert_eq!(verdict(&a, &children, at(2)), None, "both open");
    let approve = TaskChange::Closed { resolution: Resolution::Done, reason: "fine".to_owned() };
    set.insert(apply(Some(arch), "sq-a.1", "dev-a", 40, None, approve));
    let children: Vec<Task> = set.tasks().filter(|t| t.id.is_under(&a) && t.id != a).cloned().collect();
    assert_eq!(verdict(&a, &children, at(2)), None, "one still open");
    let changes = TaskChange::Closed { resolution: Resolution::Failed, reason: "rename it".to_owned() };
    set.insert(apply(set.get(&"sq-a.2".parse().unwrap()), "sq-a.2", "dev-c", 41, None, changes));
    let children: Vec<Task> = set.tasks().filter(|t| t.id.is_under(&a) && t.id != a).cloned().collect();
    let told = verdict(&a, &children, at(2)).unwrap();
    assert!(told.contains("sq-a.1 architecture by dev-a: approved: fine"), "{told}");
    assert!(told.contains("sq-a.2 code by dev-c: changes asked: rename it"), "{told}");
    assert_eq!(verdict(&a, &children, at(3)), None, "reviews of another wait answer none of this one");
}

#[test]
fn a_review_names_the_pull_request_linked_to_the_task_and_asks_for_the_verdict_posted_there() {
    let board = board(vec![rule("code", Assignee::Ant { ant: p("dev-a") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    settle(&mut set, &board, &a);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert!(!review.body.contains("pull request"), "{}", review.body);
    assert!(
        review.acceptance.starts_with("The verdict posted first on the pull request of the change, where it has one"),
        "{}",
        review.acceptance
    );

    let pr = "https://dev.forge.test/o/r/pulls/7";
    let linked = TaskChange::Linked { link: Link::PullRequest { url: pr.to_owned(), number: Some(7) } };
    let task = apply(Some(&waiting(Some("aaa1111"), 2)), "sq-a", "dev-b", 2, Some(5), linked);
    let mut set = TaskSet::new([task]);
    settle(&mut set, &board, &a);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert!(review.body.contains(&format!("at the head aaa1111, in the pull request {pr}.")), "{}", review.body);
    assert!(
        review.acceptance.starts_with(&format!("The verdict posted first on the pull request {pr}, as")),
        "{}",
        review.acceptance
    );
}

#[test]
fn a_new_head_asks_each_review_again_and_reopens_those_closed() {
    let board = board(vec![rule("code", Assignee::Team { team: p("backend") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(Some("aaa1111"), 2)]);
    settle(&mut set, &board, &a);
    let id: TaskId = "sq-a.1".parse().unwrap();
    let changes = TaskChange::Closed { resolution: Resolution::Failed, reason: "rename".to_owned() };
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

#[test]
fn a_closed_task_closes_its_open_reviews_and_the_author_reviews_nothing() {
    let board = board(vec![rule("code", Assignee::Ant { ant: p("dev-b") })]);
    let a: TaskId = "sq-a".parse().unwrap();
    let mut set = TaskSet::new([waiting(None, 2)]);
    settle(&mut set, &board, &a);
    let review = set.get(&"sq-a.1".parse().unwrap()).unwrap();
    assert_eq!(review.assignee, None, "named, the author goes to the board's pool");

    let close = TaskChange::Closed { resolution: Resolution::Done, reason: "merged".to_owned() };
    set.insert(apply(set.get(&a), "sq-a", "dev-b", 60, Some(5), close));
    let made = settle(&mut set, &board, &a);
    assert_eq!(made.len(), 1);
    assert_eq!(set.get(&"sq-a.1".parse().unwrap()).unwrap().state, TaskState::Done);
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
