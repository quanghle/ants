//! Tests of the doctor's task checks: whether the keeper in `ants signer` answers each ant's task changes, whether the
//! bus keeps the task log it writes, credentials lacking the board's rights told apart and named for renewal, and what
//! the boards hold that nothing moves: a team with no lead, tasks of ants no daemon serves, stalled and overdue tasks.

use ants_client::tasks::StoredTask;
use ants_daemon::tasks::leads::Clocks;
use ants_proto::{Assignee, Board, DueReason, Task, TaskDraft, TaskDue, TaskState, Team, TeamDirectory};
use chrono::{DateTime, TimeDelta, Utc};

use super::super::tasks::{Look, check_task_changes, findings};
use super::*;
use crate::test_support::colony::entry;

fn p(id: &str) -> UserId {
    id.parse().unwrap()
}

fn now() -> DateTime<Utc> {
    "2026-12-01T12:00:00Z".parse().unwrap()
}

/// squid, lead zelda: dev-a, dev-b.
fn directory() -> TeamDirectory {
    let mut directory = TeamDirectory::default();
    let mut squid = Team::new(p("squid"), p("zelda"), p("alice"));
    squid.members.extend([p("dev-a"), p("dev-b")]);
    directory.create(squid, None).unwrap();
    directory
}

fn board(prefix: &str, team: &str) -> Board {
    Board {
        prefix: prefix.parse().unwrap(),
        title: "A board".to_owned(),
        description: None,
        team: p(team),
        owner: p("alice"),
        created_by: p("alice"),
        created_at: now() - TimeDelta::days(1),
        paused: None,
        reviews: Vec::new(),
    }
}

/// Task `id`, open and assigned to ant `ant`, in `state`.
fn task(id: &str, ant: &str, state: TaskState) -> StoredTask {
    let mut task: Task = TaskDraft::new("A task", 2).task(id.parse().unwrap(), &p("alice"), now()).unwrap();
    task.assignee = Some(Assignee::Ant { ant: p(ant) });
    task.state = state;
    StoredTask { task, last: 1 }
}

/// The queue's entry of task `id`, ready and assigned to `ant` since `hours` ago.
fn due(id: &str, ant: &str, hours: i64) -> TaskDue {
    TaskDue {
        task: id.parse().unwrap(),
        holder: Assignee::Ant { ant: p(ant) },
        reason: DueReason::Ready,
        priority: 2,
        created_at: now() - TimeDelta::hours(hours),
        area: None,
        thread: None,
        since: now() - TimeDelta::hours(hours),
        fence: None,
        wait: None,
        kind: Default::default(),
    }
}

#[test]
fn sound_boards_are_ok_and_no_boards_too() {
    let directory = directory();
    let colony = [entry("dev-a", 60, 5, now())];
    let tasks = [task("sq-a", "dev-a", TaskState::Open)];
    let entries = [due("sq-a", "dev-a", 1)];
    let boards = [board("sq", "squid")];
    let look = Look { boards: &boards, tasks: &tasks, directory: &directory, entries: &entries, colony: Some(&colony) };
    let checks = findings(&look, &Clocks::default(), now());
    assert_eq!(checks.len(), 1, "{checks:?}");
    assert_eq!(checks[0].status, Status::Ok, "{}", checks[0]);
    assert!(checks[0].detail.starts_with("1 board, 1 open task:"), "{}", checks[0]);

    let look = Look { boards: &[], tasks: &[], directory: &directory, entries: &[], colony: None };
    let checks = findings(&look, &Clocks::default(), now());
    assert_eq!((checks[0].status, checks[0].detail.as_str()), (Status::Ok, "no boards"));
}

#[test]
fn a_team_without_a_lead_unserved_assignees_stalled_and_overdue_tasks_warn() {
    let directory = directory();
    let colony = [entry("dev-a", 60, 5, now())];
    let tasks = [
        task("sq-a", "dev-a", TaskState::Open),
        task("sq-b", "dev-b", TaskState::Open),
        task("sq-c", "dev-a", TaskState::Stalled),
        task("ot-a", "dev-a", TaskState::Open),
    ];
    // sq-a ready for 3 hours, past the 2 hours of an assigned task; sq-b's entry is fresh.
    let entries = [due("sq-a", "dev-a", 3), due("sq-b", "dev-b", 1)];
    let boards = [board("sq", "squid"), board("ot", "orphans")];
    let look = Look { boards: &boards, tasks: &tasks, directory: &directory, entries: &entries, colony: Some(&colony) };
    let checks = findings(&look, &Clocks::default(), now());
    let sq = named(&checks, "board sq");
    let details: Vec<&str> = sq.iter().map(|c| c.detail.as_str()).collect();
    assert_eq!(
        details,
        [
            "1 open task (sq-b) assigned to dev-b, which no daemon serves, waiting",
            "1 stalled task (sq-c): nothing starts a stalled task again by itself",
            "1 task (sq-a) past the clock, not stalled: no daemon of a lead of team squid or above runs the clocks",
        ]
    );
    assert!(sq.iter().all(|c| c.status == Status::Warn && !c.fix.is_empty()));
    let ot = named(&checks, "board ot");
    assert_eq!(ot.len(), 1, "{ot:?}");
    assert!(ot[0].detail.starts_with("team orphans has no lead"), "{}", ot[0]);
    assert_eq!(ot[0].fix, ["ants team set orphans --lead ANT"]);

    // Without the colony read, no ant is said unserved.
    let look = Look { colony: None, ..look };
    assert!(!findings(&look, &Clocks::default(), now()).iter().any(|c| c.detail.contains("no daemon serves")));
}

#[tokio::test]
async fn the_task_changes_check_tells_whether_the_keeper_answers() {
    let Some(server) = Server::start() else { return };
    let dev_a: UserId = "dev-a".parse().unwrap();
    let creds = server.creds_as(&dev_a, Role::Ant);
    let config = server.dir().join("config.toml");
    std::fs::write(
        &config,
        format!(
            "messenger = false\nharness = \"copilot\"\n[[ant]]\nname = \"dev-a\"\nworkdir = \".\"\ncreds = {creds:?}\n\
             [[ant]]\nname = \"dev-b\"\nworkdir = \".\"\n"
        ),
    )
    .unwrap();
    let loaded = config::load(&config).unwrap();
    let setup = setup(&server, None);
    let wait = ants_proto::TASKADM_REPEAT + Duration::from_millis(500);
    let checks = check_task_changes(&loaded.ants, &setup, wait).await;
    let open = named(&checks, "ant dev-b task changes")[0];
    assert_eq!(open.status, Status::Ok, "{open}");
    let none = named(&checks, "ant dev-a task changes")[0];
    assert_eq!(none.status, Status::Warn, "{none}");
    assert!(none.detail.starts_with("nothing answers the ant's task changes"), "{none}");

    // Credentials that may not ask the keeper as the ant are told apart, renewing them the fix.
    let mut lacking = loaded.ants[0].clone();
    lacking.creds = Some(server.creds_as(&"dev-z".parse().unwrap(), Role::Ant));
    let checks = check_task_changes(std::slice::from_ref(&lacking), &setup, wait).await;
    let old = named(&checks, "ant dev-a task changes")[0];
    assert_eq!(old.status, Status::Warn, "{old}");
    assert!(old.detail.contains("lack the task board's rights"), "{old}");
    assert!(old.detail.ends_with("renew the credentials"), "{old}");
    assert!(!old.fix.is_empty(), "{old}");

    // The keeper answers with the signer's own credentials, telling a bus without the task log.
    let approver =
        crate::credentials::approver::Approver::connect_signer(&server.url, &server.dir().join("auth"), None, wait)
            .await
            .unwrap();
    let keeping = ants_daemon::tasks::keeper::serve(approver.client.clone(), approver.hub().clone(), None);
    let signer = tokio::spawn(keeping);
    let checks = check_task_changes(&loaded.ants, &setup, wait).await;
    let unlogged = named(&checks, "ant dev-a task changes")[0];
    assert_eq!(unlogged.status, Status::Warn, "{unlogged}");
    assert!(unlogged.detail.contains("keeps no ants_tasks"), "{unlogged}");

    let (human, js) = server.connect_as(&"alice".parse().unwrap(), Role::Human).await;
    js.create_stream(ants_daemon::hub::tasks_config()).await.unwrap();
    drop(human);
    let checks = check_task_changes(&loaded.ants, &setup, wait).await;
    let answered = named(&checks, "ant dev-a task changes")[0];
    assert_eq!((answered.status, answered.detail.as_str()), (Status::Ok, "ants signer answers task changes"));
    signer.abort();
}
