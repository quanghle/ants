//! Tests of the doctor's task checks: whether `ants keeper` answers each ant's task changes, whether the
//! bus keeps the task log it writes, credentials lacking the board's rights told apart and named for renewal, and what
//! the boards hold that nothing moves: a team with no lead, a channel named that does not exist, tasks of ants no
//! daemon serves, stalled and overdue tasks;
//! and the trail rule switched off by the colony or an ant here, or skipped by an ant in most of its recent attempts at
//! tasks of untrusted origin; and a forge's announcement stale while tasks wait on the forge.

use ants_client::tasks::StoredTask;
use ants_daemon::tasks::leads::Clocks;
use ants_proto::{
    Assignee, Attempt, AttemptEnd, AttemptTrails, Board, ColonySettings, DueReason, Ending, NoTrail, Task, TaskDraft,
    TaskDue, TaskState, Team, TeamDirectory, TrailExemption, TrailRule,
};
use chrono::{DateTime, TimeDelta, Utc};

use super::super::tasks::{Look, check_task_changes, findings, forge_findings, forge_reads, trail_findings};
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
        channel: None,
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
        dispatch_rank: 0,
        focus_seq: 0,
    }
}

#[test]
fn sound_boards_are_ok_and_no_boards_too() {
    let directory = directory();
    let colony = [entry("dev-a", 60, 5, now())];
    let tasks = [task("sq-a", "dev-a", TaskState::Open)];
    let entries = [due("sq-a", "dev-a", 1)];
    let mut sq = board("sq", "squid");
    sq.channel = Some("ops".parse().unwrap());
    let boards = [sq];
    let channels = ["ops".parse().unwrap()];
    let look = Look {
        boards: &boards,
        tasks: &tasks,
        directory: &directory,
        entries: &entries,
        colony: Some(&colony),
        channels: Some(&channels),
    };
    let checks = findings(&look, &Clocks::default(), now());
    assert_eq!(checks.len(), 1, "{checks:?}");
    assert_eq!(checks[0].status, Status::Ok, "{}", checks[0]);
    assert!(checks[0].detail.starts_with("1 board, 1 open task:"), "{}", checks[0]);

    let look = Look { boards: &[], tasks: &[], directory: &directory, entries: &[], colony: None, channels: None };
    let checks = findings(&look, &Clocks::default(), now());
    assert_eq!((checks[0].status, checks[0].detail.as_str()), (Status::Ok, "no boards"));
}

#[test]
fn a_team_without_a_lead_a_missing_channel_unserved_assignees_stalled_and_overdue_tasks_warn() {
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
    let mut sq = board("sq", "squid");
    sq.channel = Some("gone".parse().unwrap());
    let boards = [sq, board("ot", "orphans")];
    let channels = ["ops".parse().unwrap()];
    let look = Look {
        boards: &boards,
        tasks: &tasks,
        directory: &directory,
        entries: &entries,
        colony: Some(&colony),
        channels: Some(&channels),
    };
    let checks = findings(&look, &Clocks::default(), now());
    let sq = named(&checks, "board sq");
    let details: Vec<&str> = sq.iter().map(|c| c.detail.as_str()).collect();
    assert_eq!(
        details,
        [
            "the board names #gone, which does not exist: the threads of its tasks start as their ants' own",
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

    // A live assignee with a silent prompt is named with its thread and how long.
    let mut quiet = entry("dev-b", 60, 5, now());
    let thread: ants_proto::ThreadId = "t-quiet".parse().unwrap();
    quiet.silent = Some(ants_proto::SilentPrompt { since: now() - TimeDelta::minutes(14), thread });
    let both = [colony[0].clone(), quiet.clone()];
    let checks = findings(&Look { colony: Some(&both), ..look }, &Clocks::default(), now());
    let sq = named(&checks, "board sq");
    assert_eq!(
        sq[1].detail,
        "1 open task (sq-b) assigned to dev-b, whose prompt on thread t-quiet has shown no progress for 14m"
    );
    assert_eq!(
        sq[1].fix,
        [
            "`ants queue dev-b` shows the prompt, `ants cancel dev-b t-quiet` cancels it, or `ants task assign ID WHO` to \
          another"
        ]
    );
    let mut stale = quiet.clone();
    stale.heartbeat_at = now() - TimeDelta::minutes(1);
    let mut healthy = entry("dev-b", 60, 5, now());
    healthy.silent = None;
    let mut offline = healthy.clone();
    offline.signed_out = Some(ants_proto::SignInNeeded { since: now(), sign_in: None });
    offline.silent = quiet.silent.clone();
    let mut dispatch_off = healthy.clone();
    dispatch_off.dispatch = Some(false);
    dispatch_off.silent = quiet.silent;
    for e in [stale, healthy, offline, dispatch_off] {
        let both = [colony[0].clone(), e];
        let checks = findings(&Look { colony: Some(&both), ..look }, &Clocks::default(), now());
        assert!(!checks.iter().any(|c| c.detail.contains("no progress")), "{checks:?}");
    }

    // Without the colony read, no ant is said unserved; without the channels read, no channel missing.
    let look = Look { colony: None, channels: None, ..look };
    let checks = findings(&look, &Clocks::default(), now());
    assert!(!checks.iter().any(|c| c.detail.contains("no daemon serves") || c.detail.contains("#gone")), "{checks:?}");
}

#[test]
fn silent_assignee_warnings_group_open_tasks_and_use_the_latest_live_entry() {
    let directory = directory();
    let boards = [board("sq", "squid")];
    let tasks = [
        task("sq-a", "dev-a", TaskState::Open),
        task("sq-b", "dev-a", TaskState::Open),
        task("sq-c", "dev-a", TaskState::Done),
        task("sq-d", "dev-b", TaskState::Open),
    ];
    let mut silent = entry("dev-a", 60, 5, now());
    silent.silent =
        Some(ants_proto::SilentPrompt { since: now() - TimeDelta::minutes(12), thread: "t-quiet".parse().unwrap() });
    let mut stale = silent.clone();
    stale.heartbeat_at = now() - TimeDelta::minutes(2);
    let mut healthy = entry("dev-a", 60, 5, now());
    healthy.heartbeat_at += TimeDelta::seconds(1);
    let colony = [entry("dev-b", 60, 5, now()), stale, silent.clone()];
    let look = Look {
        boards: &boards,
        tasks: &tasks,
        directory: &directory,
        entries: &[],
        colony: Some(&colony),
        channels: None,
    };
    let checks = findings(&look, &Clocks::default(), now());
    assert_eq!(checks.len(), 1, "{checks:?}");
    assert_eq!(checks[0].status, Status::Warn);
    assert!(checks[0].detail.contains("2 open tasks (sq-a, sq-b) assigned to dev-a"), "{}", checks[0]);
    assert!(checks[0].detail.contains("thread t-quiet has shown no progress for 12m"), "{}", checks[0]);
    assert!(checks[0].fix[0].contains("ants cancel dev-a t-quiet"), "{}", checks[0]);

    let colony = [entry("dev-b", 60, 5, now()), silent, healthy];
    let checks = findings(&Look { colony: Some(&colony), ..look }, &Clocks::default(), now());
    assert_eq!(checks.len(), 1, "{checks:?}");
    assert_eq!(checks[0].status, Status::Ok, "{}", checks[0]);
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
    assert_eq!(none.fix, ["ants-server serve with [server] colony, nats and creds (issue ants-server auth server)"]);

    // Credentials that may not ask the keeper as the ant are told apart, renewing them the fix.
    let mut lacking = loaded.ants[0].clone();
    lacking.creds = Some(server.creds_as(&"dev-z".parse().unwrap(), Role::Ant));
    let checks = check_task_changes(std::slice::from_ref(&lacking), &setup, wait).await;
    let old = named(&checks, "ant dev-a task changes")[0];
    assert_eq!(old.status, Status::Warn, "{old}");
    assert!(old.detail.contains("lack the task board's rights"), "{old}");
    assert!(old.detail.ends_with("renew the credentials"), "{old}");
    assert!(!old.fix.is_empty(), "{old}");

    // The keeper answers on the bus, telling a bus without the task log.
    let (client, keeper_js) = server.keeper().await;
    let keeping = ants_daemon::tasks::keeper::serve(client, keeper_js, None, None);
    let keeping = tokio::spawn(keeping);
    let checks = check_task_changes(&loaded.ants, &setup, wait).await;
    let unlogged = named(&checks, "ant dev-a task changes")[0];
    assert_eq!(unlogged.status, Status::Warn, "{unlogged}");
    assert!(unlogged.detail.contains("keeps no ants_tasks"), "{unlogged}");

    let (human, js) = server.connect_as(&"alice".parse().unwrap(), Role::Human).await;
    js.create_stream(ants_daemon::hub::tasks_config()).await.unwrap();
    drop(human);
    let checks = check_task_changes(&loaded.ants, &setup, wait).await;
    let answered = named(&checks, "ant dev-a task changes")[0];
    assert_eq!((answered.status, answered.detail.as_str()), (Status::Ok, "ants-server answers task changes"));
    keeping.abort();
}

/// Task `id` of untrusted origin, closed done by `ant`'s attempt `minutes` ago under `trails`, giving `skip` as its
/// reason for no trail.
fn closed(id: &str, ant: &str, minutes: i64, trails: AttemptTrails, skip: Option<&str>) -> StoredTask {
    let mut stored = task(id, ant, TaskState::Done);
    stored.task.untrusted = true;
    stored.task.attempt = Some(Attempt {
        fence: 2,
        ant: p(ant),
        thread: "019a7d2c-0000-7000-8000-000000000001".parse().unwrap(),
        machine: "m1".parse().unwrap(),
        started_at: now() - TimeDelta::minutes(minutes + 5),
        branch: None,
        ended: Some(Ending { end: AttemptEnd::Done, at: now() - TimeDelta::minutes(minutes) }),
        trails,
        trail_runs: Vec::new(),
        no_trail: skip.map(|reason| NoTrail { reason: reason.to_owned(), untrusted: true }),
    });
    stored
}

#[test]
fn the_trail_rule_holds_unless_the_colony_or_an_ant_here_says_optional() {
    let (dev_a, dev_b) = (p("dev-a"), p("dev-b"));
    let required = [(&dev_a, TrailRule::Required), (&dev_b, TrailRule::Required)];
    let checks = trail_findings(Ok(ColonySettings::default()), &required, Some(&[]));
    assert_eq!(checks.len(), 1, "{checks:?}");
    assert_eq!((checks[0].check.as_str(), checks[0].status), ("trail rule", Status::Ok), "{}", checks[0]);

    let optional =
        ColonySettings { trails: TrailRule::Optional, navigator: None, by: Some(p("alice")), updated_at: Some(now()) };
    let switches = [(&dev_a, TrailRule::Required), (&dev_b, TrailRule::Optional)];
    let checks = trail_findings(Ok(optional), &switches, None);
    let colony = named(&checks, "trail rule")[0];
    assert_eq!(colony.status, Status::Warn, "{colony}");
    assert!(colony.detail.starts_with("the colony's settings say trails optional (set by alice)"), "{colony}");
    assert!(colony.fix[0].starts_with("ants colony set --trails required"), "{colony}");
    let ant = named(&checks, "ant dev-b trails")[0];
    assert_eq!(ant.status, Status::Warn, "{ant}");
    assert!(ant.fix[0].starts_with("ants ant set dev-b trails=required"), "{ant}");
    assert!(named(&checks, "ant dev-a trails").is_empty());

    let unread = trail_findings(Err("no answer".to_owned()), &required, None);
    assert_eq!((unread.len(), unread[0].status), (1, Status::Skip), "{unread:?}");
}

#[test]
fn an_ant_skipping_the_trail_in_most_of_its_latest_attempts_closed_done_warns_with_three_reasons() {
    let req = AttemptTrails::Required;
    let mut tasks = vec![
        closed("sq-a", "dev-a", 1, req, Some("a hook's typo: none serves")),
        closed("sq-b", "dev-a", 2, req, Some("a hook's config change: none serves")),
        closed("sq-c", "dev-a", 3, req, None),
        closed("sq-d", "dev-a", 4, req, Some("a hook's task: no saved trail serves")),
        closed("sq-e", "dev-a", 5, req, Some("a hook's rename: none serves")),
        // Exempt attempts and attempts of others weigh nothing for dev-a.
        closed("sq-f", "dev-a", 6, AttemptTrails::Exempt { by: TrailExemption::Task }, None),
        closed("sq-g", "dev-b", 1, req, Some("small")),
        closed("sq-h", "dev-b", 2, req, None),
        closed("sq-i", "dev-b", 3, req, None),
        closed("sq-j", "dev-b", 4, req, None),
    ];
    let a = p("dev-a");
    let checks = trail_findings(Ok(ColonySettings::default()), &[(&a, TrailRule::Required)], Some(&tasks));
    assert_eq!(checks.len(), 1, "{checks:?}");
    let skips = named(&checks, "ant dev-a trail skips")[0];
    assert_eq!(skips.status, Status::Warn, "{skips}");
    assert_eq!(
        skips.detail,
        "dev-a gave no_trail in 4 of its latest 5 attempts at tasks of untrusted origin closed done under the trail \
         rule, as: \"a hook's typo: none serves\"; \"a hook's config change: none serves\"; \"a hook's task: no \
         saved trail serves\""
    );
    assert!(skips.fix[0].contains("ants trail save"), "{skips}");

    // Only the latest attempts count: twenty older ones using a trail leave dev-a's skips at most half.
    tasks.truncate(5);
    for n in 0..20 {
        tasks.push(closed(&format!("ot-{n}"), "dev-a", 10 + n, req, None));
    }
    tasks[2] = closed("sq-c", "dev-a", 100, req, None);
    let checks = trail_findings(Ok(ColonySettings::default()), &[], Some(&tasks));
    assert_eq!(checks[0].status, Status::Ok, "{checks:?}");

    // Skips of attempts at trusted tasks, which an earlier rule allowed, weigh nothing, nor do such attempts count
    // against the untrusted skips: dev-a skipping every attempt at an untrusted task warns beside fifteen at trusted
    // ones.
    let trusted = |n: i64, skip| {
        let mut stored = closed(&format!("tr-{n}"), "dev-a", n + 1, req, skip);
        stored.task.untrusted = false;
        stored
    };
    let old: Vec<_> = (0..5).map(|n| trusted(n, Some("a typo"))).collect();
    assert_eq!(trail_findings(Ok(ColonySettings::default()), &[], Some(&old))[0].status, Status::Ok);
    let mut mixed: Vec<_> = (0..15).map(|n| trusted(n, None)).collect();
    mixed.extend((0..5).map(|n| closed(&format!("ut-{n}"), "dev-a", 20 + n, req, Some("a hook's typo"))));
    let checks = trail_findings(Ok(ColonySettings::default()), &[], Some(&mixed));
    assert_eq!(named(&checks, "ant dev-a trail skips")[0].status, Status::Warn, "{checks:?}");
    assert!(named(&checks, "ant dev-a trail skips")[0].detail.contains("in 5 of its latest 5 attempts"), "{checks:?}");

    // Too few attempts tell nothing.
    let few = [closed("sq-a", "dev-a", 1, req, Some("a hook: x")), closed("sq-b", "dev-a", 2, req, Some("a hook: y"))];
    assert_eq!(trail_findings(Ok(ColonySettings::default()), &[], Some(&few))[0].status, Status::Ok);
}

fn announced(secs: u64) -> Result<Option<ants_daemon::tasks::keeper::Announcement>, String> {
    let age = std::time::Duration::from_secs(secs);
    Ok(Some(ants_daemon::tasks::keeper::Announcement {
        source: "s1".to_owned(),
        base_url: "https://hub.example".to_owned(),
        age,
    }))
}

#[test]
fn a_stale_forge_announcement_warns_while_tasks_wait_on_the_forge_and_a_fresh_one_is_ok() {
    let stale = forge_findings(&["sq-1", "sq-2"], announced(300));
    assert_eq!(stale.len(), 1, "{stale:#?}");
    assert_eq!(stale[0].check, "forge state");
    assert_eq!(stale[0].status, Status::Warn);
    assert!(stale[0].detail.contains("meta.s1 (https://hub.example) was stored 5m ago"), "{}", stale[0].detail);
    assert!(stale[0].detail.contains("check runs: 2 tasks (sq-1, sq-2)."), "{}", stale[0].detail);

    let fresh = forge_findings(&["sq-1"], announced(299));
    assert_eq!((fresh.len(), fresh[0].status), (1, Status::Ok), "{fresh:#?}");

    assert!(forge_findings(&["sq-1"], Ok(None)).is_empty());
    let unread = forge_findings(&["sq-1"], Err("no answer".to_owned()));
    assert_eq!((unread.len(), unread[0].status), (1, Status::Skip), "{unread:#?}");
}

/// The credentials the CLI's human runs `ants doctor` with list, as published subjects (which `may_publish` matches
/// exactly), what the read of the forge's announcement publishes to, else the check skips on every colony.
#[test]
fn a_humans_credentials_hold_every_right_the_forge_announcement_read_needs() {
    let human = ants_proto::Permissions::for_user(&p("alice"), ants_proto::Role::Human);
    for subject in forge_reads() {
        assert!(human.publish.contains(&subject), "a human may not publish to {subject}");
    }
}
