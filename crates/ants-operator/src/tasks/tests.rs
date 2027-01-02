//! Tests of tasks as humans run them: a board as `ants board show` prints it, paused or not, with its triage, who `WHO`
//! names, the tasks' lines and tables, a task's trail flag and its attempt's trail rule as shown and marked, the
//! channels of a task's threads and of a board, a board's blockers and a task's, who answered or supplied a fired
//! wait, the refusals said as what to do (here); and `ants task` and `ants board` driven end to end on a server that
//! enforces permissions (`commands`).

mod commands;

use ants_proto::{
    Assignee, Attempt, AttemptTrails, Board, Branch, ColonyEntry, DepKind, Dependency, DueReason, Humans, NotReady,
    Task, TaskDraft, TaskDue, TaskId, TaskKind, TaskOutcome, TaskRefusal, TaskSet, TaskState, Team, TeamDirectory,
    TrailExemption, UserId, Wait, WaitKind, WaitSpec,
};
use chrono::{DateTime, TimeDelta, Utc};

use ants_client::tasks::TrailMark;

use super::board::BoardView;
use super::*;

#[test]
fn review_rules_parse_and_render_named_alternates() {
    let design = parse_review("design=ant:impa,ant:zelda").unwrap();
    let code = parse_review("code=team:solid-squid").unwrap();
    assert_eq!(design.by, Assignee::Ant { ant: p("impa") });
    assert_eq!(design.alternate, Some(Assignee::Ant { ant: p("zelda") }));
    assert_eq!(code.alternate, None);
    assert_eq!(reviews_text(&[design, code]), "design by impa (alternate zelda), code by team solid-squid");
    for invalid in [
        "design=team:solid-squid,ant:zelda",
        "design=ant:impa,team:solid-squid",
        "design=ant:impa,ant:impa",
        "design=ant:impa,ant:zelda,ant:daruk",
    ] {
        assert!(parse_review(invalid).is_err(), "{invalid}");
    }
}

fn p(id: &str) -> UserId {
    id.parse().unwrap()
}

fn id(id: &str) -> TaskId {
    id.parse().unwrap()
}

fn now() -> DateTime<Utc> {
    "2026-12-01T12:00:00Z".parse().unwrap()
}

fn ago(minutes: i64) -> DateTime<Utc> {
    now() - TimeDelta::minutes(minutes)
}

/// squid (lead zelda): zelda, dev-a, dev-b, team web; web (lead dev-c): dev-c.
fn directory() -> TeamDirectory {
    let mut directory = TeamDirectory::default();
    let mut squid = Team::new(p("squid"), p("zelda"), p("alice"));
    squid.members.extend([p("dev-a"), p("dev-b")]);
    directory.create(squid, None).unwrap();
    directory.create(Team::new(p("web"), p("dev-c"), p("alice")), Some(&p("squid"))).unwrap();
    directory
}

fn board() -> Board {
    Board {
        prefix: "sq".parse().unwrap(),
        title: "Solid squid".to_owned(),
        description: None,
        team: p("squid"),
        owner: p("alice"),
        created_by: p("alice"),
        created_at: ago(600),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    }
}

/// A task `sq-<base>` at priority `priority`, created `age` minutes ago.
fn task(base: &str, title: &str, priority: u8, age: i64) -> Task {
    TaskDraft::new(title, priority).task(id(&format!("sq-{base}")), &p("alice"), ago(age)).unwrap()
}

/// `task` assigned to `ant`, with a live attempt of it started `minutes` ago.
fn started(mut task: Task, ant: &str, minutes: i64) -> Task {
    task.assignee = Some(Assignee::Ant { ant: p(ant) });
    task.state = TaskState::Active;
    task.attempt = Some(Attempt {
        fence: 7,
        ant: p(ant),
        thread: "t-1".parse().unwrap(),
        machine: "mac".parse().unwrap(),
        started_at: ago(minutes),
        branch: None,
        ended: None,
        trails: Default::default(),
        trail_runs: Vec::new(),
        no_trail: None,
    });
    task.attempts = 1;
    task
}

fn queued(task: &Task) -> TaskDue {
    let (reason, wait) = match task.live_attempt() {
        Some(attempt) => {
            let wait = task.wait.as_ref().filter(|w| w.fence == attempt.fence);
            let reason = match wait {
                Some(w) if w.is_armed() => DueReason::Parked,
                Some(_) => DueReason::WaitFired,
                None => DueReason::Running,
            };
            (
                reason,
                wait.map(|w| WaitSpec { review_target: None, kind: w.kind, on: w.on.clone(), deadline: w.deadline }),
            )
        }
        None => (DueReason::Ready, None),
    };
    TaskDue {
        task: task.id.clone(),
        holder: task.assignee.clone().unwrap(),
        reason,
        priority: task.priority,
        created_at: task.created_at,
        kind: task.kind,
        area: None,
        thread: None,
        since: now(),
        fence: task.live_attempt().map(|a| a.fence),
        wait,
        dispatch_rank: 0,
        focus_seq: 0,
    }
}

fn tasks() -> TaskSet {
    let active = started(task("a", "Port the button", 2, 300), "dev-a", 12);
    let mut waiting = started(task("b", "Port the field", 1, 300), "zelda", 90);
    waiting.state = TaskState::Waiting;
    waiting.wait = Some(Wait {
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: Vec::new(),
        review_target: None,
        kind: WaitKind::PullRequest,
        on: Some("https://forge/pr/7".to_owned()),
        deadline: now() + TimeDelta::hours(3),
        fence: 7,
        set_at: ago(60),
        revision: None,
        fired: None,
    });
    waiting.attempt.as_mut().unwrap().branch = Some(Branch { name: "fields/port".to_owned(), unpushed: true });
    let mut pool = task("c", "Style the menu", 1, 200);
    pool.area = Some("ui".to_owned());
    let mut teamed = task("i", "Write the docs", 3, 100);
    teamed.assignee = Some(Assignee::Team { team: p("web") });
    let mut assigned = task("d", "Fix the tab bar", 2, 100);
    assigned.assignee = Some(Assignee::Ant { ant: p("dev-b") });
    let mut stalled = task("e", "Review the split view", 2, 100);
    stalled.assignee = Some(Assignee::Ant { ant: p("dev-c") });
    stalled.state = TaskState::Stalled;
    stalled.reason = Some("no declaration\ntwice".to_owned());
    stalled.updated_at = ago(120);
    let mut blocked = task("f", "Ship it", 0, 50);
    blocked.deps.push(Dependency { kind: DepKind::Blocks, on: id("sq-a") });
    let mut closed = task("g", "Done long ago", 2, 900);
    closed.state = TaskState::Done;
    let outsider = started(task("h", "Help out", 2, 30), "ext", 5);
    let mut draft = TaskDraft::new("Red CI on main", 2);
    draft.untrusted = true;
    draft.area = Some("ui".to_owned());
    let untrusted = draft.task(id("sq-j"), &p("ci"), ago(40)).unwrap();
    let other_board = TaskDraft::new("Elsewhere", 0).task(id("ot-x"), &p("alice"), ago(10)).unwrap();
    TaskSet::new([active, waiting, pool, teamed, assigned, stalled, blocked, closed, outsider, untrusted, other_board])
}

#[test]
fn a_board_shows_each_member_on_what_then_the_unheld_ready_the_stalled_and_the_idle() {
    let view = BoardView::of(&board(), &tasks(), &directory(), now());
    assert_eq!(view.lead, Some(p("zelda")));
    let members: Vec<(&str, bool, usize)> =
        view.members.iter().map(|m| (m.ant.as_str(), m.on_team, m.in_hand.len())).collect();
    assert_eq!(
        members,
        [("zelda", true, 1), ("dev-a", true, 1), ("dev-b", true, 0), ("dev-c", true, 0), ("ext", false, 1)],
        "the ants under the team, depth first, then an ant elsewhere holding a task of the board"
    );
    assert_eq!(view.idle, [p("dev-b"), p("dev-c")]);
    let text = view.text(now());
    let expected = [
        "board sq: Solid squid",
        "  team squid (lead zelda); owner alice",
        "members:",
        "  zelda ★ lead: sq-b waiting for 1h on pull_request https://forge/pr/7 (deadline in 3h00m) [fields/port not \
         pushed] [trail gate]: Port the field",
        "  dev-a: sq-a active for 12m [trail gate]: Port the button",
        "  dev-b: idle; 1 ready assigned: sq-d",
        "  dev-c: idle",
        "  ext (not on team squid): sq-h active for 5m [trail gate]: Help out",
        "  [trail gate]: development waits for a linked trail run or a recorded skip reason.",
        "triage (of untrusted origin: the lead accepts or assigns each):",
        "  sq-j  P2  by ci 40m ago  Red CI on main",
        "unassigned ready:",
        "  sq-c  P1  ui            Style the menu",
        "  sq-i  P3  - (team web)  Write the docs",
        "stalled:",
        "  sq-e  P2  dev-c  for 2h: no declaration twice  Review the split view",
        "idle members: dev-b, dev-c",
    ];
    assert_eq!(text.lines().collect::<Vec<_>>(), expected, "{text}");
    let json = serde_json::to_value(&view).unwrap();
    assert_eq!(json["members"][0]["in_hand"][0]["wait"]["kind"], "pull_request");
    assert_eq!(json["unassigned"][0]["task"], "sq-c");
    assert_eq!(json["triage"][0]["task"], "sq-j", "in triage, not in the unassigned ready though of a pulled area");

    // Each line names its task first, for ants chat to select: a task in hand, an idle member's first ready one, a
    // row of the triage, of the unassigned ready or of the stalled.
    let named: Vec<String> = view.lines(now()).into_iter().flat_map(|(id, _)| id).map(|id| id.to_string()).collect();
    assert_eq!(named, ["sq-b", "sq-a", "sq-d", "sq-h", "sq-j", "sq-c", "sq-i", "sq-e"]);
    // sq-c, sq-i and dev-b's sq-d for the two idle members: the board does not run empty.
    assert_eq!((view.ready(), view.running_empty()), (3, false));
    let empty = BoardView::of(&board(), &TaskSet::default(), &directory(), now());
    assert_eq!((empty.ready(), empty.running_empty()), (0, true), "four idle members, no ready task");
}

#[test]
fn a_paused_board_says_by_whom_and_for_how_long() {
    let mut board = board();
    board.paused = Some(ants_proto::BoardPause { by: p("alice"), at: ago(30) });
    let text = BoardView::of(&board, &TaskSet::default(), &directory(), now()).text(now());
    let line = text.lines().nth(2).unwrap();
    assert_eq!(
        line,
        "  paused by alice for 30m: no new attempt starts, the live ones go on; `ants board resume sq` resumes it"
    );
}

#[test]
fn an_empty_board_of_a_team_with_no_ant_says_so() {
    let mut directory = TeamDirectory::default();
    directory.create(Team::unled(p("squid"), p("alice")), None).unwrap();
    let text = BoardView::of(&board(), &TaskSet::default(), &directory, now()).text(now());
    let expected = [
        "board sq: Solid squid",
        "  team squid (no lead); owner alice",
        "members:",
        "  none: team squid holds no ant",
        "triage: none",
        "unassigned ready: none",
        "stalled: none",
        "idle members: none",
    ];
    assert_eq!(text.lines().collect::<Vec<_>>(), expected, "{text}");
}

/// A wait cycle from sq-a to ot-b, sq's lead zelda, ot-b of untrusted origin, for 2h.
fn cycle() -> ants_client::blockers::Blocker {
    use ants_client::blockers::{Blocker, BlockerKind, Owner, TaskRef};
    let task = |id: &str, title: Option<&str>| TaskRef {
        task: id.parse().unwrap(),
        board: id.split('-').next().unwrap().parse().unwrap(),
        state: TaskState::Waiting,
        title: title.map(str::to_owned),
        untrusted: title.is_none(),
    };
    Blocker {
        kind: BlockerKind::WaitCycle,
        incident_id: "wait_cycle:ot-b->sq-a->ot-b".into(),
        episode_id: Some("0123456789abcdef".into()),
        task: task("ot-b", None),
        related_tasks: vec![task("sq-a", Some("Port the button"))],
        owner: Owner {
            board: "ot".parse().unwrap(),
            team: p("loose"),
            board_owner: p("alice"),
            assignee: None,
            lead: None,
        },
        cause_code: "circular_wait_leadless".into(),
        cause: "circular wait over 2 tasks: ot-b -> sq-a -> ot-b; no lead on board ot".into(),
        since: Some(ago(120)),
        elapsed_secs: Some(7200),
        pull_request: None,
        head: None,
        next_safe_action: "`ants task remove-dependency ot-b sq-a` breaks it; keep required reviews".into(),
    }
}

#[test]
fn a_board_and_a_task_list_their_blockers_each_with_its_owner_elapsed_time_cause_and_next_action() {
    let found = ants_client::blockers::Blockers { blockers: vec![cycle()], ..Default::default() };
    let view = BoardView::of(&board(), &TaskSet::default(), &directory(), now()).with_blockers(&found);
    let lines = view.lines(now());
    let tail: Vec<_> =
        lines.iter().rev().take(3).rev().map(|(id, line)| (id.as_ref().map(TaskId::as_str), line.as_str())).collect();
    assert_eq!(
        tail,
        [
            (None, "blockers:"),
            (
                Some("ot-b"),
                "  [wait cycle] ot-b (board ot, team loose, no lead) for 2h: circular wait over 2 tasks: ot-b -> sq-a -> \
                 ot-b; no lead on board ot"
            ),
            (Some("ot-b"), "    next: `ants task remove-dependency ot-b sq-a` breaks it; keep required reviews"),
        ]
    );
    let json = serde_json::to_value(&view).unwrap();
    assert_eq!(
        json["blockers"][0]["task"],
        serde_json::json!({ "task": "ot-b", "board": "ot", "state": "waiting", "untrusted": true })
    );
    assert_eq!(json["blockers"][0]["related_tasks"][0]["title"], "Port the button", "a task of the board");
    assert_eq!(json["unknown_detectors"], serde_json::json!([]));

    let mut later = view.clone();
    later.blockers[0].elapsed_secs = Some(7260);
    assert!(view.same(&later) && view != later, "--follow prints again only on a change other than the time");

    let unknown = ants_client::blockers::UnknownDetector {
        kind: ants_client::blockers::BlockerKind::UnservedWorker,
        reason: ants_client::blockers::UnknownReason::SourceReadFailed,
        board: None,
        detail: "the colony's entries could not be read".into(),
    };
    let blocker = cycle();
    assert_eq!(
        blocker_lines(&[&blocker], std::slice::from_ref(&unknown))[3],
        "  [unserved worker] unknown: the colony's entries could not be read"
    );
    assert_eq!(blocker_lines(&[], &[]), ["blockers: none"]);
}

#[test]
fn a_name_is_a_team_a_human_or_an_ant_unless_its_kind_is_given() {
    let humans = Humans::of([p("alice")]);
    let resolve = |s: &str| s.parse::<Who>().unwrap().resolve(&directory(), &humans);
    assert_eq!(resolve("@web"), Assignee::Team { team: p("web") });
    assert_eq!(resolve("alice"), Assignee::Human { human: p("alice") });
    assert_eq!(resolve("dev-a"), Assignee::Ant { ant: p("dev-a") });
    assert_eq!(resolve("ant:web"), Assignee::Ant { ant: p("web") });
    assert_eq!(resolve("human:bob"), Assignee::Human { human: p("bob") });
    assert!("crew:web".parse::<Who>().unwrap_err().contains("ant:, team: or human:"));
    assert_eq!(parse_kind("review"), Ok(TaskKind::Review));
    assert!(parse_kind("chore").is_err());
    assert_eq!(parse_state("stalled"), Ok(TaskState::Stalled));
    assert!(parse_time("2h").unwrap() > Utc::now() + TimeDelta::minutes(119));
    let christmas: DateTime<Utc> = "2026-12-24T08:00:00Z".parse().unwrap();
    assert_eq!(parse_time("2026-12-24T08:00:00Z"), Ok(christmas));
    assert!(parse_time("tomorrow").is_err());
}

#[test]
fn tasks_print_with_their_state_as_a_reader_sees_it_and_why_they_are_not_ready() {
    let set = tasks();
    let get = |s: &str| set.get(&id(s)).unwrap();
    let (ready, blocked, stalled) = (get("sq-c"), get("sq-f"), get("sq-e"));
    let states = [ready, blocked, stalled].map(|t| status(&set, t, now()));
    assert_eq!(states, ["ready", "blocked", "stalled"]);
    let table = table(&set, [ready, blocked], &[], now());
    assert_eq!(
        table.lines().collect::<Vec<_>>(),
        [
            "ID    P  STATE    ASSIGNEE  AREA  TITLE",
            "sq-c  1  ready    -         ui    Style the menu",
            "sq-f  0  blocked  -         -     Ship it"
        ]
    );
    assert_eq!(line(stalled), "sq-e [stalled] P2 dev-c: Review the split view");
    assert_eq!(why_lines(&set, ready, now()), ["sq-c is ready"]);
    assert_eq!(why_lines(&set, blocked, now()), ["sq-f is not ready:", "  sq-a blocks it (active)"]);
    let shown = show_lines(&set, blocked, 12, &[], None, now());
    assert_eq!(shown[..3], ["task sq-f: Ship it", "  state: blocked (record 12)", "  priority: 0"]);
    assert!(shown.contains(&"  blocked by: sq-a (active)".to_owned()), "{shown:?}");
    assert_eq!(shown.last().unwrap(), "  sq-a blocks it (active)");
    let blocking = show_lines(&set, get("sq-a"), 12, &[], None, now());
    assert!(blocking.contains(&"  blocks: sq-f (open)".to_owned()), "{blocking:?}");
    let waiting = show_lines(&set, get("sq-b"), 3, &[], None, now());
    assert!(waiting.iter().any(|l| l.starts_with("  wait: pull_request https://forge/pr/7, for 1h")), "{waiting:?}");
    assert!(waiting.iter().any(|l| l.contains("branch fields/port (commits not pushed)")), "{waiting:?}");
}

#[test]
fn every_refusal_and_a_silent_keeper_say_what_to_do() {
    let task = id("sq-a");
    let refusals = [
        TaskRefusal::NoSuchTask { task: task.clone() },
        TaskRefusal::NoSuchBoard { board: "sq".parse().unwrap() },
        TaskRefusal::TaskExists { task: task.clone() },
        TaskRefusal::NotAllowed { by: p("dev-a"), what: "assign sq-a".to_owned() },
        TaskRefusal::WrongState { task: task.clone(), state: TaskState::Done, why: "closed".to_owned() },
        TaskRefusal::Cycle { path: vec![task.clone(), id("sq-b"), task.clone()] },
        TaskRefusal::LiveAttempt { task: task.clone(), fence: 3 },
        TaskRefusal::NoLiveAttempt { task: task.clone() },
        TaskRefusal::Stale { task: task.clone(), fence: 3, live: None },
        TaskRefusal::NotReady { task: task.clone(), reasons: vec![NotReady::State { state: TaskState::Active }] },
        TaskRefusal::NoLog,
        TaskRefusal::Unreadable { key: "sq.a".to_owned(), why: "eof".to_owned() },
        TaskRefusal::Unreadable { key: ants_proto::TEAM_DIRECTORY_KEY.to_owned(), why: "a cycle".to_owned() },
        TaskRefusal::Busy { task: task.clone() },
        TaskRefusal::Expired,
        TaskRefusal::Invalid { why: "no ant dev-z on the bus".to_owned() },
    ];
    let fixes = ["`ants ", "`ants-server ", "ask again", "try again", "leave out", "a human, or the lead"];
    for refused in &refusals {
        let said = refusal(refused);
        assert!(fixes.iter().any(|c| said.contains(c)), "{refused:?} says what to do: {said}");
    }
    assert!(refusal(&refusals[12]).contains("`ants team repair`"));
    let refused = |answer| outcome(answer).unwrap_err().to_string();
    assert!(refused(None).contains("`ants doctor`"));
    assert!(refused(Some(TaskOutcome::Changed { task: task.clone() })).contains("`ants task show sq-a`"));
    assert!(refused(Some(TaskOutcome::Refused { refusal: TaskRefusal::NoLog })).contains("`ants-server init`"));
    assert_eq!(outcome(Some(TaskOutcome::Applied { task: task.clone(), last: 4 })).unwrap(), (task, 4));
}

#[test]
fn a_task_shows_its_no_trail_flag_and_its_attempt_s_trail_rule_and_the_board_marks_them() {
    let mut flagged = started(task("a", "Fix a typo", 2, 30), "dev-a", 5);
    flagged.no_trail = true;
    flagged.attempt.as_mut().unwrap().trails = AttemptTrails::Exempt { by: TrailExemption::Task };
    let mut optional = started(task("b", "Port the field", 2, 30), "dev-b", 5);
    optional.attempt.as_mut().unwrap().trails = AttemptTrails::Exempt { by: TrailExemption::Colony };
    let mut skipped = task("c", "Rename a module", 2, 30);
    skipped.attempt = started(task("c", "x", 2, 30), "dev-c", 9).attempt;
    let attempt = skipped.attempt.as_mut().unwrap();
    attempt.ended = Some(ants_proto::Ending { end: ants_proto::AttemptEnd::Done, at: ago(2) });
    attempt.no_trail = Some(ants_proto::NoTrail { reason: "one-off\nrename".to_owned(), untrusted: true });
    let set = TaskSet::new([flagged.clone(), optional.clone(), skipped.clone()]);

    let shown = show_lines(&set, &flagged, 4, &[], None, now());
    assert!(shown.contains(&"  no_trail: new attempts are exempt from using a trail".to_owned()), "{shown:?}");
    assert!(shown.contains(&"  trail: trail optional (exempt by the task); no trail run yet".to_owned()), "{shown:?}");
    let shown = show_lines(&set, &skipped, 4, &[], None, now());
    assert!(
        shown.contains(&"  trail: trail required; no trail (untrusted task): one-off rename".to_owned()),
        "{shown:?}"
    );
    assert!(!shown.iter().any(|l| l.starts_with("  no_trail:")), "{shown:?}");

    let text = BoardView::of(&board(), &set, &directory(), now()).text(now());
    assert!(text.contains("  dev-a: sq-a active for 5m [no trail]: Fix a typo"), "{text}");
    assert!(text.contains("  dev-b: sq-b active for 5m [trail optional]: Port the field"), "{text}");
    let view = BoardView::of(&board(), &set, &directory(), now());
    let json = serde_json::to_value(&view).unwrap();
    let marks: Vec<_> = view.members.iter().flat_map(|m| &m.in_hand).map(|h| (h.task.as_str(), h.trail)).collect();
    assert!(marks.contains(&("sq-a", Some(TrailMark::NoTrail))), "{marks:?}: {json}");
    assert!(marks.contains(&("sq-b", Some(TrailMark::Optional))), "{marks:?}");

    let mut blocked = started(task("d", "Read the fixture", 2, 30), "dev-a", 5);
    blocked.no_trail = true;
    let set = TaskSet::new([blocked.clone()]);
    let text = BoardView::of(&board(), &set, &directory(), now()).text(now());
    assert!(text.contains("sq-d active for 5m [trail gate]"), "{text}");
    assert!(
        text.contains("[trail gate]: development waits for a linked trail run or a recorded skip reason"),
        "{text}"
    );
    for lines in [show_lines(&set, &blocked, 7, &[], None, now()), why_lines(&set, &blocked, now())] {
        assert!(lines.iter().any(|line| line.contains("requires a trail before development")), "{lines:?}");
    }

    // A task whose last attempt skipped the trail, open again and unheld, is marked in the ready rows.
    skipped.state = TaskState::Open;
    let text = BoardView::of(&board(), &TaskSet::new([skipped]), &directory(), now()).text(now());
    assert!(text.contains("Rename a module [trail skipped]"), "{text}");
}

#[test]
fn a_task_shows_the_channel_of_each_thread_and_a_board_the_one_its_tasks_start_in() {
    let mut task = started(task("a", "Port the button", 2, 30), "dev-a", 5);
    let ops: ants_proto::ChannelId = "ops".parse().unwrap();
    task.threads = vec![
        ants_proto::TaskThread {
            assignee: Assignee::Ant { ant: p("dev-b") },
            thread: "t-0".parse().unwrap(),
            channel: None,
        },
        ants_proto::TaskThread {
            assignee: Assignee::Ant { ant: p("dev-a") },
            thread: "t-1".parse().unwrap(),
            channel: Some(ops.clone()),
        },
    ];
    let set = TaskSet::new([task.clone()]);
    let shown = show_lines(&set, &task, 4, &[], None, now());
    assert!(shown.iter().any(|l| l.starts_with("  attempt: 7 by dev-a on t-1 in #ops from mac")), "{shown:?}");
    assert!(shown.contains(&"  thread: t-0 for dev-b (the ant's own)".to_owned()), "{shown:?}");
    assert!(shown.contains(&"  thread: t-1 for dev-a in #ops".to_owned()), "{shown:?}");

    let mut board = board();
    board.channel = Some(ops);
    let text = BoardView::of(&board, &set, &directory(), now()).text(now());
    assert!(text.contains("  team squid (lead zelda); owner alice; tasks' threads start in #ops\n"), "{text}");
}

#[test]
fn a_task_shows_the_questions_to_a_human_open_on_its_threads_whatever_it_waits_on() {
    use ants_client::questions::Open;

    let mut waiting = started(task("a", "Port the button", 2, 30), "dev-a", 5);
    waiting.state = TaskState::Waiting;
    waiting.wait = Some(Wait {
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: Vec::new(),
        review_target: None,
        kind: WaitKind::PullRequest,
        on: Some("https://forge/pr/7".to_owned()),
        deadline: now() + TimeDelta::hours(3),
        fence: 7,
        set_at: ago(2),
        revision: None,
        fired: None,
    });
    let quiet = {
        let mut quiet = started(task("b", "Port the field", 2, 30), "dev-b", 5);
        quiet.attempt.as_mut().unwrap().thread = "t-2".parse().unwrap();
        quiet
    };
    let question = ants_proto::Question::new("Which port?", &["80".to_owned(), "443".to_owned()], true).unwrap();
    let open = Open {
        id: ants_proto::Uuid::from_u128(7),
        seq: 4,
        at: ago(20),
        thread: "t-1".parse().unwrap(),
        from: p("dev-a"),
        to: p("alice"),
        questions: ants_proto::Questions { questions: vec![question] },
    };
    let set = TaskSet::new([waiting.clone(), quiet.clone()]);

    let shown = show_lines(&set, &waiting, 3, std::slice::from_ref(&open), None, now());
    let asks = format!(
        "  asks: dev-a asked alice 20m ago, open: message {} on t-1: Which port?",
        ants_proto::Uuid::from_u128(7)
    );
    assert!(shown.contains(&asks), "{shown:?}");
    assert!(shown.iter().any(|l| l.starts_with("  wait: pull_request")), "{shown:?}");
    let others = show_lines(&set, &quiet, 3, std::slice::from_ref(&open), None, now());
    assert!(!others.iter().any(|l| l.contains("asks")), "{others:?}");
}

#[test]
fn a_board_marks_the_task_in_hand_with_a_question_to_a_human_open_on_its_threads_whatever_it_waits_on() {
    use ants_client::questions::Open;

    let mut waiting = started(task("a", "Port the button", 2, 30), "dev-a", 5);
    waiting.state = TaskState::Waiting;
    waiting.wait = Some(Wait {
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: Vec::new(),
        review_target: None,
        kind: WaitKind::PullRequest,
        on: Some("https://forge/pr/7".to_owned()),
        deadline: now() + TimeDelta::hours(3),
        fence: 7,
        set_at: ago(2),
        revision: None,
        fired: None,
    });
    let quiet = {
        let mut quiet = started(task("b", "Port the field", 2, 30), "dev-b", 5);
        quiet.attempt.as_mut().unwrap().thread = "t-2".parse().unwrap();
        quiet
    };
    let question = ants_proto::Question::new("Which port?", &["80".to_owned(), "443".to_owned()], true).unwrap();
    let open = Open {
        id: ants_proto::Uuid::from_u128(7),
        seq: 4,
        at: ago(20),
        thread: "t-1".parse().unwrap(),
        from: p("dev-a"),
        to: p("alice"),
        questions: ants_proto::Questions { questions: vec![question] },
    };
    let set = TaskSet::new([waiting, quiet]);

    let view = BoardView::of(&board(), &set, &directory(), now()).with_questions(&set, std::slice::from_ref(&open));
    let text = view.text(now());
    let marked = format!("[asks a human, unanswered: message {}]", open.id);
    let lines: Vec<&str> = text.lines().filter(|l| l.contains(&marked)).collect();
    assert_eq!(lines.len(), 1, "{text}");
    assert!(lines[0].contains("sq-a waiting"), "{text}");
    assert!(serde_json::to_string(&view).unwrap().contains(&format!(r#""asking":["{}"]"#, open.id)));
    assert!(!BoardView::of(&board(), &set, &directory(), now()).text(now()).contains("asks a human"));
}

#[test]
fn a_board_shows_a_member_held_against_its_max_held_and_whether_it_is_at_the_cap() {
    let mut review = started(task("r", "Review the port", 2, 60), "dev-a", 5);
    review.kind = TaskKind::Review;
    let set = TaskSet::new([started(task("a", "Port the button", 2, 60), "dev-a", 5), review]);
    let view = BoardView::of(&board(), &set, &directory(), now());
    assert!(view.members.iter().all(|m| m.max_held.is_none()), "no entry names a cap");
    assert!(!view.text(now()).contains("held "), "no cap, nothing to show");

    let capped = |max| ColonyEntry {
        max_held: Some(max),
        heartbeat_at: now(),
        ..ants_test_support::colony_entry("dev-a", "mac")
    };
    let text = view.clone().with_caps(&[capped(2)], now()).text(now());
    assert!(text.contains("  dev-a (held 1/2): sq-a active"), "a review in hand is not held: {text}");
    let at_cap = view.clone().with_caps(&[capped(1)], now());
    assert!(at_cap.text(now()).contains("dev-a (held 1/1, at its cap): sq-a active"), "{}", at_cap.text(now()));
    let dev_a = at_cap.members.iter().find(|m| m.ant == p("dev-a")).unwrap();
    assert!(dev_a.at_cap());
    assert_eq!(serde_json::to_value(dev_a).unwrap()["max_held"], 1);

    let stale = ColonyEntry { heartbeat_at: ago(60), ..capped(1) };
    assert!(
        view.clone().with_caps(std::slice::from_ref(&stale), now()).members.iter().all(|m| m.max_held.is_none()),
        "a dead entry"
    );
    let newest = ColonyEntry { max_held: Some(5), heartbeat_at: now(), ..stale };
    let older = ColonyEntry { heartbeat_at: now() - TimeDelta::seconds(5), ..capped(1) };
    let view_of = view.with_caps(&[older, newest], now());
    assert_eq!(
        view_of.members.iter().find(|m| m.ant == p("dev-a")).unwrap().max_held,
        Some(5),
        "the newest live entry"
    );
}

#[test]
fn a_member_counts_its_held_tasks_over_all_boards_and_at_its_cap_is_not_idle() {
    let elsewhere = started(TaskDraft::new("Elsewhere", 2).task(id("ot-x"), &p("alice"), ago(30)).unwrap(), "dev-b", 5);
    let set = TaskSet::new([elsewhere]);
    let view = BoardView::of(&board(), &set, &directory(), now());
    let dev_b = |view: &BoardView| view.members.iter().find(|m| m.ant == p("dev-b")).unwrap().clone();
    assert_eq!((dev_b(&view).held, dev_b(&view).in_hand.len()), (1, 0), "a task of another board is held");
    assert!(view.idle.contains(&p("dev-b")));
    let entry =
        ColonyEntry { max_held: Some(1), heartbeat_at: now(), ..ants_test_support::colony_entry("dev-b", "mac") };
    let capped = view.with_caps(&[entry], now());
    assert!(dev_b(&capped).at_cap());
    assert!(!capped.idle.contains(&p("dev-b")), "an ant at its cap starts nothing: not idle");
    assert!(capped.idle.contains(&p("dev-a")));
}

#[test]
fn a_board_does_not_call_an_ant_at_its_cap_when_its_parked_task_waits_on_its_ready_task() {
    let mut waiting = started(task("a", "Waiting", 2, 60), "dev-a", 5);
    let mut other = started(task("b", "Other", 2, 60), "dev-a", 5);
    let mut target = task("c", "Target", 2, 60);
    target.assignee = Some(Assignee::Ant { ant: p("dev-a") });
    for task in [&mut waiting, &mut other] {
        task.state = TaskState::Waiting;
        task.wait = Some(Wait {
            standing: Vec::new(),
            gaps: Vec::new(),
            told_blockers: Vec::new(),
            review_target: None,
            kind: WaitKind::Time,
            on: None,
            deadline: now() + TimeDelta::hours(3),
            fence: 7,
            set_at: ago(2),
            revision: None,
            fired: None,
        });
    }
    waiting.wait.as_mut().unwrap().kind = WaitKind::Task;
    waiting.wait.as_mut().unwrap().on = Some(target.id.to_string());
    let entry =
        ColonyEntry { max_held: Some(2), heartbeat_at: now(), ..ants_test_support::colony_entry("dev-a", "mac") };
    let member = |view: &BoardView| view.members.iter().find(|m| m.ant == p("dev-a")).unwrap().clone();
    let set = TaskSet::new([waiting.clone(), other.clone(), target.clone()]);
    let view = BoardView::of(&board(), &set, &directory(), now()).with_caps(std::slice::from_ref(&entry), now());
    assert_eq!(member(&view).held, 2, "both parked tasks still count");
    assert!(!member(&view).at_cap());
    assert!(!view.text(now()).contains("at its cap"), "{}", view.text(now()));
    assert!(view.text(now()).contains("held 2/2"), "{}", view.text(now()));

    let mut elsewhere = target.clone();
    elsewhere.id = id("ot-target");
    let mut wait_elsewhere = waiting.clone();
    wait_elsewhere.wait.as_mut().unwrap().on = Some(elsewhere.id.to_string());
    let set = TaskSet::new([wait_elsewhere.clone(), other.clone(), elsewhere.clone()]);
    let view = BoardView::of(&board(), &set, &directory(), now()).with_caps(std::slice::from_ref(&entry), now());
    assert!(member(&view).at_cap(), "another board's readiness is unknown without its queue entry");
    let queue = [queued(&wait_elsewhere), queued(&other), queued(&elsewhere)];
    let view = view.with_queue(&queue);
    assert!(!member(&view).at_cap(), "a queue entry says a task on another board is due");
    assert_eq!(member(&view).ready, Vec::<TaskId>::new(), "only the board's ready tasks are listed");
    let held = [queued(&wait_elsewhere), queued(&other)];
    let view = view.with_queue(&held);
    assert!(member(&view).at_cap(), "a target held by focus or a paused board has no ready queue entry");
    assert!(view.text(now()).contains("at its cap"), "{}", view.text(now()));

    elsewhere.assignee = Some(Assignee::Ant { ant: p("dev-b") });
    let set = TaskSet::new([wait_elsewhere.clone(), other.clone(), elsewhere]);
    let view = BoardView::of(&board(), &set, &directory(), now()).with_caps(std::slice::from_ref(&entry), now());
    assert!(member(&view).at_cap(), "a task assigned to another ant is no exception");

    let mut wrong_kind = waiting.clone();
    wrong_kind.wait.as_mut().unwrap().kind = WaitKind::CiRun;
    let set = TaskSet::new([wrong_kind, other.clone(), target.clone()]);
    let view = BoardView::of(&board(), &set, &directory(), now()).with_caps(std::slice::from_ref(&entry), now());
    assert!(member(&view).at_cap(), "another wait kind does not pass the cap");

    waiting.wait.as_mut().unwrap().fired = Some(ants_proto::WaitFiring {
        outcome: ants_proto::WaitOutcome::Deadline,
        at: now(),
        supplier: None,
        output: None,
    });
    let set = TaskSet::new([waiting, other, target]);
    let view = BoardView::of(&board(), &set, &directory(), now()).with_caps(std::slice::from_ref(&entry), now());
    assert!(member(&view).at_cap(), "a fired wait does not pass the cap");
}

#[test]
fn a_board_paused_or_a_target_board_focus_hold_keeps_the_cap_in_the_board_view() {
    let mut waiting = started(task("a", "Waiting", 2, 60), "dev-a", 5);
    waiting.state = TaskState::Waiting;
    waiting.wait = Some(Wait {
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: Vec::new(),
        review_target: None,
        kind: WaitKind::Task,
        on: Some("sq-c".to_owned()),
        deadline: now() + TimeDelta::hours(3),
        fence: 7,
        set_at: ago(2),
        revision: None,
        fired: None,
    });
    let other = started(task("b", "Other", 2, 60), "dev-a", 5);
    let mut target = task("c", "Target", 2, 60);
    target.assignee = Some(Assignee::Ant { ant: p("dev-a") });
    let entry =
        ColonyEntry { max_held: Some(2), heartbeat_at: now(), ..ants_test_support::colony_entry("dev-a", "mac") };
    let member = |view: &BoardView| view.members.iter().find(|m| m.ant == p("dev-a")).unwrap().clone();
    let set = TaskSet::new([waiting.clone(), other.clone(), target.clone()]);
    let queue = [queued(&waiting), queued(&other), queued(&target)];
    let mut paused_board = board();
    paused_board.paused = Some(ants_proto::BoardPause { by: p("alice"), at: now() });
    let view = BoardView::of(&paused_board, &set, &directory(), now())
        .with_queue(&queue)
        .with_caps(std::slice::from_ref(&entry), now());
    assert!(member(&view).at_cap(), "even a stale queue entry cannot bypass this board's pause");
    assert!(view.text(now()).contains("held 2/2, at its cap"), "{}", view.text(now()));

    target.id = id("ot-target");
    waiting.wait.as_mut().unwrap().on = Some(target.id.to_string());
    let set = TaskSet::new([waiting.clone(), other.clone(), target.clone()]);
    let view = BoardView::of(&board(), &set, &directory(), now()).with_caps(std::slice::from_ref(&entry), now());
    assert!(member(&view).at_cap(), "without a queue entry the other board's raw readiness cannot lift the cap");
    let held = [queued(&waiting), queued(&other)];
    let view = view.with_queue(&held);
    assert!(member(&view).at_cap(), "a target held by the other board's focus or freeze is absent from the queue");
    let due = [queued(&waiting), queued(&other), queued(&target)];
    let view = view.with_queue(&due);
    assert!(!member(&view).at_cap(), "when that hold lifts the target's queue entry lifts the cap");
}

#[test]
fn a_fired_wait_shows_who_answered_for_whom_and_who_supplied_input() {
    let fired = |kind, outcome, supplier: Option<&str>| {
        let mut task = started(task("a", "Port the button", 2, 30), "dev-a", 5);
        task.wait = Some(Wait {
            standing: Vec::new(),
            gaps: Vec::new(),
            told_blockers: Vec::new(),
            review_target: None,
            kind,
            on: Some("bob".to_owned()),
            deadline: now() + TimeDelta::hours(3),
            fence: 7,
            set_at: ago(4),
            revision: None,
            fired: Some(ants_proto::WaitFiring { outcome, at: ago(2), supplier: supplier.map(p), output: None }),
        });
        let set = TaskSet::new([task.clone()]);
        let lines = show_lines(&set, &task, 3, &[], None, now());
        lines.into_iter().find(|l| l.starts_with("  wait: ")).unwrap()
    };
    use ants_proto::WaitOutcome::{Answered, Supplied};
    assert_eq!(
        fired(WaitKind::Person, Answered, Some("alice")),
        "  wait: person bob, answered for bob by alice 2m ago"
    );
    assert_eq!(fired(WaitKind::Person, Answered, None), "  wait: person bob, fired (Answered) 2m ago");
    let supplied = fired(WaitKind::Input, Supplied, Some("alice"));
    assert!(supplied.contains("supplied by alice") && supplied.contains("the board's owner"), "{supplied}");
}
