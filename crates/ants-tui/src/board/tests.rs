//! Tests of the task boards in `ants chat`: the nav's boards under Work with their open tasks, pause, stalled and
//! triage; a board's view with its task lines selected and its keys (Enter shows the task, `a`, `c` and `p` write the
//! slash command in the bar; `r` and `i` answer a person or input wait on the human, or on anyone for the board's
//! owner); home's line of the tasks assigned to the human and what is wrong on the boards it owns;
//! `/task` and `/board` read as `ants task` and `ants board` read their words, a follow refused; `/colony` showing or
//! setting the colony's settings; a task's trail flag marked on its line; and a bus without boards showing none.

use ants_proto::{Assignee, Board, BoardPause, Task, TaskDraft, TaskSet, TaskState, Team, TeamDirectory, ThreadId};

use super::*;
use crate::cmd::board::BoardCommand;
use crate::cmd::colony::ColonyCommand;
use crate::model::{Action, Focus, Page as View};
use crate::nav;
use crate::reads::Read;
use crate::test_support::live::{at, user};
use crate::test_support::render::rendered;
use crate::test_support::{keys, model};

/// squid, lead zelda, owner alice: zelda, dev-a, dev-b.
fn directory() -> TeamDirectory {
    let mut directory = TeamDirectory::default();
    let mut squid = Team::new(user("squid"), user("zelda"), user("alice"));
    squid.members.extend([user("dev-a"), user("dev-b")]);
    directory.create(squid, None).unwrap();
    directory
}

fn task(id: &str, title: &str) -> Task {
    TaskDraft::new(title, 2).task(id.parse().unwrap(), &user("alice"), at(-600)).unwrap()
}

fn snapshot(boards: Vec<Board>, set: TaskSet, queue: Vec<ants_proto::TaskDue>) -> Boards {
    Boards { boards, set, queue, ..Boards::default() }
}

/// Board sq of team squid, which alice owns: sq-a ready in the pool, sq-b stalled on dev-b, sq-c assigned to alice,
/// sq-t of untrusted origin in the triage, sq-z done.
fn boards(paused: bool) -> Boards {
    let board = Board {
        prefix: "sq".parse().unwrap(),
        title: "Solid squid".to_owned(),
        description: None,
        team: user("squid"),
        owner: user("alice"),
        created_by: user("alice"),
        created_at: at(-3600),
        paused: paused.then(|| BoardPause { by: user("alice"), at: at(-60) }),
        reviews: Vec::new(),
        channel: None,
    };
    let mut pool = task("sq-a", "Port the button");
    pool.no_trail = true;
    let mut stalled = task("sq-b", "Port the field");
    stalled.assignee = Some(Assignee::Ant { ant: user("dev-b") });
    stalled.state = TaskState::Stalled;
    stalled.reason = Some("no attempt in 2h".to_owned());
    let mut mine = task("sq-c", "Review the menu");
    mine.assignee = Some(Assignee::Human { human: user("alice") });
    let mut draft = TaskDraft::new("Red CI on main", 2);
    draft.untrusted = true;
    let triage = draft.task("sq-t".parse().unwrap(), &user("ci"), at(-300)).unwrap();
    let mut done = task("sq-z", "Done long ago");
    done.state = TaskState::Done;
    snapshot(vec![board], TaskSet::new([pool, stalled, mine, triage, done]), Vec::new())
}

/// Alice's model with the teams and the boards read, showing board sq.
fn showing(paused: bool) -> Model {
    let mut m = model();
    m.read(Read::Teams(Ok(Some(directory()))), at(0));
    m.read(Read::Boards(boards(paused)), at(0));
    m.select(nav::Item::Board("sq".parse().unwrap()));
    m.focus = Focus::View;
    m
}

fn screen(m: &Model) -> String {
    let View::Board(page) = m.page() else { panic!("not a board: {}", m.page().name()) };
    rendered(110, 24, |f| page.draw(f, f.area(), m, at(1), true))
}

fn nav_rows(m: &Model) -> Vec<String> {
    let shown = rendered(60, 30, |f| nav::draw(f, f.area(), &m.data, &m.ui, &m.nav, at(1), false));
    shown.lines().map(|l| l.trim_matches(|c: char| c == '│' || c == ' ').to_owned()).collect()
}

fn nav_row(m: &Model, prefix: &str) -> String {
    nav_rows(m).into_iter().find(|row| row.starts_with(&format!("board {prefix}"))).unwrap()
}

#[test]
fn the_nav_lists_each_board_under_work_with_its_open_paused_stalled_and_triage() {
    let m = showing(true);
    let items = nav::items(&m.data, &nav::Item::Home, at(1));
    assert_eq!(items[1..3], [nav::Item::Work(None), nav::Item::Board("sq".parse().unwrap())]);
    assert!(nav_rows(&m).iter().any(|r| r == "board sq 4 ‖ paused 1 stalled 1 triage"), "{:?}", nav_rows(&m));

    // A bus without boards, or credentials that may not read them: none, and no line on home.
    let mut m = model();
    assert!(!nav::items(&m.data, &nav::Item::Home, at(1)).iter().any(|i| matches!(i, nav::Item::Board(_))));
    m.read(Read::Teams(Ok(Some(directory()))), at(0));
    assert_eq!(home_line(&m.data, at(1)), None);
}

#[test]
fn the_nav_reuses_its_board_summaries_and_the_open_board_follows_deferrals_on_redraw() {
    let mut m = showing(false);
    let mut other = boards(false);
    other.boards[0].prefix = "hub".parse().unwrap();
    other.set = TaskSet::new([task("hub-a", "Another board")]);
    let mut first = boards(false);
    let mut deferred = task("sq-d", "Ready after the deferral");
    deferred.state = TaskState::Deferred;
    deferred.defer_until = Some(at(10));
    let mut closed_triage = task("sq-x", "Closed untrusted task");
    closed_triage.untrusted = true;
    closed_triage.state = TaskState::Failed;
    first.set.insert(deferred.clone());
    first.set.insert(closed_triage);
    first.boards.extend(other.boards);
    for task in other.set.tasks() {
        first.set.insert(task.clone());
    }
    m.read(Read::Boards(first), at(1));

    for now in [at(1), at(2), at(9)] {
        assert_eq!(nav_row(&m, "sq"), "board sq 5 1 stalled 1 triage");
        assert_eq!(nav_row(&m, "hub"), "board hub 1");
        let shown = rendered(110, 24, |f| nav::draw(f, f.area(), &m.data, &m.ui, &m.nav, now, false));
        assert!(shown.contains("board sq 5 1 stalled 1 triage"), "{shown}");
        assert!(shown.contains("board hub 1"), "{shown}");
        assert!(!screen(&m).contains("Ready after the deferral"), "{}", screen(&m));
    }
    assert!(nav_rows(&m).iter().any(|row| row == "board sq 5 1 stalled 1 triage"));
    let View::Board(page) = m.page() else { panic!("not a board") };
    let after = rendered(110, 24, |f| page.draw(f, f.area(), &m, at(10), true));
    assert!(after.contains("Ready after the deferral"), "{after}");
    assert_eq!(nav_row(&m, "sq"), "board sq 5 1 stalled 1 triage");

    // The nav uses only the snapshot of the last model read, even if an underlying task is changed without that read.
    let mut triage = m.data.boards.as_ref().unwrap().set.get(&"sq-t".parse().unwrap()).unwrap().clone();
    triage.accepted = Some(ants_proto::Acceptance { by: user("alice"), at: at(11) });
    m.data.boards.as_mut().unwrap().set.insert(triage);
    assert_eq!(nav_row(&m, "sq"), "board sq 5 1 stalled 1 triage");
    let updated = m.data.boards.as_ref().unwrap().clone();
    m.read(Read::Boards(updated), at(11));
    assert_eq!(nav_row(&m, "sq"), "board sq 5 1 stalled");

    let mut changed = m.data.boards.as_ref().unwrap().clone();
    let mut task = changed.set.get(&deferred.id).unwrap().clone();
    task.state = TaskState::Stalled;
    changed.set.insert(task);
    m.read(Read::Boards(changed), at(12));
    assert_eq!(nav_row(&m, "sq"), "board sq 5 2 stalled");
    assert_eq!(nav_row(&m, "hub"), "board hub 1");
}

/// An opt-in CPU probe: full-frame redraws of an open Work view, five boards and 400 open tasks plus 400 closed ones.
#[test]
#[ignore = "manual CPU probe: run --ignored --nocapture, with /usr/bin/time on the test binary"]
fn sidebar_redraw_cpu() {
    let mut m = model();
    let mut data = Boards::default();
    for prefix in ["sq", "hub", "web", "ants", "forge"] {
        let mut board = boards(false).boards.remove(0);
        board.prefix = prefix.parse().unwrap();
        data.boards.push(board);
        for n in 0..160 {
            let mut task = task(&format!("{prefix}-{n}"), "A fixture task");
            if n >= 80 {
                task.state = TaskState::Done;
            } else if n == 0 {
                task.untrusted = true;
            }
            data.set.insert(task);
        }
    }
    m.read(Read::Boards(data), at(0));
    m.select(nav::Item::Work(None));
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(130, 40)).unwrap();
    let started = std::time::Instant::now();
    for _ in 0..2000 {
        terminal.draw(|frame| crate::frame::draw(frame, &m, at(1))).unwrap();
    }
    eprintln!("2000 full-frame redraws: {:?}", started.elapsed());
}

#[test]
fn the_view_shows_the_board_its_triage_and_stalled_a_task_line_selected() {
    let m = showing(true);
    let shown = screen(&m);
    let lines: Vec<&str> = shown.lines().collect();
    assert!(lines[0].contains("board sq · paused"), "{shown}");
    assert!(lines[23].contains("Enter show · a assign · c create · p (un)pause"), "{shown}");
    assert!(shown.contains("paused by alice for 1m"), "{shown}");
    assert!(shown.contains("triage (of untrusted origin"), "{shown}");
    assert!(shown.contains("sq-b") && shown.contains("no attempt in 2h"), "{shown}");
    assert!(shown.contains("Port the button [no trail]"), "a task's no_trail flag is marked: {shown}");
    assert!(!shown.contains("sq-z"), "a closed task is not on the board: {shown}");
}

#[test]
fn enter_shows_the_task_selected_and_a_c_p_write_the_slash_command() {
    let mut m = showing(false);
    // The triage's task first, then the unassigned ready, then the stalled.
    let show = |id: &str| {
        let id = id.parse().unwrap();
        Some(Action::Run(Job::Task(TaskCommand::Show { id, json: false }), String::new()))
    };
    assert_eq!(keys(&mut m, [Key::Enter]), show("sq-t"));
    assert_eq!(keys(&mut m, [Key::Down, Key::Down, Key::Enter]), show("sq-b"));
    assert_eq!(keys(&mut m, [Key::Home, Key::Down, Key::Enter]), show("sq-a"));

    keys(&mut m, [Key::Char('a')]);
    assert!(m.ui.bar.focused);
    assert_eq!(m.ui.bar.text(), "/task assign sq-a ");
    m.ui.bar.clear();
    m.ui.bar.focused = false;
    keys(&mut m, [Key::Char('c')]);
    assert_eq!(m.ui.bar.text(), "/task create --board sq ");
    m.ui.bar.clear();
    m.ui.bar.focused = false;
    keys(&mut m, [Key::Char('p')]);
    assert_eq!(m.ui.bar.text(), "/board pause sq");

    let mut m = showing(true);
    keys(&mut m, [Key::Char('p')]);
    assert_eq!(m.ui.bar.text(), "/board resume sq");
}

#[test]
fn task_board_reply_opens_the_attempt_thread_and_supply_input_pins_its_wait() {
    let mut m = showing(false);
    let board = m.data.boards.as_ref().unwrap().boards[0].clone();
    let mut task = task("sq-a", "Needs an SVG");
    let ant = user("dev-a");
    let thread = ants_proto::ThreadId::generate();
    task.state = TaskState::Waiting;
    task.assignee = Some(Assignee::Ant { ant: ant.clone() });
    task.attempt = Some(ants_proto::Attempt {
        fence: 7,
        ant,
        thread: thread.clone(),
        machine: "mac".parse().unwrap(),
        started_at: at(-300),
        branch: None,
        ended: None,
        trails: Default::default(),
        trail_runs: Vec::new(),
        no_trail: None,
    });
    task.wait = Some(Wait {
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: Vec::new(),
        review_target: None,
        kind: WaitKind::Person,
        on: Some("alice".to_owned()),
        deadline: at(9),
        fence: 7,
        set_at: at(0),
        revision: None,
        fired: None,
    });
    let mut page = Page::new(board.prefix.clone());
    m.read(Read::Boards(snapshot(vec![board.clone()], TaskSet::new([task.clone()]), Vec::new())), at(1));
    assert_eq!(page.key(Key::Char('r'), &m.data, at(1)), Some(To::Reply(thread.clone())));
    assert!(matches!(page.key(Key::Char('i'), &m.data, at(1)), Some(To::Refused(_))));

    let wait = task.wait.as_mut().unwrap();
    wait.kind = WaitKind::Input;
    wait.revision = Some(12);
    m.read(Read::Boards(snapshot(vec![board], TaskSet::new([task]), Vec::new())), at(1));
    assert_eq!(page.key(Key::Char('r'), &m.data, at(1)), Some(To::Thread(thread)));
    assert_eq!(
        page.key(Key::Char('i'), &m.data, at(1)),
        Some(To::Bar("/task supply-input sq-a --wait-revision 12 ".to_owned())),
    );
}

#[test]
fn the_board_marks_an_armed_pull_request_wait_on_told_blockers() {
    let board = boards(false).boards.remove(0);
    let mut task = task("sq-a", "Fix the pull request");
    task.state = TaskState::Waiting;
    task.assignee = Some(Assignee::Ant { ant: user("dev-a") });
    task.attempt = Some(ants_proto::Attempt {
        fence: 7,
        ant: user("dev-a"),
        thread: ThreadId::generate(),
        machine: "mac".parse().unwrap(),
        started_at: at(-300),
        branch: None,
        ended: None,
        trails: Default::default(),
        trail_runs: Vec::new(),
        no_trail: None,
    });
    task.wait = Some(Wait {
        kind: WaitKind::PullRequest,
        on: Some("https://github.com/o/r/pull/7".into()),
        deadline: at(900),
        review_target: None,
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: vec!["checks failing: test".into()],
        fence: 7,
        set_at: at(-300),
        revision: None,
        fired: None,
    });
    let set = TaskSet::new([task.clone()]);
    let view = crate::tasks::BoardView::of(&board, &set, &directory(), at(0));
    let lines = view.lines(at(0)).into_iter().map(|(_, line)| line).collect::<Vec<_>>().join("\n");
    assert!(lines.contains("told blocker: only the ant clears: checks failing: test"), "{lines}");
    let member = view.members.iter().position(|m| m.ant == user("dev-a")).unwrap();
    let hand = view.members[member].in_hand.iter().position(|h| h.task == task.id).unwrap();
    assert!(
        serde_json::to_value(&view).unwrap()["members"][member]["in_hand"][hand]["wait"]["told_blockers"][0]
            == "checks failing: test"
    );
    assert!(
        crate::tasks::show_lines(&set, &task, 7, &[], None, at(0)).join("\n").contains("wait blocker: told blocker")
    );
}

#[test]
fn the_boards_owner_replies_and_supplies_input_on_a_wait_naming_another() {
    let mut m = showing(false);
    let board = m.data.boards.as_ref().unwrap().boards[0].clone();
    let mut task = task("sq-a", "Needs an SVG");
    let ant = user("dev-a");
    let thread = ants_proto::ThreadId::generate();
    task.state = TaskState::Waiting;
    task.assignee = Some(Assignee::Ant { ant: ant.clone() });
    task.attempt = Some(ants_proto::Attempt {
        fence: 7,
        ant,
        thread: thread.clone(),
        machine: "mac".parse().unwrap(),
        started_at: at(-300),
        branch: None,
        ended: None,
        trails: Default::default(),
        trail_runs: Vec::new(),
        no_trail: None,
    });
    task.wait = Some(Wait {
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: Vec::new(),
        review_target: None,
        kind: WaitKind::Person,
        on: Some("bob".to_owned()),
        deadline: at(9),
        fence: 7,
        set_at: at(0),
        revision: Some(12),
        fired: None,
    });
    let mut page = Page::new(board.prefix.clone());
    let read = |m: &mut Model, board: &Board, task: &Task| {
        let boards = snapshot(vec![board.clone()], TaskSet::new([task.clone()]), Vec::new());
        m.read(Read::Boards(boards), at(1));
    };
    // alice owns sq: a person wait on bob is hers to reply to.
    read(&mut m, &board, &task);
    assert_eq!(page.key(Key::Char('r'), &m.data, at(1)), Some(To::Reply(thread.clone())));
    let shown = screen(&m);
    assert!(shown.contains("r reply on task"), "{shown}");

    task.wait.as_mut().unwrap().kind = WaitKind::Input;
    read(&mut m, &board, &task);
    assert_eq!(page.key(Key::Char('r'), &m.data, at(1)), Some(To::Thread(thread)));
    assert_eq!(
        page.key(Key::Char('i'), &m.data, at(1)),
        Some(To::Bar("/task supply-input sq-a --wait-revision 12 ".to_owned())),
    );
    assert!(screen(&m).contains("i supply input"), "{}", screen(&m));

    // On a board bob owns, a wait on bob is not alice's.
    let mut theirs = board;
    theirs.owner = user("bob");
    read(&mut m, &theirs, &task);
    assert!(matches!(page.key(Key::Char('r'), &m.data, at(1)), Some(To::Refused(_))));
    assert!(matches!(page.key(Key::Char('i'), &m.data, at(1)), Some(To::Refused(_))));
    assert!(!screen(&m).contains("i supply input"), "{}", screen(&m));
}

#[test]
fn home_tells_the_tasks_assigned_to_the_human_and_what_is_wrong_on_its_boards() {
    let m = showing(true);
    let line = home_line(&m.data, at(1)).expect("a line");
    assert_eq!(
        line.to_string(),
        "tasks: 1 task assigned to alice (sq-c) · board sq: 1 stalled (sq-b), running empty, 1 ready for 3 idle, \
         paused · the boards under Work show each"
    );

    // Another's board: only what is assigned to alice.
    let mut m = showing(false);
    let mut theirs = boards(false);
    theirs.boards[0].owner = user("bob");
    m.read(Read::Boards(theirs), at(1));
    assert_eq!(
        home_line(&m.data, at(1)).unwrap().to_string(),
        "tasks: 1 task assigned to alice (sq-c) · the boards under Work show each"
    );
}

#[test]
fn task_and_board_run_as_the_cli_reads_their_words_and_a_follow_is_refused() {
    let mut m = model();
    let submitted = |m: &mut Model, text: &str| {
        m.ui.bar.set_text(text);
        m.submit(text.to_owned(), at(0))
    };
    let id = "sq-a".parse().unwrap();
    let want = Some(Action::Run(Job::Task(TaskCommand::Show { id, json: false }), "/task show sq-a".to_owned()));
    assert_eq!(submitted(&mut m, "/task show sq-a"), want);
    let prefix = "sq".parse().unwrap();
    let want = Some(Action::Run(Job::Board(BoardCommand::Pause { prefix }), "/board pause sq".to_owned()));
    assert_eq!(submitted(&mut m, "/board pause sq"), want);
    assert_eq!(submitted(&mut m, "/board show sq --follow"), None);
    let status = m.ui.bar.status.as_ref().unwrap();
    assert!(status.text.starts_with("/board show follows no board"), "{}", status.text);
    assert_eq!(submitted(&mut m, "/task frob"), None);

    let cli = |args: &str| {
        #[derive(clap::Parser)]
        struct Cli {
            #[command(subcommand)]
            command: crate::cmd::task::TaskCommand,
        }
        use clap::Parser as _;
        Cli::parse_from(std::iter::once("ants").chain(args.split(' ').skip(1))).command
    };
    let update = "/task update sq-a --no-trail";
    let want = Some(Action::Run(Job::Task(cli("task update sq-a --no-trail")), update.to_owned()));
    assert_eq!(submitted(&mut m, update), want);
    let create = "/task create Fix --board sq --no-trail";
    let want = Some(Action::Run(Job::Task(cli("task create Fix --board sq --no-trail")), create.to_owned()));
    assert_eq!(submitted(&mut m, create), want);
    let url = "https://example.com/design";
    let add = format!("/task add-reference sq-a 'Design draft' {url}");
    let command = TaskCommand::AddReference {
        id: "sq-a".parse().unwrap(),
        label: "Design draft".to_owned(),
        url: url.to_owned(),
    };
    assert_eq!(submitted(&mut m, &add), Some(Action::Run(Job::Task(command), add)));
    let remove = format!("/task remove-reference sq-a {url}");
    let command = cli(&format!("task remove-reference sq-a {url}"));
    assert_eq!(submitted(&mut m, &remove), Some(Action::Run(Job::Task(command), remove)));

    assert_eq!(submitted(&mut m, "/colony"), Some(Action::Run(Job::Colony(None), "/colony".to_owned())));
    let set = "/colony set --trails optional";
    let optional = ColonyCommand::Set { trails: Some(ants_proto::TrailRule::Optional), navigator: None, json: false };
    assert_eq!(submitted(&mut m, set), Some(Action::Run(Job::Colony(Some(optional)), set.to_owned())));
    assert_eq!(submitted(&mut m, "/colony set --trails sometimes"), None);
    assert!(m.ui.bar.status.as_ref().unwrap().text.contains("sometimes"), "{:?}", m.ui.bar.status);
}

/// Board sq of `boards` with sq-d in hand of dev-a on `thread`, and a question of dev-a to alice read on that thread.
fn asking(thread: &ThreadId, answered: bool) -> Model {
    let mut m = showing(false);
    let mut task = task("sq-d", "Pick the port");
    task.assignee = Some(Assignee::Ant { ant: user("dev-a") });
    task.state = TaskState::Active;
    task.no_trail = true;
    task.attempts = 1;
    task.attempt = Some(ants_proto::Attempt {
        fence: 1,
        ant: user("dev-a"),
        thread: thread.clone(),
        machine: "mac".parse().unwrap(),
        started_at: at(-600),
        branch: None,
        ended: None,
        trails: Default::default(),
        trail_runs: Vec::new(),
        no_trail: None,
    });
    let mut boards = boards(false);
    boards.set = TaskSet::new(boards.set.tasks().cloned().chain([task]));
    m.read(Read::Boards(boards), at(0));
    let mut parser = crate::thread::Parser::default();
    let question = ants_proto::Question::new("Which port?", &["80".to_owned(), "443".to_owned()], false).unwrap();
    let asked = ants_proto::Envelope::asking(thread.clone(), user("dev-a"), user("alice"), question);
    let subject = ants_proto::subject::inbox(&asked.to, &asked.from);
    let mut entries = vec![parser.entry(5, at(5), &subject, &serde_json::to_vec(&asked).unwrap()).unwrap()];
    if answered {
        let picks = vec![ants_proto::Pick::option(1)];
        let answer = ants_proto::Envelope::answering(&asked, user("alice"), picks).unwrap();
        let subject = ants_proto::subject::inbox(&answer.to, &answer.from);
        entries.push(parser.entry(6, at(6), &subject, &serde_json::to_vec(&answer).unwrap()).unwrap());
    }
    m.stored(entries, at(7));
    m
}

#[test]
fn a_task_in_hand_with_an_open_question_to_the_human_is_marked_as_ants_board_show_marks_it() {
    let thread = ThreadId::generate();
    let m = asking(&thread, false);
    let id = ants_client::home::open_questions(&m.data)[0].id;
    let mark = format!("[asks a human, unanswered: message {id}]");
    let View::Board(page) = m.page() else { panic!("not a board") };
    let shown = rendered(200, 24, |f| page.draw(f, f.area(), &m, at(1), true));
    let line = shown.lines().find(|l| l.contains("sq-d")).unwrap_or_else(|| panic!("{shown}"));
    assert!(line.contains(&mark), "{shown}");
    assert_eq!(shown.lines().filter(|l| l.contains("asks a human")).count(), 1, "only the task it asks on: {shown}");
}

#[test]
fn an_answered_question_leaves_no_mark_on_the_board() {
    let m = asking(&ThreadId::generate(), true);
    assert!(ants_client::home::open_questions(&m.data).is_empty());
    assert!(!screen(&m).contains("asks a human"), "{}", screen(&m));
}
